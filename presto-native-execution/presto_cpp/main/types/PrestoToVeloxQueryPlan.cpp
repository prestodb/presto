/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// clang-format off
#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/connectors/PrestoToVeloxConnector.h"
#include "presto_cpp/main/properties/session/SessionProperties.h"
#include "presto_cpp/main/types/PrestoTaskId.h"
#include "presto_cpp/main/types/PrestoToVeloxQueryPlan.h"
#include "presto_cpp/presto_protocol/core/presto_protocol_core.h"
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/io/IOBuf.h>
#include <velox/type/TypeUtil.h>
#include <velox/type/Filter.h>
#include "velox/connectors/hive/HiveConfig.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/RoundRobinPartitionFunction.h"
#include "velox/expression/Expr.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/core/Expressions.h"
// clang-format on

#include "presto_cpp/main/common/Utils.h"
#include "presto_cpp/main/connectors/PrestoToVeloxConnectorUtils.h"
#include "presto_cpp/main/operators/BroadcastWrite.h"
#include "presto_cpp/main/operators/IcebergMergeProcessorOperator.h"
#include "presto_cpp/main/operators/MaterializedExchange.h"
#include "presto_cpp/main/operators/MaterializedOutput.h"
#include "presto_cpp/main/operators/PartitionAndSerialize.h"
#include "presto_cpp/main/operators/ShuffleRead.h"
#include "presto_cpp/main/operators/ShuffleWrite.h"
#include "presto_cpp/main/properties/session/SessionProperties.h"
#include "presto_cpp/main/tvf/core/TableFunctionProcessorNode.h"
#include "presto_cpp/main/types/TypeParser.h"
#include "velox/exec/TraceUtil.h"
// RPC plan nodes for single-operator async RPC execution
#include <folly/json.h>
#include "presto_cpp/presto_protocol/Base64Util.h"

using namespace facebook::velox;
using namespace facebook::velox::exec;

namespace facebook::presto {

namespace {

// Check if this is a broadcast join with cached hash table enabled.
// Works with both JoinNode and SemiJoinNode.
bool useCachedHashTable(const protocol::PlanNode& node) {
  if (!SystemConfig::instance()->broadcastJoinTableCachingEnabled()) {
    return false;
  }
  if (const auto* joinNode = dynamic_cast<const protocol::JoinNode*>(&node)) {
    return joinNode->distributionType &&
        *joinNode->distributionType ==
        protocol::JoinDistributionType::REPLICATED;
  } else if (
      const auto* semiJoinNode =
          dynamic_cast<const protocol::SemiJoinNode*>(&node)) {
    return semiJoinNode->distributionType &&
        *semiJoinNode->distributionType ==
        protocol::DistributionType::REPLICATED;
  }
  return false;
}

const protocol::Signature* getSignatureFromFunctionHandle(
    const std::shared_ptr<protocol::FunctionHandle>& functionHandle) {
  if (const auto builtin =
          std::dynamic_pointer_cast<protocol::BuiltInFunctionHandle>(
              functionHandle)) {
    return &builtin->signature;
  } else if (
      const auto native =
          std::dynamic_pointer_cast<protocol::NativeFunctionHandle>(
              functionHandle)) {
    return &native->signature;
  }
  return nullptr;
}

std::vector<std::string> getNames(const protocol::Assignments& assignments) {
  std::vector<std::string> names;
  names.reserve(assignments.assignments.size());

  for (const auto& [reference, _] : assignments.assignments) {
    names.emplace_back(reference.name);
  }

  return names;
}

RowTypePtr toRowType(
    const std::vector<protocol::VariableReferenceExpression>& variables,
    const TypeParser& typeParser,
    const std::unordered_set<std::string>& excludeNames = {}) {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  names.reserve(variables.size());
  types.reserve(variables.size());

  for (const auto& variable : variables) {
    if (excludeNames.count(variable.name)) {
      continue;
    }
    names.emplace_back(variable.name);
    types.emplace_back(stringToType(variable.type, typeParser));
  }

  return ROW(std::move(names), std::move(types));
}

std::shared_ptr<connector::ColumnHandle> toColumnHandle(
    const protocol::ColumnHandle* column,
    const TypeParser& typeParser) {
  const auto& connector = getPrestoToVeloxConnector(column->_type);
  return connector.toVeloxColumnHandle(column, typeParser);
}

std::shared_ptr<connector::ConnectorTableHandle> toConnectorTableHandle(
    const protocol::TableHandle& tableHandle,
    const protocol::Map<
        protocol::VariableReferenceExpression,
        std::shared_ptr<protocol::ColumnHandle>>& assignments,
    const VeloxExprConverter& exprConverter,
    const TypeParser& typeParser) {
  const auto& connector =
      getPrestoToVeloxConnector(tableHandle.connectorHandle->_type);
  return connector.toVeloxTableHandle(
      tableHandle, assignments, exprConverter, typeParser);
}

std::shared_ptr<connector::ConnectorTableHandle>
toConnectorTableHandleForIndexSource(
    const protocol::TableHandle& tableHandle,
    const protocol::IndexHandle& indexHandle,
    const VeloxExprConverter& exprConverter,
    const TypeParser& typeParser) {
  const auto& connector =
      getPrestoToVeloxConnector(tableHandle.connectorHandle->_type);
  return connector.toVeloxTableHandle(
      tableHandle, indexHandle, exprConverter, typeParser);
}

std::vector<core::TypedExprPtr> getProjections(
    const VeloxExprConverter& exprConverter,
    const protocol::Assignments& assignments) {
  std::vector<core::TypedExprPtr> expressions;
  expressions.reserve(assignments.assignments.size());
  for (const auto& [_, expression] : assignments.assignments) {
    expressions.emplace_back(exprConverter.toVeloxExpr(expression));
  }

  return expressions;
}

template <TypeKind KIND>
void setCellFromVariantByKind(
    const VectorPtr& column,
    vector_size_t row,
    const variant& value) {
  using T = typename TypeTraits<KIND>::NativeType;

  auto flatVector = column->as<FlatVector<T>>();
  flatVector->set(row, value.value<T>());
}

template <>
void setCellFromVariantByKind<TypeKind::VARBINARY>(
    const VectorPtr& column,
    vector_size_t row,
    const variant& value) {
  auto values = column->as<FlatVector<StringView>>();
  values->set(row, StringView(value.value<TypeKind::VARBINARY>()));
}

template <>
void setCellFromVariantByKind<TypeKind::VARCHAR>(
    const VectorPtr& column,
    vector_size_t row,
    const variant& value) {
  auto values = column->as<FlatVector<StringView>>();
  values->set(row, StringView(value.value<TypeKind::VARCHAR>()));
}

void setCellFromVariant(
    const RowVectorPtr& data,
    vector_size_t row,
    vector_size_t column,
    const variant& value) {
  auto columnVector = data->childAt(column);
  if (value.isNull()) {
    columnVector->setNull(row, true);
    return;
  }
  if (columnVector->typeKind() == TypeKind::HUGEINT) {
    setCellFromVariantByKind<TypeKind::HUGEINT>(columnVector, row, value);
    return;
  }
  VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH(
      setCellFromVariantByKind,
      columnVector->typeKind(),
      columnVector,
      row,
      value);
}

void setCellFromVariant(
    const VectorPtr& data,
    vector_size_t row,
    const variant& value) {
  if (value.isNull()) {
    data->setNull(row, true);
    return;
  }
  VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH(
      setCellFromVariantByKind, data->typeKind(), data, row, value);
}

core::SortOrder toVeloxSortOrder(const protocol::SortOrder& sortOrder) {
  switch (sortOrder) {
    case protocol::SortOrder::ASC_NULLS_FIRST:
      return core::SortOrder(true, true);
    case protocol::SortOrder::ASC_NULLS_LAST:
      return core::SortOrder(true, false);
    case protocol::SortOrder::DESC_NULLS_FIRST:
      return core::SortOrder(false, true);
    case protocol::SortOrder::DESC_NULLS_LAST:
      return core::SortOrder(false, false);
    default:
      VELOX_UNSUPPORTED(
          "Unsupported sort order: {}.", fmt::underlying(sortOrder));
  }
}

bool isFixedPartition(
    const std::shared_ptr<const protocol::ExchangeNode>& node,
    const protocol::SystemPartitionFunction partitionFunction) {
  if (node->type != protocol::ExchangeNodeType::REPARTITION) {
    return false;
  }

  const auto connectorHandle =
      node->partitioningScheme.partitioning.handle.connectorHandle;
  const auto handle =
      std::dynamic_pointer_cast<protocol::SystemPartitioningHandle>(
          connectorHandle);
  if (!handle) {
    return false;
  }
  if (handle->partitioning != protocol::SystemPartitioning::FIXED) {
    return false;
  }
  if (handle->function != partitionFunction) {
    return false;
  }
  return true;
}

bool isHashPartition(
    const std::shared_ptr<const protocol::ExchangeNode>& node) {
  return isFixedPartition(node, protocol::SystemPartitionFunction::HASH);
}

bool isRoundRobinPartition(
    const std::shared_ptr<const protocol::ExchangeNode>& node) {
  return isFixedPartition(node, protocol::SystemPartitionFunction::ROUND_ROBIN);
}

std::vector<core::FieldAccessTypedExprPtr> toFieldExprs(
    const std::vector<std::shared_ptr<protocol::RowExpression>>& expressions,
    const VeloxExprConverter& exprConverter) {
  std::vector<core::FieldAccessTypedExprPtr> fields;
  fields.reserve(expressions.size());
  for (const auto& expr : expressions) {
    auto field = std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(
        exprConverter.toVeloxExpr(expr));
    VELOX_CHECK_NOT_NULL(
        field,
        "Unexpected expression type: {}. Expected variable.",
        expr->_type);
    fields.emplace_back(std::move(field));
  }
  return fields;
}

std::vector<core::TypedExprPtr> toTypedExprs(
    const std::vector<std::shared_ptr<protocol::RowExpression>>& expressions,
    const VeloxExprConverter& exprConverter) {
  std::vector<core::TypedExprPtr> typedExprs;
  typedExprs.reserve(expressions.size());
  for (const auto& expr : expressions) {
    auto typedExpr = exprConverter.toVeloxExpr(expr);
    auto field =
        std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(typedExpr);
    if (field == nullptr) {
      auto constant =
          std::dynamic_pointer_cast<const core::ConstantTypedExpr>(typedExpr);
      VELOX_CHECK_NOT_NULL(
          constant,
          "Unexpected expression type: {}. Expected variable or constant.",
          expr->_type);
    }
    typedExprs.emplace_back(std::move(typedExpr));
  }
  return typedExprs;
}

std::vector<column_index_t> toChannels(
    const RowTypePtr& type,
    const std::vector<core::FieldAccessTypedExprPtr>& fields) {
  std::vector<column_index_t> channels;
  channels.reserve(fields.size());
  for (const auto& field : fields) {
    auto channel = type->getChildIdx(field->name());
    channels.emplace_back(channel);
  }
  return channels;
}

column_index_t exprToChannel(
    const core::ITypedExpr* expr,
    const TypePtr& type) {
  if (const auto field =
          dynamic_cast<const core::FieldAccessTypedExpr*>(expr)) {
    return type->as<TypeKind::ROW>().getChildIdx(field->name());
  }
  if (dynamic_cast<const core::ConstantTypedExpr*>(expr)) {
    return kConstantChannel;
  }
  VELOX_CHECK(false, "Expression must be field access or constant");
  return 0; // not reached.
}

core::WindowNode::WindowType toVeloxWindowType(
    protocol::WindowType windowType) {
  switch (windowType) {
    case protocol::WindowType::RANGE:
      return core::WindowNode::WindowType::kRange;
    case protocol::WindowType::ROWS:
      return core::WindowNode::WindowType::kRows;
    default:
      VELOX_UNSUPPORTED(
          "Unsupported window type: {}", fmt::underlying(windowType));
  }
}

core::WindowNode::BoundType toVeloxBoundType(protocol::BoundType boundType) {
  switch (boundType) {
    case protocol::BoundType::CURRENT_ROW:
      return core::WindowNode::BoundType::kCurrentRow;
    case protocol::BoundType::PRECEDING:
      return core::WindowNode::BoundType::kPreceding;
    case protocol::BoundType::FOLLOWING:
      return core::WindowNode::BoundType::kFollowing;
    case protocol::BoundType::UNBOUNDED_PRECEDING:
      return core::WindowNode::BoundType::kUnboundedPreceding;
    case protocol::BoundType::UNBOUNDED_FOLLOWING:
      return core::WindowNode::BoundType::kUnboundedFollowing;
    default:
      VELOX_UNSUPPORTED(
          "Unsupported window bound type: {}", fmt::underlying(boundType));
  }
}

core::LocalPartitionNode::Type toLocalExchangeType(
    protocol::ExchangeNodeType type) {
  switch (type) {
    case protocol::ExchangeNodeType::GATHER:
      return core::LocalPartitionNode::Type::kGather;
    case protocol::ExchangeNodeType::REPARTITION:
      return core::LocalPartitionNode::Type::kRepartition;
    default:
      VELOX_UNSUPPORTED("Unsupported exchange type: {}", toJsonString(type));
  }
}

std::string toVeloxSerdeKind(protocol::ExchangeEncoding encoding) {
  switch (encoding) {
    case protocol::ExchangeEncoding::COLUMNAR:
      return "Presto";
    case protocol::ExchangeEncoding::ROW_WISE:
      return "CompactRow";
  }
  VELOX_UNSUPPORTED("Unsupported encoding: {}.", fmt::underlying(encoding));
}

std::shared_ptr<core::LocalPartitionNode> buildLocalSystemPartitionNode(
    const std::shared_ptr<const protocol::ExchangeNode>& node,
    core::LocalPartitionNode::Type type,
    bool scaleWriters,
    const RowTypePtr& outputType,
    std::vector<core::PlanNodePtr>&& sourceNodes,
    const VeloxExprConverter& exprConverter) {
  if (isHashPartition(node)) {
    const auto partitionKeys = toFieldExprs(
        node->partitioningScheme.partitioning.arguments, exprConverter);
    auto keyChannels = toChannels(outputType, partitionKeys);
    return std::make_shared<core::LocalPartitionNode>(
        node->id,
        type,
        scaleWriters,
        std::make_shared<HashPartitionFunctionSpec>(outputType, keyChannels),
        std::move(sourceNodes));
  }

  if (isRoundRobinPartition(node)) {
    return std::make_shared<core::LocalPartitionNode>(
        node->id,
        type,
        scaleWriters,
        std::make_shared<RoundRobinPartitionFunctionSpec>(),
        std::move(sourceNodes));
  }

  VELOX_UNSUPPORTED(
      "Unsupported flavor of local exchange with system partitioning handle: {}",
      toJsonString(node));
}
} // namespace

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::ExchangeNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  VELOX_USER_CHECK(
      node->scope == protocol::ExchangeNodeScope::LOCAL,
      "Unsupported ExchangeNode scope");

  std::vector<core::PlanNodePtr> sourceNodes;
  sourceNodes.reserve(node->sources.size());
  for (const auto& source : node->sources) {
    sourceNodes.emplace_back(toVeloxQueryPlan(source, tableWriteInfo, taskId));
  }

  if (node->orderingScheme) {
    std::vector<core::FieldAccessTypedExprPtr> sortingKeys;
    std::vector<core::SortOrder> sortingOrders;
    sortingKeys.reserve(node->orderingScheme->orderBy.size());
    sortingOrders.reserve(node->orderingScheme->orderBy.size());
    for (const auto& [variable, sortOrder] : node->orderingScheme->orderBy) {
      sortingKeys.emplace_back(exprConverter_.toVeloxExpr(variable));
      sortingOrders.emplace_back(toVeloxSortOrder(sortOrder));
    }
    return std::make_shared<core::LocalMergeNode>(
        node->id, sortingKeys, sortingOrders, std::move(sourceNodes));
  }

  const auto type = toLocalExchangeType(node->type);
  const auto outputType =
      toRowType(node->partitioningScheme.outputLayout, typeParser_);

  // Different source nodes may have different output layouts.
  // Add ProjectNode on top of each source node to re-arrange the output columns
  // to match the output layout of the LocalExchangeNode.
  for (auto i = 0; i < sourceNodes.size(); ++i) {
    auto names = outputType->names();
    std::vector<core::TypedExprPtr> projections;
    projections.reserve(outputType->size());

    const auto desiredSourceOutput = toRowType(node->inputs[i], typeParser_);

    for (auto j = 0; j < outputType->size(); ++j) {
      projections.emplace_back(
          std::make_shared<core::FieldAccessTypedExpr>(
              outputType->childAt(j), desiredSourceOutput->nameOf(j)));
    }

    sourceNodes[i] = std::make_shared<core::ProjectNode>(
        fmt::format("{}.{}", node->id, i),
        std::move(names),
        std::move(projections),
        sourceNodes[i]);
  }

  if (type == core::LocalPartitionNode::Type::kGather) {
    return core::LocalPartitionNode::gather(node->id, std::move(sourceNodes));
  }

  const auto& partitioningScheme = node->partitioningScheme;
  const auto& connectorHandle =
      partitioningScheme.partitioning.handle.connectorHandle;
  const bool scaleWriters = partitioningScheme.scaleWriters;
  if (std::dynamic_pointer_cast<protocol::SystemPartitioningHandle>(
          connectorHandle) != nullptr) {
    return buildLocalSystemPartitionNode(
        node,
        type,
        scaleWriters,
        outputType,
        std::move(sourceNodes),
        exprConverter_);
  }

  const auto partitionKeys = toFieldExprs(
      node->partitioningScheme.partitioning.arguments, exprConverter_);
  const auto keyChannels = toChannels(outputType, partitionKeys);

  auto& connector = getPrestoToVeloxConnector(connectorHandle->_type);
  bool effectivelyGather{false};
  auto spec = connector.createVeloxPartitionFunctionSpec(
      connectorHandle.get(),
      {},
      keyChannels,
      std::vector<VectorPtr>{},
      effectivelyGather);
  if (effectivelyGather) {
    return core::LocalPartitionNode::gather(node->id, std::move(sourceNodes));
  }
  return std::make_shared<core::LocalPartitionNode>(
      node->id,
      type,
      scaleWriters,
      std::shared_ptr(std::move(spec)),
      std::move(sourceNodes));
}

namespace {
bool equal(
    const std::shared_ptr<protocol::RowExpression>& actual,
    const protocol::VariableReferenceExpression& expected) {
  if (const auto variableReference =
          std::dynamic_pointer_cast<protocol::VariableReferenceExpression>(
              actual)) {
    return (
        variableReference->name == expected.name &&
        variableReference->type == expected.type);
  }
  return false;
}

// Returns the cast function call if row 'expression' is the specified special
// 'functionName'.
std::shared_ptr<protocol::CallExpression> isFunctionCall(
    const std::shared_ptr<protocol::RowExpression>& expression,
    const std::string_view& functionName) {
  if (auto call =
          std::dynamic_pointer_cast<protocol::CallExpression>(expression)) {
    if (const auto builtin =
            std::dynamic_pointer_cast<protocol::BuiltInFunctionHandle>(
                call->functionHandle)) {
      if (builtin->signature.kind == protocol::FunctionKind::SCALAR &&
          builtin->signature.name == functionName) {
        return call;
      }
    }
  }
  return nullptr;
}

// Returns the cast special form if row 'expression' is the specified special
// 'form'.
std::shared_ptr<protocol::SpecialFormExpression> isSpecialForm(
    const std::shared_ptr<protocol::RowExpression>& expression,
    const protocol::Form& form) {
  if (const auto specialForm =
          std::dynamic_pointer_cast<protocol::SpecialFormExpression>(
              expression)) {
    if (specialForm->form == form) {
      return specialForm;
    }
  }
  return nullptr;
}

// Check if input RowExpression is a 'NOT x' expression and returns it as
// CallExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::CallExpression> isNot(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  static const std::string prestoDefaultNamespacePrefix =
      SystemConfig::instance()->prestoDefaultNamespacePrefix();
  static const std::string kNot =
      util::addDefaultNamespacePrefix(prestoDefaultNamespacePrefix, "not");
  return isFunctionCall(expression, kNot);
}

// Check if input RowExpression is an 'a > b' expression and returns it as
// CallExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::CallExpression> isGreaterThan(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  static constexpr std::string_view kGreaterThan =
      "presto.default.$operator$greater_than";
  return isFunctionCall(expression, kGreaterThan);
}

// Check if input RowExpression is a 'between' expression and returns it as
// CallExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::CallExpression> isBetween(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  static constexpr std::string_view kBetween =
      "presto.default.$operator$between";
  return isFunctionCall(expression, kBetween);
}

// Check if input RowExpression is a 'contains' expression and returns it as
// CallExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::CallExpression> isContains(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  static constexpr std::string_view kContains = "presto.default.contains";
  return isFunctionCall(expression, kContains);
}

// Check if input RowExpression is an 'equal' expression and returns it as
// CallExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::CallExpression> isEqual(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  static constexpr std::string_view kEqual = "presto.default.$operator$equal";
  return isFunctionCall(expression, kEqual);
}

// Check if input RowExpression is an 'and' expression and returns it as
// SpecialFormExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::SpecialFormExpression> isAnd(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  return isSpecialForm(expression, protocol::Form::AND);
}

// Check if input RowExpression is an 'or' expression and returns it as
// SpecialFormExpression. Returns nullptr if input expression is something else.
std::shared_ptr<protocol::SpecialFormExpression> isOr(
    const std::shared_ptr<protocol::RowExpression>& expression) {
  return isSpecialForm(expression, protocol::Form::OR);
}

// Checks if input PlanNode represents a local exchange with single source and
// returns it as ExchangeNode. Returns nullptr if input node is something else.
std::shared_ptr<const protocol::ExchangeNode> isLocalSingleSourceExchange(
    const std::shared_ptr<const protocol::PlanNode>& node) {
  if (auto exchange =
          std::dynamic_pointer_cast<const protocol::ExchangeNode>(node)) {
    if (exchange->scope == protocol::ExchangeNodeScope::LOCAL &&
        exchange->sources.size() == 1) {
      return exchange;
    }
  }

  return nullptr;
}

// Checks if input PlanNode represents an identity projection and returns it as
// ProjectNode. Returns nullptr if input node is something else.
std::shared_ptr<const protocol::ProjectNode> isIdentityProjection(
    const std::shared_ptr<const protocol::PlanNode>& node) {
  if (auto project =
          std::dynamic_pointer_cast<const protocol::ProjectNode>(node)) {
    for (const auto& [reference, expression] :
         project->assignments.assignments) {
      if (!equal(expression, reference)) {
        return nullptr;
      }
    }
    return project;
  }

  return nullptr;
}
} // namespace

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::FilterNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // In Presto, semi and anti joins are implemented using two operators:
  // SemiJoin followed by Filter. SemiJoin operator returns all probe rows plus
  // an extra boolean column which indicates whether there is a match for a
  // given row. Then a filter on the boolean column is used to select a subset
  // of probe rows that match (semi join) or don't match (anti join).
  //
  // In Velox, semi and anti joins are implemented using a single operator:
  // HashJoin which returns a subset of probe rows that match (semi) or don't
  // match (anti) the build side. Hence, we convert FilterNode over SemiJoinNode
  // into ProjectNode over HashJoinNode. Project node adds an extra boolean
  // column with constant value of 'true' for semi join and 'false' for anti
  // join.
  if (const auto semiJoin =
          std::dynamic_pointer_cast<const protocol::SemiJoinNode>(
              node->source)) {
    std::optional<core::JoinType> joinType = std::nullopt;
    if (equal(node->predicate, semiJoin->semiJoinOutput)) {
      joinType = core::JoinType::kLeftSemiFilter;
    } else if (const auto notCall = isNot(node->predicate)) {
      if (equal(notCall->arguments[0], semiJoin->semiJoinOutput)) {
        joinType = core::JoinType::kAnti;
      }
    }

    // No clear join type - fallback to the standard 'to velox expr'.
    if (!joinType.has_value()) {
      return std::make_shared<core::FilterNode>(
          node->id,
          exprConverter_.toVeloxExpr(node->predicate),
          toVeloxQueryPlan(semiJoin, tableWriteInfo, taskId));
    }

    std::vector<core::FieldAccessTypedExprPtr> leftKeys = {
        exprConverter_.toVeloxExpr(semiJoin->sourceJoinVariable)};
    std::vector<core::FieldAccessTypedExprPtr> rightKeys = {
        exprConverter_.toVeloxExpr(semiJoin->filteringSourceJoinVariable)};

    auto left = toVeloxQueryPlan(semiJoin->source, tableWriteInfo, taskId);
    auto right =
        toVeloxQueryPlan(semiJoin->filteringSource, tableWriteInfo, taskId);

    const auto& leftNames = left->outputType()->names();
    const auto& leftTypes = left->outputType()->children();

    auto names = leftNames;
    names.push_back(semiJoin->semiJoinOutput.name);

    std::vector<core::TypedExprPtr> projections;
    projections.reserve(leftNames.size() + 1);
    for (auto i = 0; i < leftNames.size(); i++) {
      projections.emplace_back(
          std::make_shared<core::FieldAccessTypedExpr>(
              leftTypes[i], leftNames[i]));
    }
    const bool constantValue =
        joinType.value() == core::JoinType::kLeftSemiFilter;
    projections.emplace_back(
        std::make_shared<core::ConstantTypedExpr>(BOOLEAN(), constantValue));

    auto hashJoinNode = std::make_shared<core::HashJoinNode>(
        semiJoin->id,
        joinType.value(),
        joinType == core::JoinType::kAnti ? true : false,
        leftKeys,
        rightKeys,
        nullptr,
        left,
        right,
        left->outputType(),
        useCachedHashTable(*semiJoin));

    return std::make_shared<core::ProjectNode>(
        node->id, std::move(names), std::move(projections), hashJoinNode);
  }

  return std::make_shared<core::FilterNode>(
      node->id,
      exprConverter_.toVeloxExpr(node->predicate),
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::ProjectNode>
VeloxQueryPlanConverterBase::tryConvertOffsetLimit(
    const std::shared_ptr<const protocol::ProjectNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // Presto plans OFFSET n LIMIT m queries as
  // Project(drop row_number column)
  //  -> LocalExchange(1-to-N)
  //    -> Limit(m)
  //      -> LocalExchange(N-to-1)
  //        -> Filter(rowNumber > n)
  //          -> LocalExchange(1-to-N)
  //            -> RowNumberNode
  // Velox supports OFFSET-LIMIT via a single LimitNode(n, m).
  //
  // Detect the pattern above and convert it to:
  // Project(as-is)
  //  -> Limit(n-m)

  // TODO Relax the check to only ensure that no expression is using row_number
  // column.
  auto identityProjections = isIdentityProjection(node);
  if (!identityProjections) {
    return nullptr;
  }

  auto exchangeBeforeProject = isLocalSingleSourceExchange(node->source);
  if (!exchangeBeforeProject || !isRoundRobinPartition(exchangeBeforeProject)) {
    return nullptr;
  }

  auto limit = std::dynamic_pointer_cast<protocol::LimitNode>(
      exchangeBeforeProject->sources[0]);
  if (!limit) {
    return nullptr;
  }

  auto exchangeBeforeLimit = isLocalSingleSourceExchange(limit->source);
  if (!exchangeBeforeLimit) {
    return nullptr;
  }

  auto filter = std::dynamic_pointer_cast<const protocol::FilterNode>(
      exchangeBeforeLimit->sources[0]);
  if (!filter) {
    return nullptr;
  }

  auto exchangeBeforeFilter = isLocalSingleSourceExchange(filter->source);
  if (!exchangeBeforeFilter) {
    return nullptr;
  }

  auto rowNumber = std::dynamic_pointer_cast<const protocol::RowNumberNode>(
      exchangeBeforeFilter->sources[0]);
  if (!rowNumber) {
    return nullptr;
  }

  auto rowNumberVariable = rowNumber->rowNumberVariable;

  auto gt = isGreaterThan(filter->predicate);
  if (gt && equal(gt->arguments[0], rowNumberVariable)) {
    auto offsetExpr = exprConverter_.toVeloxExpr(gt->arguments[1]);
    if (auto offsetConstExpr =
            std::dynamic_pointer_cast<const core::ConstantTypedExpr>(
                offsetExpr)) {
      if (!offsetConstExpr->type()->isBigint()) {
        return nullptr;
      }

      auto offset = offsetConstExpr->value().value<int64_t>();

      // Check that Project node drops row_number column.
      for (const auto& [_, expression] : node->assignments.assignments) {
        if (equal(expression, rowNumberVariable)) {
          return nullptr;
        }
      }

      return std::make_shared<core::ProjectNode>(
          node->id,
          getNames(node->assignments),
          getProjections(exprConverter_, node->assignments),
          std::make_shared<core::LimitNode>(
              limit->id,
              offset,
              limit->count,
              limit->step == protocol::LimitNodeStep::PARTIAL,
              toVeloxQueryPlan(rowNumber->source, tableWriteInfo, taskId)));
    }
  }

  return nullptr;
}

std::shared_ptr<const core::ProjectNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::ProjectNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  if (auto limit = tryConvertOffsetLimit(node, tableWriteInfo, taskId)) {
    return limit;
  }

  return std::make_shared<core::ProjectNode>(
      node->id,
      getNames(node->assignments),
      getProjections(exprConverter_, node->assignments),
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

VectorPtr VeloxQueryPlanConverterBase::evaluateConstantExpression(
    const core::TypedExprPtr& expression) {
  const auto emptyRowVector = BaseVector::create<RowVector>(ROW({}), 1, pool_);
  core::ExecCtx execCtx{pool_, queryCtx_};
  ExprSet exprSet{{expression}, &execCtx};
  EvalCtx context(&execCtx, &exprSet, emptyRowVector.get());

  const SelectivityVector rows{1};
  std::vector<VectorPtr> result(1);
  exprSet.eval(rows, context, result);
  return result[0];
}

std::optional<core::ColumnStatsSpec>
VeloxQueryPlanConverterBase::toColumnStatsSpec(
    const std::shared_ptr<protocol::StatisticAggregations>&
        statisticsAggregation,
    core::AggregationNode::Step step,
    const protocol::PlanNodeId& id,
    const core::PlanNodePtr& sourceVeloxPlan,
    const std::shared_ptr<protocol::TableWriteInfo>& /*tableWriteInfo*/,
    const protocol::TaskId& /*taskId*/) {
  if (statisticsAggregation == nullptr) {
    return std::nullopt;
  }
  const auto outputVariables = statisticsAggregation->outputVariables;
  const auto aggregationMap = statisticsAggregation->aggregations;
  auto groupingVariables = statisticsAggregation->groupingVariables;
  VELOX_CHECK_EQ(
      aggregationMap.size(),
      outputVariables.size(),
      "TableWriterNode's aggregations and outputVariables should be the same size");
  VELOX_CHECK(
      !outputVariables.empty(),
      "TableWriterNode's outputVariables shouldn't be empty");

  std::vector<std::string> aggregateNames;
  std::vector<core::AggregationNode::Aggregate> aggregates;
  toAggregations(outputVariables, aggregationMap, aggregates, aggregateNames);
  const auto aggregationNode = std::make_shared<core::AggregationNode>(
      id,
      step,
      toVeloxExprs(statisticsAggregation->groupingVariables),
      std::vector<core::FieldAccessTypedExprPtr>{},
      aggregateNames,
      aggregates,
      /*ignoreNullKeys=*/false,
      /*noGroupsSpanBatches=*/false,
      sourceVeloxPlan);

  // Sanity checks on aggregation node.
  VELOX_CHECK(!aggregationNode->ignoreNullKeys());
  VELOX_CHECK(!aggregationNode->groupId().has_value());
  VELOX_CHECK(!aggregationNode->isPreGrouped());
  VELOX_CHECK(aggregationNode->globalGroupingSets().empty());
  VELOX_CHECK(!aggregationNode->aggregateNames().empty());
  VELOX_CHECK_EQ(
      aggregationNode->aggregateNames().size(),
      aggregationNode->aggregates().size());
  return core::ColumnStatsSpec{
      aggregationNode->groupingKeys(),
      aggregationNode->step(),
      aggregationNode->aggregateNames(),
      aggregationNode->aggregates()};
}

std::vector<protocol::VariableReferenceExpression>
VeloxQueryPlanConverterBase::generateOutputVariables(
    const std::vector<protocol::VariableReferenceExpression>&
        nonStatisticsOutputVariables,
    const std::shared_ptr<protocol::StatisticAggregations>&
        statisticsAggregation) {
  std::vector<protocol::VariableReferenceExpression> outputVariables;
  outputVariables.insert(
      outputVariables.end(),
      nonStatisticsOutputVariables.begin(),
      nonStatisticsOutputVariables.end());
  if (statisticsAggregation == nullptr) {
    return outputVariables;
  }
  const auto& statisticsOutputVariables =
      statisticsAggregation->outputVariables;
  auto statisticsGroupingVariables = statisticsAggregation->groupingVariables;
  outputVariables.insert(
      outputVariables.end(),
      statisticsGroupingVariables.begin(),
      statisticsGroupingVariables.end());
  for (auto const& variable : statisticsOutputVariables) {
    outputVariables.push_back(variable);
  }
  return outputVariables;
}

void VeloxQueryPlanConverterBase::toAggregations(
    const std::vector<protocol::VariableReferenceExpression>& outputVariables,
    const std::map<
        protocol::VariableReferenceExpression,
        protocol::Aggregation>& aggregationMap,
    std::vector<core::AggregationNode::Aggregate>& aggregates,
    std::vector<std::string>& aggregateNames) {
  aggregateNames.reserve(aggregates.size());
  aggregates.reserve(aggregates.size());
  for (const auto& entry : outputVariables) {
    aggregateNames.emplace_back(entry.name);

    const auto& prestoAggregation = aggregationMap.at(entry);

    core::AggregationNode::Aggregate aggregate;
    aggregate.call = std::dynamic_pointer_cast<const core::CallTypedExpr>(
        exprConverter_.toVeloxExpr(prestoAggregation.call));

    if (const auto signature =
            getSignatureFromFunctionHandle(prestoAggregation.functionHandle)) {
      aggregate.rawInputTypes.reserve(signature->argumentTypes.size());
      for (const auto& argumentType : signature->argumentTypes) {
        aggregate.rawInputTypes.push_back(
            stringToType(argumentType, typeParser_));
      }
    } else if (
        auto sqlFunction =
            std::dynamic_pointer_cast<protocol::SqlFunctionHandle>(
                prestoAggregation.functionHandle)) {
      parseSqlFunctionHandle(sqlFunction, aggregate.rawInputTypes, typeParser_);
    } else {
      VELOX_USER_FAIL(
          "Unsupported aggregate function handle: {}",
          toJsonString(prestoAggregation.functionHandle));
    }

    aggregate.distinct = prestoAggregation.distinct;

    if (prestoAggregation.mask != nullptr) {
      aggregate.mask = exprConverter_.toVeloxExpr(prestoAggregation.mask);
    }

    if (prestoAggregation.orderBy != nullptr) {
      for (const auto& [variable, sortOrder] :
           prestoAggregation.orderBy->orderBy) {
        aggregate.sortingKeys.emplace_back(
            exprConverter_.toVeloxExpr(variable));
        aggregate.sortingOrders.emplace_back(toVeloxSortOrder(sortOrder));
      }
    }

    aggregates.emplace_back(aggregate);
  }
}

std::shared_ptr<const core::ValuesNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::ValuesNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& /*tableWriteInfo*/,
    const protocol::TaskId& /*taskId*/) {
  auto rowType = toRowType(node->outputVariables, typeParser_);
  vector_size_t numRows = node->rows.size();
  const auto numColumns = rowType->size();
  std::vector<VectorPtr> vectors;
  vectors.reserve(numColumns);

  for (int i = 0; i < numColumns; ++i) {
    auto base = BaseVector::create(rowType->childAt(i), numRows, pool_);
    vectors.emplace_back(base);
  }

  const auto rowVector = std::make_shared<RowVector>(
      pool_, rowType, BufferPtr(), numRows, std::move(vectors), 0);

  for (int row = 0; row < numRows; ++row) {
    for (int column = 0; column < numColumns; ++column) {
      auto expr = exprConverter_.toVeloxExpr(node->rows[row][column]);

      if (const auto constantExpr =
              std::dynamic_pointer_cast<const core::ConstantTypedExpr>(expr)) {
        if (!constantExpr->hasValueVector()) {
          setCellFromVariant(rowVector, row, column, constantExpr->value());
        } else {
          const auto& columnVector = rowVector->childAt(column);
          columnVector->copy(constantExpr->valueVector().get(), row, 0, 1);
        }
      } else {
        // Evaluate the expression.
        auto value = evaluateConstantExpression(expr);

        const auto& columnVector = rowVector->childAt(column);
        columnVector->copy(value.get(), row, 0, 1);
      }
    }
  }

  return std::make_shared<core::ValuesNode>(node->id, std::vector{rowVector});
}

std::shared_ptr<const core::TableScanNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::TableScanNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& /*tableWriteInfo*/,
    const protocol::TaskId& /*taskId*/) {
  auto rowType = toRowType(node->outputVariables, typeParser_);
  velox::connector::ColumnHandleMap assignments;
  for (const auto& [variable, columnHandle] : node->assignments) {
    assignments.emplace(
        variable.name, toColumnHandle(columnHandle.get(), typeParser_));
  }
  auto connectorTableHandle = toConnectorTableHandle(
      node->table, node->assignments, exprConverter_, typeParser_);
  return std::make_shared<core::TableScanNode>(
      node->id, rowType, connectorTableHandle, assignments);
}

std::vector<core::FieldAccessTypedExprPtr>
VeloxQueryPlanConverterBase::toVeloxExprs(
    const std::vector<protocol::VariableReferenceExpression>& variables) {
  std::vector<core::FieldAccessTypedExprPtr> fields;
  fields.reserve(variables.size());
  for (const auto& variable : variables) {
    fields.emplace_back(exprConverter_.toVeloxExpr(variable));
  }
  return fields;
}

std::shared_ptr<const core::AggregationNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::AggregationNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<std::string> aggregateNames;
  std::vector<core::AggregationNode::Aggregate> aggregates;

  // Use aggregationOutputs (Java's LinkedHashMap insertion order) when sent by
  // the coordinator. Iterating node->aggregations directly is unsafe because
  // protocol::Map = std::map<VRE, ...> sorts by variable name, which can
  // diverge from Java's order and shift channel positions at exchange
  // operators (see prestodb/presto#27902). Fall back to map iteration only
  // for backward compatibility with older coordinators that don't send the
  // field (aggregationOutputs is Optional<> in the protocol).
  std::vector<protocol::VariableReferenceExpression> outputVariables;
  if (node->aggregationOutputs != nullptr &&
      !node->aggregationOutputs->empty()) {
    outputVariables = *node->aggregationOutputs;
  } else {
    for (const auto& [variable, _] : node->aggregations) {
      outputVariables.push_back(variable);
    }
  }
  toAggregations(
      outputVariables, node->aggregations, aggregates, aggregateNames);

  core::AggregationNode::Step step;
  switch (node->step) {
    case protocol::AggregationNodeStep::PARTIAL:
      step = core::AggregationNode::Step::kPartial;
      break;
    case protocol::AggregationNodeStep::FINAL:
      step = core::AggregationNode::Step::kFinal;
      break;
    case protocol::AggregationNodeStep::INTERMEDIATE:
      step = core::AggregationNode::Step::kIntermediate;
      break;
    case protocol::AggregationNodeStep::SINGLE:
      step = core::AggregationNode::Step::kSingle;
      break;
    default:
      VELOX_UNSUPPORTED("Unsupported aggregation step");
  }

  const bool streamable = !node->preGroupedVariables.empty() &&
      node->groupingSets.groupingSetCount == 1 &&
      node->groupingSets.globalGroupingSets.empty();

  // groupIdField and globalGroupingSets are required for producing default
  // output rows for global grouping sets when there are no input rows.
  // Global grouping sets can be present without groupIdField in Final
  // aggregations. But the default output is generated only for Single and
  // Partial aggregations. Set both fields only when required for the
  // aggregation.
  std::optional<core::FieldAccessTypedExprPtr> groupIdField;
  std::vector<vector_size_t> globalGroupingSets;
  if (node->groupIdVariable && !node->groupingSets.globalGroupingSets.empty()) {
    groupIdField = toVeloxExprs({*node->groupIdVariable})[0];
    globalGroupingSets = node->groupingSets.globalGroupingSets;
  }

  return std::make_shared<core::AggregationNode>(
      node->id,
      step,
      toVeloxExprs(node->groupingSets.groupingKeys),
      streamable ? toVeloxExprs(node->preGroupedVariables)
                 : std::vector<core::FieldAccessTypedExprPtr>{},
      aggregateNames,
      aggregates,
      globalGroupingSets,
      groupIdField,
      /*ignoreNullKeys=*/false,
      /*noGroupsSpanBatches=*/false,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::GroupIdNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::GroupIdNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // protocol::GroupIdNode.groupingSets uses output names for the grouping
  // keys. protocol::GroupIdNode.groupingColumns maps output name of a
  // grouping key to its input name.

  // Example:
  //  - GroupId[[orderstatus], [orderpriority]] =>
  //  [orderstatus$gid:varchar(1), orderpriority$gid:varchar(15),
  //  orderkey:bigint, groupid:bigint]
  //      orderstatus$gid := orderstatus (10:20)
  //      orderpriority$gid := orderpriority (10:35)
  //
  //  Here, groupingSets = [[orderstatus$gid], [orderpriority$gid]]
  //    and groupingColumns = [orderstatus$gid => orderstatus,
  //    orderpriority$gid
  //    => orderpriority]

  // core::GroupIdNode.groupingSets is defined using output field names.
  // core::GroupIdNode.groupingKeys maps output name of a
  // grouping key to the corresponding input field.

  std::vector<std::vector<std::string>> groupingSets;
  groupingSets.reserve(node->groupingSets.size());
  for (const auto& groupingSet : node->groupingSets) {
    std::vector<std::string> groupingKeys;
    groupingKeys.reserve(groupingSet.size());
    // Use the output key name in the GroupingSet as there could be
    // multiple output keys mapping to the same input column.
    for (const auto& groupingKey : groupingSet) {
      groupingKeys.emplace_back(groupingKey.name);
    }
    groupingSets.emplace_back(std::move(groupingKeys));
  }

  std::vector<core::GroupIdNode::GroupingKeyInfo> groupingKeys;
  groupingKeys.reserve(node->groupingColumns.size());
  for (const auto& [output, input] : node->groupingColumns) {
    groupingKeys.emplace_back(
        core::GroupIdNode::GroupingKeyInfo{
            output.name, exprConverter_.toVeloxExpr(input)});
  }

  return std::make_shared<core::GroupIdNode>(
      node->id,
      std::move(groupingSets),
      std::move(groupingKeys),
      toVeloxExprs(node->aggregationArguments),
      node->groupIdVariable.name,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::PlanNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::DistinctLimitNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // Convert to Limit(Aggregation)
  return std::make_shared<core::LimitNode>(
      // Make sure to use unique plan node IDs.
      fmt::format("{}.limit", node->id),
      0,
      node->limit,
      node->partial,
      std::make_shared<core::AggregationNode>(
          // Use the ID of the DistinctLimit plan node here to propagate the
          // stats.
          node->id,
          core::AggregationNode::Step::kSingle,
          toVeloxExprs(node->distinctVariables),
          std::vector<core::FieldAccessTypedExprPtr>{},
          /*aggregateNames=*/std::vector<std::string>{},
          /*aggregates=*/std::vector<core::AggregationNode::Aggregate>{},
          /*ignoreNullKeys=*/false,
          /*noGroupsSpanBatches=*/false,
          toVeloxQueryPlan(node->source, tableWriteInfo, taskId)));
}

namespace {
core::JoinType toJoinType(protocol::JoinType type) {
  switch (type) {
    case protocol::JoinType::INNER:
      return core::JoinType::kInner;
    case protocol::JoinType::LEFT:
      return core::JoinType::kLeft;
    case protocol::JoinType::RIGHT:
      return core::JoinType::kRight;
    case protocol::JoinType::FULL:
      return core::JoinType::kFull;
    case protocol::JoinType::SOURCE_OUTER:
      return core::JoinType::kLeft;
  }

  VELOX_UNSUPPORTED("Unknown join type");
}

core::JoinType toJoinType(protocol::SpatialJoinType type) {
  switch (type) {
    case protocol::SpatialJoinType::INNER:
      return core::JoinType::kInner;
    case protocol::SpatialJoinType::LEFT:
      return core::JoinType::kLeft;
  }

  VELOX_UNSUPPORTED("Unknown spatial join type");
}
} // namespace

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::JoinNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  auto joinType = toJoinType(node->type);
  if (node->criteria.empty()) {
    const bool isNestedJoinType = core::isInnerJoin(joinType) ||
        core::isLeftJoin(joinType) || core::isRightJoin(joinType) ||
        core::isFullJoin(joinType);
    if (isNestedJoinType) {
      return std::make_shared<core::NestedLoopJoinNode>(
          node->id,
          joinType,
          node->filter ? exprConverter_.toVeloxExpr(*node->filter) : nullptr,
          toVeloxQueryPlan(node->left, tableWriteInfo, taskId),
          toVeloxQueryPlan(node->right, tableWriteInfo, taskId),
          toRowType(node->outputVariables, typeParser_));
    }
    VELOX_UNSUPPORTED(
        "JoinNode has empty criteria that cannot be "
        "satisfied by NestedJoinNode or HashJoinNode");
  }

  std::vector<core::FieldAccessTypedExprPtr> leftKeys;
  std::vector<core::FieldAccessTypedExprPtr> rightKeys;

  leftKeys.reserve(node->criteria.size());
  rightKeys.reserve(node->criteria.size());
  for (const auto& [left, right] : node->criteria) {
    leftKeys.emplace_back(exprConverter_.toVeloxExpr(left));
    rightKeys.emplace_back(exprConverter_.toVeloxExpr(right));
  }

  return std::make_shared<core::HashJoinNode>(
      node->id,
      joinType,
      false,
      leftKeys,
      rightKeys,
      node->filter ? exprConverter_.toVeloxExpr(*node->filter) : nullptr,
      toVeloxQueryPlan(node->left, tableWriteInfo, taskId),
      toVeloxQueryPlan(node->right, tableWriteInfo, taskId),
      toRowType(node->outputVariables, typeParser_),
      useCachedHashTable(*node));
}

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::SemiJoinNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> leftKeys;
  std::vector<core::FieldAccessTypedExprPtr> rightKeys;

  leftKeys.push_back(exprConverter_.toVeloxExpr(node->sourceJoinVariable));
  rightKeys.push_back(
      exprConverter_.toVeloxExpr(node->filteringSourceJoinVariable));

  auto left = toVeloxQueryPlan(node->source, tableWriteInfo, taskId);
  auto right = toVeloxQueryPlan(node->filteringSource, tableWriteInfo, taskId);

  std::vector<std::string> outputNames = left->outputType()->names();
  outputNames.push_back(node->semiJoinOutput.name);
  std::vector<TypePtr> outputTypes = left->outputType()->children();
  outputTypes.push_back(BOOLEAN());

  return std::make_shared<core::HashJoinNode>(
      node->id,
      core::JoinType::kLeftSemiProject,
      /*nullAware=*/true,
      leftKeys,
      rightKeys,
      /*filter=*/nullptr,
      left,
      right,
      ROW(std::move(outputNames), std::move(outputTypes)),
      useCachedHashTable(*node));
}

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::SpatialJoinNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  auto joinType = toJoinType(node->type);
  std::optional<core::FieldAccessTypedExprPtr> radiusVariable = std::nullopt;
  if (node->radiusVariable) {
    radiusVariable = exprConverter_.toVeloxExpr(*node->radiusVariable);
  }

  if (SessionProperties::instance()->useVeloxGeospatialJoin()) {
    return std::make_shared<core::SpatialJoinNode>(
        node->id,
        joinType,
        exprConverter_.toVeloxExpr(node->filter),
        exprConverter_.toVeloxExpr(node->probeGeometryVariable),
        exprConverter_.toVeloxExpr(node->buildGeometryVariable),
        radiusVariable,
        toVeloxQueryPlan(node->left, tableWriteInfo, taskId),
        toVeloxQueryPlan(node->right, tableWriteInfo, taskId),
        toRowType(node->outputVariables, typeParser_));
  }
  return std::make_shared<core::NestedLoopJoinNode>(
      node->id,
      joinType,
      exprConverter_.toVeloxExpr(node->filter),
      toVeloxQueryPlan(node->left, tableWriteInfo, taskId),
      toVeloxQueryPlan(node->right, tableWriteInfo, taskId),
      toRowType(node->outputVariables, typeParser_));
}

std::shared_ptr<const core::IndexLookupJoinNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::IndexJoinNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  VELOX_USER_CHECK(
      node->type == protocol::JoinType::INNER ||
          node->type == protocol::JoinType::SOURCE_OUTER,
      "Unsupported index lookup join type.");

  std::vector<core::FieldAccessTypedExprPtr> leftKeys;
  std::vector<core::FieldAccessTypedExprPtr> rightKeys;

  leftKeys.reserve(node->criteria.size());
  rightKeys.reserve(node->criteria.size());
  for (const auto& clause : node->criteria) {
    leftKeys.emplace_back(exprConverter_.toVeloxExpr(clause.left));
    rightKeys.emplace_back(exprConverter_.toVeloxExpr(clause.right));
  }

  const auto left = toVeloxQueryPlan(node->probeSource, tableWriteInfo, taskId);
  auto right = toVeloxQueryPlan(node->indexSource, tableWriteInfo, taskId);

  // The index source is normally an IndexSourceNode which converts to a
  // TableScanNode. However, IndexJoinOptimizer may insert a FilterNode between
  // IndexJoinNode and IndexSourceNode when there are non-domain-expressible
  // predicates on the index side (e.g., LIKE, complex expressions). Connectors
  // may absorb this FilterNode via ConnectorPlanOptimizer before it reaches
  // native plan conversion. If not absorbed, we unwrap it here and merge the
  // filter into the join's remaining filter.
  core::TypedExprPtr indexSourceFilter;
  if (auto filterNode =
          std::dynamic_pointer_cast<const core::FilterNode>(right)) {
    indexSourceFilter = filterNode->filter();
    right = filterNode->sources()[0];
  }

  std::vector<core::IndexLookupConditionPtr> joinConditionPtrs{};
  std::vector<core::TypedExprPtr> unsupportedConditions{};
  if (node->filter) {
    parseIndexLookupCondition(
        *node->filter,
        node->lookupVariables,
        exprConverter_,
        /*acceptConstant=*/false,
        joinConditionPtrs,
        unsupportedConditions);
  }

  // If a FilterNode was unwrapped from the index source, add it to
  // unsupported conditions so it becomes part of the join's remaining filter.
  if (indexSourceFilter) {
    unsupportedConditions.push_back(indexSourceFilter);
  }

  // Combine unsupported conditions into a single filter using AND
  core::TypedExprPtr joinFilter;
  if (!unsupportedConditions.empty()) {
    if (unsupportedConditions.size() == 1) {
      joinFilter = unsupportedConditions[0];
    } else {
      joinFilter = std::make_shared<core::CallTypedExpr>(
          BOOLEAN(), unsupportedConditions, "and");
    }
  }

  return std::make_shared<core::IndexLookupJoinNode>(
      node->id,
      toJoinType(node->type),
      leftKeys,
      rightKeys,
      joinConditionPtrs,
      joinFilter,
      false,
      left,
      std::dynamic_pointer_cast<const core::TableScanNode>(right),
      type::concatRowTypes({left->outputType(), right->outputType()}));
}

std::shared_ptr<const core::TableScanNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::IndexSourceNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  VELOX_CHECK_NOT_NULL(node);
  auto rowType = toRowType(node->outputVariables, typeParser_);
  connector::ColumnHandleMap assignments;
  for (const auto& [variable, columnHandle] : node->assignments) {
    assignments.emplace(
        variable.name, toColumnHandle(columnHandle.get(), typeParser_));
  }

  auto connectorTableHandle = toConnectorTableHandleForIndexSource(
      node->tableHandle, node->indexHandle, exprConverter_, typeParser_);

  return std::make_shared<core::TableScanNode>(
      node->id, rowType, connectorTableHandle, assignments);
}

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::MarkDistinctNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  return std::make_shared<core::MarkDistinctNode>(
      node->id,
      node->markerVariable.name,
      toVeloxExprs(node->distinctVariables),
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::MergeJoinNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  auto joinType = toJoinType(node->type);

  std::vector<core::FieldAccessTypedExprPtr> leftKeys;
  std::vector<core::FieldAccessTypedExprPtr> rightKeys;

  leftKeys.reserve(node->criteria.size());
  rightKeys.reserve(node->criteria.size());
  for (const auto& [left, right] : node->criteria) {
    leftKeys.emplace_back(exprConverter_.toVeloxExpr(left));
    rightKeys.emplace_back(exprConverter_.toVeloxExpr(right));
  }

  return std::make_shared<core::MergeJoinNode>(
      node->id,
      joinType,
      leftKeys,
      rightKeys,
      node->filter ? exprConverter_.toVeloxExpr(*node->filter) : nullptr,
      toVeloxQueryPlan(node->left, tableWriteInfo, taskId),
      toVeloxQueryPlan(node->right, tableWriteInfo, taskId),
      toRowType(node->outputVariables, typeParser_));
}

std::shared_ptr<const core::TopNNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::TopNNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> sortingKeys;
  std::vector<core::SortOrder> sortingOrders;
  sortingKeys.reserve(node->orderingScheme.orderBy.size());
  sortingOrders.reserve(node->orderingScheme.orderBy.size());
  for (const auto& [variable, sortOrder] : node->orderingScheme.orderBy) {
    sortingKeys.emplace_back(exprConverter_.toVeloxExpr(variable));
    sortingOrders.emplace_back(toVeloxSortOrder(sortOrder));
  }
  return std::make_shared<core::TopNNode>(
      node->id,
      sortingKeys,
      sortingOrders,
      node->count,
      node->step == protocol::Step::PARTIAL,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::LimitNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::LimitNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  return std::make_shared<core::LimitNode>(
      node->id,
      0,
      node->count,
      node->step == protocol::LimitNodeStep::PARTIAL,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::OrderByNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::SortNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> sortingKeys;
  std::vector<core::SortOrder> sortingOrders;
  for (const auto& [variable, sortOrder] : node->orderingScheme.orderBy) {
    sortingKeys.emplace_back(exprConverter_.toVeloxExpr(variable));
    sortingOrders.emplace_back(toVeloxSortOrder(sortOrder));
  }

  return std::make_shared<core::OrderByNode>(
      node->id,
      sortingKeys,
      sortingOrders,
      node->isPartial,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

namespace {

// Returns the names of the target table columns carrying a NOT NULL
// constraint, in the form core::InsertTableHandle::notNullColumns() and the
// TableWriter operator match against.
//
// 'sourceVariables' and 'targetTableColumnNames' are parallel: the value of
// 'sourceVariables[i]' is written to target table column
// 'targetTableColumnNames[i]'. 'notNullSourceVariables' names the constrained
// columns by source variable and holds no duplicates, whereas the same source
// variable can occupy several positions of 'sourceVariables' - the planner
// collapses identical projections, so 'INSERT INTO t (c1, c2) SELECT x, x'
// writes one variable to two columns. Every position a constrained variable
// occupies contributes its target table column name to the result.
//
// Raises a system error if a constrained source variable is absent from
// 'sourceVariables', since enforcement for that column would otherwise be
// dropped silently.
folly::F14FastSet<std::string> toNotNullColumnNames(
    const protocol::List<protocol::VariableReferenceExpression>&
        notNullSourceVariables,
    const protocol::List<protocol::VariableReferenceExpression>&
        sourceVariables,
    const protocol::List<protocol::String>& targetTableColumnNames) {
  VELOX_CHECK_EQ(
      sourceVariables.size(),
      targetTableColumnNames.size(),
      "TableWriter source variables and target table column names must have the same size");

  folly::F14FastSet<std::string> notNullTargetTableColumnNames;
  if (notNullSourceVariables.empty()) {
    return notNullTargetTableColumnNames;
  }

  // A source variable can feed more than one target table column, so keep every
  // target table column name it is written to. The views are into the plan
  // node, which outlives this call.
  folly::F14FastMap<std::string_view, std::vector<std::string_view>>
      targetTableColumnNamesBySourceVariable;
  targetTableColumnNamesBySourceVariable.reserve(sourceVariables.size());
  for (size_t i = 0; i < sourceVariables.size(); ++i) {
    targetTableColumnNamesBySourceVariable[sourceVariables[i].name].push_back(
        targetTableColumnNames[i]);
  }

  notNullTargetTableColumnNames.reserve(notNullSourceVariables.size());
  for (const auto& variable : notNullSourceVariables) {
    const auto it = targetTableColumnNamesBySourceVariable.find(variable.name);
    // The planner derives notNullColumnVariables from the same list as the
    // TableWriter source variables, so a miss is an inconsistent plan from the
    // coordinator rather than bad user input. Fail loudly instead of dropping
    // the constraint silently.
    VELOX_CHECK(
        it != targetTableColumnNamesBySourceVariable.end(),
        "NOT NULL column variable is not among the TableWriter source variables: {}",
        variable.name);
    for (const auto& targetTableColumnName : it->second) {
      notNullTargetTableColumnNames.emplace(targetTableColumnName);
    }
  }
  return notNullTargetTableColumnNames;
}

// Resolves the partition-overwrite behavior Velox requires on
// HiveInsertTableHandle from the Hive session properties already carried
// by 'queryCtx', mirroring HiveConfig::insertExistingPartitionsBehavior:
// the session property wins and the default is kError. This copies the
// behavior the legacy Velox constructor used to provide (leave the
// behavior unset and let the writers read the session property): the value
// is decided here, at handle-build time, and passed explicitly. The HiveConfig
// is only the resolver: its connector config supplies the default, while
// the session value comes from the connector session properties. A
// catalog config file default is not consulted, matching how the value
// arrives in a task request. Returns kError when there is no QueryCtx
// (tests and sidecar conversion) or no session properties for the
// catalog.
connector::hive::HiveConfig::InsertExistingPartitionsBehavior
resolveInsertExistingPartitionsBehavior(
    const core::QueryCtx* queryCtx,
    const std::string& connectorId) {
  constexpr auto kDefaultBehavior =
      connector::hive::HiveConfig::InsertExistingPartitionsBehavior::kError;
  if (queryCtx == nullptr) {
    return kDefaultBehavior;
  }
  const auto* sessionProperties =
      queryCtx->connectorSessionProperties(connectorId);
  if (sessionProperties == nullptr) {
    return kDefaultBehavior;
  }
  const connector::hive::HiveConfig hiveConfig(
      std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>{}));
  return hiveConfig.insertExistingPartitionsBehavior(sessionProperties);
}

} // namespace

std::shared_ptr<const core::TableWriteNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::TableWriterNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::string connectorId;
  std::shared_ptr<connector::ConnectorInsertTableHandle> connectorInsertHandle;
  if (const auto createHandle =
          std::dynamic_pointer_cast<protocol::CreateHandle>(
              tableWriteInfo->writerTarget)) {
    connectorId = createHandle->handle.connectorId;
    auto& connector =
        getPrestoToVeloxConnector(createHandle->handle.connectorHandle->_type);
    auto veloxHandle = connector.toVeloxInsertTableHandle(
        createHandle.get(),
        typeParser_,
        resolveInsertExistingPartitionsBehavior(queryCtx_, connectorId));
    connectorInsertHandle = std::shared_ptr(std::move(veloxHandle));
  } else if (
      const auto insertHandle =
          std::dynamic_pointer_cast<protocol::InsertHandle>(
              tableWriteInfo->writerTarget)) {
    connectorId = insertHandle->handle.connectorId;
    auto& connector =
        getPrestoToVeloxConnector(insertHandle->handle.connectorHandle->_type);
    auto veloxHandle = connector.toVeloxInsertTableHandle(
        insertHandle.get(),
        typeParser_,
        resolveInsertExistingPartitionsBehavior(queryCtx_, connectorId));
    connectorInsertHandle = std::shared_ptr(std::move(veloxHandle));
  }

  if (!connectorInsertHandle) {
    VELOX_UNSUPPORTED(
        "Unsupported table writer handle: {}",
        toJsonString(tableWriteInfo->writerTarget));
  }

  auto insertTableHandle = std::make_shared<core::InsertTableHandle>(
      connectorId,
      connectorInsertHandle,
      toNotNullColumnNames(
          node->notNullColumnVariables, node->columns, node->columnNames));

  const auto outputType = toRowType(
      generateOutputVariables(
          {node->rowCountVariable,
           node->fragmentVariable,
           node->tableCommitContextVariable},
          node->statisticsAggregation),
      typeParser_);
  const auto sourceVeloxPlan =
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId);
  std::optional<core::ColumnStatsSpec> columnStatsSpec = toColumnStatsSpec(
      node->statisticsAggregation,
      core::AggregationNode::Step::kPartial,
      node->id,
      sourceVeloxPlan,
      tableWriteInfo,
      taskId);
  return std::make_shared<core::TableWriteNode>(
      node->id,
      toRowType(node->columns, typeParser_),
      node->columnNames,
      columnStatsSpec,
      std::move(insertTableHandle),
      node->partitioningScheme != nullptr,
      outputType,
      getCommitStrategy(),
      sourceVeloxPlan);
}

std::shared_ptr<const core::TableWriteNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::CallDistributedProcedureNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  const auto executeProcedureHandle =
      std::dynamic_pointer_cast<protocol::ExecuteProcedureHandle>(
          tableWriteInfo->writerTarget);

  if (!executeProcedureHandle) {
    VELOX_UNSUPPORTED(
        "Unsupported execute procedure handle: {}",
        toJsonString(tableWriteInfo->writerTarget));
  }

  std::string connectorId = executeProcedureHandle->handle.connectorId;
  auto& connector = getPrestoToVeloxConnector(
      executeProcedureHandle->handle.connectorHandle->_type);
  auto veloxHandle = connector.toVeloxInsertTableHandle(
      executeProcedureHandle.get(), typeParser_);
  auto connectorInsertHandle = std::shared_ptr(std::move(veloxHandle));

  if (!connectorInsertHandle) {
    VELOX_UNSUPPORTED(
        "Connector '{}' does not support execute procedure handle of type '{}' for writer target: {}",
        connectorId,
        executeProcedureHandle->handle.connectorHandle->_type,
        toJsonString(tableWriteInfo->writerTarget));
  }

  auto insertTableHandle = std::make_shared<core::InsertTableHandle>(
      connectorId,
      connectorInsertHandle,
      toNotNullColumnNames(
          node->notNullColumnVariables, node->columns, node->columnNames));

  const auto outputType = toRowType(
      generateOutputVariables(
          {node->rowCountVariable,
           node->fragmentVariable,
           node->tableCommitContextVariable},
          nullptr),
      typeParser_);
  const auto sourceVeloxPlan =
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId);

  return std::make_shared<core::TableWriteNode>(
      node->id,
      toRowType(node->columns, typeParser_),
      node->columnNames,
      std::nullopt,
      std::move(insertTableHandle),
      node->partitioningScheme != nullptr,
      outputType,
      getCommitStrategy(),
      sourceVeloxPlan);
}

std::shared_ptr<const core::TableWriteNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::DeleteNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::string connectorId;
  std::shared_ptr<connector::ConnectorInsertTableHandle> connectorInsertHandle;
  if (const auto deleteHandle =
          std::dynamic_pointer_cast<protocol::DeleteHandle>(
              tableWriteInfo->writerTarget)) {
    connectorId = deleteHandle->handle.connectorId;
    auto& connector =
        getPrestoToVeloxConnector(deleteHandle->handle.connectorHandle->_type);
    auto veloxHandle =
        connector.toVeloxInsertTableHandle(deleteHandle.get(), typeParser_);
    connectorInsertHandle = std::shared_ptr(std::move(veloxHandle));
  }

  if (!connectorInsertHandle) {
    VELOX_UNSUPPORTED(
        "Unsupported table writer handle: {}",
        toJsonString(tableWriteInfo->writerTarget));
  }

  auto insertTableHandle = std::make_shared<core::InsertTableHandle>(
      connectorId, connectorInsertHandle, folly::F14FastSet<std::string>{});

  // [ICEBERG-FIX bug 1B]: Build outputType from node->outputVariables
  // — the Java QueryPlanner.plan(Delete) now declares 3 vars
  // (partialrows BIGINT, fragment VARBINARY, commitcontext VARBINARY)
  // mirroring TableWriterNode's named-slot contract. The
  // generator-style construction matches the TableWriter translator
  // at line 1656-1662, so the Velox TableWriteNode's outputType arity
  // is always exactly what the Java planner shipped on the wire via
  // PartitioningScheme.outputLayout. No ProjectNode wrap is needed.
  const auto outputType = toRowType(
      generateOutputVariables(node->outputVariables, nullptr), typeParser_);

  const auto sourceVeloxPlan =
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId);

  // get columns and partition keys from InputDistribution. The Java
  // DeleteNode.inputDistribution field is populated only by partition-aware
  // optimizers and is left as Optional.empty() by the baseline
  // QueryPlanner.plan(Delete). When the field is absent on the wire, fall
  // back to the source plan's output schema so the C++ converter does not
  // throw. Only fail when inputDistribution is present but of an unknown
  // subtype.
  RowTypePtr inputColumns;
  if (node->inputDistribution) {
    const auto inputDistribution =
        std::dynamic_pointer_cast<protocol::BaseInputDistribution>(
            node->inputDistribution);
    if (!inputDistribution) {
      VELOX_UNSUPPORTED(
          "Unsupported input distribution type: {}",
          toJsonString(node->inputDistribution));
    }
    inputColumns = toRowType(inputDistribution->inputVariables, typeParser_);
  } else {
    inputColumns = sourceVeloxPlan->outputType();
  }

  return std::make_shared<core::TableWriteNode>(
      node->id,
      inputColumns,
      inputColumns->names(),
      /*columnStatsSpec=*/std::nullopt,
      std::move(insertTableHandle),
      true, // delete only supported on partitioned tables
      outputType,
      getCommitStrategy(),
      sourceVeloxPlan);
}

std::shared_ptr<const core::TableWriteMergeNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::TableWriterMergeNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  const auto outputType = toRowType(
      generateOutputVariables(
          {node->rowCountVariable,
           node->fragmentVariable,
           node->tableCommitContextVariable},
          node->statisticsAggregation),
      typeParser_);
  const auto sourceVeloxPlan =
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId);
  std::optional<core::ColumnStatsSpec> columnStatsSpec = toColumnStatsSpec(
      node->statisticsAggregation,
      core::AggregationNode::Step::kIntermediate,
      node->id,
      sourceVeloxPlan,
      tableWriteInfo,
      taskId);

  return std::make_shared<core::TableWriteMergeNode>(
      node->id, outputType, columnStatsSpec, sourceVeloxPlan);
}

// Layer 3b: Translate the MergeProcessorNode (per-row INSERT/DELETE fan-out
// stage of an UPDATE/MERGE plan) into the custom Velox plan node that wraps
// `velox::connector::hive::iceberg::IcebergMergeProcessor` (Layer 1) via the
// IcebergMergeProcessorOperator + Translator (Layer 3c).
//
// Input channel layout (set by the upstream projection produced by the
// coordinator, mirroring the OSS Java
// `DeleteAndInsertMergeProcessor.transformPage` contract):
//   0. unique_id        BIGINT       — not consumed
//   1. target_row_id    ROW          — Iceberg row id (passed through)
//   2. merge_row        ROW          — target columns ++ operation ++ case#
//   3. case_number      INTEGER      — not consumed
//   4. is_distinct      BOOLEAN      — not consumed
//
// We derive targetColumnTypes from `targetColumnVariables` (the names alone
// are enough since the variable list is in target-column order) and the
// rowIdType from `targetTableRowIdColumnVariable`. The channel indices for
// rowId and mergeRow are located via name lookup in the source RowType so
// the operator stays independent of the upstream channel layout.
velox::core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::MergeProcessorNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  const auto sourceVeloxPlan =
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId);
  const auto& sourceType = sourceVeloxPlan->outputType();

  // Resolve target column types from the symbol list (positional order is
  // semantic — Java MergeProcessor reads columns in declaration order).
  std::vector<velox::TypePtr> targetColumnTypes;
  targetColumnTypes.reserve(node->targetColumnVariables.size());
  for (const auto& var : node->targetColumnVariables) {
    targetColumnTypes.push_back(stringToType(var.type, typeParser_));
  }

  // Collect the full output column name list from `node->outputs` so the
  // IcebergMergeProcessor emits column names that exactly match the
  // planner-declared output layout, including the trailing operation /
  // rowId / insertFromUpdate columns. Downstream nodes (TableWriter::
  // setTypeMappings) bind by name to these planner-declared identifiers
  // (e.g. "$target_table_row_id") rather than synthetic placeholders.
  // node->outputs is expected to have arity = targetColumnTypes.size() + 3
  // in the order [target cols..., operation, row_id, insert_from_update].
  VELOX_USER_CHECK_EQ(
      node->outputs.size(),
      node->targetColumnVariables.size() + 3,
      "MergeProcessorNode outputs arity ({}) must equal "
      "targetColumnVariables.size() + 3 ({})",
      node->outputs.size(),
      node->targetColumnVariables.size() + 3);
  std::vector<std::string> outputColumnNames;
  outputColumnNames.reserve(node->outputs.size());
  for (const auto& var : node->outputs) {
    outputColumnNames.push_back(var.name);
  }

  // RowId type from the dedicated row-id variable.
  velox::TypePtr rowIdType =
      stringToType(node->targetTableRowIdColumnVariable.type, typeParser_);

  // Resolve channel indices by variable name in the source output. If the
  // upstream projection didn't expose these names, the IcebergMergeProcessor
  // can't run — fail loudly here rather than producing a corrupt result.
  const auto targetRowIdChannel =
      sourceType->getChildIdx(node->targetTableRowIdColumnVariable.name);
  const auto mergeRowChannel =
      sourceType->getChildIdx(node->mergeRowVariable.name);

  return std::make_shared<presto::operators::IcebergMergeProcessorNode>(
      node->id,
      std::move(targetColumnTypes),
      std::move(outputColumnNames),
      std::move(rowIdType),
      targetRowIdChannel,
      mergeRowChannel,
      sourceVeloxPlan);
}

// Layer 3b stub: commit-side `MergeWriterNode`.
//
// Scope of remaining work to make UPDATE/MERGE flow end-to-end, in
// dependency order:
//
//   (A) Protocol struct generation for IcebergMergeTableHandle. The OSS
//       Java source (presto-iceberg/.../IcebergMergeTableHandle.java)
//       has the 3-field shape:
//           IcebergTableHandle      tableHandle
//           IcebergInsertTableHandle insertTableHandle
//           Map<Integer, PrestoIcebergPartitionSpec> partitionSpecs
//       Today the iceberg presto_protocol .h/.cpp do NOT define this
//       struct — Layer 3b's regen of iceberg files was reverted because
//       it surfaced a pre-existing missing-file bug
//       (IcebergDeleteTableHandle.java doesn't exist on disk; the
//       struct fields live in special/IcebergDeleteTableHandle.hpp.inc
//       instead). Until that's resolved (either by stubbing the .java,
//       making regen tolerate missing files, or hand-injecting the
//       IcebergMergeTableHandle struct via a new .hpp.inc + manual edit
//       of the generated .cpp), the IcebergMergeTableHandle C++ type
//       does not exist.
//
//   (B) Protocol dispatch for ConnectorMergeTableHandle. Today the core
//       presto_protocol_core.cpp `from_json` for ConnectorMergeTableHandle
//       hard-throws "no abstract type ConnectorMergeTableHandle" because
//       no connector has registered a MergeTableHandle. Wiring this
//       requires:
//         - Adding a `ConnectorMergeTableHandleType` slot to the
//           `ConnectorProtocolTemplate` in core/ConnectorProtocol.h
//           (template parameter expansion).
//         - Filling that slot in the `IcebergConnectorProtocol` template
//           instantiation in connector/iceberg/IcebergConnectorProtocol.h
//           with IcebergMergeTableHandle from (A).
//         - Replacing the throw in core/presto_protocol_core.cpp with a
//           getConnectorProtocol(type).from_json(...) routing.
//       This is the largest surface — it touches OSS infra used by ALL
//       connectors, not just iceberg.
//
//   (C) New PrestoToVeloxConnector::toVeloxInsertTableHandle overload
//       taking `const protocol::MergeHandle*`:
//         - Add as virtual returning `{}` in base
//           main/connectors/PrestoToVeloxConnector.h (alongside the
//           existing CreateHandle / InsertHandle / DeleteHandle /
//           ExecuteProcedureHandle overloads).
//         - Override in IcebergPrestoToVeloxConnector to build an
//           IcebergInsertTableHandle with WriteKind::kMerge from the
//           insertTableHandle field of the IcebergMergeTableHandle that
//           (A)+(B) materialized.
//
//   (D) Replace this stub with the actual translator:
//         1. Look up connectorId from
//            `node->target.mergeHandle->tableHandle.connectorId`.
//         2. Call the new (C) overload with `node->target.mergeHandle.get()`
//            to get the ConnectorInsertTableHandle.
//         3. Wrap in `core::InsertTableHandle`.
//         4. Build a `core::TableWriteNode` similar to the existing
//            TableWriterNode translator (rowCount/fragment/commitContext
//            output columns, partitioned=true, commit strategy).
//
//   (E) Flip `native_update_merge_enabled` default from false → true in
//       SystemSessionProperties.java once (A)-(D) are landed and tested
//       against a coordinator.
//
// Why this stub instead of attempting the wiring now: (A)+(B) touch core
// OSS protocol infrastructure that affects every connector. Without a
// coordinator → worker test loop to catch a misrouted ConnectorXxxHandle
// dispatch, a single mistake takes the cluster offline. Fail-fast here
// is the friendlier surface than a worker crash with "Unknown plan node
// type .MergeWriterNode".
velox::core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::MergeWriterNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // 1. Unwrap MergeHandle from the node's target and dispatch to the
  //    connector for the per-connector InsertTableHandle build (which
  //    yields IcebergInsertTableHandle with WriteKind::kMerge for iceberg).
  VELOX_USER_CHECK_NOT_NULL(
      node->target.mergeHandle,
      "MergeWriterNode target is missing mergeHandle");
  const std::string connectorId =
      node->target.mergeHandle->tableHandle.connectorId;
  auto& connector = getPrestoToVeloxConnector(
      node->target.mergeHandle->connectorMergeTableHandle->_type);
  auto veloxHandle = connector.toVeloxInsertTableHandle(
      node->target.mergeHandle.get(), typeParser_);
  if (!veloxHandle) {
    VELOX_UNSUPPORTED(
        "Connector {} did not produce an InsertTableHandle for "
        "MergeWriterNode (the toVeloxInsertTableHandle(MergeHandle*) "
        "override may be missing).",
        connectorId);
  }
  auto insertTableHandle = std::make_shared<core::InsertTableHandle>(
      connectorId,
      std::shared_ptr(std::move(veloxHandle)),
      folly::F14FastSet<std::string>{});

  // 2. Translate source plan. The source is the IcebergMergeProcessorNode
  //    (Layer 3c) when the upstream pipeline went through the
  //    DeleteAndInsertMergeProcessor port; the rows on the wire already
  //    have the [target cols..., operation, row_id, insert_from_update]
  //    layout that IcebergMergeSink expects.
  const auto sourceVeloxPlan =
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId);

  // 2b. Rename the source's positional output names
  //     (c0..cN-1, operation, row_id, insert_from_update — emitted by
  //     IcebergMergeProcessor::buildOutputType and mirrored by
  //     IcebergMergeProcessorNode) to the planner-declared names from
  //     mergeProcessorProjectedVariables. Velox's TableWriteNode ctor
  //     resolves inputColumns->names() against the source's outputType
  //     names; without this rename the writer reports
  //     "Field not found: <planner_name>. Available fields are:
  //     c0, c1, operation, row_id, insert_from_update."
  //     This is symmetric with the output-side rename ProjectNode below
  //     (step 5).
  const auto& srcType = sourceVeloxPlan->outputType();
  if (srcType->size() != node->mergeProcessorProjectedVariables.size()) {
    VELOX_UNSUPPORTED(
        "MergeWriterNode source arity ({}) does not match "
        "mergeProcessorProjectedVariables ({}). Source: {}. "
        "ProjectedVariables: {}.",
        srcType->size(),
        node->mergeProcessorProjectedVariables.size(),
        srcType->toString(),
        toRowType(node->mergeProcessorProjectedVariables, typeParser_)
            ->toString());
  }
  std::vector<std::string> renameNames;
  std::vector<velox::core::TypedExprPtr> renameExprs;
  renameNames.reserve(srcType->size());
  renameExprs.reserve(srcType->size());
  for (size_t i = 0; i < srcType->size(); ++i) {
    renameNames.push_back(node->mergeProcessorProjectedVariables[i].name);
    renameExprs.push_back(
        std::make_shared<velox::core::FieldAccessTypedExpr>(
            srcType->childAt(i), srcType->nameOf(i)));
  }
  const auto renamedSource = std::make_shared<velox::core::ProjectNode>(
      fmt::format("{}.rename", node->id),
      std::move(renameNames),
      std::move(renameExprs),
      sourceVeloxPlan);

  // 3. Input column descriptors. Use the
  //    mergeProcessorProjectedVariables — the canonical "what the writer
  //    is responsible for persisting" list as resolved by the planner.
  const auto inputColumns =
      toRowType(node->mergeProcessorProjectedVariables, typeParser_);

  // 4. Output schema. Velox's `core::TableWriteNode` ctor validates the
  //    output type against an internal expectation hard-coded as
  //    ROW<rows BIGINT, fragments VARBINARY, commitcontext VARBINARY>.
  //    MergeWriterNode.outputs from the coordinator carries upstream
  //    partial-stats names ("partialrows", "fragment") with only 2 cols
  //    — passing those triggers an outputType mismatch in Velox. Construct
  //    the standard 3-col commit-stats RowType directly to satisfy
  //    Velox's invariant. The coordinator-side TableFinishNode that wraps
  //    MergeWriterNode reads these by position, so the column NAMES don't
  //    affect correctness (only types + arity).
  const auto outputType = velox::ROW(
      {"rows", "fragments", "commitcontext"},
      {velox::BIGINT(), velox::VARBINARY(), velox::VARBINARY()});

  auto writeNode = std::make_shared<core::TableWriteNode>(
      node->id,
      inputColumns,
      inputColumns->names(),
      /*columnStatsSpec=*/std::nullopt,
      std::move(insertTableHandle),
      /*hasPartitioningScheme=*/true,
      outputType,
      getCommitStrategy(),
      renamedSource);

  // 5. Alias TableWriteNode's Velox-mandated output names
  //    (rows/fragments/commitcontext) to whatever MergeWriterNode.outputs
  //    declares on the coordinator side (typically partialrows/fragment).
  //    Downstream nodes (e.g. TableFinishNode in the coordinator plan, or
  //    intermediate aggregation in the worker plan) look these up by NAME,
  //    so we wrap the writer in a ProjectNode that renames the first N
  //    columns to match the planner-declared variables.
  //    [ICEBERG-FIX bug 7]: ALWAYS preserve the 3rd (commitcontext)
  //    column even when MergeWriterNode.outputs declares only 2 — the
  //    coordinator-side TableFinishOperator reads channel index 2
  //    unconditionally to deserialize the commit-context JSON, and
  //    dropping it triggers ArrayIndexOutOfBoundsException there.
  if (node->outputs.empty()) {
    return writeNode;
  }
  std::vector<std::string> projNames;
  std::vector<velox::core::TypedExprPtr> projExprs;
  const auto& twNames = outputType->names();
  const auto projArity = std::max<size_t>(node->outputs.size(), 3);
  projNames.reserve(projArity);
  projExprs.reserve(projArity);
  for (size_t i = 0; i < node->outputs.size(); ++i) {
    const auto& outVar = node->outputs[i];
    if (i >= twNames.size()) {
      VELOX_UNSUPPORTED(
          "MergeWriterNode declares more output variables ({}) than "
          "TableWriteNode produces ({}).",
          node->outputs.size(),
          twNames.size());
    }
    projNames.push_back(outVar.name);
    projExprs.push_back(
        std::make_shared<velox::core::FieldAccessTypedExpr>(
            outputType->childAt(i), twNames[i]));
  }
  // Append remaining commit-stats columns (typically the trailing
  // `commitcontext`) under their Velox names so downstream
  // channel-by-index reads still work.
  for (size_t i = node->outputs.size(); i < twNames.size(); ++i) {
    projNames.push_back(twNames[i]);
    projExprs.push_back(
        std::make_shared<velox::core::FieldAccessTypedExpr>(
            outputType->childAt(i), twNames[i]));
  }
  return std::make_shared<velox::core::ProjectNode>(
      fmt::format("{}.proj", node->id),
      std::move(projNames),
      std::move(projExprs),
      writeNode);
}

// Layer 3b stub: legacy `UpdateNode` path (older than MERGE in OSS prestodb).
// We don't translate it directly — the modern path is for the coordinator to
// rewrite UPDATE into MergeWriterNode + MergeProcessorNode. If we hit this
// node on the worker, it means the coordinator didn't perform that rewrite.
velox::core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::UpdateNode>& /*node*/,
    const std::shared_ptr<protocol::TableWriteInfo>& /*tableWriteInfo*/,
    const protocol::TaskId& /*taskId*/) {
  // [ICEBERG-FIX]: With native_update_merge_enabled=true on the
  // coordinator, QueryPlanner.plan(Update) now emits a MergeWriterNode +
  // MergeProcessorNode pair instead of an UpdateNode. Reaching this stub
  // means either (a) native_update_merge_enabled is false, or (b) the
  // coordinator-side rewrite failed silently and shipped a raw UpdateNode.
  // Both are bugs at this point; surface a clearer message.
  VELOX_UNSUPPORTED(
      "UpdateNode translator is a stub on native workers. The coordinator "
      "is expected to rewrite UPDATE into MergeWriterNode + "
      "MergeProcessorNode via QueryPlanner.plan(Update) when "
      "native_update_merge_enabled=true. If you are seeing this error, "
      "either that session property is off (set it to true) or the "
      "coordinator-side rewrite produced an UpdateNode in error.");
}

std::shared_ptr<const core::UnnestNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::UnnestNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> unnestFields;
  unnestFields.reserve(node->unnestVariables.size());
  std::vector<std::optional<std::string>> unnestNames;
  for (const auto& [unnestField, outputVariables] : node->unnestVariables) {
    unnestFields.emplace_back(exprConverter_.toVeloxExpr(unnestField));
    for (const auto& output : outputVariables) {
      unnestNames.emplace_back(output.name);
    }
  }

  return std::make_shared<core::UnnestNode>(
      node->id,
      toVeloxExprs(node->replicateVariables),
      std::move(unnestFields),
      std::move(unnestNames),
      node->ordinalityVariable ? std::optional{node->ordinalityVariable->name}
                               : std::nullopt,
      std::nullopt,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::EnforceSingleRowNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::EnforceSingleRowNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  return std::make_shared<core::EnforceSingleRowNode>(
      node->id, toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::AssignUniqueIdNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::AssignUniqueId>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  return std::make_shared<core::AssignUniqueIdNode>(
      node->id,
      node->idVariable.name,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

core::WindowNode::Function VeloxQueryPlanConverterBase::toVeloxWindowFunction(
    const protocol::Function& func) {
  core::WindowNode::Function windowFunc;
  windowFunc.functionCall =
      std::dynamic_pointer_cast<const core::CallTypedExpr>(
          exprConverter_.toVeloxExpr(func.functionCall));
  windowFunc.ignoreNulls = func.ignoreNulls;

  windowFunc.frame.type = toVeloxWindowType(func.frame.type);
  windowFunc.frame.startType = toVeloxBoundType(func.frame.startType);
  windowFunc.frame.startValue = func.frame.startValue
      ? exprConverter_.toVeloxExpr(func.frame.startValue)
      : nullptr;

  windowFunc.frame.endType = toVeloxBoundType(func.frame.endType);
  windowFunc.frame.endValue = func.frame.endValue
      ? exprConverter_.toVeloxExpr(func.frame.endValue)
      : nullptr;

  return windowFunc;
}

namespace {
std::pair<
    std::vector<core::FieldAccessTypedExprPtr>,
    std::vector<core::SortOrder>>
toSortFieldsAndOrders(
    const protocol::OrderingScheme* orderingScheme,
    const VeloxExprConverter& exprConverter,
    const std::unordered_set<std::string>& partitionKeys) {
  std::vector<core::FieldAccessTypedExprPtr> sortFields;
  std::vector<core::SortOrder> sortOrders;
  if (orderingScheme != nullptr) {
    const auto& nodeSpecOrdering = orderingScheme->orderBy;
    sortFields.reserve(nodeSpecOrdering.size());
    sortOrders.reserve(nodeSpecOrdering.size());
    for (const auto& [variable, sortOrder] : nodeSpecOrdering) {
      // Drop sorting keys that are present in partitioning keys.
      if (partitionKeys.count(variable.name) == 0) {
        sortFields.emplace_back(exprConverter.toVeloxExpr(variable));
        sortOrders.emplace_back(toVeloxSortOrder(sortOrder));
      }
    }
  }
  return {sortFields, sortOrders};
}
} // namespace

std::shared_ptr<const core::WindowNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::WindowNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> partitionFields;
  partitionFields.reserve(node->specification.partitionBy.size());
  std::unordered_set<std::string> partitionFieldNames;
  for (const auto& entry : node->specification.partitionBy) {
    partitionFields.emplace_back(exprConverter_.toVeloxExpr(entry));
    partitionFieldNames.emplace(partitionFields.back()->name());
  }

  auto [sortFields, sortOrders] = toSortFieldsAndOrders(
      node->specification.orderingScheme.get(),
      exprConverter_,
      partitionFieldNames);

  std::vector<std::string> windowNames;
  std::vector<core::WindowNode::Function> windowFunctions;
  windowNames.reserve(node->windowFunctions.size());
  windowFunctions.reserve(node->windowFunctions.size());
  for (const auto& [variable, function] : node->windowFunctions) {
    windowNames.emplace_back(variable.name);
    windowFunctions.emplace_back(toVeloxWindowFunction(function));
  }

  // TODO(spershin): Supply proper 'inputsSorted' argument to WindowNode
  // constructor instead of 'false'.
  return std::make_shared<core::WindowNode>(
      node->id,
      partitionFields,
      sortFields,
      sortOrders,
      windowNames,
      windowFunctions,
      false,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

std::shared_ptr<const core::RowNumberNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::RowNumberNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> partitionFields;
  partitionFields.reserve(node->partitionBy.size());
  for (const auto& entry : node->partitionBy) {
    partitionFields.emplace_back(exprConverter_.toVeloxExpr(entry));
  }

  std::optional<int32_t> limit;
  if (node->maxRowCountPerPartition) {
    limit = *node->maxRowCountPerPartition;
  }

  std::optional<std::string> rowNumberColumnName;
  if (!node->partial) {
    rowNumberColumnName = node->rowNumberVariable.name;
  }

  return std::make_shared<core::RowNumberNode>(
      node->id,
      partitionFields,
      rowNumberColumnName,
      limit,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

namespace {
core::TopNRowNumberNode::RankFunction prestoToVeloxRankFunction(
    protocol::RankingFunction rankingFunction) {
  switch (rankingFunction) {
    case protocol::RankingFunction::ROW_NUMBER:
      return core::TopNRowNumberNode::RankFunction::kRowNumber;
    case protocol::RankingFunction::RANK:
      return core::TopNRowNumberNode::RankFunction::kRank;
    case protocol::RankingFunction::DENSE_RANK:
      return core::TopNRowNumberNode::RankFunction::kDenseRank;
    default:
      VELOX_UNREACHABLE();
  }
}
}; // namespace

std::shared_ptr<const core::PlanNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::TopNRowNumberNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  std::vector<core::FieldAccessTypedExprPtr> partitionFields;
  partitionFields.reserve(node->specification.partitionBy.size());
  std::unordered_set<std::string> partitionFieldNames;
  for (const auto& entry : node->specification.partitionBy) {
    partitionFields.emplace_back(exprConverter_.toVeloxExpr(entry));
    partitionFieldNames.emplace(partitionFields.back()->name());
  }

  auto [sortFields, sortOrders] = toSortFieldsAndOrders(
      node->specification.orderingScheme.get(),
      exprConverter_,
      partitionFieldNames);

  std::optional<std::string> rowNumberColumnName;
  if (!node->partial) {
    rowNumberColumnName = node->rowNumberVariable.name;
  }

  if (sortFields.empty()) {
    // May happen if all sorting keys are also used as partition keys.
    return std::make_shared<core::RowNumberNode>(
        node->id,
        partitionFields,
        rowNumberColumnName,
        node->maxRowCountPerPartition,
        toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
  }

  return std::make_shared<core::TopNRowNumberNode>(
      node->id,
      prestoToVeloxRankFunction(node->rankingType),
      partitionFields,
      sortFields,
      sortOrders,
      rowNumberColumnName,
      node->maxRowCountPerPartition,
      node->partial,
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}
std::shared_ptr<const tvf::TableFunctionProcessorNode>
VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::TableFunctionProcessorNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // Build complete output variable list including proper outputs and pass
  // through columns.
  std::vector<protocol::VariableReferenceExpression> allOutputs =
      node->properOutputs;
  for (const auto& spec : node->passThroughSpecifications) {
    for (const auto& col : spec.columns) {
      allOutputs.push_back(col.outputVariables);
    }
  }

  const auto outputType = toRowType(allOutputs, typeParser_);

  std::vector<std::vector<column_index_t>> requiredColumns;
  std::vector<core::PlanNodePtr> sources;
  std::shared_ptr<const RowType> inputType;
  if (node->source) {
    const auto sourceNode =
        toVeloxQueryPlan(*node->source, tableWriteInfo, taskId);
    sources.push_back(sourceNode);
    inputType = sourceNode->outputType();
    for (const auto& variables : node->requiredVariables) {
      std::vector<column_index_t> columnIndices;
      for (const auto& variable : variables) {
        columnIndices.push_back(inputType->getChildIdx(variable.name));
      }
      requiredColumns.push_back(std::move(columnIndices));
    }
  }

  auto handle = std::dynamic_pointer_cast<protocol::NativeTableFunctionHandle>(
      node->handle.functionHandle);
  VELOX_CHECK_NOT_NULL(
      handle, "Invalid table function handle {}", toJsonString(node->handle));

  auto functionName = handle->functionName; // fully qualified function name
  auto tableFunctionHandlePtr =
      ISerializable::deserialize<const tvf::TableFunctionHandle>(
          folly::parseJson(handle->serializedTableFunctionHandle));

  std::vector<core::FieldAccessTypedExprPtr> partitionKeys;
  std::vector<core::FieldAccessTypedExprPtr> sortingKeys;
  std::vector<core::SortOrder> sortingOrders;

  if (node->specification) {
    if (!node->specification->partitionBy.empty()) {
      partitionKeys = toVeloxExprs(node->specification->partitionBy);
    }
    if (node->specification->orderingScheme) {
      for (const auto& orderby : node->specification->orderingScheme->orderBy) {
        sortingKeys.emplace_back(exprConverter_.toVeloxExpr(orderby.variable));
        sortingOrders.push_back(toVeloxSortOrder(orderby.sortOrder));
      }
    }
  }

  std::vector<std::pair<velox::column_index_t, velox::column_index_t>>
      markerChannels;
  if (node->markerVariables && inputType) {
    for (const auto& [markerVariable, channel] : *node->markerVariables) {
      markerChannels.push_back(
          {inputType->getChildIdx(markerVariable.name),
           inputType->getChildIdx(channel.name)});
    }
  }

  std::vector<tvf::TableFunctionProcessorNode::PassThroughColumnSpecification>
      passThroughColumnSpecifications;
  column_index_t channel = node->properOutputs.size();
  for (const auto& specification : node->passThroughSpecifications) {
    auto indexChannel = specification.declaredAsPassThrough ? channel++ : -1;
    for (const auto& column : specification.columns) {
      // For pass-through columns, the output variable name matches the input
      // variable name So we can look up both in their respective types
      auto outputColumnIndex =
          outputType->getChildIdx(column.outputVariables.name);
      auto inputColumnIndex =
          inputType ? inputType->getChildIdx(column.outputVariables.name) : -1;

      passThroughColumnSpecifications.emplace_back(
          column.partitioningColumn,
          inputColumnIndex, // Use INPUT column index, not output
          outputColumnIndex, // Add output column index as new parameter
          indexChannel);
    }
  }

  return std::make_shared<tvf::TableFunctionProcessorNode>(
      node->id,
      std::move(functionName),
      tableFunctionHandlePtr,
      std::move(partitionKeys),
      std::move(sortingKeys),
      std::move(sortingOrders),
      node->pruneWhenEmpty,
      outputType,
      std::move(requiredColumns),
      std::move(markerChannels),
      std::move(passThroughColumnSpecifications),
      std::move(sources));
}

// RPC plan node - convert from protocol to Velox plan node.
// Generated by the Java RpcFunctionOptimizer when it detects
// RPC function calls (e.g., llm_inference) in the query plan.

namespace {

// Parses streaming mode and dispatch batch size from the options JSON
// argument (arg[3]) of an RPC function call. The valueBlock.data is a
// Base64-encoded Presto serialized block; we use protocol::readBlock()
// to deserialize it into a Velox vector before extracting the string.
void parseRpcOptionsFromConstant(
    const std::shared_ptr<const protocol::ConstantExpression>& constantExpr,
    velox::memory::MemoryPool* pool,
    rpc::RPCStreamingMode& streamingMode,
    int32_t& dispatchBatchSize) {
  try {
    auto valueVector = protocol::readBlock(
        velox::VARCHAR(), constantExpr->valueBlock.data, pool);
    if (valueVector->isNullAt(0)) {
      return;
    }
    auto* simpleVec = valueVector->as<velox::SimpleVector<velox::StringView>>();
    if (!simpleVec) {
      return;
    }
    auto optionsStr = simpleVec->valueAt(0).str();
    auto parsed = folly::parseJson(optionsStr);
    if (!parsed.isObject()) {
      return;
    }
    if (parsed.count("streaming_mode")) {
      auto mode = parsed["streaming_mode"].asString();
      std::transform(mode.begin(), mode.end(), mode.begin(), ::tolower);
      if (mode == "batch") {
        streamingMode = rpc::RPCStreamingMode::kBatch;
      }
    }
    if (parsed.count("dispatch_batch_size")) {
      dispatchBatchSize =
          static_cast<int32_t>(parsed["dispatch_batch_size"].asInt());
    }
  } catch (const std::exception&) {
  }
}

// Parses RPC options from the 4th argument expression, handling both
// direct ConstantExpression and CallExpression (e.g., CAST) wrappers.
void parseRpcOptions(
    const std::vector<std::shared_ptr<protocol::RowExpression>>& arguments,
    velox::memory::MemoryPool* pool,
    rpc::RPCStreamingMode& streamingMode,
    int32_t& dispatchBatchSize) {
  if (arguments.size() < 4) {
    return;
  }
  auto optionsExpr = arguments[3];

  // Case 1: Direct ConstantExpression.
  if (auto constantExpr =
          std::dynamic_pointer_cast<const protocol::ConstantExpression>(
              optionsExpr)) {
    parseRpcOptionsFromConstant(
        constantExpr, pool, streamingMode, dispatchBatchSize);
    return;
  }
  // Case 2: CallExpression (e.g., CAST) — look for constant in arguments.
  if (auto callExpr = std::dynamic_pointer_cast<const protocol::CallExpression>(
          optionsExpr)) {
    for (const auto& arg : callExpr->arguments) {
      if (auto innerConstant =
              std::dynamic_pointer_cast<const protocol::ConstantExpression>(
                  arg)) {
        parseRpcOptionsFromConstant(
            innerConstant, pool, streamingMode, dispatchBatchSize);
        return;
      }
    }
  }
}

} // namespace

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::RPCNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  VELOX_CHECK_NOT_NULL(node, "RPC plan node must not be null");
  VELOX_USER_CHECK(
      node->streamingMode == protocol::RPCNodeStreamingMode::PER_ROW ||
          node->streamingMode == protocol::RPCNodeStreamingMode::BATCH,
      "RPCNode requires a concrete PER_ROW or BATCH streaming mode; "
      "resolve request modes before native execution");
  // Convert the single source.
  auto sourceNode = toVeloxQueryPlan(node->source, tableWriteInfo, taskId);

  // NOTE: RPC function validation is deferred to RPCOperator::initialize(),
  // which calls AsyncRPCFunctionRegistry::create() and fails clearly if the
  // function is not registered. Early validation here would require depending
  // on velox/expression/rpc/AsyncRPCFunctionRegistry.h, which is not yet
  // available in the OSS Presto Velox submodule. A follow-up diff will add
  // the early check once the submodule is bumped.

  // Parse the result type from the protocol output variable.
  auto resultType = typeParser_.parse(node->outputVariable.type);

  // Extract constant values from the protocol argument expressions. The Java
  // planner sends both `arguments` (original expressions, used here to detect
  // constant literals) and `argumentColumns` (column names for runtime reads by
  // RPCOperator). Column-argument types come from the source schema below, not
  // from the argument expression's declared type.
  std::vector<VectorPtr> constantInputs;
  constantInputs.reserve(node->arguments.size());
  for (const auto& arg : node->arguments) {
    auto veloxExpr = exprConverter_.toVeloxExpr(arg);

    // Extract constant value. Unwrap CastTypedExpr if present — the Java
    // planner wraps string literals in CAST(x AS VARCHAR) which hides the
    // inner ConstantTypedExpr from a direct dynamic_cast.
    const core::ITypedExpr* innerExpr = veloxExpr.get();
    if (auto* castExpr = dynamic_cast<const core::CastTypedExpr*>(innerExpr)) {
      if (!castExpr->inputs().empty()) {
        innerExpr = castExpr->inputs()[0].get();
      }
    }
    if (auto* constExpr =
            dynamic_cast<const core::ConstantTypedExpr*>(innerExpr)) {
      constantInputs.push_back(constExpr->toConstantVector(pool_));
    } else {
      constantInputs.push_back(nullptr);
    }
  }

  // Read argument column names from the protocol node.
  std::vector<std::string> argumentColumns;
  argumentColumns.reserve(node->argumentColumns.size());
  for (const auto& col : node->argumentColumns) {
    argumentColumns.push_back(col);
  }

  // Determine streaming mode.
  rpc::RPCStreamingMode veloxStreamingMode = rpc::RPCStreamingMode::kPerRow;
  int32_t dispatchBatchSize = node->dispatchBatchSize;

  if (node->streamingMode == protocol::RPCNodeStreamingMode::BATCH) {
    veloxStreamingMode = rpc::RPCStreamingMode::kBatch;
  }

  // Also parse streaming_mode and dispatch_batch_size from options JSON
  // (arg[3]) for robustness, in case the Java protocol path has issues.
  // The Java->protocol path for streamingMode can fail when the options
  // argument is wrapped in CAST, so we parse the options here as a fallback.
  const auto executionPhase = node->executionPhase
      ? *node->executionPhase
      : protocol::RPCNodeExecutionPhase::INLINE;
  if (executionPhase == protocol::RPCNodeExecutionPhase::INLINE) {
    parseRpcOptions(
        node->arguments, pool_, veloxStreamingMode, dispatchBatchSize);
  }

  // Build explicit output type: source columns + RPC result column.
  // Specified explicitly to support column pruning optimizations.
  std::vector<std::string> outputNames;
  std::vector<TypePtr> outputTypes;
  auto sourceType = sourceNode->outputType();
  for (auto i = 0; i < sourceType->size(); ++i) {
    outputNames.push_back(sourceType->nameOf(i));
    outputTypes.push_back(sourceType->childAt(i));
  }
  outputNames.push_back(node->outputVariable.name);
  outputTypes.push_back(resultType);
  auto outputType = ROW(std::move(outputNames), std::move(outputTypes));

  // Build CallTypedExpr inputs: FieldAccess for columns, Constant for literals
  // (Velox #18267 folds RPCNode args into CallTypedExpr: field refs vs
  // constants)
  // argumentColumns and constantInputs are parallel per-argument arrays; the
  // loop indexes both, so they must stay aligned.
  VELOX_CHECK_EQ(argumentColumns.size(), constantInputs.size());
  std::vector<core::TypedExprPtr> callInputs;
  callInputs.reserve(argumentColumns.size());
  for (size_t i = 0; i < argumentColumns.size(); ++i) {
    if (constantInputs[i] != nullptr) {
      callInputs.push_back(
          std::make_shared<core::ConstantTypedExpr>(constantInputs[i]));
    } else {
      // A column argument's FieldAccess must carry the SOURCE column's actual
      // type, not the argument expression's declared type: RPCOperator reads
      // this column by name at runtime, so a CAST-wrapped argument would
      // otherwise misdeclare the vector that is actually read.
      const auto childIdx = sourceType->getChildIdxIfExists(argumentColumns[i]);
      VELOX_CHECK(
          childIdx.has_value(),
          "RPCNode argument column '{}' not found in source schema",
          argumentColumns[i]);
      callInputs.push_back(
          std::make_shared<core::FieldAccessTypedExpr>(
              sourceType->childAt(*childIdx), argumentColumns[i]));
    }
  }
  auto call = std::make_shared<core::CallTypedExpr>(
      resultType, std::move(callInputs), node->functionName);

  const char* executionPhaseName{"INLINE"};
  switch (executionPhase) {
    case protocol::RPCNodeExecutionPhase::SUBMIT:
      executionPhaseName = "SUBMIT";
      break;
    case protocol::RPCNodeExecutionPhase::POLL:
      executionPhaseName = "POLL";
      break;
    case protocol::RPCNodeExecutionPhase::COLLECT:
      executionPhaseName = "COLLECT";
      break;
    case protocol::RPCNodeExecutionPhase::INLINE:
    default:
      break;
  }

  return facebook::presto::detail::makeRpcPlanNode(
      node->id,
      sourceNode,
      std::move(call),
      node->outputVariable.name,
      std::move(outputType),
      veloxStreamingMode,
      dispatchBatchSize,
      executionPhaseName);
}

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::PlanNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  if (auto exchange =
          std::dynamic_pointer_cast<const protocol::ExchangeNode>(node)) {
    return toVeloxQueryPlan(exchange, tableWriteInfo, taskId);
  }
  if (auto filter =
          std::dynamic_pointer_cast<const protocol::FilterNode>(node)) {
    return toVeloxQueryPlan(filter, tableWriteInfo, taskId);
  }
  if (auto project =
          std::dynamic_pointer_cast<const protocol::ProjectNode>(node)) {
    return toVeloxQueryPlan(project, tableWriteInfo, taskId);
  }
  if (auto values =
          std::dynamic_pointer_cast<const protocol::ValuesNode>(node)) {
    return toVeloxQueryPlan(values, tableWriteInfo, taskId);
  }
  if (auto tableScan =
          std::dynamic_pointer_cast<const protocol::TableScanNode>(node)) {
    return toVeloxQueryPlan(tableScan, tableWriteInfo, taskId);
  }
  if (auto aggregation =
          std::dynamic_pointer_cast<const protocol::AggregationNode>(node)) {
    return toVeloxQueryPlan(aggregation, tableWriteInfo, taskId);
  }
  if (auto groupId =
          std::dynamic_pointer_cast<const protocol::GroupIdNode>(node)) {
    return toVeloxQueryPlan(groupId, tableWriteInfo, taskId);
  }
  if (auto distinctLimit =
          std::dynamic_pointer_cast<const protocol::DistinctLimitNode>(node)) {
    return toVeloxQueryPlan(distinctLimit, tableWriteInfo, taskId);
  }
  if (auto join = std::dynamic_pointer_cast<const protocol::JoinNode>(node)) {
    return toVeloxQueryPlan(join, tableWriteInfo, taskId);
  }
  if (auto join =
          std::dynamic_pointer_cast<const protocol::SemiJoinNode>(node)) {
    return toVeloxQueryPlan(join, tableWriteInfo, taskId);
  }
  if (auto join =
          std::dynamic_pointer_cast<const protocol::IndexJoinNode>(node)) {
    return toVeloxQueryPlan(join, tableWriteInfo, taskId);
  }
  if (auto indexSource =
          std::dynamic_pointer_cast<const protocol::IndexSourceNode>(node)) {
    return toVeloxQueryPlan(indexSource, tableWriteInfo, taskId);
  }
  if (auto join =
          std::dynamic_pointer_cast<const protocol::MergeJoinNode>(node)) {
    return toVeloxQueryPlan(join, tableWriteInfo, taskId);
  }
  if (auto spatialJoin =
          std::dynamic_pointer_cast<const protocol::SpatialJoinNode>(node)) {
    return toVeloxQueryPlan(spatialJoin, tableWriteInfo, taskId);
  }
  if (auto remoteSource =
          std::dynamic_pointer_cast<const protocol::RemoteSourceNode>(node)) {
    return toVeloxQueryPlan(remoteSource, tableWriteInfo, taskId);
  }
  if (auto topN = std::dynamic_pointer_cast<const protocol::TopNNode>(node)) {
    return toVeloxQueryPlan(topN, tableWriteInfo, taskId);
  }
  if (auto limit = std::dynamic_pointer_cast<const protocol::LimitNode>(node)) {
    return toVeloxQueryPlan(limit, tableWriteInfo, taskId);
  }
  if (auto sort = std::dynamic_pointer_cast<const protocol::SortNode>(node)) {
    return toVeloxQueryPlan(sort, tableWriteInfo, taskId);
  }
  if (auto unnest =
          std::dynamic_pointer_cast<const protocol::UnnestNode>(node)) {
    return toVeloxQueryPlan(unnest, tableWriteInfo, taskId);
  }
  if (auto enforceSingleRow =
          std::dynamic_pointer_cast<const protocol::EnforceSingleRowNode>(
              node)) {
    return toVeloxQueryPlan(enforceSingleRow, tableWriteInfo, taskId);
  }
  if (auto tableWriter =
          std::dynamic_pointer_cast<const protocol::TableWriterNode>(node)) {
    return toVeloxQueryPlan(tableWriter, tableWriteInfo, taskId);
  }
  if (auto callDistributedProcedure = std::dynamic_pointer_cast<
          const protocol::CallDistributedProcedureNode>(node)) {
    return toVeloxQueryPlan(callDistributedProcedure, tableWriteInfo, taskId);
  }
  if (auto deleteNode =
          std::dynamic_pointer_cast<const protocol::DeleteNode>(node)) {
    return toVeloxQueryPlan(deleteNode, tableWriteInfo, taskId);
  }
  if (auto tableWriteMerger =
          std::dynamic_pointer_cast<const protocol::TableWriterMergeNode>(
              node)) {
    return toVeloxQueryPlan(tableWriteMerger, tableWriteInfo, taskId);
  }
  if (auto mergeProcessor =
          std::dynamic_pointer_cast<const protocol::MergeProcessorNode>(node)) {
    return toVeloxQueryPlan(mergeProcessor, tableWriteInfo, taskId);
  }
  if (auto mergeWriter =
          std::dynamic_pointer_cast<const protocol::MergeWriterNode>(node)) {
    return toVeloxQueryPlan(mergeWriter, tableWriteInfo, taskId);
  }
  if (auto updateNode =
          std::dynamic_pointer_cast<const protocol::UpdateNode>(node)) {
    return toVeloxQueryPlan(updateNode, tableWriteInfo, taskId);
  }
  if (auto assignUniqueId =
          std::dynamic_pointer_cast<const protocol::AssignUniqueId>(node)) {
    return toVeloxQueryPlan(assignUniqueId, tableWriteInfo, taskId);
  }
  if (auto window =
          std::dynamic_pointer_cast<const protocol::WindowNode>(node)) {
    return toVeloxQueryPlan(window, tableWriteInfo, taskId);
  }
  if (auto rowNumber =
          std::dynamic_pointer_cast<const protocol::RowNumberNode>(node)) {
    return toVeloxQueryPlan(rowNumber, tableWriteInfo, taskId);
  }
  if (auto topNRowNumber =
          std::dynamic_pointer_cast<const protocol::TopNRowNumberNode>(node)) {
    return toVeloxQueryPlan(topNRowNumber, tableWriteInfo, taskId);
  }
  if (auto markDistinct =
          std::dynamic_pointer_cast<const protocol::MarkDistinctNode>(node)) {
    return toVeloxQueryPlan(markDistinct, tableWriteInfo, taskId);
  }
  if (auto sampleNode =
          std::dynamic_pointer_cast<const protocol::SampleNode>(node)) {
    // SampleNode (used for System TABLESAMPLE) is a no-op at this layer.
    // SYSTEM Tablesample is implemented by sampling when generating splits
    // since it skips in units of logical segments of data.
    // The sampled splits are correctly passed to the TableScanNode which
    // is the source of this SampleNode.
    // BERNOULLI sampling is implemented as a filter on the TableScan
    // directly, and does not have the intermediate SampleNode.
    return toVeloxQueryPlan(sampleNode->source, tableWriteInfo, taskId);
  }
  // RPC plan nodes (rewritten by Java RpcFunctionOptimizer)
  if (auto rpcNode = std::dynamic_pointer_cast<const protocol::RPCNode>(node)) {
    return toVeloxQueryPlan(rpcNode, tableWriteInfo, taskId);
  }
  if (auto tableFunctionProcessor =
          std::dynamic_pointer_cast<const protocol::TableFunctionProcessorNode>(
              node)) {
    return toVeloxQueryPlan(tableFunctionProcessor, tableWriteInfo, taskId);
  }
  VELOX_UNSUPPORTED("Unknown plan node type {}", node->_type);
}

namespace {
core::ExecutionStrategy toStrategy(protocol::StageExecutionStrategy strategy) {
  switch (strategy) {
    case protocol::StageExecutionStrategy::UNGROUPED_EXECUTION:
      return core::ExecutionStrategy::kUngrouped;

    case protocol::StageExecutionStrategy::
        FIXED_LIFESPAN_SCHEDULE_GROUPED_EXECUTION:
    case protocol::StageExecutionStrategy::
        DYNAMIC_LIFESPAN_SCHEDULE_GROUPED_EXECUTION:
      return core::ExecutionStrategy::kGrouped;

    case protocol::StageExecutionStrategy::RECOVERABLE_GROUPED_EXECUTION:
      VELOX_UNSUPPORTED(
          "RECOVERABLE_GROUPED_EXECUTION "
          "Stage Execution Strategy is not supported");
  }
  VELOX_UNSUPPORTED(
      "Unknown Stage Execution Strategy type {}", static_cast<int>(strategy));
}

// Presto doesn't have PartitionedOutputNode and assigns its source node's plan
// node id to PartitionedOutputOperator.
// However, Velox has PartitionedOutputNode and doesn't allow duplicate node
// ids. Hence, we use "root." + source node's plan id as
// PartitionedOutputNode's.
// For example, if source node plan id is "10", then the associated
// partitioned output node id is "root.10".
protocol::PlanNodeId toPartitionedOutputNodeId(const protocol::PlanNodeId& id) {
  return "root." + id;
}

} // namespace

std::string VeloxQueryPlanConverterBase::toVeloxTransportType(
    const std::shared_ptr<protocol::TransportType>& transportType) const {
  const std::string kInMemory{core::TransportKind::kInMemory};

  // A missing annotation and HTTP both mean the built-in in-memory output
  // buffering that the consumer drains over HTTP.
  if (transportType == nullptr ||
      *transportType == protocol::TransportType::HTTP) {
    return kInMemory;
  }
  VELOX_CHECK(
      *transportType == protocol::TransportType::ANY,
      "Unsupported transport type: {}",
      fmt::underlying(*transportType));

  // ANY is permission, not instruction: BasePlanFragmenter sets it for every
  // worker-to-worker edge without checking what any worker can do, so this
  // worker decides.
  //
  // What it decides against is what is registered, rather than cuDF's own
  // 'cudf.exchange'. That switch is read once, at registerCudf(), to decide
  // whether the UCX transports get registered at all, and it says nothing about
  // a build without the UCX exchange compiled in; probing the registries asks
  // the question exec::Task will ask when it resolves the transport this
  // converter names.
  const bool available = SessionProperties::isCudfExchangeAvailable(queryCtx_);
  const auto enabled = queryCtx_ != nullptr
      ? queryCtx_->queryConfig().get<bool>(
            SessionProperties::kCudfExchangeEnabledConfig)
      : std::optional<bool>{};
  const std::string kUcx{core::TransportKind::kUcx};

  if (!enabled.has_value()) {
    // The property is only sent when the query sets it, so an absent value
    // means nobody asked for either transport. This is where the documented
    // default of native_cudf_exchange_enabled applies: on where the transport
    // is registered, off everywhere else.
    return available ? kUcx : kInMemory;
  }
  if (!enabled.value()) {
    return kInMemory;
  }
  // Explicitly enabled. Naming a transport that nothing registered is a hard
  // user error in exec::Task and LocalPlanner, so this could be left to fail
  // there, but it would fail per fragment with a message about an unknown
  // transport id. Say what is wrong and which switch controls it instead.
  VELOX_USER_CHECK(
      available,
      "{}=true, but the cuDF UCX exchange is disabled on this worker: no "
      "transport is registered under '{}'. Enable it with 'cudf.exchange=true' "
      "on a worker built with the UCX exchange, or unset {} to use the "
      "in-memory exchange.",
      SessionProperties::kCudfExchangeEnabled,
      kUcx,
      SessionProperties::kCudfExchangeEnabled);
  return kUcx;
}

core::PlanFragment VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const protocol::PlanFragment& fragment,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  core::PlanFragment planFragment;

  // Convert the fragment info first.
  const auto& descriptor = fragment.stageExecutionDescriptor;
  planFragment.executionStrategy =
      toStrategy(fragment.stageExecutionDescriptor.stageExecutionStrategy);
  planFragment.numSplitGroups = descriptor.totalLifespans;
  for (const auto& planNodeId : descriptor.groupedExecutionScanNodes) {
    planFragment.groupedExecutionLeafNodeIds.emplace(planNodeId);
  }
  if (planFragment.executionStrategy == core::ExecutionStrategy::kGrouped) {
    VELOX_CHECK(
        !planFragment.groupedExecutionLeafNodeIds.empty(),
        "groupedExecutionScanNodes cannot be empty if stage execution strategy "
        "is grouped execution");
  }

  if (auto output = std::dynamic_pointer_cast<const protocol::OutputNode>(
          fragment.root)) {
    planFragment.planNode = toVeloxQueryPlan(output, tableWriteInfo, taskId);
    return planFragment;
  }

  auto partitioningScheme = fragment.partitioningScheme;
  auto partitioningHandle =
      partitioningScheme.partitioning.handle.connectorHandle;

  auto partitioningKeys =
      toTypedExprs(partitioningScheme.partitioning.arguments, exprConverter_);

  auto sourceNode = toVeloxQueryPlan(fragment.root, tableWriteInfo, taskId);
  auto inputType = sourceNode->outputType();

  std::vector<column_index_t> keyChannels;
  std::vector<VectorPtr> constValues;
  keyChannels.reserve(partitioningKeys.size());
  for (const auto& expr : partitioningKeys) {
    auto channel = exprToChannel(expr.get(), inputType);
    keyChannels.push_back(channel);
    // For constant channels create a base vector, add single value to it from
    // our variant and add it to the list of constant expressions.
    if (channel == kConstantChannel) {
      auto constExpr =
          std::dynamic_pointer_cast<const core::ConstantTypedExpr>(expr);
      if (constExpr->hasValueVector()) {
        constValues.emplace_back(constExpr->valueVector());
      } else {
        constValues.emplace_back(BaseVector::create(expr->type(), 1, pool_));
        setCellFromVariant(constValues.back(), 0, constExpr->value());
      }
    }
  }
  auto outputType = toRowType(partitioningScheme.outputLayout, typeParser_);
  const auto partitionedOutputNodeId =
      toPartitionedOutputNodeId(fragment.root->id);
  // The transport this fragment sends its results over. The coordinator puts
  // the same annotation on the consuming fragment's RemoteSourceNode, and both
  // ends resolve it through toVeloxTransportType() against the same registries,
  // so the two ends of an exchange edge agree.
  const auto outputTransportKind =
      toVeloxTransportType(fragment.outputTransportType);

  if (auto systemPartitioningHandle =
          std::dynamic_pointer_cast<protocol::SystemPartitioningHandle>(
              partitioningHandle)) {
    switch (systemPartitioningHandle->partitioning) {
      case protocol::SystemPartitioning::SINGLE:
        VELOX_CHECK(
            systemPartitioningHandle->function ==
                protocol::SystemPartitionFunction::SINGLE,
            "Unsupported partitioning function: {}",
            toJsonString(systemPartitioningHandle->function));
        planFragment.planNode = core::PartitionedOutputNode::single(
            partitionedOutputNodeId,
            outputType,
            core::ShuffleOptions{
                .transportKind = outputTransportKind,
                .serdeKind = toVeloxSerdeKind(partitioningScheme.encoding)},
            sourceNode);
        return planFragment;
      case protocol::SystemPartitioning::FIXED: {
        switch (systemPartitioningHandle->function) {
          case protocol::SystemPartitionFunction::ROUND_ROBIN: {
            auto numPartitions = partitioningScheme.bucketToPartition
                ? partitioningScheme.bucketToPartition->size()
                : 1;

            if (numPartitions == 1) {
              planFragment.planNode = core::PartitionedOutputNode::single(
                  partitionedOutputNodeId,
                  outputType,
                  core::ShuffleOptions{
                      .transportKind = outputTransportKind,
                      .serdeKind =
                          toVeloxSerdeKind(partitioningScheme.encoding)},
                  sourceNode);
              return planFragment;
            }
            planFragment.planNode =
                std::make_shared<core::PartitionedOutputNode>(
                    partitionedOutputNodeId,
                    core::PartitionedOutputNode::Kind::kPartitioned,
                    partitioningKeys,
                    numPartitions,
                    partitioningScheme.replicateNullsAndAny,
                    std::make_shared<RoundRobinPartitionFunctionSpec>(),
                    outputType,
                    core::ShuffleOptions{
                        .transportKind = outputTransportKind,
                        .serdeKind =
                            toVeloxSerdeKind(partitioningScheme.encoding)},
                    sourceNode);
            return planFragment;
          }
          case protocol::SystemPartitionFunction::HASH: {
            auto numPartitions = partitioningScheme.bucketToPartition
                ? partitioningScheme.bucketToPartition->size()
                : 1;

            if (numPartitions == 1) {
              planFragment.planNode = core::PartitionedOutputNode::single(
                  partitionedOutputNodeId,
                  outputType,
                  core::ShuffleOptions{
                      .transportKind = outputTransportKind,
                      .serdeKind =
                          toVeloxSerdeKind(partitioningScheme.encoding)},
                  sourceNode);
              return planFragment;
            }
            planFragment.planNode =
                std::make_shared<core::PartitionedOutputNode>(
                    partitionedOutputNodeId,
                    core::PartitionedOutputNode::Kind::kPartitioned,
                    partitioningKeys,
                    numPartitions,
                    partitioningScheme.replicateNullsAndAny,
                    std::make_shared<HashPartitionFunctionSpec>(
                        inputType, keyChannels, constValues),
                    outputType,
                    core::ShuffleOptions{
                        .transportKind = outputTransportKind,
                        .serdeKind =
                            toVeloxSerdeKind(partitioningScheme.encoding)},
                    sourceNode);
            return planFragment;
          }
          case protocol::SystemPartitionFunction::BROADCAST: {
            planFragment.planNode = core::PartitionedOutputNode::broadcast(
                partitionedOutputNodeId,
                1,
                outputType,
                core::ShuffleOptions{
                    .transportKind = outputTransportKind,
                    .serdeKind = toVeloxSerdeKind(partitioningScheme.encoding)},
                sourceNode);
            return planFragment;
          }
          default:
            VELOX_UNSUPPORTED(
                "Unsupported partitioning function: {}",
                toJsonString(systemPartitioningHandle->function));
        }
      }
      case protocol::SystemPartitioning::SCALED: {
        VELOX_CHECK(
            systemPartitioningHandle->function ==
                protocol::SystemPartitionFunction::ROUND_ROBIN,
            "Unsupported partitioning function: {}",
            toJsonString(systemPartitioningHandle->function));
        planFragment.planNode = core::PartitionedOutputNode::arbitrary(
            partitionedOutputNodeId,
            std::move(outputType),
            core::ShuffleOptions{
                .transportKind = outputTransportKind,
                .serdeKind = toVeloxSerdeKind(partitioningScheme.encoding)},
            std::move(sourceNode));
        return planFragment;
      }
      default:
        VELOX_FAIL(
            "Unsupported kind of SystemPartitioning: {}",
            toJsonString(systemPartitioningHandle->partitioning));
    }
  }

  const auto& bucketToPartition = *partitioningScheme.bucketToPartition;
  auto numPartitions =
      *std::max_element(bucketToPartition.begin(), bucketToPartition.end()) + 1;

  if (numPartitions == 1) {
    planFragment.planNode = core::PartitionedOutputNode::single(
        partitionedOutputNodeId,
        outputType,
        core::ShuffleOptions{
            .transportKind = outputTransportKind,
            .serdeKind = toVeloxSerdeKind(partitioningScheme.encoding)},
        sourceNode);
    return planFragment;
  }

  auto& connector = getPrestoToVeloxConnector(partitioningHandle->_type);
  auto spec = connector.createVeloxPartitionFunctionSpec(
      partitioningHandle.get(), bucketToPartition, keyChannels, constValues);
  planFragment.planNode = std::make_shared<core::PartitionedOutputNode>(
      partitionedOutputNodeId,
      core::PartitionedOutputNode::Kind::kPartitioned,
      partitioningKeys,
      numPartitions,
      partitioningScheme.replicateNullsAndAny,
      std::shared_ptr(std::move(spec)),
      toRowType(partitioningScheme.outputLayout, typeParser_),
      core::ShuffleOptions{
          .transportKind = outputTransportKind,
          .serdeKind = toVeloxSerdeKind(partitioningScheme.encoding)},
      sourceNode);
  return planFragment;
}

core::PlanNodePtr VeloxQueryPlanConverterBase::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::OutputNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  // The output stage's results are fetched by the coordinator, which speaks
  // only HTTP, so this edge is always the in-memory transport regardless of any
  // annotation. BasePlanFragmenter agrees — it marks coordinator-facing edges
  // HTTP — but this does not depend on that.
  return core::PartitionedOutputNode::single(
      node->id,
      toRowType(node->outputVariables, typeParser_),
      core::ShuffleOptions{
          .transportKind = std::string{core::TransportKind::kInMemory},
          .serdeKind = "Presto"},
      toVeloxQueryPlan(node->source, tableWriteInfo, taskId));
}

core::PlanNodePtr VeloxInteractiveQueryPlanConverter::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::RemoteSourceNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& /*tableWriteInfo*/,
    const protocol::TaskId& taskId) {
  auto rowType = toRowType(node->outputVariables, typeParser_);
  // The transport this fragment reads its input over. The producing fragment's
  // output carries the same annotation and resolves it the same way, so both
  // ends of the exchange edge agree.
  auto inputTransportKind = toVeloxTransportType(node->transportType);
  if (node->orderingScheme) {
    std::vector<core::FieldAccessTypedExprPtr> sortingKeys;
    std::vector<core::SortOrder> sortingOrders;
    sortingKeys.reserve(node->orderingScheme->orderBy.size());
    sortingOrders.reserve(node->orderingScheme->orderBy.size());

    for (const auto& [variable, sortOrder] : node->orderingScheme->orderBy) {
      sortingKeys.emplace_back(exprConverter_.toVeloxExpr(variable));
      sortingOrders.emplace_back(toVeloxSortOrder(sortOrder));
    }
    return std::make_shared<core::MergeExchangeNode>(
        node->id,
        rowType,
        sortingKeys,
        sortingOrders,
        core::ShuffleOptions{
            .transportKind = std::move(inputTransportKind),
            .serdeKind = toVeloxSerdeKind(node->encoding)});
  }
  return std::make_shared<core::ExchangeNode>(
      node->id,
      rowType,
      core::ShuffleOptions{
          .transportKind = std::move(inputTransportKind),
          .serdeKind = toVeloxSerdeKind(node->encoding)});
}

connector::CommitStrategy
VeloxInteractiveQueryPlanConverter::getCommitStrategy() const {
  return connector::CommitStrategy::kNoCommit;
}

core::PlanFragment VeloxBatchQueryPlanConverter::toVeloxQueryPlan(
    const protocol::PlanFragment& fragment,
    const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
    const protocol::TaskId& taskId) {
  auto planFragment = VeloxQueryPlanConverterBase::toVeloxQueryPlan(
      fragment, tableWriteInfo, taskId);

  const auto partitionedOutputNode =
      std::dynamic_pointer_cast<const core::PartitionedOutputNode>(
          planFragment.planNode);

  VELOX_USER_CHECK_NOT_NULL(
      partitionedOutputNode, "PartitionedOutputNode is required");

  if (partitionedOutputNode->isBroadcast()) {
    VELOX_USER_CHECK_NOT_NULL(
        broadcastBasePath_, "broadcastBasePath is required");
    const auto maxBroadcastBytesOpt =
        SystemConfig::instance()->taskMaxStorageBroadcastBytes();
    // TODO - Use original plan node with root node and aggregate operator
    // stats for additional nodes.
    auto broadcastWriteNode = std::make_shared<operators::BroadcastWriteNode>(
        fmt::format("{}.bw", partitionedOutputNode->id()),
        *broadcastBasePath_,
        maxBroadcastBytesOpt.has_value() ? maxBroadcastBytesOpt.value()
                                         : std::numeric_limits<uint64_t>::max(),
        partitionedOutputNode->outputType(),
        core::LocalPartitionNode::gather(
            "broadcast-write-gather",
            std::vector{partitionedOutputNode->sources()}));

    // Batch broadcast results are written to storage by BroadcastWrite and read
    // back from there, so this edge never crosses a worker-to-worker transport.
    planFragment.planNode = core::PartitionedOutputNode::broadcast(
        partitionedOutputNode->id(),
        1,
        broadcastWriteNode->outputType(),
        core::ShuffleOptions{
            .transportKind = std::string{core::TransportKind::kInMemory},
            .serdeKind = "Presto"},
        {broadcastWriteNode});
    return planFragment;
  }

  // If the serializedShuffleWriteInfo is not nullptr, it means this fragment
  // ends with a shuffle stage. We convert the PartitionedOutputNode to a
  // chain of following nodes:
  // (1) A PartitionAndSerializeNode.
  // (2) A "gather" LocalPartitionNode that gathers results from multiple
  //     threads to one thread.
  // (3) A ShuffleWriteNode.
  // To be noted, whether the last node of the plan is PartitionedOutputNode
  // can't guarantee the query has shuffle stage, for example a plan with
  // TableWriteNode can also have PartitionedOutputNode to distribute the
  // metadata to coordinator.
  if (serializedShuffleWriteInfo_ == nullptr) {
    VELOX_USER_CHECK_EQ(1, partitionedOutputNode->numPartitions());
    return planFragment;
  }

  // MaterializedOutput path: flat-buffer operator with shared
  // MaterializedOutputBuffer. Replaces the PartitionAndSerialize +
  // LocalPartition + ShuffleWrite pipeline when enabled.
  const bool exchangeMaterializationEnabled =
      SystemConfig::instance()->exchangeMaterializationEnabled();
  if (exchangeMaterializationEnabled && !fragment.outputOrderingScheme) {
    VELOX_CHECK(
        !shuffleName_.empty(),
        "Shuffle name not provided from 'shuffle.name' property in "
        "config.properties");

    auto materializedOutputNode =
        std::make_shared<operators::MaterializedOutputNode>(
            partitionedOutputNode->id(),
            partitionedOutputNode->keys(),
            partitionedOutputNode->numPartitions(),
            partitionedOutputNode->outputType(),
            partitionedOutputNode->partitionFunctionSpecPtr(),
            partitionedOutputNode->isReplicateNullsAndAny(),
            operators::ShuffleWriterMetadata{
                *serializedShuffleWriteInfo_, shuffleName_},
            partitionedOutputNode->sources()[0]);

    planFragment.planNode = std::move(materializedOutputNode);
    return planFragment;
  }

  // Convert outputOrderingScheme to sortingKeys and sortingOrders
  std::optional<std::vector<velox::core::SortOrder>> sortingOrders;
  std::optional<std::vector<velox::core::FieldAccessTypedExprPtr>> sortingKeys;

  if (fragment.outputOrderingScheme) {
    std::vector<velox::core::SortOrder> orders;
    std::vector<velox::core::FieldAccessTypedExprPtr> keys;

    orders.reserve(fragment.outputOrderingScheme->orderBy.size());
    keys.reserve(fragment.outputOrderingScheme->orderBy.size());

    for (const auto& ordering : fragment.outputOrderingScheme->orderBy) {
      keys.emplace_back(exprConverter_.toVeloxExpr(ordering.variable));
      orders.emplace_back(toVeloxSortOrder(ordering.sortOrder));
    }

    sortingKeys = std::move(keys);
    sortingOrders = std::move(orders);
  }

  const auto partitionAndSerializeNode =
      std::make_shared<operators::PartitionAndSerializeNode>(
          fmt::format("{}.ps", partitionedOutputNode->id()),
          partitionedOutputNode->keys(),
          partitionedOutputNode->numPartitions(),
          partitionedOutputNode->outputType(),
          partitionedOutputNode->sources()[0],
          partitionedOutputNode->isReplicateNullsAndAny(),
          partitionedOutputNode->partitionFunctionSpecPtr(),
          sortingOrders,
          sortingKeys);

  planFragment.planNode = std::make_shared<operators::ShuffleWriteNode>(
      fmt::format("{}.sw", partitionedOutputNode->id()),
      partitionedOutputNode->numPartitions(),
      shuffleName_,
      std::move(*serializedShuffleWriteInfo_),
      core::LocalPartitionNode::gather(
          fmt::format("{}.g", partitionedOutputNode->id()),
          std::vector<core::PlanNodePtr>{partitionAndSerializeNode}));
  return planFragment;
}

core::PlanNodePtr VeloxBatchQueryPlanConverter::toVeloxQueryPlan(
    const std::shared_ptr<const protocol::RemoteSourceNode>& node,
    const std::shared_ptr<protocol::TableWriteInfo>& /* tableWriteInfo */,
    const protocol::TaskId& taskId) {
  auto rowType = toRowType(node->outputVariables, typeParser_);
  // Broadcast exchange source. Batch broadcast data is read back from storage,
  // so this edge never crosses a worker-to-worker transport.
  if (node->exchangeType == protocol::ExchangeNodeType::REPLICATE) {
    return std::make_shared<core::ExchangeNode>(
        node->id,
        rowType,
        core::ShuffleOptions{
            .transportKind = std::string{core::TransportKind::kInMemory},
            .serdeKind = "Presto"});
  }
  // Partitioned shuffle exchange source.
  // Use MaterializedExchangeNode when batch exchange I/O is enabled, unless the
  // exchange is sorted (sorted shuffle falls back to ShuffleWrite on the
  // write side, so the read side must also use ShuffleReadNode).
  const bool exchangeMaterializationEnabled =
      SystemConfig::instance()->exchangeMaterializationEnabled();
  if (exchangeMaterializationEnabled && !node->orderingScheme) {
    return std::make_shared<operators::MaterializedExchangeNode>(
        node->id, rowType);
  }
  return std::make_shared<operators::ShuffleReadNode>(node->id, rowType);
}

connector::CommitStrategy VeloxBatchQueryPlanConverter::getCommitStrategy()
    const {
  return connector::CommitStrategy::kTaskCommit;
}

void registerPrestoPlanNodeSerDe() {
  auto& registry = DeserializationWithContextRegistryForSharedPtr();

  registry.Register(
      "PartitionAndSerializeNode",
      presto::operators::PartitionAndSerializeNode::create);
  registry.Register(
      "ShuffleReadNode", presto::operators::ShuffleReadNode::create);
  registry.Register(
      "ShuffleWriteNode", presto::operators::ShuffleWriteNode::create);
  registry.Register(
      "BroadcastWriteNode", presto::operators::BroadcastWriteNode::create);
  registry.Register(
      "MaterializedOutputNode",
      presto::operators::MaterializedOutputNode::create);
  registry.Register(
      "MaterializedExchangeNode",
      presto::operators::MaterializedExchangeNode::create);
  registry.Register(
      "TableFunctionProcessorNode",
      presto::tvf::TableFunctionProcessorNode::create);
}

void parseSqlFunctionHandle(
    const std::shared_ptr<protocol::SqlFunctionHandle>& sqlFunction,
    std::vector<TypePtr>& rawInputTypes,
    TypeParser& typeParser) {
  const auto& functionId = sqlFunction->functionId;
  // functionId format is function-name;arg-type1;arg-type2;...
  // For example: foo;INTEGER;VARCHAR.
  auto start = functionId.find(';');
  if (start != std::string::npos) {
    for (;;) {
      auto pos = functionId.find(';', start + 1);
      if (pos == std::string::npos) {
        auto argumentType = functionId.substr(start + 1);
        if (!argumentType.empty()) {
          rawInputTypes.push_back(stringToType(argumentType, typeParser));
        }
        break;
      }
      auto argumentType = functionId.substr(start + 1, pos - start - 1);
      VELOX_CHECK(!argumentType.empty());
      rawInputTypes.push_back(stringToType(argumentType, typeParser));
      start = pos;
    }
  }
}

void handleUnsupportedIndexLookupCondition(
    const std::shared_ptr<protocol::RowExpression>& filter,
    const VeloxExprConverter& exprConverter,
    std::vector<core::TypedExprPtr>& unsupportedConditions) {
  // OR conditions cannot be converted to index lookup conditions
  if (const auto orForm = isOr(filter)) {
    VELOX_UNSUPPORTED(
        "Unsupported index lookup condition: {}", toJsonString(filter));
  }
  unsupportedConditions.push_back(exprConverter.toVeloxExpr(filter));
}

void parseIndexLookupCondition(
    const std::shared_ptr<protocol::RowExpression>& filter,
    const std::vector<protocol::VariableReferenceExpression>& lookupVariables,
    const VeloxExprConverter& exprConverter,
    bool acceptConstant,
    std::vector<core::IndexLookupConditionPtr>& joinConditionPtrs,
    std::vector<core::TypedExprPtr>& unsupportedConditions) {
  if (const auto andForm = isAnd(filter)) {
    VELOX_CHECK_EQ(andForm->arguments.size(), 2);
    for (const auto& child : andForm->arguments) {
      parseIndexLookupCondition(
          child,
          lookupVariables,
          exprConverter,
          acceptConstant,
          joinConditionPtrs,
          unsupportedConditions);
    }
    return;
  }

  // Helper function to check if a variable is in the lookup variables
  auto isLookupVariable =
      [&](const protocol::VariableReferenceExpression& var) {
        if (lookupVariables.empty()) {
          return true; // If empty, treat all variables as lookup variables for
                       // compatibility
        }
        return std::find_if(
                   lookupVariables.begin(),
                   lookupVariables.end(),
                   [&var](
                       const protocol::VariableReferenceExpression& lookupVar) {
                     return var.name == lookupVar.name &&
                         var.type == lookupVar.type;
                   }) != lookupVariables.end();
      };
  if (const auto between = isBetween(filter)) {
    VELOX_CHECK_EQ(between->arguments.size(), 3);
    const auto keyArgument =
        std::dynamic_pointer_cast<protocol::VariableReferenceExpression>(
            between->arguments[0]);
    VELOX_CHECK_NOT_NULL(
        keyArgument, "{}", toJsonString(between->arguments[0]));

    // Only create IndexLookupCondition if the variable is in lookup variables
    if (isLookupVariable(*keyArgument)) {
      const auto keyColumnExpr = exprConverter.toVeloxExpr(keyArgument);
      const auto lowerExpr = exprConverter.toVeloxExpr(between->arguments[1]);
      const auto upperExpr = exprConverter.toVeloxExpr(between->arguments[2]);

      if (acceptConstant ||
          !(core::TypedExprs::isConstant(lowerExpr) &&
            core::TypedExprs::isConstant(upperExpr))) {
        joinConditionPtrs.push_back(
            std::make_shared<core::BetweenIndexLookupCondition>(
                keyColumnExpr, lowerExpr, upperExpr));
        return;
      }
    }
  }

  if (const auto contains = isContains(filter)) {
    VELOX_CHECK_EQ(contains->arguments.size(), 2);
    const auto keyArgument =
        std::dynamic_pointer_cast<protocol::VariableReferenceExpression>(
            contains->arguments[1]);
    VELOX_CHECK_NOT_NULL(
        keyArgument, "{}", toJsonString(contains->arguments[1]));

    // Only create IndexLookupCondition if the variable is in lookup variables
    if (isLookupVariable(*keyArgument)) {
      const auto keyColumnExpr = exprConverter.toVeloxExpr(keyArgument);
      const auto conditionColumnExpr =
          exprConverter.toVeloxExpr(contains->arguments[0]);

      if (acceptConstant ||
          !core::TypedExprs::isConstant(conditionColumnExpr)) {
        joinConditionPtrs.push_back(
            std::make_shared<core::InIndexLookupCondition>(
                keyColumnExpr, conditionColumnExpr));
        return;
      }
    }
  }

  if (const auto equals = isEqual(filter)) {
    VELOX_CHECK_EQ(equals->arguments.size(), 2);
    const auto leftExpr = exprConverter.toVeloxExpr(equals->arguments[0]);
    const auto rightExpr = exprConverter.toVeloxExpr(equals->arguments[1]);

    const bool leftIsConstant = core::TypedExprs::isConstant(leftExpr);
    const bool rightIsConstant = core::TypedExprs::isConstant(rightExpr);

    VELOX_CHECK(
        !(leftIsConstant && rightIsConstant),
        "The equal condition must have at least one side to be non-constant: {}",
        toJsonString(filter));

    // Check if the equal condition is a constant expression and a field access.
    std::shared_ptr<protocol::VariableReferenceExpression> keyArgument;
    core::TypedExprPtr constantExpr;
    if (core::TypedExprs::isFieldAccess(leftExpr) && rightIsConstant) {
      keyArgument =
          std::dynamic_pointer_cast<protocol::VariableReferenceExpression>(
              equals->arguments[0]);
      constantExpr = rightExpr;
    } else if (core::TypedExprs::isFieldAccess(rightExpr) && leftIsConstant) {
      keyArgument =
          std::dynamic_pointer_cast<protocol::VariableReferenceExpression>(
              equals->arguments[1]);
      constantExpr = leftExpr;
    }

    if (keyArgument != nullptr && constantExpr != nullptr) {
      // Only create IndexLookupCondition if the variable is in lookup variables
      if (isLookupVariable(*keyArgument)) {
        const auto keyColumnExpr = exprConverter.toVeloxExpr(keyArgument);
        VELOX_CHECK_NOT_NULL(
            keyColumnExpr,
            "Key argument must be a variable reference: {}",
            toJsonString(keyArgument));
        joinConditionPtrs.push_back(
            std::make_shared<core::EqualIndexLookupCondition>(
                keyColumnExpr, constantExpr));
        return;
      }
    }
  }

  // For unsupported conditions, add to the vector or throw error.
  handleUnsupportedIndexLookupCondition(
      filter, exprConverter, unsupportedConditions);
}
} // namespace facebook::presto
