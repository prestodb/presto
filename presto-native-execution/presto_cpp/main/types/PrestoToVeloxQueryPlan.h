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
#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "presto_cpp/main/tvf/core/TableFunctionProcessorNode.h"
#include "presto_cpp/main/types/PrestoTaskId.h"
#include "presto_cpp/main/types/PrestoToVeloxExpr.h"
#include "presto_cpp/main/types/TypeParser.h"
#include "presto_cpp/presto_protocol/core/presto_protocol_core.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/rpc/RPCTypes.h"
#include "velox/core/Expressions.h"
#include "velox/core/PlanFragment.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryCtx.h"
#include "velox/type/Type.h"
#include "velox/type/Variant.h"

namespace facebook::presto {

namespace detail {

template <typename RpcNode = velox::core::RPCNode>
inline constexpr bool kSupportsRpcExecutionPhases = std::is_constructible_v<
    RpcNode,
    const velox::core::PlanNodeId&,
    velox::core::PlanNodePtr,
    velox::core::CallTypedExprPtr,
    std::string,
    velox::RowTypePtr,
    velox::rpc::RPCStreamingMode,
    int32_t,
    std::string>;

// Keep constructor selection dependent on RpcNode so older Velox headers need
// not compile a constructor accepting execution phases.
template <typename RpcNode = velox::core::RPCNode>
std::shared_ptr<RpcNode> makeRpcPlanNode(
    const velox::core::PlanNodeId& planNodeId,
    velox::core::PlanNodePtr source,
    velox::core::CallTypedExprPtr call,
    std::string outputColumn,
    velox::RowTypePtr outputType,
    velox::rpc::RPCStreamingMode streamingMode,
    int32_t dispatchBatchSize,
    std::string executionPhase) {
  if constexpr (kSupportsRpcExecutionPhases<RpcNode>) {
    return std::make_shared<RpcNode>(
        planNodeId,
        std::move(source),
        std::move(call),
        std::move(outputColumn),
        std::move(outputType),
        streamingMode,
        dispatchBatchSize,
        std::move(executionPhase));
  } else {
    VELOX_USER_CHECK(
        executionPhase == "INLINE",
        "RPC execution phase is unsupported by this Velox version; "
        "upgrade Velox to support deferred RPC execution phases: {}",
        executionPhase);
    return std::make_shared<RpcNode>(
        planNodeId,
        std::move(source),
        std::move(call),
        std::move(outputColumn),
        std::move(outputType),
        streamingMode,
        dispatchBatchSize);
  }
}

} // namespace detail

class VeloxQueryPlanConverterBase {
 public:
  VeloxQueryPlanConverterBase(
      velox::core::QueryCtx* queryCtx,
      velox::memory::MemoryPool* pool)
      : pool_(pool), queryCtx_{queryCtx}, exprConverter_(pool, &typeParser_) {}

  virtual ~VeloxQueryPlanConverterBase() = default;

  virtual velox::core::PlanFragment toVeloxQueryPlan(
      const protocol::PlanFragment& fragment,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  // visible for testing
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::PlanNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

 protected:
  virtual velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::RemoteSourceNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId) = 0;

  virtual velox::connector::CommitStrategy getCommitStrategy() const = 0;

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::OutputNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::ExchangeNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::FilterNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::ProjectNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::ProjectNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::ValuesNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::ValuesNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TableScanNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::TableScanNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::AggregationNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::AggregationNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::GroupIdNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::GroupIdNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::DistinctLimitNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::JoinNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::SemiJoinNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::SpatialJoinNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::IndexLookupJoinNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::IndexJoinNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TableScanNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::IndexSourceNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::MarkDistinctNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::MergeJoinNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TopNNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::TopNNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::LimitNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::LimitNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::OrderByNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::SortNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TableWriteNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::TableWriterNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TableWriteNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::DeleteNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TableWriteNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::CallDistributedProcedureNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::TableWriteMergeNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::TableWriterMergeNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  /// Layer 3b: dispatch the per-row INSERT/DELETE fan-out stage of an
  /// UPDATE/MERGE plan to the custom Velox operator wrapping
  /// `velox::connector::hive::iceberg::IcebergMergeProcessor` (Layer 1+3c).
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::MergeProcessorNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  /// Layer 3b stub: the commit-side `MergeWriterNode` (target write +
  /// snapshot commit). Currently throws VELOX_UNSUPPORTED — wiring this
  /// branch requires an `IcebergPrestoToVeloxConnector::
  /// toVeloxInsertTableHandle(const protocol::MergeHandle*, ...)` overload
  /// that returns an `IcebergInsertTableHandle` with `WriteKind::kMerge`,
  /// so the Velox `TableWriter` operator can pick up `IcebergMergeSink`
  /// (Layer 2) via `IcebergConnector::createDataSink`.
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::MergeWriterNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  /// Layer 3b stub: the legacy `UpdateNode` path (older than MERGE). Throws
  /// VELOX_UNSUPPORTED — the modern path is for the coordinator to rewrite
  /// UPDATE statements into MERGE plans (MergeWriterNode + MergeProcessorNode);
  /// the standalone UpdateNode would need either its own Velox operator or
  /// a SqlPlannerContext rewrite.
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::UpdateNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::UnnestNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::UnnestNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::EnforceSingleRowNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::EnforceSingleRowNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::AssignUniqueIdNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::AssignUniqueId>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::WindowNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::WindowNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::RowNumberNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::RowNumberNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const velox::core::PlanNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::TopNRowNumberNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  // RPC plan node for async RPC execution.
  // Generated by the Java RpcFunctionOptimizer when it detects
  // RPC function calls (e.g., llm_inference) in the query plan.
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::RPCNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::shared_ptr<const tvf::TableFunctionProcessorNode> toVeloxQueryPlan(
      const std::shared_ptr<const protocol::TableFunctionProcessorNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::vector<velox::core::FieldAccessTypedExprPtr> toVeloxExprs(
      const std::vector<protocol::VariableReferenceExpression>& variables);

  std::shared_ptr<const velox::core::ProjectNode> tryConvertOffsetLimit(
      const std::shared_ptr<const protocol::ProjectNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  velox::core::WindowNode::Function toVeloxWindowFunction(
      const protocol::Function& func);

  velox::VectorPtr evaluateConstantExpression(
      const velox::core::TypedExprPtr& expression);

  std::optional<velox::core::ColumnStatsSpec> toColumnStatsSpec(
      const std::shared_ptr<protocol::StatisticAggregations>&
          statisticsAggregation,
      velox::core::AggregationNode::Step step,
      const protocol::PlanNodeId& id,
      const velox::core::PlanNodePtr& sourceVeloxPlan,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId);

  std::vector<protocol::VariableReferenceExpression> generateOutputVariables(
      const std::vector<protocol::VariableReferenceExpression>&
          nonStatisticsOutputVariables,
      const std::shared_ptr<protocol::StatisticAggregations>&
          statisticsAggregation);

  void toAggregations(
      const std::vector<protocol::VariableReferenceExpression>& outputVariables,
      const std::map<
          protocol::VariableReferenceExpression,
          protocol::Aggregation>& aggregationMap,
      std::vector<velox::core::AggregationNode::Aggregate>& aggregates,
      std::vector<std::string>& aggregateNames);

  /// Resolves the coordinator's per-edge transport annotation onto the Velox
  /// transport id the plan node will name. A missing annotation and HTTP both
  /// mean the built-in in-memory transport. ANY means "this edge MAY use the
  /// fastest transport this worker registered" -- not "use UCX" -- because the
  /// coordinator sets it for every worker-to-worker edge without knowing what
  /// any particular worker supports, so the decision is made here, from the
  /// native_cudf_exchange_enabled session property and what this worker has
  /// registered:
  ///
  ///   property unset  -> UCX where the transport is registered, in-memory
  ///                      elsewhere (the property's documented default)
  ///   property false  -> in-memory, whatever is registered
  ///   property true   -> UCX, or a user error naming the property where the
  ///                      transport is not registered
  virtual std::string toVeloxTransportType(
      const std::shared_ptr<protocol::TransportType>& transportType) const;

  velox::memory::MemoryPool* const pool_;
  velox::core::QueryCtx* const queryCtx_;
  VeloxExprConverter exprConverter_;
  TypeParser typeParser_;
};

class VeloxInteractiveQueryPlanConverter : public VeloxQueryPlanConverterBase {
 public:
  using VeloxQueryPlanConverterBase::toVeloxQueryPlan;

  explicit VeloxInteractiveQueryPlanConverter(
      velox::core::QueryCtx* queryCtx,
      velox::memory::MemoryPool* pool)
      : VeloxQueryPlanConverterBase(queryCtx, pool) {}

 protected:
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::RemoteSourceNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId) override;

  velox::connector::CommitStrategy getCommitStrategy() const override;
};

class VeloxBatchQueryPlanConverter : public VeloxQueryPlanConverterBase {
 public:
  using VeloxQueryPlanConverterBase::toVeloxQueryPlan;

  VeloxBatchQueryPlanConverter(
      const std::string& shuffleName,
      std::shared_ptr<std::string>&& serializedShuffleWriteInfo,
      std::shared_ptr<std::string>&& broadcastBasePath,
      velox::core::QueryCtx* queryCtx,
      velox::memory::MemoryPool* pool)
      : VeloxQueryPlanConverterBase(queryCtx, pool),
        shuffleName_(shuffleName),
        serializedShuffleWriteInfo_(std::move(serializedShuffleWriteInfo)),
        broadcastBasePath_(std::move(broadcastBasePath)) {}

  velox::core::PlanFragment toVeloxQueryPlan(
      const protocol::PlanFragment& fragment,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId) override;

 protected:
  velox::core::PlanNodePtr toVeloxQueryPlan(
      const std::shared_ptr<const protocol::RemoteSourceNode>& node,
      const std::shared_ptr<protocol::TableWriteInfo>& tableWriteInfo,
      const protocol::TaskId& taskId) override;

  velox::connector::CommitStrategy getCommitStrategy() const override;

  /// Batch exchanges go through the shuffle interface or storage, never a
  /// worker-to-worker transport, so every edge stays in-memory.
  std::string toVeloxTransportType(
      const std::shared_ptr<protocol::TransportType>& /*transportType*/)
      const override {
    return std::string{velox::core::TransportKind::kInMemory};
  }

 private:
  const std::string shuffleName_;
  const std::shared_ptr<std::string> serializedShuffleWriteInfo_;
  const std::shared_ptr<std::string> broadcastBasePath_;
};

void registerPrestoPlanNodeSerDe();

void registerPrestoTraceNodeFactories();

void parseSqlFunctionHandle(
    const std::shared_ptr<protocol::SqlFunctionHandle>& sqlFunction,
    std::vector<velox::TypePtr>& rawInputTypes,
    TypeParser& typeParser);

void parseIndexLookupCondition(
    const std::shared_ptr<protocol::RowExpression>& filter,
    const std::vector<protocol::VariableReferenceExpression>& lookupVariables,
    const VeloxExprConverter& exprConverter,
    bool acceptConstant,
    std::vector<velox::core::IndexLookupConditionPtr>& joinConditionPtrs,
    std::vector<velox::core::TypedExprPtr>& unsupportedConditions);
} // namespace facebook::presto
