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

#include "presto_cpp/main/tvf/exec/TableFunctionOperator.h"

#include "presto_cpp/main/tvf/exec/TableFunctionPartition.h"

#include <algorithm>
#include <limits>

#include "velox/common/memory/MemoryArbitrator.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::presto::tvf {

using namespace facebook::velox;
using namespace facebook::velox::exec;

namespace {

const std::vector<RowTypePtr> requiredColumnTypes(
    const TableFunctionProcessorNodePtr& tableFunctionProcessorNode) {
  auto columns = tableFunctionProcessorNode->requiredColumns();
  auto inputType = tableFunctionProcessorNode->sources()[0]->outputType();
  std::vector<RowTypePtr> result;
  result.reserve(columns.size());
  for (const auto& sourceColumns : columns) {
    std::vector<std::string> names;
    std::vector<TypePtr> types;
    for (const auto& idx : sourceColumns) {
      names.push_back(inputType->nameOf(idx));
      types.push_back(inputType->childAt(idx));
    }
    result.push_back(ROW(std::move(names), std::move(types)));
  }
  return result;
}
} // namespace

TableFunctionOperator::TableFunctionOperator(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const TableFunctionProcessorNodePtr& tableFunctionProcessorNode)
    : Operator(
          driverCtx,
          tableFunctionProcessorNode->outputType(),
          operatorId,
          tableFunctionProcessorNode->id(),
          "TableFunctionOperator",
          tableFunctionProcessorNode->canSpill(driverCtx->queryConfig())
              ? driverCtx->makeSpillConfig(operatorId, "TableFunction")
              : std::nullopt),
      pool_(pool()),
      stringAllocator_(pool_),
      tableFunctionProcessorNode_(tableFunctionProcessorNode),
      inputType_(tableFunctionProcessorNode->sources()[0]->outputType()),
      requiredColumnTypes_(requiredColumnTypes(tableFunctionProcessorNode)),
      tableFunctionPartition_(nullptr),
      functionInput_({}) {
  tablePartitionBuild_ = std::make_unique<TablePartitionBuild>(
      tableFunctionProcessorNode,
      requiredColumnTypes_,
      pool(),
      common::PrefixSortConfig{
          driverCtx->queryConfig().prefixSortNormalizedKeyMaxBytes(),
          driverCtx->queryConfig().prefixSortMinRows(),
          driverCtx->queryConfig().prefixSortMaxStringPrefixLength()});
  numRowsPerOutput_ = outputBatchRows(tablePartitionBuild_->estimateRowSize());
}

void TableFunctionOperator::initialize() {
  Operator::initialize();
  VELOX_CHECK_NOT_NULL(tableFunctionProcessorNode_);
}

void TableFunctionOperator::createTableFunctionDataProcessor(
    const std::shared_ptr<const TableFunctionProcessorNode>& node) {
  dataProcessor_ = TableFunction::createDataProcessor(
      node->functionName(),
      node->handle(),
      pool_,
      &stringAllocator_,
      operatorCtx_->driverCtx()->queryConfig());
  VELOX_CHECK(dataProcessor_);
}

void TableFunctionOperator::addInput(RowVectorPtr input) {
  VELOX_USER_CHECK_LE(
      static_cast<int64_t>(numRows_) + input->size(),
      std::numeric_limits<vector_size_t>::max(),
      "Too many input rows for a table function: more than {} rows buffered",
      std::numeric_limits<vector_size_t>::max());
  numRows_ += input->size();
  tablePartitionBuild_->addInput(input);
}

void TableFunctionOperator::noMoreInput() {
  Operator::noMoreInput();
  tablePartitionBuild_->noMoreInput();
}

RowVectorPtr TableFunctionOperator::getOutputFromFunction() {
  VELOX_CHECK(tableFunctionPartition_);
  VELOX_CHECK(dataProcessor_);

  // This is the first call to TableFunction::apply for this partition
  // or a previous apply for this input has completed.
  if (!validFunctionInput_) {
    functionInput_ = tableFunctionPartition_->assembleInput(
        numRowsPerOutput_, numPartitionProcessedRows_);
    validFunctionInput_ = true;
  }

  // All the sources of the partition are consumed, or the partition is empty.
  const bool hasNoInput = !functionInput_.empty() &&
      std::all_of(
          functionInput_.begin(), functionInput_.end(), [](const auto& input) {
            return input == nullptr;
          });

  auto result = dataProcessor_->apply(functionInput_);
  if (result->state() == TableFunctionResult::TableFunctionState::kFinished) {
    // Skip the rest of this partition processing.
    numProcessedRows_ +=
        (tableFunctionPartition_->numRows() - numPartitionProcessedRows_);
    tableFunctionPartition_ = nullptr;
    numPartitionProcessedRows_ = 0;
    validFunctionInput_ = false;
    return nullptr;
  }

  if (result->state() == TableFunctionResult::TableFunctionState::kBlocked) {
    // The function is waiting on an asynchronous dependency. The future is
    // returned to the Driver from isBlocked(). The partition and its input are
    // retained so that processing resumes once the future is realized.
    future_ = result->takeFuture();
    return nullptr;
  }

  VELOX_CHECK_EQ(
      result->state(), TableFunctionResult::TableFunctionState::kProcessed);
  auto numFunctionInputRows = [&]() -> vector_size_t {
    // Note: This logic will return 0 for the single input row with nullptr
    // children that is sent to signal end of stream for functions with
    // multiple inputs.
    velox::vector_size_t maxInputRows = 0;
    for (const auto& input : functionInput_) {
      if (input) {
        maxInputRows = std::max(maxInputRows, input->size());
      }
    }
    return maxInputRows;
  };

  // The function can pass-through any partition row it has been given so far,
  // even if it has not consumed the last input batch yet.
  const auto numRowsSentToFunction =
      numPartitionProcessedRows_ + numFunctionInputRows();

  if (result->usedInput()) {
    // The input rows were consumed, so we need to re-assemble input at the
    // next call.
    auto numInputRows = numFunctionInputRows();
    numPartitionProcessedRows_ += numInputRows;
    numProcessedRows_ += numInputRows;
    validFunctionInput_ = false;
  }

  auto resultRows = result->result();
  if (!resultRows || resultRows->size() == 0) {
    // After the partition input is consumed, the function is called with only
    // nullptr inputs. Nothing advances then, so a function that neither
    // produces output nor finishes or blocks would be called forever.
    VELOX_USER_CHECK(
        !hasNoInput,
        "When function got no input, it should either produce output or return Blocked state");
    return nullptr;
  }

  // Append passthrough columns if any.
  auto finalResult = tableFunctionPartition_->appendPassThroughColumns(
      resultRows, numRowsSentToFunction);
  // Operator::getOutput() must return nullptr if the finalResult is empty
  // which could happen for an empty partition.
  return (finalResult && finalResult->size() > 0) ? std::move(finalResult)
                                                  : nullptr;
}

RowVectorPtr TableFunctionOperator::getOutput() {
  if (!noMoreInput_) {
    return nullptr;
  }

  auto initNewPartition = [&]() -> void {
    createTableFunctionDataProcessor(tableFunctionProcessorNode_);
    numPartitionProcessedRows_ = 0;
    validFunctionInput_ = false;
  };

  // Setup partition if needed.
  if (numRows_ == 0) {
    if (tableFunctionProcessorNode_->pruneWhenEmpty()) {
      return nullptr;
    } else {
      // The TableFunction has !pruneWhenEmpty, so we need to create an empty
      // partition and process it. For the first time getOutput() is called,
      // tableFunctionPartition_ will be nullptr, so we create an empty
      // partition and process it. If the partition was previously created, then
      // the function has not returned Finished result yet. So we simply keep
      // calling getOutputFromFunction() until the function returns
      // FinishedResult.
      if (!tableFunctionPartition_) {
        tableFunctionPartition_ = tablePartitionBuild_->emptyPartition();
        initNewPartition();
      }
    }
  } else {
    // There is no partition being processed. Either this is the first partition
    // or the previous partition has been fully processed. A
    // TableFunctionPartition is fully processed when the TableFunction returns
    // FinishedResult. If the partition rows are consumed but the TableFunction
    // has not returned FinishedResult, then the function will be invoked with
    // a vector of input nullptrs.
    if (tableFunctionPartition_ == nullptr) {
      if (tablePartitionBuild_->hasNextPartition()) {
        tableFunctionPartition_ = tablePartitionBuild_->nextPartition();
        initNewPartition();
      } else {
        // There is no partition to output.
        return nullptr;
      }
    }
  }

  return getOutputFromFunction();
}

void TableFunctionOperator::reclaim(
    uint64_t /*targetBytes*/,
    memory::MemoryReclaimer::Stats& stats) {
  VELOX_NYI("TableFunctionOperator::reclaim not implemented");
}

} // namespace facebook::presto::tvf
