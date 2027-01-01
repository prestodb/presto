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

#include "presto_cpp/main/tvf/exec/LeafTableFunctionOperator.h"

#include <glog/logging.h>

#include "velox/common/memory/MemoryArbitrator.h"
#include "velox/exec/Task.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::presto::tvf {

using namespace facebook::velox;
using namespace facebook::velox::exec;

LeafTableFunctionOperator::LeafTableFunctionOperator(
    int32_t operatorId,
    DriverCtx* driverCtx,
    const TableFunctionProcessorNodePtr& tableFunctionProcessorNode)
    : SourceOperator(
          driverCtx,
          tableFunctionProcessorNode->outputType(),
          operatorId,
          tableFunctionProcessorNode->id(),
          "LeafTableFunctionOperator"),
      driverCtx_(driverCtx),
      pool_(pool()),
      stringAllocator_(pool_),
      tableFunctionProcessorNode_(tableFunctionProcessorNode) {
  VELOX_CHECK(tableFunctionProcessorNode->sources().empty());
  VELOX_CHECK(tableFunctionProcessorNode->partitionKeys().empty());
  VELOX_CHECK(tableFunctionProcessorNode->sortingKeys().empty());
  VELOX_CHECK(tableFunctionProcessorNode->sortingOrders().empty());
}

void LeafTableFunctionOperator::initialize() {
  Operator::initialize();
  VELOX_CHECK_NOT_NULL(tableFunctionProcessorNode_);
  // TODO: Why was this needed
  // tableFunctionProcessorNode_.reset();
}

void LeafTableFunctionOperator::createTableFunctionSplitProcessor() {
  splitProcessor_ = TableFunction::createSplitProcessor(
      tableFunctionProcessorNode_->functionName(),
      tableFunctionProcessorNode_->handle(),
      pool_,
      &stringAllocator_,
      operatorCtx_->driverCtx()->queryConfig());
  VELOX_CHECK_NOT_NULL(splitProcessor_);
}

RowVectorPtr LeafTableFunctionOperator::getOutput() {
  if (noMoreSplits_) {
    return nullptr;
  }

  if (currentSplit_ == nullptr) {
    // Try to retrieve the next split. If no more splits then return.
    exec::Split split;
    blockingReason_ = driverCtx_->task->getSplitOrFuture(
        driverCtx_->driverId,
        driverCtx_->splitGroupId,
        planNodeId(),
        0,
        nullptr,
        split,
        blockingFuture_);

    if (blockingReason_ != BlockingReason::kNotBlocked) {
      return nullptr;
    }

    if (!split.hasConnectorSplit()) {
      noMoreSplits_ = true;
      return nullptr;
    }

    currentSplit_ =
        std::dynamic_pointer_cast<TableFunctionSplit>(split.connectorSplit);
    VELOX_CHECK(currentSplit_, "Invalid Table Function Split");

    createTableFunctionSplitProcessor();
  }

  // This split could be one retrieved above or a incompletely processed one
  // from the previous getOutput.
  VELOX_CHECK_NOT_NULL(currentSplit_, "No split to process.");

  // GetOutput from table function.
  VELOX_CHECK_NOT_NULL(splitProcessor_);
  auto result = splitProcessor_->apply(currentSplit_->splitHandle());
  if (result->state() == TableFunctionResult::TableFunctionState::kFinished) {
    // Clear the split as the input rows are completely consumed.
    currentSplit_ = nullptr;
    splitProcessor_ = nullptr;
    return nullptr;
  }

  if (result->state() == TableFunctionResult::TableFunctionState::kBlocked) {
    // The function is waiting on an asynchronous dependency. The future is
    // returned to the Driver from isBlocked(), and the split is retained so
    // that its processing resumes once the future is realized.
    future_ = result->takeFuture();
    return nullptr;
  }

  VELOX_CHECK_EQ(
      result->state(), TableFunctionResult::TableFunctionState::kProcessed);
  // Operator::getOutput() must return nullptr rather than an empty vector. A
  // split that produced no rows is abandoned, and the next split is processed.
  auto output = result->result();
  if (!output || output->size() == 0) {
    LOG(WARNING) << "Table function '"
                 << tableFunctionProcessorNode_->functionName()
                 << "' returned 0 rows for a split of plan node "
                 << planNodeId()
                 << ". Skipping the rest of the split and moving to the next "
                 << "split.";
    currentSplit_ = nullptr;
    splitProcessor_ = nullptr;
    return nullptr;
  }
  return output;
}

void LeafTableFunctionOperator::reclaim(
    uint64_t /*targetBytes*/,
    memory::MemoryReclaimer::Stats& stats) {
  VELOX_NYI("LeafTableFunctionOperator::reclaim not implemented");
}

} // namespace facebook::presto::tvf
