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

#include "presto_cpp/main/tvf/spi/TableFunction.h"
#include "velox/common/base/Exceptions.h"
#include "velox/vector/FlatVector.h"

using namespace facebook::velox;

namespace facebook::presto::tvf {

namespace {

static const std::string START_ARGUMENT_NAME = "START";
static const std::string STOP_ARGUMENT_NAME = "STOP";
static const std::string STEP_ARGUMENT_NAME = "STEP";

class SequenceHandle : public TableFunctionHandle {
 public:
  SequenceHandle(int64_t start, int64_t stop, int64_t step)
      : start_(start), stop_(stop), step_(step) {};

  std::string_view name() const override {
    return "SequenceHandle";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = fmt::format("{}", name());
    obj["start"] = start_;
    obj["stop"] = stop_;
    obj["step"] = step_;
    return obj;
  }

  static std::shared_ptr<SequenceHandle> create(
      const folly::dynamic& obj,
      void* context) {
    return std::make_shared<SequenceHandle>(
        obj["start"].asInt(), obj["stop"].asInt(), obj["step"].asInt());
  }

  static void registerSerDe() {
    auto& registry = velox::DeserializationWithContextRegistryForSharedPtr();
    registry.Register("SequenceHandle", SequenceHandle::create);
  }

  int64_t start() const {
    return start_;
  }

  int64_t stop() const {
    return stop_;
  }

  int64_t step() const {
    return step_;
  }

 private:
  int64_t start_;
  int64_t stop_;
  int64_t step_;
};

class SequenceSplitHandle : public TableSplitHandle {
 public:
  SequenceSplitHandle(int64_t start, int64_t numSteps)
      : start_(start), numSteps_(numSteps) {};

  std::string_view name() const override {
    return "SequenceSplitHandle";
  }

  int64_t start() const {
    return start_;
  }

  int64_t numSteps() const {
    return numSteps_;
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = fmt::format("{}", name());
    obj["start"] = start_;
    obj["numSteps"] = numSteps_;
    return obj;
  }

  static std::shared_ptr<SequenceSplitHandle> create(
      const folly::dynamic& obj,
      void* context) {
    return std::make_shared<SequenceSplitHandle>(
        obj["start"].asInt(), obj["numSteps"].asInt());
  }

  static void registerSerDe() {
    auto& registry = velox::DeserializationWithContextRegistryForSharedPtr();
    registry.Register("SequenceSplitHandle", SequenceSplitHandle::create);
  }

 private:
  int64_t start_;
  int64_t numSteps_;
};

class SequenceAnalysis : public TableFunctionAnalysis {
 public:
  explicit SequenceAnalysis() : TableFunctionAnalysis() {}
};

class Sequence : public TableFunctionSplitProcessor {
 public:
  explicit Sequence(
      velox::memory::MemoryPool* pool,
      const SequenceHandle* handle)
      : TableFunctionSplitProcessor("sequence", pool, nullptr),
        step_(handle->step()) {}

  static std::unique_ptr<TableFunctionAnalysis> analyze(
      const std::unordered_map<std::string, std::shared_ptr<Argument>>& args) {
    VELOX_CHECK_GT(args.count(START_ARGUMENT_NAME), 0, "START arg not found");
    VELOX_CHECK_GT(args.count(STOP_ARGUMENT_NAME), 0, "STOP arg not found");

    auto startArg = args.at(START_ARGUMENT_NAME);
    VELOX_CHECK(startArg, "START arg is NULL");
    auto startPtr = std::dynamic_pointer_cast<ScalarArgument>(startArg);
    VELOX_CHECK(startPtr, "START arg is not a scalar");
    auto startVector =
        startPtr->value()->template as<ConstantVector<int64_t>>();
    VELOX_USER_CHECK(!startVector->isNullAt(0), "Start is null");
    auto startVal = startVector->valueAt(0);

    auto stopArg = args.at(STOP_ARGUMENT_NAME);
    VELOX_CHECK(stopArg, "STOP arg is NULL");
    auto stopPtr = std::dynamic_pointer_cast<ScalarArgument>(stopArg);
    VELOX_CHECK(stopPtr, "STOP arg is not a scalar");
    auto stopVector = stopPtr->value()->template as<ConstantVector<int64_t>>();
    VELOX_USER_CHECK(!stopVector->isNullAt(0), "Stop is null");
    auto stopVal = stopVector->valueAt(0);

    auto stepArg = args.at(STEP_ARGUMENT_NAME);
    VELOX_CHECK(stepArg, "STEP arg is NULL");
    auto stepPtr = std::dynamic_pointer_cast<ScalarArgument>(stepArg);
    VELOX_CHECK(stepPtr, "STEP arg is not a scalar");
    auto stepVector = stepPtr->value()->template as<ConstantVector<int64_t>>();
    VELOX_USER_CHECK(!stepVector->isNullAt(0), "Step is null");
    auto stepVal = stepVector->valueAt(0);

    if (stopVal > startVal) {
      VELOX_USER_CHECK_GT(
          stepVal,
          0,
          "Step must be positive for sequence [{}, {}]",
          startVal,
          stopVal);
    } else if (stopVal < startVal) {
      VELOX_USER_CHECK_LT(
          stepVal,
          0,
          "Step must be negative for sequence [{}, {}]",
          startVal,
          stopVal);
    }

    auto handle = std::make_shared<SequenceHandle>(startVal, stopVal, stepVal);
    auto analysis = std::make_unique<SequenceAnalysis>();
    analysis->tableFunctionHandle_ = handle;
    return analysis;
  }

  std::shared_ptr<TableFunctionResult> apply(
      const std::shared_ptr<const TableSplitHandle>& split) override {
    auto sequenceSplit =
        std::dynamic_pointer_cast<const SequenceSplitHandle>(split);
    VELOX_CHECK(sequenceSplit, "Split was not a SequenceSplitHandle");

    if (processed_) {
      processed_ = false;
      return std::make_shared<TableFunctionResult>(
          TableFunctionResult::TableFunctionState::kFinished);
    }

    VELOX_CHECK(!processed_);

    auto start = sequenceSplit->start();
    auto numSteps = sequenceSplit->numSteps();
    auto sequenceCol =
        BaseVector::create<FlatVector<int64_t>>(BIGINT(), numSteps, pool_);
    auto rawValues = sequenceCol->values()->asMutable<int64_t>();
    // The values always fit in int64, but start + i * step_ can overflow in
    // intermediate steps when the range is wider than INT64_MAX. Compute with
    // unsigned wrap-around arithmetic, which gives the exact result.
    const auto unsignedStart = static_cast<uint64_t>(start);
    const auto unsignedStep = static_cast<uint64_t>(step_);
    for (auto i = 0; i < numSteps; i++) {
      rawValues[i] = static_cast<int64_t>(
          unsignedStart + static_cast<uint64_t>(i) * unsignedStep);
    }

    auto result =
        BaseVector::create<RowVector>(ROW({BIGINT()}), numSteps, pool_);
    result->childAt(0) = sequenceCol;

    processed_ = true;
    return std::make_shared<TableFunctionResult>(true, result);
  }

  static std::vector<TableSplitHandlePtr> getSplits(
      const TableFunctionHandlePtr& handle) {
    static const int64_t kMaxSteps = 1000000;
    auto sequenceHandle =
        std::dynamic_pointer_cast<const SequenceHandle>(handle);
    VELOX_CHECK_NOT_NULL(sequenceHandle, "Invalid sequence handle");

    auto start = sequenceHandle->start();
    auto stop = sequenceHandle->stop();
    auto step = sequenceHandle->step();

    // if start == stop, return single element (step doesn't matter)
    if (start == stop) {
      auto split = std::make_shared<SequenceSplitHandle>(start, 1);
      return {split};
    }

    VELOX_USER_CHECK_NE(step, 0, "Step cannot be zero when start != stop");

    VELOX_USER_CHECK(
        (stop > start && step > 0) || (stop < start && step < 0),
        "Step sign does not move start toward stop: start={}, stop={}, step={}",
        start,
        stop,
        step);

    int128_t numSteps =
        (static_cast<int128_t>(stop) - static_cast<int128_t>(start)) / step + 1;

    // ensure numSteps is positive
    VELOX_USER_CHECK_GT(
        numSteps,
        0,
        "Invalid sequence: start={}, stop={}, step={} produces no elements",
        start,
        stop,
        step);

    int128_t numSplits = numSteps / kMaxSteps + 1;
    std::vector<TableSplitHandlePtr> splits;
    splits.reserve(static_cast<int64_t>(numSplits));
    int64_t splitStart = start;
    while (numSteps > 0) {
      int64_t splitSteps = numSteps < static_cast<int128_t>(kMaxSteps)
          ? static_cast<int64_t>(numSteps)
          : kMaxSteps;
      auto sequenceSplit =
          std::make_shared<SequenceSplitHandle>(splitStart, splitSteps);
      splits.push_back(sequenceSplit);
      numSteps -= splitSteps;
      if (numSteps > 0) {
        // The next split start is a sequence element, so it fits in int64, but
        // splitSteps * step can overflow. Skip the update after the last split
        // and use unsigned wrap-around arithmetic otherwise.
        splitStart = static_cast<int64_t>(
            static_cast<uint64_t>(splitStart) +
            static_cast<uint64_t>(splitSteps) * static_cast<uint64_t>(step));
      }
    }
    return splits;
  }

 private:
  int64_t step_;
  bool processed_{false};
};
} // namespace

void registerSequence(const std::string& name) {
  TableArgumentSpecList argSpecs;
  argSpecs.push_back(
      std::make_shared<ScalarArgumentSpecification>(
          START_ARGUMENT_NAME, BIGINT(), false, "0"));
  argSpecs.push_back(
      std::make_shared<ScalarArgumentSpecification>(
          STOP_ARGUMENT_NAME, BIGINT(), true));
  argSpecs.push_back(
      std::make_shared<ScalarArgumentSpecification>(
          STEP_ARGUMENT_NAME, BIGINT(), false, "1"));

  std::vector<std::string> names = {"sequential_number"};
  std::vector<TypePtr> types = {BIGINT()};
  auto returnType = std::make_shared<Descriptor>(names, types);

  registerTableFunction(
      name,
      argSpecs,
      std::make_shared<DescribedTableReturnTypeSpecification>(returnType),
      Sequence::analyze,
      TableFunction::defaultCreateDataProcessor,
      [](const TableFunctionHandlePtr& handle,
         velox::memory::MemoryPool* pool,
         velox::HashStringAllocator* /*stringAllocator*/,
         const velox::core::QueryConfig& /*queryConfig*/)
          -> std::unique_ptr<TableFunctionSplitProcessor> {
        auto sequenceHandle = dynamic_cast<const SequenceHandle*>(handle.get());
        return std::make_unique<Sequence>(pool, sequenceHandle);
      },
      Sequence::getSplits);
  SequenceHandle::registerSerDe();
  SequenceSplitHandle::registerSerDe();
}

} // namespace facebook::presto::tvf
