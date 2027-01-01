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
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <mutex>
#include <thread>

#include "presto_cpp/main/tvf/core/TableFunctionProcessorNode.h"
#include "presto_cpp/main/tvf/exec/TableFunctionSplit.h"
#include "presto_cpp/main/tvf/exec/TableFunctionTranslator.h"
#include "presto_cpp/main/tvf/tests/PlanBuilder.h"

#include "velox/common/future/VeloxPromise.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/parse/TypeResolver.h"

using namespace facebook::presto::tvf;

namespace facebook::velox::exec::test {
namespace {

class TestHandle : public TableFunctionHandle {
 public:
  std::string_view name() const override {
    return "TestHandle";
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = "TestHandle";
    return obj;
  }

  static std::shared_ptr<TestHandle> create(const folly::dynamic&, void*) {
    return std::make_shared<TestHandle>();
  }
};

class TestSplitHandle : public TableSplitHandle {
 public:
  explicit TestSplitHandle(int id) : id_(id) {}

  std::string_view name() const override {
    return "TestSplitHandle";
  }

  int id() const {
    return id_;
  }

  folly::dynamic serialize() const override {
    folly::dynamic obj = folly::dynamic::object;
    obj["name"] = "TestSplitHandle";
    obj["id"] = id_;
    return obj;
  }

  static std::shared_ptr<TestSplitHandle> create(
      const folly::dynamic& obj,
      void*) {
    return std::make_shared<TestSplitHandle>(obj["id"].asInt());
  }

 private:
  const int id_;
};

// A leaf function that processes two splits. The first split returns an empty
// batch, followed by rows that are never read because the split is skipped.
// The second split returns rows and finishes.
class EmptyBatchSplitProcessor : public TableFunctionSplitProcessor {
 public:
  explicit EmptyBatchSplitProcessor(memory::MemoryPool* pool)
      : TableFunctionSplitProcessor("empty_batch_leaf", pool, nullptr) {}

  std::shared_ptr<TableFunctionResult> apply(
      const TableSplitHandlePtr& split) override {
    const auto id = dynamic_cast<const TestSplitHandle*>(split.get())->id();
    const auto call = numCalls_++;
    if (id == 0) {
      if (call == 0) {
        return std::make_shared<TableFunctionResult>(
            true, BaseVector::create<RowVector>(ROW({BIGINT()}), 0, pool_));
      }
      // Not reached when the empty batch skips the rest of the split.
      return makeRows({100, 200});
    }
    if (call == 0) {
      return makeRows({1, 2, 3});
    }
    return std::make_shared<TableFunctionResult>(
        TableFunctionResult::TableFunctionState::kFinished);
  }

 private:
  std::shared_ptr<TableFunctionResult> makeRows(
      const std::vector<int64_t>& rows) {
    auto values =
        BaseVector::create<FlatVector<int64_t>>(BIGINT(), rows.size(), pool_);
    for (auto i = 0; i < rows.size(); ++i) {
      values->set(i, rows[i]);
    }
    return std::make_shared<TableFunctionResult>(
        true,
        std::make_shared<RowVector>(
            pool_,
            ROW({BIGINT()}),
            nullptr,
            rows.size(),
            std::vector<VectorPtr>{values}));
  }

  int numCalls_{0};
};

// A function that consumes its input without producing output, and then does
// not finish when it is called without any input.
class NoOutputDataProcessor : public TableFunctionDataProcessor {
 public:
  explicit NoOutputDataProcessor(memory::MemoryPool* pool)
      : TableFunctionDataProcessor("no_output_data", pool, nullptr) {}

  std::shared_ptr<TableFunctionResult> apply(
      const std::vector<RowVectorPtr>& input) override {
    const bool usedInput = input.at(0) != nullptr;
    return std::make_shared<TableFunctionResult>(usedInput, nullptr);
  }
};

// State shared between a test and the blocking test functions, which the
// framework creates through factories.
struct BlockingTestState {
  std::atomic<int> applyCalls{0};
  std::atomic<int> blockedCalls{0};
  // Set by the thread that realizes the future, right before realizing it.
  std::atomic<bool> futureRealized{false};
  // Whether the future was realized when the function was resumed.
  std::atomic<bool> resumedAfterRealized{false};
  // The first column of the input of the first two calls of the data function.
  std::mutex mutex;
  const BaseVector* firstInput{nullptr};
  const BaseVector* secondInput{nullptr};
  std::vector<std::thread> threads;

  void reset() {
    applyCalls = 0;
    blockedCalls = 0;
    futureRealized = false;
    resumedAfterRealized = false;
    firstInput = nullptr;
    secondInput = nullptr;
  }

  // Returns a future that is realized shortly later by another thread, as the
  // asynchronous dependency of a table function would be.
  ContinueFuture realizeLater() {
    auto [promise, future] = makeVeloxContinuePromiseContract("blocked test");
    std::lock_guard<std::mutex> l(mutex);
    threads.emplace_back([this, p = std::move(promise)]() mutable {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      futureRealized = true;
      p.setValue();
    });
    return std::move(future);
  }

  void join() {
    std::vector<std::thread> toJoin;
    {
      std::lock_guard<std::mutex> l(mutex);
      toJoin.swap(threads);
    }
    for (auto& thread : toJoin) {
      thread.join();
    }
  }
};

BlockingTestState& blockingState() {
  static BlockingTestState state;
  return state;
}

// A leaf function that blocks on its first call, and then returns rows and
// finishes.
class BlockingSplitProcessor : public TableFunctionSplitProcessor {
 public:
  explicit BlockingSplitProcessor(memory::MemoryPool* pool)
      : TableFunctionSplitProcessor("blocking_leaf", pool, nullptr) {}

  std::shared_ptr<TableFunctionResult> apply(
      const TableSplitHandlePtr& /*split*/) override {
    auto& state = blockingState();
    switch (state.applyCalls++) {
      case 0:
        ++state.blockedCalls;
        return std::make_shared<TableFunctionResult>(state.realizeLater());
      case 1: {
        state.resumedAfterRealized = state.futureRealized.load();
        auto values =
            BaseVector::create<FlatVector<int64_t>>(BIGINT(), 3, pool_);
        for (auto i = 0; i < 3; ++i) {
          values->set(i, i + 1);
        }
        return std::make_shared<TableFunctionResult>(
            true,
            std::make_shared<RowVector>(
                pool_,
                ROW({BIGINT()}),
                nullptr,
                3,
                std::vector<VectorPtr>{values}));
      }
      default:
        return std::make_shared<TableFunctionResult>(
            TableFunctionResult::TableFunctionState::kFinished);
    }
  }
};

// An identity function that blocks on its first call without using its input.
// It is called again with the same input once the future is realized.
class BlockingDataProcessor : public TableFunctionDataProcessor {
 public:
  explicit BlockingDataProcessor(memory::MemoryPool* pool)
      : TableFunctionDataProcessor("blocking_data", pool, nullptr) {}

  std::shared_ptr<TableFunctionResult> apply(
      const std::vector<RowVectorPtr>& input) override {
    auto& state = blockingState();
    const auto call = state.applyCalls++;
    if (input.at(0) == nullptr) {
      return std::make_shared<TableFunctionResult>(
          TableFunctionResult::TableFunctionState::kFinished);
    }
    if (call == 0) {
      state.firstInput = input.at(0).get();
      ++state.blockedCalls;
      return std::make_shared<TableFunctionResult>(state.realizeLater());
    }
    state.secondInput = input.at(0).get();
    state.resumedAfterRealized = state.futureRealized.load();
    return std::make_shared<TableFunctionResult>(true, input.at(0));
  }
};

class TestAnalysis : public TableFunctionAnalysis {};

} // namespace

class TableFunctionOperatorTest : public OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    blockingState().reset();
  }

  void TearDown() override {
    blockingState().join();
    OperatorTestBase::TearDown();
  }

  TableFunctionOperatorTest() {
    parse::registerTypeResolver();
    Type::registerSerDe();
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();

    auto& registry = DeserializationWithContextRegistryForSharedPtr();
    registry.Register(
        "TableFunctionProcessorNode",
        presto::tvf::TableFunctionProcessorNode::create);
    registry.Register("TestHandle", TestHandle::create);
    registry.Register("TestSplitHandle", TestSplitHandle::create);

    velox::exec::Operator::registerOperator(
        std::make_unique<TableFunctionTranslator>());

    registerTableFunction(
        "empty_batch_leaf",
        {},
        std::make_shared<DescribedTableReturnTypeSpecification>(
            std::make_shared<Descriptor>(
                std::vector<std::string>{"x"}, std::vector<TypePtr>{BIGINT()})),
        [](const auto&) {
          auto analysis = std::make_unique<TestAnalysis>();
          analysis->tableFunctionHandle_ = std::make_shared<TestHandle>();
          return analysis;
        },
        TableFunction::defaultCreateDataProcessor,
        [](const TableFunctionHandlePtr&,
           memory::MemoryPool* pool,
           HashStringAllocator*,
           const core::QueryConfig&) {
          return std::make_unique<EmptyBatchSplitProcessor>(pool);
        },
        [](const TableFunctionHandlePtr&) {
          return std::vector<TableSplitHandlePtr>{
              std::make_shared<TestSplitHandle>(0),
              std::make_shared<TestSplitHandle>(1)};
        });

    TableArgumentSpecList argSpecs;
    argSpecs.push_back(
        std::make_shared<TableArgumentSpecification>(
            "INPUT", /*rowSemantics=*/false, /*pruneWhenEmpty=*/false, false));
    registerTableFunction(
        "no_output_data",
        argSpecs,
        std::make_shared<GenericTableReturnTypeSpecification>(),
        [](const auto& args) {
          auto input =
              std::dynamic_pointer_cast<TableArgument>(args.at("INPUT"));
          auto analysis = std::make_unique<TestAnalysis>();
          analysis->tableFunctionHandle_ = std::make_shared<TestHandle>();
          analysis->returnType_ = std::make_shared<Descriptor>(
              input->rowType()->names(), input->rowType()->children());
          analysis->requiredColumns_ = {{"INPUT", {0}}};
          return analysis;
        },
        [](const TableFunctionHandlePtr&,
           memory::MemoryPool* pool,
           HashStringAllocator*,
           const core::QueryConfig&) {
          return std::make_unique<NoOutputDataProcessor>(pool);
        });

    registerTableFunction(
        "blocking_leaf",
        {},
        std::make_shared<DescribedTableReturnTypeSpecification>(
            std::make_shared<Descriptor>(
                std::vector<std::string>{"x"}, std::vector<TypePtr>{BIGINT()})),
        [](const auto&) {
          auto analysis = std::make_unique<TestAnalysis>();
          analysis->tableFunctionHandle_ = std::make_shared<TestHandle>();
          return analysis;
        },
        TableFunction::defaultCreateDataProcessor,
        [](const TableFunctionHandlePtr&,
           memory::MemoryPool* pool,
           HashStringAllocator*,
           const core::QueryConfig&) {
          return std::make_unique<BlockingSplitProcessor>(pool);
        },
        [](const TableFunctionHandlePtr&) {
          return std::vector<TableSplitHandlePtr>{
              std::make_shared<TestSplitHandle>(0)};
        });

    TableArgumentSpecList blockingArgSpecs;
    blockingArgSpecs.push_back(
        std::make_shared<TableArgumentSpecification>(
            "INPUT", /*rowSemantics=*/false, /*pruneWhenEmpty=*/false, false));
    registerTableFunction(
        "blocking_data",
        blockingArgSpecs,
        std::make_shared<GenericTableReturnTypeSpecification>(),
        [](const auto& args) {
          auto input =
              std::dynamic_pointer_cast<TableArgument>(args.at("INPUT"));
          auto analysis = std::make_unique<TestAnalysis>();
          analysis->tableFunctionHandle_ = std::make_shared<TestHandle>();
          analysis->returnType_ = std::make_shared<Descriptor>(
              input->rowType()->names(), input->rowType()->children());
          analysis->requiredColumns_ = {{"INPUT", {0}}};
          return analysis;
        },
        [](const TableFunctionHandlePtr&,
           memory::MemoryPool* pool,
           HashStringAllocator*,
           const core::QueryConfig&) {
          return std::make_unique<BlockingDataProcessor>(pool);
        });
  }
};

// A split whose processor returns an empty batch is skipped with a warning, and
// the next split is processed. The query does not fail.
TEST_F(TableFunctionOperatorTest, leafEmptyBatch) {
  auto plan = exec::test::PlanBuilder()
                  .addNode(addTvfNode("empty_batch_leaf"))
                  .planNode();
  auto tvfNode =
      std::dynamic_pointer_cast<const TableFunctionProcessorNode>(plan);
  std::vector<velox::exec::Split> splits;
  for (const auto& split :
       TableFunction::getSplits("empty_batch_leaf", tvfNode->handle())) {
    splits.push_back(
        velox::exec::Split(std::make_shared<TableFunctionSplit>(split)));
  }

  AssertQueryBuilder(plan).splits(splits).assertResults(
      makeRowVector({makeFlatVector<int64_t>({1, 2, 3})}));
}

// A function that neither produces output nor finishes once its input is
// consumed would be called forever, so the query fails.
TEST_F(TableFunctionOperatorTest, noOutputWithoutInput) {
  auto data = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  args.emplace(
      "INPUT", std::make_shared<TableArgument>(asRowType(data->type())));
  auto plan = exec::test::PlanBuilder()
                  .values({data})
                  .addNode(addTvfNode("no_output_data", args))
                  .planNode();

  try {
    AssertQueryBuilder(plan).copyResults(pool());
    FAIL() << "Expected an exception";
  } catch (const VeloxUserError& e) {
    EXPECT_NE(
        std::string(e.message())
            .find(
                "When function got no input, it should either produce output or return Blocked state"),
        std::string::npos)
        << e.message();
  }
}

// A split processor that blocks resumes the same split once the future is
// realized. The split is not dropped, and it is not restarted.
TEST_F(TableFunctionOperatorTest, leafBlocked) {
  auto plan =
      exec::test::PlanBuilder().addNode(addTvfNode("blocking_leaf")).planNode();
  auto tvfNode =
      std::dynamic_pointer_cast<const TableFunctionProcessorNode>(plan);
  std::vector<velox::exec::Split> splits;
  for (const auto& split :
       TableFunction::getSplits("blocking_leaf", tvfNode->handle())) {
    splits.push_back(
        velox::exec::Split(std::make_shared<TableFunctionSplit>(split)));
  }

  AssertQueryBuilder(plan).splits(splits).assertResults(
      makeRowVector({makeFlatVector<int64_t>({1, 2, 3})}));

  const auto& state = blockingState();
  EXPECT_EQ(state.blockedCalls, 1);
  // Blocked, rows, and finished.
  EXPECT_EQ(state.applyCalls, 3);
  // The driver waited for the future before resuming the function.
  EXPECT_TRUE(state.resumedAfterRealized);
}

// A data processor that blocks is called again with the same input once the
// future is realized. The input is neither lost nor assembled twice.
TEST_F(TableFunctionOperatorTest, dataBlocked) {
  auto data = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  std::unordered_map<std::string, std::shared_ptr<Argument>> args;
  args.emplace(
      "INPUT", std::make_shared<TableArgument>(asRowType(data->type())));
  auto plan = exec::test::PlanBuilder()
                  .values({data})
                  .addNode(addTvfNode("blocking_data", args))
                  .planNode();

  AssertQueryBuilder(plan).assertResults(data);

  const auto& state = blockingState();
  EXPECT_EQ(state.blockedCalls, 1);
  // Blocked, rows, and finished.
  EXPECT_EQ(state.applyCalls, 3);
  ASSERT_NE(state.firstInput, nullptr);
  EXPECT_EQ(state.firstInput, state.secondInput);
  // The driver waited for the future before resuming the function.
  EXPECT_TRUE(state.resumedAfterRealized);
}

} // namespace facebook::velox::exec::test
