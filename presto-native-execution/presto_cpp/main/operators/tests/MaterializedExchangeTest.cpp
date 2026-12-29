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
#include <folly/ScopeGuard.h>
#include <folly/Uri.h>
#include <folly/init/Init.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>

#include <boost/range/algorithm/find_if.hpp>

#include <chrono>
#include <cstring>
#include <exception>
#include <memory>
#include <thread>
#include <utility>

#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/common/tests/MutableConfigs.h"
#include "presto_cpp/main/operators/LocalShuffle.h"
#include "presto_cpp/main/operators/MaterializedExchange.h"
#include "presto_cpp/main/operators/MaterializedOutput.h"
#include "presto_cpp/main/operators/MaterializedOutputBuffer.h"
#include "presto_cpp/main/operators/ShuffleExchangeSource.h"
#include "presto_cpp/main/operators/ShuffleRead.h"
#include "presto_cpp/main/operators/tests/TestCursor.h"

#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/testutil/TestValue.h"
#include "velox/exec/Exchange.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/InMemoryExchangeClient.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TaskMonitor.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

using namespace facebook::velox;
using namespace facebook::velox::common::testutil;
using namespace facebook::presto;
using namespace facebook::presto::operators;
using namespace ::testing;

namespace facebook::presto::operators::test {
namespace {

std::string makeTaskId(
    const std::string& prefix,
    int num,
    const std::string& shuffleInfo = "") {
  auto url = fmt::format("batch://{}-{}", prefix, num);
  if (shuffleInfo.empty()) {
    return url;
  }
  return url + "?shuffleInfo=" + shuffleInfo;
}

void registerExchangeSource(const std::string& shuffleName) {
  exec::ExchangeSource::factories().clear();
  exec::ExchangeSource::registerFactory(
      [shuffleName](
          const std::string& taskId,
          int destination,
          const std::shared_ptr<exec::ExchangeQueue>& queue,
          memory::MemoryPool* pool) -> std::shared_ptr<exec::ExchangeSource> {
        if (!taskId.starts_with("batch://")) {
          return nullptr;
        }
        auto uri = folly::Uri(taskId);
        auto queryParams = uri.getQueryParams();
        auto it = boost::range::find_if(queryParams, [](const auto& pair) {
          return pair.first == "shuffleInfo";
        });
        EXPECT_NE(it, queryParams.end())
            << "No shuffle read info provided in taskId: " << taskId;

        return std::make_shared<ShuffleExchangeSource>(
            taskId,
            destination,
            queue,
            ShuffleInterfaceFactory::factory(shuffleName)
                ->createReader(it->second, destination, pool),
            pool);
      });
}

std::string localShuffleWriteInfo(
    const std::string& rootPath,
    uint32_t numPartitions) {
  return LocalShuffleWriteInfo{
      .rootPath = rootPath,
      .queryId = "query_id",
      .numPartitions = numPartitions,
      .shuffleId = 0,
      .sortedShuffle = false}
      .serialize();
}

std::string localShuffleReadInfo(
    const std::string& rootPath,
    uint32_t partition) {
  return LocalShuffleReadInfo{
      .rootPath = rootPath,
      .queryId = "query_id",
      .partitionIds = {fmt::format("shuffle_0_0_{}", partition)},
      .sortedShuffle = false}
      .serialize();
}

// ShuffleWriter that delegates all operations to a real writer but throws
// from noMoreData(success=true) to simulate a writer close failure.
class FailingCloseShuffleWriter : public ShuffleWriter {
 public:
  explicit FailingCloseShuffleWriter(std::shared_ptr<ShuffleWriter> delegate)
      : delegate_(std::move(delegate)) {}

  void collect(int32_t partition, std::string_view key, std::string_view data)
      override {
    delegate_->collect(partition, key, data);
  }

  void noMoreData(bool success) override {
    if (success) {
      VELOX_FAIL("Simulated writer close failure");
    }
    delegate_->noMoreData(success);
  }

  folly::F14FastMap<std::string, int64_t> stats() const override {
    return delegate_->stats();
  }

 private:
  std::shared_ptr<ShuffleWriter> delegate_;
};

// Factory that wraps another factory's writer in FailingCloseShuffleWriter.
class FailingCloseShuffleFactory : public ShuffleInterfaceFactory {
 public:
  explicit FailingCloseShuffleFactory(ShuffleInterfaceFactory* delegate)
      : delegate_(delegate) {}

  std::shared_ptr<ShuffleReader> createReader(
      const std::string& serializedShuffleInfo,
      int32_t partition,
      velox::memory::MemoryPool* pool) override {
    return delegate_->createReader(serializedShuffleInfo, partition, pool);
  }

  std::shared_ptr<ShuffleWriter> createWriter(
      const std::string& serializedShuffleInfo,
      velox::memory::MemoryPool* pool) override {
    return std::make_shared<FailingCloseShuffleWriter>(
        delegate_->createWriter(serializedShuffleInfo, pool));
  }

 private:
  ShuffleInterfaceFactory* delegate_;
};

class RecordingShuffleWriter : public ShuffleWriter {
 public:
  RecordingShuffleWriter(
      std::shared_ptr<ShuffleWriter> delegate,
      std::shared_ptr<std::vector<size_t>> collectSizes)
      : delegate_(std::move(delegate)),
        collectSizes_(std::move(collectSizes)) {}

  void collect(int32_t partition, std::string_view key, std::string_view data)
      override {
    collectSizes_->push_back(data.size());
    delegate_->collect(partition, key, data);
  }

  void noMoreData(bool success) override {
    delegate_->noMoreData(success);
  }

  folly::F14FastMap<std::string, int64_t> stats() const override {
    return delegate_->stats();
  }

 private:
  std::shared_ptr<ShuffleWriter> delegate_;
  std::shared_ptr<std::vector<size_t>> collectSizes_;
};

class RecordingShuffleFactory : public ShuffleInterfaceFactory {
 public:
  explicit RecordingShuffleFactory(ShuffleInterfaceFactory* delegate)
      : delegate_(delegate),
        collectSizes_(std::make_shared<std::vector<size_t>>()) {}

  std::shared_ptr<ShuffleReader> createReader(
      const std::string& serializedShuffleInfo,
      int32_t partition,
      velox::memory::MemoryPool* pool) override {
    return delegate_->createReader(serializedShuffleInfo, partition, pool);
  }

  std::shared_ptr<ShuffleWriter> createWriter(
      const std::string& serializedShuffleInfo,
      velox::memory::MemoryPool* pool) override {
    return std::make_shared<RecordingShuffleWriter>(
        delegate_->createWriter(serializedShuffleInfo, pool), collectSizes_);
  }

  const std::vector<size_t>& collectSizes() const {
    return *collectSizes_;
  }

 private:
  ShuffleInterfaceFactory* delegate_;
  std::shared_ptr<std::vector<size_t>> collectSizes_;
};

// Holds the first collect() while the test exercises flush serialization and
// backpressure.
class BlockingCollectShuffleWriter : public ShuffleWriter {
 public:
  BlockingCollectShuffleWriter(
      std::shared_ptr<ShuffleWriter> delegate,
      folly::Baton<>* collectReached,
      folly::Baton<>* releaseCollect)
      : delegate_(std::move(delegate)),
        collectReached_(collectReached),
        releaseCollect_(releaseCollect) {}

  void collect(int32_t partition, std::string_view key, std::string_view data)
      override {
    const auto active = activeCollects_.fetch_add(1) + 1;
    auto maxActive = maxActiveCollects_.load();
    while (active > maxActive &&
           !maxActiveCollects_.compare_exchange_weak(maxActive, active)) {
    }
    SCOPE_EXIT {
      --activeCollects_;
    };
    collectSizes_.withWLock([&](auto& sizes) { sizes.push_back(data.size()); });
    if (!blockedOnce_.exchange(true)) {
      collectReached_->post();
      releaseCollect_->wait();
    }
    delegate_->collect(partition, key, data);
  }

  void noMoreData(bool success) override {
    delegate_->noMoreData(success);
  }

  folly::F14FastMap<std::string, int64_t> stats() const override {
    return delegate_->stats();
  }

  int maxActiveCollects() const {
    return maxActiveCollects_;
  }

  std::vector<size_t> collectSizes() const {
    return collectSizes_.copy();
  }

 private:
  std::shared_ptr<ShuffleWriter> delegate_;
  folly::Baton<>* const collectReached_;
  folly::Baton<>* const releaseCollect_;
  std::atomic<bool> blockedOnce_{false};
  std::atomic<int> activeCollects_{0};
  std::atomic<int> maxActiveCollects_{0};
  folly::Synchronized<std::vector<size_t>> collectSizes_;
};

class BlockingCollectShuffleFactory : public ShuffleInterfaceFactory {
 public:
  BlockingCollectShuffleFactory(
      ShuffleInterfaceFactory* delegate,
      folly::Baton<>* collectReached,
      folly::Baton<>* releaseCollect)
      : delegate_(delegate),
        collectReached_(collectReached),
        releaseCollect_(releaseCollect) {}

  std::shared_ptr<ShuffleReader> createReader(
      const std::string& serializedShuffleInfo,
      int32_t partition,
      velox::memory::MemoryPool* pool) override {
    return delegate_->createReader(serializedShuffleInfo, partition, pool);
  }

  std::shared_ptr<ShuffleWriter> createWriter(
      const std::string& serializedShuffleInfo,
      velox::memory::MemoryPool* pool) override {
    auto writer = std::make_shared<BlockingCollectShuffleWriter>(
        delegate_->createWriter(serializedShuffleInfo, pool),
        collectReached_,
        releaseCollect_);
    writer_ = writer;
    return writer;
  }

  std::shared_ptr<BlockingCollectShuffleWriter> writer() const {
    return writer_.lock();
  }

 private:
  ShuffleInterfaceFactory* delegate_;
  folly::Baton<>* const collectReached_;
  folly::Baton<>* const releaseCollect_;
  std::weak_ptr<BlockingCollectShuffleWriter> writer_;
};

// Holds the first collect() until released, and records what reaches the
// writer around noMoreData(false). With 'failAfterStop', that collect() fails
// once stopCollecting() has run, as a writer whose collect() waits for memory
// does. With 'releaseOnStop', stopCollecting() releases that collect() and
// waits up to a second for noMoreData() before it returns.
class AbortObservingShuffleWriter : public ShuffleWriter {
 public:
  AbortObservingShuffleWriter(
      // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
      folly::Baton<>* collectReached,
      // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
      folly::Baton<>* releaseCollect,
      const bool failAfterStop,
      const bool releaseOnStop = false) noexcept
      : collectReached_(collectReached),
        releaseCollect_(releaseCollect),
        failAfterStop_(failAfterStop),
        releaseOnStop_(releaseOnStop) {}

  void collect(
      int32_t /*partition*/,
      std::string_view /*key*/,
      std::string_view /*data*/) override {
    ++activeCollects_;
    SCOPE_EXIT {
      --activeCollects_;
    };
    ++numCollects_;
    if (numNoMoreData_ > 0) {
      ++collectsAfterNoMoreData_;
    }
    if (!blockedOnce_.exchange(true)) {
      VELOX_CHECK_NOT_NULL(collectReached_);
      VELOX_CHECK_NOT_NULL(releaseCollect_);
      collectReached_->post();
      releaseCollect_->wait();
      if (failAfterStop_ && numStops_ > 0) {
        VELOX_FAIL("collect() stopped");
      }
    }
  }

  void noMoreData(const bool success) override {
    if (activeCollects_ > 0) {
      ++noMoreDataDuringCollect_;
    }
    if (stopping_) {
      ++noMoreDataDuringStop_;
    }
    success_ = success;
    noMoreDataThread_ = std::this_thread::get_id();
    ++numNoMoreData_;
    if (releaseOnStop_) {
      noMoreDataCalled_.post();
    }
  }

  void stopCollecting() override {
    ++numStops_;
    if (releaseOnStop_) {
      VELOX_CHECK_NOT_NULL(releaseCollect_);
      stopping_ = true;
      releaseCollect_->post();
      noMoreDataCalled_.try_wait_for(std::chrono::seconds(1));
      stopping_ = false;
    }
  }

  folly::F14FastMap<std::string, int64_t> stats() const noexcept override {
    return {};
  }

  int numCollects() const noexcept {
    return numCollects_;
  }

  int collectsAfterNoMoreData() const noexcept {
    return collectsAfterNoMoreData_;
  }

  int numNoMoreData() const noexcept {
    return numNoMoreData_;
  }

  int noMoreDataDuringCollect() const noexcept {
    return noMoreDataDuringCollect_;
  }

  int numStops() const noexcept {
    return numStops_;
  }

  int noMoreDataDuringStop() const noexcept {
    return noMoreDataDuringStop_;
  }

  bool success() const noexcept {
    return success_;
  }

  // Read only after the calling thread has been joined.
  std::thread::id noMoreDataThread() const noexcept {
    return noMoreDataThread_;
  }

 private:
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<>* const collectReached_;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<>* const releaseCollect_;
  const bool failAfterStop_;
  const bool releaseOnStop_;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> noMoreDataCalled_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> blockedOnce_{false};
  std::atomic<int> activeCollects_{0};
  std::atomic<int> numCollects_{0};
  std::atomic<int> collectsAfterNoMoreData_{0};
  std::atomic<int> numNoMoreData_{0};
  std::atomic<int> noMoreDataDuringCollect_{0};
  std::atomic<int> numStops_{0};
  std::atomic<int> noMoreDataDuringStop_{0};
  std::atomic<bool> success_{true};
  std::thread::id noMoreDataThread_;
};

// stopCollecting() throws once it has done what the base writer does.
class ThrowingStopShuffleWriter : public AbortObservingShuffleWriter {
 public:
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  using AbortObservingShuffleWriter::AbortObservingShuffleWriter;

  void stopCollecting() override {
    AbortObservingShuffleWriter::stopCollecting();
    VELOX_FAIL("stopCollecting() failed");
  }
};

// noMoreData(false) throws once it has done what the base writer does.
class FailingAbortShuffleWriter : public AbortObservingShuffleWriter {
 public:
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  using AbortObservingShuffleWriter::AbortObservingShuffleWriter;

  void noMoreData(const bool success) override {
    AbortObservingShuffleWriter::noMoreData(success);
    if (!success) {
      VELOX_FAIL("noMoreData(false) failed");
    }
  }
};

class AbortObservingShuffleFactory : public ShuffleInterfaceFactory {
 public:
  explicit AbortObservingShuffleFactory(
      std::shared_ptr<AbortObservingShuffleWriter> writer) noexcept
      : writer_(std::move(writer)) {}

  std::shared_ptr<ShuffleReader> createReader(
      const std::string& /*serializedShuffleInfo*/,
      int32_t /*partition*/,
      velox::memory::MemoryPool* /*pool*/) override {
    VELOX_UNREACHABLE();
  }

  std::shared_ptr<ShuffleWriter> createWriter(
      const std::string& /*serializedShuffleInfo*/,
      velox::memory::MemoryPool* /*pool*/) noexcept override {
    return writer_;
  }

 private:
  std::shared_ptr<AbortObservingShuffleWriter> writer_;
};

} // namespace

class MaterializedExchangeTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    exec::test::OperatorTestBase::SetUp();
    filesystems::registerLocalFileSystem();

    exec::Operator::registerOperator(
        std::make_unique<MaterializedOutputTranslator>());
    exec::Operator::registerOperator(
        std::make_unique<MaterializedExchangeTranslator>());
    exec::Operator::registerOperator(std::make_unique<ShuffleReadTranslator>());

    shuffleName_ = std::string(LocalPersistentShuffleFactory::kShuffleName);
    exec::ExchangeSource::factories().clear();
    ShuffleInterfaceFactory::registerFactory(
        shuffleName_, std::make_unique<LocalPersistentShuffleFactory>());
    registerExchangeSource(shuffleName_);

    tempDir_ = exec::test::TempDirectoryPath::create();
  }

  void TearDown() override {
    exec::test::TaskMonitor::waitForAllTasksDeleted();
    exec::ExchangeSource::factories().clear();
    exec::test::OperatorTestBase::TearDown();
  }

  std::shared_ptr<exec::Task> makeTask(
      const std::string& taskId,
      core::PlanNodePtr planNode,
      int destination) {
    auto queryCtx =
        core::QueryCtx::create(executor_.get(), core::QueryConfig({}));
    core::PlanFragment planFragment{planNode};
    return exec::Task::create(
        taskId,
        std::move(planFragment),
        destination,
        std::move(queryCtx),
        exec::Task::ExecutionMode::kParallel);
  }

  RowVectorPtr copyResultVector(const RowVectorPtr& result) {
    auto vector = std::static_pointer_cast<RowVector>(
        BaseVector::create(result->type(), result->size(), pool()));
    vector->copy(result.get(), 0, 0, result->size());
    VELOX_CHECK_EQ(vector->size(), result->size());
    return vector;
  }

  /// Run MaterializedOutput: Values -> MaterializedOutputNode.
  /// Returns expected output = input replicated numDrivers times.
  std::vector<RowVectorPtr> runExchangeWrite(
      const std::vector<RowVectorPtr>& data,
      int numPartitions,
      int numDrivers,
      bool replicateNullsAndAny = false) {
    auto dataType = asRowType(data[0]->type());
    auto writeInfoStr =
        localShuffleWriteInfo(tempDir_->getPath(), numPartitions);
    auto buffer = std::make_shared<MaterializedOutputBuffer>(
        numPartitions,
        writeInfoStr,
        ShuffleInterfaceFactory::factory(shuffleName_),
        "test.0.0.0.0",
        rootPool_.get());

    // Build partition key expressions on column 0.
    std::vector<core::TypedExprPtr> keys{
        std::make_shared<core::FieldAccessTypedExpr>(
            dataType->childAt(0), dataType->nameOf(0))};

    // Create HashPartitionFunctionSpec on column 0.
    auto partitionFunctionSpec =
        std::make_shared<exec::HashPartitionFunctionSpec>(
            dataType, std::vector<column_index_t>{0});

    // Build plan: Values -> MaterializedOutputNode.
    auto valuesNode = exec::test::PlanBuilder().values(data, true).planNode();
    auto exchangeWriteNode = std::make_shared<MaterializedOutputNode>(
        "exchangeWrite",
        keys,
        numPartitions,
        dataType,
        partitionFunctionSpec,
        replicateNullsAndAny,
        ShuffleWriterMetadata{},
        valuesNode);

    auto taskId = makeTaskId("write", 0);
    MaterializedOutputBuffer::registerBuffer(taskId, buffer);
    auto task = makeTask(taskId, exchangeWriteNode, 0);
    task->start(numDrivers);

    EXPECT_TRUE(
        exec::test::TaskMonitor::waitForCompletion(*task.get(), 10'000'000));
    MaterializedOutputBuffer::removeBuffer(taskId);

    // Build expected output: each driver processes the full input.
    std::vector<RowVectorPtr> expected;
    for (const auto& input : data) {
      for (int i = 0; i < numDrivers; ++i) {
        expected.push_back(input);
      }
    }
    return expected;
  }

  /// Read data from shuffle for all partitions using MaterializedExchangeNode.
  /// Returns all output vectors across all partitions.
  std::vector<RowVectorPtr> runExchangeRead(
      int numPartitions,
      const RowTypePtr& dataType) {
    std::vector<RowVectorPtr> outputVectors;

    for (int partition = 0; partition < numPartitions; ++partition) {
      auto readInfo = localShuffleReadInfo(tempDir_->getPath(), partition);

      // Build plan: MaterializedExchangeNode.
      auto plan =
          exec::test::PlanBuilder()
              .addNode(
                  [&dataType](
                      core::PlanNodeId nodeId,
                      core::PlanNodePtr /* source */) -> core::PlanNodePtr {
                    return std::make_shared<MaterializedExchangeNode>(
                        nodeId, dataType);
                  })
              .planNode();

      exec::CursorParameters params;
      params.planNode = plan;
      params.destination = partition;

      auto [taskCursor, results] =
          readCursor(params, [&](exec::TaskCursor* taskCursor) {
            if (taskCursor->noMoreSplits()) {
              return;
            }

            auto& task = taskCursor->task();
            auto remoteSplit = std::make_shared<exec::RemoteConnectorSplit>(
                makeTaskId("read", 0, readInfo));
            task->addSplit("0", exec::Split{remoteSplit});
            task->noMoreSplits("0");
            taskCursor->setNoMoreSplits();
          });

      for (const auto& result : results) {
        auto copied = copyResultVector(result);
        outputVectors.push_back(copied);
      }
    }

    return outputVectors;
  }

  /// Clean up shuffle files in the temp directory.
  void cleanupDirectory(const std::string& rootPath) {
    auto fileSystem = filesystems::getFileSystem(rootPath, nullptr);
    auto files = fileSystem->list(rootPath);
    for (auto& file : files) {
      fileSystem->remove(file);
    }
  }

  std::string shuffleName_;
  std::shared_ptr<exec::test::TempDirectoryPath> tempDir_;
};

TEST_F(MaterializedExchangeTest, basicEndToEnd) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({1, 2, 3, 4, 5, 6}),
      makeFlatVector<std::string>({"a", "bb", "ccc", "dddd", "eeeee", "f"}),
  });

  const int numPartitions = 4;
  const int numDrivers = 2;

  auto expected = runExchangeWrite({data}, numPartitions, numDrivers);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  exec::test::assertEqualResults(expected, actual);
  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, largeDataEndToEnd) {
  const int numRows = 10000;

  auto data = makeRowVector({
      makeFlatVector<int32_t>(numRows, [](auto row) { return row; }),
      makeFlatVector<int64_t>(numRows, [](auto row) { return row * 100; }),
      makeFlatVector<std::string>(
          numRows, [](auto row) { return fmt::format("str_{}", row); }),
      makeFlatVector<double>(numRows, [](auto row) { return row * 1.5; }),
  });

  const int numPartitions = 8;
  const int numDrivers = 4;

  auto expected = runExchangeWrite({data}, numPartitions, numDrivers);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  exec::test::assertEqualResults(expected, actual);
  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, concurrentSamePartitionPreservesData) {
  constexpr int numRows = 2'000;
  constexpr int numDrivers = 8;
  facebook::presto::test::setupMutableSystemConfig();
  // Keep 2x chunks below LocalShuffleWriter's 64KiB test-only partition cap.
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(16L * 1024));
  auto data = makeRowVector({
      makeFlatVector<int64_t>(numRows, [](auto row) { return row; }),
      makeFlatVector<std::string>(
          numRows,
          [](auto row) {
            return fmt::format("driver-concurrent-row-{}", row);
          }),
  });

  auto expected = runExchangeWrite({data}, /*numPartitions=*/1, numDrivers);
  auto actual = runExchangeRead(/*numPartitions=*/1, asRowType(data->type()));

  // The real shuffle round trip checks concurrent appends and writer checksum.
  exec::test::assertEqualResults(expected, actual);
  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, boundsCollectSizeForLargeInputBatch) {
  constexpr int numRows = 128;
  constexpr int valueBytes = 8 * 1024;

  auto data = makeRowVector({
      makeFlatVector<int32_t>(numRows, [](auto /*row*/) { return 0; }),
      makeFlatVector<std::string>(
          numRows,
          [](auto row) {
            return std::string(valueBytes, static_cast<char>('a' + row % 26));
          }),
  });
  auto dataType = asRowType(data->type());

  constexpr int numPartitions = 1;
  constexpr int numDrivers = 1;
  auto writeInfoStr = localShuffleWriteInfo(tempDir_->getPath(), numPartitions);
  RecordingShuffleFactory recordingFactory(
      ShuffleInterfaceFactory::factory(shuffleName_));
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfoStr,
      &recordingFactory,
      "split.0.0.0.0",
      rootPool_.get());

  std::vector<core::TypedExprPtr> keys{
      std::make_shared<core::FieldAccessTypedExpr>(
          dataType->childAt(0), dataType->nameOf(0))};
  auto partitionFunctionSpec =
      std::make_shared<exec::HashPartitionFunctionSpec>(
          dataType, std::vector<column_index_t>{0});

  auto valuesNode = exec::test::PlanBuilder().values({data}, true).planNode();
  auto exchangeWriteNode = std::make_shared<MaterializedOutputNode>(
      "exchangeWrite",
      keys,
      numPartitions,
      dataType,
      partitionFunctionSpec,
      /*replicateNullsAndAny=*/false,
      ShuffleWriterMetadata{},
      valuesNode);

  auto taskId = makeTaskId("write", 0);
  MaterializedOutputBuffer::registerBuffer(taskId, buffer);
  auto task = makeTask(taskId, exchangeWriteNode, 0);
  task->start(numDrivers);

  EXPECT_TRUE(
      exec::test::TaskMonitor::waitForCompletion(*task.get(), 10'000'000));
  MaterializedOutputBuffer::removeBuffer(taskId);

  auto stats = buffer->stats();
  const auto collectCount =
      stats.at(std::string(MaterializedOutputBuffer::kTotalCollectCalls)).sum;
  const auto collectSizeLimit = static_cast<int64_t>(
      SystemConfig::instance()
          ->exchangeMaterializationOutputBufferDrainChunkMultiplier() *
      stats.at(std::string(MaterializedOutputBuffer::kCurrentDrainThreshold))
          .sum);
  // A large drain must split into bounded collect() calls.
  EXPECT_GT(collectCount, 1);
  ASSERT_EQ(recordingFactory.collectSizes().size(), collectCount);
  for (auto collectSize : recordingFactory.collectSizes()) {
    EXPECT_LE(collectSize, collectSizeLimit);
  }

  auto actual = runExchangeRead(numPartitions, dataType);
  exec::test::assertEqualResults({data}, actual);
  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, singlePartition) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({10, 20, 30}),
      makeFlatVector<std::string>({"x", "y", "z"}),
  });

  const int numPartitions = 1;
  const int numDrivers = 1;

  auto expected = runExchangeWrite({data}, numPartitions, numDrivers);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  exec::test::assertEqualResults(expected, actual);
  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, manyPartitions) {
  const int numRows = 500;

  auto data = makeRowVector({
      makeFlatVector<int32_t>(numRows, [](auto row) { return row; }),
      makeFlatVector<int64_t>(numRows, [](auto row) { return row * 7; }),
  });

  const int numPartitions = 16;
  const int numDrivers = 1;

  auto expected = runExchangeWrite({data}, numPartitions, numDrivers);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  exec::test::assertEqualResults(expected, actual);
  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, emptyInput) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>(0, [](auto row) { return row; }),
      makeFlatVector<std::string>(0, [](auto /*row*/) { return ""; }),
  });

  const int numPartitions = 4;
  const int numDrivers = 1;

  auto expected = runExchangeWrite({data}, numPartitions, numDrivers);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  // Both expected and actual should be empty.
  ASSERT_TRUE(expected.empty() || expected[0]->size() == 0);
  ASSERT_TRUE(actual.empty());
  cleanupDirectory(tempDir_->getPath());
}

// Row-count-only output: the MaterializedOutputNode projects to a ZERO-column
// output type (e.g. a count-only shuffle after a dedupe). CompactRow::
// fixedRowSize(ROW({})) == 0, so each serialized row is zero bytes and the
// flat buffer would never be allocated. serializeFixedWidthRows() and
// buildRowGroup() index into the flat buffer unconditionally, so it must be
// non-null. The partition routing still runs on the (non-empty) source
// columns, so all input rows must round-trip as zero-column rows.
TEST_F(MaterializedExchangeTest, zeroColumnOutput) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({1, 2, 3, 4, 5, 6}),
  });
  auto sourceType = asRowType(data->type());
  auto emptyOutputType = ROW({}, {});

  const int numPartitions = 4;
  const int numDrivers = 1;

  auto writeInfoStr = localShuffleWriteInfo(tempDir_->getPath(), numPartitions);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfoStr,
      ShuffleInterfaceFactory::factory(shuffleName_),
      "zerocol.0.0.0.0",
      rootPool_.get());

  // Partition on the (non-empty) source column even though the projected
  // output has no columns.
  std::vector<core::TypedExprPtr> keys{
      std::make_shared<core::FieldAccessTypedExpr>(
          sourceType->childAt(0), sourceType->nameOf(0))};
  auto partitionFunctionSpec =
      std::make_shared<exec::HashPartitionFunctionSpec>(
          sourceType, std::vector<column_index_t>{0});

  auto valuesNode = exec::test::PlanBuilder().values({data}, true).planNode();
  auto exchangeWriteNode = std::make_shared<MaterializedOutputNode>(
      "exchangeWrite",
      keys,
      numPartitions,
      emptyOutputType,
      partitionFunctionSpec,
      /*replicateNullsAndAny=*/false,
      ShuffleWriterMetadata{},
      valuesNode);

  auto taskId = makeTaskId("write", 0);
  MaterializedOutputBuffer::registerBuffer(taskId, buffer);
  auto task = makeTask(taskId, exchangeWriteNode, 0);
  task->start(numDrivers);

  EXPECT_TRUE(
      exec::test::TaskMonitor::waitForCompletion(*task.get(), 10'000'000));
  MaterializedOutputBuffer::removeBuffer(taskId);

  // Every input row must come back as a zero-column row across all partitions.
  auto actual = runExchangeRead(numPartitions, emptyOutputType);
  int64_t totalRows = 0;
  for (const auto& vec : actual) {
    EXPECT_EQ(vec->type()->size(), 0);
    totalRows += vec->size();
  }
  EXPECT_EQ(totalRows, data->size());
  cleanupDirectory(tempDir_->getPath());
}

// Removing a buffer whose last reference is held by the registry destroys it
// without deadlocking on the registry lock.
TEST_F(MaterializedExchangeTest, removeBufferReleasesLastReference) {
  const auto taskId = makeTaskId("registry", 0);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      1,
      localShuffleWriteInfo(tempDir_->getPath(), 1),
      ShuffleInterfaceFactory::factory(shuffleName_),
      taskId,
      rootPool_.get());
  buffer->noMoreData();
  const std::weak_ptr<MaterializedOutputBuffer> weakBuffer = buffer;
  MaterializedOutputBuffer::registerBuffer(taskId, std::move(buffer));

  MaterializedOutputBuffer::removeBuffer(taskId);
  EXPECT_TRUE(weakBuffer.expired());
  EXPECT_EQ(MaterializedOutputBuffer::getBuffer(taskId), nullptr);
  cleanupDirectory(tempDir_->getPath());
}

// Destroying a buffer that was already removed from the registry does not
// remove a newer buffer registered under the same task ID.
TEST_F(MaterializedExchangeTest, destroyedBufferKeepsNewerRegistration) {
  const auto taskId = makeTaskId("registry", 0);
  // Each buffer names its memory pool after the task ID it is constructed
  // with, so the two live buffers use different IDs to avoid a pool name
  // collision. Both are registered under 'taskId'.
  const auto makeBuffer = [&](const std::string& bufferTaskId) {
    return std::make_shared<MaterializedOutputBuffer>(
        1,
        localShuffleWriteInfo(tempDir_->getPath(), 1),
        ShuffleInterfaceFactory::factory(shuffleName_),
        bufferTaskId,
        rootPool_.get());
  };

  auto oldBuffer = makeBuffer(taskId);
  oldBuffer->noMoreData();
  MaterializedOutputBuffer::registerBuffer(taskId, oldBuffer);
  MaterializedOutputBuffer::removeBuffer(taskId);

  auto newBuffer = makeBuffer(makeTaskId("registry", 1));
  MaterializedOutputBuffer::registerBuffer(taskId, newBuffer);
  oldBuffer.reset();
  EXPECT_EQ(MaterializedOutputBuffer::getBuffer(taskId), newBuffer);

  newBuffer->noMoreData();
  MaterializedOutputBuffer::removeBuffer(taskId);
  cleanupDirectory(tempDir_->getPath());
}

// Verify that buffered RowGroups are tracked through the pool. With a
// constrained pool, enqueuing too much data without draining should fail.
TEST_F(MaterializedExchangeTest, bufferMemoryTracking) {
  const int32_t numPartitions = 100;
  // 2MB pool — enough for ~200 enqueues of 10KB but not all 100 partitions
  // if drain doesn't happen (100 × 10KB × multiple rounds).
  constexpr int64_t kPoolCapacity = 2L * 1024 * 1024;

  auto rootPool = memory::memoryManager()->addRootPool(
      "bufferMemoryTest", kPoolCapacity, memory::MemoryReclaimer::create());

  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      "51200");
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(100L * 1024 * 1024));
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      ShuffleInterfaceFactory::factory(shuffleName_),
      "memtest.0.0.0.0",
      rootPool.get());

  // Enqueue 10KB per partition across many rounds. Pool has 2MB, drain
  // threshold is 50KB so partitions won't drain until 50KB accumulated.
  // After ~200 enqueues (200 × 10KB = 2MB) the pool should OOM.
  bool threw = false;
  int32_t totalEnqueued = 0;
  for (int32_t round = 0; round < 10 && !threw; ++round) {
    for (int32_t p = 0; p < numPartitions && !threw; ++p) {
      try {
        auto iobuf = buffer->allocateTrackedIOBuf(10 * 1024);
        std::memset(iobuf->writableData(), 'x', 10 * 1024);
        iobuf->append(10 * 1024);
        buffer->enqueue(p, std::move(iobuf));
        ++totalEnqueued;
      } catch (const velox::VeloxRuntimeError&) {
        threw = true;
      }
    }
  }
  EXPECT_TRUE(threw) << "Expected OOM but enqueued all " << totalEnqueued;
  EXPECT_GT(totalEnqueued, 0) << "Should have enqueued some data";

  // Pool should show tracked usage from the successful enqueues.
  EXPECT_GT(buffer->pool()->usedBytes(), 0);
  LOG(INFO) << "Enqueued " << totalEnqueued << " times before OOM, "
            << "pool used: "
            << velox::succinctBytes(buffer->pool()->usedBytes());

  buffer->abort();
  cleanupDirectory(shuffleDir->getPath());
}

// Verifies replicateNullsAndAny: rows whose key columns are NULL must be
// broadcast to every partition (plus the very first row of each operator
// instance — the "any" sentinel). Without this, queries like full outer
// joins produce wrong results.
TEST_F(MaterializedExchangeTest, replicateNullsAndAny) {
  // Input: 6 rows, key column has nulls at rows 2 and 4.
  // With numPartitions=4 and replicate=true:
  //   - Row 0 ("any") → broadcast to all 4 partitions
  //   - Rows 2, 4 (null keys) → broadcast to all 4 partitions
  //   - Rows 1, 3, 5 → routed by hash to one partition each
  auto data = makeRowVector({
      makeNullableFlatVector<int32_t>({1, 2, std::nullopt, 4, std::nullopt, 6}),
      makeFlatVector<std::string>({"a", "b", "c", "d", "e", "f"}),
  });

  const int numPartitions = 4;
  const int numDrivers = 1;

  // Run with replicate=true.
  runExchangeWrite(
      {data}, numPartitions, numDrivers, /*replicateNullsAndAny=*/true);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  // Flatten actual into a single per-row count keyed by the data column.
  // Each input row should appear:
  //   - Replicated rows (row 0 + null-keyed rows 2, 4): numPartitions times
  //   - Non-replicated rows (rows 1, 3, 5): exactly 1 time
  std::map<std::string, int> dataValueCounts;
  for (const auto& vec : actual) {
    auto* dataVector = vec->childAt(1)->as<SimpleVector<StringView>>();
    for (vector_size_t i = 0; i < vec->size(); ++i) {
      ++dataValueCounts[std::string(dataVector->valueAt(i).getString())];
    }
  }

  // Replicated: "a" (row 0, "any"), "c" (null key), "e" (null key)
  EXPECT_EQ(dataValueCounts["a"], numPartitions)
      << "Row 0 (the 'any' sentinel) must be broadcast to all partitions";
  EXPECT_EQ(dataValueCounts["c"], numPartitions)
      << "Row 2 (null key) must be broadcast to all partitions";
  EXPECT_EQ(dataValueCounts["e"], numPartitions)
      << "Row 4 (null key) must be broadcast to all partitions";
  // Non-replicated: hash-routed to one partition each.
  EXPECT_EQ(dataValueCounts["b"], 1) << "Row 1 must go to one partition";
  EXPECT_EQ(dataValueCounts["d"], 1) << "Row 3 must go to one partition";
  EXPECT_EQ(dataValueCounts["f"], 1) << "Row 5 must go to one partition";

  cleanupDirectory(tempDir_->getPath());
}

// Negative control for the test above: same input, replicate=false. Each
// row should appear exactly once across all partitions (no broadcast).
TEST_F(MaterializedExchangeTest, replicateNullsAndAnyDisabled) {
  auto data = makeRowVector({
      makeNullableFlatVector<int32_t>({1, 2, std::nullopt, 4, std::nullopt, 6}),
      makeFlatVector<std::string>({"a", "b", "c", "d", "e", "f"}),
  });

  const int numPartitions = 4;
  const int numDrivers = 1;

  runExchangeWrite(
      {data}, numPartitions, numDrivers, /*replicateNullsAndAny=*/false);
  auto actual = runExchangeRead(numPartitions, asRowType(data->type()));

  std::map<std::string, int> dataValueCounts;
  for (const auto& vec : actual) {
    auto* dataVector = vec->childAt(1)->as<SimpleVector<StringView>>();
    for (vector_size_t i = 0; i < vec->size(); ++i) {
      ++dataValueCounts[std::string(dataVector->valueAt(i).getString())];
    }
  }

  for (const std::string& v : {"a", "b", "c", "d", "e", "f"}) {
    EXPECT_EQ(dataValueCounts[v], 1)
        << "Row '" << v
        << "' should not be replicated when replicateNullsAndAny=false";
  }

  cleanupDirectory(tempDir_->getPath());
}

// Verifies that exceptions from buffer_->noMoreData() (e.g., writer close
// failure) propagate to the task instead of being silently swallowed.
// Previously a broad try/catch in finish() caught these exceptions, causing the
// operator to report success despite the buffer being aborted — silent data
// loss.
TEST_F(MaterializedExchangeTest, assertBufferCloseExceptionsArePropagated) {
  auto data = makeRowVector({
      makeFlatVector<int32_t>({1, 2, 3, 4, 5, 6}),
      makeFlatVector<std::string>({"a", "bb", "ccc", "dddd", "eeeee", "f"}),
  });

  const int numPartitions = 4;
  const int numDrivers = 1;
  auto dataType = asRowType(data->type());

  auto writeInfoStr = localShuffleWriteInfo(tempDir_->getPath(), numPartitions);

  auto* realFactory = ShuffleInterfaceFactory::factory(shuffleName_);
  FailingCloseShuffleFactory failingFactory(realFactory);

  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfoStr,
      &failingFactory,
      "failtest.0.0.0.0",
      rootPool_.get());

  std::vector<core::TypedExprPtr> keys{
      std::make_shared<core::FieldAccessTypedExpr>(
          dataType->childAt(0), dataType->nameOf(0))};

  auto partitionFunctionSpec =
      std::make_shared<exec::HashPartitionFunctionSpec>(
          dataType, std::vector<column_index_t>{0});

  auto valuesNode = exec::test::PlanBuilder().values({data}, true).planNode();
  auto exchangeWriteNode = std::make_shared<MaterializedOutputNode>(
      "exchangeWrite",
      keys,
      numPartitions,
      dataType,
      partitionFunctionSpec,
      false,
      ShuffleWriterMetadata{},
      valuesNode);

  auto taskId = makeTaskId("write", 0);
  MaterializedOutputBuffer::registerBuffer(taskId, buffer);
  auto task = makeTask(taskId, exchangeWriteNode, 0);
  task->start(numDrivers);

  EXPECT_TRUE(exec::test::TaskMonitor::waitForFailure(*task.get(), 10'000'000))
      << "Task should fail when buffer noMoreData() throws, not succeed silently";
  MaterializedOutputBuffer::removeBuffer(taskId);

  cleanupDirectory(tempDir_->getPath());
}

TEST_F(MaterializedExchangeTest, enqueueAfterNoMoreDataThrows) {
  const int32_t numPartitions = 2;
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);

  auto rootPool = memory::memoryManager()->addRootPool(
      "enqueueAfterClose", 64L << 20, memory::MemoryReclaimer::create());

  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      ShuffleInterfaceFactory::factory(shuffleName_),
      "test.0.0.0.0",
      rootPool.get());

  auto iobuf = buffer->allocateTrackedIOBuf(1024);
  std::memset(iobuf->writableData(), 'x', 1024);
  iobuf->append(1024);
  buffer->enqueue(0, std::move(iobuf));

  buffer->noMoreData();
  EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kClosed);

  auto iobuf2 = folly::IOBuf::create(64);
  std::memset(iobuf2->writableData(), 'y', 64);
  iobuf2->append(64);
  VELOX_ASSERT_THROW(
      buffer->enqueue(0, std::move(iobuf2)),
      "enqueue called after noMoreData()");

  cleanupDirectory(shuffleDir->getPath());
}

TEST_F(MaterializedExchangeTest, abortFromActiveState) {
  const int32_t numPartitions = 2;
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);

  auto rootPool = memory::memoryManager()->addRootPool(
      "abortActive", 64L << 20, memory::MemoryReclaimer::create());

  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      ShuffleInterfaceFactory::factory(shuffleName_),
      "test.0.0.0.0",
      rootPool.get());

  auto iobuf = buffer->allocateTrackedIOBuf(1024);
  std::memset(iobuf->writableData(), 'x', 1024);
  iobuf->append(1024);
  buffer->enqueue(0, std::move(iobuf));
  EXPECT_GT(buffer->bufferedBytes(), 0);

  buffer->abort();
  EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kAborted);
  EXPECT_EQ(buffer->bufferedBytes(), 1024);

  // Second abort is a no-op (CAS fails, already kAborted).
  buffer->abort();
  EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kAborted);

  // Enqueue after abort is silently dropped (not a crash).
  auto iobuf2 = folly::IOBuf::create(64);
  std::memset(iobuf2->writableData(), 'y', 64);
  iobuf2->append(64);
  buffer->enqueue(0, std::move(iobuf2));

  buffer.reset();
  EXPECT_EQ(rootPool->usedBytes(), 0);

  cleanupDirectory(shuffleDir->getPath());
}

// A producer parks at the high watermark and wakes below the low watermark.
TEST_F(MaterializedExchangeTest, backpressureParksAndWakesProducer) {
  constexpr int32_t numPartitions = 1;
  constexpr int64_t kMaxBytes = 1L << 20; // 1MB backpressure cap.
  constexpr int64_t kPerPartitionMax = 100L * 1024; // 100KB drain threshold.
  // One RowGroup crosses both the drain and high watermarks.
  constexpr int64_t kRowGroupBytes = kMaxBytes;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(kMaxBytes));
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kPerPartitionMax));

  auto rootPool = memory::memoryManager()->addRootPool(
      "backpressureParkTest", 64L << 20, memory::MemoryReclaimer::create());
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);

  folly::Baton<> collectReached;
  folly::Baton<> releaseCollect;
  BlockingCollectShuffleFactory blockingFactory(
      ShuffleInterfaceFactory::factory(shuffleName_),
      &collectReached,
      &releaseCollect);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions, writeInfo, &blockingFactory, "bp.0.0.0.0", rootPool.get());

  std::thread producer([&]() {
    auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
    std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
    iobuf->append(kRowGroupBytes);
    buffer->enqueue(0, std::move(iobuf));
  });

  // The blocked collect keeps bytes above the high watermark.
  collectReached.wait();
  ASSERT_GE(buffer->bufferedBytes(), kMaxBytes * 9 / 10);

  // The flusher gate prevents this producer from draining, so it parks.
  velox::ContinueFuture future = velox::ContinueFuture::makeEmpty();
  auto reason = buffer->isBlocked(&future);
  EXPECT_EQ(reason, velox::exec::BlockingReason::kWaitForConsumer);
  ASSERT_TRUE(future.valid());
  EXPECT_FALSE(future.isReady());

  // Completing the drain crosses the low watermark and wakes the producer.
  releaseCollect.post();
  producer.join();
  EXPECT_TRUE(future.isReady());
  EXPECT_EQ(buffer->bufferedBytes(), 0);

  buffer->noMoreData();
  cleanupDirectory(shuffleDir->getPath());
}

TEST_F(MaterializedExchangeTest, DISABLED_finishedDriverSkipsBackpressure) {
  constexpr int32_t numPartitions = 2;
  constexpr int32_t numDrivers = 2;
  constexpr int64_t kMaxBytes = 1L << 20;
  constexpr int64_t kInjectedBytesPerPartition = 480L << 10;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(kMaxBytes));
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kMaxBytes));

  auto rootPool = memory::memoryManager()->addRootPool(
      "finishedDriverTest", 64L << 20, memory::MemoryReclaimer::create());
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      ShuffleInterfaceFactory::factory(shuffleName_),
      "finished-driver.0.0.0.0",
      rootPool.get());

  auto data = makeRowVector({makeFlatVector<int64_t>({1})});
  auto dataType = asRowType(data->type());
  std::vector<core::TypedExprPtr> keys{
      std::make_shared<core::FieldAccessTypedExpr>(
          dataType->childAt(0), dataType->nameOf(0))};
  auto partitionFunctionSpec =
      std::make_shared<exec::HashPartitionFunctionSpec>(
          dataType, std::vector<column_index_t>{0});
  auto valuesNode = exec::test::PlanBuilder().values({data}, true).planNode();
  auto exchangeWriteNode = std::make_shared<MaterializedOutputNode>(
      "exchangeWrite",
      keys,
      numPartitions,
      dataType,
      partitionFunctionSpec,
      false,
      ShuffleWriterMetadata{},
      valuesNode);

  folly::Baton<> secondDriverAtNoMoreInput;
  folly::Baton<> releaseSecondDriver;
  folly::Baton<> finishedDriverAtIsBlocked;
  folly::Baton<> releaseFinishedDriver;
  std::atomic<int32_t> noMoreInputCalls{0};
  std::atomic<bool> capturedFinishedDriver{false};
  exec::Operator* finishedDriver{nullptr};

  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::noMoreInput",
      std::function<void(exec::Operator*)>([&](exec::Operator* op) {
        if (op->operatorType() != "MaterializedOutput") {
          return;
        }
        if (noMoreInputCalls.fetch_add(1) == 1) {
          secondDriverAtNoMoreInput.post();
          releaseSecondDriver.wait();
        }
      }));
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Driver::runInternal::isBlocked",
      std::function<void(exec::Operator*)>([&](exec::Operator* op) {
        if (op->operatorType() != "MaterializedOutput" || !op->isFinished() ||
            capturedFinishedDriver.exchange(true)) {
          return;
        }
        finishedDriver = op;
        finishedDriverAtIsBlocked.post();
        releaseFinishedDriver.wait();
      }));

  auto taskId = makeTaskId("finished-driver", 0);
  MaterializedOutputBuffer::registerBuffer(taskId, buffer);
  auto task = makeTask(taskId, exchangeWriteNode, 0);
  task->start(numDrivers);

  const bool secondDriverReady =
      secondDriverAtNoMoreInput.try_wait_for(std::chrono::seconds(10));
  const bool finishedDriverReady =
      finishedDriverAtIsBlocked.try_wait_for(std::chrono::seconds(10));

  if (secondDriverReady && finishedDriverReady) {
    for (int32_t partition = 0; partition < numPartitions; ++partition) {
      auto iobuf = buffer->allocateTrackedIOBuf(kInjectedBytesPerPartition);
      std::memset(iobuf->writableData(), 'x', kInjectedBytesPerPartition);
      iobuf->append(kInjectedBytesPerPartition);
      buffer->enqueue(partition, std::move(iobuf));
    }

    const auto bufferedBytes = buffer->bufferedBytes();
    EXPECT_GE(bufferedBytes, kMaxBytes * 9 / 10);
    velox::ContinueFuture future = velox::ContinueFuture::makeEmpty();
    EXPECT_EQ(
        finishedDriver->isBlocked(&future),
        velox::exec::BlockingReason::kNotBlocked);
    EXPECT_EQ(buffer->bufferedBytes(), bufferedBytes);
  }

  releaseFinishedDriver.post();
  for (int32_t i = 0; i < 1'000 && task->numFinishedDrivers() == 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_EQ(task->numFinishedDrivers(), 1);
  releaseSecondDriver.post();

  EXPECT_TRUE(secondDriverReady);
  EXPECT_TRUE(finishedDriverReady);
  EXPECT_TRUE(
      exec::test::TaskMonitor::waitForCompletion(*task.get(), 10'000'000));
  MaterializedOutputBuffer::removeBuffer(taskId);
  cleanupDirectory(shuffleDir->getPath());
}

TEST_F(MaterializedExchangeTest, singleFlusherAndBoundedRollover) {
  constexpr int32_t numPartitions = 1;
  constexpr int64_t kDrainThreshold = 16L * 1024;
  constexpr int64_t kRowGroupBytes = 8L * 1024;
  constexpr int kQueuedWhileFlushing = 9;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kDrainThreshold));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L << 20));

  auto rootPool = memory::memoryManager()->addRootPool(
      "singleFlusherTest", 64L << 20, memory::MemoryReclaimer::create());
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);
  folly::Baton<> collectReached;
  folly::Baton<> releaseCollect;
  BlockingCollectShuffleFactory blockingFactory(
      ShuffleInterfaceFactory::factory(shuffleName_),
      &collectReached,
      &releaseCollect);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      &blockingFactory,
      "single-flusher.0.0.0.0",
      rootPool.get());

  auto makeRowGroup = [&]() {
    auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
    std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
    iobuf->append(kRowGroupBytes);
    return iobuf;
  };

  std::thread winner([&]() {
    buffer->enqueue(0, makeRowGroup());
    buffer->enqueue(0, makeRowGroup());
  });
  collectReached.wait();

  std::vector<std::thread> losers;
  losers.reserve(kQueuedWhileFlushing);
  for (int i = 0; i < kQueuedWhileFlushing; ++i) {
    losers.emplace_back([&]() { buffer->enqueue(0, makeRowGroup()); });
  }
  for (auto& loser : losers) {
    loser.join();
  }

  releaseCollect.post();
  winner.join();
  buffer->noMoreData();

  auto writer = blockingFactory.writer();
  ASSERT_NE(writer, nullptr);
  EXPECT_EQ(writer->maxActiveCollects(), 1);
  const auto collectSizes = writer->collectSizes();
  ASSERT_EQ(collectSizes.size(), 4);
  const size_t chunkLimit = static_cast<size_t>(
      SystemConfig::instance()
          ->exchangeMaterializationOutputBufferDrainChunkMultiplier() *
      kDrainThreshold);
  EXPECT_EQ(collectSizes[0], kDrainThreshold);
  EXPECT_EQ(collectSizes[1], chunkLimit);
  EXPECT_EQ(collectSizes[2], chunkLimit);
  EXPECT_EQ(collectSizes[3], kRowGroupBytes);
  for (const auto collectSize : collectSizes) {
    EXPECT_LE(collectSize, chunkLimit);
  }
  EXPECT_EQ(buffer->bufferedBytes(), 0);

  cleanupDirectory(shuffleDir->getPath());
}

// Concurrent same-partition appends must reach the writer exactly once.
TEST_F(MaterializedExchangeTest, concurrentAppendPreservesAllData) {
  constexpr int32_t numPartitions = 1;
  constexpr int numThreads = 8;
  constexpr int perThread = 200;
  constexpr int64_t kRowGroupBytes = 4L * 1024;

  facebook::presto::test::setupMutableSystemConfig();
  // Small per-partition drain threshold so appends race with frequent drains.
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(16L * 1024));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L << 20));

  auto rootPool = memory::memoryManager()->addRootPool(
      "concurrentAppendTest", 256L << 20, memory::MemoryReclaimer::create());
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);
  RecordingShuffleFactory recordingFactory(
      ShuffleInterfaceFactory::factory(shuffleName_));
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      &recordingFactory,
      "concurrent.0.0.0.0",
      rootPool.get());

  std::atomic<int64_t> totalEnqueued{0};
  std::vector<std::thread> producers;
  producers.reserve(numThreads);
  for (int t = 0; t < numThreads; ++t) {
    producers.emplace_back([&]() {
      for (int i = 0; i < perThread; ++i) {
        auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
        std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
        iobuf->append(kRowGroupBytes);
        totalEnqueued += kRowGroupBytes;
        buffer->enqueue(0, std::move(iobuf));
      }
    });
  }
  for (auto& producer : producers) {
    producer.join();
  }
  buffer->noMoreData();

  int64_t totalCollected = 0;
  for (auto collectSize : recordingFactory.collectSizes()) {
    totalCollected += static_cast<int64_t>(collectSize);
  }
  EXPECT_EQ(totalCollected, totalEnqueued.load());
  EXPECT_EQ(buffer->bufferedBytes(), 0);

  cleanupDirectory(shuffleDir->getPath());
}

// Abort leaves queued data for destruction without flushing partial output.
TEST_F(
    MaterializedExchangeTest,
    abortRetainsBufferedDataWithoutFlushUntilDestruction) {
  constexpr int32_t numPartitions = 1;
  constexpr int64_t kRowGroupBytes = 10L * 1024;

  facebook::presto::test::setupMutableSystemConfig();
  // Keep the RowGroup buffered until abort.
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(1L << 20));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L << 20));

  auto rootPool = memory::memoryManager()->addRootPool(
      "abortDiscardTest", 64L << 20, memory::MemoryReclaimer::create());
  auto shuffleDir = exec::test::TempDirectoryPath::create();
  auto writeInfo = localShuffleWriteInfo(shuffleDir->getPath(), numPartitions);
  RecordingShuffleFactory recordingFactory(
      ShuffleInterfaceFactory::factory(shuffleName_));
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      numPartitions,
      writeInfo,
      &recordingFactory,
      "abort.0.0.0.0",
      rootPool.get());

  auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
  std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
  iobuf->append(kRowGroupBytes);
  buffer->enqueue(0, std::move(iobuf));
  ASSERT_EQ(buffer->bufferedBytes(), kRowGroupBytes);

  buffer->abort();

  EXPECT_TRUE(recordingFactory.collectSizes().empty());
  EXPECT_EQ(buffer->bufferedBytes(), kRowGroupBytes);
  EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kAborted);

  buffer.reset();
  EXPECT_EQ(rootPool->usedBytes(), 0);

  cleanupDirectory(shuffleDir->getPath());
}

// With no collect() in progress, abort() aborts the writer itself.
TEST_F(MaterializedExchangeTest, abortWithoutCollectAbortsWriterAtOnce) {
  auto rootPool = memory::memoryManager()->addRootPool(
      "abortWithoutCollect",
      64L * 1024 * 1024,
      memory::MemoryReclaimer::create());
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> collectReached;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> releaseCollect;
  auto writer = std::make_shared<AbortObservingShuffleWriter>(
      &collectReached, &releaseCollect, /*failAfterStop=*/false);
  AbortObservingShuffleFactory factory(writer);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      /*numPartitions=*/1,
      /*shuffleWriterInfo=*/"",
      &factory,
      "abort-without-collect.0.0.0.0",
      rootPool.get());

  buffer->abort();
  EXPECT_EQ(writer->numNoMoreData(), 1);
  EXPECT_FALSE(writer->success());
  EXPECT_EQ(writer->numStops(), 0);
  EXPECT_EQ(writer->noMoreDataThread(), std::this_thread::get_id());
}

// A driver closing the task aborts the buffer while another driver is inside
// the writer's collect(). The writer must not get noMoreData(false) until that
// collect() returns, nor any collect() after it.
TEST_F(MaterializedExchangeTest, abortDuringCollectAbortsWriterAfterIt) {
  constexpr int32_t numPartitions = 1;
  constexpr int64_t kDrainThreshold = 16L * 1024;
  constexpr int64_t kRowGroupBytes = 8L * 1024;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kDrainThreshold));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L * 1024 * 1024));

  for (const bool failAfterStop : {false, true}) {
    SCOPED_TRACE(failAfterStop);
    auto rootPool = memory::memoryManager()->addRootPool(
        "abortDuringCollect",
        64L * 1024 * 1024,
        memory::MemoryReclaimer::create());
    ASSERT_NE(rootPool, nullptr);
    // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
    folly::Baton<> collectReached;
    // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
    folly::Baton<> releaseCollect;
    auto writer = std::make_shared<AbortObservingShuffleWriter>(
        &collectReached, &releaseCollect, failAfterStop);
    AbortObservingShuffleFactory factory(writer);
    auto buffer = std::make_shared<MaterializedOutputBuffer>(
        numPartitions,
        /*shuffleWriterInfo=*/"",
        &factory,
        "abort-during-collect.0.0.0.0",
        rootPool.get());

    auto makeRowGroup = [&]() {
      auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
      std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
      iobuf->append(kRowGroupBytes);
      return iobuf;
    };

    std::thread::id producerId;
    std::atomic<bool> enqueueFailed{false};
    std::thread producer([&]() {
      producerId = std::this_thread::get_id();
      try {
        buffer->enqueue(0, makeRowGroup());
        // Reaches the drain threshold, so this drains and blocks in collect().
        buffer->enqueue(0, makeRowGroup());
      } catch (const std::exception&) {
        enqueueFailed = true;
      }
    });
    collectReached.wait();
    // Queued behind the drain in progress.
    buffer->enqueue(0, makeRowGroup());
    buffer->enqueue(0, makeRowGroup());

    buffer->abort();
    EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kAborted);
    EXPECT_EQ(writer->numStops(), 1);
    EXPECT_EQ(writer->numNoMoreData(), 0);

    releaseCollect.post();
    producer.join();
    // A collect() that fails after the abort is the stop it asked for.
    EXPECT_FALSE(enqueueFailed.load());
    EXPECT_EQ(writer->numNoMoreData(), 1);
    EXPECT_FALSE(writer->success());
    EXPECT_EQ(writer->noMoreDataDuringCollect(), 0);
    // The drain in progress dropped the queued RowGroups.
    EXPECT_EQ(writer->numCollects(), 1);
    EXPECT_EQ(writer->collectsAfterNoMoreData(), 0);
    EXPECT_EQ(writer->noMoreDataThread(), producerId);
    EXPECT_EQ(buffer->bufferedBytes(), 0);

    buffer.reset();
    EXPECT_EQ(rootPool->usedBytes(), 0);
  }
}

// The collect() in progress returns while abort() is still inside the
// writer's stopCollecting(). The writer must not get noMoreData(false) before
// stopCollecting() has returned.
TEST_F(MaterializedExchangeTest, abortStopsCollectingBeforeAbortingTheWriter) {
  constexpr int64_t kDrainThreshold = 16L * 1024;
  constexpr int64_t kRowGroupBytes = 8L * 1024;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kDrainThreshold));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L * 1024 * 1024));

  auto rootPool = memory::memoryManager()->addRootPool(
      "abortStopsCollecting",
      64L * 1024 * 1024,
      memory::MemoryReclaimer::create());
  ASSERT_NE(rootPool, nullptr);
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> collectReached;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> releaseCollect;
  auto writer = std::make_shared<AbortObservingShuffleWriter>(
      &collectReached,
      &releaseCollect,
      /*failAfterStop=*/false,
      /*releaseOnStop=*/true);
  AbortObservingShuffleFactory factory(writer);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      /*numPartitions=*/1,
      /*shuffleWriterInfo=*/"",
      &factory,
      "abort-stops-collecting.0.0.0.0",
      rootPool.get());

  auto makeRowGroup = [&]() {
    auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
    std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
    iobuf->append(kRowGroupBytes);
    return iobuf;
  };

  std::atomic<bool> enqueueFailed{false};
  std::thread producer([&]() {
    try {
      buffer->enqueue(0, makeRowGroup());
      // Reaches the drain threshold, so this drains and blocks in collect().
      buffer->enqueue(0, makeRowGroup());
    } catch (const std::exception&) {
      enqueueFailed = true;
    }
  });
  collectReached.wait();

  buffer->abort();
  if (writer->numStops() == 0) {
    // Nothing else releases the collect() when abort() did not stop it.
    releaseCollect.post();
  }
  producer.join();
  EXPECT_FALSE(enqueueFailed.load());
  EXPECT_EQ(writer->numStops(), 1);
  EXPECT_EQ(writer->noMoreDataDuringStop(), 0);
  EXPECT_EQ(writer->numNoMoreData(), 1);
  EXPECT_FALSE(writer->success());
  EXPECT_EQ(writer->noMoreDataDuringCollect(), 0);
  EXPECT_EQ(writer->numCollects(), 1);

  buffer.reset();
  EXPECT_EQ(rootPool->usedBytes(), 0);
}

// abort() runs while a drain is counted in but has not called collect() yet.
// The drain must drop its RowGroups instead of sending them.
DEBUG_ONLY_TEST_F(MaterializedExchangeTest, abortBeforeCollectDropsTheDrain) {
  constexpr int64_t kDrainThreshold = 16L * 1024;
  constexpr int64_t kRowGroupBytes = 8L * 1024;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kDrainThreshold));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L * 1024 * 1024));

  auto rootPool = memory::memoryManager()->addRootPool(
      "abortBeforeCollect",
      64L * 1024 * 1024,
      memory::MemoryReclaimer::create());
  ASSERT_NE(rootPool, nullptr);
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> collectReached;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> releaseCollect;
  // A collect() that should not happen returns instead of waiting.
  releaseCollect.post();
  auto writer = std::make_shared<AbortObservingShuffleWriter>(
      &collectReached, &releaseCollect, /*failAfterStop=*/false);
  AbortObservingShuffleFactory factory(writer);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      /*numPartitions=*/1,
      /*shuffleWriterInfo=*/"",
      &factory,
      "abort-before-collect.0.0.0.0",
      rootPool.get());

  SCOPED_TESTVALUE_SET(
      "facebook::presto::operators::MaterializedOutputBuffer::flushToWriter",
      std::function<void(MaterializedOutputBuffer*)>(
          [](MaterializedOutputBuffer* drainingBuffer) {
            ASSERT_NE(drainingBuffer, nullptr);
            drainingBuffer->abort();
          }));
  auto makeRowGroup = [&]() {
    auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
    std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
    iobuf->append(kRowGroupBytes);
    return iobuf;
  };
  buffer->enqueue(0, makeRowGroup());
  // Reaches the drain threshold, so this drains, and the drain aborts.
  buffer->enqueue(0, makeRowGroup());

  EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kAborted);
  EXPECT_EQ(writer->numStops(), 1);
  EXPECT_EQ(writer->numCollects(), 0);
  EXPECT_EQ(writer->numNoMoreData(), 1);
  EXPECT_FALSE(writer->success());

  buffer.reset();
  EXPECT_EQ(rootPool->usedBytes(), 0);
}

// abort() runs during a collect() and the writer's stopCollecting() throws.
// abort() must still return, and the writer must still get noMoreData(false)
// once the collect() returns.
TEST_F(MaterializedExchangeTest, abortLogsAThrowingStopCollecting) {
  constexpr int64_t kDrainThreshold = 16L * 1024;
  constexpr int64_t kRowGroupBytes = 8L * 1024;

  facebook::presto::test::setupMutableSystemConfig();
  SystemConfig::instance()->setValue(
      std::string(
          SystemConfig::
              kExchangeMaterializationOutputBufferPerPartitionMaxBytes),
      std::to_string(kDrainThreshold));
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kExchangeMaterializationOutputBufferMaxBytes),
      std::to_string(64L * 1024 * 1024));

  auto rootPool = memory::memoryManager()->addRootPool(
      "abortThrowingStop",
      64L * 1024 * 1024,
      memory::MemoryReclaimer::create());
  ASSERT_NE(rootPool, nullptr);
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> collectReached;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> releaseCollect;
  auto writer = std::make_shared<ThrowingStopShuffleWriter>(
      &collectReached, &releaseCollect, /*failAfterStop=*/false);
  AbortObservingShuffleFactory factory(writer);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      /*numPartitions=*/1,
      /*shuffleWriterInfo=*/"",
      &factory,
      "abort-throwing-stop.0.0.0.0",
      rootPool.get());

  auto makeRowGroup = [&]() {
    auto iobuf = buffer->allocateTrackedIOBuf(kRowGroupBytes);
    std::memset(iobuf->writableData(), 'x', kRowGroupBytes);
    iobuf->append(kRowGroupBytes);
    return iobuf;
  };

  std::thread::id producerId;
  std::atomic<bool> enqueueFailed{false};
  std::thread producer([&]() {
    producerId = std::this_thread::get_id();
    try {
      buffer->enqueue(0, makeRowGroup());
      // Reaches the drain threshold, so this drains and blocks in collect().
      buffer->enqueue(0, makeRowGroup());
    } catch (const std::exception&) {
      enqueueFailed = true;
    }
  });
  collectReached.wait();

  EXPECT_NO_THROW(buffer->abort());
  EXPECT_EQ(writer->numStops(), 1);
  EXPECT_EQ(writer->numNoMoreData(), 0);

  releaseCollect.post();
  producer.join();
  EXPECT_FALSE(enqueueFailed.load());
  EXPECT_EQ(writer->numNoMoreData(), 1);
  EXPECT_FALSE(writer->success());
  EXPECT_EQ(writer->noMoreDataThread(), producerId);

  buffer.reset();
  EXPECT_EQ(rootPool->usedBytes(), 0);
}

// With no collect() in progress, the writer's noMoreData(false) throws.
// abort() must log it, as it does when the last collect() aborts the writer.
TEST_F(MaterializedExchangeTest, abortLogsAFailedWriterAbort) {
  auto rootPool = memory::memoryManager()->addRootPool(
      "abortFailedWriterAbort",
      64L * 1024 * 1024,
      memory::MemoryReclaimer::create());
  ASSERT_NE(rootPool, nullptr);
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> collectReached;
  // @lint-ignore CLANGTIDY facebook-hsr-turbo-module-baton-check
  folly::Baton<> releaseCollect;
  auto writer = std::make_shared<FailingAbortShuffleWriter>(
      &collectReached, &releaseCollect, /*failAfterStop=*/false);
  AbortObservingShuffleFactory factory(writer);
  auto buffer = std::make_shared<MaterializedOutputBuffer>(
      /*numPartitions=*/1,
      /*shuffleWriterInfo=*/"",
      &factory,
      "abort-failed-writer-abort.0.0.0.0",
      rootPool.get());

  EXPECT_NO_THROW(buffer->abort());
  EXPECT_EQ(buffer->state(), MaterializedOutputBuffer::State::kAborted);
  EXPECT_EQ(writer->numNoMoreData(), 1);
  EXPECT_FALSE(writer->success());

  buffer.reset();
  EXPECT_EQ(rootPool->usedBytes(), 0);
}

} // namespace facebook::presto::operators::test

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  // folly::Init MUST run before any folly::Singleton (e.g. Timekeeper) is
  // touched. Without this, gtest_main's default main() lets SetUpTestCase
  // hit the Timekeeper singleton via PeriodicStatsReporter and abort the
  // process under OSS CMake builds.
  folly::Init follyInit{&argc, &argv, false};
  return RUN_ALL_TESTS();
}
