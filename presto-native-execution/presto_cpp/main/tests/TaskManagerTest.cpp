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
#include "presto_cpp/main/TaskManager.h"
#include <folly/FileUtil.h>
#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/executors/ThreadedExecutor.h>
#include <folly/json.h>
#include <folly/stop_watch.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <chrono>
#include <string_view>
#include <thread>
#include "folly/synchronization/EventCount.h"
#include "presto_cpp/main/PrestoExchangeSource.h"
#include "presto_cpp/main/TaskResource.h"
#include "presto_cpp/main/common/Exception.h"
#include "presto_cpp/main/common/tests/MutableConfigs.h"
#include "presto_cpp/main/connectors/HivePrestoToVeloxConnector.h"
#include "presto_cpp/main/connectors/PrestoToVeloxConnector.h"
#include "presto_cpp/main/http/HttpClient.h"
#include "presto_cpp/main/operators/MaterializedOutput.h"
#include "presto_cpp/main/operators/MaterializedOutputBuffer.h"
#include "presto_cpp/main/tests/HttpServerWrapper.h"
#include "velox/common/base/Fs.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/encode/Base64.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/testutil/ScopedTestTime.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/common/WriterFactory.h"
#include "velox/dwio/common/tests/utils/BatchMaker.h"
#include "velox/dwio/dwrf/RegisterDwrfReader.h"
#include "velox/dwio/dwrf/RegisterDwrfWriter.h"
#include "velox/exec/HashPartitionFunction.h"
#include "velox/exec/Spill.h"
#include "velox/exec/Values.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/QueryAssertions.h"
#include "velox/exec/tests/utils/TaskMonitor.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/type/Type.h"

DECLARE_int32(old_task_ms);
DECLARE_bool(velox_memory_leak_check_enabled);

static const std::string kHiveConnectorId = "test-hive";

using namespace facebook::velox;
using namespace facebook::velox::exec;
using namespace facebook::velox::exec::test;

namespace facebook::presto {

namespace {

folly::Singleton<facebook::presto::VeloxToPrestoExceptionTranslator>
    exceptionTranslator([]() {
      return new facebook::presto::VeloxToPrestoExceptionTranslator();
    });

// Repeatedly calls for cleanOldTasks() for a while to ensure that we overcome a
// potential race condition where we call cleanOldTasks() before some Tasks are
// ready to be cleaned.
void waitForAllOldTasksToBeCleaned(
    TaskManager* taskManager,
    uint64_t maxWaitUs) {
  taskManager->cleanOldTasks();

  uint64_t waitUs = 0;
  while (taskManager->getNumTasks() > 0) {
    constexpr uint64_t kWaitInternalUs = 1'000;
    std::this_thread::sleep_for(std::chrono::microseconds(kWaitInternalUs));
    waitUs += kWaitInternalUs;
    taskManager->cleanOldTasks();
    if (waitUs >= maxWaitUs) {
      break;
    }
  }
}

// Generates task ID in Presto-compatible format.
class TaskIdGenerator {
 public:
  TaskIdGenerator(std::string queryId) : queryId_{std::move(queryId)} {}

  protocol::TaskId makeTaskId(int32_t stage, int32_t task) {
    return fmt::format("{}.{}.0.{}.0", queryId_, stage, task);
  }

 private:
  const std::string queryId_;
};

int64_t sumOpSpillBytes(
    const std::string& opType,
    const protocol::TaskInfo& taskInfo) {
  int64_t sum = 0;
  const auto& taskStats = taskInfo.stats;
  for (const auto& pipelineStats : taskStats.pipelines) {
    for (const auto& opStats : pipelineStats.operatorSummaries) {
      if (opStats.operatorType != opType) {
        continue;
      }
      sum += opStats.spilledDataSizeInBytes;
    }
  }
  return sum;
}

class Cursor {
 public:
  Cursor(
      TaskManager* taskManager,
      const protocol::TaskId& taskId,
      const RowTypePtr& rowType,
      const std::string& serdeKind,
      memory::MemoryPool* pool)
      : pool_(pool),
        taskManager_(taskManager),
        taskId_(taskId),
        rowType_(rowType),
        serdeKind_(serdeKind) {}

  std::optional<std::vector<RowVectorPtr>> next() {
    if (atEnd_) {
      return std::nullopt;
    }

    auto maxSize = protocol::DataSize("32MB");
    auto maxWait = protocol::Duration("2s");

    auto resultRequestState = http::CallbackRequestHandlerState::create();
    auto results =
        taskManager_
            ->getResults(
                taskId_, 0, sequence_, maxSize, maxWait, resultRequestState)
            .getVia(folly::EventBaseManager::get()->getEventBase());

    std::vector<RowVectorPtr> vectors;
    if (results->data && results->data->length()) {
      vectors = deserialize(results->data.get());
    }

    if (results->complete) {
      taskManager_->abortResults(taskId_, 0);
      atEnd_ = true;
    } else {
      taskManager_->acknowledgeResults(taskId_, 0, results->nextSequence);
      sequence_ = results->nextSequence;
    }
    return vectors;
  }

 private:
  std::vector<RowVectorPtr> deserialize(folly::IOBuf* buffer) {
    std::vector<ByteRange> byteRanges;
    for (auto& range : *buffer) {
      byteRanges.emplace_back(
          ByteRange{
              const_cast<uint8_t*>(range.data()),
              static_cast<int32_t>(range.size()),
              0});
    }

    const auto input =
        std::make_unique<BufferInputStream>(std::move(byteRanges));
    auto* serde = velox::getNamedVectorSerde(serdeKind_);
    std::vector<RowVectorPtr> vectors;
    while (!input->atEnd()) {
      RowVectorPtr vector;
      VectorStreamGroup::read(
          input.get(), pool_, rowType_, serde, &vector, nullptr);
      vectors.emplace_back(vector);
    }
    return vectors;
  }

  memory::MemoryPool* const pool_;
  TaskManager* const taskManager_;
  const protocol::TaskId taskId_;
  const RowTypePtr rowType_;
  const std::string serdeKind_;
  bool atEnd_{false};
  uint64_t sequence_{0};
};

void setAggregationSpillConfig(
    std::map<std::string, std::string>& queryConfigs) {
  queryConfigs.emplace(core::QueryConfig::kSpillEnabled, "true");
  queryConfigs.emplace(core::QueryConfig::kAggregationSpillEnabled, "true");
}

class TaskManagerTest : public exec::test::OperatorTestBase,
                        public testing::WithParamInterface<std::string> {
 public:
  static std::vector<std::string> getTestParams() {
    return {"Presto", "CompactRow", "UnsafeRow"};
  }

  static void SetUpTestCase() {
    OperatorTestBase::SetUpTestCase();
    filesystems::registerLocalFileSystem();
    test::setupMutableSystemConfig();
    SystemConfig::instance()->setValue(
        std::string(SystemConfig::kMemoryArbitratorKind), "SHARED");
    ASSERT_EQ(SystemConfig::instance()->memoryArbitratorKind(), "SHARED");
    common::testutil::TestValue::enable();
  }

 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    dwrf::registerDwrfWriterFactory();
    dwrf::registerDwrfReaderFactory();
    exec::ExchangeSource::registerFactory(
        [cpuExecutor = exchangeCpuExecutor_,
         ioExecutor = exchangeIoExecutor_,
         connPool = connPool_](
            const std::string& taskId,
            int destination,
            std::shared_ptr<exec::ExchangeQueue> queue,
            memory::MemoryPool* pool) {
          return PrestoExchangeSource::create(
              taskId,
              destination,
              queue,
              pool,
              cpuExecutor.get(),
              ioExecutor.get(),
              connPool.get(),
              nullptr);
        });

    registerPrestoToVeloxConnector(
        std::make_unique<HivePrestoToVeloxConnector>(
            connector::hive::HiveConnectorFactory::kHiveConnectorName));
    connector::hive::HiveConnectorFactory factory;
    auto hiveConnector = factory.newConnector(
        kHiveConnectorId,
        std::make_shared<config::ConfigBase>(
            std::unordered_map<std::string, std::string>()));
    connector::registerConnector(hiveConnector);

    rowType_ = ROW({"c0", "c1"}, {INTEGER(), VARCHAR()});

    taskManager_ = std::make_unique<TaskManager>(
        driverExecutor_.get(), httpSrvCpuExecutor_.get(), nullptr);

    auto validator = std::make_shared<facebook::presto::VeloxPlanValidator>();
    taskResource_ = std::make_unique<TaskResource>(
        pool_.get(),
        httpSrvCpuExecutor_.get(),
        validator.get(),
        *taskManager_.get());

    auto httpServer = std::make_unique<http::HttpServer>(
        httpSrvIOExecutor_,
        std::make_unique<http::HttpConfig>(
            folly::SocketAddress("127.0.0.1", 0)));
    taskResource_->registerUris(*httpServer.get());

    httpServerWrapper_ =
        std::make_unique<facebook::presto::test::HttpServerWrapper>(
            std::move(httpServer));
    serverAddress_ = httpServerWrapper_->start().get();

    taskManager_->setBaseUri(
        fmt::format(
            "http://{}:{}",
            serverAddress_.getAddressStr(),
            serverAddress_.getPort()));
    writerFactory_ =
        dwio::common::getWriterFactory(dwio::common::FileFormat::DWRF);
  }

  void TearDown() override {
    if (httpServerWrapper_) {
      httpServerWrapper_->stop();
    }
    connector::unregisterConnector(kHiveConnectorId);
    unregisterPrestoToVeloxConnector(
        connector::hive::HiveConnectorFactory::kHiveConnectorName);
    dwrf::unregisterDwrfWriterFactory();
    dwrf::unregisterDwrfReaderFactory();
    taskManager_.reset();
    OperatorTestBase::TearDown();
  }

  std::vector<RowVectorPtr> makeVectors(int count, int rowsPerVector) {
    std::vector<RowVectorPtr> vectors;
    for (int i = 0; i < count; ++i) {
      auto vector = std::dynamic_pointer_cast<RowVector>(
          facebook::velox::test::BatchMaker::createBatch(
              rowType_, rowsPerVector, *pool_));
      vectors.emplace_back(vector);
    }
    return vectors;
  }

  void writeToFile(const std::string& filePath, RowVectorPtr vector) {
    writeToFile(filePath, std::vector{vector});
  }

  void writeToFile(
      const std::string& filePath,
      const std::vector<RowVectorPtr>& vectors) {
    auto options = writerFactory_->createWriterOptions();
    options->schema = rowType_;
    options->memoryPool = rootPool_.get();
    auto sink = std::make_unique<dwio::common::LocalFileSink>(
        filePath, dwio::common::FileSink::Options{});
    auto writer =
        writerFactory_->createWriter(std::move(sink), std::move(options));

    for (size_t i = 0; i < vectors.size(); ++i) {
      writer->write(vectors[i]);
    }
    writer->close();
  }

  std::vector<std::string> makeFilePaths(
      const std::shared_ptr<TempDirectoryPath>& dirPath,
      int count) {
    std::vector<std::string> filePaths;
    filePaths.reserve(count);
    for (int i = 0; i < count; ++i) {
      filePaths.emplace_back(fmt::format("{}/{}", dirPath->getPath(), i));
    }
    return filePaths;
  }

  protocol::ScheduledSplit makeSplit(
      const std::string& filePath,
      long sequenceId) {
    auto hiveSplit = std::make_shared<protocol::hive::HiveSplit>();
    hiveSplit->fileSplit.path = filePath;
    hiveSplit->storage.storageFormat.inputFormat =
        "com.facebook.hive.orc.OrcInputFormat";
    hiveSplit->fileSplit.start = 0;
    hiveSplit->fileSplit.length = fs::file_size(filePath);

    protocol::ScheduledSplit split;
    split.split.connectorId = kHiveConnectorId;
    split.split.connectorSplit = hiveSplit;
    split.sequenceId = sequenceId;
    return split;
  }

  /// Checks if any of the specified tasks has failed and returns that task's
  /// status. Returns nullptr if no task has failed.
  std::unique_ptr<protocol::TaskStatus> checkForFailedTasks(
      const std::vector<std::string>& allTaskIds) {
    for (const auto& taskId : allTaskIds) {
      auto state = http::CallbackRequestHandlerState::create();
      auto status =
          taskManager_
              ->getTaskStatus(
                  taskId, std::nullopt, protocol::Duration("0s"), state)
              .getVia(folly::EventBaseManager::get()->getEventBase());
      if (status->state == protocol::TaskState::FAILED) {
        return status;
      }
    }
    return nullptr;
  }

  struct ResultsOrFailure {
    std::vector<RowVectorPtr> results;
    std::unique_ptr<protocol::TaskStatus> status;
  };

  ResultsOrFailure fetchAllResults(
      const protocol::TaskId& taskId,
      const RowTypePtr& resultType,
      const std::vector<std::string>& allTaskIds) {
    Cursor cursor(
        taskManager_.get(), taskId, resultType, GetParam(), pool_.get());
    std::vector<RowVectorPtr> vectors;
    for (;;) {
      auto moreVectors = cursor.next();
      if (!moreVectors.has_value()) {
        break;
      }

      if (!moreVectors.value().empty()) {
        vectors.insert(
            vectors.end(),
            moreVectors.value().begin(),
            moreVectors.value().end());
      } else {
        // Check if any of the tasks failed.
        auto status = checkForFailedTasks(allTaskIds);
        if (status) {
          return {vectors, std::move(status)};
        }
      }
    }

    return {vectors, nullptr};
  }

  void assertResults(
      const protocol::TaskId& taskId,
      const RowTypePtr& resultType,
      const std::string& duckDbSql) {
    auto resultOrFailure = fetchAllResults(taskId, resultType, {taskId});
    ASSERT_EQ(resultOrFailure.status, nullptr);
    exec::test::assertEqualResults(
        duckDbQueryRunner_.execute(duckDbSql, resultType),
        resultType,
        resultOrFailure.results);
  }

  /// Waits until no task in the task manager is running. In multi-stage
  /// tests, a producer task finishes only after its consumer deletes the
  /// producer's results over HTTP, which the consumer does asynchronously after
  /// it receives the end marker. Waiting for that before the test returns keeps
  /// TearDown() from stopping the HTTP server while those requests are in
  /// flight, which would leave the producer running and fail the leaked-task
  /// checks in OperatorTestBase.
  void waitForAllTasksToFinish() {
    constexpr auto kMaxWait = std::chrono::seconds(10);
    const auto deadline = std::chrono::steady_clock::now() + kMaxWait;
    for (;;) {
      std::vector<std::pair<std::string, std::shared_ptr<exec::Task>>>
          runningTasks;
      for (const auto& [taskId, prestoTask] : taskManager_->tasks()) {
        if (prestoTask->task != nullptr && prestoTask->task->isRunning()) {
          runningTasks.emplace_back(taskId, prestoTask->task);
        }
      }
      if (runningTasks.empty()) {
        return;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        std::vector<std::string> runningTaskIds;
        for (const auto& [taskId, task] : runningTasks) {
          runningTaskIds.push_back(taskId);
        }
        ADD_FAILURE() << "Tasks still running after " << kMaxWait.count()
                      << "s: " << folly::join(", ", runningTaskIds);
        // Abort them, which removes them from the output buffer manager, and
        // wait for any drivers still running to close.
        for (const auto& [taskId, task] : runningTasks) {
          taskManager_->deleteTask(
              taskId,
              /*abort=*/true,
              /*summarize=*/false,
              /*shouldDropTask=*/false);
          // The task may have finished on its own before the abort.
          EXPECT_TRUE(
              velox::exec::test::TaskMonitor::waitForFinish(
                  *task, task->state(), 3'000'000))
              << "Drivers of task " << taskId << " did not finish";
        }
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }

  std::unique_ptr<protocol::TaskInfo> createOutputTask(
      const std::vector<std::string>& taskUris,
      const RowTypePtr& outputType,
      long& splitSequenceId,
      protocol::TaskId outputTaskId = "output.0.0.1.0") {
    auto planFragment =
        exec::test::PlanBuilder()
            .exchange(outputType, core::ShuffleOptions{.serdeKind = GetParam()})
            .partitionedOutput(
                {},
                1,
                /*outputLayout=*/{},
                core::ShuffleOptions{.serdeKind = GetParam()})
            .planFragment();

    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(
        makeRemoteSource("0", taskUris, 0, splitSequenceId));
    return createOrUpdateTask(outputTaskId, updateRequest, planFragment);
  }

  protocol::TaskSource makeSource(
      const protocol::PlanNodeId& sourceId,
      const std::vector<std::string>& filePaths,
      bool noMoreSplits,
      long& splitSequenceId) {
    protocol::TaskSource source;
    source.planNodeId = sourceId;
    for (auto& filePath : filePaths) {
      source.splits.emplace_back(makeSplit(filePath, splitSequenceId++));
    }
    source.noMoreSplits = noMoreSplits;
    return source;
  }

  protocol::TaskSource makeRemoteSource(
      const protocol::PlanNodeId& sourceId,
      const std::vector<std::string>& remoteTaskUris,
      int32_t destination,
      long& splitSequenceId) {
    protocol::TaskSource source;
    source.planNodeId = sourceId;
    for (const auto& taskUri : remoteTaskUris) {
      const auto location = fmt::format("{}/results/{}", taskUri, destination);
      source.splits.emplace_back(makeRemoteSplit(location, splitSequenceId++));
    }
    source.noMoreSplits = true;
    return source;
  }

  // Version with auto-incremented sequence id.
  protocol::TaskSource makeSource(
      const protocol::PlanNodeId& sourceId,
      const std::vector<std::string>& filePaths,
      bool noMoreSplits) {
    return makeSource(sourceId, filePaths, noMoreSplits, splitSequenceId_);
  }

  protocol::ScheduledSplit makeRemoteSplit(
      const std::string& location,
      long sequenceId) {
    auto remoteSplit = std::make_shared<protocol::RemoteSplit>();
    remoteSplit->location.location = location;

    protocol::ScheduledSplit split;
    split.split.connectorId = "system";
    split.split.connectorSplit = remoteSplit;
    split.sequenceId = sequenceId;
    return split;
  }

  // Runs select c0 % 5, count(*) from t group by 1
  // Setup 3 stages:
  //  - scan + partial agg
  //  - final agg
  //  - output
  std::pair<int64_t, int64_t> testCountAggregation(
      const protocol::QueryId& queryId,
      const std::vector<std::string>& filePaths,
      const std::map<std::string, std::string>& queryConfigStrings = {},
      bool expectTaskFailure = false,
      bool expectSpill = false) {
    std::vector<std::string> allTaskIds;

    const int numPartitions = 3;
    // Create scan + partial agg tasks
    auto partialAggPlanFragment =
        exec::test::PlanBuilder()
            .tableScan(rowType_)
            .project({"c0 % 5"})
            .partialAggregation({"p0"}, {"count(1)"})
            .partitionedOutput(
                {"p0"},
                numPartitions,
                {"p0", "a0"},
                core::ShuffleOptions{.serdeKind = GetParam()})
            .planFragment();

    TaskIdGenerator taskIdGenerator(queryId);

    std::vector<std::string> partialAggTasks;
    long splitSequenceId{0};
    for (int i = 0; i < filePaths.size(); ++i) {
      const auto taskId = taskIdGenerator.makeTaskId(0, i);
      allTaskIds.emplace_back(taskId);

      protocol::TaskUpdateRequest updateRequest;
      updateRequest.sources.push_back(
          makeSource("0", {filePaths[i]}, true, splitSequenceId));
      updateRequest.session.systemProperties = queryConfigStrings;
      auto taskInfo =
          createOrUpdateTask(taskId, updateRequest, partialAggPlanFragment);
      partialAggTasks.emplace_back(taskInfo->taskStatus.self);
    }

    auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();

    // Create final-agg tasks
    auto finalAggBuilder = exec::test::PlanBuilder(planNodeIdGenerator);
    auto finalAggPlanFragment =
        finalAggBuilder
            .localPartition(
                {"p0"},
                {exec::test::PlanBuilder(planNodeIdGenerator)
                     .exchange(
                         partialAggPlanFragment.planNode->outputType(),
                         core::ShuffleOptions{.serdeKind = GetParam()})
                     .planNode()})
            .finalAggregation({"p0"}, {"count(a0)"}, {{BIGINT()}})
            .partitionedOutput(
                {},
                1,
                {"p0", "a0"},
                core::ShuffleOptions{.serdeKind = GetParam()})
            .planFragment();

    std::vector<std::string> finalAggTasks;
    std::vector<protocol::TaskId> finalAggTaskIds;
    for (int i = 0; i < numPartitions; ++i) {
      const auto finalAggTaskId = taskIdGenerator.makeTaskId(1, i);

      allTaskIds.emplace_back(finalAggTaskId);
      finalAggTaskIds.emplace_back(finalAggTaskId);

      protocol::TaskUpdateRequest updateRequest;
      updateRequest.sources.push_back(
          makeRemoteSource("0", partialAggTasks, i, splitSequenceId));
      updateRequest.session.systemProperties = queryConfigStrings;
      auto taskInfo = createOrUpdateTask(
          finalAggTaskId, updateRequest, finalAggPlanFragment);

      finalAggTasks.emplace_back(taskInfo->taskStatus.self);
    }

    auto finalOutputType = finalAggPlanFragment.planNode->outputType();
    auto outputTaskInfo = createOutputTask(
        finalAggTasks,
        finalOutputType,
        splitSequenceId,
        fmt::format("{}.2.0.0.0", queryId));
    allTaskIds.emplace_back(outputTaskInfo->taskId);
    if (!expectTaskFailure) {
      assertResults(
          outputTaskInfo->taskId,
          finalOutputType,
          "SELECT c0 % 5, count(*) FROM tmp GROUP BY 1");
    } else {
      auto resultsOrFailures =
          fetchAllResults(outputTaskInfo->taskId, finalOutputType, allTaskIds);
      EXPECT_TRUE(resultsOrFailures.status != nullptr);
      EXPECT_EQ(resultsOrFailures.status->state, protocol::TaskState::FAILED);
      for (const auto& taskId : allTaskIds) {
        taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/false);
      }
    }

    for (const auto& finalAggTaskId : finalAggTaskIds) {
      auto cbState = std::make_shared<http::CallbackRequestHandlerState>();
      auto taskInfo =
          taskManager_
              ->getTaskInfo(
                  finalAggTaskId, false, std::nullopt, std::nullopt, cbState)
              .get();
      const int64_t spilledBytes = sumOpSpillBytes("Aggregation", *taskInfo);
      if (expectSpill && injectedSpillCount() > 0) {
        EXPECT_GT(spilledBytes, 0);
      } else {
        EXPECT_EQ(spilledBytes, 0);
      }
    }

    auto cbState = std::make_shared<http::CallbackRequestHandlerState>();
    auto taskInfo = taskManager_
                        ->getTaskInfo(
                            outputTaskInfo->taskId,
                            false,
                            std::nullopt,
                            std::nullopt,
                            cbState)
                        .get();

    waitForAllTasksToFinish();
    return std::make_pair(
        taskInfo->stats.peakUserMemoryInBytes,
        taskInfo->stats.peakTotalMemoryInBytes);
  }

  // Setup the temporary spilling directory and initialize the system config
  // file (in the same temporary directory) to contain the spilling path
  // setting.
  static std::shared_ptr<exec::test::TempDirectoryPath> setupSpillPath() {
    auto spillDirectory = exec::test::TempDirectoryPath::create();
    auto sysConfigFilePath =
        fmt::format("{}/config.properties", spillDirectory->getPath());
    auto fileSystem = filesystems::getFileSystem(sysConfigFilePath, nullptr);
    auto sysConfigFile = fileSystem->openFileForWrite(sysConfigFilePath);
    SystemConfig::instance()->setValue(
        std::string(SystemConfig::kSpillerSpillPath),
        spillDirectory->getPath());
    sysConfigFile->close();

    auto nodeConfigFilePath =
        fmt::format("{}/node.properties", spillDirectory->getPath());
    auto nodeConfigFile = fileSystem->openFileForWrite(nodeConfigFilePath);
    nodeConfigFile->append(
        fmt::format(
            "{}={}\n{}={}",
            NodeConfig::kNodeInternalAddress,
            "192.16.7.66",
            NodeConfig::kNodeId,
            "12"));
    nodeConfigFile->close();
    NodeConfig::instance()->initialize(nodeConfigFilePath);

    return spillDirectory;
  }

  std::shared_ptr<exec::Task> createDummyExecTask(
      const std::string& taskId,
      const core::PlanFragment& planFragment) {
    auto queryCtx =
        taskManager_->getQueryContextManager()->findOrCreateQueryCtx(
            taskId, {});
    return exec::Task::create(
        taskId,
        planFragment,
        0,
        std::move(queryCtx),
        exec::Task::ExecutionMode::kParallel);
  }

  std::unique_ptr<protocol::TaskInfo> createOrUpdateTask(
      const protocol::TaskId& taskId,
      const protocol::TaskUpdateRequest& updateRequest,
      const core::PlanFragment& planFragment,
      bool summarize = true) {
    auto queryCtx =
        taskManager_->getQueryContextManager()->findOrCreateQueryCtx(
            taskId, updateRequest);
    return taskManager_->createOrUpdateTask(
        taskId, updateRequest, planFragment, summarize, std::move(queryCtx), 0);
  }

  // Sends a 'method' request for 'path' to the test HTTP server so that
  // TaskResource request handling is exercised rather than bypassed. Returns
  // the status code for the caller to assert on: a fatal assertion here would
  // return from this helper with 'eventBaseThread' still joinable.
  uint16_t sendTaskRequest(
      proxygen::HTTPMethod method,
      const std::string& path,
      const std::string& body = "") {
    folly::EventBase eventBase;
    std::thread eventBaseThread([&]() { eventBase.loopForever(); });
    const auto stopEventBase = folly::makeGuard([&]() {
      eventBase.terminateLoopSoon();
      eventBaseThread.join();
    });
    auto client = std::make_shared<http::HttpClient>(
        &eventBase,
        /*connPool=*/nullptr,
        proxygen::Endpoint(
            serverAddress_.getAddressStr(), serverAddress_.getPort(), false),
        serverAddress_,
        std::chrono::milliseconds(10'000),
        std::chrono::milliseconds(10'000),
        pool_,
        /*sslContext=*/nullptr);
    return http::RequestBuilder()
        .method(method)
        .url(path)
        .header(
            proxygen::HTTP_HEADER_CONTENT_TYPE, http::kMimeTypeApplicationJson)
        .send(client.get(), body)
        .get()
        ->headers()
        ->getStatusCode();
  }

  // Sends DELETE /v1/task/<taskId>?<queryParams> to the test HTTP server.
  uint16_t sendDeleteTask(
      const protocol::TaskId& taskId,
      std::string_view queryParams) {
    return sendTaskRequest(
        proxygen::HTTPMethod::DELETE,
        fmt::format("/v1/task/{}?{}", taskId, queryParams));
  }

  // Sends 'updateRequest' as JSON to POST /v1/task/<taskId>, as the
  // coordinator does.
  uint16_t sendTaskUpdate(
      const protocol::TaskId& taskId,
      const protocol::TaskUpdateRequest& updateRequest) {
    const json body = updateRequest;
    return sendTaskRequest(
        proxygen::HTTPMethod::POST,
        fmt::format("/v1/task/{}", taskId),
        body.dump());
  }

  RowTypePtr rowType_;
  exec::test::DuckDbQueryRunner duckDbQueryRunner_;
  std::unique_ptr<TaskManager> taskManager_;
  std::unique_ptr<TaskResource> taskResource_;
  std::unique_ptr<facebook::presto::test::HttpServerWrapper> httpServerWrapper_;
  folly::SocketAddress serverAddress_;
  std::shared_ptr<folly::CPUThreadPoolExecutor> exchangeCpuExecutor_ =
      std::make_shared<folly::CPUThreadPoolExecutor>(1);
  std::shared_ptr<folly::IOThreadPoolExecutor> exchangeIoExecutor_ =
      std::make_shared<folly::IOThreadPoolExecutor>(10);
  std::shared_ptr<folly::CPUThreadPoolExecutor> driverExecutor_ =
      std::make_shared<folly::CPUThreadPoolExecutor>(
          4,
          std::make_shared<folly::NamedThreadFactory>("Driver"));
  std::shared_ptr<folly::CPUThreadPoolExecutor> httpSrvCpuExecutor_ =
      std::make_shared<folly::CPUThreadPoolExecutor>(
          4,
          std::make_shared<folly::NamedThreadFactory>("HTTPSrvCpu"));
  std::shared_ptr<folly::IOThreadPoolExecutor> httpSrvIOExecutor_ =
      std::make_shared<folly::IOThreadPoolExecutor>(
          8,
          std::make_shared<folly::NamedThreadFactory>("HTTPSrvIO"));
  long splitSequenceId_{0};
  std::shared_ptr<http::HttpClientConnectionPool> connPool_ =
      std::make_shared<http::HttpClientConnectionPool>();
  std::shared_ptr<dwio::common::WriterFactory> writerFactory_;
};

// Runs "select * from t where c0 % 5 = 0" query.
// Creates one task and provides all splits at once.
TEST_P(TaskManagerTest, tableScanAllSplitsAtOnce) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .filter("c0 % 5 = 0")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  long splitSequenceId{0};

  protocol::TaskId taskId = "scan.0.0.1.0";

  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(
      makeSource("0", filePaths, true, splitSequenceId));
  auto taskInfo = createOrUpdateTask(taskId, updateRequest, planFragment);

  ASSERT_GE(taskInfo->stats.queuedTimeInNanos, 0);
  assertResults(taskId, rowType_, "SELECT * FROM tmp WHERE c0 % 5 = 0");
}

TEST_P(TaskManagerTest, addSplitsWithSameSourceNode) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  const auto planFragment =
      exec::test::PlanBuilder()
          .tableScan(rowType_)
          .filter("c0 % 5 = 0")
          .partitionedOutput(
              {},
              1,
              {"c0", "c1"},
              core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  protocol::TaskUpdateRequest updateRequest;
  // Create multiple task sources with the same source node id.
  std::vector<protocol::TaskSource> taskSources;
  taskSources.reserve(filePaths.size());
  long splitSequenceId{0};
  for (const auto& filePath : filePaths) {
    taskSources.push_back(
        makeSource("0", {filePath}, /*noMoreSplits=*/true, splitSequenceId));
  }
  taskSources.reserve(filePaths.size());
  updateRequest.sources = std::move(taskSources);

  protocol::TaskId taskId = "scan.0.0.1.0";
  auto taskInfo = createOrUpdateTask(taskId, updateRequest, planFragment);

  ASSERT_GE(taskInfo->stats.queuedTimeInNanos, 0);
  assertResults(taskId, rowType_, "SELECT * FROM tmp WHERE c0 % 5 = 0");
}

TEST_P(TaskManagerTest, fecthFromFinishedTask) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  auto planFragment =
      exec::test::PlanBuilder()
          .tableScan(rowType_)
          .filter("c0 % 5 = 0")
          .partitionedOutputArbitrary(
              {"c0", "c1"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  const protocol::TaskId taskId = "scan.0.0.1.0";
  long splitSequenceId{0};
  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(
      makeSource("0", filePaths, true, splitSequenceId));
  const auto taskInfo = createOrUpdateTask(taskId, updateRequest, planFragment);

  const protocol::Duration longWait("300s");
  const auto maxSize = protocol::DataSize("32MB");
  auto resultRequestState = http::CallbackRequestHandlerState::create();
  const auto destination = 0;
  auto consumeCompleted = false;
  // Keep consuming destination 0 until completed.
  while (!consumeCompleted) {
    auto results =
        taskManager_
            ->getResults(
                taskId, destination, 0, maxSize, longWait, resultRequestState)
            .getVia(folly::EventBaseManager::get()->getEventBase());
    consumeCompleted = results->complete;
  }
  // Close destination 0 and triggers the task closure.
  taskManager_->abortResults(taskId, destination);
  auto prestoTask = taskManager_->tasks().at(taskId);
  ASSERT_TRUE(
      velox::exec::test::TaskMonitor::waitForStateChange(
          *prestoTask->task.get(), TaskState::kFinished, 3'000'000));

  const auto newDestination = 1;
  // Fetch destination 1 from the closed task.
  auto newResult = taskManager_->getResults(
      taskId, newDestination, 0, maxSize, longWait, resultRequestState);
  // It should get an immediate complete signal instead of waiting for timeout.
  ASSERT_TRUE(newResult.isReady());
  ASSERT_TRUE(newResult.value()->complete);
}

DEBUG_ONLY_TEST_P(TaskManagerTest, fecthFromArbitraryOutput) {
  // Block output until the first fetch destination becomes inactive.
  folly::EventCount outputWait;
  std::atomic<bool> outputWaitFlag{false};
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Values::getOutput",
      std::function<void(const velox::exec::Values*)>(
          [&](const velox::exec::Values* values) {
            outputWait.await([&]() { return outputWaitFlag.load(); });
          }));

  const std::vector<RowVectorPtr> batches = makeVectors(1, 1'000);
  auto planFragment =
      exec::test::PlanBuilder()
          .values(batches)
          .partitionedOutputArbitrary(
              {"c0", "c1"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();
  const protocol::TaskId taskId = "source.0.0.1.0";
  const auto taskInfo = createOrUpdateTask(taskId, {}, planFragment);

  const protocol::Duration longWait("10s");
  const auto maxSize = protocol::DataSize("1024MB");
  auto expiredRequestState = http::CallbackRequestHandlerState::create();
  // Consume from destination 0 to simulate the case that the http request has
  // expired while destination has notify setup.
  auto expiredResultWait = taskManager_->getResults(
      taskId, 0, 0, maxSize, protocol::Duration("1s"), expiredRequestState);
  // Reset the http request to simulate the case that it has expired.
  expiredRequestState.reset();

  // Unblock output.
  outputWaitFlag = true;
  outputWait.notifyAll();

  // Consuming from destination 1 and expect get result.
  auto requestState = http::CallbackRequestHandlerState::create();
  const auto result =
      taskManager_
          ->getResults(
              taskId, 1, 0, maxSize, protocol::Duration("10s"), requestState)
          .getVia(folly::EventBaseManager::get()->getEventBase());
  ASSERT_FALSE(result->complete);
  ASSERT_FALSE(result->data->empty());
  ASSERT_EQ(result->sequence, 0);
  ASSERT_EQ(result->nextSequence, 1);

  // Check the expired result hasn't fetched any data after timeout.
  const auto expriredResult =
      std::move(expiredResultWait)
          .getVia(folly::EventBaseManager::get()->getEventBase());
  ASSERT_FALSE(expriredResult->complete);
  ASSERT_TRUE(expriredResult->data->empty());
  ASSERT_EQ(expriredResult->sequence, 0);
  ASSERT_EQ(expriredResult->nextSequence, 0);

  // Close destinations and triggers the task closure.
  taskManager_->abortResults(taskId, 0);
  taskManager_->abortResults(taskId, 1);

  auto prestoTask = taskManager_->tasks().at(taskId);
  ASSERT_TRUE(
      velox::exec::test::TaskMonitor::waitForStateChange(
          *prestoTask->task.get(), TaskState::kFinished, 3'000'000));
}

// Verifies that a system clock step does not make a running task look
// abandoned. ScopedTestTime moves only the system clock (EpochTime) while the
// steady clock keeps running.
TEST_P(TaskManagerTest, abandonedTaskIgnoresSystemClockSteps) {
#ifdef NDEBUG
  GTEST_SKIP() << "ScopedTestTime overrides EpochTime only in debug builds";
#endif
  const auto tableDir = exec::test::TempDirectoryPath::create();
  const auto filePaths = makeFilePaths(tableDir, 1);
  const auto vectors = makeVectors(filePaths.size(), 100);
  writeToFile(filePaths[0], vectors[0]);

  const auto planFragment =
      exec::test::PlanBuilder()
          .tableScan(rowType_)
          .partitionedOutput(
              {},
              1,
              {"c0", "c1"},
              core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  // Without 'no more splits' the task keeps running.
  long splitSequenceId{0};
  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(
      makeSource("0", filePaths, false, splitSequenceId));
  const protocol::TaskId taskId = "scan.0.0.1.0";
  createOrUpdateTask(taskId, updateRequest, planFragment);
  const auto prestoTask = taskManager_->tasks().at(taskId);
  ASSERT_TRUE(prestoTask->task->isRunning());

  taskManager_->setOldTaskCleanUpMs(60'000);
  constexpr int64_t kOneHourMs = 3'600'000;
  const uint64_t startMs = velox::EpochTime::now<std::chrono::milliseconds>();
  common::testutil::ScopedTestTime scopedTestTime;
  for (const int64_t offsetMs : {-kOneHourMs, kOneHourMs}) {
    SCOPED_TRACE(fmt::format("System clock moved by {} ms", offsetMs));
    scopedTestTime.setCurrentTestTimeMs(startMs + offsetMs);
    taskManager_->cleanOldTasks();
    ASSERT_TRUE(prestoTask->task->isRunning());
  }

  // The task is still cancelled once its coordinator heartbeat is old enough.
  taskManager_->setOldTaskCleanUpMs(0);
  taskManager_->cleanOldTasks();
  ASSERT_TRUE(
      velox::exec::test::TaskMonitor::waitForStateChange(
          *prestoTask->task.get(), TaskState::kCanceled, 3'000'000));
}

// TaskManager reads the old-task cleanup interval from SystemConfig and
// rejects a negative value.
TEST_P(TaskManagerTest, oldTaskCleanUpReadFromSystemConfig) {
  auto* config = SystemConfig::instance();
  const auto previousValue =
      config->setValue(std::string(SystemConfig::kOldTaskCleanUpMs), "-1");
  SCOPE_EXIT {
    config->setValue(
        std::string(SystemConfig::kOldTaskCleanUpMs), previousValue.value());
  };
  VELOX_ASSERT_THROW(
      std::make_unique<TaskManager>(
          driverExecutor_.get(), httpSrvCpuExecutor_.get(), nullptr),
      "old-task-cleanup-ms must not be negative");
}

// A new TaskManager uses the default old-task cleanup interval from
// SystemConfig without setOldTaskCleanUpMs(), so cleanOldTasks() leaves a
// task with a recent coordinator heartbeat running.
TEST_P(TaskManagerTest, oldTaskCleanUpDefaultsToSystemConfig) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  const auto filePaths = makeFilePaths(tableDir, 1);
  const auto vectors = makeVectors(filePaths.size(), 100);
  writeToFile(filePaths[0], vectors[0]);

  const auto planFragment =
      exec::test::PlanBuilder()
          .tableScan(rowType_)
          .partitionedOutput(
              {},
              1,
              {"c0", "c1"},
              core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  // Without 'no more splits' the task keeps running.
  long splitSequenceId{0};
  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(
      makeSource("0", filePaths, false, splitSequenceId));
  const protocol::TaskId taskId = "scan.0.0.1.0";
  createOrUpdateTask(taskId, updateRequest, planFragment);
  const auto prestoTask = taskManager_->tasks().at(taskId);
  ASSERT_TRUE(prestoTask->task->isRunning());

  taskManager_->cleanOldTasks();
  ASSERT_TRUE(prestoTask->task->isRunning());

  taskManager_->setOldTaskCleanUpMs(0);
  taskManager_->cleanOldTasks();
  ASSERT_TRUE(
      velox::exec::test::TaskMonitor::waitForStateChange(
          *prestoTask->task.get(), TaskState::kCanceled, 3'000'000));
}

// Verifies that a system clock step during execution does not change the
// elapsed time reported for a finished task. ScopedTestTime moves only the
// system clock (EpochTime) while the steady clock keeps running.
TEST_P(TaskManagerTest, elapsedTimeIgnoresSystemClockSteps) {
#ifdef NDEBUG
  GTEST_SKIP() << "ScopedTestTime overrides EpochTime only in debug builds";
#endif
  const auto tableDir = exec::test::TempDirectoryPath::create();
  const auto filePaths = makeFilePaths(tableDir, 1);
  const auto vectors = makeVectors(filePaths.size(), 100);
  writeToFile(filePaths[0], vectors[0]);

  const auto planFragment =
      exec::test::PlanBuilder()
          .tableScan(rowType_)
          .partitionedOutput(
              {},
              1,
              {"c0", "c1"},
              core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  const folly::stop_watch<std::chrono::milliseconds> watch;
  long splitSequenceId{0};
  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(
      makeSource("0", filePaths, false, splitSequenceId));
  const protocol::TaskId taskId = "scan.0.0.1.0";
  createOrUpdateTask(taskId, updateRequest, planFragment);
  const auto prestoTask = taskManager_->tasks().at(taskId);

  // Move the system clock forward, then let the task finish.
  common::testutil::ScopedTestTime scopedTestTime;
  scopedTestTime.setCurrentTestTimeMs(
      velox::EpochTime::now<std::chrono::milliseconds>() + 3'600'000);
  protocol::TaskUpdateRequest noMoreSplitsRequest;
  noMoreSplitsRequest.sources.push_back(
      makeSource("0", {}, true, splitSequenceId));
  taskManager_->createOrUpdateTask(
      taskId, noMoreSplitsRequest, {}, true, nullptr, 0);

  for (int i = 0; prestoTask->task->taskStats().executionEndTimeMs == 0; ++i) {
    ASSERT_LT(i, 300) << "Task execution did not finish";
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  const auto taskInfo = prestoTask->updateInfo(true);
  ASSERT_LE(
      taskInfo.stats.elapsedTimeInNanos,
      (watch.elapsed().count() + 1) * 1'000'000);

  taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/false);
}

TEST_P(TaskManagerTest, taskCleanupWithPendingResultData) {
  // Trigger old task cleanup immediately.
  taskManager_->setOldTaskCleanUpMs(0);

  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }

  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .filter("c0 % 5 = 0")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  long splitSequenceId{0};
  auto source = makeSource("0", filePaths, true, splitSequenceId);

  const protocol::TaskId taskId = "scan.0.0.1.0";
  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(source);
  const auto taskInfo = createOrUpdateTask(taskId, updateRequest, planFragment);

  const protocol::Duration longWait("300s");
  const auto maxSize = protocol::DataSize("32MB");
  auto resultRequestState = http::CallbackRequestHandlerState::create();
  auto results =
      taskManager_
          ->getResults(taskId, 0, 0, maxSize, longWait, resultRequestState)
          .getVia(folly::EventBaseManager::get()->getEventBase());

  std::exception e;
  taskManager_->createOrUpdateErrorTask(
      taskId, std::make_exception_ptr(e), true, 0);
  taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/false);
  for (int i = 0; i < 10; ++i) {
    // 'results' holds a reference on the presto task which prevents the old
    // task cleanup.
    const auto numCleanupTasks = taskManager_->cleanOldTasks();
    ASSERT_EQ(numCleanupTasks, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  // Clear the results which releases the reference on the presto tasks.
  results.reset();
  // Wait until the task gets cleanup.
  for (;;) {
    // 'results' holds a reference on the presto task which prevents the old
    // task cleanup.
    const auto numCleanupTasks = taskManager_->cleanOldTasks();
    if (numCleanupTasks == 1) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
}

// Tests a grouped execution task with no splits and task queuing enabled.
TEST_P(TaskManagerTest, queuedEmptyGroupedExecutionTask) {
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kWorkerOverloadedTaskQueuingEnabled), "true");

  core::PlanNodeId scanNodeId;
  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .capturePlanNodeId(scanNodeId)
                          .filter("c0 % 5 = 1")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();
  planFragment.executionStrategy = core::ExecutionStrategy::kGrouped;
  planFragment.groupedExecutionLeafNodeIds.emplace(scanNodeId);
  planFragment.numSplitGroups = 2;

  // Tell task manager that server is overloaded and create a task with no
  // splits and 'no more splits' message.
  taskManager_->setServerOverloaded(true);

  const protocol::TaskId taskId = "scanQueuedTask.0.0.1.0";
  protocol::TaskUpdateRequest updateRequest;
  long splitSequenceId{0};
  updateRequest.sources.push_back(
      makeSource(scanNodeId, {}, true, splitSequenceId));

  createOrUpdateTask(taskId, updateRequest, planFragment);

  // Check that the task is not started.
  auto prestoTask = taskManager_->tasks().at(taskId);
  ASSERT_FALSE(prestoTask->taskStarted);

  // Mark server no longer overloaded and trigger the task start.
  taskManager_->setServerOverloaded(false);
  taskManager_->maybeStartNextQueuedTask();

  // Check that the task is started.
  ASSERT_TRUE(prestoTask->taskStarted);

  // Fetch the results and see that we have finished the task.
  auto results = fetchAllResults(taskId, rowType_, {taskId});
  ASSERT_EQ(results.results.size(), 0);
  auto execTask = prestoTask->task;
  if (execTask) {
    ASSERT_EQ(execTask->state(), TaskState::kFinished);
  }
}

// Tests that aborting one queued task from a query does not prevent other
// queued tasks from the same query from being started. This is a regression
// test for a bug where tasks from different fragments of the same query were
// grouped in a single queue entry, and aborting any one of them (e.g. because
// its fragment completed on other workers) would silently discard all the
// other still-valid tasks in the same entry.
TEST_P(TaskManagerTest, queuedTaskAbortDoesNotBlockSiblings) {
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kWorkerOverloadedTaskQueuingEnabled), "true");

  // Create two plan fragments representing different stages of the same query.
  // Both are simple table scans with partitioned output.
  core::PlanNodeId scanNodeId1;
  auto planFragment1 = exec::test::PlanBuilder()
                           .tableScan(rowType_)
                           .capturePlanNodeId(scanNodeId1)
                           .partitionedOutput(
                               {},
                               1,
                               {"c0", "c1"},
                               core::ShuffleOptions{.serdeKind = GetParam()})
                           .planFragment();

  core::PlanNodeId scanNodeId2;
  auto planFragment2 = exec::test::PlanBuilder()
                           .tableScan(rowType_)
                           .capturePlanNodeId(scanNodeId2)
                           .partitionedOutput(
                               {},
                               1,
                               {"c0", "c1"},
                               core::ShuffleOptions{.serdeKind = GetParam()})
                           .planFragment();

  // Mark server as overloaded so tasks get queued instead of started.
  taskManager_->setServerOverloaded(true);

  // Use the same query ID but different stage IDs, so that both tasks share the
  // same queryCtx and are grouped in the same queue entry.
  const protocol::TaskId taskId1 = "queueAbortQuery.4.0.1.0";
  const protocol::TaskId taskId2 = "queueAbortQuery.5.0.1.0";

  // Create both tasks with no splits and 'no more splits'.
  {
    long splitSequenceId{0};
    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(
        makeSource(scanNodeId1, {}, true, splitSequenceId));
    createOrUpdateTask(taskId1, updateRequest, planFragment1);
  }
  {
    long splitSequenceId{0};
    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(
        makeSource(scanNodeId2, {}, true, splitSequenceId));
    createOrUpdateTask(taskId2, updateRequest, planFragment2);
  }

  // Verify both tasks are queued (not started).
  auto prestoTask1 = taskManager_->tasks().at(taskId1);
  auto prestoTask2 = taskManager_->tasks().at(taskId2);
  ASSERT_FALSE(prestoTask1->taskStarted);
  ASSERT_FALSE(prestoTask2->taskStarted);
  ASSERT_EQ(taskManager_->numQueuedTasks(), 2);

  // Simulate the coordinator aborting one task (e.g. its fragment completed on
  // other workers). This sets the task state to ABORTED but does not remove it
  // from the queue.
  taskManager_->deleteTask(taskId1, true, false, /*shouldDropTask=*/false);

  // Verify task1 is aborted but task2 is still planned.
  ASSERT_EQ(prestoTask1->info.taskStatus.state, protocol::TaskState::ABORTED);
  ASSERT_FALSE(prestoTask2->taskStarted);

  // Clear overload and trigger the dequeue.
  taskManager_->setServerOverloaded(false);
  taskManager_->maybeStartNextQueuedTask();

  // The key assertion: task2 must have been started despite task1 being
  // aborted.
  ASSERT_TRUE(prestoTask2->taskStarted)
      << "Task from a different stage was not started after its sibling "
         "was aborted — the aborted task blocked the entire queue entry.";

  // Verify task2 runs to completion.
  auto results = fetchAllResults(taskId2, rowType_, {taskId2});
  ASSERT_EQ(results.results.size(), 0);
  auto execTask2 = prestoTask2->task;
  if (execTask2) {
    ASSERT_EQ(execTask2->state(), TaskState::kFinished);
  }
}

// Runs "select * from t where c0 % 5 = 1" query.
// Creates one task and provides splits one at a time.
TEST_P(TaskManagerTest, tableScanOneSplitAtATime) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .filter("c0 % 5 = 1")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  protocol::TaskId taskId = "scan.0.0.1.0";
  auto taskInfo = createOrUpdateTask(taskId, {}, planFragment);

  long splitSequenceId{0};
  for (auto& filePath : filePaths) {
    auto source = makeSource("0", {filePath}, false, splitSequenceId);

    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(source);
    taskManager_->createOrUpdateTask(
        taskId, updateRequest, {}, true, nullptr, 0);
  }

  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(makeSource("0", {}, true, splitSequenceId));
  taskManager_->createOrUpdateTask(taskId, updateRequest, {}, true, nullptr, 0);

  assertResults(taskId, rowType_, "SELECT * FROM tmp WHERE c0 % 5 = 1");
}

// Runs 2-stage tableScan: (1) multiple table scan tasks; (2) single output task
TEST_P(TaskManagerTest, tableScanMultipleTasks) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .filter("c0 % 5 = 1")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  TaskIdGenerator taskIdGenerator("scan");

  std::vector<std::string> tasks;
  long splitSequenceId{0};
  for (int i = 0; i < filePaths.size(); i++) {
    const auto taskId = taskIdGenerator.makeTaskId(0, i);
    auto source = makeSource("0", {filePaths[i]}, true, splitSequenceId);
    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(source);
    auto taskInfo = createOrUpdateTask(taskId, updateRequest, planFragment);
    tasks.emplace_back(taskInfo->taskStatus.self);
  }

  auto outputTaskInfo = createOutputTask(
      tasks, planFragment.planNode->outputType(), splitSequenceId);
  assertResults(
      outputTaskInfo->taskId, rowType_, "SELECT * FROM tmp WHERE c0 % 5 = 1");
  waitForAllTasksToFinish();
}

TEST_P(TaskManagerTest, countAggregation) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  testCountAggregation("test_count_aggr", filePaths);
}

// Run distributed sort query that has 2 stages. First stage runs multiple
// tasks with partial sort. Second stage runs single task with merge exchange.
TEST_P(TaskManagerTest, distributedSort) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  // Create partial sort tasks.
  auto partialSortPlan = exec::test::PlanBuilder()
                             .tableScan(rowType_)
                             .orderBy({"c0"}, true)
                             .partitionedOutput(
                                 {},
                                 1,
                                 /*outputLayout=*/{},
                                 core::ShuffleOptions{.serdeKind = GetParam()})
                             .planFragment();

  TaskIdGenerator taskIdGenerator("distributed-sort");

  std::vector<std::string> partialSortUris;
  long splitSequenceId{0};
  for (int i = 0; i < filePaths.size(); ++i) {
    protocol::TaskId taskId = taskIdGenerator.makeTaskId(1, i);

    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(
        makeSource("0", {filePaths[i]}, true, splitSequenceId));

    auto taskInfo = createOrUpdateTask(taskId, updateRequest, partialSortPlan);
    partialSortUris.emplace_back(taskInfo->taskStatus.self);
  }

  // Create final sort task.
  auto finalSortPlan =
      exec::test::PlanBuilder()
          .mergeExchange(
              rowType_, {"c0"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .partitionedOutput(
              {},
              1,
              /*outputLayout=*/{},
              core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(
      makeRemoteSource("0", partialSortUris, 0, splitSequenceId));
  const std::string finalTaskId = taskIdGenerator.makeTaskId(0, 0);
  createOrUpdateTask(finalTaskId, updateRequest, finalSortPlan);
  assertResults(finalTaskId, rowType_, "SELECT * FROM tmp ORDER BY c0");
  waitForAllTasksToFinish();

  auto infoRequestState = http::CallbackRequestHandlerState::create();
  auto statusRequestState = http::CallbackRequestHandlerState::create();
  auto resultRequestState = http::CallbackRequestHandlerState::create();

  const auto finalPrestoTaskStats =
      taskManager_
          ->getTaskInfo(
              finalTaskId, false, std::nullopt, std::nullopt, infoRequestState)
          .get()
          ->stats;
  const auto finalPrestoTaskStatus =
      taskManager_
          ->getTaskStatus(
              finalTaskId, std::nullopt, std::nullopt, statusRequestState)
          .wait()
          .get();
  ASSERT_EQ(
      finalPrestoTaskStatus->peakNodeTotalMemoryReservationInBytes,
      finalPrestoTaskStats.peakNodeTotalMemoryInBytes);
  // Since we have more than one tasks in a query, then the task peak memory
  // usage might be lower than the node one.
  ASSERT_LE(
      finalPrestoTaskStats.peakTotalMemoryInBytes,
      finalPrestoTaskStats.peakNodeTotalMemoryInBytes);
  ASSERT_EQ(
      finalPrestoTaskStats.peakTotalMemoryInBytes,
      finalPrestoTaskStats.peakUserMemoryInBytes);
}

TEST_P(TaskManagerTest, outOfQueryUserMemory) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (auto i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  testCountAggregation("cold", filePaths);

  auto [peakUser, peakTotal] = testCountAggregation("initial", filePaths);
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kQueryMaxMemoryPerNode),
      fmt::format("{}B", peakUser - 1));
  testCountAggregation("max-memory", filePaths, {}, true);

  // Verify the query is successful with some limits.
  SystemConfig::instance()->setValue(
      std::string(SystemConfig::kQueryMaxMemoryPerNode), "20GB");
  testCountAggregation("test-count-aggr", filePaths);

  // Wait a little to allow for futures to complete.
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  auto tasks = taskManager_->tasks();

  for (const auto& [taskId, prestoTask] : tasks) {
    const auto& task = prestoTask->task;
    ASSERT_LE(1, task.use_count()) << taskId;
  }
}

// Tests whether the returned futures timeout.
TEST_P(TaskManagerTest, outOfOrderRequests) {
  auto eventBase = folly::EventBaseManager::get()->getEventBase();
  // 5 minute wait to ensure we don't timeout the out-of-order requests.
  auto longWait = protocol::Duration("300s");
  auto shortWait = std::chrono::seconds(1);

  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1000);
  duckDbQueryRunner_.createTable("tmp", vectors);

  auto planFragment = exec::test::PlanBuilder()
                          .values(vectors)
                          .filter("c0 % 5 = 0")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  protocol::TaskId taskId = "scan.0.0.1.0";
  protocol::TaskState currentState{};
  auto maxSize = protocol::DataSize("32MB");

  auto infoRequestState = http::CallbackRequestHandlerState::create();
  auto statusRequestState = http::CallbackRequestHandlerState::create();
  auto resultRequestState = http::CallbackRequestHandlerState::create();

  // Out of order requests.
  auto taskInfo = taskManager_->getTaskInfo(
      taskId, false, currentState, longWait, infoRequestState);
  auto taskStatus = taskManager_->getTaskStatus(
      taskId, currentState, longWait, statusRequestState);
  auto results = taskManager_->getResults(
      taskId, 0, 0, maxSize, longWait, resultRequestState);

  // Create the task.
  createOrUpdateTask(taskId, {}, planFragment);

  EXPECT_NO_THROW(std::move(taskInfo).within(shortWait).getVia(eventBase));
  EXPECT_NO_THROW(std::move(taskStatus).within(shortWait).getVia(eventBase));
  EXPECT_NO_THROW(std::move(results).within(shortWait).getVia(eventBase));

  assertResults(taskId, rowType_, "SELECT * FROM tmp WHERE c0 % 5 = 0");
}

// Tests whether the returned futures timeout.
TEST_P(TaskManagerTest, timeoutOutOfOrderRequests) {
  auto eventBase = folly::EventBaseManager::get()->getEventBase();
  auto shortWait = protocol::Duration("100ms");
  auto longWait = std::chrono::seconds(5);
  auto maxSize = protocol::DataSize("32MB");

  protocol::TaskId taskId = "test.0.0.1.0";
  protocol::TaskState currentState{};

  auto infoRequestState = http::CallbackRequestHandlerState::create();
  auto statusRequestState = http::CallbackRequestHandlerState::create();
  auto resultRequestState = http::CallbackRequestHandlerState::create();

  // Verify that getTaskInfo's future times out, but not within(longWait).
  EXPECT_NO_THROW(
      taskManager_
          ->getTaskInfo(
              taskId, false, currentState, shortWait, infoRequestState)
          .within(longWait)
          .getVia(eventBase));

  // Verify that getStatusInfo's future times out, but not within(longWait).
  EXPECT_NO_THROW(
      taskManager_
          ->getTaskStatus(taskId, currentState, shortWait, statusRequestState)
          .via(eventBase)
          .within(longWait)
          .getVia(eventBase));

  // Verify that getResults' future times out, but not within(longWait).
  EXPECT_NO_THROW(
      taskManager_
          ->getResults(taskId, 0, 0, maxSize, shortWait, resultRequestState)
          .via(eventBase)
          .within(longWait)
          .getVia(eventBase));
}

TEST_P(TaskManagerTest, getBaseSpillDirectory) {
  taskManager_->setBaseSpillDirectory("dummy");
  EXPECT_EQ("dummy", taskManager_->getBaseSpillDirectory());
}

TEST_P(TaskManagerTest, aggregationSpill) {
  // NOTE: we need to write more than one batches to each file (source split) to
  // trigger spill.
  const int numBatchesPerFile = 5;
  const int numFiles = 5;
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, numFiles);
  std::vector<std::vector<RowVectorPtr>> batches(numFiles);
  for (int i = 0; i < numFiles; ++i) {
    batches[i] = makeVectors(numBatchesPerFile, 1'000);
  }
  std::vector<RowVectorPtr> vectors;
  for (int i = 0; i < filePaths.size(); ++i) {
    writeToFile(filePaths[i], batches[i]);
    std::move(
        batches[i].begin(), batches[i].end(), std::back_inserter(vectors));
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  // Keep bumping up queryId per each test iteration to generate a new query id.
  int queryId = 0;
  for (const bool doSpill : {false, true}) {
    SCOPED_TRACE(fmt::format("doSpill: {}", doSpill));
    std::shared_ptr<exec::test::TempDirectoryPath> spillDirectory;
    std::map<std::string, std::string> queryConfigs;

    int32_t spillPct{0};
    if (doSpill) {
      spillDirectory = TaskManagerTest::setupSpillPath();
      taskManager_->setBaseSpillDirectory(spillDirectory->getPath());
      spillPct = 100;
      queryConfigs.emplace(core::QueryConfig::kSpillEnabled, "true");
      queryConfigs.emplace(core::QueryConfig::kAggregationSpillEnabled, "true");
    }

    TestScopedSpillInjection scopedSpillInjection(spillPct);
    testCountAggregation(
        fmt::format("aggregationSpill:{}", queryId++),
        filePaths,
        queryConfigs,
        false,
        doSpill);
  }
}

TEST_P(TaskManagerTest, buildTaskSpillDirectoryPath) {
  EXPECT_EQ(
      std::make_tuple(
          "fs::/base/presto_native/192.168.10.2_19/2022-12-20/20221220-Q/Task1/",
          "fs::/base/presto_native/192.168.10.2_19/2022-12-20/"),
      TaskManager::buildTaskSpillDirectoryPath(
          "fs::/base", "192.168.10.2", "19", "20221220-Q", "Task1", true));
  EXPECT_EQ(
      std::make_tuple(
          "fsx::/root/presto_native/192.16.10.2_sample_node_id/1970-01-01/Q100/Task22/",
          "fsx::/root/presto_native/192.16.10.2_sample_node_id/1970-01-01/"),
      TaskManager::buildTaskSpillDirectoryPath(
          "fsx::/root",
          "192.16.10.2",
          "sample_node_id",
          "Q100",
          "Task22",
          true));

  EXPECT_EQ(
      std::make_tuple(
          "fs::/base/presto_native/2022-12-20/20221220-Q/Task1/",
          "fs::/base/presto_native/2022-12-20/"),
      TaskManager::buildTaskSpillDirectoryPath(
          "fs::/base", "192.168.10.2", "19", "20221220-Q", "Task1", false));
  EXPECT_EQ(
      std::make_tuple(
          "fsx::/root/presto_native/1970-01-01/Q100/Task22/",
          "fsx::/root/presto_native/1970-01-01/"),
      TaskManager::buildTaskSpillDirectoryPath(
          "fsx::/root",
          "192.16.10.2",
          "sample_node_id",
          "Q100",
          "Task22",
          false));
}

TEST_P(TaskManagerTest, getDataOnAbortedTask) {
  // Simulate scenario where Driver encountered a VeloxException and terminated
  // a task, which removes the entry in BufferManager. The main taskmanager
  // tries to process the resultRequest and calls getData() which must return
  // false. The resultRequest must be marked incomplete.
  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .filter("c0 % 5 = 0")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  int token = 123;
  auto scanTaskId = "scan.0.0.1.0";
  bool promiseFulfilled = false;
  auto prestoTask = std::make_shared<PrestoTask>(scanTaskId, "1");
  auto [promise, f] = folly::makePromiseContract<std::unique_ptr<Result>>();
  folly::ThreadedExecutor executor;
  folly::Future<std::unique_ptr<Result>> semiFuture =
      std::move(f).via(&executor);
  // Future is invoked when a value is set on the promise.
  auto future =
      std::move(semiFuture)
          .thenValue([&promiseFulfilled,
                      token](std::unique_ptr<Result> result) {
            ASSERT_EQ(result->complete, false);
            ASSERT_EQ(
                result->data->capacity(), folly::IOBuf::create(0)->capacity());
            ASSERT_EQ(result->sequence, token);
            promiseFulfilled = true;
          });
  auto promiseHolder = std::make_shared<PromiseHolder<std::unique_ptr<Result>>>(
      std::move(promise));
  auto requestState = http::CallbackRequestHandlerState::create();
  auto request = std::make_unique<ResultRequest>(
      folly::to_weak_ptr(promiseHolder),
      folly::to_weak_ptr(requestState),
      scanTaskId,
      0,
      token,
      protocol::DataSize("32MB"));
  prestoTask->resultRequests.insert({0, std::move(request)});
  prestoTask->task = createDummyExecTask(scanTaskId, planFragment);
  taskManager_->getDataForResultRequests(prestoTask->resultRequests);
  std::move(future).get();
  ASSERT_EQ(prestoTask->info.nodeId, "1");
  ASSERT_TRUE(promiseFulfilled);
}

TEST_P(TaskManagerTest, getResultsFromFailedTask) {
  const protocol::TaskId taskId = "error-task.0.0.0.0";
  std::exception e;
  taskManager_->createOrUpdateErrorTask(
      taskId, std::make_exception_ptr(e), true, 0);

  // We expect to get empty results, rather than an exception.
  const folly::stop_watch<std::chrono::milliseconds> watch;
  auto results = taskManager_
                     ->getResults(
                         taskId,
                         0,
                         0,
                         protocol::DataSize("32MB"),
                         protocol::Duration("1s"),
                         http::CallbackRequestHandlerState::create())
                     .get();

  // Ensure response is returned with a delay.
  ASSERT_GE(watch.elapsed(), std::chrono::milliseconds{500});

  ASSERT_FALSE(results->complete);
  ASSERT_EQ(results->data->capacity(), 0);
}

TEST_P(TaskManagerTest, deleteTaskDropTaskOnDeleteDropsTask) {
  const std::vector<RowVectorPtr> batches = makeVectors(1, 16);
  const auto planFragment =
      exec::test::PlanBuilder()
          .values(batches)
          .partitionedOutputArbitrary(
              {"c0", "c1"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  // Default: the aborted task is retained for cleanOldTasks() to reclaim.
  const protocol::TaskId retainedTaskId = "eager-cleanup-task.0.0.0.0";
  createOrUpdateTask(retainedTaskId, {}, planFragment);
  taskManager_->deleteTask(
      retainedTaskId, true, true, /*shouldDropTask=*/false);
  EXPECT_EQ(taskManager_->tasks().count(retainedTaskId), 1);

  // With eager cleanup the task is dropped right away.
  const protocol::TaskId eagerTaskId = "eager-cleanup-task.0.0.1.0";
  createOrUpdateTask(eagerTaskId, {}, planFragment);
  taskManager_->deleteTask(eagerTaskId, true, true, /*shouldDropTask=*/true);
  EXPECT_EQ(taskManager_->tasks().count(eagerTaskId), 0);
}

TEST_P(TaskManagerTest, deleteTaskDropTaskOnDeleteKeepsEarlyCancellation) {
  // A DELETE arriving before its CREATE records an ABORTED marker so that the
  // later CREATE no-ops. That marker holds no Velox Task, so eager cleanup has
  // nothing to reclaim and must not remove it.
  const protocol::TaskId taskId = "eager-cleanup-early.0.0.0.0";
  taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/true);
  ASSERT_EQ(taskManager_->tasks().count(taskId), 1);
  EXPECT_EQ(
      taskManager_->tasks().at(taskId)->info.taskStatus.state,
      protocol::TaskState::ABORTED);
}

TEST_P(TaskManagerTest, deleteTaskDropTaskOnDeleteUrlParam) {
  const std::vector<RowVectorPtr> batches = makeVectors(1, 16);
  const auto planFragment =
      exec::test::PlanBuilder()
          .values(batches)
          .partitionedOutputArbitrary(
              {"c0", "c1"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();

  // Sapphire Velox's DELETE carries 'dropTaskOnDelete'; TaskResource must
  // forward it, otherwise the task is only released by the periodic sweep.
  const protocol::TaskId eagerTaskId = "eager-cleanup-param.0.0.0.0";
  createOrUpdateTask(eagerTaskId, {}, planFragment);
  ASSERT_EQ(
      sendDeleteTask(eagerTaskId, "abort=true&dropTaskOnDelete=true"),
      http::kHttpOk);
  EXPECT_EQ(taskManager_->tasks().count(eagerTaskId), 0);

  // Without it the aborted task is retained for cleanOldTasks() to reclaim.
  const protocol::TaskId retainedTaskId = "eager-cleanup-param.0.0.1.0";
  createOrUpdateTask(retainedTaskId, {}, planFragment);
  ASSERT_EQ(
      sendDeleteTask(retainedTaskId, "abort=true&dropTaskOnDelete=false"),
      http::kHttpOk);
  EXPECT_EQ(taskManager_->tasks().count(retainedTaskId), 1);

  // A client that does not know the parameter keeps the old behaviour.
  const protocol::TaskId legacyTaskId = "eager-cleanup-param.0.0.2.0";
  createOrUpdateTask(legacyTaskId, {}, planFragment);
  ASSERT_EQ(sendDeleteTask(legacyTaskId, "abort=true"), http::kHttpOk);
  EXPECT_EQ(taskManager_->tasks().count(legacyTaskId), 1);
}

// Eager cleanup skips the zombie check cleanOldTasks() applies, so it can drop
// a task whose Drivers have not finished unwinding. Park a Driver inside the
// operator to hold 'DriverCtx::task' across the delete and pin that state.
DEBUG_ONLY_TEST_P(TaskManagerTest, dropTaskOnDeleteWithBlockedDriver) {
  taskManager_->setTaskSyncTerminateEnabled(true);

  // Held by shared_ptr and captured by value: the parked Driver can still be
  // inside the callback when TestBody() returns, so these must not live on the
  // test's stack.
  struct BlockState {
    folly::EventCount enteredWait;
    std::atomic<bool> entered{false};
    folly::EventCount releaseWait;
    std::atomic<bool> released{false};
  };
  auto block = std::make_shared<BlockState>();
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Values::getOutput",
      std::function<void(const velox::exec::Values*)>(
          [block](const velox::exec::Values* /*values*/) {
            block->entered = true;
            block->enteredWait.notifyAll();
            block->releaseWait.await([&]() { return block->released.load(); });
          }));

  const std::vector<RowVectorPtr> batches = makeVectors(1, 1'000);
  const auto planFragment =
      exec::test::PlanBuilder()
          .values(batches)
          .partitionedOutputArbitrary(
              {"c0", "c1"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();
  const protocol::TaskId taskId = "eager-cleanup-blocked.0.0.0.0";
  createOrUpdateTask(taskId, {}, planFragment);

  // 'tasks()' returns the map by value, so this leaves no strong reference of
  // our own to confuse the lifetime assertion below.
  std::weak_ptr<exec::Task> weakTask = taskManager_->tasks().at(taskId)->task;
  block->enteredWait.await([&]() { return block->entered.load(); });

  folly::ThreadedExecutor deleteExecutor;
  folly::EventCount deleteStartedWait;
  std::atomic<bool> deleteStarted{false};
  auto deleteFuture = folly::via(&deleteExecutor, [&]() {
    deleteStarted = true;
    deleteStartedWait.notifyAll();
    return taskManager_->deleteTask(
        taskId, true, true, /*shouldDropTask=*/true);
  });
  deleteStartedWait.await([&]() { return deleteStarted.load(); });
  for (int i = 0; i < 30'000 && taskManager_->tasks().count(taskId) != 0 &&
       !deleteFuture.isReady();
       ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  // The task is no longer findable, but DELETE must not acknowledge cleanup
  // while the parked Driver still owns the Velox Task.
  EXPECT_EQ(taskManager_->tasks().count(taskId), 0);
  EXPECT_FALSE(weakTask.expired());
  EXPECT_FALSE(deleteFuture.isReady());

  // A read arriving after the erase must never be told the task completed;
  // findOrCreateTask() gives it an un-started task and it comes back empty.
  const auto result =
      taskManager_
          ->getResults(
              taskId,
              0,
              0,
              protocol::DataSize("32MB"),
              protocol::Duration("100ms"),
              http::CallbackRequestHandlerState::create())
          .getVia(folly::EventBaseManager::get()->getEventBase());
  EXPECT_FALSE(result->complete);

  block->released = true;
  block->releaseWait.notifyAll();
  EXPECT_NE(std::move(deleteFuture).get(), nullptr);
}

DEBUG_ONLY_TEST_P(TaskManagerTest, syncTerminateTimesOutForBlockedDriver) {
  taskManager_->setTaskSyncTerminateEnabled(true);
  taskManager_->setTaskSyncTerminateTimeoutMs(10);

  struct BlockState {
    folly::EventCount enteredWait;
    std::atomic<bool> entered{false};
    folly::EventCount releaseWait;
    std::atomic<bool> released{false};
  };
  auto block = std::make_shared<BlockState>();
  SCOPED_TESTVALUE_SET(
      "facebook::velox::exec::Values::getOutput",
      std::function<void(const velox::exec::Values*)>(
          [block](const velox::exec::Values* /*values*/) {
            block->entered = true;
            block->enteredWait.notifyAll();
            block->releaseWait.await([&]() { return block->released.load(); });
          }));

  const auto planFragment =
      exec::test::PlanBuilder()
          .values(makeVectors(1, 1'000))
          .partitionedOutputArbitrary(
              {"c0", "c1"}, core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();
  const protocol::TaskId taskId = "eager-cleanup-timeout.0.0.0.0";
  createOrUpdateTask(taskId, {}, planFragment);
  block->enteredWait.await([&]() { return block->entered.load(); });

  folly::ThreadedExecutor deleteExecutor;
  auto deleteFuture = folly::via(&deleteExecutor, [&]() {
    return taskManager_->deleteTask(
        taskId, true, true, /*shouldDropTask=*/false);
  });
  deleteFuture.wait(std::chrono::seconds(30));
  const bool deleteTimedOut = deleteFuture.isReady();

  block->released = true;
  block->releaseWait.notifyAll();

  EXPECT_TRUE(deleteTimedOut);
  if (deleteTimedOut) {
    VELOX_ASSERT_THROW(
        std::move(deleteFuture).get(),
        "Task could not be terminated within 10 ms");
  } else {
    EXPECT_NE(std::move(deleteFuture).get(), nullptr);
  }
  EXPECT_EQ(taskManager_->tasks().count(taskId), 1);
}

TEST_P(TaskManagerTest, getResultsFromAbortedTask) {
  const protocol::TaskId taskId = "aborted-task.0.0.0.0";
  // deleting a non existing task creates an aborted task
  taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/false);

  // We expect to get empty results, rather than an exception.
  const folly::stop_watch<std::chrono::milliseconds> watch;
  auto results = taskManager_
                     ->getResults(
                         taskId,
                         0,
                         0,
                         protocol::DataSize("32MB"),
                         protocol::Duration("1s"),
                         http::CallbackRequestHandlerState::create())
                     .get();

  // Ensure response is returned with a delay.
  ASSERT_GE(watch.elapsed(), std::chrono::milliseconds{500});

  ASSERT_FALSE(results->complete);
  ASSERT_EQ(results->data->capacity(), 0);
}

TEST_P(TaskManagerTest, testCumulativeMemory) {
  const std::vector<RowVectorPtr> batches = makeVectors(4, 128);
  const auto planFragment =
      exec::test::PlanBuilder()
          .values(batches)
          .partitionedOutput(
              {},
              1,
              /*outputLayout=*/{},
              core::ShuffleOptions{.serdeKind = GetParam()})
          .planFragment();
  auto queryCtx = core::QueryCtx::create(driverExecutor_.get());
  const protocol::TaskId taskId = "scan.0.0.1.0";
  auto veloxTask = Task::create(
      taskId,
      std::move(planFragment),
      0,
      std::move(queryCtx),
      Task::ExecutionMode::kParallel);

  const folly::stop_watch<std::chrono::microseconds> sinceStartWatch;
  auto prestoTask = std::make_unique<PrestoTask>(taskId, "fakeId");
  prestoTask->task = veloxTask;
  veloxTask->start(1);
  prestoTask->taskStarted = true;

  auto outputBufferManager = DefaultOutputBufferManager::getInstanceRef();
  ASSERT_TRUE(outputBufferManager != nullptr);
  // Wait until the task has produced all the output buffers so its memory usage
  // stay constant to ease test.
  for (;;) {
    auto outputBufferStats = outputBufferManager->stats(taskId).value();
    if (outputBufferStats.noMoreData) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  const auto memoryUsage = veloxTask->queryCtx()->pool()->usedBytes();
  ASSERT_GT(memoryUsage, 0);

#ifndef NDEBUG
  // A system clock step must not change the cumulative memory. ScopedTestTime
  // moves only the system clock (EpochTime) while the steady clock keeps
  // running.
  common::testutil::ScopedTestTime scopedTestTime;
  scopedTestTime.setCurrentTestTimeMs(
      velox::EpochTime::now<std::chrono::milliseconds>() + 3'600'000);
#endif
  const folly::stop_watch<std::chrono::microseconds> sinceLastUpdateWatch;
  protocol::TaskInfo prestoTaskInfo = prestoTask->updateInfo(true);
  ASSERT_EQ(prestoTaskInfo.stats.userMemoryReservationInBytes, memoryUsage);
  ASSERT_EQ(prestoTaskInfo.stats.systemMemoryReservationInBytes, 0);
  const auto lastCumulativeTotalMemory =
      prestoTaskInfo.stats.cumulativeTotalMemory;
  ASSERT_GT(lastCumulativeTotalMemory, 0);

  // The initial reported cumulative memory must be less than the expected value
  // below.
  ASSERT_LE(
      lastCumulativeTotalMemory,
      memoryUsage * (sinceStartWatch.elapsed().count() / 1'000.0));
  // Presto native doesn't differentiate user and system memory.
  ASSERT_EQ(
      lastCumulativeTotalMemory, prestoTaskInfo.stats.cumulativeUserMemory);

  // Wait for 1 second to check the updated cumulative memory usage is within
  // bound.
  std::this_thread::sleep_for(std::chrono::milliseconds(1'000));

  prestoTaskInfo = prestoTask->updateInfo(true);
  const double sinceLastUpdateMs =
      sinceLastUpdateWatch.elapsed().count() / 1'000.0;
  // There won't be any task memory usage change as we don't consume any output
  // buffers.
  ASSERT_EQ(memoryUsage, prestoTaskInfo.stats.userMemoryReservationInBytes);
  ASSERT_EQ(prestoTaskInfo.stats.systemMemoryReservationInBytes, 0);
  ASSERT_LE(
      prestoTaskInfo.stats.cumulativeTotalMemory,
      lastCumulativeTotalMemory + memoryUsage * sinceLastUpdateMs);
  ASSERT_LT(
      lastCumulativeTotalMemory, prestoTaskInfo.stats.cumulativeTotalMemory);
  ASSERT_EQ(
      prestoTaskInfo.stats.cumulativeTotalMemory,
      prestoTaskInfo.stats.cumulativeUserMemory);

  veloxTask->requestAbort();
  const auto taskStatus = prestoTask->updateStatus();
  const auto taskStats = prestoTask->updateInfo(true).stats;
  ASSERT_EQ(
      taskStatus.peakNodeTotalMemoryReservationInBytes,
      taskStats.peakNodeTotalMemoryInBytes);
  // Since we have only one task in a query, then the task peak memory usage
  // will be the same as the node one.
  ASSERT_EQ(
      taskStats.peakTotalMemoryInBytes, taskStats.peakNodeTotalMemoryInBytes);
  ASSERT_EQ(taskStats.peakTotalMemoryInBytes, taskStats.peakUserMemoryInBytes);
  prestoTask.reset();
  veloxTask.reset();
  velox::exec::test::TaskMonitor::waitForAllTasksDeleted(3'000'000);
}

TEST_P(TaskManagerTest, checkBatchSplits) {
  const auto taskId = "test.1.2.3.4";

  core::PlanNodeId probeId;
  core::PlanNodeId buildId;
  auto planNodeIdGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  auto planFragment = exec::test::PlanBuilder(planNodeIdGenerator)
                          .tableScan(rowType_)
                          .capturePlanNodeId(probeId)
                          .hashJoin(
                              {"c0"},
                              {"u_c0"},
                              exec::test::PlanBuilder(planNodeIdGenerator)
                                  .tableScan(rowType_)
                                  .capturePlanNodeId(buildId)
                                  .project({"c0 as u_c0", "c1 as u_c1"})
                                  .planNode(),
                              "",
                              {"u_c0", "u_c1"})
                          .singleAggregation({}, {"count(1)"})
                          .partitionedOutput(
                              {},
                              1,
                              /*outputLayout=*/{},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  // No splits.
  auto queryCtx =
      taskManager_->getQueryContextManager()->findOrCreateQueryCtx(taskId, {});
  VELOX_ASSERT_THROW(
      taskManager_->createOrUpdateBatchTask(
          taskId, {}, planFragment, true, queryCtx, 0),
      "Expected all splits and no-more-splits message for all plan nodes");

  // Splits for scan node on the probe side.
  protocol::BatchTaskUpdateRequest batchRequest;
  batchRequest.taskUpdateRequest.sources.push_back(
      makeSource(probeId, {}, true));
  VELOX_ASSERT_THROW(
      taskManager_->createOrUpdateBatchTask(
          taskId, batchRequest, planFragment, true, queryCtx, 0),
      "Expected all splits and no-more-splits message for all plan nodes: " +
          buildId);

  // Splits for scan nodes on both probe and build sides, but missing
  // no-more-splits message for build side.
  batchRequest.taskUpdateRequest.sources.push_back(
      makeSource(buildId, {}, false));
  VELOX_ASSERT_THROW(
      taskManager_->createOrUpdateBatchTask(
          taskId, batchRequest, planFragment, true, queryCtx, 0),
      "Expected no-more-splits message for plan node " + buildId);

  // All splits.
  batchRequest.taskUpdateRequest.sources.back().noMoreSplits = true;
  ASSERT_NO_THROW(taskManager_->createOrUpdateBatchTask(
      taskId, batchRequest, planFragment, true, queryCtx, 0));
  auto resultOrFailure = fetchAllResults(taskId, ROW({BIGINT()}), {});
  ASSERT_EQ(resultOrFailure.status, nullptr);
}

TEST_P(TaskManagerTest, buildSpillDirectoryFailure) {
  // Cleanup old tasks between test iterations.
  taskManager_->setOldTaskCleanUpMs(0);
  for (bool buildSpillDirectoryFailure : {false}) {
    SCOPED_TRACE(
        fmt::format(
            "buildSpillDirectoryFailure: {}", buildSpillDirectoryFailure));
    auto spillDir = setupSpillPath();

    std::vector<RowVectorPtr> batches = makeVectors(1, 1'000);

    if (buildSpillDirectoryFailure) {
      // Set bad formatted spill path.
      taskManager_->setBaseSpillDirectory(
          fmt::format("/etc/{}", spillDir->getPath()));
    } else {
      taskManager_->setBaseSpillDirectory(spillDir->getPath());
    }

    std::map<std::string, std::string> queryConfigs;
    setAggregationSpillConfig(queryConfigs);

    auto planFragment = exec::test::PlanBuilder()
                            .values(batches)
                            .singleAggregation({"c0"}, {"count(c1)"}, {})
                            .planFragment();
    const protocol::TaskId taskId = "test.0.0.0.0";
    protocol::TaskUpdateRequest updateRequest;
    updateRequest.session.systemProperties = queryConfigs;
    // Create task will fail if the spilling directory setup fails.
    if (buildSpillDirectoryFailure) {
      VELOX_ASSERT_THROW(
          createOrUpdateTask(taskId, updateRequest, planFragment), "Mkdir");
    } else {
      createOrUpdateTask(taskId, updateRequest, planFragment);
      auto taskMap = taskManager_->tasks();
      ASSERT_EQ(taskMap.size(), 1);
      auto* veloxTask = taskMap.begin()->second->task.get();
      ASSERT_TRUE(veloxTask != nullptr);
      ASSERT_FALSE(veloxTask->spillDirectory().empty());
    }

    taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/false);
    if (!buildSpillDirectoryFailure) {
      auto taskMap = taskManager_->tasks();
      ASSERT_EQ(taskMap.size(), 1);
      auto* veloxTask = taskMap.begin()->second->task.get();
      ASSERT_TRUE(veloxTask != nullptr);
      while (veloxTask->numFinishedDrivers() != veloxTask->numTotalDrivers()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    }
    waitForAllOldTasksToBeCleaned(taskManager_.get(), 3'000'000);
    velox::exec::test::TaskMonitor::waitForAllTasksDeleted(3'000'000);
    ASSERT_TRUE(taskManager_->tasks().empty());
  }
}

TEST_P(TaskManagerTest, summarize) {
  const auto tableDir = exec::test::TempDirectoryPath::create();
  auto filePaths = makeFilePaths(tableDir, 5);
  auto vectors = makeVectors(filePaths.size(), 1'000);
  for (int i = 0; i < filePaths.size(); i++) {
    writeToFile(filePaths[i], vectors[i]);
  }
  duckDbQueryRunner_.createTable("tmp", vectors);

  auto planFragment = exec::test::PlanBuilder()
                          .tableScan(rowType_)
                          .filter("c0 % 5 = 1")
                          .partitionedOutput(
                              {},
                              1,
                              {"c0", "c1"},
                              core::ShuffleOptions{.serdeKind = GetParam()})
                          .planFragment();

  protocol::TaskId taskId = "scan.0.0.1.0";
  auto taskInfo = createOrUpdateTask(taskId, {}, planFragment, false);
  // pipeline stats available when summarize set to false
  ASSERT_GT(taskInfo->stats.pipelines.size(), 0);

  long splitSequenceId{0};
  bool summarize = false;
  for (auto& filePath : filePaths) {
    auto source = makeSource("0", {filePath}, false, splitSequenceId);
    summarize = !summarize;
    protocol::TaskUpdateRequest updateRequest;
    updateRequest.sources.push_back(source);
    taskInfo = taskManager_->createOrUpdateTask(
        taskId, updateRequest, {}, summarize, nullptr, 0);
    if (summarize) {
      // no pipeline stats when summarize set to true
      ASSERT_EQ(taskInfo->stats.pipelines.size(), 0);
    } else {
      // pipeline stats available when summarize set to false
      ASSERT_GT(taskInfo->stats.pipelines.size(), 0);
    }
  }

  auto callback = std::make_shared<http::CallbackRequestHandlerState>();
  taskInfo =
      taskManager_
          ->getTaskInfo(taskId, false, std::nullopt, std::nullopt, callback)
          .get();
  // pipeline stats available when summarize set to false
  ASSERT_GT(taskInfo->stats.pipelines.size(), 0);

  taskInfo =
      taskManager_
          ->getTaskInfo(taskId, true, std::nullopt, std::nullopt, callback)
          .get();
  // no pipeline stats when summarize set to true
  ASSERT_EQ(taskInfo->stats.pipelines.size(), 0);

  protocol::TaskUpdateRequest updateRequest;
  updateRequest.sources.push_back(makeSource("0", {}, true, splitSequenceId));
  taskInfo = taskManager_->createOrUpdateTask(
      taskId, updateRequest, {}, true, nullptr, 0);
  // no pipeline stats when summarize set to true
  ASSERT_EQ(taskInfo->stats.pipelines.size(), 0);

  assertResults(taskId, rowType_, "SELECT * FROM tmp WHERE c0 % 5 = 1");

  taskInfo =
      taskManager_
          ->getTaskInfo(taskId, true, std::nullopt, std::nullopt, callback)
          .get();
  // pipeline stats available when summarize set to false and task is finished
  ASSERT_GT(taskInfo->stats.pipelines.size(), 0);

  taskInfo =
      taskManager_->deleteTask(taskId, true, true, /*shouldDropTask=*/false);
  // pipeline stats available when summarize set to false and task is finished
  ASSERT_GT(taskInfo->stats.pipelines.size(), 0);
}

// Minimal no-op shuffle writer for testing buffer creation without
// requiring a real shuffle backend.
namespace {
class NoOpShuffleWriter : public operators::ShuffleWriter {
 public:
  void collect(int32_t, std::string_view, std::string_view) override {}
  void noMoreData(bool) override {}
  folly::F14FastMap<std::string, int64_t> stats() const override {
    return {};
  }
};

class NoOpShuffleFactory : public operators::ShuffleInterfaceFactory {
 public:
  static constexpr std::string_view kName{"noop_shuffle"};

  std::shared_ptr<operators::ShuffleReader>
  createReader(const std::string&, int32_t, memory::MemoryPool*) override {
    return nullptr;
  }

  std::shared_ptr<operators::ShuffleWriter> createWriter(
      const std::string&,
      memory::MemoryPool*) override {
    return std::make_shared<NoOpShuffleWriter>();
  }
};
} // namespace

TEST_P(TaskManagerTest, duplicateCreateTaskWithMaterializedOutput) {
  taskManager_->setOldTaskCleanUpMs(0);
  const int32_t numPartitions = 2;
  operators::ShuffleInterfaceFactory::registerFactory(
      std::string(NoOpShuffleFactory::kName),
      std::make_unique<NoOpShuffleFactory>());
  exec::Operator::registerOperator(
      std::make_unique<operators::MaterializedOutputTranslator>());

  auto data = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4})});
  auto dataType = asRowType(data->type());

  auto valuesNode = exec::test::PlanBuilder().values({data}, true).planNode();
  auto planNode = std::make_shared<operators::MaterializedOutputNode>(
      "matOut",
      std::vector<core::TypedExprPtr>{},
      numPartitions,
      dataType,
      std::make_shared<exec::HashPartitionFunctionSpec>(
          dataType, std::vector<column_index_t>{0}),
      false,
      operators::ShuffleWriterMetadata{
          "{}", std::string(NoOpShuffleFactory::kName)},
      valuesNode);
  core::PlanFragment planFragment{planNode};

  protocol::TaskId taskId = "dup_test.0.0.1.0";
  protocol::TaskUpdateRequest updateRequest;

  // First call creates the task and registers the buffer.
  auto taskInfo1 = createOrUpdateTask(taskId, updateRequest, planFragment);
  ASSERT_NE(taskInfo1, nullptr);
  EXPECT_NE(operators::MaterializedOutputBuffer::getBuffer(taskId), nullptr);

  // Second call with the same taskId is a no-op — no crash.
  auto taskInfo2 = createOrUpdateTask(taskId, updateRequest, planFragment);
  ASSERT_NE(taskInfo2, nullptr);

  // Clean up: remove buffer, delete task, wait for cleanup.
  operators::MaterializedOutputBuffer::removeBuffer(taskId);
  taskManager_->deleteTask(taskId, false, false, /*shouldDropTask=*/false);
  waitForAllOldTasksToBeCleaned(taskManager_.get(), 10'000'000);
}

// Output stage of 'SELECT regionkey, sum(1) FROM nation GROUP BY 1': an
// OutputNode '8' over RemoteSourceNode '153', which is fed by remote splits.
constexpr std::string_view kOutputStageFragment = R"({
  "id": "0", "tableScanSchedulingOrder": [], "outputTableWriterFragment": false,
  "root": {"@type": ".OutputNode", "id": "8",
    "columnNames": ["regionkey", "_col1"],
    "outputVariables": [{"@type": "variable", "name": "regionkey",
      "type": "bigint"}, {"@type": "variable", "name": "sum",
      "type": "bigint"}],
    "source": {"@type": "com.facebook.presto.sql.planner.plan.RemoteSourceNode",
      "id": "153", "sourceFragmentIds": ["1"], "ensureSourceOrdering": false,
      "exchangeType": "GATHER", "encoding": "COLUMNAR",
      "outputVariables": [{"@type": "variable", "name": "regionkey",
        "type": "bigint"}, {"@type": "variable", "name": "sum",
        "type": "bigint"}]}},
  "variables": [{"@type": "variable", "name": "regionkey", "type": "bigint"},
    {"@type": "variable", "name": "sum", "type": "bigint"}],
  "partitioning": {"connectorHandle": {"@type": "$remote",
    "partitioning": "SINGLE", "function": "SINGLE"}},
  "partitioningScheme": {"partitioning": {"arguments": [],
      "handle": {"connectorHandle": {"@type": "$remote",
        "partitioning": "SINGLE", "function": "SINGLE"}}},
    "outputLayout": [{"@type": "variable", "name": "regionkey",
      "type": "bigint"}, {"@type": "variable", "name": "sum",
      "type": "bigint"}],
    "replicateNullsAndAny": false, "scaleWriters": false,
    "encoding": "COLUMNAR", "bucketToPartition": [0]},
  "stageExecutionDescriptor": {"stageExecutionStrategy": "UNGROUPED_EXECUTION",
    "groupedExecutionScanNodes": [], "totalLifespans": 1,
    "groupedExecutionPartitionValues": [], "partitionColumnMappings": {}}
})";

class PlanDumpTest : public TaskManagerTest {
 protected:
  void SetUp() override {
    TaskManagerTest::SetUp();
    Type::registerSerDe();
    core::PlanNode::registerSerDe();
    core::ITypedExpr::registerSerDe();
    // Does not exist yet, so that creating it is covered too.
    dumpDir_ = tempDir_->getPath() + "/plans";
    setPlanDumpDir(dumpDir_);
  }

  void TearDown() override {
    setPlanDumpDir("");
    TaskManagerTest::TearDown();
  }

  static void setPlanDumpDir(const std::string& dir) {
    SystemConfig::instance()->setValue(
        std::string(SystemConfig::kPlanDumpDir), dir);
  }

  // Sends a task update over HTTP, as the coordinator does, carrying the plan
  // fragment if 'withFragment' is true and a remote split for each of
  // 'sequenceIds'. Checks that the worker still created the task.
  void sendUpdate(
      const protocol::TaskId& taskId,
      bool withFragment,
      const std::vector<int64_t>& sequenceIds) {
    protocol::TaskUpdateRequest updateRequest;
    if (withFragment) {
      updateRequest.fragment = std::make_shared<std::string>(
          velox::encoding::Base64::encode(kOutputStageFragment));
    }
    auto& source = updateRequest.sources.emplace_back();
    source.planNodeId = "153";
    for (const auto sequenceId : sequenceIds) {
      auto remoteSplit = std::make_shared<protocol::RemoteSplit>();
      remoteSplit->location.location = fmt::format(
          "http://{}/v1/task/upstream.0.0.0.0/results/0",
          serverAddress_.describe());
      auto& split = source.splits.emplace_back();
      split.sequenceId = sequenceId;
      split.planNodeId = "153";
      split.split.connectorId = "$remote";
      split.split.transactionHandle =
          std::make_shared<protocol::RemoteTransactionHandle>();
      split.split.connectorSplit = std::move(remoteSplit);
    }
    ASSERT_EQ(sendTaskUpdate(taskId, updateRequest), http::kHttpOk);
    // A plan that failed to convert would leave only an error task behind.
    ASSERT_NE(taskManager_->tasks().at(taskId)->task, nullptr);
  }

  std::string dumpPath(const protocol::TaskId& taskId, std::string_view suffix)
      const {
    return fmt::format("{}/{}{}", dumpDir_, taskId, suffix);
  }

  std::string readDump(const protocol::TaskId& taskId, std::string_view suffix)
      const {
    std::string content;
    EXPECT_TRUE(folly::readFile(dumpPath(taskId, suffix).c_str(), content));
    return content;
  }

  // Returns the sequenceIds of the dumped splits, which must deserialize back
  // to protocol splits.
  std::vector<int64_t> dumpedSequenceIds(const protocol::TaskId& taskId) const {
    const auto splits = json::parse(readDump(taskId, ".splits.json"))
                            .at("153")
                            .get<std::vector<protocol::ScheduledSplit>>();
    std::vector<int64_t> sequenceIds;
    for (const auto& split : splits) {
      sequenceIds.push_back(split.sequenceId);
    }
    return sequenceIds;
  }

  const std::shared_ptr<exec::test::TempDirectoryPath> tempDir_ =
      exec::test::TempDirectoryPath::create();
  std::string dumpDir_;
};

// Follows one task through the updates the coordinator sends: the plan comes
// with the first one, and splits arrive over several, with the ones not yet
// acknowledged sent again.
TEST_P(PlanDumpTest, planAndSplits) {
  // Real task IDs are kept verbatim in file names.
  const protocol::TaskId taskId = "20260101_000000_00000_plans.0.0.0.0";
  ASSERT_NO_FATAL_FAILURE(sendUpdate(taskId, /*withFragment=*/true, {}));
  ASSERT_FALSE(fs::exists(dumpPath(taskId, ".splits.json")));

  // The dumped plan deserializes back into the Velox plan the worker built.
  const auto plan = ISerializable::deserialize<core::PlanNode>(
      folly::parseJson(readDump(taskId, ".json")), pool());
  ASSERT_NE(
      dynamic_cast<const core::PartitionedOutputNode*>(plan.get()), nullptr);
  ASSERT_EQ(plan->id(), "8");
  const auto& exchange = plan->sources().at(0);
  ASSERT_NE(dynamic_cast<const core::ExchangeNode*>(exchange.get()), nullptr);
  ASSERT_EQ(exchange->id(), "153");
  ASSERT_EQ(
      exchange->outputType()->toString(),
      ROW({"regionkey", "sum"}, BIGINT())->toString());

  ASSERT_NO_FATAL_FAILURE(sendUpdate(taskId, /*withFragment=*/false, {0, 1}));
  ASSERT_EQ(dumpedSequenceIds(taskId), (std::vector<int64_t>{0, 1}));
  ASSERT_NO_FATAL_FAILURE(sendUpdate(taskId, /*withFragment=*/false, {1, 2}));
  ASSERT_EQ(dumpedSequenceIds(taskId), (std::vector<int64_t>{0, 1, 2}));
  ASSERT_NO_FATAL_FAILURE(sendUpdate(taskId, /*withFragment=*/false, {}));
  ASSERT_EQ(dumpedSequenceIds(taskId), (std::vector<int64_t>{0, 1, 2}));

  // An unreadable splits file is replaced rather than failing the update.
  ASSERT_TRUE(
      folly::writeFile(
          std::string("{not json"), dumpPath(taskId, ".splits.json").c_str()));
  ASSERT_NO_FATAL_FAILURE(sendUpdate(taskId, /*withFragment=*/false, {3}));
  ASSERT_EQ(dumpedSequenceIds(taskId), (std::vector<int64_t>{3}));

  ASSERT_EQ(
      sendDeleteTask(taskId, "abort=true&dropTaskOnDelete=true"),
      http::kHttpOk);
}

// Nothing is written while the property is empty.
TEST_P(PlanDumpTest, disabled) {
  setPlanDumpDir("");
  const protocol::TaskId taskId = "20260101_000000_00000_plans.0.0.1.0";
  ASSERT_NO_FATAL_FAILURE(sendUpdate(taskId, /*withFragment=*/true, {0}));
  ASSERT_FALSE(fs::exists(dumpDir_));

  ASSERT_EQ(
      sendDeleteTask(taskId, "abort=true&dropTaskOnDelete=true"),
      http::kHttpOk);
}

VELOX_INSTANTIATE_TEST_SUITE_P(
    TaskManagerTest,
    TaskManagerTest,
    testing::ValuesIn(TaskManagerTest::getTestParams()));

// Dumping does not depend on the shuffle serde, so one variant is enough.
VELOX_INSTANTIATE_TEST_SUITE_P(
    PlanDumpTest,
    PlanDumpTest,
    testing::Values("Presto"));
} // namespace
} // namespace facebook::presto
