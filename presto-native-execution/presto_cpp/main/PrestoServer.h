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

#include <atomic>
#include <chrono>
#include <optional>

#include <folly/SocketAddress.h>
#include <folly/Synchronized.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/io/async/SSLContext.h>
#include <proxygen/httpserver/RequestHandlerFactory.h>
#include <velox/exec/Task.h>
#include <velox/expression/Expr.h>
#include "presto_cpp/main/CPUMon.h"
#include "presto_cpp/main/CoordinatorDiscoverer.h"
#include "presto_cpp/main/PeriodicHeartbeatManager.h"
#include "presto_cpp/main/PrestoExchangeSource.h"
#include "presto_cpp/main/PrestoServerOperations.h"
#include "presto_cpp/main/types/VeloxPlanValidator.h"
#include "velox/common/caching/AsyncDataCache.h"
#include "velox/common/memory/MemoryAllocator.h"
#if __has_include("filesystem")
#include <filesystem>
namespace fs = std::filesystem;
#else
#include <experimental/filesystem>
namespace fs = std::experimental::filesystem;
#endif

namespace facebook::velox::connector {
class Connector;
}

namespace facebook::velox {
class Config;
}

namespace facebook::presto::http {
class HttpServer;
}

namespace proxygen {
class ResponseHandler;
} // namespace proxygen

namespace facebook::presto::protocol {
struct MemoryInfo;
}

namespace facebook::presto {

/// Three states server can be in.
enum class NodeState : int8_t { kActive, kInActive, kShuttingDown };

std::string nodeState2String(NodeState nodeState);

class Announcer;
class SignalHandler;
class TaskManager;
class TaskResource;
class PeriodicMemoryChecker;
class PeriodicTaskManager;
class SystemConfig;

class PrestoServer {
 public:
  explicit PrestoServer(const std::string& configDirectoryPath);
  virtual ~PrestoServer();

  void run();

  /// Called from signal handler on signals that should stop the server.
  void stop();

  NodeState nodeState() const {
    return nodeState_;
  }

  /// Returns true if the worker needs and has a coordinator discovery and the
  /// announcer.
  bool hasCoordinatorDiscoverer() const {
    return coordinatorDiscoverer_ != nullptr;
  }

  /// Returns the number of threads in the Driver executor.
  size_t numDriverThreads() const;

  /// Returns true if the server got terminate signal and in the 'shutting down'
  /// mode. False otherwise.
  bool isShuttingDown() const {
    return *shuttingDown_.rlock();
  }

  /// Set worker into the SHUTTING_DOWN state even if we aren't shutting down.
  /// This will prevent coordinator from sending new tasks to this worker.
  /// Called by the watchdog in PeriodicTaskManager when it finds stuck
  /// operators or the worker has been overloaded for too long.
  void detachWorker();

  /// Set worker back into the ACTIVE state if detachWorker() put it into the
  /// SHUTTING_DOWN state and we aren't shutting down. Called by the watchdog
  /// every 60 seconds when it finds no reason to detach the worker.
  void maybeAttachWorker();

  /// Returns true if the current SHUTTING_DOWN state was set by detachWorker().
  bool isWorkerDetached() const {
    return *workerDetached_.rlock();
  }

  /// Returns true if the node is in a state other than ACTIVE that was set
  /// through setNodeState() and is not shutting down.
  bool isDetachedByOperator() const;

  /// Changes this node's state, e.g. through the setState server operation.
  /// The watchdog does not revert a state set here: it lasts until the next
  /// setNodeState() call or a process restart.
  void setNodeState(NodeState nodeState);

  /// Enable/disable announcer (process notifying coordinator about this
  /// worker).
  void enableAnnouncer(bool enable);

 protected:
  virtual void createPeriodicMemoryChecker();

  /// Hook for derived PrestoServer implementations to add/stop additional
  /// periodic tasks.
  virtual void addAdditionalPeriodicTasks() {};

  virtual void stopAdditionalPeriodicTasks() {};

  virtual void initializeCoordinatorDiscoverer();

  virtual void initializeThreadPools();

  virtual std::shared_ptr<velox::exec::TaskListener> getTaskListener();

  virtual std::shared_ptr<velox::exec::ExprSetListener> getExprSetListener();

  virtual std::shared_ptr<facebook::velox::exec::SplitListenerFactory>
  getSplitListenerFactory();

  virtual std::vector<std::string> registerVeloxConnectors(
      const fs::path& configDirectoryPath);

  /// Invoked to register the required dwio data sinks which are used by
  /// connectors.
  virtual void registerFileSinks();

  virtual void registerFileReadersAndWriters();

  virtual void unregisterFileReadersAndWriters();

  /// Invoked by presto shutdown procedure to unregister connectors.
  virtual void unregisterConnectors();

  virtual void registerShuffleInterfaceFactories();

  virtual void registerCustomOperators();

  virtual void registerFunctions();

  virtual void registerRemoteFunctions();

  virtual void registerVectorSerdes();

  virtual void registerFileSystems();

  virtual void unregisterFileSystems();

  virtual void registerMemoryArbitrators();

  virtual void registerTraceNodeFactories();

  /// Invoked after creating global (singleton) config objects (SystemConfig and
  /// NodeConfig) and before loading their properties from the file.
  /// In the implementation any extra config properties can be registered.
  virtual void registerExtraConfigProperties() {}

  /// Invoked to get the ip address of the process. In certain deployment
  /// setup, each process has different ip address. Deployment environment
  /// may provide their own library to get process specific ip address.
  /// In such cases, getLocalIp can be overridden to pass process specific
  /// ip address.
  virtual std::string getLocalIp() const;

  /// Invoked to get the spill directory.
  virtual std::string getBaseSpillDirectory() const;

  /// Invoked to enable stats reporting and register counters.
  virtual void enableWorkerStatsReporting();

  /// Invoked to initialize Presto to Velox plan validator.
  virtual void initVeloxPlanValidator();

  VeloxPlanValidator* getVeloxPlanValidator();

  void registerDynamicFunctions();

  /// Invoked to get the list of filters passed to the http server.
  virtual std::vector<std::unique_ptr<proxygen::RequestHandlerFactory>>
  getHttpServerFilters() const;

  void initializeVeloxMemory();

  void registerStatsCounters();

  void updateAnnouncerDetails();

  // Sets the node state and records whether detachWorker() set it.
  // 'lockedWorkerDetached' is the value of the write-locked 'workerDetached_'.
  void setNodeStateLocked(
      NodeState nodeState,
      bool detachedByWorker,
      bool& lockedWorkerDetached);

  void addServerPeriodicTasks();

  /// Loads config files, validates HTTPS/JWT settings, and populates member
  /// variables from config. Called at the start of run().
  void initializeConfigs();

  /// Creates the HTTP server with appropriate socket bindings and
  /// optional HTTPS configuration.
  void initializeHttpServer();

  /// Registers all HTTP API endpoints on the HTTP server.
  void registerHttpEndpoints();

  /// Registers exchange source factories for Presto exchange, shuffle, and
  /// broadcast exchange.
  void registerExchangeSources();

  /// Creates memory pools, task manager, task resource, and related
  /// components.
  void initializeTaskResources();

  /// Registers task, split, and expression set listeners based on config.
  void registerListeners();

  /// Starts the HTTP server (blocking), announcer, and heartbeat manager.
  /// Returns when the server is stopped.
  void startServer(const std::vector<std::string>& catalogNames);

  /// Shuts down all server components in the correct order after the HTTP
  /// server stops.
  void shutdownServer();

  /// Logs thread pool sizes for all executors.
  void logExecutorInfo();

  /// Stops announcer and heartbeat manager.
  void stopAnnouncer();

  /// Joins all thread pool executors in the correct shutdown order.
  void joinExecutors();

  void reportMemoryInfo(proxygen::ResponseHandler* downstream);

  void reportServerInfo(proxygen::ResponseHandler* downstream);

  void reportNodeStatus(proxygen::ResponseHandler* downstream);

  void reportNodeStats(proxygen::ResponseHandler* downstream);

  void handleGracefulShutdown(
      const std::vector<std::unique_ptr<folly::IOBuf>>& body,
      proxygen::ResponseHandler* downstream);

  protocol::NodeStatus fetchNodeStatus();

  void populateMemAndCPUInfo();

  // Periodically yield tasks if there are tasks queued.
  void yieldTasks();

  void registerSystemConnector();

  void registerSidecarEndpoints();

  std::unique_ptr<velox::cache::SsdCache> setupSsdCache();

  void checkOverload();

  virtual void createTaskManager();

  const std::string configDirectoryPath_;

  std::shared_ptr<CoordinatorDiscoverer> coordinatorDiscoverer_;

  // Executor for background writing into SSD cache.
  std::unique_ptr<folly::CPUThreadPoolExecutor> cacheExecutor_;

  // Executor for async execution for connectors.
  std::unique_ptr<folly::CPUThreadPoolExecutor> connectorCpuExecutor_;

  // Executor for async IO for connectors.
  std::unique_ptr<folly::IOThreadPoolExecutor> connectorIoExecutor_;

  // Executor for exchange data over http.
  std::unique_ptr<folly::IOThreadPoolExecutor> exchangeHttpIoExecutor_;

  // Executor for exchange request processing.
  std::unique_ptr<folly::CPUThreadPoolExecutor> exchangeHttpCpuExecutor_;

  // Executor for HTTP request dispatching
  std::shared_ptr<folly::IOThreadPoolExecutor> httpSrvIoExecutor_;

  // Executor for HTTP request processing after dispatching
  std::unique_ptr<folly::CPUThreadPoolExecutor> httpSrvCpuExecutor_;

  // Executor for query engine driver executions. The underlying thread pool
  // executor is a folly::CPUThreadPoolExecutor. The executor is stored as
  // abstract type to provide flexibility of thread pool monitoring. The
  // underlying folly::CPUThreadPoolExecutor can be obtained through
  // 'driverCpuExecutor()' method.
  std::unique_ptr<folly::Executor> driverExecutor_;
  // Raw pointer pointing to the underlying folly::CPUThreadPoolExecutor of
  // 'driverExecutor_'.
  folly::CPUThreadPoolExecutor* driverCpuExecutor_;

  // Executor for spilling. The underlying thread pool executor is a
  // folly::CPUThreadPoolExecutor. The executor is stored as abstract type to
  // provide flexibility of thread pool monitoring. The underlying
  // folly::CPUThreadPoolExecutor can be obtained through 'spillerCpuExecutor_'.
  std::unique_ptr<folly::Executor> spillerExecutor_;
  // Raw pointer pointing to the underlying folly::CPUThreadPoolExecutor of
  // 'spillerExecutor_'.
  folly::CPUThreadPoolExecutor* spillerCpuExecutor_;

  std::unique_ptr<VeloxPlanValidator> planValidator_;

  std::unique_ptr<http::HttpClientConnectionPool> exchangeSourceConnectionPool_;

  // If not null,  the instance of AsyncDataCache used for in-memory file cache.
  std::shared_ptr<velox::cache::AsyncDataCache> cache_;

  std::unique_ptr<http::HttpServer> httpServer_;
  std::unique_ptr<SignalHandler> signalHandler_;
  std::unique_ptr<Announcer> announcer_;
  std::unique_ptr<PeriodicHeartbeatManager> heartbeatManager_;
  std::shared_ptr<velox::memory::MemoryPool> pool_;
  std::shared_ptr<velox::memory::MemoryPool> nativeWorkerPool_;
  std::unique_ptr<TaskManager> taskManager_;
  std::unique_ptr<TaskResource> taskResource_;
  std::atomic<NodeState> nodeState_{NodeState::kActive};
  folly::Synchronized<bool> shuttingDown_{false};
  // True while the SHUTTING_DOWN state was set by detachWorker(), so that
  // maybeAttachWorker() reverts only that state. Its lock also serializes node
  // state changes.
  folly::Synchronized<bool> workerDetached_{false};
  std::chrono::steady_clock::time_point start_;
  std::unique_ptr<PeriodicTaskManager> periodicTaskManager_;
  std::unique_ptr<PrestoServerOperations> prestoServerOperations_;
  std::unique_ptr<PeriodicMemoryChecker> memoryChecker_;

  // Last known memory overloaded status.
  bool memOverloaded_{false};
  // Last known CPU overloaded status.
  bool cpuOverloaded_{false};
  // Current worker overloaded status. It can still be true when memory and CPU
  // overloaded flags are not due to cooldown period.
  bool serverOverloaded_{false};
  // Steady clock time when the worker was last overloaded. Not set if it never
  // was.
  std::optional<std::chrono::steady_clock::time_point> lastOverloadedTime_;

  // We update these members asynchronously and return in http requests w/o
  // delay.
  folly::Synchronized<std::unique_ptr<protocol::MemoryInfo>> memoryInfo_;
  // AsyncDataCache footprint (evictable). Refreshed off the serving path by
  // populateMemAndCPUInfo() and read by fetchNodeStatus(), so the cache-shard
  // walk in AsyncDataCache::refreshStats() stays off the /v1/status poll path
  // (its cost otherwise scales with shards × workers × poll frequency). 0 until
  // the first sample and when no cache instance exists (classic JVM behaviour).
  std::atomic<int64_t> asyncDataCacheBytes_{0};
  CPUMon cpuMon_;

  std::string environment_;
  std::string nodeVersion_;
  std::string nodeId_;
  std::string address_;
  std::string nodeLocation_;
  std::string nodePoolType_;
  folly::SSLContextPtr sslContext_;
  std::string prestoBuiltinFunctionPrefix_;

  // HTTP/HTTPS configuration populated by initializeConfigs() and consumed
  // by initializeHttpServer() and startServer().
  int httpPort_{0};
  std::optional<int> httpsPort_;
  std::string certPath_;
  std::string keyPath_;
  std::string ciphers_;
};

} // namespace facebook::presto
