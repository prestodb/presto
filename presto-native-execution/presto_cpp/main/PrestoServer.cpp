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
#include "presto_cpp/main/PrestoServer.h"
#include <boost/asio/io_service.hpp>
#include <boost/asio/ip/host_name.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <folly/CppAttributes.h>
#include <folly/system/HardwareConcurrency.h>
#include <glog/logging.h>
#include <proxygen/lib/http/HTTPHeaders.h>
#include <velox/common/base/Exceptions.h>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>
#include "presto_cpp/main/Announcer.h"
#include "presto_cpp/main/CoordinatorDiscoverer.h"
#include "presto_cpp/main/PeriodicMemoryChecker.h"
#include "presto_cpp/main/PeriodicTaskManager.h"
#include "presto_cpp/main/PrestoToVeloxQueryConfig.h"
#include "presto_cpp/main/SignalHandler.h"
#include "presto_cpp/main/TaskResource.h"
#include "presto_cpp/main/common/ConfigReader.h"
#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/common/Counters.h"
#include "presto_cpp/main/common/LegacyHiveConfigKeys.h"
#include "presto_cpp/main/common/Utils.h"
#include "presto_cpp/main/connectors/Registration.h"
#include "presto_cpp/main/connectors/SystemConnector.h"
#include "presto_cpp/main/connectors/hive/functions/HiveFunctionRegistration.h"
#include "presto_cpp/main/functions/FunctionMetadata.h"
#include "presto_cpp/main/functions/ScalarFunctionRegistration.h"
#include "presto_cpp/main/http/HttpConstants.h"
#include "presto_cpp/main/http/filters/AccessLogFilter.h"
#include "presto_cpp/main/http/filters/HttpEndpointLatencyFilter.h"
#include "presto_cpp/main/http/filters/InternalAuthenticationFilter.h"
#include "presto_cpp/main/http/filters/StatsFilter.h"
#include "presto_cpp/main/operators/BroadcastExchangeSource.h"
#include "presto_cpp/main/operators/BroadcastWrite.h"
#include "presto_cpp/main/operators/IcebergMergeProcessorOperator.h"
#include "presto_cpp/main/operators/LocalShuffle.h"
#include "presto_cpp/main/operators/MaterializedExchange.h"
#include "presto_cpp/main/operators/MaterializedOutput.h"
#include "presto_cpp/main/operators/PartitionAndSerialize.h"
#include "presto_cpp/main/operators/ShuffleExchangeSource.h"
#include "presto_cpp/main/operators/ShuffleRead.h"
#include "presto_cpp/main/operators/ShuffleWrite.h"
#include "presto_cpp/main/properties/session/SessionProperties.h"
#include "presto_cpp/main/tvf/exec/TableFunctionTranslator.h"
#include "presto_cpp/main/tvf/functions/TableFunctionsRegistration.h"
#include "presto_cpp/main/types/ExpressionOptimizer.h"
#include "presto_cpp/main/types/PrestoToVeloxQueryPlan.h"
#include "presto_cpp/main/types/VeloxPlanConversion.h"
#include "velox/common/base/Counters.h"
#include "velox/common/base/StatsReporter.h"
#include "velox/common/caching/CacheTTLController.h"
#include "velox/common/caching/SsdCache.h"
#include "velox/common/dynamic_registry/DynamicLibraryLoader.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/SharedArbitrator.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/storage_adapters/abfs/RegisterAbfsFileSystem.h"
#include "velox/connectors/hive/storage_adapters/gcs/RegisterGcsFileSystem.h"
#include "velox/connectors/hive/storage_adapters/hdfs/RegisterHdfsFileSystem.h"
#include "velox/connectors/hive/storage_adapters/s3fs/RegisterS3FileSystem.h"
#include "velox/dwio/dwrf/RegisterDwrfReader.h"
#include "velox/dwio/dwrf/RegisterDwrfWriter.h"
#include "velox/dwio/orc/reader/OrcReader.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/parquet/RegisterParquetWriter.h"
#include "velox/dwio/text/RegisterTextReader.h"
#include "velox/dwio/text/RegisterTextWriter.h"
#include "velox/exec/DefaultOutputBufferManager.h"
#include "velox/exec/TraceUtil.h"
#include "velox/exec/rpc/RPCPlanNodeTranslator.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"
#include "velox/serializers/CompactRowSerializer.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/serializers/UnsafeRowSerializer.h"

#ifdef PRESTO_ENABLE_CUDF
#include "velox/experimental/cudf/CudfConfig.h"
#include "velox/experimental/cudf/exec/ToCudf.h"
#include "velox/experimental/cudf/expression/PrestoFunctions.h"
#endif

#ifdef PRESTO_ENABLE_UCX_EXCHANGE
#include "velox/experimental/ucx-exchange/Communicator.h"
#endif

#ifdef PRESTO_ENABLE_REMOTE_FUNCTIONS
#include "presto_cpp/main/RemoteFunctionRegisterer.h"
#endif

#ifdef PRESTO_ENABLE_THETA_SKETCH
#include "presto_cpp/main/functions/theta_sketch/ThetaSketchRegistration.h"
#endif

#ifdef PRESTO_ENABLE_KLL_SKETCH
#include "presto_cpp/main/functions/kll_sketch/KllSketchRegistration.h"
#endif

#ifdef __linux__
// Required by BatchThreadFactory
#include <pthread.h>
#include <sched.h>
#endif

using namespace facebook;

namespace facebook::presto {
namespace {

constexpr char const* kHttp = "http";
constexpr char const* kHttps = "https";
constexpr char const* kTaskUriFormat =
    "{}://{}:{}"; // protocol, address and port
constexpr char const* kConnectorName = "connector.name";
constexpr char const* kLinuxSharedLibExt = ".so";
constexpr char const* kMacOSSharedLibExt = ".dylib";
constexpr char const* kOptimized = "OPTIMIZED";
constexpr char const* kEvaluated = "EVALUATED";
constexpr char const* kProtocolConnectorId = "protocol-connector.id";
constexpr char const* kOptimizerLevelHeader =
    "X-Presto-Expression-Optimizer-Level";
constexpr char const* kTimezoneHeader = "X-Presto-Time-Zone";
constexpr char const* kSessionStartTimeHeader = "X-Presto-Session-Start-Time";

protocol::NodeState convertNodeState(presto::NodeState nodeState) {
  switch (nodeState) {
    case presto::NodeState::kActive:
      return protocol::NodeState::ACTIVE;
    case presto::NodeState::kInActive:
      return protocol::NodeState::INACTIVE;
    case presto::NodeState::kShuttingDown:
      return protocol::NodeState::SHUTTING_DOWN;
  }
  return protocol::NodeState::ACTIVE; // For gcc build.
}

void enableChecksum() {
  velox::exec::DefaultOutputBufferManager::getInstanceRef()->setListenerFactory(
      []() {
        return std::make_unique<
            velox::serializer::presto::PrestoOutputStreamListener>();
      });
}

// Log only the catalog keys that are configured to avoid leaking
// secret information. Some values represent secrets used to access
// storage backends.
std::string logConnectorConfigPropertyKeys(
    const std::unordered_map<std::string, std::string>& configs) {
  std::stringstream out;
  for (auto const& [key, value] : configs) {
    out << "  " << key << "\n";
  }
  return out.str();
}

bool isCacheTtlEnabled() {
  const auto* systemConfig = SystemConfig::instance();
  if (systemConfig->cacheVeloxTtlEnabled()) {
    VELOX_USER_CHECK(
        systemConfig->cacheVeloxTtlThreshold() > std::chrono::seconds::zero(),
        "Config cache.velox.ttl-threshold must be positive.");
    VELOX_USER_CHECK(
        systemConfig->cacheVeloxTtlCheckInterval() >
            std::chrono::seconds::zero(),
        "Config cache.velox.ttl-check-interval must be positive.");
    return true;
  }
  return false;
}

bool cachePeriodicPersistenceEnabled() {
  const auto* systemConfig = SystemConfig::instance();
  return systemConfig->asyncDataCacheEnabled() &&
      systemConfig->asyncCacheSsdGb() > 0 &&
      systemConfig->asyncCachePersistenceInterval() >
      std::chrono::seconds::zero();
}

bool isSharedLibrary(const fs::path& path) {
  std::string pathExt = path.extension().string();
  std::transform(pathExt.begin(), pathExt.end(), pathExt.begin(), ::tolower);
  return pathExt == kLinuxSharedLibExt || pathExt == kMacOSSharedLibExt;
}

#ifdef PRESTO_ENABLE_UCX_EXCHANGE
// Thread driving the UCX Communicator's progress loop. The Communicator itself
// is a process-lifetime singleton reachable through getInstance(); this only
// owns the thread, so stopUcxCommunicator() has something to join.
std::unique_ptr<std::thread> ucxCommunicatorThread;
#endif

// Starts the UCX exchange listener that serves every other worker's exchange
// connections. Called only when Velox's 'cudf.exchange' is enabled; a no-op in
// a build without the UCX exchange, where nothing registers the UCX transport
// and so no plan can name it.
void startUcxCommunicator() {
#ifdef PRESTO_ENABLE_UCX_EXCHANGE
  if (ucxCommunicatorThread != nullptr) {
    VLOG(1) << "UCX exchange Communicator already started";
    return;
  }
  auto* systemConfig = SystemConfig::instance();
  const auto port = systemConfig->cudfExchangeServerPort();

  // Take the readiness future before the listener can accept, then wait on it
  // once the progress thread is running. Returning as soon as the thread is
  // spawned would let a task resolve the UCX transport and have
  // UcxExchangeSource connect before the listener exists, turning a startup
  // ordering problem into an intermittent query failure.
  velox::ContinueFuture ready{velox::ContinueFuture::makeEmpty()};
  auto communicator = velox::ucx_exchange::Communicator::initAndGet(
      port, systemConfig->discoveryUri().value_or(""), &ready);
  VELOX_CHECK_NOT_NULL(
      communicator,
      "Failed to initialize the UCX exchange Communicator on port {}",
      port);
  // An error in run(), such as the port already being in use, would otherwise
  // escape the thread and std::terminate() the worker without saying why.
  // Fail with the port and the cause instead.
  ucxCommunicatorThread = std::make_unique<std::thread>([communicator, port]() {
    try {
      communicator->run();
    } catch (const std::exception& e) {
      LOG(FATAL) << "UCX exchange Communicator on port " << port
                 << " failed: " << e.what();
    }
  });
  if (ready.valid()) {
    std::move(ready).wait();
  }
  PRESTO_STARTUP_LOG(INFO) << "UCX exchange Communicator listening on port "
                           << port;
#endif
}

// Stops the UCX exchange listener and joins its thread. Idempotent, and a no-op
// when startUcxCommunicator() never ran.
void stopUcxCommunicator() {
#ifdef PRESTO_ENABLE_UCX_EXCHANGE
  if (ucxCommunicatorThread == nullptr) {
    return;
  }
  PRESTO_SHUTDOWN_LOG(INFO) << "Stopping the UCX exchange Communicator";
  velox::ucx_exchange::Communicator::getInstance()->stop();
  ucxCommunicatorThread->join();
  ucxCommunicatorThread.reset();
#endif
}

void registerVeloxCudf() {
#ifdef PRESTO_ENABLE_CUDF
  auto& cudfConfig = velox::cudf_velox::CudfConfig::getInstance();

  // Disable by default.
  cudfConfig.enabled = false;
  auto systemConfig = SystemConfig::instance();
  cudfConfig.functionNamePrefix = systemConfig->prestoDefaultNamespacePrefix();
  if (systemConfig->values().contains(
          velox::cudf_velox::CudfConfig::kCudfEnabled)) {
    cudfConfig.initialize(systemConfig->values());
    if (cudfConfig.enabled) {
      velox::cudf_velox::registerCudf();
      velox::cudf_velox::registerPrestoFunctions(cudfConfig.functionNamePrefix);
      if (cudfConfig.exchange) {
#ifdef PRESTO_ENABLE_UCX_EXCHANGE
        // registerCudf() has just registered the UCX transport, so a plan can
        // name it from here on and the listener has to be up before it does.
        startUcxCommunicator();
#else
        PRESTO_STARTUP_LOG(WARNING)
            << velox::cudf_velox::CudfConfig::kUcxExchange
            << "=true, but this worker was built without the UCX exchange "
               "(VELOX_ENABLE_UCX_EXCHANGE=OFF). Nothing registers the UCX "
               "transport, so exchanges use the in-memory transport.";
#endif
      }
      PRESTO_STARTUP_LOG(INFO) << "cuDF is registered.";
    }
  }
#endif
}

void unregisterVeloxCudf() {
#ifdef PRESTO_ENABLE_CUDF
  auto systemConfig = SystemConfig::instance();
  if (systemConfig->values().contains(
          velox::cudf_velox::CudfConfig::kCudfEnabled) &&
      velox::cudf_velox::CudfConfig::getInstance().enabled) {
    // Before unregisterCudf(), which drops the UCX transport registrations and
    // resets the cuDF memory resources the Communicator's buffers come from.
    stopUcxCommunicator();
    velox::cudf_velox::unregisterCudf();
    PRESTO_SHUTDOWN_LOG(INFO) << "cuDF is unregistered.";
  }
#endif
}

json::array_t getOptimizedExpressions(
    const std::string& optimizerLevelString,
    const std::string& timezone,
    const std::string& sessionStartTime,
    std::string body,
    folly::Executor* executor,
    velox::memory::MemoryPool* pool) {
  VELOX_USER_CHECK(
      (optimizerLevelString == kOptimized) ||
          (optimizerLevelString == kEvaluated),
      "Optimizer level should be OPTIMIZED or EVALUATED, received {}.",
      optimizerLevelString);
  auto optimizerLevel = (optimizerLevelString == kOptimized)
      ? expression::OptimizerLevel::kOptimized
      : expression::OptimizerLevel::kEvaluated;

  protocol::ExpressionOptimizationRequest request =
      json::parse(std::move(body));

  const std::map<std::string, std::string> sessionProperties =
      request.sessionProperties;
  auto configs = toVeloxConfigsFromSessionProperties(sessionProperties);
  configs.insert({velox::core::QueryConfig::kSessionTimezone, timezone});
  configs.insert(
      {velox::core::QueryConfig::kAdjustTimestampToTimezone, "true"});
  configs.insert(
      {velox::core::QueryConfig::kSessionStartTime, sessionStartTime});

  auto queryConfig = velox::core::QueryConfig{std::move(configs)};
  auto queryCtx =
      velox::core::QueryCtx::create(executor, std::move(queryConfig));

  std::vector<RowExpressionPtr> expressions;
  for (const auto& expr : request.expressions) {
    expressions.push_back(expr);
  }
  const auto optimizedList = expression::optimizeExpressions(
      expressions, optimizerLevel, queryCtx.get(), pool);

  json::array_t result;
  for (const auto& optimized : optimizedList) {
    result.push_back(optimized);
  }
  return result;
}

// Atomically writes 'boundPort' to '<configDirectoryPath>/http-server.port'
// via a tmp+rename so readers only ever see a fully-written, current value.
// Logs and returns on any failure; never throws.
void writeBoundHttpPortFile(
    const std::string& configDirectoryPath,
    uint16_t boundPort) {
  const std::string portFilePath = configDirectoryPath + "/http-server.port";
  const std::string tmpPortFilePath = portFilePath + ".tmp";
  try {
    {
      std::ofstream out(tmpPortFilePath);
      out.exceptions(std::ios::failbit | std::ios::badbit);
      out << boundPort << std::endl;
      out.flush();
    }
    if (std::rename(tmpPortFilePath.c_str(), portFilePath.c_str()) != 0) {
      PRESTO_STARTUP_LOG(ERROR)
          << "Failed to rename port file " << tmpPortFilePath << " -> "
          << portFilePath << ": " << std::strerror(errno);
      std::remove(tmpPortFilePath.c_str());
      return;
    }
  } catch (const std::exception& e) {
    PRESTO_STARTUP_LOG(ERROR)
        << "Failed to write port file " << portFilePath << ": " << e.what();
    std::remove(tmpPortFilePath.c_str());
    return;
  }
  PRESTO_STARTUP_LOG(INFO) << "HTTP server bound to port " << boundPort;
}

} // namespace

std::string nodeState2String(NodeState nodeState) {
  switch (nodeState) {
    case presto::NodeState::kActive:
      return "active";
    case presto::NodeState::kInActive:
      return "inactive";
    case presto::NodeState::kShuttingDown:
      return "shutting_down";
  }
  return fmt::format("<unknown>:{}>", static_cast<int>(nodeState));
}

PrestoServer::PrestoServer(const std::string& configDirectoryPath)
    : configDirectoryPath_(configDirectoryPath),
      signalHandler_(std::make_unique<SignalHandler>(this)),
      start_(std::chrono::steady_clock::now()),
      memoryInfo_(std::make_unique<protocol::MemoryInfo>()) {}

PrestoServer::~PrestoServer() {}

void PrestoServer::run() {
  initializeConfigs();

  registerFileSystems();
  registerFileSinks();
  registerFileReadersAndWriters();
  registerMemoryArbitrators();
  registerShuffleInterfaceFactories();
  registerCustomOperators();

  // We need to register cuDF before the connectors so that the cuDF connector
  // factories can be used.
  registerVeloxCudf();

  // Register Presto connector factories and connectors
  registerConnectors();

  initializeVeloxMemory();
  initializeThreadPools();

  registerDynamicFunctions();

  auto catalogNames = registerVeloxConnectors(fs::path(configDirectoryPath_));

  initializeHttpServer();
  initializeCoordinatorDiscoverer();
  registerHttpEndpoints();

  registerFunctions();
  registerRemoteFunctions();
  registerVectorSerdes();
  registerPrestoPlanNodeSerDe();
  registerTraceNodeFactories();
  registerExchangeSources();

  initializeTaskResources();
  registerListeners();

  prestoServerOperations_ =
      std::make_unique<PrestoServerOperations>(taskManager_.get(), this);
  registerSystemConnector();

  // The endpoint used by operation in production.
  httpServer_->registerGet(
      "/v1/operation/.*",
      [this](
          proxygen::HTTPMessage* message,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        prestoServerOperations_->runOperation(message, downstream);
      });

  logExecutorInfo();

  PRESTO_STARTUP_LOG(INFO) << "Starting all periodic tasks";

  auto* memoryAllocator = velox::memory::memoryManager()->allocator();
  auto* asyncDataCache = velox::cache::AsyncDataCache::getInstance();
  periodicTaskManager_ = std::make_unique<PeriodicTaskManager>(
      driverCpuExecutor_,
      spillerCpuExecutor_,
      httpSrvIoExecutor_.get(),
      httpSrvCpuExecutor_.get(),
      exchangeHttpIoExecutor_.get(),
      exchangeHttpCpuExecutor_.get(),
      taskManager_.get(),
      memoryAllocator,
      asyncDataCache,
      velox::connector::ConnectorRegistry::findAll<
          velox::connector::hive::HiveConnector>(),
      this);
  // Initialize memoryChecker_ before any periodic callback that reads it is
  // registered. PeriodicTaskManager::addTask() hands the callback to
  // folly::ThreadedRepeatingFunctionRunner::add(), which spawns the thread
  // right away with initialSleep=0, so by the time addServerPeriodicTasks()
  // returns the callback can already be running; periodicTaskManager_->
  // start() does not gate it. Creating the checker here publishes the
  // final pointer before any task that reads it can fire.
  createPeriodicMemoryChecker();
  addServerPeriodicTasks();
  addAdditionalPeriodicTasks();
  periodicTaskManager_->start();
  if (memoryChecker_ != nullptr) {
    memoryChecker_->start();
  }

  // Start everything. After the return from the following call we are shutting
  // down.
  startServer(catalogNames);

  shutdownServer();
}

void PrestoServer::initializeConfigs() {
  auto systemConfig = SystemConfig::instance();
  auto nodeConfig = NodeConfig::instance();

  try {
    // Allow registering extra config properties before we load them from files.
    registerExtraConfigProperties();
    systemConfig->initialize(
        fmt::format("{}/config.properties", configDirectoryPath_));
    nodeConfig->initialize(
        fmt::format("{}/node.properties", configDirectoryPath_));

    httpPort_ = systemConfig->httpServerHttpPort();
    if (systemConfig->httpServerHttpsEnabled()) {
      httpsPort_ = systemConfig->httpServerHttpsPort();

      ciphers_ = systemConfig->httpsSupportedCiphers();
      if (ciphers_.empty()) {
        VELOX_USER_FAIL("Https is enabled without ciphers");
      }

      auto optionalCertPath = systemConfig->httpsCertPath();
      if (!optionalCertPath.has_value()) {
        VELOX_USER_FAIL("Https is enabled without certificate path");
      }
      certPath_ = optionalCertPath.value();

      auto optionalKeyPath = systemConfig->httpsKeyPath();
      if (!optionalKeyPath.has_value()) {
        VELOX_USER_FAIL("Https is enabled without key path");
      }
      keyPath_ = optionalKeyPath.value();

      auto optionalClientCertPath = systemConfig->httpsClientCertAndKeyPath();
      if (!optionalClientCertPath.has_value()) {
        // This config is not used in server but validated here, otherwise, it
        // will fail later in the HttpClient during query execution.
        VELOX_USER_FAIL(
            "Https Client Certificates are not configured correctly");
      }

      sslContext_ = util::createSSLContext(
          optionalClientCertPath.value(),
          ciphers_,
          systemConfig->httpClientHttp2Enabled());
    }

    if (systemConfig->internalCommunicationJwtEnabled()) {
#ifndef PRESTO_ENABLE_JWT
      VELOX_USER_FAIL("Internal JWT is enabled but not supported");
#endif
      VELOX_USER_CHECK(
          !(systemConfig->internalCommunicationSharedSecret().empty()),
          "Internal JWT is enabled without a corresponding shared secret");
    }

    nodeVersion_ = systemConfig->prestoVersion();
    environment_ = nodeConfig->nodeEnvironment();
    nodeId_ = nodeConfig->nodeId();
    address_ = nodeConfig->nodeInternalAddress(
        std::bind(&PrestoServer::getLocalIp, this));
    // Add [] to an ipv6 address.
    if (address_.find(':') != std::string::npos && address_.front() != '[') {
      address_ = fmt::format("[{}]", address_);
    }
    nodeLocation_ = nodeConfig->nodeLocation();
    nodePoolType_ = systemConfig->poolType();
    prestoBuiltinFunctionPrefix_ = systemConfig->prestoDefaultNamespacePrefix();
  } catch (const velox::VeloxUserError& e) {
    PRESTO_STARTUP_LOG(ERROR) << "Failed to start server due to " << e.what();
    exit(EXIT_FAILURE);
  }
}

void PrestoServer::initializeHttpServer() {
  auto systemConfig = SystemConfig::instance();
  const bool bindToNodeInternalAddressOnly =
      systemConfig->httpServerBindToNodeInternalAddressOnlyEnabled();
  folly::SocketAddress httpSocketAddress;
  if (bindToNodeInternalAddressOnly) {
    httpSocketAddress.setFromHostPort(address_, httpPort_);
  } else {
    httpSocketAddress.setFromLocalPort(httpPort_);
  }
  PRESTO_STARTUP_LOG(INFO) << fmt::format(
      "Starting server at {}:{} ({})",
      httpSocketAddress.getIPAddress().str(),
      httpPort_,
      address_);

  const bool reusePort = systemConfig->httpServerReusePort();
  auto httpConfig =
      std::make_unique<http::HttpConfig>(httpSocketAddress, reusePort);

  std::unique_ptr<http::HttpsConfig> httpsConfig;
  if (httpsPort_.has_value()) {
    folly::SocketAddress httpsSocketAddress;
    if (bindToNodeInternalAddressOnly) {
      httpsSocketAddress.setFromHostPort(address_, httpsPort_.value());
    } else {
      httpsSocketAddress.setFromLocalPort(httpsPort_.value());
    }

    const bool http2Enabled = systemConfig->httpServerHttp2Enabled();
    const std::string clientCaFile =
        systemConfig->httpsClientCaFile().value_or("");
    httpsConfig = std::make_unique<http::HttpsConfig>(
        httpsSocketAddress,
        certPath_,
        keyPath_,
        ciphers_,
        reusePort,
        http2Enabled,
        clientCaFile);
  }

  httpServer_ = std::make_unique<http::HttpServer>(
      httpSrvIoExecutor_, std::move(httpConfig), std::move(httpsConfig));
}

void PrestoServer::registerHttpEndpoints() {
  auto systemConfig = SystemConfig::instance();

  httpServer_->registerPost(
      "/v1/memory",
      [server = this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        server->reportMemoryInfo(downstream);
      });
  httpServer_->registerGet(
      "/v1/info",
      [server = this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        server->reportServerInfo(downstream);
      });
  httpServer_->registerGet(
      "/v1/info/state",
      [server = this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        json infoStateJson = convertNodeState(server->nodeState());
        http::sendOkResponse(downstream, infoStateJson);
      });
  httpServer_->registerGet(
      "/v1/info/stats",
      [server = this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        server->reportNodeStats(downstream);
      });
  httpServer_->registerPut(
      "/v1/info/state",
      [server = this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& body,
          proxygen::ResponseHandler* downstream) {
        server->handleGracefulShutdown(body, downstream);
      });
  httpServer_->registerGet(
      "/v1/status",
      [server = this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        server->reportNodeStatus(downstream);
      });
  httpServer_->registerHead(
      "/v1/status",
      [](proxygen::HTTPMessage* /*message*/,
         const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
         proxygen::ResponseHandler* downstream) {
        proxygen::ResponseBuilder(downstream)
            .status(http::kHttpOk, "OK")
            .header(
                proxygen::HTTP_HEADER_CONTENT_TYPE,
                http::kMimeTypeApplicationJson)
            .sendWithEOM();
      });
  httpServer_->registerGet(
      "/v1/functions/tvf",
      [](proxygen::HTTPMessage* /*message*/,
         const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
         proxygen::ResponseHandler* downstream) {
        // The metadata can fail to build, for example for a function name
        // without a catalog and schema. An exception that escapes this handler
        // terminates the worker, as the HTTP callback runs in a noexcept
        // context.
        try {
          http::sendOkResponse(downstream, getTableValuedFunctionsMetadata());
        } catch (const std::exception& ex) {
          http::sendErrorResponse(downstream, ex.what());
        }
      });
  httpServer_->registerPost(
      "/v1/tvf/analyze",
      [server = this](
          proxygen::HTTPMessage* message,
          const std::vector<std::unique_ptr<folly::IOBuf>>& body,
          proxygen::ResponseHandler* downstream) {
        try {
          http::sendOkResponse(
              downstream,
              getAnalyzedTableValueFunction(
                  util::extractMessageBody(body),
                  server->nativeWorkerPool_.get()));
        } catch (const velox::VeloxUserError& ex) {
          // The request is invalid, for example invalid table function
          // arguments. The coordinator reports it as an error of the user,
          // unlike any other failure of the worker.
          http::sendErrorResponse(downstream, ex.what(), http::kHttpBadRequest);
        } catch (const std::exception& ex) {
          http::sendErrorResponse(downstream, ex.what());
        }
      });
  httpServer_->registerPost(
      "/v1/tvf/splits",
      [server = this](
          proxygen::HTTPMessage* message,
          const std::vector<std::unique_ptr<folly::IOBuf>>& body,
          proxygen::ResponseHandler* downstream) {
        try {
          http::sendOkResponse(
              downstream,
              getSplits(
                  util::extractMessageBody(body),
                  server->nativeWorkerPool_.get()));
        } catch (const velox::VeloxUserError& ex) {
          // The request is invalid, for example invalid table function
          // arguments. The coordinator reports it as an error of the user,
          // unlike any other failure of the worker.
          http::sendErrorResponse(downstream, ex.what(), http::kHttpBadRequest);
        } catch (const std::exception& ex) {
          http::sendErrorResponse(downstream, ex.what());
        }
      });

  if (systemConfig->enableRuntimeMetricsCollection()) {
    enableWorkerStatsReporting();
    if (folly::Singleton<velox::BaseStatsReporter>::try_get()) {
      httpServer_->registerGet(
          "/v1/info/metrics",
          [](proxygen::HTTPMessage* message,
             const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
             proxygen::ResponseHandler* downstream) {
            auto acceptHeader = message->getHeaders().getSingleOrEmpty(
                proxygen::HTTPHeaderCode::HTTP_HEADER_ACCEPT);
            if (acceptHeader.find(http::kMimeTypeTextPlain) !=
                std::string::npos) {
              http::sendOkTextResponse(
                  downstream,
                  folly::Singleton<velox::BaseStatsReporter>::try_get()
                      ->fetchMetrics());
            } else {
              http::sendOkResponse(
                  downstream,
                  folly::Singleton<velox::BaseStatsReporter>::try_get()
                      ->fetchMetrics());
            }
          });
    }
  }
}

void PrestoServer::registerExchangeSources() {
  facebook::velox::exec::ExchangeSource::registerFactory(
      [this](
          const std::string& taskId,
          int destination,
          std::shared_ptr<velox::exec::ExchangeQueue> queue,
          velox::memory::MemoryPool* pool) {
        return PrestoExchangeSource::create(
            taskId,
            destination,
            queue,
            pool,
            exchangeHttpCpuExecutor_.get(),
            exchangeHttpIoExecutor_.get(),
            exchangeSourceConnectionPool_.get(),
            sslContext_);
      });

  velox::exec::ExchangeSource::registerFactory(
      operators::ShuffleExchangeSource::createExchangeSource);

  // Batch broadcast exchange source.
  velox::exec::ExchangeSource::registerFactory(
      operators::BroadcastExchangeSource::createExchangeSource);
}

void PrestoServer::initializeTaskResources() {
  auto systemConfig = SystemConfig::instance();

  pool_ =
      velox::memory::MemoryManager::getInstance()->addLeafPool("PrestoServer");
  nativeWorkerPool_ = velox::memory::MemoryManager::getInstance()->addLeafPool(
      "PrestoNativeWorker");

  createTaskManager();

  if (systemConfig->prestoNativeSidecar()) {
    registerSidecarEndpoints();
  }

  taskManager_->setNodeId(nodeId_);
  taskManager_->setOldTaskCleanUpMs(systemConfig->oldTaskCleanUpMs());

  auto baseSpillDirectory = getBaseSpillDirectory();
  if (!baseSpillDirectory.empty()) {
    taskManager_->setBaseSpillDirectory(baseSpillDirectory);
    PRESTO_STARTUP_LOG(INFO)
        << "Spilling root directory: " << baseSpillDirectory;
  }

  initVeloxPlanValidator();
  taskResource_ = std::make_unique<TaskResource>(
      pool_.get(),
      httpSrvCpuExecutor_.get(),
      getVeloxPlanValidator(),
      *taskManager_);
  taskResource_->registerUris(*httpServer_);
}

void PrestoServer::registerListeners() {
  auto systemConfig = SystemConfig::instance();

  if (systemConfig->enableSerializedPageChecksum()) {
    enableChecksum();
  }

  if (systemConfig->enableVeloxTaskLogging()) {
    if (auto listener = getTaskListener()) {
      velox::exec::registerTaskListener(listener);
    }
  }

  if (auto factory = getSplitListenerFactory()) {
    velox::exec::registerSplitListenerFactory(factory);
  }

  if (systemConfig->enableVeloxExprSetLogging()) {
    if (auto listener = getExprSetListener()) {
      velox::exec::registerExprSetListener(listener);
    }
  }
}

void PrestoServer::logExecutorInfo() {
  auto systemConfig = SystemConfig::instance();

  PRESTO_STARTUP_LOG(INFO) << "Driver CPU executor '"
                           << driverCpuExecutor_->getName() << "' has "
                           << driverCpuExecutor_->numThreads() << " threads.";
  if (httpServer_->getExecutor()) {
    PRESTO_STARTUP_LOG(INFO)
        << "HTTP Server IO executor '" << httpServer_->getExecutor()->getName()
        << "' has " << httpServer_->getExecutor()->numThreads() << " threads.";
  }
  if (httpSrvCpuExecutor_ != nullptr) {
    PRESTO_STARTUP_LOG(INFO)
        << "HTTP Server CPU executor '" << httpSrvCpuExecutor_->getName()
        << "' has " << httpSrvCpuExecutor_->numThreads() << " threads.";
    for (auto evb : httpSrvIoExecutor_->getAllEventBases()) {
      evb->setMaxLatency(
          std::chrono::milliseconds(
              systemConfig->httpSrvIoEvbViolationThresholdMs()),
          []() { RECORD_METRIC_VALUE(kCounterHttpServerIoEvbViolation, 1); },
          /*dampen=*/false);
    }
  }
  if (spillerExecutor_ != nullptr) {
    PRESTO_STARTUP_LOG(INFO)
        << "Spiller CPU executor '" << spillerCpuExecutor_->getName()
        << "', has " << spillerCpuExecutor_->numThreads() << " threads.";
  } else {
    PRESTO_STARTUP_LOG(INFO) << "Spill executor was not configured.";
  }
}

void PrestoServer::startServer(const std::vector<std::string>& catalogNames) {
  auto systemConfig = SystemConfig::instance();

  auto startupOptions = systemConfig->httpServerStartupOptions();
  httpServer_->start(
      std::move(startupOptions),
      getHttpServerFilters(),
      [&](proxygen::HTTPServer* server) {
        const auto addresses = server->addresses();
        for (auto address : addresses) {
          PRESTO_STARTUP_LOG(INFO) << fmt::format(
              "Server listening at {}:{} - https {}",
              address.address.getIPAddress().str(),
              address.address.getPort(),
              address.sslConfigs.size() != 0);
          // We could be bound to both http and https ports.
          // If set, we must use the https port and skip http.
          if (httpsPort_.has_value() && address.sslConfigs.size() == 0) {
            continue;
          }

          if (coordinatorDiscoverer_ != nullptr) {
            announcer_ = std::make_unique<Announcer>(
                address_,
                httpsPort_.has_value(),
                address.address.getPort(),
                coordinatorDiscoverer_,
                nodeVersion_,
                environment_,
                nodeId_,
                nodeLocation_,
                nodePoolType_,
                systemConfig->prestoNativeSidecar(),
                catalogNames,
                systemConfig->announcementMaxFrequencyMs(),
                sslContext_);
            updateAnnouncerDetails();
            announcer_->start();

            uint64_t heartbeatFrequencyMs =
                systemConfig->heartbeatFrequencyMs();
            if (heartbeatFrequencyMs > 0) {
              heartbeatManager_ = std::make_unique<PeriodicHeartbeatManager>(
                  address_,
                  address.address.getPort(),
                  coordinatorDiscoverer_,
                  sslContext_,
                  [server = this]() { return server->fetchNodeStatus(); },
                  heartbeatFrequencyMs);
              heartbeatManager_->start();
            }
          }

          std::string taskUri;
          if (httpsPort_.has_value()) {
            taskUri = fmt::format(
                kTaskUriFormat, kHttps, address_, address.address.getPort());
          } else {
            taskUri = fmt::format(
                kTaskUriFormat, kHttp, address_, address.address.getPort());
          }
          taskManager_->setBaseUri(taskUri);
          if (systemConfig->httpServerReportBoundPortToFile()) {
            writeBoundHttpPortFile(
                configDirectoryPath_, address.address.getPort());
          }
          break;
        }

        if (coordinatorDiscoverer_ != nullptr) {
          VELOX_CHECK_NOT_NULL(
              announcer_,
              "The announcer is expected to have been created but wasn't.");
          const auto heartbeatFrequencyMs =
              systemConfig->heartbeatFrequencyMs();
          if (heartbeatFrequencyMs > 0) {
            VELOX_CHECK_NOT_NULL(
                heartbeatManager_,
                "The heartbeat manager is expected to have been created but wasn't.");
          }
        }
      });
}

void PrestoServer::stopAnnouncer() {
  if (announcer_ != nullptr) {
    PRESTO_SHUTDOWN_LOG(INFO) << "Stopping announcer";
    announcer_->stop();
  }

  if (heartbeatManager_ != nullptr) {
    PRESTO_SHUTDOWN_LOG(INFO) << "Stopping Heartbeat manager";
    heartbeatManager_->stop();
  }
}

void PrestoServer::joinExecutors() {
  // Join exchange HTTP CPU executor first. Exchange CPU threads run
  // PrestoExchangeSource::handleDataResponse which dispatches callbacks to
  // driverExecutor_ (MonitoredExecutor) via InMemoryExchangeClient. We must
  // drain these threads before destroying driverExecutor_ to avoid
  // use-after-free.
  PRESTO_SHUTDOWN_LOG(INFO)
      << "Joining Exchange Http CPU executor '"
      << exchangeHttpCpuExecutor_->getName()
      << "': threads: " << exchangeHttpCpuExecutor_->numActiveThreads() << "/"
      << exchangeHttpCpuExecutor_->numThreads();
  exchangeHttpCpuExecutor_->join();

  PRESTO_SHUTDOWN_LOG(INFO)
      << "Joining Driver CPU Executor '" << driverCpuExecutor_->getName()
      << "': threads: " << driverCpuExecutor_->numActiveThreads() << "/"
      << driverCpuExecutor_->numThreads()
      << ", task queue: " << driverCpuExecutor_->getTaskQueueSize();
  driverCpuExecutor_->join();
  // Schedule release of SessionPools held by HttpClients before the exchange
  // HTTP IO executor threads are joined.
  driverExecutor_.reset();

  // Release exchange CPU executor resources after driverExecutor_ is reset,
  // before exchange IO threads are joined.
  exchangeHttpCpuExecutor_.reset();

  if (connectorCpuExecutor_) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "Joining Connector CPU Executor '"
        << connectorCpuExecutor_->getName()
        << "': threads: " << connectorCpuExecutor_->numActiveThreads() << "/"
        << connectorCpuExecutor_->numThreads();
    connectorCpuExecutor_->join();
  }

  if (connectorIoExecutor_) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "Joining Connector IO Executor '" << connectorIoExecutor_->getName()
        << "': threads: " << connectorIoExecutor_->numActiveThreads() << "/"
        << connectorIoExecutor_->numThreads();
    connectorIoExecutor_->join();
  }

  if (httpSrvCpuExecutor_ != nullptr) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "Joining HTTP Server CPU Executor '"
        << httpSrvCpuExecutor_->getName()
        << "': threads: " << httpSrvCpuExecutor_->numActiveThreads() << "/"
        << httpSrvCpuExecutor_->numThreads()
        << ", task queue: " << httpSrvCpuExecutor_->getTaskQueueSize();
    httpSrvCpuExecutor_->join();
  }
  if (httpSrvIoExecutor_ != nullptr) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "Joining HTTP Server IO Executor '" << httpSrvIoExecutor_->getName()
        << "': threads: " << httpSrvIoExecutor_->numActiveThreads() << "/"
        << httpSrvIoExecutor_->numThreads();
    httpSrvIoExecutor_->join();
  }

  if (exchangeSourceConnectionPool_) {
    // Connection pool needs to be destroyed after CPU threads are joined but
    // before IO threads are joined.
    PRESTO_SHUTDOWN_LOG(INFO) << "Releasing exchange HTTP connection pools";
    exchangeSourceConnectionPool_->destroy();
  }

  PRESTO_SHUTDOWN_LOG(INFO)
      << "Joining Exchange Http IO executor '"
      << exchangeHttpIoExecutor_->getName()
      << "': threads: " << exchangeHttpIoExecutor_->numActiveThreads() << "/"
      << exchangeHttpIoExecutor_->numThreads();
  exchangeHttpIoExecutor_->join();

  PRESTO_SHUTDOWN_LOG(INFO) << "Done joining our executors.";

  auto globalCPUKeepAliveExec = folly::getGlobalCPUExecutor();
  if (auto* pGlobalCPUExecutor = dynamic_cast<folly::CPUThreadPoolExecutor*>(
          globalCPUKeepAliveExec.get())) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "Global CPU Executor '" << pGlobalCPUExecutor->getName()
        << "': threads: " << pGlobalCPUExecutor->numActiveThreads() << "/"
        << pGlobalCPUExecutor->numThreads()
        << ", task queue: " << pGlobalCPUExecutor->getTaskQueueSize();
  }

  auto globalIOKeepAliveExec = folly::getGlobalIOExecutor();
  if (auto* pGlobalIOExecutor = dynamic_cast<folly::IOThreadPoolExecutor*>(
          globalIOKeepAliveExec.get())) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "Global IO Executor '" << pGlobalIOExecutor->getName()
        << "': threads: " << pGlobalIOExecutor->numActiveThreads() << "/"
        << pGlobalIOExecutor->numThreads();
  }
}

void PrestoServer::shutdownServer() {
  stopAnnouncer();

  PRESTO_SHUTDOWN_LOG(INFO) << "Stopping all periodic tasks";

  if (memoryChecker_ != nullptr) {
    memoryChecker_->stop();
  }
  periodicTaskManager_->stop();
  stopAdditionalPeriodicTasks();

  // Destroy entities here to ensure we won't get any messages after Server
  // object is gone and to have nice log in case shutdown gets stuck.
  PRESTO_SHUTDOWN_LOG(INFO) << "Destroying Task Resource";
  taskResource_.reset();
  PRESTO_SHUTDOWN_LOG(INFO) << "Destroying Task Manager";
  taskManager_.reset();
  PRESTO_SHUTDOWN_LOG(INFO) << "Destroying HTTP Server";
  httpServer_.reset();

  unregisterFileReadersAndWriters();
  unregisterFileSystems();
  unregisterConnectors();
  unregisterVeloxCudf();

  joinExecutors();

  if (cache_ != nullptr) {
    PRESTO_SHUTDOWN_LOG(INFO) << "Shutdown AsyncDataCache";
    cache_->shutdown();
  }
}

void PrestoServer::yieldTasks() {
  const auto timeslice = SystemConfig::instance()->taskRunTimeSliceMicros();
  if (timeslice <= 0) {
    return;
  }
  static std::atomic<int32_t> numYields = 0;
  const auto numQueued = driverCpuExecutor_->getTaskQueueSize();
  if (numQueued > 0) {
    numYields += taskManager_->yieldTasks(numQueued, timeslice);
  }
  if (numYields > 100'000) {
    LOG(INFO) << "Yielded " << numYields << " more threads.";
    numYields = 0;
  }
}

#ifdef __linux__
class BatchThreadFactory : public folly::NamedThreadFactory {
 public:
  explicit BatchThreadFactory(const std::string& name)
      : NamedThreadFactory{name} {}

  std::thread newThread(folly::Func&& func) override {
    return folly::NamedThreadFactory::newThread([_func = std::move(
                                                     func)]() mutable {
      sched_param param;
      param.sched_priority = 0;
      const int ret =
          pthread_setschedparam(pthread_self(), SCHED_BATCH, &param);
      VELOX_CHECK_EQ(
          ret, 0, "Failed to set a thread priority: {}", folly::errnoStr(ret));
      _func();
    });
  }
};
#endif

void PrestoServer::initializeThreadPools() {
  const auto hwConcurrency = folly::available_concurrency();
  auto* systemConfig = SystemConfig::instance();

  const auto numDriverCpuThreads = std::max<size_t>(
      systemConfig->driverNumCpuThreadsHwMultiplier() * hwConcurrency, 1);

  std::shared_ptr<folly::NamedThreadFactory> threadFactory;
  if (systemConfig->driverThreadsBatchSchedulingEnabled()) {
#ifdef __linux__
    threadFactory = std::make_shared<BatchThreadFactory>("Driver");
#else
    VELOX_FAIL("Batch scheduling policy can only be enabled on Linux");
#endif
  } else {
    threadFactory = std::make_shared<folly::NamedThreadFactory>("Driver");
  }

  driverExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
      numDriverCpuThreads, threadFactory);
  driverCpuExecutor_ = velox::checkedPointerCast<folly::CPUThreadPoolExecutor>(
      driverExecutor_.get());

  const auto numIoThreads = std::max<size_t>(
      systemConfig->httpServerNumIoThreadsHwMultiplier() * hwConcurrency, 1);
  httpSrvIoExecutor_ = std::make_shared<folly::IOThreadPoolExecutor>(
      numIoThreads, std::make_shared<folly::NamedThreadFactory>("HTTPSrvIO"));

  const auto numCpuThreads = std::max<size_t>(
      systemConfig->httpServerNumCpuThreadsHwMultiplier() * hwConcurrency, 1);
  httpSrvCpuExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
      numCpuThreads, std::make_shared<folly::NamedThreadFactory>("HTTPSrvCpu"));

  const auto numSpillerCpuThreads = std::max<size_t>(
      systemConfig->spillerNumCpuThreadsHwMultiplier() * hwConcurrency, 0);
  if (numSpillerCpuThreads > 0) {
    spillerExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
        numSpillerCpuThreads,
        std::make_shared<folly::NamedThreadFactory>("Spiller"));
    spillerCpuExecutor_ =
        velox::checkedPointerCast<folly::CPUThreadPoolExecutor>(
            spillerExecutor_.get());
  }
  const auto numExchangeHttpClientIoThreads = std::max<size_t>(
      systemConfig->exchangeHttpClientNumIoThreadsHwMultiplier() *
          folly::available_concurrency(),
      1);
  exchangeHttpIoExecutor_ = std::make_unique<folly::IOThreadPoolExecutor>(
      numExchangeHttpClientIoThreads,
      std::make_shared<folly::NamedThreadFactory>("ExchangeIO"));

  PRESTO_STARTUP_LOG(INFO) << "Exchange Http IO executor '"
                           << exchangeHttpIoExecutor_->getName() << "' has "
                           << exchangeHttpIoExecutor_->numThreads()
                           << " threads.";
  for (auto evb : exchangeHttpIoExecutor_->getAllEventBases()) {
    evb->setMaxLatency(
        std::chrono::milliseconds(
            systemConfig->exchangeIoEvbViolationThresholdMs()),
        []() { RECORD_METRIC_VALUE(kCounterExchangeIoEvbViolation, 1); },
        /*dampen=*/false);
  }

  const auto numExchangeHttpClientCpuThreads = std::max<size_t>(
      systemConfig->exchangeHttpClientNumCpuThreadsHwMultiplier() *
          folly::available_concurrency(),
      1);

  exchangeHttpCpuExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
      numExchangeHttpClientCpuThreads,
      std::make_shared<folly::NamedThreadFactory>("ExchangeCPU"));

  PRESTO_STARTUP_LOG(INFO) << "Exchange Http CPU executor '"
                           << exchangeHttpCpuExecutor_->getName() << "' has "
                           << exchangeHttpCpuExecutor_->numThreads()
                           << " threads.";

  if (systemConfig->exchangeEnableConnectionPool()) {
    PRESTO_STARTUP_LOG(INFO) << "Enable exchange Http Client connection pool.";
    exchangeSourceConnectionPool_ =
        std::make_unique<http::HttpClientConnectionPool>();
  }
}

std::unique_ptr<velox::cache::SsdCache> PrestoServer::setupSsdCache() {
  VELOX_CHECK_NULL(cacheExecutor_);
  auto* systemConfig = SystemConfig::instance();
  if (systemConfig->asyncCacheSsdGb() == 0) {
    return nullptr;
  }

  constexpr int32_t kNumSsdShards = 16;
  cacheExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
      kNumSsdShards, std::make_shared<folly::NamedThreadFactory>("SsdCache"));
  velox::cache::SsdCache::Config cacheConfig(
      systemConfig->asyncCacheSsdPath(),
      systemConfig->asyncCacheSsdGb() << 30,
      kNumSsdShards,
      cacheExecutor_.get(),
      systemConfig->asyncCacheSsdCheckpointGb() << 30,
      systemConfig->asyncCacheSsdDisableFileCow(),
      systemConfig->ssdCacheChecksumEnabled(),
      systemConfig->ssdCacheReadVerificationEnabled(),
      systemConfig->ssdCacheMaxEntries());
  PRESTO_STARTUP_LOG(INFO) << "Initializing SSD cache with "
                           << cacheConfig.toString();
  return std::make_unique<velox::cache::SsdCache>(cacheConfig);
}

void PrestoServer::initializeVeloxMemory() {
  auto* systemConfig = SystemConfig::instance();
  const uint64_t memoryGb = systemConfig->systemMemoryGb();
  PRESTO_STARTUP_LOG(INFO) << "Starting with node memory " << memoryGb << "GB";

  // Set up velox memory manager.
  velox::memory::MemoryManager::Options options;
  options.allocatorCapacity = memoryGb << 30;
  if (systemConfig->useMmapAllocator()) {
    options.useMmapAllocator = true;
  }
  options.checkUsageLeak = systemConfig->enableMemoryLeakCheck();
  options.trackDefaultUsage =
      systemConfig->enableSystemMemoryPoolUsageTracking();
  options.coreOnAllocationFailureEnabled =
      systemConfig->coreOnAllocationFailureEnabled();
  if (!systemConfig->memoryArbitratorKind().empty()) {
    options.arbitratorKind = systemConfig->memoryArbitratorKind();
    const uint64_t queryMemoryGb = systemConfig->queryMemoryGb();
    VELOX_USER_CHECK_LE(
        queryMemoryGb,
        memoryGb,
        "Query memory capacity must not be larger than system memory capacity");
    options.arbitratorCapacity = queryMemoryGb << 30;
    const uint64_t sharedArbitratorReservedMemoryGb = toCapacityOrThrow(
        systemConfig->sharedArbitratorReservedCapacity(),
        velox::config::CapacityUnit::GIGABYTE);
    VELOX_USER_CHECK_LE(
        sharedArbitratorReservedMemoryGb,
        queryMemoryGb,
        "Shared arbitrator reserved memory capacity must not be larger than "
        "query memory capacity");

    options.largestSizeClassPages = systemConfig->largestSizeClassPages();
    options.arbitrationStateCheckCb = velox::exec::memoryArbitrationStateCheck;

    using SharedArbitratorConfig = velox::memory::SharedArbitrator::ExtraConfig;
    options.extraArbitratorConfigs = {
        {std::string(SharedArbitratorConfig::kReservedCapacity),
         systemConfig->sharedArbitratorReservedCapacity()},
        {std::string(SharedArbitratorConfig::kMemoryPoolInitialCapacity),
         systemConfig->sharedArbitratorMemoryPoolInitialCapacity()},
        {std::string(SharedArbitratorConfig::kMemoryPoolReservedCapacity),
         systemConfig->sharedArbitratorMemoryPoolReservedCapacity()},
        {std::string(SharedArbitratorConfig::kMaxMemoryArbitrationTime),
         systemConfig->sharedArbitratorMaxMemoryArbitrationTime()},
        {std::string(SharedArbitratorConfig::kMemoryPoolMinFreeCapacity),
         systemConfig->sharedArbitratorMemoryPoolMinFreeCapacity()},
        {std::string(SharedArbitratorConfig::kMemoryPoolMinFreeCapacityPct),
         systemConfig->sharedArbitratorMemoryPoolMinFreeCapacityPct()},
        {std::string(SharedArbitratorConfig::kGlobalArbitrationEnabled),
         systemConfig->sharedArbitratorGlobalArbitrationEnabled()},
        {std::string(
             SharedArbitratorConfig::kFastExponentialGrowthCapacityLimit),
         systemConfig->sharedArbitratorFastExponentialGrowthCapacityLimit()},
        {std::string(SharedArbitratorConfig::kSlowCapacityGrowPct),
         systemConfig->sharedArbitratorSlowCapacityGrowPct()},
        {std::string(SharedArbitratorConfig::kCheckUsageLeak),
         folly::to<std::string>(systemConfig->enableMemoryLeakCheck())},
        {std::string(SharedArbitratorConfig::kMemoryPoolAbortCapacityLimit),
         systemConfig->sharedArbitratorMemoryPoolAbortCapacityLimit()},
        {std::string(SharedArbitratorConfig::kMemoryPoolMinReclaimBytes),
         systemConfig->sharedArbitratorMemoryPoolMinReclaimBytes()},
        {std::string(SharedArbitratorConfig::kMemoryReclaimThreadsHwMultiplier),
         systemConfig->sharedArbitratorMemoryReclaimThreadsHwMultiplier()},
        {std::string(
             SharedArbitratorConfig::kGlobalArbitrationMemoryReclaimPct),
         systemConfig->sharedArbitratorGlobalArbitrationMemoryReclaimPct()},
        {std::string(SharedArbitratorConfig::kGlobalArbitrationAbortTimeRatio),
         systemConfig->sharedArbitratorGlobalArbitrationAbortTimeRatio()},
        {std::string(SharedArbitratorConfig::kGlobalArbitrationWithoutSpill),
         systemConfig->sharedArbitratorGlobalArbitrationWithoutSpill()}};
  }
  velox::memory::initializeMemoryManager(options);
  PRESTO_STARTUP_LOG(INFO) << "Memory manager has been setup: "
                           << velox::memory::memoryManager()->toString();

  if (systemConfig->asyncDataCacheEnabled()) {
    std::unique_ptr<velox::cache::SsdCache> ssd = setupSsdCache();
    std::string cacheStr =
        ssd == nullptr ? "AsyncDataCache" : "AsyncDataCache with SSD";

    velox::cache::AsyncDataCache::Options cacheOptions{
        systemConfig->asyncCacheMaxSsdWriteRatio(),
        systemConfig->asyncCacheSsdSavableRatio(),
        systemConfig->asyncCacheMinSsdSavableBytes(),
        systemConfig->asyncCacheNumShards(),
        systemConfig->asyncCacheSsdFlushThresholdBytes()};
    cache_ = velox::cache::AsyncDataCache::create(
        velox::memory::memoryManager()->allocator(),
        std::move(ssd),
        cacheOptions);
    velox::cache::AsyncDataCache::setInstance(cache_.get());
    PRESTO_STARTUP_LOG(INFO) << cacheStr << " has been setup";

    if (isCacheTtlEnabled()) {
      velox::cache::CacheTTLController::create(*cache_);
      PRESTO_STARTUP_LOG(INFO) << fmt::format(
          "Cache TTL is enabled, with TTL {} enforced every {}.",
          velox::succinctMillis(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  systemConfig->cacheVeloxTtlThreshold())
                  .count()),
          velox::succinctMillis(
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  systemConfig->cacheVeloxTtlCheckInterval())
                  .count()));
    }
  } else {
    VELOX_CHECK_EQ(
        systemConfig->asyncCacheSsdGb(),
        0,
        "Async data cache cannot be disabled if ssd cache is enabled");
  }
}

void PrestoServer::stop() {
  // Make sure we only go here once and change the state under the lock.
  {
    auto writeLockedShuttingDown = shuttingDown_.wlock();
    if (*writeLockedShuttingDown) {
      return;
    }

    PRESTO_SHUTDOWN_LOG(INFO) << "Shutdown has been requested. "
                                 "Setting node state to 'shutting down'.";
    *writeLockedShuttingDown = true;
    setNodeState(NodeState::kShuttingDown);
  }

  auto shutdownOnsetSec = SystemConfig::instance()->shutdownOnsetSec();
  PRESTO_SHUTDOWN_LOG(INFO)
      << "Waiting for " << shutdownOnsetSec
      << " second(s) before proceeding with the shutdown...";
  // Give coordinator some time to receive our new node state and stop sending
  // any tasks.
  std::this_thread::sleep_for(std::chrono::seconds(shutdownOnsetSec));

  taskManager_->shutdown();

  // Give coordinator some time to request tasks stats for completed or failed
  // tasks.
  std::this_thread::sleep_for(std::chrono::seconds(shutdownOnsetSec));

  if (httpServer_) {
    PRESTO_SHUTDOWN_LOG(INFO)
        << "All tasks are completed. Stopping HTTP Server...";
    httpServer_->stop();
    PRESTO_SHUTDOWN_LOG(INFO) << "HTTP Server stopped.";
  }
}

size_t PrestoServer::numDriverThreads() const {
  VELOX_CHECK(
      driverExecutor_ != nullptr,
      "Driver executor is expected to be not null, but it is null!");
  return driverCpuExecutor_->numThreads();
}

void PrestoServer::detachWorker() {
  auto readLockedShuttingDown = shuttingDown_.rlock();
  if (!*readLockedShuttingDown && nodeState() == NodeState::kActive) {
    // Benefit of shutting down is that the queries that aren't stuck yet will
    // be finished.  While stopping announcement would kill them.
    LOG(WARNING) << "Changing node status to SHUTTING_DOWN.";
    setNodeState(NodeState::kShuttingDown);
  }
}

void PrestoServer::maybeAttachWorker() {
  auto readLockedShuttingDown = shuttingDown_.rlock();
  if (!*readLockedShuttingDown && nodeState() == NodeState::kShuttingDown) {
    LOG(WARNING) << "Changing node status to ACTIVE.";
    setNodeState(NodeState::kActive);
  }
}

void PrestoServer::setNodeState(NodeState nodeState) {
  nodeState_ = nodeState;
  updateAnnouncerDetails();
}

void PrestoServer::enableAnnouncer(bool enable) {
  if (announcer_ != nullptr) {
    announcer_->enableRequest(enable);
  }
}

void PrestoServer::initializeCoordinatorDiscoverer() {
  // Do not create CoordinatorDiscoverer if we don't have discovery uri.
  if (SystemConfig::instance()->discoveryUri().has_value()) {
    coordinatorDiscoverer_ = std::make_shared<CoordinatorDiscoverer>();
  }
}

void PrestoServer::updateAnnouncerDetails() {
  if (announcer_ != nullptr) {
    announcer_->setDetails(
        fmt::format("State: {}.", nodeState2String(nodeState_)));
  }
}

void PrestoServer::addServerPeriodicTasks() {
  periodicTaskManager_->addTask(
      [server = this]() { server->populateMemAndCPUInfo(); },
      1'000'000, // 1 second
      "populate_mem_cpu_info");

  periodicTaskManager_->addTask(
      [start = start_]() {
        const auto seconds = std::chrono::duration_cast<std::chrono::seconds>(
                                 std::chrono::steady_clock::now() - start)
                                 .count();
        RECORD_METRIC_VALUE(kCounterWorkerRuntimeUptimeSecs, seconds);
      },
      2'000'000, // 2 seconds
      "worker_runtime_uptime_secs");

  const auto timeslice = SystemConfig::instance()->taskRunTimeSliceMicros();
  if (timeslice > 0) {
    periodicTaskManager_->addTask(
        [server = this]() { server->yieldTasks(); }, timeslice, "yield_tasks");
  }

  if (isCacheTtlEnabled()) {
    const int64_t ttlThreshold =
        std::chrono::duration_cast<std::chrono::seconds>(
            SystemConfig::instance()->cacheVeloxTtlThreshold())
            .count();
    const int64_t ttlCheckInterval =
        std::chrono::duration_cast<std::chrono::microseconds>(
            SystemConfig::instance()->cacheVeloxTtlCheckInterval())
            .count();
    periodicTaskManager_->addTask(
        [ttlThreshold]() {
          if (auto* cacheTTLController =
                  velox::cache::CacheTTLController::getInstance()) {
            cacheTTLController->applyTTL(ttlThreshold);
          }
        },
        ttlCheckInterval,
        "cache_ttl");
  }

  if (cachePeriodicPersistenceEnabled()) {
    PRESTO_STARTUP_LOG(INFO)
        << "Initializing cache periodic full persistence task...";
    auto* cache = velox::cache::AsyncDataCache::getInstance();
    VELOX_CHECK_NOT_NULL(cache);
    auto* ssdCache = cache->ssdCache();
    VELOX_CHECK_NOT_NULL(ssdCache);
    const auto* systemConfig = SystemConfig::instance();
    const int64_t cacheFullPersistenceIntervalUs =
        std::chrono::duration_cast<std::chrono::microseconds>(
            systemConfig->asyncCachePersistenceInterval())
            .count();
    periodicTaskManager_->addTask(
        [cache, ssdCache]() {
          try {
            if (!ssdCache->startWrite()) {
              return;
            }
            LOG(INFO) << "Flush in-memory cache to SSD...";
            cache->saveToSsd();
            ssdCache->waitForWriteToFinish();
            LOG(INFO) << "Flushing in-memory cache to SSD completed.";
          } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to persistent cache to SSD: " << e.what();
          }
        },
        cacheFullPersistenceIntervalUs,
        "cache_full_persistence");
  }
}

void PrestoServer::createPeriodicMemoryChecker() {
  // The call below will either produce nullptr or unique pointer to an instance
  // of LinuxMemoryChecker.
  memoryChecker_ = createMemoryChecker();
}

std::shared_ptr<velox::exec::TaskListener> PrestoServer::getTaskListener() {
  return nullptr;
}

std::shared_ptr<velox::exec::ExprSetListener>
PrestoServer::getExprSetListener() {
  return nullptr;
}

std::shared_ptr<facebook::velox::exec::SplitListenerFactory>
PrestoServer::getSplitListenerFactory() {
  return nullptr;
}

std::vector<std::unique_ptr<proxygen::RequestHandlerFactory>>
PrestoServer::getHttpServerFilters() const {
  std::vector<std::unique_ptr<proxygen::RequestHandlerFactory>> filters;
  const auto* systemConfig = SystemConfig::instance();
  if (systemConfig->enableHttpAccessLog()) {
    filters.push_back(
        std::make_unique<http::filters::AccessLogFilterFactory>());
  }

  if (systemConfig->enableHttpStatsFilter()) {
    filters.push_back(std::make_unique<http::filters::StatsFilterFactory>());
  }

  if (systemConfig->enableHttpEndpointLatencyFilter()) {
    filters.push_back(
        std::make_unique<http::filters::HttpEndpointLatencyFilterFactory>(
            httpServer_.get()));
  }

  // Always add the authentication filter to make sure the worker configuration
  // is in line with the overall cluster configuration e.g. cannot have a worker
  // without JWT enabled.
  filters.push_back(
      std::make_unique<http::filters::InternalAuthenticationFilterFactory>());
  return filters;
}

std::vector<std::string> PrestoServer::registerVeloxConnectors(
    const fs::path& configDirectoryPath) {
  static const std::string kPropertiesExtension = ".properties";

  const auto numConnectorCpuThreads = std::max<size_t>(
      SystemConfig::instance()->connectorNumCpuThreadsHwMultiplier() *
          folly::available_concurrency(),
      0);
  if (numConnectorCpuThreads > 0) {
    connectorCpuExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
        numConnectorCpuThreads,
        std::make_shared<folly::NamedThreadFactory>("ConnectorCPU"));

    PRESTO_STARTUP_LOG(INFO)
        << "Connector CPU executor has " << connectorCpuExecutor_->numThreads()
        << " threads.";
  }

  const auto numConnectorIoThreads = std::max<size_t>(
      SystemConfig::instance()->connectorNumIoThreadsHwMultiplier() *
          folly::available_concurrency(),
      0);
  if (numConnectorIoThreads > 0) {
    connectorIoExecutor_ = std::make_unique<folly::IOThreadPoolExecutor>(
        numConnectorIoThreads,
        std::make_shared<folly::NamedThreadFactory>("ConnectorIO"));

    PRESTO_STARTUP_LOG(INFO)
        << "Connector IO executor has " << connectorIoExecutor_->numThreads()
        << " threads.";
  }

  std::vector<std::string> catalogNames;
  for (const auto& entry :
       fs::directory_iterator(configDirectoryPath / "catalog")) {
    if (entry.path().extension() == kPropertiesExtension) {
      auto fileName = entry.path().filename().string();
      auto catalogName =
          fileName.substr(0, fileName.size() - kPropertiesExtension.size());

      auto connectorConf = util::readConfig(entry.path());
      auto connectorName =
          util::requiredProperty(connectorConf, kConnectorName);

      util::migrateLegacyHiveParquetKeys(connectorName, connectorConf);

      PRESTO_STARTUP_LOG(INFO)
          << "Registered catalog property keys from " << entry.path() << ":\n"
          << logConnectorConfigPropertyKeys(connectorConf);

      std::shared_ptr<const velox::config::ConfigBase> properties =
          std::make_shared<const velox::config::ConfigBase>(
              std::move(connectorConf));

      auto protocolConnectorId =
          util::getOptionalProperty(*properties, kProtocolConnectorId, "");
      if (!protocolConnectorId.empty() &&
          !hasPrestoToVeloxConnector(protocolConnectorId)) {
        PRESTO_STARTUP_LOG(INFO)
            << "Registering PrestoToVeloxConnector " << protocolConnectorId
            << " using connector " << connectorName;

        registerPrestoToVeloxConnector(protocolConnectorId, connectorName);
      }

      catalogNames.emplace_back(catalogName);

      PRESTO_STARTUP_LOG(INFO) << "Registering catalog " << catalogName
                               << " using connector " << connectorName;

      // make sure connector type is supported
      getPrestoToVeloxConnector(connectorName);
      auto connector = getConnectorFactory(connectorName)
                           ->newConnector(
                               catalogName,
                               std::move(properties),
                               connectorIoExecutor_.get(),
                               connectorCpuExecutor_.get());
      velox::connector::registerConnector(connector);
    }
  }
  return catalogNames;
}

void PrestoServer::registerSystemConnector() {
  PRESTO_STARTUP_LOG(INFO) << "Registering system catalog "
                           << " using connector SystemConnector";
  VELOX_CHECK(taskManager_);
  auto systemConnector =
      std::make_shared<SystemConnector>("$system@system", taskManager_.get());
  velox::connector::registerConnector(systemConnector);
}

void PrestoServer::unregisterConnectors() {
  PRESTO_SHUTDOWN_LOG(INFO) << "Unregistering connectors";
  velox::connector::ConnectorRegistry::unregisterAll();
  PRESTO_SHUTDOWN_LOG(INFO) << "Unregistered all connectors";
}

void PrestoServer::registerShuffleInterfaceFactories() {
  operators::ShuffleInterfaceFactory::registerFactory(
      operators::LocalPersistentShuffleFactory::kShuffleName.toString(),
      std::make_unique<operators::LocalPersistentShuffleFactory>());
}

void PrestoServer::registerCustomOperators() {
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::IcebergMergeProcessorTranslator>());
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::PartitionAndSerializeTranslator>());
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::ShuffleWriteTranslator>());
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::ShuffleReadTranslator>());
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::MaterializedOutputTranslator>());
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::MaterializedExchangeTranslator>());

  // Todo - Split Presto & Presto-on-Spark server into different classes
  // which will allow server specific operator registration.
  velox::exec::Operator::registerOperator(
      std::make_unique<operators::BroadcastWriteTranslator>());

  // Register RPC plan node translator for async RPC execution.
  // This enables RPCOperator to be created from RPCNode plan nodes
  // when fb_llm_inference is detected.
  velox::exec::rpc::registerRPCPlanNodeTranslator();
  // Table functions translator.
  velox::exec::Operator::registerOperator(
      std::make_unique<tvf::TableFunctionTranslator>());
}

void PrestoServer::registerFunctions() {
  const SystemConfig* FOLLY_NONNULL const systemConfig =
      SystemConfig::instance();
  VELOX_CHECK_NOT_NULL(systemConfig);
  functions::registerPrestoScalarFunctions(
      prestoBuiltinFunctionPrefix_,
      !systemConfig->legacyTimestampWithTimezone());
  velox::aggregate::prestosql::registerAllAggregateFunctions(
      prestoBuiltinFunctionPrefix_);
  velox::window::prestosql::registerAllWindowFunctions(
      prestoBuiltinFunctionPrefix_);

  if (velox::connector::hasConnector(
          velox::connector::hive::HiveConnectorFactory::kHiveConnectorName) ||
      velox::connector::hasConnector("hive-hadoop2")) {
    hive::functions::registerHiveNativeFunctions();
  }

#ifdef PRESTO_ENABLE_THETA_SKETCH
  functions::aggregate::theta_sketch::registerAllThetaSketchFunctions(
      prestoBuiltinFunctionPrefix_);
#endif

#ifdef PRESTO_ENABLE_KLL_SKETCH
  functions::registerAllKllSketchFunctions(prestoBuiltinFunctionPrefix_);
#endif

  tvf::registerAllTableFunctions(prestoBuiltinFunctionPrefix_);
}

void PrestoServer::registerRemoteFunctions() {
#ifdef PRESTO_ENABLE_REMOTE_FUNCTIONS
  auto* systemConfig = SystemConfig::instance();
  if (auto dirPath =
          systemConfig->remoteFunctionServerSignatureFilesDirectoryPath()) {
    PRESTO_STARTUP_LOG(INFO)
        << "Registering remote functions from path: " << *dirPath;
    if (auto remoteLocation = systemConfig->remoteFunctionServerLocation()) {
      const auto catalogName = systemConfig->remoteFunctionServerCatalogName();
      const auto serdeName = systemConfig->remoteFunctionServerSerde();
      size_t registeredCount = presto::registerRemoteFunctions(
          *dirPath, *remoteLocation, catalogName, serdeName);

      PRESTO_STARTUP_LOG(INFO)
          << registeredCount << " remote functions registered in the '"
          << catalogName << "' catalog.";
    } else {
      VELOX_FAIL(
          "To register remote functions you need to specify the remote server "
          "location using '{}', '{}' or '{}' or {}.",
          SystemConfig::kRemoteFunctionServerThriftAddress,
          SystemConfig::kRemoteFunctionServerThriftPort,
          SystemConfig::kRemoteFunctionServerThriftUdsPath,
          SystemConfig::kRemoteFunctionServerRestURL);
    }
  }
#endif
}

void PrestoServer::registerVectorSerdes() {
  if (!velox::isRegisteredVectorSerde()) {
    velox::serializer::presto::PrestoVectorSerde::registerVectorSerde();
  }
  if (!velox::isRegisteredNamedVectorSerde("Presto")) {
    velox::serializer::presto::PrestoVectorSerde::registerNamedVectorSerde();
  }
  if (!velox::isRegisteredNamedVectorSerde("CompactRow")) {
    velox::serializer::CompactRowVectorSerde::registerNamedVectorSerde();
  }
  if (!velox::isRegisteredNamedVectorSerde("UnsafeRow")) {
    velox::serializer::spark::UnsafeRowVectorSerde::registerNamedVectorSerde();
  }
}

void PrestoServer::registerFileSinks() {
  velox::dwio::common::registerFileSinks();
}

void PrestoServer::registerFileSystems() {
  velox::filesystems::registerLocalFileSystem();
  velox::filesystems::registerS3FileSystem();
  velox::filesystems::registerHdfsFileSystem();
  velox::filesystems::registerGcsFileSystem();
  velox::filesystems::registerAbfsFileSystem();
}

void PrestoServer::unregisterFileSystems() {
  velox::filesystems::finalizeS3FileSystem();
}

void PrestoServer::registerMemoryArbitrators() {
  velox::memory::SharedArbitrator::registerFactory();
}

void PrestoServer::registerFileReadersAndWriters() {
  velox::dwrf::registerDwrfReaderFactory();
  velox::dwrf::registerDwrfWriterFactory();
  velox::orc::registerOrcReaderFactory();
  velox::parquet::registerParquetReaderFactory();
  velox::parquet::registerParquetWriterFactory();
  if (SystemConfig::instance()->textWriterEnabled()) {
    velox::text::registerTextWriterFactory();
  }
  if (SystemConfig::instance()->textReaderEnabled()) {
    velox::text::registerTextReaderFactory();
  }
}

void PrestoServer::unregisterFileReadersAndWriters() {
  velox::dwrf::unregisterDwrfReaderFactory();
  velox::dwrf::unregisterDwrfWriterFactory();
  velox::parquet::unregisterParquetReaderFactory();
  velox::parquet::unregisterParquetWriterFactory();
  if (SystemConfig::instance()->textWriterEnabled()) {
    velox::text::unregisterTextWriterFactory();
  }
  if (SystemConfig::instance()->textReaderEnabled()) {
    velox::text::unregisterTextReaderFactory();
  }
}

void PrestoServer::registerStatsCounters() {
  registerPrestoMetrics(
      SystemConfig::instance()->enableHttpRequestSizeHistogram());
  velox::registerVeloxMetrics();
  velox::filesystems::registerS3Metrics();
}

std::string PrestoServer::getLocalIp() const {
  using boost::asio::ip::tcp;
  boost::asio::io_service io_service;
  tcp::resolver resolver(io_service);
  tcp::resolver::query query(boost::asio::ip::host_name(), kHttp);
  tcp::resolver::iterator it = resolver.resolve(query);
  while (it != tcp::resolver::iterator()) {
    boost::asio::ip::address addr = (it++)->endpoint().address();
    // simple check to see if the address is not ::
    if (addr.to_string().length() > 4) {
      return fmt::format("{}", addr.to_string());
    }
  }
  VELOX_FAIL(
      "Could not infer Node IP. Please specify node.internal-address in the node.properties file.");
}

std::string PrestoServer::getBaseSpillDirectory() const {
  return SystemConfig::instance()->spillerSpillPath().value_or("");
}

void PrestoServer::enableWorkerStatsReporting() {
  // This flag must be set to register the counters.
  facebook::velox::BaseStatsReporter::registered = true;
  registerStatsCounters();
}

void PrestoServer::initVeloxPlanValidator() {
  VELOX_CHECK_NULL(planValidator_);
  planValidator_ = std::make_unique<VeloxPlanValidator>();
}

VeloxPlanValidator* PrestoServer::getVeloxPlanValidator() {
  return planValidator_.get();
}

void PrestoServer::populateMemAndCPUInfo() {
  auto systemConfig = SystemConfig::instance();
  const int64_t nodeMemoryGb = systemConfig->systemMemoryGb();
  protocol::MemoryInfo memoryInfo{
      {double(nodeMemoryGb), protocol::DataUnit::GIGABYTE}};

  // Fill the only memory pool info (general)
  auto& poolInfo = memoryInfo.pools["general"];

  // Fill global pool fields.
  poolInfo.maxBytes = nodeMemoryGb * 1024 * 1024 * 1024;
  poolInfo.reservedRevocableBytes = 0;

  // Fill basic per-query fields.
  const auto* queryCtxMgr = taskManager_->getQueryContextManager();
  size_t numContexts{0};
  queryCtxMgr->visitAllContexts([&](const protocol::QueryId& queryId,
                                    const velox::core::QueryCtx* queryCtx) {
    const protocol::Long bytes = queryCtx->pool()->usedBytes();
    poolInfo.queryMemoryReservations.insert({queryId, bytes});
    // TODO(spershin): Might want to see what Java exports and export similar
    // info (like child memory pools).
    poolInfo.queryMemoryAllocations.insert(
        {queryId, {protocol::MemoryAllocation{"total", bytes}}});
    ++numContexts;
    poolInfo.reservedBytes += bytes;
  });
  RECORD_METRIC_VALUE(kCounterNumQueryContexts, numContexts);
  RECORD_METRIC_VALUE(
      kCounterMemoryManagerTotalBytes,
      velox::memory::memoryManager()->getTotalBytes());

  // Empty when no checker is installed, so the metric time series stays
  // absent (not zero) in that case; see PeriodicMemoryChecker::sampleAndRecord.
  memoryInfo.systemMemoryBytes =
      memoryChecker_ ? memoryChecker_->sampleAndRecord() : nullptr;

  cpuMon_.update();
  checkOverload();
  **memoryInfo_.wlock() = std::move(memoryInfo);

  // In-memory AsyncDataCache footprint (evictable/reclaimable); SSD-resident
  // bytes are excluded as they do not contribute to RAM pressure. Computed here
  // (this task runs periodically) rather than in fetchNodeStatus(), because
  // refreshStats() walks the cache shards and fetchNodeStatus() serves every
  // /v1/status poll on every worker. 0 when no cache instance exists.
  int64_t asyncDataCacheBytes = 0;
  if (auto* cache = velox::cache::AsyncDataCache::getInstance()) {
    const auto cacheStats = cache->refreshStats();
    asyncDataCacheBytes = cacheStats.tinySize + cacheStats.largeSize +
        cacheStats.tinyPadding + cacheStats.largePadding;
  }
  asyncDataCacheBytes_.store(asyncDataCacheBytes, std::memory_order_relaxed);
}

void PrestoServer::checkOverload() {
  auto systemConfig = SystemConfig::instance();

  const auto overloadedThresholdMemBytes =
      systemConfig->workerOverloadedThresholdMemGb() * 1024 * 1024 * 1024;
  if (overloadedThresholdMemBytes > 0) {
    const auto currentUsedMemoryBytes = (memoryChecker_ != nullptr)
        ? memoryChecker_->systemUsedMemoryBytes()
        : 0;
    const bool memOverloaded =
        (currentUsedMemoryBytes > overloadedThresholdMemBytes);
    if (memOverloaded && !memOverloaded_) {
      LOG(WARNING) << "OVERLOAD: Server memory is overloaded. Currently used: "
                   << velox::succinctBytes(currentUsedMemoryBytes)
                   << ", including tracked: "
                   << velox::succinctBytes(
                          velox::memory::memoryManager()->getTotalBytes())
                   << ", threshold: "
                   << velox::succinctBytes(overloadedThresholdMemBytes);
    } else if (!memOverloaded && memOverloaded_) {
      LOG(INFO)
          << "OVERLOAD: Server memory is no longer overloaded. Currently used: "
          << velox::succinctBytes(currentUsedMemoryBytes)
          << ", including tracked: "
          << velox::succinctBytes(
                 velox::memory::memoryManager()->getTotalBytes())
          << ", threshold: "
          << velox::succinctBytes(overloadedThresholdMemBytes);
    }
    RECORD_METRIC_VALUE(kCounterOverloadedMem, memOverloaded ? 100 : 0);
    memOverloaded_ = memOverloaded;
  }

  static const auto hwConcurrency = folly::available_concurrency();
  const auto overloadedThresholdCpuPct =
      systemConfig->workerOverloadedThresholdCpuPct();
  const auto overloadedThresholdQueuedDrivers = hwConcurrency *
      systemConfig->workerOverloadedThresholdNumQueuedDriversHwMultiplier();
  if (overloadedThresholdCpuPct > 0 && overloadedThresholdQueuedDrivers > 0) {
    const auto currentUsedCpuPct = cpuMon_.getCPULoadPct();
    const auto currentQueuedDrivers = taskManager_->numQueuedDrivers();
    const bool cpuOverloaded =
        (currentUsedCpuPct > overloadedThresholdCpuPct) &&
        (currentQueuedDrivers > overloadedThresholdQueuedDrivers);
    if (cpuOverloaded && !cpuOverloaded_) {
      LOG(WARNING) << "OVERLOAD: Server CPU is overloaded. Currently used: "
                   << currentUsedCpuPct
                   << "% CPU (threshold: " << overloadedThresholdCpuPct
                   << "%), " << currentQueuedDrivers
                   << " queued drivers (threshold: "
                   << overloadedThresholdQueuedDrivers << ")";
    } else if (!cpuOverloaded && cpuOverloaded_) {
      LOG(INFO)
          << "OVERLOAD: Server CPU is no longer overloaded. Currently used: "
          << currentUsedCpuPct
          << "% CPU (threshold: " << overloadedThresholdCpuPct << "%), "
          << currentQueuedDrivers
          << " queued drivers (threshold: " << overloadedThresholdQueuedDrivers
          << ")";
    }
    RECORD_METRIC_VALUE(kCounterOverloadedCpu, cpuOverloaded ? 100 : 0);
    cpuOverloaded_ = cpuOverloaded;
  }

  // Determine if the server is overloaded. We require both memory and CPU to be
  // not overloaded for some time (continuous period) to consider the server as
  // not overloaded.
  if (memOverloaded_ || cpuOverloaded_) {
    lastOverloadedTime_ = std::chrono::steady_clock::now();
  }
  const bool serverOverloaded = (cpuOverloaded_ || memOverloaded_) ||
      (lastOverloadedTime_.has_value() &&
       std::chrono::steady_clock::now() - lastOverloadedTime_.value() <
           std::chrono::seconds(
               systemConfig->workerOverloadedCooldownPeriodSec()));

  if (serverOverloaded && !serverOverloaded_) {
    LOG(WARNING) << "OVERLOAD: Server is overloaded.";
  } else if (!serverOverloaded && serverOverloaded_) {
    LOG(INFO) << "OVERLOAD: Server is no longer overloaded.";
  }
  RECORD_METRIC_VALUE(kCounterOverloaded, serverOverloaded ? 100 : 0);
  serverOverloaded_ = serverOverloaded;

  if (systemConfig->workerOverloadedTaskQueuingEnabled()) {
    taskManager_->setServerOverloaded(serverOverloaded_);
  }
  taskManager_->maybeStartNextQueuedTask();
}

static protocol::Duration getUptime(
    std::chrono::steady_clock::time_point& start) {
  auto seconds = std::chrono::duration_cast<std::chrono::seconds>(
                     std::chrono::steady_clock::now() - start)
                     .count();
  if (seconds >= 86400) {
    return protocol::Duration(seconds / 86400.0, protocol::TimeUnit::DAYS);
  }
  if (seconds >= 3600) {
    return protocol::Duration(seconds / 3600.0, protocol::TimeUnit::HOURS);
  }
  if (seconds >= 60) {
    return protocol::Duration(seconds / 60.0, protocol::TimeUnit::MINUTES);
  }

  return protocol::Duration(seconds, protocol::TimeUnit::SECONDS);
}

void PrestoServer::reportMemoryInfo(proxygen::ResponseHandler* downstream) {
  http::sendOkResponse(downstream, json(**memoryInfo_.rlock()));
}

void PrestoServer::reportServerInfo(proxygen::ResponseHandler* downstream) {
  const protocol::ServerInfo serverInfo{
      {nodeVersion_},
      environment_,
      false,
      false,
      std::make_shared<protocol::Duration>(getUptime(start_))};
  http::sendOkResponse(downstream, json(serverInfo));
}

void PrestoServer::reportNodeStatus(proxygen::ResponseHandler* downstream) {
  http::sendOkResponse(downstream, json(fetchNodeStatus()));
}

void PrestoServer::handleGracefulShutdown(
    const std::vector<std::unique_ptr<folly::IOBuf>>& body,
    proxygen::ResponseHandler* downstream) {
  std::string bodyContent =
      folly::trimWhitespace(body[0]->moveToFbString()).toString();
  if (body.size() == 1 && bodyContent == http::kShuttingDown) {
    LOG(INFO) << "Shutdown requested";
    if (nodeState() == NodeState::kActive) {
      // Run stop() in a separate thread to avoid blocking the main HTTP handler
      // and ensure a timely 200 OK response to the client.
      std::thread([this]() { this->stop(); }).detach();
    } else {
      LOG(INFO) << "Node is inactive or shutdown is already requested";
    }
    http::sendOkResponse(downstream);
  } else {
    LOG(ERROR) << "Bad Request. Received body content: " << bodyContent;
    http::sendErrorResponse(downstream, "Bad Request", http::kHttpBadRequest);
  }
}

void PrestoServer::registerSidecarEndpoints() {
  VELOX_CHECK(httpServer_);
  httpServer_->registerGet(
      "/v1/properties/session",
      [this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        const auto* sessionProperties = SessionProperties::instance();
        http::sendOkResponse(downstream, sessionProperties->serialize());
      });
  httpServer_->registerGet(
      "/v1/functions",
      [prefix = prestoBuiltinFunctionPrefix_](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
          proxygen::ResponseHandler* downstream) {
        http::sendOkResponse(
            downstream, getFunctionsMetadata(prefix, /*catalog=*/std::nullopt));
      });
  httpServer_->registerGet(
      R"(/v1/functions/([^/]+))",
      [prefix = prestoBuiltinFunctionPrefix_](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::string>& pathMatch) {
        return new http::CallbackRequestHandler(
            [catalog = pathMatch[1], prefix](
                proxygen::HTTPMessage* /*message*/,
                std::vector<std::unique_ptr<folly::IOBuf>>& /*body*/,
                proxygen::ResponseHandler* downstream) {
              http::sendOkResponse(
                  downstream, getFunctionsMetadata(prefix, catalog));
            });
      });
  httpServer_->registerPost(
      "/v1/expressions",
      [this](
          proxygen::HTTPMessage* message,
          const std::vector<std::string>& /*pathMatch*/) {
        // Extract header values eagerly: the async closure must not retain a
        // pointer into the handler object, which may be destroyed before the
        // CPU-executor task runs.
        const auto& httpHeaders = message->getHeaders();
        auto optimizerLevel =
            httpHeaders.getSingleOrEmpty(kOptimizerLevelHeader);
        auto timezone = httpHeaders.getSingleOrEmpty(kTimezoneHeader);
        auto sessionStartTime =
            httpHeaders.getSingleOrEmpty(kSessionStartTimeHeader);
        return new http::CallbackRequestHandler(
            [this,
             optimizerLevel = std::move(optimizerLevel),
             timezone = std::move(timezone),
             sessionStartTime = std::move(sessionStartTime)](
                proxygen::HTTPMessage* /*message*/,
                std::vector<std::unique_ptr<folly::IOBuf>>& body,
                proxygen::ResponseHandler* downstream,
                std::shared_ptr<http::CallbackRequestHandlerState>
                    handlerState) {
              // Extract body on the I/O thread before dispatching to the CPU
              // executor, consistent with createOrUpdateTaskImpl.
              auto bodyStr = util::extractMessageBody(body);
              folly::via(
                  httpSrvCpuExecutor_.get(),
                  [this,
                   optimizerLevel = std::move(optimizerLevel),
                   timezone = std::move(timezone),
                   sessionStartTime = std::move(sessionStartTime),
                   bodyStr = std::move(bodyStr)]() {
                    return getOptimizedExpressions(
                        optimizerLevel,
                        timezone,
                        sessionStartTime,
                        std::move(bodyStr),
                        driverExecutor_.get(),
                        nativeWorkerPool_.get());
                  })
                  .thenValue([](auto&& result) {
                    // Serialize on the CPU executor so the I/O thread only
                    // transmits pre-built bytes.
                    return util::dumpJson(json(result));
                  })
                  .via(
                      folly::getKeepAliveToken(
                          folly::EventBaseManager::get()->getEventBase()))
                  .thenValue([downstream, handlerState](std::string body) {
                    if (!handlerState->requestExpired()) {
                      http::sendOkResponse(downstream, body);
                    }
                  })
                  .thenError(
                      folly::tag_t<std::exception>{},
                      [downstream, handlerState](auto&& e) {
                        LOG(ERROR)
                            << "getOptimizedExpressions error: " << e.what();
                        if (!handlerState->requestExpired()) {
                          http::sendErrorResponse(downstream, e.what());
                        }
                      });
            });
      });

  httpServer_->registerPost(
      "/v1/velox/plan",
      [this](
          proxygen::HTTPMessage* /*message*/,
          const std::vector<std::string>& /*pathMatch*/) {
        return new http::CallbackRequestHandler(
            [this](
                proxygen::HTTPMessage* /*message*/,
                std::vector<std::unique_ptr<folly::IOBuf>>& body,
                proxygen::ResponseHandler* downstream,
                std::shared_ptr<http::CallbackRequestHandlerState>
                    handlerState) {
              auto planFragmentJson = util::extractMessageBody(body);
              folly::via(
                  httpSrvCpuExecutor_.get(),
                  [this, planFragmentJson = std::move(planFragmentJson)]() {
                    return prestoToVeloxPlanConversion(
                        planFragmentJson,
                        nativeWorkerPool_.get(),
                        getVeloxPlanValidator());
                  })
                  .thenValue([](auto&& response) {
                    // Serialize on the CPU executor so the I/O thread only
                    // transmits pre-built bytes.
                    const uint16_t status = response.failures.empty()
                        ? http::kHttpOk
                        : http::kHttpUnprocessableContent;
                    return std::make_pair(
                        status, util::dumpJson(json(response)));
                  })
                  .via(
                      folly::getKeepAliveToken(
                          folly::EventBaseManager::get()->getEventBase()))
                  .thenValue([downstream, handlerState](
                                 std::pair<uint16_t, std::string> p) {
                    if (!handlerState->requestExpired()) {
                      proxygen::ResponseBuilder(downstream)
                          .status(p.first, "")
                          .header(
                              proxygen::HTTP_HEADER_CONTENT_TYPE,
                              http::kMimeTypeApplicationJson)
                          .body(p.second)
                          .sendWithEOM();
                    }
                  })
                  .thenError(
                      folly::tag_t<std::exception>{},
                      [downstream, handlerState](auto&& e) {
                        LOG(ERROR) << "prestoToVeloxPlanConversion error: "
                                   << e.what();
                        if (!handlerState->requestExpired()) {
                          http::sendErrorResponse(downstream, e.what());
                        }
                      });
            });
      });
}

protocol::NodeStatus PrestoServer::fetchNodeStatus() {
  auto systemConfig = SystemConfig::instance();
  const int64_t nodeMemoryGb = systemConfig->systemMemoryGb();

  const double cpuLoadPct{cpuMon_.getCPULoadPct()};

  // 'nonHeapUsed' is a JVM/GC concept that does not apply to native workers.
  // Kept at 0 to avoid breaking existing tooling that consumes this field; it
  // could be changed to a not-applicable value (e.g. -1) in the future. Native
  // memory is reported via the dedicated fields below.
  const int64_t nonHeapUsed = 0;

  // In-memory AsyncDataCache footprint (evictable/reclaimable), sampled off the
  // serving path by populateMemAndCPUInfo(); read the cached value here so the
  // refreshStats() cache-shard walk never runs on the /v1/status poll path.
  const int64_t asyncDataCacheBytes =
      asyncDataCacheBytes_.load(std::memory_order_relaxed);

  // Query memory (non-evictable): sum of per-query pool reservations, already
  // aggregated per memory pool in populateMemAndCPUInfo(). Reservations are
  // rounded up to Velox's quantized reservation size, so this slightly
  // over-reports live usage, and may include memory that is spillable under
  // pressure. It excludes the evictable AsyncDataCache reported above.
  const auto memoryInfo = **memoryInfo_.rlock();
  int64_t queryMemoryBytes = 0;
  for (const auto& pool : memoryInfo.pools) {
    queryMemoryBytes += pool.second.reservedBytes;
  }

  protocol::NodeStatus nodeStatus{
      nodeId_,
      {nodeVersion_},
      environment_,
      false,
      getUptime(start_),
      address_,
      address_,
      memoryInfo,
      (int)folly::available_concurrency(),
      cpuLoadPct,
      cpuLoadPct,
      pool_ ? pool_->usedBytes() : 0,
      nodeMemoryGb * 1024 * 1024 * 1024,
      nonHeapUsed,
      asyncDataCacheBytes,
      queryMemoryBytes};

  return nodeStatus;
}

void PrestoServer::registerDynamicFunctions() {
  // For using the non-throwing overloads of functions below.
  std::error_code ec;
  const auto systemConfig = SystemConfig::instance();
  fs::path pluginDir = std::filesystem::current_path().append("plugin");
  if (!systemConfig->pluginDir().empty()) {
    pluginDir = systemConfig->pluginDir();
  }
  // If it is a valid directory, traverse and call dynamic function loader.
  if (fs::is_directory(pluginDir, ec)) {
    PRESTO_STARTUP_LOG(INFO)
        << "Loading dynamic libraries from directory path: " << pluginDir;
    for (const auto& dirEntry :
         std::filesystem::directory_iterator(pluginDir)) {
      if (isSharedLibrary(dirEntry.path())) {
        PRESTO_STARTUP_LOG(INFO)
            << "Loading dynamic libraries from: " << dirEntry.path().string();
        velox::loadDynamicLibrary(dirEntry.path().c_str());
      }
    }
  } else {
    PRESTO_STARTUP_LOG(INFO)
        << "Plugin directory path: " << pluginDir << " is invalid.";
    return;
  }
}

void PrestoServer::createTaskManager() {
  taskManager_ = std::make_unique<TaskManager>(
      driverExecutor_.get(), httpSrvCpuExecutor_.get(), spillerExecutor_.get());
}

void PrestoServer::reportNodeStats(proxygen::ResponseHandler* downstream) {
  protocol::NodeStats nodeStats;

  auto loadMetrics = std::make_shared<protocol::NodeLoadMetrics>();
  loadMetrics->cpuOverload = cpuOverloaded_;
  loadMetrics->memoryOverload = memOverloaded_;

  nodeStats.loadMetrics = loadMetrics;
  nodeStats.nodeState = convertNodeState(this->nodeState());

  http::sendOkResponse(downstream, json(nodeStats));
}

void PrestoServer::registerTraceNodeFactories() {
  // Register trace node factory for BroadcastWrite operator.
  velox::exec::trace::registerTraceNodeFactory(
      "BroadcastWrite",
      [](const velox::core::PlanNode* traceNode,
         const velox::core::PlanNodeId& nodeId) -> velox::core::PlanNodePtr {
        if (const auto* broadcastWriteNode =
                dynamic_cast<const operators::BroadcastWriteNode*>(traceNode)) {
          return std::make_shared<operators::BroadcastWriteNode>(
              nodeId,
              broadcastWriteNode->basePath(),
              broadcastWriteNode->maxBroadcastBytes(),
              broadcastWriteNode->serdeRowType(),
              std::make_shared<velox::exec::trace::DummySourceNode>(
                  broadcastWriteNode->sources().front()->outputType()));
        }
        return nullptr;
      });

  // Register trace node factory for PartitionAndSerialize operator
  velox::exec::trace::registerTraceNodeFactory(
      "PartitionAndSerialize",
      [](const velox::core::PlanNode* traceNode,
         const velox::core::PlanNodeId& nodeId) -> velox::core::PlanNodePtr {
        if (const auto* partitionAndSerializeNode =
                dynamic_cast<const operators::PartitionAndSerializeNode*>(
                    traceNode)) {
          return std::make_shared<operators::PartitionAndSerializeNode>(
              nodeId,
              partitionAndSerializeNode->keys(),
              partitionAndSerializeNode->numPartitions(),
              partitionAndSerializeNode->serializedRowType(),
              std::make_shared<velox::exec::trace::DummySourceNode>(
                  partitionAndSerializeNode->sources().front()->outputType()),
              partitionAndSerializeNode->isReplicateNullsAndAny(),
              partitionAndSerializeNode->partitionFunctionFactory(),
              partitionAndSerializeNode->sortingOrders(),
              partitionAndSerializeNode->sortingKeys());
        }
        return nullptr;
      });
}
} // namespace facebook::presto
