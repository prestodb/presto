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
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <folly/CppAttributes.h>
#include <folly/ScopeGuard.h>

#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <velox/common/config/Config.h>
#include "presto_cpp/main/PrestoToVeloxQueryConfig.h"
#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/properties/session/SessionProperties.h"
#include "presto_cpp/presto_protocol/core/presto_protocol_core.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/core/QueryConfig.h"
#include "velox/functions/prestosql/PrestoQueryConfig.h"

using namespace facebook::presto;
using namespace facebook::presto::protocol;
using namespace facebook::velox;
using namespace facebook::velox::core;

namespace {
// Stands in for a catalog's connector: the cuDF propagation only reads the
// registered catalog ids, never the connectors themselves.
class TestConnector : public facebook::velox::connector::Connector {
 public:
  explicit TestConnector(const std::string& id)
      : facebook::velox::connector::Connector(id) {}

  std::unique_ptr<facebook::velox::connector::DataSource> createDataSource(
      const RowTypePtr& /*outputType*/,
      const facebook::velox::connector::
          ConnectorTableHandlePtr& /*tableHandle*/,
      const facebook::velox::connector::ColumnHandleMap& /*columnHandles*/,
      facebook::velox::connector::ConnectorQueryCtx* /*connectorQueryCtx*/)
      override {
    VELOX_NYI();
  }

  std::unique_ptr<facebook::velox::connector::DataSink> createDataSink(
      RowTypePtr /*inputType*/,
      facebook::velox::connector::ConnectorInsertTableHandlePtr
      /*connectorInsertTableHandle*/,
      facebook::velox::connector::ConnectorQueryCtx* /*connectorQueryCtx*/,
      facebook::velox::connector::CommitStrategy /*commitStrategy*/) override {
    VELOX_NYI();
  }
};

// Registers a catalog for as long as it is in scope. The registry is global and
// shared with the rest of this test binary, so what a test adds it removes.
class ScopedCatalogs {
 public:
  explicit ScopedCatalogs(std::vector<std::string> catalogIds)
      : catalogIds_{std::move(catalogIds)} {
    for (const auto& catalogId : catalogIds_) {
      facebook::velox::connector::ConnectorRegistry::global().insert(
          catalogId,
          std::make_shared<TestConnector>(catalogId),
          /*overwrite=*/true);
    }
  }

  ~ScopedCatalogs() {
    for (const auto& catalogId : catalogIds_) {
      facebook::velox::connector::ConnectorRegistry::global().erase(catalogId);
    }
  }

 private:
  const std::vector<std::string> catalogIds_;
};
} // namespace

class PrestoToVeloxQueryConfigTest : public testing::Test {
 protected:
  void SetUp() override {}

  SessionRepresentation createBasicSession() {
    SessionRepresentation session;
    session.queryId = "test_query_123";
    session.user = "test_user";
    session.timeZoneKey = 0; // UTC
    session.startTime = 1234567890;
    return session;
  }

  TaskUpdateRequest createBasicTaskUpdateRequest() {
    TaskUpdateRequest request;
    request.session = createBasicSession();
    request.extraCredentials["test_credential"] = "test_value";
    return request;
  }
};

TEST_F(PrestoToVeloxQueryConfigTest, taskNoProgressTimeoutOverride) {
  constexpr uint64_t kWorkerTimeoutMs = 21 * 60 * 1000;
  const auto* key = SessionProperties::kTaskNoProgressTimeoutMs;
  auto session = createBasicSession();

  const QueryConfig defaultConfig(toVeloxConfigs(session));
  EXPECT_FALSE(defaultConfig.get<uint64_t>(key).has_value());
  EXPECT_EQ(
      defaultConfig.get<uint64_t>(key, kWorkerTimeoutMs), kWorkerTimeoutMs);
  EXPECT_EQ(defaultConfig.get<uint64_t>(key, 0), 0);

  session.systemProperties[key] = "3600000";
  const QueryConfig overrideConfig(toVeloxConfigs(session));
  EXPECT_EQ(overrideConfig.get<uint64_t>(key, kWorkerTimeoutMs), 3600000);
  EXPECT_EQ(overrideConfig.get<uint64_t>(key, 0), 3600000);

  session.systemProperties[key] = "0";
  const QueryConfig disabledConfig(toVeloxConfigs(session));
  EXPECT_EQ(disabledConfig.get<uint64_t>(key, kWorkerTimeoutMs), 0);

  session.systemProperties.erase(key);
  const QueryConfig nextQueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(
      nextQueryConfig.get<uint64_t>(key, kWorkerTimeoutMs), kWorkerTimeoutMs);
  EXPECT_EQ(overrideConfig.get<uint64_t>(key, kWorkerTimeoutMs), 3600000);
}

TEST_F(PrestoToVeloxQueryConfigTest, taskNoProgressTimeoutRejectsInvalid) {
  auto session = createBasicSession();
  for (const auto* value : {"-1", "abc", "10m", ""}) {
    SCOPED_TRACE(value);
    session.systemProperties[SessionProperties::kTaskNoProgressTimeoutMs] =
        value;
    EXPECT_THROW(toVeloxConfigs(session), VeloxUserError);
  }
}

TEST_F(PrestoToVeloxQueryConfigTest, sessionPropertiesOverrideSystemConfigs) {
  // This test validates that session properties override system configs for
  // ALL entries in veloxToPrestoConfigMapping. If a new entry is added to the
  // mapping, this test will fail and force the developer to update it.

  auto session = createBasicSession();

  // Define all the mappings that exist in veloxToPrestoConfigMapping
  // This list MUST be kept in sync with the actual mapping in
  // PrestoToVeloxQueryConfig.cpp
  struct ConfigTestCase {
    std::string veloxConfigKey;
    std::optional<std::string>
        sessionPropertyKey; // The session property that should
                            // override system config (optional)
    std::string systemConfigKey; // The corresponding system config key
    std::string sessionValue;
    std::string differentSessionValue;
    std::function<void(const core::QueryConfig&, const std::string&)> validator;
  };

  std::vector<ConfigTestCase> testCases = {
      {.veloxConfigKey = core::QueryConfig::kQueryMaxMemoryPerNode,
       .sessionPropertyKey =
           std::make_optional<std::string>("query_max_memory_per_node"),
       .systemConfigKey = std::string(SystemConfig::kQueryMaxMemoryPerNode),
       .sessionValue = "8GB",
       .differentSessionValue = "4GB",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 toCapacityOrThrow(expectedValue, config::CapacityUnit::BYTE),
                 config.queryMaxMemoryPerNode());
           }},

      {.veloxConfigKey = core::QueryConfig::kSpillFileCreateConfig,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kSpillFileCreateConfig),
       .systemConfigKey = std::string(SystemConfig::kSpillerFileCreateConfig),
       .sessionValue = "test_config_1",
       .differentSessionValue = "test_config_2",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(expectedValue, config.spillFileCreateConfig());
           }},

      {.veloxConfigKey = core::QueryConfig::kAggregationSpillFileCreateConfig,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kAggregationSpillFileCreateConfig),
       .systemConfigKey =
           std::string(SystemConfig::kSpillerAggregationFileCreateConfig),
       .sessionValue = "test_agg_config_1",
       .differentSessionValue = "test_agg_config_2",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 expectedValue, config.aggregationSpillFileCreateConfig());
           }},

      {.veloxConfigKey = core::QueryConfig::kHashJoinSpillFileCreateConfig,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kHashJoinSpillFileCreateConfig),
       .systemConfigKey =
           std::string(SystemConfig::kSpillerHashJoinFileCreateConfig),
       .sessionValue = "test_join_config_1",
       .differentSessionValue = "test_join_config_2",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(expectedValue, config.hashJoinSpillFileCreateConfig());
           }},

      {.veloxConfigKey = core::QueryConfig::kSpillEnabled,
       .sessionPropertyKey =
           std::make_optional<std::string>(core::QueryConfig::kSpillEnabled),
       .systemConfigKey = std::string(SystemConfig::kSpillEnabled),
       .sessionValue = "false",
       .differentSessionValue = "true",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(expectedValue == "true", config.spillEnabled());
           }},

      {.veloxConfigKey = core::QueryConfig::kJoinSpillEnabled,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kJoinSpillEnabled),
       .systemConfigKey = std::string(SystemConfig::kJoinSpillEnabled),
       .sessionValue = "false",
       .differentSessionValue = "true",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(expectedValue == "true", config.joinSpillEnabled());
           }},

      {.veloxConfigKey = core::QueryConfig::kOrderBySpillEnabled,
       .sessionPropertyKey =
           std::make_optional<std::string>("order_by_spill_enabled"),
       .systemConfigKey = std::string(SystemConfig::kOrderBySpillEnabled),
       .sessionValue = "false",
       .differentSessionValue = "true",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(expectedValue == "true", config.orderBySpillEnabled());
           }},

      {.veloxConfigKey = core::QueryConfig::kAggregationSpillEnabled,
       .sessionPropertyKey =
           std::make_optional<std::string>("aggregation_spill_enabled"),
       .systemConfigKey = std::string(SystemConfig::kAggregationSpillEnabled),
       .sessionValue = "false",
       .differentSessionValue = "true",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 expectedValue == "true", config.aggregationSpillEnabled());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxSpillBytes,
       .sessionPropertyKey =
           std::make_optional<std::string>(SessionProperties::kMaxSpillBytes),
       .systemConfigKey = std::string(SystemConfig::kMaxSpillBytes),
       .sessionValue = "214748364800",
       .differentSessionValue = "107374182400",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) noexcept {
             EXPECT_EQ(std::stoull(expectedValue), config.maxSpillBytes());
           }},

      {.veloxConfigKey = core::QueryConfig::kRequestDataSizesMaxWaitSec,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kRequestDataSizesMaxWaitSec),
       .systemConfigKey =
           std::string(SystemConfig::kRequestDataSizesMaxWaitSec),
       .sessionValue = "30",
       .differentSessionValue = "15",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 std::stoi(expectedValue), config.requestDataSizesMaxWaitSec());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxSplitPreloadPerDriver,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey = std::string(SystemConfig::kDriverMaxSplitPreload),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 std::stoi(expectedValue), config.maxSplitPreloadPerDriver());
           }},

      {.veloxConfigKey =
           core::QueryConfig::kMaxLocalExchangePartitionBufferSize,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey =
           std::string(SystemConfig::kMaxLocalExchangePartitionBufferSize),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 std::stoull(expectedValue),
                 config.maxLocalExchangePartitionBufferSize());
           }},

      {.veloxConfigKey = functions::prestosql::PrestoQueryConfig::qualify(
           functions::prestosql::PrestoQueryConfig::kArrayAggIgnoreNulls),
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey = std::string(SystemConfig::kUseLegacyArrayAgg),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 expectedValue == "true",
                 functions::prestosql::PrestoQueryConfig{config}
                     .arrayAggIgnoreNulls());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxOutputBufferSize,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kMaxOutputBufferSize),
       .systemConfigKey = std::string(SystemConfig::kSinkMaxBufferSize),
       .sessionValue = "67108864",
       .differentSessionValue = "134217728",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             // System config and session is not same format, use try catch to
             // handle the difference.
             uint64_t expectedBytes;
             try {
               expectedBytes =
                   toCapacityOrThrow(expectedValue, config::CapacityUnit::BYTE);
             } catch (const VeloxUserError&) {
               expectedBytes = std::stoull(expectedValue);
             }
             EXPECT_EQ(expectedBytes, config.maxOutputBufferSize());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxPartitionedOutputBufferSize,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kMaxPartitionedOutputBufferSize),
       .systemConfigKey =
           std::string(SystemConfig::kDriverMaxPagePartitioningBufferSize),
       .sessionValue = "67108864",
       .differentSessionValue = "134217728",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             // System config and session is not same format, use try catch to
             // handle the difference.
             uint64_t expectedBytes;
             try {
               expectedBytes =
                   toCapacityOrThrow(expectedValue, config::CapacityUnit::BYTE);
             } catch (const VeloxUserError& /* unused */) {
               expectedBytes = std::stoull(expectedValue);
             }
             EXPECT_EQ(expectedBytes, config.maxPartitionedOutputBufferSize());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxPartialAggregationMemory,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kMaxPartialAggregationMemory),
       .systemConfigKey =
           std::string(SystemConfig::kTaskMaxPartialAggregationMemory),
       .sessionValue = "268435456",
       .differentSessionValue = "134217728",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             uint64_t expectedBytes;
             try {
               expectedBytes =
                   toCapacityOrThrow(expectedValue, config::CapacityUnit::BYTE);
             } catch (const VeloxUserError& /* unused */) {
               expectedBytes = std::stoull(expectedValue);
             }
             EXPECT_EQ(
                 expectedBytes, config.maxPartialAggregationMemoryUsage());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxExchangeBufferSize,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey = std::string(SystemConfig::kExchangeMaxBufferSize),
       .sessionValue = "64MB",
       .differentSessionValue = "128MB",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             uint64_t expectedBytes;
             try {
               expectedBytes =
                   toCapacityOrThrow(expectedValue, config::CapacityUnit::BYTE);
             } catch (const VeloxUserError& /* unused */) {
               expectedBytes = std::stoull(expectedValue);
             }
             EXPECT_EQ(expectedBytes, config.maxExchangeBufferSize());
           }},

      {.veloxConfigKey = core::QueryConfig::kMaxLocalExchangeBufferSize,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey =
           std::string(SystemConfig::kMaxLocalExchangeBufferSize),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 std::stoull(expectedValue),
                 config.maxLocalExchangeBufferSize());
           }},

      {.veloxConfigKey = core::QueryConfig::kParallelOutputJoinBuildRowsEnabled,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey =
           std::string(SystemConfig::kParallelOutputJoinBuildRowsEnabled),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 expectedValue == "true",
                 config.parallelOutputJoinBuildRowsEnabled());
           }},

      {.veloxConfigKey =
           core::QueryConfig::kHashProbeBloomFilterPushdownMaxSize,
       .sessionPropertyKey = std::make_optional<std::string>(
           SessionProperties::kHashProbeBloomFilterPushdownMaxSize),
       .systemConfigKey =
           std::string(SystemConfig::kHashProbeBloomFilterPushdownMaxSize),
       .sessionValue = "16777216",
       .differentSessionValue = "1048576",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 std::stoull(expectedValue),
                 config.hashProbeBloomFilterPushdownMaxSize());
           }},

      {.veloxConfigKey = core::QueryConfig::kTaskWriterCount,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey = std::string(SystemConfig::kTaskWriterCount),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(std::stoi(expectedValue), config.taskWriterCount());
           }},

      {.veloxConfigKey = core::QueryConfig::kTaskPartitionedWriterCount,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey =
           std::string(SystemConfig::kTaskPartitionedWriterCount),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 std::stoi(expectedValue), config.taskPartitionedWriterCount());
           }},

      {.veloxConfigKey = core::QueryConfig::kExchangeLazyFetchingEnabled,
       .sessionPropertyKey = std::nullopt,
       .systemConfigKey =
           std::string(SystemConfig::kExchangeLazyFetchingEnabled),
       .sessionValue = "",
       .differentSessionValue = "",
       .validator =
           [](const core::QueryConfig& config,
              const std::string& expectedValue) {
             EXPECT_EQ(
                 expectedValue == "true", config.exchangeLazyFetchingEnabled());
           }},
  };

  // CRITICAL: This count MUST match the exact number of entries in
  // veloxToPrestoConfigMapping If this assertion fails, it means a new
  // mapping was added and this test needs to be updated
  const size_t kExpectedMappingCount = 23;
  EXPECT_EQ(kExpectedMappingCount, testCases.size());

  // Test each mapping to ensure session properties override system configs
  for (const auto& testCase : testCases) {
    // Only test session property override behavior if sessionPropertyKey is set
    if (testCase.sessionPropertyKey.has_value()) {
      // Test 1: Set session property to first value
      session.systemProperties.clear();
      session.systemProperties[testCase.sessionPropertyKey.value()] =
          testCase.sessionValue;

      auto veloxConfig1 = QueryConfig(toVeloxConfigs(session));
      testCase.validator(veloxConfig1, testCase.sessionValue);

      // Test 2: Change session property to different value to ensure it's being
      // used
      session.systemProperties[testCase.sessionPropertyKey.value()] =
          testCase.differentSessionValue;

      auto veloxConfig2 = QueryConfig(toVeloxConfigs(session));
      testCase.validator(veloxConfig2, testCase.differentSessionValue);

      // Test 3: Remove session property to test system config fallback
      session.systemProperties.erase(testCase.sessionPropertyKey.value());
    } else {
      // For configs without session properties, clear all session properties
      session.systemProperties.clear();
    }

    // Test system config fallback behavior (applies to all test cases)
    auto veloxConfig3 = QueryConfig(toVeloxConfigs(session));

    // Get the actual system config default value using optionalProperty()
    auto* systemConfig = SystemConfig::instance();
    auto systemDefaultValue =
        systemConfig->optionalProperty(testCase.systemConfigKey);

    if (systemDefaultValue.hasValue()) {
      // Verify that the system config default value is used when session
      // property is absent (or doesn't exist)
      testCase.validator(veloxConfig3, systemDefaultValue.value());
    }
    // Note: If system config doesn't have a value, Velox will use its built-in
    // defaults. The key point is that session properties, when present, always
    // take precedence over system configs.
  }

  // Additional comprehensive test: Set all session properties at once
  // (only for test cases that have session properties)
  session.systemProperties.clear();
  for (const auto& testCase : testCases) {
    if (testCase.sessionPropertyKey.has_value()) {
      session.systemProperties[testCase.sessionPropertyKey.value()] =
          testCase.sessionValue;
    }
  }

  auto veloxConfigAll = QueryConfig(toVeloxConfigs(session));

  // Verify all session properties are applied correctly
  for (const auto& testCase : testCases) {
    if (testCase.sessionPropertyKey.has_value()) {
      testCase.validator(veloxConfigAll, testCase.sessionValue);
    }
  }
}

TEST_F(PrestoToVeloxQueryConfigTest, queryTracingConfiguration) {
  auto session = createBasicSession();

  // Test 1: Basic query tracing properties
  session.systemProperties[SessionProperties::kQueryTraceEnabled] = "true";
  session.systemProperties[SessionProperties::kQueryTraceDir] = "/tmp/trace";
  session.systemProperties[SessionProperties::kQueryTraceNodeId] = "node_123";
  session.systemProperties[SessionProperties::kQueryTraceMaxBytes] =
      "1048576"; // 1MB

  auto veloxConfig = QueryConfig(toVeloxConfigs(session));

  EXPECT_TRUE(veloxConfig.queryTraceEnabled());
  EXPECT_EQ("/tmp/trace", veloxConfig.queryTraceDir());
  EXPECT_EQ("node_123", veloxConfig.queryTraceNodeId());
  EXPECT_EQ(1048576, veloxConfig.queryTraceMaxBytes());

  // Test 2: Query tracing regex construction with both fragment and shard IDs
  session.systemProperties.clear();
  session.systemProperties[SessionProperties::kQueryTraceFragmentId] =
      "frag_123";
  session.systemProperties[SessionProperties::kQueryTraceShardId] = "shard_456";

  auto veloxConfig1 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(
      ".*\\.frag_123\\..*\\.shard_456\\..*",
      veloxConfig1.queryTraceTaskRegExp());

  // Test 3: Query tracing regex with only fragment ID
  session.systemProperties.erase(SessionProperties::kQueryTraceShardId);
  auto veloxConfig2 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(
      ".*\\.frag_123\\..*\\..*\\..*", veloxConfig2.queryTraceTaskRegExp());

  // Test 4: Query tracing regex with only shard ID
  session.systemProperties.erase(SessionProperties::kQueryTraceFragmentId);
  session.systemProperties[SessionProperties::kQueryTraceShardId] = "shard_789";
  auto veloxConfig3 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(
      ".*\\..*\\..*\\.shard_789\\..*", veloxConfig3.queryTraceTaskRegExp());

  // Test 5: Query tracing regex with neither fragment nor shard ID
  session.systemProperties.clear();
  auto veloxConfig4 = QueryConfig(toVeloxConfigs(session));
  // When neither fragment nor shard ID is set, no regex should be constructed
  // The queryTraceTaskRegExp should be empty or default
  EXPECT_TRUE(
      veloxConfig4.queryTraceTaskRegExp().empty() ||
      veloxConfig4.queryTraceTaskRegExp() == "");

  // Test 6: Comprehensive query tracing configuration
  session.systemProperties.clear();
  session.systemProperties[SessionProperties::kQueryTraceEnabled] = "true";
  session.systemProperties[SessionProperties::kQueryTraceDir] =
      "/custom/trace/path";
  session.systemProperties[SessionProperties::kQueryTraceNodeId] =
      "custom_node_456";
  session.systemProperties[SessionProperties::kQueryTraceMaxBytes] =
      "2097152"; // 2MB
  session.systemProperties[SessionProperties::kQueryTraceFragmentId] =
      "fragment_789";
  session.systemProperties[SessionProperties::kQueryTraceShardId] = "shard_012";

  auto veloxConfigComprehensive = QueryConfig(toVeloxConfigs(session));

  // Verify all tracing properties are set correctly
  EXPECT_TRUE(veloxConfigComprehensive.queryTraceEnabled());
  EXPECT_EQ("/custom/trace/path", veloxConfigComprehensive.queryTraceDir());
  EXPECT_EQ("custom_node_456", veloxConfigComprehensive.queryTraceNodeId());
  EXPECT_EQ(2097152, veloxConfigComprehensive.queryTraceMaxBytes());
  EXPECT_EQ(
      ".*\\.fragment_789\\..*\\.shard_012\\..*",
      veloxConfigComprehensive.queryTraceTaskRegExp());

  // Test 7: Query tracing disabled
  session.systemProperties.clear();
  session.systemProperties[SessionProperties::kQueryTraceEnabled] = "false";
  session.systemProperties[SessionProperties::kQueryTraceDir] =
      "/should/not/matter";
  session.systemProperties[SessionProperties::kQueryTraceNodeId] =
      "disabled_node";

  auto veloxConfigDisabled = QueryConfig(toVeloxConfigs(session));
  EXPECT_FALSE(veloxConfigDisabled.queryTraceEnabled());
  // Even when disabled, other properties should still be set if provided
  EXPECT_EQ("/should/not/matter", veloxConfigDisabled.queryTraceDir());
  EXPECT_EQ("disabled_node", veloxConfigDisabled.queryTraceNodeId());
}

TEST_F(PrestoToVeloxQueryConfigTest, shuffleCompressionHandling) {
  auto session = createBasicSession();

  // Test various compression types
  session.systemProperties[SessionProperties::kShuffleCompressionCodec] =
      "ZSTD";
  auto veloxConfig1 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ("zstd", veloxConfig1.shuffleCompressionKind());

  session.systemProperties[SessionProperties::kShuffleCompressionCodec] = "lz4";
  auto veloxConfig2 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ("lz4", veloxConfig2.shuffleCompressionKind());

  session.systemProperties[SessionProperties::kShuffleCompressionCodec] =
      "none";
  auto veloxConfig3 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ("none", veloxConfig3.shuffleCompressionKind());
}

TEST_F(PrestoToVeloxQueryConfigTest, connectorConfigConversion) {
  auto request = createBasicTaskUpdateRequest();

  // Add catalog properties
  std::map<std::string, std::string> hiveProperties;
  hiveProperties["native_hive.max_partitions_per_scan"] = "1000";
  hiveProperties["hive.metastore.uri"] = "thrift://localhost:9083";
  hiveProperties["native_compression_codec"] = "SNAPPY";

  std::map<std::string, std::string> icebergProperties;
  icebergProperties["native_iceberg.file_format"] = "PARQUET";
  icebergProperties["iceberg.catalog.type"] = "HIVE";

  request.session.catalogProperties["hive"] = hiveProperties;
  request.session.catalogProperties["iceberg"] = icebergProperties;

  auto configs = toTaskConfigs(request);
  auto& connectorConfigs = configs.connectorConfigs;
  const auto& credentialKeys = configs.credentialKeys;

  // Verify connector configs are created
  EXPECT_EQ(2, connectorConfigs.size());
  EXPECT_TRUE(connectorConfigs.find("hive") != connectorConfigs.end());
  EXPECT_TRUE(connectorConfigs.find("iceberg") != connectorConfigs.end());

  // Verify native prefix is removed
  auto hiveConfig = connectorConfigs["hive"];
  EXPECT_EQ(
      "1000", hiveConfig->get<std::string>("hive.max_partitions_per_scan"));
  EXPECT_EQ(
      "thrift://localhost:9083",
      hiveConfig->get<std::string>("hive.metastore.uri"));
  EXPECT_EQ("SNAPPY", hiveConfig->get<std::string>("compression_codec"));

  // Verify user and credentials are added
  EXPECT_EQ("test_user", hiveConfig->get<std::string>("user"));
  EXPECT_EQ("test_value", hiveConfig->get<std::string>("test_credential"));

  auto icebergConfig = connectorConfigs["iceberg"];
  EXPECT_EQ("PARQUET", icebergConfig->get<std::string>("iceberg.file_format"));
  EXPECT_EQ("HIVE", icebergConfig->get<std::string>("iceberg.catalog.type"));
  EXPECT_EQ("test_user", icebergConfig->get<std::string>("user"));

  // Each catalog gets its own entry: a trace consults the connector the value
  // was written into, and "user" is not a credential in either.
  EXPECT_TRUE(credentialKeys.isConnectorCredential("hive", "test_credential"));
  EXPECT_TRUE(
      credentialKeys.isConnectorCredential("iceberg", "test_credential"));
  EXPECT_FALSE(credentialKeys.isConnectorCredential("hive", "user"));
  EXPECT_FALSE(credentialKeys.isConnectorCredential("iceberg", "user"));
}

// A connector reads only its own catalog's session properties, so the cuDF
// switch has to reach every registered catalog, not just the ones the
// coordinator sent properties for.
TEST_F(PrestoToVeloxQueryConfigTest, cudfEnabledReachesEveryCatalog) {
  const ScopedCatalogs catalogs{{"hive", "tpch"}};

  auto request = createBasicTaskUpdateRequest();
  request.session.systemProperties[SessionProperties::kCudfEnabled] = "false";
  request.session.catalogProperties["hive"] = {
      {"native_hive.max_partitions_per_scan", "1000"}};

  const auto configs = toTaskConfigs(request);

  EXPECT_FALSE(configs.queryConfig.get<bool>(
      SessionProperties::kCudfEnabledConfig, true));

  // The catalog the query overrode something on keeps what it sent.
  const auto& connectorConfigs = configs.connectorConfigs;
  const auto hiveConfig = connectorConfigs.find("hive");
  ASSERT_NE(hiveConfig, connectorConfigs.end());
  EXPECT_EQ(
      "1000",
      hiveConfig->second->get<std::string>("hive.max_partitions_per_scan"));
  EXPECT_FALSE(hiveConfig->second->get<bool>(
      SessionProperties::kCudfEnabledConfig, true));

  // The catalog it sent nothing for gets an entry just for this.
  const auto tpchConfig = connectorConfigs.find("tpch");
  ASSERT_NE(tpchConfig, connectorConfigs.end());
  EXPECT_FALSE(tpchConfig->second->get<bool>(
      SessionProperties::kCudfEnabledConfig, true));
}

// Nothing set means "whatever this worker decided", which every connector
// already reads from its own default. Writing the worker's answer into the
// session would turn that default into a per-query decision made on whichever
// worker converted the task.
TEST_F(PrestoToVeloxQueryConfigTest, cudfEnabledUnsetAddsNoCatalogs) {
  const ScopedCatalogs catalogs{{"hive", "tpch"}};

  auto request = createBasicTaskUpdateRequest();
  request.session.catalogProperties["hive"] = {
      {"native_hive.max_partitions_per_scan", "1000"}};

  const auto configs = toTaskConfigs(request);

  EXPECT_THAT(
      configs.connectorConfigs, testing::Contains(testing::Key("hive")));
  EXPECT_THAT(
      configs.connectorConfigs,
      testing::Not(testing::Contains(testing::Key("tpch"))));
  EXPECT_FALSE(configs.connectorConfigs.at("hive")
                   ->get<bool>(SessionProperties::kCudfEnabledConfig)
                   .has_value());
}

// Asking for the GPU on a worker that has no cuDF fails the query. Running it
// on the CPU instead would hand back CPU performance without saying so.
TEST_F(PrestoToVeloxQueryConfigTest, cudfEnabledTrueWithoutCudfFails) {
  auto session = createBasicSession();
  session.systemProperties[SessionProperties::kCudfEnabled] = "true";

  VELOX_ASSERT_USER_THROW(
      toVeloxConfigs(session), "cuDF is not registered on this worker");
}

TEST_F(PrestoToVeloxQueryConfigTest, specialHardCodedPrestoConfigurations) {
  auto session = createBasicSession();

  session.systemProperties.clear();
  session.systemProperties[SessionProperties::kLegacyTimestamp] = "true";
  auto veloxConfig1 = QueryConfig(toVeloxConfigs(session));
  EXPECT_TRUE(veloxConfig1.adjustTimestampToTimezone());

  session.systemProperties.clear();
  session.systemProperties[SessionProperties::kLegacyTimestamp] = "false";
  auto veloxConfig2 = QueryConfig(toVeloxConfigs(session));
  EXPECT_FALSE(veloxConfig2.adjustTimestampToTimezone());

  session.systemProperties.clear();
  auto veloxConfig3 = QueryConfig(toVeloxConfigs(session));
  EXPECT_FALSE(veloxConfig3.adjustTimestampToTimezone());

  session.systemProperties.clear();
  auto veloxConfig8 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(1000, veloxConfig8.driverCpuTimeSliceLimitMs());

  session.systemProperties.clear();
  session.systemProperties[SessionProperties::kDriverCpuTimeSliceLimitMs] =
      "2000";
  auto veloxConfig9 = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(2000, veloxConfig9.driverCpuTimeSliceLimitMs());
}

TEST_F(PrestoToVeloxQueryConfigTest, rpcRateLimiterHardLimitCompatibility) {
  constexpr const char* kHardLimitConfig = "rpc.ratelimiter.hard_limit";
  auto session = createBasicSession();
  session.systemProperties.clear();

  auto legacyConfigs = toVeloxConfigs(session);
  EXPECT_EQ(QueryConfig(legacyConfigs).rpcRateLimiterMaxLimit(), 200);
  EXPECT_EQ(legacyConfigs.count(kHardLimitConfig), 0);

  session.systemProperties[SessionProperties::kRpcRateLimiterMaxLimit] = "64";
  auto legacyOverride = toVeloxConfigs(session);
  EXPECT_EQ(legacyOverride.at(QueryConfig::kRpcRateLimiterMaxLimit), "64");
  EXPECT_EQ(legacyOverride.count(kHardLimitConfig), 0);

  session.systemProperties[SessionProperties::kRpcRateLimiterHardLimit] = "0";
  auto versionedConfigs = toVeloxConfigs(session);
  EXPECT_EQ(versionedConfigs.at(QueryConfig::kRpcRateLimiterMaxLimit), "64");
  EXPECT_EQ(versionedConfigs.at(kHardLimitConfig), "0");

  session.systemProperties["native_rpc_future_property"] = "future-value";
  auto futureCompatibleConfig = QueryConfig(toVeloxConfigs(session));
  EXPECT_EQ(
      futureCompatibleConfig.rawConfigsCopy().at("native_rpc_future_property"),
      "future-value");
}

TEST_F(PrestoToVeloxQueryConfigTest, legacyTimestampWithTimezone) {
  auto session = createBasicSession();
  SystemConfig* FOLLY_NONNULL const systemConfig = SystemConfig::instance();
  const std::unordered_map<std::string, std::string> originalConfigs =
      systemConfig->values();
  // NOLINTNEXTLINE(facebook-auto-specifier-overuse)
  auto restoreConfigs = folly::makeGuard([originalConfigs] {
    std::unordered_map<std::string, std::string> restoredConfigs =
        originalConfigs;
    SystemConfig* FOLLY_NONNULL const systemConfig = SystemConfig::instance();
    systemConfig->initialize(
        std::make_unique<facebook::velox::config::ConfigBase>(
            std::move(restoredConfigs)));
  });

  std::unordered_map<std::string, std::string> legacyConfigs = originalConfigs;
  legacyConfigs.insert_or_assign(
      std::string(SystemConfig::kLegacyTimestampWithTimezone), "true");
  systemConfig->initialize(
      std::make_unique<facebook::velox::config::ConfigBase>(
          std::move(legacyConfigs)));
  EXPECT_FALSE(QueryConfig(toVeloxConfigs(session)).ignoreTimeZoneLabel());

  session.systemProperties[SessionProperties::kLegacyTimestampWithTimezone] =
      "false";
  EXPECT_TRUE(QueryConfig(toVeloxConfigs(session)).ignoreTimeZoneLabel());

  session.systemProperties[SessionProperties::kLegacyTimestampWithTimezone] =
      "true";
  EXPECT_FALSE(QueryConfig(toVeloxConfigs(session)).ignoreTimeZoneLabel());

  std::unordered_map<std::string, std::string> ignoreLabelConfigs =
      originalConfigs;
  ignoreLabelConfigs.insert_or_assign(
      std::string(SystemConfig::kLegacyTimestampWithTimezone), "false");
  systemConfig->initialize(
      std::make_unique<facebook::velox::config::ConfigBase>(
          std::move(ignoreLabelConfigs)));
  session.systemProperties.erase(
      SessionProperties::kLegacyTimestampWithTimezone);
  EXPECT_TRUE(QueryConfig(toVeloxConfigs(session)).ignoreTimeZoneLabel());

  session.systemProperties.insert_or_assign(
      SessionProperties::kLegacyTimestampWithTimezone, "true");
  EXPECT_FALSE(QueryConfig(toVeloxConfigs(session)).ignoreTimeZoneLabel());

  std::map<std::string, std::string> expressionSessionProperties{
      {SessionProperties::kLegacyTimestampWithTimezone, "true"}};
  std::unordered_map<std::string, std::string> expressionConfigs =
      toVeloxConfigsFromSessionProperties(expressionSessionProperties);
  EXPECT_FALSE(QueryConfig(expressionConfigs).ignoreTimeZoneLabel());

  expressionSessionProperties.insert_or_assign(
      SessionProperties::kLegacyTimestampWithTimezone, "false");
  expressionConfigs =
      toVeloxConfigsFromSessionProperties(expressionSessionProperties);
  EXPECT_TRUE(QueryConfig(expressionConfigs).ignoreTimeZoneLabel());
}

TEST_F(PrestoToVeloxQueryConfigTest, credentialKeysNameOnlyCredentials) {
  TaskUpdateRequest request;
  request.session = createBasicSession();
  request.session.systemProperties[core::QueryConfig::kSpillEnabled] = "true";
  request.extraCredentials["cat_token"] = "test_cat_token_value";
  request.extraCredentials["auth_header"] = "Bearer xyz123";

  const auto configs = toTaskConfigs(request);

  // The credential and the ordinary setting both land in the config; only
  // 'credentialKeys' tells them apart.
  const auto raw = configs.queryConfig.rawConfigsCopy();
  EXPECT_THAT(raw, testing::Contains(testing::Key("cat_token")));
  EXPECT_THAT(
      raw, testing::Contains(testing::Key(core::QueryConfig::kSpillEnabled)));

  EXPECT_TRUE(configs.credentialKeys.isQueryConfigCredential("cat_token"));
  EXPECT_TRUE(configs.credentialKeys.isQueryConfigCredential("auth_header"));
  EXPECT_FALSE(configs.credentialKeys.isQueryConfigCredential(
      core::QueryConfig::kSpillEnabled));
}

TEST_F(PrestoToVeloxQueryConfigTest, collidingCredentialIsNotNamed) {
  // Flattening inserts rather than overwrites, so a session property of the
  // same name keeps its value and the credential never reaches that config.
  // Naming the key anyway would have a trace redact an ordinary value, and
  // replay reparses the config, so a redacted typed setting would fail to
  // parse.
  TaskUpdateRequest request;
  request.session = createBasicSession();
  request.session.systemProperties[core::QueryConfig::kSpillEnabled] = "true";
  request.extraCredentials[core::QueryConfig::kSpillEnabled] =
      "not-a-boolean-secret";
  request.extraCredentials["cat_token"] = "test_cat_token_value";
  request.session.catalogProperties.emplace(
      "hive", std::map<std::string, std::string>{{"cat_token", "cVal1"}});

  const auto configs = toTaskConfigs(request);
  EXPECT_TRUE(configs.queryConfig.spillEnabled());
  EXPECT_EQ(
      configs.connectorConfigs.at("hive")->get<std::string>("cat_token"),
      std::optional<std::string>("cVal1"));

  EXPECT_TRUE(configs.credentialKeys.isQueryConfigCredential("cat_token"));
  EXPECT_FALSE(configs.credentialKeys.isQueryConfigCredential(
      core::QueryConfig::kSpillEnabled));
  EXPECT_FALSE(
      configs.credentialKeys.isConnectorCredential("hive", "cat_token"));
}

TEST_F(PrestoToVeloxQueryConfigTest, equalValueCollisionIsNotRecorded) {
  // Pins the mechanism, not just the outcome: the session value and the
  // credential are the same string, so an implementation that decided
  // provenance by comparing the stored value against the credential would
  // record this key and have a trace write `<redacted>` over a typed boolean.
  // write() records a name only if it stored the credential there.
  TaskUpdateRequest request;
  request.session = createBasicSession();
  request.session.systemProperties[core::QueryConfig::kSpillEnabled] = "true";
  request.extraCredentials[core::QueryConfig::kSpillEnabled] = "true";

  EXPECT_FALSE(toTaskConfigs(request).credentialKeys.isQueryConfigCredential(
      core::QueryConfig::kSpillEnabled));
}

TEST_F(PrestoToVeloxQueryConfigTest, credentialCollidingOnlyInQueryConfig) {
  // The two flattenings are independent. A credential blocked from the query
  // config by a session property of the same name still reaches a catalog
  // whose properties do not name it, so it is a secret there and has to be
  // named there -- consulting the query config's answer would write it into
  // the trace verbatim.
  TaskUpdateRequest request;
  request.session = createBasicSession();
  request.session.systemProperties[core::QueryConfig::kSpillEnabled] = "true";
  request.session.catalogProperties.emplace(
      "hive", std::map<std::string, std::string>{{"cKey1", "cVal1"}});
  request.extraCredentials[core::QueryConfig::kSpillEnabled] =
      "not-a-boolean-secret";

  const auto configs = toTaskConfigs(request);

  EXPECT_FALSE(configs.credentialKeys.isQueryConfigCredential(
      core::QueryConfig::kSpillEnabled));
  EXPECT_TRUE(configs.credentialKeys.isConnectorCredential(
      "hive", core::QueryConfig::kSpillEnabled));
  EXPECT_EQ(
      configs.connectorConfigs.at("hive")->get<std::string>(
          core::QueryConfig::kSpillEnabled),
      std::optional<std::string>("not-a-boolean-secret"));
}

TEST_F(PrestoToVeloxQueryConfigTest, sessionStartTimeConfiguration) {
  auto session = createBasicSession();

  // Test with session start time set in SessionRepresentation
  // The startTime is already set in createBasicSession() to 1234567890
  auto veloxConfig = QueryConfig{toVeloxConfigs(session)};

  // Verify that session start time is properly passed through to
  // VeloxQueryConfig
  EXPECT_EQ(1234567890, veloxConfig.sessionStartTimeMs());

  // Test with different session start time
  session.startTime = 9876543210;
  auto veloxConfig2 = QueryConfig{toVeloxConfigs(session)};

  EXPECT_EQ(9876543210, veloxConfig2.sessionStartTimeMs());

  // Test with zero start time (valid edge case)
  session.startTime = 0;
  auto veloxConfig3 = QueryConfig{toVeloxConfigs(session)};

  EXPECT_EQ(0, veloxConfig3.sessionStartTimeMs());

  // Test with negative start time (valid edge case)
  session.startTime = -1000;
  auto veloxConfig4 = QueryConfig{toVeloxConfigs(session)};

  EXPECT_EQ(-1000, veloxConfig4.sessionStartTimeMs());

  // Test with maximum value
  session.startTime = std::numeric_limits<int64_t>::max();
  auto veloxConfig5 = QueryConfig{toVeloxConfigs(session)};

  EXPECT_EQ(
      std::numeric_limits<int64_t>::max(), veloxConfig5.sessionStartTimeMs());
}

TEST_F(PrestoToVeloxQueryConfigTest, systemConfigsWithoutSessionOverride) {
  // Verifies system configs are properly applied when no session properties
  // override them. Uses exact count matching to catch any config additions or
  // removals.

  auto session = createBasicSession();
  session.systemProperties.clear();
  auto veloxConfigs = toVeloxConfigs(session);

  struct SystemConfigMapping {
    std::string veloxConfigKey;
    std::string systemConfigKey;
  };

  // MUST match veloxToPrestoConfigMapping in PrestoToVeloxQueryConfig.cpp
  std::vector<SystemConfigMapping> expectedMappings = {
      {.veloxConfigKey = core::QueryConfig::kQueryMaxMemoryPerNode,
       .systemConfigKey = std::string(SystemConfig::kQueryMaxMemoryPerNode)},
      {.veloxConfigKey = core::QueryConfig::kSpillFileCreateConfig,
       .systemConfigKey = std::string(SystemConfig::kSpillerFileCreateConfig)},
      {.veloxConfigKey = core::QueryConfig::kAggregationSpillFileCreateConfig,
       .systemConfigKey =
           std::string(SystemConfig::kSpillerAggregationFileCreateConfig)},
      {.veloxConfigKey = core::QueryConfig::kHashJoinSpillFileCreateConfig,
       .systemConfigKey =
           std::string(SystemConfig::kSpillerHashJoinFileCreateConfig)},
      {.veloxConfigKey = core::QueryConfig::kSpillEnabled,
       .systemConfigKey = std::string(SystemConfig::kSpillEnabled)},
      {.veloxConfigKey = core::QueryConfig::kJoinSpillEnabled,
       .systemConfigKey = std::string(SystemConfig::kJoinSpillEnabled)},
      {.veloxConfigKey = core::QueryConfig::kOrderBySpillEnabled,
       .systemConfigKey = std::string(SystemConfig::kOrderBySpillEnabled)},
      {.veloxConfigKey = core::QueryConfig::kAggregationSpillEnabled,
       .systemConfigKey = std::string(SystemConfig::kAggregationSpillEnabled)},
      {.veloxConfigKey = core::QueryConfig::kMaxSpillBytes,
       .systemConfigKey = std::string(SystemConfig::kMaxSpillBytes)},
      {.veloxConfigKey = core::QueryConfig::kRequestDataSizesMaxWaitSec,
       .systemConfigKey =
           std::string(SystemConfig::kRequestDataSizesMaxWaitSec)},
      {.veloxConfigKey = core::QueryConfig::kMaxSplitPreloadPerDriver,
       .systemConfigKey = std::string(SystemConfig::kDriverMaxSplitPreload)},
      {.veloxConfigKey = core::QueryConfig::kMaxLocalExchangeBufferSize,
       .systemConfigKey =
           std::string(SystemConfig::kMaxLocalExchangeBufferSize)},
      {.veloxConfigKey =
           core::QueryConfig::kMaxLocalExchangePartitionBufferSize,
       .systemConfigKey =
           std::string(SystemConfig::kMaxLocalExchangePartitionBufferSize)},
      {.veloxConfigKey = core::QueryConfig::kParallelOutputJoinBuildRowsEnabled,
       .systemConfigKey =
           std::string(SystemConfig::kParallelOutputJoinBuildRowsEnabled)},
      {.veloxConfigKey =
           core::QueryConfig::kHashProbeBloomFilterPushdownMaxSize,
       .systemConfigKey =
           std::string(SystemConfig::kHashProbeBloomFilterPushdownMaxSize)},
      {.veloxConfigKey = functions::prestosql::PrestoQueryConfig::qualify(
           functions::prestosql::PrestoQueryConfig::kArrayAggIgnoreNulls),
       .systemConfigKey = std::string(SystemConfig::kUseLegacyArrayAgg)},
      {.veloxConfigKey = core::QueryConfig::kTaskWriterCount,
       .systemConfigKey = std::string(SystemConfig::kTaskWriterCount)},
      {.veloxConfigKey = core::QueryConfig::kTaskPartitionedWriterCount,
       .systemConfigKey =
           std::string(SystemConfig::kTaskPartitionedWriterCount)},
      {.veloxConfigKey = core::QueryConfig::kMaxExchangeBufferSize,
       .systemConfigKey = std::string(SystemConfig::kExchangeMaxBufferSize)},
      {.veloxConfigKey = core::QueryConfig::kMaxOutputBufferSize,
       .systemConfigKey = std::string(SystemConfig::kSinkMaxBufferSize)},
      {.veloxConfigKey = core::QueryConfig::kMaxPartitionedOutputBufferSize,
       .systemConfigKey =
           std::string(SystemConfig::kDriverMaxPagePartitioningBufferSize)},
      {.veloxConfigKey = core::QueryConfig::kMaxPartialAggregationMemory,
       .systemConfigKey =
           std::string(SystemConfig::kTaskMaxPartialAggregationMemory)},
      {.veloxConfigKey = core::QueryConfig::kExchangeLazyFetchingEnabled,
       .systemConfigKey =
           std::string(SystemConfig::kExchangeLazyFetchingEnabled)},
  };

  const size_t kExpectedSystemConfigMappingCount = 23;
  EXPECT_EQ(kExpectedSystemConfigMappingCount, expectedMappings.size())
      << "Update expectedMappings to match veloxToPrestoConfigMapping";

  // Verify each system config mapping is present when it has a value
  auto* systemConfig = SystemConfig::instance();
  for (const auto& mapping : expectedMappings) {
    auto systemValue = systemConfig->optionalProperty(mapping.systemConfigKey);
    if (systemValue.hasValue()) {
      EXPECT_TRUE(veloxConfigs.count(mapping.veloxConfigKey) > 0)
          << "Expected '" << mapping.veloxConfigKey << "' when system config '"
          << mapping.systemConfigKey << "' = " << systemValue.value();
    }
  }

  // Verify special case configs (always added)
  EXPECT_TRUE(
      veloxConfigs.count(core::QueryConfig::kDriverCpuTimeSliceLimitMs) > 0);
  EXPECT_EQ(
      "1000", veloxConfigs.at(core::QueryConfig::kDriverCpuTimeSliceLimitMs));

  // Verify session-specific configs
  EXPECT_TRUE(veloxConfigs.count(core::QueryConfig::kSessionStartTime) > 0);
  EXPECT_EQ(
      "1234567890", veloxConfigs.at(core::QueryConfig::kSessionStartTime));
  EXPECT_EQ("false", veloxConfigs.at(core::QueryConfig::kIgnoreTimeZoneLabel));

  // Calculate expected exact count
  size_t expectedExactConfigs = 0;
  for (const auto& mapping : expectedMappings) {
    if (systemConfig->optionalProperty(mapping.systemConfigKey).hasValue()) {
      expectedExactConfigs++;
    }
  }
  expectedExactConfigs += 1; // kDriverCpuTimeSliceLimitMs
  expectedExactConfigs += 1; // kSessionStartTime
  expectedExactConfigs += 1; // kSessionTimezone (always added)
  expectedExactConfigs += 1; // kIgnoreTimeZoneLabel (always added)

  // Use exact matching to catch any config additions/removals
  EXPECT_EQ(veloxConfigs.size(), expectedExactConfigs)
      << "Config count mismatch indicates mapping change. Expected "
      << expectedExactConfigs << ", got " << veloxConfigs.size();

  // Debug output
  std::cout << "System configs (no session overrides):" << std::endl;
  for (const auto& [key, value] : veloxConfigs) {
    std::cout << "  " << key << " = " << value << std::endl;
  }
  std::cout << "Total: " << veloxConfigs.size() << std::endl;
}

TEST_F(PrestoToVeloxQueryConfigTest, rpcStreamingModeReachesNativeFunctions) {
  auto request = createBasicTaskUpdateRequest();
  EXPECT_EQ(
      toTaskConfigs(request).queryConfig.get<std::string>(
          "rpc_streaming_mode", "PER_ROW"),
      "PER_ROW");
  for (const auto* mode : {"PER_ROW", "BATCH", "AUTOMATIC", "BATCH_DEFERRED"}) {
    request.session.systemProperties["rpc_streaming_mode"] = mode;
    EXPECT_EQ(
        toTaskConfigs(request).queryConfig.get<std::string>(
            "rpc_streaming_mode", "PER_ROW"),
        mode);
  }
}
