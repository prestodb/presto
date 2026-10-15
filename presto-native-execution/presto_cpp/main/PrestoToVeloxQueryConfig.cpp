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

#include "presto_cpp/main/PrestoToVeloxQueryConfig.h"

#include <algorithm>
#include <cctype>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <folly/Conv.h>
#include <folly/CppAttributes.h>
#include <folly/String.h>
#include <presto_cpp/presto_protocol/core/presto_protocol_core.h>
#include <velox/common/config/Config.h>
#include <velox/core/QueryCtx.h>

#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/common/LegacyHiveConfigKeys.h"
#include "presto_cpp/main/properties/session/SessionProperties.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/compression/Compression.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/core/QueryConfig.h"
#include "velox/functions/prestosql/PrestoQueryConfig.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace facebook::presto {
namespace {

void updateVeloxConfigsWithSpecialCases(
    std::unordered_map<std::string, std::string>& configStrings) {
  // If `legacy_timestamp` is true, the coordinator expects timestamp
  // conversions without a timezone to be converted to the user's
  // session_timezone.
  auto it = configStrings.find("legacy_timestamp");
  // `legacy_timestamp` default value is true in the coordinator.
  if ((it != configStrings.end()) && folly::to<bool>(it->second)) {
    configStrings.emplace(
        velox::core::QueryConfig::kAdjustTimestampToTimezone, "true");
  }
  // TODO: remove this once cpu driver slicing config is turned on by default in
  // Velox.
  it = configStrings.find(velox::core::QueryConfig::kDriverCpuTimeSliceLimitMs);
  if (it == configStrings.end()) {
    // Set it to 1 second to be aligned with Presto Java.
    configStrings.emplace(
        velox::core::QueryConfig::kDriverCpuTimeSliceLimitMs, "1000");
  }
}

void setTimestampWithTimezoneMode(
    std::unordered_map<std::string, std::string>& configs) {
  const SystemConfig* FOLLY_NONNULL const systemConfig =
      SystemConfig::instance();
  configs.insert_or_assign(
      velox::core::QueryConfig::kIgnoreTimeZoneLabel,
      systemConfig->legacyTimestampWithTimezone() ? "false" : "true");
}

// native_cudf_enabled is one of the few session properties whose legal values
// depend on the worker: a worker without cuDF registered cannot run anything
// on the GPU. Running such a query on the CPU instead would give it CPU
// performance without telling anybody, so fail it here, where the message can
// name both the property and the worker config that governs it, rather than
// leaving it to whatever downstream code notices.
void validateCudfConfigs(
    const std::unordered_map<std::string, std::string>& queryConfigs) {
  const auto it = queryConfigs.find(SessionProperties::kCudfEnabledConfig);
  if (it == queryConfigs.end() || !folly::to<bool>(it->second)) {
    return;
  }
  VELOX_USER_CHECK(
      SessionProperties::isCudfAvailable(),
      "{}=true, but cuDF is not registered on this worker. Enable it with "
      "'{}=true' in the worker's config on a worker built with cuDF, or unset "
      "{} to run on the CPU.",
      SessionProperties::kCudfEnabled,
      SessionProperties::kCudfEnabledConfig,
      SessionProperties::kCudfEnabled);
}

void updateFromSessionConfigs(
    const std::map<std::string, std::string>& systemProperties,
    std::unordered_map<std::string, std::string>& queryConfigs) {
  auto* sessionProperties = SessionProperties::instance();
  std::optional<std::string> traceFragmentId;
  std::optional<std::string> traceShardId;
  for (const auto& it : systemProperties) {
    if (it.first == SessionProperties::kTaskNoProgressTimeoutMs) {
      const auto timeoutMs = folly::tryTo<int64_t>(it.second);
      VELOX_USER_CHECK(
          timeoutMs.hasValue() && timeoutMs.value() >= 0,
          "Session property must be a non-negative integer: {}={}",
          it.first,
          it.second);
    }
    if (it.first == "rpc_streaming_mode") {
      queryConfigs[it.first] = it.second;
    } else if (it.first == SessionProperties::kQueryTraceFragmentId) {
      traceFragmentId = it.second;
    } else if (it.first == SessionProperties::kQueryTraceShardId) {
      traceShardId = it.second;
    } else if (it.first == SessionProperties::kShuffleCompressionCodec) {
      auto compression = it.second;
      std::transform(
          compression.begin(),
          compression.end(),
          compression.begin(),
          ::tolower);
      velox::common::CompressionKind compressionKind =
          velox::common::stringToCompressionKind(compression);
      queryConfigs[velox::core::QueryConfig::kShuffleCompressionKind] =
          velox::common::compressionKindToString(compressionKind);
    } else if (it.first == SessionProperties::kLegacyTimestampWithTimezone) {
      queryConfigs[velox::core::QueryConfig::kIgnoreTimeZoneLabel] =
          folly::to<bool>(it.second) ? "false" : "true";
    } else if (!sessionProperties->hasVeloxConfig(it.first)) {
      sessionProperties->updateSessionPropertyValue(it.first, it.second);
    } else {
      queryConfigs[sessionProperties->toVeloxConfig(it.first)] = it.second;
    }
  }

  // Construct query tracing regex and pass to Velox config.
  // It replaces the given native_query_trace_task_reg_exp if also set.
  if (traceFragmentId.has_value() || traceShardId.has_value()) {
    queryConfigs[velox::core::QueryConfig::kQueryTraceTaskRegExp] = ".*\\." +
        traceFragmentId.value_or(".*") + "\\..*\\." +
        traceShardId.value_or(".*") + "\\..*";
  }
}

void updateFromSessionConfigs(
    const protocol::SessionRepresentation& session,
    std::unordered_map<std::string, std::string>& queryConfigs) {
  updateFromSessionConfigs(session.systemProperties, queryConfigs);

  if (session.startTime) {
    queryConfigs[velox::core::QueryConfig::kSessionStartTime] =
        std::to_string(session.startTime);
  }

  if (session.source) {
    queryConfigs[velox::core::QueryConfig::kSource] = *session.source;
  }
  if (!session.clientTags.empty()) {
    queryConfigs[velox::core::QueryConfig::kClientTags] =
        folly::join(',', session.clientTags);
  }

  // If there's a timeZoneKey, convert to timezone name and add to the configs.
  queryConfigs.emplace(
      velox::core::QueryConfig::kSessionTimezone,
      velox::tz::getTimeZoneName(session.timeZoneKey));
}

void updateFromSystemConfigs(
    std::unordered_map<std::string, std::string>& queryConfigs) {
  const auto& systemConfig = SystemConfig::instance();
  struct ConfigMapping {
    std::string prestoSystemConfig;
    std::string veloxConfig;
    std::function<std::string(const std::string&)>
        toVeloxPropertyValueConverter{
            [](const std::string& prestoValue) { return prestoValue; }};
  };

  static const std::vector<ConfigMapping> veloxToPrestoConfigMapping{
      {.prestoSystemConfig = std::string(SystemConfig::kQueryMaxMemoryPerNode),
       .veloxConfig = velox::core::QueryConfig::kQueryMaxMemoryPerNode},

      {
          .prestoSystemConfig =
              std::string(SystemConfig::kSpillerFileCreateConfig),
          .veloxConfig = velox::core::QueryConfig::kSpillFileCreateConfig,
      },

      {
          .prestoSystemConfig =
              std::string(SystemConfig::kSpillerAggregationFileCreateConfig),
          .veloxConfig =
              velox::core::QueryConfig::kAggregationSpillFileCreateConfig,
      },

      {
          .prestoSystemConfig =
              std::string(SystemConfig::kSpillerHashJoinFileCreateConfig),
          .veloxConfig =
              velox::core::QueryConfig::kHashJoinSpillFileCreateConfig,
      },

      {.prestoSystemConfig = std::string(SystemConfig::kSpillEnabled),
       .veloxConfig = velox::core::QueryConfig::kSpillEnabled},

      {.prestoSystemConfig = std::string(SystemConfig::kJoinSpillEnabled),
       .veloxConfig = velox::core::QueryConfig::kJoinSpillEnabled},

      {.prestoSystemConfig = std::string(SystemConfig::kOrderBySpillEnabled),
       .veloxConfig = velox::core::QueryConfig::kOrderBySpillEnabled},

      {.prestoSystemConfig =
           std::string(SystemConfig::kAggregationSpillEnabled),
       .veloxConfig = velox::core::QueryConfig::kAggregationSpillEnabled},

      {.prestoSystemConfig = std::string(SystemConfig::kMaxSpillBytes),
       .veloxConfig = velox::core::QueryConfig::kMaxSpillBytes},

      {.prestoSystemConfig =
           std::string(SystemConfig::kRequestDataSizesMaxWaitSec),
       .veloxConfig = velox::core::QueryConfig::kRequestDataSizesMaxWaitSec},

      {.prestoSystemConfig = std::string(SystemConfig::kDriverMaxSplitPreload),
       .veloxConfig = velox::core::QueryConfig::kMaxSplitPreloadPerDriver},

      {.prestoSystemConfig =
           std::string(SystemConfig::kMaxLocalExchangeBufferSize),
       .veloxConfig = velox::core::QueryConfig::kMaxLocalExchangeBufferSize},

      {.prestoSystemConfig =
           std::string(SystemConfig::kMaxLocalExchangePartitionBufferSize),
       .veloxConfig =
           velox::core::QueryConfig::kMaxLocalExchangePartitionBufferSize},

      {.prestoSystemConfig =
           std::string(SystemConfig::kParallelOutputJoinBuildRowsEnabled),
       .veloxConfig =
           velox::core::QueryConfig::kParallelOutputJoinBuildRowsEnabled},

      {.prestoSystemConfig =
           std::string(SystemConfig::kHashProbeBloomFilterPushdownMaxSize),
       .veloxConfig =
           velox::core::QueryConfig::kHashProbeBloomFilterPushdownMaxSize},

      {.prestoSystemConfig = std::string(SystemConfig::kUseLegacyArrayAgg),
       .veloxConfig = velox::functions::prestosql::PrestoQueryConfig::qualify(
           velox::functions::prestosql::PrestoQueryConfig::
               kArrayAggIgnoreNulls)},

      {.prestoSystemConfig = std::string{SystemConfig::kTaskWriterCount},
       .veloxConfig = velox::core::QueryConfig::kTaskWriterCount},

      {.prestoSystemConfig =
           std::string{SystemConfig::kTaskPartitionedWriterCount},
       .veloxConfig = velox::core::QueryConfig::kTaskPartitionedWriterCount},

      {.prestoSystemConfig = std::string{SystemConfig::kExchangeMaxBufferSize},
       .veloxConfig = velox::core::QueryConfig::kMaxExchangeBufferSize,
       .toVeloxPropertyValueConverter =
           [](const auto& value) {
             return folly::to<std::string>(velox::config::toCapacity(
                 value, velox::config::CapacityUnit::BYTE));
           }},

      {.prestoSystemConfig = std::string(SystemConfig::kSinkMaxBufferSize),
       .veloxConfig = velox::core::QueryConfig::kMaxOutputBufferSize,
       .toVeloxPropertyValueConverter =
           [](const auto& value) {
             return folly::to<std::string>(velox::config::toCapacity(
                 value, velox::config::CapacityUnit::BYTE));
           }},

      {.prestoSystemConfig =
           std::string(SystemConfig::kDriverMaxPagePartitioningBufferSize),
       .veloxConfig = velox::core::QueryConfig::kMaxPartitionedOutputBufferSize,
       .toVeloxPropertyValueConverter =
           [](const auto& value) {
             return folly::to<std::string>(velox::config::toCapacity(
                 value, velox::config::CapacityUnit::BYTE));
           }},

      {.prestoSystemConfig =
           std::string(SystemConfig::kTaskMaxPartialAggregationMemory),
       .veloxConfig = velox::core::QueryConfig::kMaxPartialAggregationMemory,
       .toVeloxPropertyValueConverter =
           [](const auto& value) {
             return folly::to<std::string>(velox::config::toCapacity(
                 value, velox::config::CapacityUnit::BYTE));
           }},

      {.prestoSystemConfig =
           std::string(SystemConfig::kExchangeLazyFetchingEnabled),
       .veloxConfig = velox::core::QueryConfig::kExchangeLazyFetchingEnabled},
  };

  for (const auto& configMapping : veloxToPrestoConfigMapping) {
    const auto& veloxConfigName = configMapping.veloxConfig;
    const auto& systemConfigName = configMapping.prestoSystemConfig;
    const auto propertyOpt = systemConfig->optionalProperty(systemConfigName);
    if (propertyOpt.has_value()) {
      queryConfigs[veloxConfigName] =
          configMapping.toVeloxPropertyValueConverter(propertyOpt.value());
    }
  }
}
} // namespace

std::unordered_map<std::string, std::string>
toVeloxConfigsFromSessionProperties(
    const std::map<std::string, std::string>& sessionProperties) {
  std::unordered_map<std::string, std::string> configs;
  setTimestampWithTimezoneMode(configs);
  updateFromSessionConfigs(sessionProperties, configs);
  return configs;
}

std::unordered_map<std::string, std::string> toVeloxConfigs(
    const protocol::SessionRepresentation& session) {
  std::unordered_map<std::string, std::string> configs;

  // Firstly apply Presto system properties to Velox query config.
  updateFromSystemConfigs(configs);
  setTimestampWithTimezoneMode(configs);

  // Secondly apply and possibly override with Presto session properties.
  updateFromSessionConfigs(session, configs);

  // Finally apply special case configs.
  updateVeloxConfigsWithSpecialCases(configs);

  validateCudfConfigs(configs);
  return configs;
}

namespace {

// A connector is handed only its own catalog's session properties, never the
// query config, so a query that chose not to run on the GPU has to be told to
// every catalog it might read. That includes the catalogs the coordinator sent
// no properties for, which is every catalog the query overrode nothing on:
// without an entry the cuDF connectors would read their own worker-level
// default and hand a GPU data source to a query running CPU operators.
//
// Only the catalogs registered on this worker can be read by a task on it, so
// the registry is the full set, and only a query that chose explicitly needs
// an entry -- an absent key already means "whatever this worker decided".
void propagateCudfEnabledToConnectors(
    const std::unordered_map<std::string, std::string>& queryConfigs,
    std::unordered_map<
        std::string,
        std::unordered_map<std::string, std::string>>& connectorConfigs) {
  const auto it = queryConfigs.find(SessionProperties::kCudfEnabledConfig);
  if (it == queryConfigs.end()) {
    return;
  }
  for (const auto& catalog :
       velox::connector::ConnectorRegistry::global().snapshot()) {
    connectorConfigs[catalog.first][SessionProperties::kCudfEnabledConfig] =
        it->second;
  }
}

std::unordered_map<std::string, std::shared_ptr<velox::config::ConfigBase>>
toConnectorConfigs(
    const protocol::TaskUpdateRequest& taskUpdateRequest,
    const std::unordered_map<std::string, std::string>& queryConfigs,
    velox::core::CredentialKeys& credentialKeys) {
  std::unordered_map<std::string, std::unordered_map<std::string, std::string>>
      rawConnectorConfigs;
  for (const auto& entry : taskUpdateRequest.session.catalogProperties) {
    std::unordered_map<std::string, std::string> connectorConfig;
    // remove native prefix from native connector session property names
    for (const auto& sessionProperty : entry.second) {
      auto veloxConfig = (sessionProperty.first.rfind("native_", 0) == 0)
          ? sessionProperty.first.substr(7)
          : sessionProperty.first;
      connectorConfig.emplace(veloxConfig, sessionProperty.second);
    }
    util::migrateLegacyHiveParquetSessionKeys(connectorConfig);
    for (const auto& [key, credential] : taskUpdateRequest.extraCredentials) {
      credentialKeys.write(
          connectorConfig,
          entry.first,
          key,
          credential,
          velox::core::CredentialKeys::OnConflict::kKeep);
    }
    connectorConfig.insert({"user", taskUpdateRequest.session.user});
    if (taskUpdateRequest.session.source) {
      connectorConfig.insert({"source", *taskUpdateRequest.session.source});
    }
    if (taskUpdateRequest.session.schema) {
      connectorConfig.insert({"schema", *taskUpdateRequest.session.schema});
    }
    rawConnectorConfigs.insert({entry.first, std::move(connectorConfig)});
  }

  propagateCudfEnabledToConnectors(queryConfigs, rawConnectorConfigs);

  std::unordered_map<std::string, std::shared_ptr<velox::config::ConfigBase>>
      connectorConfigs;
  connectorConfigs.reserve(rawConnectorConfigs.size());
  for (auto& [catalogName, connectorConfig] : rawConnectorConfigs) {
    connectorConfigs.insert(
        {catalogName,
         std::make_shared<velox::config::ConfigBase>(
             std::move(connectorConfig))});
  }
  return connectorConfigs;
}
} // namespace

TaskConfigs toTaskConfigs(
    const protocol::TaskUpdateRequest& taskUpdateRequest) {
  velox::core::CredentialKeys credentialKeys;
  auto configs = toVeloxConfigs(taskUpdateRequest.session);
  // Credential names are client-chosen, so one can name a typed key the config
  // does not hold. The trace then redacts that key like any credential, and a
  // replay cannot parse it; leaking the credential would be worse.
  for (const auto& [key, credential] : taskUpdateRequest.extraCredentials) {
    credentialKeys.write(
        configs,
        /*connectorId=*/"",
        key,
        credential,
        velox::core::CredentialKeys::OnConflict::kKeep);
  }

  auto connectorConfigs =
      toConnectorConfigs(taskUpdateRequest, configs, credentialKeys);

  return {
      .queryConfig = velox::core::QueryConfig(std::move(configs)),
      .connectorConfigs = std::move(connectorConfigs),
      .credentialKeys = std::move(credentialKeys)};
}

} // namespace facebook::presto
