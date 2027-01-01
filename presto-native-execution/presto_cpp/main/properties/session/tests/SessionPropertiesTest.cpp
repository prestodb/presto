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

#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/properties/session/SessionProperties.h"
#include "velox/core/QueryConfig.h"

using namespace facebook::presto;
using namespace facebook::velox;

class SessionPropertiesTest : public testing::Test {};

TEST_F(SessionPropertiesTest, taskNoProgressTimeoutDefaultsToWorkerConfig) {
  const std::string workerTimeoutMs = "1260000";
  std::unordered_map<std::string, std::string> workerConfig{
      {std::string(
           SystemConfig::kDriverCancelTasksWithStuckOperatorsThresholdMs),
       workerTimeoutMs}};
  SystemConfig::instance()->initialize(
      std::make_unique<config::ConfigBase>(std::move(workerConfig)));

  const SessionProperties sessionProperties;
  for (const auto& property : sessionProperties.serialize()) {
    if (property["name"] == SessionProperties::kTaskNoProgressTimeoutMs) {
      EXPECT_EQ(property["defaultValue"], workerTimeoutMs);
      return;
    }
  }
  FAIL() << "Property is not registered";
}

TEST_F(SessionPropertiesTest, validateMapping) {
  const std::unordered_map<std::string, std::string> expectedMappings = {
      {SessionProperties::kTaskNoProgressTimeoutMs,
       SessionProperties::kTaskNoProgressTimeoutMs},
      {SessionProperties::kBroadcastFileDescriptorEnabled,
       SessionProperties::kBroadcastFileDescriptorEnabled},
      {SessionProperties::kCudfExchangeEnabled,
       SessionProperties::kCudfExchangeEnabledConfig},
      {SessionProperties::kExprEvalSimplified,
       core::QueryConfig::kExprEvalSimplified},
      {SessionProperties::kExprMaxArraySizeInReduce,
       core::QueryConfig::kExprMaxArraySizeInReduce},
      {SessionProperties::kExprMaxCompiledRegexes,
       core::QueryConfig::kExprMaxCompiledRegexes},
      {SessionProperties::kMaxPartialAggregationMemory,
       core::QueryConfig::kMaxPartialAggregationMemory},
      {SessionProperties::kMaxExtendedPartialAggregationMemory,
       core::QueryConfig::kMaxExtendedPartialAggregationMemory},
      {SessionProperties::kMaxSpillLevel, core::QueryConfig::kMaxSpillLevel},
      {SessionProperties::kMaxSpillFileSize,
       core::QueryConfig::kMaxSpillFileSize},
      {SessionProperties::kMaxSpillBytes, core::QueryConfig::kMaxSpillBytes},
      {SessionProperties::kSpillPrefixSortMaxBytes,
       core::QueryConfig::kSpillPrefixSortMaxBytes},
      {SessionProperties::kHashProbeBloomFilterPushdownMaxSize,
       core::QueryConfig::kHashProbeBloomFilterPushdownMaxSize},
      {SessionProperties::kHashProbeStringDynamicFilterPushdownEnabled,
       core::QueryConfig::kHashProbeStringDynamicFilterPushdownEnabled},
      {SessionProperties::kRpcRateLimiterAdaptiveEnabled,
       core::QueryConfig::kRpcRateLimiterAdaptiveEnabled},
      {SessionProperties::kRpcRateLimiterMinLimit,
       core::QueryConfig::kRpcRateLimiterMinLimit},
      {SessionProperties::kRpcRateLimiterDecreaseFactor,
       core::QueryConfig::kRpcRateLimiterDecreaseFactor},
      {SessionProperties::kRpcRateLimiterMaxLimit,
       core::QueryConfig::kRpcRateLimiterMaxLimit},
      {SessionProperties::kRpcRateLimiterTightenLimit,
       core::QueryConfig::kRpcRateLimiterTightenLimit},
      {SessionProperties::kRpcRateLimiterHardLimit,
       "rpc.ratelimiter.hard_limit"},
      {SessionProperties::kRpcCongestionMaxWindow,
       core::QueryConfig::kRpcCongestionMaxWindow},
      {SessionProperties::kRpcCongestionBatchStartWindow,
       core::QueryConfig::kRpcCongestionBatchStartWindow},
      {SessionProperties::kRpcCongestionAsyncGrowthMaxWindow,
       core::QueryConfig::kRpcCongestionAsyncGrowthMaxWindow},
      {SessionProperties::kSpillCompressionCodec,
       core::QueryConfig::kSpillCompressionKind},
      {SessionProperties::kSpillWriteBufferSize,
       core::QueryConfig::kSpillWriteBufferSize},
      {SessionProperties::kSpillFileCreateConfig,
       core::QueryConfig::kSpillFileCreateConfig},
      {SessionProperties::kAggregationSpillFileCreateConfig,
       core::QueryConfig::kAggregationSpillFileCreateConfig},
      {SessionProperties::kHashJoinSpillFileCreateConfig,
       core::QueryConfig::kHashJoinSpillFileCreateConfig},
      {SessionProperties::kJoinSpillEnabled,
       core::QueryConfig::kJoinSpillEnabled},
      {SessionProperties::kWindowSpillEnabled,
       core::QueryConfig::kWindowSpillEnabled},
      {SessionProperties::kWriterSpillEnabled,
       core::QueryConfig::kWriterSpillEnabled},
      {SessionProperties::kWriterFlushThresholdBytes,
       core::QueryConfig::kWriterFlushThresholdBytes},
      {SessionProperties::kRowNumberSpillEnabled,
       core::QueryConfig::kRowNumberSpillEnabled},
      {SessionProperties::kMarkDistinctSpillEnabled,
       core::QueryConfig::kMarkDistinctSpillEnabled},
      {SessionProperties::kSpillerNumPartitionBits,
       core::QueryConfig::kSpillNumPartitionBits},
      {SessionProperties::kTopNRowNumberSpillEnabled,
       core::QueryConfig::kTopNRowNumberSpillEnabled},
      {SessionProperties::kAbandonPartialAggregationMinRows,
       core::QueryConfig::kAbandonPartialAggregationMinRows},
      {SessionProperties::kAbandonPartialAggregationMinPct,
       core::QueryConfig::kAbandonPartialAggregationMinPct},
      {SessionProperties::kAbandonPartialTopNRowNumberMinRows,
       core::QueryConfig::kAbandonPartialTopNRowNumberMinRows},
      {SessionProperties::kAbandonPartialTopNRowNumberMinPct,
       core::QueryConfig::kAbandonPartialTopNRowNumberMinPct},
      {SessionProperties::kValidateOutputFromOperators,
       core::QueryConfig::kValidateOutputFromOperators},
      {SessionProperties::kDebugDisableExpressionWithPeeling,
       core::QueryConfig::kDebugDisableExpressionWithPeeling},
      {SessionProperties::kDebugDisableCommonSubExpressions,
       core::QueryConfig::kDebugDisableCommonSubExpressions},
      {SessionProperties::kDebugDisableExpressionWithMemoization,
       core::QueryConfig::kDebugDisableExpressionWithMemoization},
      {SessionProperties::kDebugDisableExpressionWithLazyInputs,
       core::QueryConfig::kDebugDisableExpressionWithLazyInputs},
      {SessionProperties::kDebugMemoryPoolNameRegex,
       core::QueryConfig::kDebugMemoryPoolNameRegex},
      {SessionProperties::kDebugMemoryPoolWarnThresholdBytes,
       core::QueryConfig::kDebugMemoryPoolWarnThresholdBytes},
      {SessionProperties::kSelectiveNimbleReaderEnabled,
       core::QueryConfig::kSelectiveNimbleReaderEnabled},
      {SessionProperties::kQueryTraceEnabled,
       core::QueryConfig::kQueryTraceEnabled},
      {SessionProperties::kQueryTraceDir, core::QueryConfig::kQueryTraceDir},
      {SessionProperties::kQueryTraceNodeId,
       core::QueryConfig::kQueryTraceNodeId},
      {SessionProperties::kQueryTraceMaxBytes,
       core::QueryConfig::kQueryTraceMaxBytes},
      {SessionProperties::kOpTraceDirectoryCreateConfig,
       core::QueryConfig::kOpTraceDirectoryCreateConfig},
      {SessionProperties::kMaxOutputBufferSize,
       core::QueryConfig::kMaxOutputBufferSize},
      {SessionProperties::kMaxPartitionedOutputBufferSize,
       core::QueryConfig::kMaxPartitionedOutputBufferSize},
      {SessionProperties::kPartitionedOutputEagerFlush,
       core::QueryConfig::kPartitionedOutputEagerFlush},
      {SessionProperties::kMinShuffleCompressionPageSizeBytes,
       core::QueryConfig::kMinShuffleCompressionPageSizeBytes},
      {SessionProperties::kLegacyTimestamp,
       core::QueryConfig::kAdjustTimestampToTimezone},
      {SessionProperties::kLegacyTimestampWithTimezone,
       core::QueryConfig::kIgnoreTimeZoneLabel},
      {SessionProperties::kDriverCpuTimeSliceLimitMs,
       core::QueryConfig::kDriverCpuTimeSliceLimitMs},
      {SessionProperties::kMaxLocalExchangePartitionCount,
       core::QueryConfig::kMaxLocalExchangePartitionCount},
      {SessionProperties::kSpillPrefixSortEnabled,
       core::QueryConfig::kSpillPrefixSortEnabled},
      {SessionProperties::kPrefixSortNormalizedKeyMaxBytes,
       core::QueryConfig::kPrefixSortNormalizedKeyMaxBytes},
      {SessionProperties::kPrefixSortMinRows,
       core::QueryConfig::kPrefixSortMinRows},
      {SessionProperties::kPrefixSortMaxStringPrefixLength,
       core::QueryConfig::kPrefixSortMaxStringPrefixLength},
      {SessionProperties::kPrefixSortPackedPrefixEnabled,
       core::QueryConfig::kPrefixSortPackedPrefixEnabled},
      {SessionProperties::kScaleWriterRebalanceMaxMemoryUsageRatio,
       core::QueryConfig::kScaleWriterRebalanceMaxMemoryUsageRatio},
      {SessionProperties::kScaleWriterMaxPartitionsPerWriter,
       core::QueryConfig::kScaleWriterMaxPartitionsPerWriter},
      {SessionProperties::
           kScaleWriterMinPartitionProcessedBytesRebalanceThreshold,
       core::QueryConfig::
           kScaleWriterMinPartitionProcessedBytesRebalanceThreshold},
      {SessionProperties::kScaleWriterMinProcessedBytesRebalanceThreshold,
       core::QueryConfig::kScaleWriterMinProcessedBytesRebalanceThreshold},
      {SessionProperties::kTableScanScaledProcessingEnabled,
       core::QueryConfig::kTableScanScaledProcessingEnabled},
      {SessionProperties::kTableScanScaleUpMemoryUsageRatio,
       core::QueryConfig::kTableScanScaleUpMemoryUsageRatio},
      {SessionProperties::kStreamingAggregationMinOutputBatchRows,
       core::QueryConfig::kStreamingAggregationMinOutputBatchRows},
      {SessionProperties::kRequestDataSizesMaxWaitSec,
       core::QueryConfig::kRequestDataSizesMaxWaitSec},
      {SessionProperties::kNativeQueryMemoryReclaimerPriority,
       core::QueryConfig::kQueryMemoryReclaimerPriority},
      {SessionProperties::kMaxNumSplitsListenedTo,
       core::QueryConfig::kMaxNumSplitsListenedTo},
      {SessionProperties::kIndexLookupJoinMaxPrefetchBatches,
       core::QueryConfig::kIndexLookupJoinMaxPrefetchBatches},
      {SessionProperties::kIndexLookupJoinSplitOutput,
       core::QueryConfig::kIndexLookupJoinSplitOutput},
      {SessionProperties::kUnnestSplitOutput,
       core::QueryConfig::kUnnestSplitOutput},
      {SessionProperties::kUseVeloxGeospatialJoin,
       SessionProperties::kUseVeloxGeospatialJoin},
      {SessionProperties::kAggregationCompactionBytesThreshold,
       core::QueryConfig::kAggregationCompactionBytesThreshold},
      {SessionProperties::kAggregationCompactionUnusedMemoryRatio,
       core::QueryConfig::kAggregationCompactionUnusedMemoryRatio},
      {SessionProperties::kAggregationMemoryCompactionReclaimEnabled,
       core::QueryConfig::kAggregationMemoryCompactionReclaimEnabled},
      {SessionProperties::kMergeJoinOutputBatchStartSize,
       core::QueryConfig::kMergeJoinOutputBatchStartSize}};

  const auto sessionProperties = SessionProperties::instance();
  for (const auto& [sessionProperty, expectedVeloxConfig] : expectedMappings) {
    ASSERT_EQ(
        expectedVeloxConfig, sessionProperties->toVeloxConfig(sessionProperty));
  }
}
