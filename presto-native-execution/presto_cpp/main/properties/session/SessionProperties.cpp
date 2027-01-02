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

#include "presto_cpp/main/properties/session/SessionProperties.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include <fmt/format.h>
#include <folly/Conv.h>

#include <velox/common/base/Exceptions.h>
#include "presto_cpp/main/common/Configs.h"
#include "presto_cpp/main/common/Utils.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/ExchangeTransportRegistry.h"
#include "velox/exec/OutputTransportRegistry.h"
#include "velox/type/Type.h"
#ifdef PRESTO_ENABLE_CUDF
#include "velox/experimental/cudf/exec/ToCudf.h"
#endif

using namespace facebook::velox;

namespace facebook::presto {

SessionProperties* SessionProperties::instance() {
  static std::unique_ptr<SessionProperties> instance =
      std::make_unique<SessionProperties>();
  return instance.get();
}

bool SessionProperties::isCudfAvailable() {
#ifdef PRESTO_ENABLE_CUDF
  return velox::cudf_velox::cudfIsRegistered();
#else
  return false;
#endif
}

bool SessionProperties::isCudfExchangeAvailable(
    const velox::core::QueryCtx* queryCtx) {
  const std::string kUcx{velox::core::TransportKind::kUcx};
  // Both ends: the producing task resolves the output transport and the
  // consuming task the exchange one, so an edge is only usable when both are
  // registered.
  if (queryCtx != nullptr) {
    return velox::exec::ExchangeTransportRegistry::tryGet(*queryCtx, kUcx) !=
        nullptr &&
        velox::exec::OutputTransportRegistry::tryGet(*queryCtx, kUcx) !=
        nullptr;
  }
  return velox::exec::ExchangeTransportRegistry::tryGet(kUcx) != nullptr &&
      velox::exec::OutputTransportRegistry::tryGet(kUcx) != nullptr;
}

// List of native session properties is kept as the source of truth here.
SessionProperties::SessionProperties() {
  using velox::core::QueryConfig;
  // Use empty instance to get default property values.
  QueryConfig c{{}};

  // The default follows this worker: on where cuDF is registered, off where it
  // is not. This is computed when the singleton is first used, which on a
  // worker is after PrestoServer::run() has called registerCudf().
  addSessionProperty(
      kCudfEnabled,
      "Native Execution only. Whether this query may run on the GPU. Defaults "
      "to true on a worker that has cuDF registered, which is a worker with "
      "'cudf.enabled' set in its system config in a build with cuDF, and to "
      "false on every other worker. Setting it false keeps the whole query on "
      "CPU operators and the in-memory exchange; setting it true on a worker "
      "without cuDF fails the query instead of silently running it on the CPU.",
      BOOLEAN(),
      false,
      kCudfEnabledConfig,
      util::boolToLowerCaseString(isCudfAvailable()));

  // A constant default, so that it does not depend on when this singleton is
  // first created relative to registerCudf(). The coordinator sends this
  // property only when a query sets it, so the default never reaches the plan
  // converter, which resolves an unset value per exchange edge from what this
  // worker has registered.
  addSessionProperty(
      kCudfExchangeEnabled,
      "Native Execution only. Whether this query's worker-to-worker exchanges "
      "may use the cuDF UCX transport. When unset, the worker decides: it uses "
      "the transport where it is registered, which is a worker with "
      "'cudf.exchange' enabled in a build that has the UCX exchange, and the "
      "in-memory transport elsewhere. Leaving it unset is therefore not the "
      "same as setting it false, which always uses the in-memory transport. "
      "Setting it true on a worker without the transport fails the query "
      "instead of silently using the in-memory transport.",
      BOOLEAN(),
      false,
      kCudfExchangeEnabledConfig,
      "false");

  addSessionProperty(
      kTaskNoProgressTimeoutMs,
      "Presto-on-Spark only. Maximum time without task progress in milliseconds. "
      "Zero disables the timeout. Defaults to the worker's "
      "driver.cancel-tasks-with-stuck-operators-threshold-ms config.",
      BIGINT(),
      false,
      kTaskNoProgressTimeoutMs,
      std::to_string(
          SystemConfig::instance()
              ->driverCancelTasksWithStuckOperatorsThresholdMs()));

  addSessionProperty(
      kExprEvalSimplified,
      "Native Execution only. Enable simplified path in expression evaluation",
      BOOLEAN(),
      false,
      QueryConfig::kExprEvalSimplified,
      util::boolToLowerCaseString(c.exprEvalSimplified()));

  addSessionProperty(
      kExprMaxArraySizeInReduce,
      "Reduce() function will throw an error if it encounters an array of size greater than this value.",
      BIGINT(),
      false,
      QueryConfig::kExprMaxArraySizeInReduce,
      std::to_string(c.exprMaxArraySizeInReduce()));

  addSessionProperty(
      kExprMaxCompiledRegexes,
      "Controls maximum number of compiled regular expression patterns per regular expression function instance "
      "per thread of execution.",
      BIGINT(),
      false,
      QueryConfig::kExprMaxCompiledRegexes,
      std::to_string(c.exprMaxCompiledRegexes()));

  addSessionProperty(
      kMaxPartialAggregationMemory,
      "The max partial aggregation memory when data reduction is not optimal.",
      BIGINT(),
      false,
      QueryConfig::kMaxPartialAggregationMemory,
      std::to_string(c.maxPartialAggregationMemoryUsage()));

  addSessionProperty(
      kMaxExtendedPartialAggregationMemory,
      "The max partial aggregation memory when data reduction is optimal.",
      BIGINT(),
      false,
      QueryConfig::kMaxExtendedPartialAggregationMemory,
      std::to_string(c.maxExtendedPartialAggregationMemoryUsage()));

  addSessionProperty(
      kAbandonPartialAggregationMinRows,
      "Number of input rows to receive before starting to check whether to "
      "abandon partial aggregation.",
      INTEGER(),
      false,
      QueryConfig::kAbandonPartialAggregationMinRows,
      std::to_string(c.abandonPartialAggregationMinRows()));

  addSessionProperty(
      kAbandonPartialAggregationMinPct,
      "Abandons partial aggregation if number of groups equals or exceeds this "
      "percentage of the number of input rows.",
      INTEGER(),
      false,
      QueryConfig::kAbandonPartialAggregationMinPct,
      std::to_string(c.abandonPartialAggregationMinPct()));

  addSessionProperty(
      kMaxSpillLevel,
      "Native Execution only. The maximum allowed spilling level for hash join "
      "build. 0 is the initial spilling level, -1 means unlimited.",
      INTEGER(),
      false,
      QueryConfig::kMaxSpillLevel,
      std::to_string(c.maxSpillLevel()));

  addSessionProperty(
      kMaxSpillFileSize,
      "The max allowed spill file size. If it is zero, then there is no limit.",
      INTEGER(),
      false,
      QueryConfig::kMaxSpillFileSize,
      std::to_string(c.maxSpillFileSize()));

  addSessionProperty(
      kMaxSpillBytes,
      "The max allowed spill bytes.",
      BIGINT(),
      false,
      QueryConfig::kMaxSpillBytes,
      std::to_string(c.maxSpillBytes()));

  addSessionProperty(
      kSpillPrefixSortMaxBytes,
      "Maximum scratch memory in bytes per spill run for prefix-sort. "
      "Use 0 for no byte limit.",
      BIGINT(),
      false,
      QueryConfig::kSpillPrefixSortMaxBytes,
      fmt::to_string(c.spillPrefixSortMaxBytes()));

  addSessionProperty(
      kHashProbeBloomFilterPushdownMaxSize,
      "Native Execution only. Maximum size in bytes of the Bloom filter that a "
      "hash join builds from its build-side keys and pushes down to the "
      "probe-side table scan. 0 disables the push-down.",
      BIGINT(),
      false,
      QueryConfig::kHashProbeBloomFilterPushdownMaxSize,
      std::to_string(c.hashProbeBloomFilterPushdownMaxSize()));

  addSessionProperty(
      kRpcRateLimiterAdaptiveEnabled,
      "Native Execution only. Enable the adaptive per-tier RPC rate limiter "
      "(AIMD on the backend rate-limit/timeout overload signal).",
      BOOLEAN(),
      false,
      QueryConfig::kRpcRateLimiterAdaptiveEnabled,
      util::boolToLowerCaseString(c.rpcRateLimiterAdaptiveEnabled()));

  addSessionProperty(
      kRpcRateLimiterMinLimit,
      "Native Execution only. Integral override for the adaptive RPC "
      "congestion-window floor. Zero delegates to the backend policy.",
      BIGINT(),
      false,
      QueryConfig::kRpcRateLimiterMinLimit,
      folly::to<std::string>(c.rpcRateLimiterMinLimit()));

  addSessionProperty(
      kRpcRateLimiterDecreaseFactor,
      "Native Execution only. Multiplicative-decrease factor for the adaptive "
      "RPC rate limiter's per-tier window. Canonical typed overload completions "
      "from the same admitted epoch are coalesced; function-specific aggregate "
      "overload verdicts apply at driver consumption.",
      DOUBLE(),
      false,
      QueryConfig::kRpcRateLimiterDecreaseFactor,
      folly::to<std::string>(c.rpcRateLimiterDecreaseFactor()));

  addSessionProperty(
      kRpcRateLimiterMaxLimit,
      "Native Execution only. Legacy per-tier RPC rate-limiter ceiling. "
      "Default 200; zero defers to the function or built-in legacy limit. "
      "Superseded by native_rpc_ratelimiter_hard_limit when non-negative.",
      BIGINT(),
      false,
      QueryConfig::kRpcRateLimiterMaxLimit,
      folly::to<std::string>(c.rpcRateLimiterMaxLimit()));

  addSessionProperty(
      kRpcRateLimiterTightenLimit,
      "Native Execution only. When true, a positive "
      "native_rpc_ratelimiter_max_limit can only lower the function ceiling "
      "instead of replacing it: the smaller applies. Ignored when "
      "native_rpc_ratelimiter_hard_limit is zero or more.",
      BOOLEAN(),
      false,
      QueryConfig::kRpcRateLimiterTightenLimit,
      util::boolToLowerCaseString(c.rpcRateLimiterTightenLimit()));

  addSessionProperty(
      kRpcRateLimiterHardLimit,
      "Native Execution only. Versioned per-tier RPC hard ceiling. Minus one "
      "preserves legacy max-limit semantics for mixed-version rollout. Zero "
      "adds no session ceiling; a positive value combines with the function "
      "ceiling.",
      BIGINT(),
      false,
      "rpc.ratelimiter.hard_limit",
      "-1");

  addSessionProperty(
      kRpcCongestionBatchStartWindow,
      "Native Execution only. Initial per-driver BATCH RPC congestion window. "
      "Zero preserves the default of 2; positive values are clamped to the "
      "window bounds.",
      BIGINT(),
      false,
      QueryConfig::kRpcCongestionBatchStartWindow,
      fmt::to_string(c.rpcCongestionBatchStartWindow()));

  addSessionProperty(
      kRpcCongestionAsyncGrowthMaxWindow,
      "Native Execution only. Cap for per-driver BATCH window growth on clean "
      "completions that carry no usable latency sample. Zero disables recovery "
      "growth; overload may still shrink the window. Positive values enable "
      "bounded additive growth.",
      BIGINT(),
      false,
      QueryConfig::kRpcCongestionAsyncGrowthMaxWindow,
      fmt::to_string(c.rpcCongestionAsyncGrowthMaxWindow()));

  addSessionProperty(
      kRpcCongestionMaxWindow,
      "Native Execution only. Ceiling for the per-driver RPC congestion window "
      "(0 = per-mode default: PER_ROW 100, BATCH 256).",
      BIGINT(),
      false,
      QueryConfig::kRpcCongestionMaxWindow,
      folly::to<std::string>(c.rpcCongestionMaxWindow()));

  addSessionProperty(
      kSpillCompressionCodec,
      "Native Execution only. The compression algorithm type to compress the "
      "spilled data.\n Supported compression codecs are: ZLIB, SNAPPY, LZO, "
      "ZSTD, LZ4 and GZIP. NONE means no compression.",
      VARCHAR(),
      false,
      QueryConfig::kSpillCompressionKind,
      c.spillCompressionKind());

  addSessionProperty(
      kSpillWriteBufferSize,
      "Native Execution only. The maximum size in bytes to buffer the serialized "
      "spill data before writing to disk for IO efficiency. If set to zero, "
      "buffering is disabled.",
      BIGINT(),
      false,
      QueryConfig::kSpillWriteBufferSize,
      std::to_string(c.spillWriteBufferSize()));

  addSessionProperty(
      kSpillFileCreateConfig,
      "Native Execution only. Config used to create spill files. This config is "
      "provided to underlying file system and the config is free form. The form should be "
      "defined by the underlying file system.",
      VARCHAR(),
      false,
      QueryConfig::kSpillFileCreateConfig,
      c.spillFileCreateConfig());

  addSessionProperty(
      kAggregationSpillFileCreateConfig,
      "Native Execution only. Config used to create aggregation spill files. "
      "This config is provided to underlying file system and the config is "
      "free form. The form should be defined by the underlying file system.",
      VARCHAR(),
      false,
      QueryConfig::kAggregationSpillFileCreateConfig,
      c.aggregationSpillFileCreateConfig());

  addSessionProperty(
      kHashJoinSpillFileCreateConfig,
      "Native Execution only. Config used to create hash join spill files. "
      "This config is provided to underlying file system and the config is "
      "free form. The form should be defined by the underlying file system.",
      VARCHAR(),
      false,
      QueryConfig::kHashJoinSpillFileCreateConfig,
      c.hashJoinSpillFileCreateConfig());

  addSessionProperty(
      kJoinSpillEnabled,
      "Native Execution only. Enable join spilling on native engine",
      BOOLEAN(),
      false,
      QueryConfig::kJoinSpillEnabled,
      util::boolToLowerCaseString(c.joinSpillEnabled()));

  addSessionProperty(
      kWindowSpillEnabled,
      "Native Execution only. Enable window spilling on native engine",
      BOOLEAN(),
      false,
      QueryConfig::kWindowSpillEnabled,
      util::boolToLowerCaseString(c.windowSpillEnabled()));

  addSessionProperty(
      kWriterSpillEnabled,
      "Native Execution only. Enable writer spilling on native engine",
      BOOLEAN(),
      false,
      QueryConfig::kWriterSpillEnabled,
      util::boolToLowerCaseString(c.writerSpillEnabled()));

  addSessionProperty(
      kWriterFlushThresholdBytes,
      "Native Execution only. Minimum memory footprint size required "
      "to reclaim memory from a file writer by flushing its buffered data to "
      "disk.",
      BIGINT(),
      false,
      QueryConfig::kWriterFlushThresholdBytes,
      std::to_string(c.writerFlushThresholdBytes()));

  addSessionProperty(
      kRowNumberSpillEnabled,
      "Native Execution only. Enable row number spilling on native engine",
      BOOLEAN(),
      false,
      QueryConfig::kRowNumberSpillEnabled,
      util::boolToLowerCaseString(c.rowNumberSpillEnabled()));

  addSessionProperty(
      kMarkDistinctSpillEnabled,
      "Native Execution only. Enable mark distinct spilling on native engine",
      BOOLEAN(),
      false,
      QueryConfig::kMarkDistinctSpillEnabled,
      util::boolToLowerCaseString(c.markDistinctSpillEnabled()));

  addSessionProperty(
      kSpillerNumPartitionBits,
      "The number of bits (N) used to calculate the spilling "
      "partition number for hash join and RowNumber: 2 ^ N",
      TINYINT(),
      false,
      QueryConfig::kSpillNumPartitionBits,
      std::to_string(c.spillNumPartitionBits()));

  addSessionProperty(
      kTopNRowNumberSpillEnabled,
      "Native Execution only. Enable topN row number spilling on native engine",
      BOOLEAN(),
      false,
      QueryConfig::kTopNRowNumberSpillEnabled,
      util::boolToLowerCaseString(c.topNRowNumberSpillEnabled()));

  addSessionProperty(
      kAbandonPartialTopNRowNumberMinRows,
      "Native Execution only. Number of rows accumulated by the partial "
      "TopNRowNumber operator before checking whether to abandon it. Must be "
      "greater than 0.",
      INTEGER(),
      false,
      QueryConfig::kAbandonPartialTopNRowNumberMinRows,
      std::to_string(c.abandonPartialTopNRowNumberMinRows()));

  addSessionProperty(
      kAbandonPartialTopNRowNumberMinPct,
      "Native Execution only. Percentage of accumulated input rows still "
      "retained by the partial TopNRowNumber operator at or above which the "
      "operator is abandoned and degrades to pass-through. Only checked once "
      "native_abandon_partial_topn_row_number_min_rows rows have been "
      "accumulated. Must be between 0 and 100.",
      INTEGER(),
      false,
      QueryConfig::kAbandonPartialTopNRowNumberMinPct,
      std::to_string(c.abandonPartialTopNRowNumberMinPct()));

  addSessionProperty(
      kValidateOutputFromOperators,
      "If set to true, then during execution of tasks, the output vectors of "
      "every operator are validated for consistency. This is an expensive check "
      "so should only be used for debugging. It can help debug issues where "
      "malformed vector cause failures or crashes by helping identify which "
      "operator is generating them.",
      BOOLEAN(),
      false,
      QueryConfig::kValidateOutputFromOperators,
      util::boolToLowerCaseString(c.validateOutputFromOperators()));

  addSessionProperty(
      kDebugDisableExpressionWithPeeling,
      "If set to true, disables optimization in expression evaluation to peel "
      "common dictionary layer from inputs. Should only be used for debugging.",
      BOOLEAN(),
      false,
      QueryConfig::kDebugDisableExpressionWithPeeling,
      util::boolToLowerCaseString(c.debugDisableExpressionsWithPeeling()));

  addSessionProperty(
      kDebugDisableCommonSubExpressions,
      "If set to true, disables optimization in expression evaluation to "
      "re-use cached results for common sub-expressions. Should only be "
      "used for debugging.",
      BOOLEAN(),
      false,
      QueryConfig::kDebugDisableCommonSubExpressions,
      util::boolToLowerCaseString(c.debugDisableCommonSubExpressions()));

  addSessionProperty(
      kDebugDisableExpressionWithMemoization,
      "If set to true, disables optimization in expression evaluation to "
      "re-use cached results between subsequent input batches that are "
      "dictionary encoded and have the same alphabet(underlying flat vector). "
      "Should only be used for debugging.",
      BOOLEAN(),
      false,
      QueryConfig::kDebugDisableExpressionWithMemoization,
      util::boolToLowerCaseString(c.debugDisableExpressionsWithMemoization()));

  addSessionProperty(
      kDebugDisableExpressionWithLazyInputs,
      "If set to true, disables optimization in expression evaluation to delay "
      "loading of lazy inputs unless required. Should only be used for "
      "debugging.",
      BOOLEAN(),
      false,
      QueryConfig::kDebugDisableExpressionWithLazyInputs,
      util::boolToLowerCaseString(c.debugDisableExpressionsWithLazyInputs()));

  addSessionProperty(
      kDebugMemoryPoolNameRegex,
      "Regex for filtering on memory pool name if not empty. This allows us to "
      "only track the callsites of memory allocations for memory pools whose "
      "name matches the specified regular expression. Empty string means no "
      "match for all.",
      VARCHAR(),
      false,
      QueryConfig::kDebugMemoryPoolNameRegex,
      c.debugMemoryPoolNameRegex());

  addSessionProperty(
      kDebugMemoryPoolWarnThresholdBytes,
      "Warning threshold in bytes for debug memory pools. When set to a "
      "non-zero value, a warning will be logged once per memory pool when "
      "allocations cause the pool to exceed this threshold. This is useful for "
      "identifying memory usage patterns during debugging. Requires allocation "
      "tracking to be enabled with `native_debug_memory_pool_name_regex` "
      "for the pool. A value of 0 means no warning threshold is enforced.",
      BIGINT(),
      false,
      QueryConfig::kDebugMemoryPoolWarnThresholdBytes,
      std::to_string(c.debugMemoryPoolWarnThresholdBytes()));

  addSessionProperty(
      kSelectiveNimbleReaderEnabled,
      "Temporary flag to control whether selective Nimble reader should be "
      "used in this query or not.  Will be removed after the selective Nimble "
      "reader is fully rolled out.",
      BOOLEAN(),
      false,
      QueryConfig::kSelectiveNimbleReaderEnabled,
      util::boolToLowerCaseString(c.selectiveNimbleReaderEnabled()));

  addSessionProperty(
      kQueryTraceEnabled,
      "Enables query tracing.",
      BOOLEAN(),
      false,
      QueryConfig::kQueryTraceEnabled,
      util::boolToLowerCaseString(c.queryTraceEnabled()));

  addSessionProperty(
      kQueryTraceDir,
      "Base dir of a query to store tracing data.",
      VARCHAR(),
      false,
      QueryConfig::kQueryTraceDir,
      c.queryTraceDir());

  addSessionProperty(
      kQueryTraceNodeId,
      "The plan node id whose input data will be traced.",
      VARCHAR(),
      false,
      QueryConfig::kQueryTraceNodeId,
      c.queryTraceNodeId());

  addSessionProperty(
      kQueryTraceMaxBytes,
      "The max trace bytes limit. Tracing is disabled if zero.",
      BIGINT(),
      false,
      QueryConfig::kQueryTraceMaxBytes,
      std::to_string(c.queryTraceMaxBytes()));

  addSessionProperty(
      kOpTraceDirectoryCreateConfig,
      "Config used to create operator trace directory. This config is provided to"
      " underlying file system and the config is free form. The form should be defined "
      "by the underlying file system.",
      VARCHAR(),
      false,
      QueryConfig::kOpTraceDirectoryCreateConfig,
      c.opTraceDirectoryCreateConfig());

  addSessionProperty(
      kMaxOutputBufferSize,
      "The maximum size in bytes for the task's buffered output. The buffer is"
      " shared among all drivers.",
      BIGINT(),
      false,
      QueryConfig::kMaxOutputBufferSize,
      std::to_string(c.maxOutputBufferSize()));

  addSessionProperty(
      kMaxPartitionedOutputBufferSize,
      "The maximum bytes to buffer per PartitionedOutput operator to avoid"
      "creating tiny SerializedPages. For "
      "PartitionedOutputNode::Kind::kPartitioned, PartitionedOutput operator"
      "would buffer up to that number of bytes / number of destinations for "
      "each destination before producing a SerializedPageBase.",
      BIGINT(),
      false,
      QueryConfig::kMaxPartitionedOutputBufferSize,
      std::to_string(c.maxPartitionedOutputBufferSize()));

  addSessionProperty(
      kPartitionedOutputEagerFlush,
      "If true, the PartitionedOutput operator will flush rows eagerly, without"
      " waiting until buffers reach a certain size. Default is false.",
      BOOLEAN(),
      false,
      QueryConfig::kPartitionedOutputEagerFlush,
      "false");

  addSessionProperty(
      kMinShuffleCompressionPageSizeBytes,
      "Native Execution only. Minimum serialized page size in bytes to attempt "
      "shuffle compression.",
      INTEGER(),
      false,
      QueryConfig::kMinShuffleCompressionPageSizeBytes,
      std::to_string(c.minShuffleCompressionPageSizeBytes()));

  // If `legacy_timestamp` is true, the coordinator expects timestamp
  // conversions without a timezone to be converted to the user's
  // session_timezone.
  addSessionProperty(
      kLegacyTimestamp,
      "Native Execution only. Use legacy TIME & TIMESTAMP semantics. Warning: "
      "this will be removed",
      BOOLEAN(),
      false,
      QueryConfig::kAdjustTimestampToTimezone,
      // Overrides velox default value. legacy_timestamp default value is true
      // in the coordinator.
      "false");

  // `legacy_timestamp_with_timezone` is the inverse of the Velox config; the
  // value is inverted when converting session properties to Velox configs.
  addSessionProperty(
      kLegacyTimestampWithTimezone,
      "Native Execution only. Render TIMESTAMP WITH TIME ZONE values in each "
      "value's embedded time zone instead of the session time zone.",
      BOOLEAN(),
      false,
      QueryConfig::kIgnoreTimeZoneLabel,
      util::boolToLowerCaseString(!c.ignoreTimeZoneLabel()));

  // TODO: remove this once cpu driver slicing config is turned on by default in
  // Velox.
  addSessionProperty(
      kDriverCpuTimeSliceLimitMs,
      "Native Execution only. The cpu time slice limit in ms that a driver thread. "
      "If not zero, can continuously run without yielding. If it is zero, then "
      "there is no limit.",
      INTEGER(),
      false,
      QueryConfig::kDriverCpuTimeSliceLimitMs,
      // Overrides velox default value. Set it to 1 second to be aligned with
      // Presto Java.
      std::to_string(1000));

  addSessionProperty(
      kMaxLocalExchangePartitionCount,
      "Maximum number of partitions created by a local exchange."
      "Affects concurrency for pipelines containing LocalPartitionNode",
      BIGINT(),
      false,
      QueryConfig::kMaxLocalExchangePartitionCount,
      std::to_string(c.maxLocalExchangePartitionCount()));

  addSessionProperty(
      kSpillPrefixSortEnabled,
      "Enable the prefix sort or fallback to std::sort in spill. The prefix sort is "
      "faster than std::sort but requires the memory to build normalized prefix "
      "keys, which might have potential risk of running out of server memory.",
      BOOLEAN(),
      false,
      QueryConfig::kSpillPrefixSortEnabled,
      std::to_string(c.spillPrefixSortEnabled()));

  addSessionProperty(
      kPrefixSortNormalizedKeyMaxBytes,
      "Maximum number of bytes to use for the normalized key in prefix-sort. "
      "Use 0 to disable prefix-sort.",
      INTEGER(),
      false,
      QueryConfig::kPrefixSortNormalizedKeyMaxBytes,
      std::to_string(c.prefixSortNormalizedKeyMaxBytes()));

  addSessionProperty(
      kPrefixSortMinRows,
      "Minimum number of rows to use prefix-sort. The default value (130) has been "
      "derived using micro-benchmarking.",
      INTEGER(),
      false,
      QueryConfig::kPrefixSortMinRows,
      std::to_string(c.prefixSortMinRows()));

  addSessionProperty(
      kPrefixSortMaxStringPrefixLength,
      "Maximum number of bytes to be stored in prefix-sort buffer for a string key.",
      INTEGER(),
      false,
      QueryConfig::kPrefixSortMaxStringPrefixLength,
      fmt::to_string(c.prefixSortMaxStringPrefixLength()));

  addSessionProperty(
      kPrefixSortPackedPrefixEnabled,
      "Enable variable-length KeyEncoder prefix packing in prefix-sort.",
      BOOLEAN(),
      false,
      QueryConfig::kPrefixSortPackedPrefixEnabled,
      util::boolToLowerCaseString(c.prefixSortPackedPrefixEnabled()));

  addSessionProperty(
      kScaleWriterRebalanceMaxMemoryUsageRatio,
      "The max ratio of a query used memory to its max capacity, "
      "and the scale writer exchange stops scaling writer processing if the query's current "
      "memory usage exceeds this ratio. The value is in the range of (0, 1].",
      DOUBLE(),
      false,
      QueryConfig::kScaleWriterRebalanceMaxMemoryUsageRatio,
      std::to_string(c.scaleWriterRebalanceMaxMemoryUsageRatio()));

  addSessionProperty(
      kScaleWriterMaxPartitionsPerWriter,
      "The max number of logical table partitions that can be assigned to a "
      "single table writer thread. The logical table partition is used by local "
      "exchange writer for writer scaling, and multiple physical table "
      "partitions can be mapped to the same logical table partition based on the "
      "hash value of calculated partitioned ids.",
      INTEGER(),
      false,
      QueryConfig::kScaleWriterMaxPartitionsPerWriter,
      std::to_string(c.scaleWriterMaxPartitionsPerWriter()));

  addSessionProperty(
      kScaleWriterMinPartitionProcessedBytesRebalanceThreshold,
      "Minimum amount of data processed by a logical table partition "
      "to trigger writer scaling if it is detected as overloaded by scale writer exchange.",
      BIGINT(),
      false,
      QueryConfig::kScaleWriterMinPartitionProcessedBytesRebalanceThreshold,
      std::to_string(
          c.scaleWriterMinPartitionProcessedBytesRebalanceThreshold()));

  addSessionProperty(
      kScaleWriterMinProcessedBytesRebalanceThreshold,
      "Minimum amount of data processed by all the logical table partitions "
      "to trigger skewed partition rebalancing by scale writer exchange.",
      BIGINT(),
      false,
      QueryConfig::kScaleWriterMinProcessedBytesRebalanceThreshold,
      std::to_string(c.scaleWriterMinProcessedBytesRebalanceThreshold()));

  addSessionProperty(
      kTableScanScaledProcessingEnabled,
      "If set to true, enables scaled processing for table scans.",
      BOOLEAN(),
      false,
      QueryConfig::kTableScanScaledProcessingEnabled,
      std::to_string(c.tableScanScaledProcessingEnabled()));

  addSessionProperty(
      kTableScanScaleUpMemoryUsageRatio,
      "Controls the ratio of available memory that can be used for scaling up table scans. "
      "The value is in the range of [0, 1].",
      DOUBLE(),
      false,
      QueryConfig::kTableScanScaleUpMemoryUsageRatio,
      std::to_string(c.tableScanScaleUpMemoryUsageRatio()));

  addSessionProperty(
      kStreamingAggregationMinOutputBatchRows,
      "In streaming aggregation, wait until we have enough number of output rows"
      "to produce a batch of size specified by this. If set to 0, then"
      "Operator::outputBatchRows will be used as the min output batch rows.",
      INTEGER(),
      false,
      QueryConfig::kStreamingAggregationMinOutputBatchRows,
      std::to_string(c.streamingAggregationMinOutputBatchRows()));

  addSessionProperty(
      kRequestDataSizesMaxWaitSec,
      "Maximum wait time for exchange long poll requests in seconds.",
      INTEGER(),
      false,
      QueryConfig::kRequestDataSizesMaxWaitSec,
      std::to_string(c.requestDataSizesMaxWaitSec()));

  addSessionProperty(
      kNativeQueryMemoryReclaimerPriority,
      "Memory pool reclaimer priority.",
      INTEGER(),
      false,
      QueryConfig::kQueryMemoryReclaimerPriority,
      std::to_string(c.queryMemoryReclaimerPriority()));

  addSessionProperty(
      kMaxNumSplitsListenedTo,
      "Maximum number of splits to listen to by SplitListener on native workers.",
      INTEGER(),
      true,
      QueryConfig::kMaxNumSplitsListenedTo,
      std::to_string(c.maxNumSplitsListenedTo()));

  addSessionProperty(
      kMaxSplitPreloadPerDriver,
      "Maximum number of splits to preload per driver. Set to 0 to disable preloading.",
      INTEGER(),
      false,
      QueryConfig::kMaxSplitPreloadPerDriver,
      std::to_string(c.maxSplitPreloadPerDriver()));

  addSessionProperty(
      kIndexLookupJoinMaxPrefetchBatches,
      "Specifies the max number of input batches to prefetch to do index"
      "lookup ahead. If it is zero, then process one input batch at a time.",
      INTEGER(),
      false,
      QueryConfig::kIndexLookupJoinMaxPrefetchBatches,
      std::to_string(c.indexLookupJoinMaxPrefetchBatches()));

  addSessionProperty(
      kIndexLookupJoinSplitOutput,
      "If this is true, then the index join operator might split output for"
      "each input batch based on the output batch size control. Otherwise, it tries to"
      "produce a single output for each input batch.",
      BOOLEAN(),
      false,
      QueryConfig::kIndexLookupJoinSplitOutput,
      std::to_string(c.indexLookupJoinSplitOutput()));

  addSessionProperty(
      kUnnestSplitOutput,
      "If true, the unnest operator might split output for each input batch "
      "based on the output batch size control.",
      BOOLEAN(),
      false,
      QueryConfig::kUnnestSplitOutput,
      std::to_string(c.unnestSplitOutput()));

  addSessionProperty(
      kPreferredOutputBatchBytes,
      "Preferred memory budget for operator output batches. Used in tandem with average row size estimates when available.",
      BIGINT(),
      true,
      QueryConfig::kPreferredOutputBatchBytes,
      std::to_string(c.preferredOutputBatchBytes()));

  addSessionProperty(
      kPreferredOutputBatchRows,
      "Preferred row count per operator output batch. Used when average row size estimates are unknown.",
      INTEGER(),
      true,
      QueryConfig::kPreferredOutputBatchRows,
      std::to_string(c.preferredOutputBatchRows()));

  addSessionProperty(
      kMaxOutputBatchRows,
      "Upperbound for row count per output batch, used together with preferred_output_batch_bytes and average row size estimates.",
      INTEGER(),
      true,
      QueryConfig::kMaxOutputBatchRows,
      std::to_string(c.maxOutputBatchRows()));

  addSessionProperty(
      kMergeJoinOutputBatchStartSize,
      "Initial output batch size in rows for MergeJoin operator. When non-zero, "
      "the batch size starts at this value and is dynamically adjusted based on "
      "the average row size of previous output batches. When zero (default), "
      "dynamic adjustment is disabled and the batch size is fixed at "
      "preferredOutputBatchRows.",
      INTEGER(),
      false,
      QueryConfig::kMergeJoinOutputBatchStartSize,
      std::to_string(c.mergeJoinOutputBatchStartSize()));

  addSessionProperty(
      kRowSizeTrackingMode,
      "Enable (reader) row size tracker as a fallback to file level row size estimates.",
      INTEGER(),
      true,
      QueryConfig::kRowSizeTrackingMode,
      std::to_string(static_cast<int32_t>(c.rowSizeTrackingMode())));

  addSessionProperty(
      kUseVeloxGeospatialJoin,
      "If this is true, then the protocol::SpatialJoinNode is converted to a"
      "velox::core::SpatialJoinNode. Otherwise, it is converted to a"
      "velox::core::NestedLoopJoinNode.",
      BOOLEAN(),
      false,
      std::nullopt,
      "true");

  addSessionProperty(
      kAggregationCompactionBytesThreshold,
      "Memory threshold in bytes for triggering string compaction during global "
      "aggregation. When total string storage exceeds this limit with high unused "
      "memory ratio, compaction is triggered to reclaim dead strings. Disabled by "
      "default (0). NOTE: Currently only applies to approx_most_frequent aggregate "
      "with StringView type during global aggregation. May extend to other aggregates.",
      BIGINT(),
      false,
      QueryConfig::kAggregationCompactionBytesThreshold,
      std::to_string(c.aggregationCompactionBytesThreshold()));

  addSessionProperty(
      kAggregationCompactionUnusedMemoryRatio,
      "Ratio of unused (evicted) bytes to total bytes that triggers compaction. "
      "The value is in the range of [0, 1). Default is 0.25. NOTE: Currently only applies "
      "to approx_most_frequent aggregate with StringView type during global "
      "aggregation. May extend to other aggregates.",
      DOUBLE(),
      false,
      QueryConfig::kAggregationCompactionUnusedMemoryRatio,
      std::to_string(c.aggregationCompactionUnusedMemoryRatio()));

  addSessionProperty(
      kAggregationMemoryCompactionReclaimEnabled,
      "If true, enables lightweight memory compaction before spilling during "
      "memory reclaim in aggregation. When enabled, the aggregation operator "
      "will try to compact aggregate function state (for example, free dead strings) "
      "before resorting to spilling. Disabled by default.",
      BOOLEAN(),
      false,
      QueryConfig::kAggregationMemoryCompactionReclaimEnabled,
      util::boolToLowerCaseString(
          c.aggregationMemoryCompactionReclaimEnabled()));

  addSessionProperty(
      kBroadcastFileDescriptorEnabled,
      "Native Execution only. If true, the storage broadcast writer serializes "
      "a file descriptor alongside each broadcast file so readers can open it "
      "without a per-reader metadata lookup. Set false to fall back to path "
      "opens.",
      BOOLEAN(),
      false,
      std::nullopt,
      "true");
}

bool SessionProperties::useVeloxGeospatialJoin() const {
  auto it = sessionProperties_.find(kUseVeloxGeospatialJoin);
  if (it != sessionProperties_.end()) {
    return it->second->getValue() == "true";
  }
  VELOX_UNREACHABLE();
}

} // namespace facebook::presto
