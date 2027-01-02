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

#include "presto_cpp/main/properties/session/SessionPropertiesProvider.h"

namespace facebook::velox::core {
class QueryCtx;
} // namespace facebook::velox::core

namespace facebook::presto {

/// Defines all system session properties supported by native worker to ensure
/// that they are the source of truth and to differentiate them from Java based
/// session properties. Also maps the native session properties to velox.
class SessionProperties : public SessionPropertiesProvider {
 public:
  /// Whether this query may run on the GPU. Unset means the worker decides,
  /// which is what isCudfAvailable() answers; false keeps the whole query on
  /// CPU operators and the in-memory exchange; true on a worker that has no
  /// cuDF registered fails the query rather than silently running it on the
  /// CPU.
  static constexpr const char* kCudfEnabled = "native_cudf_enabled";

  /// Velox query-config key kCudfEnabled maps to. This is cuDF's own
  /// 'cudf.enabled': that key is both the worker-level switch, read once at
  /// registerCudf() to decide whether cuDF is registered at all, and a
  /// per-query override that the cuDF driver adapter and the cuDF connectors
  /// honor. Spelled out rather than taken from CudfConfig::kCudfEnabled
  /// because that header needs the cuDF toolkit, which a CPU-only build of
  /// this file does not have.
  static constexpr const char* kCudfEnabledConfig = "cudf.enabled";

  /// True when this worker can run a query on the GPU, that is when
  /// registerCudf() has registered the cuDF operators, functions and memory
  /// resources. That happens at startup on a worker with 'cudf.enabled' set in
  /// its system config in a build with cuDF, and nothing registers them later,
  /// so this one question covers both configuration and build.
  static bool isCudfAvailable();

  /// Whether this query's worker-to-worker exchanges may use the cuDF UCX
  /// transport. Unset means the worker decides, which is what
  /// isCudfExchangeAvailable() answers; false always uses the in-memory
  /// transport; true on a worker that has no UCX transport registered fails the
  /// query rather than silently using the in-memory transport.
  static constexpr const char* kCudfExchangeEnabled =
      "native_cudf_exchange_enabled";

  /// Velox query-config key kCudfExchangeEnabled maps to. Deliberately NOT
  /// cuDF's own "cudf.exchange": that one is a worker-level switch read once at
  /// registerCudf() to decide whether the UCX transports are registered at all,
  /// whereas this is a per-query choice evaluated for each exchange edge.
  static constexpr const char* kCudfExchangeEnabledConfig =
      "cudf.exchange_enabled";

  /// True when this worker can build both ends of a UCX exchange edge, that is
  /// when the cuDF UCX transport is registered in the exchange (receive) and
  /// the output (send) transport registry. registerCudf() registers it at
  /// startup when 'cudf.exchange' is enabled and the worker was built with the
  /// UCX exchange, so this one question covers both configuration and build.
  ///
  /// Pass the query's QueryCtx to honor its per-query transport registries, the
  /// way exec::Task resolves a transport; null consults only the global
  /// registries.
  static bool isCudfExchangeAvailable(
      const velox::core::QueryCtx* queryCtx = nullptr);

  /// Maximum time without task progress in Presto-on-Spark, in milliseconds.
  /// Zero disables the timeout. Defaults to the worker's
  /// driver.cancel-tasks-with-stuck-operators-threshold-ms config.
  static constexpr const char* kTaskNoProgressTimeoutMs =
      "native_task_no_progress_timeout_ms";

  /// Enable simplified path in expression evaluation.
  static constexpr const char* kExprEvalSimplified =
      "native_simplified_expression_evaluation_enabled";

  /// Reduce() function will throw an error if it encounters an array of size
  /// greater than this value.
  static constexpr const char* kExprMaxArraySizeInReduce =
      "native_expression_max_array_size_in_reduce";

  /// Controls maximum number of compiled regular expression patterns per
  /// regular expression function instance per thread of execution.
  static constexpr const char* kExprMaxCompiledRegexes =
      "native_expression_max_compiled_regexes";

  /// The maximum memory used by partial aggregation when data reduction is not
  /// optimal.
  static constexpr const char* kMaxPartialAggregationMemory =
      "native_max_partial_aggregation_memory";

  /// The max partial aggregation memory when data reduction is optimal.
  /// When good data reduction is achieved through partial aggregation, more
  /// memory would be given even when we reach limit of
  /// kMaxPartialAggregationMemory.
  static constexpr const char* kMaxExtendedPartialAggregationMemory =
      "native_max_extended_partial_aggregation_memory";

  /// Number of input rows to receive before starting to check whether to
  /// abandon partial aggregation.
  static constexpr const char* kAbandonPartialAggregationMinRows =
      "native_abandon_partial_aggregation_min_rows";

  /// Abandons partial aggregation if number of groups equals or exceeds this
  /// percentage of the number of input rows.
  static constexpr const char* kAbandonPartialAggregationMinPct =
      "native_abandon_partial_aggregation_min_pct";

  /// Enable join spilling on native engine.
  static constexpr const char* kJoinSpillEnabled = "native_join_spill_enabled";

  /// The maximum allowed spilling level for hash join build.
  static constexpr const char* kMaxSpillLevel = "native_max_spill_level";

  /// The maximum allowed spill file size.
  static constexpr const char* kMaxSpillFileSize = "native_max_spill_file_size";

  static constexpr const char* kMaxSpillBytes = "native_max_spill_bytes";

  /// Maximum scratch memory in bytes per spill run for prefix-sort. 0 disables
  /// the byte limit.
  static constexpr const char* kSpillPrefixSortMaxBytes =
      "native_spill_prefixsort_max_bytes";

  /// Maximum size in bytes of the Bloom filter that a hash join builds from its
  /// build-side keys and pushes down to the probe-side table scan. 0 disables
  /// the push-down.
  static constexpr const char* kHashProbeBloomFilterPushdownMaxSize =
      "native_hash_probe_bloom_filter_pushdown_max_size";

  /// Enable the adaptive per-tier RPC rate limiter on the native worker.
  static constexpr const char* kRpcRateLimiterAdaptiveEnabled =
      "native_rpc_ratelimiter_adaptive_enabled";

  /// Integral adaptive-floor override. Zero delegates to backend policy.
  static constexpr const char* kRpcRateLimiterMinLimit =
      "native_rpc_ratelimiter_min_limit";

  /// Multiplicative-decrease factor for the adaptive RPC rate limiter's
  /// per-tier max-pending cap on each overload-classified drain.
  static constexpr const char* kRpcRateLimiterDecreaseFactor =
      "native_rpc_ratelimiter_decrease_factor";

  /// Legacy ceiling for the per-tier RPC rate limiter.
  static constexpr const char* kRpcRateLimiterMaxLimit =
      "native_rpc_ratelimiter_max_limit";

  /// Whether native_rpc_ratelimiter_max_limit can only lower a function's
  /// ceiling instead of replacing it.
  static constexpr const char* kRpcRateLimiterTightenLimit =
      "native_rpc_ratelimiter_tighten_limit";

  /// Versioned hard ceiling. Minus one preserves legacy semantics.
  static constexpr const char* kRpcRateLimiterHardLimit =
      "native_rpc_ratelimiter_hard_limit";

  /// Ceiling for the per-driver RPC congestion window (0 = per-mode default).
  static constexpr const char* kRpcCongestionMaxWindow =
      "native_rpc_congestion_max_window";

  /// Initial per-driver BATCH RPC congestion window (0 = default of 2).
  static constexpr const char* kRpcCongestionBatchStartWindow =
      "native_rpc_congestion_batch_start_window";

  /// Cap for BATCH window growth on clean no-latency completions (0 = off).
  static constexpr const char* kRpcCongestionAsyncGrowthMaxWindow =
      "native_rpc_congestion_async_growth_max_window";

  /// Enable row number spilling on native engine.
  static constexpr const char* kRowNumberSpillEnabled =
      "native_row_number_spill_enabled";

  /// Enable mark distinct spilling on native engine.
  static constexpr const char* kMarkDistinctSpillEnabled =
      "native_mark_distinct_spill_enabled";

  /// The compression algorithm type to compress the spilled data.
  static constexpr const char* kSpillCompressionCodec =
      "native_spill_compression_codec";

  /// The maximum size in bytes to buffer the serialized spill data before
  /// writing to disk for IO efficiency.
  static constexpr const char* kSpillWriteBufferSize =
      "native_spill_write_buffer_size";

  /// Config used to create spill files. This config is provided to underlying
  /// file system and the config is free form.
  static constexpr const char* kSpillFileCreateConfig =
      "native_spill_file_create_config";

  /// Config used to create aggregation spill files. This config is provided to
  /// underlying file system and the config is free form.
  static constexpr const char* kAggregationSpillFileCreateConfig =
      "native_aggregation_spill_file_create_config";

  /// Config used to create hash join spill files. This config is provided to
  /// underlying file system and the config is free form.
  static constexpr const char* kHashJoinSpillFileCreateConfig =
      "native_hash_join_spill_file_create_config";

  /// Enable window spilling on native engine.
  static constexpr const char* kWindowSpillEnabled =
      "native_window_spill_enabled";

  /// Enable writer spilling on native engine.
  static constexpr const char* kWriterSpillEnabled =
      "native_writer_spill_enabled";

  /// Minimum memory footprint size required to reclaim memory from a file
  /// writer by flushing its buffered data to disk.
  static constexpr const char* kWriterFlushThresholdBytes =
      "native_writer_flush_threshold_bytes";

  /// The number of bits (N) used to calculate the spilling partition number for
  /// hash join and RowNumber: 2 ^ N
  static constexpr const char* kSpillerNumPartitionBits =
      "native_spiller_num_partition_bits";

  /// Enable topN row number spilling on native engine.
  static constexpr const char* kTopNRowNumberSpillEnabled =
      "native_topn_row_number_spill_enabled";

  /// Number of rows accumulated by the partial TopNRowNumber operator before
  /// checking whether to abandon it.
  static constexpr const char* kAbandonPartialTopNRowNumberMinRows =
      "native_abandon_partial_topn_row_number_min_rows";

  /// Percentage of accumulated input rows still retained by the partial
  /// TopNRowNumber operator at or above which the operator is abandoned and
  /// degrades to pass-through.
  static constexpr const char* kAbandonPartialTopNRowNumberMinPct =
      "native_abandon_partial_topn_row_number_min_pct";

  /// If set to true, then during execution of tasks, the output vectors of
  /// every operator are validated for consistency. This is an expensive check
  /// so should only be used for debugging.
  static constexpr const char* kValidateOutputFromOperators =
      "native_debug_validate_output_from_operators";

  /// Disable optimization in expression evaluation to peel common dictionary
  /// layer from inputs.
  static constexpr const char* kDebugDisableExpressionWithPeeling =
      "native_debug_disable_expression_with_peeling";

  /// Disable optimization in expression evaluation to reuse cached results for
  /// common sub-expressions.
  static constexpr const char* kDebugDisableCommonSubExpressions =
      "native_debug_disable_common_sub_expressions";

  /// Disable optimization in expression evaluation to reuse cached results
  /// between subsequent input batches that are dictionary encoded and have the
  /// same alphabet(underlying flat vector).
  static constexpr const char* kDebugDisableExpressionWithMemoization =
      "native_debug_disable_expression_with_memoization";

  /// Disable optimization in expression evaluation to delay loading of lazy
  /// inputs unless required.
  static constexpr const char* kDebugDisableExpressionWithLazyInputs =
      "native_debug_disable_expression_with_lazy_inputs";

  /// Regex for filtering on memory pool name if not empty. This allows us to
  /// only track the callsites of memory allocations for memory pools whose name
  /// matches the specified regular expression. Empty string means no match for
  /// all.
  static constexpr const char* kDebugMemoryPoolNameRegex =
      "native_debug_memory_pool_name_regex";

  /// Warning threshold in bytes for memory pool allocations. Logs callsites
  /// when exceeded. Requires allocation tracking to be enabled with
  /// `native_debug_memory_pool_name_regex` property for the pool.
  static constexpr const char* kDebugMemoryPoolWarnThresholdBytes =
      "native_debug_memory_pool_warn_threshold_bytes";

  /// Temporary flag to control whether selective Nimble reader should be used
  /// in this query or not.  Will be removed after the selective Nimble reader
  /// is fully rolled out.
  static constexpr const char* kSelectiveNimbleReaderEnabled =
      "native_selective_nimble_reader_enabled";

  /// The max ratio of a query used memory to its max capacity, and the scale
  /// writer exchange stops scaling writer processing if the query's current
  /// memory usage exceeds this ratio. The value is in the range of (0, 1].
  static constexpr const char* kScaleWriterRebalanceMaxMemoryUsageRatio =
      "native_scaled_writer_rebalance_max_memory_usage_ratio";

  /// The max number of logical table partitions that can be assigned to a
  /// single table writer thread. The logical table partition is used by local
  /// exchange writer for writer scaling, and multiple physical table
  /// partitions can be mapped to the same logical table partition based on the
  /// hash value of calculated partitioned ids.
  static constexpr const char* kScaleWriterMaxPartitionsPerWriter =
      "native_scaled_writer_max_partitions_per_writer";

  /// Minimum amount of data processed by a logical table partition to trigger
  /// writer scaling if it is detected as overloaded by scale writer exchange.
  static constexpr const char*
      kScaleWriterMinPartitionProcessedBytesRebalanceThreshold =
          "native_scaled_writer_min_partition_processed_bytes_rebalance_threshold";

  /// Minimum amount of data processed by all the logical table partitions to
  /// trigger skewed partition rebalancing by scale writer exchange.
  static constexpr const char* kScaleWriterMinProcessedBytesRebalanceThreshold =
      "native_scaled_writer_min_processed_bytes_rebalance_threshold";

  /// Enable timezone-less timestamp conversions.
  static constexpr const char* kLegacyTimestamp = "legacy_timestamp";

  /// Render TIMESTAMP WITH TIME ZONE values in each value's embedded time zone
  /// instead of the session time zone.
  static constexpr const char* kLegacyTimestampWithTimezone =
      "legacy_timestamp_with_timezone";

  /// Specifies the cpu time slice limit in ms that a driver thread
  /// can continuously run without yielding.
  static constexpr const char* kDriverCpuTimeSliceLimitMs =
      "driver_cpu_time_slice_limit_ms";

  /// Enables query tracing.
  static constexpr const char* kQueryTraceEnabled =
      "native_query_trace_enabled";

  /// Base dir of a query to store tracing data.
  static constexpr const char* kQueryTraceDir = "native_query_trace_dir";

  /// The plan node id whose input data will be traced.
  static constexpr const char* kQueryTraceNodeId = "native_query_trace_node_id";

  /// The max trace bytes limit. Tracing is disabled if zero.
  static constexpr const char* kQueryTraceMaxBytes =
      "native_query_trace_max_bytes";

  /// Config used to create operator trace directory. This config is provided to
  /// underlying file system and the config is free form. The form should be
  /// defined by the underlying file system.
  static constexpr const char* kOpTraceDirectoryCreateConfig =
      "native_op_trace_directory_create_config";

  /// The fragment id of the traced task. Used to construct
  /// the regular expression for matching
  static constexpr const char* kQueryTraceFragmentId =
      "native_query_trace_fragment_id";

  /// The shard id of the traced task. Used to construct
  /// the regular expression for matching
  static constexpr const char* kQueryTraceShardId =
      "native_query_trace_shard_id";

  /// The maximum size in bytes for the task's buffered output. The buffer is
  /// shared among all drivers.
  static constexpr const char* kMaxOutputBufferSize =
      "native_max_output_buffer_size";

  /// The maximum bytes to buffer per PartitionedOutput operator to avoid
  /// creating tiny SerializedPages. For
  /// PartitionedOutputNode::Kind::kPartitioned, PartitionedOutput operator
  /// would buffer up to that number of bytes / number of destinations for each
  /// destination before producing a SerializedPageBase.
  static constexpr const char* kMaxPartitionedOutputBufferSize =
      "native_max_page_partitioning_buffer_size";

  /// If true, the PartitionedOutput operator will flush rows eagerly, without
  /// waiting until buffers reach certain size. Default is false.
  static constexpr const char* kPartitionedOutputEagerFlush =
      "native_partitioned_output_eager_flush";

  /// Maximum number of partitions created by a local exchange.
  /// Affects concurrency for pipelines containing LocalPartitionNode.
  static constexpr const char* kMaxLocalExchangePartitionCount =
      "native_max_local_exchange_partition_count";

  /// Enable the prefix sort or fallback to std::sort in spill. The prefix sort
  /// is faster than std::sort but requires the memory to build normalized
  /// prefix keys, which might have potential risk of running out of server
  /// memory.
  static constexpr const char* kSpillPrefixSortEnabled =
      "native_spill_prefixsort_enabled";

  /// Maximum number of bytes to use for the normalized key in prefix-sort. Use
  /// 0 to disable prefix-sort.
  static constexpr const char* kPrefixSortNormalizedKeyMaxBytes =
      "native_prefixsort_normalized_key_max_bytes";

  /// Minimum number of rows to use prefix-sort. The default value (130) has
  /// been derived using micro-benchmarking.
  static constexpr const char* kPrefixSortMinRows =
      "native_prefixsort_min_rows";

  /// Maximum number of bytes to store in prefix-sort buffer for a string key.
  static constexpr const char* kPrefixSortMaxStringPrefixLength =
      "native_prefixsort_max_string_prefix_length";

  /// Enable variable-length KeyEncoder prefix packing in prefix-sort.
  static constexpr const char* kPrefixSortPackedPrefixEnabled =
      "native_prefixsort_packed_prefix_enabled";

  /// The compression algorithm type to compress the shuffle.
  static constexpr const char* kShuffleCompressionCodec =
      "exchange_compression_codec";

  /// Minimum serialized page size in bytes to attempt shuffle compression.
  static constexpr const char* kMinShuffleCompressionPageSizeBytes =
      "native_min_shuffle_compression_page_size_bytes";

  /// If set to true, enables scaled processing for table scans.
  static constexpr const char* kTableScanScaledProcessingEnabled =
      "native_table_scan_scaled_processing_enabled";

  /// Controls the ratio of available memory that can be used for scaling up
  /// table scans. The value is in the range of [0, 1].
  static constexpr const char* kTableScanScaleUpMemoryUsageRatio =
      "native_table_scan_scale_up_memory_usage_ratio";

  /// In streaming aggregation, wait until we have enough number of output rows
  /// to produce a batch of size specified by this. If set to 0, then
  /// Operator::outputBatchRows will be used as the min output batch rows.
  static constexpr const char* kStreamingAggregationMinOutputBatchRows =
      "native_streaming_aggregation_min_output_batch_rows";

  /// Maximum wait time for exchange long poll requests in seconds.
  static constexpr const char* kRequestDataSizesMaxWaitSec =
      "native_request_data_sizes_max_wait_sec";

  /// Priority of memory pool reclaimer when deciding on memory pool to abort.
  /// Lower value has higher priority and less likely to be chosen as candidate
  /// for memory pool abort.
  static constexpr const char* kNativeQueryMemoryReclaimerPriority =
      "native_query_memory_reclaimer_priority";

  /// Maximum number of splits to listen to by SplitListener on native workers.
  static constexpr const char* kMaxNumSplitsListenedTo =
      "native_max_num_splits_listened_to";

  /// Maximum number of splits to preload per driver. Set to 0 to disable
  /// preloading.
  static constexpr const char* kMaxSplitPreloadPerDriver =
      "native_max_split_preload_per_driver";

  /// Specifies the max number of input batches to prefetch to do index lookup
  /// ahead. If it is zero, then process one input batch at a time.
  static constexpr const char* kIndexLookupJoinMaxPrefetchBatches =
      "native_index_lookup_join_max_prefetch_batches";

  /// If this is true, then the index join operator might split output for each
  /// input batch based on the output batch size control. Otherwise, it tries to
  /// produce a single output for each input batch.
  static constexpr const char* kIndexLookupJoinSplitOutput =
      "native_index_lookup_join_split_output";

  /// If this is true, then the unnest operator might split output for each
  /// input batch based on the output batch size control. Otherwise, it produces
  /// a single output for each input batch.
  static constexpr const char* kUnnestSplitOutput =
      "native_unnest_split_output";

  /// Preferred size of batches in bytes to be returned by operators from
  /// Operator::getOutput. It is used when an estimate of average row size is
  /// known. Otherwise kPreferredOutputBatchRows is used.
  static constexpr const char* kPreferredOutputBatchBytes =
      "preferred_output_batch_bytes";

  /// Preferred number of rows to be returned by operators from
  /// Operator::getOutput. It is used when an estimate of average row size is
  /// not known. When the estimate of average row size is known,
  /// kPreferredOutputBatchBytes is used.
  static constexpr const char* kPreferredOutputBatchRows =
      "preferred_output_batch_rows";

  /// Max number of rows that could be return by operators from
  /// Operator::getOutput. It is used when an estimate of average row size is
  /// known and kPreferredOutputBatchBytes is used to compute the number of
  /// output rows.
  static constexpr const char* kMaxOutputBatchRows = "max_output_batch_rows";

  /// Initial output batch size in rows for MergeJoin operator. When non-zero,
  /// the batch size starts at this value and is dynamically adjusted based on
  /// the average row size of previous output batches. When zero (default),
  /// dynamic adjustment is disabled and the batch size is fixed at
  /// preferredOutputBatchRows.
  static constexpr const char* kMergeJoinOutputBatchStartSize =
      "native_merge_join_output_batch_start_size";

  /// Enable (reader) row size tracker as a fallback to file level row size
  /// estimates.
  static constexpr const char* kRowSizeTrackingMode = "row_size_tracking_mode";

  /// If this is true, then the protocol::SpatialJoinNode is converted to a
  /// velox::core::SpatialJoinNode. Otherwise, it is converted to a
  /// velox::core::NestedLoopJoinNode.
  static constexpr const char* kUseVeloxGeospatialJoin =
      "native_use_velox_geospatial_join";

  /// Memory threshold in bytes for triggering string compaction during global
  /// aggregation. When total string storage exceeds this limit with high unused
  /// memory ratio, compaction is triggered to reclaim dead strings. Disabled by
  /// default (0).
  ///
  /// NOTE: Currently only applies to approx_most_frequent aggregate with
  /// StringView type during global aggregation. May extend to other aggregates.
  static constexpr const char* kAggregationCompactionBytesThreshold =
      "native_aggregation_compaction_bytes_threshold";

  /// Ratio of unused (evicted) bytes to total bytes that triggers compaction.
  /// The value is in the range of [0, 1). Default is 0.25.
  ///
  /// NOTE: Currently only applies to approx_most_frequent aggregate with
  /// StringView type during global aggregation. May extend to other aggregates.
  static constexpr const char* kAggregationCompactionUnusedMemoryRatio =
      "native_aggregation_compaction_unused_memory_ratio";

  /// If true, enables lightweight memory compaction before spilling during
  /// memory reclaim in aggregation. When enabled, the aggregation operator
  /// will try to compact aggregate function state (e.g., free dead strings)
  /// before resorting to spilling. Disabled by default.
  static constexpr const char* kAggregationMemoryCompactionReclaimEnabled =
      "native_aggregation_memory_compaction_reclaim_enabled";

  /// If true, the broadcast writer serializes a file descriptor per file so
  /// readers open without a metadata lookup. False falls back to path opens.
  static constexpr const char* kBroadcastFileDescriptorEnabled =
      "native_broadcast_file_descriptor_enabled";

  static SessionProperties* instance();

  SessionProperties();

  bool useVeloxGeospatialJoin() const;
};

} // namespace facebook::presto
