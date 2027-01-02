=============================
Presto C++ Session Properties
=============================

Session Properties
------------------

The following are the native session properties for C++ based Presto.

``driver_cpu_time_slice_limit_ms``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``1000``

Native Execution only. Defines the maximum CPU time in milliseconds that a driver thread
is permitted to run before it must yield to other threads,facilitating fair CPU usage across
multiple threads.

A positive value enforces this limit, ensuring threads do not monopolize CPU resources.

Negative values are considered invalid and are treated as a request to use the system default setting,
which is ``1000`` ms in this case.

Note: Setting the property to ``0`` allows a thread to run indefinitely
without yielding, which is not recommended in a shared environment as it can lead to
resource contention.

``legacy_timestamp``
^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Use legacy TIME and TIMESTAMP semantics.

``legacy_timestamp_with_timezone``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``true``, ``TIMESTAMP WITH TIME ZONE`` values render in each value's embedded
time zone. When ``false``, they render the UTC instant in the session time zone, so
values that compare equal render identically. For a ``TIMESTAMP WITH TIME ZONE``
input, ``AT TIME ZONE`` returns a zoned timestamp when this property is ``true``
and a ``TIMESTAMP`` containing the requested-zone wall clock when it is ``false``.

``native_aggregation_spill_memory_threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Native Execution only. Specifies the maximum memory in bytes
that a final aggregation operation can utilize before it starts spilling to disk.
If set to ``0``, there is no limit, allowing the aggregation to consume unlimited memory resources,
which may impact system performance.

``native_cudf_enabled``
^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** worker dependent

Native Execution only. Whether this query may run on the GPU.

Leaving this property unset lets each worker decide, which is what the default
shown by ``SHOW SESSION`` cannot express: a worker that registered cuDF at
startup, meaning ``cudf.enabled`` is set in its configuration properties and it
was built with cuDF, runs the query on the GPU, and every other worker runs it
on the CPU.

Setting it to ``false`` keeps the whole query on CPU operators and the
in-memory exchange, even on a GPU worker. Setting it to ``true`` on a worker
without cuDF fails the query rather than silently running it on the CPU, so it
is not the same as leaving the property unset.

``native_max_partial_aggregation_memory``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``16777216``

Native Execution only. Defines the maximum memory used by partial aggregation when data reduction is not optimal.
Default is 16MB.

``native_max_extended_partial_aggregation_memory``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``67108864``

Native Execution only. The maximum partial aggregation memory when data reduction is optimal.
When good data reduction is achieved through partial aggregation, more memory would be given even
when we reach the limit of ``native_max_partial_aggregation_memory``.
Default is 64MB.

``native_abandon_partial_aggregation_min_rows``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``100000``

Native Execution only. Number of input rows to receive before starting to check whether to abandon
partial aggregation.

``native_abandon_partial_aggregation_min_pct``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``80``

Native Execution only. Abandons partial aggregation if the number of groups equals or exceeds this
percentage of the number of input rows.


``native_debug_validate_output_from_operators``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If set to ``true``, then during the execution of tasks, the output vectors of every operator are validated for consistency.
It can help identify issues where a malformed vector causes failures or crashes, facilitating the debugging of operator output issues.

Note: This is an expensive check and should only be used for debugging purposes.

``native_debug_disable_expression_with_peeling``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If set to ``true``, disables the optimization in expression evaluation to peel common dictionary layer from inputs.

This should only be used for debugging purposes.

``native_debug_disable_common_sub_expressions``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If set to ``true``, disables the optimization in expression evaluation to reuse cached results for common sub-expressions.

This should only be used for debugging purposes.

``native_debug_disable_expression_with_memoization``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If set to ``true``, disables the optimization in expression evaluation to reuse cached results between subsequent
input batches that are dictionary encoded and have the same alphabet(underlying flat vector).

This should only be used for debugging purposes.

``native_debug_disable_expression_with_lazy_inputs``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If set to ``true``, disables the optimization in expression evaluation to delay loading of lazy inputs unless required.

This should only be used for debugging purposes.

``native_debug_memory_pool_name_regex``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

Native Execution only. Regular expression pattern to match memory pool names for allocation callsite tracking.
Matched pools will also perform leak checks at destruction. Empty string disables tracking.

This should only be used for debugging purposes.

``native_debug_memory_pool_warn_threshold_bytes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``0``

Native Execution only. Warning threshold for memory pool allocations. Logs callsites when exceeded.
Requires allocation tracking to be enabled with ``native_debug_memory_pool_name_regex``.
Accepts B/KB/MB/GB units. Set to 0B to disable.

This should only be used for debugging purposes.

``native_selective_nimble_reader_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Temporary flag to control whether selective Nimble reader should be used in this
query or not.

``native_join_spill_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Enable join spilling on native engine.

``native_join_spill_memory_threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Native Execution only. Specifies the maximum memory, in bytes, that a hash join operation can use before starting to spill to disk.
A value of ``0`` indicates no limit, permitting the join operation to use unlimited memory resources, which might affect overall system performance.

``native_join_spiller_partition_bits``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``2``

Native Execution only. Specifies the number of bits (N)
used to calculate the spilling partition number for hash join and RowNumber operations.
The partition number is determined as ``2`` raised to the power of N, defining how data is partitioned during the spill process.

``native_hash_probe_bloom_filter_pushdown_max_size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``0``

Native Execution only. Maximum size in bytes of the Bloom filter that a hash join
builds from its build-side keys and pushes down to the probe-side table scan, so the
scan can skip rows whose keys cannot match. ``0`` disables the push-down. Overrides
the worker configuration property ``join.hash-probe-bloom-filter-pushdown-max-size``
for the query.

``native_max_spill_bytes``
^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``107374182400``

Native Execution only. The maximum allowed spill bytes.
Default is 100GB.

``native_spill_prefixsort_max_bytes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``268435456``

Native Execution only. Maximum scratch memory in bytes per spill run for prefix-sort.
Use ``0`` for no byte limit. Must be non-negative.

``native_max_spill_file_size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Specifies the maximum allowed spill file size in bytes. If set to ``0``, there is no limit on the spill file size,
allowing spill files to grow as large as necessary based on available disk space.
Use ``native_max_spill_file_size`` to manage disk space usage during operations that require spilling to disk.

``native_max_spill_level``
^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``4``

Native Execution only. The maximum allowed spilling level for hash join build.
``0`` is the initial spilling level, ``-1`` means unlimited.

``native_order_by_spill_memory_threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Native Execution only. Specifies the maximum memory, in bytes, that the `ORDER BY` operation can utilize before starting to spill data to disk.
If set to ``0``, there is no limit on memory usage, potentially leading to large memory allocations for sorting operations.
Use this threshold to manage memory usage more efficiently during `ORDER BY` operations.

``native_row_number_spill_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Enable row number spilling on native engine.

``native_mark_distinct_spill_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Native Execution only. Enable mark distinct spilling on native engine.

``native_simplified_expression_evaluation_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Native Execution only. Enable simplified path in expression evaluation.

``native_expression_max_array_size_in_reduce``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``100000``

Native Execution only. The :func:`reduce <reduce(array[T], initialState S, inputFunction(S,T,S), outputFunction(S,R)) -> R>`
function will throw an error if it encounters an array of size greater than this value.

``native_expression_max_compiled_regexes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``100``

Native Execution only. Controls maximum number of compiled regular expression patterns per
regular expression function instance per thread of execution.

``native_spill_compression_codec``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``none``

Native Execution only. Specifies the compression CODEC used to compress spilled data.
Supported compression CODECs are: ZLIB, SNAPPY, LZO, ZSTD, LZ4, and GZIP.
Setting this property to ``none`` disables compression.

``native_spill_file_create_config``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

Native Execution only. Specifies the configuration parameters used to create spill files.
These parameters are provided to the underlying file system, allowing for customizable spill file creation based on the requirements of the environment.
The format and options of these parameters are determined by the capabilities of the underlying file system
and may include settings such as file location, size limits, and file system-specific optimizations.

``native_aggregation_spill_file_create_config``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

Native Execution only. Specifies the configuration parameters used to create spill files for the
aggregation operators, overriding ``native_spill_file_create_config`` for those operators.
These parameters are provided to the underlying file system and are free form, with the format and
options determined by the capabilities of the underlying file system.
If left empty, aggregation spill files are created with ``native_spill_file_create_config``.

``native_hash_join_spill_file_create_config``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

Native Execution only. Specifies the configuration parameters used to create spill files for the
hash join build and probe operators, overriding ``native_spill_file_create_config`` for those operators.
These parameters are provided to the underlying file system and are free form, with the format and
options determined by the capabilities of the underlying file system.
If left empty, hash join spill files are created with ``native_spill_file_create_config``.

``native_spill_write_buffer_size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``1048576``

Native Execution only. The maximum size in bytes to buffer the serialized spill data before writing to disk for IO efficiency.
If set to ``0``, buffering is disabled.

``native_topn_row_number_spill_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Enable topN row number spilling on native engine.

``native_abandon_partial_topn_row_number_min_rows``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``100000``

Native Execution only. Number of rows accumulated by the partial ``TopNRowNumber`` operator
before checking whether to abandon it. Must be greater than ``0``.

``native_abandon_partial_topn_row_number_min_pct``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``80``

Native Execution only. Percentage of accumulated input rows still retained by the partial
``TopNRowNumber`` operator at or above which the operator is abandoned and degrades to
pass-through. Only checked once ``native_abandon_partial_topn_row_number_min_rows`` rows
have been accumulated. Must be between ``0`` and ``100``.

``native_window_spill_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Enable window spilling on native engine.

``native_writer_spill_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Enable writer spilling on native engine.

``native_writer_flush_threshold_bytes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``100663296``

Minimum memory footprint size required to reclaim memory from a file writer by flushing its buffered data to disk.
Default is 96MB.

``native_cudf_exchange_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Native Execution only. Controls whether worker-to-worker exchanges use the cuDF UCX transport.
When unset, each worker decides: it uses UCX if the transport is available, otherwise the
in-memory HTTP exchange. Leaving the property unset is therefore not the same as setting it to
``false``. Setting this property to ``false`` uses the in-memory HTTP exchange. Explicitly setting it to
``true`` requires UCX and fails the query if the transport is unavailable on a worker.

UCX requires workers built with UCX exchange support and configured with ``cudf.enabled=true``
and ``cudf.exchange=true``. All workers must have the same UCX exchange capabilities.
Coordinator-facing exchanges continue to use HTTP.

``native_task_no_progress_timeout_ms``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** the worker's
  :ref:`presto_cpp/properties:\`\`driver.cancel-tasks-with-stuck-operators-threshold-ms\`\``
  value, ``2400000`` (40 minutes) unless configured

Presto-on-Spark only. Maximum time, in milliseconds, that a native task can run without making
progress before it is cancelled. Set this property to ``0`` to disable the timeout for the query.
Negative values are rejected.

``native_max_output_buffer_size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``33554432``

The maximum size in bytes for the task's buffered output. The buffer is shared among all drivers. Default is 32MB.

``native_max_page_partitioning_buffer_size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``33554432``

The maximum bytes to buffer per PartitionedOutput operator to avoid creating tiny SerializedPages.
For PartitionedOutputNode::Kind::kPartitioned, PartitionedOutput operator would buffer up to that number of
bytes / number of destinations for each destination before producing a SerializedPage. Default is 32MB.

``native_partitioned_output_eager_flush``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Native Execution only. If true, the PartitionedOutput operator will flush rows eagerly, without waiting
until buffers reach a certain size. Default is false.

``native_max_local_exchange_partition_count``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``4294967296``

Maximum number of partitions created by a local exchange.
Affects concurrency for pipelines containing LocalPartitionNode.


``native_spill_prefixsort_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable the prefix sort or fallback to std::sort in spill. The prefix sort is
faster than std::sort but requires the memory to build normalized prefix
keys, which might have potential risk of running out of server memory.

``native_prefixsort_normalized_key_max_bytes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``128``

Maximum number of bytes to use for the normalized key in prefix-sort.
Use ``0`` to disable prefix-sort.

``native_prefixsort_min_rows``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``130``

Minimum number of rows to use prefix-sort.
The default value has been derived using micro-benchmarking.

``native_prefixsort_max_string_prefix_length``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``16``

Maximum number of bytes to be stored in prefix-sort buffer for a string key.

``native_prefixsort_packed_prefix_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Enable variable-length KeyEncoder prefix packing in prefix-sort so trailing sort keys pack behind short strings.

``native_op_trace_directory_create_config``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

Native Execution only. Config used to create operator trace directory. This config is provided
to underlying file system and the config is free form. The form should be defined by the
underlying file system.

``native_query_trace_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable query tracing. After enabled, trace data will be generated with query execution, and
can be used by TraceReplayer. It needs to be used together with native_query_trace_node_id,
native_query_trace_max_bytes, native_query_trace_fragment_id, and native_query_trace_shard_id
to match the task to be traced.


``native_query_trace_dir``
^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

The location to store the trace files.

``native_query_trace_node_id``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``""``

The plan node id whose input data will be traced.

``native_query_trace_max_bytes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

The max trace bytes limit. Tracing is disabled if zero.

``native_query_trace_fragment_id``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``.*``

The fragment id to be traced. If not specified, all fragments will be matched.

``native_query_trace_shard_id``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Default value:** ``.*``

The shard id to be traced. If not specified, all shards will be matched.

``native_scaled_writer_rebalance_max_memory_usage_ratio``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Minimum value:** ``0``
* **Maximum value:** ``1``
* **Default value:** ``0.7``

The max ratio of a query used memory to its max capacity, and the scale
writer exchange stops scaling writer processing if the query's current
memory usage exceeds this ratio. The value is in the range of (0, 1].

``native_scaled_writer_max_partitions_per_writer``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``128``

The max number of logical table partitions that can be assigned to a
single table writer thread. The logical table partition is used by local
exchange writer for writer scaling, and multiple physical table
partitions can be mapped to the same logical table partition based on the
hash value of calculated partitioned ids.

``native_scaled_writer_min_partition_processed_bytes_rebalance_threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``134217728``

Minimum amount of data processed by a logical table partition to trigger
writer scaling if it is detected as overloaded by scale writer exchange.

``native_scaled_writer_min_processed_bytes_rebalance_threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``268435456``

Minimum amount of data processed by all the logical table partitions to
trigger skewed partition rebalancing by scale writer exchange.

``native_table_scan_scaled_processing_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If set to ``true``, enables scaling the table scan concurrency on each worker.

``native_table_scan_scale_up_memory_usage_ratio``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Minimum value:** ``0``
* **Maximum value:** ``1``
* **Default value:** ``0.7``

Controls the ratio of available memory that can be used for scaling up table scans.
A higher value allows more memory to be allocated for scaling up table scans,
while a lower value limits the amount of memory used.

``native_streaming_aggregation_min_output_batch_rows``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

In streaming aggregation, wait until there are enough output rows
to produce a batch of the size specified by this property. If set to ``0``, then
``Operator::outputBatchRows`` is used as the minimum number of output batch rows.

``native_merge_join_output_batch_start_size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Native Execution only. Initial output batch size in rows for MergeJoin operator.
When non-zero, the batch size starts at this value and is dynamically adjusted
based on the average row size of previous output batches. When zero (default),
dynamic adjustment is disabled and the batch size is fixed at ``preferred_output_batch_rows``.

``native_rpc_ratelimiter_adaptive_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. Enable the adaptive per-tier RPC rate limiter. When enabled, the limiter
uses multiplicative decrease on backend rate-limit/timeout overload signals, doubles a fractional
window during healthy recovery until it reaches one, and then uses additive increase. Set to
``true`` by default (protective for shared, rate-limited inference backends); set to ``false`` to
keep a static cap at the resolved hard ceiling: the smaller positive function/session bound, or
200 when neither is set.

``native_rpc_ratelimiter_min_limit``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``50``

Native Execution only. Integral override for the adaptive RPC congestion-window floor. Positive
values preserve the legacy in-flight floor. Zero delegates to the function's backend policy,
which may choose a fractional floor and pace discrete admissions using a smoothed successful
completion duration. Only used when ``native_rpc_ratelimiter_adaptive_enabled`` is true.

``native_rpc_ratelimiter_decrease_factor``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Default value:** ``0.5``

Native Execution only. Multiplicative-decrease factor applied to the adaptive RPC rate limiter's
per-tier window. Canonical typed overload completions from the same admitted epoch are coalesced;
function-specific aggregate overload verdicts apply at driver consumption. For example, the
default 0.5 halves the window. Only used when ``native_rpc_ratelimiter_adaptive_enabled`` is true.

``native_rpc_ratelimiter_max_limit``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``200``

Native Execution only. Legacy session ceiling for the per-tier RPC rate limiter. Zero defers to
the function ceiling or the built-in legacy limit; a positive value overrides the function
ceiling, or only lowers it when ``native_rpc_ratelimiter_tighten_limit`` is true. This property
remains unchanged for coordinator/worker compatibility and is superseded by
``native_rpc_ratelimiter_hard_limit`` when that property is non-negative.

``native_rpc_ratelimiter_tighten_limit``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Native Execution only. When true, a positive ``native_rpc_ratelimiter_max_limit`` can only lower
the function ceiling instead of replacing it: the smaller of the two applies. Zero keeps its
meaning. Unless ``native_rpc_ratelimiter_min_limit`` is set, the floor is at most the resulting
ceiling times ``native_rpc_ratelimiter_decrease_factor``, so the limiter still backs off when the
ceiling is at or below the default floor of 50. A ``native_rpc_ratelimiter_min_limit`` the session
sets stays as given: at or above the ceiling, the limiter stays at the ceiling and does not back
off. Ignored when ``native_rpc_ratelimiter_hard_limit`` is zero or more.

``native_rpc_ratelimiter_hard_limit``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``-1``

Native Execution only. Versioned session hard ceiling for the per-tier RPC rate limiter. Minus one
preserves ``native_rpc_ratelimiter_max_limit`` semantics during a mixed-version rollout. Zero adds
no session ceiling; a positive value is combined with a positive function ceiling using the
smaller value. With no positive ceiling, adaptive mode starts at 200 with a 1,000,000 safety
ceiling and fixed mode uses 200. Deploy workers that understand this property before setting it to
zero or a positive value.

The first query to use an admission key fixes these settings for that worker process. Changing a
session property does not reconfigure an existing key; canaries and rollbacks require isolated or
restarted workers whose first request carries the intended settings.

``native_rpc_congestion_max_window``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``0``

Native Execution only. Ceiling for the per-driver RPC congestion window. When set to 0 (default),
the per-mode built-in values are used: PER_ROW mode defaults to 100, BATCH mode defaults to 256.
Raise this value for high-latency backends so admission-controlled dispatch can run at high
concurrency. The congestion window controls how many RPC requests can be in flight per driver.

``native_rpc_congestion_batch_start_window``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Restrictions:** must be non-negative
* **Default value:** ``0``

Native Execution only. Initial per-driver BATCH RPC congestion window. Zero preserves the default
of 2. A positive value is clamped between 1 and ``native_rpc_congestion_max_window``. PER_ROW always
starts at its ceiling and is unaffected by this property.

``native_rpc_congestion_async_growth_max_window``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Restrictions:** must be non-negative
* **Default value:** ``0``

Native Execution only. Cap for per-driver BATCH window growth on clean completions that carry no
usable latency sample. Zero disables this growth. Overload may still shrink the window, and clean
completions without usable latency samples do not grow it back toward the start.

A positive value enables additive growth up to the cap. A positive value below the effective BATCH
start window is raised to that start. ``native_rpc_congestion_max_window`` remains the overall
ceiling (256 for BATCH when zero). Set ``native_rpc_congestion_batch_start_window`` and this property
together when raising the start for backends without usable latency samples. Size both at or below
the backend's measured concurrency knee.

``native_request_data_sizes_max_wait_sec``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``10``

Maximum wait time for exchange long poll requests in seconds.

``native_query_memory_reclaimer_priority``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``2147483647``

Priority of the query in the memory pool reclaimer. Lower value means higher priority.
This is used in global arbitration victim selection.

``native_max_num_splits_listened_to``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Maximum number of splits to listen to by the SplitListener per table scan node per
native worker.

``native_max_split_preload_per_driver``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Maximum number of splits to preload per driver. Set to 0 to disable preloading.

``native_index_lookup_join_max_prefetch_batches``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Specifies the max number of input batches to prefetch to do index lookup ahead.
If it is zero, then process one input batch at a time.

``native_index_lookup_join_split_output``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

If this is true, then the index join operator might split output for each input
batch based on the output batch size control. Otherwise, it tries to produce a
single output for each input batch.

``native_unnest_split_output``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

If this is true, then the unnest operator might split output for each input
batch based on the output batch size control. Otherwise, it produces a single
output for each input batch.

``native_use_velox_geospatial_join``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

If this is true, then the protocol::SpatialJoinNode is converted to a
velox::core::SpatialJoinNode. Otherwise, it is converted to a
velox::core::NestedLoopJoinNode.

``native_aggregation_compaction_bytes_threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``bigint``
* **Default value:** ``0``

Native Execution only. Memory threshold in bytes for triggering string compaction
during global aggregation. When total string storage exceeds this limit and the
unused memory ratio is high, compaction is triggered to reclaim dead strings.
Disabled by default (0). Currently only applies to approx_most_frequent aggregate
with StringView type during global aggregation.

``native_aggregation_compaction_unused_memory_ratio``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Minimum value:** ``0``
* **Maximum value:** ``1``
* **Default value:** ``0.25``

Native Execution only. Ratio of unused (evicted) bytes to total bytes that triggers
compaction. The value is in the range of [0, 1). Currently only applies to
approx_most_frequent aggregate with StringView type during global aggregation.

``native_aggregation_memory_compaction_reclaim_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Native Execution only. If true, enables lightweight memory compaction before
spilling during memory reclaim in aggregation. When enabled, the aggregation
operator will try to compact aggregate function state (for example, free dead strings)
before resorting to spilling.

``native_broadcast_file_descriptor_enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Native Execution only. If true, the storage broadcast writer serializes a file
descriptor alongside each broadcast file so readers can open it without a
per-reader metadata lookup. Set this to false to fall back to opening by path.
This only has an effect on file systems that supply a descriptor; on the others
the writer emits none and readers open by path regardless.

``optimizer.optimize_top_n_rank``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

If this is true, then filter and limit queries for ``n`` rows of
``rank()`` and ``dense_rank()`` window function values are executed
with a special TopNRowNumber operator instead of the
WindowFunction operator.

The TopNRowNumber operator is more efficient than window as
it has a streaming behavior and does not need to buffer all input rows.
