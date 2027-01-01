===============================
Presto Configuration Properties
===============================

This section describes configuration properties that may be used to tune
Presto or alter its behavior when required.

The following is not a complete list of all configuration properties
available in Presto, and does not include any connector-specific
catalog configuration properties.

For information on catalog configuration properties, see the :doc:`connector documentation </connector/>`.

For information on session properties, see :doc:`properties-session`.

.. contents::
    :local:
    :backlinks: none
    :depth: 1

General Properties
------------------

``join-distribution-type``
^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``AUTOMATIC``, ``PARTITIONED``, ``BROADCAST``
* **Default value:** ``AUTOMATIC``

The type of distributed join to use.  When set to ``PARTITIONED``, presto will
use hash distributed joins.  When set to ``BROADCAST``, it will broadcast the
right table to all nodes in the cluster that have data from the left table.
Partitioned joins require redistributing both tables using a hash of the join key.
This can be slower (sometimes substantially) than broadcast joins, but allows much
larger joins. In particular broadcast joins will be faster if the right table is
much smaller than the left.  However, broadcast joins require that the tables on the right
side of the join after filtering fit in memory on each node, whereas distributed joins
only need to fit in distributed memory across all nodes. When set to ``AUTOMATIC``,
Presto will make a cost based decision as to which distribution type is optimal.
It will also consider switching the left and right inputs to the join.  In ``AUTOMATIC``
mode, Presto will default to hash distributed joins if no cost could be computed, such as if
the tables do not have statistics.

The corresponding session property is :ref:`admin/properties-session:\`\`join_distribution_type\`\``.


``redistribute-writes``
^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

This property enables redistribution of data before writing. This can
eliminate the performance impact of data skew when writing by hashing it
across nodes in the cluster. It can be disabled when it is known that the
output data set is not skewed in order to avoid the overhead of hashing and
redistributing all the data across the network.

When both ``scale-writers`` and ``redistribute-writes`` are set to ``true``,
``scale-writers`` takes precedence.

The corresponding session property is :ref:`admin/properties-session:\`\`redistribute_writes\`\``.

``scale-writers``
^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

This property enables dynamic scaling of writer tasks based on throughput. When enabled,
Presto automatically adjusts the number of writer tasks to use the minimum necessary
for optimal performance. This can improve resource utilization by scaling out writers
only when needed based on data throughput.

When both ``scale-writers`` and ``redistribute-writes`` are set to ``true``,
``scale-writers`` takes precedence.

The corresponding session property is :ref:`admin/properties-session:\`\`scale_writers\`\``.

``check-access-control-on-utilized-columns-only``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Apply access control rules on only those columns that are required to produce the query output.

Note: Setting this property to true with the following kinds of queries:

* queries that have ``USING`` in a join condition
* queries that have duplicate named common table expressions (CTE)

causes the query to be evaluated as if the property is set to false and checks the access control for all columns.

To avoid these problems:

* replace all ``USING`` join conditions in a query with ``ON`` join conditions
* set unique names for all CTEs in a query

The corresponding session property is :ref:`admin/properties-session:\`\`check_access_control_on_utilized_columns_only\`\``.

``always-analyze-create-table-query-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, ``CREATE TABLE AS SELECT IF NOT EXISTS`` statements that target an existing table will still
analyze the inner ``SELECT`` query.

The corresponding session property is :ref:`admin/properties-session:\`\`always_analyze_create_table_query_enabled\`\``.

``eager-plan-validation-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

This property enables the eager building and validation of a logical plan.
When enabled, the logical plan will begin to be built and validated before
queueing and allocation of cluster resources so that any errors or
incompatibilities in the query plan will fail quickly and inform the user.

``single-node-execution-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

This property ensures that queries scheduled in this cluster use only a single
node for execution, which may improve performance for small queries which can
be executed within a single node.

The corresponding session property is :ref:`admin/properties-session:\`\`single_node_execution_enabled\`\``.

``exclude-invalid-worker-session-properties``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When ``exclude-invalid-worker-session-properties`` is ``true``, worker session properties that are
incompatible with the cluster type are excluded. For example, when ``native-execution-enabled``
is ``true``, java-worker only session properties are excluded and the native-worker only
session properties are included.

``native-table-functions-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When ``true`` on a coordinator of a native cluster, the table functions of the native workers
replace the Java ``system`` table functions. This requires the ``native-tvf`` plugin
and at least one native worker, because the functions are fetched from a worker.
The fetch runs in the background after the coordinator starts, so the start does not wait for a worker.
It retries once a minute, up to 10 attempts, until a worker has registered. Until the fetch succeeds,
the Java table functions stay in use, and they are replaced when it does.
If the fetch fails, the coordinator logs an error and keeps the Java table functions.
The functions are read from the sidecar when there is one, and otherwise from the worker with the
smallest node identifier.

The HTTP client that the coordinator uses to reach the workers for table functions can be configured
in ``etc/tvf-providers/system.properties``, with the ``worker.http-client.`` prefix, for example
``worker.http-client.request-timeout=30s``. The file is optional, and unknown properties are rejected.

.. _tuning-memory:

``per-query-retry-limit``
^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``0``
* **Default value:** ``0``

The number of times that a query is automatically retried in the case of a transient query or communications failure.
The default value ``0`` means that retries are disabled.

``http-server.max-request-header-size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``8 kB``

The maximum size of the request header from the HTTP server.

Note: The default value can cause errors when large session properties
or other large session information is involved.
See :ref:`troubleshoot/query:Request Header Fields Too Large`.

``offset-clause-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

To enable the ``OFFSET`` clause in SQL query expressions, set this property to ``true``.

The corresponding session property is :ref:`admin/properties-session:\`\`offset_clause_enabled\`\``.

``max-serializable-object-size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``long``
* **Default value:** ``1000``

Maximum object size in bytes that can be considered serializable in a function call by the coordinator.

The corresponding session property is :ref:`admin/properties-session:\`\`max_serializable_object_size\`\``.

``max-prefixes-count``
^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``100``

Maximum number of prefixes (catalog/schema/table scopes used to narrow metadata lookups) that Presto generates when querying information_schema.
If the number of computed prefixes exceeds this limit, Presto falls back to a single broader prefix (catalog only).
If it’s below the limit, the generated prefixes are used.

The corresponding session property is :ref:`admin/properties-session:\`\`max_prefixes_count\`\``.

``cluster-tag``
^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** (none)

An optional identifier for the cluster. When set, this tag is included in the response from the
``/v1/cluster`` REST API endpoint, allowing clients to identify which cluster provided the response.

``try-function-catchable-errors``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``""`` (empty string)

A comma-separated list of error code names that the ``TRY()`` function should catch
and return ``NULL`` for, in addition to the default catchable errors (such as
``DIVISION_BY_ZERO``, ``INVALID_CAST_ARGUMENT``, ``INVALID_FUNCTION_ARGUMENT``,
and ``NUMERIC_VALUE_OUT_OF_RANGE``).

This allows administrators to configure which additional errors ``TRY()`` should suppress
at the server level. Error codes are matched by their name (such as ``GENERIC_INTERNAL_ERROR``,
``INVALID_ARGUMENTS``).

The corresponding session property is :ref:`admin/properties-session:\`\`try_function_catchable_errors\`\``.

``server.startup-complete-required-for-active``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, the coordinator reports itself as not ready until the server has fully
completed startup: ``/v1/info/state`` returns ``INACTIVE`` and ``/v1/info`` reports
``"starting": true`` until the server reaches the ``SERVER STARTED`` point. By default,
a coordinator can report ``ACTIVE`` as soon as its catalogs and resource group
configuration manager are loaded, which happens before the remaining startup steps
complete. Enabling this property defers the ``ACTIVE`` state until startup has fully
finished, so that external components such as load balancers, routers, and health
checks do not route queries to a coordinator that is still initializing.

Memory Management Properties
----------------------------

``query.max-memory-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``JVM max memory * 0.1``

This is the maximum amount of user memory a query can use on a worker.
User memory is allocated during execution for things that are directly
attributable to or controllable by a user query. For example, memory used
by the hash tables built during execution, or memory used during sorting.
When the user memory allocation of a query on any worker hits this limit
it will be killed.

``query.max-total-memory-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``query.max-memory-per-node * 2``

This is the max amount of user and system memory a query can use on a worker.
System memory is allocated during execution for things that are not directly
attributable to or controllable by a user query. For example, memory allocated
by the readers, writers, and network buffers. When the sum of the user and
system memory allocated by a query on any worker hits this limit it will be killed.
The value of ``query.max-total-memory-per-node`` must be greater than
``query.max-memory-per-node``.

``query.max-memory``
^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``20GB``

This is the max amount of user memory a query can use across the entire cluster.
User memory is allocated during execution for things that are directly
attributable to or controllable by a user query. For example, memory used
by the hash tables built during execution, or memory used during sorting.
When the user memory allocation of a query across all workers hits this limit
it will be killed.

``query.max-total-memory``
^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``query.max-memory * 2``

This is the max amount of user and system memory a query can use across the entire cluster.
System memory is allocated during execution for things that are not directly
attributable to or controllable by a user query. For example, memory allocated
by the readers, writers, and network buffers. When the sum of the user and
system memory allocated by a query across all workers hits this limit it will be
killed. The value of ``query.max-total-memory`` must be greater than
``query.max-memory``.

``memory.heap-headroom-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``JVM max memory * 0.3``

This is the amount of memory set aside as headroom/buffer in the JVM heap
for allocations that are not tracked by Presto.

``query.low-memory-killer.policy``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``none``

The policy used for selecting the query to kill when the cluster is out of memory (OOM).
This property can have one of the following values: ``none``, ``total-reservation``,
or ``total-reservation-on-blocked-nodes``. ``none`` disables the cluster OOM killer.
The value of ``total-reservation`` configures a policy that kills the query with the largest
memory reservation across the cluster. The value of ``total-reservation-on-blocked-nodes``
configures a policy that kills the query using the most memory on the workers that are out of memory (blocked).

.. _tuning-spilling:

Spilling Properties
-------------------

``experimental.spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Try spilling memory to disk to avoid exceeding memory limits for the query.

Spilling works by offloading memory to disk. This process can allow a query with a large memory
footprint to pass at the cost of slower execution times. See :ref:`spill-operations`
for a list of operations that support spilling.

Be aware that this is an experimental feature and should be used with care.

The corresponding session property is :ref:`admin/properties-session:\`\`spill_enabled\`\``.

``experimental.join-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``spill_enabled`` is ``true``, this determines whether Presto will try spilling memory to disk for joins to
avoid exceeding memory limits for the query.

The corresponding session property is :ref:`admin/properties-session:\`\`join_spill_enabled\`\``.

``experimental.aggregation-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``spill_enabled`` is ``true``, this determines whether Presto will try spilling memory to disk for aggregations to
avoid exceeding memory limits for the query.

The corresponding session property is :ref:`admin/properties-session:\`\`aggregation_spill_enabled\`\``.

``experimental.distinct-aggregation-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``aggregation_spill_enabled`` is ``true``, this determines whether Presto will try spilling memory to disk for distinct
aggregations to avoid exceeding memory limits for the query.

The corresponding session property is :ref:`admin/properties-session:\`\`distinct_aggregation_spill_enabled\`\``.

``experimental.order-by-aggregation-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``aggregation_spill_enabled`` is ``true``, this determines whether Presto will try spilling memory to disk for order by
aggregations to avoid exceeding memory limits for the query.

The corresponding session property is :ref:`admin/properties-session:\`\`order_by_aggregation_spill_enabled\`\``.

``experimental.window-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``spill_enabled`` is ``true``, this determines whether Presto will try spilling memory to disk for window functions to
avoid exceeding memory limits for the query.

The corresponding session property is :ref:`admin/properties-session:\`\`window_spill_enabled\`\``.

``experimental.order-by-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When ``spill_enabled`` is ``true``, this determines whether Presto will try spilling memory to disk for order by to
avoid exceeding memory limits for the query.

The corresponding session property is :ref:`admin/properties-session:\`\`order_by_spill_enabled\`\``.

``experimental.spiller.task-spilling-strategy``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
* **Type:** ``string``
* **Allowed values:** ``ORDER_BY_CREATE_TIME``, ``ORDER_BY_REVOCABLE_BYTES``, ``PER_TASK_MEMORY_THRESHOLD``
* **Default value:** ``ORDER_BY_CREATE_TIME``

Determines the strategy to use to choose when to revoke memory and from which tasks.

``ORDER_BY_CREATE_TIME`` and ``ORDER_BY_REVOCABLE_BYTES`` will trigger spilling when the memory
pool is filled beyond the ``experimental.memory-revoking-threshold`` until the memory pool usage
is below ``experimental.memory-revoking-target``. ``ORDER_BY_CREATE_TIME`` will trigger
revocation from older tasks first, while ``ORDER_BY_REVOCABLE_BYTES`` will trigger revocation
from tasks that are using more revocable memory first.

``PER_TASK_MEMORY_THRESHOLD`` will trigger spilling whenever the revocable memory used by a task
exceeds ``experimental.spiller.max-revocable-task-memory``.

.. WARNING::
    The ``PER_TASK_MEMORY_THRESHOLD`` strategy does not trigger spilling when the memory pool is
    full, which can prevent the out of memory query killer from kicking in.  This is particularly
    risky if Presto is running without a reserved memory pool.

``experimental.memory-revoking-threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
* **Type:** ``double``
* **Minimum value:** ``0``
* **Maximum value:** ``1``
* **Default value:** ``0.9``

Trigger memory revocation when the memory pool is filled above this percentage.

``experimental.memory-revoking-target``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
* **Type:** ``double``
* **Minimum value:** ``0``
* **Maximum value:** ``1``
* **Default value:** ``0.5``

When revoking memory, try to revoke enough that the memory pool is filled below the target percentage
at the end.

``experimental.query-limit-spill-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
* **Type:** ``boolean``
* **Default value:** ``false``

When spill is enabled and ``experimental.spiller.task-spilling-strategy`` is ``ORDER_BY_CREATE_TIME`` or
``ORDER_BY_REVOCABLE_BYTES``, then also spill revocable memory from a query whenever its combined revocable,
user, and system memory exceeds ``query_max_total_memory_per_node``. This allows queries to have more
consistent performance regardless of the load on the cluster at the cost of less efficient use of available
memory.

``experimental.spiller.max-revocable-task-memory``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
* **Type:** ``data size``
* **Default value:** ``500MB``

If ``experimental.spiller.task-spilling-strategy`` is set to ``PER_TASK_MEMORY_THRESHOLD``,
this property defines the threshold at which to trigger spilling for a task.  This property
is ignored for any other spilling strategy.

``experimental.max-revocable-memory-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
* **Type:** ``data size``
* **Default value:** ``16GB``

This property defines the amount of revocable memory a query can use on each node

``experimental.spiller-spill-path``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **No default value.** Must be set when spilling is enabled

Directory where spilled content will be written. It can be a comma separated
list to spill simultaneously to multiple directories, which helps to utilize
multiple drives installed in the system.

It is not recommended to spill to system drives. Most importantly, do not spill
to the drive on which the JVM logs are written, as disk overutilization might
cause JVM to pause for lengthy periods, causing queries to fail.

``experimental.spiller-max-used-space-threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Default value:** ``0.9``

If disk space usage ratio of a given spill path is above this threshold,
this spill path will not be eligible for spilling.

``experimental.spiller-threads``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``4``

Number of spiller threads. Increase this value if the default is not able
to saturate the underlying spilling device (for example, when using RAID).

``experimental.max-spill-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``100 GB``

Max spill space to be used by all queries on a single node.

``experimental.query-max-spill-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``100 GB``

Max spill space to be used by a single query on a single node.

``experimental.aggregation-operator-unspill-memory-limit``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``4 MB``

Limit for memory used for unspilling a single aggregation operator instance.

The corresponding session property is :ref:`admin/properties-session:\`\`aggregation_operator_unspill_memory_limit\`\``.

``experimental.spill-compression-codec``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed value:** ``SNAPPY``, ``NONE``, ``GZIP``, ``LZ4``, ``LZO``,, ``ZLIB`` ``ZSTD``
* **Default value:** ``NONE``

The data compression codec to be used for pages spilled to disk.

``experimental.spill-encryption-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enables using a randomly generated secret key (per spill file) to encrypt and decrypt
data spilled to disk

``experimental.spiller.single-stream-spiller-choice``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``String``
* **Default value:** ``LOCAL_FILE``

The Single Stream Spiller to be used when spilling is enabled. There are two options
LOCAL_FILE (default) and TEMP_STORAGE.

``experimental.spiller.spiller-temp-storage``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``String``
* **Default value:** ``local``

Temp storage used by spiller when ``experimental.spiller.single-stream-spiller-choice`` is set to TEMP_STORAGE

``experimental.temp-storage-buffer-size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``Data Size``
* **Default value:** ``4KB``

Size of buffer when ``experimental.spiller.single-stream-spiller-choice`` is set to TEMP_STORAGE

Exchange Properties
-------------------

Exchanges transfer data between Presto nodes for different stages of
a query. Adjusting these properties may help to resolve inter-node
communication issues or improve network utilization.

``exchange.client-threads``
^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``25``

Number of threads used by exchange clients to fetch data from other Presto
nodes. A higher value can improve performance for large clusters or clusters
with very high concurrency, but excessively high values may cause a drop
in performance due to context switches and additional memory usage.

``exchange.concurrent-request-multiplier``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``3``

Multiplier determining the number of concurrent requests relative to
available buffer memory. The maximum number of requests is determined
using a heuristic of the number of clients that can fit into available
buffer space based on average buffer usage per request times this
multiplier. For example, with an ``exchange.max-buffer-size`` of ``32 MB``
and ``20 MB`` already used and average size per request being ``2MB``,
the maximum number of clients is
``multiplier * ((32MB - 20MB) / 2MB) = multiplier * 6``. Tuning this
value adjusts the heuristic, which may increase concurrency and improve
network utilization.

``exchange.max-buffer-size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``32MB``

Size of buffer in the exchange client that holds data fetched from other
nodes before it is processed. A larger buffer can increase network
throughput for larger clusters and thus decrease query processing time,
but will reduce the amount of memory available for other usages.

``exchange.max-response-size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Minimum value:** ``1MB``
* **Default value:** ``16MB``

Maximum size of a response returned from an exchange request. The response
will be placed in the exchange client buffer which is shared across all
concurrent requests for the exchange.

Increasing the value may improve network throughput if there is high
latency. Decreasing the value may improve query performance for large
clusters as it reduces skew due to the exchange client buffer holding
responses for more tasks (rather than hold more data from fewer tasks).

``sink.max-buffer-size``
^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``32MB``

Output buffer size for task data that is waiting to be pulled by upstream
tasks. If the task output is hash partitioned, then the buffer will be
shared across all of the partitioned consumers. Increasing this value may
improve network throughput for data transferred between stages if the
network has high latency or if there are many nodes in the cluster.

``use-connector-provided-serialization-codecs``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enables the use of custom connector-provided serialization codecs for handles.
This feature allows connectors to use their own serialization format for
handle objects (such as table handles, column handles, and splits) instead
of standard JSON serialization.

When enabled, connectors that provide a ``ConnectorCodecProvider`` with
appropriate codecs will have their handles serialized using custom binary
formats, which are then Base64-encoded for transport. Connectors without
codec support automatically fall back to standard JSON serialization.
Internal Presto handles (prefixed with ``$``) always use JSON serialization
regardless of this setting.

.. _task-properties:

Task Properties
---------------

``task.concurrency``
^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Restrictions:** must be a power of two
* **Default value:** ``16``

Default local concurrency for parallel operators such as joins and aggregations.
This value should be adjusted up or down based on the query concurrency and worker
resource utilization. Lower values are better for clusters that run many queries
concurrently because the cluster will already be utilized by all the running
queries, so adding more concurrency will result in slow downs due to context
switching and other overhead. Higher values are better for clusters that only run
one or a few queries at a time.

The corresponding session property is :ref:`admin/properties-session:\`\`task_concurrency\`\``.

``task.http-response-threads``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``100``

Maximum number of threads that may be created to handle HTTP responses. Threads are
created on demand and are cleaned up when idle, thus there is no overhead to a large
value if the number of requests to be handled is small. More threads may be helpful
on clusters with a high number of concurrent queries, or on clusters with hundreds
or thousands of workers.

``task.http-timeout-threads``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``3``

Number of threads used to handle timeouts when generating HTTP responses. This value
should be increased if all the threads are frequently in use. This can be monitored
with the ``com.facebook.presto.server:name=AsyncHttpExecutionMBean:TimeoutExecutor``
JMX object. If ``ActiveCount`` is always the same as ``PoolSize``, increase the
number of threads.

``task.info-update-interval``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``duration``
* **Minimum value:** ``1ms``
* **Maximum value:** ``10s``
* **Default value:** ``3s``

Controls staleness of task information, which is used in scheduling. Larger values
can reduce coordinator CPU load, but may result in suboptimal split scheduling.

``task.max-partial-aggregation-memory``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``16MB``

Maximum size of partial aggregation results for distributed aggregations. Increasing this
value can result in less network transfer and lower CPU utilization by allowing more
groups to be kept locally before being flushed, at the cost of additional memory usage.

``task.max-worker-threads``
^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``Node CPUs * 2``

Sets the number of threads used by workers to process splits. Increasing this number
can improve throughput if worker CPU utilization is low and all the threads are in use,
but will cause increased heap space usage. Setting the value too high may cause a drop
in performance due to a context switching. The number of active threads is available
through the ``RunningSplits`` property of the
``com.facebook.presto.execution.executor:name=TaskExecutor.RunningSplits`` JMX object.

The number of threads can be configured using either an absolute value (for example, ``10``)
or a value relative to the number of available CPU cores (for example, ``1.5C``). When
using a relative value, the number of threads is calculated based on the available CPU
cores multiplied by the specified factor (for example, ``1.5``) and rounded to the
nearest integer.

``task.min-drivers``
^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``task.max-worker-threads * 2``

The target number of running leaf splits on a worker. This is a minimum value because
each leaf task is guaranteed at least ``3`` running splits. Non-leaf tasks are also
guaranteed to run in order to prevent deadlocks. A lower value may improve responsiveness
for new tasks, but can result in underutilized resources. A higher value can increase
resource utilization, but uses additional memory.

``task.writer-count``
^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Restrictions:** must be a power of two
* **Default value:** ``1``

The number of concurrent writer threads per worker per query. Increasing this value may
increase write speed, especially when a query is not I/O bound and can take advantage
of additional CPU for parallel writes (some connectors can be bottlenecked on CPU when
writing due to compression or other factors). Setting this too high may cause the cluster
to become overloaded due to excessive resource utilization.

The corresponding session property is :ref:`admin/properties-session:\`\`task_writer_count\`\``.

``task.interrupt-runaway-splits-timeout``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``duration``
* **Default value:** ``10m``

Timeout for interrupting split threads blocked without yielding control.
Only threads blocked in specific locations are interrupted. Currently this is just threads
blocked in the Joni regular expression library.


Node Scheduler Properties
-------------------------

``node-scheduler.max-splits-per-node``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``100``

The target value for the number of splits that can be running for
each worker node, assuming all splits have the standard split weight.

Using a higher value is recommended if queries are submitted in large batches
(such as running a large group of reports periodically) or for connectors that
produce many splits that complete quickly but do not support assigning split
weight values to express that to the split scheduler. Increasing this value
may improve query latency by ensuring that the workers have enough splits to
keep them fully utilized.

When connectors do support weight based split scheduling, the number of splits
assigned will depend on the weight of the individual splits. If splits are
small, more of them are allowed to be assigned to each worker to compensate.

Setting this too high will waste memory and may result in lower performance
due to splits not being balanced across workers. Ideally, it should be set
such that there is always at least one split waiting to be processed, but
not higher.

``node-scheduler.max-splits-per-task``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``10``

The target value for the number of splits that can be running for
each task, assuming all splits have the standard split weight.

Using a higher value is recommended if tasks parallelism is higher than 10.
Increasing this value may improve query latency by ensuring that the workers
have enough splits to keep them fully utilized.

When connectors do support weight based split scheduling, the number of splits
assigned will depend on the weight of the individual splits. If splits are
small, more of them are allowed to be assigned to each worker to compensate.

Setting this too high will waste memory and may result in lower performance
due to splits not being balanced across workers. Ideally, it should be set
such that there is always at least one split waiting to be processed, but
not higher.

The corresponding session property is :ref:`admin/properties-session:\`\`schedule_splits_based_on_task_load\`\``.

``node-scheduler.max-pending-splits-per-task``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``10``

The number of outstanding splits with the standard split weight that can be
queued for each worker node for a single stage of a query, even when the
node is already at the limit for total number of splits. Allowing a minimum
number of splits per stage is required to prevent starvation and deadlocks.

This value must be smaller than ``node-scheduler.max-splits-per-node``,
will usually be increased for the same reasons, and has similar drawbacks
if set too high.

``node-scheduler.min-candidates``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``10``

The minimum number of candidate nodes that will be evaluated by the
node scheduler when choosing the target node for a split. Setting
this value too low may prevent splits from being properly balanced
across all worker nodes. Setting it too high may increase query
latency and increase CPU usage on the coordinator.

``node-scheduler.network-topology``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``legacy``, ``flat``
* **Default value:** ``legacy``

Sets the network topology to use when scheduling splits. ``legacy`` will ignore
the topology when scheduling splits. ``flat`` will try to schedule splits on the host
where the data is located by reserving 50% of the work queue for local splits.
It is recommended to use ``flat`` for clusters where distributed storage runs on
the same nodes as Presto workers.


Optimizer Properties
--------------------

``optimizer.dictionary-aggregation``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enables optimization for aggregations on dictionaries.

The corresponding session property is :ref:`admin/properties-session:\`\`dictionary_aggregation\`\``.

``optimizer.rewrite-case-to-map-input-filter``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When a filter compares a ``CASE`` expression on a single column with constants, replace the
comparison with an ``IN`` filter on that column that can be pushed into the table scan, instead of
rewriting the ``CASE`` to a map lookup.

The corresponding session property is :ref:`admin/properties-session:\`\`rewrite_case_to_map_input_filter\`\``.

``optimizer.optimize-cascading-filters-and-projections``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Coalesce cascading projections by fully inlining deterministic child expressions into the parent
projection (the opposite tradeoff from ``InlineProjections``), and merge an adjacent filter and
projection by inlining the projection's expressions into the filter predicate. This co-locates
shared subexpressions within a single operator so the native (Velox) engine's
common-subexpression elimination can deduplicate them, which matches Velox's preferred
filter-then-project shape. Non-deterministic expressions that are referenced more than once and
inputs to ``TRY(...)`` are never inlined, preserving semantics. Runs as the last planning-time
optimizer.

The corresponding session property is :ref:`admin/properties-session:\`\`optimize_cascading_filters_and_projections\`\``.

``optimizer.optimize-hash-generation``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Compute hash codes for distribution, joins, and aggregations early during execution,
allowing result to be shared between operations later in the query. This can reduce
CPU usage by avoiding computing the same hash multiple times, but at the cost of
additional network transfer for the hashes. In most cases it will decrease overall
query processing time.

It is often helpful to disable this property when using :doc:`/sql/explain` in order
to make the query plan easier to read.

The corresponding session property is :ref:`admin/properties-session:\`\`optimize_hash_generation\`\``.

``optimizer.rewrite-approx-distinct-if-to-mask``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Move an ``IF`` condition inside an :func:`!approx_distinct` argument onto the aggregation as a
mask, rewriting ``approx_distinct(IF(p, e))`` to ``approx_distinct(e)`` masked by ``p``. Results
are unchanged, since ``IF(p, e)`` is NULL where ``p`` is false and :func:`!approx_distinct` does
not count NULLs.

The corresponding session property is :ref:`admin/properties-session:\`\`rewrite_approx_distinct_if_to_mask\`\``.

``optimizer.optimize-join-fan-out``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Collapse a fan-out equi-join, that is a join one of whose sides is not unique on the join keys
but is unique on a strict superset of them. That side's non-key columns are packed with
``array_agg(row(...))`` so the join becomes ``N``-to-``1`` (unique on the join key), and a local
``UNNEST`` above the join re-expands them, reproducing the original rows. This moves the row
multiplication out of the distributed join (smaller build, less shuffle of duplicated rows)
into a streaming local ``UNNEST``. Either side of an ``INNER``, ``LEFT`` or ``RIGHT`` join can be
collapsed, including the null-supplying side of an outer join; ``FULL`` outer and cross joins are
never collapsed.

The corresponding session property is :ref:`admin/properties-session:\`\`optimize_join_fan_out\`\``.

``optimizer.optimize-metadata-queries``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable optimization of some aggregations by using values that are stored as metadata.
This allows Presto to execute some simple queries in constant time. Currently, this
optimization applies to ``max``, ``min`` and ``approx_distinct`` of partition
keys and other aggregation insensitive to the cardinality of the input (including
``DISTINCT`` aggregates). Using this may speed up some queries significantly.

The main drawback is that it can produce incorrect results if the connector returns
partition keys for partitions that have no rows. In particular, the Hive connector
can return empty partitions if they were created by other systems (Presto cannot
create them).

``optimizer.optimize-single-distinct``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

The single distinct optimization will try to replace multiple ``DISTINCT`` clauses
with a single ``GROUP BY`` clause, which can be substantially faster to execute.

``optimizer.pre-aggregate-before-grouping-sets``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, inserts a partial aggregation below the ``GroupId`` node in grouping sets
queries to reduce the number of rows that ``GroupId`` multiplies across grouping sets.
Only applies to decomposable aggregation functions.

The corresponding session property is :ref:`admin/properties-session:\`\`pre_aggregate_before_grouping_sets\`\``.

``optimizer.parallelize-chained-aggregation``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, optimizes chained aggregations where the outer grouping keys are a subset of
the inner grouping keys by inserting a local round-robin exchange above the inner
aggregation. This parallelizes the outer ``PARTIAL`` across the local node's drivers when
the inner aggregation's parallelism is below what the node can support.

The corresponding session property is :ref:`admin/properties-session:\`\`parallelize_chained_aggregation\`\``.

``optimizer.pull-constant-projection-above-exchange``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Pull constant assignments in projections above remote exchanges so that constant values are
not serialized and shuffled across the network. When enabled, constants produced by a
``ProjectNode`` directly below a remote ``ExchangeNode`` are moved to a new ``ProjectNode``
above the exchange, narrowing the exchange output layout. Constants used in partitioning,
hashing, or ordering are not pulled up, and for multi-source (``UNION``) exchanges only
constants that are identical across all sources are pulled up.

The corresponding session property is :ref:`admin/properties-session:\`\`pull_constant_projection_above_exchange\`\``.

``optimizer.pull-row-local-chain-above-exchange-strategy``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``varchar``
* **Allowed values:** ``DISABLED``, ``ALWAYS_ENABLED``, ``COST_BASED``
* **Default value:** ``DISABLED``

Strategy for pulling a chain of row-local operators (``UNNEST`` and deterministic projections)
above a repartitioning remote ``ExchangeNode`` so the exchange shuffles the smaller pre-expansion
input rather than the post-expansion (fanned-out and widened) rows. With ``ALWAYS_ENABLED`` the
rewrite is applied whenever it is legal (every partitioning, hashing, or ordering variable is
produced unchanged below the chain), independent of cost or statistics. ``COST_BASED`` currently
behaves like ``ALWAYS_ENABLED``; cost-based selection is a separate layer to be added later.

The corresponding session property is :ref:`admin/properties-session:\`\`pull_row_local_chain_above_exchange_strategy\`\``.

``optimizer.push-aggregation-through-join``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

When an aggregation is above an outer join and all columns from the outer side of the join
are in the grouping clause, the aggregation is pushed below the outer join. This optimization
is particularly useful for correlated scalar subqueries, which get rewritten to an aggregation
over an outer join. For example::

    SELECT * FROM item i
        WHERE i.i_current_price > (
            SELECT AVG(j.i_current_price) FROM item j
                WHERE i.i_category = j.i_category);

Enabling this optimization can substantially speed up queries by reducing
the amount of data that needs to be processed by the join.  However, it may slow down some
queries that have very selective joins.

The corresponding session property is :ref:`admin/properties-session:\`\`push_aggregation_through_join\`\``.

``optimizer.push-partial-aggregation-through-join``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When a partial aggregation is above an inner join and all aggregation inputs come from
only one side of the join, the partial aggregation is pushed below the join to that side.
This reduces the amount of data flowing into the join operator, which can improve
performance by allowing the aggregation to pre-reduce data before the join is performed.

The corresponding session property is :ref:`admin/properties-session:\`\`push_partial_aggregation_through_join\`\``.

``optimizer.push-semi-join-through-union``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, pushes semi-joins through ``UNION`` sources so that each union
branch performs the semi-join independently. This can improve performance for
``IN`` and ``EXISTS`` queries where the semi-join probe side is a ``UNION``.

The corresponding session property is :ref:`admin/properties-session:\`\`push_semi_join_through_union\`\``.

``optimizer.push-projection-through-cross-join``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, pushes projection expressions through cross join nodes so that each
expression is evaluated only on the side of the cross join that provides its input
variables. This reduces the number of columns flowing through the cross join and
avoids recomputing expressions on the multiplied output rows.

Only deterministic expressions are pushed. Expressions that reference variables from
both sides of the cross join, or constant expressions, remain above the join.

The corresponding session property is :ref:`admin/properties-session:\`\`push_projection_through_cross_join\`\``.

``optimizer.push-table-write-through-union``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Parallelize writes when using ``UNION ALL`` in queries that write data. This improves the
speed of writing output tables in ``UNION ALL`` queries because these writes do not require
additional synchronization when collecting results. Enabling this optimization can improve
``UNION ALL`` speed when write speed is not yet saturated. However, it may slow down queries
in an already heavily loaded system.

The corresponding session property is :ref:`admin/properties-session:\`\`push_table_write_through_union\`\``.

``optimizer.join-reordering-strategy``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``AUTOMATIC``, ``ELIMINATE_CROSS_JOINS``, ``NONE``
* **Default value:** ``AUTOMATIC``

The join reordering strategy to use.  ``NONE`` maintains the order the tables are listed in the
query.  ``ELIMINATE_CROSS_JOINS`` reorders joins to eliminate cross joins where possible and
otherwise maintains the original query order. When reordering joins it also strives to maintain the
original table order as much as possible. ``AUTOMATIC`` enumerates possible orders and uses
statistics-based cost estimation to determine the least cost order. If stats are not available or if
for any reason a cost could not be computed, the ``ELIMINATE_CROSS_JOINS`` strategy is used.

The corresponding session property is :ref:`admin/properties-session:\`\`join_reordering_strategy\`\``.

``optimizer.max-reordered-joins``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``9``

When optimizer.join-reordering-strategy is set to cost-based, this property determines the maximum
number of joins that can be reordered at once.

.. warning:: The number of possible join orders scales factorially with the number of relations,
             so increasing this value can cause serious performance issues.

``optimizer.use-defaults-for-correlated-aggregation-pushdown-through-outer-joins``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Aggregations can sometimes be pushed below outer joins (see optimizer.push-aggregation-through-join).
In general, aggregate functions have custom null-handling behavior. In order to correctly process the
null padded rows that may be produced by the outer join, the optimizer introduces a subsequent cross
join with corresponding aggregations over a single null value and then coalesces the aggregations
from the join output with these null aggregated values.

For certain aggregate functions (those that ignore nulls, ``COUNT``, and similar functions) the cross join may be
avoided and the default/known aggregate value over ``NULL`` may be coalesced  directly with the aggregate
outputs of the join. This optimization eliminates the cross join, may convert the outer join into an inner
join and thereby produces more optimal plans.

``optimizer.rewrite-expression-with-constant-variable``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Extract expressions which have constant value from filter and assignment expressions, and replace the expressions with
constant value.

``optimizer.evaluate-filter-on-values``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, evaluates a deterministic filter against each row of a constant
``VALUES`` input and removes the rows for which the filter is false or null.
When every row is removed, the empty input lets the optimizer simplify the
joins, aggregations, and unions above it.

The corresponding session property is :ref:`admin/properties-session:\`\`evaluate_filter_on_values\`\``.

``optimizer.simplify-aggregations-over-constant``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, replaces supported aggregation functions over constant arguments
with constant expressions. This can improve performance for queries that apply
aggregations such as ``MIN``, ``MAX``, ``ARBITRARY``, or ``APPROX_DISTINCT`` to
constant inputs.

The corresponding session property is :ref:`admin/properties-session:\`\`simplify_aggregations_over_constant\`\``.

``optimizer.simplify-coalesce-over-join-keys``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, simplifies redundant ``COALESCE`` expressions over equi-join keys
based on join type. This can produce simpler plans and enable additional join
optimizations, including bucketed join optimizations.

The corresponding session property is :ref:`admin/properties-session:\`\`simplify_coalesce_over_join_keys\`\``.

``optimizer.history-based-optimizer-plan-canonicalization-strategies``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``IGNORE_SAFE_CONSTANTS``

Plan canonicalization strategies used to canonicalize a query plan for history based optimization.

``optimizer.track-history-stats-from-failed-queries``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Track history based plan statistics from complete plan fragments in failed queries.

``optimizer.log-plans-used-in-history-based-optimizer``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Log the stats equivalent plan and canonicalized plans used in history based optimization.

``optimizer.exploit-constraints``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Enable analysis and propagation of logical properties like distinct keys or cardinality among the nodes of
a query plan. The optimizer may then use these properties to perform various optimizations.

``optimizer.confidence-based-broadcast``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable broadcasting based on the confidence of the statistics that are being used, by
broadcasting the side of a joinNode which has the highest (``HIGH`` or ``FACT``) confidence statistics.
If both sides have the same confidence statistics, then the original behavior will be followed.

The corresponding session property is :ref:`admin/properties-session:\`\`confidence_based_broadcast\`\``.

``optimizer.treat-low-confidence-zero-estimation-as-unknown``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable treating ``LOW`` confidence, zero estimations as ``UNKNOWN`` during joins.

The corresponding session property is :ref:`admin/properties-session:\`\`treat-low-confidence-zero-estimation-as-unknown\`\``.

``optimizer.retry-query-with-history-based-optimization``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable retry for failed queries who can potentially be helped by HBO.

The corresponding session property is :ref:`admin/properties-session:\`\`retry-query-with-history-based-optimization\`\``.

``optimizer.inner-join-pushdown-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable push down inner join predicates to database. Only allows equality joins to be pushed down.
Use :ref:`admin/properties:\`\`optimizer.inequality-join-pushdown-enabled\`\`` along with this configuration to push down inequality join predicates.

The corresponding session property is :ref:`admin/properties-session:\`\`optimizer_inner_join_pushdown_enabled\`\``.

``optimizer.inequality-join-pushdown-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable push down inner join inequality predicates to database. For this configuration to be enabled, :ref:`admin/properties:\`\`optimizer.inner-join-pushdown-enabled\`\`` should be set to ``true``.
The corresponding session property is :ref:`admin/properties-session:\`\`optimizer_inequality_join_pushdown_enabled\`\``.

``optimizer.rewrite-bucketed-semi-join-to-join``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When both sides of a semi-join are backed by tables bucketed on the semi-join key,
rewrite the ``SemiJoinNode`` to a colocated ``LEFT JOIN`` with a ``DISTINCT`` on the
right side. This avoids data shuffle since both sides are already co-partitioned by
the join key.

The corresponding session property is :ref:`admin/properties-session:\`\`rewrite_bucketed_semi_join_to_join\`\``.

``optimizer.use-histograms``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default Value:** ``false``

Enables the optimizer to use histograms when available to perform cost estimate calculations
during query optimization. When set to ``false``, this parameter prevents histograms from
being collected by ``ANALYZE``, and also prevents the existing histograms from being used
during query optimization. This behavior can be controlled on a per-query basis using the
``optimizer_use_histograms`` session property.

``optimizer.disjoint-string-or-estimation-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default Value:** ``true``

Estimates the row count of an ``OR`` as the sum of its branches when the branches cannot
both be true because they require different literal values of the same string column,
such as ``(name = 'a' AND kind = 'x') OR (name = 'b' AND kind = 'y')``. When set to ``false``,
such an ``OR`` is estimated with the row count of a single branch.

The corresponding session property is :ref:`admin/properties-session:\`\`disjoint_string_or_estimation_enabled\`\``.

``optimizer.skip-pushdown-through-exchange-for-remote-projection``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled, skips pushing remote projections through exchange nodes. This can
preserve exchanges around projections that call external functions, where fixed
parallelism or exchange placement is needed to control execution.

The corresponding session property is :ref:`admin/properties-session:\`\`skip_pushdown_through_exchange_for_remote_projection\`\``.

``optimizer.table-scan-shuffle-parallelism-threshold``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Default value:** ``0.1``

Parallelism threshold for adding a shuffle above table scan. When the table's parallelism factor
is below this threshold (0.0-1.0) and ``optimizer.table-scan-shuffle-strategy`` is ``COST_BASED``,
a round-robin shuffle exchange is added above the table scan to redistribute data.

The corresponding session property is :ref:`admin/properties-session:\`\`table_scan_shuffle_parallelism_threshold\`\``.

``optimizer.table-scan-shuffle-strategy``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``DISABLED``, ``ALWAYS_ENABLED``, ``COST_BASED``
* **Default value:** ``DISABLED``

Strategy for adding shuffle above table scan to redistribute data. When set to ``DISABLED``,
no shuffle is added. When set to ``ALWAYS_ENABLED``, a round-robin shuffle exchange is always
added above table scans. When set to ``COST_BASED``, a shuffle is added only when the table's
parallelism factor is below the ``optimizer.table-scan-shuffle-parallelism-threshold``.

The corresponding session property is :ref:`admin/properties-session:\`\`table_scan_shuffle_strategy\`\``.

``optimizer.remote-function-names-for-fixed-parallelism``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``""`` (empty string, disabled)

A regular expression pattern to match fully qualified remote function names, such as ``catalog.schema.function_name``,
that should use fixed parallelism. When a remote function matches this pattern, the optimizer inserts
round-robin shuffle exchanges before and after the projection containing the remote function call.
This ensures that the remote function executes with a fixed degree of parallelism, which can be useful
for controlling resource usage when calling external services.

This property only applies to external/remote functions (functions where ``isExternalExecution()`` returns ``true``,
such as functions using THRIFT, GRPC, or REST implementation types).

Example patterns:

* ``myschema.myfunction`` - matches an exact function name
* ``catalog.schema.remote_.*`` - matches all functions starting with ``remote_`` in the specified catalog and schema
* ``.*remote.*`` - matches any function containing ``remote`` in its fully qualified name

The corresponding session property is :ref:`admin/properties-session:\`\`remote_function_names_for_fixed_parallelism\`\``.

``optimizer.remote-function-fixed-parallelism-task-count``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``null`` (uses the default hash partition count)

The number of tasks to use for remote functions matching the ``optimizer.remote-function-names-for-fixed-parallelism`` pattern.
When set, this value determines the degree of parallelism for the round-robin shuffle exchanges inserted
around matching remote function projections. If not set, the default hash partition count will be used.

This property is only effective when ``optimizer.remote-function-names-for-fixed-parallelism`` is set to a non-empty pattern.

The corresponding session property is :ref:`admin/properties-session:\`\`remote_function_fixed_parallelism_task_count\`\``.

``optimizer.local-exchange-parent-preference-strategy``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``ALWAYS``, ``NEVER``, ``AUTOMATIC``
* **Default value:** ``ALWAYS``

Strategy to consider parent preferences when adding local exchange partitioning for aggregations.
When set to ``ALWAYS``, the optimizer always uses parent preferences for local exchange partitioning.
When set to ``NEVER``, it never uses parent preferences and instead uses the aggregation's own
grouping keys. When set to ``AUTOMATIC``, the optimizer makes a cost-based decision, using parent
preferences only when the estimated partition cardinality is greater than or equal to the task
concurrency.

The corresponding session property is :ref:`admin/properties-session:\`\`local_exchange_parent_preference_strategy\`\``.

Planner Properties
------------------

``planner.query-analyzer-timeout``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``duration``
* **Default value:** ``3m``

Maximum running time for the query analyzer in case the processing takes too long or is stuck in an infinite loop.
When timeout expires the planner thread is interrupted and throws exception.

``planner.report-interrupted-planning-as-timeout``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When ``planner.query-analyzer-timeout`` expires, the planner thread is interrupted. A call blocked at
that moment, such as a Metastore request, may report its own error before the planner checks for the timeout,
so the query fails with that call's error, such as a Metastore error.
When enabled, a failure that occurs after the timeout expired, and whose cause chain contains that interrupt,
is reported as ``QUERY_PLANNING_TIMEOUT`` instead, with the original error kept as the cause.
The scope includes analysis, planning, and the permission check and scheduler creation that follow.
Other failures, including ``EXPLAIN (TYPE VALIDATE)``, still report their own error.
When disabled, no query reports these failures as ``QUERY_PLANNING_TIMEOUT``, even one that sets the session property to ``true``.

The corresponding session property is :ref:`admin/properties-session:\`\`report_interrupted_planning_as_timeout\`\``.

Regular Expression Function Properties
--------------------------------------

The following properties allow tuning the :doc:`/functions/regexp`.

``regex-library``
^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``JONI``, ``RE2J``
* **Default value:** ``JONI``

Which library to use for regular expression functions.
``JONI`` is generally faster for common usage, but can require exponential
time for certain expression patterns. ``RE2J`` uses a different algorithm
which guarantees linear time, but is often slower.

``re2j.dfa-states-limit``
^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``2``
* **Default value:** ``2147483647``

The maximum number of states to use when RE2J builds the fast
but potentially memory intensive deterministic finite automaton (DFA)
for regular expression matching. If the limit is reached, RE2J will fall
back to the algorithm that uses the slower, but less memory intensive
non-deterministic finite automaton (NFA). Decreasing this value decreases the
maximum memory footprint of a regular expression search at the cost of speed.

``re2j.dfa-retries``
^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``0``
* **Default value:** ``5``

The number of times that RE2J will retry the DFA algorithm when
it reaches a states limit before using the slower, but less memory
intensive NFA algorithm for all future inputs for that search. If hitting the
limit for a given input row is likely to be an outlier, you want to be able
to process subsequent rows using the faster DFA algorithm. If you are likely
to hit the limit on matches for subsequent rows as well, you want to use the
correct algorithm from the beginning so as not to waste time and resources.
The more rows you are processing, the larger this value should be.

Logging Properties
------------------

``log.max-history``
^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``30``

The ``log.max-history`` property controls the number of archive log periods that the application retains.
In Presto, one log period corresponds to one day. For instance, if ``log.max-history`` is set to 30, the system will keep logs for the
past 30 days.

``log.max-size``
^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``100MB``

The maximum file size for the general application log file.

``http-server.log.enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Flag to enable or disable logging for the HTTP server.

``http-server.log.compression.enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Flag to enable or disable compression of the log files of the HTTP server.

``http-server.log.path``
^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``var/log/http-request.log``

The path to the log file used by the HTTP server. The path is relative to
the data directory, configured by the launcher script as detailed in
:ref:`installation/deployment:Running Presto`.

``http-server.log.max-history``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``15``

The ``http-server.log.max-history`` property controls the number of archive log periods that the HTTP server retains.
In Presto, one log period corresponds to one day. For instance, if ``http-server.log.max-history`` is set to 15, the
system will keep logs for the past 15 days.

``http-server.log.max-size``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``data size``
* **Default value:** ``100MB``

The maximum file size for the log file of the HTTP server.

Query Manager Properties
------------------------

``query.client.timeout``
^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``Duration``
* **Default value:** ``5m``

This property can be used to configure how long a query runs without contact
from the client application, such as the CLI, before it's abandoned.

The corresponding session property is :ref:`admin/properties-session:\`\`query_client_timeout\`\``.

``query.max-queued-time``
^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``Duration``
* **Default value:** ``100d``

Use to configure how long a query can be queued before it is terminated.

The corresponding session property is :ref:`admin/properties-session:\`\`query_max_queued_time\`\``.

``query.runtime-stats-tracing.max-events``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``2000``

The default maximum number of trace events retained per query, including the
query root event. After the limit is reached, additional trace events are
omitted while aggregate runtime statistics continue to be recorded.

The corresponding session property is :ref:`admin/properties-session:\`\`runtime_stats_tracing_max_events\`\``.

``query-manager.query-pacing.max-queries-per-second``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``2147483647`` (unlimited)

Maximum number of queries that can be admitted per second globally across
all resource groups. This property enables query admission pacing to prevent
worker overload when many queries start simultaneously. Pacing only activates
when the number of running queries exceeds the threshold configured by
``query-manager.query-pacing.min-running-queries``.

Set to a lower value such as ``10`` to limit query admission rate during
periods of high cluster load. The default value effectively disables pacing.

``query-manager.query-pacing.min-running-queries``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``0``
* **Default value:** ``30``

Minimum number of running queries required before query admission pacing
is applied. When the total number of running queries is below this threshold,
queries are admitted immediately without rate limiting, regardless of the
``query-manager.query-pacing.max-queries-per-second`` setting.

This allows the cluster to quickly ramp up when idle while still providing
protection against overload when the cluster is busy. Set to ``0`` to always
apply pacing when ``max-queries-per-second`` is configured.

``max-total-running-task-count-to-not-execute-new-query``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``2147483647`` (unlimited)

Maximum total running task count across all queries on the coordinator. When
this threshold is exceeded, new queries are held in the queue rather than
being scheduled for execution. This helps prevent coordinator overload by
limiting the number of concurrent tasks being managed.

Unlike ``max-total-running-task-count-to-kill-query`` which kills queries when
the limit is exceeded, this property proactively prevents new queries from
starting while allowing existing queries to complete normally.

This property works in conjunction with query admission pacing
(``query-manager.query-pacing.max-queries-per-second``) to provide
comprehensive coordinator load management. When both are configured:

1. Pacing controls the rate at which queries are admitted
2. This property provides a hard cap on total concurrent tasks

Without query-pacing, the cluster can admit multiple queries at once, which
can lead to significantly more concurrent tasks than expected over this limit.

Set to a lower value such as ``50000`` to limit coordinator task management
overhead. The default value effectively disables this feature.

.. note::

    For backwards compatibility, this property can also be configured using the
    legacy name ``experimental.max-total-running-task-count-to-not-execute-new-query``.

Query Retry Properties
----------------------

``retry.enabled``
^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Enable cross-cluster retry functionality. When enabled, queries that fail with
specific error codes can be automatically retried on a backup cluster if a
retry URL is provided.

``retry.allowed-domains``
^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** (empty, signifying current second-level domain allowed only)

Comma-separated list of allowed domains for retry URLs. Supports wildcards
like ``*.example.com``. For example: ``cluster1.example.com,*.backup.example.net``.
When empty (default), only retry URLs from the same domain as the current server
are allowed.

``retry.require-https``
^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Require HTTPS for retry URLs. When enabled, only HTTPS URLs will be accepted
for cross-cluster retry operations.

``retry.cross-cluster-error-codes``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``REMOTE_TASK_ERROR``

Comma-separated list of error codes that allow cross-cluster retry. When a query
fails with one of these error codes, it can be automatically retried on a backup
cluster if a retry URL is provided. Available error codes include standard Presto
error codes such as ``REMOTE_TASK_ERROR``, ``CLUSTER_OUT_OF_MEMORY``.

View and Materialized View Properties
-------------------------------------

``default-view-security-mode``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``DEFINER``, ``INVOKER``
* **Default value:** ``DEFINER``

Sets the default security mode for views and materialized views when the ``SECURITY``
clause is not explicitly specified in ``CREATE VIEW`` or ``CREATE MATERIALIZED VIEW``
statements.

* ``DEFINER``: Views execute with the permissions of the user who created them
* ``INVOKER``: Views execute with the permissions of the user querying them

The corresponding session property is :ref:`admin/properties-session:\`\`default_view_security_mode\`\``.

``experimental.legacy-materialized-views``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Use legacy materialized views implementation. Set to ``false`` to enable materialized
views with security modes (DEFINER and INVOKER), automatic query rewriting, and
freshness tracking.

The corresponding session property is :ref:`admin/properties-session:\`\`legacy_materialized_views\`\``.

.. warning::

    Materialized views are experimental. The SPI and behavior may change in future releases.

``experimental.allow-legacy-materialized-views-toggle``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Allow the ``legacy_materialized_views`` session property to be changed at runtime.
By default, the session property value is locked to the server configuration value
and cannot be changed per-session.

Set this to ``true`` to allow users to toggle between legacy and new materialized
views implementations using the session property. This is intended for testing and
migration purposes only.

.. warning::

    This should only be enabled in non-production environments.

``materialized-view-on-materialized-view-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Allow ``CREATE MATERIALIZED VIEW`` to read from an existing materialized view in the
same catalog when the connector advertises
``SUPPORTS_MATERIALIZED_VIEW_ON_MATERIALIZED_VIEW``.

The corresponding session property is
:ref:`admin/properties-session:\`\`materialized_view_on_materialized_view_enabled\`\``.

``materialized-view-aggregation-merge-strategy-validation-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Validate that aggregates over materialized-view aggregate columns use their registered
merge strategies. Disabling this validation can allow creation of a materialized view
that produces incorrect results.

The corresponding session property is
:ref:`admin/properties-session:\`\`materialized_view_aggregation_merge_strategy_validation_enabled\`\``.

``materialized-view-query-rewrite-cost-based-selection-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable cost-based selection when multiple materialized views are available for query
rewriting. When enabled, the optimizer evaluates all compatible materialized view rewrites
and selects the plan with the lowest estimated cost, instead of using the first compatible
view.

The corresponding session property is
:ref:`admin/properties-session:\`\`materialized_view_query_rewrite_cost_based_selection_enabled\`\``.

``materialized-view-stale-read-behavior``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** ``USE_VIEW_QUERY``

Controls behavior when a materialized view is stale and no per-view staleness config is set.
Valid values are ``FAIL`` (throw an error) or ``USE_VIEW_QUERY`` (query base tables instead).

The corresponding session property is :ref:`admin/properties-session:\`\`materialized_view_stale_read_behavior\`\``.

Grouped Execution Properties
----------------------------

``grouped-execution-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Enables grouped execution for queries on bucketed tables. Grouped execution schedules
operations in lifespans (one per bucket), processing a subset of data at a time to
reduce memory usage.

The corresponding session property is :ref:`admin/properties-session:\`\`grouped_execution\`\``.

``partition-aware-grouped-execution-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled alongside ``grouped-execution-enabled``, schedules each (bucket, partition-values)
pair as a separate lifespan instead of processing all partitions per bucket in a single lifespan.
This reduces per-lifespan hash table size for joins and aggregations on bucketed + partitioned tables.

The feature activates when partition columns appear as equi-join keys or GROUP BY keys, and at
least 2 distinct partition values exist. When not applicable, queries fall back to standard
grouped execution automatically.

The corresponding session property is :ref:`admin/properties-session:\`\`partition_aware_grouped_execution\`\``.

``grouped-execution-when-capable-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

When enabled alongside ``grouped-execution-enabled``, runs grouped execution for *any*
grouped-execution-capable (bucketed) fragment, even when no downstream operator makes grouping
individually beneficial. Normally grouped execution engages only when an operator such as a
colocated join or a final aggregation on the bucket key makes it worthwhile; with this property a
bucketed scan that merely feeds a shuffle (for example a join or aggregation on a non-bucket key),
or a bucketed-to-bucketed table write, also runs one bucket per lifespan. This avoids re-partitioning
data that is already bucketed and bounds per-lifespan memory to a single bucket.

Grouping a capable fragment is always correct, but reading fewer buckets at a time can reduce scan
parallelism, so this is most beneficial for memory- or aggregation-bound workloads and may regress
scan-throughput-bound queries. It is therefore disabled by default.

The corresponding session property is :ref:`admin/properties-session:\`\`grouped_execution_when_capable\`\``.

Cluster Overload Properties
---------------------------

These properties control cluster-overload throttling, which monitors worker CPU and
memory utilization and throttles query admission when the cluster is under heavy load.
Cluster-overload throttling is independent of per-resource-group concurrency, memory,
and CPU limits, which continue to apply regardless of these settings.

``cluster-overload.enable-throttling``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enables cluster-overload throttling. When enabled, the coordinator periodically
checks worker health and prevents new queries from starting when the cluster is
overloaded. When disabled, no overload checks are performed and all queries are
admitted immediately (subject to other admission gates such as resource group limits).

``cluster-overload.overload-policy-type``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``overload_worker_cnt_based_throttling``, ``overload_worker_pct_based_throttling``
* **Default value:** ``overload_worker_cnt_based_throttling``

The policy used to determine whether the cluster is overloaded.
``overload_worker_cnt_based_throttling`` declares the cluster overloaded when the
number of overloaded workers exceeds ``cluster-overload.allowed-overload-workers-cnt``.
``overload_worker_pct_based_throttling`` declares it overloaded when the fraction of
overloaded workers exceeds ``cluster-overload.allowed-overload-workers-pct``.

``cluster-overload.allowed-overload-workers-cnt``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``0``

Maximum number of workers that may be in an overloaded state before the cluster is
considered overloaded. Only used when ``cluster-overload.overload-policy-type`` is set
to ``overload_worker_cnt_based_throttling``.

``cluster-overload.allowed-overload-workers-pct``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``double``
* **Default value:** ``0.01``

Maximum fraction of workers (between 0 and 1) that may be in an overloaded state
before the cluster is considered overloaded. Only used when
``cluster-overload.overload-policy-type`` is set to
``overload_worker_pct_based_throttling``.

``cluster.overload-check-cache-ttl-secs``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Default value:** ``5``

How frequently (in seconds) the coordinator re-evaluates the cluster overload state.
Between checks, the most recently computed state is cached and reused.

``cluster-overload.bypass-resource-groups``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** (empty)

Comma-separated list of fully-qualified resource group ids (dot-separated segments,
such as ``global.admin, global.etl.priority``) that bypass cluster-overload throttling.
Listed groups are still subject to all other admission gates — per-group concurrency,
memory, and CPU limits continue to apply.

A resource group bypasses throttling when it lies on the same root-to-leaf path as any
configured entry: equal to a listed group, an ancestor of one, or a descendant of one.
Sibling groups that do not appear in the list remain throttled. Path-based matching is
required because the admission check runs at every ancestor in the resource group
hierarchy; without it a non-listed ancestor would veto a listed leaf group.

The bypass set is snapshotted at coordinator startup; changes require a coordinator
restart. A ``throttlingBypassCount`` JMX counter on ``ClusterResourceChecker`` tracks
how many times the bypass was applied.

Malformed entries (such as ``global..admin``) cause a startup failure.

Resource Manager Properties
---------------------------

``resource-manager-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Set to true when a resource manager exists in the cluster.

``resource-manager.http-server-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``true``

Controls whether the resource manager's REST server is turned on. This will enable
nodes to communicate with the resource manager using HTTP/S.

``internal-communication.resource-manager-communication-protocol``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Allowed values:** ``THRIFT``, ``HTTP``
* **Default value:** ``THRIFT``

Controls whether the node will communicate with the resource manager using Thrift,
or HTTP/S. HTTPS are supported using the same internal communication HTTPS
configs.

To enable SSL/TLS, see :doc:`/security/internal-communication`.

Presto on Spark Properties
--------------------------

These properties configure :doc:`Presto on Spark </admin/spark>`.

``spark.defer-native-executor-temp-storage``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

On executors that run native execution (``native-execution-enabled=true``), create
each temp storage other than ``local`` on first use instead of at startup. The JVM on
these executors does not run query operators, so it normally never uses a temp
storage and does not pay for creating one, such as a file system client. A Java task
scheduled on such an executor still gets its temp storages, created on demand. Temp
storage configuration is still validated at startup. Drivers, local-mode executors
and Java executors are not affected.

These executors decode the native temp storage handle with
``NativeExecutionTaskFactory.deserializeNativeTempStorageHandle()``, which reads the
``local`` temp storage format. If ``experimental.spiller.spiller-temp-storage`` is
not ``local``, override that method for the configured temp storage; otherwise the
executor fails at startup.

``spark.max-splits-count-per-partition``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``integer``
* **Minimum value:** ``1``
* **Default value:** ``2147483647``

Maximum number of splits assigned to one Spark input partition. The default is
effectively unbounded, so partition contents are bounded by data size alone.

The splits of one partition are serialized into a single task update request. A
partition holding a very large number of splits can produce a request that exceeds
the 2 GB limit of the underlying JSON serializer, which fails the query late in
execution. Splits that are individually small do not approach the data size budget,
so a count bound is the only way to keep such partitions in check. Set this property
when a source table produces very many small splits.

When this limit is reached on every partition and the partition count is already at
``spark.max-spark-input-partition-count-for-auto-tune``, an additional partition is
created rather than overfilling an existing one, so this limit takes precedence over
the partition count ceiling.

The corresponding session property is :ref:`admin/properties-session:\`\`max_splits_count_per_spark_partition\`\``.

``native-execution-compress-task-update-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Compress the task update request that an executor sends to its native (Velox) worker
with zstd, and send it with the ``Content-Encoding: zstd`` header.

The task update request carries every split of the task, and most of each split's
metadata repeats from split to split, so the request compresses well. Without
compression, the executor builds the whole serialized request on its heap and then
copies it into a single array, so a task with many splits needs about twice the
request's size in executor memory. With compression, the request is compressed while
it is serialized, and the uncompressed request is never held in memory.

The native worker must support compressed task update requests. A worker that does not
fails every task.

The corresponding session property is :ref:`admin/properties-session:\`\`native_execution_compress_task_update_enabled\`\``.

Driver-side Metadata Sidecar Properties
---------------------------------------

When :doc:`Presto on Spark </admin/spark>` runs on a native (Velox) execution engine,
the driver can optionally launch a short-lived ``presto_server`` sidecar at bootstrap
to register native-only functions into ``FunctionAndTypeManager`` before planning
(analogous to :doc:`/plugin/native-sidecar-plugin` on the coordinator). The
sidecar is shut down before query execution and is **disabled by default**.

``built-in-sidecar-functions-enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enables the bootstrap step that fetches native function metadata and registers it
into ``FunctionAndTypeManager``. Must be paired with ``metadata-sidecar.enabled``.

``metadata-sidecar.enabled``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enables the driver-side sidecar lifecycle.

``metadata-sidecar.executable-path``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** (unset)

Absolute path to the ``presto_server`` binary on the driver host. Required when
``metadata-sidecar.enabled=true`` unless a custom ``SidecarBinaryLocator`` binding
is provided.

``metadata-sidecar.program-arguments``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** (empty)

Extra whitespace-separated arguments for the sidecar binary. ``--etc_dir`` is always
added automatically.

``metadata-sidecar.startup-timeout``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``duration``
* **Default value:** ``2m``

Maximum wait for the sidecar to become reachable on its HTTP port before bootstrap
fails.

``metadata-sidecar.storage-oncall-name``, ``metadata-sidecar.storage-user-name``, ``metadata-sidecar.storage-service-name``
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

* **Type:** ``string``
* **Default value:** (empty)

Optional values written into the sidecar's ``config.properties`` to satisfy
required-property checks in deployment-specific native worker initialization paths.
Leave unset if not required by your deployment.

Geometry Properties
-------------------

``legacy-st-equals``
^^^^^^^^^^^^^^^^^^^^

* **Type:** ``boolean``
* **Default value:** ``false``

Enable legacy behavior for the ``ST_Equals`` geospatial function.
See ``ST_Equals`` in :ref:`functions/geospatial:Relationship Tests` for details on the behavior differences.

The corresponding session property is :ref:`admin/properties-session:\`\`legacy_st_equals\`\``.
