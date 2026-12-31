==============
Hive Connector
==============

.. contents::
    :local:
    :backlinks: none
    :depth: 1

Overview
--------

The Hive connector allows querying data stored in a Hive
data warehouse. Hive is a combination of three components:

* Data files in varying formats that are typically stored in the
  Hadoop Distributed File System (HDFS) or in Amazon S3.
* Metadata about how the data files are mapped to schemas and tables.
  This metadata is stored in a database such as MySQL and is accessed
  by using the Hive metastore service.
* A query language called HiveQL. This query language is executed
  on a distributed computing framework such as MapReduce or Tez.

Presto only uses the first two components: the data and the metadata.
It does not use HiveQL or any part of Hive's execution environment.

Supported File Types
--------------------

The following file types are supported for the Hive connector:

* ORC
* Parquet
* Avro
* RCFile
* SequenceFile
* JSON
* Text


Hive Metastore
--------------

The Hive Metastore is a central metadata repository that the Hive connector uses to access table definitions, partition information, 
and other structural details about your Hive tables.

The Hive Metastore:

* Stores metadata about tables, columns, partitions, and storage locations
* Enables schema-on-read functionality
* Supports multiple metastore backends (Apache Hive Metastore Service, AWS Glue)

See the `Metastore <https://hive.apache.org/development/desingdocs/design/#metastore>`_ design documentation for more details.


Additional Resources for Metastore Configuration
------------------------------------------------

* `Metastore Configuration Properties`_ 
* `How to invalidate metastore cache?`_
* :ref:`installation/deployment:File-Based Metastore`
* :doc:`/connector/hive-security`
* `AWS Glue Catalog Configuration Properties`_

Additional authentication-related configuration properties are covered in
:ref:`connector/hive-security:Hive Metastore Authentication` and
:ref:`connector/hive-security:HDFS Authentication`.



Configuration
-------------

The Hive connector supports Apache Hadoop 2.x and derivative distributions
including Cloudera CDH 5 and Hortonworks Data Platform (HDP).

Create ``etc/catalog/hive.properties`` with the following contents
to mount the ``hive-hadoop2`` connector as the ``hive`` catalog,
replacing ``example.net:9083`` with the correct host and port
for your Hive metastore Thrift service:

.. code-block:: none

    connector.name=hive-hadoop2
    hive.metastore.uri=thrift://example.net:9083

Multiple Hive Clusters
^^^^^^^^^^^^^^^^^^^^^^

You can have as many catalogs as you need, so if you have additional
Hive clusters, simply add another properties file to ``etc/catalog``
with a different name (making sure it ends in ``.properties``). For
example, if you name the property file ``sales.properties``, Presto
will create a catalog named ``sales`` using the configured connector.

HDFS Configuration
^^^^^^^^^^^^^^^^^^

For basic setups, Presto configures the HDFS client automatically and
does not require any configuration files. In some cases, such as when using
federated HDFS or NameNode high availability, it is necessary to specify
additional HDFS client options in order to access your HDFS cluster. To do so,
add the ``hive.config.resources`` property to reference your HDFS config files:

.. code-block:: none

    hive.config.resources=/etc/hadoop/conf/core-site.xml,/etc/hadoop/conf/hdfs-site.xml

Only specify additional configuration files if necessary for your setup.
We also recommend reducing the configuration files to have the minimum
set of required properties, as additional properties may cause problems.

The configuration files must exist on all Presto nodes. If you are
referencing existing Hadoop config files, make sure to copy them to
any Presto nodes that are not running Hadoop.

HDFS Username
^^^^^^^^^^^^^

When not using Kerberos with HDFS, Presto will access HDFS using the
OS user of the Presto process. For example, if Presto is running as
``nobody``, it will access HDFS as ``nobody``. You can override this
username by setting the ``HADOOP_USER_NAME`` system property in the
Presto :ref:`installation/deployment:JVM Config`, replacing ``hdfs_user`` with the
appropriate username:

.. code-block:: none

    -DHADOOP_USER_NAME=hdfs_user

Accessing Hadoop clusters protected with Kerberos authentication
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Kerberos authentication is supported for both HDFS and the Hive metastore.
However, Kerberos authentication by ticket cache is not yet supported.

For authentication-related configuration of the Hive Metastore Thrift service and HDFS,
see :doc:`/connector/hive-security`.

File-Based Metastore
^^^^^^^^^^^^^^^^^^^^

For testing or development purposes, this connector can be configured to use a local 
filesystem directory as a Hive Metastore. See :ref:`installation/deployment:File-Based Metastore`.  

Hive Configuration Properties
-----------------------------

======================================================== ============================================================ ============
Property Name                                            Description                                                  Default
======================================================== ============================================================ ============
``hive.metastore.uri``                                   The URI(s) of the Hive metastore to connect to using the
                                                         Thrift protocol. If multiple URIs are provided, the first
                                                         URI is used by default and the rest of the URIs are
                                                         fallback metastores. This property is required.
                                                         Example: ``thrift://192.0.2.3:9083`` or
                                                         ``thrift://192.0.2.3:9083,thrift://192.0.2.4:9083``

``hive.metastore.username``                              The username Presto will use to access the Hive metastore.

``hive.config.resources``                                An optional comma-separated list of HDFS
                                                         configuration files. These files must exist on the
                                                         machines running Presto. Only specify this if
                                                         absolutely necessary to access HDFS.
                                                         Example: ``/etc/hdfs-site.xml``

``hive.storage-format``                                  The default file format used when creating new tables. The   ``ORC``
                                                         available values are ``ORC``, ``PARQUET``, ``AVRO``,
                                                         ``RCBINARY``, ``RCTEXT``, ``SEQUENCEFILE``, ``JSON``,
                                                         and ``TEXTFILE``.

``hive.compression-codec``                               The compression codec to use when writing files. The         ``GZIP``
                                                         available values are ``NONE``, ``SNAPPY``, ``GZIP``,
                                                         ``LZ4``, and ``ZSTD``.
                                                         
                                                         Note: ``LZ4`` is only available when
                                                         ``hive.storage-format=ORC``. ``ZSTD`` is available
                                                         for both ``ORC`` and ``PARQUET`` formats.

``hive.force-local-scheduling``                          Force splits to be scheduled on the same node as the Hadoop  ``false``
                                                         DataNode process serving the split data. This is useful for
                                                         installations where Presto is collocated with every
                                                         DataNode.

``hive.order-based-execution-enabled``                   Enable order-based execution. When enabled, Hive files       ``false``
                                                         become non-splittable and the table ordering properties
                                                         would be exposed to plan optimizer.

``hive.respect-table-format``                            Should new partitions be written using the existing table    ``true``
                                                         format or the default Presto format?

``hive.immutable-partitions``                            Can new data be inserted into existing partitions?           ``false``

``hive.create-empty-bucket-files``                       Should empty files be created for buckets that have no data? ``true``

``hive.max-partitions-per-writers``                      Maximum number of partitions per writer.                     100

``hive.max-partitions-per-scan``                         Maximum number of partitions for a single table scan.        100,000

``hive.dynamic-split-sizes-enabled``                     Enable dynamic sizing of splits based on data scanned by     ``false``
                                                         the query.

``hive.non-managed-table-writes-enabled``                Enable writes to non-managed (external) Hive tables.         ``false``

``hive.non-managed-table-creates-enabled``               Enable creating non-managed (external) Hive tables.          ``true``

``hive.collect-column-statistics-on-write``              Enables automatic column level statistics collection         ``false``
                                                         on write. See `Table Statistics <#table-statistics>`__ for
                                                         details.

``hive.s3select-pushdown.enabled``                       Enable query pushdown to AWS S3 Select service.              ``false``

``hive.s3select-pushdown.max-connections``               Maximum number of simultaneously open connections to S3 for    500
                                                         S3SelectPushdown.

``hive.metastore.load-balancing-enabled``                Enable load balancing between multiple Metastore instances    ``false``

``hive.skip-empty-files``                                Enable skipping empty files. Otherwise, it will produce an   ``false``
                                                         error iterating through empty files.

``hive.file-status-cache.max-retained-size``             Maximum size in bytes of the directory listing cache          ``0KB``

``hive.metastore.catalog.name``                          Specifies the catalog name to be passed to the metastore.

``hive.experimental.symlink.optimized-reader.enabled``   Experimental: Enable optimized SymlinkTextInputFormat reader ``true``

``hive.copy-on-first-write-configuration-enabled``       Optimize the number of configuration copies by enabling       ``false``
                                                         copy-on-write technique.

                                                         CopyOnFirstWriteConfiguration acts as a wrapper around the
                                                         standard Hadoop Configuration object, extending its
                                                         behaviour by introducing an additional layer of
                                                         indirection. However, many third-party libraries that
                                                         integrate with Presto rely directly on the Configuration
                                                         copy `constructor`_. Since this constructor does not
                                                         recognise or account for the wrapped nature of
                                                         CopyOnFirstWriteConfiguration, it can result in silent
                                                         failures where critical configuration properties are not
                                                         correctly propagated.
                                                         
 ``hive.orc.use-column-names``                           Enable accessing ORC columns by name in the ORC file         ``false``
                                                         metadata, instead of their ordinal position. Also toggleable 
                                                         through the ``hive.orc_use_column_names`` session property.

``hive.read-null-for-out-of-bounds-timestamp``           Read an ORC or DWRF timestamp that falls outside the         ``false``
                                                         supported range as ``NULL`` instead of failing the query.
                                                         Also toggleable through the
                                                         ``orc_use_column_names``                                 Enable accessing ORC columns by name in the
                                                         ORC file metadata, instead of their ordinal
                                                         position. The default is set by the
                                                         ``hive.orc.use-column-names`` configuration
                                                         property.                                                    ``false``
``parquet_use_column_names``                             Enable accessing Parquet columns by name in the
                                                         Parquet file metadata, instead of their ordinal
                                                         position. The default is set by the
                                                         ``hive.parquet.use-column-names`` configuration
                                                         property.                                                    ``false``
``parquet_writer_version``                               Parquet writer version. Supported values are
                                                         ``PARQUET_1_0`` and ``PARQUET_2_0``. The default
                                                         is set by the ``hive.parquet.writer.version``
                                                         configuration property.                                      ``PARQUET_1_0``
``quick_stats_enabled``                                  Enable quick stats for Hive tables. See
                                                         `Table Statistics`_ for details.                             ``false``
``quick_stats_estimate_ndv_stat``                        Estimate the number of distinct values (NDV)
                                                         statistic in quick stats. Only applicable when
                                                         ``quick_stats_enabled`` is enabled.                          ``false``
``quick_stats_inline_build_timeout``                     Timeout for building quick stats inline during
                                                         query planning. Only applicable when
                                                         ``quick_stats_enabled`` is enabled.                          ``60s``
``read_null_for_out_of_bounds_timestamp`` session property.

                                                         Only enable this to recover data from files that would
                                                         otherwise be unreadable. Column statistics still describe
                                                         such a value as non-null, so statistics-based pruning can
                                                         skip a stripe or row group that would now return ``NULL``.
                                                         Not supported by native execution.
``s3_select_pushdown_enabled``                            Enable S3 Select pushdown. See
                                                         `S3 Select Pushdown`_ for details.                           ``false``

``hive.parquet.use-column-names``                        Enable accessing Parquet columns by name in the Parquet      ``false``
                                                         file metadata, instead of their ordinal position. Also
                                                         toggleable through the ``parquet_use_column_names``
                                                         session property. Required when reading partitioned Hudi 1.x
                                                         tables through the Hive connector, see the warning below.
======================================================== ============================================================ ============

.. _constructor: https://github.com/apache/hadoop/blob/02a9190af5f8264e25966a80c8f9ea9bb6677899/hadoop-common-project/hadoop-common/src/main/java/org/apache/hadoop/conf/Configuration.java#L844-L875

.. warning::

    Reading partitioned Hudi 1.x tables through the Hive connector requires
    ``hive.parquet.use-column-names=true`` to be set in the catalog properties file (or
    ``parquet_use_column_names=true`` as a session property). Hudi 1.x writes Parquet files in
    its internal Hudi schema column order, which may differ from the Hive metastore column order.
    Without name-based column resolution, columns are matched positionally and queries on
    partitioned tables may return incorrect data.

Hive Session Properties
-----------------------

======================================================== ============================================================ ============
Property Name                                            Description                                                  Default
======================================================== ============================================================ ============
``collect_column_statistics_on_write``                   Enable automatic column level statistics
                                                         collection on write. The default is set by
                                                         the ``hive.collect-column-statistics-on-write``
                                                         configuration property. See `Table Statistics`_
                                                         for details.                                                 ``false``
``native_max_target_file_size``                          Native Execution only. Maximum target file size. When a      ``0B``
                                                         file exceeds this size during writing, the writer will
                                                         close the current file and start writing to a new file.
                                                         Zero means no limit.

``orc_use_column_names``                                 Enable accessing ORC columns by name in the
                                                         ORC file metadata, instead of their ordinal
                                                         position. The default is set by the
                                                         ``hive.orc.use-column-names`` configuration
                                                         property.                                                    ``false``
``parquet_use_column_names``                             Enable accessing Parquet columns by name in the
                                                         Parquet file metadata, instead of their ordinal
                                                         position. The default is set by the
                                                         ``hive.parquet.use-column-names`` configuration
                                                         property.                                                    ``false``
``parquet_writer_version``                               Parquet writer version. Supported values are
                                                         ``PARQUET_1_0`` and ``PARQUET_2_0``. The default
                                                         is set by the ``hive.parquet.writer.version``
                                                         configuration property.                                      ``PARQUET_1_0``
``quick_stats_enabled``                                  Enable quick stats for Hive tables. See
                                                         `Table Statistics`_ for details.                             ``false``
``quick_stats_estimate_ndv_stat``                        Estimate the number of distinct values (NDV)
                                                         statistic in quick stats. Only applicable when
                                                         ``quick_stats_enabled`` is enabled.                          ``false``
``quick_stats_inline_build_timeout``                     Timeout for building quick stats inline during
                                                         query planning. Only applicable when
                                                         ``quick_stats_enabled`` is enabled.                          ``60s``
``read_null_for_out_of_bounds_timestamp``                Read an ORC or DWRF timestamp that falls outside the         ``false``
                                                         supported range as ``NULL`` instead of failing the query.
                                                         The default is set by the
                                                         ``hive.read-null-for-out-of-bounds-timestamp``
                                                         configuration property, which also describes caveats.
                                                         Not supported by native execution.
``s3_select_pushdown_enabled``                            Enable S3 Select pushdown. See
                                                         `S3 Select Pushdown`_ for details.                           ``false``
======================================================== ============================================================ ============

Avro Configuration Properties
-----------------------------

When querying or creating Avro-formatted tables with the Hive connector, you may need to supply or override the Avro schema. In addition, Hive Metastore, especially Hive 3.x, must be configured to read storage schemas for Avro tables.

Avro Table Properties
^^^^^^^^^^^^^^^^^^^^^

These properties can be used when creating or querying Avro tables in Presto:

======================================================== ============================================================================== ======================================================================================
Property Name                                            Description                                                                    Default
======================================================== ============================================================================== ======================================================================================
``avro_schema_url``                                      URL or path (HDFS, S3, HTTP, or others) to the Avro schema file for             None (must be specified if Metastore does not provide or you need to
                                                         reading an Avro-formatted table. If specified, Presto will fetch                override schema)
                                                         and use this schema instead of relying on any schema in the
                                                         Metastore.

``skip_header_line_count``                               Number of header lines to skip when reading CSV or TEXTFILE tables.             None (ignored if not set). Must be non-negative. Only valid for
                                                         When set to ``1``, a header row will be written when creating new               CSV and TEXTFILE formats. Values greater than ``1`` are not
                                                         CSV or TEXTFILE tables.                                                         supported for ``CREATE TABLE AS`` or ``INSERT`` operations.

``skip_footer_line_count``                               Number of footer lines to skip when reading CSV or TEXTFILE tables.             None (ignored if not set). Must be non-negative. Only valid for
                                                         Cannot be used when inserting into a table.                                     CSV and TEXTFILE formats. This property is not
                                                                                                                                         supported for ``CREATE TABLE AS`` or ``INSERT`` operations.
======================================================== ============================================================================== ======================================================================================

Hive Metastore Configuration for Avro
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To support Avro tables with schema properties when using Hive 3.x, you must configure the Hive Metastore service:

Add the ``metastore.storage.schema.reader.impl`` property to ``hive-site.xml`` where the metastore service is running:

.. code-block:: xml

    <property>
      <name>metastore.storage.schema.reader.impl</name>
      <value>org.apache.hadoop.hive.metastore.SerDeStorageSchemaReader</value>
    </property>

You must restart the metastore service for this configuration to take effect. This setting allows the metastore to read storage schemas for Avro tables and avoids ``Storage schema reading not supported`` errors.

Textfile Configuration Properties
---------------------------------

Textfile Table Properties
^^^^^^^^^^^^^^^^^^^^^^^^^

These properties can be used when creating TEXTFILE tables in Presto:

======================================================== ============================================================================== =============================
Property Name                                            Description                                                                    Default
======================================================== ============================================================================== =============================
``textfile_field_delim``                                 A custom single-character delimiter to separate fields.                        NONE

``textfile_escape_delim``                                A custom single-character delimiter to escape characters.                      NONE

``textfile_collection_delim``                            A custom single-character delimiter to separate collection elements.           NONE

``textfile_mapkey_delim``                                A custom single-character delimiter to separate map keys.                      NONE

======================================================== ============================================================================== =============================

These properties are mapped to the corresponding properties in Hive ``LazySerDeParameters`` during serialization and
follow the same behaviors with ``LazySimpleSerDe``.
If they are not defined, the Hive defaults are used, which are typically ``\001`` for field delimiter, ``\002`` for
collection delimiter, ``\003`` for map key delimiter, and escape character is disabled.

Metastore Configuration Properties
----------------------------------

The required Hive metastore can be configured with a number of properties.

======================================================== ============================================================= ============
Property Name                                                         Description                                       Default
======================================================== ============================================================= ============
``hive.metastore-timeout``                               Timeout for Hive metastore requests.                           ``10s``

``hive.metastore.cache.enabled-caches``                  Comma-separated list of metastore cache types to enable.        NONE
                                                         The value should be a valid <CACHE_TYPE>.

``hive.metastore.cache.disabled-caches``                 Comma-separated list of metastore cache types to disable.       NONE
                                                         The value should be a valid <CACHE_TYPE>.

``hive.metastore.cache.ttl.default``                     Duration how long cached metastore data should be considered   ``0s``
                                                         valid.

``hive.metastore.cache.ttl-by-type``                     Per-cache time-to-live (TTL) overrides for Hive metastore       NONE
                                                         caches. The value is a comma-separated list of
                                                         <CACHE_TYPE>:<DURATION> pairs.

``hive.metastore-cache-maximum-size``                    Hive metastore cache maximum size.                              10000

``hive.metastore.cache.refresh-interval.default``        Asynchronously refresh cached metastore data after access      ``0s``
                                                         if it is older than this but is not yet expired, allowing
                                                         subsequent accesses to see fresh data.

``hive.metastore.cache.refresh-interval-by-type``        Per-cache refresh interval overrides for Hive metastore         NONE
                                                         caches. The value is a comma-separated list of
                                                         <CACHE_TYPE>:<DURATION> pairs.

``hive.metastore-refresh-max-threads``                   Maximum threads used to refresh cached metastore data.          100

``hive.invalidate-metastore-cache-procedure-enabled``    When enabled, users will be able to invalidate metastore        false
                                                         cache on demand.

``hive.metastore.thrift.client.tls.enabled``             Whether TLS security is enabled.                                false

``hive.metastore.thrift.client.tls.keystore-path``       Path to the PEM or JKS key store.                               NONE

``hive.metastore.thrift.client.tls.keystore-password``   Password for the key store.                                     NONE

``hive.metastore.thrift.client.tls.truststore-path``     Path to the PEM or JKS trust store.                             NONE

``hive.metastore.thrift.client.tls.truststore-password`` Password for the trust store.                                   NONE

======================================================== ============================================================= ============

.. note::

  The supported values for ``CACHE_TYPE`` when enabling Hive Metastore Cache are:

  * ``ALL``: Represents all supported Hive metastore cache types.
  * ``DATABASE``: Caches metadata for individual Hive databases.
  * ``DATABASE_NAMES``: Caches the list of all database names in the metastore.
  * ``TABLE``: Caches metadata for individual Hive tables.
  * ``TABLE_NAMES``: Caches the list of table names within a database.
  * ``TABLE_STATISTICS``: Caches column-level statistics for Hive tables.
  * ``TABLE_CONSTRAINTS``: Caches table constraint metadata such as primary and unique keys.
  * ``PARTITION``: Caches metadata for individual Hive partitions.
  * ``PARTITION_STATISTICS``: Caches column-level statistics for individual partitions.
  * ``PARTITION_FILTER``: Caches partition name lookups based on partition filter predicates.
  * ``PARTITION_NAMES``: Caches the list of partition names for a table.
  * ``VIEW_NAMES``: Caches the list of view names within a database.
  * ``TABLE_PRIVILEGES``: Caches table-level privilege information for users and roles.
  * ``ROLES``: Caches the list of available Hive roles.
  * ``ROLE_GRANTS``: Caches role grant mappings for principals.

Metastore Cache Metrics
-----------------------

The Hive connector uses in-memory caching to reduce load on the Hive metastore and improve query performance. 
The connector maintains 14 distinct caches, each optimized for specific types of metadata. All caches expose 
JMX metrics that provide visibility into cache performance, helping you monitor efficiency, tune cache 
configurations, and troubleshoot performance issues.

Metric Types
^^^^^^^^^^^^

Each cache exposes four types of metrics:

* **hit** - Number of successful cache lookups (metadata found in cache)
* **miss** - Number of cache misses requiring metastore access
* **eviction** - Number of entries evicted from cache due to size limits or TTL expiration
* **size** - Current number of entries stored in the cache

JMX Metric Naming Convention
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

All cache metrics can be queried from the following JMX table:

.. code-block:: sql

    SELECT <metricname> FROM jmx.current."com.facebook.presto.hive.metastore:name=<catalogname>,type=metastorecachestatscache"

Where:

* ``<catalogname>`` is the catalog name
* ``<metricname>`` is the cache metric name


Each of the 14 caches exposes 4 metrics (``hit``, ``miss``, ``eviction``, ``size``) following the pattern ``<cachename><metrictype>``:

Available Metrics
^^^^^^^^^^^^^^^^^

The following table lists the available cache metrics.

================================ ========================================
Cache Name                       Example Metric
================================ ========================================
``databasecache``                ``databasecachehit``
``databasenamescache``           ``databasenamescachehit``
``tablecache``                   ``tablecachehit``
``tablenamescache``              ``tablenamescachehit``
``tablestatisticscache``         ``tablestatisticscachehit``
``tableconstraintscache``        ``tableconstraintscachehit``
``partitioncache``               ``partitioncachehit``
``partitionfiltercache``         ``partitionfiltercachehit``
``partitionnamescache``          ``partitionnamescachehit``
``partitionstatisticscache``     ``partitionstatisticscachehit``
``viewnamescache``               ``viewnamescachehit``
``tableprivilegescache``         ``tableprivilegescachehit``
``rolescache``                   ``rolescachehit``
``rolegrantscache``              ``rolegrantscachehit``
================================ ========================================

**Example:**

.. code-block:: sql

    SELECT databasecachehit, tablecachehit, partitionfiltercachehit FROM jmx.current."com.facebook.presto.hive.metastore:name=<catalogname>,type=metastorecachestatscache"

For cache invalidation procedures, see `Invalidate Metastore Cache`_.

.. note::

    All 14 caches are enabled by default when metastore caching is configured. Metrics are automatically 
    exposed through JMX without additional configuration.

AWS Glue Catalog Configuration Properties
-----------------------------------------

==================================================== ============================================================
Property Name                                        Description
==================================================== ============================================================
``hive.metastore.glue.region``                       AWS region of the Glue Catalog. This is required when not
                                                     running in EC2, or when the catalog is in a different region.
                                                     Example: ``us-east-1``

``hive.metastore.glue.pin-client-to-current-region`` Pin Glue requests to the same region as the EC2 instance
                                                     where Presto is running (defaults to ``false``).

``hive.metastore.glue.max-connections``              Max number of concurrent connections to Glue
                                                     (defaults to ``5``).

``hive.metastore.glue.max-error-retries``            Maximum number of error retries for the Glue client,
                                                     defaults to ``10``.

``hive.metastore.glue.default-warehouse-dir``        Hive Glue metastore default warehouse directory

``hive.metastore.glue.aws-access-key``               AWS access key to use to connect to the Glue Catalog. If
                                                     specified along with ``hive.metastore.glue.aws-secret-key``,
                                                     this parameter takes precedence over
                                                     ``hive.metastore.glue.iam-role``.

``hive.metastore.glue.aws-secret-key``               AWS secret key to use to connect to the Glue Catalog. If
                                                     specified along with ``hive.metastore.glue.aws-access-key``,
                                                     this parameter takes precedence over
                                                     ``hive.metastore.glue.iam-role``.

``hive.metastore.glue.catalogid``                    The ID of the Glue Catalog in which the metadata database
                                                     resides.

``hive.metastore.glue.endpoint-url``                 Glue API endpoint URL (optional).
                                                     Example: ``https://glue.us-east-1.amazonaws.com``

``hive.metastore.glue.partitions-segments``          Number of segments for partitioned Glue tables.

``hive.metastore.glue.get-partition-threads``        Number of threads for parallel partition fetches from Glue.

``hive.metastore.glue.iam-role``                     ARN of an IAM role to assume when connecting to the Glue
                                                     Catalog.

``hive.metastore.glue.column-statistics-enabled``    Enable use of column statistics on Glue Metastore

``hive.metastore.glue.read-statistics-threads``      Number of threads for parallel statistics reads from Glue

``hive.metastore.glue.write-statistics-threads``     Number of threads for parallel statistics writes to Glue
==================================================== ============================================================

.. _s3selectpushdown:

Amazon S3 Configuration
-----------------------

The Hive Connector can read and write tables that are stored in S3.
This is accomplished by having a table or database location that
uses an S3 prefix rather than an HDFS prefix.

Presto uses its own S3 filesystem for the URI prefixes
``s3://``, ``s3n://`` and  ``s3a://``.

S3 Configuration Properties
^^^^^^^^^^^^^^^^^^^^^^^^^^^

============================================ =================================================================
Property Name                                Description
============================================ =================================================================
``hive.s3.use-instance-credentials``         Use the EC2 metadata service to retrieve API credentials
                                             (defaults to ``false``). This works with IAM roles in EC2.

                                              **Note:** This property is deprecated.

``hive.s3.aws-access-key``                   Default AWS access key to use.

``hive.s3.aws-secret-key``                   Default AWS secret key to use.

``hive.s3.iam-role``                         IAM role to assume.

``hive.s3.endpoint``                         The S3 storage endpoint server. This can be used to
                                             connect to an S3-compatible storage system instead
                                             of AWS. When using v4 signatures, it is recommended to
                                             set this to the AWS region-specific endpoint
                                             (for example, ``http[s]://<bucket>.s3-<AWS-region>.amazonaws.com``).

``hive.s3.storage-class``                    The S3 storage class to use when writing the data. Currently only
                                             ``STANDARD`` and ``INTELLIGENT_TIERING`` storage classes are supported.
                                             Default storage class is ``STANDARD``

``hive.s3.signer-type``                      Specify a different signer type for S3-compatible storage.
                                             Example: ``S3SignerType`` for v2 signer type

``hive.s3.path-style-access``                Use path-style access for all requests to the S3-compatible storage.
                                             This is for S3-compatible storage that doesn't support virtual-hosted-style access.
                                             (defaults to ``false``)

``hive.s3.staging-directory``                Local staging directory for data written to S3.
                                             This defaults to the Java temporary directory specified
                                             by the JVM system property ``java.io.tmpdir``.

``hive.s3.pin-client-to-current-region``     Pin S3 requests to the same region as the EC2
                                             instance where Presto is running (defaults to ``false``).

``hive.s3.ssl.enabled``                      Use HTTPS to communicate with the S3 API (defaults to ``true``).

``hive.s3.sse.enabled``                      Use S3 server-side encryption (defaults to ``false``).

``hive.s3.sse.type``                         The type of key management for S3 server-side encryption.
                                             Use ``S3`` for S3 managed or ``KMS`` for KMS-managed keys
                                             (defaults to ``S3``).

``hive.s3.sse.kms-key-id``                   The KMS Key ID to use for S3 server-side encryption with
                                             KMS-managed keys. If not set, the default key is used.

``hive.s3.kms-key-id``                       If set, use S3 client-side encryption and use the AWS
                                             KMS to store encryption keys and use the value of
                                             this property as the KMS Key ID for newly created
                                             objects.

``hive.s3.encryption-materials-provider``    If set, use S3 client-side encryption and use the
                                             value of this property as the fully qualified name of
                                             a Java class which implements the AWS SDK's
                                             ``EncryptionMaterialsProvider`` interface.   If the
                                             class also implements ``Configurable`` from the Hadoop
                                             API, the Hadoop configuration will be passed in after
                                             the object has been created.

``hive.s3.upload-acl-type``                  Canned ACL to use while uploading files to S3 (defaults
                                             to ``Private``).
``hive.s3.skip-glacier-objects``             Ignore Glacier objects rather than failing the query. This
                                             will skip data that may be expected to be part of the table
                                             or partition. Defaults to ``false``.

``hive.s3.web.identity.auth.enabled``        Enables Web Identity authentication for S3 access. Requires
                                             ``hive.s3.iam-role`` to be specified. Additionally, ensure that
                                             the environment variables ``AWS_WEB_IDENTITY_TOKEN_FILE`` and
                                             ``AWS_REGION`` are set for proper authentication. Since this
                                             implementation uses AWS SDK 1.x, setting these environment
                                             variables is necessary.
============================================ =================================================================

S3 Credentials
^^^^^^^^^^^^^^

If you are running Presto on Amazon EC2 using EMR or another facility,
it is recommended that you use IAM Roles for EC2 to govern access to S3. To enable this,
your EC2 instances will need to be assigned an IAM Role which grants appropriate
access to the data stored in the S3 bucket(s) you wish to use. It's also possible
to configure an IAM role with ``hive.s3.iam-role`` that will be assumed for accessing
any S3 bucket. This is much cleaner than setting AWS access and secret keys in the
``hive.s3.aws-access-key`` and ``hive.s3.aws-secret-key`` settings, and also allows
EC2 to automatically rotate credentials on a regular basis without any additional
work on your part.

After the introduction of DefaultAWSCredentialsProviderChain, if neither IAM role nor
IAM credentials are configured, instance credentials will be used as they are the last item
in the DefaultAWSCredentialsProviderChain.

Custom S3 Credentials Provider
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

You can configure a custom S3 credentials provider by setting the Hadoop
configuration property ``presto.s3.credentials-provider`` to be the
fully qualified class name of a custom AWS credentials provider
implementation. This class must implement the
`AWSCredentialsProvider <http://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/auth/AWSCredentialsProvider.html>`_
interface and provide a two-argument constructor that takes a
``java.net.URI`` and a Hadoop ``org.apache.hadoop.conf.Configuration``
as arguments. A custom credentials provider can be used to provide
temporary credentials from STS (using ``STSSessionCredentialsProvider``),
IAM role-based credentials (using ``STSAssumeRoleSessionCredentialsProvider``),
or credentials for a specific use case (such as bucket/user specific credentials).
This Hadoop configuration property must be set in the Hadoop configuration
files referenced by the ``hive.config.resources`` Hive connector property.

AWS Security Mapping
^^^^^^^^^^^^^^^^^^^^

Presto supports flexible mapping for AWS Lake Formation and AWS S3 API calls, allowing for separate
credentials or IAM roles for specific users.

The mappings can be of two types: ``S3`` or ``LAKEFORMATION``.

The mapping entries are processed in the order listed in the configuration
file. More specific mappings should be specified before less specific mappings.
You can set default configuration by not including any match criteria for the last
entry in the list.

Each mapping entry when mapping type is ``S3`` may specify one match criteria. Available match criteria:

* ``user``: Regular expression to match against username. Example: ``alice|bob``

The mapping must provide one or more configuration settings:

* ``accessKey`` and ``secretKey``: AWS access key and secret key. This overrides
  any globally configured credentials, such as access key or instance credentials.

* ``iamRole``: IAM role to use. This overrides any globally configured IAM role.

Example JSON configuration file for s3:

.. code-block:: json

    {
      "mappings": [
        {
          "user": "admin",
          "accessKey": "AKIAxxxaccess",
          "secretKey": "iXbXxxxsecret"
        },
        {
          "user": "analyst|scientist",
          "iamRole": "arn:aws:iam::123456789101:role/analyst_and_scientist_role"
        },
        {
          "iamRole": "arn:aws:iam::123456789101:role/default"
        }
      ]
    }

Each mapping entry when mapping type is ``LAKEFORMATION`` may specify one match criteria. Available match criteria:

* ``user``: Regular expression to match against username. Example: ``alice|bob``

The mapping must provide one configuration setting:

* ``iamRole``: IAM role to use. This overrides any globally configured IAM role.

Example JSON configuration file for lakeformation:

.. code-block:: json

    {
      "mappings": [
        {
          "user": "admin",
          "iamRole": "arn:aws:iam::123456789101:role/admin_role"
        },
        {
          "user": "analyst",
          "iamRole": "arn:aws:iam::123456789101:role/analyst_role"
        },
        {
          "iamRole": "arn:aws:iam::123456789101:role/default_role"
        }
      ]
    }

======================================================= =================================================================
Property Name                                           Description
======================================================= =================================================================
``hive.aws.security-mapping.type``                      AWS Security Mapping Type. Possible values: S3 or LAKEFORMATION

``hive.aws.security-mapping.config-file``               JSON configuration file containing AWS IAM Security mappings

``hive.aws.security-mapping.refresh-period``            Time interval after which AWS IAM security mapping configuration
                                                        will be refreshed
======================================================= =================================================================

Tuning Properties
^^^^^^^^^^^^^^^^^

The following tuning properties affect the behavior of the client
used by the Presto S3 filesystem when communicating with S3.
Most of these parameters affect settings on the ``ClientConfiguration``
object associated with the ``AmazonS3Client``.

===================================== =========================================================== ===============
Property Name                         Description                                                 Default
===================================== =========================================================== ===============
``hive.s3.max-error-retries``         Maximum number of error retries, set on the S3 client.      ``10``

``hive.s3.max-client-retries``        Maximum number of read attempts to retry.                   ``5``

``hive.s3.max-backoff-time``          Use exponential backoff starting at 1 second up to          ``10 minutes``
                                      this maximum value when communicating with S3.

``hive.s3.max-retry-time``            Maximum time to retry communicating with S3.                ``10 minutes``

``hive.s3.connect-timeout``           TCP connect timeout.                                        ``5 seconds``

``hive.s3.socket-timeout``            TCP socket read timeout.                                    ``5 seconds``

``hive.s3.max-connections``           Maximum number of simultaneous open connections to S3.      ``500``

``hive.s3.multipart.min-file-size``   Minimum file size before multi-part upload to S3 is used.   ``16 MB``

``hive.s3.multipart.min-part-size``   Minimum multi-part upload part size.                        ``5 MB``
===================================== =========================================================== ===============

S3 Data Encryption
^^^^^^^^^^^^^^^^^^

Presto supports reading and writing encrypted data in S3 using both
server-side encryption with S3 managed keys and client-side encryption using
either the Amazon KMS or a software plugin to manage AES encryption keys.

With `S3 server-side encryption <http://docs.aws.amazon.com/AmazonS3/latest/dev/serv-side-encryption.html>`_,
(called *SSE-S3* in the Amazon documentation) the S3 infrastructure takes care of all encryption and decryption
work (with the exception of SSL to the client, assuming you have ``hive.s3.ssl.enabled`` set to ``true``).
S3 also manages all the encryption keys for you. To enable this, set ``hive.s3.sse.enabled`` to ``true``.

With `S3 client-side encryption <http://docs.aws.amazon.com/AmazonS3/latest/dev/UsingClientSideEncryption.html>`_,
S3 stores encrypted data and the encryption keys are managed outside of the S3 infrastructure. Data is encrypted
and decrypted by Presto instead of in the S3 infrastructure. In this case, encryption keys can be managed
either by using the AWS KMS or your own key management system. To use the AWS KMS for key management, set
``hive.s3.kms-key-id`` to the UUID of a KMS key. Your AWS credentials or EC2 IAM role will need to be
granted permission to use the given key as well.

To use a custom encryption key management system, set ``hive.s3.encryption-materials-provider`` to the
fully qualified name of a class which implements the
`EncryptionMaterialsProvider <http://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/model/EncryptionMaterialsProvider.html>`_
interface from the AWS Java SDK. This class will have to be accessible to the Hive Connector through the
classpath and must be able to communicate with your custom key management system. If this class also implements
the ``org.apache.hadoop.conf.Configurable`` interface from the Hadoop Java API, then the Hadoop configuration
will be passed in after the object instance is created and before it is asked to provision or retrieve any
encryption keys.

S3SelectPushdown
^^^^^^^^^^^^^^^^

S3SelectPushdown enables pushing down projection (SELECT) and predicate (WHERE)
processing to `S3 Select <https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectSELECTContent.html>`_.
With S3SelectPushdown Presto only retrieves the required data from S3 instead of
entire S3 objects reducing both latency and network usage.

Is S3 Select a good fit for my workload?
########################################

Performance of S3SelectPushdown depends on the amount of data filtered by the
query. Filtering a large number of rows should result in better performance. If
the query doesn't filter any data then pushdown may not add any additional value
and user will be charged for S3 Select requests. Thus, we recommend that you
benchmark your workloads with and without S3 Select to see if using it may be
suitable for your workload. By default, S3SelectPushdown is disabled and you
should enable it in production after proper benchmarking and cost analysis. For
more information on S3 Select request cost, please see
`Amazon S3 Cloud Storage Pricing <https://aws.amazon.com/s3/pricing/>`_.

Use the following guidelines to determine if S3 Select is a good fit for your
workload:

* Your query filters out more than half of the original data set.
* Your query filter predicates use columns that have a data type supported by
  Presto and S3 Select.
  The ``TIMESTAMP``, ``REAL``, and ``DOUBLE`` data types are not supported by S3
  Select Pushdown. We recommend using the decimal data type for numerical data.
  For more information about supported data types for S3 Select, see the
  `Data Types documentation <https://docs.aws.amazon.com/AmazonS3/latest/dev/s3-glacier-select-sql-reference-data-types.html>`_.
* Your network connection between Amazon S3 and the Amazon EMR cluster has good
  transfer speed and available bandwidth. Amazon S3 Select does not compress
  HTTP responses, so the response size may increase for compressed input files.

Considerations and Limitations
##############################

* Only objects stored in CSV format are supported. Objects can be uncompressed
  or optionally compressed with gzip or bzip2.
* The "AllowQuotedRecordDelimiters" property is not supported. If this property
  is specified, the query fails.
* Amazon S3 server-side encryption with customer-provided encryption keys
  (SSE-C) and client-side encryption are not supported.
* S3 Select Pushdown is not a substitute for using columnar or compressed file
  formats such as ORC and Parquet.

Enabling S3 Select Pushdown
###########################

You can enable S3 Select Pushdown using the ``s3_select_pushdown_enabled``
Hive session property or using the ``hive.s3select-pushdown.enabled``
configuration property. The session property will override the config
property, allowing you enable or disable on a per-query basis. Non-filtering
queries (``SELECT * FROM table``) are not pushed down to S3 Select,
as they retrieve the entire object content.

For uncompressed files, using supported formats and SerDes,
S3 Select scans ranges of bytes in parallel.
The scan range requests run across the byte ranges of the internal
Hive splits for the query fragments pushed down to S3 Select.
Parallelization is controlled by the existing ``hive.max-split-size``
property.

Understanding and Tuning the Maximum Connections
################################################

Presto can use its native S3 file system or EMRFS. When using the native FS, the
maximum connections is configured with the ``hive.s3.max-connections``
configuration property. When using EMRFS, the maximum connections is configured
with the ``fs.s3.maxConnections`` Hadoop configuration property.

S3 Select Pushdown bypasses the file systems when accessing Amazon S3 for
predicate operations. In this case, the value of
``hive.s3select-pushdown.max-connections`` determines the maximum number of
client connections allowed for those operations from worker nodes.

If your workload experiences the error *Timeout waiting for connection from
pool*, increase the value of both ``hive.s3select-pushdown.max-connections`` and
the maximum connections configuration for the file system you are using.

Azure Configuration
-------------------

The Hive connector supports Azure Blob Storage (``wasbs://``) and Azure Data Lake Storage Gen2 (``abfss://``).
Configure Azure storage access in your catalog properties file, such as in ``etc/catalog/hive.properties``.

Azure Blob Storage
^^^^^^^^^^^^^^^^^^

.. code-block:: none

    hive.azure.wasb-storage-account=mystorageaccount
    hive.azure.wasb-access-key=<wasb-access-key>

ADLS Gen2 - Access Key
^^^^^^^^^^^^^^^^^^^^^^

.. code-block:: none

    hive.azure.abfs-storage-account=mydatalake
    hive.azure.abfs-access-key=<abfs-access-key>

ADLS Gen2 - OAuth 2.0
^^^^^^^^^^^^^^^^^^^^^

.. code-block:: none

    hive.azure.abfs-storage-account=mydatalake
    hive.azure.abfs.oauth.endpoint=https://login.microsoftonline.com/<tenant-id>/oauth2/token
    hive.azure.abfs.oauth.client-id=<oauth-client-id>
    hive.azure.abfs.oauth.secret=<your_client_secret_here>

Configuration Properties
^^^^^^^^^^^^^^^^^^^^^^^^

================================================= ======================================================================
Property Name                                     Description
================================================= ======================================================================
``hive.azure.wasb-storage-account``               Azure Blob Storage account name (without ``.blob.core.windows.net`` suffix)

``hive.azure.wasb-access-key``                    Azure Blob Storage access key

``hive.azure.abfs-storage-account``               ADLS Gen2 Storage account name (without ``.dfs.core.windows.net`` suffix)

``hive.azure.abfs-access-key``                    Shared access key for ADLS Gen2

``hive.azure.abfs.oauth.endpoint``                OAuth 2.0 token endpoint (includes tenant ID)
                                                  ``https://login.microsoftonline.com/<tenant-id>/oauth2/token``

``hive.azure.abfs.oauth.client-id``               OAuth 2.0 client/application ID

``hive.azure.abfs.oauth.secret``                  OAuth 2.0 client secret
================================================= ======================================================================

Configuration Requirement
#########################

* WASB requires both ``wasb-storage-account`` and ``wasb-access-key`` to be set
* ABFS with access key requires both ``abfs-storage-account`` and ``abfs-access-key`` to be set
* ABFS with OAuth requires ``abfs-storage-account``, ``abfs.oauth.endpoint``, ``abfs.oauth.client-id``, and ``abfs.oauth.secret`` (all four properties) to be set
* If both access key and OAuth2 are configured for ABFS, OAuth2 takes precedence with no fallback to access key if OAuth2 fails

Avoid hardcoding credentials in configuration files. Use environment variables or secret management systems.

URI Format
^^^^^^^^^^

Azure Blob Storage:

.. code-block:: none

    wasbs://<container>@<storage-account>.blob.core.windows.net/<path>

ADLS Gen2:

.. code-block:: none

    abfss://<container>@<storage-account>.dfs.core.windows.net/<path>

Usage Examples
^^^^^^^^^^^^^^

Create External Table
#####################

.. code-block:: none

    CREATE TABLE hive.default.orders (
        orderkey bigint,
        custkey bigint,
        orderstatus varchar(1),
        totalprice double
    ) WITH (
        external_location = 'abfss://mycontainer@mydatalake.dfs.core.windows.net/orders/',
        format = 'PARQUET'
    );

Create Schema
#############

.. code-block:: none

    CREATE SCHEMA hive.azure_data
    WITH (location = 'abfss://mycontainer@mydatalake.dfs.core.windows.net/schemas/');

Query and Write
###############

.. code-block:: none

    -- Query existing data
    SELECT * FROM hive.default.orders;

    -- Write new data
    CREATE TABLE hive.azure_data.sales WITH (format = 'ORC')
    AS SELECT * FROM hive.default.orders WHERE orderdate > DATE '2024-01-01';

Troubleshooting
^^^^^^^^^^^^^^^

Authentication Errors
#####################

If you see ``403 Forbidden`` or ``401 Unauthorized``:

* Verify storage account names are correct (without ``.blob.core.windows.net`` or ``.dfs.core.windows.net`` suffix)
* Check if access keys or OAuth2 credentials are correct
* For OAuth2, ensure the service principal has Storage Blob Data Contributor or Reader role in Azure

Connection Errors
#################

If you see connection timeouts or ``UnknownHostException``:

* Verify network connectivity between Presto nodes and Azure
* Check if `Azure storage firewall rules <https://learn.microsoft.com/en-us/azure/storage/common/storage-network-security>`_ allow access from Presto nodes
* Test endpoint reachability: ``*.blob.core.windows.net`` and ``*.dfs.core.windows.net``

Path Errors
###########

If you see ``Path not found`` or ``Container does not exist``:

* Verify URI format is correct (``wasbs://`` or ``abfss://``)
* Confirm whether the container exists in the storage account
* Check the storage account name in URI matches catalog configuration
* For ADLS Gen2, ensure `hierarchical namespace <https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-namespace>`_ is enabled

Check Presto logs for detailed error messages if issues occur.

Alluxio Configuration
---------------------

Presto can read and write tables stored in the Alluxio Data Orchestration System
`Alluxio <https://www.alluxio.io/?utm_source=prestodb&utm_medium=prestodocs>`_,
leveraging Alluxio's distributed block-level read/write caching functionality.
The tables must be created in the Hive metastore with the ``alluxio://`` location prefix
(see `Running Apache Hive with Alluxio <https://docs.alluxio.io/os/user/2.1/en/compute/Hive.html>`_
for details and examples).
Presto queries will then transparently retrieve and cache files
or objects from a variety of disparate storage systems including HDFS and S3.

Alluxio Client-Side Configuration
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

To configure Alluxio client-side properties on Presto, append the Alluxio
configuration directory (``${ALLUXIO_HOME}/conf``) to the Presto JVM classpath,
so that the Alluxio properties file ``alluxio-site.properties`` can be loaded as a resource.
Update the Presto :ref:`installation/deployment:JVM Config` file ``etc/jvm.config`` to include the following:

.. code-block:: none

  -Xbootclasspath/a:<path-to-alluxio-conf>

The advantage of this approach is that all the Alluxio properties are set in
the single ``alluxio-site.properties`` file. For details, see `Customize Alluxio User Properties
<https://docs.alluxio.io/os/user/2.1/en/compute/Presto.html#customize-alluxio-user-properties>`_.

Alternatively, add Alluxio configuration properties to the Hadoop configuration
files (``core-site.xml``, ``hdfs-site.xml``) and configure the Hive connector
to use the `Hadoop configuration files <#hdfs-configuration>`__ with the
``hive.config.resources`` connector property.

Deploy Alluxio with Presto
^^^^^^^^^^^^^^^^^^^^^^^^^^

To achieve the best performance running Presto on Alluxio, it is recommended
to collocate Presto workers with Alluxio workers. This allows reads and writes
to bypass the network. See `Performance Tuning Tips for Presto with Alluxio
<https://www.alluxio.io/blog/top-5-performance-tuning-tips-for-running-presto-on-alluxio-1/?utm_source=prestodb&utm_medium=prestodocs>`_
for more details.

Alluxio Catalog Service
^^^^^^^^^^^^^^^^^^^^^^^

An alternative way for Presto to interact with Alluxio is through the
`Alluxio Catalog Service. <https://docs.alluxio.io/os/user/stable/en/core-services/Catalog.html?utm_source=prestodb&utm_medium=prestodocs>`_.
The primary benefits for using the Alluxio Catalog Service are simpler
deployment of Alluxio with Presto, and enabling schema-aware optimizations
such as transparent caching and transformations. Currently, the catalog service
supports read-only workloads.

The Alluxio Catalog Service is a metastore that can cache the information
from different underlying metastores. It currently supports the Hive metastore
as an underlying metastore. In for the Alluxio Catalog to manage the metadata
of other existing metastores, the other metastores must be "attached" to the
Alluxio catalog. To attach an existing Hive metastore to the Alluxio
Catalog, simply use the
`Alluxio CLI attachdb command <https://docs.alluxio.io/os/user/stable/en/operation/User-CLI.html#attachdb?utm_source=prestodb&utm_medium=prestodocs>`_.
The appropriate Hive metastore location and Hive database name need to be
provided.

.. code-block:: none

    ./bin/alluxio table attachdb hive thrift://HOSTNAME:9083 hive_db_name

Once a metastore is attached, the Alluxio Catalog can manage and serve the
information to Presto. To configure the Hive connector for Alluxio
Catalog Service, simply configure the connector to use the Alluxio
metastore type, and provide the location to the Alluxio cluster.
For example, your ``etc/catalog/catalog_alluxio.properties`` will include
the following (replace the Alluxio address with the appropriate location):

.. code-block:: none

    connector.name=hive-hadoop2
    hive.metastore=alluxio
    hive.metastore.alluxio.master.address=HOSTNAME:PORT

Now, Presto queries can take advantage of the Alluxio Catalog Service, such as
transparent caching and transparent transformations, without any modifications
to existing Hive metastore deployments.

Table Statistics
----------------

The Hive connector automatically collects basic statistics
(``numFiles', ``numRows``, ``rawDataSize``, ``totalSize``)
on ``INSERT`` and ``CREATE TABLE AS`` operations.

The Hive connector can also collect column level statistics:

============= ====================================================================
Column Type   Collectible Statistics
============= ====================================================================
``TINYINT``   number of nulls, number of distinct values, min/max values
``SMALLINT``  number of nulls, number of distinct values, min/max values
``INTEGER``   number of nulls, number of distinct values, min/max values
``BIGINT``    number of nulls, number of distinct values, min/max values
``DOUBLE``    number of nulls, number of distinct values, min/max values
``REAL``      number of nulls, number of distinct values, min/max values
``DECIMAL``   number of nulls, number of distinct values, min/max values
``DATE``      number of nulls, number of distinct values, min/max values
``TIMESTAMP`` number of nulls, number of distinct values, min/max values
``VARCHAR``   number of nulls, number of distinct values
``CHAR``      number of nulls, number of distinct values
``VARBINARY`` number of nulls
``BOOLEAN``   number of nulls, number of true/false values
============= ====================================================================

Automatic column level statistics collection on write is controlled by
the ``collect_column_statistics_on_write`` catalog session property.

.. _hive_analyze:

Collecting table and column statistics
--------------------------------------

The Hive connector supports collection of table and partition statistics
by using the :doc:`/sql/analyze` statement. When analyzing a partitioned table,
the partitions to analyze can be specified with the optional ``partitions``
property, which is an array containing the values of the partition keys
in the order they are declared in the table schema::

    ANALYZE hive.sales WITH (
        partitions = ARRAY[
            ARRAY['partition1_value1', 'partition1_value2'],
            ARRAY['partition2_value1', 'partition2_value2']]);

This query will collect statistics for 2 partitions with keys:

* ``partition1_value1, partition1_value2``
* ``partition2_value1, partition2_value2``

Quick Stats
-----------

The Hive connector can build basic statistics for partitions with missing statistics
by examining file or table metadata. For example, Parquet footers can be used to infer
row counts, number of nulls, and min/max values. These 'quick' statistics help in query planning,
and serve as as a temporary source of stats for partitions which haven't had ANALYZE run on
them.

The following properties can be used to control how these quick stats are built:

.. list-table::
   :widths: 20 70 10
   :header-rows: 1

   -

      - Property Name
      - Description
      - Default
   -

      - ``hive.quick-stats.enabled``
      - Enable stats collection through quick stats providers. Also
        toggleable through the ``quick_stats_enabled`` session property.

        A partition with no data files, or whose data files hold no rows, is
        reported as having zero rows. That row count can still be served
        after data is written, until ``hive.quick-stats.cache-expiry``
        elapses.
      - ``false``
   -

      - ``hive.quick-stats.estimate-ndv-stat``
      - When enabled, estimate a conservative distinct-values-count (NDV)
        bound computed from the min/max range of existing stats. Without this
        set, NDV estimates are not set. Also toggleable through the
        ``quick_stats_estimate_ndv_stat`` session property.
      - ``false``
   -

      - ``hive.quick-stats.max-concurrent-calls``
      - Quick stats are built for multiple partitions concurrently. This
        property sets the maximum number of concurrent builds that can
        be made.
      - 100
   -

      - ``hive.quick-stats.inline-build-timeout``
      - Duration the query that initiates a quick stats build for a
        partition should wait before timing out and returning empty
        stats. Set this to ``0s`` if you want quick stats to only be
        built in the background and not block query planning.
        Also toggleable through the ``quick_stats_inline_build_timeout``
        session property.
      - ``60s``
   -

      - ``hive.quick-stats.background-build-timeout``
      - If a query observes that quick stats are being built for
        a partition by another query, this is the duration it waits for
        those stats to be built before returning empty stats.
        Set this to ``0s`` if you want only one query to wait for
        quick stats to be built (for a given partition).
      - ``0s``
   -

      - ``hive.quick-stats.cache-expiry``
      - Duration to retain the stats in the quick stats in-memory cache.
      - ``24h``
   -

      - ``hive.quick-stats.reaper-expiry``
      - If the quick stats build for a partition is stuck (for example, due to
        a long-running IO operation), a reaper job terminates any background
        build threads so that a new fetch could be triggered afresh.
        This property controls the duration, after a background build
        thread is started, for the reaper to perform the termination.
      - ``5m``
   -

      - ``hive.quick-stats.parquet.max-concurrent-calls``
      - Multiple Parquet file footers are read and processed
        concurrently. This property sets the maximum number of
        concurrent calls that can be made.
      - 500
   -

      - ``hive.quick-stats.parquet.file-metadata-fetch-timeout``
      - Duration after which the Parquet quick stats builder will fail
        and return empty stats.
      - ``60s``



Schema Evolution
----------------

Hive allows the partitions in a table to have a different schema than the
table. This occurs when the column types of a table are changed after
partitions already exist (that use the original column types). The Hive
connector supports this by allowing the same conversions as Hive:

* ``varchar`` to and from ``tinyint``, ``smallint``, ``integer`` and ``bigint``
* ``real`` to ``double``
* Widening conversions for integers, such as ``tinyint`` to ``smallint``

In adition to the conversions above, the Hive connector does also support the following conversions when working with Parquet file format:

* ``integer`` to ``bigint``, ``real`` and ``double``
* ``bigint`` to ``real`` and ``double``

Any conversion failure will result in null, which is the same behavior
as Hive. For example, converting the string ``'foo'`` to a number,
or converting the string ``'1234'`` to a ``tinyint`` (which has a
maximum value of ``127``).

Avro Schema Evolution
---------------------

Presto supports querying and manipulating Hive tables with Avro storage format which has the schema set
based on an Avro schema file/literal. It is also possible to create tables in Presto which infers the schema
from a valid Avro schema file located locally or remotely in HDFS/Web server.

To specify that Avro schema should be used for interpreting table's data one must use ``avro_schema_url`` table property.
The schema can be placed remotely in
HDFS (for example, ``avro_schema_url = 'hdfs://user/avro/schema/avro_data.avsc'``),
S3 (for example, ``avro_schema_url = 's3n:///schema_bucket/schema/avro_data.avsc'``),
a web server (for example, ``avro_schema_url = 'http://example.org/schema/avro_data.avsc'``)
as well as local file system. This url where the schema is located, must be accessible from the
Hive metastore and Presto coordinator/worker nodes.

The table created in Presto using ``avro_schema_url`` behaves the same way as a Hive table with ``avro.schema.url`` or ``avro.schema.literal`` set.

Example::

   CREATE TABLE hive.avro.avro_data (
      id bigint
    )
   WITH (
      format = 'AVRO',
      avro_schema_url = '/usr/local/avro_data.avsc'
   )

The columns listed in the DDL (``id`` in the above example) will be ignored if ``avro_schema_url`` is specified.
The table schema will match the schema in the Avro schema file. Before any read operation, the Avro schema is
accessed so query result reflects any changes in schema. Thus Presto takes advantage of Avro's backward compatibility abilities.

If the schema of the table changes in the Avro schema file, the new schema can still be used to read old data.
Newly added/renamed fields *must* have a default value in the Avro schema file.

The schema evolution behavior is as follows:

* Column added in new schema:
  Data created with an older schema will produce a *default* value when table is using the new schema.

* Column removed in new schema:
  Data created with an older schema will no longer output the data from the column that was removed.

* Column is renamed in the new schema:
  This is equivalent to removing the column and adding a new one, and data created with an older schema
  will produce a *default* value when table is using the new schema.

* Changing type of column in the new schema:
  If the type coercion is supported by Avro or the Hive connector, then the conversion happens.
  An error is thrown for incompatible types.

Limitations
^^^^^^^^^^^

The following operations are not supported when ``avro_schema_url`` is set:

* ``CREATE TABLE AS`` is not supported.
* Bucketing(``bucketed_by``) columns are not supported in ``CREATE TABLE``.
* ``ALTER TABLE`` commands modifying columns are not supported.

Parquet Writer Version
----------------------

Presto now supports Parquet writer versions V1 and V2 for the Hive catalog.
It can be toggled using the session property ``parquet_writer_version`` and the config property ``hive.parquet.writer.version``.
Valid values for these properties are ``PARQUET_1_0`` and ``PARQUET_2_0``. Default is ``PARQUET_1_0``.

Procedures
----------

Use the :doc:`/sql/call` statement to perform data manipulation or
administrative tasks. Procedures must include a qualified catalog name, if your
Hive catalog is called ``web``::

    CALL web.system.example_procedure()

Create Empty Partition
^^^^^^^^^^^^^^^^^^^^^^

* ``system.create_empty_partition(schema_name, table_name, partition_columns, partition_values)``

  Create an empty partition in the specified table.

Sync Partition Metadata
^^^^^^^^^^^^^^^^^^^^^^^

* ``system.sync_partition_metadata(schema_name, table_name, mode, case_sensitive)``

  Check and update partitions list in metastore. There are three modes available:

  * ``ADD`` : add any partitions that exist on the file system but not in the metastore.
  * ``DROP``: drop any partitions that exist in the metastore but not on the file system.
  * ``FULL``: perform both ``ADD`` and ``DROP``.

  The ``case_sensitive`` argument is optional. The default value is ``true`` for compatibility
  with Hive's ``MSCK REPAIR TABLE`` behavior, which expects the partition column names in
  file system paths to use lowercase (for example, ``col_x=SomeValue``). Partitions on the file system
  not conforming to this convention are ignored, unless the argument is set to ``false``.

Invalidate Directory List Cache
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Invalidating directory list cache is useful when the files are added or deleted in the cache directory path and you want to make the changes visible to Presto immediately.
There are a couple of ways for invalidating this cache:

* The Hive connector exposes a procedure over JMX (``com.facebook.presto.hive.CachingDirectoryLister#flushCache``) to invalidate the directory list cache. You can call this procedure to invalidate the directory list cache by connecting with jconsole or jmxterm. This procedure flushes all the cache entries.

* The Hive connector exposes ``system.invalidate_directory_list_cache`` procedure which gives the flexibility to invalidate the list cache completely or partially as per the requirement and can be invoked in various ways.

  * ``system.invalidate_directory_list_cache()`` : Flush full directory list cache.

  * ``system.invalidate_directory_list_cache(directory_path)`` : Invalidate directory list cache for specified directory_path.

Invalidate Metastore Cache
^^^^^^^^^^^^^^^^^^^^^^^^^^

* ``system.invalidate_metastore_cache()``

  Invalidate all metastore caches.

* ``system.invalidate_metastore_cache(schema_name)``

  Invalidate all metastore cache entries linked to a specific schema.

* ``system.invalidate_metastore_cache(schema_name, table_name)``

  Invalidate all metastore cache entries linked to a specific table.

* ``system.invalidate_metastore_cache(schema_name, table_name, partition_columns, partition_values)``

  Invalidate all metastore cache entries linked to a specific partition.

  .. note::

    To enable ``system.invalidate_metastore_cache`` procedure, ``hive.invalidate-metastore-cache-procedure-enabled`` must be set to ``true``.
    See the properties in `Metastore Configuration Properties`_ table for more information.

Extra Hidden Columns
--------------------

The Hive connector exposes extra hidden metadata columns in Hive tables. Query these
columns as a part of the query like any other columns of the table.

* ``$path`` : Filepath for the given row data
* ``$file_size`` : Filesize for the given row (int64_t)
* ``$file_modified_time`` : Last file modified time for the given row (int64_t), in milliseconds since January 1, 1970 UTC

How to invalidate metastore cache?
----------------------------------

Invalidating metastore cache is useful when the Hive metastore is updated outside of Presto and you want to make the changes visible to Presto immediately.
There are a couple of ways for invalidating this cache and are listed below -

* The Hive connector exposes a procedure over JMX (``com.facebook.presto.hive.metastore.InMemoryCachingHiveMetastore#invalidateAll``) to invalidate the metastore cache. You can call this procedure to invalidate the metastore cache by connecting with jconsole or jmxterm. However, this procedure flushes the cache for all the tables in all the schemas.

* The Hive connector exposes ``system.invalidate_metastore_cache`` procedure which enables users to invalidate the metastore cache completely or partially as per the requirement and can be invoked with various arguments. See `Invalidate Metastore Cache`_ for more information.

Examples
--------

The Hive connector supports querying and manipulating Hive tables and schemas
(databases). While some uncommon operations will need to be performed using
Hive directly, most operations can be performed using Presto.

Create a schema
^^^^^^^^^^^^^^^

Create a new Hive schema named ``web`` that will store tables in an
S3 bucket named ``my-bucket``::

    CREATE SCHEMA hive.web
    WITH (location = 's3://my-bucket/')

Create a managed table
^^^^^^^^^^^^^^^^^^^^^^

Create a new Hive table named ``page_views`` in the ``web`` schema
that is stored using the ORC file format, partitioned by date and
country, and bucketed by user into ``50`` buckets (note that Hive
requires the partition columns to be the last columns in the table)::

    CREATE TABLE hive.web.page_views (
      view_time timestamp,
      user_id bigint,
      page_url varchar,
      ds date,
      country varchar
    )
    WITH (
      format = 'ORC',
      partitioned_by = ARRAY['ds', 'country'],
      bucketed_by = ARRAY['user_id'],
      bucket_count = 50
    )

Drop a partition
^^^^^^^^^^^^^^^^

Drop a partition from the ``page_views`` table::

    DELETE FROM hive.web.page_views
    WHERE ds = DATE '2016-08-09'
      AND country = 'US'

Add an empty partition
^^^^^^^^^^^^^^^^^^^^^^

Add an empty partition to the ``page_views`` table::

    CALL system.create_empty_partition(
        schema_name => 'web',
        table_name => 'page_views',
        partition_columns => ARRAY['ds', 'country'],
        partition_values => ARRAY['2016-08-09', 'US']);

Query a table
^^^^^^^^^^^^^

Query the ``page_views`` table::

    SELECT * FROM hive.web.page_views

List partitions
^^^^^^^^^^^^^^^

List the partitions of the ``page_views`` table::

    SELECT * FROM hive.web."page_views$partitions"

Create an external table
^^^^^^^^^^^^^^^^^^^^^^^^

Create an external Hive table named ``request_logs`` that points at
existing data in S3::

    CREATE TABLE hive.web.request_logs (
      request_time timestamp,
      url varchar,
      ip varchar,
      user_agent varchar
    )
    WITH (
      format = 'TEXTFILE',
      external_location = 's3://my-bucket/data/logs/'
    )

Drop external table
^^^^^^^^^^^^^^^^^^^

Drop the external table ``request_logs``. This only drops the metadata
for the table. The referenced data directory is not deleted::

    DROP TABLE hive.web.request_logs

Drop schema
^^^^^^^^^^^

Drop a schema::

    DROP SCHEMA hive.web

Hive Connector Limitations
--------------------------

SQL DELETE
^^^^^^^^^^

:doc:`/sql/delete` is only supported if the ``WHERE`` clause matches entire partitions.

CSV Format Type Limitations
^^^^^^^^^^^^^^^^^^^^^^^^^^^

When creating tables with CSV format, all columns must be defined as ``VARCHAR`` due to 
the underlying OpenCSVSerde limitations. `OpenCSVSerde <https://github.com/apache/hive/blob/master/serde/src/java/org/apache/hadoop/hive/serde2/OpenCSVSerde.java>`_ deserializes all CSV columns 
as strings only. Using any other data type will result in an error similar to the following::

  CREATE TABLE hive.csv.csv_fail ( 
    id BIGINT, 
    value INT, 
    date_col DATE
  ) with ( format = 'CSV' ) ;

.. code-block:: none

    Query failed: Hive CSV storage format only supports VARCHAR (unbounded). 
    Unsupported columns: id integer, value integer, date_col date

To work with other data types when using CSV format:

1. Create the table with all the columns as ``VARCHAR``
2. Create a view or another table that casts the columns to their desired data types

Example::

    -- First create table with VARCHAR columns
    CREATE TABLE hive.csv.csv_data (
        id VARCHAR,
        value VARCHAR,
        date_col VARCHAR
    )
    WITH (format = 'CSV');

    -- Then create a view with the proper data types
    CREATE VIEW hive.csv.csv_data_view AS
    SELECT 
        CAST(id AS BIGINT) AS id,
        CAST(value AS INT) AS value,
        CAST(date_col AS DATE) AS date_col
    FROM hive.csv.csv_data;

    -- OR another table with the proper data types
    CREATE TABLE hive.csv.csv_data_cast AS
    SELECT 
        CAST(id AS BIGINT) AS id,
        CAST(value AS INT) AS value,
        CAST(date_col AS DATE) AS date_col
    FROM hive.csv.csv_data;
