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
package com.facebook.presto.iceberg;

import com.facebook.presto.Session;
import com.facebook.presto.common.QualifiedObjectName;
import com.facebook.presto.metadata.Metadata;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.spi.security.AllowAllAccessControl;
import com.facebook.presto.spi.statistics.ColumnStatisticMetadata;
import com.facebook.presto.testing.MaterializedResult;
import com.facebook.presto.testing.MaterializedRow;
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopOutputFile;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.testng.annotations.Test;

import java.io.File;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import static com.facebook.presto.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static com.facebook.presto.spi.statistics.ColumnStatisticType.NUMBER_OF_NON_NULL_VALUES;
import static com.facebook.presto.transaction.TransactionBuilder.transaction;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.TableProperties.DEFAULT_WRITE_METRICS_MODE;
import static org.apache.iceberg.TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS;
import static org.apache.iceberg.TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;

/**
 * Abstract base class for E2E tests that verify ANALYZE succeeds on Iceberg tables
 * whose schemas were written by an external engine (e.g. Spark) for both unpartitioned and identity-partitioned tables.
 */
public abstract class AbstractTestIcebergAnalyzeUppercaseColumns
        extends AbstractTestQueryFramework
{
    protected static final String TEST_SCHEMA = "tpch";
    // U+0130 lowercases to two characters, so this name and its normalized form differ in length
    protected static final String DOTTED_I_COLUMN = "\u0130X";

    /**
     * Rows written into the partitioned table: {id, value, region}.
     * Three partitions with deliberately mixed casing on the partition value:
     * all-uppercase, all-lowercase, mixed — one row each.
     */
    protected static final Object[][] PARTITIONED_TABLE_ROWS = {
        {1, "alpha", "US-EAST"},
        {2, "beta", "eu-west"},
        {3, "gamma", "Ap-South"},
    };

    protected abstract String getTableName();

    protected abstract String getPartitionedTableName();

    protected abstract File getHadoopWarehouseLocation();

    @Test
    public void testAnalyzeSucceeds()
    {
        assertQuerySucceeds(format("ANALYZE %s.%s", TEST_SCHEMA, getTableName()));
    }

    @Test(dependsOnMethods = "testAnalyzeSucceeds")
    public void testShowStatsAfterAnalyze()
    {
        assertQuerySucceeds(format("ANALYZE %s.%s", TEST_SCHEMA, getTableName()));

        MaterializedResult stats = getQueryRunner().execute(format("SHOW STATS FOR %s.%s", TEST_SCHEMA, getTableName()));
        List<MaterializedRow> rows = stats.getMaterializedRows();

        // Presto lowercases column names; find the 'id' row.
        MaterializedRow idRow = rows.stream()
                .filter(row -> "id".equalsIgnoreCase((String) row.getField(0)))
                .findFirst()
                .orElse(null);

        assertNotNull(idRow, "SHOW STATS FOR must return a row for the 'id' column after ANALYZE");

        // distinct_values_count is field index 2; it must be non-null after ANALYZE.
        assertNotNull(idRow.getField(2), "distinct_values_count for 'id' must be populated after ANALYZE " +
                        "on a table whose schema has uppercase column names");
    }

    @Test
    public void testSelectFromTable()
    {
        assertQuery(format("SELECT count(*) FROM %s.%s", TEST_SCHEMA, getTableName()), "VALUES (3)");
    }

    @Test(dependsOnMethods = "testAnalyzeSucceeds")
    public void testQueryWithFilterAfterAnalyzeOnUppercaseColumnsTable()
    {
        assertQuery(format("SELECT id FROM %s.%s WHERE id > 1 ORDER BY id", TEST_SCHEMA, getTableName()), "VALUES (2), (3)");
    }

    /**
     * Load an Iceberg HadoopCatalog pointing at the "external" warehouse directory.
     * This simulates an external engine (Spark, Flink, …) that can write tables with
     * uppercase column names.
     */
    protected Catalog loadHadoopCatalog()
    {
        return CatalogUtil.loadCatalog(
                HadoopCatalog.class.getName(),
                "hadoop_test",
                ImmutableMap.of("warehouse", getHadoopWarehouseLocation().toURI().toString()),
                new Configuration());
    }

    /**
     * Write a single record to the table as a new Parquet data file and commit it as
     * a new snapshot — the same write path used by Spark internally.
     * Supports both unpartitioned and identity-partitioned tables.
     */
    protected static void writeRecord(Table table, Record record)
            throws Exception
    {
        String filename = "data-" + UUID.randomUUID() + ".parquet";
        org.apache.hadoop.fs.Path filePath = new org.apache.hadoop.fs.Path(
                table.location(), "data/" + filename);

        DataWriter<Record> writer = Parquet
                .writeData(HadoopOutputFile.fromPath(filePath, new Configuration()))
                .forTable(table)
                .createWriterFunc(GenericParquetWriter::create)
                .withPartition(partitionKeyFor(table, record))
                .overwrite()
                .build();
        try {
            writer.write(record);
        }
        finally {
            writer.close();
        }

        table.newAppend()
                .appendFile(writer.toDataFile())
                .commit();
    }

    /**
     * Write a single record to a partitioned table using an explicit pre-built
     * {@code partitionRecord} ({@link GenericRecord} over the partition type).
     * This variant is used when the caller needs to control the exact partition
     * struct — for example, to exercise mixed-case partition values written by
     * an external engine.
     */
    protected static void writePartitionedRecord(Table table, PartitionSpec spec, GenericRecord partitionRecord, Record record)
            throws Exception
    {
        String filename = "data-" + UUID.randomUUID() + ".parquet";
        org.apache.hadoop.fs.Path filePath = new org.apache.hadoop.fs.Path(
                table.location(), "data/" + filename);

        DataWriter<Record> writer = Parquet
                .writeData(HadoopOutputFile.fromPath(filePath, new Configuration()))
                .forTable(table)
                .createWriterFunc(GenericParquetWriter::create)
                .withPartition(partitionRecord)
                .overwrite()
                .build();
        try {
            writer.write(record);
        }
        finally {
            writer.close();
        }

        table.newAppend()
                .appendFile(writer.toDataFile())
                .commit();
    }

    /**
     * Compute the {@link StructLike} partition key for a record.
     * For unpartitioned tables this returns {@code null}, which {@code DataWriter} accepts.
     * For partitioned tables the key is built by extracting the identity-partition field
     * values from the record in the order they appear in the partition spec.
     */
    protected static StructLike partitionKeyFor(Table table, Record record)
    {
        if (table.spec().isUnpartitioned()) {
            return null;
        }
        PartitionKey partitionKey = new PartitionKey(table.spec(), table.schema());
        partitionKey.partition(record);
        return partitionKey;
    }

    protected static Schema createUnpartitionedSchema()
    {
        return new Schema(
                org.apache.iceberg.types.Types.NestedField.required(1, "ID", org.apache.iceberg.types.Types.IntegerType.get()),
                org.apache.iceberg.types.Types.NestedField.optional(2, "VALUE", org.apache.iceberg.types.Types.StringType.get()));
    }

    protected static Schema createPartitionedSchema()
    {
        return new Schema(
                org.apache.iceberg.types.Types.NestedField.required(1, "ID", org.apache.iceberg.types.Types.IntegerType.get()),
                org.apache.iceberg.types.Types.NestedField.optional(2, "VALUE", org.apache.iceberg.types.Types.StringType.get()),
                org.apache.iceberg.types.Types.NestedField.required(3, "REGION", org.apache.iceberg.types.Types.StringType.get()));
    }

    protected void registerTable(String tableName, String tableLocation)
    {
        assertQuerySucceeds(format("CALL %s.system.register_table('%s', '%s', '%s')", ICEBERG_CATALOG, TEST_SCHEMA, tableName, tableLocation));
    }

    protected void unregisterTableQuietly(String tableName)
    {
        try {
            assertQuerySucceeds(format("CALL %s.system.unregister_table('%s', '%s')", ICEBERG_CATALOG, TEST_SCHEMA, tableName));
        }
        catch (Exception ignored) {
        }
    }

    /**
     * Write three rows to an unpartitioned table with uppercase ID/VALUE columns and
     * register it in the Presto catalog.
     */
    protected void setupUnpartitionedTable(Catalog hadoopCatalog, String tableName)
            throws Exception
    {
        Schema schema = createUnpartitionedSchema();
        Table table = hadoopCatalog.createTable(
                org.apache.iceberg.catalog.TableIdentifier.of(TEST_SCHEMA, tableName),
                schema,
                PartitionSpec.unpartitioned());

        writeRecord(table, GenericRecord.create(schema).copy("ID", 1, "VALUE", "one"));
        table.refresh();
        writeRecord(table, GenericRecord.create(schema).copy("ID", 2, "VALUE", "two"));
        table.refresh();
        writeRecord(table, GenericRecord.create(schema).copy("ID", 3, "VALUE", "three"));

        registerTable(tableName, table.location());
    }

    /**
     * Creates a table with uppercase columns {@code ID}, {@code VALUE} and {@code REGION},
     * identity-partitioned on {@code REGION}, writes one row into each of three partitions
     * with deliberately mixed-case values ({@link #PARTITIONED_TABLE_ROWS}), then registers
     * the table in the Presto catalog.
     */
    protected void setupPartitionedTable(Catalog hadoopCatalog, String tableName)
            throws Exception
    {
        Schema schema = createPartitionedSchema();
        PartitionSpec spec = PartitionSpec.builderFor(schema).identity("REGION").build();
        Table table = hadoopCatalog.createTable(
                org.apache.iceberg.catalog.TableIdentifier.of(TEST_SCHEMA, tableName),
                schema,
                spec);

        for (Object[] row : PARTITIONED_TABLE_ROWS) {
            Record record = GenericRecord.create(schema).copy("ID", row[0], "VALUE", row[1], "REGION", row[2]);
            GenericRecord partitionRecord = GenericRecord.create(spec.partitionType());
            partitionRecord.setField("REGION", row[2]);
            writePartitionedRecord(table, spec, partitionRecord, record);
            table.refresh();
        }

        registerTable(tableName, table.location());
    }

    protected String getInferredMetricsTableName()
    {
        return getTableName() + "_inferred";
    }

    protected String getDefaultNoneMetricsTableName()
    {
        return getTableName() + "_default_none";
    }

    protected String getColumnNoneMetricsTableName()
    {
        return getTableName() + "_column_none";
    }

    /**
     * Whether the catalog also collects Hive metastore statistics during ANALYZE, through a column
     * selection separate from the Iceberg one.
     */
    protected boolean collectsHiveMetastoreStatistics()
    {
        return false;
    }

    /**
     * Creates the tables whose ANALYZE column selection depends on looking up Iceberg metrics modes
     * by the exact (non-lowercase) column name.
     */
    protected void setupMetricsModeTables(Catalog hadoopCatalog)
    {
        setupTable(hadoopCatalog, getInferredMetricsTableName(), integerSchema("ID", "Value", "orderId", "EXTRA"), ImmutableMap.of(
                METRICS_MAX_INFERRED_COLUMN_DEFAULTS, "2"));
        setupTable(hadoopCatalog, getDefaultNoneMetricsTableName(), integerSchema("ID", "CountsCol", "TruncCol", "FullCol"), ImmutableMap.of(
                DEFAULT_WRITE_METRICS_MODE, "none",
                METRICS_MODE_COLUMN_CONF_PREFIX + "CountsCol", "counts",
                METRICS_MODE_COLUMN_CONF_PREFIX + "TruncCol", "truncate(8)",
                METRICS_MODE_COLUMN_CONF_PREFIX + "FullCol", "full"));
        setupTable(hadoopCatalog, getColumnNoneMetricsTableName(), integerSchema("ID", "Skipped", DOTTED_I_COLUMN), ImmutableMap.of(
                METRICS_MODE_COLUMN_CONF_PREFIX + "Skipped", "none",
                METRICS_MODE_COLUMN_CONF_PREFIX + DOTTED_I_COLUMN, "none"));
    }

    protected void unregisterMetricsModeTables()
    {
        unregisterTableQuietly(getInferredMetricsTableName());
        unregisterTableQuietly(getDefaultNoneMetricsTableName());
        unregisterTableQuietly(getColumnNoneMetricsTableName());
    }

    @Test
    public void testAnalyzeCollectsColumnsWithinInferredMetricsLimit()
    {
        assertStatisticsCollected(getInferredMetricsTableName(), ImmutableMap.of(
                "id", true,
                "value", true,
                "orderid", false,
                "extra", false));
    }

    @Test
    public void testAnalyzeCollectsColumnsWithAnyMetricsModeOtherThanNone()
    {
        assertStatisticsCollected(getDefaultNoneMetricsTableName(), ImmutableMap.of(
                "id", false,
                "countscol", true,
                "trunccol", true,
                "fullcol", true));
    }

    @Test
    public void testAnalyzeSkipsColumnsWithMetricsModeNone()
    {
        assertStatisticsCollected(getColumnNoneMetricsTableName(), ImmutableMap.of(
                "id", true,
                "skipped", false,
                DOTTED_I_COLUMN.toLowerCase(ENGLISH), false));
    }

    /**
     * Asserts which columns ANALYZE would collect statistics for, as planned by
     * {@code getStatisticsCollectionMetadata}. Iceberg statistics are the ones computed by a SQL
     * expression ({@code sketch_theta}, {@code sketch_kll}); Hive metastore statistics are recognized
     * by {@code NUMBER_OF_NON_NULL_VALUES}, which only the Hive selection produces.
     */
    protected void assertStatisticsCollected(String tableName, Map<String, Boolean> expectedByColumn)
    {
        Set<ColumnStatisticMetadata> statistics = plannedColumnStatistics(tableName);
        Set<String> icebergColumns = statistics.stream()
                .filter(ColumnStatisticMetadata::isSqlExpression)
                .map(ColumnStatisticMetadata::getColumnName)
                .collect(toImmutableSet());
        Set<String> hiveColumns = statistics.stream()
                .filter(statistic -> statistic.getStatisticType() == NUMBER_OF_NON_NULL_VALUES)
                .map(ColumnStatisticMetadata::getColumnName)
                .collect(toImmutableSet());

        expectedByColumn.forEach((column, expected) -> {
            assertEquals(icebergColumns.contains(column), (boolean) expected, format("Iceberg statistics for column '%s' of %s", column, tableName));
            if (collectsHiveMetastoreStatistics()) {
                assertEquals(hiveColumns.contains(column), (boolean) expected, format("Hive metastore statistics for column '%s' of %s", column, tableName));
            }
        });
    }

    private Set<ColumnStatisticMetadata> plannedColumnStatistics(String tableName)
    {
        QueryRunner queryRunner = getQueryRunner();
        return transaction(queryRunner.getTransactionManager(), new AllowAllAccessControl())
                .singleStatement()
                .execute(getSession(), (Function<Session, Set<ColumnStatisticMetadata>>) session -> {
                    Metadata metadata = queryRunner.getMetadata();
                    TableHandle tableHandle = metadata.getTableHandleForStatisticsCollection(
                            session,
                            new QualifiedObjectName(ICEBERG_CATALOG, TEST_SCHEMA, tableName),
                            ImmutableMap.of()).get();
                    ConnectorTableMetadata tableMetadata = metadata.getTableMetadata(session, tableHandle).getMetadata();
                    return metadata.getStatisticsCollectionMetadata(session, ICEBERG_CATALOG, tableMetadata).getColumnStatistics();
                });
    }

    protected void setupTable(Catalog hadoopCatalog, String tableName, Schema schema, Map<String, String> tableProperties)
    {
        Table table = hadoopCatalog.createTable(
                org.apache.iceberg.catalog.TableIdentifier.of(TEST_SCHEMA, tableName),
                schema,
                PartitionSpec.unpartitioned(),
                tableProperties);
        registerTable(tableName, table.location());
    }

    protected static Schema integerSchema(String... columnNames)
    {
        ImmutableList.Builder<Types.NestedField> fields = ImmutableList.builder();
        for (int i = 0; i < columnNames.length; i++) {
            fields.add(Types.NestedField.optional(i + 1, columnNames[i], Types.IntegerType.get()));
        }
        return new Schema(fields.build());
    }

    @Test
    public void testAnalyzeSucceedsOnPartitionedTable()
    {
        assertQuerySucceeds(format("ANALYZE %s.%s", TEST_SCHEMA, getPartitionedTableName()));
    }

    @Test(dependsOnMethods = "testAnalyzeSucceedsOnPartitionedTable")
    public void testShowStatsAfterAnalyzeOnPartitionedTable()
    {
        assertQuerySucceeds(format("ANALYZE %s.%s", TEST_SCHEMA, getPartitionedTableName()));

        MaterializedResult stats = getQueryRunner().execute(format("SHOW STATS FOR %s.%s", TEST_SCHEMA, getPartitionedTableName()));
        List<MaterializedRow> rows = stats.getMaterializedRows();

        MaterializedRow idRow = rows.stream()
                .filter(row -> "id".equalsIgnoreCase((String) row.getField(0)))
                .findFirst()
                .orElse(null);

        assertNotNull(idRow, "SHOW STATS FOR must return a row for the 'id' column after ANALYZE on partitioned table");
        assertNotNull(idRow.getField(2), "distinct_values_count for 'id' must be populated after ANALYZE " +
                        "on a partitioned catalog table with uppercase column names");
    }

    @Test
    public void testSelectFromPartitionedTable()
    {
        assertQuery(format("SELECT count(*) FROM %s.%s", TEST_SCHEMA, getPartitionedTableName()), "VALUES (3)");
        assertQuery(format("SELECT id FROM %s.%s WHERE region = 'US-EAST'", TEST_SCHEMA, getPartitionedTableName()), "VALUES (1)");
        assertQuery(format("SELECT id FROM %s.%s WHERE region = 'eu-west'", TEST_SCHEMA, getPartitionedTableName()), "VALUES (2)");
        assertQuery(format("SELECT id FROM %s.%s WHERE region = 'Ap-South'", TEST_SCHEMA, getPartitionedTableName()), "VALUES (3)");
    }

    @Test(dependsOnMethods = "testAnalyzeSucceedsOnPartitionedTable")
    public void testQueryWithFilterAfterAnalyzeOnPartitioned()
    {
        assertQuery(format("SELECT id FROM %s.%s WHERE region IN ('US-EAST', 'Ap-South') ORDER BY id", TEST_SCHEMA, getPartitionedTableName()), "VALUES (1), (3)");
    }
}
