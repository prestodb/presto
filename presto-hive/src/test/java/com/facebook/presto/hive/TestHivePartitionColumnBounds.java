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
package com.facebook.presto.hive;

import com.facebook.presto.Session;
import com.facebook.presto.common.predicate.Domain;
import com.facebook.presto.hive.authentication.NoHdfsAuthentication;
import com.facebook.presto.hive.metastore.Column;
import com.facebook.presto.hive.metastore.ExtendedHiveMetastore;
import com.facebook.presto.hive.metastore.MetastoreContext;
import com.facebook.presto.hive.metastore.PartitionColumnExtrema;
import com.facebook.presto.hive.metastore.PartitionWithStatistics;
import com.facebook.presto.hive.metastore.file.FileHiveMetastore;
import com.facebook.presto.spi.plan.AggregationNode;
import com.facebook.presto.spi.plan.ValuesNode;
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slices;
import org.testng.annotations.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.facebook.presto.SystemSessionProperties.OPTIMIZE_METADATA_QUERIES;
import static com.facebook.presto.SystemSessionProperties.OPTIMIZE_METADATA_QUERIES_IGNORE_STATS;
import static com.facebook.presto.hive.metastore.MetastoreUtil.toPartitionValues;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.anyNot;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.anyTree;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.expression;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.node;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.strictProject;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.tableScan;
import static java.util.Objects.requireNonNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

@Test(singleThreaded = true)
public class TestHivePartitionColumnBounds
        extends AbstractTestQueryFramework
{
    private CountingExtremaMetastore countingMetastore;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Path dataDir = Files.createTempDirectory("presto-hive-partition-bounds-");
        HiveClientConfig hiveClientConfig = new HiveClientConfig();
        MetastoreClientConfig metastoreClientConfig = new MetastoreClientConfig();
        HdfsConfiguration hdfsConfiguration = new HiveHdfsConfiguration(
                new HdfsConfigurationInitializer(hiveClientConfig, metastoreClientConfig),
                ImmutableSet.of(),
                hiveClientConfig);
        HdfsEnvironment hdfsEnvironment = new HdfsEnvironment(
                hdfsConfiguration,
                metastoreClientConfig,
                new NoHdfsAuthentication());
        FileHiveMetastore delegate = new FileHiveMetastore(hdfsEnvironment, dataDir.resolve("hive_data").toUri().toString(), "test");
        this.countingMetastore = new CountingExtremaMetastore(delegate);

        return HiveQueryRunner.createQueryRunner(
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                "legacy",
                ImmutableMap.of("hive.allow-drop-table", "true"),
                Optional.of(4),
                Optional.of(dataDir),
                Optional.empty(),
                Optional.of(countingMetastore.proxy()),
                ImmutableMap.of());
    }

    @Test
    public void testUnfilteredMinMaxSkipsPartitionEnumeration()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_unfiltered";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, ds varchar) WITH (partitioned_by = ARRAY['ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES (10, '2026-12-01'), (20, '2026-12-03'), (30, '2026-12-05')");

            Session session = sessionWithMetadataOptimization(false);
            countingMetastore.setMode(ExtremaMode.BOTH);
            countingMetastore.resetCounters();

            assertPlan(
                    session,
                    "SELECT min(ds), max(ds) FROM " + table,
                    anyNot(AggregationNode.class, strictProject(
                            ImmutableMap.of(
                                    "min_ds", expression("'2026-12-01'"),
                                    "max_ds", expression("'2026-12-05'")),
                            anyTree(node(ValuesNode.class)))));
            assertEquals(countingMetastore.getPartitionColumnExtremaCalls(), 1);
            assertEquals(countingMetastore.getPartitionNamesCalls(), 0);
            assertEquals(countingMetastore.getPartitionsByNamesBatchSizes(), ImmutableList.of());
            // Exactly the 2 winning partitions (min and max) had stats fetched, never the middle partition
            assertEquals(countingMetastore.getPartitionStatisticsBatchSizes(), ImmutableList.of(1, 1));

            assertQuery(session, "SELECT min(ds), max(ds) FROM " + table, "VALUES ('2026-12-01', '2026-12-05')");

            // MIN and MAX from the same single partition should only verify partition stats once
            countingMetastore.resetCounters();
            assertPlan(
                    session,
                    "SELECT min(ds), max(ds) FROM " + table + " WHERE ds = '2026-12-01'",
                    anyNot(AggregationNode.class, anyTree(node(ValuesNode.class))));
            assertEquals(countingMetastore.getPartitionStatisticsBatchSizes(), ImmutableList.of(1));
            assertQuery(
                    session,
                    "SELECT min(ds), max(ds) FROM " + table + " WHERE ds = '2026-12-01'",
                    "VALUES ('2026-12-01', '2026-12-01')");
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testMultiPartitionFilterPushesPartitionPredicates()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_multipart";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, region varchar, ds varchar) " +
                    "WITH (partitioned_by = ARRAY['region', 'ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES " +
                    "(1, 'us', '2026-12-01'), " +
                    "(2, 'us', '2026-12-04'), " +
                    "(3, 'eu', '2026-12-05')");

            Session session = sessionWithMetadataOptimization(false);
            countingMetastore.setMode(ExtremaMode.BOTH);
            countingMetastore.resetCounters();

            assertPlan(
                    session,
                    "SELECT max(ds) FROM " + table + " WHERE region = 'us'",
                    anyNot(AggregationNode.class, strictProject(
                            ImmutableMap.of("max_ds", expression("'2026-12-04'")),
                            anyTree(node(ValuesNode.class)))));
            assertEquals(countingMetastore.getPartitionColumnExtremaCalls(), 1);
            assertEquals(countingMetastore.getPartitionNamesCalls(), 0);

            assertQuery(session, "SELECT max(ds) FROM " + table + " WHERE region = 'us'", "VALUES ('2026-12-04')");

            // Filtering on a non-partition data column must NOT use partition extrema
            countingMetastore.resetCounters();
            assertPlan(
                    session,
                    "SELECT max(ds) FROM " + table + " WHERE val > 1",
                    anyTree(tableScan(table)));
            assertEquals(countingMetastore.getPartitionColumnExtremaCalls(), 0);
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testMaxOnlyBackendFallsBackForMin()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_max_only";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, ds varchar) WITH (partitioned_by = ARRAY['ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES (1, '2026-12-01'), (2, '2026-12-05')");

            Session session = sessionWithMetadataOptimization(false);
            countingMetastore.setMode(ExtremaMode.MAX_ONLY);

            // MAX(ds) succeeds directly via getPartitionColumnExtrema with 0 getPartitionNames calls
            countingMetastore.resetCounters();
            assertPlan(
                    session,
                    "SELECT max(ds) FROM " + table,
                    anyNot(AggregationNode.class, strictProject(
                            ImmutableMap.of("max_ds", expression("'2026-12-05'")),
                            anyTree(node(ValuesNode.class)))));
            assertEquals(countingMetastore.getPartitionColumnExtremaCalls(), 1);
            assertEquals(countingMetastore.getPartitionNamesCalls(), 0);

            // MIN(ds) falls back cleanly to getLayout/getPartitionNames
            countingMetastore.resetCounters();
            assertQuery(session, "SELECT min(ds) FROM " + table, "VALUES ('2026-12-01')");
            assertTrue(countingMetastore.getPartitionColumnExtremaCalls() >= 1);
            assertTrue(countingMetastore.getPartitionNamesCalls() >= 1);
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testEmptyPartitionDoesNotWinWhenRequireNonEmpty()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_empty_stats";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, ds varchar) WITH (partitioned_by = ARRAY['ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES (1, '2026-12-01'), (2, '2026-12-05')");
            // Create a registered partition with no stats / zero rows at a newer ds
            queryRunner.execute("CALL system.create_empty_partition(schema_name => '" + getSession().getSchema().get() + "', " +
                    "table_name => '" + table + "', partition_columns => ARRAY['ds'], partition_values => ARRAY['2026-12-06'])");

            Session strictSession = sessionWithMetadataOptimization(false);
            countingMetastore.setMode(ExtremaMode.BOTH);
            countingMetastore.resetCounters();

            // Must NOT fold to empty partition '2026-12-06'; falls back to scanning and returns '2026-12-05'
            assertPlan(
                    strictSession,
                    "SELECT max(ds) FROM " + table,
                    anyTree(tableScan(table)));
            assertQuery(strictSession, "SELECT max(ds) FROM " + table, "VALUES ('2026-12-05')");

            // With optimize_metadata_queries_ignore_stats=true, returns partition metadata bound without scanning
            Session ignoreStatsSession = sessionWithMetadataOptimization(true);
            countingMetastore.resetCounters();
            assertPlan(
                    ignoreStatsSession,
                    "SELECT max(ds) FROM " + table,
                    anyNot(AggregationNode.class, strictProject(
                            ImmutableMap.of("max_ds", expression("'2026-12-06'")),
                            anyTree(node(ValuesNode.class)))));
            assertEquals(countingMetastore.getPartitionNamesCalls(), 0);
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testLatestDsSubqueryFoldsBeforePickTableLayout()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_latest_subquery";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, ds varchar) WITH (partitioned_by = ARRAY['ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES " +
                    "(1, '2026-12-01'), (2, '2026-12-03'), (3, '2026-12-05'), (4, '2026-12-05')");

            Session session = sessionWithMetadataOptimization(false);

            countingMetastore.setMode(ExtremaMode.UNSUPPORTED);
            countingMetastore.resetCounters();
            assertQuery(
                    session,
                    "SELECT count(*) FROM " + table + " WHERE ds = (SELECT max(ds) FROM " + table + ")",
                    "VALUES (2)");
            int baselinePartitionNamesCalls = countingMetastore.getPartitionNamesCalls();

            countingMetastore.setMode(ExtremaMode.BOTH);
            countingMetastore.resetCounters();
            assertQuery(
                    session,
                    "SELECT count(*) FROM " + table + " WHERE ds = (SELECT max(ds) FROM " + table + ")",
                    "VALUES (2)");
            assertTrue(countingMetastore.getPartitionColumnExtremaCalls() >= 1);
            // The inner MAX(ds) subquery folds before PickTableLayout, eliminating its partition enumeration call
            assertTrue(
                    countingMetastore.getPartitionNamesCalls() < baselinePartitionNamesCalls,
                    "Expected fewer getPartitionNames calls than baseline " + baselinePartitionNamesCalls
                            + ", got " + countingMetastore.getPartitionNamesCalls());
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testAliasedPartitionFilterCombinesDomains()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_aliased_filter";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, ds varchar) WITH (partitioned_by = ARRAY['ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES " +
                    "(1, '2026-12-01'), (2, '2026-12-02'), (3, '2026-12-04'), (4, '2026-12-05')");

            Session session = sessionWithMetadataOptimization(false);
            countingMetastore.setMode(ExtremaMode.BOTH);
            countingMetastore.resetCounters();

            // Two aliases of the same partition column constrained in one filter must intersect cleanly without throwing
            assertQuery(
                    session,
                    "SELECT min(d1), max(d2) FROM (SELECT ds AS d1, ds AS d2 FROM " + table + ") " +
                            "WHERE d1 >= '2026-12-02' AND d2 <= '2026-12-04'",
                    "VALUES ('2026-12-02', '2026-12-04')");
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    @Test
    public void testDuplicateEmptyGroupingSetsNotCollapsed()
    {
        QueryRunner queryRunner = getQueryRunner();
        String table = "test_bounds_grouping_sets";
        try {
            queryRunner.execute("CREATE TABLE " + table + " (val bigint, ds varchar) WITH (partitioned_by = ARRAY['ds'])");
            queryRunner.execute("INSERT INTO " + table + " VALUES (1, '2026-12-01'), (2, '2026-12-05')");

            Session session = sessionWithMetadataOptimization(false);
            countingMetastore.setMode(ExtremaMode.BOTH);
            countingMetastore.resetCounters();

            // GROUPING SETS ((), ()) has empty groupingKeys but groupingSetCount == 2 and must return 2 rows
            assertQuery(
                    session,
                    "SELECT min(ds), max(ds) FROM " + table + " GROUP BY GROUPING SETS ((), ())",
                    "VALUES ('2026-12-01', '2026-12-05'), ('2026-12-01', '2026-12-05')");
        }
        finally {
            queryRunner.execute("DROP TABLE IF EXISTS " + table);
        }
    }

    private Session sessionWithMetadataOptimization(boolean ignoreStats)
    {
        return Session.builder(getSession())
                .setSystemProperty(OPTIMIZE_METADATA_QUERIES, "true")
                .setSystemProperty(OPTIMIZE_METADATA_QUERIES_IGNORE_STATS, String.valueOf(ignoreStats))
                .build();
    }

    private enum ExtremaMode
    {
        BOTH,
        MAX_ONLY,
        UNSUPPORTED
    }

    private static final class CountingExtremaMetastore
    {
        private final ExtendedHiveMetastore delegate;
        private final AtomicReference<ExtremaMode> mode = new AtomicReference<>(ExtremaMode.BOTH);
        private final AtomicInteger partitionNamesCalls = new AtomicInteger();
        private final AtomicInteger partitionColumnExtremaCalls = new AtomicInteger();
        private final List<Integer> partitionsByNamesBatchSizes = new CopyOnWriteArrayList<>();
        private final List<Integer> partitionStatisticsBatchSizes = new CopyOnWriteArrayList<>();
        // In-memory partition index maintained on writes so computeExtrema never calls delegate.getPartitionNames
        private final Map<String, Set<String>> partitionIndex = new ConcurrentHashMap<>();

        private CountingExtremaMetastore(ExtendedHiveMetastore delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        private static String tableKey(String databaseName, String tableName)
        {
            return databaseName + "." + tableName;
        }

        private void setMode(ExtremaMode newMode)
        {
            mode.set(newMode);
        }

        private void resetCounters()
        {
            partitionNamesCalls.set(0);
            partitionColumnExtremaCalls.set(0);
            partitionsByNamesBatchSizes.clear();
            partitionStatisticsBatchSizes.clear();
        }

        private int getPartitionNamesCalls()
        {
            return partitionNamesCalls.get();
        }

        private int getPartitionColumnExtremaCalls()
        {
            return partitionColumnExtremaCalls.get();
        }

        private List<Integer> getPartitionsByNamesBatchSizes()
        {
            return ImmutableList.copyOf(partitionsByNamesBatchSizes);
        }

        private List<Integer> getPartitionStatisticsBatchSizes()
        {
            return ImmutableList.copyOf(partitionStatisticsBatchSizes);
        }

        private ExtendedHiveMetastore proxy()
        {
            return (ExtendedHiveMetastore) Proxy.newProxyInstance(
                    ExtendedHiveMetastore.class.getClassLoader(),
                    new Class<?>[] {ExtendedHiveMetastore.class},
                    (proxy, method, args) -> {
                        String name = method.getName();
                        if (name.equals("getPartitionColumnExtrema")) {
                            partitionColumnExtremaCalls.incrementAndGet();
                            return computeExtrema(
                                    (MetastoreContext) args[0],
                                    (String) args[1],
                                    (String) args[2],
                                    (List<String>) args[3],
                                    (Map<Column, Domain>) args[4]);
                        }
                        if (name.equals("getPartitionNames")
                                || name.equals("getPartitionNamesByFilter")
                                || name.equals("getPartitionNamesWithVersionByFilter")) {
                            partitionNamesCalls.incrementAndGet();
                        }
                        else if (name.equals("getPartitionsByNames")) {
                            List<?> names = (List<?>) args[3];
                            partitionsByNamesBatchSizes.add(names.size());
                        }
                        else if (name.equals("getPartitionStatistics")) {
                            Set<?> names = (Set<?>) args[3];
                            partitionStatisticsBatchSizes.add(names.size());
                        }
                        try {
                            Object result = method.invoke(delegate, args);
                            recordPartitionMutation(name, args);
                            return result;
                        }
                        catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        }

        @SuppressWarnings("unchecked")
        private void recordPartitionMutation(String methodName, Object[] args)
        {
            if (methodName.equals("addPartitions")) {
                String key = tableKey((String) args[1], (String) args[2]);
                List<PartitionWithStatistics> added = (List<PartitionWithStatistics>) args[3];
                Set<String> partitions = partitionIndex.computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet());
                for (PartitionWithStatistics partition : added) {
                    partitions.add(partition.getPartitionName());
                }
            }
            else if (methodName.equals("dropPartition")) {
                String key = tableKey((String) args[1], (String) args[2]);
                List<String> droppedValues = (List<String>) args[3];
                Set<String> partitions = partitionIndex.get(key);
                if (partitions != null) {
                    partitions.removeIf(partName -> toPartitionValues(partName).equals(droppedValues));
                }
            }
            else if (methodName.equals("dropTable") || methodName.equals("dropTableFromMetastore")) {
                partitionIndex.remove(tableKey((String) args[1], (String) args[2]));
            }
        }

        private Optional<Map<String, PartitionColumnExtrema>> computeExtrema(
                MetastoreContext context,
                String databaseName,
                String tableName,
                List<String> columnNames,
                Map<Column, Domain> partitionPredicates)
        {
            ExtremaMode currentMode = mode.get();
            if (currentMode == ExtremaMode.UNSUPPORTED) {
                return Optional.empty();
            }

            Optional<com.facebook.presto.hive.metastore.Table> table = delegate.getTable(context, databaseName, tableName);
            if (!table.isPresent()) {
                return Optional.empty();
            }
            List<Column> partitionCols = table.get().getPartitionColumns();
            Map<String, Integer> colIndex = new HashMap<>();
            for (int i = 0; i < partitionCols.size(); i++) {
                colIndex.put(partitionCols.get(i).getName(), i);
            }

            Set<String> indexedNames = partitionIndex.getOrDefault(tableKey(databaseName, tableName), ImmutableSet.of());
            List<PartitionNameWithVersion> allPartitions = new ArrayList<>(indexedNames.size());
            for (String partName : indexedNames) {
                allPartitions.add(new PartitionNameWithVersion(partName, Optional.empty()));
            }

            // Simulate an indexed metastore lookup matching partitionPredicates
            List<PartitionNameWithVersion> matching = new ArrayList<>();
            for (PartitionNameWithVersion part : allPartitions) {
                List<String> values = toPartitionValues(part.getPartitionName());
                if (matchesPredicates(values, partitionCols, partitionPredicates)) {
                    matching.add(part);
                }
            }

            Map<String, PartitionColumnExtrema> result = new HashMap<>();
            for (String colName : columnNames) {
                Integer idx = colIndex.get(colName);
                if (idx == null) {
                    return Optional.empty();
                }

                List<PartitionNameWithVersion> nonNull = new ArrayList<>();
                for (PartitionNameWithVersion part : matching) {
                    String val = toPartitionValues(part.getPartitionName()).get(idx);
                    if (!val.equals("__HIVE_DEFAULT_PARTITION__")) {
                        nonNull.add(part);
                    }
                }

                if (nonNull.isEmpty()) {
                    result.put(colName, currentMode == ExtremaMode.MAX_ONLY
                            ? PartitionColumnExtrema.ofMaxOnly(Optional.empty())
                            : PartitionColumnExtrema.empty());
                    continue;
                }

                Comparator<PartitionNameWithVersion> byColValue = Comparator.comparing(
                        p -> toPartitionValues(p.getPartitionName()).get(idx));
                PartitionNameWithVersion minPart = nonNull.stream().min(byColValue).get();
                PartitionNameWithVersion maxPart = nonNull.stream().max(byColValue).get();

                if (currentMode == ExtremaMode.MAX_ONLY) {
                    result.put(colName, PartitionColumnExtrema.ofMaxOnly(Optional.of(maxPart)));
                }
                else {
                    result.put(colName, PartitionColumnExtrema.of(minPart, maxPart));
                }
            }
            return Optional.of(result);
        }

        private static boolean matchesPredicates(
                List<String> values,
                List<Column> partitionCols,
                Map<Column, Domain> predicates)
        {
            if (predicates.isEmpty()) {
                return true;
            }
            for (int i = 0; i < partitionCols.size(); i++) {
                Column col = partitionCols.get(i);
                Domain domain = predicates.get(col);
                if (domain == null || domain.isAll()) {
                    continue;
                }
                if (!domain.includesNullableValue(Slices.utf8Slice(values.get(i)))) {
                    return false;
                }
            }
            return true;
        }
    }
}
