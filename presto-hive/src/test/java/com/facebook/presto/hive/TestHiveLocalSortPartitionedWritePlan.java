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
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.facebook.presto.SystemSessionProperties.LOCAL_HASH_SORT_PARTITIONED_WRITE;
import static com.facebook.presto.SystemSessionProperties.LOCAL_SORT_PARTITIONED_WRITE;
import static com.facebook.presto.SystemSessionProperties.REDISTRIBUTE_WRITES;
import static com.facebook.presto.SystemSessionProperties.SCALE_WRITERS;
import static com.facebook.presto.SystemSessionProperties.TASK_PARTITIONED_WRITER_COUNT;
import static com.facebook.presto.SystemSessionProperties.TASK_WRITER_COUNT;
import static com.facebook.presto.hive.HiveQueryRunner.HIVE_CATALOG;
import static com.facebook.presto.hive.HiveSessionProperties.SHUFFLE_PARTITIONED_COLUMNS_FOR_TABLE_WRITE;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.tpch.TpchTable.ORDERS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class TestHiveLocalSortPartitionedWritePlan
        extends AbstractTestQueryFramework
{
    private static final String INSERT = "INSERT INTO %s SELECT orderkey, comment, '2026-11-17', CAST(orderkey %% 4 AS VARCHAR) FROM orders";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.createQueryRunner(ImmutableList.of(ORDERS), ImmutableMap.of(), Optional.empty());
    }

    @Test
    public void testSortRunsInsideTheSourceFragmentAndRowsAreUnchanged()
    {
        createTarget("local_sort_on");
        createTarget("local_sort_off");
        try {
            String plan = explain(session(true, false), "local_sort_on");
            List<String> writerFragment = fragmentContaining(plan, "TableWriter");
            int writer = indexOf(writerFragment, "TableWriter");
            int project = indexOf(writerFragment, "- Project");
            int sort = indexOf(writerFragment, "PartialSort");
            int rowId = indexOf(writerFragment, "AssignUniqueId");
            int gather = indexOf(writerFragment, "LocalExchange");
            int scan = indexOf(writerFragment, "Scan");
            assertTrue(writer < project && project < sort && sort < rowId && rowId < gather && gather < scan,
                    "expected TableWriter > Project > PartialSort > AssignUniqueId > LocalExchange > TableScan in one fragment:\n" + String.join("\n", writerFragment));
            assertNoExchangeBetween(writerFragment, writer, sort);
            String dsVariable = writerFragment.get(indexOf(writerFragment, "ds := ")).trim().split(" ")[2];
            String ushardVariable = writerFragment.get(indexOf(writerFragment, "ushard := ")).trim().split(" ")[2];
            assertTrue(writerFragment.get(sort).contains("[" + dsVariable + " ASC_NULLS_LAST, " + ushardVariable + " ASC_NULLS_LAST, row_id"), writerFragment.get(sort));
            assertFalse(writerFragment.stream().anyMatch(line -> line.contains("RemoteSource")), "no remote exchange under the writer");

            assertUpdate(session(true, false), String.format(INSERT, "local_sort_on"), 15000);
            assertUpdate(session(false, false), String.format(INSERT, "local_sort_off"), 15000);
            assertQuery(
                    "SELECT orderkey, comment, ds, ushard FROM local_sort_on",
                    "SELECT orderkey, comment, '2026-11-17', CAST(orderkey % 4 AS VARCHAR) FROM orders");
            assertEquals(
                    computeActual("SELECT ushard, count(*) FROM local_sort_on GROUP BY 1").getMaterializedRows().stream().collect(ImmutableSet.toImmutableSet()),
                    computeActual("SELECT ushard, count(*) FROM local_sort_off GROUP BY 1").getMaterializedRows().stream().collect(ImmutableSet.toImmutableSet()));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS local_sort_on");
            assertUpdate("DROP TABLE IF EXISTS local_sort_off");
        }
    }

    @Test
    public void testLocalHashSortKeepsRowsInsideTheSourceFragment()
    {
        createTarget("local_hash_sort_on");
        createTarget("local_hash_sort_off");
        try {
            String plan = explain(localHashSession(true), "local_hash_sort_on");
            String planOff = explain(localHashSession(false), "local_hash_sort_off");
            assertEquals(plan.split("\nFragment ").length, planOff.split("\nFragment ").length, "the rule must not add a fragment");
            List<String> writerFragment = fragmentContaining(plan, "TableWriter");
            int writer = indexOf(writerFragment, "TableWriter");
            int project = indexOf(writerFragment, "- Project");
            int sort = indexOf(writerFragment, "PartialSort");
            int rowId = indexOf(writerFragment, "AssignUniqueId");
            int hash = indexOf(writerFragment, "LocalExchange");
            int scan = indexOf(writerFragment, "Scan");
            assertTrue(writer < project && project < sort && sort < rowId && rowId < hash && hash < scan,
                    "expected TableWriter > Project > PartialSort > AssignUniqueId > LocalExchange > TableScan in one fragment:\n" + String.join("\n", writerFragment));
            assertNoExchangeBetween(writerFragment, writer, sort);
            String dsVariable = writerFragment.get(indexOf(writerFragment, "ds := ")).trim().split(" ")[2];
            String ushardVariable = writerFragment.get(indexOf(writerFragment, "ushard := ")).trim().split(" ")[2];
            assertTrue(writerFragment.get(hash).contains("[HASH]") && writerFragment.get(hash).contains(dsVariable) && writerFragment.get(hash).contains(ushardVariable),
                    "local hash on the partition columns: " + writerFragment.get(hash));
            assertEquals(writerFragment.stream().filter(line -> line.contains("LocalExchange")).count(), 1L, "the hash exchange replaces the writer gather");
            assertFalse(writerFragment.stream().anyMatch(line -> line.contains("RemoteSource")), "no remote exchange under the writer");

            assertUpdate(localHashSession(true), String.format(INSERT, "local_hash_sort_on"), 15000);
            assertUpdate(localHashSession(false), String.format(INSERT, "local_hash_sort_off"), 15000);
            assertQuery(
                    "SELECT orderkey, comment, ds, ushard FROM local_hash_sort_on",
                    "SELECT orderkey, comment, '2026-11-17', CAST(orderkey % 4 AS VARCHAR) FROM orders");
            assertEquals(
                    computeActual("SELECT ushard, count(*) FROM local_hash_sort_on GROUP BY 1").getMaterializedRows().stream().collect(ImmutableSet.toImmutableSet()),
                    computeActual("SELECT ushard, count(*) FROM local_hash_sort_off GROUP BY 1").getMaterializedRows().stream().collect(ImmutableSet.toImmutableSet()));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS local_hash_sort_on");
            assertUpdate("DROP TABLE IF EXISTS local_hash_sort_off");
        }
    }

    @Test
    public void testPlanUnchangedWhenDisabledOrSingleWriterRequired()
    {
        createTarget("local_sort_skip");
        try {
            assertFalse(explain(session(false, false), "local_sort_skip").contains("PartialSort"));
            assertFalse(explain(session(false, false), "local_sort_skip").contains("AssignUniqueId"));
            assertFalse(explain(session(true, true), "local_sort_skip").contains("PartialSort"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS local_sort_skip");
        }
    }

    private void createTarget(String name)
    {
        assertUpdate(String.format(
                "CREATE TABLE %s (orderkey BIGINT, comment VARCHAR, ds VARCHAR, ushard VARCHAR) WITH (partitioned_by = ARRAY['ds', 'ushard'])",
                name));
    }

    private Session session(boolean localSort, boolean shufflePartitionedColumns)
    {
        return Session.builder(getSession())
                .setSystemProperty(LOCAL_SORT_PARTITIONED_WRITE, Boolean.toString(localSort))
                .setSystemProperty(TASK_WRITER_COUNT, "1")
                .setSystemProperty(SCALE_WRITERS, "false")
                .setSystemProperty(REDISTRIBUTE_WRITES, "false")
                .setCatalogSessionProperty(HIVE_CATALOG, SHUFFLE_PARTITIONED_COLUMNS_FOR_TABLE_WRITE, Boolean.toString(shufflePartitionedColumns))
                .build();
    }

    private Session localHashSession(boolean localHashSort)
    {
        return Session.builder(session(false, false))
                .setSystemProperty(LOCAL_HASH_SORT_PARTITIONED_WRITE, Boolean.toString(localHashSort))
                .setSystemProperty(TASK_PARTITIONED_WRITER_COUNT, "8")
                .build();
    }

    private String explain(Session session, String table)
    {
        return (String) computeActual(session, "EXPLAIN (TYPE DISTRIBUTED) " + String.format(INSERT, table)).getOnlyValue();
    }

    private static List<String> fragmentContaining(String plan, String marker)
    {
        return Arrays.stream(plan.split("\nFragment "))
                .filter(fragment -> fragment.contains(marker))
                .map(fragment -> Arrays.stream(fragment.split("\n")).collect(toImmutableList()))
                .collect(ImmutableList.toImmutableList())
                .get(0);
    }

    private static void assertNoExchangeBetween(List<String> lines, int from, int to)
    {
        List<String> between = lines.subList(from + 1, to);
        assertFalse(between.stream().anyMatch(line -> line.contains("Exchange") || line.contains("RemoteSource")),
                "an exchange between the writer and the sort interleaves the sorted streams:\n" + String.join("\n", lines));
    }

    private static int indexOf(List<String> lines, String marker)
    {
        for (int i = 0; i < lines.size(); i++) {
            if (lines.get(i).contains(marker)) {
                return i;
            }
        }
        throw new AssertionError("missing " + marker + " in:\n" + String.join("\n", lines));
    }
}
