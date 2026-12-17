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
package com.facebook.presto.nativetests;

import com.facebook.presto.testing.ExpectedQueryRunner;
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static com.facebook.presto.nativeworker.NativeQueryRunnerUtils.createNation;
import static com.facebook.presto.nativeworker.PrestoNativeQueryRunnerUtils.javaHiveQueryRunnerBuilder;
import static com.facebook.presto.nativeworker.PrestoNativeQueryRunnerUtils.nativeHiveQueryRunnerBuilder;
import static com.facebook.presto.operator.table.Sequence.SequenceFunctionSplit.DEFAULT_SPLIT_SIZE;
import static com.facebook.presto.sidecar.NativeSidecarPluginQueryRunnerUtils.setupNativeSidecarPlugin;
import static java.lang.Boolean.parseBoolean;
import static java.lang.String.format;

public class TestNativeSequenceFunction
        extends AbstractTestQueryFramework
{
    private String storageFormat;
    private boolean sidecarEnabled;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner expected = nativeHiveQueryRunnerBuilder()
                .setStorageFormat(storageFormat)
                .setAddStorageFormatToPath(true)
                .setUseThrift(true)
                .setCoordinatorSidecarEnabled(sidecarEnabled)
                .setLoadTvfPlugin(true)
                .build();
        if (sidecarEnabled) {
            setupNativeSidecarPlugin(expected);
        }
        return expected;
    }

    @Override
    protected ExpectedQueryRunner createExpectedQueryRunner()
            throws Exception
    {
        return javaHiveQueryRunnerBuilder()
                .setStorageFormat(storageFormat)
                .setAddStorageFormatToPath(true)
                .build();
    }

    @Override
    protected void createTables()
    {
        createNation((QueryRunner) getExpectedQueryRunner());
    }

    @BeforeClass
    @Override
    public void init()
            throws Exception
    {
        storageFormat = System.getProperty("storageFormat", "PARQUET");
        sidecarEnabled = parseBoolean(System.getProperty("sidecarEnabled", "true"));
        super.init();
    }

    @Test
    public void testSequence()
    {
        assertQuery("SELECT * FROM TABLE(sequence(0, 8000, 3))",
                "SELECT * FROM UNNEST(sequence(0, 8000, 3))");

        assertQuery("SELECT * FROM TABLE(sequence(1, 10, 3))",
                "VALUES BIGINT '1', 4, 7, 10");

        assertQuery("SELECT * FROM TABLE(sequence(1, 10, 6))",
                "VALUES BIGINT '1', 7");

        assertQuery("SELECT * FROM TABLE(sequence(-1, -10, -3))",
                "VALUES BIGINT '-1', -4, -7, -10");

        assertQuery("SELECT * FROM TABLE(sequence(-1, -10, -6))",
                "VALUES BIGINT '-1', -7");

        assertQuery("SELECT * FROM TABLE(sequence(-5, 5, 3))",
                "VALUES BIGINT '-5', -2, 1, 4");

        assertQuery("SELECT * FROM TABLE(sequence(5, -5, -3))",
                "VALUES BIGINT '5', 2, -1, -4");

        assertQuery("SELECT * FROM TABLE(sequence(0, 10, 3))",
                "VALUES BIGINT '0', 3, 6, 9");

        assertQuery("SELECT * FROM TABLE(sequence(0, -10, -3))",
                "VALUES BIGINT '0', -3, -6, -9");
    }

    @Test
    public void testDefaultArguments()
    {
        assertQuery("SELECT * FROM TABLE(sequence(stop => 10))",
                "SELECT * FROM UNNEST(sequence(0, 10, 1))");
    }

    @Test
    public void testInvalidArgument()
    {
        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(sequence( " +
                        "                    start => -5," +
                        "                    stop => 10," +
                        "                    step => -2))",
                "(-2 vs. 0) Step must be positive for sequence [-5, 10]");

        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => -5," +
                        "                    step => 2))",
                "(2 vs. 0) Step must be negative for sequence [10, -5]");

        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => null," +
                        "                    stop => -5," +
                        "                    step => 2))",
                "Start is null");

        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => null," +
                        "                    step => 2))",
                "Stop is null");

        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => -5," +
                        "                    step => null))",
                "Step is null");
    }

    @Test
    public void testSingletonSequence()
    {
        assertQuery("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => 10," +
                        "                    step => 2))",
                "VALUES BIGINT '10'");

        assertQuery("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => 10," +
                        "                    step => -2))",
                "VALUES BIGINT '10'");

        assertQuery("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => 10," +
                        "                    step => 0))",
                "VALUES BIGINT '10'");
    }

    @Test
    public void testBigStep()
    {
        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => -5," +
                        "                    step => %s))",
                Long.MIN_VALUE / (DEFAULT_SPLIT_SIZE - 1)), "VALUES BIGINT '10'");

        assertQuery(format("SELECT * " +
                                "FROM TABLE(sequence(" +
                                "                    start => 10," +
                                "                    stop => -5," +
                                "                    step => %s))",
                        Long.MIN_VALUE / (DEFAULT_SPLIT_SIZE - 1) - 1),
                "VALUES BIGINT '10'");

        assertQuery(format("SELECT DISTINCT x - lag(x, 1) OVER(ORDER BY x DESC) \n" +
                                "FROM TABLE(sequence(\n" +
                                "                    start => %s,\n" +
                                "                    stop => BIGINT '%s',\n" +
                                "                    step => %s)) t(x)",
                        Long.MAX_VALUE, Long.MIN_VALUE, Long.MIN_VALUE / (DEFAULT_SPLIT_SIZE - 1) - 1),
                format("VALUES (null), (%s)", Long.MIN_VALUE / (DEFAULT_SPLIT_SIZE - 1) - 1));

        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => 10," +
                        "                    stop => -5," +
                        "                    step => BIGINT '%s'))", Long.MIN_VALUE),
                "VALUES BIGINT '10'");

        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => -5," +
                        "                    stop => 10," +
                        "                    step => %s))", Long.MAX_VALUE / (DEFAULT_SPLIT_SIZE - 1)),
                "VALUES BIGINT '-5'");

        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => -5," +
                        "                    stop => 10," +
                        "                    step => %s))", Long.MAX_VALUE / (DEFAULT_SPLIT_SIZE - 1) + 1),
                "VALUES BIGINT '-5'");

        assertQuery(format("SELECT DISTINCT x - lag(x, 1) OVER(ORDER BY x) " +
                                "FROM TABLE(sequence(" +
                                "                    start => BIGINT '%s'," +
                                "                    stop => %s," +
                                "                    step => %s)) t(x)",
                        Long.MIN_VALUE, Long.MAX_VALUE, Long.MAX_VALUE / (DEFAULT_SPLIT_SIZE - 1) + 1),
                format("VALUES (null), (%s)", Long.MAX_VALUE / (DEFAULT_SPLIT_SIZE - 1) + 1));

        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence(" +
                        "                    start => -5," +
                        "                    stop => 10," +
                        "                    step => %s))", Long.MAX_VALUE),
                "VALUES BIGINT '-5'");
    }

    @Test
    public void testMultipleSplits()
    {
        long sequenceLength = DEFAULT_SPLIT_SIZE * 10 + DEFAULT_SPLIT_SIZE / 2;
        long start = 10;
        long step = 5;
        long stop = start + (sequenceLength - 1) * step;
        assertQuery(format("SELECT count(x), count(DISTINCT x), min(x), max(x) " +
                        "FROM TABLE(sequence( " +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s)) t(x)", start, stop, step),
                format("SELECT BIGINT '%s', BIGINT '%s', BIGINT '%s', BIGINT '%s'", sequenceLength, sequenceLength, start, stop));

        sequenceLength = DEFAULT_SPLIT_SIZE * 4 + DEFAULT_SPLIT_SIZE / 2;
        stop = start + (sequenceLength - 1) * step;
        assertQuery(format("SELECT min(x), max(x) " +
                        "FROM TABLE(sequence(" +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s)) t(x)", start, stop, step),
                format("SELECT BIGINT '%s', BIGINT '%s'", start, stop));

        step = -5;
        stop = start + (sequenceLength - 1) * step;
        assertQuery(format("SELECT max(x), min(x) " +
                        "FROM TABLE(sequence(" +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s)) t(x)", start, stop, step),
                format("SELECT BIGINT '%s', BIGINT '%s'", start, stop));
    }

    @Test
    public void testEdgeValues()
    {
        long start = Long.MIN_VALUE + 15;
        long stop = Long.MIN_VALUE + 3;
        long step = -10;
        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence( " +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s))", start, stop, step),
                format("VALUES (%s), (%s)", start, start + step));

        start = Long.MIN_VALUE + 1 - (DEFAULT_SPLIT_SIZE - 1) * step;
        stop = Long.MIN_VALUE + 1;
        assertQuery(format("SELECT max(x), min(x) " +
                        "FROM TABLE(sequence( " +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s)) t(x)", start, stop, step),
                format("SELECT %s, %s", start, Long.MIN_VALUE + 1));

        start = Long.MAX_VALUE - 15;
        stop = Long.MAX_VALUE - 3;
        step = 10;
        assertQuery(format("SELECT * " +
                        "FROM TABLE(sequence( " +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s))", start, stop, step),
                format("VALUES (%s), (%s)", start, start + step));

        start = Long.MAX_VALUE - 1 - (DEFAULT_SPLIT_SIZE - 1) * step;
        stop = Long.MAX_VALUE - 1;
        assertQuery(format("SELECT min(x), max(x) " +
                        "FROM TABLE(sequence(" +
                        "                    start => %s," +
                        "                    stop => %s," +
                        "                    step => %s)) t(x)", start, stop, step),
                format("SELECT %s, %s", start, Long.MAX_VALUE - 1));
    }

    // The UNION ALL tests below cover several LeafTableFunctionOperator split sources in one
    // query, whose splits are routed to the right operator by plan node id.
    @Test
    public void testUnionAllWithMultipleSequences()
    {
        assertQuery("SELECT 'Even Numbers' AS sequence_type, num AS value " +
                        "FROM TABLE(sequence(0, 100, 2)) AS t(num) " +
                        "UNION ALL " +
                        "SELECT 'Multiples of 5' AS sequence_type, num AS value " +
                        "FROM TABLE(sequence(0, 100, 5)) AS t(num) " +
                        "ORDER BY sequence_type, value",
                "SELECT 'Even Numbers', x FROM UNNEST(sequence(0, 100, 2)) AS t(x) " +
                        "UNION ALL " +
                        "SELECT 'Multiples of 5', x FROM UNNEST(sequence(0, 100, 5)) AS t(x) " +
                        "ORDER BY 1, 2");

        assertQuery("SELECT 'Even Numbers' AS sequence_type, num AS value " +
                        "FROM TABLE(sequence(0, 100, 2)) AS t(num) " +
                        "UNION ALL " +
                        "SELECT 'Multiples of 5' AS sequence_type, num AS value " +
                        "FROM TABLE(sequence(0, 100, 5)) AS t(num) " +
                        "UNION ALL " +
                        "SELECT 'Multiples of 10' AS sequence_type, num AS value " +
                        "FROM TABLE(sequence(0, 100, 10)) AS t(num) " +
                        "ORDER BY sequence_type, value",
                "SELECT 'Even Numbers', x FROM UNNEST(sequence(0, 100, 2)) AS t(x) " +
                        "UNION ALL " +
                        "SELECT 'Multiples of 5', x FROM UNNEST(sequence(0, 100, 5)) AS t(x) " +
                        "UNION ALL " +
                        "SELECT 'Multiples of 10', x FROM UNNEST(sequence(0, 100, 10)) AS t(x) " +
                        "ORDER BY 1, 2");
    }

    @Test
    public void testUnionAllWithAggregation()
    {
        assertQuery("SELECT sequence_type, COUNT(*) AS cnt, MIN(value) AS min_val, MAX(value) AS max_val " +
                        "FROM (" +
                        "  SELECT 'Even Numbers' AS sequence_type, num AS value " +
                        "  FROM TABLE(sequence(0, 100, 2)) AS t(num) " +
                        "  UNION ALL " +
                        "  SELECT 'Odd Numbers' AS sequence_type, num AS value " +
                        "  FROM TABLE(sequence(1, 99, 2)) AS t(num)" +
                        ") " +
                        "GROUP BY sequence_type " +
                        "ORDER BY sequence_type",
                "VALUES ('Even Numbers', BIGINT '51', BIGINT '0', BIGINT '100'), " +
                        "('Odd Numbers', BIGINT '50', BIGINT '1', BIGINT '99')");
    }

    @Test
    public void testUnionAllWithLargeSequences()
    {
        // Each sequence generates multiple splits.
        long sequenceLength = DEFAULT_SPLIT_SIZE * 2;
        long start1 = 0;
        long step1 = 1;
        long stop1 = start1 + (sequenceLength - 1) * step1;

        long start2 = 1000000;
        long step2 = 1;
        long stop2 = start2 + (sequenceLength - 1) * step2;

        assertQuery(format("SELECT sequence_type, COUNT(*) AS cnt, MIN(value) AS min_val, MAX(value) AS max_val " +
                                "FROM (" +
                                "  SELECT 'First' AS sequence_type, num AS value " +
                                "  FROM TABLE(sequence(%s, %s, %s)) AS t(num) " +
                                "  UNION ALL " +
                                "  SELECT 'Second' AS sequence_type, num AS value " +
                                "  FROM TABLE(sequence(%s, %s, %s)) AS t(num)" +
                                ") " +
                                "GROUP BY sequence_type " +
                                "ORDER BY sequence_type",
                        start1, stop1, step1, start2, stop2, step2),
                format("VALUES ('First', BIGINT '%s', BIGINT '%s', BIGINT '%s'), " +
                                "('Second', BIGINT '%s', BIGINT '%s', BIGINT '%s')",
                        sequenceLength, start1, stop1, sequenceLength, start2, stop2));
    }

    @Test
    public void testUnionAllWithJoin()
    {
        assertQuery("SELECT t.name, s.value " +
                        "FROM nation t " +
                        "JOIN (" +
                        "  SELECT num AS value FROM TABLE(sequence(0, 10, 1)) AS t(num) " +
                        "  UNION ALL " +
                        "  SELECT num AS value FROM TABLE(sequence(15, 25, 1)) AS t(num)" +
                        ") s ON t.nationkey = s.value " +
                        "ORDER BY t.name",
                "SELECT name, nationkey FROM nation WHERE nationkey <= 10 OR (nationkey >= 15 AND nationkey <= 24) ORDER BY name");
    }

    @Test
    public void testMultipleUnionAllBranches()
    {
        assertQuery("SELECT type, COUNT(*) AS cnt " +
                        "FROM (" +
                        "  SELECT 'A' AS type, num FROM TABLE(sequence(0, 50, 1)) AS t(num) " +
                        "  UNION ALL " +
                        "  SELECT 'B' AS type, num FROM TABLE(sequence(0, 30, 1)) AS t(num) " +
                        "  UNION ALL " +
                        "  SELECT 'C' AS type, num FROM TABLE(sequence(0, 40, 1)) AS t(num) " +
                        "  UNION ALL " +
                        "  SELECT 'D' AS type, num FROM TABLE(sequence(0, 20, 1)) AS t(num)" +
                        ") " +
                        "GROUP BY type " +
                        "ORDER BY type",
                "VALUES ('A', BIGINT '51'), ('B', BIGINT '31'), ('C', BIGINT '41'), ('D', BIGINT '21')");
    }
}
