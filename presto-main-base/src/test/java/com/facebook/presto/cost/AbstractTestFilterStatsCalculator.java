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
package com.facebook.presto.cost;

import com.facebook.presto.Session;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.metadata.MetadataManager;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.sql.InMemoryExpressionOptimizerProvider;
import com.facebook.presto.sql.TestingRowExpressionTranslator;
import com.facebook.presto.sql.planner.TypeProvider;
import com.facebook.presto.sql.tree.Expression;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.facebook.presto.SystemSessionProperties.DISJOINT_STRING_OR_ESTIMATION_ENABLED;
import static com.facebook.presto.SystemSessionProperties.OPTIMIZER_USE_HISTOGRAMS;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.sql.planner.iterative.rule.test.PlanBuilder.expression;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static java.lang.Double.NEGATIVE_INFINITY;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;

public abstract class AbstractTestFilterStatsCalculator
{
    private static final VarcharType MEDIUM_VARCHAR_TYPE = VarcharType.createVarcharType(100);
    private static final double PINNED_X_EQ_1_OR_X_EQ_3 = 37.5;
    private static final double PINNED_X_LT_0_OR_X_LT_MINUS_7_5 = 375.0;
    private static final double PINNED_X_LT_0_OR_Y_GT_2 = 562.5;
    private static final double PINNED_VARCHAR_IS_NULL_OR_EQ = 344.0;
    private static final double PINNED_TWO_VARCHAR_COLUMNS = 253.0;
    private static final double PINNED_VARCHAR_OR_NUMERIC = 21.75;
    private static final double PINNED_NUMERIC_OR_VARCHAR = 21.75;

    private VariableStatsEstimate xStats;
    private VariableStatsEstimate yStats;
    private VariableStatsEstimate zStats;
    private VariableStatsEstimate leftOpenStats;
    private VariableStatsEstimate rightOpenStats;
    private VariableStatsEstimate unknownRangeStats;
    private VariableStatsEstimate emptyRangeStats;
    private VariableStatsEstimate mediumVarcharStats;
    private VariableStatsEstimate smallVarcharStats;
    private FilterStatsCalculator statsCalculator;
    private PlanNodeStatsEstimate standardInputStatistics;
    private TypeProvider standardTypes;
    private Session session;
    private TestingRowExpressionTranslator translator;

    public AbstractTestFilterStatsCalculator(boolean withHistograms)
    {
        session = testSessionBuilder()
                .setSystemProperty(OPTIMIZER_USE_HISTOGRAMS, Boolean.toString(withHistograms))
                .build();
    }

    /**
     * Returns expressions on a variable with NDV 1 and the expected row count after applying the filter
     * Row count for the input plan node is assumed to be 100
     * @return
     */
    @DataProvider
    public static Object[][] ndv1Expressions()
    {
        return new Object[][] {
                {"name <> 'bar'", 90D}, // 100 * UNKNOWN_FILTER_COEFFICIENT
                {"name <> 'name' AND name <> 'bar'", 81D}, // 100 * UNKNOWN_FILTER_COEFFICIENT * UNKNOWN_FILTER_COEFFICIENT
                {"name <> 'foo' OR name is NULL", 90D}, // 100 * UNKNOWN_FILTER_COEFFICIENT
                {"name is NULL OR name <> 'foo'", 90D}, // 100 * UNKNOWN_FILTER_COEFFICIENT
        };
    }

    @DataProvider
    public static Object[][] inList()
    {
        return new Object[][] {
                {"'one'"},
                {"'one','two'"},
                {"'one','two','three'"},
                {"'one','two','three','four'"},
                {"'one','two','three','four','five'"},
                {"'one','two','three','four','five','six'"},
                {"'one','two','three','four','five','six', 'seven'"}
        };
    }

    @BeforeClass
    public void setUp()
            throws Exception
    {
        xStats = VariableStatsEstimate.builder()
                .setAverageRowSize(4.0)
                .setDistinctValuesCount(40.0)
                .setLowValue(-10.0)
                .setHighValue(10.0)
                .setNullsFraction(0.25)
                .build();
        yStats = VariableStatsEstimate.builder()
                .setAverageRowSize(4.0)
                .setDistinctValuesCount(20.0)
                .setLowValue(0.0)
                .setHighValue(5.0)
                .setNullsFraction(0.5)
                .build();
        zStats = VariableStatsEstimate.builder()
                .setAverageRowSize(4.0)
                .setDistinctValuesCount(5.0)
                .setLowValue(-100.0)
                .setHighValue(100.0)
                .setNullsFraction(0.1)
                .build();
        leftOpenStats = VariableStatsEstimate.builder()
                .setAverageRowSize(4.0)
                .setDistinctValuesCount(50.0)
                .setLowValue(NEGATIVE_INFINITY)
                .setHighValue(15.0)
                .setNullsFraction(0.1)
                .build();
        rightOpenStats = VariableStatsEstimate.builder()
                .setAverageRowSize(4.0)
                .setDistinctValuesCount(50.0)
                .setLowValue(-15.0)
                .setHighValue(POSITIVE_INFINITY)
                .setNullsFraction(0.1)
                .build();
        unknownRangeStats = VariableStatsEstimate.builder()
                .setAverageRowSize(4.0)
                .setDistinctValuesCount(50.0)
                .setLowValue(NEGATIVE_INFINITY)
                .setHighValue(POSITIVE_INFINITY)
                .setNullsFraction(0.1)
                .build();
        emptyRangeStats = VariableStatsEstimate.builder()
                .setAverageRowSize(0.0)
                .setDistinctValuesCount(0.0)
                .setLowValue(NaN)
                .setHighValue(NaN)
                .setNullsFraction(NaN)
                .build();
        mediumVarcharStats = VariableStatsEstimate.builder()
                .setAverageRowSize(85.0)
                .setDistinctValuesCount(165)
                .setLowValue(NEGATIVE_INFINITY)
                .setHighValue(POSITIVE_INFINITY)
                .setNullsFraction(0.34)
                .build();
        smallVarcharStats = VariableStatsEstimate.builder()
                .setAverageRowSize(10.0)
                .setDistinctValuesCount(4)
                .setLowValue(NEGATIVE_INFINITY)
                .setHighValue(POSITIVE_INFINITY)
                .setNullsFraction(0.0)
                .build();
        standardInputStatistics = PlanNodeStatsEstimate.builder()
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), xStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), yStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE), zStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "leftOpen", DOUBLE), leftOpenStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "rightOpen", DOUBLE), rightOpenStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "unknownRange", DOUBLE), unknownRangeStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "emptyRange", DOUBLE), emptyRangeStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "mediumVarchar", MEDIUM_VARCHAR_TYPE), mediumVarcharStats)
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "smallVarchar", MEDIUM_VARCHAR_TYPE), smallVarcharStats)
                .setOutputRowCount(1000.0)
                .build();

        standardTypes = TypeProvider.fromVariables(ImmutableList.<VariableReferenceExpression>builder()
                .add(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "leftOpen", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "rightOpen", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "unknownRange", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "emptyRange", DOUBLE))
                .add(new VariableReferenceExpression(Optional.empty(), "mediumVarchar", MEDIUM_VARCHAR_TYPE))
                .add(new VariableReferenceExpression(Optional.empty(), "smallVarchar", MEDIUM_VARCHAR_TYPE))
                .build());

        MetadataManager metadata = MetadataManager.createTestMetadataManager();
        statsCalculator = new FilterStatsCalculator(metadata, new ScalarStatsCalculator(metadata, new InMemoryExpressionOptimizerProvider(metadata)), new StatsNormalizer());
        translator = new TestingRowExpressionTranslator(MetadataManager.createTestMetadataManager());
    }

    @Test
    public void testBooleanLiteralStats()
    {
        assertExpression("true")
                .equalTo(standardInputStatistics);

        assertExpression("false")
                .outputRowsCount(0.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "leftOpen", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "rightOpen", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "emptyRange", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "unknownRange", DOUBLE), VariableStatsAssertion::empty);

        // `null AND null` is interpreted as null
        assertExpression("cast(null as boolean) AND cast(null as boolean)")
                .outputRowsCount(0.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "leftOpen", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "rightOpen", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "emptyRange", DOUBLE), VariableStatsAssertion::empty)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "unknownRange", DOUBLE), VariableStatsAssertion::empty);

        // more complicated expressions with null
        assertExpression("cast(null as boolean) OR sin(x) > x").outputRowsCount(NaN);

        // RowExpressionInterpreter does more aggressive constant folding than ExpressionInterpreter.
        // For ExpressionInterpreter, cast will return unknown; but RowExpressionInterpreter can actually evaluate cast.
        Expression expression = expression("cast(null as boolean) AND sin(x) > x");
        RowExpression rowExpression = translator.translateAndOptimize(expression, standardTypes);
        PlanNodeStatsEstimate rowExpressionStatsEstimate = statsCalculator.filterStats(standardInputStatistics, rowExpression, session);
        PlanNodeStatsAssertion.assertThat(rowExpressionStatsEstimate).outputRowsCount(0.0);
    }

    @Test
    public void testComparison()
    {
        double lessThan3Rows = 487.5;
        assertExpression("x < 3e0")
                .outputRowsCount(lessThan3Rows)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(-10)
                                .highValue(3)
                                .distinctValuesCount(26)
                                .nullsFraction(0.0));

        assertExpression("-x > -3e0")
                .outputRowsCount(lessThan3Rows);

        for (String minusThree : ImmutableList.of("DECIMAL '-3'", "-3e0", "(4e0-7e0)", "CAST(-3 AS DECIMAL(7,3))"/*, "CAST('1' AS BIGINT) - 4"*/)) {
            for (String xEquals : ImmutableList.of("x = %s", "%s = x", "COALESCE(x * CAST(NULL AS BIGINT), x) = %s", "%s = CAST(x AS DOUBLE)")) {
                assertExpression(format(xEquals, minusThree))
                        .outputRowsCount(18.75)
                        .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                                variableAssert.averageRowSize(4.0)
                                        .lowValue(-3)
                                        .highValue(-3)
                                        .distinctValuesCount(1)
                                        .nullsFraction(0.0));
            }

            for (String xLessThan : ImmutableList.of("x < %s", "%s > x", "%s > CAST(x AS DOUBLE)")) {
                assertExpression(format(xLessThan, minusThree))
                        .outputRowsCount(262.5)
                        .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                                variableAssert.averageRowSize(4.0)
                                        .lowValue(-10)
                                        .highValue(-3)
                                        .distinctValuesCount(14)
                                        .nullsFraction(0.0));
            }
        }
    }

    @Test
    public void testOrStats()
    {
        assertExpression("x < 0e0 OR x < DOUBLE '-7.5'")
                .outputRowsCount(375)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(-10.0)
                                .highValue(0.0)
                                .distinctValuesCount(20.0)
                                .nullsFraction(0.0));

        assertExpression("x = 0e0 OR x = DOUBLE '-7.5'")
                .outputRowsCount(37.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(-7.5)
                                .highValue(0.0)
                                .distinctValuesCount(2.0)
                                .nullsFraction(0.0));

        assertExpression("x = 1e0 OR x = 3e0")
                .outputRowsCount(37.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(1)
                                .highValue(3)
                                .distinctValuesCount(2)
                                .nullsFraction(0));

        assertExpression("x = 1e0 OR 'a' = 'b' OR x = 3e0")
                .outputRowsCount(37.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(1)
                                .highValue(3)
                                .distinctValuesCount(2)
                                .nullsFraction(0));

        assertExpression("x = 1e0 OR (CAST('b' AS VARCHAR(3)) IN (CAST('a' AS VARCHAR(3)), CAST('b' AS VARCHAR(3)))) OR x = 3e0")
                .equalTo(standardInputStatistics);
    }

    @Test
    public void testOrOfStringEqualities()
    {
        // 1000 rows * (1 - 0.34 nulls) / 165 distinct values
        double oneValue = 4.0;
        assertExpression(varcharEquals("mediumVarchar", "a")).outputRowsCount(oneValue);

        // A second equality on the same string column used to look like it kept every row, so the OR
        // collapsed to one branch. Different literals on one column cannot both match, so the branches add.
        assertExpression(varcharEquals("mediumVarchar", "a") + " OR " + varcharEquals("mediumVarchar", "b"))
                .outputRowsCount(2 * oneValue);
        assertExpression(varcharEquals("mediumVarchar", "a") + " OR " + format("mediumVarchar IN (CAST('b' AS %1$s), CAST('c' AS %1$s))", MEDIUM_VARCHAR_TYPE))
                .outputRowsCount(3 * oneValue);
    }

    @Test
    public void testOrOfStringConjunctionsGrowsWithBranches()
    {
        // One (mediumVarchar AND smallVarchar) branch: 4 rows * 1/4
        double oneBranch = 1.0;
        assertExpression(orOfStringConjunctions(1)).outputRowsCount(oneBranch);

        // Branches with different literals cannot both match, so each one adds its rows.
        for (int branches = 2; branches <= 20; branches++) {
            assertExpression(orOfStringConjunctions(branches)).outputRowsCount(branches * oneBranch);
        }

        // Branches that repeat a value of one column still cannot overlap when they differ on the other.
        String sameFirstColumn = format("(%s AND %s) OR (%s AND %s)",
                varcharEquals("mediumVarchar", "m"), varcharEquals("smallVarchar", "s0"),
                varcharEquals("mediumVarchar", "m"), varcharEquals("smallVarchar", "s1"));
        assertExpression(sameFirstColumn).outputRowsCount(2 * oneBranch);
    }

    @Test
    public void testOrOfStringEqualitiesWithDisjointEstimationDisabled()
    {
        // The session property restores the single-branch estimate from before the fix.
        Session disabled = Session.builder(session)
                .setSystemProperty(DISJOINT_STRING_OR_ESTIMATION_ENABLED, "false")
                .build();
        assertExpression(varcharEquals("mediumVarchar", "a") + " OR " + varcharEquals("mediumVarchar", "b"), disabled)
                .outputRowsCount(4.0);
        assertExpression(orOfStringConjunctions(5), disabled)
                .outputRowsCount(1.0);
    }

    @Test
    public void testBalancedOrOfStringConjunctionsAroundBranchLimit()
    {
        // The planner combines disjuncts into a balanced tree. Up to the 1,000 tracked branches, every branch adds.
        assertExpression(balancedOrOfStringConjunctions(0, 999)).outputRowsCount(999.0);

        // Past the limit the top ORs use the overlap estimate, but the subtrees within the limit still add their
        // branches, so the estimate stays at the input row count instead of collapsing to one branch.
        assertExpression(balancedOrOfStringConjunctions(0, 2_500)).outputRowsCount(1000.0);
    }

    private static String balancedOrOfStringConjunctions(int from, int to)
    {
        if (to - from == 1) {
            return format("(%s AND %s)", varcharEquals("mediumVarchar", "m" + (from / 100)), varcharEquals("smallVarchar", "s" + (from % 100)));
        }
        int middle = (from + to) / 2;
        return format("(%s) OR (%s)", balancedOrOfStringConjunctions(from, middle), balancedOrOfStringConjunctions(middle, to));
    }

    private static String varcharEquals(String column, String value)
    {
        return format("%s = CAST('%s' AS %s)", column, value, MEDIUM_VARCHAR_TYPE);
    }

    @Test
    public void testOrEstimatesUnchangedByStringColumnCap()
    {
        // Pinned to the estimates before the cap on ORs over string columns. Each case was already estimated
        // correctly: numeric ranges whose overlap the range math sees, a string IS NULL branch that cannot
        // overlap an equality, ORs over two different string columns, and string and numeric branches mixed.
        for (Map.Entry<String, Double> expected : orEstimatesBeforeStringColumnCap().entrySet()) {
            assertExpression(expected.getKey()).outputRowsCount(expected.getValue());
        }
    }

    private static Map<String, Double> orEstimatesBeforeStringColumnCap()
    {
        return ImmutableMap.<String, Double>builder()
                .put("x = 1e0 OR x = 3e0", PINNED_X_EQ_1_OR_X_EQ_3)
                .put("x < 0e0 OR x < DOUBLE '-7.5'", PINNED_X_LT_0_OR_X_LT_MINUS_7_5)
                .put("x < 0e0 OR y > 2e0", PINNED_X_LT_0_OR_Y_GT_2)
                .put("mediumVarchar IS NULL OR " + varcharEquals("mediumVarchar", "a"), PINNED_VARCHAR_IS_NULL_OR_EQ)
                .put(varcharEquals("mediumVarchar", "a") + " OR " + varcharEquals("smallVarchar", "b"), PINNED_TWO_VARCHAR_COLUMNS)
                .put(varcharEquals("mediumVarchar", "a") + " OR x = 1e0", PINNED_VARCHAR_OR_NUMERIC)
                .put("x = 1e0 OR " + varcharEquals("mediumVarchar", "a"), PINNED_NUMERIC_OR_VARCHAR)
                .build();
    }

    private static String orOfStringConjunctions(int branches)
    {
        return IntStream.range(0, branches)
                .mapToObj(i -> format("(%s AND %s)", varcharEquals("mediumVarchar", "m" + i), varcharEquals("smallVarchar", "s" + i)))
                .collect(joining(" OR "));
    }

    @Test
    public void testUnsupportedExpression()
    {
        assertExpression("sin(x)")
                .outputRowsCountUnknown();
        assertExpression("x = sin(x)")
                .outputRowsCountUnknown();
    }

    @Test
    public void testAndStats()
    {
        assertExpression("x < 0e0 AND x > DOUBLE '-7.5'")
                .outputRowsCount(281.25)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(-7.5)
                                .highValue(0.0)
                                .distinctValuesCount(15.0)
                                .nullsFraction(0.0));

        // Impossible, with symbol-to-expression comparisons
        assertExpression("x = (0e0 + 1e0) AND x = (0e0 + 3e0)")
                .outputRowsCount(0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), VariableStatsAssertion::emptyRange)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), VariableStatsAssertion::emptyRange);

        // first argument unknown
        assertExpression("json_array_contains(JSON '[]', x) AND x < 0e0")
                .outputRowsCount(337.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.lowValue(-10)
                                .highValue(0)
                                .distinctValuesCount(20)
                                .nullsFraction(0));

        // second argument unknown
        assertExpression("x < 0e0 AND json_array_contains(JSON '[]', x)")
                .outputRowsCount(337.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.lowValue(-10)
                                .highValue(0)
                                .distinctValuesCount(20)
                                .nullsFraction(0));

        // both arguments unknown
        assertExpression("json_array_contains(JSON '[11]', x) AND json_array_contains(JSON '[13]', x)")
                .outputRowsCountUnknown();

        assertExpression("'a' IN ('b', 'c') AND unknownRange = 3e0")
                .outputRowsCount(0);
    }

    @Test
    public void testNotStats()
    {
        assertExpression("NOT(x < 0e0)")
                .outputRowsCount(625) // FIXME - nulls shouldn't be restored
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .distinctValuesCount(20.0)
                                .nullsFraction(0.4)) // FIXME - nulls shouldn't be restored
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), variableAssert -> variableAssert.isEqualTo(yStats));

        assertExpression("NOT(x IS NULL)")
                .outputRowsCount(750)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableAssert ->
                        variableAssert.averageRowSize(4.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .distinctValuesCount(40.0)
                                .nullsFraction(0))
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), variableAssert -> variableAssert.isEqualTo(yStats));

        assertExpression("NOT(json_array_contains(JSON '[]', x))")
                .outputRowsCountUnknown();
    }

    @Test
    public void testIsNullFilter()
    {
        assertExpression("x IS NULL")
                .outputRowsCount(250.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(0)
                                .emptyRange()
                                .nullsFraction(1.0));

        assertExpression("emptyRange IS NULL")
                .outputRowsCount(1000.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "emptyRange", DOUBLE), VariableStatsAssertion::empty);
    }

    @Test
    public void testIsNotNullFilter()
    {
        assertExpression("x IS NOT NULL")
                .outputRowsCount(750.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(40.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .nullsFraction(0.0));

        assertExpression("emptyRange IS NOT NULL")
                .outputRowsCount(0.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "emptyRange", DOUBLE), VariableStatsAssertion::empty);
    }

    @Test
    public void testBetweenOperatorFilterLeftOpen()
    {
        // Left side open, cut on open side
        assertExpression("leftOpen BETWEEN DOUBLE '-10' AND 10e0")
                .outputRowsCount(180.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "leftOpen", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(10.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .nullsFraction(0.0));
    }

    @Test
    public void testBetweenOperatorFilterRightOpen()
    {
        // Left side open, cut on open side
        // Right side open, cut on open side
        assertExpression("rightOpen BETWEEN DOUBLE '-10' AND 10e0")
                .outputRowsCount(180.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "rightOpen", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(10.0)
                                .lowValue(-10.0)
                                .highValue(10.0)
                                .nullsFraction(0.0));
    }

    @Test
    public void testBetweenOperatorFilter()
    {
        // Only right side cut
        assertExpression("x BETWEEN 7.5e0 AND 12e0")
                .outputRowsCount(93.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(5.0)
                                .lowValue(7.5)
                                .highValue(10.0)
                                .nullsFraction(0.0));

        // Only left side cut
        assertExpression("x BETWEEN DOUBLE '-12' AND DOUBLE '-7.5'")
                .outputRowsCount(93.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(5.0)
                                .lowValue(-10)
                                .highValue(-7.5)
                                .nullsFraction(0.0));
        assertExpression("x BETWEEN -12e0 AND -7.5e0")
                .outputRowsCount(93.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(5.0)
                                .lowValue(-10)
                                .highValue(-7.5)
                                .nullsFraction(0.0));

        // Both sides cut
        assertExpression("x BETWEEN DOUBLE '-2.5' AND 2.5e0")
                .outputRowsCount(187.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(10.0)
                                .lowValue(-2.5)
                                .highValue(2.5)
                                .nullsFraction(0.0));

        // Both sides cut unknownRange
        assertExpression("unknownRange BETWEEN 2.72e0 AND 3.14e0")
                .outputRowsCount(112.5)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "unknownRange", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(6.25)
                                .lowValue(2.72)
                                .highValue(3.14)
                                .nullsFraction(0.0));

        // Filter all
        assertExpression("y BETWEEN 27.5e0 AND 107e0")
                .outputRowsCount(0.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), VariableStatsAssertion::empty);

        // Filter nothing
        assertExpression("y BETWEEN DOUBLE '-100' AND 100e0")
                .outputRowsCount(500.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(20.0)
                                .lowValue(0.0)
                                .highValue(5.0)
                                .nullsFraction(0.0));

        // Filter non exact match
        assertExpression("z BETWEEN DOUBLE '-100' AND 100e0")
                .outputRowsCount(900.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(5.0)
                                .lowValue(-100.0)
                                .highValue(100.0)
                                .nullsFraction(0.0));

        assertExpression("'a' IN ('a', 'b')").equalTo(standardInputStatistics);
        assertExpression("'a' IN ('b', 'c')").outputRowsCount(0);
        assertExpression("CAST('b' AS VARCHAR(3)) IN (CAST('a' AS VARCHAR(3)), CAST('b' AS VARCHAR(3)))").equalTo(standardInputStatistics);
        assertExpression("CAST('c' AS VARCHAR(3)) IN (CAST('a' AS VARCHAR(3)), CAST('b' AS VARCHAR(3)))").outputRowsCount(0);
    }

    @Test
    public void testSymbolEqualsSameSymbolFilter()
    {
        assertExpression("x = x")
                .outputRowsCount(750)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        VariableStatsEstimate.builder()
                                .setAverageRowSize(4.0)
                                .setDistinctValuesCount(40.0)
                                .setLowValue(-10.0)
                                .setHighValue(10.0)
                                .build());
    }

    @Test(dataProvider = "inList")
    public void testInPredicateWithoutNDV(String inList)
    {
        Expression exp = expression("status IN (" + inList + ")");
        TypeProvider customTypes = TypeProvider.fromVariables(ImmutableList.<VariableReferenceExpression>builder()
                .add(new VariableReferenceExpression(Optional.empty(), "status", MEDIUM_VARCHAR_TYPE))
                .build());

        RowExpression rowExpression = translator.translateAndOptimize(exp, customTypes);

        VariableStatsEstimate nameStats = VariableStatsEstimate.builder()
                // Nulls fraction is known, but NDV is not. Stats propagation should work
                .setNullsFraction(0.0D)
                .build();

        PlanNodeStatsEstimate inputStats = PlanNodeStatsEstimate.builder()
                .addVariableStatistics(new VariableReferenceExpression(Optional.empty(), "status", MEDIUM_VARCHAR_TYPE), nameStats)
                .setOutputRowCount(100D)
                .build();

        PlanNodeStatsEstimate rowExpressionStatsEstimate = statsCalculator.filterStats(inputStats, rowExpression, session);

        // The IN filter should always apply a filter factor between (0,1) (never NaN/0/1)
        int inListLength = inList.split(",").length;
        if (inListLength == 1) {
            // A single entry IN list is equivalent to an infinite range intersect; we use StatisticRange#INFINITE_TO_INFINITE_RANGE_INTERSECT_OVERLAP_HEURISTIC_FACTOR (0.5)
            // as our filter factor, resulting in :  non-null-inputRowCount * 0.5  = 50
            assertEquals(rowExpressionStatsEstimate.getOutputRowCount(), 50D);
        }
        else {
            // Multiple values in the IN list - We sum up the estimates, but cap it to non-null-inputRowCount * CEIL_IN_PREDICATE_UPPER_BOUND_COEFFICIENT  = 80 in this case
            assertEquals(rowExpressionStatsEstimate.getOutputRowCount(), 80D);
        }
    }

    @Test(dataProvider = "inList")
    public void testNotInPredicateEstimateIsNeverZero(String inList)
    {
        RowExpression rowExpression = translator.translateAndOptimize(expression("mediumVarchar NOT IN (" + inList + ")"), standardTypes);
        PlanNodeStatsEstimate rowExpressionStatsEstimate = statsCalculator.filterStats(standardInputStatistics, rowExpression, session);

        assertNotEquals(rowExpressionStatsEstimate.getOutputRowCount(), 0D, 0.0001D);
    }

    @Test
    public void testInPredicateFilter()
    {
        assertExpression("x IN (null)").outputRowsCount(0.0);

        // One value in range
        assertExpression("x IN (7.5e0)")
                .outputRowsCount(18.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(1.0)
                                .lowValue(7.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));
        assertExpression("x IN (DOUBLE '-7.5')")
                .outputRowsCount(18.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(1.0)
                                .lowValue(-7.5)
                                .highValue(-7.5)
                                .nullsFraction(0.0));
        assertExpression("x IN (BIGINT '2' + 5.5e0)")
                .outputRowsCount(18.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(1.0)
                                .lowValue(7.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));
        assertExpression("x IN (-7.5e0)")
                .outputRowsCount(18.75)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(1.0)
                                .lowValue(-7.5)
                                .highValue(-7.5)
                                .nullsFraction(0.0));

        // Multiple values in range
        assertExpression("x IN (1.5e0, 2.5e0, 7.5e0)")
                .outputRowsCount(56.25)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(3.0)
                                .lowValue(1.5)
                                .highValue(7.5)
                                .nullsFraction(0.0))
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), variableStats ->
                        // Symbol not involved in the comparison should have stats basically unchanged
                        variableStats.distinctValuesCount(20.0)
                                .lowValue(0.0)
                                .highValue(5)
                                .nullsFraction(0.5));

        // Multiple values some in some out of range
        assertExpression("x IN (DOUBLE '-42', 1.5e0, 2.5e0, 7.5e0, 314e0)")
                .outputRowsCount(56.25)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "x", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(3.0)
                                .lowValue(1.5)
                                .highValue(7.5)
                                .nullsFraction(0.0));

        // Multiple values in unknown range
        assertExpression("unknownRange IN (DOUBLE '-42', 1.5e0, 2.5e0, 7.5e0, 314e0)")
                .outputRowsCount(90.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "unknownRange", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(5.0)
                                .lowValue(-42.0)
                                .highValue(314.0)
                                .nullsFraction(0.0));

        // Casted literals as value
        assertExpression(format("mediumVarchar IN (CAST('abc' AS %s))", MEDIUM_VARCHAR_TYPE.toString()))
                .outputRowsCount(4)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "mediumVarchar", MEDIUM_VARCHAR_TYPE), variableStats ->
                        variableStats.distinctValuesCount(1)
                                .nullsFraction(0.0));

        assertExpression(format("mediumVarchar IN (CAST('abc' AS %1$s), CAST('def' AS %1$s))", MEDIUM_VARCHAR_TYPE.toString()))
                .outputRowsCount(8)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "mediumVarchar", MEDIUM_VARCHAR_TYPE), variableStats ->
                        variableStats.distinctValuesCount(2)
                                .nullsFraction(0.0));

        // No value in range
        assertExpression("y IN (DOUBLE '-42', 6e0, 31.1341e0, DOUBLE '-0.000000002', 314e0)")
                .outputRowsCount(0.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "y", DOUBLE), VariableStatsAssertion::empty);

        // More values in range than distinct values
        assertExpression("z IN (DOUBLE '-1', 3.14e0, 0e0, 1e0, 2e0, 3e0, 4e0, 5e0, 6e0, 7e0, 8e0, DOUBLE '-2')")
                // Range estimate is never the full-range, it's non-null count * CEIL_IN_PREDICATE_UPPER_BOUND_COEFFICIENT
                .outputRowsCount(720.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(5.0)
                                .lowValue(-2.0)
                                .highValue(8.0)
                                .nullsFraction(0.0));

        // Values in weird order
        assertExpression("z IN (DOUBLE '-1', 1e0, 0e0)")
                .outputRowsCount(540.0)
                .variableStats(new VariableReferenceExpression(Optional.empty(), "z", DOUBLE), variableStats ->
                        variableStats.distinctValuesCount(3.0)
                                .lowValue(-1.0)
                                .highValue(1.0)
                                .nullsFraction(0.0));
    }

    @Test(dataProvider = "ndv1Expressions")
    public void testNotEqualsOnVariablesWithNDV1(String expressionStr, double expectedOutputRowsCount)
    {
        Expression exp = expression(expressionStr);

        VariableReferenceExpression name = new VariableReferenceExpression(Optional.empty(), "name", MEDIUM_VARCHAR_TYPE);
        TypeProvider customTypes = TypeProvider.fromVariables(ImmutableList.<VariableReferenceExpression>builder()
                .add(name)
                .build());

        RowExpression rowExpression = translator.translateAndOptimize(exp, customTypes);

        VariableStatsEstimate nameStats = VariableStatsEstimate.builder()
                .setNullsFraction(0D)
                .setDistinctValuesCount(1D)
                .build();

        PlanNodeStatsEstimate rowExpressionStatsEstimate = statsCalculator.filterStats(PlanNodeStatsEstimate.builder()
                .addVariableStatistics(name, nameStats)
                .setOutputRowCount(100D)
                .build(), rowExpression, session);

        PlanNodeStatsAssertion.assertThat(rowExpressionStatsEstimate)
                .outputRowsCount(expectedOutputRowsCount)
                // Variable Stats remains unchanged
                .variableStats(name, variableStats -> variableStats.distinctValuesCount(1D).nullsFraction(0D));
    }

    protected PlanNodeStatsAssertion assertExpression(String expression)
    {
        return assertExpression(expression(expression), session);
    }

    private PlanNodeStatsAssertion assertExpression(String expression, Session session)
    {
        return assertExpression(expression(expression), session);
    }

    private PlanNodeStatsAssertion assertExpression(Expression expression, Session session)
    {
        // assert both visitors yield the same result
        RowExpression rowExpression = translator.translateAndOptimize(expression, standardTypes);
        PlanNodeStatsEstimate expressionStatsEstimate = statsCalculator.filterStats(standardInputStatistics, expression, session, standardTypes);
        PlanNodeStatsEstimate rowExpressionStatsEstimate = statsCalculator.filterStats(standardInputStatistics, rowExpression, session);
        assertEquals(expressionStatsEstimate, rowExpressionStatsEstimate);

        return PlanNodeStatsAssertion.assertThat(expressionStatsEstimate);
    }
}
