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
package com.facebook.presto.sql.planner.iterative.rule;

import com.facebook.presto.Session;
import com.facebook.presto.cost.StatsProvider;
import com.facebook.presto.metadata.Metadata;
import com.facebook.presto.spi.plan.FilterNode;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.ProjectNode;
import com.facebook.presto.spi.relation.CallExpression;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.SpecialFormExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.sql.planner.assertions.MatchResult;
import com.facebook.presto.sql.planner.assertions.Matcher;
import com.facebook.presto.sql.planner.assertions.PlanMatchPattern;
import com.facebook.presto.sql.planner.assertions.SymbolAliases;
import com.facebook.presto.sql.planner.iterative.Rule;
import com.facebook.presto.sql.planner.iterative.rule.test.BaseRuleTest;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.facebook.presto.SystemSessionProperties.REWRITE_CASE_TO_MAP_INPUT_FILTER;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.VarcharType.createVarcharType;
import static com.facebook.presto.expressions.LogicalRowExpressions.extractConjuncts;
import static com.facebook.presto.spi.relation.SpecialFormExpression.Form.IN;
import static com.facebook.presto.spi.relation.SpecialFormExpression.Form.SWITCH;
import static com.facebook.presto.sql.planner.assertions.MatchResult.NO_MATCH;
import static com.facebook.presto.sql.planner.assertions.MatchResult.match;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.node;
import static com.facebook.presto.sql.planner.assertions.PlanMatchPattern.values;
import static com.facebook.presto.sql.planner.iterative.rule.test.PlanBuilder.assignment;
import static com.facebook.presto.sql.relational.Expressions.constant;
import static com.facebook.presto.sql.relational.Expressions.specialForm;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static java.util.stream.Collectors.joining;

public class TestRewriteCaseToMap
        extends BaseRuleTest
{
    private static final VariableReferenceExpression X = new VariableReferenceExpression(Optional.empty(), "x", INTEGER);
    private static final String CASE = "CASE WHEN x IN (1, 2) THEN 'a' WHEN x = 3 THEN 'b' WHEN x = 4 THEN 'b' ELSE 'c' END";

    @Test
    public void testAddsInputFilterForIn()
    {
        assertFilter(CASE + " IN ('b')", "true", Optional.of(xIn(3, 4)));
    }

    @Test
    public void testAddsInputFilterForEquals()
    {
        assertFilter(CASE + " = 'a'", "true", Optional.of(xIn(1, 2)));
        assertFilter("'a' = " + CASE, "true", Optional.of(xIn(1, 2)));
    }

    @Test
    public void testAddsInputFilterForSeveralValues()
    {
        assertFilter(CASE + " IN ('a', 'b')", "true", Optional.of(xIn(1, 2, 3, 4)));
    }

    @Test
    public void testAddsInputFilterForSimpleCase()
    {
        assertFilter("CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END = 'b'", "true", Optional.of(xIn(2)));
    }

    @Test
    public void testFirstMatchingWhenWins()
    {
        // x = 1 matches the first WHEN, so only 2 maps to 'b'
        assertFilter("CASE WHEN x = 1 THEN 'a' WHEN x IN (1, 2) THEN 'b' ELSE 'c' END = 'b'", "true", Optional.of(xIn(2)));
    }

    @Test
    public void testNoInputFilterWhenElseMatches()
    {
        // a NULL or unlisted x passes through ELSE, which an IN on x would wrongly reject
        assertFilter(CASE + " IN ('c')", "true", Optional.empty());
        assertFilter(CASE + " IN ('b', 'c')", "true", Optional.empty());
    }

    @Test
    public void testFalseWhenNoKeyMatches()
    {
        assertFilter(CASE + " = 'z'", "true", Optional.of(constant(false, BOOLEAN)));
    }

    @Test
    public void testNoInputFilterForNullTarget()
    {
        assertFilter(CASE + " IN ('b', NULL)", "true", Optional.empty());
    }

    @Test
    public void testNoInputFilterForComputedInput()
    {
        assertFilter("CASE WHEN x + 1 = 2 THEN 'a' WHEN x + 1 = 3 THEN 'b' ELSE 'c' END = 'b'", "true", Optional.empty());
    }

    @Test
    public void testNoInputFilterForFloatingPointResult()
    {
        // 0.0 and -0.0 are SQL-equal but different constants, so the CASE values cannot be matched safely
        assertFoldedFilter("CASE WHEN x = 1 THEN 0.0E0 WHEN x = 2 THEN 1.0E0 ELSE 2.0E0 END = -0.0E0", Optional.empty());
        assertFoldedFilter("CASE WHEN x = 1 THEN 1.0E0 WHEN x = 2 THEN 2.0E0 ELSE -0.0E0 END IN (1.0E0, 0.0E0)", Optional.empty());
        assertFoldedFilter("CASE WHEN x = 1 THEN REAL '0.0' WHEN x = 2 THEN REAL '1.0' ELSE REAL '2.0' END = REAL '-0.0'", Optional.empty());
    }

    @Test
    public void testAddsInputFilterForDecimalAndDateResult()
    {
        assertFoldedFilter("CASE WHEN x = 1 THEN DECIMAL '1.5' WHEN x = 2 THEN DECIMAL '2.5' ELSE DECIMAL '0.0' END = DECIMAL '2.5'", Optional.of(xIn(2)));
        assertFoldedFilter("CASE WHEN x = 1 THEN DATE '2026-01-01' WHEN x = 2 THEN DATE '2026-01-02' END = DATE '2026-01-01'", Optional.of(xIn(1)));
    }

    @Test
    public void testDoesNotFireForCaseWithoutWhen()
    {
        // a SWITCH with only its input and ELSE has no keys to map
        RowExpression caseWithoutWhen = specialForm(SWITCH, createVarcharType(1), X, constant(utf8Slice("c"), createVarcharType(1)));
        tester().assertThat(new RewriteCaseToMap(getFunctionManager()).filterRowExpressionRewriteRule())
                .setSystemProperty(REWRITE_CASE_TO_MAP_INPUT_FILTER, "true")
                .on(p -> {
                    VariableReferenceExpression x = p.variable("x", INTEGER);
                    return p.filter(specialForm(IN, BOOLEAN, caseWithoutWhen, constant(utf8Slice("b"), createVarcharType(1))), p.values(x));
                })
                .doesNotFire();
    }

    @Test
    public void testNoInputFilterWhenDisabled()
    {
        assertFilter(CASE + " IN ('b')", "false", Optional.empty());
    }

    @DataProvider
    public static Object[][] caseShapes()
    {
        List<Object[]> shapes = new ArrayList<>();
        for (int branches = 1; branches <= 3; branches++) {
            for (boolean hasElse : new boolean[] {true, false}) {
                for (boolean simple : new boolean[] {true, false}) {
                    shapes.add(new Object[] {branches, hasElse, simple});
                }
            }
        }
        return shapes.toArray(new Object[0][]);
    }

    // Every combination of 1-3 WHEN branches, with and without ELSE, simple and searched CASE (searched CASE mixes
    // `x = k` and `x IN (k1, k2)` branches), compared with one matching constant, several, the ELSE value, a
    // constant no branch produces, and NULL.
    @Test(dataProvider = "caseShapes")
    public void testCaseShapes(int branches, boolean hasElse, boolean simple)
    {
        StringBuilder sql = new StringBuilder(simple ? "CASE x" : "CASE");
        List<List<Long>> branchKeys = new ArrayList<>();
        for (int i = 1; i <= branches; i++) {
            List<Long> keys = simple || i % 2 == 0 ? ImmutableList.of(10L * i) : ImmutableList.of(10L * i, 10L * i + 1);
            branchKeys.add(keys);
            if (simple) {
                sql.append(" WHEN ").append(keys.get(0));
            }
            else if (keys.size() == 1) {
                sql.append(" WHEN x = ").append(keys.get(0));
            }
            else {
                sql.append(" WHEN x IN (").append(keys.stream().map(String::valueOf).collect(joining(", "))).append(")");
            }
            sql.append(" THEN ").append(100 + i);
        }
        if (hasElse) {
            sql.append(" ELSE 999");
        }
        String caseExpression = sql.append(" END").toString();

        assertFilter(caseExpression + " = 101", "true", Optional.of(xIn(branchKeys.get(0))));
        assertFilter("101 = " + caseExpression, "true", Optional.of(xIn(branchKeys.get(0))));
        assertFilter(caseExpression + " IN (" + (100 + branches) + ")", "true", Optional.of(xIn(branchKeys.get(branches - 1))));
        if (branches > 1) {
            String allValues = IntStream.rangeClosed(1, branches).mapToObj(i -> String.valueOf(100 + i)).collect(joining(", "));
            List<Long> allKeys = branchKeys.stream().flatMap(List::stream).collect(toImmutableList());
            assertFilter(caseExpression + " IN (" + allValues + ")", "true", Optional.of(xIn(allKeys)));
        }
        // With an ELSE, 999 is the ELSE value: an unlisted or NULL x passes, so the comparison is kept. Without an
        // ELSE (ELSE NULL), no x produces 999, so the comparison is FALSE.
        assertFilter(caseExpression + " = 999", "true", hasElse ? Optional.empty() : Optional.of(constant(false, BOOLEAN)));
        assertFilter(caseExpression + " IN (101, 999)", "true", hasElse ? Optional.empty() : Optional.of(xIn(branchKeys.get(0))));
        assertFilter(caseExpression + " = 555", "true", Optional.of(constant(false, BOOLEAN)));
        assertFilter(caseExpression + " = NULL", "true", Optional.empty());
        assertFilter(caseExpression + " IN (101, NULL)", "true", Optional.empty());
        assertFilter(caseExpression + " = 101", "false", Optional.empty());
    }

    @Test
    public void testKeepsOtherConjuncts()
    {
        tester().assertThat(new RewriteCaseToMap(getFunctionManager()).filterRowExpressionRewriteRule())
                .setSystemProperty(REWRITE_CASE_TO_MAP_INPUT_FILTER, "true")
                .on(p -> {
                    VariableReferenceExpression x = p.variable("x", INTEGER);
                    VariableReferenceExpression y = p.variable("y", INTEGER);
                    return p.filter(p.rowExpression(CASE + " = 'b' AND y > 5"), p.values(x, y));
                })
                .matches(node(FilterNode.class, values("x", "y"))
                        .with(new FilterMatcher(Optional.of(xIn(3, 4)), 2)));
    }

    @Test
    public void testNoInputFilterInProjection()
    {
        tester().assertThat(new RewriteCaseToMap(getFunctionManager()).projectRowExpressionRewriteRule())
                .setSystemProperty(REWRITE_CASE_TO_MAP_INPUT_FILTER, "true")
                .on(p -> {
                    VariableReferenceExpression x = p.variable("x", INTEGER);
                    return p.project(
                            assignment(p.variable("b", BOOLEAN), p.rowExpression(CASE + " IN ('b')")),
                            p.values(x));
                })
                .matches(node(ProjectNode.class, values("x"))
                        .with(new Matcher()
                        {
                            @Override
                            public boolean shapeMatches(PlanNode planNode)
                            {
                                return planNode instanceof ProjectNode;
                            }

                            @Override
                            public MatchResult detailMatches(PlanNode planNode, StatsProvider stats, Session session, Metadata metadata, SymbolAliases symbolAliases)
                            {
                                // the CASE comparison is kept as a comparison of the map lookup, and no IN on x is added:
                                // a projection must keep the comparison's value, including NULL for a NULL x
                                RowExpression assignment = ((ProjectNode) planNode).getAssignments().getExpressions().iterator().next();
                                return containsElementAt(assignment) && !containsSwitch(assignment) && !containsInputIn(assignment) ? match() : NO_MATCH;
                            }
                        }));
    }

    private void assertFilter(String predicate, String inputFilterEnabled, Optional<RowExpression> expectedInputFilter)
    {
        PlanMatchPattern expected = node(FilterNode.class, values("x"))
                .with(new FilterMatcher(expectedInputFilter, 1));
        tester().assertThat(new RewriteCaseToMap(getFunctionManager()).filterRowExpressionRewriteRule())
                .setSystemProperty(REWRITE_CASE_TO_MAP_INPUT_FILTER, inputFilterEnabled)
                .on(p -> {
                    VariableReferenceExpression x = p.variable("x", INTEGER);
                    return p.filter(p.rowExpression(predicate), p.values(x));
                })
                .matches(expected);
    }

    // Folds casts and negations of literals into constants first, as constant folding does before this rule runs.
    private void assertFoldedFilter(String predicate, Optional<RowExpression> expectedInputFilter)
    {
        tester().assertThat(ImmutableSet.<Rule<?>>builder()
                        .addAll(new SimplifyRowExpressions(getMetadata(), getExpressionManager()).rules())
                        .add(new RewriteCaseToMap(getFunctionManager()).filterRowExpressionRewriteRule())
                        .build())
                .setSystemProperty(REWRITE_CASE_TO_MAP_INPUT_FILTER, "true")
                .on(p -> {
                    VariableReferenceExpression x = p.variable("x", INTEGER);
                    return p.filter(p.rowExpression(predicate), p.values(x));
                })
                .matches(node(FilterNode.class, values("x")).with(new FilterMatcher(expectedInputFilter, 1)));
    }

    private static RowExpression xIn(List<Long> keys)
    {
        return xIn(keys.stream().mapToLong(Long::longValue).toArray());
    }

    private static RowExpression xIn(long... keys)
    {
        ImmutableList.Builder<RowExpression> arguments = ImmutableList.<RowExpression>builder().add(X);
        for (long key : keys) {
            arguments.add(constant(key, INTEGER));
        }
        return specialForm(IN, BOOLEAN, arguments.build());
    }

    private static boolean containsElementAt(RowExpression expression)
    {
        if (expression instanceof CallExpression && ((CallExpression) expression).getDisplayName().equalsIgnoreCase("element_at")) {
            return true;
        }
        return expression.getChildren().stream().anyMatch(TestRewriteCaseToMap::containsElementAt);
    }

    private static boolean containsInputIn(RowExpression expression)
    {
        if (expression instanceof SpecialFormExpression && ((SpecialFormExpression) expression).getForm() == IN && expression.getChildren().get(0).equals(X)) {
            return true;
        }
        return expression.getChildren().stream().anyMatch(TestRewriteCaseToMap::containsInputIn);
    }

    private static boolean containsSwitch(RowExpression expression)
    {
        if (expression instanceof SpecialFormExpression && ((SpecialFormExpression) expression).getForm() == SWITCH) {
            return true;
        }
        return expression.getChildren().stream().anyMatch(TestRewriteCaseToMap::containsSwitch);
    }

    // Checks the conjunct count and whether the CASE comparison was replaced by the expected IN on x (or FALSE).
    private static class FilterMatcher
            implements Matcher
    {
        private final Optional<RowExpression> expectedInputFilter;
        private final int expectedConjuncts;

        private FilterMatcher(Optional<RowExpression> expectedInputFilter, int expectedConjuncts)
        {
            this.expectedInputFilter = expectedInputFilter;
            this.expectedConjuncts = expectedConjuncts;
        }

        @Override
        public boolean shapeMatches(PlanNode node)
        {
            return node instanceof FilterNode;
        }

        @Override
        public MatchResult detailMatches(PlanNode node, StatsProvider stats, Session session, Metadata metadata, SymbolAliases symbolAliases)
        {
            RowExpression predicate = ((FilterNode) node).getPredicate();
            List<RowExpression> conjuncts = extractConjuncts(predicate);
            // replaced: the IN (or FALSE) stands in for the CASE comparison, so no map lookup is left;
            // not replaced: the comparison is the map lookup and there is no IN on x
            boolean matches = expectedInputFilter
                    .map(filter -> conjuncts.contains(filter) && !containsElementAt(predicate))
                    .orElseGet(() -> !containsInputIn(predicate) && containsElementAt(predicate));
            return !containsSwitch(predicate) && conjuncts.size() == expectedConjuncts && matches ? match() : NO_MATCH;
        }

        @Override
        public String toString()
        {
            return "FilterMatcher{expectedInputFilter=" + expectedInputFilter + ", expectedConjuncts=" + expectedConjuncts + "}";
        }
    }
}
