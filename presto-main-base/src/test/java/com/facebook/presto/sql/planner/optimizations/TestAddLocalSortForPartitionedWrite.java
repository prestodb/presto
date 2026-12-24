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
package com.facebook.presto.sql.planner.optimizations;

import com.facebook.presto.spi.plan.Ordering;
import com.facebook.presto.spi.plan.Partitioning;
import com.facebook.presto.spi.plan.PartitioningScheme;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.ProjectNode;
import com.facebook.presto.spi.plan.SortNode;
import com.facebook.presto.spi.plan.TableWriterNode;
import com.facebook.presto.spi.plan.ValuesNode;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.sql.planner.Plan;
import com.facebook.presto.sql.planner.TestingWriterTarget;
import com.facebook.presto.sql.planner.iterative.rule.test.BaseRuleTest;
import com.facebook.presto.sql.planner.iterative.rule.test.PlanBuilder;
import com.facebook.presto.sql.planner.plan.AssignUniqueId;
import com.facebook.presto.sql.planner.plan.ExchangeNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Optional;
import java.util.function.BiFunction;

import static com.facebook.presto.SystemSessionProperties.LOCAL_HASH_SORT_PARTITIONED_WRITE;
import static com.facebook.presto.SystemSessionProperties.LOCAL_SORT_PARTITIONED_WRITE;
import static com.facebook.presto.common.block.SortOrder.ASC_NULLS_LAST;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.VarbinaryType.VARBINARY;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static com.facebook.presto.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static com.facebook.presto.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static com.facebook.presto.sql.planner.plan.ExchangeNode.roundRobinExchange;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class TestAddLocalSortForPartitionedWrite
        extends BaseRuleTest
{
    private enum TargetLayout
    {
        UNPARTITIONED,
        PARTITIONED_MULTIPLE_WRITERS,
        PARTITIONED_SINGLE_WRITER,
    }

    @Test
    public void testSortsEachWriterStreamByPartitionColumnsThenRowId()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .setSystemProperty(LOCAL_SORT_PARTITIONED_WRITE, "true")
                .on(planBuilder -> writePlan(planBuilder, TargetLayout.PARTITIONED_MULTIPLE_WRITERS))
                .validates(plan -> {
                    TableWriterNode writer = onlyWriter(plan);
                    ProjectNode dropRowId = (ProjectNode) writer.getSource();
                    SortNode sort = (SortNode) dropRowId.getSource();
                    AssignUniqueId rowId = (AssignUniqueId) sort.getSource();
                    ExchangeNode gather = (ExchangeNode) rowId.getSource();

                    assertTrue(sort.isPartial(), "the sort must stay task-local");
                    assertTrue(sort.getPartitionBy().isEmpty(), "partitionBy would make AddLocalExchanges-style hashing necessary");
                    assertEquals(
                            sort.getOrderingScheme().getOrderBy().stream().map(Ordering::getVariable).map(VariableReferenceExpression::getName).collect(toImmutableList()),
                            ImmutableList.of("ds", "ushard", rowId.getIdVariable().getName()));
                    assertTrue(sort.getOrderingScheme().getOrderBy().stream().allMatch(ordering -> ordering.getSortOrder() == ASC_NULLS_LAST));
                    assertEquals(gather.getScope(), LOCAL, "the existing local gather stays below the sort");
                    assertEquals(gather.getType(), ExchangeNode.Type.GATHER);
                    assertEquals(dropRowId.getOutputVariables(), gather.getOutputVariables(), "the writer sees exactly its original columns");
                    assertEquals(
                            searchFrom(plan.getRoot()).where(ExchangeNode.class::isInstance).findAll().size(),
                            1,
                            "the rule must not add an exchange");
                });
    }

    @Test
    public void testLocalHashReplacesTheWriterGatherWithHashOnPartitionColumns()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .setSystemProperty(LOCAL_HASH_SORT_PARTITIONED_WRITE, "true")
                .on(planBuilder -> writePlan(planBuilder, TargetLayout.PARTITIONED_MULTIPLE_WRITERS))
                .validates(TestAddLocalSortForPartitionedWrite::assertSortedStreamsBehindLocalHash);
    }

    @Test
    public void testLocalHashReplacesRoundRobinWriterExchange()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .setSystemProperty(LOCAL_HASH_SORT_PARTITIONED_WRITE, "true")
                .on(planBuilder -> writePlan(
                        planBuilder,
                        TargetLayout.PARTITIONED_MULTIPLE_WRITERS,
                        (builder, values) -> roundRobinExchange(builder.getIdAllocator().getNextId(), LOCAL, values)))
                .validates(TestAddLocalSortForPartitionedWrite::assertSortedStreamsBehindLocalHash);
    }

    @Test
    public void testLocalHashSkipsSingleWriterPerPartitionTargets()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .setSystemProperty(LOCAL_HASH_SORT_PARTITIONED_WRITE, "true")
                .on(planBuilder -> writePlan(planBuilder, TargetLayout.PARTITIONED_SINGLE_WRITER))
                .validates(TestAddLocalSortForPartitionedWrite::assertWriterReadsGatherDirectly);
    }

    private static void assertSortedStreamsBehindLocalHash(Plan plan)
    {
        TableWriterNode writer = onlyWriter(plan);
        ProjectNode dropRowId = (ProjectNode) writer.getSource();
        SortNode sort = (SortNode) dropRowId.getSource();
        AssignUniqueId rowId = (AssignUniqueId) sort.getSource();
        ExchangeNode hash = (ExchangeNode) rowId.getSource();

        assertTrue(sort.isPartial(), "each writer stream sorts only its own rows");
        assertEquals(
                sort.getOrderingScheme().getOrderBy().stream().map(Ordering::getVariable).map(VariableReferenceExpression::getName).collect(toImmutableList()),
                ImmutableList.of("ds", "ushard", rowId.getIdVariable().getName()));
        assertEquals(hash.getScope(), LOCAL, "rows must not leave the task");
        assertEquals(hash.getType(), ExchangeNode.Type.REPARTITION);
        assertEquals(hash.getPartitioningScheme().getPartitioning().getHandle(), FIXED_HASH_DISTRIBUTION);
        assertEquals(
                hash.getPartitioningScheme().getPartitioning().getArguments().stream().map(VariableReferenceExpression.class::cast).map(VariableReferenceExpression::getName).collect(toImmutableList()),
                ImmutableList.of("ds", "ushard"),
                "each partition key must reach exactly one writer stream");
        assertTrue(hash.getSources().get(0) instanceof ValuesNode, "the hash exchange replaces the writer's local exchange: " + hash.getSources().get(0));
        assertEquals(dropRowId.getOutputVariables(), hash.getOutputVariables(), "the writer sees exactly its original columns");
        List<PlanNode> exchanges = searchFrom(plan.getRoot()).where(ExchangeNode.class::isInstance).findAll();
        assertEquals(exchanges.size(), 1, "the rule must not add an exchange");
        assertTrue(exchanges.stream().allMatch(exchange -> ((ExchangeNode) exchange).getScope() == LOCAL), "no remote exchange");
    }

    @Test
    public void testDisabledByDefault()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .on(planBuilder -> writePlan(planBuilder, TargetLayout.PARTITIONED_MULTIPLE_WRITERS))
                .validates(TestAddLocalSortForPartitionedWrite::assertWriterReadsGatherDirectly);
    }

    @Test
    public void testSkipsSingleWriterPerPartitionTargets()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .setSystemProperty(LOCAL_SORT_PARTITIONED_WRITE, "true")
                .on(planBuilder -> writePlan(planBuilder, TargetLayout.PARTITIONED_SINGLE_WRITER))
                .validates(TestAddLocalSortForPartitionedWrite::assertWriterReadsGatherDirectly);
    }

    @Test
    public void testSkipsUnpartitionedTargets()
    {
        tester().assertThat(new AddLocalSortForPartitionedWrite())
                .setSystemProperty(LOCAL_SORT_PARTITIONED_WRITE, "true")
                .on(planBuilder -> writePlan(planBuilder, TargetLayout.UNPARTITIONED))
                .validates(TestAddLocalSortForPartitionedWrite::assertWriterReadsGatherDirectly);
    }

    private static void assertWriterReadsGatherDirectly(Plan plan)
    {
        PlanNode writerSource = onlyWriter(plan).getSource();
        assertTrue(writerSource instanceof ExchangeNode, "plan must be unchanged: " + writerSource);
        assertTrue(searchFrom(plan.getRoot()).where(SortNode.class::isInstance).findAll().isEmpty());
    }

    private static TableWriterNode onlyWriter(Plan plan)
    {
        return searchFrom(plan.getRoot()).where(TableWriterNode.class::isInstance).findOnlyElement();
    }

    private static PlanNode writePlan(PlanBuilder planBuilder, TargetLayout layout)
    {
        return writePlan(planBuilder, layout, (builder, values) -> builder.gatheringExchange(LOCAL, values));
    }

    private static PlanNode writePlan(PlanBuilder planBuilder, TargetLayout layout, BiFunction<PlanBuilder, PlanNode, PlanNode> writerExchange)
    {
        VariableReferenceExpression docId = planBuilder.variable("doc_id", BIGINT);
        VariableReferenceExpression value = planBuilder.variable("value", VARBINARY);
        VariableReferenceExpression ds = planBuilder.variable("ds", VARCHAR);
        VariableReferenceExpression ushard = planBuilder.variable("ushard", VARCHAR);
        List<VariableReferenceExpression> columns = ImmutableList.of(docId, value, ds, ushard);
        PlanNode gather = writerExchange.apply(planBuilder, planBuilder.values(docId, value, ds, ushard));

        Optional<PartitioningScheme> partitioning = layout == TargetLayout.UNPARTITIONED
                ? Optional.empty()
                : Optional.of(new PartitioningScheme(
                        new Partitioning(FIXED_HASH_DISTRIBUTION, ImmutableList.of(ds, ushard)),
                        columns,
                        layout == TargetLayout.PARTITIONED_MULTIPLE_WRITERS));
        return new TableWriterNode(
                Optional.empty(),
                planBuilder.getIdAllocator().getNextId(),
                gather,
                Optional.of(new TestingWriterTarget()),
                planBuilder.variable("partialrows", BIGINT),
                planBuilder.variable("fragment", VARBINARY),
                planBuilder.variable("tablecommitcontext", VARBINARY),
                columns,
                ImmutableList.of("doc_id", "value", "ds", "ushard"),
                ImmutableSet.of(),
                partitioning,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }
}
