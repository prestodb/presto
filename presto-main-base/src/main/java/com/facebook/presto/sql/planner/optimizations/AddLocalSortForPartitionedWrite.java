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

import com.facebook.presto.Session;
import com.facebook.presto.spi.VariableAllocator;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.plan.Ordering;
import com.facebook.presto.spi.plan.OrderingScheme;
import com.facebook.presto.spi.plan.Partitioning;
import com.facebook.presto.spi.plan.PartitioningScheme;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.PlanNodeIdAllocator;
import com.facebook.presto.spi.plan.ProjectNode;
import com.facebook.presto.spi.plan.SortNode;
import com.facebook.presto.spi.plan.TableWriterNode;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.sql.planner.TypeProvider;
import com.facebook.presto.sql.planner.plan.AssignUniqueId;
import com.facebook.presto.sql.planner.plan.ExchangeNode;
import com.facebook.presto.sql.planner.plan.SimplePlanRewriter;
import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Optional;

import static com.facebook.presto.SystemSessionProperties.isLocalHashSortPartitionedWriteEnabled;
import static com.facebook.presto.SystemSessionProperties.isLocalSortPartitionedWriteEnabled;
import static com.facebook.presto.common.block.SortOrder.ASC_NULLS_LAST;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.spi.plan.ProjectNode.Locality.LOCAL;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static com.facebook.presto.sql.planner.plan.AssignmentUtils.identityAssignments;
import static com.facebook.presto.sql.planner.plan.ExchangeNode.Type.GATHER;
import static com.facebook.presto.sql.planner.plan.ExchangeNode.partitionedExchange;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Clusters the rows of each writer stream by the target's partition columns, without
 * moving rows between streams or tasks: TableWriter(X) becomes
 * TableWriter(Project(Sort[partial](AssignUniqueId(X)))). The sort keys are the partition
 * columns followed by the unique id, so rows of one partition keep their arrival order.
 * <p>
 * Runs after AddLocalExchanges, which would turn the partial sort into a single stream or a
 * local merge. TestHiveLocalSortPartitionedWritePlan checks that no exchange ends up between
 * the sort and the writer.
 * <p>
 * Applies only to partitioned targets that allow several writers per partition (not bucketed,
 * no single-writer shuffle). With local_sort_partitioned_write the writer topology chosen by
 * AddLocalExchanges stays as is. With local_hash_sort_partitioned_write the local exchange under
 * the writer becomes a hash exchange on the partition columns, so all rows of one partition in a
 * task reach the same writer stream; the writer stream count is the native partitioned writer count.
 */
public class AddLocalSortForPartitionedWrite
        implements PlanOptimizer
{
    @Override
    public boolean isEnabled(Session session, boolean forceEnableOptimizer)
    {
        return isLocalSortPartitionedWriteEnabled(session) || isLocalHashSortPartitionedWriteEnabled(session) || forceEnableOptimizer;
    }

    @Override
    public PlanOptimizerResult optimize(
            PlanNode plan,
            Session session,
            TypeProvider types,
            VariableAllocator variableAllocator,
            PlanNodeIdAllocator idAllocator,
            WarningCollector warningCollector,
            boolean forceEnableOptimizer)
    {
        if (!isEnabled(session, forceEnableOptimizer)) {
            return PlanOptimizerResult.optimizerResult(plan, false);
        }
        Rewriter rewriter = new Rewriter(variableAllocator, idAllocator, isLocalHashSortPartitionedWriteEnabled(session));
        PlanNode rewritten = SimplePlanRewriter.rewriteWith(rewriter, plan, null);
        return PlanOptimizerResult.optimizerResult(rewritten, rewriter.isPlanChanged());
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final VariableAllocator variableAllocator;
        private final PlanNodeIdAllocator idAllocator;
        private final boolean hashByPartition;
        private boolean planChanged;

        Rewriter(VariableAllocator variableAllocator, PlanNodeIdAllocator idAllocator, boolean hashByPartition)
        {
            this.variableAllocator = requireNonNull(variableAllocator, "variableAllocator is null");
            this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
            this.hashByPartition = hashByPartition;
        }

        boolean isPlanChanged()
        {
            return planChanged;
        }

        @Override
        public PlanNode visitTableWriter(TableWriterNode node, RewriteContext<Void> context)
        {
            PlanNode source = context.rewrite(node.getSource());
            Optional<List<VariableReferenceExpression>> partitionColumns = clusteringColumns(node);
            if (!partitionColumns.isPresent()) {
                return source == node.getSource() ? node : node.replaceChildren(ImmutableList.of(source));
            }

            PlanNode writerStreams = hashByPartition ? hashByPartitionColumns(source, partitionColumns.get()) : source;
            VariableReferenceExpression rowId = variableAllocator.newVariable("row_id", BIGINT);
            AssignUniqueId withRowId = new AssignUniqueId(source.getSourceLocation(), idAllocator.getNextId(), writerStreams, rowId);
            ImmutableList.Builder<Ordering> orderings = ImmutableList.builder();
            partitionColumns.get().forEach(column -> orderings.add(new Ordering(column, ASC_NULLS_LAST)));
            orderings.add(new Ordering(rowId, ASC_NULLS_LAST));
            SortNode sort = new SortNode(
                    source.getSourceLocation(),
                    idAllocator.getNextId(),
                    withRowId,
                    new OrderingScheme(orderings.build()),
                    true,
                    ImmutableList.of());
            ProjectNode dropRowId = new ProjectNode(source.getSourceLocation(), idAllocator.getNextId(), sort, identityAssignments(source.getOutputVariables()), LOCAL);
            planChanged = true;
            return node.replaceChildren(ImmutableList.of(dropRowId));
        }

        private PlanNode hashByPartitionColumns(PlanNode source, List<VariableReferenceExpression> partitionColumns)
        {
            PlanNode input = isWriterGatherOrRoundRobin(source) ? source.getSources().get(0) : source;
            return partitionedExchange(
                    idAllocator.getNextId(),
                    ExchangeNode.Scope.LOCAL,
                    input,
                    new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, partitionColumns), source.getOutputVariables()));
        }

        private static boolean isWriterGatherOrRoundRobin(PlanNode node)
        {
            if (!(node instanceof ExchangeNode)) {
                return false;
            }
            ExchangeNode exchange = (ExchangeNode) node;
            return exchange.getScope() == ExchangeNode.Scope.LOCAL
                    && exchange.getSources().size() == 1
                    && !exchange.getOrderingScheme().isPresent()
                    && exchange.getInputs().get(0).equals(exchange.getOutputVariables())
                    && (exchange.getType() == GATHER || exchange.getPartitioningScheme().getPartitioning().getHandle().equals(FIXED_ARBITRARY_DISTRIBUTION));
        }

        private static Optional<List<VariableReferenceExpression>> clusteringColumns(TableWriterNode node)
        {
            if (!node.getTablePartitioningScheme().isPresent()) {
                return Optional.empty();
            }
            PartitioningScheme scheme = node.getTablePartitioningScheme().get();
            if (!scheme.isScaleWriters()) {
                return Optional.empty();
            }
            List<RowExpression> arguments = scheme.getPartitioning().getArguments();
            if (arguments.isEmpty() || !arguments.stream().allMatch(VariableReferenceExpression.class::isInstance)) {
                return Optional.empty();
            }
            return Optional.of(arguments.stream()
                    .map(VariableReferenceExpression.class::cast)
                    .collect(toImmutableList()));
        }
    }
}
