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
package com.facebook.presto.iceberg.optimizer;

import com.facebook.presto.iceberg.IcebergAbstractMetadata;
import com.facebook.presto.iceberg.IcebergColumnHandle;
import com.facebook.presto.iceberg.IcebergTableHandle;
import com.facebook.presto.iceberg.IcebergTableLayoutHandle;
import com.facebook.presto.iceberg.IcebergUtil;
import com.facebook.presto.iceberg.optimizer.IcebergManifestExtremaResolver.ColumnExtrema;
import com.facebook.presto.iceberg.optimizer.IcebergManifestExtremaResolver.ExtremaKind;
import com.facebook.presto.iceberg.transaction.IcebergTransactionManager;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ConnectorPlanOptimizer;
import com.facebook.presto.spi.ConnectorPlanRewriter;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.spi.VariableAllocator;
import com.facebook.presto.spi.connector.ConnectorMetadata;
import com.facebook.presto.spi.function.FunctionHandle;
import com.facebook.presto.spi.function.StandardFunctionResolution;
import com.facebook.presto.spi.plan.AggregationNode;
import com.facebook.presto.spi.plan.AggregationNode.Aggregation;
import com.facebook.presto.spi.plan.Assignments;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.PlanNodeIdAllocator;
import com.facebook.presto.spi.plan.ProjectNode;
import com.facebook.presto.spi.plan.TableScanNode;
import com.facebook.presto.spi.plan.ValuesNode;
import com.facebook.presto.spi.relation.ConstantExpression;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.google.common.collect.ImmutableList;
import org.apache.iceberg.Table;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.facebook.presto.expressions.LogicalRowExpressions.TRUE_CONSTANT;
import static com.facebook.presto.spi.plan.ProjectNode.Locality.LOCAL;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static java.util.Objects.requireNonNull;

/**
 * Resolves unfiltered global MIN/MAX aggregations over Iceberg identity partition
 * columns directly from manifest-list {@code PartitionFieldSummary} bounds before
 * {@link IcebergFilterPushdown} or {@link IcebergMetadataOptimizer} triggers
 * {@code IcebergPartitionLoader.loadPartitions()} ({@code TableScan.planFiles()}).
 */
public class IcebergManifestExtremaOptimizer
        implements ConnectorPlanOptimizer
{
    private final StandardFunctionResolution functionResolution;
    private final IcebergTransactionManager icebergTransactionManager;

    public IcebergManifestExtremaOptimizer(
            StandardFunctionResolution functionResolution,
            IcebergTransactionManager icebergTransactionManager)
    {
        this.functionResolution = requireNonNull(functionResolution, "functionResolution is null");
        this.icebergTransactionManager = requireNonNull(icebergTransactionManager, "icebergTransactionManager is null");
    }

    @Override
    public PlanNode optimize(
            PlanNode maxSubplan,
            ConnectorSession session,
            VariableAllocator variableAllocator,
            PlanNodeIdAllocator idAllocator)
    {
        return ConnectorPlanRewriter.rewriteWith(
                new Rewriter(session, idAllocator, functionResolution, icebergTransactionManager),
                maxSubplan,
                null);
    }

    private static final class Rewriter
            extends ConnectorPlanRewriter<Void>
    {
        private final ConnectorSession connectorSession;
        private final PlanNodeIdAllocator idAllocator;
        private final StandardFunctionResolution functionResolution;
        private final IcebergTransactionManager icebergTransactionManager;

        private Rewriter(
                ConnectorSession connectorSession,
                PlanNodeIdAllocator idAllocator,
                StandardFunctionResolution functionResolution,
                IcebergTransactionManager icebergTransactionManager)
        {
            this.connectorSession = requireNonNull(connectorSession, "connectorSession is null");
            this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
            this.functionResolution = requireNonNull(functionResolution, "functionResolution is null");
            this.icebergTransactionManager = requireNonNull(icebergTransactionManager, "icebergTransactionManager is null");
        }

        @Override
        public PlanNode visitAggregation(AggregationNode node, RewriteContext<Void> context)
        {
            return tryOptimize(node).orElseGet(() -> context.defaultRewrite(node));
        }

        private Optional<PlanNode> tryOptimize(AggregationNode node)
        {
            return extractUnfilteredIcebergScan(node)
                    .flatMap(tableScan -> extractBoundAggregations(node, tableScan)
                            .flatMap(aggregations -> resolveAndBuildPlan(node, tableScan, aggregations)));
        }

        private static Optional<TableScanNode> extractUnfilteredIcebergScan(AggregationNode node)
        {
            if (node.getAggregations().isEmpty()
                    || !node.getGroupingKeys().isEmpty()
                    || node.getGroupingSetCount() != 1
                    || !(node.getSource() instanceof TableScanNode)) {
                return Optional.empty();
            }

            TableScanNode tableScan = (TableScanNode) node.getSource();
            if (!tableScan.getCurrentConstraint().isAll()
                    || !(tableScan.getTable().getConnectorHandle() instanceof IcebergTableHandle)) {
                return Optional.empty();
            }

            boolean layoutIsUnfiltered = tableScan.getTable().getLayout()
                    .map(layout -> layout instanceof IcebergTableLayoutHandle
                            && ((IcebergTableLayoutHandle) layout).getValidPredicate().isAll()
                            && ((IcebergTableLayoutHandle) layout).getRemainingPredicate().equals(TRUE_CONSTANT))
                    .orElse(true);

            return layoutIsUnfiltered ? Optional.of(tableScan) : Optional.empty();
        }

        private Optional<List<BoundAggregation>> extractBoundAggregations(AggregationNode node, TableScanNode tableScan)
        {
            Map<VariableReferenceExpression, ColumnHandle> assignments = tableScan.getAssignments();
            return traverse(
                    node.getOutputVariables(),
                    output -> extractBoundAggregation(output, node.getAggregations().get(output), assignments));
        }

        private Optional<BoundAggregation> extractBoundAggregation(
                VariableReferenceExpression outputVariable,
                Aggregation aggregation,
                Map<VariableReferenceExpression, ColumnHandle> assignments)
        {
            if (aggregation == null
                    || aggregation.getMask().isPresent()
                    || aggregation.getFilter().isPresent()
                    || aggregation.getOrderBy().isPresent()
                    || aggregation.getArguments().size() != 1) {
                return Optional.empty();
            }

            RowExpression argument = getOnlyElement(aggregation.getArguments());
            if (!(argument instanceof VariableReferenceExpression)) {
                return Optional.empty();
            }

            ColumnHandle columnHandle = assignments.get(argument);
            if (!(columnHandle instanceof IcebergColumnHandle)) {
                return Optional.empty();
            }

            IcebergColumnHandle icebergColumn = (IcebergColumnHandle) columnHandle;
            if (!outputVariable.getType().equals(icebergColumn.getType())) {
                return Optional.empty();
            }

            return resolveExtremaKind(aggregation.getFunctionHandle())
                    .map(kind -> new BoundAggregation(outputVariable, icebergColumn, kind));
        }

        private Optional<ExtremaKind> resolveExtremaKind(FunctionHandle functionHandle)
        {
            if (functionResolution.isMinFunction(functionHandle)) {
                return Optional.of(ExtremaKind.MIN);
            }
            if (functionResolution.isMaxFunction(functionHandle)) {
                return Optional.of(ExtremaKind.MAX);
            }
            return Optional.empty();
        }

        private Optional<PlanNode> resolveAndBuildPlan(
                AggregationNode node,
                TableScanNode tableScan,
                List<BoundAggregation> aggregations)
        {
            Map<IcebergColumnHandle, ExtremaKind> requestedColumns = aggregations.stream()
                    .collect(toImmutableMap(BoundAggregation::getColumn, BoundAggregation::getKind, ExtremaKind::merge));

            IcebergTableHandle tableHandle = (IcebergTableHandle) tableScan.getTable().getConnectorHandle();
            Table icebergTable = IcebergUtil.getIcebergTable(
                    getConnectorMetadata(tableScan.getTable()),
                    connectorSession,
                    tableHandle.getSchemaTableName());

            return IcebergManifestExtremaResolver.tryResolve(icebergTable, tableHandle, requestedColumns)
                    .map(extremaByColumn -> buildConstantPlan(node, aggregations, extremaByColumn));
        }

        private PlanNode buildConstantPlan(
                AggregationNode node,
                List<BoundAggregation> aggregations,
                Map<IcebergColumnHandle, ColumnExtrema> extremaByColumn)
        {
            List<RowExpression> constants = aggregations.stream()
                    .map(agg -> toConstantExpression(agg, extremaByColumn.get(agg.getColumn())))
                    .collect(toImmutableList());

            Assignments.Builder projectAssignments = Assignments.builder();
            for (int i = 0; i < aggregations.size(); i++) {
                projectAssignments.put(aggregations.get(i).getOutputVariable(), constants.get(i));
            }
            ValuesNode valuesNode = new ValuesNode(
                    node.getSourceLocation(),
                    idAllocator.getNextId(),
                    node.getOutputVariables(),
                    ImmutableList.of(constants),
                    Optional.empty());
            return new ProjectNode(node.getSourceLocation(), idAllocator.getNextId(), valuesNode, projectAssignments.build(), LOCAL);
        }

        private static RowExpression toConstantExpression(BoundAggregation aggregation, ColumnExtrema extrema)
        {
            Object value = aggregation.getKind().extractFrom(extrema);
            return new ConstantExpression(Optional.empty(), value, aggregation.getOutputVariable().getType());
        }

        private ConnectorMetadata getConnectorMetadata(TableHandle tableHandle)
        {
            ConnectorMetadata metadata = icebergTransactionManager.get(tableHandle.getTransaction());
            checkState(metadata instanceof IcebergAbstractMetadata, "metadata must be IcebergAbstractMetadata");
            return metadata;
        }
    }

    private static final class BoundAggregation
    {
        private final VariableReferenceExpression outputVariable;
        private final IcebergColumnHandle column;
        private final ExtremaKind kind;

        private BoundAggregation(VariableReferenceExpression outputVariable, IcebergColumnHandle column, ExtremaKind kind)
        {
            this.outputVariable = requireNonNull(outputVariable, "outputVariable is null");
            this.column = requireNonNull(column, "column is null");
            this.kind = requireNonNull(kind, "kind is null");
        }

        private VariableReferenceExpression getOutputVariable()
        {
            return outputVariable;
        }

        private IcebergColumnHandle getColumn()
        {
            return column;
        }

        private ExtremaKind getKind()
        {
            return kind;
        }
    }

    private static <T, R> Optional<List<R>> traverse(List<T> items, Function<T, Optional<R>> mapper)
    {
        ImmutableList.Builder<R> result = ImmutableList.builderWithExpectedSize(items.size());
        for (T item : items) {
            Optional<R> mapped = mapper.apply(item);
            if (!mapped.isPresent()) {
                return Optional.empty();
            }
            result.add(mapped.get());
        }
        return Optional.of(result.build());
    }
}
