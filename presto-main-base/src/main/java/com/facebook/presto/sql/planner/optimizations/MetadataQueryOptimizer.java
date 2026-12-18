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
import com.facebook.presto.SystemSessionProperties;
import com.facebook.presto.common.CatalogSchemaName;
import com.facebook.presto.common.QualifiedObjectName;
import com.facebook.presto.common.predicate.Domain;
import com.facebook.presto.common.predicate.NullableValue;
import com.facebook.presto.common.predicate.TupleDomain;
import com.facebook.presto.common.predicate.TupleDomain.ColumnDomain;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.metadata.Metadata;
import com.facebook.presto.metadata.TableLayout;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.Constraint;
import com.facebook.presto.spi.DiscretePredicates;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.spi.VariableAllocator;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.function.FunctionMetadata;
import com.facebook.presto.spi.plan.AggregationNode;
import com.facebook.presto.spi.plan.AggregationNode.Aggregation;
import com.facebook.presto.spi.plan.Assignments;
import com.facebook.presto.spi.plan.FilterNode;
import com.facebook.presto.spi.plan.MarkDistinctNode;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.PlanNodeIdAllocator;
import com.facebook.presto.spi.plan.ProjectNode;
import com.facebook.presto.spi.plan.SortNode;
import com.facebook.presto.spi.plan.TableScanNode;
import com.facebook.presto.spi.plan.ValuesNode;
import com.facebook.presto.spi.relation.ConstantExpression;
import com.facebook.presto.spi.relation.DomainTranslator;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.spi.statistics.PartitionColumnBounds;
import com.facebook.presto.spi.statistics.TableStatistics;
import com.facebook.presto.sql.expressions.ExpressionOptimizerManager;
import com.facebook.presto.sql.planner.TypeProvider;
import com.facebook.presto.sql.planner.VariablesExtractor;
import com.facebook.presto.sql.planner.plan.InternalPlanVisitor;
import com.facebook.presto.sql.planner.plan.SimplePlanRewriter;
import com.facebook.presto.sql.relational.RowExpressionDeterminismEvaluator;
import com.facebook.presto.sql.relational.RowExpressionDomainTranslator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.facebook.presto.expressions.LogicalRowExpressions.TRUE_CONSTANT;
import static com.facebook.presto.spi.plan.ProjectNode.Locality.LOCAL;
import static com.facebook.presto.spi.relation.ExpressionOptimizer.Level.EVALUATED;
import static com.facebook.presto.sql.relational.Expressions.call;
import static com.facebook.presto.sql.relational.Expressions.constant;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static java.util.Objects.requireNonNull;

/**
 * Converts cardinality-insensitive aggregations (max, min, "distinct") over partition keys
 * into simple metadata queries
 */
public class MetadataQueryOptimizer
        implements PlanOptimizer
{
    private final Set<QualifiedObjectName> allowedFunctions;
    private final Map<QualifiedObjectName, QualifiedObjectName> aggregationScalarMapping;
    private final Metadata metadata;
    private final ExpressionOptimizerManager expressionOptimizerManager;
    private final boolean partitionBoundsOnly;

    public MetadataQueryOptimizer(Metadata metadata, ExpressionOptimizerManager expressionOptimizerManager)
    {
        this(metadata, expressionOptimizerManager, false);
    }

    public static MetadataQueryOptimizer partitionBoundsOnly(Metadata metadata, ExpressionOptimizerManager expressionOptimizerManager)
    {
        return new MetadataQueryOptimizer(metadata, expressionOptimizerManager, true);
    }

    private MetadataQueryOptimizer(Metadata metadata, ExpressionOptimizerManager expressionOptimizerManager, boolean partitionBoundsOnly)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.expressionOptimizerManager = requireNonNull(expressionOptimizerManager, "expressionOptimizerManager is null");
        this.partitionBoundsOnly = partitionBoundsOnly;

        CatalogSchemaName defaultNamespace = metadata.getFunctionAndTypeManager().getDefaultNamespace();
        this.allowedFunctions = ImmutableSet.of(
                QualifiedObjectName.valueOf(defaultNamespace, "max"),
                QualifiedObjectName.valueOf(defaultNamespace, "min"),
                QualifiedObjectName.valueOf(defaultNamespace, "approx_distinct"));
        // Min/Max could be folded into LEAST/GREATEST
        this.aggregationScalarMapping = ImmutableMap.of(
                QualifiedObjectName.valueOf(defaultNamespace, "max"), QualifiedObjectName.valueOf(defaultNamespace, "greatest"),
                QualifiedObjectName.valueOf(defaultNamespace, "min"), QualifiedObjectName.valueOf(defaultNamespace, "least"));
    }

    @Override
    public PlanOptimizerResult optimize(PlanNode plan, Session session, TypeProvider types, VariableAllocator variableAllocator,
                                        PlanNodeIdAllocator idAllocator, WarningCollector warningCollector, boolean forceEnableOptimizer)
    {
        if (!SystemSessionProperties.isOptimizeMetadataQueries(session) && !SystemSessionProperties.isOptimizeMetadataQueriesIgnoreStats(session)) {
            return PlanOptimizerResult.optimizerResult(plan, false);
        }
        Optimizer optimizer = new Optimizer(session, metadata, idAllocator, expressionOptimizerManager, partitionBoundsOnly);
        PlanNode rewrittenPlan = SimplePlanRewriter.rewriteWith(optimizer, plan, null);
        return PlanOptimizerResult.optimizerResult(rewrittenPlan, optimizer.isPlanChanged());
    }

    public Set<QualifiedObjectName> getAllowedFunctions()
    {
        return allowedFunctions;
    }

    public Map<QualifiedObjectName, QualifiedObjectName> getAggregationScalarMapping()
    {
        return aggregationScalarMapping;
    }

    private static class Optimizer
            extends SimplePlanRewriter<Void>
    {
        private final PlanNodeIdAllocator idAllocator;
        private final Session session;
        private final Metadata metadata;
        private final RowExpressionDeterminismEvaluator determinismEvaluator;
        private final boolean ignoreMetadataStats;
        private final int metastoreCallNumThreshold;
        private final boolean partitionBoundsOnly;
        private boolean planChanged;
        private final MetadataQueryOptimizer metadataQueryOptimizer;
        private final ExpressionOptimizerManager expressionOptimizerManager;

        private Optimizer(
                Session session,
                Metadata metadata,
                PlanNodeIdAllocator idAllocator,
                ExpressionOptimizerManager expressionOptimizerManager,
                boolean partitionBoundsOnly)
        {
            this.session = session;
            this.metadata = metadata;
            this.idAllocator = idAllocator;
            this.determinismEvaluator = new RowExpressionDeterminismEvaluator(metadata);
            this.ignoreMetadataStats = SystemSessionProperties.isOptimizeMetadataQueriesIgnoreStats(session);
            this.metastoreCallNumThreshold = SystemSessionProperties.getOptimizeMetadataQueriesCallThreshold(session);
            this.partitionBoundsOnly = partitionBoundsOnly;
            this.metadataQueryOptimizer = new MetadataQueryOptimizer(metadata, expressionOptimizerManager);
            this.expressionOptimizerManager = expressionOptimizerManager;
        }

        public boolean isPlanChanged()
        {
            return planChanged;
        }

        @Override
        public PlanNode visitAggregation(AggregationNode node, RewriteContext<Void> context)
        {
            // supported functions are only MIN/MAX/APPROX_DISTINCT or distinct aggregates
            for (Aggregation aggregation : node.getAggregations().values()) {
                QualifiedObjectName functionName = metadata.getFunctionAndTypeManager().getFunctionMetadata(aggregation.getFunctionHandle()).getName();
                if (!metadataQueryOptimizer.getAllowedFunctions().contains(functionName) && !aggregation.isDistinct()) {
                    return context.defaultRewrite(node);
                }
            }

            if (partitionBoundsOnly) {
                return tryReduceFromPartitionColumnBounds(node)
                        .orElseGet(() -> context.defaultRewrite(node));
            }

            Optional<TableScanNode> result = findTableScan(node.getSource(), determinismEvaluator);
            if (!result.isPresent()) {
                return context.defaultRewrite(node);
            }

            // verify all outputs of table scan are partition keys
            TableScanNode tableScan = result.get();

            ImmutableMap.Builder<VariableReferenceExpression, ColumnHandle> columnBuilder = ImmutableMap.builder();

            List<VariableReferenceExpression> inputs = tableScan.getOutputVariables();
            for (VariableReferenceExpression variable : inputs) {
                ColumnHandle column = tableScan.getAssignments().get(variable);
                columnBuilder.put(variable, column);
            }

            Map<VariableReferenceExpression, ColumnHandle> columns = columnBuilder.build();

            // Materialize the list of partitions and replace the TableScan node
            // with a Values node
            TableLayout layout;
            if (!tableScan.getTable().getLayout().isPresent()) {
                layout = metadata.getLayout(session, tableScan.getTable(), Constraint.alwaysTrue(), Optional.empty()).getLayout();
            }
            else {
                layout = metadata.getLayout(session, tableScan.getTable());
            }

            if (!layout.getDiscretePredicates().isPresent()) {
                return context.defaultRewrite(node);
            }

            DiscretePredicates discretePredicates = layout.getDiscretePredicates().get();

            // the optimization is only valid if there is no filter on non-partition columns
            if (layout.getPredicate().getColumnDomains().isPresent()) {
                List<ColumnHandle> predicateColumns = layout.getPredicate().getColumnDomains().get().stream()
                        .map(ColumnDomain::getColumn)
                        .collect(toImmutableList());
                if (!discretePredicates.getColumns().containsAll(predicateColumns)) {
                    return context.defaultRewrite(node);
                }
            }

            // Remaining predicate after tuple domain pushdown in getTableLayout(). This doesn't have overlap with discretePredicates.
            // So it only references non-partition columns. Disable the optimization in this case.
            Optional<RowExpression> remainingPredicate = layout.getRemainingPredicate();
            if (remainingPredicate.isPresent() && !VariablesExtractor.extractAll(remainingPredicate.get()).isEmpty()) {
                return context.defaultRewrite(node);
            }

            // the optimization is only valid if the aggregation node only relies on partition keys
            if (!discretePredicates.getColumns().containsAll(columns.values())) {
                return context.defaultRewrite(node);
            }

            if (isReducible(node, inputs)) {
                // Fold min/max aggregations to a constant value
                return reduce(node, inputs, columns, context, discretePredicates, tableScan.getTable());
            }
            /*
            In some cases, when predicates numbers are high, all the calls to metastore will be expensive.
            This logic will give us the option to configure the threshold to fall back to defaultRewrite
            */
            if (!ignoreMetadataStats && Iterables.size(discretePredicates.getPredicates()) > metastoreCallNumThreshold) {
                return context.defaultRewrite(node);
            }

            // Partition Stats stored in metastore may be incomplete or missing, if stats collection timeout. So even if the metastore has a stats indicating that the partition is
            // empty, it may not be empty on disk. We need to disable this rewrite for this case as it could change the behavior.
            // Thus, to be safe, we only do the rewrite if the partition stats has positive row count.
            // This check is done separately for the two code paths:
            //  - When the query is reducible, we only check the result partition in reduce().
            //  - When the query is not reducible, we have to check all involved partitions below.
            for (TupleDomain<ColumnHandle> tupleDomain : discretePredicates.getPredicates()) {
                if (!hasPositiveRowCount(tableScan.getTable(), tupleDomain)) {
                    return context.defaultRewrite(node);
                }
            }

            ImmutableList.Builder<List<RowExpression>> rowsBuilder = ImmutableList.builder();
            for (TupleDomain<ColumnHandle> domain : discretePredicates.getPredicates()) {
                if (domain.isNone()) {
                    continue;
                }
                Map<ColumnHandle, NullableValue> entries = TupleDomain.extractFixedValues(domain).get();

                ImmutableList.Builder<RowExpression> rowBuilder = ImmutableList.builder();
                // for each input column, add a literal expression using the entry value
                for (VariableReferenceExpression input : inputs) {
                    ColumnHandle column = columns.get(input);
                    NullableValue value = entries.get(column);
                    if (value == null) {
                        // partition key does not have a single value, so bail out to be safe
                        return context.defaultRewrite(node);
                    }
                    else {
                        rowBuilder.add(constant(value.getValue(), input.getType()));
                    }
                }
                rowsBuilder.add(rowBuilder.build());
            }

            // replace the tablescan node with a values node
            planChanged = true;
            return SimplePlanRewriter.rewriteWith(new Replacer(new ValuesNode(node.getSourceLocation(), idAllocator.getNextId(), inputs, rowsBuilder.build(), Optional.empty())), node);
        }

        private Optional<PlanNode> tryReduceFromPartitionColumnBounds(AggregationNode node)
        {
            return resolveTableScan(node.getSource())
                    .flatMap(resolvedScan -> extractBoundAggregations(node, resolvedScan)
                            .flatMap(aggregations -> queryAndFoldBounds(node, resolvedScan, aggregations)));
        }

        private Optional<ResolvedTableScan> resolveTableScan(PlanNode source)
        {
            return source.accept(new TableScanResolver(metadata, session.toConnectorSession()), null);
        }

        private Optional<List<BoundAggregation>> extractBoundAggregations(AggregationNode node, ResolvedTableScan resolvedScan)
        {
            if (node.getAggregations().isEmpty()
                    || !node.getGroupingKeys().isEmpty()
                    || node.getGroupingSetCount() != 1) {
                return Optional.empty();
            }
            return traverse(
                    node.getOutputVariables(),
                    output -> extractBoundAggregation(output, node.getAggregations().get(output), resolvedScan));
        }

        private Optional<BoundAggregation> extractBoundAggregation(
                VariableReferenceExpression outputVariable,
                Aggregation aggregation,
                ResolvedTableScan resolvedScan)
        {
            if (aggregation == null
                    || aggregation.getMask().isPresent()
                    || aggregation.getFilter().isPresent()
                    || aggregation.getOrderBy().isPresent()
                    || aggregation.getArguments().size() != 1) {
                return Optional.empty();
            }

            RowExpression argument = aggregation.getArguments().get(0);
            if (!(argument instanceof VariableReferenceExpression)) {
                return Optional.empty();
            }

            ColumnHandle column = resolvedScan.getVisibleColumns().get(argument);
            if (column == null) {
                return Optional.empty();
            }

            CatalogSchemaName defaultNamespace = metadata.getFunctionAndTypeManager().getDefaultNamespace();
            QualifiedObjectName functionName = metadata.getFunctionAndTypeManager()
                    .getFunctionMetadata(aggregation.getFunctionHandle())
                    .getName();
            return BoundKind.fromFunctionName(defaultNamespace, functionName)
                    .map(kind -> new BoundAggregation(outputVariable, kind, column));
        }

        private Optional<PlanNode> queryAndFoldBounds(
                AggregationNode node,
                ResolvedTableScan resolvedScan,
                List<BoundAggregation> aggregations)
        {
            List<ColumnHandle> requestedColumns = aggregations.stream()
                    .map(BoundAggregation::getColumn)
                    .distinct()
                    .collect(toImmutableList());

            return metadata.getPartitionColumnBounds(
                            session,
                            resolvedScan.getTableScan().getTable(),
                            requestedColumns,
                            new Constraint<>(resolvedScan.getConstraint()),
                            !ignoreMetadataStats)
                    .flatMap(boundsMap -> traverse(aggregations, agg -> evaluateBoundConstant(agg, boundsMap)))
                    .map(constants -> buildConstantAggregationPlan(node, aggregations, constants));
        }

        private Optional<RowExpression> evaluateBoundConstant(
                BoundAggregation aggregation,
                Map<ColumnHandle, PartitionColumnBounds> boundsMap)
        {
            Type expectedType = aggregation.getOutputVariable().getType();
            return Optional.ofNullable(boundsMap.get(aggregation.getColumn()))
                    .flatMap(aggregation.getKind()::extractFrom)
                    .filter(value -> expectedType.equals(value.getType()))
                    .map(value -> constant(value.getValue(), expectedType));
        }

        private PlanNode buildConstantAggregationPlan(
                AggregationNode node,
                List<BoundAggregation> aggregations,
                List<RowExpression> constants)
        {
            Assignments.Builder assignmentsBuilder = Assignments.builder();
            for (int i = 0; i < aggregations.size(); i++) {
                assignmentsBuilder.put(aggregations.get(i).getOutputVariable(), constants.get(i));
            }
            planChanged = true;
            Assignments assignments = assignmentsBuilder.build();
            ValuesNode valuesNode = new ValuesNode(
                    node.getSourceLocation(),
                    idAllocator.getNextId(),
                    node.getOutputVariables(),
                    ImmutableList.of(constants),
                    Optional.empty());
            return new ProjectNode(node.getSourceLocation(), idAllocator.getNextId(), valuesNode, assignments, LOCAL);
        }

        private boolean isReducible(AggregationNode node, List<VariableReferenceExpression> inputs)
        {
            // The aggregation is reducible when there is no group by key
            if (node.getAggregations().isEmpty() || !node.getGroupingKeys().isEmpty() || !(node.getSource() instanceof TableScanNode)) {
                return false;
            }
            for (Aggregation aggregation : node.getAggregations().values()) {
                FunctionMetadata functionMetadata = metadata.getFunctionAndTypeManager().getFunctionMetadata(aggregation.getFunctionHandle());
                if (!metadataQueryOptimizer.getAggregationScalarMapping().containsKey(functionMetadata.getName()) ||
                        functionMetadata.getArgumentTypes().size() > 1 ||
                        !inputs.containsAll(aggregation.getCall().getArguments())) {
                    return false;
                }
            }
            return true;
        }

        private PlanNode reduce(
                AggregationNode node,
                List<VariableReferenceExpression> inputs,
                Map<VariableReferenceExpression, ColumnHandle> columns,
                RewriteContext<Void> context,
                DiscretePredicates predicates,
                TableHandle table)
        {
            // Fold min/max aggregations to a constant value
            ImmutableMap.Builder<VariableReferenceExpression, List<RowExpression>> inputColumnValuesBuilder = ImmutableMap.builder();
            // For each input partition column, we keep one tuple domain for each constant value. When we get the resulting value, we will get the corresponding tuple domain and
            // check if the partition stats can be trusted.
            ImmutableMap.Builder<VariableReferenceExpression, Map<RowExpression, TupleDomain<ColumnHandle>>> inputValueToDomainBuilder = ImmutableMap.builder();
            for (VariableReferenceExpression input : inputs) {
                ImmutableList.Builder<RowExpression> arguments = ImmutableList.builder();
                Map<RowExpression, TupleDomain<ColumnHandle>> valueToDomain = new HashMap<>();
                ColumnHandle column = columns.get(input);
                // for each input column, add a literal expression using the entry value
                for (TupleDomain<ColumnHandle> domain : predicates.getPredicates()) {
                    if (domain.isNone()) {
                        continue;
                    }
                    Map<ColumnHandle, NullableValue> entries = TupleDomain.extractFixedValues(domain).get();
                    NullableValue value = entries.get(column);
                    if (value == null) {
                        // partition key does not have a single value, so bail out to be safe
                        return context.defaultRewrite(node);
                    }
                    // min/max ignores null value
                    else if (value.getValue() != null) {
                        Type type = input.getType();
                        ConstantExpression constantExpression = constant(value.getValue(), type);
                        arguments.add(constantExpression);
                        valueToDomain.putIfAbsent(constantExpression, domain);
                    }
                }
                inputColumnValuesBuilder.put(input, arguments.build());
                inputValueToDomainBuilder.put(input, valueToDomain);
            }
            Map<VariableReferenceExpression, List<RowExpression>> inputColumnValues = inputColumnValuesBuilder.build();
            Map<VariableReferenceExpression, Map<RowExpression, TupleDomain<ColumnHandle>>> inputValueToDomain = inputValueToDomainBuilder.build();

            Assignments.Builder assignmentsBuilder = Assignments.builder();
            for (VariableReferenceExpression outputVariable : node.getOutputVariables()) {
                Aggregation aggregation = node.getAggregations().get(outputVariable);
                RowExpression inputVariable = aggregation.getArguments().stream().collect(onlyElement());
                RowExpression result = evaluateMinMax(
                        metadata.getFunctionAndTypeManager().getFunctionMetadata(node.getAggregations().get(outputVariable).getFunctionHandle()),
                        inputColumnValues.get(inputVariable));
                assignmentsBuilder.put(outputVariable, result);

                // Partition Stats stored in metastore may be incomplete or missing, if stats collection timeout. So even if the metastore has a stats indicating that the partition is
                // empty, it may not be empty on disk. We need to disable this rewrite for this case as it could change the behavior.
                // Thus, to be safe, we only do the rewrite if the result partition has positive row count in its stats.
                TupleDomain<ColumnHandle> tupleDomain = inputValueToDomain.get(inputVariable).get(result);
                if (!hasPositiveRowCount(table, tupleDomain)) {
                    return context.defaultRewrite(node);
                }
            }
            planChanged = true;
            Assignments assignments = assignmentsBuilder.build();
            ValuesNode valuesNode = new ValuesNode(node.getSourceLocation(), idAllocator.getNextId(), node.getOutputVariables(), ImmutableList.of(new ArrayList<>(assignments.getExpressions())), Optional.empty());
            return new ProjectNode(node.getSourceLocation(), idAllocator.getNextId(), valuesNode, assignments, LOCAL);
        }

        /**
         * Returns true if the metadata indicates that {@code table} has positive row count for the rows matching {@code tupleDomain}.
         * This function could be expensive as it involves a blocking operation to obtain the table metadata.
         */
        private boolean hasPositiveRowCount(TableHandle table, TupleDomain<ColumnHandle> tupleDomain)
        {
            if (ignoreMetadataStats) {
                return true;
            }
            TableStatistics tableStatistics = metadata.getTableStatistics(session, table, ImmutableList.of(), new Constraint<>(tupleDomain));
            return !tableStatistics.getRowCount().isUnknown() && tableStatistics.getRowCount().getValue() > 0;
        }

        private RowExpression evaluateMinMax(FunctionMetadata aggregationFunctionMetadata, List<RowExpression> arguments)
        {
            Type returnType = metadata.getFunctionAndTypeManager().getType(aggregationFunctionMetadata.getReturnType());
            if (arguments.isEmpty()) {
                return constant(null, returnType);
            }

            String scalarFunctionName = metadataQueryOptimizer.getAggregationScalarMapping().get(aggregationFunctionMetadata.getName()).getObjectName();
            ConnectorSession connectorSession = session.toConnectorSession();
            while (arguments.size() > 1) {
                List<RowExpression> reducedArguments = new ArrayList<>();
                // We fold for every 100 values because GREATEST/LEAST has argument count limit
                for (List<RowExpression> partitionedArguments : Lists.partition(arguments, 100)) {
                    RowExpression expression = expressionOptimizerManager.getExpressionOptimizer(connectorSession).optimize(
                            call(
                                    metadata.getFunctionAndTypeManager(),
                                    scalarFunctionName,
                                    returnType,
                                    partitionedArguments),
                            EVALUATED,
                            connectorSession,
                            i -> i);
                    verify(expression instanceof ConstantExpression, "Expected constant expression");
                    reducedArguments.add(expression);
                }
                arguments = reducedArguments;
            }
            return arguments.stream().collect(onlyElement());
        }

        private static Optional<TableScanNode> findTableScan(PlanNode source, RowExpressionDeterminismEvaluator determinismEvaluator)
        {
            while (true) {
                // allow any chain of linear transformations
                if (source instanceof MarkDistinctNode ||
                        source instanceof FilterNode ||
                        source instanceof SortNode) {
                    source = source.getSources().get(0);
                }
                else if (source instanceof ProjectNode) {
                    // verify projections are deterministic
                    ProjectNode project = (ProjectNode) source;
                    if (!project.getAssignments().getExpressions().stream().allMatch(determinismEvaluator::isDeterministic)) {
                        return Optional.empty();
                    }
                    source = project.getSource();
                }
                else if (source instanceof TableScanNode) {
                    return Optional.of((TableScanNode) source);
                }
                else {
                    return Optional.empty();
                }
            }
        }
    }

    private static class Replacer
            extends SimplePlanRewriter<Void>
    {
        private final ValuesNode replacement;

        private Replacer(ValuesNode replacement)
        {
            this.replacement = replacement;
        }

        @Override
        public PlanNode visitTableScan(TableScanNode node, RewriteContext<Void> context)
        {
            return replacement;
        }
    }

    private static <T, R> Optional<List<R>> traverse(List<T> items, Function<T, Optional<R>> mapper)
    {
        ImmutableList.Builder<R> builder = ImmutableList.builder();
        for (T item : items) {
            Optional<R> mapped = mapper.apply(item);
            if (!mapped.isPresent()) {
                return Optional.empty();
            }
            builder.add(mapped.get());
        }
        return Optional.of(builder.build());
    }

    private enum BoundKind
    {
        MIN,
        MAX;

        private static Optional<BoundKind> fromFunctionName(CatalogSchemaName defaultNamespace, QualifiedObjectName functionName)
        {
            if (functionName.equals(QualifiedObjectName.valueOf(defaultNamespace, "min"))) {
                return Optional.of(MIN);
            }
            if (functionName.equals(QualifiedObjectName.valueOf(defaultNamespace, "max"))) {
                return Optional.of(MAX);
            }
            return Optional.empty();
        }

        private Optional<NullableValue> extractFrom(PartitionColumnBounds bounds)
        {
            return this == MIN ? bounds.getMinValue() : bounds.getMaxValue();
        }
    }

    private static final class BoundAggregation
    {
        private final VariableReferenceExpression outputVariable;
        private final BoundKind kind;
        private final ColumnHandle column;

        private BoundAggregation(
                VariableReferenceExpression outputVariable,
                BoundKind kind,
                ColumnHandle column)
        {
            this.outputVariable = requireNonNull(outputVariable, "outputVariable is null");
            this.kind = requireNonNull(kind, "kind is null");
            this.column = requireNonNull(column, "column is null");
        }

        private VariableReferenceExpression getOutputVariable()
        {
            return outputVariable;
        }

        private BoundKind getKind()
        {
            return kind;
        }

        private ColumnHandle getColumn()
        {
            return column;
        }
    }

    private static final class ResolvedTableScan
    {
        private final TableScanNode tableScan;
        private final TupleDomain<ColumnHandle> constraint;
        private final Map<VariableReferenceExpression, ColumnHandle> visibleColumns;

        private ResolvedTableScan(
                TableScanNode tableScan,
                TupleDomain<ColumnHandle> constraint,
                Map<VariableReferenceExpression, ColumnHandle> visibleColumns)
        {
            this.tableScan = requireNonNull(tableScan, "tableScan is null");
            this.constraint = requireNonNull(constraint, "constraint is null");
            this.visibleColumns = ImmutableMap.copyOf(requireNonNull(visibleColumns, "visibleColumns is null"));
        }

        private TableScanNode getTableScan()
        {
            return tableScan;
        }

        private TupleDomain<ColumnHandle> getConstraint()
        {
            return constraint;
        }

        private Map<VariableReferenceExpression, ColumnHandle> getVisibleColumns()
        {
            return visibleColumns;
        }

        private ResolvedTableScan withConstraint(TupleDomain<ColumnHandle> newConstraint)
        {
            return new ResolvedTableScan(tableScan, newConstraint, visibleColumns);
        }

        private ResolvedTableScan withProject(ProjectNode project)
        {
            Map<VariableReferenceExpression, ColumnHandle> projected = project.getAssignments().entrySet().stream()
                    .filter(entry -> entry.getValue() instanceof VariableReferenceExpression)
                    .filter(entry -> visibleColumns.containsKey(entry.getValue()))
                    .collect(toImmutableMap(Map.Entry::getKey, entry -> visibleColumns.get(entry.getValue())));
            return new ResolvedTableScan(tableScan, constraint, projected);
        }
    }

    private static final class TableScanResolver
            extends InternalPlanVisitor<Optional<ResolvedTableScan>, Void>
    {
        private final RowExpressionDomainTranslator domainTranslator;
        private final ConnectorSession connectorSession;

        private TableScanResolver(Metadata metadata, ConnectorSession connectorSession)
        {
            this.domainTranslator = new RowExpressionDomainTranslator(metadata);
            this.connectorSession = requireNonNull(connectorSession, "connectorSession is null");
        }

        @Override
        public Optional<ResolvedTableScan> visitPlan(PlanNode node, Void context)
        {
            return Optional.empty();
        }

        @Override
        public Optional<ResolvedTableScan> visitTableScan(TableScanNode node, Void context)
        {
            return Optional.of(new ResolvedTableScan(node, node.getCurrentConstraint(), node.getAssignments()));
        }

        @Override
        public Optional<ResolvedTableScan> visitProject(ProjectNode node, Void context)
        {
            return node.getSource().accept(this, context)
                    .map(child -> child.withProject(node));
        }

        @Override
        public Optional<ResolvedTableScan> visitFilter(FilterNode node, Void context)
        {
            return node.getSource().accept(this, context)
                    .flatMap(child -> applyFilter(child, node));
        }

        private Optional<ResolvedTableScan> applyFilter(ResolvedTableScan child, FilterNode filter)
        {
            DomainTranslator.ExtractionResult<VariableReferenceExpression> extraction =
                    domainTranslator.fromPredicate(connectorSession, filter.getPredicate());
            if (!extraction.getRemainingExpression().equals(TRUE_CONSTANT)) {
                return Optional.empty();
            }

            TupleDomain<VariableReferenceExpression> filterDomain = extraction.getTupleDomain();
            if (filterDomain.isNone()) {
                return Optional.of(child.withConstraint(TupleDomain.none()));
            }

            Map<VariableReferenceExpression, ColumnHandle> visibleColumns = child.getVisibleColumns();
            if (!filterDomain.getDomains().isPresent()) {
                return Optional.of(child);
            }
            Map<VariableReferenceExpression, Domain> domains = filterDomain.getDomains().get();
            if (!visibleColumns.keySet().containsAll(domains.keySet())) {
                return Optional.empty();
            }

            Map<ColumnHandle, Domain> mergedDomains = new HashMap<>(domains.size());
            domains.forEach((variable, domain) -> mergedDomains.merge(visibleColumns.get(variable), domain, Domain::intersect));
            TupleDomain<ColumnHandle> mappedDomain = TupleDomain.withColumnDomains(mergedDomains);
            return Optional.of(child.withConstraint(child.getConstraint().intersect(mappedDomain)));
        }
    }
}
