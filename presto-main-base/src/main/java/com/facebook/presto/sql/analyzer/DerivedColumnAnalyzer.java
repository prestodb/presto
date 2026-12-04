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
package com.facebook.presto.sql.analyzer;

import com.facebook.presto.Session;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.metadata.Metadata;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorId;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.spi.function.FunctionHandle;
import com.facebook.presto.spi.function.FunctionMetadata;
import com.facebook.presto.sql.parser.ParsingException;
import com.facebook.presto.sql.parser.SqlParser;
import com.facebook.presto.sql.planner.TypeProvider;
import com.facebook.presto.sql.tree.CurrentTime;
import com.facebook.presto.sql.tree.CurrentUser;
import com.facebook.presto.sql.tree.DefaultExpressionTraversalVisitor;
import com.facebook.presto.sql.tree.Expression;
import com.facebook.presto.sql.tree.FunctionCall;
import com.facebook.presto.sql.tree.GroupingOperation;
import com.facebook.presto.sql.tree.Identifier;
import com.facebook.presto.sql.tree.LambdaExpression;
import com.facebook.presto.sql.tree.Node;
import com.facebook.presto.sql.tree.NodeLocation;
import com.facebook.presto.sql.tree.NodeRef;
import com.facebook.presto.sql.tree.Parameter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.facebook.presto.spi.connector.ConnectorCapabilities.SUPPORTS_DERIVED_COLUMNS;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.VIRTUAL;
import static com.facebook.presto.spi.function.FunctionKind.SCALAR;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.INVALID_PARAMETER_USAGE;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.TYPE_MISMATCH;
import static com.facebook.presto.util.AnalyzerUtil.createParsingOptions;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.lang.String.format;
import static java.util.Collections.emptyMap;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;

/**
 * Validates derived column definitions (RFC-0025) and finds the derived columns that depend on a column.
 * <p>
 * A derived column is defined by an expression over the other, non-derived columns of its table. The
 * expression must be deterministic, must use only scalar functions, must reference at least one column,
 * and its result must be insertable into the derived column, so that the column can always be populated
 * with the expression's value.
 */
public final class DerivedColumnAnalyzer
{
    private static final SqlParser SQL_PARSER = new SqlParser();

    // These functions are marked deterministic because they return the same value for the whole query, but
    // that value depends on when the query runs and on the session, not on the row
    // TODO: The list is not exhaustive, and FWIW, it cannot be!
    private static final Set<String> SESSION_DEPENDENT_FUNCTIONS = ImmutableSet.of(
            "current_date",
            "current_time",
            "current_timestamp",
            "current_timezone",
            "localtime",
            "localtimestamp",
            "now");

    private DerivedColumnAnalyzer() {}

    public static boolean supportsDerivedColumns(Session session, Metadata metadata, ConnectorId connectorId)
    {
        return metadata.getConnectorCapabilities(session, connectorId).contains(SUPPORTS_DERIVED_COLUMNS);
    }

    /**
     * Validates the definition of {@code derivedColumn} against the other columns of its table.
     * <p>
     * The expression is parsed from the text stored in the derived column spec rather than taken from the
     * statement, so what gets validated is exactly what is persisted and read back from the table metadata.
     *
     * @param tableColumns all columns of the table, which may include {@code derivedColumn} itself
     * @param node the statement element that errors are reported against
     */
    public static void validateDerivedColumn(
            Session session,
            Metadata metadata,
            String catalogName,
            ColumnMetadata derivedColumn,
            List<ColumnMetadata> tableColumns,
            Node node,
            WarningCollector warningCollector)
    {
        String columnName = derivedColumn.getName();
        DerivedColumnSpec spec = derivedColumn.getDerivedColumnSpec()
                .orElseThrow(() -> new IllegalArgumentException(format("Column '%s' is not a derived column", columnName)));

        if (spec.getDerivedColumnType() == VIRTUAL) {
            throw new SemanticException(NOT_SUPPORTED, node, "Derived column '%s': VIRTUAL derived columns are not supported", columnName);
        }

        Expression expression;
        try {
            expression = SQL_PARSER.createExpression(spec.getDerivedColumnExpression(), createParsingOptions(session, warningCollector));
        }
        catch (ParsingException e) {
            throw new SemanticException(NOT_SUPPORTED, e, node.getLocation(), "Derived column '%s': expression '%s' cannot be parsed: %s",
                    columnName, spec.getDerivedColumnExpression(), e.getErrorMessage());
        }

        ExpressionCollector collected = ExpressionCollector.collect(expression);
        if (!collected.parameters.isEmpty()) {
            throw new SemanticException(INVALID_PARAMETER_USAGE, node, "Derived column '%s': expression cannot contain parameters", columnName);
        }
        if (!collected.sessionDependentExpressions.isEmpty()) {
            throw new SemanticException(NOT_SUPPORTED, node, "Derived column '%s': expression must be deterministic, but it uses %s",
                    columnName, collected.sessionDependentExpressions.get(0));
        }
        if (!collected.aggregationWindowOrGroupingExpressions.isEmpty()) {
            throw new SemanticException(CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING, node, "Derived column '%s': expression cannot contain aggregations, window functions or grouping operations: %s",
                    columnName, collected.aggregationWindowOrGroupingExpressions.get(0));
        }

        // Derived columns are left out of the scope below, so this check only turns a "cannot be resolved" error into a clearer one
        Set<String> derivedColumnNames = tableColumns.stream()
                .filter(column -> column.getDerivedColumnSpec().isPresent())
                .map(ColumnMetadata::getName)
                .collect(toImmutableSet());
        for (Identifier reference : collected.columnReferences) {
            String referencedColumn = metadata.normalizeIdentifier(session, catalogName, reference.getValue());
            if (referencedColumn.equals(columnName)) {
                throw new SemanticException(NOT_SUPPORTED, node, "Derived column '%s': expression cannot reference the column itself", columnName);
            }
            if (derivedColumnNames.contains(referencedColumn)) {
                throw new SemanticException(NOT_SUPPORTED, node, "Derived column '%s': expression cannot reference derived column '%s'", columnName, referencedColumn);
            }
        }

        List<Field> baseColumns = tableColumns.stream()
                .filter(column -> !column.isHidden() && !column.getDerivedColumnSpec().isPresent())
                .map(column -> Field.newUnqualified(Optional.empty(), column.getName(), column.getType()))
                .collect(toImmutableList());
        Scope scope = Scope.builder()
                .withRelationType(RelationId.anonymous(), new RelationType(baseColumns))
                .build();

        FunctionAndTypeResolver functionAndTypeResolver = metadata.getFunctionAndTypeManager().getFunctionAndTypeResolver();
        ExpressionAnalyzer analyzer = ExpressionAnalyzer.createWithoutSubqueries(
                functionAndTypeResolver,
                // The definition outlives the session, so it cannot use temporary functions created in it
                Optional.empty(),
                session.getTransactionId(),
                session.getSqlFunctionProperties(),
                TypeProvider.empty(),
                emptyMap(),
                subquery -> new SemanticException(NOT_SUPPORTED, subquery, "expression cannot contain a subquery"),
                warningCollector,
                false);
        Type expressionType;
        try {
            expressionType = analyzer.analyze(expression, scope);
        }
        catch (SemanticException e) {
            throw new SemanticException(e.getCode(), e, node.getLocation(), "Derived column '%s': %s", columnName, messageWithoutLocation(e));
        }

        if (analyzer.getColumnReferences().isEmpty()) {
            // A derived column expression without a reference to any column is a mere constant. This is because expressions are supposed to be deterministic,
            // even beyond query boundaries. The check indicates user error. A column with constant expression, can use alternatives like 'default expressions'.
            throw new SemanticException(NOT_SUPPORTED, node, "Derived column '%s': expression must reference at least one column", columnName);
        }

        for (Map.Entry<NodeRef<FunctionCall>, FunctionHandle> resolvedFunction : analyzer.getResolvedFunctions().entrySet()) {
            FunctionMetadata function = functionAndTypeResolver.getFunctionMetadata(resolvedFunction.getValue());
            if (function.getFunctionKind() != SCALAR) {
                throw new SemanticException(CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING, node, "Derived column '%s': expression cannot contain aggregations, window functions or grouping operations: %s",
                        columnName, resolvedFunction.getKey().getNode());
            }
            String functionName = function.getName().getObjectName();
            if (!function.isDeterministic() || SESSION_DEPENDENT_FUNCTIONS.contains(functionName)) {
                throw new SemanticException(NOT_SUPPORTED, node, "Derived column '%s': expression must be deterministic, but it uses %s", columnName, functionName);
            }
        }

        // The same rule as INSERT, so the column can always be populated with the value of its expression
        Type columnType = derivedColumn.getType();
        if (!functionAndTypeResolver.canCoerce(expressionType, columnType)) {
            throw new SemanticException(TYPE_MISMATCH, node, "Derived column '%s' is of type %s, but its expression is of type %s", columnName, columnType, expressionType);
        }
    }

    /**
     * Returns the derived columns among {@code tableColumns} whose expression references {@code columnName}.
     * A derived column whose stored expression no longer parses is skipped, since nothing can be derived from it.
     */
    public static List<String> getDependentDerivedColumns(
            Session session,
            Metadata metadata,
            String catalogName,
            List<ColumnMetadata> tableColumns,
            String columnName)
    {
        ImmutableList.Builder<String> dependents = ImmutableList.builder();
        for (ColumnMetadata column : tableColumns) {
            if (!column.getDerivedColumnSpec().isPresent() || column.getName().equals(columnName)) {
                continue;
            }
            Expression expression;
            try {
                expression = SQL_PARSER.createExpression(column.getDerivedColumnSpec().get().getDerivedColumnExpression(), createParsingOptions(session));
            }
            catch (ParsingException e) {
                continue;
            }
            boolean referencesColumn = ExpressionCollector.collect(expression).columnReferences.stream()
                    .anyMatch(reference -> metadata.normalizeIdentifier(session, catalogName, reference.getValue()).equals(columnName));
            if (referencesColumn) {
                dependents.add(column.getName());
            }
        }
        return dependents.build();
    }

    /**
     * Fails if a derived column depends on {@code columnName}, because {@code operation} would invalidate its expression.
     *
     * @param operation the change being made, used in the error message, e.g. "drop" or "rename"
     */
    public static void checkNoDependentDerivedColumns(
            Session session,
            Metadata metadata,
            String catalogName,
            List<ColumnMetadata> tableColumns,
            String columnName,
            String operation,
            Node node)
    {
        List<String> dependents = getDependentDerivedColumns(session, metadata, catalogName, tableColumns, columnName);
        if (dependents.isEmpty()) {
            return;
        }
        String quotedDependents = dependents.stream()
                .map(dependent -> "'" + dependent + "'")
                .collect(joining(", "));
        throw new SemanticException(NOT_SUPPORTED, node, "Cannot %s column '%s': derived %s %s %s on it",
                operation,
                columnName,
                dependents.size() == 1 ? "column" : "columns",
                quotedDependents,
                dependents.size() == 1 ? "depends" : "depend");
    }

    /**
     * Fails if adding, dropping or changing a nested field of {@code columnName} would change a derived column,
     * or the input of one.
     */
    public static void checkCanAlterNestedFields(
            Session session,
            Metadata metadata,
            String catalogName,
            List<ColumnMetadata> tableColumns,
            String columnName,
            Node node)
    {
        boolean isDerivedColumn = tableColumns.stream()
                .anyMatch(column -> column.getName().equals(columnName) && column.getDerivedColumnSpec().isPresent());
        if (isDerivedColumn) {
            throw new SemanticException(NOT_SUPPORTED, node, "Cannot alter nested fields of derived column '%s'", columnName);
        }
        checkNoDependentDerivedColumns(session, metadata, catalogName, tableColumns, columnName, "alter nested fields of", node);
    }

    // The location of an error found while analyzing the expression points into the stored expression text,
    // not into the statement, so it is dropped in favor of the location of the column definition
    private static String messageWithoutLocation(SemanticException e)
    {
        String message = e.getMessage();
        if (e.getLocation().isPresent()) {
            NodeLocation location = e.getLocation().get();
            String prefix = format("line %s:%s: ", location.getLineNumber(), location.getColumnNumber());
            if (message.startsWith(prefix)) {
                return message.substring(prefix.length());
            }
        }
        return message;
    }

    /**
     * Collects, in one pass over an expression, the parts that need checks beyond what {@link ExpressionAnalyzer} does.
     * Column references are the identifiers that are neither lambda arguments nor field names of a dereference.
     */
    private static final class ExpressionCollector
            extends DefaultExpressionTraversalVisitor<Void, Set<String>>
    {
        private final List<Identifier> columnReferences = new ArrayList<>();
        private final List<Expression> sessionDependentExpressions = new ArrayList<>();
        private final List<Expression> aggregationWindowOrGroupingExpressions = new ArrayList<>();
        private final List<Parameter> parameters = new ArrayList<>();

        static ExpressionCollector collect(Expression expression)
        {
            ExpressionCollector collector = new ExpressionCollector();
            collector.process(expression, ImmutableSet.of());
            return collector;
        }

        @Override
        protected Void visitIdentifier(Identifier node, Set<String> lambdaArguments)
        {
            if (!lambdaArguments.contains(node.getValue().toLowerCase(ENGLISH))) {
                columnReferences.add(node);
            }
            return null;
        }

        @Override
        protected Void visitLambdaExpression(LambdaExpression node, Set<String> lambdaArguments)
        {
            // The default traversal does not enter lambda bodies, which can reference columns too
            Set<String> argumentsInScope = ImmutableSet.<String>builder()
                    .addAll(lambdaArguments)
                    .addAll(node.getArguments().stream()
                            .map(argument -> argument.getName().getValue().toLowerCase(ENGLISH))
                            .iterator())
                    .build();
            return process(node.getBody(), argumentsInScope);
        }

        @Override
        protected Void visitFunctionCall(FunctionCall node, Set<String> lambdaArguments)
        {
            // Analyzing a window function needs the enclosing query, so these are rejected before analysis
            if (node.getWindow().isPresent() || node.getFilter().isPresent() || node.getOrderBy().isPresent()) {
                aggregationWindowOrGroupingExpressions.add(node);
            }
            return super.visitFunctionCall(node, lambdaArguments);
        }

        @Override
        protected Void visitGroupingOperation(GroupingOperation node, Set<String> lambdaArguments)
        {
            aggregationWindowOrGroupingExpressions.add(node);
            return null;
        }

        @Override
        protected Void visitCurrentTime(CurrentTime node, Set<String> lambdaArguments)
        {
            sessionDependentExpressions.add(node);
            return null;
        }

        @Override
        protected Void visitCurrentUser(CurrentUser node, Set<String> lambdaArguments)
        {
            sessionDependentExpressions.add(node);
            return null;
        }

        @Override
        protected Void visitParameter(Parameter node, Set<String> lambdaArguments)
        {
            parameters.add(node);
            return null;
        }
    }
}
