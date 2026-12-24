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
package com.facebook.presto.execution;

import com.facebook.presto.Session;
import com.facebook.presto.common.QualifiedObjectName;
import com.facebook.presto.common.block.BlockBuilder;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.metadata.Metadata;
import com.facebook.presto.spi.ConnectorId;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.procedure.BaseProcedure;
import com.facebook.presto.spi.procedure.BaseProcedure.BaseArgument;
import com.facebook.presto.spi.procedure.Procedure;
import com.facebook.presto.spi.security.AccessControl;
import com.facebook.presto.sql.analyzer.SemanticException;
import com.facebook.presto.sql.planner.ParameterRewriter;
import com.facebook.presto.sql.tree.Call;
import com.facebook.presto.sql.tree.CallArgument;
import com.facebook.presto.sql.tree.Expression;
import com.facebook.presto.sql.tree.ExpressionTreeRewriter;
import com.facebook.presto.sql.tree.FunctionCall;
import com.facebook.presto.sql.tree.Identifier;
import com.facebook.presto.sql.tree.NodeRef;
import com.facebook.presto.sql.tree.Parameter;
import com.facebook.presto.sql.tree.QualifiedName;
import com.facebook.presto.transaction.TransactionManager;
import com.google.common.util.concurrent.ListenableFuture;

import java.lang.invoke.MethodType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.function.Predicate;

import static com.facebook.presto.common.type.TypeUtils.writeNativeValue;
import static com.facebook.presto.metadata.BuiltInTypeAndFunctionNamespaceManager.JAVA_BUILTIN_NAMESPACE;
import static com.facebook.presto.metadata.MetadataUtil.catalogError;
import static com.facebook.presto.metadata.MetadataUtil.createQualifiedObjectName;
import static com.facebook.presto.metadata.MetadataUtil.getConnectorIdOrThrow;
import static com.facebook.presto.metadata.MetadataUtil.toSchemaTableName;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_PROCEDURE_ARGUMENT;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_PROCEDURE_DEFINITION;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.spi.StandardErrorCode.PROCEDURE_CALL_FAILED;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.INVALID_PROCEDURE_ARGUMENTS;
import static com.facebook.presto.sql.analyzer.utils.ParameterUtils.parameterExtractor;
import static com.facebook.presto.sql.planner.ExpressionInterpreter.evaluateConstantExpression;
import static com.facebook.presto.util.Failures.checkArgument;
import static com.facebook.presto.util.Failures.checkCondition;
import static com.google.common.base.Throwables.throwIfInstanceOf;
import static com.google.common.base.Verify.verify;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static java.lang.String.format;
import static java.util.Arrays.asList;
import static java.util.Locale.ENGLISH;

public class CallTask
        implements DDLDefinitionTask<Call>
{
    @Override
    public String getName()
    {
        return "CALL";
    }

    @Override
    public ListenableFuture<?> execute(Call call, TransactionManager transactionManager, Metadata metadata, AccessControl accessControl, Session session, List<Expression> parameters, WarningCollector warningCollector, String query)
    {
        if (!transactionManager.getTransactionInfo(session.getRequiredTransactionId()).isAutoCommitContext()) {
            throw new PrestoException(NOT_SUPPORTED, "Procedures cannot be called within a transaction (use autocommit mode)");
        }

        QualifiedObjectName procedureName = createQualifiedObjectName(session, call, call.getName(), metadata);
        ConnectorId connectorId = getConnectorIdOrThrow(session, metadata, procedureName.getCatalogName(), call, catalogError);
        BaseProcedure procedure = metadata.getProcedureRegistry().resolve(connectorId, toSchemaTableName(procedureName));
        accessControl.checkCanCallProcedure(session.getRequiredTransactionId(), session.getIdentity(), session.getAccessControlContext(), procedureName);

        Map<NodeRef<Parameter>, Expression> parameterLookup = parameterExtractor(call, parameters);
        checkArgument(procedure instanceof Procedure, "Must call an inner procedure in CallTask");
        Procedure innerProcedure = (Procedure) procedure;
        Object[] values = extractParameterValuesInOrder(call, innerProcedure, metadata, session, parameterLookup);

        // validate arguments
        MethodType methodType = innerProcedure.getMethodHandle().type();
        for (int i = 0; i < innerProcedure.getArguments().size(); i++) {
            if ((values[i] == null) && methodType.parameterType(i).isPrimitive()) {
                String name = innerProcedure.getArguments().get(i).getName();
                throw new PrestoException(INVALID_PROCEDURE_ARGUMENT, "Procedure argument cannot be null: " + name);
            }
        }

        // insert session argument
        List<Object> arguments = new ArrayList<>();
        Iterator<Object> valuesIterator = asList(values).iterator();
        for (Class<?> type : methodType.parameterList()) {
            if (ConnectorSession.class.isAssignableFrom(type)) {
                arguments.add(session.toConnectorSession(connectorId));
            }
            else {
                arguments.add(valuesIterator.next());
            }
        }

        try {
            innerProcedure.getMethodHandle().invokeWithArguments(arguments);
        }
        catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            throwIfInstanceOf(t, PrestoException.class);
            throw new PrestoException(PROCEDURE_CALL_FAILED, t);
        }

        return immediateFuture(null);
    }

    public static Object[] extractParameterValuesInOrder(Call call, BaseProcedure<?> procedure, Metadata metadata, Session session, Map<NodeRef<Parameter>, Expression> parameterLookup)
    {
        // map declared argument names to positions
        Map<String, Integer> positions = new HashMap<>();
        for (int i = 0; i < procedure.getArguments().size(); i++) {
            positions.put(procedure.getArguments().get(i).getName(), i);
        }

        // per specification, do not allow mixing argument types
        Predicate<CallArgument> hasName = argument -> argument.getName().isPresent();
        boolean anyNamed = call.getArguments().stream().anyMatch(hasName);
        boolean allNamed = call.getArguments().stream().allMatch(hasName);
        if (anyNamed && !allNamed) {
            throw new SemanticException(INVALID_PROCEDURE_ARGUMENTS, call, "Named and positional arguments cannot be mixed");
        }

        Map<String, Integer> canonicalPositions = new HashMap<>();
        Set<String> ambiguousCanonicalPositions = new HashSet<>();
        if (anyNamed) {
            for (int i = 0; i < procedure.getArguments().size(); i++) {
                String name = procedure.getArguments().get(i).getName();
                String canonicalName = name.toUpperCase(ENGLISH);
                if (canonicalPositions.putIfAbsent(canonicalName, i) != null) {
                    ambiguousCanonicalPositions.add(canonicalName);
                }
            }
        }

        // get the argument names in call order
        Map<String, CallArgument> names = new LinkedHashMap<>();
        for (int i = 0; i < call.getArguments().size(); i++) {
            CallArgument argument = call.getArguments().get(i);
            if (argument.getNameIdentifier().isPresent()) {
                Identifier name = argument.getNameIdentifier().get();
                Integer position = positions.get(name.getValue());
                if (position == null && !name.isDelimited()) {
                    if (ambiguousCanonicalPositions.contains(name.getCanonicalValue())) {
                        throw new SemanticException(INVALID_PROCEDURE_ARGUMENTS, argument, "Ambiguous argument name: %s", formatArgumentName(name));
                    }
                    position = canonicalPositions.get(name.getCanonicalValue());
                }
                if (position == null) {
                    throw new SemanticException(INVALID_PROCEDURE_ARGUMENTS, argument, "Unknown argument name: %s", formatArgumentName(name));
                }
                String declaredName = procedure.getArguments().get(position).getName();
                if (names.put(declaredName, argument) != null) {
                    throw new SemanticException(INVALID_PROCEDURE_ARGUMENTS, argument, "Duplicate procedure argument: %s", formatArgumentName(name));
                }
            }
            else if (i < procedure.getArguments().size()) {
                names.put(procedure.getArguments().get(i).getName(), argument);
            }
            else {
                throw new SemanticException(INVALID_PROCEDURE_ARGUMENTS, call, "Too many arguments for procedure");
            }
        }

        procedure.getArguments().stream()
                .filter(BaseArgument::isRequired)
                .filter(argument -> !names.containsKey(argument.getName()))
                .map(BaseArgument::getName)
                .findFirst()
                .ifPresent(argument -> {
                    throw new SemanticException(INVALID_PROCEDURE_ARGUMENTS, call, format("Required procedure argument '%s' is missing", argument));
                });

        // get argument values
        Object[] values = new Object[procedure.getArguments().size()];
        for (Entry<String, CallArgument> entry : names.entrySet()) {
            CallArgument callArgument = entry.getValue();
            int index = positions.get(entry.getKey());
            BaseArgument argument = procedure.getArguments().get(index);

            Expression expression = rewriteWithDefaultNamespace(callArgument.getValue(), parameterLookup);
            Type type = metadata.getType(argument.getType());
            checkCondition(type != null, INVALID_PROCEDURE_DEFINITION, "Unknown procedure argument type: %s", argument.getType());

            Object value = evaluateConstantExpression(expression, type, metadata, session, parameterLookup);

            values[index] = toTypeObjectValue(session, type, value);
        }

        // fill values with optional arguments defaults
        for (int i = 0; i < procedure.getArguments().size(); i++) {
            BaseArgument argument = procedure.getArguments().get(i);

            if (!names.containsKey(argument.getName())) {
                verify(argument.isOptional());
                values[i] = toTypeObjectValue(session, metadata.getType(argument.getType()), argument.getDefaultValue());
            }
        }

        return values;
    }

    private static String formatArgumentName(Identifier name)
    {
        if (name.isDelimited()) {
            return '"' + name.getValue().replace("\"", "\"\"") + '"';
        }
        return name.getValue();
    }

    private static Object toTypeObjectValue(Session session, Type type, Object value)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        writeNativeValue(type, blockBuilder, value);
        return type.getObjectValue(session.getSqlFunctionProperties(), blockBuilder, 0);
    }

    /**
     * Rewrites a procedure argument expression so that unqualified function calls are explicitly
     * bound to the {@code presto.default} namespace. Parameters are substituted first via
     * {@link ParameterRewriter}. This ensures built-in Java functions are resolved correctly
     * even when sidecar is enabled in a native cluster and a different default function namespace is configured
     * for the cluster — procedure argument expressions must always evaluate against the built-in implementations.
     */
    private static Expression rewriteWithDefaultNamespace(Expression expression, Map<NodeRef<Parameter>, Expression> parameterLookup)
    {
        return ExpressionTreeRewriter.rewriteWith(
                new ParameterRewriter(parameterLookup)
                {
                    @Override
                    public Expression rewriteFunctionCall(FunctionCall node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                    {
                        FunctionCall rewritten = treeRewriter.defaultRewrite(node, context);
                        QualifiedName name = rewritten.getName();
                        if (!name.getPrefix().isPresent()) {
                            return new FunctionCall(
                                    QualifiedName.of(JAVA_BUILTIN_NAMESPACE.getCatalogName(), JAVA_BUILTIN_NAMESPACE.getSchemaName(), name.getSuffix()),
                                    rewritten.getWindow(),
                                    rewritten.getFilter(),
                                    rewritten.getOrderBy(),
                                    rewritten.isDistinct(),
                                    rewritten.isIgnoreNulls(),
                                    rewritten.getArguments());
                        }
                        return rewritten;
                    }
                },
                expression);
    }
}
