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
import com.facebook.presto.common.function.OperatorType;
import com.facebook.presto.common.type.ArrayType;
import com.facebook.presto.common.type.DecimalType;
import com.facebook.presto.common.type.MapType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.expressions.LogicalRowExpressions;
import com.facebook.presto.expressions.RowExpressionRewriter;
import com.facebook.presto.expressions.RowExpressionTreeRewriter;
import com.facebook.presto.matching.Captures;
import com.facebook.presto.matching.Pattern;
import com.facebook.presto.metadata.FunctionAndTypeManager;
import com.facebook.presto.spi.plan.FilterNode;
import com.facebook.presto.spi.relation.ConstantExpression;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.SpecialFormExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.sql.planner.iterative.Rule;
import com.facebook.presto.sql.relational.FunctionResolution;
import com.facebook.presto.sql.relational.RowExpressionDeterminismEvaluator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.facebook.presto.SystemSessionProperties.REWRITE_CASE_TO_MAP_ENABLED;
import static com.facebook.presto.SystemSessionProperties.isRewriteCaseToMapInputFilterEnabled;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DateType.DATE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.SmallintType.SMALLINT;
import static com.facebook.presto.common.type.TinyintType.TINYINT;
import static com.facebook.presto.expressions.LogicalRowExpressions.extractConjuncts;
import static com.facebook.presto.spi.relation.SpecialFormExpression.Form.IF;
import static com.facebook.presto.spi.relation.SpecialFormExpression.Form.IN;
import static com.facebook.presto.spi.relation.SpecialFormExpression.Form.SWITCH;
import static com.facebook.presto.spi.relation.SpecialFormExpression.Form.WHEN;
import static com.facebook.presto.sql.analyzer.TypeSignatureProvider.fromTypes;
import static com.facebook.presto.sql.planner.plan.Patterns.filter;
import static com.facebook.presto.sql.relational.Expressions.call;
import static com.facebook.presto.sql.relational.Expressions.coalesce;
import static com.facebook.presto.sql.relational.Expressions.constant;
import static com.facebook.presto.sql.relational.Expressions.constantNull;
import static com.facebook.presto.sql.relational.Expressions.specialForm;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

public class RewriteCaseToMap
        extends RowExpressionRewriteRuleSet
{
    private final CaseToMapRewriter caseToMapRewriter;

    public RewriteCaseToMap(FunctionAndTypeManager functionAndTypeManager)
    {
        this(new CaseToMapRewriter(requireNonNull(functionAndTypeManager, "functionAndTypeManager is null")));
    }

    private RewriteCaseToMap(CaseToMapRewriter caseToMapRewriter)
    {
        super(new Rewriter(caseToMapRewriter));
        this.caseToMapRewriter = caseToMapRewriter;
    }

    private static class Rewriter
            implements PlanRowExpressionRewriter
    {
        private final CaseToMapRewriter caseToMapRewriter;

        public Rewriter(CaseToMapRewriter caseToMapRewriter)
        {
            this.caseToMapRewriter = requireNonNull(caseToMapRewriter, "caseToMapRewriter is null");
        }

        @Override
        public RowExpression rewrite(RowExpression expression, Rule.Context context)
        {
            return RowExpressionTreeRewriter.rewriteWith(caseToMapRewriter, expression);
        }
    }

    // A CASE whose WHEN keys and THEN/ELSE values are all constants: the shape the map rewrite applies to.
    // keys and values are in CASE order with duplicate keys dropped, so keys[i] maps to the value CASE returns for it.
    private static class CaseMapping
    {
        private final RowExpression input;
        private final List<RowExpression> keys;
        private final List<RowExpression> values;
        private final RowExpression elseValue;

        private CaseMapping(RowExpression input, List<RowExpression> keys, List<RowExpression> values, RowExpression elseValue)
        {
            this.input = input;
            this.keys = keys;
            this.values = values;
            this.elseValue = elseValue;
        }
    }

    private static class CaseToMapRewriter
            extends RowExpressionRewriter<Void>
    {
        private final FunctionAndTypeManager functionAndTypeManager;
        private final FunctionResolution functionResolution;
        private final LogicalRowExpressions logicalRowExpressions;

        private CaseToMapRewriter(FunctionAndTypeManager functionAndTypeManager)
        {
            this.functionAndTypeManager = functionAndTypeManager;
            this.functionResolution = new FunctionResolution(functionAndTypeManager.getFunctionAndTypeResolver());
            this.logicalRowExpressions = new LogicalRowExpressions(
                    new RowExpressionDeterminismEvaluator(functionAndTypeManager),
                    functionResolution,
                    functionAndTypeManager);
        }

        private boolean addKeyValue(RowExpression key, Set<RowExpression> keySet, List<RowExpression> keys, RowExpression value, List<RowExpression> values)
        {
            // matching types and non-null values only allowed
            if (!(key instanceof ConstantExpression) ||
                    ((ConstantExpression) key).getValue() == null ||
                    (keys.size() > 0 && !keys.get(0).getType().equals(key.getType()))) {
                return false;
            }

            if (keySet.add(key)) {
                // We allow all same type only
                if (values.size() > 0 && !values.get(0).getType().equals(value.getType())) {
                    return false;
                }

                keys.add(key);
                values.add(value);
            }

            return true;
        }

        @Override
        public RowExpression rewriteSpecialForm(SpecialFormExpression node, Void context, RowExpressionTreeRewriter<Void> treeRewriter)
        {
            if (node.getForm() != SWITCH) {
                return rewriteRowExpression(node, context, treeRewriter);
            }

            Optional<CaseMapping> caseMapping = analyze(node);
            if (!caseMapping.isPresent()) {
                return node;
            }
            List<RowExpression> whens = caseMapping.get().keys;
            List<RowExpression> thens = caseMapping.get().values;
            RowExpression checkExpr = caseMapping.get().input;
            RowExpression lastArg = caseMapping.get().elseValue;

            // Here we have all values!
            RowExpression mapLookup = makeMapAndAccess(whens, thens, checkExpr);

            // if there is a non-trivial else, we coalesce
            if (lastArg != null && !lastArg.equals(constantNull(thens.get(0).getType()))) {
                // Null could be a legit value so we coalesce to the else part only if there was no key match
                RowExpression keyArray = call("ARRAY", functionResolution.arrayConstructor(whens.stream().map(x -> x.getType()).collect(Collectors.toList())), new ArrayType(whens.get(0).getType()), whens);
                RowExpression contains = call(functionAndTypeManager, "contains", BOOLEAN, keyArray, checkExpr);
                return coalesce(mapLookup, specialForm(IF, mapLookup.getType(), contains, constant(null, mapLookup.getType()), lastArg));
            }

            return mapLookup;
        }

        private Optional<CaseMapping> analyze(SpecialFormExpression node)
        {
            // by construction we should have at least one WHEN and ELSE is always added if missing
            int numArgs = node.getArguments().size();
            RowExpression lastArg = node.getArguments().get(numArgs - 1);

            checkState(numArgs >= 2);
            checkState(!(lastArg instanceof SpecialFormExpression && ((SpecialFormExpression) lastArg).getForm().equals(WHEN)));

            if (!(lastArg instanceof ConstantExpression)) {
                return Optional.empty();
            }

            RowExpression firstArg = node.getArguments().get(0);
            Set<RowExpression> keySet = new HashSet<>();
            List<RowExpression> whens = new ArrayList<RowExpression>(node.getArguments().size());
            List<RowExpression> thens = new ArrayList<RowExpression>(node.getArguments().size());
            RowExpression checkExpr;
            int start;

            if (!(firstArg instanceof SpecialFormExpression && ((SpecialFormExpression) firstArg).getForm().equals(WHEN))) {
                if (firstArg.equals(constant(true, BOOLEAN))) {
                    // We generate weird CASE (true) WHEN p1 THEN v1 etc. for non-searched case
                    // So drop the true
                    checkExpr = null;
                }
                else {
                    checkExpr = firstArg;
                }

                start = 1;
            }
            else {
                checkExpr = null;
                start = 0;
            }

            for (int i = start; i < numArgs - 1; i++) {
                RowExpression whenClause = node.getArguments().get(i);
                RowExpression value = whenClause.getChildren().get(1);

                if (!(value instanceof ConstantExpression)) {
                    // THEN is not a constant
                    return Optional.empty();
                }

                RowExpression when = whenClause.getChildren().get(0);
                RowExpression key;
                RowExpression curCheck;

                if (when instanceof ConstantExpression) {
                    if (!addKeyValue(when, keySet, whens, value, thens)) {
                        return Optional.empty();
                    }
                }
                else if (logicalRowExpressions.isEqualsExpression(when)) {
                    RowExpression lhs = when.getChildren().get(0);
                    RowExpression rhs = when.getChildren().get(1);

                    if (!lhs.getType().equals(rhs.getType())) {
                        // We keep it simple
                        return Optional.empty();
                    }

                    if (lhs instanceof ConstantExpression) {
                        curCheck = rhs;
                        key = lhs;
                    }
                    else if (rhs instanceof ConstantExpression) {
                        curCheck = lhs;
                        key = rhs;
                    }
                    else {
                        return Optional.empty();
                    }

                    if (checkExpr == null) {
                        checkExpr = curCheck;
                    }
                    else if (!curCheck.equals(checkExpr)) {
                        return Optional.empty();
                    }

                    if (!addKeyValue(key, keySet, whens, value, thens)) {
                        return Optional.empty();
                    }
                }
                else if (when instanceof SpecialFormExpression && ((SpecialFormExpression) when).getForm() == IN) {
                    curCheck = ((SpecialFormExpression) when).getArguments().get(0);
                    if (checkExpr == null) {
                        checkExpr = curCheck;
                    }
                    else if (!curCheck.equals(checkExpr)) {
                        return Optional.empty();
                    }

                    // For IN also we try to gather the args
                    for (int j = 1; j < ((SpecialFormExpression) when).getArguments().size(); j++) {
                        key = ((SpecialFormExpression) when).getArguments().get(j);
                        if (!addKeyValue(key, keySet, whens, value, thens)) {
                            return Optional.empty();
                        }
                    }
                }
                else {
                    return Optional.empty();
                }
            }

            // No WHEN branch (a SWITCH with only its input and ELSE) leaves nothing to map; callers rely on at
            // least one key and value.
            if (checkExpr == null || whens.isEmpty()) {
                return Optional.empty();
            }

            return Optional.of(new CaseMapping(checkExpr, whens, thens, lastArg));
        }

        // For a filter conjunct `CASE ... END IN (c1, ..., cn)` or `CASE ... END = c` over a CASE the map rewrite
        // applies to, whose ELSE value is not one of the c's: the conjunct is true exactly when the input is one of
        // the keys whose CASE value is a c, and false or NULL otherwise (including a NULL input), and a filter drops
        // the row in both of those cases. So in a filter it is equivalent to `input IN (those keys)`, or FALSE when
        // there are none: a predicate on the input column that domain extraction can push into the scan.
        // Empty when the ELSE value is one of the c's, or the conjunct is not of that shape.
        private Optional<RowExpression> toInputFilter(RowExpression conjunct)
        {
            RowExpression caseExpression;
            List<RowExpression> targets;
            if (conjunct instanceof SpecialFormExpression && ((SpecialFormExpression) conjunct).getForm() == IN) {
                List<RowExpression> arguments = ((SpecialFormExpression) conjunct).getArguments();
                caseExpression = arguments.get(0);
                targets = arguments.subList(1, arguments.size());
            }
            else if (logicalRowExpressions.isEqualsExpression(conjunct)) {
                RowExpression lhs = conjunct.getChildren().get(0);
                RowExpression rhs = conjunct.getChildren().get(1);
                caseExpression = isSwitch(lhs) ? lhs : rhs;
                targets = ImmutableList.of(isSwitch(lhs) ? rhs : lhs);
            }
            else {
                return Optional.empty();
            }

            // The THEN, ELSE and compared values are matched with ConstantExpression.equals, which is SQL equality
            // only for these types; e.g. DOUBLE 0.0 and -0.0 are SQL-equal but not equal as constants.
            if (!isSwitch(caseExpression) || !hasValueEqualitySemantics(caseExpression.getType())) {
                return Optional.empty();
            }
            for (RowExpression target : targets) {
                if (!(target instanceof ConstantExpression)
                        || ((ConstantExpression) target).getValue() == null
                        || !target.getType().equals(caseExpression.getType())) {
                    return Optional.empty();
                }
            }

            Optional<CaseMapping> caseMapping = analyze((SpecialFormExpression) caseExpression);
            if (!caseMapping.isPresent()
                    // a plain column: pushable to the scan, and deterministic so evaluating it again is safe
                    || !(caseMapping.get().input instanceof VariableReferenceExpression)
                    || !caseMapping.get().keys.get(0).getType().equals(caseMapping.get().input.getType())
                    || !caseMapping.get().values.get(0).getType().equals(caseExpression.getType())) {
                return Optional.empty();
            }

            Set<RowExpression> targetSet = ImmutableSet.copyOf(targets);
            if (targetSet.contains(caseMapping.get().elseValue)) {
                return Optional.empty();
            }
            ImmutableList.Builder<RowExpression> matchingKeys = ImmutableList.builder();
            for (int i = 0; i < caseMapping.get().keys.size(); i++) {
                if (targetSet.contains(caseMapping.get().values.get(i))) {
                    matchingKeys.add(caseMapping.get().keys.get(i));
                }
            }
            List<RowExpression> keys = matchingKeys.build();
            if (keys.isEmpty()) {
                return Optional.of(constant(false, BOOLEAN));
            }
            return Optional.of(specialForm(IN, BOOLEAN, ImmutableList.<RowExpression>builder().add(caseMapping.get().input).addAll(keys).build()));
        }

        // Replace each top-level conjunct of a filter predicate that toInputFilter applies to.
        private RowExpression rewriteCaseComparisons(RowExpression predicate)
        {
            boolean changed = false;
            ImmutableList.Builder<RowExpression> conjuncts = ImmutableList.builder();
            for (RowExpression conjunct : extractConjuncts(predicate)) {
                Optional<RowExpression> inputFilter = toInputFilter(conjunct);
                conjuncts.add(inputFilter.orElse(conjunct));
                changed |= inputFilter.isPresent();
            }
            return changed ? LogicalRowExpressions.and(conjuncts.build()) : predicate;
        }

        private static boolean hasValueEqualitySemantics(Type type)
        {
            return type.equals(BIGINT)
                    || type.equals(INTEGER)
                    || type.equals(SMALLINT)
                    || type.equals(TINYINT)
                    || type.equals(BOOLEAN)
                    || type.equals(DATE)
                    || type instanceof VarcharType
                    || type instanceof DecimalType;
        }

        private static boolean isSwitch(RowExpression expression)
        {
            return expression instanceof SpecialFormExpression && ((SpecialFormExpression) expression).getForm() == SWITCH;
        }

        private RowExpression makeMapAndAccess(List<RowExpression> keys, List<RowExpression> values, RowExpression mapIndex)
        {
            RowExpression keyArray = call("ARRAY", functionResolution.arrayConstructor(keys.stream().map(x -> x.getType()).collect(Collectors.toList())), new ArrayType(keys.get(0).getType()), keys);
            RowExpression valueArray = call("ARRAY", functionResolution.arrayConstructor(values.stream().map(x -> x.getType()).collect(Collectors.toList())), new ArrayType(values.get(0).getType()), values);
            Type keyType = keys.get(0).getType();
            Type valueType = values.get(0).getType();
            MethodHandle keyEquals =
                    functionAndTypeManager.getJavaScalarFunctionImplementation(
                            functionAndTypeManager.resolveOperator(OperatorType.EQUAL, fromTypes(keyType, keyType))).getMethodHandle();
            MethodHandle keyHashcode =
                    functionAndTypeManager.getJavaScalarFunctionImplementation(
                            functionAndTypeManager.resolveOperator(OperatorType.HASH_CODE, fromTypes(keyType))).getMethodHandle();
            RowExpression map = call(functionAndTypeManager, "MAP", new MapType(keyType, valueType, keyEquals, keyHashcode), keyArray, valueArray);
            return call(functionAndTypeManager, "element_at", valueType, map, mapIndex);
        }
    }

    @Override
    public boolean isRewriterEnabled(Session session)
    {
        return session.getSystemProperty(REWRITE_CASE_TO_MAP_ENABLED, Boolean.class);
    }

    @Override
    public Rule<FilterNode> filterRowExpressionRewriteRule()
    {
        return new FilterRewrite();
    }

    @Override
    public Set<Rule<?>> rules()
    {
        return ImmutableSet.of(
                projectRowExpressionRewriteRule(),
                filterRowExpressionRewriteRule(),
                joinRowExpressionRewriteRule());
    }

    // Filter rewrite that, with rewrite_case_to_map_input_filter on, first replaces each CASE comparison it can with
    // an IN on the CASE input (see toInputFilter), then applies the map rewrite to the CASEs that are left.
    private final class FilterRewrite
            extends RowExpressionRewriteRule<FilterNode>
    {
        @Override
        public boolean isEnabled(Session session)
        {
            return isRewriterEnabled(session);
        }

        @Override
        public Pattern<FilterNode> getPattern()
        {
            return filter();
        }

        @Override
        public Result apply(FilterNode filterNode, Captures captures, Context context)
        {
            RowExpression predicate = filterNode.getPredicate();
            if (isRewriteCaseToMapInputFilterEnabled(context.getSession())) {
                predicate = caseToMapRewriter.rewriteCaseComparisons(predicate);
            }
            RowExpression rewritten = rewriter.rewrite(predicate, context);
            if (filterNode.getPredicate().equals(rewritten)) {
                return Result.empty();
            }
            return Result.ofPlanNode(new FilterNode(filterNode.getSourceLocation(), filterNode.getId(), filterNode.getSource(), rewritten));
        }
    }
}
