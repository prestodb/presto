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
import com.facebook.presto.cost.CostComparator;
import com.facebook.presto.cost.TaskCountEstimator;
import com.facebook.presto.execution.TaskManagerConfig;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.plan.FilterNode;
import com.facebook.presto.spi.plan.JoinNode;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.TableScanNode;
import com.facebook.presto.spi.relation.CallExpression;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.sql.analyzer.FeaturesConfig;
import com.facebook.presto.sql.planner.PartitioningProviderManager;
import com.facebook.presto.sql.planner.PlanOptimizers;
import com.facebook.presto.sql.planner.assertions.BasePlanTest;
import com.facebook.presto.sql.planner.plan.RPCNode;
import com.facebook.presto.testing.LocalQueryRunner;
import com.facebook.presto.tpch.TpchTableHandle;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.intellij.lang.annotations.Language;
import org.testng.annotations.Test;
import org.weakref.jmx.MBeanExporter;
import org.weakref.jmx.testing.TestingMBeanServer;

import java.util.List;
import java.util.Optional;

import static com.facebook.presto.SystemSessionProperties.RPC_FUNCTION_OPTIMIZER_ENABLED;
import static com.facebook.presto.SystemSessionProperties.RPC_STREAMING_MODE;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static com.facebook.presto.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

/**
 * Plans queries whose filters call an RPC function through the whole optimizer list, with the
 * ordinary scalar {@code lower} named as an RPC function. The call must be lifted into an
 * {@code RPCNode} at the filter's final position, after predicate push down has moved the filter to
 * its source, so the call is made only for the rows that reach the filter.
 */
public class TestRpcFunctionFilterPlanning
        extends BasePlanTest
{
    @Test
    public void testCallInFilterIsLifted()
    {
        PlanNode plan = planWithRpcFunction("SELECT orderkey FROM orders WHERE lower(comment) = 'x' AND orderkey < 100");

        RPCNode rpc = onlyRpcNode(plan);
        assertEquals(rpc.getFunctionName(), "lower");
        // The conjunct without the call is evaluated before it.
        assertTrue(searchFrom(rpc.getSource()).where(FilterNode.class::isInstance).findFirst().isPresent());
    }

    /**
     * The filter reads only {@code orders}, so predicate push down moves it below the join, and the
     * call is lifted there: it is made once per order, not once per joined row.
     */
    @Test
    public void testCallInFilterAboveJoinIsLiftedBelowTheJoin()
    {
        PlanNode plan = planWithRpcFunction("SELECT o.orderkey, l.partkey FROM orders o JOIN lineitem l ON o.orderkey = l.orderkey " +
                "WHERE lower(o.comment) = 'x' AND l.quantity > 5");

        RPCNode rpc = onlyRpcNode(plan);
        assertFalse(searchFrom(rpc).where(JoinNode.class::isInstance).findFirst().isPresent(), "the call is above the join");
        assertEquals(scannedTables(rpc), ImmutableSet.of("orders"));
    }

    /**
     * Without a name to match, the filter rule leaves the call in the filter, and nothing is lifted.
     */
    @Test
    public void testCallIsNotLiftedWithoutTheName()
    {
        PlanNode plan = planWithRpcFunction("SELECT orderkey FROM orders WHERE upper(comment) = 'x'");

        assertFalse(searchFrom(plan).where(RPCNode.class::isInstance).findFirst().isPresent());
    }

    /**
     * A BATCH_DEFERRED call in a filter is still in the filter when {@code RpcFunctionOptimizer} first
     * runs, and is lowered into its submit, poll and collect nodes only by the second run.
     */
    @Test
    public void testDeferredCallInFilterIsLifted()
    {
        PlanNode plan = planWithRpcFunction("SELECT orderkey FROM orders WHERE lower(comment) = 'x' AND orderkey < 100", true);

        List<RPCNode> rpcNodes = searchFrom(plan).where(RPCNode.class::isInstance).findAll();
        assertEquals(rpcNodes.stream().map(RPCNode::getExecutionPhase).collect(ImmutableSet.toImmutableSet()),
                ImmutableSet.of(RPCNode.ExecutionPhase.SUBMIT, RPCNode.ExecutionPhase.POLL, RPCNode.ExecutionPhase.COLLECT));
        assertEquals(rpcNodes.size(), 3, "RPC nodes in the plan");
    }

    /**
     * The last run still rejects a BATCH_DEFERRED call that no run can lower, such as one inside a
     * lambda.
     */
    @Test
    public void testDeferredCallInsideALambdaIsRejected()
    {
        PrestoException error = expectThrows(PrestoException.class, () -> planWithRpcFunction(
                "SELECT orderkey FROM orders WHERE any_match(ARRAY[comment], c -> lower(c) = 'x')", true));
        assertTrue(error.getMessage().contains("inside lambdas"), error.getMessage());
    }

    private static RPCNode onlyRpcNode(PlanNode plan)
    {
        List<RPCNode> rpcNodes = searchFrom(plan).where(RPCNode.class::isInstance).findAll();
        assertEquals(rpcNodes.size(), 1, "RPC nodes in the plan");
        return rpcNodes.get(0);
    }

    private static ImmutableSet<String> scannedTables(PlanNode node)
    {
        return searchFrom(node).where(TableScanNode.class::isInstance).<TableScanNode>findAll().stream()
                .map(scan -> ((TpchTableHandle) scan.getTable().getConnectorHandle()).getTableName())
                .collect(ImmutableSet.toImmutableSet());
    }

    private PlanNode planWithRpcFunction(@Language("SQL") String sql)
    {
        return planWithRpcFunction(sql, false);
    }

    private PlanNode planWithRpcFunction(@Language("SQL") String sql, boolean deferred)
    {
        LocalQueryRunner queryRunner = getQueryRunner();
        FeaturesConfig featuresConfig = new FeaturesConfig()
                .setNativeExecutionEnabled(true)
                .setPrestoSparkExecutionEnvironment(deferred);
        List<PlanOptimizer> optimizers = new PlanOptimizers(
                queryRunner.getMetadata(),
                queryRunner.getSqlParser(),
                true,
                new MBeanExporter(new TestingMBeanServer()),
                queryRunner.getSplitManager(),
                queryRunner.getPlanOptimizerManager(),
                queryRunner.getPageSourceManager(),
                queryRunner.getStatsCalculator(),
                queryRunner.getCostCalculator(),
                queryRunner.getEstimatedExchangesCostCalculator(),
                new CostComparator(featuresConfig),
                new TaskCountEstimator(() -> 1),
                new PartitioningProviderManager(),
                featuresConfig,
                queryRunner.getExpressionManager(),
                new TaskManagerConfig(),
                queryRunner.getAccessControl(),
                () -> ImmutableSet.of("lower"),
                new DefaultRpcExecutionPolicy(),
                new DefaultRpcDeferredExecutionRegistry(call -> RpcArgumentLayout.noOptions(),
                        ImmutableList.of(context -> Optional.of(deferredExecution(context.getCall())))))
                .getPlanningTimeOptimizers();
        Session.SessionBuilder session = Session.builder(queryRunner.getDefaultSession())
                .setSystemProperty(RPC_FUNCTION_OPTIMIZER_ENABLED, "true");
        if (deferred) {
            session.setSystemProperty(RPC_STREAMING_MODE, "BATCH_DEFERRED");
        }
        return queryRunner.inTransaction(session.build(), transactionSession ->
                queryRunner.createPlan(transactionSession, sql, optimizers, WarningCollector.NOOP).getRoot());
    }

    private static DeferredRpcExecution deferredExecution(CallExpression call)
    {
        return new DeferredRpcExecution()
        {
            @Override
            public DeferredRpcCall submit()
            {
                return DeferredRpcCall.builder("test_submit", VARCHAR).setArguments(call.getArguments()).build();
            }

            @Override
            public DeferredRpcCall poll(VariableReferenceExpression submittedReceipt)
            {
                return DeferredRpcCall.builder("test_poll", VARCHAR)
                        .setArguments(ImmutableList.of(submittedReceipt))
                        .setInputGroupingExpressions(ImmutableList.of(submittedReceipt))
                        .build();
            }

            @Override
            public DeferredRpcCall collect(VariableReferenceExpression readyReceipt)
            {
                return DeferredRpcCall.builder("test_collect", call.getType())
                        .setArguments(ImmutableList.of(readyReceipt))
                        .setInputGroupingExpressions(ImmutableList.of(readyReceipt))
                        .build();
            }
        };
    }
}
