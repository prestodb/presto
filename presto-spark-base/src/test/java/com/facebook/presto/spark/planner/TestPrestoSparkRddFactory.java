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
package com.facebook.presto.spark.planner;

import com.facebook.presto.Session;
import com.facebook.presto.execution.scheduler.TableWriteInfo;
import com.facebook.presto.spark.PrestoSparkQueryRunner;
import com.facebook.presto.spark.classloader_interface.MutablePartitionId;
import com.facebook.presto.spark.classloader_interface.PrestoSparkMutableRow;
import com.facebook.presto.spark.classloader_interface.PrestoSparkNativeTaskRdd;
import com.facebook.presto.spark.classloader_interface.PrestoSparkPartitioner;
import com.facebook.presto.spark.classloader_interface.PrestoSparkSerializedPage;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskRdd;
import com.facebook.presto.spark.execution.nativeprocess.NativeExecutionModule;
import com.facebook.presto.spark.execution.property.NativeExecutionConfigModule;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.plan.Assignments;
import com.facebook.presto.spi.plan.Partitioning;
import com.facebook.presto.spi.plan.PartitioningHandle;
import com.facebook.presto.spi.plan.PartitioningScheme;
import com.facebook.presto.spi.plan.PlanFragmentId;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.plan.PlanNodeId;
import com.facebook.presto.spi.plan.ProjectNode;
import com.facebook.presto.spi.plan.StageExecutionDescriptor;
import com.facebook.presto.spi.plan.ValuesNode;
import com.facebook.presto.spi.relation.VariableReferenceExpression;
import com.facebook.presto.spiller.LocalTempStorage;
import com.facebook.presto.sql.planner.PlanFragment;
import com.facebook.presto.sql.planner.plan.ExchangeNode;
import com.facebook.presto.sql.planner.plan.RPCNode;
import com.facebook.presto.sql.planner.plan.RemoteSourceNode;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.rdd.RDD;
import org.apache.spark.rdd.ShuffledRDD;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import scala.Tuple2;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.SystemPartitionFunction.HASH;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.SystemPartitioning.FIXED;
import static com.facebook.presto.sql.planner.SystemPartitioningHandle.createSystemPartitioning;
import static com.facebook.presto.sql.planner.plan.RPCNode.ExecutionPhase.COLLECT;
import static com.facebook.presto.sql.planner.plan.RPCNode.ExecutionPhase.INLINE;
import static com.facebook.presto.sql.planner.plan.RPCNode.ExecutionPhase.POLL;
import static com.facebook.presto.sql.planner.plan.RPCNode.ExecutionPhase.SUBMIT;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static java.nio.file.Files.createTempDirectory;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(singleThreaded = true)
public class TestPrestoSparkRddFactory
{
    private PrestoSparkQueryRunner queryRunner;
    private JavaSparkContext sparkContext;
    private LocalTempStorage storage;
    private Path temporaryDirectory;

    @BeforeClass
    public void setUp()
            throws IOException
    {
        temporaryDirectory = createTempDirectory("test-spark-rdd-factory");
        queryRunner = new PrestoSparkQueryRunner(
                "tpch",
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of("spark.ui.enabled", "false"),
                Optional.of(temporaryDirectory),
                ImmutableList.of(
                        new NativeExecutionModule(),
                        new NativeExecutionConfigModule(ImmutableMap.of(), ImmutableMap.of())),
                4);
        sparkContext = JavaSparkContext.fromSparkContext(queryRunner.getSparkContext());
        storage = new LocalTempStorage(ImmutableList.of(temporaryDirectory.resolve("storage")), 1.0);
    }

    @AfterClass(alwaysRun = true)
    public void tearDown()
            throws IOException
    {
        try {
            if (queryRunner != null) {
                queryRunner.close();
            }
        }
        finally {
            sparkContext = null;
            queryRunner = null;
            if (temporaryDirectory != null) {
                deleteRecursively(temporaryDirectory, ALLOW_INSECURE);
            }
        }
    }

    @DataProvider
    public Object[][] countedHashPartitions()
    {
        return new Object[][] {{1}, {2}, {8}, {64}};
    }

    @Test(dataProvider = "countedHashPartitions")
    public void testConstructsRddForCountedHashFragment(int partitionCount)
    {
        PartitioningHandle partitioning = createSystemPartitioning(FIXED, HASH, partitionCount);
        PlanFragmentId inputFragmentId = new PlanFragmentId(0);
        VariableReferenceExpression input = new VariableReferenceExpression(Optional.empty(), "input", BIGINT);
        RemoteSourceNode remoteSource = new RemoteSourceNode(Optional.empty(), new PlanNodeId("source"), inputFragmentId,
                ImmutableList.of(input), false, Optional.empty(), ExchangeNode.Type.REPARTITION);
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId(1),
                remoteSource,
                ImmutableSet.of(input),
                partitioning,
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(input)),
                Optional.empty(),
                StageExecutionDescriptor.ungroupedExecution(),
                false,
                Optional.empty(),
                Optional.empty());
        Session session = Session.builder(queryRunner.getDefaultSession())
                .setSystemProperty("native_execution_enabled", "true")
                .build();
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> inputRdd = sparkContext.parallelizePairs(
                ImmutableList.<Tuple2<MutablePartitionId, PrestoSparkMutableRow>>of(), partitionCount);
        JavaPairRDD<MutablePartitionId, PrestoSparkSerializedPage> outputRdd = queryRunner.getRddFactory().createSparkRdd(
                sparkContext,
                session,
                fragment,
                ImmutableMap.of(inputFragmentId, inputRdd),
                ImmutableMap.of(),
                queryRunner.getTaskExecutorFactoryProvider(),
                sparkContext.sc().collectionAccumulator("task-info"),
                sparkContext.sc().collectionAccumulator("shuffle-stats"),
                new TableWriteInfo(Optional.empty(), Optional.empty()),
                PrestoSparkSerializedPage.class,
                storage);
        assertEquals(outputRdd.getNumPartitions(), partitionCount);
    }

    @DataProvider
    public Object[][] executionVariants()
    {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "executionVariants")
    public void testSubmitBelowProjectionHasIndeterminateOutput(boolean nativeExecution)
    {
        RPCNode submit = rpcNode(values(), SUBMIT);
        PlanFragment fragment = fragment(1, project(submit), SINGLE_DISTRIBUTION);
        if (!PrestoSparkTaskRdd.supportsIndeterminateOutput()) {
            PrestoException failure = expectThrows(PrestoException.class,
                    () -> createTaskRdd(nativeExecution, fragment, ImmutableMap.of()));
            assertEquals(failure.getErrorCode(), NOT_SUPPORTED.toErrorCode());
            assertEquals(failure.getMessage(), "BATCH_DEFERRED requires Spark 3");
            return;
        }
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rdd = createTaskRdd(
                nativeExecution, fragment, ImmutableMap.of());

        assertTaskRdd(rdd, nativeExecution);
        assertEquals(outputLevel(rdd.rdd()), "INDETERMINATE");
        assertEquals(rdd.getNumPartitions(), 1);
    }

    @Test
    public void testNativeAdaptiveExecutionRejectsSubmitFragment()
    {
        requireIndeterminateOutputSupport();
        PlanFragment fragment = fragment(1, project(rpcNode(values(), SUBMIT)), SINGLE_DISTRIBUTION);
        PrestoException failure = expectThrows(PrestoException.class,
                () -> createTaskRdd(session(true, true), fragment, ImmutableMap.of()));
        assertEquals(failure.getErrorCode(), NOT_SUPPORTED.toErrorCode());
        assertEquals(failure.getMessage(), "BATCH_DEFERRED does not support native adaptive query execution");
    }

    @Test
    public void testNativeAdaptiveExecutionPreservesInlineFragment()
    {
        requireIndeterminateOutputSupport();
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rdd = createTaskRdd(
                session(true, true), fragment(1, project(rpcNode(values(), INLINE)), SINGLE_DISTRIBUTION), ImmutableMap.of());
        assertTaskRdd(rdd, true);
        assertEquals(outputLevel(rdd.rdd()), "DETERMINATE");
    }

    @Test
    public void testJavaAdaptiveExecutionPreservesSubmitIndeterminacy()
    {
        requireIndeterminateOutputSupport();
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rdd = createTaskRdd(
                session(false, true), fragment(1, project(rpcNode(values(), SUBMIT)), SINGLE_DISTRIBUTION), ImmutableMap.of());
        assertTaskRdd(rdd, false);
        assertEquals(outputLevel(rdd.rdd()), "INDETERMINATE");
    }

    @Test(dataProvider = "executionVariants")
    public void testOtherPhasesPreserveInheritedOutput(boolean nativeExecution)
    {
        requireIndeterminateOutputSupport();
        ValuesNode source = values();
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> ordinary = createTaskRdd(
                nativeExecution, fragment(1, source, SINGLE_DISTRIBUTION), ImmutableMap.of());
        assertTaskRdd(ordinary, nativeExecution);
        assertEquals(outputLevel(ordinary.rdd()), "DETERMINATE");
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> shuffled = ordinary.partitionBy(new PrestoSparkPartitioner(2));
        assertEquals(outputLevel(shuffled.rdd()), "UNORDERED");

        for (RPCNode.ExecutionPhase phase : ImmutableList.of(INLINE, POLL, COLLECT)) {
            JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rdd = createTaskRdd(
                    nativeExecution, fragment(2, rpcNode(values(), phase), SINGLE_DISTRIBUTION), ImmutableMap.of());
            assertTaskRdd(rdd, nativeExecution);
            assertEquals(outputLevel(rdd.rdd()), outputLevel(ordinary.rdd()));

            JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> withShuffle = createTaskRdd(
                    nativeExecution,
                    fragment(2, rpcNode(remoteSource(1, source), phase), createSystemPartitioning(FIXED, HASH, 2)),
                    ImmutableMap.of(new PlanFragmentId(1), shuffled));
            assertTaskRdd(withShuffle, nativeExecution);
            assertEquals(outputLevel(withShuffle.rdd()), outputLevel(shuffled.rdd()));
        }
    }

    @DataProvider
    public Object[][] deferredPartitionCounts()
    {
        return new Object[][] {
                {false, 1, 1},
                {false, 1, 3},
                {false, 2, 1},
                {false, 2, 3},
                {true, 1, 1},
                {true, 1, 3},
                {true, 2, 1},
                {true, 2, 3}};
    }

    @Test(dataProvider = "deferredPartitionCounts")
    public void testIndeterminateOutputPropagatesThroughDeferredShuffles(boolean nativeExecution, int pollCount, int collectCount)
    {
        requireIndeterminateOutputSupport();
        RPCNode submit = rpcNode(values(), SUBMIT);
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> submitted = createTaskRdd(
                nativeExecution, fragment(1, submit, SINGLE_DISTRIBUTION), ImmutableMap.of());
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> pollInput = submitted.partitionBy(new PrestoSparkPartitioner(pollCount));
        RPCNode poll = rpcNode(remoteSource(1, submit), POLL);
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> polled = createTaskRdd(
                nativeExecution,
                fragment(2, poll, createSystemPartitioning(FIXED, HASH, pollCount)),
                ImmutableMap.of(new PlanFragmentId(1), pollInput));
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> collectInput = polled.partitionBy(new PrestoSparkPartitioner(collectCount));
        JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> collected = createTaskRdd(
                nativeExecution,
                fragment(3, rpcNode(remoteSource(2, poll), COLLECT), createSystemPartitioning(FIXED, HASH, collectCount)),
                ImmutableMap.of(new PlanFragmentId(2), collectInput));

        assertTaskRdd(submitted, nativeExecution);
        assertTaskRdd(polled, nativeExecution);
        assertTaskRdd(collected, nativeExecution);
        assertTrue(pollInput.rdd() instanceof ShuffledRDD);
        assertTrue(collectInput.rdd() instanceof ShuffledRDD);
        for (JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rdd : ImmutableList.of(submitted, pollInput, polled, collectInput, collected)) {
            assertEquals(outputLevel(rdd.rdd()), "INDETERMINATE");
        }
        assertEquals(pollInput.getNumPartitions(), pollCount);
        assertEquals(polled.getNumPartitions(), pollCount);
        assertEquals(collectInput.getNumPartitions(), collectCount);
        assertEquals(collected.getNumPartitions(), collectCount);
    }

    static String outputLevel(RDD<?> rdd)
    {
        try {
            return rdd.getClass().getMethod("outputDeterministicLevel").invoke(rdd).toString();
        }
        catch (ReflectiveOperationException e) {
            throw new AssertionError("Cannot inspect Spark RDD output determinism", e);
        }
    }

    private static void requireIndeterminateOutputSupport()
    {
        if (!PrestoSparkTaskRdd.supportsIndeterminateOutput()) {
            throw new SkipException("Output determinism is available only with Spark 3");
        }
    }

    private JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> createTaskRdd(
            boolean nativeExecution,
            PlanFragment fragment,
            Map<PlanFragmentId, JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow>> inputs)
    {
        return createTaskRdd(session(nativeExecution, false), fragment, inputs);
    }

    private JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> createTaskRdd(
            Session session,
            PlanFragment fragment,
            Map<PlanFragmentId, JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow>> inputs)
    {
        return queryRunner.getRddFactory().createSparkRdd(
                sparkContext,
                session,
                fragment,
                inputs,
                ImmutableMap.of(),
                queryRunner.getTaskExecutorFactoryProvider(),
                sparkContext.sc().collectionAccumulator("task-info"),
                sparkContext.sc().collectionAccumulator("shuffle-stats"),
                new TableWriteInfo(Optional.empty(), Optional.empty()),
                PrestoSparkMutableRow.class,
                storage);
    }

    private Session session(boolean nativeExecution, boolean adaptiveExecution)
    {
        return Session.builder(queryRunner.getDefaultSession())
                .setSystemProperty("native_execution_enabled", Boolean.toString(nativeExecution))
                .setSystemProperty("spark_adaptive_query_execution_enabled", Boolean.toString(adaptiveExecution))
                .build();
    }

    private static void assertTaskRdd(JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rdd, boolean nativeExecution)
    {
        assertTrue(rdd.rdd() instanceof PrestoSparkTaskRdd);
        assertEquals(rdd.rdd() instanceof PrestoSparkNativeTaskRdd, nativeExecution);
    }

    private static PlanFragment fragment(int id, PlanNode root, PartitioningHandle partitioning)
    {
        return new PlanFragment(
                new PlanFragmentId(id),
                root,
                ImmutableSet.copyOf(root.getOutputVariables()),
                partitioning,
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), root.getOutputVariables()),
                Optional.empty(),
                StageExecutionDescriptor.ungroupedExecution(),
                false,
                Optional.empty(),
                Optional.empty());
    }

    private static ValuesNode values()
    {
        VariableReferenceExpression input = new VariableReferenceExpression(Optional.empty(), "input", BIGINT);
        return new ValuesNode(Optional.empty(), new PlanNodeId("values"), ImmutableList.of(input), ImmutableList.of(), Optional.empty());
    }

    private static ProjectNode project(PlanNode source)
    {
        Assignments.Builder assignments = Assignments.builder();
        for (VariableReferenceExpression output : source.getOutputVariables()) {
            assignments.put(output, output);
        }
        return new ProjectNode(new PlanNodeId("project"), source, assignments.build());
    }

    private static RPCNode rpcNode(PlanNode source, RPCNode.ExecutionPhase phase)
    {
        VariableReferenceExpression input = source.getOutputVariables().get(0);
        VariableReferenceExpression output = new VariableReferenceExpression(Optional.empty(), "result_" + phase.name(), BIGINT);
        return new RPCNode(Optional.empty(), new PlanNodeId("rpc_" + phase.name()), Optional.empty(), source,
                "rpc_function", ImmutableList.of(input), ImmutableList.of(input.getName()), output, RPCNode.StreamingMode.BATCH, 128, 0, phase);
    }

    private static RemoteSourceNode remoteSource(int fragmentId, PlanNode source)
    {
        return new RemoteSourceNode(Optional.empty(), new PlanNodeId("source_" + fragmentId), new PlanFragmentId(fragmentId),
                source.getOutputVariables(), false, Optional.empty(), ExchangeNode.Type.REPARTITION);
    }
}
