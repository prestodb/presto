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

import com.facebook.presto.spark.classloader_interface.IPrestoSparkTaskExecutorFactory;
import com.facebook.presto.spark.classloader_interface.MutablePartitionId;
import com.facebook.presto.spark.classloader_interface.PrestoSparkMutableRow;
import com.facebook.presto.spark.classloader_interface.PrestoSparkNativeTaskRdd;
import com.facebook.presto.spark.classloader_interface.PrestoSparkShuffleReadDescriptor;
import com.facebook.presto.spark.classloader_interface.PrestoSparkShuffleWriteDescriptor;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskExecutorFactoryProvider;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskProcessor;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskRdd;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskSourceRdd;
import com.facebook.presto.spark.classloader_interface.SerializedPrestoSparkTaskDescriptor;
import com.facebook.presto.spark.classloader_interface.SerializedPrestoSparkTaskSource;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.spark.HashPartitioner;
import org.apache.spark.Partition;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkException;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.shuffle.FetchFailedException;
import org.apache.spark.storage.BlockManagerId;
import org.testng.SkipException;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;
import scala.Tuple2;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static com.facebook.presto.spark.classloader_interface.ScalaUtils.emptyScalaIterator;
import static com.facebook.presto.spark.planner.TestPrestoSparkRddFactory.outputLevel;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(singleThreaded = true)
public class TestPrestoSparkNativeTaskRddRecovery
{
    private static final Map<String, RecoveryState> STATES = new ConcurrentHashMap<>();

    @BeforeClass
    public void requireIndeterminateOutputSupport()
    {
        if (!PrestoSparkTaskRdd.supportsIndeterminateOutput()) {
            throw new SkipException("The Spark runtime does not support indeterminate output recovery");
        }
    }

    @Test(timeOut = 120_000)
    public void testFirstNativeIndeterminateAttemptRuns()
            throws Exception
    {
        runTaskRetry(true, false);
    }

    @Test(timeOut = 120_000)
    public void testNativeIndeterminateTaskRetryStopsBeforeInputRead()
            throws Exception
    {
        runTaskRetry(true, true);
    }

    @Test(timeOut = 120_000)
    public void testOrdinaryNativeTaskRetryStillRuns()
            throws Exception
    {
        runTaskRetry(false, true);
    }

    private static void runTaskRetry(boolean indeterminate, boolean failFirst)
            throws Exception
    {
        String stateId = UUID.randomUUID().toString();
        RecoveryState state = new RecoveryState();
        STATES.put(stateId, state);
        try (JavaSparkContext context = context(stateId)) {
            CountingSource source = new CountingSource(context, stateId);
            NativeProcessor processor = new NativeProcessor(context, stateId, "native", failFirst ? Failure.TASK : Failure.NONE);
            PrestoSparkNativeTaskRdd<PrestoSparkMutableRow> rdd = indeterminate
                    ? PrestoSparkNativeTaskRdd.create(context.sc(), Optional.of(source), ImmutableMap.of(), processor, true)
                    : PrestoSparkNativeTaskRdd.create(context.sc(), Optional.of(source), ImmutableMap.of(), processor);

            if (indeterminate && failFirst) {
                assertGuardFailure(rows(rdd));
                assertTrue(state.retryEnded.await(30, SECONDS));
                assertEquals(state.nativeCalls.get("native").get(), 1);
                assertEquals(state.sourceReads.get(), 1);
                assertTrue(state.taskAttempt.get() > 0);
            }
            else {
                assertEquals(rows(rdd).collect().size(), 0);
                int attempts = failFirst ? 2 : 1;
                assertEquals(state.nativeCalls.get("native").get(), attempts);
                assertEquals(state.sourceReads.get(), attempts);
                if (failFirst) {
                    assertTrue(state.retryEnded.await(30, SECONDS));
                    assertTrue(state.taskAttempt.get() > 0);
                }
            }
        }
        finally {
            STATES.remove(stateId);
        }
    }

    @Test(timeOut = 120_000)
    public void testNativeIndeterminateStageRetryStopsBeforeDispatch()
            throws Exception
    {
        String stateId = UUID.randomUUID().toString();
        RecoveryState state = new RecoveryState();
        STATES.put(stateId, state);
        try (JavaSparkContext context = context(stateId)) {
            PrestoSparkTaskRdd<PrestoSparkMutableRow> input = PrestoSparkTaskRdd.create(
                    context.sc(), Optional.of(new CountingSource(context, stateId)), ImmutableMap.of(), new EmptyProcessor(context), false);
            JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> shuffled = rows(input).partitionBy(new HashPartitioner(1));
            PrestoSparkNativeTaskRdd<PrestoSparkMutableRow> nativeRdd = PrestoSparkNativeTaskRdd.create(
                    context.sc(), Optional.empty(), ImmutableMap.of("input", shuffled.rdd()),
                    new NativeProcessor(context, stateId, "native", Failure.FETCH), true);

            assertGuardFailure(rows(nativeRdd));
            assertTrue(state.retryEnded.await(30, SECONDS));
            assertEquals(state.nativeCalls.get("native").get(), 1);
            assertTrue(state.stageAttempt.get() > 0);
        }
        finally {
            STATES.remove(stateId);
        }
    }

    @Test(timeOut = 120_000)
    public void testPollingAndCollectionInheritIndeterminateSubmit()
            throws Exception
    {
        String stateId = UUID.randomUUID().toString();
        RecoveryState state = new RecoveryState();
        STATES.put(stateId, state);
        try (JavaSparkContext context = context(stateId)) {
            PrestoSparkTaskRdd<PrestoSparkMutableRow> submit = PrestoSparkTaskRdd.create(
                    context.sc(), Optional.of(new CountingSource(context, stateId)), ImmutableMap.of(), new EmptyProcessor(context), true);
            JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> pollInput = rows(submit).partitionBy(new HashPartitioner(1));
            PrestoSparkNativeTaskRdd<PrestoSparkMutableRow> poll = PrestoSparkNativeTaskRdd.create(
                    context.sc(), Optional.empty(), ImmutableMap.of("input", pollInput.rdd()),
                    new NativeProcessor(context, stateId, "poll", Failure.NONE));
            JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> collectInput = rows(poll).partitionBy(new HashPartitioner(1));
            PrestoSparkNativeTaskRdd<PrestoSparkMutableRow> collect = PrestoSparkNativeTaskRdd.create(
                    context.sc(), Optional.empty(), ImmutableMap.of("input", collectInput.rdd()),
                    new NativeProcessor(context, stateId, "collect", Failure.TASK));

            assertEquals(outputLevel(poll), "INDETERMINATE");
            assertEquals(outputLevel(collect), "INDETERMINATE");
            assertGuardFailure(rows(collect));
            assertTrue(state.retryEnded.await(30, SECONDS));
            assertEquals(state.nativeCalls.get("poll").get(), 1);
            assertEquals(state.nativeCalls.get("collect").get(), 1);
        }
        finally {
            STATES.remove(stateId);
        }
    }

    private static JavaSparkContext context(String stateId)
    {
        SparkConf conf = new SparkConf()
                .setMaster("local[2,2]")
                .setAppName("presto-native-task-rdd-recovery")
                .set("spark.ui.enabled", "false")
                .set("spark.driver.host", "127.0.0.1")
                .set("spark.driver.bindAddress", "127.0.0.1")
                .set("spark.serializer", "org.apache.spark.serializer.JavaSerializer")
                .set("spark.shuffle.useOldFetchProtocol", "false")
                .set("spark.shuffle.manager", "com.facebook.presto.spark.classloader_interface.PrestoSparkNativeExecutionShuffleManager")
                .set("spark.fallback.shuffle.manager", "org.apache.spark.shuffle.sort.SortShuffleManager");
        JavaSparkContext context = new JavaSparkContext(conf);
        context.sc().addSparkListener(new RetryListener(stateId));
        return context;
    }

    private static JavaPairRDD<MutablePartitionId, PrestoSparkMutableRow> rows(PrestoSparkTaskRdd<PrestoSparkMutableRow> rdd)
    {
        return JavaPairRDD.fromRDD(rdd, scala.reflect.ClassTag$.MODULE$.apply(MutablePartitionId.class), scala.reflect.ClassTag$.MODULE$.apply(PrestoSparkMutableRow.class));
    }

    private static void assertGuardFailure(JavaPairRDD<?, ?> rdd)
    {
        SparkException failure = expectThrows(SparkException.class, rdd::collect);
        assertTrue(failure.getMessage().contains("Cannot safely retry a native task with indeterminate output"), failure.getMessage());
    }

    private static RecoveryState state(String stateId)
    {
        return requireNonNull(STATES.get(stateId), "Recovery state is missing");
    }

    private enum Failure
    {
        NONE, TASK, FETCH
    }

    private static class RecoveryState
    {
        private final Map<String, AtomicInteger> nativeCalls = new ConcurrentHashMap<>();
        private final AtomicInteger sourceReads = new AtomicInteger();
        private final AtomicInteger targetStage = new AtomicInteger(-1);
        private final AtomicInteger taskAttempt = new AtomicInteger();
        private final AtomicInteger stageAttempt = new AtomicInteger();
        private final CountDownLatch retryEnded = new CountDownLatch(1);
    }

    private static class RetryListener
            extends SparkListener
    {
        private final String stateId;

        private RetryListener(String stateId)
        {
            this.stateId = stateId;
        }

        @Override
        public void onTaskEnd(SparkListenerTaskEnd event)
        {
            RecoveryState state = STATES.get(stateId);
            if (state != null && event.stageId() == state.targetStage.get() &&
                    (event.stageAttemptId() > 0 || event.taskInfo().attemptNumber() > 0)) {
                state.stageAttempt.set(event.stageAttemptId());
                state.taskAttempt.set(event.taskInfo().attemptNumber());
                state.retryEnded.countDown();
            }
        }
    }

    private static class CountingSource
            extends PrestoSparkTaskSourceRdd
    {
        private final String stateId;

        private CountingSource(JavaSparkContext context, String stateId)
        {
            super(context.sc(), ImmutableList.of(ImmutableList.of()));
            this.stateId = stateId;
        }

        @Override
        public scala.collection.Iterator<SerializedPrestoSparkTaskSource> compute(Partition partition, TaskContext context)
        {
            state(stateId).sourceReads.incrementAndGet();
            return super.compute(partition, context);
        }
    }

    private static class EmptyProcessor
            extends PrestoSparkTaskProcessor<PrestoSparkMutableRow>
    {
        private EmptyProcessor(JavaSparkContext context)
        {
            super(UnusedFactoryProvider.INSTANCE, new SerializedPrestoSparkTaskDescriptor(new byte[0]),
                    context.sc().collectionAccumulator("task-info"), context.sc().collectionAccumulator("shuffle-stats"), ImmutableMap.of(), PrestoSparkMutableRow.class);
        }

        @Override
        public scala.collection.Iterator<Tuple2<MutablePartitionId, PrestoSparkMutableRow>> process(
                scala.collection.Iterator<SerializedPrestoSparkTaskSource> serializedTaskSources,
                Map<String, scala.collection.Iterator<Tuple2<MutablePartitionId, PrestoSparkMutableRow>>> shuffleInputs)
        {
            return emptyScalaIterator();
        }
    }

    private static class NativeProcessor
            extends EmptyProcessor
    {
        private final String stateId;
        private final String phase;
        private final Failure failure;

        private NativeProcessor(JavaSparkContext context, String stateId, String phase, Failure failure)
        {
            super(context);
            this.stateId = stateId;
            this.phase = phase;
            this.failure = failure;
        }

        @Override
        public scala.collection.Iterator<Tuple2<MutablePartitionId, PrestoSparkMutableRow>> process(
                scala.collection.Iterator<SerializedPrestoSparkTaskSource> serializedTaskSources,
                Map<String, PrestoSparkShuffleReadDescriptor> shuffleInputs,
                Optional<PrestoSparkShuffleWriteDescriptor> shuffleOutput)
        {
            TaskContext task = TaskContext.get();
            RecoveryState state = state(stateId);
            state.targetStage.set(task.stageId());
            int calls = state.nativeCalls.computeIfAbsent(phase, ignored -> new AtomicInteger()).incrementAndGet();
            if (calls == 1 && failure == Failure.TASK) {
                throw new IllegalStateException("Injected native task failure");
            }
            if (calls == 1 && failure == Failure.FETCH) {
                PrestoSparkShuffleReadDescriptor input = shuffleInputs.get("input");
                return throwUnchecked(fetchFailure(task, input.getShuffleHandle().shuffleId()));
            }
            return emptyScalaIterator();
        }
    }

    private static FetchFailedException fetchFailure(TaskContext task, int shuffleId)
    {
        BlockManagerId location = org.apache.spark.SparkEnv.get().blockManager().blockManagerId();
        try {
            try {
                return FetchFailedException.class
                        .getConstructor(BlockManagerId.class, int.class, long.class, int.class, int.class, String.class, Throwable.class)
                        .newInstance(location, shuffleId, 0L, 0, task.partitionId(), "Injected native shuffle fetch failure", null);
            }
            catch (NoSuchMethodException ignored) {
                return FetchFailedException.class
                        .getConstructor(BlockManagerId.class, int.class, int.class, int.class, String.class, Throwable.class)
                        .newInstance(location, shuffleId, 0, task.partitionId(), "Injected native shuffle fetch failure", null);
            }
        }
        catch (ReflectiveOperationException failure) {
            throw new AssertionError("Cannot inject a Spark shuffle fetch failure", failure);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T, E extends Throwable> T throwUnchecked(Throwable failure)
            throws E
    {
        throw (E) failure;
    }

    private enum UnusedFactoryProvider
            implements PrestoSparkTaskExecutorFactoryProvider
    {
        INSTANCE;

        @Override
        public IPrestoSparkTaskExecutorFactory get()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public IPrestoSparkTaskExecutorFactory getNative()
        {
            throw new UnsupportedOperationException();
        }
    }
}
