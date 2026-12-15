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
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskExecutorFactoryProvider;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskOutput;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskProcessor;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskRdd;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskRddBase;
import com.facebook.presto.spark.classloader_interface.PrestoSparkTaskSourceRdd;
import com.facebook.presto.spark.classloader_interface.SerializedPrestoSparkTaskDescriptor;
import com.facebook.presto.spark.classloader_interface.SerializedPrestoSparkTaskSource;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.spark.HashPartitioner;
import org.apache.spark.MapOutputTrackerMaster;
import org.apache.spark.ShuffleDependency;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkException;
import org.apache.spark.Success$;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.shuffle.MetadataFetchFailedException;
import org.apache.spark.storage.BlockManagerId;
import org.testng.SkipException;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import scala.Tuple2;

import java.io.Serializable;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static com.facebook.presto.spark.classloader_interface.PrestoSparkUtils.asScalaBuffer;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toList;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(singleThreaded = true)
public class TestPrestoSparkTaskRddRecovery
{
    private static final Map<String, RecoveryState> STATES = new ConcurrentHashMap<>();

    @BeforeClass
    public void requireIndeterminateOutputSupport()
    {
        if (!PrestoSparkTaskRddBase.supportsIndeterminateOutput()) {
            throw new SkipException("Indeterminate shuffle recovery requires Spark 3");
        }
    }

    @DataProvider
    public Object[][] pollingPartitions()
    {
        return new Object[][] {{1}, {2}};
    }

    @DataProvider
    public Object[][] recoveryScenarios()
    {
        return new Object[][] {{1, 0}, {1, 1}, {2, 0}, {2, 1}};
    }

    @Test(dataProvider = "recoveryScenarios", timeOut = 120_000)
    public void testRecoveryReplaysSubmitAndCompletedCollectorOutputs(int pollingPartitions, int batchKeyOffset)
            throws Exception
    {
        runRecovery(pollingPartitions, false, batchKeyOffset);
    }

    @Test(dataProvider = "pollingPartitions", timeOut = 120_000)
    public void testRecoveryAbortsAfterResultPartitionCompletes(int pollingPartitions)
            throws Exception
    {
        runRecovery(pollingPartitions, true, 0);
    }

    private static void runRecovery(int pollingPartitions, boolean lateResultFailure, int batchKeyOffset)
            throws Exception
    {
        SparkConf conf = new SparkConf()
                .setMaster("local[4]")
                .setAppName("presto-task-rdd-recovery")
                .set("spark.ui.enabled", "false")
                .set("spark.driver.host", "127.0.0.1")
                .set("spark.driver.bindAddress", "127.0.0.1")
                .set("spark.serializer", "org.apache.spark.serializer.JavaSerializer")
                .set("spark.shuffle.useOldFetchProtocol", "false");
        String stateId = UUID.randomUUID().toString();
        try (JavaSparkContext context = new JavaSparkContext(conf)) {
            RecoveryState state = new RecoveryState(
                    (MapOutputTrackerMaster) context.sc().env().mapOutputTracker(),
                    context.sc().env().blockManager().blockManagerId(),
                    pollingPartitions,
                    batchKeyOffset);
            STATES.put(stateId, state);
            context.sc().addSparkListener(new CollectorCompletionListener(stateId));
            try {
                PrestoSparkTaskSourceRdd source = new PrestoSparkTaskSourceRdd(context.sc(), ImmutableList.of(ImmutableList.of(), ImmutableList.of()));
                PrestoSparkTaskRdd<Receipt> submit = PrestoSparkTaskRdd.create(
                        context.sc(), Optional.of(source), ImmutableMap.of(), new SubmitProcessor(context, stateId), true);
                JavaPairRDD<MutablePartitionId, Receipt> submitRows = JavaPairRDD.fromRDD(
                        submit, scala.reflect.ClassTag$.MODULE$.apply(MutablePartitionId.class), scala.reflect.ClassTag$.MODULE$.apply(Receipt.class));
                JavaPairRDD<Long, Receipt> pollInput = submitRows
                        .mapToPair(row -> new Tuple2<>(row._2().batchId, row._2()))
                        .partitionBy(new HashPartitioner(pollingPartitions));
                state.submitShuffleId = shuffleId(pollInput);
                JavaPairRDD<Long, Receipt> poll = pollInput.mapPartitionsToPair(rows -> rows);
                JavaPairRDD<Long, Receipt> collectInput = poll.partitionBy(new HashPartitioner(2));
                state.pollShuffleId = shuffleId(collectInput);
                JavaPairRDD<Long, Receipt> collect = collectInput.mapPartitionsToPair(rows -> collect(stateId, rows));

                if (lateResultFailure) {
                    SparkException failure = expectThrows(SparkException.class, collect::collect);
                    assertTrue(failure.getMessage().contains("indeterminate"), failure.getMessage());
                    assertTrue(failure.getMessage().contains("cannot rollback"), failure.getMessage());
                }
                else {
                    List<Receipt> rows = collect.partitionBy(new HashPartitioner(1)).values().collect();
                    assertEquals(rows.size(), 4);
                    assertEquals(rows.stream().map(row -> row.rowId).sorted().collect(toList()), ImmutableList.of(0, 1, 2, 3));
                    for (Receipt row : rows) {
                        assertEquals(row.generation, 2, "Retained a receipt from the previous SUBMIT attempt");
                    }
                    assertEquals(state.submitAttempts.get(0), 2);
                    assertEquals(state.submitAttempts.get(1), 2);
                }
                assertTrue(state.failureInjected.get());
                assertEquals(state.collectorCompleted.getCount(), 0L);
            }
            finally {
                state.collectorCompleted.countDown();
                context.cancelAllJobs();
            }
        }
        finally {
            STATES.remove(stateId);
        }
    }

    private static int shuffleId(JavaPairRDD<?, ?> rdd)
    {
        return ((ShuffleDependency<?, ?, ?>) rdd.rdd().dependencies().head()).shuffleId();
    }

    private static Iterator<Tuple2<Long, Receipt>> collect(String stateId, Iterator<Tuple2<Long, Receipt>> rows)
            throws InterruptedException, MetadataFetchFailedException
    {
        RecoveryState state = state(stateId);
        TaskContext task = TaskContext.get();
        state.collectStageId.set(task.stageId());
        if (task.partitionId() == 1 && state.failureInjected.compareAndSet(false, true)) {
            assertTrue(state.collectorCompleted.await(30, SECONDS), "Collector partition 0 did not complete before the injected failure");
            state.tracker.unregisterMapOutput(state.submitShuffleId, 0, state.location);
            state.tracker.unregisterMapOutput(state.pollShuffleId, state.pollingPartitions - 1, state.location);
            state.tracker.incrementEpoch();
            throw new MetadataFetchFailedException(state.pollShuffleId, task.partitionId(), "Injected lost shuffle output");
        }
        return rows;
    }

    private static RecoveryState state(String id)
    {
        return requireNonNull(STATES.get(id), "Recovery state is missing");
    }

    private static class RecoveryState
    {
        private final MapOutputTrackerMaster tracker;
        private final BlockManagerId location;
        private final AtomicIntegerArray submitAttempts = new AtomicIntegerArray(2);
        private final int pollingPartitions;
        private final int batchKeyOffset;
        private final AtomicInteger collectStageId = new AtomicInteger(-1);
        private final CountDownLatch collectorCompleted = new CountDownLatch(1);
        private final AtomicBoolean failureInjected = new AtomicBoolean();
        private int submitShuffleId;
        private int pollShuffleId;

        private RecoveryState(MapOutputTrackerMaster tracker, BlockManagerId location, int pollingPartitions, int batchKeyOffset)
        {
            this.tracker = tracker;
            this.location = location;
            this.pollingPartitions = pollingPartitions;
            this.batchKeyOffset = batchKeyOffset;
        }
    }

    private static class CollectorCompletionListener
            extends SparkListener
    {
        private final String stateId;

        private CollectorCompletionListener(String stateId)
        {
            this.stateId = stateId;
        }

        @Override
        public void onTaskEnd(SparkListenerTaskEnd event)
        {
            RecoveryState state = state(stateId);
            if (event.stageId() == state.collectStageId.get() && event.taskInfo().index() == 0 && event.reason() == Success$.MODULE$) {
                state.collectorCompleted.countDown();
            }
        }
    }

    private static class SubmitProcessor
            extends PrestoSparkTaskProcessor<Receipt>
    {
        private final String stateId;

        private SubmitProcessor(JavaSparkContext context, String stateId)
        {
            super(UnusedFactoryProvider.INSTANCE, new SerializedPrestoSparkTaskDescriptor(new byte[0]),
                    context.sc().collectionAccumulator("task-info"), context.sc().collectionAccumulator("shuffle-stats"), ImmutableMap.of(), Receipt.class);
            this.stateId = stateId;
        }

        @Override
        public scala.collection.Iterator<Tuple2<MutablePartitionId, Receipt>> process(
                scala.collection.Iterator<SerializedPrestoSparkTaskSource> serializedTaskSources,
                Map<String, scala.collection.Iterator<Tuple2<MutablePartitionId, PrestoSparkMutableRow>>> shuffleInputs)
        {
            TaskContext task = TaskContext.get();
            RecoveryState state = state(stateId);
            int partition = task.partitionId();
            int generation = state.submitAttempts.incrementAndGet(partition);
            // Changes both polling and collection hash destinations on replay.
            long batchId = 6L + state.batchKeyOffset + partition + 5L * (generation - 1);
            MutablePartitionId key = new MutablePartitionId();
            key.setPartition(partition);
            return asScalaBuffer(ImmutableList.of(
                    new Tuple2<>(key, new Receipt(partition * 2, batchId, generation)),
                    new Tuple2<>(key, new Receipt(partition * 2 + 1, batchId, generation)))).iterator();
        }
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

    private static class Receipt
            implements PrestoSparkTaskOutput, Serializable
    {
        private final int rowId;
        private final long batchId;
        private final int generation;

        private Receipt(int rowId, long batchId, int generation)
        {
            this.rowId = rowId;
            this.batchId = batchId;
            this.generation = generation;
        }

        @Override
        public long getPositionCount()
        {
            return 1;
        }

        @Override
        public long getSize()
        {
            return 3 * Long.BYTES;
        }
    }
}
