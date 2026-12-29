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
package com.facebook.presto.spark;

import com.facebook.airlift.log.Logger;
import com.facebook.airlift.units.DataSize;
import com.facebook.presto.Session;
import com.facebook.presto.SystemSessionProperties;
import com.facebook.presto.spark.PrestoSparkSourceStatsCollector.SourceDataSize;
import com.facebook.presto.spi.plan.PlanNode;
import com.facebook.presto.spi.prestospark.PhysicalResourceSettings;

import static com.facebook.airlift.units.DataSize.Unit.BYTE;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.getAverageInputDataSizePerExecutor;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.getAverageInputDataSizePerPartition;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.getMaxExecutorCount;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.getMaxHashPartitionCount;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.getMinExecutorCount;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.getMinHashPartitionCount;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.isSparkExecutorAllocationStrategyEnabled;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.isSparkHashPartitionCountAllocationStrategyEnabled;
import static com.facebook.presto.spark.PrestoSparkSessionProperties.isSparkResourceAllocationStrategyEnabled;
import static com.google.common.base.Preconditions.checkState;

public class PrestoSparkPhysicalResourceCalculator
{
    private static final Logger log = Logger.get(PrestoSparkPhysicalResourceCalculator.class);

    private final int defaultHashPartitionCount;
    private final int defaultMaxExecutorCount;

    public PrestoSparkPhysicalResourceCalculator(int defaultHashPartitionCount, int defaultMaxExecutorCount)
    {
        this.defaultHashPartitionCount = defaultHashPartitionCount;
        this.defaultMaxExecutorCount = defaultMaxExecutorCount;
    }

    /**
     * Calculates the final resource settings for the query. This takes into account all override values
     * with the following precedence:
     * <ul>
     *     <li>
     *         Session property enabling allocation strategy {@link PrestoSparkSessionProperties#SPARK_HASH_PARTITION_COUNT_ALLOCATION_STRATEGY_ENABLED}
     *         or {@link PrestoSparkSessionProperties#SPARK_EXECUTOR_ALLOCATION_STRATEGY_ENABLED}.
     *         If {@link PrestoSparkSessionProperties#SPARK_RESOURCE_ALLOCATION_STRATEGY_ENABLED} is enabled,
     *         both the properties will implicitly be enabled.
     *     </li>
     *     <li>
     *         Session property with explicit value for {@link SystemSessionProperties#HASH_PARTITION_COUNT}
     *         or {@link PrestoSparkSettingsRequirements#SPARK_DYNAMIC_ALLOCATION_MAX_EXECUTORS_CONFIG}
     *     </li>
     *     <li>
     *         System property as provided by {@link SystemSessionProperties#HASH_PARTITION_COUNT}
     *         or {@link PrestoSparkSettingsRequirements#SPARK_DYNAMIC_ALLOCATION_MAX_EXECUTORS_CONFIG}
     *     </li>
     * </ul>
     */
    public PhysicalResourceSettings calculate(PlanNode plan, PrestoSparkSourceStatsCollector prestoSparkSourceStatsCollector, Session session)
    {
        PhysicalResourceSettings defaultResourceSettings = new PhysicalResourceSettings(defaultHashPartitionCount, defaultMaxExecutorCount, false, false);

        if (!anyAllocationStrategyEnabled(session)) {
            log.info(String.format("ResourceAllocationStrategy disabled. Executing query %s with %s", session.getQueryId(), defaultResourceSettings));
            return defaultResourceSettings;
        }

        SourceDataSize sourceDataSize = prestoSparkSourceStatsCollector.collectSourceStats(plan);
        boolean allSourceSizesKnown = sourceDataSize.getUnknownSourceCount() == 0;
        if (!allSourceSizesKnown) {
            log.warn(String.format("Input data size unknown for %s source tables of query %s, known inputDataInBytes=%.2f",
                    sourceDataSize.getUnknownSourceCount(), session.getQueryId(), sourceDataSize.getKnownSizeInBytes()));
            if (sourceDataSize.getKnownSizeInBytes() == 0) {
                log.warn(String.format("Skipping automatic resource tuning. Executing query %s with %s", session.getQueryId(), defaultResourceSettings));
                return defaultResourceSettings;
            }
        }
        DataSize inputSize = new DataSize(sourceDataSize.getKnownSizeInBytes(), BYTE);

        int hashPartitionCount = defaultHashPartitionCount;
        int maxExecutorCount = defaultMaxExecutorCount;
        boolean isHashPartitionCountAutoTuned = false;
        boolean isMaxExecutorCountAutoTuned = false;
        // update hashPartitionCount only if resource allocation or hash partition allocation is enabled
        if (isSparkResourceAllocationStrategyEnabled(session) || isSparkHashPartitionCountAllocationStrategyEnabled(session)) {
            int calculatedHashPartitionCount = calculateHashPartitionCount(session, inputSize);
            // The known size is a lower bound when some sizes are unknown, so it can justify a higher value but not a lower one
            if (allSourceSizesKnown || calculatedHashPartitionCount >= defaultHashPartitionCount) {
                hashPartitionCount = calculatedHashPartitionCount;
                isHashPartitionCountAutoTuned = true;
            }
        }

        // update maxExecutorCount only if resource allocation or executor allocation is enabled
        if (isSparkResourceAllocationStrategyEnabled(session) || isSparkExecutorAllocationStrategyEnabled(session)) {
            int calculatedMaxExecutorCount = calculateExecutorCount(session, inputSize);
            // A default of 0 means that no executor limit is set, so a partial size must not add one
            if (allSourceSizesKnown || (defaultMaxExecutorCount > 0 && calculatedMaxExecutorCount >= defaultMaxExecutorCount)) {
                maxExecutorCount = calculatedMaxExecutorCount;
                isMaxExecutorCountAutoTuned = true;
            }
        }

        PhysicalResourceSettings finalResourceSettings = new PhysicalResourceSettings(hashPartitionCount, maxExecutorCount, isHashPartitionCountAutoTuned, isMaxExecutorCountAutoTuned);

        log.info(String.format("Executing query %s with %s based on resource allocation strategy", session.getQueryId(), finalResourceSettings));
        return finalResourceSettings;
    }

    private static boolean anyAllocationStrategyEnabled(Session session)
    {
        return isSparkResourceAllocationStrategyEnabled(session)
                || isSparkExecutorAllocationStrategyEnabled(session)
                || isSparkHashPartitionCountAllocationStrategyEnabled(session);
    }

    private static int calculateExecutorCount(Session session, DataSize inputData)
    {
        int minExecutorCount = getMinExecutorCount(session);
        int maxExecutorCount = getMaxExecutorCount(session);
        checkState(((maxExecutorCount >= minExecutorCount) && (minExecutorCount > 0)), String.format(
                "maxExecutorCount: %d needs to greater than or equal to maxExecutorCount : %d", maxExecutorCount, maxExecutorCount));

        long averageInputDataSizePerExecutorInBytes = getAverageInputDataSizePerExecutor(session).toBytes();
        int calculatedNumberOfExecutors = (int) (inputData.toBytes() / averageInputDataSizePerExecutorInBytes);

        return (Math.max(minExecutorCount, Math.min(maxExecutorCount, calculatedNumberOfExecutors)));
    }

    private static int calculateHashPartitionCount(Session session, DataSize inputDataInGB)
    {
        int maxHashPartitionCount = getMaxHashPartitionCount(session);
        int minHashPartitionCount = getMinHashPartitionCount(session);
        checkState(((maxHashPartitionCount >= minHashPartitionCount) && (minHashPartitionCount > 0)), String.format(
                "maxHashPartitionCount : %d needs to greater than  or equal to minHashPartitionCount : %d", maxHashPartitionCount, minHashPartitionCount));

        long averageInputDataSizePerPartitionInBytes = getAverageInputDataSizePerPartition(session).toBytes();
        int calculatedNumberOfPartitions = (int) (inputDataInGB.toBytes() / averageInputDataSizePerPartitionInBytes);

        return (Math.max(minHashPartitionCount, Math.min(maxHashPartitionCount, calculatedNumberOfPartitions)));
    }
}
