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

import com.facebook.presto.Session;
import com.facebook.presto.spi.PrestoException;
import org.apache.spark.SparkConf;
import org.testng.annotations.Test;

import static com.facebook.presto.SystemSessionProperties.NATIVE_EXECUTION_ENABLED;
import static com.facebook.presto.SystemSessionProperties.NATIVE_EXECUTION_PROCESS_REUSE_ENABLED;
import static com.facebook.presto.spark.PrestoSparkSettingsRequirements.SPARK_NATIVE_CONCURRENT_TASKS_ENABLED_PROPERTY;
import static com.facebook.presto.spark.PrestoSparkSettingsRequirements.verifyExecutorConfiguration;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;

public class TestPrestoSparkSettingsRequirements
{
    private static final Session JAVA_SESSION = testSessionBuilder().build();
    private static final Session NATIVE_SESSION = testSessionBuilder()
            .setSystemProperty(NATIVE_EXECUTION_ENABLED, "true")
            .build();

    @Test
    public void testOneTaskPerExecutor()
    {
        verifyExecutorConfiguration(sparkConf(5, 5, false), JAVA_SESSION);
        verifyExecutorConfiguration(sparkConf(5, 5, true), NATIVE_SESSION);
    }

    @Test
    public void testConcurrentTasksRequireOptIn()
    {
        assertNotSupported(sparkConf(1, 4, false), NATIVE_SESSION, "spark.task.cpus (1) must be equal to spark.executor.cores (4)");
    }

    @Test
    public void testConcurrentNativeTasks()
    {
        verifyExecutorConfiguration(sparkConf(1, 4, true), NATIVE_SESSION);
        verifyExecutorConfiguration(sparkConf(2, 4, true), NATIVE_SESSION);
        verifyExecutorConfiguration(sparkConf(3, 6, true), NATIVE_SESSION);
    }

    @Test
    public void testConcurrentTasksRejectedForJavaExecution()
    {
        assertNotSupported(sparkConf(1, 4, true), JAVA_SESSION, SPARK_NATIVE_CONCURRENT_TASKS_ENABLED_PROPERTY + " requires native execution");
    }

    @Test
    public void testConcurrentTasksRequireProcessReuse()
    {
        Session session = testSessionBuilder()
                .setSystemProperty(NATIVE_EXECUTION_ENABLED, "true")
                .setSystemProperty(NATIVE_EXECUTION_PROCESS_REUSE_ENABLED, "false")
                .build();
        assertNotSupported(sparkConf(1, 4, true), session, SPARK_NATIVE_CONCURRENT_TASKS_ENABLED_PROPERTY + " requires " + NATIVE_EXECUTION_PROCESS_REUSE_ENABLED);
    }

    @Test
    public void testTaskCpusMustDivideExecutorCores()
    {
        assertNotSupported(sparkConf(3, 4, true), NATIVE_SESSION, "spark.task.cpus (3) must divide spark.executor.cores (4)");
        assertThrows(PrestoException.class, () -> verifyExecutorConfiguration(sparkConf(0, 4, true), NATIVE_SESSION));
    }

    @Test
    public void testTasksPerExecutorAreBounded()
    {
        verifyExecutorConfiguration(sparkConf(1, 8, true), NATIVE_SESSION);
        verifyExecutorConfiguration(sparkConf(4, 32, true), NATIVE_SESSION);
        assertNotSupported(sparkConf(1, 9, true), NATIVE_SESSION, "spark.executor.cores (9) / spark.task.cpus (1) must be at most 8");
        assertNotSupported(sparkConf(1, 32, true), NATIVE_SESSION, "spark.executor.cores (32) / spark.task.cpus (1) must be at most 8");
    }

    private static SparkConf sparkConf(int taskCpus, int executorCores, boolean concurrentTasksEnabled)
    {
        return new SparkConf(false)
                .set("spark.task.cpus", String.valueOf(taskCpus))
                .set("spark.executor.cores", String.valueOf(executorCores))
                .set(SPARK_NATIVE_CONCURRENT_TASKS_ENABLED_PROPERTY, String.valueOf(concurrentTasksEnabled));
    }

    private static void assertNotSupported(SparkConf sparkConf, Session session, String message)
    {
        PrestoException exception = expectThrows(PrestoException.class, () -> verifyExecutorConfiguration(sparkConf, session));
        assertEquals(exception.getErrorCode(), NOT_SUPPORTED.toErrorCode());
        assertEquals(exception.getMessage(), message);
    }
}
