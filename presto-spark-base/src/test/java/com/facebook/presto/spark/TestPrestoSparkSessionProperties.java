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

import com.facebook.airlift.units.Duration;
import com.facebook.presto.execution.TaskManagerConfig;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.session.PropertyMetadata;
import org.testng.annotations.Test;

import static com.facebook.presto.spark.PrestoSparkSessionProperties.NATIVE_EXECUTION_TASK_INFO_UPDATE_INTERVAL;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

public class TestPrestoSparkSessionProperties
{
    private final PropertyMetadata<?> taskInfoUpdateInterval = new PrestoSparkSessionProperties().getSessionProperties().stream()
            .filter(property -> property.getName().equals(NATIVE_EXECUTION_TASK_INFO_UPDATE_INTERVAL))
            .collect(onlyElement());

    @Test
    public void testNativeExecutionTaskInfoUpdateIntervalDefaultsToTaskInfoUpdateInterval()
    {
        PrestoSparkSessionProperties properties = new PrestoSparkSessionProperties(
                new PrestoSparkConfig(),
                new TaskManagerConfig().setInfoUpdateInterval(new Duration(500, MILLISECONDS)));
        PropertyMetadata<?> property = properties.getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_EXECUTION_TASK_INFO_UPDATE_INTERVAL))
                .collect(onlyElement());
        assertEquals(property.getDefaultValue(), new Duration(500, MILLISECONDS));
    }

    @Test
    public void testNativeExecutionTaskInfoUpdateIntervalAcceptsConfigBounds()
    {
        assertEquals(taskInfoUpdateInterval.decode("50ms"), new Duration(50, MILLISECONDS));
        assertEquals(taskInfoUpdateInterval.decode("250ms"), new Duration(250, MILLISECONDS));
        assertEquals(taskInfoUpdateInterval.decode("10s"), new Duration(10, SECONDS));
    }

    @Test
    public void testNativeExecutionTaskInfoUpdateIntervalRejectsOutOfRange()
    {
        assertInvalid("0ms");
        assertInvalid("49ms");
        assertInvalid("11s");
        assertInvalid("1h");
    }

    private void assertInvalid(String value)
    {
        PrestoException exception = expectThrows(PrestoException.class, () -> taskInfoUpdateInterval.decode(value));
        assertEquals(exception.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }
}
