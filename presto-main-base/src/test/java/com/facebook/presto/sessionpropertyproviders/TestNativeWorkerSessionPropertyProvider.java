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
package com.facebook.presto.sessionpropertyproviders;

import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.session.PropertyMetadata;
import com.facebook.presto.sql.analyzer.FeaturesConfig;
import org.testng.annotations.Test;

import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_HASH_PROBE_BLOOM_FILTER_PUSHDOWN_MAX_SIZE;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_PREFIXSORT_MAX_STRING_PREFIX_LENGTH;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_PREFIXSORT_PACKED_PREFIX_ENABLED;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_RPC_CONGESTION_ASYNC_GROWTH_MAX_WINDOW;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_RPC_CONGESTION_BATCH_START_WINDOW;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_SPILL_PARALLEL_MERGE_ENABLED;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_SPILL_PREFIXSORT_MAX_BYTES;
import static com.facebook.presto.sessionpropertyproviders.NativeWorkerSessionPropertyProvider.NATIVE_TASK_NO_PROGRESS_TIMEOUT_MS;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

public class TestNativeWorkerSessionPropertyProvider
{
    @Test
    public void testTaskNoProgressTimeoutValidation()
    {
        PropertyMetadata<?> property = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true))
                .getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_TASK_NO_PROGRESS_TIMEOUT_MS))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));

        assertEquals(property.decode(0L), 0L);
        assertEquals(property.decode(3600000L), 3600000L);

        PrestoException exception = expectThrows(PrestoException.class, () -> property.decode(-1L));
        assertEquals(exception.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }

    @Test
    public void testRpcCongestionBatchStartWindowValidation()
    {
        PropertyMetadata<?> property = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true))
                .getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_RPC_CONGESTION_BATCH_START_WINDOW))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));

        assertEquals(property.decode(0L), 0L);
        assertEquals(property.decode(16L), 16L);

        PrestoException exception = expectThrows(PrestoException.class, () -> property.decode(-1L));
        assertEquals(exception.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }

    @Test
    public void testRpcCongestionAsyncGrowthMaxWindowValidation()
    {
        PropertyMetadata<?> property = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true))
                .getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_RPC_CONGESTION_ASYNC_GROWTH_MAX_WINDOW))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));

        assertEquals(property.decode(0L), 0L);
        assertEquals(property.decode(16L), 16L);

        PrestoException exception = expectThrows(PrestoException.class, () -> property.decode(-1L));
        assertEquals(exception.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }

    @Test
    public void testHashProbeBloomFilterPushdownMaxSizeValidation()
    {
        PropertyMetadata<?> property = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true))
                .getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_HASH_PROBE_BLOOM_FILTER_PUSHDOWN_MAX_SIZE))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));

        assertEquals(property.getDefaultValue(), 0L);
        assertEquals(property.decode(0L), 0L);
        assertEquals(property.decode(16777216L), 16777216L);

        PrestoException exception = expectThrows(PrestoException.class, () -> property.decode(-1L));
        assertEquals(exception.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }

    @Test
    public void testPrefixSortMaxStringPrefixLengthRegistered()
    {
        NativeWorkerSessionPropertyProvider provider = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true));

        PropertyMetadata<?> maxStringPrefix = provider.getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_PREFIXSORT_MAX_STRING_PREFIX_LENGTH))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));
        assertEquals(maxStringPrefix.getDefaultValue(), 16);
        assertEquals(maxStringPrefix.decode(24), 24);

        PrestoException negative = expectThrows(PrestoException.class, () -> maxStringPrefix.decode(-1));
        assertEquals(negative.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());

        PrestoException tooLarge = expectThrows(PrestoException.class, () -> maxStringPrefix.decode(2048));
        assertEquals(tooLarge.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }

    @Test
    public void testSpillPrefixSortMaxBytesRegistered()
    {
        PropertyMetadata<?> spillMaxBytes = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true))
                .getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_SPILL_PREFIXSORT_MAX_BYTES))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));
        assertEquals(spillMaxBytes.getDefaultValue(), 256L << 20);
        assertEquals(spillMaxBytes.decode(0L), 0L);

        PrestoException exception = expectThrows(PrestoException.class, () -> spillMaxBytes.decode(-1L));
        assertEquals(exception.getErrorCode(), INVALID_SESSION_PROPERTY.toErrorCode());
    }

    @Test
    public void testPrefixSortPackedPrefixEnabledRegistered()
    {
        NativeWorkerSessionPropertyProvider provider = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true));

        PropertyMetadata<?> packedPrefix = provider.getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_PREFIXSORT_PACKED_PREFIX_ENABLED))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));
        assertEquals(packedPrefix.getDefaultValue(), true);
        assertEquals(packedPrefix.decode(false), false);
    }

    @Test
    public void testSpillParallelMergeEnabledRegistered()
    {
        NativeWorkerSessionPropertyProvider provider = new NativeWorkerSessionPropertyProvider(
                new FeaturesConfig().setNativeExecutionEnabled(true));

        PropertyMetadata<?> parallelMerge = provider.getSessionProperties().stream()
                .filter(metadata -> metadata.getName().equals(NATIVE_SPILL_PARALLEL_MERGE_ENABLED))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Property is not registered"));
        assertEquals(parallelMerge.getDefaultValue(), true);
        assertEquals(parallelMerge.decode(false), false);
    }
}
