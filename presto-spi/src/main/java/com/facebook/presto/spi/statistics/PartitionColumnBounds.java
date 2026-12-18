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
package com.facebook.presto.spi.statistics;

import com.facebook.presto.common.predicate.NullableValue;

import java.util.Objects;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Exact {@code MIN} and/or {@code MAX} values for a partition column returned directly
 * by a connector without enumerating discrete partitions.
 *
 * <p>{@link Optional#empty()} indicates that the corresponding bound is unknown or
 * unsupported by the connector (the engine should fall back to scanning or enumerating
 * partitions). A present {@link NullableValue} with {@link NullableValue#isNull()} set
 * to {@code true} represents a known empty or all-null result ({@code SQL NULL}).
 */
public final class PartitionColumnBounds
{
    private final Optional<NullableValue> minValue;
    private final Optional<NullableValue> maxValue;

    public PartitionColumnBounds(Optional<NullableValue> minValue, Optional<NullableValue> maxValue)
    {
        this.minValue = requireNonNull(minValue, "minValue is null");
        this.maxValue = requireNonNull(maxValue, "maxValue is null");
    }

    public static PartitionColumnBounds of(Optional<NullableValue> minValue, Optional<NullableValue> maxValue)
    {
        return new PartitionColumnBounds(minValue, maxValue);
    }

    public Optional<NullableValue> getMinValue()
    {
        return minValue;
    }

    public Optional<NullableValue> getMaxValue()
    {
        return maxValue;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PartitionColumnBounds that = (PartitionColumnBounds) o;
        return Objects.equals(minValue, that.minValue)
                && Objects.equals(maxValue, that.maxValue);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(minValue, maxValue);
    }

    @Override
    public String toString()
    {
        return "PartitionColumnBounds{" +
                "minValue=" + minValue +
                ", maxValue=" + maxValue +
                '}';
    }
}
