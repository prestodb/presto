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
package com.facebook.presto.hive.metastore;

import com.facebook.presto.hive.PartitionNameWithVersion;

import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Partition names holding the minimum and/or maximum non-null values for a Hive
 * partition column, returned directly by an {@link ExtendedHiveMetastore} without
 * enumerating every partition name.
 *
 * <p>{@code minKnown} / {@code maxKnown} distinguish between an unknown bound (not
 * supported by the metastore — caller should fall back) and a known empty/all-null
 * bound ({@code minKnown == true} with {@code minPartition == Optional.empty()}).
 */
public final class PartitionColumnExtrema
{
    private final boolean minKnown;
    private final Optional<PartitionNameWithVersion> minPartition;
    private final boolean maxKnown;
    private final Optional<PartitionNameWithVersion> maxPartition;

    private PartitionColumnExtrema(
            boolean minKnown,
            Optional<PartitionNameWithVersion> minPartition,
            boolean maxKnown,
            Optional<PartitionNameWithVersion> maxPartition)
    {
        this.minKnown = minKnown;
        this.minPartition = requireNonNull(minPartition, "minPartition is null");
        this.maxKnown = maxKnown;
        this.maxPartition = requireNonNull(maxPartition, "maxPartition is null");
        checkArgument(minKnown || !minPartition.isPresent(), "minPartition present when minKnown is false");
        checkArgument(maxKnown || !maxPartition.isPresent(), "maxPartition present when maxKnown is false");
    }

    public static PartitionColumnExtrema of(
            Optional<PartitionNameWithVersion> minPartition,
            Optional<PartitionNameWithVersion> maxPartition)
    {
        return new PartitionColumnExtrema(true, minPartition, true, maxPartition);
    }

    public static PartitionColumnExtrema of(
            PartitionNameWithVersion minPartition,
            PartitionNameWithVersion maxPartition)
    {
        return new PartitionColumnExtrema(
                true,
                Optional.of(requireNonNull(minPartition, "minPartition is null")),
                true,
                Optional.of(requireNonNull(maxPartition, "maxPartition is null")));
    }

    public static PartitionColumnExtrema ofMinOnly(Optional<PartitionNameWithVersion> minPartition)
    {
        return new PartitionColumnExtrema(true, minPartition, false, Optional.empty());
    }

    public static PartitionColumnExtrema ofMaxOnly(Optional<PartitionNameWithVersion> maxPartition)
    {
        return new PartitionColumnExtrema(false, Optional.empty(), true, maxPartition);
    }

    public static PartitionColumnExtrema empty()
    {
        return new PartitionColumnExtrema(true, Optional.empty(), true, Optional.empty());
    }

    public boolean isMinKnown()
    {
        return minKnown;
    }

    public Optional<PartitionNameWithVersion> getMinPartition()
    {
        return minPartition;
    }

    public boolean isMaxKnown()
    {
        return maxKnown;
    }

    public Optional<PartitionNameWithVersion> getMaxPartition()
    {
        return maxPartition;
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
        PartitionColumnExtrema that = (PartitionColumnExtrema) o;
        return minKnown == that.minKnown
                && maxKnown == that.maxKnown
                && Objects.equals(minPartition, that.minPartition)
                && Objects.equals(maxPartition, that.maxPartition);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(minKnown, minPartition, maxKnown, maxPartition);
    }

    @Override
    public String toString()
    {
        return "PartitionColumnExtrema{" +
                "minKnown=" + minKnown +
                ", minPartition=" + minPartition +
                ", maxKnown=" + maxKnown +
                ", maxPartition=" + maxPartition +
                '}';
    }
}
