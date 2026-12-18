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
package com.facebook.presto.iceberg.optimizer;

import com.facebook.presto.common.predicate.Marker;
import com.facebook.presto.common.type.TimeZoneKey;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.TimestampWithTimeZoneType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.iceberg.IcebergColumnHandle;
import com.facebook.presto.iceberg.IcebergTableHandle;
import com.facebook.presto.iceberg.IcebergTableType;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFile.PartitionFieldSummary;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type.TypeID;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.facebook.presto.common.type.DateTimeEncoding.packDateTimeWithZone;
import static com.facebook.presto.common.type.TimestampType.TIMESTAMP_MICROSECONDS;
import static com.facebook.presto.iceberg.IcebergUtil.getNativeValue;
import static com.facebook.presto.iceberg.IcebergUtil.resolveSnapshotIdByName;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.util.Objects.requireNonNull;

/**
 * Resolves unfiltered MIN/MAX aggregations over Iceberg identity partition columns
 * from manifest-list {@link PartitionFieldSummary} entries without invoking
 * {@code TableScan.planFiles()} across every manifest and data file.
 *
 * <p>For manifests with no deleted entries ({@code !manifest.hasDeletedFiles()}),
 * {@link PartitionFieldSummary} bounds are exact over live data files. For manifests
 * containing deleted entries, {@link PartitionFieldSummary} includes deleted entries
 * and is used strictly as a pruning bound: the manifest is opened only when its
 * summary bound can improve the running extremum.
 */
final class IcebergManifestExtremaResolver
{
    private IcebergManifestExtremaResolver() {}

    enum ExtremaKind
    {
        MIN,
        MAX,
        BOTH;

        boolean needsMin()
        {
            return this == MIN || this == BOTH;
        }

        boolean needsMax()
        {
            return this == MAX || this == BOTH;
        }

        ExtremaKind merge(ExtremaKind other)
        {
            return this == other ? this : BOTH;
        }

        Object extractFrom(ColumnExtrema extrema)
        {
            if (this == MIN) {
                return extrema.getMinValue();
            }
            if (this == MAX) {
                return extrema.getMaxValue();
            }
            throw new IllegalStateException("Cannot extract single bound from " + this);
        }
    }

    static final class ColumnExtrema
    {
        private final Object minValue;
        private final Object maxValue;

        ColumnExtrema(Object minValue, Object maxValue)
        {
            this.minValue = minValue;
            this.maxValue = maxValue;
        }

        Object getMinValue()
        {
            return minValue;
        }

        Object getMaxValue()
        {
            return maxValue;
        }
    }

    private static final class ColumnState
    {
        private final IcebergColumnHandle column;
        private final ExtremaKind kind;
        private final Type prestoType;
        private Object bestMin;
        private Object bestMax;

        private ColumnState(IcebergColumnHandle column, ExtremaKind kind)
        {
            this.column = column;
            this.kind = kind;
            this.prestoType = column.getType();
        }

        private void applyBounds(ColumnExtrema bounds)
        {
            updateMin(bounds.getMinValue());
            updateMax(bounds.getMaxValue());
        }

        private boolean canImprove(ColumnExtrema bounds)
        {
            return canImproveMin(bounds.getMinValue()) || canImproveMax(bounds.getMaxValue());
        }

        private void updateMin(Object candidate)
        {
            if (candidate != null && kind.needsMin() && (bestMin == null || compareNativeValues(prestoType, candidate, bestMin) < 0)) {
                bestMin = candidate;
            }
        }

        private void updateMax(Object candidate)
        {
            if (candidate != null && kind.needsMax() && (bestMax == null || compareNativeValues(prestoType, candidate, bestMax) > 0)) {
                bestMax = candidate;
            }
        }

        private boolean canImproveMin(Object lowerBound)
        {
            return kind.needsMin()
                    && lowerBound != null
                    && (bestMin == null || compareNativeValues(prestoType, lowerBound, bestMin) < 0);
        }

        private boolean canImproveMax(Object upperBound)
        {
            return kind.needsMax()
                    && upperBound != null
                    && (bestMax == null || compareNativeValues(prestoType, upperBound, bestMax) > 0);
        }

        private ColumnExtrema toExtrema()
        {
            return new ColumnExtrema(bestMin, bestMax);
        }
    }

    static Optional<Map<IcebergColumnHandle, ColumnExtrema>> tryResolve(
            Table icebergTable,
            IcebergTableHandle tableHandle,
            Map<IcebergColumnHandle, ExtremaKind> requestedColumns)
    {
        requireNonNull(icebergTable, "icebergTable is null");
        requireNonNull(tableHandle, "tableHandle is null");
        requireNonNull(requestedColumns, "requestedColumns is null");

        if (requestedColumns.isEmpty()
                || tableHandle.getIcebergTableName().getTableType() != IcebergTableType.DATA
                || !requestedColumns.keySet().stream().allMatch(column -> column.getType().isOrderable())) {
            return Optional.empty();
        }

        Optional<Long> snapshotId = resolveSnapshotIdByName(icebergTable, tableHandle.getIcebergTableName());
        if (!snapshotId.isPresent()) {
            return Optional.of(nullExtremaMap(requestedColumns.keySet()));
        }

        Snapshot snapshot = icebergTable.snapshot(snapshotId.get());
        if (snapshot == null) {
            return Optional.empty();
        }

        FileIO io = icebergTable.io();
        if (!snapshot.deleteManifests(io).isEmpty()) {
            return Optional.empty();
        }

        List<ManifestFile> liveManifests = snapshot.dataManifests(io).stream()
                .filter(IcebergManifestExtremaResolver::hasLiveNonEmptyFiles)
                .collect(toImmutableList());
        if (liveManifests.isEmpty()) {
            return Optional.of(nullExtremaMap(requestedColumns.keySet()));
        }

        Map<Integer, PartitionSpec> specsById = icebergTable.specs();
        return resolveSpecFieldIndices(liveManifests, specsById, requestedColumns.keySet())
                .flatMap(specFieldIndices -> resolveFromManifests(liveManifests, io, specsById, specFieldIndices, requestedColumns));
    }

    private static Optional<Map<IcebergColumnHandle, ColumnExtrema>> resolveFromManifests(
            List<ManifestFile> liveManifests,
            FileIO io,
            Map<Integer, PartitionSpec> specsById,
            Map<Integer, Map<IcebergColumnHandle, Integer>> specFieldIndices,
            Map<IcebergColumnHandle, ExtremaKind> requestedColumns)
    {
        Map<IcebergColumnHandle, ColumnState> states = requestedColumns.entrySet().stream()
                .collect(toImmutableMap(Map.Entry::getKey, entry -> new ColumnState(entry.getKey(), entry.getValue())));

        Map<Boolean, List<ManifestFile>> manifestsByExactness = liveManifests.stream()
                .collect(Collectors.partitioningBy(manifest -> !manifest.hasDeletedFiles() && hasUsableSummaries(manifest, specsById)));

        // Pass 1: aggregate exact bounds from manifests with no deleted entries.
        boolean exactOk = manifestsByExactness.get(true).stream()
                .allMatch(manifest -> applyExactManifest(manifest, specsById, specFieldIndices, states));
        if (!exactOk) {
            return Optional.empty();
        }

        // Pass 2: selectively open manifests that contain deleted entries (or lack summaries)
        // only when their summary bounds can improve a running extremum.
        boolean deferredOk = manifestsByExactness.get(false).stream()
                .allMatch(manifest -> applyDeferredManifest(manifest, io, specsById, specFieldIndices, states));
        if (!deferredOk) {
            return Optional.empty();
        }

        return Optional.of(states.values().stream()
                .collect(toImmutableMap(state -> state.column, ColumnState::toExtrema)));
    }

    private static boolean applyExactManifest(
            ManifestFile manifest,
            Map<Integer, PartitionSpec> specsById,
            Map<Integer, Map<IcebergColumnHandle, Integer>> specFieldIndices,
            Map<IcebergColumnHandle, ColumnState> states)
    {
        PartitionSpec spec = specsById.get(manifest.partitionSpecId());
        Map<IcebergColumnHandle, Integer> fieldIndices = specFieldIndices.get(manifest.partitionSpecId());
        return decodeManifestBounds(manifest, spec, fieldIndices, states.values())
                .map(bounds -> {
                    bounds.forEach((column, extrema) -> states.get(column).applyBounds(extrema));
                    return true;
                })
                .orElse(false);
    }

    private static boolean applyDeferredManifest(
            ManifestFile manifest,
            FileIO io,
            Map<Integer, PartitionSpec> specsById,
            Map<Integer, Map<IcebergColumnHandle, Integer>> specFieldIndices,
            Map<IcebergColumnHandle, ColumnState> states)
    {
        PartitionSpec spec = specsById.get(manifest.partitionSpecId());
        Map<IcebergColumnHandle, Integer> fieldIndices = specFieldIndices.get(manifest.partitionSpecId());

        if (hasUsableSummaries(manifest, specsById)) {
            Optional<Map<IcebergColumnHandle, ColumnExtrema>> summaryBounds =
                    decodeManifestBounds(manifest, spec, fieldIndices, states.values());
            if (!summaryBounds.isPresent()) {
                return false;
            }
            boolean canImproveAny = summaryBounds.get().entrySet().stream()
                    .anyMatch(entry -> states.get(entry.getKey()).canImprove(entry.getValue()));
            if (!canImproveAny) {
                return true;
            }
        }

        return scanLiveManifestEntries(manifest, spec, io, specsById, fieldIndices, states);
    }

    private static boolean hasLiveNonEmptyFiles(ManifestFile manifest)
    {
        if (!manifest.hasAddedFiles() && !manifest.hasExistingFiles()) {
            return false;
        }
        Long addedRows = manifest.addedRowsCount();
        Long existingRows = manifest.existingRowsCount();
        return addedRows == null || existingRows == null || (addedRows + existingRows) > 0;
    }

    private static boolean hasUsableSummaries(ManifestFile manifest, Map<Integer, PartitionSpec> specsById)
    {
        PartitionSpec spec = specsById.get(manifest.partitionSpecId());
        List<PartitionFieldSummary> summaries = manifest.partitions();
        return summaries != null && summaries.size() == spec.fields().size();
    }

    private static Optional<Map<IcebergColumnHandle, ColumnExtrema>> decodeManifestBounds(
            ManifestFile manifest,
            PartitionSpec spec,
            Map<IcebergColumnHandle, Integer> fieldIndices,
            Collection<ColumnState> states)
    {
        List<PartitionFieldSummary> summaries = manifest.partitions();
        Map<IcebergColumnHandle, ColumnExtrema> decoded = new HashMap<>(states.size());
        for (ColumnState state : states) {
            int fieldIndex = fieldIndices.get(state.column);
            PartitionFieldSummary summary = summaries.get(fieldIndex);
            org.apache.iceberg.types.Type icebergType = spec.partitionType().fields().get(fieldIndex).type();
            if (mayContainNaN(icebergType, summary)) {
                return Optional.empty();
            }

            // A summary with both bounds null and containsNull == true represents an all-null partition manifest.
            // Otherwise, an omitted required bound means the writer did not populate bounds and cannot be trusted.
            boolean allNullSummary = summary.containsNull() && summary.lowerBound() == null && summary.upperBound() == null;
            if (!allNullSummary
                    && ((state.kind.needsMin() && summary.lowerBound() == null)
                            || (state.kind.needsMax() && summary.upperBound() == null))) {
                return Optional.empty();
            }

            Object lower = state.kind.needsMin() && summary.lowerBound() != null
                    ? decodeBound(icebergType, state.prestoType, summary.lowerBound())
                    : null;
            Object upper = state.kind.needsMax() && summary.upperBound() != null
                    ? decodeBound(icebergType, state.prestoType, summary.upperBound())
                    : null;
            if (isNaNValue(lower) || isNaNValue(upper)) {
                return Optional.empty();
            }
            decoded.put(state.column, new ColumnExtrema(lower, upper));
        }
        return Optional.of(decoded);
    }

    private static boolean mayContainNaN(org.apache.iceberg.types.Type icebergType, PartitionFieldSummary summary)
    {
        if (icebergType.typeId() == TypeID.FLOAT || icebergType.typeId() == TypeID.DOUBLE) {
            return !Boolean.FALSE.equals(summary.containsNaN());
        }
        return Boolean.TRUE.equals(summary.containsNaN());
    }

    private static boolean scanLiveManifestEntries(
            ManifestFile manifest,
            PartitionSpec spec,
            FileIO io,
            Map<Integer, PartitionSpec> specsById,
            Map<IcebergColumnHandle, Integer> fieldIndices,
            Map<IcebergColumnHandle, ColumnState> states)
    {
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, io, specsById)) {
            for (DataFile dataFile : reader) {
                if (dataFile.recordCount() == 0) {
                    continue;
                }
                if (!applyDataFilePartition(dataFile.partition(), spec, fieldIndices, states.values())) {
                    return false;
                }
            }
            return true;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static boolean applyDataFilePartition(
            StructLike partition,
            PartitionSpec spec,
            Map<IcebergColumnHandle, Integer> fieldIndices,
            Collection<ColumnState> states)
    {
        for (ColumnState state : states) {
            int fieldIndex = fieldIndices.get(state.column);
            org.apache.iceberg.types.Type icebergType = spec.partitionType().fields().get(fieldIndex).type();
            Object rawValue = partition.get(fieldIndex, icebergType.typeId().javaClass());
            if (rawValue == null) {
                continue;
            }
            if (isNaNValue(rawValue)) {
                return false;
            }
            Object nativeValue = toPrestoNativeValue(state.prestoType, rawValue);
            state.updateMin(nativeValue);
            state.updateMax(nativeValue);
        }
        return true;
    }

    private static Optional<Map<Integer, Map<IcebergColumnHandle, Integer>>> resolveSpecFieldIndices(
            List<ManifestFile> liveManifests,
            Map<Integer, PartitionSpec> specsById,
            Set<IcebergColumnHandle> requestedColumns)
    {
        List<Integer> distinctSpecIds = liveManifests.stream()
                .map(ManifestFile::partitionSpecId)
                .distinct()
                .collect(toImmutableList());

        Map<Integer, Map<IcebergColumnHandle, Integer>> specFieldIndices = new HashMap<>(distinctSpecIds.size());
        for (int specId : distinctSpecIds) {
            Optional<Map<IcebergColumnHandle, Integer>> indices = Optional.ofNullable(specsById.get(specId))
                    .flatMap(spec -> resolveIdentityFieldIndices(spec, requestedColumns));
            if (!indices.isPresent()) {
                return Optional.empty();
            }
            specFieldIndices.put(specId, indices.get());
        }
        return Optional.of(specFieldIndices);
    }

    private static Optional<Map<IcebergColumnHandle, Integer>> resolveIdentityFieldIndices(
            PartitionSpec spec,
            Set<IcebergColumnHandle> requestedColumns)
    {
        Map<IcebergColumnHandle, Integer> indices = new HashMap<>(requestedColumns.size());
        for (IcebergColumnHandle column : requestedColumns) {
            Optional<Integer> fieldIndex = findSupportedIdentityFieldIndex(spec, column);
            if (!fieldIndex.isPresent()) {
                return Optional.empty();
            }
            indices.put(column, fieldIndex.get());
        }
        return Optional.of(indices);
    }

    private static Optional<Integer> findSupportedIdentityFieldIndex(PartitionSpec spec, IcebergColumnHandle column)
    {
        List<PartitionField> fields = spec.fields();
        return IntStream.range(0, fields.size())
                .filter(i -> fields.get(i).sourceId() == column.getId() && fields.get(i).transform().isIdentity())
                .boxed()
                .findFirst()
                .filter(i -> isSupportedIcebergType(spec.partitionType().fields().get(i).type()));
    }

    private static boolean isSupportedIcebergType(org.apache.iceberg.types.Type icebergType)
    {
        // Presto encodes UUID values using a different byte order than Iceberg's UUID comparator.
        return icebergType.isPrimitiveType() && icebergType.typeId() != TypeID.UUID;
    }

    private static Object decodeBound(org.apache.iceberg.types.Type icebergType, Type prestoType, ByteBuffer bound)
    {
        Object icebergValue = Conversions.fromByteBuffer(icebergType, bound.duplicate());
        if (icebergValue == null || isNaNValue(icebergValue)) {
            return icebergValue;
        }
        return toPrestoNativeValue(prestoType, icebergValue);
    }

    private static Object toPrestoNativeValue(Type prestoType, Object icebergValue)
    {
        if (prestoType.equals(TIMESTAMP_MICROSECONDS)) {
            return ((Number) icebergValue).longValue();
        }
        if (prestoType instanceof TimestampType) {
            // Iceberg stores partition timestamps in epoch-microseconds; floor-divide so pre-1970 values do not truncate toward zero.
            return TIMESTAMP_MICROSECONDS.toEpochMillis(((Number) icebergValue).longValue());
        }
        if (prestoType instanceof TimestampWithTimeZoneType) {
            return packDateTimeWithZone(TIMESTAMP_MICROSECONDS.toEpochMillis(((Number) icebergValue).longValue()), TimeZoneKey.UTC_KEY);
        }
        if (icebergValue instanceof ByteBuffer) {
            ByteBuffer duplicate = ((ByteBuffer) icebergValue).duplicate();
            byte[] bytes = new byte[duplicate.remaining()];
            duplicate.get(bytes);
            return Slices.wrappedBuffer(bytes);
        }
        if (icebergValue instanceof CharSequence && prestoType.getJavaType() == Slice.class) {
            return Slices.utf8Slice(icebergValue.toString());
        }
        return getNativeValue(prestoType, icebergValue);
    }

    private static boolean isNaNValue(Object value)
    {
        if (value instanceof Float) {
            return Float.isNaN((Float) value);
        }
        if (value instanceof Double) {
            return Double.isNaN((Double) value);
        }
        return false;
    }

    private static int compareNativeValues(Type type, Object left, Object right)
    {
        return Marker.exactly(type, left).compareTo(Marker.exactly(type, right));
    }

    private static Map<IcebergColumnHandle, ColumnExtrema> nullExtremaMap(Set<IcebergColumnHandle> requestedColumns)
    {
        return requestedColumns.stream()
                .collect(toImmutableMap(column -> column, column -> new ColumnExtrema(null, null)));
    }
}
