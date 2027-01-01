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

import com.facebook.presto.common.type.TimeZoneKey;
import com.facebook.presto.iceberg.IcebergColumnHandle;
import com.facebook.presto.iceberg.IcebergTableHandle;
import com.facebook.presto.iceberg.IcebergTableName;
import com.facebook.presto.iceberg.IcebergTableType;
import com.facebook.presto.iceberg.optimizer.IcebergManifestExtremaResolver.ColumnExtrema;
import com.facebook.presto.iceberg.optimizer.IcebergManifestExtremaResolver.ExtremaKind;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slices;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFile.PartitionFieldSummary;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.testng.annotations.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.facebook.presto.common.type.DateTimeEncoding.packDateTimeWithZone;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.TimestampType.TIMESTAMP;
import static com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static com.facebook.presto.iceberg.IcebergColumnHandle.primitiveIcebergColumnHandle;
import static java.util.Objects.requireNonNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class TestIcebergManifestExtremaResolver
{
    private static final Schema BASE_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ds", Types.StringType.get()));

    private static final IcebergColumnHandle DS_COLUMN =
            primitiveIcebergColumnHandle(2, "ds", VARCHAR, Optional.empty());

    private static final IcebergColumnHandle ID_COLUMN =
            primitiveIcebergColumnHandle(1, "id", INTEGER, Optional.empty());

    @Test
    public void testAppendOnlyMultipleManifestsOpensZeroDataManifests()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-append-");
        HadoopTables tables = new HadoopTables(new Configuration());
        PartitionSpec spec = PartitionSpec.builderFor(BASE_SCHEMA).identity("ds").build();
        Table table = tables.create(BASE_SCHEMA, spec, ImmutableMap.of("format-version", "2"), tableDir.toString());

        table.newAppend().appendFile(dataFile(spec, "ds=2026-12-01", "f1.parquet")).commit();
        table.newAppend().appendFile(dataFile(spec, "ds=2026-12-03", "f2.parquet")).commit();
        table.newAppend().appendFile(dataFile(spec, "ds=2026-12-05", "f3.parquet")).commit();

        assertEquals(table.currentSnapshot().dataManifests(table.io()).size(), 3);

        CountingTableWrapper countingTable = new CountingTableWrapper(table);
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                countingTable.proxy(),
                tableHandle("events"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.BOTH));

        assertTrue(result.isPresent());
        assertEquals(result.get().get(DS_COLUMN).getMinValue(), Slices.utf8Slice("2026-12-01"));
        assertEquals(result.get().get(DS_COLUMN).getMaxValue(), Slices.utf8Slice("2026-12-05"));
        assertEquals(countingTable.getDataManifestOpenCount(), 0);
    }

    @Test
    public void testMixedManifestPrunedWhenSummaryCannotBeatExactBound()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-prune-mixed-");
        HadoopTables tables = new HadoopTables(new Configuration());
        PartitionSpec spec = PartitionSpec.builderFor(BASE_SCHEMA).identity("ds").build();
        Table table = tables.create(BASE_SCHEMA, spec, ImmutableMap.of("format-version", "2"), tableDir.toString());

        DataFile file1 = dataFile(spec, "ds=2026-12-01", "f1.parquet");
        DataFile file2 = dataFile(spec, "ds=2026-12-02", "f2.parquet");
        table.newAppend().appendFile(file1).appendFile(file2).commit();
        // Delete file2 so manifest 1 is rewritten with both EXISTING (2026-12-01) and DELETED (2026-12-02) entries.
        table.newDelete().deleteFile(file2).commit();
        // Append a higher exact partition in a separate clean manifest.
        table.newAppend().appendFile(dataFile(spec, "ds=2026-12-05", "f3.parquet")).commit();

        boolean hasMixedManifest = table.currentSnapshot().dataManifests(table.io()).stream()
                .anyMatch(m -> m.hasDeletedFiles() && (m.hasAddedFiles() || m.hasExistingFiles()));
        assertTrue(hasMixedManifest, "Expected a live manifest containing both live and deleted entries");

        CountingTableWrapper countingTable = new CountingTableWrapper(table);
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                countingTable.proxy(),
                tableHandle("events"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.MAX));

        assertTrue(result.isPresent());
        assertEquals(result.get().get(DS_COLUMN).getMaxValue(), Slices.utf8Slice("2026-12-05"));
        // Mixed manifest has upperBound=2026-12-02 < bestExactMax=2026-12-05, so it is skipped without reading.
        assertEquals(countingTable.getDataManifestOpenCount(), 0);
    }

    @Test
    public void testMixedManifestOpenedOnlyWhenBoundCanBeatExactBound()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-open-mixed-");
        HadoopTables tables = new HadoopTables(new Configuration());
        PartitionSpec spec = PartitionSpec.builderFor(BASE_SCHEMA).identity("ds").build();
        Table table = tables.create(BASE_SCHEMA, spec, ImmutableMap.of("format-version", "2"), tableDir.toString());

        // Manifest 1 (exact): 2026-12-01
        table.newAppend().appendFile(dataFile(spec, "ds=2026-12-01", "f1.parquet")).commit();
        // Manifest 2: 2026-12-04 and 2026-12-05, then delete 2026-12-05 -> mixed manifest with upperBound=2026-12-05, live max=2026-12-04
        DataFile file4 = dataFile(spec, "ds=2026-12-04", "f4.parquet");
        DataFile file5 = dataFile(spec, "ds=2026-12-05", "f5.parquet");
        table.newAppend().appendFile(file4).appendFile(file5).commit();
        table.newDelete().deleteFile(file5).commit();

        CountingTableWrapper countingTable = new CountingTableWrapper(table);
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                countingTable.proxy(),
                tableHandle("events"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.MAX));

        assertTrue(result.isPresent());
        assertEquals(result.get().get(DS_COLUMN).getMaxValue(), Slices.utf8Slice("2026-12-04"));
        // Only the 1 mixed manifest was opened; the exact manifest was resolved from the manifest list alone.
        assertEquals(countingTable.getDataManifestOpenCount(), 1);
    }

    @Test
    public void testDeleteManifestCausesSafeFallback()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-deletes-");
        HadoopTables tables = new HadoopTables(new Configuration());
        PartitionSpec spec = PartitionSpec.builderFor(BASE_SCHEMA).identity("ds").build();
        Table table = tables.create(BASE_SCHEMA, spec, ImmutableMap.of("format-version", "2"), tableDir.toString());

        table.newAppend().appendFile(dataFile(spec, "ds=2026-12-05", "f1.parquet")).commit();
        DeleteFile deleteFile = FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath("d1.parquet")
                .withFileSizeInBytes(100)
                .withPartitionPath("ds=2026-12-05")
                .withRecordCount(1)
                .build();
        table.newRowDelta().addDeletes(deleteFile).commit();

        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                table,
                tableHandle("events"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.MAX));

        assertFalse(result.isPresent());
    }

    @Test
    public void testEmptyTableAndPartitionEvolution()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-evolve-");
        HadoopTables tables = new HadoopTables(new Configuration());
        PartitionSpec spec0 = PartitionSpec.builderFor(BASE_SCHEMA).identity("ds").build();
        Table table = tables.create(BASE_SCHEMA, spec0, ImmutableMap.of("format-version", "2"), tableDir.toString());

        // Empty table returns NULL extrema
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> emptyResult = IcebergManifestExtremaResolver.tryResolve(
                table,
                tableHandle("events"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.BOTH));
        assertTrue(emptyResult.isPresent());
        assertNull(emptyResult.get().get(DS_COLUMN).getMinValue());
        assertNull(emptyResult.get().get(DS_COLUMN).getMaxValue());

        table.newAppend().appendFile(dataFile(spec0, "ds=2026-12-01", "f1.parquet")).commit();
        table.updateSpec().addField("id").commit();
        PartitionSpec spec1 = table.spec();
        table.newAppend().appendFile(dataFile(spec1, "ds=2026-12-05/id=42", "f2.parquet")).commit();

        // Column present in all live specs still resolves with 0 data manifest opens
        CountingTableWrapper countingTable = new CountingTableWrapper(table);
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> dsResult = IcebergManifestExtremaResolver.tryResolve(
                countingTable.proxy(),
                tableHandle("events"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.BOTH));
        assertTrue(dsResult.isPresent());
        assertEquals(dsResult.get().get(DS_COLUMN).getMinValue(), Slices.utf8Slice("2026-12-01"));
        assertEquals(dsResult.get().get(DS_COLUMN).getMaxValue(), Slices.utf8Slice("2026-12-05"));
        assertEquals(countingTable.getDataManifestOpenCount(), 0);

        // Column added via partition evolution (missing from spec0) falls back cleanly
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> idResult = IcebergManifestExtremaResolver.tryResolve(
                table,
                tableHandle("events"),
                ImmutableMap.of(ID_COLUMN, ExtremaKind.MAX));
        assertFalse(idResult.isPresent());
    }

    private static DataFile dataFile(PartitionSpec spec, String partitionPath, String fileName)
    {
        return DataFiles.builder(spec)
                .withPath(fileName)
                .withFileSizeInBytes(1024)
                .withPartitionPath(partitionPath)
                .withRecordCount(10)
                .build();
    }

    @Test
    public void testFloatingPointAbsentContainsNaNFallsBack()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-nan-absent");
        Schema doubleSchema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "score", Types.DoubleType.get()));
        PartitionSpec spec = PartitionSpec.builderFor(doubleSchema).identity("score").build();
        Table table = new HadoopTables(new Configuration()).create(doubleSchema, spec, tableDir.toString());

        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath(tableDir.resolve("data/f1.parquet").toString())
                .withFileSizeInBytes(100)
                .withRecordCount(10)
                .withPartitionPath("score=1.5")
                .build()).commit();

        // Simulate a legacy writer leaving containsNaN unset (null) on a DOUBLE partition summary.
        Snapshot realSnapshot = table.currentSnapshot();
        List<ManifestFile> realManifests = realSnapshot.dataManifests(table.io());
        ManifestFile manifestWithNullContainsNaN = (ManifestFile) java.lang.reflect.Proxy.newProxyInstance(
                ManifestFile.class.getClassLoader(),
                new Class<?>[] {ManifestFile.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("partitions")) {
                        PartitionFieldSummary orig = realManifests.get(0).partitions().get(0);
                        PartitionFieldSummary withoutContainsNaN = (PartitionFieldSummary) java.lang.reflect.Proxy.newProxyInstance(
                                PartitionFieldSummary.class.getClassLoader(),
                                new Class<?>[] {PartitionFieldSummary.class},
                                (p, m, a) -> m.getName().equals("containsNaN") ? null : m.invoke(orig, a));
                        return ImmutableList.of(withoutContainsNaN);
                    }
                    return method.invoke(realManifests.get(0), args);
                });
        Snapshot wrappedSnapshot = (Snapshot) java.lang.reflect.Proxy.newProxyInstance(
                Snapshot.class.getClassLoader(),
                new Class<?>[] {Snapshot.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("dataManifests")) {
                        return ImmutableList.of(manifestWithNullContainsNaN);
                    }
                    return method.invoke(realSnapshot, args);
                });
        Table wrappedTable = (Table) java.lang.reflect.Proxy.newProxyInstance(
                Table.class.getClassLoader(),
                new Class<?>[] {Table.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("snapshot") && args != null && args.length == 1) {
                        return wrappedSnapshot;
                    }
                    return method.invoke(table, args);
                });

        IcebergColumnHandle scoreColumn = primitiveIcebergColumnHandle(2, "score", DOUBLE, Optional.empty());
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                wrappedTable,
                tableHandle("nan_absent"),
                ImmutableMap.of(scoreColumn, ExtremaKind.BOTH));

        assertFalse(result.isPresent());
    }

    @Test
    public void testPreEpochTimestampUsesFloorDivision()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-pre-epoch-ts");
        Schema tsSchema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(3, "tstz", Types.TimestampType.withZone()));
        PartitionSpec spec = PartitionSpec.builderFor(tsSchema).identity("ts").identity("tstz").build();
        Table table = new HadoopTables(new Configuration()).create(tsSchema, spec, tableDir.toString());

        // -1 microsecond before epoch (1969-12-31T23:59:59.999999) must floor-divide to -1 ms, not truncate to 0 ms.
        StructLike preEpochPartition = new StructLike()
        {
            @Override
            public int size()
            {
                return 2;
            }

            @Override
            public <T> T get(int pos, Class<T> javaClass)
            {
                return javaClass.cast(-1L);
            }

            @Override
            public <T> void set(int pos, T value)
            {
                throw new UnsupportedOperationException();
            }
        };
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath(tableDir.resolve("data/f1.parquet").toString())
                .withFileSizeInBytes(100)
                .withRecordCount(10)
                .withPartition(preEpochPartition)
                .build()).commit();

        IcebergColumnHandle tsColumn = primitiveIcebergColumnHandle(2, "ts", TIMESTAMP, Optional.empty());
        IcebergColumnHandle tstzColumn = primitiveIcebergColumnHandle(3, "tstz", TIMESTAMP_WITH_TIME_ZONE, Optional.empty());
        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                table,
                tableHandle("pre_epoch_ts"),
                ImmutableMap.of(tsColumn, ExtremaKind.BOTH, tstzColumn, ExtremaKind.BOTH));

        assertTrue(result.isPresent());
        assertEquals(result.get().get(tsColumn).getMinValue(), -1L);
        assertEquals(result.get().get(tsColumn).getMaxValue(), -1L);
        assertEquals(result.get().get(tstzColumn).getMinValue(), packDateTimeWithZone(-1L, TimeZoneKey.UTC_KEY));
        assertEquals(result.get().get(tstzColumn).getMaxValue(), packDateTimeWithZone(-1L, TimeZoneKey.UTC_KEY));
    }

    @Test
    public void testMissingBoundOnNonNullManifestFallsBack()
            throws IOException
    {
        Path tableDir = Files.createTempDirectory("iceberg-extrema-missing-bound");
        PartitionSpec spec = PartitionSpec.builderFor(BASE_SCHEMA).identity("ds").build();
        Table table = new HadoopTables(new Configuration()).create(BASE_SCHEMA, spec, tableDir.toString());
        table.newFastAppend().appendFile(DataFiles.builder(spec)
                .withPath(tableDir.resolve("data/f1.parquet").toString())
                .withFileSizeInBytes(100)
                .withRecordCount(10)
                .withPartitionPath("ds=2026-12-05")
                .build()).commit();

        // Simulate a manifest with non-null partition values (containsNull=false) whose upperBound was omitted.
        Snapshot realSnapshot = table.currentSnapshot();
        List<ManifestFile> realManifests = realSnapshot.dataManifests(table.io());
        ManifestFile manifestMissingUpperBound = (ManifestFile) java.lang.reflect.Proxy.newProxyInstance(
                ManifestFile.class.getClassLoader(),
                new Class<?>[] {ManifestFile.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("partitions")) {
                        PartitionFieldSummary orig = realManifests.get(0).partitions().get(0);
                        PartitionFieldSummary missingUpper = (PartitionFieldSummary) java.lang.reflect.Proxy.newProxyInstance(
                                PartitionFieldSummary.class.getClassLoader(),
                                new Class<?>[] {PartitionFieldSummary.class},
                                (p, m, a) -> m.getName().equals("upperBound") ? null : m.invoke(orig, a));
                        return ImmutableList.of(missingUpper);
                    }
                    return method.invoke(realManifests.get(0), args);
                });
        Snapshot wrappedSnapshot = (Snapshot) java.lang.reflect.Proxy.newProxyInstance(
                Snapshot.class.getClassLoader(),
                new Class<?>[] {Snapshot.class},
                (proxy, method, args) -> method.getName().equals("dataManifests")
                        ? ImmutableList.of(manifestMissingUpperBound)
                        : method.invoke(realSnapshot, args));
        Table wrappedTable = (Table) java.lang.reflect.Proxy.newProxyInstance(
                Table.class.getClassLoader(),
                new Class<?>[] {Table.class},
                (proxy, method, args) -> (method.getName().equals("snapshot") && args != null && args.length == 1)
                        ? wrappedSnapshot
                        : method.invoke(table, args));

        Optional<Map<IcebergColumnHandle, ColumnExtrema>> result = IcebergManifestExtremaResolver.tryResolve(
                wrappedTable,
                tableHandle("missing_bound"),
                ImmutableMap.of(DS_COLUMN, ExtremaKind.MAX));

        assertFalse(result.isPresent());
    }

    private static IcebergTableHandle tableHandle(String tableName)
    {
        return new IcebergTableHandle(
                "test_schema",
                new IcebergTableName(tableName, IcebergTableType.DATA, Optional.empty(), Optional.empty(), Optional.empty()),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty());
    }

    private static final class CountingTableWrapper
    {
        private final Table delegate;
        private final Set<String> dataManifestPaths;
        private final AtomicInteger dataManifestOpens = new AtomicInteger();

        private CountingTableWrapper(Table delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.dataManifestPaths = delegate.currentSnapshot() == null
                    ? Collections.emptySet()
                    : delegate.currentSnapshot().dataManifests(delegate.io()).stream()
                            .map(ManifestFile::path)
                            .collect(Collectors.toCollection(HashSet::new));
        }

        private int getDataManifestOpenCount()
        {
            return dataManifestOpens.get();
        }

        private Table proxy()
        {
            FileIO countingIo = new CountingFileIO(delegate.io(), dataManifestPaths, dataManifestOpens);
            return (Table) java.lang.reflect.Proxy.newProxyInstance(
                    Table.class.getClassLoader(),
                    new Class<?>[] {Table.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("io") && (args == null || args.length == 0)) {
                            return countingIo;
                        }
                        return method.invoke(delegate, args);
                    });
        }
    }

    private static final class CountingFileIO
            implements FileIO
    {
        private final FileIO delegate;
        private final Set<String> dataManifestPaths;
        private final AtomicInteger dataManifestOpens;

        private CountingFileIO(FileIO delegate, Set<String> dataManifestPaths, AtomicInteger dataManifestOpens)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.dataManifestPaths = requireNonNull(dataManifestPaths, "dataManifestPaths is null");
            this.dataManifestOpens = requireNonNull(dataManifestOpens, "dataManifestOpens is null");
        }

        @Override
        public InputFile newInputFile(String path)
        {
            if (dataManifestPaths.contains(path)) {
                dataManifestOpens.incrementAndGet();
            }
            return delegate.newInputFile(path);
        }

        @Override
        public InputFile newInputFile(String path, long length)
        {
            if (dataManifestPaths.contains(path)) {
                dataManifestOpens.incrementAndGet();
            }
            return delegate.newInputFile(path, length);
        }

        @Override
        public InputFile newInputFile(ManifestFile manifest)
        {
            if (dataManifestPaths.contains(manifest.path())) {
                dataManifestOpens.incrementAndGet();
            }
            return delegate.newInputFile(manifest);
        }

        @Override
        public OutputFile newOutputFile(String path)
        {
            return delegate.newOutputFile(path);
        }

        @Override
        public void deleteFile(String path)
        {
            delegate.deleteFile(path);
        }
    }
}
