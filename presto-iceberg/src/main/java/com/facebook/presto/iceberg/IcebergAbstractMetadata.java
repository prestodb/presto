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
package com.facebook.presto.iceberg;

import com.facebook.airlift.json.JsonCodec;
import com.facebook.airlift.log.Logger;
import com.facebook.airlift.units.Duration;
import com.facebook.presto.common.QualifiedObjectName;
import com.facebook.presto.common.RuntimeStats;
import com.facebook.presto.common.Subfield;
import com.facebook.presto.common.predicate.Domain;
import com.facebook.presto.common.predicate.Range;
import com.facebook.presto.common.predicate.TupleDomain;
import com.facebook.presto.common.predicate.ValueSet;
import com.facebook.presto.common.type.BigintType;
import com.facebook.presto.common.type.SqlTimestampWithTimeZone;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.common.type.TimestampWithTimeZoneType;
import com.facebook.presto.common.type.TypeManager;
import com.facebook.presto.common.type.VarcharType;
import com.facebook.presto.hive.BaseHiveColumnHandle;
import com.facebook.presto.hive.HiveOutputInfo;
import com.facebook.presto.hive.HiveOutputMetadata;
import com.facebook.presto.hive.HivePartition;
import com.facebook.presto.hive.NodeVersion;
import com.facebook.presto.hive.PartitionSet;
import com.facebook.presto.hive.SubfieldExtractor;
import com.facebook.presto.hive.UnknownTableTypeException;
import com.facebook.presto.iceberg.changelog.ChangelogOperation;
import com.facebook.presto.iceberg.changelog.ChangelogUtil;
import com.facebook.presto.iceberg.delete.DeleteFile;
import com.facebook.presto.iceberg.procedure.context.IcebergCommonProcedureContext;
import com.facebook.presto.iceberg.statistics.StatisticsFileCache;
import com.facebook.presto.iceberg.transaction.IcebergTransactionContext;
import com.facebook.presto.iceberg.transaction.IcebergTransactionMetadata;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorDeleteTableHandle;
import com.facebook.presto.spi.ConnectorDistributedProcedureHandle;
import com.facebook.presto.spi.ConnectorId;
import com.facebook.presto.spi.ConnectorInsertTableHandle;
import com.facebook.presto.spi.ConnectorMergeTableHandle;
import com.facebook.presto.spi.ConnectorNewTableLayout;
import com.facebook.presto.spi.ConnectorOutputTableHandle;
import com.facebook.presto.spi.ConnectorSession;
import com.facebook.presto.spi.ConnectorTableHandle;
import com.facebook.presto.spi.ConnectorTableLayout;
import com.facebook.presto.spi.ConnectorTableLayoutHandle;
import com.facebook.presto.spi.ConnectorTableLayoutResult;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.Constraint;
import com.facebook.presto.spi.DiscretePredicates;
import com.facebook.presto.spi.MaterializedViewDefinition;
import com.facebook.presto.spi.MaterializedViewDefinition.ColumnMapping;
import com.facebook.presto.spi.MaterializedViewRefreshType;
import com.facebook.presto.spi.MaterializedViewStaleReadBehavior;
import com.facebook.presto.spi.MaterializedViewStalenessConfig;
import com.facebook.presto.spi.MaterializedViewStatus;
import com.facebook.presto.spi.PrestoException;
import com.facebook.presto.spi.PrestoWarning;
import com.facebook.presto.spi.SchemaTableName;
import com.facebook.presto.spi.SchemaTablePrefix;
import com.facebook.presto.spi.SystemTable;
import com.facebook.presto.spi.TableNotFoundException;
import com.facebook.presto.spi.connector.ColumnPosition;
import com.facebook.presto.spi.connector.ConnectorCommitHandle;
import com.facebook.presto.spi.connector.ConnectorOutputMetadata;
import com.facebook.presto.spi.connector.ConnectorTableVersion;
import com.facebook.presto.spi.connector.ConnectorTableVersion.VersionOperator;
import com.facebook.presto.spi.connector.ConnectorTableVersion.VersionType;
import com.facebook.presto.spi.connector.EmptyConnectorCommitHandle;
import com.facebook.presto.spi.connector.RowChangeParadigm;
import com.facebook.presto.spi.constraints.NotNullConstraint;
import com.facebook.presto.spi.constraints.TableConstraint;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpecList;
import com.facebook.presto.spi.function.StandardFunctionResolution;
import com.facebook.presto.spi.plan.FilterStatsCalculatorService;
import com.facebook.presto.spi.procedure.BaseProcedure;
import com.facebook.presto.spi.procedure.DistributedProcedure;
import com.facebook.presto.spi.procedure.ProcedureRegistry;
import com.facebook.presto.spi.relation.DomainTranslator;
import com.facebook.presto.spi.relation.RowExpression;
import com.facebook.presto.spi.relation.RowExpressionService;
import com.facebook.presto.spi.security.ViewSecurity;
import com.facebook.presto.spi.statistics.ColumnStatisticMetadata;
import com.facebook.presto.spi.statistics.ComputedStatistics;
import com.facebook.presto.spi.statistics.TableStatisticType;
import com.facebook.presto.spi.statistics.TableStatistics;
import com.facebook.presto.spi.statistics.TableStatisticsMetadata;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Functions;
import com.google.common.base.Predicates;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import io.airlift.slice.Slice;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.IncrementalAppendScan;
import org.apache.iceberg.ManageSnapshots;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes.MetricsMode;
import org.apache.iceberg.MetricsModes.None;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplacePartitions;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.RowLevelOperationMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.view.View;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static com.facebook.presto.expressions.LogicalRowExpressions.TRUE_CONSTANT;
import static com.facebook.presto.hive.BaseHiveColumnHandle.ColumnType.REGULAR;
import static com.facebook.presto.hive.BaseHiveColumnHandle.ColumnType.SYNTHESIZED;
import static com.facebook.presto.hive.HiveUtil.PRESTO_QUERY_ID;
import static com.facebook.presto.hive.MetadataUtils.getCombinedRemainingPredicate;
import static com.facebook.presto.hive.MetadataUtils.getDiscretePredicates;
import static com.facebook.presto.hive.MetadataUtils.getPredicate;
import static com.facebook.presto.hive.MetadataUtils.getSubfieldPredicate;
import static com.facebook.presto.hive.MetadataUtils.isEntireColumn;
import static com.facebook.presto.iceberg.ExpressionConverter.toIcebergExpression;
import static com.facebook.presto.iceberg.IcebergColumnHandle.DATA_SEQUENCE_NUMBER_COLUMN_HANDLE;
import static com.facebook.presto.iceberg.IcebergColumnHandle.DATA_SEQUENCE_NUMBER_COLUMN_METADATA;
import static com.facebook.presto.iceberg.IcebergColumnHandle.DELETE_FILE_PATH_COLUMN_HANDLE;
import static com.facebook.presto.iceberg.IcebergColumnHandle.DELETE_FILE_PATH_COLUMN_METADATA;
import static com.facebook.presto.iceberg.IcebergColumnHandle.IS_DELETED_COLUMN_HANDLE;
import static com.facebook.presto.iceberg.IcebergColumnHandle.IS_DELETED_COLUMN_METADATA;
import static com.facebook.presto.iceberg.IcebergColumnHandle.LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_HANDLE;
import static com.facebook.presto.iceberg.IcebergColumnHandle.LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_METADATA;
import static com.facebook.presto.iceberg.IcebergColumnHandle.PATH_COLUMN_HANDLE;
import static com.facebook.presto.iceberg.IcebergColumnHandle.PATH_COLUMN_METADATA;
import static com.facebook.presto.iceberg.IcebergColumnHandle.ROW_ID_COLUMN_HANDLE;
import static com.facebook.presto.iceberg.IcebergColumnHandle.ROW_ID_COLUMN_METADATA;
import static com.facebook.presto.iceberg.IcebergErrorCode.ICEBERG_COMMIT_ERROR;
import static com.facebook.presto.iceberg.IcebergErrorCode.ICEBERG_INCOMPATIBLE_COLUMN_TYPE;
import static com.facebook.presto.iceberg.IcebergErrorCode.ICEBERG_INVALID_FORMAT_VERSION;
import static com.facebook.presto.iceberg.IcebergErrorCode.ICEBERG_INVALID_MATERIALIZED_VIEW;
import static com.facebook.presto.iceberg.IcebergErrorCode.ICEBERG_INVALID_SNAPSHOT_ID;
import static com.facebook.presto.iceberg.IcebergErrorCode.ICEBERG_TRANSACTION_CONFLICT_ERROR;
import static com.facebook.presto.iceberg.IcebergGeospatialUtils.validateGeospatialWrite;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getMaxSnapshotsPerRefresh;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getRefreshType;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getStaleReadBehavior;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getStalenessWindow;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getStorageSchema;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getStorageTable;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.getUseTimestampBasedStaleness;
import static com.facebook.presto.iceberg.IcebergMaterializedViewProperties.serializeForUpdate;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.DATA_SEQUENCE_NUMBER;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.DELETE_FILE_PATH;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.FILE_PATH;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.IS_DELETED;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.MERGE_PARTITION_DATA;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.MERGE_TARGET_ROW_ID_DATA;
import static com.facebook.presto.iceberg.IcebergMetadataColumn.UPDATE_ROW_DATA;
import static com.facebook.presto.iceberg.IcebergPartitionType.ALL;
import static com.facebook.presto.iceberg.IcebergSessionProperties.getCompressionCodec;
import static com.facebook.presto.iceberg.IcebergSessionProperties.getMaterializedViewDefaultMaxSnapshotsPerRefresh;
import static com.facebook.presto.iceberg.IcebergSessionProperties.getMaterializedViewDefaultStorageSchema;
import static com.facebook.presto.iceberg.IcebergSessionProperties.getMaterializedViewMaxChangedPartitions;
import static com.facebook.presto.iceberg.IcebergSessionProperties.getMaterializedViewStoragePrefix;
import static com.facebook.presto.iceberg.IcebergSessionProperties.isPushdownFilterEnabled;
import static com.facebook.presto.iceberg.IcebergTableProperties.DERIVED_COLUMN_EXPRESSION_SPEC;
import static com.facebook.presto.iceberg.IcebergTableProperties.LOCATION_PROPERTY;
import static com.facebook.presto.iceberg.IcebergTableProperties.PARTITIONING_PROPERTY;
import static com.facebook.presto.iceberg.IcebergTableProperties.SORTED_BY_PROPERTY;
import static com.facebook.presto.iceberg.IcebergTableType.CHANGELOG;
import static com.facebook.presto.iceberg.IcebergTableType.DATA;
import static com.facebook.presto.iceberg.IcebergTableType.EQUALITY_DELETES;
import static com.facebook.presto.iceberg.IcebergUtil.DERIVED_COLUMN_SPEC_JSON_CODEC;
import static com.facebook.presto.iceberg.IcebergUtil.MIN_FORMAT_VERSION_FOR_DELETE;
import static com.facebook.presto.iceberg.IcebergUtil.MIN_FORMAT_VERSION_FOR_DELETION_VECTORS;
import static com.facebook.presto.iceberg.IcebergUtil.MIN_FORMAT_VERSION_FOR_ROW_LINEAGE;
import static com.facebook.presto.iceberg.IcebergUtil.buildColumnMetadata;
import static com.facebook.presto.iceberg.IcebergUtil.checkInvalidDerivedColumnSpec;
import static com.facebook.presto.iceberg.IcebergUtil.checkNotSupported;
import static com.facebook.presto.iceberg.IcebergUtil.convertToIcebergLiteral;
import static com.facebook.presto.iceberg.IcebergUtil.createDomainFromIcebergPartitionValue;
import static com.facebook.presto.iceberg.IcebergUtil.findDataFileWithNullValues;
import static com.facebook.presto.iceberg.IcebergUtil.getColumns;
import static com.facebook.presto.iceberg.IcebergUtil.getColumnsForWrite;
import static com.facebook.presto.iceberg.IcebergUtil.getDeleteMode;
import static com.facebook.presto.iceberg.IcebergUtil.getFileFormat;
import static com.facebook.presto.iceberg.IcebergUtil.getNativeValue;
import static com.facebook.presto.iceberg.IcebergUtil.getPartitionFields;
import static com.facebook.presto.iceberg.IcebergUtil.getPartitionKeyColumnHandles;
import static com.facebook.presto.iceberg.IcebergUtil.getPartitionSpecsIncludingValidData;
import static com.facebook.presto.iceberg.IcebergUtil.getPartitions;
import static com.facebook.presto.iceberg.IcebergUtil.getSnapshotIdTimeOperator;
import static com.facebook.presto.iceberg.IcebergUtil.getSortFields;
import static com.facebook.presto.iceberg.IcebergUtil.getTableComment;
import static com.facebook.presto.iceberg.IcebergUtil.lastSequenceNumbersWithoutFields;
import static com.facebook.presto.iceberg.IcebergUtil.opsFromTable;
import static com.facebook.presto.iceberg.IcebergUtil.resolveSnapshotIdByName;
import static com.facebook.presto.iceberg.IcebergUtil.supportsRowLineage;
import static com.facebook.presto.iceberg.IcebergUtil.toHiveColumns;
import static com.facebook.presto.iceberg.IcebergUtil.tryGetLocation;
import static com.facebook.presto.iceberg.IcebergUtil.tryGetProperties;
import static com.facebook.presto.iceberg.IcebergUtil.tryGetReadSchema;
import static com.facebook.presto.iceberg.IcebergUtil.tryGetSchema;
import static com.facebook.presto.iceberg.IcebergUtil.validateBranchExists;
import static com.facebook.presto.iceberg.IcebergUtil.validateMinimumFormatVersion;
import static com.facebook.presto.iceberg.IcebergUtil.validateNoBranchInBaseTables;
import static com.facebook.presto.iceberg.IcebergUtil.validateNoBranchSpecified;
import static com.facebook.presto.iceberg.IcebergUtil.validateTableMode;
import static com.facebook.presto.iceberg.IcebergUtil.verifyNoNullValuesInRequiredColumns;
import static com.facebook.presto.iceberg.IcebergWarningCode.BOUNDED_REFRESH_IGNORED;
import static com.facebook.presto.iceberg.IcebergWarningCode.SORT_COLUMN_TRANSFORM_NOT_SUPPORTED_WARNING;
import static com.facebook.presto.iceberg.IcebergWarningCode.USE_OF_DEPRECATED_TABLE_PROPERTY;
import static com.facebook.presto.iceberg.PartitionFields.getPartitionColumnName;
import static com.facebook.presto.iceberg.PartitionFields.getTransformTerm;
import static com.facebook.presto.iceberg.PartitionFields.toPartitionFields;
import static com.facebook.presto.iceberg.PartitionSpecConverter.toPrestoPartitionSpec;
import static com.facebook.presto.iceberg.SchemaConverter.toPrestoSchema;
import static com.facebook.presto.iceberg.SortField.fromIceberg;
import static com.facebook.presto.iceberg.SortFieldUtils.getNonIdentityColumns;
import static com.facebook.presto.iceberg.SortFieldUtils.toSortFields;
import static com.facebook.presto.iceberg.TableStatisticsMaker.getSupportedColumnStatistics;
import static com.facebook.presto.iceberg.TypeConverter.toIcebergType;
import static com.facebook.presto.iceberg.TypeConverter.toPrestoType;
import static com.facebook.presto.iceberg.changelog.ChangelogOperation.UPDATE_AFTER;
import static com.facebook.presto.iceberg.changelog.ChangelogOperation.UPDATE_BEFORE;
import static com.facebook.presto.iceberg.changelog.ChangelogUtil.getRowTypeFromColumnMeta;
import static com.facebook.presto.iceberg.optimizer.IcebergPlanOptimizer.getEnforcedColumns;
import static com.facebook.presto.iceberg.util.StatisticsUtil.calculateBaseTableStatistics;
import static com.facebook.presto.iceberg.util.StatisticsUtil.calculateStatisticsConsideringLayout;
import static com.facebook.presto.spi.ColumnMetadata.DEFAULT_VALUE_PROPERTY;
import static com.facebook.presto.spi.MaterializedViewStatus.MaterializedViewState.FULLY_MATERIALIZED;
import static com.facebook.presto.spi.MaterializedViewStatus.MaterializedViewState.NOT_MATERIALIZED;
import static com.facebook.presto.spi.MaterializedViewStatus.MaterializedViewState.PARTIALLY_MATERIALIZED;
import static com.facebook.presto.spi.StandardErrorCode.ALREADY_EXISTS;
import static com.facebook.presto.spi.StandardErrorCode.COLUMN_NOT_FOUND;
import static com.facebook.presto.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_TABLE_PROPERTY;
import static com.facebook.presto.spi.StandardErrorCode.INVALID_VIEW;
import static com.facebook.presto.spi.StandardErrorCode.NOT_FOUND;
import static com.facebook.presto.spi.StandardErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.spi.StandardMaterializedViewProperties.isCrossCatalogEnabled;
import static com.facebook.presto.spi.connector.RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
import static com.facebook.presto.spi.statistics.TableStatisticType.ROW_COUNT;
import static com.facebook.presto.spi.transaction.IsolationLevel.SERIALIZABLE;
import static com.google.common.base.MoreObjects.firstNonNull;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Strings.isNullOrEmpty;
import static com.google.common.base.Verify.verify;
import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Maps.transformValues;
import static java.lang.Integer.parseInt;
import static java.lang.Long.parseLong;
import static java.lang.String.format;
import static java.time.Duration.ofDays;
import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.DataOperations.APPEND;
import static org.apache.iceberg.DataOperations.REPLACE;
import static org.apache.iceberg.MetadataColumns.ROW_POSITION;
import static org.apache.iceberg.MetadataColumns.SPEC_ID;
import static org.apache.iceberg.RowLevelOperationMode.MERGE_ON_READ;
import static org.apache.iceberg.SnapshotRef.MAIN_BRANCH;
import static org.apache.iceberg.SnapshotSummary.DELETED_RECORDS_PROP;
import static org.apache.iceberg.SnapshotSummary.REMOVED_EQ_DELETES_PROP;
import static org.apache.iceberg.SnapshotSummary.REMOVED_POS_DELETES_PROP;
import static org.apache.iceberg.TableProperties.WRITE_DATA_LOCATION;
import static org.apache.iceberg.util.SnapshotUtil.ancestorIdsBetween;
import static org.apache.iceberg.util.SnapshotUtil.isAncestorOf;

public abstract class IcebergAbstractMetadata
        implements IcebergTransactionMetadata
{
    private static final Logger log = Logger.get(IcebergAbstractMetadata.class);
    protected static final String INFORMATION_SCHEMA = "information_schema";

    // Materialized view metadata property keys
    protected static final String PRESTO_MATERIALIZED_VIEW_FORMAT_VERSION = "presto.materialized_view.format_version";
    protected static final String PRESTO_MATERIALIZED_VIEW_ORIGINAL_SQL = "presto.materialized_view.original_sql";
    protected static final String PRESTO_MATERIALIZED_VIEW_BASE_TABLES = "presto.materialized_view.base_tables";
    protected static final String PRESTO_MATERIALIZED_VIEW_BASE_TABLE_CATALOGS = "presto.materialized_view.base_table_catalogs";
    protected static final String PRESTO_MATERIALIZED_VIEW_BASE_SNAPSHOT_PREFIX = "presto.materialized_view.base_snapshot.";
    protected static final String PRESTO_MATERIALIZED_VIEW_LAST_REFRESH_SNAPSHOT_ID = "presto.materialized_view.last_refresh_snapshot_id";
    protected static final String PRESTO_MATERIALIZED_VIEW_STORAGE_SCHEMA = "presto.materialized_view.storage_schema";
    protected static final String PRESTO_MATERIALIZED_VIEW_STORAGE_TABLE_NAME = "presto.materialized_view.storage_table_name";
    protected static final String PRESTO_MATERIALIZED_VIEW_COLUMN_MAPPINGS = "presto.materialized_view.column_mappings";
    protected static final String PRESTO_MATERIALIZED_VIEW_OWNER = "presto.materialized_view.owner";
    protected static final String PRESTO_MATERIALIZED_VIEW_SECURITY_MODE = "presto.materialized_view.security_mode";
    protected static final String PRESTO_MATERIALIZED_VIEW_STALE_READ_BEHAVIOR = "presto.materialized_view.stale_read_behavior";
    protected static final String PRESTO_MATERIALIZED_VIEW_STALENESS_WINDOW = "presto.materialized_view.staleness_window";
    protected static final String PRESTO_MATERIALIZED_VIEW_REFRESH_TYPE = "presto.materialized_view.refresh_type";
    protected static final String PRESTO_MATERIALIZED_VIEW_MAX_SNAPSHOTS_PER_REFRESH = "presto.materialized_view.max_snapshots_per_refresh";
    protected static final String PRESTO_MATERIALIZED_VIEW_LAST_REFRESH_TIMESTAMP = "presto.materialized_view.last_refresh_timestamp";
    protected static final String PRESTO_MATERIALIZED_VIEW_USE_TIMESTAMP_BASED_STALENESS = "presto.materialized_view.use_timestamp_based_staleness";

    protected static final int CURRENT_MATERIALIZED_VIEW_FORMAT_VERSION = 1;

    protected final TypeManager typeManager;
    protected final ProcedureRegistry procedureRegistry;
    protected final JsonCodec<CommitTaskData> commitTaskCodec;
    protected final JsonCodec<List<ColumnMapping>> columnMappingsCodec;
    protected final JsonCodec<List<SchemaTableName>> schemaTableNamesCodec;
    protected final NodeVersion nodeVersion;
    protected final RowExpressionService rowExpressionService;
    protected final FilterStatsCalculatorService filterStatsCalculatorService;
    protected final AtomicReference<IcebergCommonProcedureContext> procedureContext = new AtomicReference<>();
    protected final IcebergTransactionContext transactionContext;
    protected final StatisticsFileCache statisticsFileCache;
    protected final IcebergTableProperties tableProperties;
    private final StandardFunctionResolution functionResolution;
    private static final JsonCodec<List<String>> STRING_LIST_CODEC = JsonCodec.listJsonCodec(String.class);

    public IcebergAbstractMetadata(
            TypeManager typeManager,
            ProcedureRegistry procedureRegistry,
            StandardFunctionResolution functionResolution,
            RowExpressionService rowExpressionService,
            JsonCodec<CommitTaskData> commitTaskCodec,
            JsonCodec<List<ColumnMapping>> columnMappingsCodec,
            JsonCodec<List<SchemaTableName>> schemaTableNamesCodec,
            NodeVersion nodeVersion,
            FilterStatsCalculatorService filterStatsCalculatorService,
            StatisticsFileCache statisticsFileCache,
            IcebergTableProperties tableProperties,
            com.facebook.presto.spi.transaction.IsolationLevel isolationLevel,
            boolean autoCommitContext)
    {
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.procedureRegistry = requireNonNull(procedureRegistry, "procedureRegistry is null");
        this.commitTaskCodec = requireNonNull(commitTaskCodec, "commitTaskCodec is null");
        this.columnMappingsCodec = requireNonNull(columnMappingsCodec, "columnMappingsCodec is null");
        this.schemaTableNamesCodec = requireNonNull(schemaTableNamesCodec, "schemaTableNamesCodec is null");
        this.functionResolution = requireNonNull(functionResolution, "functionResolution is null");
        this.rowExpressionService = requireNonNull(rowExpressionService, "rowExpressionService is null");
        this.nodeVersion = requireNonNull(nodeVersion, "nodeVersion is null");
        this.filterStatsCalculatorService = requireNonNull(filterStatsCalculatorService, "filterStatsCalculatorService is null");
        this.statisticsFileCache = requireNonNull(statisticsFileCache, "statisticsFileCache is null");
        this.tableProperties = requireNonNull(tableProperties, "tableProperties is null");
        this.transactionContext = new IcebergTransactionContext(isolationLevel, autoCommitContext);
    }

    protected final Table getIcebergTable(ConnectorSession session, SchemaTableName schemaTableName)
    {
        return this.transactionContext.getIcebergTable(schemaTableName, ignored -> getRawIcebergTable(session, schemaTableName));
    }

    protected abstract Table getRawIcebergTable(ConnectorSession session, SchemaTableName schemaTableName);

    protected abstract Optional<IcebergViewMetadata> getViewMetadata(ConnectorSession session, SchemaTableName viewName);

    protected abstract void createIcebergView(
            ConnectorSession session,
            SchemaTableName viewName,
            List<ColumnMetadata> columns,
            String viewSql,
            Map<String, String> properties);

    protected abstract void dropIcebergView(ConnectorSession session, SchemaTableName viewName);

    protected abstract void updateIcebergViewProperties(
            ConnectorSession session,
            SchemaTableName viewName,
            Map<String, String> properties);

    protected abstract boolean tableExists(ConnectorSession session, SchemaTableName schemaTableName);

    public abstract void registerTable(ConnectorSession clientSession, SchemaTableName schemaTableName, Path metadataLocation, boolean deleteDataOnDrop);

    public abstract void unregisterTable(ConnectorSession clientSession, SchemaTableName schemaTableName);

    public Optional<IcebergCommonProcedureContext> getProcedureContext()
    {
        return Optional.ofNullable(this.procedureContext.get());
    }

    // Validates a single column's use of the UNKNOWN type: rejects it on pre-V3 tables and
    // rejects UNKNOWN nested inside composite types. Used by both CREATE TABLE and ADD COLUMN.
    static void validateUnknownColumnType(String columnName, org.apache.iceberg.types.Type columnType, int formatVersion)
    {
        if (!UnknownUtils.containsUnknownType(columnType)) {
            return;
        }
        if (formatVersion < 3) {
            throw new PrestoException(NOT_SUPPORTED, format(
                    "Column '%s' uses type UNKNOWN, which requires Iceberg format version 3 or higher (current version: %d). " +
                            "Declare a concrete column type, or use a table with format-version = '3'.",
                    columnName, formatVersion));
        }
        if (!UnknownUtils.isUnknownType(columnType)) {
            throw new PrestoException(NOT_SUPPORTED, format(
                    "Unknown type nested inside a row, array, or map is not yet supported (column: '%s'). " +
                            "Use a top-level UNKNOWN column instead.",
                    columnName));
        }
    }

    // DDL validation for CREATE TABLE and CTAS: applies validateUnknownColumnType to every column.
    static void validateUnknownColumnsForCreateTable(Schema schema, int formatVersion)
    {
        schema.columns().forEach(column -> validateUnknownColumnType(column.name(), column.type(), formatVersion));
    }

    protected static void validateTableForPresto(BaseTable table, Optional<Long> tableSnapshotId)
    {
        Snapshot snapshot;
        try {
            snapshot = tableSnapshotId
                    .map(table::snapshot)
                    .orElse(table.currentSnapshot());
        }
        catch (RuntimeException e) {
            // If the snapshot cannot be retrieved (e.g. metadata is missing), we cannot validate the table.
            // Returning here allows operations that do not strictly require the snapshot (like DROP TABLE) to proceed.
            return;
        }

        if (snapshot == null) {
            // empty table, nothing to validate
            return;
        }

        TableMetadata metadata = table.operations().current();
        if (metadata.formatVersion() < MIN_FORMAT_VERSION_FOR_ROW_LINEAGE) {
            return;
        }

        Schema schema = metadata.schemasById().get(snapshot.schemaId());
        if (schema == null) {
            schema = metadata.schema();
        }

        // Reject Iceberg table encryption
        if (!metadata.encryptionKeys().isEmpty() || snapshot.keyId() != null || metadata.properties().containsKey("encryption.key-id")) {
            throw new PrestoException(NOT_SUPPORTED, "Iceberg table encryption is not supported");
        }
    }

    /**
     * This class implements the default implementation for getTableLayoutForConstraint which will be used in the case of a Java Worker
     */
    @Override
    public ConnectorTableLayoutResult getTableLayoutForConstraint(
            ConnectorSession session,
            ConnectorTableHandle table,
            Constraint<ColumnHandle> constraint,
            Optional<Set<ColumnHandle>> desiredColumns)
    {
        Map<String, IcebergColumnHandle> predicateColumns = constraint.getSummary().getDomains()
                .map(domains -> domains.keySet().stream()
                        .map(IcebergColumnHandle.class::cast)
                        .collect(toImmutableMap(IcebergColumnHandle::getName, Functions.identity())))
                .orElse(ImmutableMap.of());

        IcebergTableHandle handle = (IcebergTableHandle) table;
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());

        List<IcebergColumnHandle> partitionColumns = getPartitionKeyColumnHandles(handle, icebergTable, typeManager);
        TupleDomain<ColumnHandle> partitionColumnPredicate = TupleDomain.withColumnDomains(Maps.filterKeys(constraint.getSummary().getDomains().orElse(ImmutableMap.of()), Predicates.in(partitionColumns)));
        Optional<Set<IcebergColumnHandle>> requestedColumns = desiredColumns.map(columns -> columns.stream().map(column -> (IcebergColumnHandle) column).collect(toImmutableSet()));

        PartitionSet partitions;
        if (handle.getIcebergTableName().getTableType() == CHANGELOG ||
                handle.getIcebergTableName().getTableType() == EQUALITY_DELETES) {
            partitions = new PartitionSet(ImmutableList.of(new HivePartition(handle.getSchemaTableName())));
        }
        else {
            RuntimeStats runtimeStats = session.getRuntimeStats();
            partitions = getPartitions(
                    typeManager,
                    handle,
                    icebergTable,
                    constraint,
                    partitionColumns,
                    runtimeStats);
        }

        // Native workers need the base table's column handles to read the data files behind a changelog scan
        Map<String, IcebergColumnHandle> dataColumnHandles = ImmutableMap.of();
        if (handle.getIcebergTableName().getTableType() == CHANGELOG) {
            dataColumnHandles = getColumns(icebergTable.schema(), icebergTable.spec(), typeManager).stream()
                    .collect(toImmutableMap(IcebergColumnHandle::getName, Functions.identity()));
        }

        ConnectorTableLayout layout = getTableLayout(
                session,
                new IcebergTableLayoutHandle.Builder()
                        .setPartitionColumns(ImmutableList.copyOf(partitionColumns))
                        .setDataColumns(toHiveColumns(icebergTable.schema().columns()))
                        .setDomainPredicate(constraint.getSummary().simplify().transform(IcebergAbstractMetadata::toSubfield))
                        .setRemainingPredicate(TRUE_CONSTANT)
                        .setPredicateColumns(predicateColumns)
                        .setRequestedColumns(requestedColumns)
                        .setPushdownFilterEnabled(isPushdownFilterEnabled(session))
                        .setPartitionColumnPredicate(partitionColumnPredicate.simplify())
                        .setPartitions(Optional.ofNullable(partitions.isEmpty() ? null : partitions))
                        .setTable(handle)
                        .setDataColumnHandles(dataColumnHandles)
                        .build());
        return new ConnectorTableLayoutResult(layout, constraint.getSummary());
    }

    public static Subfield toSubfield(ColumnHandle columnHandle)
    {
        return new Subfield(((IcebergColumnHandle) columnHandle).getName(), ImmutableList.of());
    }

    @Override
    public ConnectorTableLayout getTableLayout(ConnectorSession session, ConnectorTableLayoutHandle handle)
    {
        IcebergTableLayoutHandle icebergTableLayoutHandle = (IcebergTableLayoutHandle) handle;

        IcebergTableHandle tableHandle = icebergTableLayoutHandle.getTable();
        if (!tableExists(session, tableHandle.getSchemaTableName())) {
            return null;
        }

        Table icebergTable = getIcebergTable(session, tableHandle.getSchemaTableName());
        validateTableMode(session, icebergTable);
        List<ColumnHandle> partitionColumns = ImmutableList.copyOf(icebergTableLayoutHandle.getPartitionColumns());
        Optional<? extends Iterable<HivePartition>> partitions = icebergTableLayoutHandle.getPartitions();
        Optional<DiscretePredicates> discretePredicates = partitions.flatMap(parts -> getDiscretePredicates(partitionColumns, parts));
        if (!isPushdownFilterEnabled(session)) {
            return new ConnectorTableLayout(
                    icebergTableLayoutHandle,
                    Optional.empty(),
                    partitions.isPresent() ? icebergTableLayoutHandle.getPartitionColumnPredicate() : TupleDomain.none(),
                    Optional.empty(),
                    Optional.empty(),
                    discretePredicates,
                    ImmutableList.of(),
                    Optional.empty());
        }

        Map<String, ColumnHandle> predicateColumns = icebergTableLayoutHandle.getPredicateColumns().entrySet()
                .stream().collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Optional<TupleDomain<ColumnHandle>> predicate = partitions
                .map(parts ->
                        getPredicate(icebergTableLayoutHandle, partitionColumns,
                                StreamSupport.stream(parts.spliterator(), false).toList(),
                                predicateColumns));
        // capture subfields from domainPredicate to add to remainingPredicate
        // so those filters don't get lost
        Map<String, com.facebook.presto.common.type.Type> columnTypes = getColumns(icebergTable.schema(), icebergTable.spec(), typeManager).stream()
                .collect(toImmutableMap(IcebergColumnHandle::getName, icebergColumnHandle -> getColumnMetadata(session, tableHandle, icebergColumnHandle).getType()));

        RowExpression subfieldPredicate = getSubfieldPredicate(session, icebergTableLayoutHandle, columnTypes, functionResolution, rowExpressionService);

        // combine subfieldPredicate with remainingPredicate
        RowExpression combinedRemainingPredicate = getCombinedRemainingPredicate(icebergTableLayoutHandle, subfieldPredicate);

        return predicate.map(pred -> new ConnectorTableLayout(
                        icebergTableLayoutHandle,
                        Optional.empty(),
                        pred,
                        Optional.empty(),
                        Optional.empty(),
                        discretePredicates,
                        ImmutableList.of(),
                        Optional.of(combinedRemainingPredicate)))
                .orElseGet(() -> new ConnectorTableLayout(
                        icebergTableLayoutHandle,
                        Optional.empty(),
                        TupleDomain.none(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableList.of(),
                        Optional.empty()));
    }

    protected Optional<SystemTable> getIcebergSystemTable(SchemaTableName tableName, Table table)
    {
        IcebergTableName name = IcebergTableName.from(tableName.getTableName());
        SchemaTableName systemTableName = new SchemaTableName(tableName.getSchemaName(), name.getTableNameWithType());
        Optional<Long> snapshotId = resolveSnapshotIdByName(table, name);

        switch (name.getTableType()) {
            case CHANGELOG:
            case DATA:
                break;
            case HISTORY:
                if (name.getSnapshotId().isPresent()) {
                    throw new PrestoException(NOT_SUPPORTED, "Snapshot ID not supported for history table: " + systemTableName);
                }
                // make sure Hadoop FileSystem initialized in classloader-safe context
                table.refresh();
                return Optional.of(new HistoryTable(systemTableName, table));
            case SNAPSHOTS:
                if (name.getSnapshotId().isPresent()) {
                    throw new PrestoException(NOT_SUPPORTED, "Snapshot ID not supported for snapshots table: " + systemTableName);
                }
                table.refresh();
                return Optional.of(new SnapshotsTable(systemTableName, typeManager, table));
            case PARTITIONS:
                return Optional.of(new PartitionTable(systemTableName, typeManager, table, snapshotId));
            case MANIFESTS:
                return Optional.of(new ManifestsTable(systemTableName, table, snapshotId));
            case FILES:
                return Optional.of(new FilesTable(systemTableName, table, snapshotId, typeManager));
            case PROPERTIES:
                return Optional.of(new PropertiesTable(systemTableName, table, tableProperties));
            case REFS:
                return Optional.of(new RefsTable(systemTableName, table));
            case METADATA_LOG_ENTRIES:
                return Optional.of(new MetadataLogTable(systemTableName, table));
        }
        return Optional.empty();
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) table;
        return getTableOrViewMetadata(
                session,
                icebergTableHandle.getSchemaTableName(),
                icebergTableHandle.getIcebergTableName(),
                icebergTableHandle.getTableSchemaJson().map(SchemaParser::fromJson));
    }

    /**
     * @param readSchema the schema this read should use, empty to use the table's current schema
     */
    protected ConnectorTableMetadata getTableOrViewMetadata(
            ConnectorSession session,
            SchemaTableName table,
            IcebergTableName icebergTableName,
            Optional<Schema> readSchema)
    {
        SchemaTableName schemaTableName = new SchemaTableName(table.getSchemaName(), icebergTableName.getTableName());
        try {
            Table icebergTable = getIcebergTable(session, schemaTableName);
            ImmutableList.Builder<ColumnMetadata> columns = ImmutableList.builder();
            columns.addAll(getColumnMetadata(session, icebergTable, readSchema.orElseGet(icebergTable::schema)));
            if (icebergTableName.getTableType() == CHANGELOG) {
                return ChangelogUtil.getChangelogTableMeta(table, typeManager, columns.build());
            }
            else {
                columns.add(PATH_COLUMN_METADATA);
                columns.add(DATA_SEQUENCE_NUMBER_COLUMN_METADATA);
                columns.add(IS_DELETED_COLUMN_METADATA);
                columns.add(DELETE_FILE_PATH_COLUMN_METADATA);
                columns.add(ROW_ID_COLUMN_METADATA);
                columns.add(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_METADATA);
            }
            return new ConnectorTableMetadata(table, columns.build(), createMetadataProperties(icebergTable, session), getTableComment(icebergTable));
        }
        catch (NoSuchTableException noSuchTableException) {
            // Considering that the Iceberg library does not provide an efficient way to determine whether
            //  it's a view or a table without loading it, we first try to load it as a table directly, and then
            //  try to load it as a view when getting an `NoSuchTableException`. This will be more efficient.
            return getViewMetadata(session, schemaTableName)
                    .map(IcebergViewMetadata::getTableMetadata)
                    .orElseThrow(() -> new TableNotFoundException(schemaTableName));
        }
    }

    @Override
    public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
    {
        List<SchemaTableName> tables = prefix.getTableName() != null ? singletonList(prefix.toSchemaTableName()) : listTables(session, Optional.ofNullable(prefix.getSchemaName()));

        ImmutableMap.Builder<SchemaTableName, List<ColumnMetadata>> columns = ImmutableMap.builder();
        for (SchemaTableName table : tables) {
            try {
                IcebergTableName tableName = IcebergTableName.from(table.getTableName());
                if (!tableName.isSystemTable()) {
                    // Listing columns has no version expression to honor, so use the current schema.
                    columns.put(table, getTableOrViewMetadata(session, table, tableName, Optional.empty()).getColumns());
                }
            }
            catch (TableNotFoundException e) {
                log.warn(String.format("table disappeared during listing operation: %s", e.getMessage()));
            }
            catch (UnknownTableTypeException e) {
                log.warn(String.format("%s: Unknown table type of table %s", e.getMessage(), table.getTableName()));
            }
        }
        return columns.build();
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        return buildColumnMetadata((IcebergColumnHandle) columnHandle);
    }

    @Override
    public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, boolean ignoreExisting)
    {
        shouldRunInAutoCommitTransaction("CREATE TABLE");
        Optional<ConnectorNewTableLayout> layout = getNewTableLayout(session, tableMetadata);
        finishCreateTable(session, beginCreateTableForDdl(session, tableMetadata, layout), ImmutableList.of(), ImmutableList.of());
    }

    @Override
    public ConnectorOutputTableHandle beginCreateTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, Optional<ConnectorNewTableLayout> layout)
    {
        UnknownUtils.validateWritable(toIcebergSchema(tableMetadata.getColumns()));
        return beginCreateTableForDdl(session, tableMetadata, layout);
    }

    /**
     * Creates the Iceberg table metadata for a DDL CREATE TABLE statement. Unlike
     * {@link #beginCreateTable}, this does not validate write constraints such as
     * all-UNKNOWN columns, because DDL is permitted to create such tables; writes
     * to them are rejected at INSERT/CTAS time.
     */
    protected abstract ConnectorOutputTableHandle beginCreateTableForDdl(ConnectorSession session, ConnectorTableMetadata tableMetadata, Optional<ConnectorNewTableLayout> layout);

    @Override
    public Optional<ConnectorOutputMetadata> finishCreateTable(ConnectorSession session, ConnectorOutputTableHandle tableHandle, Collection<Slice> fragments, Collection<ComputedStatistics> computedStatistics)
    {
        return finishInsert(session, (IcebergOutputTableHandle) tableHandle, fragments);
    }

    public IcebergWriteLocation getWriteLocation(ConnectorSession session, Table icebergTable)
    {
        return IcebergWriteLocation.forTable(icebergTable);
    }

    protected ConnectorInsertTableHandle beginIcebergTableInsert(ConnectorSession session, IcebergTableHandle table, Table icebergTable, List<String> insertColumnNames)
    {
        validateBranchExists(table, icebergTable);
        validateGeospatialWrite(icebergTable);
        // Return value (file schema) is intentionally ignored here; IcebergFileWriterFactory recomputes it per writer.
        UnknownUtils.validateWritable(icebergTable.schema());
        IcebergWriteLocation writeLocation = getWriteLocation(session, icebergTable);
        return new IcebergInsertTableHandle(
                table.getSchemaName(),
                table.getIcebergTableName(),
                toPrestoSchema(icebergTable.schema(), typeManager),
                toPrestoPartitionSpec(icebergTable.spec(), typeManager),
                getColumnsForWrite(icebergTable.schema(), icebergTable.spec(), typeManager),
                writeLocation.getLocation(),
                writeLocation.isIncludePartitionPaths(),
                getFileFormat(icebergTable),
                getCompressionCodec(session),
                writeLocation.getStorageProperties(),
                getSupportedSortFields(icebergTable.schema(), icebergTable.sortOrder()),
                Optional.empty(),
                toIcebergFieldNames(session, icebergTable.schema(), insertColumnNames));
    }

    /**
     * The engine passes normalized INSERT column names, but the page sink matches them against the
     * case-preserved Iceberg field names, so a mixed-case column would otherwise look omitted.
     */
    private List<String> toIcebergFieldNames(ConnectorSession session, Schema schema, List<String> insertColumnNames)
    {
        Set<String> normalizedNames = ImmutableSet.copyOf(insertColumnNames);
        return schema.columns().stream()
                .map(NestedField::name)
                .filter(name -> normalizedNames.contains(normalizeIdentifier(session, name)))
                .collect(toImmutableList());
    }

    public static List<SortField> getSupportedSortFields(Schema schema, SortOrder sortOrder)
    {
        if (!sortOrder.isSorted()) {
            return ImmutableList.of();
        }
        Set<Integer> baseColumnFieldIds = schema.columns().stream()
                .map(Types.NestedField::fieldId)
                .collect(toImmutableSet());

        ImmutableList.Builder<SortField> sortFields = ImmutableList.<SortField>builder();
        for (org.apache.iceberg.SortField sortField : sortOrder.fields()) {
            if (!sortField.transform().isIdentity()) {
                continue;
            }
            if (!baseColumnFieldIds.contains(sortField.sourceId())) {
                continue;
            }

            sortFields.add(fromIceberg(sortField));
        }

        return sortFields.build();
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(ConnectorSession session, ConnectorInsertTableHandle insertHandle, Collection<Slice> fragments, Collection<ComputedStatistics> computedStatistics)
    {
        return finishInsert(session, (IcebergInsertTableHandle) insertHandle, fragments);
    }

    private Optional<ConnectorOutputMetadata> finishInsert(ConnectorSession session, IcebergWritableTableHandle writableTableHandle, Collection<Slice> fragments)
    {
        if (fragments.isEmpty()) {
            transactionContext.commit();
            return Optional.empty();
        }

        List<CommitTaskData> commitTasks = fragments.stream()
                .map(slice -> commitTaskCodec.fromJson(slice.getBytes()))
                .collect(toImmutableList());

        ImmutableSet.Builder<String> writtenFiles = ImmutableSet.builder();

        SchemaTableName schemaTableName = new SchemaTableName(writableTableHandle.getSchemaName(), writableTableHandle.getTableName().getTableName());
        Table icebergTable = getIcebergTable(session, schemaTableName);
        AppendFiles appendFiles = icebergTable.newAppend();
        Optional<String> branchName = writableTableHandle.getTableName().getBranchName();
        branchName.ifPresent(appendFiles::toBranch);

        commitTasks.forEach(task -> handleInsertTask(task, icebergTable, appendFiles, writtenFiles));
        try {
            appendFiles.set(PRESTO_QUERY_ID, session.getQueryId());
            appendFiles.commit();
        }
        catch (ValidationException e) {
            log.error(e, "ValidationException in finishWrite");
            throw new PrestoException(ICEBERG_COMMIT_ERROR, "Failed to commit Iceberg update to table: " + writableTableHandle.getTableName(), e);
        }

        return Optional.of(new HiveOutputMetadata(new HiveOutputInfo(commitTasks.stream()
                .map(CommitTaskData::getPath)
                .collect(toImmutableList()), icebergTable.location())));
    }

    private Optional<ConnectorOutputMetadata> finishWrite(ConnectorSession session, SchemaTableName tableName,
                                                          IcebergWritableTableHandle writableTableHandle,
                                                          Collection<Slice> fragments,
                                                          ChangelogOperation operationType,
                                                          Optional<RowExpression> writeScope)
    {
        requireNonNull(writeScope, "writeScope is null");
        if (fragments.isEmpty()) {
            return Optional.empty();
        }

        Table icebergTable = getIcebergTable(session, tableName);

        List<CommitTaskData> commitTasks = fragments.stream()
                .map(slice -> commitTaskCodec.fromJson(slice.getBytes()))
                .collect(toImmutableList());

        RowDelta rowDelta = icebergTable.newRowDelta();
        // The read snapshot may have expired between planning and commit, in which case the
        // RowDelta is left unbound. replaceDeletionVectors requires the bound, so pass down what
        // was actually applied rather than the handle's id.
        Optional<Long> boundReadSnapshotId = writableTableHandle.getTableName().getSnapshotId()
                .map(icebergTable::snapshot)
                .map(Snapshot::snapshotId);
        boundReadSnapshotId.ifPresent(rowDelta::validateFromSnapshot);
        Optional<String> branchName = writableTableHandle.getTableName().getBranchName();
        if (branchName.isPresent()) {
            rowDelta.toBranch(branchName.get());
        }

        writeScope.ifPresent(scope -> {
            DomainTranslator.ExtractionResult<Subfield> decomposedFilter = rowExpressionService.getDomainTranslator()
                    .fromPredicate(session, scope, new SubfieldExtractor(functionResolution, rowExpressionService.getExpressionOptimizer(session), session).toColumnExtractor());

            Map<String, IcebergColumnHandle> nameToColumnHandlesMapping = getColumns(icebergTable.schema(), icebergTable.spec(), typeManager)
                    .stream()
                    .collect(Collectors.toMap(BaseHiveColumnHandle::getName, e -> e));
            TupleDomain<IcebergColumnHandle> entireColumnDomain = decomposedFilter.getTupleDomain()
                    .transform(subfield -> subfield.getPath().isEmpty() ? subfield.getRootName() : null)
                    .transform(nameToColumnHandlesMapping::get);

            if (!entireColumnDomain.isAll()) {
                rowDelta.conflictDetectionFilter(toIcebergExpression(entireColumnDomain));
            }
        });

        ImmutableSet.Builder<String> writtenFiles = ImmutableSet.builder();
        ImmutableSet.Builder<String> referencedDataFilesBuilder = ImmutableSet.builder();
        // On V3 tables a Parquet position-delete fragment (POSITION_DELETES with no Puffin
        // coordinates) means the Java worker handled the mutation; V3 requires Puffin deletion
        // vectors, which only the native worker can write. Reject before touching the RowDelta.
        if (opsFromTable(icebergTable).current().formatVersion() >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS) {
            for (CommitTaskData task : commitTasks) {
                if (task.getContent() == FileContent.POSITION_DELETES && !task.getContentOffset().isPresent()) {
                    throw v3DeletionVectorNativeOnly();
                }
            }
        }
        // The unqualified DeleteFile in this file is the connector's own serializable handle
        // (com.facebook.presto.iceberg.delete.DeleteFile); Iceberg's is spelled out at each use.
        Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors = new HashMap<>();
        commitTasks.forEach(task -> handleTask(task, icebergTable, rowDelta, writtenFiles, referencedDataFilesBuilder, addedDeletionVectors));
        Set<String> referencedDataFiles = referencedDataFilesBuilder.build();

        rowDelta.validateDataFilesExist(referencedDataFiles);
        if (this.transactionContext.getIsolationLevel() == SERIALIZABLE) {
            rowDelta.validateNoConflictingDataFiles();
        }

        // V3: replace any prior DV for a re-mutated data file with the merged DV the worker just
        // wrote. The DV map rides on the (inner) insert handle for the UPDATE/MERGE path; other
        // write paths carry no DVs (empty map). No-op for V2 position deletes.
        Map<String, DeleteFile> existingDeletionVectors = writableTableHandle instanceof IcebergInsertTableHandle
                ? ((IcebergInsertTableHandle) writableTableHandle).getExistingDeletionVectors()
                : ImmutableMap.of();
        replaceDeletionVectors(rowDelta, boundReadSnapshotId, existingDeletionVectors, addedDeletionVectors, icebergTable.specs());

        // Ensure a row that is updated by this commit was not deleted by a separate commit
        if (operationType == UPDATE_BEFORE || operationType == UPDATE_AFTER) {
            rowDelta.validateDeletedFiles();
            rowDelta.validateNoConflictingDeleteFiles();
        }

        try {
            rowDelta.set(PRESTO_QUERY_ID, session.getQueryId());
            rowDelta.commit();
        }
        catch (ValidationException e) {
            log.error(e, "ValidationException in finishWrite");
            throw new PrestoException(ICEBERG_COMMIT_ERROR, "Failed to commit Iceberg update to table: " + writableTableHandle.getTableName(), e);
        }

        return Optional.of(new HiveOutputMetadata(new HiveOutputInfo(commitTasks.stream()
                .map(CommitTaskData::getPath)
                .collect(toImmutableList()), icebergTable.location())));
    }

    private void handleInsertTask(CommitTaskData task, Table icebergTable, AppendFiles appendFiles, ImmutableSet.Builder<String> writtenFiles)
    {
        PartitionSpec partitionSpec = icebergTable.specs().get(task.getPartitionSpecId());
        Type[] partitionColumnTypes = partitionSpec.fields().stream()
                .map(field -> field.transform().getResultType(icebergTable.schema().findType(field.sourceId())))
                .toArray(Type[]::new);
        handleFinishData(task, icebergTable, partitionSpec, partitionColumnTypes, appendFiles::appendFile, writtenFiles);
    }

    private void handleTask(
            CommitTaskData task,
            Table icebergTable,
            RowDelta rowDelta,
            ImmutableSet.Builder<String> writtenFiles,
            ImmutableSet.Builder<String> referencedDataFiles,
            Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors)
    {
        PartitionSpec partitionSpec = icebergTable.specs().get(task.getPartitionSpecId());
        Type[] partitionColumnTypes = partitionSpec.fields().stream()
                .map(field -> field.transform().getResultType(icebergTable.schema().findType(field.sourceId())))
                .toArray(Type[]::new);
        int formatVersion = opsFromTable(icebergTable).current().formatVersion();
        switch (task.getContent()) {
            case POSITION_DELETES:
                handleFinishPositionDeletes(task, partitionSpec, partitionColumnTypes, rowDelta, writtenFiles, referencedDataFiles, addedDeletionVectors, formatVersion);
                break;
            case DELETION_VECTOR:
                handleFinishDeletionVector(task, partitionSpec, partitionColumnTypes, rowDelta, writtenFiles, referencedDataFiles, addedDeletionVectors);
                break;
            case DATA:
                handleFinishData(task, icebergTable, partitionSpec, partitionColumnTypes, rowDelta::addRows, writtenFiles);
                break;
            default:
                throw new UnsupportedOperationException("Unsupported task content: " + task.getContent());
        }
    }

    private void handleFinishPositionDeletes(
            CommitTaskData task,
            PartitionSpec partitionSpec,
            Type[] partitionColumnTypes,
            RowDelta rowDelta,
            ImmutableSet.Builder<String> writtenFiles,
            ImmutableSet.Builder<String> referencedDataFiles,
            Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors,
            int formatVersion)
    {
        // V3 deletion-vector commits arrive here when the page sink reports
        // FileContent.POSITION_DELETES but populates the Puffin-only
        // contentOffset/contentSizeInBytes fields (CommitTaskData docstring).
        // V3 tables forbid Parquet position-delete files, so route those to the
        // PUFFIN/deletion-vector builder instead of the V2 Parquet builder.
        // Puffin coordinates on a pre-V3 table indicate a writer/planner bug: fail
        // loudly rather than building a Puffin entry the table cannot hold.
        if (hasPuffinCoordinates(task)) {
            verify(formatVersion >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS,
                    "Deletion-vector commit task for pre-V3 table (format version %s): %s", formatVersion, task.getPath());
            handleFinishDeletionVector(task, partitionSpec, partitionColumnTypes, rowDelta, writtenFiles, referencedDataFiles, addedDeletionVectors);
            return;
        }

        FileMetadata.Builder deleteBuilder = FileMetadata.deleteFileBuilder(partitionSpec)
                .withPath(task.getPath())
                .withFormat(task.getFileFormat().toIceberg())
                .ofPositionDeletes()
                .withFileSizeInBytes(task.getFileSizeInBytes())
                .withMetrics(task.getMetrics().metrics());

        if (!partitionSpec.fields().isEmpty()) {
            String partitionDataJson = task.getPartitionDataJson()
                    .orElseThrow(() -> new VerifyException("No partition data for partitioned table"));
            deleteBuilder.withPartition(PartitionData.fromJson(partitionDataJson, partitionColumnTypes));
        }

        rowDelta.addDeletes(deleteBuilder.build());
        writtenFiles.add(task.getPath());
        task.getReferencedDataFile().ifPresent(referencedDataFiles::add);
    }

    /**
     * Whether {@code task} carries Puffin blob coordinates, i.e. describes a deletion vector
     * rather than a Parquet position-delete file. A well-formed fragment sets both coordinates
     * together; exactly one set is malformed and fails loudly here rather than silently falling
     * through to the V2 Parquet builder (which would emit a corrupt position-delete file for a
     * V3 table) or reaching a per-field {@code orElseThrow} whose message does not say what
     * actually went wrong.
     */
    private static boolean hasPuffinCoordinates(CommitTaskData task)
    {
        verify(task.getContentOffset().isPresent() == task.getContentSizeInBytes().isPresent(),
                "Deletion-vector commit task must set both contentOffset and contentSizeInBytes, or neither: %s", task.getPath());
        return task.getContentOffset().isPresent();
    }

    /**
     * Builds the PUFFIN-format position-delete entry for one V3 deletion-vector commit fragment:
     * referencedDataFile plus the Puffin blob offset/size the worker wrote. Shared by the
     * DELETE path ({@code finishDeleteWithOutput}) and the UPDATE/MERGE path
     * ({@link #handleFinishDeletionVector}) so the two cannot drift.
     *
     * <p>Absent coordinates mean the Java page sink handled the write (it emits Parquet position
     * deletes), which V3 forbids; report the actionable native-only error.
     */
    @VisibleForTesting
    static org.apache.iceberg.DeleteFile buildDeletionVectorEntry(CommitTaskData task, PartitionSpec partitionSpec, Type[] partitionColumnTypes)
    {
        if (!hasPuffinCoordinates(task)) {
            throw v3DeletionVectorNativeOnly();
        }
        String referencedDataFile = task.getReferencedDataFile()
                .orElseThrow(() -> new VerifyException("Deletion-vector commit task missing referencedDataFile"));

        FileMetadata.Builder deleteBuilder = FileMetadata.deleteFileBuilder(partitionSpec)
                .withPath(task.getPath())
                .withFileSizeInBytes(task.getFileSizeInBytes())
                .ofPositionDeletes()
                .withFormat(FileFormat.PUFFIN)
                .withReferencedDataFile(referencedDataFile)
                .withContentOffset(task.getContentOffset().get())
                .withContentSizeInBytes(task.getContentSizeInBytes().get())
                .withMetrics(task.getMetrics().metrics());

        if (!partitionSpec.fields().isEmpty()) {
            String partitionDataJson = task.getPartitionDataJson()
                    .orElseThrow(() -> new VerifyException("No partition data for partitioned table"));
            deleteBuilder.withPartition(PartitionData.fromJson(partitionDataJson, partitionColumnTypes));
        }
        return deleteBuilder.build();
    }

    /**
     * Retains the DV just added for {@code referencedDataFile} so the prior DV for the same data
     * file can be reconstructed with a matching spec and partition; see
     * {@link #replaceDeletionVectors}.
     *
     * <p>One commit can add more than one DV for the same data file: the Velox sink keeps one DV
     * writer per data file within a task, but nothing partitions delete rows by data file across
     * tasks (for example a DELETE planned as a partitioned join), and {@code IcebergSplitSource}
     * splits data files larger than the target split size. Each such DV is seeded from the same
     * prior DV, so all of them share its spec and partition and any one of them can reconstruct
     * it; the first is kept. Iceberg then merges the DVs added for one data file into a single DV
     * when it commits the row delta ({@code MergingSnapshotProducer.mergeDVs}), which keeps the
     * one-DV-per-data-file invariant without the connector having to reject the commit.
     */
    @VisibleForTesting
    static void recordAddedDeletionVector(
            Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors,
            String referencedDataFile,
            org.apache.iceberg.DeleteFile addedDeletionVector)
    {
        addedDeletionVectors.putIfAbsent(deletionVectorKey(referencedDataFile), addedDeletionVector);
    }

    /**
     * V3 deletion-vector commit handler for the UPDATE/MERGE path, reached via the
     * POSITION_DELETES -> deletion-vector routing in {@link #handleFinishPositionDeletes}.
     */
    private void handleFinishDeletionVector(
            CommitTaskData task,
            PartitionSpec partitionSpec,
            Type[] partitionColumnTypes,
            RowDelta rowDelta,
            ImmutableSet.Builder<String> writtenFiles,
            ImmutableSet.Builder<String> referencedDataFiles,
            Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors)
    {
        org.apache.iceberg.DeleteFile addedDeletionVector = buildDeletionVectorEntry(task, partitionSpec, partitionColumnTypes);
        String referencedDataFile = addedDeletionVector.referencedDataFile();
        rowDelta.addDeletes(addedDeletionVector);
        writtenFiles.add(task.getPath());
        referencedDataFiles.add(referencedDataFile);
        recordAddedDeletionVector(addedDeletionVectors, referencedDataFile, addedDeletionVector);
    }

    /**
     * V3 row-level mutations must be committed as Puffin deletion vectors, whose blob coordinates
     * ({@code contentOffset} / {@code contentSizeInBytes}) are produced only by the native
     * (Prestissimo) worker. The Java page sink instead emits Parquet position deletes with those
     * coordinates unset, which V3 tables forbid. Surface a clear, actionable error in that case
     * rather than a low-level verify failure or a corrupt-commit attempt.
     */
    private static PrestoException v3DeletionVectorNativeOnly()
    {
        return new PrestoException(NOT_SUPPORTED,
                "Iceberg V3 deletion-vector writes (DELETE, UPDATE, MERGE) require the native (Prestissimo) worker. " +
                        "The Java worker cannot produce Puffin deletion vectors.");
    }

    private void handleFinishData(
            CommitTaskData task,
            Table icebergTable,
            PartitionSpec partitionSpec,
            Type[] partitionColumnTypes,
            Consumer<DataFile> dataFileConsumer,
            ImmutableSet.Builder<String> writtenFiles)
    {
        DataFiles.Builder builder = DataFiles.builder(partitionSpec)
                .withPath(task.getPath())
                .withFormat(task.getFileFormat().toIceberg())
                .withFileSizeInBytes(task.getFileSizeInBytes())
                .withMetrics(task.getMetrics().metrics());

        if (!icebergTable.spec().fields().isEmpty()) {
            String partitionDataJson = task.getPartitionDataJson()
                    .orElseThrow(() -> new VerifyException("No partition data for partitioned table"));
            builder.withPartition(PartitionData.fromJson(partitionDataJson, partitionColumnTypes));
        }
        dataFileConsumer.accept(builder.build());
        writtenFiles.add(task.getPath());
    }

    @Override
    public Optional<ColumnHandle> getDeleteRowIdColumn(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        // Loads the table only for the format version; the load is transaction-cached
        // (IcebergTransactionContext), and the handle carries no version field, so there
        // is no cheaper source for this analysis-time check.
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        if (opsFromTable(icebergTable).current().formatVersion() >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS) {
            // A V3 DELETE is committed as a Puffin deletion vector, which the native worker writes
            // through the same reader/writer path as MERGE. That path requires the row id to be the
            // 4-field ROW<file_path, pos, spec_id, partition>; a bare row position fails in the
            // Velox sink with "IcebergDeletionVectorSink expects a two-column (file_path, pos)
            // input or a ROW<file_path, pos, ...> row-id column". Return the merge target row id so
            // DELETE and MERGE agree. The deletion-vector sink reads only fields 0 and 1.
            return Optional.of(getMergeTargetTableRowIdColumnHandle(session, tableHandle));
        }
        return Optional.of(IcebergColumnHandle.create(ROW_POSITION, typeManager, REGULAR));
    }

    /**
     * Return the row change paradigm supported by the connector on the table.
     */
    @Override
    public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return DELETE_ROW_AND_INSERT_ROW;
    }

    @Override
    public ColumnHandle getMergeTargetTableRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        Types.StructType type = Types.StructType.of(ImmutableList.<NestedField>builder()
                .add(MetadataColumns.FILE_PATH)
                .add(ROW_POSITION)
                .add(SPEC_ID)
                .add(NestedField.required(MERGE_PARTITION_DATA.getId(), MERGE_PARTITION_DATA.getColumnName(), StringType.get()))
                .build());

        NestedField field = NestedField.required(MERGE_TARGET_ROW_ID_DATA.getId(), MERGE_TARGET_ROW_ID_DATA.getColumnName(), type);
        return IcebergColumnHandle.create(field, typeManager, SYNTHESIZED);
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        shouldRunInAutoCommitTransaction("MERGE INTO");
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have data merged");
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());
        validateBranchExists(icebergTableHandle, icebergTable);
        int formatVersion = ((BaseTable) icebergTable).operations().current().formatVersion();

        // V3 tables use deletion vectors natively and do not require an explicit
        // write.update.mode='merge-on-read' table property. An explicit copy-on-write-style
        // setting on V3 is likewise ignored: the spec defines no other V3 delete path.
        if (formatVersion < MIN_FORMAT_VERSION_FOR_DELETE) {
            throw new PrestoException(ICEBERG_INVALID_FORMAT_VERSION,
                    format("Iceberg table updates require at least format version %d", MIN_FORMAT_VERSION_FOR_DELETE));
        }
        if (formatVersion < MIN_FORMAT_VERSION_FOR_DELETION_VECTORS &&
                !Optional.ofNullable(icebergTable.properties().get(TableProperties.UPDATE_MODE))
                        .map(mode -> mode.equals(MERGE_ON_READ.modeName()))
                        .orElse(false)) {
            throw new PrestoException(ICEBERG_INVALID_FORMAT_VERSION,
                    "Iceberg table updates require update mode to be merge-on-read");
        }
        validateTableMode(session, icebergTable);

        // Capture existing DVs (V3 only) so UPDATE/MERGE seeds (worker) and replaces (commit) a
        // data file's prior DV; empty for V2 tables and first-time mutations. Carried on the
        // inner insert handle so both the Prestissimo bridge (reads the inner insert handle) and
        // finishWrite (receives the inner insert handle) can reach it.
        Map<String, DeleteFile> existingDeletionVectors = formatVersion >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS
                ? enumerateExistingDeletionVectors(icebergTable, icebergTableHandle.getIcebergTableName().getSnapshotId())
                : ImmutableMap.of();
        IcebergWriteLocation writeLocation = getWriteLocation(session, icebergTable);

        IcebergInsertTableHandle insertHandle = IcebergInsertTableHandle.forMergeOnRead(
                icebergTableHandle.getSchemaName(),
                icebergTableHandle.getIcebergTableName(),
                toPrestoSchema(icebergTable.schema(), typeManager),
                toPrestoPartitionSpec(icebergTable.spec(), typeManager),
                getColumnsForWrite(icebergTable.schema(), icebergTable.spec(), typeManager),
                writeLocation.getLocation(),
                writeLocation.isIncludePartitionPaths(),
                getFileFormat(icebergTable),
                getCompressionCodec(session),
                writeLocation.getStorageProperties(),
                getSupportedSortFields(icebergTable.schema(), icebergTable.sortOrder()),
                Optional.empty(),
                existingDeletionVectors);

        Map<Integer, PrestoIcebergPartitionSpec> partitionSpecs = transformValues(icebergTable.specs(), partitionSpec -> toPrestoPartitionSpec(partitionSpec, typeManager));

        return new IcebergMergeTableHandle(icebergTableHandle, insertHandle, partitionSpecs);
    }

    @Override
    public void finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle tableHandle,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        IcebergWritableTableHandle insertTableHandle =
                ((IcebergMergeTableHandle) tableHandle).getInsertTableHandle();

        finishWrite(session,
                new SchemaTableName(insertTableHandle.getSchemaName(), insertTableHandle.getTableName().getTableName()),
                insertTableHandle, fragments, UPDATE_AFTER, Optional.empty());
    }

    @Override
    public boolean isLegacyGetLayoutSupported(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;

        return !isPushdownFilterEnabled(session) || icebergTableHandle.getIcebergTableName().getTableType() == CHANGELOG;
    }

    private ColumnMetadata getColumnMetadata(ConnectorSession session, Table table, String columnName)
    {
        Map<String, List<String>> partitionFields = getPartitionFields(table.spec(), ALL);
        DerivedColumnSpecList derivedColumnSpecList = IcebergUtil.getDerivedColumnSpec(table);
        List<DerivedColumnSpec> derivedColumnSpec = derivedColumnSpecList.getDerivedColumnSpecs().stream()
                .filter(spec -> spec.getDerivedColumnName().equals(columnName)).collect(toImmutableList());
        checkInvalidDerivedColumnSpec(derivedColumnSpec.size() <= 1, "duplicate derived column spec entry found for column %s in table %s",
                columnName, table.name());
        NestedField column = table.schema().findField(columnName);
        verifyNotNull(column, "Column name: %s not found in table : %s", columnName, table.name());
        return ColumnMetadata.builder()
                .setName(normalizeIdentifier(session, column.name()))
                .setType(toPrestoType(column.type(), typeManager))
                .setNullable(column.isOptional())
                .setComment(column.doc())
                .setHidden(false)
                .setExtraInfo(partitionFields.containsKey(column.name()) ?
                        columnExtraInfo(partitionFields.get(column.name())) :
                        null)
                .setDerivedColumnSpec(derivedColumnSpec.stream().findAny())
                .build();
    }

    protected List<ColumnMetadata> getColumnMetadata(ConnectorSession session, Table table)
    {
        return getColumnMetadata(session, table, table.schema());
    }

    protected List<ColumnMetadata> getColumnMetadata(ConnectorSession session, Table table, Schema schema)
    {
        Map<String, List<String>> partitionFields = getPartitionFields(table.spec(), ALL);
        DerivedColumnSpecList derivedColumnSpecList = IcebergUtil.getDerivedColumnSpec(table);
        List<String> derivedColumnNames = derivedColumnSpecList.getDerivedColumnSpecs().stream().map(DerivedColumnSpec::getDerivedColumnName).collect(toImmutableList());
        checkInvalidDerivedColumnSpec(derivedColumnNames.stream().collect(toImmutableSet()).size() == derivedColumnNames.size(),
                "duplicate derived column spec entry found for columns in table %s", table.name());
        Map<String, DerivedColumnSpec> derivedColumnSpecMap =
                derivedColumnSpecList.getDerivedColumnSpecs().stream()
                        .collect(toImmutableMap(DerivedColumnSpec::getDerivedColumnName, derivedColumnSpec -> derivedColumnSpec));
        return schema.columns().stream()
                .map(column -> ColumnMetadata.builder()
                        .setName(normalizeIdentifier(session, column.name()))
                        .setType(toPrestoType(column.type(), typeManager))
                        .setNullable(column.isOptional())
                        .setComment(column.doc())
                        .setHidden(false)
                        .setExtraInfo(partitionFields.containsKey(column.name()) ?
                                columnExtraInfo(partitionFields.get(column.name())) :
                                null)
                        .setDerivedColumnSpec(Optional.ofNullable(derivedColumnSpecMap.get(normalizeIdentifier(session, column.name()))))
                        .setProperties(writeDefaultProperties(column))
                        .build())
                .collect(toImmutableList());
    }

    /**
     * The planner reads this to know which omitted INSERT columns the page sink fills with a default.
     */
    private Map<String, Object> writeDefaultProperties(NestedField column)
    {
        if (column.writeDefault() == null) {
            return ImmutableMap.of();
        }
        return ImmutableMap.of(DEFAULT_VALUE_PROPERTY, getNativeValue(toPrestoType(column.type(), typeManager), column.writeDefault()));
    }

    protected List<ColumnMetadata> getColumnMetadata(ConnectorSession session, View view)
    {
        return view.schema().columns().stream()
                .map(column -> ColumnMetadata.builder()
                        .setName(normalizeIdentifier(session, column.name()))
                        .setType(toPrestoType(column.type(), typeManager))
                        .setComment(column.doc())
                        .setHidden(false)
                        .build())
                .collect(toImmutableList());
    }

    private static String columnExtraInfo(List<String> partitionTransforms)
    {
        if (partitionTransforms.size() == 1 && partitionTransforms.get(0).equals("identity")) {
            return "partition key";
        }

        return "partition by " + partitionTransforms.stream().collect(Collectors.joining(", "));
    }

    protected ImmutableMap<String, Object> createMetadataProperties(Table icebergTable, ConnectorSession session)
    {
        ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
        properties.put(TableProperties.DEFAULT_FILE_FORMAT, getFileFormat(icebergTable));

        int formatVersion = opsFromTable(icebergTable).current().formatVersion();
        properties.put(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));

        if (!icebergTable.spec().fields().isEmpty()) {
            properties.put(PARTITIONING_PROPERTY, toPartitionFields(icebergTable.spec()));
        }

        if (!icebergTable.location().isEmpty()) {
            properties.put(LOCATION_PROPERTY, icebergTable.location());
        }

        String writeDataLocation = icebergTable.properties().get(WRITE_DATA_LOCATION);
        if (!isNullOrEmpty(writeDataLocation)) {
            properties.put(WRITE_DATA_LOCATION, writeDataLocation);
        }
        properties.put(TableProperties.DELETE_MODE, IcebergUtil.getDeleteMode(icebergTable));
        properties.put(TableProperties.UPDATE_MODE, IcebergUtil.getUpdateMode(icebergTable));
        properties.put(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, IcebergUtil.getMetadataPreviousVersionsMax(icebergTable));
        properties.put(TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, IcebergUtil.isMetadataDeleteAfterCommit(icebergTable));
        properties.put(TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS, IcebergUtil.getMetricsMaxInferredColumn(icebergTable));
        properties.put(TableProperties.SPLIT_SIZE, IcebergUtil.getSplitSize(icebergTable));
        DerivedColumnSpecList derivedColumnSpecList = IcebergUtil.getDerivedColumnSpec(icebergTable);
        if (!derivedColumnSpecList.getDerivedColumnSpecs().isEmpty()) {
            properties.put(DERIVED_COLUMN_EXPRESSION_SPEC, derivedColumnSpecList);
        }
        SortOrder sortOrder = icebergTable.sortOrder();
        // TODO: Support sort column transforms (https://github.com/prestodb/presto/issues/24250)
        if (sortOrder != null && sortOrder.isSorted()) {
            List<String> nonIdentityColumns = getNonIdentityColumns(sortOrder);
            if (!nonIdentityColumns.isEmpty()) {
                session.getWarningCollector().add(new PrestoWarning(SORT_COLUMN_TRANSFORM_NOT_SUPPORTED_WARNING, format("Iceberg table sort order has sort fields of %s which are not currently supported by Presto", nonIdentityColumns)));
            }
            List<String> sortColumnNames = toSortFields(sortOrder);
            properties.put(SORTED_BY_PROPERTY, sortColumnNames);
        }
        return properties.build();
    }

    protected ImmutableMap<String, Object> createViewMetadataProperties(View view)
    {
        ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
        if (view.properties() != null) {
            view.properties().entrySet().stream()
                    .forEach(entry -> properties.put(entry.getKey(), entry.getValue()));
        }
        return properties.build();
    }

    public static Schema toIcebergSchema(List<ColumnMetadata> columns)
    {
        List<NestedField> icebergColumns = new ArrayList<>();
        for (ColumnMetadata column : columns) {
            if (!column.isHidden()) {
                int index = icebergColumns.size();
                Type type = toIcebergType(column.getType());
                NestedField field = column.isNullable()
                        ? NestedField.optional(index, column.getName(), type, column.getComment().orElse(null))
                        : NestedField.required(index, column.getName(), type, column.getComment().orElse(null));
                icebergColumns.add(field);
            }
        }
        Type icebergSchema = Types.StructType.of(icebergColumns);
        AtomicInteger nextFieldId = new AtomicInteger(1);
        icebergSchema = TypeUtil.assignFreshIds(icebergSchema, nextFieldId::getAndIncrement);
        return new Schema(icebergSchema.asStructType().fields());
    }

    @Override
    public ConnectorTableHandle getTableHandleForStatisticsCollection(ConnectorSession session, SchemaTableName tableName, Map<String, Object> analyzeProperties)
    {
        return getTableHandle(session, tableName);
    }

    @Override
    public TableStatisticsMetadata getStatisticsCollectionMetadata(ConnectorSession session, ConnectorTableMetadata tableMetadata)
    {
        Table table = getIcebergTable(session, tableMetadata.getTable());
        Function<String, MetricsMode> metricsModes = getColumnMetricsModes(session, table);
        Set<ColumnStatisticMetadata> columnStatistics = tableMetadata.getColumns().stream()
                .filter(column -> !column.isHidden() && metricsModes.apply(column.getName()) != None.get())
                .flatMap(meta -> getSupportedColumnStatistics(session, meta.getName(), meta.getType()).stream())
                .collect(toImmutableSet());

        Set<TableStatisticType> tableStatistics = ImmutableSet.of(ROW_COUNT);
        return new TableStatisticsMetadata(columnStatistics, tableStatistics, Collections.emptyList());
    }

    @Override
    public ConnectorTableHandle beginStatisticsCollection(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        shouldRunInAutoCommitTransaction("ANALYZE");
        return tableHandle;
    }

    @Override
    public void finishStatisticsCollection(ConnectorSession session, ConnectorTableHandle tableHandle, Collection<ComputedStatistics> computedStatistics)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());
        TableStatisticsMaker.writeTableStatistics(nodeVersion, typeManager, icebergTableHandle, icebergTable, session, computedStatistics);
    }

    public ConnectorCommitHandle commit()
    {
        transactionContext.commit();
        return EmptyConnectorCommitHandle.INSTANCE;
    }

    public void rollback()
    {
        transactionContext.rollback();
    }

    @Override
    public void dropBranch(ConnectorSession session, ConnectorTableHandle tableHandle, String branchName, boolean branchExists)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have branch dropped");
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());
        if (icebergTable.refs().containsKey(branchName) && icebergTable.refs().get(branchName).isBranch()) {
            icebergTable.manageSnapshots().removeBranch(branchName).commit();
        }
        else {
            if (!branchExists) {
                throw new PrestoException(NOT_FOUND, format("Branch %s doesn't exist in table %s", branchName, icebergTableHandle.getSchemaTableName().getTableName()));
            }
        }
    }

    @Override
    public void createBranch(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            String branchName,
            boolean replace,
            boolean ifNotExists,
            Optional<ConnectorTableVersion> tableVersion,
            Optional<Long> retainDays,
            Optional<Integer> minSnapshotsToKeep,
            Optional<Long> maxSnapshotAgeDays)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have branch created");
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());

        boolean branchExists = icebergTable.refs().containsKey(branchName);
        if (ifNotExists && branchExists) {
            return;
        }
        Optional<Long> targetSnapshotId = tableVersion
                .map(version -> getSnapshotIdForTableVersion(icebergTable, version))
                .or(() -> Optional.ofNullable(icebergTable.currentSnapshot()).map(Snapshot::snapshotId));
        ManageSnapshots manageSnapshots = icebergTable.manageSnapshots();
        if (replace && branchExists) {
            targetSnapshotId.ifPresent(snapshotId -> {
                verifyNoNullValuesInRequiredColumns(icebergTable, icebergTableHandle.getSchemaTableName(), branchName, snapshotId);
                manageSnapshots.replaceBranch(branchName, snapshotId);
            });
        }
        else if (!branchExists) {
            if (targetSnapshotId.isPresent()) {
                verifyNoNullValuesInRequiredColumns(icebergTable, icebergTableHandle.getSchemaTableName(), branchName, targetSnapshotId.get());
                manageSnapshots.createBranch(branchName, targetSnapshotId.get());
            }
            else {
                manageSnapshots.createBranch(branchName);
            }
        }
        else {
            throw new PrestoException(ALREADY_EXISTS, format("Branch %s already exists in table %s", branchName, icebergTableHandle.getSchemaTableName().getTableName()));
        }
        // Apply retention policies if specified
        retainDays.ifPresent(retainDs -> manageSnapshots.setMaxRefAgeMs(branchName, ofDays(retainDs).toMillis()));
        minSnapshotsToKeep.ifPresent(minSnapshots -> manageSnapshots.setMinSnapshotsToKeep(branchName, minSnapshots));
        maxSnapshotAgeDays.ifPresent(maxAgeDays -> manageSnapshots.setMaxSnapshotAgeMs(branchName, ofDays(maxAgeDays).toMillis()));
        manageSnapshots.commit();
    }

    @Override
    public void createTag(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            String tagName,
            boolean replace,
            boolean ifNotExists,
            Optional<ConnectorTableVersion> tableVersion,
            Optional<Long> retainDays)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have tag created");
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());

        boolean tagExists = icebergTable.refs().containsKey(tagName);
        if (ifNotExists && tagExists) {
            return;
        }
        long targetSnapshotId = tableVersion.map(version -> getSnapshotIdForTableVersion(icebergTable, version))
                .orElseGet(() -> {
                    if (icebergTable.currentSnapshot() == null) {
                        throw new PrestoException(NOT_FOUND, format("Table %s has no current snapshot", icebergTableHandle.getSchemaTableName().getTableName()));
                    }
                    return icebergTable.currentSnapshot().snapshotId();
                });
        ManageSnapshots manageSnapshots = icebergTable.manageSnapshots();
        if (replace && tagExists) {
            manageSnapshots.replaceTag(tagName, targetSnapshotId);
        }
        else if (!tagExists) {
            manageSnapshots.createTag(tagName, targetSnapshotId);
        }
        else {
            throw new PrestoException(ALREADY_EXISTS, format("Tag %s already exists in table %s", tagName, icebergTableHandle.getSchemaTableName().getTableName()));
        }
        // Apply retention policies if specified
        retainDays.ifPresent(retainDs -> manageSnapshots.setMaxRefAgeMs(tagName, ofDays(retainDs).toMillis()));
        manageSnapshots.commit();
    }

    @Override
    public void dropTag(ConnectorSession session, ConnectorTableHandle tableHandle, String tagName, boolean tagExists)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have tag dropped");
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());
        if (icebergTable.refs().containsKey(tagName) && icebergTable.refs().get(tagName).isTag()) {
            icebergTable.manageSnapshots().removeTag(tagName).commit();
        }
        else {
            if (!tagExists) {
                throw new PrestoException(NOT_FOUND, format("Tag %s doesn't exist in table %s", tagName, icebergTableHandle.getSchemaTableName().getTableName()));
            }
        }
    }

    /**
     * All the logic lives in the position-aware overload below, which this delegates to with
     * {@link ColumnPosition.Last}. The engine only ever calls that overload, so a subclass that needs to
     * customize {@code addColumn} must override it; overriding only this three-argument form would leave the
     * subclass bypassed for every {@code ADD COLUMN} statement, positioned or not. Note that the
     * {@code ConnectorMetadata} default for the position-aware overload delegates back to this
     * three-argument form for {@code Last}, so a subclass must not reintroduce that direction of delegation.
     */
    @Override
    public final void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata column)
    {
        addColumn(session, tableHandle, column, new ColumnPosition.Last());
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata column, ColumnPosition position)
    {
        if (!column.isNullable() && !column.getDefaultValue().isPresent()) {
            throw new PrestoException(NOT_SUPPORTED, "This connector does not support add column with non null");
        }

        Type columnType = toIcebergType(column.getType());

        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have columns added");
        validateNoBranchSpecified(handle, "ADD COLUMN");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        validateUnknownColumnType(column.getName(), columnType, opsFromTable(icebergTable).current().formatVersion());
        // Reject a geospatial column the table could never be written with, rather than
        // accepting the schema change and failing every subsequent write
        validateGeospatialWrite(column.getName(), columnType, opsFromTable(icebergTable).current().formatVersion(), getFileFormat(icebergTable));
        UpdateSchema updateSchema = icebergTable.updateSchema();
        checkNotSupported(column.getDefaultValue().isEmpty() || column.getDerivedColumnSpec().isEmpty(),
                "A column can either have a 'default expression' or 'derived column definition' and not both.");
        if (column.getDefaultValue().isPresent()) {
            validateMinimumFormatVersion(icebergTable, 3, format("ADD COLUMN with DEFAULT values is only supported with Iceberg format version 3 or higher. " +
                    "Table '%s' is currently at format version %d. ", handle.getSchemaTableName(), opsFromTable(icebergTable).current().formatVersion()));
            Object defaultValue = column.getDefaultValue().get();
            Literal<?> defaultLiteral = convertToIcebergLiteral(defaultValue, columnType);
            updateSchema.addColumn(column.getName(), columnType, column.getComment().orElse(null), defaultLiteral);
        }
        else {
            updateSchema.addColumn(column.getName(), columnType, column.getComment().orElse(null));
        }
        // The move is staged on the same UpdateSchema as the add, so the column is added and positioned in a single commit
        applyColumnPosition(updateSchema, icebergTable.schema(), column.getName(), position);
        updateSchema.commit();
        if (column.getProperties().containsKey(PARTITIONING_PROPERTY)) {
            List<String> partitioningTransform = (List<String>) column.getProperties().get(PARTITIONING_PROPERTY);
            UpdatePartitionSpec updatePartitionSpec = icebergTable.updateSpec();
            for (String transform : partitioningTransform) {
                updatePartitionSpec = updatePartitionSpec.addField(getPartitionColumnName(column.getName(), transform),
                        getTransformTerm(column.getName(), transform));
            }
            updatePartitionSpec.commit();
        }
        if (column.getDerivedColumnSpec().isPresent()) {
            derivedColumnOperations(getIcebergTable(session, handle.getSchemaTableName()), Optional.empty(), column, DerivedColumnOperationType.ADD);
        }
    }

    /**
     * Stages the {@code FIRST | AFTER <column>} move for a newly added column on the given
     * {@link UpdateSchema}. {@link ColumnPosition.Last}, which is what an omitted clause resolves to,
     * is a no-op, because Iceberg appends by default.
     * {@code schema} is the table schema before the add, which is where an {@code AFTER} target must exist.
     */
    private static void applyColumnPosition(UpdateSchema updateSchema, Schema schema, String columnName, ColumnPosition position)
    {
        if (position instanceof ColumnPosition.Last) {
            return;
        }
        if (position instanceof ColumnPosition.First) {
            updateSchema.moveFirst(columnName);
            return;
        }
        if (position instanceof ColumnPosition.After) {
            String afterColumnName = ((ColumnPosition.After) position).getColumnName();
            // The engine lowercases the target name, while an Iceberg field keeps whatever case the table was
            // created with, so the lookup has to be case-insensitive to match the name SHOW COLUMNS reports.
            // Only the top-level columns are scanned, rather than using Schema.caseInsensitiveFindField: that
            // builds a lower-case index over the whole schema, which resolves dotted paths to nested fields
            // whose leaf name would be wrong here, and throws outright if any two fields anywhere in the table
            // differ only by case.
            //
            // A name that does not resolve is rejected here rather than passed to moveAfter, which would raise
            // an IllegalArgumentException for a name it cannot find. The engine already rejects a target that
            // is not a real column, so this is the guard for a caller that goes through the SPI directly.
            //
            // A dotted name (e.g. "struct_col.nested") is a valid nested-field path in Iceberg but not a valid
            // AFTER target: the AFTER clause positions a column among its siblings at the same nesting level,
            // so only a top-level column name is accepted here.
            if (afterColumnName.contains(".")) {
                throw new PrestoException(COLUMN_NOT_FOUND, format(
                        "Column '%s' does not exist as a top-level column. The AFTER clause requires a top-level column name, not a nested field path.",
                        afterColumnName));
            }
            updateSchema.moveAfter(columnName, findTopLevelColumn(schema, afterColumnName).name());
            return;
        }
        throw new PrestoException(NOT_SUPPORTED, "Unsupported column position: " + position);
    }

    /**
     * Resolves a column name the engine resolved against {@link #getColumnHandles} to the top-level schema
     * field it names.
     *
     * <p>The engine lowercases the name, while an Iceberg field keeps whatever case the table was created
     * with, so the lookup has to be case-insensitive to match the name SHOW COLUMNS reports. An exact match
     * wins over a case-insensitive one, so that a table whose top-level columns differ only by case resolves
     * deterministically rather than by whatever order the fields happen to be in. Only the top-level columns
     * are scanned, rather than using {@link Schema#caseInsensitiveFindField}: that builds a lower-case index
     * over the whole schema, which resolves dotted paths to nested fields whose leaf name would be wrong here,
     * and throws outright if any two fields anywhere in the table differ only by case.
     *
     * <p>{@link #getColumnHandles} also exposes the synthesized columns ($path, $row_id and the like) that are
     * not fields of the schema at all; rejecting an unresolvable name here keeps the failure a user error,
     * rather than the {@link IllegalArgumentException} that {@link UpdateSchema} would raise for a name it
     * cannot find.
     */
    private static NestedField findTopLevelColumn(Schema schema, String columnName)
    {
        return findTopLevelColumnIfPresent(schema, columnName)
                .orElseThrow(() -> new PrestoException(COLUMN_NOT_FOUND, format("Column '%s' does not exist", columnName)));
    }

    /**
     * Returns the Iceberg metrics mode for each engine column name of {@code table}.
     *
     * <p>{@link MetricsConfig} keys per-column modes by the exact Iceberg name, while the engine's column name is
     * the Iceberg name passed through {@link #normalizeIdentifier}. The name is therefore resolved to the
     * top-level field it came from: an exact match first, then the first field whose normalized name equals it.
     * Comparing normalized names, rather than {@link String#equalsIgnoreCase}, also matches names whose
     * lowercase form has a different length, such as one containing U+0130. A name that matches no field is
     * looked up as given, which only matches a lowercase per-column property and otherwise yields the default mode.
     */
    protected Function<String, MetricsMode> getColumnMetricsModes(ConnectorSession session, Table table)
    {
        return getColumnMetricsModes(table.schema(), MetricsConfig.forTable(table), name -> normalizeIdentifier(session, name));
    }

    @VisibleForTesting
    static Function<String, MetricsMode> getColumnMetricsModes(Schema schema, MetricsConfig metricsConfig, UnaryOperator<String> normalizeIdentifier)
    {
        Set<String> icebergNames = new HashSet<>();
        Map<String, String> icebergNamesByNormalizedName = new HashMap<>();
        for (NestedField column : schema.columns()) {
            icebergNames.add(column.name());
            icebergNamesByNormalizedName.putIfAbsent(normalizeIdentifier.apply(column.name()), column.name());
        }
        return columnName -> metricsConfig.columnMode(icebergNames.contains(columnName)
                ? columnName
                : icebergNamesByNormalizedName.getOrDefault(columnName, columnName));
    }

    private static Optional<NestedField> findTopLevelColumnIfPresent(Schema schema, String columnName)
    {
        return schema.columns().stream()
                .filter(field -> field.name().equals(columnName))
                .findFirst()
                .or(() -> schema.columns().stream()
                        .filter(field -> field.name().equalsIgnoreCase(columnName))
                        .findFirst());
    }

    @Override
    public void setColumnPosition(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle, ColumnPosition position)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have columns moved");
        validateNoBranchSpecified(handle, "SET COLUMN POSITION");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        Schema schema = icebergTable.schema();
        NestedField movedColumn = findTopLevelColumn(schema, ((IcebergColumnHandle) columnHandle).getName());
        // The move is resolved before an UpdateSchema is created, because one that is created and then not
        // committed leaves the connector's Iceberg transaction with an operation that never completed, which
        // fails the statement with an error about the transaction rather than about the column
        if (position instanceof ColumnPosition.First) {
            icebergTable.updateSchema().moveFirst(movedColumn.name()).commit();
            return;
        }
        if (position instanceof ColumnPosition.After) {
            String afterColumnName = findTopLevelColumn(schema, ((ColumnPosition.After) position).getColumnName()).name();
            icebergTable.updateSchema().moveAfter(movedColumn.name(), afterColumnName).commit();
            return;
        }
        // ALTER COLUMN has no position a connector can honor for free, unlike the omitted ADD COLUMN clause
        // that ColumnPosition.Last stands for, so anything else is a caller that ignored the SPI contract
        throw new PrestoException(NOT_SUPPORTED, "Unsupported column position: " + position);
    }

    @Override
    public void addField(ConnectorSession session, ConnectorTableHandle tableHandle, List<String> parentPath, String fieldName, com.facebook.presto.common.type.Type type, boolean ignoreExisting)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have fields added");
        validateNoBranchSpecified(handle, "ADD COLUMN");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());

        String parentName = String.join(".", parentPath);
        NestedField parentField = findNestedField(icebergTable.schema(), parentPath)
                .orElseThrow(() -> new PrestoException(COLUMN_NOT_FOUND,
                        format("Cannot find parent field '%s' in table '%s'", parentName, handle.getSchemaTableName())));

        if (!parentField.type().isStructType()) {
            throw new PrestoException(NOT_SUPPORTED,
                    format("Parent field '%s' in table '%s' is not a struct/ROW type", parentName, handle.getSchemaTableName()));
        }

        String canonicalParentName = icebergTable.schema().findColumnName(parentField.fieldId());

        Types.StructType parentStruct = parentField.type().asStructType();
        Optional<NestedField> existingField = findFieldInStruct(parentStruct, fieldName);
        if (existingField.isPresent()) {
            if (ignoreExisting) {
                return;
            }
            throw new PrestoException(ALREADY_EXISTS, format("Field '%s' already exists in '%s'", fieldName, canonicalParentName));
        }

        // Reject re-using a name that was previously used in this struct (dropped or renamed away).
        // Readers match nested fields by name, not field ID, so existing rows would return stale data.
        // Note: the guard relies on historical schemas being present in table metadata. If metadata
        // cleanup (such as expireSnapshots) removes old schema versions, the guard may miss previously
        // used names and the stale-read risk would reappear for those tables.
        // The root cause (name-based nested field matching in Parquet/ORC/Velox readers) is tracked
        // in https://github.com/prestodb/presto/issues/28705.
        boolean nameWasPreviouslyUsed = icebergTable.schemas().values().stream()
                .anyMatch(historicalSchema -> {
                    NestedField historicalParent = historicalSchema.findField(parentField.fieldId());
                    if (historicalParent == null || !historicalParent.type().isStructType()) {
                        return false;
                    }
                    return historicalParent.type().asStructType().fields().stream()
                            .anyMatch(child -> child.name().equalsIgnoreCase(fieldName));
                });
        if (nameWasPreviouslyUsed) {
            throw new PrestoException(NOT_SUPPORTED, format(
                    "Cannot add field '%s' to '%s': that name was previously used by another field " +
                            "(dropped or renamed). Re-using a name from a prior field is not supported " +
                            "because existing rows would return stale data for the new field.",
                    fieldName, canonicalParentName));
        }

        org.apache.iceberg.types.Type icebergType = toIcebergType(type);
        if (UnknownUtils.containsUnknownType(icebergType)) {
            throw new PrestoException(NOT_SUPPORTED, format(
                    "Unknown type nested inside a row, array, or map is not supported (field: '%s'). " +
                            "Use a top-level UNKNOWN column instead.",
                    fieldName));
        }
        try {
            icebergTable.updateSchema()
                    .addColumn(canonicalParentName, fieldName, icebergType)
                    .commit();
        }
        catch (RuntimeException e) {
            throw new PrestoException(ICEBERG_COMMIT_ERROR, "Failed to add field: " + firstNonNull(e.getMessage(), e), e);
        }
    }

    private static Optional<NestedField> findNestedField(Schema schema, List<String> path)
    {
        if (path.isEmpty()) {
            return Optional.empty();
        }
        Optional<NestedField> current = findFieldInStruct(schema.asStruct(), path.get(0));
        for (int i = 1; i < path.size() && current.isPresent(); i++) {
            if (!current.get().type().isStructType()) {
                return Optional.empty();
            }
            current = findFieldInStruct(current.get().type().asStructType(), path.get(i));
        }
        return current;
    }

    private static Optional<NestedField> findFieldInStruct(Types.StructType structType, String fieldName)
    {
        Optional<NestedField> exactMatch = structType.fields().stream()
                .filter(field -> field.name().equals(fieldName))
                .findFirst();
        if (exactMatch.isPresent()) {
            return exactMatch;
        }
        return structType.fields().stream()
                .filter(field -> field.name().equalsIgnoreCase(fieldName))
                .findFirst();
    }

    @Override
    public void setColumnDefault(ConnectorSession session, ConnectorTableHandle tableHandle, String columnName, Object defaultValue)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have column defaults set");
        validateNoBranchSpecified(handle, "SET COLUMN DEFAULT");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        ColumnMetadata columnMetadata = getColumnMetadata(session, icebergTable, columnName);
        checkNotSupported(columnMetadata.getDerivedColumnSpec().isEmpty(), "SET COLUMN DEFAULT is not supported on derived columns.");
        validateMinimumFormatVersion(icebergTable, 3, format("SET COLUMN DEFAULT is only supported with Iceberg format version 3 or higher. " +
                "Table '%s' is currently at format version %d.", handle.getSchemaTableName(), opsFromTable(icebergTable).current().formatVersion()));
        // Find the column in the schema
        Types.NestedField field = icebergTable.schema().findField(columnName);
        if (field == null) {
            throw new PrestoException(COLUMN_NOT_FOUND, format("Column '%s' does not exist in table '%s'", columnName, handle.getSchemaTableName()));
        }
        // Convert the default value to Iceberg literal
        Literal<?> defaultLiteral = convertToIcebergLiteral(defaultValue, field.type());
        // updateColumnDefault only updates the write-default value, preserving the existing initial-default
        icebergTable.updateSchema()
                .updateColumnDefault(columnName, defaultLiteral)
                .commit();
    }

    @Override
    public void dropField(ConnectorSession session, ConnectorTableHandle tableHandle, List<String> fieldPath, boolean ignoreNonExistent)
    {
        checkArgument(fieldPath.size() >= 2, "fieldPath must have at least 2 elements, got: %s", fieldPath);
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have fields dropped");
        validateNoBranchSpecified(handle, "DROP COLUMN");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());

        // Iceberg's deleteColumn() is case-sensitive; resolve the field first to get its canonical name.
        Optional<NestedField> resolvedField = resolveFieldToDrop(icebergTable.schema(), fieldPath, ignoreNonExistent, handle.getSchemaTableName());
        if (!resolvedField.isPresent()) {
            return;
        }
        NestedField field = resolvedField.get();
        String dottedPath = String.join(".", fieldPath);
        String canonicalPath = icebergTable.schema().findColumnName(field.fieldId());

        // Reject dropping a field referenced by any partition spec (current or historical).
        // Cover the field's own ID and all descendant IDs: a leaf partition field (sourceId)
        // inside a struct being dropped must also be rejected. See apache/iceberg#4563.
        Set<Integer> droppedFieldIds = ImmutableSet.<Integer>builder()
                .add(field.fieldId())
                .addAll(TypeUtil.getProjectedIds(field.type()))
                .build();
        boolean isPartitionField = icebergTable.specs().values().stream()
                .flatMap(spec -> spec.fields().stream())
                .anyMatch(partField -> droppedFieldIds.contains(partField.sourceId()));
        if (isPartitionField) {
            throw new PrestoException(NOT_SUPPORTED,
                    format("Cannot drop field '%s' which is used by a partition spec", dottedPath));
        }

        try {
            icebergTable.updateSchema().deleteColumn(canonicalPath).commit();
        }
        catch (RuntimeException e) {
            throw new PrestoException(ICEBERG_COMMIT_ERROR, "Failed to drop field: " + firstNonNull(e.getMessage(), e), e);
        }
    }

    /**
     * Resolves the field that {@code fieldPath} names, walking one level at a time from the root of the schema.
     * An exact name match is preferred, then a case-insensitive match among the siblings of that level only, so a
     * case collision elsewhere in the schema cannot affect the lookup (unlike {@link Schema#caseInsensitiveFindField}).
     * <p>
     * The path may pass through struct fields, list elements ({@code .element}) and map values ({@code .value}).
     * {@code element}, {@code key} and {@code value} are only treated as collection steps when the type being
     * traversed is a list or map; in a struct they are ordinary field names.
     *
     * @return the field to drop, or empty if it does not exist and {@code ignoreNonExistent} is set
     */
    @VisibleForTesting
    static Optional<NestedField> resolveFieldToDrop(Schema schema, List<String> fieldPath, boolean ignoreNonExistent, SchemaTableName tableName)
    {
        Type currentType = schema.asStruct();
        Types.StructType containingStruct = null;
        NestedField field = null;

        for (int i = 0; i < fieldPath.size(); i++) {
            String segment = fieldPath.get(i);
            boolean isLast = i == fieldPath.size() - 1;

            if (currentType.isStructType()) {
                Optional<NestedField> child = findFieldByName(currentType.asStructType(), segment, String.join(".", fieldPath.subList(0, i + 1)), tableName);
                if (!child.isPresent()) {
                    if (ignoreNonExistent) {
                        return Optional.empty();
                    }
                    if (isLast) {
                        throw new PrestoException(COLUMN_NOT_FOUND,
                                format("Field '%s' does not exist in table '%s'", String.join(".", fieldPath), tableName));
                    }
                    throw new PrestoException(COLUMN_NOT_FOUND,
                            format("Cannot find parent field '%s' in table '%s'", String.join(".", fieldPath.subList(0, i + 1)), tableName));
                }
                containingStruct = currentType.asStructType();
                field = child.get();
                currentType = field.type();
            }
            else if (currentType.isListType()) {
                if (!segment.equalsIgnoreCase("element")) {
                    throw notStructParent(fieldPath, i, tableName);
                }
                if (isLast) {
                    throw new PrestoException(NOT_SUPPORTED,
                            format("Cannot drop the element of list '%s' in table '%s'", String.join(".", fieldPath.subList(0, i)), tableName));
                }
                currentType = currentType.asListType().elementType();
            }
            else if (currentType.isMapType()) {
                if (segment.equalsIgnoreCase("key")) {
                    throw new PrestoException(NOT_SUPPORTED,
                            format("Cannot drop or traverse the key of map '%s' in table '%s'", String.join(".", fieldPath.subList(0, i)), tableName));
                }
                if (!segment.equalsIgnoreCase("value")) {
                    throw notStructParent(fieldPath, i, tableName);
                }
                if (isLast) {
                    throw new PrestoException(NOT_SUPPORTED,
                            format("Cannot drop the value of map '%s' in table '%s'", String.join(".", fieldPath.subList(0, i)), tableName));
                }
                currentType = currentType.asMapType().valueType();
            }
            else {
                throw notStructParent(fieldPath, i, tableName);
            }
        }

        // Reject dropping the only field of a nested struct: Presto's RowType requires at least one field.
        if (fieldPath.size() > 1 && containingStruct.fields().size() == 1) {
            String canonicalPath = schema.findColumnName(field.fieldId());
            int lastDot = canonicalPath.lastIndexOf('.');
            String canonicalParentPath = lastDot > 0 ? canonicalPath.substring(0, lastDot) : "";
            throw new PrestoException(NOT_SUPPORTED,
                    format("Cannot drop the only field '%s' in row type: %s", fieldPath.get(fieldPath.size() - 1), canonicalParentPath));
        }
        return Optional.of(field);
    }

    private static Optional<NestedField> findFieldByName(Types.StructType structType, String fieldName, String fieldPath, SchemaTableName tableName)
    {
        Optional<NestedField> exactMatch = structType.fields().stream()
                .filter(field -> field.name().equals(fieldName))
                .findFirst();
        if (exactMatch.isPresent()) {
            return exactMatch;
        }
        // Never guess between fields that differ only by case
        List<NestedField> caseInsensitiveMatches = structType.fields().stream()
                .filter(field -> field.name().equalsIgnoreCase(fieldName))
                .collect(toImmutableList());
        if (caseInsensitiveMatches.size() > 1) {
            throw new PrestoException(NOT_SUPPORTED,
                    format("Field '%s' in table '%s' is ambiguous: multiple fields match ignoring case", fieldPath, tableName));
        }
        return caseInsensitiveMatches.stream().findFirst();
    }

    private static PrestoException notStructParent(List<String> fieldPath, int segmentIndex, SchemaTableName tableName)
    {
        return new PrestoException(NOT_SUPPORTED,
                format("Parent field '%s' in table '%s' is not a struct/ROW type", String.join(".", fieldPath.subList(0, segmentIndex)), tableName));
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        IcebergColumnHandle handle = (IcebergColumnHandle) column;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have columns dropped");
        validateNoBranchSpecified(icebergTableHandle, "DROP COLUMN");
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());
        // Currently drop partition column used in any partition specs of a table would introduce some problems in Iceberg.
        // So we explicitly disallow dropping partition columns until Iceberg fix this problem.
        // See https://github.com/apache/iceberg/issues/4563
        boolean shouldNotDropPartitionColumn = icebergTable.specs().values().stream()
                .flatMap(partitionSpec -> partitionSpec.fields().stream())
                .anyMatch(field -> field.sourceId() == handle.getId());
        if (shouldNotDropPartitionColumn) {
            throw new PrestoException(NOT_SUPPORTED, "This connector does not support dropping columns which exist in any of the table's partition specs");
        }
        ColumnMetadata columnMetadata = getColumnMetadata(session, icebergTable, ((IcebergColumnHandle) column).getName());
        derivedColumnOperations(icebergTable, Optional.empty(), columnMetadata, DerivedColumnOperationType.DROP);
        icebergTable.updateSchema().deleteColumn(handle.getName()).commit();
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle source, String target)
    {
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;
        verify(icebergTableHandle.getIcebergTableName().getTableType() == DATA, "only the data table can have columns renamed");
        validateNoBranchSpecified(icebergTableHandle, "RENAME COLUMN");
        IcebergColumnHandle columnHandle = (IcebergColumnHandle) source;
        Table icebergTable = getIcebergTable(session, icebergTableHandle.getSchemaTableName());
        ColumnMetadata columnMetadataSource = getColumnMetadata(session, icebergTable, ((IcebergColumnHandle) source).getName());
        icebergTable.updateSchema().renameColumn(columnHandle.getName(), target).commit();
        icebergTable.spec().fields().stream()
                .filter(field -> field.sourceId() == columnHandle.getId())
                .forEach(field -> {
                    String transform = field.transform().toString();
                    icebergTable.updateSpec().renameField(field.name(), getPartitionColumnName(target, transform)).commit();
                });
        ColumnMetadata columnMetadataTarget = columnMetadataSource.toBuilder().setName(target).build();
        derivedColumnOperations(getIcebergTable(session, icebergTableHandle.getSchemaTableName()), Optional.of(columnMetadataSource), columnMetadataTarget, DerivedColumnOperationType.RENAME);
    }

    @Override
    public void renameField(ConnectorSession session, ConnectorTableHandle tableHandle, List<String> fieldPath, String target, boolean ignoreNonExistent)
    {
        checkArgument(fieldPath.size() >= 2, "fieldPath must have at least 2 elements, got: %s", fieldPath);
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have fields renamed");
        validateNoBranchSpecified(handle, "RENAME COLUMN");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());

        // renameColumn() is case-sensitive, so resolve the canonical name first
        Optional<ResolvedField> resolvedOpt = resolveFieldToRename(icebergTable.schema(), fieldPath, handle.getSchemaTableName(), ignoreNonExistent);
        if (!resolvedOpt.isPresent()) {
            return;
        }
        ResolvedField resolved = resolvedOpt.get();
        String dottedPath = String.join(".", fieldPath);
        String canonicalPath = icebergTable.schema().findColumnName(resolved.field.fieldId());

        boolean targetExists = resolved.containingStruct.fields().stream()
                .anyMatch(sibling -> sibling.fieldId() != resolved.field.fieldId() && sibling.name().equalsIgnoreCase(target));
        if (targetExists) {
            throw new PrestoException(ALREADY_EXISTS,
                    format("Cannot rename field '%s' to '%s' in table '%s': a field with that name already exists", dottedPath, target, handle.getSchemaTableName()));
        }

        try {
            icebergTable.updateSchema().renameColumn(canonicalPath, target).commit();
        }
        catch (RuntimeException e) {
            throw new PrestoException(ICEBERG_COMMIT_ERROR, "Failed to rename field: " + firstNonNull(e.getMessage(), e), e);
        }
    }

    /**
     * Resolves the struct field named by {@code fieldPath}, one struct level at a time. An exact match is
     * preferred, then a case-insensitive match among siblings at that level only, so a case collision
     * elsewhere cannot affect the lookup (unlike {@link Schema#caseInsensitiveFindField}).
     * Paths through a list or map are rejected.
     *
     * @param ignoreNonExistent when {@code true}, returns {@link Optional#empty()} instead of throwing
     *        {@code COLUMN_NOT_FOUND} if the field or a parent step does not exist
     */
    @VisibleForTesting
    static Optional<ResolvedField> resolveFieldToRename(Schema schema, List<String> fieldPath, SchemaTableName tableName, boolean ignoreNonExistent)
    {
        Types.StructType currentStruct = schema.asStruct();
        NestedField field = null;
        for (int i = 0; i < fieldPath.size(); i++) {
            String segment = fieldPath.get(i);
            String pathSoFar = String.join(".", fieldPath.subList(0, i + 1));
            Optional<NestedField> child = findFieldByName(currentStruct, segment, pathSoFar, tableName);
            if (!child.isPresent()) {
                if (ignoreNonExistent) {
                    return Optional.empty();
                }
                if (i == fieldPath.size() - 1) {
                    throw new PrestoException(COLUMN_NOT_FOUND,
                            format("Field '%s' does not exist in table '%s'", String.join(".", fieldPath), tableName));
                }
                throw new PrestoException(COLUMN_NOT_FOUND,
                        format("Cannot find parent field '%s' in table '%s'", pathSoFar, tableName));
            }
            field = child.get();
            if (i < fieldPath.size() - 1) {
                if (!field.type().isStructType()) {
                    throw new PrestoException(NOT_SUPPORTED,
                            format("Parent field '%s' in table '%s' is not a struct/ROW type", pathSoFar, tableName));
                }
                currentStruct = field.type().asStructType();
            }
        }
        return Optional.of(new ResolvedField(currentStruct, field));
    }

    @VisibleForTesting
    static final class ResolvedField
    {
        final Types.StructType containingStruct;
        final NestedField field;

        private ResolvedField(Types.StructType containingStruct, NestedField field)
        {
            this.containingStruct = containingStruct;
            this.field = field;
        }
    }

    @Override
    public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<String> insertColumnNames)
    {
        IcebergTableHandle table = (IcebergTableHandle) tableHandle;
        verify(table.getIcebergTableName().getTableType() == DATA, "only the data table can have data inserted");
        Table icebergTable = getIcebergTable(session, table.getSchemaTableName());
        validateTableMode(session, icebergTable);

        return beginIcebergTableInsert(session, table, icebergTable, insertColumnNames);
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        IcebergTableHandle table = (IcebergTableHandle) tableHandle;
        Table icebergTable = getIcebergTable(session, table.getSchemaTableName());
        Schema schema;
        if (table.getIcebergTableName().getTableType() == CHANGELOG) {
            schema = ChangelogUtil.changelogTableSchema(getRowTypeFromColumnMeta(getColumnMetadata(session, icebergTable)));
        }
        else {
            // The correct schema was already worked out and stored as tableSchemaJson in table.
            schema = table.getTableSchemaJson().map(SchemaParser::fromJson).orElseGet(icebergTable::schema);
        }

        ImmutableMap.Builder<String, ColumnHandle> columnHandles = ImmutableMap.builder();
        for (IcebergColumnHandle columnHandle : getColumns(schema, icebergTable.spec(), typeManager)) {
            columnHandles.put(columnHandle.getName(), columnHandle);
        }
        if (table.getIcebergTableName().getTableType() != CHANGELOG) {
            columnHandles.put(FILE_PATH.getColumnName(), PATH_COLUMN_HANDLE);
            columnHandles.put(DATA_SEQUENCE_NUMBER.getColumnName(), DATA_SEQUENCE_NUMBER_COLUMN_HANDLE);
            columnHandles.put(IS_DELETED.getColumnName(), IS_DELETED_COLUMN_HANDLE);
            columnHandles.put(DELETE_FILE_PATH.getColumnName(), DELETE_FILE_PATH_COLUMN_HANDLE);
            columnHandles.put(ROW_ID_COLUMN_HANDLE.getName(), ROW_ID_COLUMN_HANDLE);
            columnHandles.put(LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_HANDLE.getName(), LAST_UPDATED_SEQUENCE_NUMBER_COLUMN_HANDLE);
        }
        return columnHandles.build();
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle, Optional<ConnectorTableLayoutHandle> tableLayoutHandle, List<ColumnHandle> columnHandles, Constraint<ColumnHandle> constraint)
    {
        TableStatistics baseStatistics = calculateBaseTableStatistics(this, typeManager, session, statisticsFileCache, (IcebergTableHandle) tableHandle, tableLayoutHandle, columnHandles, constraint);
        return calculateStatisticsConsideringLayout(filterStatsCalculatorService, rowExpressionService, baseStatistics, session, tableLayoutHandle);
    }

    @Override
    public IcebergTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName)
    {
        return getTableHandle(session, tableName, Optional.empty());
    }

    @Override
    public IcebergTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> tableVersion)
    {
        IcebergTableName name = IcebergTableName.from(tableName.getTableName());
        verify(name.getTableType() == DATA || name.getTableType() == CHANGELOG || name.getTableType() == EQUALITY_DELETES, "Wrong table type: " + name.getTableType());

        if (!tableExists(session, tableName)) {
            // If table doesn't exist, check if it's a materialized view
            return getMaterializedView(session, tableName).map(definition -> {
                SchemaTableName storageTableName = new SchemaTableName(definition.getSchema(), definition.getTable());
                Table storageTable = getIcebergTable(session, storageTableName);

                // Time travel on the materialized view itself is not supported
                if (tableVersion.isPresent() || name.getSnapshotId().isPresent()) {
                    throw new PrestoException(NOT_SUPPORTED, "Time travel queries on materialized views are not supported");
                }

                return new IcebergTableHandle(
                        storageTableName.getSchemaName(),
                        new IcebergTableName(storageTableName.getTableName(), name.getTableType(), Optional.empty(), Optional.empty(), Optional.empty()),
                        name.getSnapshotId().isPresent(),
                        tryGetLocation(storageTable),
                        tryGetProperties(storageTable),
                        tryGetSchema(storageTable).map(SchemaParser::toJson),
                        Optional.empty(),
                        Optional.empty(),
                        getSortFields(storageTable),
                        ImmutableList.of(),
                        Optional.of(tableName));
            }).orElse(null); // null indicates table not found
        }

        SchemaTableName tableNameToLoad = new SchemaTableName(tableName.getSchemaName(), name.getTableName());
        Table table = getIcebergTable(session, tableNameToLoad);

        Optional<Long> tableSnapshotId = tableVersion
                .map(version -> {
                    long tableVersionSnapshotId = getSnapshotIdForTableVersion(table, version);
                    return Optional.of(tableVersionSnapshotId);
                })
                .orElseGet(() -> resolveSnapshotIdByName(table, name));

        // Validate unsupported v3 features (column defaults, encryption) before
        // proceeding
        if (table instanceof BaseTable) {
            validateTableForPresto((BaseTable) table, tableSnapshotId);
        }

        // Get Iceberg tables schema, properties, and location with missing
        // filesystem metadata will fail.
        // See https://github.com/prestodb/presto/pull/21181
        Optional<Schema> tableSchema = tryGetReadSchema(table, name, tableVersion, tableSnapshotId);
        Optional<String> tableSchemaJson = tableSchema.map(SchemaParser::toJson);

        return new IcebergTableHandle(
                tableNameToLoad.getSchemaName(),
                new IcebergTableName(tableNameToLoad.getTableName(), name.getTableType(), tableSnapshotId, name.getBranchName(), name.getChangelogEndSnapshot()),
                tableVersion.isPresent() || name.getSnapshotId().isPresent(),
                tryGetLocation(table),
                tryGetProperties(table),
                tableSchemaJson,
                Optional.empty(),
                Optional.empty(),
                getSortFields(table),
                ImmutableList.of(),
                Optional.empty());
    }

    @Override
    public Optional<SystemTable> getSystemTable(ConnectorSession session, SchemaTableName tableName)
    {
        IcebergTableName name = IcebergTableName.from(tableName.getTableName());
        if (name.getTableType() == DATA || name.getTableType() == CHANGELOG) {
            return Optional.empty();
        }
        SchemaTableName icebergTableName = new SchemaTableName(tableName.getSchemaName(), name.getTableName());
        if (!tableExists(session, icebergTableName)) {
            return Optional.empty();
        }

        Table icebergTable = getIcebergTable(session, icebergTableName);

        if (name.getSnapshotId().isPresent() && icebergTable.snapshot(name.getSnapshotId().get()) == null) {
            throw new PrestoException(ICEBERG_INVALID_SNAPSHOT_ID, format("Invalid snapshot [%s] for table: %s", name.getSnapshotId().get(), icebergTable));
        }

        return getIcebergSystemTable(tableName, icebergTable);
    }

    @Override
    public void truncateTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        shouldRunInAutoCommitTransaction("TRUNCATE TABLE");
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        removeScanFiles(handle, icebergTable, TupleDomain.all());
    }

    @Override
    public ConnectorDistributedProcedureHandle beginCallDistributedProcedure(
            ConnectorSession session,
            QualifiedObjectName procedureName,
            ConnectorTableLayoutHandle tableLayoutHandle,
            Object[] arguments)
    {
        IcebergTableHandle handle = ((IcebergTableLayoutHandle) tableLayoutHandle).getTable();
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());

        if (handle.isSnapshotSpecified()) {
            throw new PrestoException(NOT_SUPPORTED, "This connector do not allow table execute at specified snapshot");
        }

        BaseProcedure<?> procedure = procedureRegistry.resolve(
                new ConnectorId(procedureName.getCatalogName()),
                new SchemaTableName(
                        procedureName.getSchemaName(),
                        procedureName.getObjectName()));
        verify(procedure instanceof DistributedProcedure, "procedure must be DistributedProcedure");
        verify(procedureContext.compareAndSet(null, (IcebergCommonProcedureContext) ((DistributedProcedure) procedure).createContext(icebergTable, this, arguments)),
                "procedure context must not be present");
        return ((DistributedProcedure) procedure).begin(session, procedureContext.get(), tableLayoutHandle, arguments);
    }

    @Override
    public void finishCallDistributedProcedure(ConnectorSession session, ConnectorDistributedProcedureHandle procedureHandle, QualifiedObjectName procedureName, Collection<Slice> fragments)
    {
        BaseProcedure<?> procedure = procedureRegistry.resolve(
                new ConnectorId(procedureName.getCatalogName()),
                new SchemaTableName(
                        procedureName.getSchemaName(),
                        procedureName.getObjectName()));
        verify(procedure instanceof DistributedProcedure, "procedure must be DistributedProcedure");
        verify(procedureContext.get() != null, "procedure context must be present");
        ((DistributedProcedure) procedure).finish(session, procedureContext.get(), procedureHandle, fragments);
        procedureContext.set(null);
    }

    @Override
    public ConnectorDeleteTableHandle beginDelete(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());

        if (handle.isSnapshotSpecified()) {
            throw new PrestoException(NOT_SUPPORTED, "This connector do not allow delete data at specified snapshot");
        }
        validateBranchExists(handle, icebergTable);

        int formatVersion = opsFromTable(icebergTable).current().formatVersion();
        if (formatVersion < MIN_FORMAT_VERSION_FOR_DELETE) {
            throw new PrestoException(NOT_SUPPORTED, format("This connector only supports delete where one or more partitions are deleted entirely for table versions older than %d", MIN_FORMAT_VERSION_FOR_DELETE));
        }
        // V3 tables use deletion vectors natively; write.delete.mode defaults to copy-on-write
        // in the Iceberg spec but V3 always supports row-level deletes via DV files, so only
        // reject copy-on-write for pre-V3 tables. An explicit copy-on-write setting on V3 is
        // likewise ignored: the spec defines no other V3 delete path.
        if (formatVersion < MIN_FORMAT_VERSION_FOR_DELETION_VECTORS && getDeleteMode(icebergTable) == RowLevelOperationMode.COPY_ON_WRITE) {
            throw new PrestoException(NOT_SUPPORTED, "This connector only supports delete where one or more partitions are deleted entirely. To enable row level deletions, change the write.delete.mode table property to `merge-on-read`.");
        }
        validateTableMode(session, icebergTable);

        // Surface a typed DELETE handle the Prestissimo bridge recognises. V2 tables use
        // Parquet position deletes; V3 tables use one deletion vector (Puffin) per data file.
        FileContent fileContent = formatVersion >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS
                ? FileContent.DELETION_VECTOR
                : FileContent.POSITION_DELETES;

        // V3 tables use one deletion vector per data file. Capture the DVs that already exist
        // in the snapshot this mutation reads from so the worker can seed the new DV (union of
        // positions) and the commit can replace the old one; V2 position-delete paths are
        // unaffected.
        Map<String, DeleteFile> existingDeletionVectors = formatVersion >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS
                ? enumerateExistingDeletionVectors(icebergTable, handle.getIcebergTableName().getSnapshotId())
                : ImmutableMap.of();
        IcebergWriteLocation writeLocation = getWriteLocation(session, icebergTable);

        return new IcebergDeleteTableHandle(
                handle.getSchemaName(),
                handle.getIcebergTableName(),
                toPrestoSchema(icebergTable.schema(), typeManager),
                toPrestoPartitionSpec(icebergTable.spec(), typeManager),
                getColumns(icebergTable.schema(), icebergTable.spec(), typeManager),
                writeLocation.getLocation(),
                writeLocation.isIncludePartitionPaths(),
                getFileFormat(icebergTable),
                getCompressionCodec(session),
                writeLocation.getStorageProperties(),
                getSupportedSortFields(icebergTable.schema(), icebergTable.sortOrder()),
                Optional.empty(),
                fileContent,
                existingDeletionVectors);
    }

    /**
     * Enumerates the deletion vectors that already exist in {@code readSnapshotId}, keyed by the
     * data file each DV references. V3 DELETE/UPDATE/MERGE uses this to seed and replace a data
     * file's prior DV so the one-DV-per-data-file invariant holds across repeated mutations.
     * Returns an empty map when the table has no snapshot yet.
     *
     * <p>{@code readSnapshotId} is the id the mutation reads from and commits against, resolved
     * by {@link IcebergUtil#resolveSnapshotIdByName}. It must be used rather than
     * {@code currentSnapshot()}: on a branch mutation the two differ (the former is the branch
     * head, the latter the main head), and enumerating main would both leave the branch's prior
     * DV in place — two DVs on one data file — and let the worker seed from main's DV, which
     * resurrects rows already deleted on the branch.
     *
     * <p>Reads only that snapshot's delete manifests (which carry deletion vectors) rather than
     * planning every data file via {@code newScan().planFiles()}, so the cost scales with the
     * number of deletion vectors, not the table size. {@code beginDelete} / {@code beginMerge}
     * receive only the table handle (the connector SPI does not pass the mutation predicate), so
     * the enumeration cannot be scoped by the DELETE/MERGE filter here; limiting it to delete
     * manifests is the tightest scoping available at this layer.
     *
     * <p>The resulting map holds one entry per data file carrying a live DV in the read
     * snapshot and is fanned out on the delete/insert handle JSON to every writer task;
     * seeding writers from per-split delete files instead is a follow-up.
     */
    @VisibleForTesting
    static Map<String, DeleteFile> enumerateExistingDeletionVectors(Table icebergTable, Optional<Long> readSnapshotId)
    {
        if (!readSnapshotId.isPresent()) {
            return ImmutableMap.of();
        }
        Snapshot snapshot = icebergTable.snapshot(readSnapshotId.get());
        if (snapshot == null) {
            throw new PrestoException(ICEBERG_INVALID_SNAPSHOT_ID,
                    format("Invalid snapshot [%s] for table: %s", readSnapshotId.get(), icebergTable));
        }
        Map<Integer, PartitionSpec> specsById = icebergTable.specs();
        Map<String, DeleteFile> deletionVectors = new HashMap<>();
        // Cost is proportional to the number of delete manifests in the snapshot: each is opened
        // and iterated, and the PUFFIN test below is per entry, so a table mixing V2 position or
        // equality deletes with V3 DVs still pays for those manifests on every beginDelete/Merge.
        // ManifestReader.iterator() yields only live (non-deleted) entries, so replaced/removed
        // DVs are not surfaced here.
        for (ManifestFile manifest : snapshot.deleteManifests(icebergTable.io())) {
            try (CloseableIterable<org.apache.iceberg.DeleteFile> deleteFiles =
                    ManifestFiles.readDeleteManifest(manifest, icebergTable.io(), specsById)) {
                for (org.apache.iceberg.DeleteFile deleteFile : deleteFiles) {
                    if (deleteFile.format() == FileFormat.PUFFIN && deleteFile.referencedDataFile() != null) {
                        // A data file may surface across multiple delete manifests; the first DV
                        // seen per referenced data file wins (they are identical).
                        deletionVectors.putIfAbsent(
                                deletionVectorKey(deleteFile.referencedDataFile()),
                                DeleteFile.fromIceberg(deleteFile));
                    }
                }
            }
            catch (IOException e) {
                throw new UncheckedIOException("Failed to read delete manifest: " + manifest.path(), e);
            }
        }
        return ImmutableMap.copyOf(deletionVectors);
    }

    /**
     * Canonical identity for the data-file path that keys {@code existingDeletionVectors}. Applied
     * on both the enumeration side (Iceberg manifest {@code referencedDataFile}) and the commit
     * side (the {@code referencedDataFile} carried in {@link CommitTaskData}) so the two always
     * agree. Centralized here so the {@code CharSequence} is resolved to a {@code String} exactly
     * once and any future path normalization is applied identically to both sides.
     */
    private static String deletionVectorKey(CharSequence referencedDataFile)
    {
        return referencedDataFile.toString();
    }

    /**
     * For a V3 mutation that re-touches data files already carrying a deletion vector, removes
     * each prior DV from {@code rowDelta} so the merged DV the worker just wrote (union of old +
     * new positions) becomes the single DV for that data file, preserving Iceberg's
     * one-DV-per-data-file invariant. Only DVs whose referenced data file was actually
     * re-mutated (i.e. present in {@code addedDeletionVectors}) are removed.
     *
     * <p>The prior DV is reconstructed with the spec and partition of the DV just added for the
     * same data file. Both describe the same data file, so they share a partition, and Iceberg
     * prunes candidate manifests by partition before matching (see
     * {@link #toIcebergDeletionVector}).
     *
     * <p>Requires the caller to have already bound {@code rowDelta} to {@code readSnapshotId} via
     * {@link RowDelta#validateFromSnapshot}, and to pass the id it actually bound. That bound is
     * not optional for a V3 mutation: the worker may have added a brand-new DV for a data file
     * that previously had none, and without it {@code MergingSnapshotProducer.validateAddedDVs}
     * walks all ancestor snapshots and rejects the prior DVs — now committed ancestors — as
     * concurrently added. An absent {@code readSnapshotId} therefore means nothing was bound, and
     * committing unbound would corrupt the table, so fail instead.
     *
     * <p>The two callers reach that state differently, and deliberately so. {@code finishWrite}
     * skips the bind when the read snapshot has expired (pre-existing behaviour), so expiry
     * surfaces here as an absent id. {@code finishDeleteWithOutput} binds whenever the handle
     * carries an id, so expiry there surfaces later as Iceberg's own ValidationException at
     * commit. Both fail; do not "harmonise" them by giving {@code finishDeleteWithOutput} the
     * expiry skip, which would let a V2 delete commit unbound where it currently fails.
     */
    @VisibleForTesting
    static void replaceDeletionVectors(
            RowDelta rowDelta,
            Optional<Long> readSnapshotId,
            Map<String, DeleteFile> existingDeletionVectors,
            Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors,
            Map<Integer, PartitionSpec> specsById)
    {
        if (existingDeletionVectors.isEmpty()) {
            return;
        }
        verify(readSnapshotId.isPresent(), "rowDelta must be bound to the read snapshot before replacing existing deletion vectors");
        for (Map.Entry<String, DeleteFile> entry : existingDeletionVectors.entrySet()) {
            org.apache.iceberg.DeleteFile addedDeletionVector = addedDeletionVectors.get(entry.getKey());
            if (addedDeletionVector == null) {
                continue;
            }
            PartitionSpec spec = specsById.get(addedDeletionVector.specId());
            verify(spec != null, "Unknown partition spec %s for deletion vector on %s", addedDeletionVector.specId(), entry.getKey());
            rowDelta.removeDeletes(toIcebergDeletionVector(entry.getKey(), entry.getValue(), spec, addedDeletionVector.partition()));
        }
    }

    /**
     * Reconstructs the prior deletion vector as an Iceberg {@link org.apache.iceberg.DeleteFile}
     * so {@link RowDelta#removeDeletes} can drop it.
     *
     * <p>The reconstruction must carry the real spec and partition. Before matching a delete for
     * removal, {@code ManifestFilterManager.delete} records {@code (specId, partition)} in its
     * {@code deleteFilePartitions} set and {@code canContainDeletedFiles} prunes candidate
     * manifests through {@code ManifestFileUtil.canContainAny}. An unpartitioned reconstruction
     * contributes the empty partition tuple, which cannot match a partitioned manifest, so the
     * manifest holding the prior DV is skipped and the DV is silently left behind — the data file
     * then carries two DVs. (Entry equality alone does ignore partition data, which is why this
     * is not caught by matching; the pruning happens first.)
     *
     * <p>Partition data is not threaded through the serialized {@link DeleteFile} handle, so the
     * spec and partition are taken from the DV just added for the same data file, which
     * necessarily shares its partition.
     *
     * <p>Guarded end-to-end by {@code TestIcebergV3DeletionVectorRoundTrip}, which performs
     * repeated mutations against the same data file on both unpartitioned and partitioned tables
     * and asserts the one-DV-per-data-file invariant.
     */
    @VisibleForTesting
    static org.apache.iceberg.DeleteFile toIcebergDeletionVector(String referencedDataFile, DeleteFile deleteFile, PartitionSpec spec, StructLike partition)
    {
        FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(spec)
                .ofPositionDeletes()
                .withPath(deleteFile.path())
                .withFormat(FileFormat.PUFFIN)
                .withFileSizeInBytes(deleteFile.fileSizeInBytes())
                .withRecordCount(deleteFile.recordCount())
                .withReferencedDataFile(referencedDataFile)
                .withContentOffset(deleteFile.getContentOffset()
                        .orElseThrow(() -> new VerifyException("Existing deletion vector missing contentOffset: " + deleteFile.path())))
                .withContentSizeInBytes(deleteFile.getContentSizeInBytes()
                        .orElseThrow(() -> new VerifyException("Existing deletion vector missing contentSizeInBytes: " + deleteFile.path())));
        if (spec.isPartitioned()) {
            builder.withPartition(requireNonNull(partition, "partition is null for partitioned spec"));
        }
        return builder.build();
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishDeleteWithOutput(ConnectorSession session, ConnectorDeleteTableHandle tableHandle, Collection<Slice> fragments)
    {
        IcebergDeleteTableHandle handle = (IcebergDeleteTableHandle) tableHandle;
        SchemaTableName schemaTableName = new SchemaTableName(handle.getSchemaName(), handle.getTableName().getTableName());
        Table icebergTable = getIcebergTable(session, schemaTableName);

        RowDelta rowDelta = icebergTable.newRowDelta();
        // Bound whenever the handle carries an id, so the id passed to replaceDeletionVectors
        // below is always the one actually bound. Unlike finishWrite this does not skip an
        // expired snapshot: that would let a V2 delete commit unbound where it currently fails.
        handle.getTableName().getSnapshotId().ifPresent(rowDelta::validateFromSnapshot);
        Optional<String> branchName = handle.getTableName().getBranchName();
        if (branchName.isPresent()) {
            rowDelta.toBranch(branchName.get());
        }
        List<CommitTaskData> commitTasks = fragments.stream()
                .map(slice -> commitTaskCodec.fromJson(slice.getBytes()))
                .collect(toImmutableList());

        CharSequenceSet referencedDataFiles = CharSequenceSet.empty();
        Map<String, org.apache.iceberg.DeleteFile> addedDeletionVectors = new HashMap<>();

        for (CommitTaskData task : commitTasks) {
            PartitionSpec spec = icebergTable.specs().get(task.getPartitionSpecId());
            Type[] partitionColumnTypes = spec.fields().stream()
                    .map(field -> field.transform().getResultType(
                            spec.schema().findType(field.sourceId())))
                    .toArray(Type[]::new);

            if (handle.getFileContent() == FileContent.DELETION_VECTOR) {
                org.apache.iceberg.DeleteFile addedDeletionVector = buildDeletionVectorEntry(task, spec, partitionColumnTypes);
                rowDelta.addDeletes(addedDeletionVector);
                referencedDataFiles.add(addedDeletionVector.referencedDataFile());
                recordAddedDeletionVector(addedDeletionVectors, addedDeletionVector.referencedDataFile(), addedDeletionVector);
                continue;
            }

            FileMetadata.Builder builder = FileMetadata.deleteFileBuilder(spec)
                    .ofPositionDeletes()
                    .withPath(task.getPath())
                    .withFileSizeInBytes(task.getFileSizeInBytes())
                    .withFormat(FileFormat.fromString(task.getFileFormat().name()))
                    .withMetrics(task.getMetrics().metrics());

            if (!spec.fields().isEmpty()) {
                String partitionDataJson = task.getPartitionDataJson()
                        .orElseThrow(() -> new VerifyException("No partition data for partitioned table"));
                builder.withPartition(PartitionData.fromJson(partitionDataJson, partitionColumnTypes));
            }
            rowDelta.addDeletes(builder.build());
            task.getReferencedDataFile().ifPresent(referencedDataFiles::add);
        }

        if (!referencedDataFiles.isEmpty()) {
            rowDelta.validateDataFilesExist(referencedDataFiles);
        }

        // V3: replace any prior DV for a re-mutated data file with the merged DV the worker just
        // wrote. No-op for V2.
        if (handle.getFileContent() == FileContent.DELETION_VECTOR) {
            replaceDeletionVectors(rowDelta, handle.getTableName().getSnapshotId(), handle.getExistingDeletionVectors(), addedDeletionVectors, icebergTable.specs());
        }

        rowDelta.commit();
        return Optional.empty();
    }

    @Override
    public boolean supportsMetadataDelete(ConnectorSession session, ConnectorTableHandle tableHandle, Optional<ConnectorTableLayoutHandle> tableLayoutHandle)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        if (handle.isSnapshotSpecified()) {
            return false;
        }

        if (!tableLayoutHandle.isPresent()) {
            return true;
        }

        // Allow metadata delete for range filters on partition columns.
        IcebergTableLayoutHandle layoutHandle = (IcebergTableLayoutHandle) tableLayoutHandle.get();

        // Do not support metadata delete if existing predicate on non-entire columns
        Optional<Set<Subfield>> subFields = layoutHandle.getDomainPredicate().getDomains()
                .map(subfieldDomainMap -> subfieldDomainMap.keySet().stream()
                        .filter(subfield -> !isEntireColumn(subfield))
                        .collect(Collectors.toSet()));
        if (subFields.isPresent() && !subFields.get().isEmpty()) {
            return false;
        }

        TupleDomain<IcebergColumnHandle> domainPredicate = layoutHandle.getDomainPredicate()
                .transform(Subfield::getRootName)
                .transform(layoutHandle.getPredicateColumns()::get)
                .transform(IcebergColumnHandle.class::cast);

        if (domainPredicate.isAll()) {
            return true;
        }

        // Get partition specs that really need to be checked
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        Set<Integer> partitionSpecIds = getPartitionSpecsIncludingValidData(icebergTable, handle.getIcebergTableName().getSnapshotId());

        Set<Integer> enforcedColumnIds = getEnforcedColumns(icebergTable, partitionSpecIds, domainPredicate, session)
                .stream()
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());

        Set<Integer> predicateColumnIds = domainPredicate.getDomains().get().keySet().stream()
                .map(IcebergColumnHandle.class::cast)
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());

        return Objects.equals(enforcedColumnIds, predicateColumnIds);
    }

    @Override
    public OptionalLong metadataDelete(ConnectorSession session, ConnectorTableHandle tableHandle, ConnectorTableLayoutHandle tableLayoutHandle)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        IcebergTableLayoutHandle layoutHandle = (IcebergTableLayoutHandle) tableLayoutHandle;

        Table icebergTable;
        try {
            icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        }
        catch (Exception e) {
            throw new TableNotFoundException(handle.getSchemaTableName());
        }

        TupleDomain<IcebergColumnHandle> domainPredicate = layoutHandle.getValidPredicate();
        return removeScanFiles(handle, icebergTable, domainPredicate);
    }

    @Override
    public void setTableProperties(ConnectorSession session, ConnectorTableHandle tableHandle, Map<String, Object> properties)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        validateNoBranchSpecified(handle, "SET TABLE PROPERTIES");
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        UpdateProperties updateProperties = icebergTable.updateProperties();
        for (Map.Entry<String, Object> entry : properties.entrySet()) {
            if (!tableProperties.getUpdatableProperties()
                    .contains(entry.getKey())) {
                throw new PrestoException(NOT_SUPPORTED, "Updating property " + entry.getKey() + " is not supported currently");
            }
            String propertyName = entry.getKey();
            if (tableProperties.getDeprecatedProperties().containsKey(entry.getKey())) {
                String newPropertyKey = tableProperties.getDeprecatedProperties().get(entry.getKey());
                PrestoWarning warning = getPrestoWarning(newPropertyKey, propertyName);
                session.getWarningCollector().add(warning);
                propertyName = newPropertyKey;
            }

            if (propertyName.equals(DERIVED_COLUMN_EXPRESSION_SPEC)) {
                updateProperties.set(propertyName, DERIVED_COLUMN_SPEC_JSON_CODEC.toJson((DerivedColumnSpecList) entry.getValue()));
            }
            else {
                // TODO: utilize and improve propertyMetadata encoder for correct encoding impl.
                updateProperties.set(propertyName, String.valueOf(entry.getValue()));
            }
        }

        updateProperties.commit();
    }

    private static PrestoWarning getPrestoWarning(String newPropertyKey, String propertyName)
    {
        PrestoWarning warning;
        if (newPropertyKey == null) {
            warning = new PrestoWarning(USE_OF_DEPRECATED_TABLE_PROPERTY, format("Property \"%s\" is deprecated and will be completely removed in a future version. Avoid using immediately.", propertyName));
        }
        else {
            warning = new PrestoWarning(USE_OF_DEPRECATED_TABLE_PROPERTY, format("Property \"%s\" has been renamed to \"%s\". This will become an error in future versions.", propertyName, newPropertyKey));
        }
        return warning;
    }

    /**
     * Deletes all the files for a specific predicate
     *
     * @return the number of rows deleted from all files
     */
    private OptionalLong removeScanFiles(IcebergTableHandle tableHandle, Table icebergTable, TupleDomain<IcebergColumnHandle> predicate)
    {
        DeleteFiles deleteFiles = icebergTable.newDelete();
        Optional<String> branchName = tableHandle.getIcebergTableName().getBranchName();
        if (branchName.isPresent()) {
            deleteFiles = deleteFiles.toBranch(branchName.get());
        }
        deleteFiles.deleteFromRowFilter(toIcebergExpression(predicate));
        deleteFiles.commit();

        Map<String, String> summary = deleteFiles.apply().summary();
        long deletedRecords = Long.parseLong(summary.getOrDefault(DELETED_RECORDS_PROP, "0"));
        long removedPositionDeletes = Long.parseLong(summary.getOrDefault(REMOVED_POS_DELETES_PROP, "0"));
        long removedEqualityDeletes = Long.parseLong(summary.getOrDefault(REMOVED_EQ_DELETES_PROP, "0"));
        // Removed rows count is inaccurate when existing equality delete files
        return OptionalLong.of(deletedRecords - removedPositionDeletes - removedEqualityDeletes);
    }

    private static long getSnapshotIdForTableVersion(Table table, ConnectorTableVersion tableVersion)
    {
        if (tableVersion.getVersionType() == VersionType.TIMESTAMP) {
            if (tableVersion.getVersionExpressionType() instanceof TimestampWithTimeZoneType) {
                long millisUtc = new SqlTimestampWithTimeZone((long) tableVersion.getTableVersion()).getMillisUtc();
                return getSnapshotIdTimeOperator(table, millisUtc, tableVersion.getVersionOperator());
            }
            else if (tableVersion.getVersionExpressionType() instanceof TimestampType) {
                long timestampValue = (long) tableVersion.getTableVersion();
                long millisUtc = ((TimestampType) tableVersion.getVersionExpressionType()).toEpochMillis(timestampValue);
                return getSnapshotIdTimeOperator(table, millisUtc, tableVersion.getVersionOperator());
            }
            else if (tableVersion.getVersionExpressionType() instanceof BigintType) {
                return getSnapshotIdTimeOperator(table, (long) tableVersion.getTableVersion(), tableVersion.getVersionOperator());
            }
            else if (tableVersion.getVersionExpressionType() instanceof VarcharType) {
                try {
                    long millisUtc = Long.parseLong(((Slice) tableVersion.getTableVersion()).toStringUtf8());
                    return getSnapshotIdTimeOperator(table, millisUtc, tableVersion.getVersionOperator());
                }
                catch (NumberFormatException e) {
                    throw new PrestoException(NOT_SUPPORTED,
                            "VARCHAR value for time travel must be a numeric epoch millisecond timestamp, got: " +
                                    ((Slice) tableVersion.getTableVersion()).toStringUtf8());
                }
            }
            throw new PrestoException(NOT_SUPPORTED, "Unsupported table version expression type: " + tableVersion.getVersionExpressionType());
        }
        if (tableVersion.getVersionType() == VersionType.VERSION) {
            long snapshotId;
            if (tableVersion.getVersionExpressionType() instanceof BigintType) {
                snapshotId = (long) tableVersion.getTableVersion();
                if (table.snapshot(snapshotId) == null) {
                    throw new PrestoException(ICEBERG_INVALID_SNAPSHOT_ID, "Iceberg snapshot ID does not exists: " + snapshotId);
                }
                if (tableVersion.getVersionOperator() == VersionOperator.EQUAL) { // AS OF Case
                    return snapshotId;
                }
                else { // BEFORE Case
                    return getSnapshotIdTimeOperator(table, table.snapshot(snapshotId).timestampMillis(), VersionOperator.LESS_THAN);
                }
            }
            else if (tableVersion.getVersionExpressionType() instanceof VarcharType) {
                String branchOrTagName = ((Slice) tableVersion.getTableVersion()).toStringUtf8();
                if (!table.refs().containsKey(branchOrTagName)) {
                    throw new PrestoException(ICEBERG_INVALID_SNAPSHOT_ID, "Could not find Iceberg table branch or tag: " + branchOrTagName);
                }
                return table.refs().get(branchOrTagName).snapshotId();
            }
            throw new PrestoException(NOT_SUPPORTED, "Unsupported table version expression type: " + tableVersion.getVersionExpressionType());
        }
        throw new PrestoException(NOT_SUPPORTED, "Unsupported table version type: " + tableVersion.getVersionType());
    }

    /**
     * The row ID update column handle is a struct type which represents the unmodified columns of
     * the query.
     *
     * @return A column handle for the Row ID update column.
     */
    @Override
    public Optional<ColumnHandle> getUpdateRowIdColumn(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> updatedColumns)
    {
        List<NestedField> unmodifiedColumns = new ArrayList<>();
        unmodifiedColumns.add(ROW_POSITION);
        // Include all the non-updated columns. These are needed when writing the new data file with updated column values.
        IcebergTableHandle table = (IcebergTableHandle) tableHandle;
        Set<Integer> updatedFields = updatedColumns.stream()
                .map(IcebergColumnHandle.class::cast)
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());
        for (NestedField column : SchemaParser.fromJson(table.getTableSchemaJson().get()).columns()) {
            if (!updatedFields.contains(column.fieldId())) {
                unmodifiedColumns.add(column);
            }
        }
        NestedField field = NestedField.required(UPDATE_ROW_DATA.getId(), UPDATE_ROW_DATA.getColumnName(), Types.StructType.of(unmodifiedColumns));
        return Optional.of(IcebergColumnHandle.create(field, typeManager, SYNTHESIZED));
    }

    @Override
    public ConnectorTableHandle beginUpdate(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> updatedColumns)
    {
        return beginUpdate(session, tableHandle, updatedColumns, Optional.empty());
    }

    @Override
    public ConnectorTableHandle beginUpdate(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> updatedColumns, Optional<RowExpression> updateScope)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        validateBranchExists(handle, icebergTable);
        int formatVersion = opsFromTable(icebergTable).current().formatVersion();

        // V3 tables use deletion vectors natively and do not require an explicit
        // write.update.mode='merge-on-read' table property.
        if (formatVersion < MIN_FORMAT_VERSION_FOR_DELETE) {
            throw new PrestoException(ICEBERG_INVALID_FORMAT_VERSION,
                    format("Iceberg table updates require at least format version %d", MIN_FORMAT_VERSION_FOR_DELETE));
        }
        if (formatVersion < MIN_FORMAT_VERSION_FOR_DELETION_VECTORS &&
                !Optional.ofNullable(icebergTable.properties().get(TableProperties.UPDATE_MODE))
                        .map(mode -> mode.equals(MERGE_ON_READ.modeName()))
                        .orElse(false)) {
            throw new PrestoException(ICEBERG_INVALID_FORMAT_VERSION,
                    "Iceberg table updates require update mode to be merge-on-read");
        }
        validateTableMode(session, icebergTable);
        // finishUpdate commits through an IcebergOutputTableHandle, which carries no
        // existingDeletionVectors, so this path cannot replace a data file's prior deletion
        // vector. V3 UPDATE reaches the working DV path only after QueryPlanner rewrites it to
        // MERGE, which happens exclusively on native clusters, so reject rather than commit a
        // table that violates the one-DV-per-data-file invariant.
        if (formatVersion >= MIN_FORMAT_VERSION_FOR_DELETION_VECTORS) {
            throw new PrestoException(NOT_SUPPORTED,
                    "Iceberg V3 UPDATE requires the native (Prestissimo) worker with native_update_merge_enabled, " +
                            "which rewrites UPDATE to MERGE via QueryPlanner. The Java worker cannot produce Puffin deletion vectors.");
        }
        this.transactionContext.setQueryWriteScope(session.getQueryId(), updateScope);
        return handle
                .withUpdatedColumns(updatedColumns.stream()
                        .map(IcebergColumnHandle.class::cast)
                        .collect(toImmutableList()));
    }

    @Override
    public void finishUpdate(ConnectorSession session, ConnectorTableHandle tableHandle, Collection<Slice> fragments)
    {
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        Table icebergTable = getIcebergTable(session, handle.getSchemaTableName());
        IcebergWriteLocation writeLocation = getWriteLocation(session, icebergTable);
        IcebergOutputTableHandle outputTableHandle = new IcebergOutputTableHandle(
                handle.getSchemaName(),
                handle.getIcebergTableName(),
                toPrestoSchema(icebergTable.schema(), typeManager),
                toPrestoPartitionSpec(icebergTable.spec(), typeManager),
                handle.getUpdatedColumns(),
                writeLocation.getLocation(),
                writeLocation.isIncludePartitionPaths(),
                getFileFormat(icebergTable),
                getCompressionCodec(session),
                writeLocation.getStorageProperties(),
                handle.getSortOrder());
        finishWrite(session, handle.getSchemaTableName(), outputTableHandle, fragments, UPDATE_AFTER,
                this.transactionContext.getQueryWriteScope(session.getQueryId()));
    }

    protected Optional<String> getDataLocationBasedOnWarehouseDataDir(SchemaTableName schemaTableName)
    {
        return Optional.empty();
    }

    @Override
    public Optional<Object> getInfo(ConnectorTableLayoutHandle tableHandle)
    {
        IcebergTableLayoutHandle icebergTableHandle = (IcebergTableLayoutHandle) tableHandle;
        Optional<String> outputPath = icebergTableHandle.getTable().getOutputPath();
        if (outputPath == null || !outputPath.isPresent()) {
            return Optional.empty();
        }
        return Optional.of(new IcebergInputInfo(
                icebergTableHandle.getTable().getIcebergTableName().getSnapshotId(),
                outputPath.get()));
    }

    @Override
    public void createMaterializedView(
            ConnectorSession session,
            ConnectorTableMetadata viewMetadata,
            MaterializedViewDefinition viewDefinition,
            boolean ignoreExisting)
    {
        shouldRunInAutoCommitTransaction("CREATE MATERIALIZED VIEW");
        validateNoBranchInBaseTables(viewDefinition.getBaseTables(), "CREATE MATERIALIZED VIEW");
        SchemaTableName viewName = viewMetadata.getTable();
        Map<String, Object> materializedViewProperties = viewMetadata.getProperties();
        boolean crossCatalogEnabled = isCrossCatalogEnabled(materializedViewProperties);
        Optional<Boolean> useTimestampBased = getUseTimestampBasedStaleness(materializedViewProperties);
        if (crossCatalogEnabled && useTimestampBased.isPresent() && !useTimestampBased.get()) {
            throw new PrestoException(INVALID_TABLE_PROPERTY,
                    "use_timestamp_based_staleness cannot be explicitly set to false when cross_catalog_materialized_views_enabled is true");
        }
        try {
            SchemaTableName storageTableName = getStorageTableName(session, viewName, materializedViewProperties);

            if (viewExists(session, viewMetadata)) {
                if (ignoreExisting) {
                    return;
                }
                throw new PrestoException(ALREADY_EXISTS, "Materialized view " + viewName + " already exists");
            }

            ConnectorTableMetadata storageTableMetadata = new ConnectorTableMetadata(
                    storageTableName,
                    viewMetadata.getColumns(),
                    materializedViewProperties,
                    viewMetadata.getComment());

            // Create materialized view should run after the creation of the underlying storage table
            transactionContext.registerCallback(() -> {
                try {
                    Map<String, String> properties = new HashMap<>();
                    properties.put(PRESTO_MATERIALIZED_VIEW_FORMAT_VERSION, CURRENT_MATERIALIZED_VIEW_FORMAT_VERSION + "");
                    properties.put(PRESTO_MATERIALIZED_VIEW_ORIGINAL_SQL, viewDefinition.getOriginalSql());
                    properties.put(PRESTO_MATERIALIZED_VIEW_STORAGE_SCHEMA, storageTableName.getSchemaName());
                    properties.put(PRESTO_MATERIALIZED_VIEW_STORAGE_TABLE_NAME, storageTableName.getTableName());

                    String baseTablesStr = serializeSchemaTableNames(viewDefinition.getBaseTables());
                    properties.put(PRESTO_MATERIALIZED_VIEW_BASE_TABLES, baseTablesStr);
                    if (viewDefinition.getBaseTableCatalogs().isPresent()) {
                        String baseTableCatalogsStr = serializeBaseTableCatalogs(viewDefinition.getBaseTableCatalogs().get());
                        properties.put(PRESTO_MATERIALIZED_VIEW_BASE_TABLE_CATALOGS, baseTableCatalogsStr);
                    }
                    properties.put(PRESTO_MATERIALIZED_VIEW_COLUMN_MAPPINGS, serializeColumnMappings(viewDefinition.getColumnMappings()));
                    properties.put(PRESTO_MATERIALIZED_VIEW_OWNER, viewDefinition.getOwner()
                            .orElseThrow(() -> new PrestoException(INVALID_VIEW, "Materialized view owner is required")));
                    properties.put(PRESTO_MATERIALIZED_VIEW_SECURITY_MODE, viewDefinition.getSecurityMode()
                            .orElseThrow(() -> new PrestoException(INVALID_VIEW, "Materialized view security mode is required (set legacy_materialized_views=false)"))
                            .name());

                    getStaleReadBehavior(materializedViewProperties)
                            .ifPresent(behavior -> properties.put(PRESTO_MATERIALIZED_VIEW_STALE_READ_BEHAVIOR, behavior.name()));
                    getStalenessWindow(materializedViewProperties)
                            .ifPresent(window -> properties.put(PRESTO_MATERIALIZED_VIEW_STALENESS_WINDOW, window.toString()));
                    getRefreshType(materializedViewProperties)
                            .ifPresent(refreshType -> properties.put(PRESTO_MATERIALIZED_VIEW_REFRESH_TYPE, refreshType.name()));
                    OptionalInt maxSnapshotsPerRefresh = getMaxSnapshotsPerRefresh(materializedViewProperties);
                    if (maxSnapshotsPerRefresh.isPresent()) {
                        properties.put(PRESTO_MATERIALIZED_VIEW_MAX_SNAPSHOTS_PER_REFRESH, Integer.toString(maxSnapshotsPerRefresh.getAsInt()));
                    }
                    if (crossCatalogEnabled) {
                        properties.put(PRESTO_MATERIALIZED_VIEW_USE_TIMESTAMP_BASED_STALENESS, "true");
                    }
                    else {
                        useTimestampBased.ifPresent(useTimestamp ->
                                properties.put(PRESTO_MATERIALIZED_VIEW_USE_TIMESTAMP_BASED_STALENESS, useTimestamp.toString()));
                    }
                    for (SchemaTableName baseTable : viewDefinition.getBaseTables()) {
                        properties.put(getBaseTableViewPropertyName(baseTable), "0");
                    }
                    createIcebergView(session, viewName, viewMetadata.getColumns(), viewDefinition.getOriginalSql(), properties);
                }
                catch (Exception e) {
                    try {
                        dropStorageTable(session, storageTableName);
                    }
                    catch (Exception cleanupException) {
                        e.addSuppressed(cleanupException);
                    }
                    throw e;
                }
            });
            createTable(session, storageTableMetadata, false);
        }
        catch (PrestoException e) {
            if (e.getErrorCode() == NOT_SUPPORTED.toErrorCode()) {
                throw new PrestoException(NOT_SUPPORTED, "Materialized views are not supported with this catalog type", e);
            }
            throw e;
        }
    }

    private void dropStorageTable(ConnectorSession session, SchemaTableName storageTableName)
    {
        ConnectorTableHandle storageTableHandle = getTableHandle(session, storageTableName);
        if (storageTableHandle != null) {
            dropTable(session, storageTableHandle);
        }
    }

    @Override
    public List<SchemaTableName> listMaterializedViews(ConnectorSession session, String schemaName)
    {
        List<SchemaTableName> views = listViews(session, Optional.of(schemaName));

        return views.stream()
                .filter(viewName -> getViewMetadata(session, viewName)
                        .map(IcebergViewMetadata::isMaterializedView)
                        .orElse(false))
                .collect(toImmutableList());
    }

    @Override
    public Optional<MaterializedViewDefinition> getMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        Optional<IcebergViewMetadata> viewMetadata = getViewMetadata(session, viewName);
        if (!viewMetadata.isPresent() || !viewMetadata.get().isMaterializedView()) {
            return Optional.empty();
        }

        Map<String, String> viewProperties = viewMetadata.get().getProperties();
        String originalSql = viewProperties.get(PRESTO_MATERIALIZED_VIEW_ORIGINAL_SQL);

        if (originalSql == null) {
            return Optional.empty();
        }

        // Validate format version
        String formatVersion = getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_FORMAT_VERSION);
        int version;
        try {
            version = Integer.parseInt(formatVersion);
        }
        catch (NumberFormatException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Invalid materialized view format version: %s", formatVersion));
        }

        if (version != CURRENT_MATERIALIZED_VIEW_FORMAT_VERSION) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Materialized view format version %d is not supported by this version of Presto (current version: %d). Please upgrade Presto.",
                            version, CURRENT_MATERIALIZED_VIEW_FORMAT_VERSION));
        }

        String baseTablesStr = getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_BASE_TABLES);
        List<SchemaTableName> baseTables;
        if (baseTablesStr.isEmpty()) {
            baseTables = ImmutableList.of();
        }
        else {
            baseTables = deserializeSchemaTableNames(baseTablesStr);
        }

        Optional<List<String>> baseTableCatalogs = Optional.empty();
        String baseTableCatalogsStr = viewProperties.get(PRESTO_MATERIALIZED_VIEW_BASE_TABLE_CATALOGS);
        if (baseTableCatalogsStr != null && !baseTableCatalogsStr.isEmpty()) {
            baseTableCatalogs = Optional.of(deserializeBaseTableCatalogs(baseTableCatalogsStr));
        }

        String columnMappingsJson = getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_COLUMN_MAPPINGS);
        List<ColumnMapping> columnMappings = deserializeColumnMappings(columnMappingsJson);

        String storageSchema = getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_STORAGE_SCHEMA);
        String storageTableName = getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_STORAGE_TABLE_NAME);

        String owner = getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_OWNER);
        ViewSecurity securityMode;
        try {
            securityMode = ViewSecurity.valueOf(getRequiredMaterializedViewProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_SECURITY_MODE));
        }
        catch (IllegalArgumentException | NullPointerException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW, "Invalid or missing materialized view security mode");
        }

        // Parse staleness config - staleness window defaults to 0s if behavior is set
        Optional<MaterializedViewStaleReadBehavior> staleReadBehavior = getOptionalEnumProperty(
                viewProperties, PRESTO_MATERIALIZED_VIEW_STALE_READ_BEHAVIOR, MaterializedViewStaleReadBehavior.class);
        Optional<Duration> stalenessWindow = getOptionalDurationProperty(viewProperties, PRESTO_MATERIALIZED_VIEW_STALENESS_WINDOW);

        Optional<MaterializedViewStalenessConfig> stalenessConfig = Optional.empty();
        if (staleReadBehavior.isPresent()) {
            stalenessConfig = Optional.of(new MaterializedViewStalenessConfig(
                    staleReadBehavior.get(),
                    stalenessWindow.orElse(new Duration(0, TimeUnit.SECONDS))));
        }

        Optional<MaterializedViewRefreshType> refreshType = getOptionalEnumProperty(
                viewProperties, PRESTO_MATERIALIZED_VIEW_REFRESH_TYPE, MaterializedViewRefreshType.class);

        Optional<List<String>> validRefreshColumns = Optional.empty();
        try {
            SchemaTableName storageTable = new SchemaTableName(storageSchema, storageTableName);
            Table icebergStorageTable = getIcebergTable(session, storageTable);
            PartitionSpec spec = icebergStorageTable.spec();
            if (spec.isPartitioned()) {
                List<String> partitionColumns = spec.fields().stream()
                        .filter(field -> field.transform().isIdentity())
                        .map(field -> spec.schema().findColumnName(field.sourceId()))
                        .collect(toImmutableList());
                if (!partitionColumns.isEmpty()) {
                    validRefreshColumns = Optional.of(partitionColumns);
                }
            }
        }
        catch (NoSuchTableException e) {
            // Storage table may not exist yet or may have been dropped; proceed without refresh columns
        }

        return Optional.of(new MaterializedViewDefinition(
                originalSql,
                storageSchema,
                storageTableName,
                baseTables,
                baseTableCatalogs,
                Optional.of(owner),
                Optional.of(securityMode),
                columnMappings,
                ImmutableList.of(),
                validRefreshColumns,
                stalenessConfig,
                refreshType));
    }

    @Override
    public void dropMaterializedView(ConnectorSession session, SchemaTableName viewName)
    {
        shouldRunInAutoCommitTransaction("DROP MATERIALIZED VIEW");
        Optional<MaterializedViewDefinition> definition = getMaterializedView(session, viewName);

        if (definition.isPresent()) {
            // Drop materialized view should run before the dropping of the underlying storage table
            dropIcebergView(session, viewName);
            SchemaTableName storageTableName = new SchemaTableName(
                    definition.get().getSchema(),
                    definition.get().getTable());
            ConnectorTableHandle storageTableHandle = getTableHandle(session, storageTableName);
            if (storageTableHandle != null) {
                dropTable(session, storageTableHandle);
            }
        }
    }

    @Override
    public void setMaterializedViewProperties(ConnectorSession session, SchemaTableName viewName, Map<String, Object> properties)
    {
        if (!getMaterializedView(session, viewName).isPresent()) {
            throw new PrestoException(NOT_FOUND, "Materialized view does not exist: " + viewName);
        }

        ImmutableMap.Builder<String, String> updates = ImmutableMap.builder();
        for (Map.Entry<String, Object> entry : properties.entrySet()) {
            Map.Entry<String, String> serialized = serializeForUpdate(entry.getKey(), entry.getValue());
            updates.put(serialized.getKey(), serialized.getValue());
        }

        updateIcebergViewProperties(session, viewName, updates.build());
    }

    @Override
    public MaterializedViewStatus getMaterializedViewStatus(
            ConnectorSession session,
            SchemaTableName materializedViewName,
            TupleDomain<String> baseQueryDomain)
    {
        Optional<MaterializedViewDefinition> definition = getMaterializedView(session, materializedViewName);
        if (definition.isEmpty()) {
            return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of());
        }

        Optional<IcebergViewMetadata> viewMetadata = getViewMetadata(session, materializedViewName);
        if (!viewMetadata.isPresent()) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Materialized view metadata not found for %s", materializedViewName));
        }
        Map<String, String> props = viewMetadata.get().getProperties();
        boolean useTimestampBasedStaleness = isTimestampBasedStalenessEnabled(props);
        if (useTimestampBasedStaleness) {
            // Use timestamp-based staleness evaluation
            return getTimestampBasedMaterializedViewStatus(session, materializedViewName, props);
        }
        // Use snapshot-based staleness evaluation
        String lastRefreshSnapshotStr = props.get(PRESTO_MATERIALIZED_VIEW_LAST_REFRESH_SNAPSHOT_ID);
        if (lastRefreshSnapshotStr == null) {
            return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of());
        }

        SchemaTableName storageTableName = new SchemaTableName(definition.get().getSchema(), definition.get().getTable());
        Table storageTable = getIcebergTable(session, storageTableName);
        long lastRefreshSnapshotId = parseLong(lastRefreshSnapshotStr);
        Snapshot lastRefreshSnapshot = storageTable.snapshot(lastRefreshSnapshotId);
        Optional<Long> lastFreshTime;
        if (lastRefreshSnapshot == null) {
            // Handle the case where the MV query produced no rows at refresh time.
            // This can happen when base tables are empty, or when the query itself yields no results.
            // In this case:
            //   - lastRefreshSnapshotId = 0 (a sentinel value indicating "no data written at refresh time")
            //   - storageTable.currentSnapshot() = null (no Iceberg snapshots because no data was written)
            if (lastRefreshSnapshotId == 0L && storageTable.currentSnapshot() == null) {
                lastFreshTime = Optional.empty();
            }
            else {
                throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                        format("Storage table snapshot %d not found for materialized view %s. " +
                                        "The snapshot may have been expired. Consider refreshing the view.",
                                lastRefreshSnapshotId, materializedViewName));
            }
        }
        else {
            lastFreshTime = Optional.of(lastRefreshSnapshot.timestampMillis());
        }

        OptionalInt maxSnapshotsPerRefresh = resolveMaxSnapshotsPerRefresh(session, props);

        ImmutableMap.Builder<SchemaTableName, MaterializedViewStatus.MaterializedDataPredicates> predicatesByBase = ImmutableMap.builder();
        for (SchemaTableName baseTable : definition.get().getBaseTables()) {
            Table baseIcebergTable = getIcebergTable(session, baseTable);
            long currentSnapshotId = baseIcebergTable.currentSnapshot() != null
                    ? baseIcebergTable.currentSnapshot().snapshotId()
                    : 0L;

            if (maxSnapshotsPerRefresh.isPresent() && !supportsRowLineage(baseIcebergTable)) {
                session.getWarningCollector().add(new PrestoWarning(
                        BOUNDED_REFRESH_IGNORED,
                        format("max_snapshots_per_refresh ignored for materialized view %s: base table %s is Iceberg V2 and lacks row lineage; advancing to HEAD",
                                materializedViewName, baseTable)));
            }

            String key = getBaseTableViewPropertyName(baseTable);
            String recordedSnapshotStr = props.get(key);
            if (recordedSnapshotStr == null) {
                throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                        format("Missing base table snapshot property for %s in materialized view %s", baseTable, materializedViewName));
            }
            long recordedSnapshotId = parseLong(recordedSnapshotStr);

            if (currentSnapshotId == recordedSnapshotId) {
                continue;
            }

            // Rollback or branch reset can strand the watermark off HEAD's ancestry; the diff is
            // meaningless, so signal NOT_MATERIALIZED to force a full refresh.
            if (currentSnapshotId != 0 && !isAncestorOf(baseIcebergTable, currentSnapshotId, recordedSnapshotId)) {
                return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of(), lastFreshTime);
            }

            long targetSnapshotId = chooseTargetSnapshot(baseIcebergTable, recordedSnapshotId, maxSnapshotsPerRefresh)
                    .orElse(currentSnapshotId);

            // Partition disjuncts must cover (watermark, HEAD] — not (watermark, target] — so stale-read
            // stitching sees every dirty partition. The bound narrows refresh work via
            // incrementalRefreshPredicate, which only the refresh path applies.
            Optional<List<TupleDomain<String>>> partitionConstraints = detectChangedPartitions(
                    session,
                    baseTable,
                    recordedSnapshotId,
                    currentSnapshotId);

            if (partitionConstraints.isEmpty()) {
                // Couldn't determine changed partitions, treat as not materialized
                return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of(), lastFreshTime);
            }

            TupleDomain<String> incrementalRefreshPredicate = TupleDomain.all();
            if (targetSnapshotId != currentSnapshotId) {
                long targetSequenceNumber = baseIcebergTable.snapshot(targetSnapshotId).sequenceNumber();
                incrementalRefreshPredicate = TupleDomain.withColumnDomains(ImmutableMap.of(
                        MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(),
                        Domain.create(ValueSet.ofRanges(Range.lessThanOrEqual(BigintType.BIGINT, targetSequenceNumber)), false)));
            }

            // We pass an empty list of column names for now as they are not used when legacy_materialized_views=false.
            predicatesByBase.put(baseTable, new MaterializedViewStatus.MaterializedDataPredicates(
                    partitionConstraints.get(),
                    ImmutableList.of(),
                    incrementalRefreshPredicate));
        }

        Map<SchemaTableName, MaterializedViewStatus.MaterializedDataPredicates> staleBases = predicatesByBase.build();
        if (staleBases.isEmpty()) {
            return new MaterializedViewStatus(FULLY_MATERIALIZED, ImmutableMap.of(), lastFreshTime);
        }
        return new MaterializedViewStatus(PARTIALLY_MATERIALIZED, staleBases, lastFreshTime);
    }

    private MaterializedViewStatus getTimestampBasedMaterializedViewStatus(
            ConnectorSession session,
            SchemaTableName materializedViewName,
            Map<String, String> props)
    {
        String lastRefreshTimestampStr = props.get(PRESTO_MATERIALIZED_VIEW_LAST_REFRESH_TIMESTAMP);
        if (lastRefreshTimestampStr == null) {
            // MV has never been refreshed
            return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of());
        }

        final long lastRefreshTimestampMillis;
        try {
            lastRefreshTimestampMillis = Long.parseLong(lastRefreshTimestampStr);
        }
        catch (NumberFormatException e) {
            // Invalid metadata; force a refresh by treating as not materialized
            log.warn("Invalid last refresh timestamp for materialized view %s: %s. Treating as NOT_MATERIALIZED.", materializedViewName, lastRefreshTimestampStr);
            return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of());
        }

        long currentTimestampMillis = session.getStartTime();
        if (lastRefreshTimestampMillis > currentTimestampMillis) {
            log.warn("Last refresh timestamp %d for materialized view %s is in the future (current time: %d). Treating as NOT_MATERIALIZED.",
                    lastRefreshTimestampMillis, materializedViewName, currentTimestampMillis);
            return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of());
        }

        Duration stalenessWindow = getOptionalDurationProperty(props, PRESTO_MATERIALIZED_VIEW_STALENESS_WINDOW).orElseGet(() -> new Duration(0, TimeUnit.SECONDS));
        long elapsedMillis = currentTimestampMillis - lastRefreshTimestampMillis;
        if (elapsedMillis <= stalenessWindow.toMillis()) {
            Optional<Long> lastFreshTime = Optional.of(lastRefreshTimestampMillis);
            return new MaterializedViewStatus(FULLY_MATERIALIZED, ImmutableMap.of(), lastFreshTime);
        }
        else {
            return new MaterializedViewStatus(NOT_MATERIALIZED, ImmutableMap.of());
        }
    }

    private Optional<List<TupleDomain<String>>> detectChangedPartitions(
            ConnectorSession session,
            SchemaTableName baseTable,
            long recordedSnapshotId,
            long currentSnapshotId)
    {
        Table baseIcebergTable = getIcebergTable(session, baseTable);
        PartitionSpec spec = baseIcebergTable.spec();

        if (spec.isUnpartitioned()) {
            // Optional.of(emptyList) = "the entire table is stale" (no per-partition predicates to stitch on).
            // This is distinct from Optional.empty() = "we cannot determine staleness" (bail out to NOT_MATERIALIZED).
            return Optional.of(ImmutableList.of());
        }

        for (PartitionField field : spec.fields()) {
            if (!field.transform().isIdentity()) {
                return Optional.of(ImmutableList.of());
            }
        }

        if (hasPartitionEvolution(baseIcebergTable, recordedSnapshotId, currentSnapshotId)) {
            return Optional.empty();
        }

        Optional<Set<StructLike>> changedPartitions = collectChangedPartitions(
                baseIcebergTable,
                recordedSnapshotId,
                currentSnapshotId);

        if (changedPartitions.isEmpty()) {
            return Optional.empty();
        }

        if (changedPartitions.get().size() > getMaterializedViewMaxChangedPartitions(session)) {
            return Optional.empty();
        }

        List<TupleDomain<String>> partitionConstraints = convertPartitionsToConstraints(
                session,
                baseIcebergTable,
                spec,
                changedPartitions.get());

        return Optional.of(partitionConstraints);
    }

    /**
     * Returns the snapshot id a bounded refresh should advance a base's watermark to, or empty
     * if no bounded target applies (V2 base, already at HEAD, watermark off HEAD's ancestry, or
     * unbounded). Callers fall through to HEAD with {@code orElse(currentSnapshotId)}.
     */
    static OptionalLong chooseTargetSnapshot(Table baseTable, long watermark, OptionalInt maxSnapshots)
    {
        Snapshot currentSnapshot = baseTable.currentSnapshot();
        if (currentSnapshot == null) {
            return OptionalLong.empty();
        }
        if (!supportsRowLineage(baseTable)) {
            return OptionalLong.empty();
        }
        long head = currentSnapshot.snapshotId();
        if (head == watermark) {
            return OptionalLong.empty();
        }
        // Without this guard, ancestorIdsBetween walks to the root when watermark isn't on HEAD's
        // ancestry (rollback, branch reset, sentinel 0, expired snapshot) and the caller rewinds.
        if (!isAncestorOf(baseTable, head, watermark)) {
            return OptionalLong.empty();
        }
        // ancestorIdsBetween returns HEAD-first over the half-open range (watermark, HEAD].
        List<Long> ancestorIds = ImmutableList.copyOf(ancestorIdsBetween(head, watermark, baseTable::snapshot));
        if (ancestorIds.isEmpty()) {
            return OptionalLong.empty();
        }
        if (maxSnapshots.isEmpty() || ancestorIds.size() <= maxSnapshots.getAsInt()) {
            return OptionalLong.of(ancestorIds.get(0));
        }
        return OptionalLong.of(ancestorIds.get(ancestorIds.size() - maxSnapshots.getAsInt()));
    }

    /**
     * Persisted MV property wins; otherwise session default applies.
     */
    static OptionalInt resolveMaxSnapshotsPerRefresh(ConnectorSession session, Map<String, String> viewProperties)
    {
        String persisted = viewProperties.get(PRESTO_MATERIALIZED_VIEW_MAX_SNAPSHOTS_PER_REFRESH);
        if (persisted != null) {
            return OptionalInt.of(parseInt(persisted));
        }
        return getMaterializedViewDefaultMaxSnapshotsPerRefresh(session);
    }

    private Optional<Set<StructLike>> collectChangedPartitions(
            Table icebergTable,
            long fromSnapshotId,
            long toSnapshotId)
    {
        // Check for operations that would make incremental partition detection unreliable.
        // IncrementalAppendScan only tracks files added by APPEND operations, so we must
        // reject any snapshot with an operation whose changes it cannot capture:
        // - APPEND: Safe - new files are tracked by IncrementalAppendScan
        // - REPLACE: Safe - files rewritten without changing data (compaction), no staleness
        // - OVERWRITE: Unsafe - adds and removes files, but IncrementalAppendScan only sees
        //   APPEND operations, so partitions affected by overwrites would be missed
        // - DELETE: Unsafe - data removed without adding new files, IncrementalAppendScan misses this
        long fromSequenceNumber = icebergTable.snapshot(fromSnapshotId).sequenceNumber();
        long toSequenceNumber = icebergTable.snapshot(toSnapshotId).sequenceNumber();
        for (Snapshot snapshot : icebergTable.snapshots()) {
            if (snapshot.sequenceNumber() > fromSequenceNumber &&
                    snapshot.sequenceNumber() <= toSequenceNumber) {
                String operation = snapshot.operation();
                if (!APPEND.equals(operation) && !REPLACE.equals(operation)) {
                    return Optional.empty();
                }
            }
        }

        Set<StructLike> partitions = new HashSet<>();

        IncrementalAppendScan scan = icebergTable.newIncrementalAppendScan()
                .fromSnapshotExclusive(fromSnapshotId)
                .toSnapshot(toSnapshotId);

        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            for (FileScanTask task : tasks) {
                partitions.add(task.file().partition());
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to scan changed partitions", e);
        }

        return Optional.of(ImmutableSet.copyOf(partitions));
    }

    private List<TupleDomain<String>> convertPartitionsToConstraints(
            ConnectorSession session,
            Table icebergTable,
            PartitionSpec spec,
            Set<StructLike> partitions)
    {
        List<TupleDomain<String>> constraints = new ArrayList<>();

        for (StructLike partition : partitions) {
            Map<String, Domain> domainMap = new HashMap<>();

            for (int i = 0; i < spec.fields().size(); i++) {
                PartitionField field = spec.fields().get(i);
                String sourceColumnName = icebergTable.schema().findColumnName(field.sourceId());

                if (sourceColumnName == null) {
                    throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                            format("Partition field %s references non-existent column ID %d", field.name(), field.sourceId()));
                }

                String normalizedColumnName = normalizeIdentifier(session, sourceColumnName);

                Object value = partition.get(i, Object.class);
                Type icebergType = icebergTable.schema().findType(field.sourceId());
                Domain domain = createDomainFromIcebergPartitionValue(value, icebergType, toPrestoType(icebergType, typeManager));
                domainMap.put(normalizedColumnName, domain);
            }

            if (!domainMap.isEmpty()) {
                constraints.add(TupleDomain.withColumnDomains(domainMap));
            }
        }

        return constraints;
    }

    private boolean hasPartitionEvolution(
            Table icebergTable,
            long fromSnapshotId,
            long toSnapshotId)
    {
        Snapshot fromSnapshot = icebergTable.snapshot(fromSnapshotId);
        if (fromSnapshot == null) {
            throw new PrestoException(ICEBERG_INVALID_SNAPSHOT_ID,
                    format("Base table snapshot %d no longer exists (possibly expired). Materialized view requires full refresh.", fromSnapshotId));
        }

        Snapshot toSnapshot = icebergTable.snapshot(toSnapshotId);
        if (toSnapshot == null) {
            throw new PrestoException(ICEBERG_INVALID_SNAPSHOT_ID,
                    format("Base table snapshot %d does not exist", toSnapshotId));
        }

        // Get partition spec IDs from manifests in each snapshot
        Set<Integer> fromSpecIds = fromSnapshot.allManifests(icebergTable.io()).stream()
                .map(ManifestFile::partitionSpecId)
                .collect(toImmutableSet());

        Set<Integer> toSpecIds = toSnapshot.allManifests(icebergTable.io()).stream()
                .map(ManifestFile::partitionSpecId)
                .collect(toImmutableSet());

        return !fromSpecIds.equals(toSpecIds);
    }

    @Override
    public ConnectorInsertTableHandle beginRefreshMaterializedView(
            ConnectorSession session,
            ConnectorTableHandle tableHandle)
    {
        shouldRunInAutoCommitTransaction("REFRESH MATERIALIZED VIEW");
        IcebergTableHandle icebergTableHandle = (IcebergTableHandle) tableHandle;

        if (icebergTableHandle.getMaterializedViewName().isEmpty()) {
            throw new IllegalStateException(format(
                    "beginRefreshMaterializedView called on non-materialized view table: %s",
                    icebergTableHandle.getSchemaTableName()));
        }

        SchemaTableName storageTableName = icebergTableHandle.getSchemaTableName();
        IcebergTableHandle storageTableHandle = getTableHandle(session, storageTableName);
        Table storageTable = getIcebergTable(session, storageTableName);
        validateGeospatialWrite(storageTable);
        UnknownUtils.validateWritable(storageTable.schema());
        SchemaTableName materializedViewName = icebergTableHandle.getMaterializedViewName().get();
        MaterializedViewStatus status = getMaterializedViewStatus(session, materializedViewName, TupleDomain.all());
        boolean fullRefreshRequired = !status.isFullyMaterialized()
                && (status.getPartitionsFromBaseTables().isEmpty()
                || status.getPartitionsFromBaseTables().values().stream()
                .anyMatch(p -> p.getPredicateDisjuncts().isEmpty()));

        IcebergWriteLocation writeLocation = getWriteLocation(session, storageTable);
        return new IcebergInsertTableHandle(
                storageTableHandle.getSchemaName(),
                storageTableHandle.getIcebergTableName(),
                toPrestoSchema(storageTable.schema(), typeManager),
                toPrestoPartitionSpec(storageTable.spec(), typeManager),
                getColumns(storageTable.schema(), storageTable.spec(), typeManager),
                writeLocation.getLocation(),
                writeLocation.isIncludePartitionPaths(),
                getFileFormat(storageTable),
                getCompressionCodec(session),
                writeLocation.getStorageProperties(),
                getSupportedSortFields(storageTable.schema(), storageTable.sortOrder()),
                Optional.of(materializedViewName),
                fullRefreshRequired);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishRefreshMaterializedView(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        IcebergInsertTableHandle icebergInsertHandle = (IcebergInsertTableHandle) insertHandle;
        SchemaTableName materializedViewName = icebergInsertHandle.getMaterializedViewName()
                .orElseThrow(() -> new IllegalStateException("finishRefreshMaterializedView called without materialized view name"));

        SchemaTableName storageTableName = new SchemaTableName(
                icebergInsertHandle.getSchemaName(),
                icebergInsertHandle.getTableName().getTableName());
        Table icebergTable = getIcebergTable(session, storageTableName);

        Optional<ConnectorOutputMetadata> result;
        if (fragments.isEmpty()) {
            transactionContext.commit();
            result = Optional.empty();
        }
        else {
            List<CommitTaskData> commitTasks = fragments.stream()
                    .map(slice -> commitTaskCodec.fromJson(slice.getBytes()))
                    .collect(toImmutableList());

            ImmutableSet.Builder<String> writtenFiles = ImmutableSet.builder();
            Consumer<DataFile> addFile;
            SnapshotUpdate<?> snapshotUpdate;
            if (icebergInsertHandle.isFullRefreshRequired()) {
                OverwriteFiles overwrite = icebergTable.newOverwrite();
                overwrite.overwriteByRowFilter(Expressions.alwaysTrue());
                addFile = overwrite::addFile;
                snapshotUpdate = overwrite;
            }
            else {
                ReplacePartitions replacePartitions = icebergTable.newReplacePartitions();
                addFile = replacePartitions::addFile;
                snapshotUpdate = replacePartitions;
            }

            for (CommitTaskData task : commitTasks) {
                PartitionSpec partitionSpec = icebergTable.specs().get(task.getPartitionSpecId());
                Type[] partitionColumnTypes = partitionSpec.fields().stream()
                        .map(field -> field.transform().getResultType(icebergTable.schema().findType(field.sourceId())))
                        .toArray(Type[]::new);
                handleFinishData(task, icebergTable, partitionSpec, partitionColumnTypes, addFile, writtenFiles);
            }
            try {
                snapshotUpdate.set(PRESTO_QUERY_ID, session.getQueryId());
                snapshotUpdate.commit();
            }
            catch (ValidationException e) {
                throw new PrestoException(ICEBERG_COMMIT_ERROR, "Failed to commit Iceberg update to table: " + icebergInsertHandle.getTableName(), e);
            }

            result = Optional.of(new HiveOutputMetadata(new HiveOutputInfo(commitTasks.stream()
                    .map(CommitTaskData::getPath)
                    .collect(toImmutableList()), icebergTable.location())));
        }

        Table storageTable = getIcebergTable(session, storageTableName);
        long newSnapshotId = storageTable.currentSnapshot() != null
                ? storageTable.currentSnapshot().snapshotId()
                : 0L;

        Optional<MaterializedViewDefinition> definition = getMaterializedView(session, materializedViewName);
        Map<String, String> properties = new HashMap<>();
        properties.put(PRESTO_MATERIALIZED_VIEW_LAST_REFRESH_SNAPSHOT_ID, String.valueOf(newSnapshotId));
        // Update last refresh timestamp to current time in milliseconds
        properties.put(PRESTO_MATERIALIZED_VIEW_LAST_REFRESH_TIMESTAMP, String.valueOf(System.currentTimeMillis()));

        Optional<IcebergViewMetadata> viewMetadata = getViewMetadata(session, materializedViewName);
        if (!viewMetadata.isPresent()) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Materialized view metadata not found for %s", materializedViewName));
        }
        Map<String, String> viewProperties = viewMetadata.get().getProperties();
        boolean useTimestampBasedStaleness = isTimestampBasedStalenessEnabled(viewProperties);

        // Only capture base table snapshots if NOT using timestamp-based staleness
        if (!useTimestampBasedStaleness && definition.isPresent()) {
            OptionalInt maxSnapshotsPerRefresh = resolveMaxSnapshotsPerRefresh(session, viewProperties);

            for (SchemaTableName baseTable : definition.get().getBaseTables()) {
                try {
                    Table baseIcebergTable = getIcebergTable(session, baseTable);
                    Snapshot baseHeadSnapshot = baseIcebergTable.currentSnapshot();
                    String key = getBaseTableViewPropertyName(baseTable);
                    if (baseHeadSnapshot == null) {
                        properties.put(key, "0");
                        continue;
                    }
                    long baseHeadId = baseHeadSnapshot.snapshotId();
                    String recordedSnapshotStr = viewProperties.get(key);
                    long recordedSnapshotId = recordedSnapshotStr == null ? 0L : parseLong(recordedSnapshotStr);
                    long newWatermark = chooseTargetSnapshot(baseIcebergTable, recordedSnapshotId, maxSnapshotsPerRefresh)
                            .orElse(baseHeadId);
                    properties.put(key, Long.toString(newWatermark));
                }
                catch (Exception e) {
                    log.warn(e, "Failed to capture snapshot for base table %s during refresh of materialized view %s", baseTable, materializedViewName);
                }
            }
        }

        if (fragments.isEmpty()) {
            // When no data was written, finishInsert already committed the transaction.
            // Callbacks registered after that commit won't execute, so update properties directly.
            updateIcebergViewProperties(session, materializedViewName, properties);
        }
        else {
            // Update materialized view should run after the data refresh of the underlying storage table
            this.transactionContext.registerCallback(() -> updateIcebergViewProperties(session, materializedViewName, properties));
        }

        return result;
    }

    private SchemaTableName getStorageTableName(ConnectorSession session, SchemaTableName viewName, Map<String, Object> properties)
    {
        String resolvedSchema = getStorageSchema(properties)
                .orElseGet(() -> getMaterializedViewDefaultStorageSchema(session).orElse(viewName.getSchemaName()));
        String tableName = getStorageTable(properties).orElseGet(() -> {
            String prefix = getMaterializedViewStoragePrefix(session);
            if (!resolvedSchema.equals(viewName.getSchemaName())) {
                String schema = viewName.getSchemaName();
                return prefix + schema.length() + "_" + schema + "__" + viewName.getTableName();
            }
            return prefix + viewName.getTableName();
        });
        return new SchemaTableName(resolvedSchema, tableName);
    }

    private String serializeColumnMappings(List<ColumnMapping> columnMappings)
    {
        return columnMappingsCodec.toJson(columnMappings);
    }

    private List<ColumnMapping> deserializeColumnMappings(String json)
    {
        return columnMappingsCodec.fromJson(json);
    }

    private String serializeSchemaTableNames(List<SchemaTableName> schemaTableNames)
    {
        return schemaTableNamesCodec.toJson(schemaTableNames);
    }

    private List<SchemaTableName> deserializeSchemaTableNames(String json)
    {
        try {
            return schemaTableNamesCodec.fromJson(json);
        }
        catch (IllegalArgumentException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Invalid base table name format: %s. Cause: %s", json, e.getMessage()), e);
        }
    }

    private String serializeBaseTableCatalogs(List<String> catalogs)
    {
        try {
            return STRING_LIST_CODEC.toJson(catalogs);
        }
        catch (IllegalArgumentException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Failed to serialize base table catalogs: %s", e.getMessage()), e);
        }
    }

    private List<String> deserializeBaseTableCatalogs(String json)
    {
        try {
            return STRING_LIST_CODEC.fromJson(json);
        }
        catch (IllegalArgumentException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW,
                    format("Invalid base table catalogs format: %s. Cause: %s", json, e.getMessage()), e);
        }
    }

    private boolean isTimestampBasedStalenessEnabled(Map<String, String> props)
    {
        return Boolean.parseBoolean(props.getOrDefault(PRESTO_MATERIALIZED_VIEW_USE_TIMESTAMP_BASED_STALENESS, "false"));
    }

    private static String getBaseTableViewPropertyName(SchemaTableName baseTable)
    {
        return format("%s%s.%s", PRESTO_MATERIALIZED_VIEW_BASE_SNAPSHOT_PREFIX, baseTable.getSchemaName(), baseTable.getTableName());
    }

    private static String getRequiredMaterializedViewProperty(Map<String, String> viewProperties, String propertyKey)
    {
        String value = viewProperties.get(propertyKey);
        if (value == null) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW, format("Materialized view missing required property: %s", propertyKey));
        }
        return value;
    }

    private static <T extends Enum<T>> Optional<T> getOptionalEnumProperty(Map<String, String> viewProperties, String propertyKey, Class<T> enumClass)
    {
        String value = viewProperties.get(propertyKey);
        if (value == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(Enum.valueOf(enumClass, value));
        }
        catch (IllegalArgumentException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW, format("Invalid materialized view property %s: %s", propertyKey, value));
        }
    }

    private static Optional<Duration> getOptionalDurationProperty(Map<String, String> viewProperties, String propertyKey)
    {
        String value = viewProperties.get(propertyKey);
        if (value == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(Duration.valueOf(value));
        }
        catch (IllegalArgumentException e) {
            throw new PrestoException(ICEBERG_INVALID_MATERIALIZED_VIEW, format("Invalid materialized view property %s: %s", propertyKey, value));
        }
    }

    private boolean viewExists(ConnectorSession session, ConnectorTableMetadata viewMetadata)
    {
        return getViewMetadata(session, viewMetadata.getTable()).isPresent();
    }

    @Override
    public void setColumnType(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle, com.facebook.presto.common.type.Type type)
    {
        IcebergTableHandle table = (IcebergTableHandle) tableHandle;
        IcebergColumnHandle column = (IcebergColumnHandle) columnHandle;

        Table icebergTable = getIcebergTable(session, table.getSchemaTableName());
        ColumnMetadata columnMetadataSource = getColumnMetadata(session, icebergTable, column.getName());
        try {
            icebergTable.updateSchema()
                    .updateColumn(column.getName(), toIcebergType(type).asPrimitiveType())
                    .commit();
        }
        catch (RuntimeException e) {
            throw new PrestoException(ICEBERG_INCOMPATIBLE_COLUMN_TYPE, "Failed to set column type: " + firstNonNull(e.getMessage(), e), e);
        }
        ColumnMetadata columnMetadataTarget = columnMetadataSource.toBuilder().setType(type).build();
        derivedColumnOperations(icebergTable, Optional.of(columnMetadataSource), columnMetadataTarget, DerivedColumnOperationType.UPDATE);
    }

    @Override
    public void setFieldType(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle, List<String> fieldPath, com.facebook.presto.common.type.Type type)
    {
        IcebergTableHandle table = (IcebergTableHandle) tableHandle;
        verify(table.getIcebergTableName().getTableType() == DATA, "only the data table can have field types changed");
        validateNoBranchSpecified(table, "SET DATA TYPE");
        IcebergColumnHandle column = (IcebergColumnHandle) columnHandle;

        Table icebergTable = getIcebergTable(session, table.getSchemaTableName());
        ColumnMetadata columnMetadataSource = getColumnMetadata(session, icebergTable, column.getName());

        // Build the full path: top-level column name followed by the nested fieldPath elements.
        List<String> fullPath = ImmutableList.<String>builder()
                .add(column.getName())
                .addAll(fieldPath)
                .build();
        String fullPathString = String.join(".", fullPath);
        Schema schema = icebergTable.schema();
        NestedField field = findNestedField(schema, fullPath)
                .orElseThrow(() -> new PrestoException(COLUMN_NOT_FOUND,
                        format("Cannot find nested field '%s' in table '%s'", fullPathString, table.getSchemaTableName())));

        try {
            icebergTable.updateSchema()
                    .updateColumn(schema.findColumnName(field.fieldId()), toIcebergType(type).asPrimitiveType())
                    .commit();
        }
        catch (RuntimeException e) {
            throw new PrestoException(ICEBERG_INCOMPATIBLE_COLUMN_TYPE, "Failed to set field type: " + firstNonNull(e.getMessage(), e), e);
        }
        Table updatedIcebergTable = getIcebergTable(session, table.getSchemaTableName());
        ColumnMetadata columnMetadataTarget = getColumnMetadata(session, updatedIcebergTable, column.getName());
        derivedColumnOperations(updatedIcebergTable, Optional.of(columnMetadataSource), columnMetadataTarget, DerivedColumnOperationType.UPDATE);
    }

    @Override
    public void dropConstraint(ConnectorSession session, ConnectorTableHandle tableHandle, Optional<String> constraintName, Optional<String> columnName)
    {
        if (!columnName.isPresent()) {
            throw new PrestoException(NOT_SUPPORTED, "Iceberg does not support named constraints; only NOT NULL constraints identified by column are supported");
        }
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have constraints dropped");
        validateNoBranchSpecified(handle, "ALTER COLUMN DROP NOT NULL");
        updateColumnNullability(session, handle, columnName.get(), false);
    }

    @Override
    public void addConstraint(ConnectorSession session, ConnectorTableHandle tableHandle, TableConstraint<String> constraint)
    {
        verify(constraint instanceof NotNullConstraint, "only NOT NULL constraints can be added, found %s", constraint.getClass().getSimpleName());
        IcebergTableHandle handle = (IcebergTableHandle) tableHandle;
        verify(handle.getIcebergTableName().getTableType() == DATA, "only the data table can have constraints added");
        validateNoBranchSpecified(handle, "ALTER COLUMN SET NOT NULL");
        updateColumnNullability(session, handle, getOnlyElement(constraint.getColumns()), true);
    }

    /**
     * Only top-level schema columns can be altered. {@code _row_id} and {@code _last_updated_sequence_number}
     * reach here as regular column handles, but they are metadata columns, not part of the schema.
     */
    private void updateColumnNullability(ConnectorSession session, IcebergTableHandle handle, String columnName, boolean required)
    {
        SchemaTableName tableName = handle.getSchemaTableName();
        String operation = required ? "set" : "drop";
        Table icebergTable = getIcebergTable(session, tableName);
        Optional<NestedField> loadedField = findTopLevelColumnIfPresent(icebergTable.schema(), columnName);
        if (!loadedField.isPresent()) {
            // The engine has already resolved the column against this schema, so only a metadata column is missing from it.
            verify(MetadataColumns.isMetadataColumn(columnName), "column %s is neither in the schema nor a metadata column", columnName);
            throw new PrestoException(NOT_SUPPORTED, format("Cannot %s NOT NULL on metadata column '%s'", operation, columnName));
        }
        if (required && loadedField.get().isRequired()) {
            return;
        }
        if (!required && loadedField.get().isOptional()) {
            throw new PrestoException(NOT_FOUND, format("Not Null constraint not found on column %s", columnName));
        }
        if (!required && icebergTable.schema().identifierFieldIds().contains(loadedField.get().fieldId())) {
            throw new PrestoException(NOT_SUPPORTED, format("Cannot drop NOT NULL on column '%s': it is an identifier field of table '%s'", columnName, tableName));
        }
        if (required && !loadedField.get().type().isPrimitiveType()) {
            throw new PrestoException(NOT_SUPPORTED, format("Cannot set NOT NULL on column '%s': only columns of primitive types are supported", columnName));
        }
        // Open the update so the NULL check reads the metadata this change commits on. A failure after this point leaves
        // the update uncommitted in the Iceberg transaction, which can then never commit; Presto fails its transaction on
        // any statement error, so it is never committed.
        UpdateSchema updateSchema = icebergTable.updateSchema();
        NestedField field = icebergTable.schema().findField(loadedField.get().fieldId());
        if (field == null) {
            throw new PrestoException(COLUMN_NOT_FOUND, format("Cannot %s NOT NULL: column '%s' does not exist in table '%s'", operation, columnName, tableName));
        }
        if (required) {
            verifyNoNullValues(icebergTable, field, columnName, tableName);
            // Iceberg treats optional -> required as an incompatible change.
            updateSchema.allowIncompatibleChanges().requireColumn(field.name());
        }
        else {
            updateSchema.makeColumnOptional(field.name());
        }
        updateSchema.commit();
    }

    /**
     * Checks every branch head, since branches are read with the current schema.
     * NULL counts are recorded at write time and ignore delete files.
     */
    private static void verifyNoNullValues(Table icebergTable, NestedField field, String columnName, SchemaTableName tableName)
    {
        List<NestedField> fields = ImmutableList.of(field);
        Map<Integer, Long> lastSequenceNumbersWithoutFields = lastSequenceNumbersWithoutFields(icebergTable, fields);
        Set<Long> checkedSnapshotIds = new HashSet<>();
        for (Map.Entry<String, SnapshotRef> ref : icebergTable.refs().entrySet()) {
            if (!ref.getValue().isBranch() || !checkedSnapshotIds.add(ref.getValue().snapshotId())) {
                continue;
            }
            String branchName = ref.getKey();
            Optional<DataFile> file = findDataFileWithNullValues(icebergTable.newScan().useRef(branchName), fields, ImmutableSet.of(field.fieldId()), lastSequenceNumbersWithoutFields)
                    .map(Map.Entry::getValue);
            if (!file.isPresent()) {
                continue;
            }
            Map<Integer, Long> nullCounts = file.get().nullValueCounts();
            if (nullCounts == null || !nullCounts.containsKey(field.fieldId())) {
                throw new PrestoException(NOT_SUPPORTED, format(
                        "Cannot set NOT NULL on column '%s' of table '%s': data file '%s' on branch '%s' has no NULL count for the column",
                        columnName, tableName, file.get().location(), branchName));
            }
            // rewrite_data_files rewrites only the main branch.
            String remedy = MAIN_BRANCH.equals(branchName)
                    ? "Update or delete those rows, then run rewrite_data_files with the rewrite-all option"
                    : "Drop or replace the branch";
            throw new PrestoException(CONSTRAINT_VIOLATION, format(
                    "Cannot set NOT NULL on column '%s' of table '%s': data file '%s' on branch '%s' has NULL values in the column. %s",
                    columnName, tableName, file.get().location(), branchName, remedy));
        }
    }

    protected void openCreateTableTransaction(SchemaTableName tableName, Transaction transaction)
    {
        transactionContext.registerTransaction(tableName, transaction);
    }

    private enum DerivedColumnOperationType
    {
        ADD, DROP, RENAME, UPDATE
    }

    private void derivedColumnOperations(Table icebergTable, Optional<ColumnMetadata> source, ColumnMetadata target, DerivedColumnOperationType op)
    {
        int targetFieldId = icebergTable.schema().findField(target.getName()).fieldId();
        DerivedColumnSpecList existingDerivedColumnsSpecs = IcebergUtil.getDerivedColumnSpec(icebergTable);
        Optional<DerivedColumnSpecList> updatedDerivedColumnsSpecs = Optional.empty();
        switch (requireNonNull(op)) {
            case ADD: {
                if (target.getDerivedColumnSpec().isPresent()) {
                    DerivedColumnSpec derivedColumnSpec =
                            DerivedColumnSpec.buildFrom(target.getDerivedColumnSpec().get()).setDerivedColumnFieldId(targetFieldId).build();
                    List<DerivedColumnSpec> expressionSpecs =
                            ImmutableList.<DerivedColumnSpec>builder().addAll(existingDerivedColumnsSpecs.getDerivedColumnSpecs()).add(derivedColumnSpec).build();
                    updatedDerivedColumnsSpecs = Optional.of(new DerivedColumnSpecList(expressionSpecs));
                }
            }
            break;

            case DROP:
                if (!existingDerivedColumnsSpecs.getDerivedColumnSpecs().isEmpty() && target.getDerivedColumnSpec().isPresent()) {
                    List<DerivedColumnSpec> filteredSpecs = existingDerivedColumnsSpecs.getDerivedColumnSpecs().stream()
                            .filter(spec -> !spec.getDerivedColumnName().equals(target.getName())).collect(toImmutableList());
                    updatedDerivedColumnsSpecs = Optional.of(new DerivedColumnSpecList(filteredSpecs));
                }
                break;
            case RENAME:
                if (!existingDerivedColumnsSpecs.getDerivedColumnSpecs().isEmpty() && source.isPresent() && source.get().getDerivedColumnSpec().isPresent()) {
                    List<DerivedColumnSpec> filteredSpecs = existingDerivedColumnsSpecs.getDerivedColumnSpecs().stream()
                            .filter(spec -> !spec.getDerivedColumnName().equals(source.get().getName())).collect(toImmutableList());
                    DerivedColumnSpec sourceDerivedColumnSpec = source.get().getDerivedColumnSpec().get();
                    checkInvalidDerivedColumnSpec(sourceDerivedColumnSpec.getDerivedColumnFieldId() == targetFieldId,
                            "Derived column %s is not in sync with it's configuration - fieldIds changed. Expected :%s , actual :%s",
                            target.getName(), sourceDerivedColumnSpec.getDerivedColumnFieldId(), targetFieldId);
                    checkInvalidDerivedColumnSpec(sourceDerivedColumnSpec.getDerivedColumnReturnType().equals(target.getType().getTypeSignature().toString()),
                            "Derived column %s is not in sync with it's configuration - return type changed. Expected :%s , actual :%s",
                            target.getName(), sourceDerivedColumnSpec.getDerivedColumnReturnType(), target.getType().getTypeSignature().toString());
                    DerivedColumnSpec renamedColumnSpec = DerivedColumnSpec.buildFrom(sourceDerivedColumnSpec).setDerivedColumnName(target.getName()).build();
                    updatedDerivedColumnsSpecs = Optional.of(new DerivedColumnSpecList(ImmutableList.<DerivedColumnSpec>builder().addAll(filteredSpecs).add(renamedColumnSpec).build()));
                }
                break;
            case UPDATE:
                checkState(source.isPresent());
                if (!existingDerivedColumnsSpecs.getDerivedColumnSpecs().isEmpty() && source.get().getDerivedColumnSpec().isPresent()) {
                    List<DerivedColumnSpec> filteredSpecs = existingDerivedColumnsSpecs.getDerivedColumnSpecs().stream()
                            .filter(spec -> !spec.getDerivedColumnName().equals(source.get().getName())).collect(toImmutableList());
                    checkState(target.getDerivedColumnSpec().isPresent(), "target column must have derived column spec, the update should not remove it.");
                    DerivedColumnSpec targetDerivedColumnSpec = target.getDerivedColumnSpec().get();
                    checkInvalidDerivedColumnSpec(targetDerivedColumnSpec.getDerivedColumnFieldId() == icebergTable.schema().findField(source.get().getName()).fieldId(),
                            "Derived column %s is not in sync with it's configuration - fieldIds changed. Expected :%s , actual :%s",
                            target.getName(), targetDerivedColumnSpec.getDerivedColumnFieldId(), icebergTable.schema().findField(source.get().getName()).fieldId());
                    checkInvalidDerivedColumnSpec(source.get().getDerivedColumnSpec().get().getDerivedColumnReturnType().equals(source.get().getType().getTypeSignature().toString()),
                            "Derived column %s is not in sync with it's configuration - return type changed. Expected :%s , actual :%s",
                            target.getName(), source.get().getDerivedColumnSpec().get().getDerivedColumnReturnType(), source.get().getType().getTypeSignature().toString());
                    DerivedColumnSpec modifiedSpec = DerivedColumnSpec.buildFrom(targetDerivedColumnSpec).setDerivedColumnReturnType(target.getType().getTypeSignature().toString()).build();
                    updatedDerivedColumnsSpecs = Optional.of(new DerivedColumnSpecList(ImmutableList.<DerivedColumnSpec>builder().addAll(filteredSpecs).add(modifiedSpec).build()));
                }
                break;
            default:
                throw new IllegalStateException(format("Illegal operation found: %s", op));
        }
        updatedDerivedColumnsSpecs.ifPresent(specList -> {
            checkInvalidDerivedColumnSpec(specList.validateFieldIds(), "derived column spec should have valid fieldIds for table: %s",
                    icebergTable.name());
            if (specList.getDerivedColumnSpecs().isEmpty()) {
                icebergTable.updateProperties().remove(DERIVED_COLUMN_EXPRESSION_SPEC).commit();
            }
            else {
                icebergTable.updateProperties().set(DERIVED_COLUMN_EXPRESSION_SPEC, DERIVED_COLUMN_SPEC_JSON_CODEC.toJson(specList)).commit();
            }
        });
    }

    /**
     * Check and ensure that the specified statement can only run in a transaction with autocommit context set to true.
     */
    protected void shouldRunInAutoCommitTransaction(String statement)
    {
        if (!transactionContext.isAutoCommitContext()) {
            throw new PrestoException(ICEBERG_TRANSACTION_CONFLICT_ERROR, statement + " cannot be called within a transaction (use autocommit mode) in Iceberg connector.");
        }
    }
}
