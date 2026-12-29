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
package com.facebook.presto.execution;

import com.facebook.presto.Session;
import com.facebook.presto.common.CatalogSchemaName;
import com.facebook.presto.common.QualifiedObjectName;
import com.facebook.presto.common.type.RowType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.common.type.TypeSignature;
import com.facebook.presto.metadata.AbstractMockMetadata;
import com.facebook.presto.metadata.CatalogManager;
import com.facebook.presto.metadata.FunctionAndTypeManager;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorId;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.MaterializedViewDefinition;
import com.facebook.presto.spi.SchemaTableName;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.spi.TableMetadata;
import com.facebook.presto.spi.TestingColumnHandle;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.analyzer.MetadataResolver;
import com.facebook.presto.spi.analyzer.ViewDefinition;
import com.facebook.presto.spi.connector.ConnectorCapabilities;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.spi.security.AllowAllAccessControl;
import com.facebook.presto.sql.analyzer.SemanticException;
import com.facebook.presto.sql.tree.NodeLocation;
import com.facebook.presto.sql.tree.QualifiedName;
import com.facebook.presto.sql.tree.SetColumnType;
import com.facebook.presto.testing.TestingMetadata.TestingTableHandle;
import com.facebook.presto.testing.TestingTransactionHandle;
import com.facebook.presto.transaction.TransactionManager;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.facebook.airlift.concurrent.MoreFutures.getFutureValue;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.DecimalType.createDecimalType;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.metadata.FunctionAndTypeManager.createTestFunctionAndTypeManager;
import static com.facebook.presto.spi.connector.ConnectorCapabilities.SUPPORTS_DERIVED_COLUMNS;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.PERSISTENT;
import static com.facebook.presto.testing.TestingSession.createBogusTestingCatalog;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static com.facebook.presto.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Test(singleThreaded = true)
public class TestSetColumnTypeTask
{
    private static final String CATALOG_NAME = "catalog";
    private static final String SCHEMA = "schema";

    private Session testSession;
    private TransactionManager transactionManager;
    private MockMetadata metadata;

    @BeforeMethod
    public void setUp()
    {
        CatalogManager catalogManager = new CatalogManager();
        catalogManager.registerCatalog(createBogusTestingCatalog(CATALOG_NAME));
        transactionManager = createTestTransactionManager(catalogManager);
        testSession = testSessionBuilder()
                .setTransactionId(transactionManager.beginTransaction(false))
                .build();
        ConnectorId connectorId = catalogManager.getCatalog(CATALOG_NAME).get().getConnectorId();
        metadata = new MockMetadata(createTestFunctionAndTypeManager(), connectorId);
    }

    @Test
    public void testSetDataTypeNotExistingTable()
    {
        assertThatThrownBy(() -> getFutureValue(executeSetColumnType(
                QualifiedName.of(CATALOG_NAME, SCHEMA, "not_existing_table"),
                QualifiedName.of("test"),
                "INTEGER",
                false)));
    }

    @Test
    public void testSetDataTypeNotExistingTableIfExists()
    {
        getFutureValue(executeSetColumnType(
                QualifiedName.of(CATALOG_NAME, SCHEMA, "not_existing_table"),
                QualifiedName.of("test"),
                "INTEGER",
                true));
        // no exception
    }

    @Test
    public void testSetDataTypeNestedColumn()
    {
        getFutureValue(executeSetColumnType(
                QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"),
                QualifiedName.of("info", "age"),
                "BIGINT",
                false));
        assertThat(metadata.getFieldPath()).containsExactly("age");
        assertThat(metadata.getFieldColumn()).isEqualTo("info");
    }

    @Test
    public void testSetDataTypeTopLevelColumn()
    {
        getFutureValue(executeSetColumnType(
                QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"),
                QualifiedName.of("info"),
                "BIGINT",
                false));
        assertThat(metadata.getFieldPath()).isNull();
        assertThat(metadata.isColumnTypeSet()).isTrue();
    }

    @Test
    public void testSetDataTypeNotExistingColumn()
    {
        assertThatThrownBy(() -> getFutureValue(executeSetColumnType(
                QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"),
                QualifiedName.of("not_existing_column"),
                "INTEGER",
                false)));
    }

    @Test
    public void testSetDataTypeOfColumnReferencedByDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        assertThatThrownBy(() -> getFutureValue(executeSetColumnType(QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"), QualifiedName.of("c"), "DOUBLE", false)))
                .isInstanceOf(SemanticException.class)
                .hasMessage("line 1:2: Cannot change the type of column 'c': derived columns 'c_doubled', 'amount' depend on it");
        assertThat(metadata.isColumnTypeSet()).isFalse();
    }

    @Test
    public void testSetDataTypeOfDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        // The expression is of type decimal(11,1), which still fits the wider column
        getFutureValue(executeSetColumnType(QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"), QualifiedName.of("amount"), "DECIMAL(19,2)", false));
        assertThat(metadata.isColumnTypeSet()).isTrue();
    }

    @Test
    public void testSetDataTypeOfDerivedColumnToTypeItsExpressionDoesNotFit()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        assertThatThrownBy(() -> getFutureValue(executeSetColumnType(QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"), QualifiedName.of("amount"), "DECIMAL(10,2)", false)))
                .isInstanceOf(SemanticException.class)
                .hasMessage("line 1:2: Derived column 'amount' is of type decimal(10,2), but its expression is of type decimal(11,1)");
        assertThat(metadata.isColumnTypeSet()).isFalse();
    }

    @Test
    public void testSetDataTypeOfFieldReferencedByDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        assertThatThrownBy(() -> getFutureValue(executeSetColumnType(QualifiedName.of(CATALOG_NAME, SCHEMA, "existing_table"), QualifiedName.of("info", "age"), "BIGINT", false)))
                .isInstanceOf(SemanticException.class)
                .hasMessage("line 1:2: Cannot alter nested fields of column 'info': derived column 'info_age' depends on it");
        assertThat(metadata.getFieldPath()).isNull();
    }

    private ListenableFuture<Void> executeSetColumnType(QualifiedName table, QualifiedName column, String type, boolean exists)
    {
        return new SetColumnTypeTask(metadata)
                .execute(new SetColumnType(new NodeLocation(1, 1), table, column, type, exists),
                        transactionManager, metadata, new AllowAllAccessControl(),
                        testSession, ImmutableList.of(), WarningCollector.NOOP, null);
    }

    private static final class MockMetadata
            extends AbstractMockMetadata
    {
        // c_doubled and amount are derived from c, and info_age from info
        private static final List<ColumnMetadata> COLUMNS = ImmutableList.of(
                ColumnMetadata.builder().setName("info").setType(RowType.from(ImmutableList.of(RowType.field("age", INTEGER)))).build(),
                ColumnMetadata.builder().setName("c").setType(BIGINT).build(),
                derivedColumn("c_doubled", BIGINT, "c * 2"),
                derivedColumn("amount", createDecimalType(12, 2), "(CAST(c AS decimal(8,0)) * DECIMAL '10.5')"),
                derivedColumn("info_age", INTEGER, "info.age"));

        private final FunctionAndTypeManager functionAndTypeManager;
        private final TableHandle tableHandle;
        private Set<ConnectorCapabilities> connectorCapabilities = ImmutableSet.of();

        private List<String> fieldPath;
        private String fieldColumn;
        private boolean columnTypeSet;

        MockMetadata(FunctionAndTypeManager functionAndTypeManager, ConnectorId connectorId)
        {
            this.functionAndTypeManager = functionAndTypeManager;
            this.tableHandle = new TableHandle(connectorId, new TestingTableHandle(), TestingTransactionHandle.create(), Optional.empty());
        }

        @Override
        public MetadataResolver getMetadataResolver(Session session)
        {
            MetadataResolver base = super.getMetadataResolver(session);
            return new MetadataResolver()
            {
                @Override
                public boolean catalogExists(String catalogName)
                {
                    return base.catalogExists(catalogName);
                }

                @Override
                public boolean schemaExists(CatalogSchemaName schemaName)
                {
                    return base.schemaExists(schemaName);
                }

                @Override
                public Optional<TableHandle> getTableHandle(QualifiedObjectName tableName)
                {
                    return tableName.getObjectName().equals("existing_table") ? Optional.of(tableHandle) : Optional.empty();
                }

                @Override
                public List<ColumnMetadata> getColumns(TableHandle t)
                {
                    return base.getColumns(t);
                }

                @Override
                public Map<String, ColumnHandle> getColumnHandles(TableHandle t)
                {
                    return base.getColumnHandles(t);
                }

                @Override
                public Optional<ViewDefinition> getView(QualifiedObjectName v)
                {
                    return base.getView(v);
                }

                @Override
                public Optional<MaterializedViewDefinition> getMaterializedView(QualifiedObjectName v)
                {
                    return base.getMaterializedView(v);
                }
            };
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(Session session, TableHandle tableHandle)
        {
            return COLUMNS.stream()
                    .collect(toImmutableMap(ColumnMetadata::getName, column -> new TestingColumnHandle(column.getName())));
        }

        @Override
        public TableMetadata getTableMetadata(Session session, TableHandle tableHandle)
        {
            return new TableMetadata(tableHandle.getConnectorId(), new ConnectorTableMetadata(new SchemaTableName(SCHEMA, "existing_table"), COLUMNS));
        }

        @Override
        public Set<ConnectorCapabilities> getConnectorCapabilities(Session session, ConnectorId catalogName)
        {
            return connectorCapabilities;
        }

        void setConnectorCapabilities(ConnectorCapabilities... connectorCapabilities)
        {
            this.connectorCapabilities = ImmutableSet.copyOf(connectorCapabilities);
        }

        @Override
        public FunctionAndTypeManager getFunctionAndTypeManager()
        {
            return functionAndTypeManager;
        }

        @Override
        public Type getType(TypeSignature signature)
        {
            return functionAndTypeManager.getType(signature);
        }

        private static ColumnMetadata derivedColumn(String name, Type type, String expression)
        {
            return ColumnMetadata.builder()
                    .setName(name)
                    .setType(type)
                    .setDerivedColumnSpec(Optional.of(new DerivedColumnSpec(PERSISTENT, expression, name, 1, type.getTypeSignature().toString())))
                    .build();
        }

        @Override
        public void setColumnType(Session session, TableHandle tableHandle, ColumnHandle columnHandle, Type type)
        {
            this.columnTypeSet = true;
        }

        @Override
        public void setFieldType(Session session, TableHandle tableHandle, ColumnHandle columnHandle, List<String> fieldPath, Type type)
        {
            this.fieldPath = fieldPath;
            this.fieldColumn = ((TestingColumnHandle) columnHandle).getName();
        }

        List<String> getFieldPath()
        {
            return fieldPath;
        }

        String getFieldColumn()
        {
            return fieldColumn;
        }

        boolean isColumnTypeSet()
        {
            return columnTypeSet;
        }
    }
}
