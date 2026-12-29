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
import com.facebook.presto.execution.warnings.WarningCollectorConfig;
import com.facebook.presto.metadata.AbstractMockMetadata;
import com.facebook.presto.metadata.Catalog;
import com.facebook.presto.metadata.CatalogManager;
import com.facebook.presto.metadata.ColumnPropertyManager;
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
import com.facebook.presto.spi.analyzer.MetadataResolver;
import com.facebook.presto.spi.analyzer.ViewDefinition;
import com.facebook.presto.spi.connector.ColumnPosition;
import com.facebook.presto.spi.connector.ConnectorCapabilities;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.spi.security.AccessDeniedException;
import com.facebook.presto.spi.security.AllowAllAccessControl;
import com.facebook.presto.sql.analyzer.SemanticException;
import com.facebook.presto.sql.parser.ParsingOptions;
import com.facebook.presto.sql.parser.SqlParser;
import com.facebook.presto.sql.tree.AddColumn;
import com.facebook.presto.sql.tree.ColumnDefinition;
import com.facebook.presto.sql.tree.ColumnPosition.After;
import com.facebook.presto.sql.tree.ColumnPosition.First;
import com.facebook.presto.sql.tree.Identifier;
import com.facebook.presto.sql.tree.QualifiedName;
import com.facebook.presto.testing.TestingAccessControlManager;
import com.facebook.presto.testing.TestingMetadata.TestingTableHandle;
import com.facebook.presto.testing.TestingTransactionHandle;
import com.facebook.presto.testing.TestingWarningCollector;
import com.facebook.presto.testing.TestingWarningCollectorConfig;
import com.facebook.presto.transaction.TransactionManager;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.facebook.airlift.concurrent.MoreFutures.getFutureValue;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static com.facebook.presto.metadata.FunctionAndTypeManager.createTestFunctionAndTypeManager;
import static com.facebook.presto.spi.connector.ConnectorCapabilities.SUPPORTS_DERIVED_COLUMNS;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.PERSISTENT;
import static com.facebook.presto.sql.QueryUtil.identifier;
import static com.facebook.presto.sql.parser.ParsingOptions.DecimalLiteralTreatment.AS_DECIMAL;
import static com.facebook.presto.testing.TestingAccessControlManager.TestingPrivilegeType.ADD_COLUMN;
import static com.facebook.presto.testing.TestingAccessControlManager.TestingPrivilegeType.ALTER_COLUMN;
import static com.facebook.presto.testing.TestingAccessControlManager.privilege;
import static com.facebook.presto.testing.TestingSession.createBogusTestingCatalog;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static com.facebook.presto.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

@Test(singleThreaded = true)
public class TestAddColumnTask
{
    private static final String CATALOG_NAME = "catalog";
    private static final String TABLE_NAME = "test_table";
    private static final SqlParser SQL_PARSER = new SqlParser();
    // What the table metadata reports; s_lower and info_name are derived columns
    private static final List<ColumnMetadata> TABLE_COLUMNS = ImmutableList.of(
            ColumnMetadata.builder().setName("x").setType(BIGINT).build(),
            ColumnMetadata.builder().setName("s").setType(VARCHAR).build(),
            ColumnMetadata.builder().setName("info").setType(RowType.from(ImmutableList.of(RowType.field("name", VARCHAR)))).build(),
            ColumnMetadata.builder().setName("hidden").setType(BIGINT).setHidden(true).build(),
            ColumnMetadata.builder().setName("s_lower").setType(VARCHAR)
                    .setDerivedColumnSpec(Optional.of(new DerivedColumnSpec(PERSISTENT, "lower(s)", "s_lower", 5, "varchar")))
                    .build(),
            ColumnMetadata.builder().setName("info_name").setType(VARCHAR)
                    .setDerivedColumnSpec(Optional.of(new DerivedColumnSpec(PERSISTENT, "info.name", "info_name", 6, "varchar")))
                    .build());

    private TransactionManager transactionManager;
    private Session testSession;
    private MockMetadata metadata;
    private final TestingWarningCollector warningCollector = new TestingWarningCollector(new WarningCollectorConfig(), new TestingWarningCollectorConfig().setAddWarnings(true));

    @BeforeMethod
    public void setUp()
    {
        CatalogManager catalogManager = new CatalogManager();
        transactionManager = createTestTransactionManager(catalogManager);
        Catalog testCatalog = createBogusTestingCatalog(CATALOG_NAME);
        catalogManager.registerCatalog(testCatalog);
        ColumnPropertyManager columnPropertyManager = new ColumnPropertyManager();
        columnPropertyManager.addProperties(testCatalog.getConnectorId(), emptyList());
        testSession = testSessionBuilder()
                .setCatalog(CATALOG_NAME)
                .setSchema("schema")
                .setTransactionId(transactionManager.beginTransaction(false))
                .build();
        metadata = new MockMetadata(createTestFunctionAndTypeManager(), columnPropertyManager, testCatalog.getConnectorId());
    }

    @Test
    public void testAddColumnWithoutPositionAppends()
    {
        execute(addColumn());
        assertEquals(metadata.getReceivedPosition(), new ColumnPosition.Last());
    }

    @Test
    public void testAddColumnFirst()
    {
        execute(addColumn(new First()));
        assertEquals(metadata.getReceivedPosition(), new ColumnPosition.First());
    }

    @Test
    public void testAddColumnAfter()
    {
        execute(addColumn(new After(identifier("x"))));
        assertEquals(metadata.getReceivedPosition(), new ColumnPosition.After("x"));
    }

    @Test
    public void testAddColumnAfterIsNormalized()
    {
        // The connector receives the normalized name, so it can look the target up in its own column map
        execute(addColumn(new After(new Identifier("X", true))));
        assertEquals(metadata.getReceivedPosition(), new ColumnPosition.After("x"));

        // An unquoted identifier is normalized the same way
        execute(addColumn(new After(new Identifier("X", false))));
        assertEquals(metadata.getReceivedPosition(), new ColumnPosition.After("x"));
    }

    @Test(expectedExceptions = SemanticException.class, expectedExceptionsMessageRegExp = ".*Column 'missing' does not exist")
    public void testAddColumnAfterMissingColumn()
    {
        execute(addColumn(new After(identifier("missing"))));
    }

    /**
     * A hidden column is in getColumnHandles but is not part of the table's column order, so it is rejected
     * here rather than being pushed down for every connector to reject on its own. The error says the column
     * is hidden rather than that it does not exist, matching how DROP COLUMN and RENAME COLUMN report it.
     */
    @Test(expectedExceptions = SemanticException.class, expectedExceptionsMessageRegExp = ".*Cannot position a column after hidden column 'hidden'")
    public void testAddColumnAfterHiddenColumn()
    {
        execute(addColumn(new After(identifier("hidden"))));
    }

    // Verify nested type errors preserve the original qualified-name casing.
    @Test
    public void testNestedAddColumnTypeMismatchPreservesOriginalCasing()
    {
        QualifiedName nestedName = QualifiedName.of(ImmutableList.of(
                new Identifier("Info", true),
                new Identifier("Score", true)));
        ColumnDefinition nestedColumn = new ColumnDefinition(
                nestedName,
                "not_a_real_type",
                true,
                emptyList(),
                Optional.empty());
        AddColumn statement = new AddColumn(
                QualifiedName.of(TABLE_NAME),
                nestedColumn,
                false,
                false);

        try {
            getFutureValue(new AddColumnTask().execute(
                    statement, transactionManager, metadata, new AllowAllAccessControl(), testSession, emptyList(), warningCollector, ""));
            fail("Expected SemanticException for unknown type");
        }
        catch (SemanticException e) {
            assertTrue(e.getMessage().contains("Info.Score"),
                    "Error message must contain original-cased path 'Info.Score', but was: " + e.getMessage());
        }
    }

    @Test
    public void testNestedAddColumnDeniedWhenAlterColumnNotAllowed()
    {
        TestingAccessControlManager accessControl = new TestingAccessControlManager(transactionManager);
        ColumnDefinition nestedColumn = new ColumnDefinition(
                QualifiedName.of("info", "score"),
                "INTEGER",
                true,
                emptyList(),
                Optional.empty());
        AddColumn statement = new AddColumn(QualifiedName.of(TABLE_NAME), nestedColumn, false, false);

        // Denying ALTER_COLUMN must cause execution to fail with AccessDeniedException
        accessControl.deny(privilege(TABLE_NAME, ALTER_COLUMN));
        try {
            getFutureValue(new AddColumnTask().execute(
                    statement, transactionManager, metadata, accessControl, testSession, emptyList(), warningCollector, ""));
            fail("Expected AccessDeniedException");
        }
        catch (AccessDeniedException expected) {
            // expected
        }

        // Denying only ADD_COLUMN must allow nested ADD COLUMN to succeed since it requires ALTER_COLUMN
        accessControl.reset();
        accessControl.deny(privilege(TABLE_NAME, ADD_COLUMN));
        getFutureValue(new AddColumnTask().execute(
                statement, transactionManager, metadata, accessControl, testSession, emptyList(), warningCollector, ""));
    }

    @Test
    public void testNestedAddColumnPassesCorrectArgumentsToAddField()
    {
        ColumnDefinition nestedColumn = new ColumnDefinition(
                QualifiedName.of(ImmutableList.of(identifier("info"), identifier("score"))),
                "INTEGER",
                true,
                emptyList(),
                Optional.empty());
        // isColumnNotExists=true so ignoreExisting must be forwarded as true
        AddColumn statement = new AddColumn(QualifiedName.of(TABLE_NAME), nestedColumn, false, true);

        execute(statement);

        assertEquals(metadata.receivedFieldParentPath, ImmutableList.of("info"));
        assertEquals(metadata.receivedFieldName, "score");
        assertEquals(metadata.receivedFieldType, INTEGER);
        assertTrue(metadata.receivedFieldIgnoreExisting);
    }

    @Test
    public void testAddDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        execute("ALTER TABLE test_table ADD COLUMN s_upper VARCHAR AS upper(s)");

        DerivedColumnSpec spec = metadata.getReceivedColumn().getDerivedColumnSpec().get();
        assertEquals(spec.getDerivedColumnName(), "s_upper");
        assertEquals(spec.getDerivedColumnExpression(), "\"upper\"(s)");
    }

    @Test(expectedExceptions = SemanticException.class, expectedExceptionsMessageRegExp = ".*Catalog 'catalog' does not support derived columns")
    public void testAddDerivedColumnUnsupportedByConnector()
    {
        execute("ALTER TABLE test_table ADD COLUMN s_upper VARCHAR AS upper(s)");
    }

    @Test(expectedExceptions = SemanticException.class, expectedExceptionsMessageRegExp = ".*Derived column 's_upper': Column 'missing' cannot be resolved")
    public void testAddDerivedColumnReferencingMissingColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        execute("ALTER TABLE test_table ADD COLUMN s_upper VARCHAR AS upper(missing)");
    }

    @Test(expectedExceptions = SemanticException.class, expectedExceptionsMessageRegExp = ".*Derived column 's_upper': expression cannot reference derived column 's_lower'")
    public void testAddDerivedColumnReferencingDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        execute("ALTER TABLE test_table ADD COLUMN s_upper VARCHAR AS upper(s_lower)");
    }

    @Test(expectedExceptions = SemanticException.class, expectedExceptionsMessageRegExp = ".*Cannot alter nested fields of column 'info': derived column 'info_name' depends on it")
    public void testAddFieldToColumnReferencedByDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        execute("ALTER TABLE test_table ADD COLUMN info.score INTEGER");
    }

    private void execute(String sql)
    {
        execute((AddColumn) SQL_PARSER.createStatement(sql, ParsingOptions.builder().setDecimalLiteralTreatment(AS_DECIMAL).build()));
    }

    private static AddColumn addColumn()
    {
        return new AddColumn(
                QualifiedName.of(TABLE_NAME),
                columnDefinition(),
                false,
                false);
    }

    private static AddColumn addColumn(com.facebook.presto.sql.tree.ColumnPosition position)
    {
        return new AddColumn(
                QualifiedName.of(TABLE_NAME),
                columnDefinition(),
                Optional.of(position),
                false,
                false);
    }

    private static ColumnDefinition columnDefinition()
    {
        return new ColumnDefinition(QualifiedName.of("c"), "BIGINT", true, emptyList(), Optional.empty());
    }

    private void execute(AddColumn statement)
    {
        getFutureValue(new AddColumnTask().execute(statement, transactionManager, metadata, new AllowAllAccessControl(), testSession, emptyList(), warningCollector, ""));
    }

    private static class MockMetadata
            extends AbstractMockMetadata
    {
        private final FunctionAndTypeManager functionAndTypeManager;
        private final ColumnPropertyManager columnPropertyManager;
        private final ConnectorId catalogHandle;
        private final TableHandle tableHandle;
        private Set<ConnectorCapabilities> connectorCapabilities = ImmutableSet.of();
        private ColumnMetadata receivedColumn;
        private ColumnPosition receivedPosition;
        private List<String> receivedFieldParentPath;
        private String receivedFieldName;
        private Type receivedFieldType;
        private boolean receivedFieldIgnoreExisting;

        public MockMetadata(FunctionAndTypeManager functionAndTypeManager, ColumnPropertyManager columnPropertyManager, ConnectorId catalogHandle)
        {
            this.functionAndTypeManager = requireNonNull(functionAndTypeManager, "functionAndTypeManager is null");
            this.columnPropertyManager = requireNonNull(columnPropertyManager, "columnPropertyManager is null");
            this.catalogHandle = requireNonNull(catalogHandle, "catalogHandle is null");
            this.tableHandle = new TableHandle(catalogHandle, new TestingTableHandle(), TestingTransactionHandle.create(), Optional.empty());
        }

        @Override
        public void addColumn(Session session, TableHandle tableHandle, ColumnMetadata column, ColumnPosition position)
        {
            this.receivedColumn = column;
            this.receivedPosition = position;
        }

        public ColumnMetadata getReceivedColumn()
        {
            return receivedColumn;
        }

        public ColumnPosition getReceivedPosition()
        {
            return receivedPosition;
        }

        @Override
        public TableMetadata getTableMetadata(Session session, TableHandle tableHandle)
        {
            return new TableMetadata(catalogHandle, new ConnectorTableMetadata(new SchemaTableName("schema", TABLE_NAME), TABLE_COLUMNS));
        }

        @Override
        public Set<ConnectorCapabilities> getConnectorCapabilities(Session session, ConnectorId catalogName)
        {
            return connectorCapabilities;
        }

        public void setConnectorCapabilities(ConnectorCapabilities... connectorCapabilities)
        {
            this.connectorCapabilities = ImmutableSet.copyOf(connectorCapabilities);
        }

        @Override
        public FunctionAndTypeManager getFunctionAndTypeManager()
        {
            return functionAndTypeManager;
        }

        @Override
        public void addField(Session session, TableHandle tableHandle, List<String> parentPath, String fieldName, Type type, boolean ignoreExisting)
        {
            this.receivedFieldParentPath = parentPath;
            this.receivedFieldName = fieldName;
            this.receivedFieldType = type;
            this.receivedFieldIgnoreExisting = ignoreExisting;
        }

        @Override
        public MetadataResolver getMetadataResolver(Session session)
        {
            return new MetadataResolver()
            {
                @Override
                public boolean catalogExists(String catalogName)
                {
                    return catalogHandle.getCatalogName().equals(catalogName);
                }

                @Override
                public boolean schemaExists(CatalogSchemaName schemaName)
                {
                    return true;
                }

                @Override
                public Optional<TableHandle> getTableHandle(QualifiedObjectName tableName)
                {
                    return Optional.of(tableHandle);
                }

                @Override
                public List<ColumnMetadata> getColumns(TableHandle tableHandle)
                {
                    return emptyList();
                }

                @Override
                public Map<String, ColumnHandle> getColumnHandles(TableHandle tableHandle)
                {
                    return ImmutableMap.of();
                }

                @Override
                public Optional<ViewDefinition> getView(QualifiedObjectName viewName)
                {
                    return Optional.empty();
                }

                @Override
                public Optional<MaterializedViewDefinition> getMaterializedView(QualifiedObjectName viewName)
                {
                    return Optional.empty();
                }
            };
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(Session session, TableHandle tableHandle)
        {
            // "x" is the only real column, so AFTER x resolves and AFTER missing does not. "hidden" stands for a
            // synthesized column, which a connector exposes here even though it is not part of the column order
            return ImmutableMap.of(
                    "x", new TestingColumnHandle("x"),
                    "hidden", new TestingColumnHandle("hidden"));
        }

        @Override
        public ColumnMetadata getColumnMetadata(Session session, TableHandle tableHandle, ColumnHandle columnHandle)
        {
            String columnName = ((TestingColumnHandle) columnHandle).getName();
            return ColumnMetadata.builder()
                    .setName(columnName)
                    .setType(BIGINT)
                    .setHidden(columnName.equals("hidden"))
                    .build();
        }

        @Override
        public ColumnPropertyManager getColumnPropertyManager()
        {
            return columnPropertyManager;
        }

        @Override
        public Type getType(TypeSignature signature)
        {
            return functionAndTypeManager.getType(signature);
        }

        @Override
        public Optional<ConnectorId> getCatalogHandle(Session session, String catalogName)
        {
            if (catalogHandle.getCatalogName().equals(catalogName)) {
                return Optional.of(catalogHandle);
            }
            return Optional.empty();
        }
    }
}
