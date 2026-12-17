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
import com.facebook.presto.execution.warnings.WarningCollectorConfig;
import com.facebook.presto.metadata.AbstractMockMetadata;
import com.facebook.presto.metadata.Catalog;
import com.facebook.presto.metadata.CatalogManager;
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
import com.facebook.presto.spi.connector.ConnectorCapabilities;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.spi.security.AllowAllAccessControl;
import com.facebook.presto.sql.analyzer.SemanticException;
import com.facebook.presto.sql.tree.Identifier;
import com.facebook.presto.sql.tree.QualifiedName;
import com.facebook.presto.sql.tree.RenameColumn;
import com.facebook.presto.testing.TestingMetadata.TestingTableHandle;
import com.facebook.presto.testing.TestingTransactionHandle;
import com.facebook.presto.testing.TestingWarningCollector;
import com.facebook.presto.testing.TestingWarningCollectorConfig;
import com.facebook.presto.transaction.TransactionManager;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.facebook.airlift.concurrent.MoreFutures.getFutureValue;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.spi.connector.ConnectorCapabilities.SUPPORTS_DERIVED_COLUMNS;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.PERSISTENT;
import static com.facebook.presto.testing.TestingSession.createBogusTestingCatalog;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static com.facebook.presto.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.expectThrows;

@Test(singleThreaded = true)
public class TestRenameColumnTask
{
    private static final String CATALOG_NAME = "catalog";
    private static final String TABLE_NAME = "test_table";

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
        testSession = testSessionBuilder()
                .setCatalog(CATALOG_NAME)
                .setSchema("schema")
                .setTransactionId(transactionManager.beginTransaction(false))
                .build();
        metadata = new MockMetadata(testCatalog.getConnectorId());
    }

    @Test
    public void testRenameColumn()
    {
        execute(renameColumn("x", "z"));

        assertEquals(metadata.renamedColumn, new TestingColumnHandle("x"));
        assertEquals(metadata.renameTarget, "z");
    }

    @Test
    public void testRenameColumnReferencedByDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        SemanticException e = expectThrows(SemanticException.class, () -> execute(renameColumn("x", "z")));

        assertEquals(e.getMessage(), "Cannot rename column 'x': derived column 'x_doubled' depends on it");
        assertNull(metadata.renamedColumn);
    }

    @Test
    public void testRenameDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        execute(renameColumn("x_doubled", "x_times_two"));

        assertEquals(metadata.renamedColumn, new TestingColumnHandle("x_doubled"));
        assertEquals(metadata.renameTarget, "x_times_two");
    }

    @Test
    public void testRenameColumnNotReferencedByDerivedColumn()
    {
        metadata.setConnectorCapabilities(SUPPORTS_DERIVED_COLUMNS);
        execute(renameColumn("y", "z"));

        assertEquals(metadata.renamedColumn, new TestingColumnHandle("y"));
        assertEquals(metadata.renameTarget, "z");
    }

    private static RenameColumn renameColumn(String source, String target)
    {
        return new RenameColumn(QualifiedName.of(TABLE_NAME), new Identifier(source), new Identifier(target), false, false);
    }

    private void execute(RenameColumn statement)
    {
        getFutureValue(new RenameColumnTask().execute(statement, transactionManager, metadata, new AllowAllAccessControl(), testSession, emptyList(), warningCollector, ""));
    }

    private static class MockMetadata
            extends AbstractMockMetadata
    {
        // x_doubled is derived from x
        private static final List<ColumnMetadata> COLUMNS = ImmutableList.of(
                ColumnMetadata.builder().setName("x").setType(BIGINT).build(),
                ColumnMetadata.builder().setName("y").setType(BIGINT).build(),
                ColumnMetadata.builder()
                        .setName("x_doubled")
                        .setType(BIGINT)
                        .setDerivedColumnSpec(Optional.of(new DerivedColumnSpec(PERSISTENT, "x * 2", "x_doubled", 3, "bigint")))
                        .build());

        private final ConnectorId catalogHandle;
        private final TableHandle tableHandle;
        private Set<ConnectorCapabilities> connectorCapabilities = ImmutableSet.of();
        private ColumnHandle renamedColumn;
        private String renameTarget;

        public MockMetadata(ConnectorId catalogHandle)
        {
            this.catalogHandle = requireNonNull(catalogHandle, "catalogHandle is null");
            this.tableHandle = new TableHandle(catalogHandle, new TestingTableHandle(), TestingTransactionHandle.create(), Optional.empty());
        }

        @Override
        public void renameColumn(Session session, TableHandle tableHandle, ColumnHandle source, String target)
        {
            this.renamedColumn = source;
            this.renameTarget = target;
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
                    return COLUMNS;
                }

                @Override
                public Map<String, ColumnHandle> getColumnHandles(TableHandle tableHandle)
                {
                    return MockMetadata.this.getColumnHandles(session, tableHandle);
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
            return COLUMNS.stream()
                    .collect(toImmutableMap(ColumnMetadata::getName, column -> new TestingColumnHandle(column.getName())));
        }

        @Override
        public ColumnMetadata getColumnMetadata(Session session, TableHandle tableHandle, ColumnHandle columnHandle)
        {
            String name = ((TestingColumnHandle) columnHandle).getName();
            return COLUMNS.stream()
                    .filter(column -> column.getName().equals(name))
                    .collect(onlyElement());
        }

        @Override
        public TableMetadata getTableMetadata(Session session, TableHandle tableHandle)
        {
            return new TableMetadata(catalogHandle, new ConnectorTableMetadata(new SchemaTableName("schema", TABLE_NAME), COLUMNS));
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
    }
}
