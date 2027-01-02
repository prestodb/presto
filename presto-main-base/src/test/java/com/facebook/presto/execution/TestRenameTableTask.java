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
import com.facebook.presto.metadata.AbstractMockMetadata;
import com.facebook.presto.metadata.Catalog;
import com.facebook.presto.metadata.CatalogManager;
import com.facebook.presto.spi.ColumnHandle;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorId;
import com.facebook.presto.spi.MaterializedViewDefinition;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.analyzer.MetadataResolver;
import com.facebook.presto.spi.analyzer.ViewDefinition;
import com.facebook.presto.spi.security.AccessDeniedException;
import com.facebook.presto.sql.tree.QualifiedName;
import com.facebook.presto.sql.tree.RenameTable;
import com.facebook.presto.testing.TestingAccessControlManager;
import com.facebook.presto.testing.TestingMetadata.TestingTableHandle;
import com.facebook.presto.testing.TestingTransactionHandle;
import com.facebook.presto.transaction.TransactionManager;
import com.google.common.collect.ImmutableMap;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.facebook.airlift.concurrent.MoreFutures.getFutureValue;
import static com.facebook.presto.testing.TestingAccessControlManager.TestingPrivilegeType.CREATE_TABLE;
import static com.facebook.presto.testing.TestingAccessControlManager.TestingPrivilegeType.RENAME_TABLE;
import static com.facebook.presto.testing.TestingAccessControlManager.privilege;
import static com.facebook.presto.testing.TestingSession.createBogusTestingCatalog;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static com.facebook.presto.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

@Test(singleThreaded = true)
public class TestRenameTableTask
{
    private static final String CATALOG_NAME = "catalog";
    private static final String SCHEMA_NAME = "schema";
    private static final String OTHER_SCHEMA_NAME = "other_schema";
    private static final String TABLE_NAME = "test_table";
    private static final String NEW_TABLE_NAME = "new_table";

    private TransactionManager transactionManager;
    private Session testSession;
    private MockMetadata metadata;
    private TestingAccessControlManager accessControl;

    @BeforeMethod
    public void setUp()
    {
        CatalogManager catalogManager = new CatalogManager();
        transactionManager = createTestTransactionManager(catalogManager);
        Catalog testCatalog = createBogusTestingCatalog(CATALOG_NAME);
        catalogManager.registerCatalog(testCatalog);
        testSession = testSessionBuilder()
                .setCatalog(CATALOG_NAME)
                .setSchema(SCHEMA_NAME)
                .setTransactionId(transactionManager.beginTransaction(false))
                .build();
        metadata = new MockMetadata(testCatalog.getConnectorId());
        accessControl = new TestingAccessControlManager(transactionManager);
    }

    @Test
    public void testRenameInSameSchema()
    {
        execute(QualifiedName.of(NEW_TABLE_NAME));
        assertEquals(metadata.newTableName, new QualifiedObjectName(CATALOG_NAME, SCHEMA_NAME, NEW_TABLE_NAME));
    }

    @Test
    public void testRenameToOtherSchema()
    {
        execute(QualifiedName.of(OTHER_SCHEMA_NAME, NEW_TABLE_NAME));
        assertEquals(metadata.newTableName, new QualifiedObjectName(CATALOG_NAME, OTHER_SCHEMA_NAME, NEW_TABLE_NAME));
    }

    @Test
    public void testRenameDeniedWithoutRenameTable()
    {
        accessControl.deny(privilege(TABLE_NAME, RENAME_TABLE));
        assertAccessDenied(QualifiedName.of(NEW_TABLE_NAME), "Cannot rename table");
        assertAccessDenied(QualifiedName.of(OTHER_SCHEMA_NAME, NEW_TABLE_NAME), "Cannot rename table");
    }

    @Test
    public void testRenameInSameSchemaDoesNotRequireCreateTable()
    {
        accessControl.deny(privilege(NEW_TABLE_NAME, CREATE_TABLE));
        execute(QualifiedName.of(NEW_TABLE_NAME));
        assertEquals(metadata.newTableName, new QualifiedObjectName(CATALOG_NAME, SCHEMA_NAME, NEW_TABLE_NAME));
    }

    @Test
    public void testRenameToOtherSchemaDeniedWithoutCreateTable()
    {
        accessControl.deny(privilege(NEW_TABLE_NAME, CREATE_TABLE));
        assertAccessDenied(QualifiedName.of(OTHER_SCHEMA_NAME, NEW_TABLE_NAME), "Cannot create table catalog.other_schema.new_table");
    }

    private void assertAccessDenied(QualifiedName target, String expectedMessage)
    {
        AccessDeniedException exception = expectThrows(AccessDeniedException.class, () -> execute(target));
        assertTrue(exception.getMessage().startsWith("Access Denied: " + expectedMessage), exception.getMessage());
        // A denied statement must not reach the metadata layer
        assertNull(metadata.newTableName);
    }

    private void execute(QualifiedName target)
    {
        RenameTable statement = new RenameTable(QualifiedName.of(TABLE_NAME), target, false);
        getFutureValue(new RenameTableTask().execute(statement, transactionManager, metadata, accessControl, testSession, emptyList(), WarningCollector.NOOP, ""));
    }

    private static class MockMetadata
            extends AbstractMockMetadata
    {
        private final ConnectorId catalogHandle;
        private QualifiedObjectName newTableName;

        public MockMetadata(ConnectorId catalogHandle)
        {
            this.catalogHandle = requireNonNull(catalogHandle, "catalogHandle is null");
        }

        @Override
        public void renameTable(Session session, TableHandle tableHandle, QualifiedObjectName newTableName)
        {
            this.newTableName = newTableName;
        }

        @Override
        public Optional<ConnectorId> getCatalogHandle(Session session, String catalogName)
        {
            return catalogHandle.getCatalogName().equals(catalogName) ? Optional.of(catalogHandle) : Optional.empty();
        }

        @Override
        public String normalizeIdentifier(Session session, String catalogName, String identifier)
        {
            return identifier;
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
                    if (tableName.getObjectName().equals(TABLE_NAME)) {
                        return Optional.of(new TableHandle(catalogHandle, new TestingTableHandle(), TestingTransactionHandle.create(), Optional.empty()));
                    }
                    return Optional.empty();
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
    }
}
