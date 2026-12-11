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

import com.facebook.presto.Session;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.ConnectorTableMetadata;
import com.facebook.presto.spi.TableHandle;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpecList;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnType;
import com.facebook.presto.spi.plan.TableScanNode;
import com.facebook.presto.sql.planner.optimizations.PlanNodeSearcher;
import com.facebook.presto.testing.MaterializedResult;
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.testing.QueryRunner.MaterializedResultWithPlan;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.facebook.presto.iceberg.CatalogType.HIVE;
import static com.facebook.presto.iceberg.IcebergTableProperties.DERIVED_COLUMN_EXPRESSION_SPEC;
import static com.facebook.presto.iceberg.IcebergUtil.DERIVED_COLUMN_SPEC_JSON_CODEC;
import static com.facebook.presto.iceberg.IcebergUtil.DERIVED_COL_EMPTY_SPEC;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.lang.String.format;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertEqualsDeep;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

@Test(singleThreaded = true)
public class TestIcebergDerivedColumn
        extends AbstractTestQueryFramework
{
    private static final String ICEBERG_CATALOG = "iceberg";
    private static final String TEST_SCHEMA = "test_schema_derived_col";
    private Session session;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        session = testSessionBuilder()
                .setCatalog(ICEBERG_CATALOG)
                .setSchema(TEST_SCHEMA)
                .build();

        return IcebergQueryRunner.builder()
                .setCatalogType(HIVE)
                .setSchemaName(TEST_SCHEMA)
                .setCreateTpchTables(false)
                .build().getQueryRunner();
    }

    @BeforeClass
    public void setUp()
    {
        assertUpdate(session, format("CREATE SCHEMA IF NOT EXISTS %s", TEST_SCHEMA));
    }

    @AfterClass(alwaysRun = true)
    public void tearDown()
    {
        assertUpdate(session, format("DROP SCHEMA IF EXISTS %s", TEST_SCHEMA));
    }

    @Test
    public void testAddColumn()
    {
        try {
            assertUpdate("CREATE TABLE test (c1 BIGINT, c2 VARCHAR)");
            assertUpdate("INSERT INTO test VALUES (123, 'B'), (120, 'C')", 2);
            assertUpdate("ALTER TABLE test ADD COLUMN c2_derived VARCHAR AS lower(c2) PERSISTENT");
            assertUpdate("UPDATE test SET c2_derived = lower(c2)", 2);
            assertTableProperties("test", ImmutableMap.of("c2_derived", "\"lower\"(c2)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test");
        }
    }

    @Test
    public void testDeleteColumn()
    {
        try {
            assertUpdate("CREATE TABLE test2 (c1 BIGINT, c2 VARCHAR)");
            assertUpdate("INSERT INTO test2 VALUES (123, 'B'), (120, 'C')", 2);
            assertUpdate("ALTER TABLE test2 ADD COLUMN c2_derived VARCHAR AS lower(c2) PERSISTENT");
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)"));
            // After deleting the derived column,
            assertUpdate("ALTER TABLE test2 DROP COLUMN c2_derived");
            assertTableProperties("test2", ImmutableMap.of());
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test2");
        }
    }

    @Test
    public void testCreateTableWithAddAndDropColumns()
    {
        try {
            assertUpdate("CREATE TABLE test2 (c1 BIGINT, c2 VARCHAR, c2_derived VARCHAR AS lower(c2), " +
                    " c1_derived decimal(19,2) AS (CAST(c1 AS decimal(15,0)) * DECIMAL '10.5') PERSISTENT)");
            assertUpdate("INSERT INTO test2 VALUES (123, 'B', 'b', 1291.5), (120, 'C', 'c', 1260.0)", 2);
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)", "c1_derived", "(CAST(c1 AS decimal(15,0)) * DECIMAL '10.5')"));
            // After deleting the derived column,
            assertUpdate("ALTER TABLE test2 DROP COLUMN c2_derived");
            assertTableProperties("test2", ImmutableMap.of("c1_derived", "(CAST(c1 AS decimal(15,0)) * DECIMAL '10.5')"));
            assertUpdate("ALTER TABLE test2 DROP COLUMN c1_derived");
            assertTableProperties("test2", ImmutableMap.of());
            assertUpdate("ALTER TABLE test2 ADD COLUMN c2_derived VARCHAR GENERATED ALWAYS AS lower(c2) PERSISTENT");
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test2");
        }
    }

    @Test
    public void testRenameColumnWithDerivedColumnSpec()
    {
        try {
            assertUpdate("CREATE TABLE test2 (c1 BIGINT, c2 VARCHAR, c2_derived VARCHAR AS lower(c2), " +
                    " c1_derived decimal(19,2) AS (CAST(c1 AS decimal(15,0)) * DECIMAL '10.5') PERSISTENT)");
            assertUpdate("INSERT INTO test2 VALUES (123, 'B', 'b', 1291.5), (120, 'C', 'c', 1260.0)", 2);
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)", "c1_derived", "(CAST(c1 AS decimal(15,0)) * DECIMAL '10.5')"));
            assertUpdate("ALTER TABLE test2 RENAME COLUMN c2_derived TO c2_derived2");
            assertTableProperties("test2", ImmutableMap.of("c2_derived2", "\"lower\"(c2)", "c1_derived", "(CAST(c1 AS decimal(15,0)) * DECIMAL '10.5')"));
            assertUpdate("ALTER TABLE test2 DROP COLUMN c2_derived2");
            assertTableProperties("test2", ImmutableMap.of("c1_derived", "(CAST(c1 AS decimal(15,0)) * DECIMAL '10.5')"));
            assertUpdate("ALTER TABLE test2 DROP COLUMN c1_derived");
            assertTableProperties("test2", ImmutableMap.of());
            assertUpdate("ALTER TABLE test2 ADD COLUMN c2_derived VARCHAR GENERATED ALWAYS AS lower(c2) PERSISTENT");
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test2");
        }
    }

    @Test
    public void testUpdateColumnType()
    {
        try {
            assertUpdate("CREATE TABLE test2 (c1 BIGINT, c2 VARCHAR, c2_derived VARCHAR AS lower(c2), " +
                    " c1_derived decimal(12,2) AS (CAST(c1 AS decimal(8,0)) * DECIMAL '10.5') PERSISTENT)");
            assertUpdate("INSERT INTO test2 VALUES (123, 'B', 'b', 1291.5), (120, 'C', 'c', 1260.0)", 2);
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)", "c1_derived", "(CAST(c1 AS decimal(8,0)) * DECIMAL '10.5')"));
            assertUpdate("ALTER TABLE test2 ALTER COLUMN c1_derived SET DATA TYPE DECIMAL(19,2)");
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)", "c1_derived", "(CAST(c1 AS decimal(8,0)) * DECIMAL '10.5')"));
            Session txnSession = assertStartTransaction(session, "START TRANSACTION");
            DerivedColumnSpecList derivedColumnSpecList = IcebergTableProperties.getDerivedColumnSpec(getConnectorTableMetadata("test2", txnSession).getProperties());
            Optional<DerivedColumnSpec> derivedColumnSpec = derivedColumnSpecList.getDerivedColumnSpecs().stream().filter(x -> x.getDerivedColumnName().equals("c1_derived")).findFirst();
            assertTrue(derivedColumnSpec.isPresent(), "Derived column spec for column c1_derived must be present.");
            assertEquals(derivedColumnSpec.get().getDerivedColumnReturnType(), "decimal(19,2)");
            assertEndTransaction(txnSession, "commit");
            assertUpdate("ALTER TABLE test2 RENAME COLUMN c1_derived TO c1_derived2");
            assertTableProperties("test2", ImmutableMap.of("c2_derived", "\"lower\"(c2)", "c1_derived2", "(CAST(c1 AS decimal(8,0)) * DECIMAL '10.5')"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test2");
        }
    }

    @Test
    public void testShowCreateTableIncludesDerivedColumns()
    {
        try {
            assertUpdate("CREATE TABLE test_ddl (c1 BIGINT, c2 VARCHAR)");
            assertUpdate("ALTER TABLE test_ddl ADD COLUMN c2_derived VARCHAR AS lower(c2) PERSISTENT");
            assertUpdate("ALTER TABLE test_ddl ADD COLUMN c2_derived2 VARCHAR GENERATED ALWAYS AS upper(c2) PERSISTENT");

            MaterializedResult result = computeActual("SHOW CREATE TABLE test_ddl");
            String ddl = (String) result.getOnlyValue();

            assertTrue(ddl.contains("\"c2_derived\" varchar AS \"lower\"(c2) PERSISTENT"));
            assertTrue(ddl.contains("\"c2_derived2\" varchar GENERATED ALWAYS AS \"upper\"(c2) PERSISTENT"));
            assertFalse(ddl.contains("presto.derived-columns.spec.json"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test_ddl");
        }
    }

    @Test
    public void testSetDefaultOnDerivedColumnFails()
    {
        try {
            assertUpdate("CREATE TABLE test_set_default (c1 BIGINT, c2 VARCHAR)");
            assertUpdate("ALTER TABLE test_set_default ADD COLUMN c2_derived VARCHAR AS lower(c2) PERSISTENT");

            // Attempt to set a DEFAULT on a derived column; should fail due to verify(columnMetadata.getDerivedColumnSpec().isEmpty(), ...)
            assertQueryFails(
                    "ALTER TABLE test_set_default ALTER COLUMN c2_derived SET DEFAULT 'X'",
                    "SET COLUMN DEFAULT is not supported on derived columns.");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test_set_default");
        }
    }

    @Test
    public void testMixedCaseIdentifiersOnDerivedColumn()
    {
        try {
            assertUpdate("CREATE TABLE Test2 (Col1 BIGINT, Col2 VARCHAR, Col1_Derived decimal(13,1) AS (CAST(Col1 AS decimal(10,0)) * DECIMAL '10.5') PERSISTENT)");
            assertUpdate("INSERT INTO Test2 VALUES (123, 'B', 123 * 10.5), (120, 'C', 120 * 10.5)", 2);
            assertUpdate("ALTER TABLE Test2 ADD COLUMN Col2_derived VARCHAR AS lower(Col2) PERSISTENT");
            assertTableProperties("Test2", ImmutableMap.of("col1_derived", "(CAST(Col1 AS decimal(10,0)) * DECIMAL '10.5')", "col2_derived", "\"lower\"(Col2)"));
            // After renaming the derived column,
            assertUpdate("ALTER TABLE Test2 RENAME COLUMN Col1_Derived TO c1_Derived2");
            assertTableProperties("Test2", ImmutableMap.of("c1_derived2", "(CAST(Col1 AS decimal(10,0)) * DECIMAL '10.5')", "col2_derived", "\"lower\"(Col2)"));
            assertUpdate("ALTER TABLE Test2 DROP COLUMN c1_Derived2");
            assertTableProperties("Test2", ImmutableMap.of("col2_derived", "\"lower\"(Col2)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS Test2");
        }
    }

    @Test
    public void testCreateTableWithInvalidDerivedColumnFails()
    {
        assertQueryFails("CREATE TABLE test_invalid (c1 BIGINT, c2 VARCHAR, d VARCHAR AS lower(missing))",
                ".*Derived column 'd': Column 'missing' cannot be resolved");
        assertQueryFails("CREATE TABLE test_invalid (c1 BIGINT, c2 VARCHAR, d DOUBLE AS c1 * random())",
                ".*Derived column 'd': expression must be deterministic, but it uses random");
        assertQueryFails("CREATE TABLE test_invalid (c1 BIGINT, c2 VARCHAR, d BIGINT AS lower(c2))",
                ".*Derived column 'd' is of type bigint, but its expression is of type varchar");
        // bigint * 10.5 does not fit decimal(19,2), so the column could not be populated with its expression
        assertQueryFails("CREATE TABLE test_invalid (c1 BIGINT, d decimal(19,2) AS c1 * 10.5)",
                ".*Derived column 'd' is of type decimal\\(19,2\\), but its expression is of type .*");
        assertQueryFails("CREATE TABLE test_invalid (c1 BIGINT, c2 VARCHAR, d VARCHAR AS lower(c2) VIRTUAL)",
                ".*Derived column 'd': VIRTUAL derived columns are not supported");
        assertQueryFails("CREATE TABLE test_invalid (c1 BIGINT, c2 VARCHAR, d1 VARCHAR AS lower(c2), d2 VARCHAR AS upper(d1))",
                ".*Derived column 'd2': expression cannot reference derived column 'd1'");
        assertFalse(getQueryRunner().tableExists(getSession(), "test_invalid"));
    }

    @Test
    public void testAddInvalidDerivedColumnFails()
    {
        try {
            assertUpdate("CREATE TABLE test_add_invalid (c1 BIGINT, c2 VARCHAR, c2_lower VARCHAR AS lower(c2))");
            assertQueryFails("ALTER TABLE test_add_invalid ADD COLUMN d VARCHAR AS upper(c2_lower)",
                    ".*Derived column 'd': expression cannot reference derived column 'c2_lower'");
            assertQueryFails("ALTER TABLE test_add_invalid ADD COLUMN d BIGINT AS count(c1)",
                    ".*Derived column 'd': expression cannot contain aggregations, window functions or grouping operations: .*");
            assertQueryFails("ALTER TABLE test_add_invalid ADD COLUMN d VARCHAR AS \"$path\"",
                    ".*Derived column 'd': Column '\\$path' cannot be resolved");
            // assertTableProperties finds the table through a scan, which an empty table does not have
            assertUpdate("INSERT INTO test_add_invalid VALUES (1, 'B', 'b')", 1);
            assertTableProperties("test_add_invalid", ImmutableMap.of("c2_lower", "\"lower\"(c2)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test_add_invalid");
        }
    }

    @Test
    public void testChangingColumnsReferencedByDerivedColumnsFails()
    {
        try {
            assertUpdate("CREATE TABLE test_dependents (c0 INTEGER, c1 BIGINT, c2 VARCHAR, info ROW(name VARCHAR), " +
                    "c0_next BIGINT AS c0 + 1, c2_lower VARCHAR AS lower(c2), info_name VARCHAR AS upper(info.name))");

            assertQueryFails("ALTER TABLE test_dependents DROP COLUMN c2",
                    ".*Cannot drop column 'c2': derived column 'c2_lower' depends on it");
            assertQueryFails("ALTER TABLE test_dependents RENAME COLUMN c2 TO c3",
                    ".*Cannot rename column 'c2': derived column 'c2_lower' depends on it");
            assertQueryFails("ALTER TABLE test_dependents ALTER COLUMN c0 SET DATA TYPE BIGINT",
                    ".*Cannot change the type of column 'c0': derived column 'c0_next' depends on it");
            assertQueryFails("ALTER TABLE test_dependents ADD COLUMN info.score INTEGER",
                    ".*Cannot alter nested fields of column 'info': derived column 'info_name' depends on it");
            assertQueryFails("ALTER TABLE test_dependents DROP COLUMN info.name",
                    ".*Cannot alter nested fields of column 'info': derived column 'info_name' depends on it");

            // A column that no derived column depends on can still change
            assertUpdate("ALTER TABLE test_dependents RENAME COLUMN c1 TO c1_renamed");

            // So can a column once the derived columns that depend on it are dropped
            assertUpdate("ALTER TABLE test_dependents DROP COLUMN c2_lower");
            assertUpdate("ALTER TABLE test_dependents RENAME COLUMN c2 TO c3");
            assertUpdate("ALTER TABLE test_dependents DROP COLUMN c0_next");
            assertUpdate("ALTER TABLE test_dependents ALTER COLUMN c0 SET DATA TYPE BIGINT");
            assertUpdate("INSERT INTO test_dependents (c0, c3, info, info_name) VALUES (1, 'a', CAST(ROW('n') AS ROW(name VARCHAR)), 'N')", 1);
            assertTableProperties("test_dependents", ImmutableMap.of("info_name", "\"upper\"(info.name)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test_dependents");
        }
    }

    @Test
    public void testCreateTableLikeCopiesDerivedColumns()
    {
        try {
            assertUpdate("CREATE TABLE test_like_source (c1 BIGINT, c2 VARCHAR, c2_lower VARCHAR AS lower(c2))");
            assertUpdate("CREATE TABLE test_like_target (LIKE test_like_source)");
            assertUpdate("INSERT INTO test_like_target VALUES (1, 'B', 'b')", 1);
            assertTableProperties("test_like_target", ImmutableMap.of("c2_lower", "\"lower\"(c2)"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS test_like_target");
            assertUpdate("DROP TABLE IF EXISTS test_like_source");
        }
    }

    // TODO: We are allowing setting derived column property directly until we have a dedicated DDL command for it.
    // Once we have DDL, this test is expected to cause exceptions as follows.
    // (expectedExceptions = RuntimeException.class, expectedExceptionsMessageRegExp = ".*Updating property presto.derived-columns.spec.json is not supported currently.*")
    @Test
    public void testSetPropertyIsAllowedForAddDerivedColumn()
    {
        try {
            assertUpdate("CREATE TABLE Test2 (Col1 BIGINT, Col2 VARCHAR, Col1_Derived decimal(13,1) AS (CAST(Col1 AS decimal(10,0)) * DECIMAL '10.5') PERSISTENT)");
            assertUpdate("INSERT INTO Test2 VALUES (123, 'B', 123 * 10.5), (120, 'C', 120 * 10.5)", 2);
            assertUpdate(format("ALTER TABLE IF EXISTS Test2 SET PROPERTIES (\"%s\" = JSON '%s')", DERIVED_COLUMN_EXPRESSION_SPEC, DERIVED_COL_EMPTY_SPEC));
            MaterializedResult result = computeActual("SHOW CREATE TABLE Test2");
            String ddl = (String) result.getOnlyValue();
            assertTrue(ddl.contains("\"col1_derived\" decimal(13,1)"));
            assertUpdate(format("ALTER TABLE IF EXISTS Test2 SET PROPERTIES (\"%s\" = JSON '%s')", DERIVED_COLUMN_EXPRESSION_SPEC,
                    DERIVED_COLUMN_SPEC_JSON_CODEC.toJson(new DerivedColumnSpecList(ImmutableList.of(
                            new DerivedColumnSpec(DerivedColumnType.PERSISTENT, "col1 * 2.0", "col1_derived", 3, "decimal(13,1)"))))));
            result = computeActual("SHOW CREATE TABLE Test2");
            ddl = (String) result.getOnlyValue();
            assertTrue(ddl.contains("\"col1_derived\" decimal(13,1) AS col1 * 2.0"));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS Test2");
        }
    }

    @Test(expectedExceptions = RuntimeException.class, expectedExceptionsMessageRegExp = ".*property presto.derived-columns.spec.json is not user configurable.*")
    public void testSetPropertyIsDisallowedForCreateTable()
    {
        try {
            assertUpdate(format("CREATE TABLE Test2 (Col1 BIGINT, Col2 VARCHAR, Col1_Derived VARCHAR) WITH (\"%s\" = JSON '%s')", DERIVED_COLUMN_EXPRESSION_SPEC,
                    DERIVED_COLUMN_SPEC_JSON_CODEC.toJson(new DerivedColumnSpecList(ImmutableList.of(
                            new DerivedColumnSpec(DerivedColumnType.PERSISTENT, "x", "Col1_Derived", -1, "varchar"))))));
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS Test2");
        }
    }

    private void assertTableProperties(String tableName, Map<String, String> tableProperties)
    {
        Session txnSession = assertStartTransaction(session, "START TRANSACTION");
        ConnectorTableMetadata connectorTableMetadata = getConnectorTableMetadata(tableName, txnSession);
        Map<String, ColumnMetadata> columnMetadataMap = connectorTableMetadata.getColumns().stream().collect(toImmutableMap(ColumnMetadata::getName, y -> y));

        Set<ColumnMetadata> derivedColumnMetadataSet = tableProperties.keySet().stream().map(col -> columnMetadataMap.get(normalizeIdentifier(col, ICEBERG_CATALOG)))
                .collect(toImmutableSet());
        assertEquals(derivedColumnMetadataSet.size(), tableProperties.size());
        for (ColumnMetadata derivedColumnMetadata : derivedColumnMetadataSet) {
            assertTrue(derivedColumnMetadata.getDerivedColumnSpec().isPresent(), format("ColumnMetadata of derived column should have derivedColumnSpec for %s", derivedColumnMetadata.getName()));
            DerivedColumnSpec derivedColumnSpec = derivedColumnMetadata.getDerivedColumnSpec().get();
            assertTrue(tableProperties.containsKey(derivedColumnSpec.getDerivedColumnName()), format("derived column not found in column metadata. %s", derivedColumnSpec.getDerivedColumnName()));
            assertEquals(derivedColumnSpec.getDerivedColumnExpression(), tableProperties.get(derivedColumnSpec.getDerivedColumnName()));
        }
        DerivedColumnSpecList derivedColumnSpecList = IcebergTableProperties.getDerivedColumnSpec(connectorTableMetadata.getProperties());
        assertEquals(derivedColumnSpecList.getDerivedColumnSpecs().size(), tableProperties.size());
        ImmutableMap.Builder<String, String> mapBuilder = ImmutableMap.builder();
        for (DerivedColumnSpec derivedColumnSpec : derivedColumnSpecList.getDerivedColumnSpecs()) {
            mapBuilder.put(derivedColumnSpec.getDerivedColumnName(), derivedColumnSpec.getDerivedColumnExpression());
        }
        ImmutableMap<String, String> actualTableProperties = mapBuilder.build();
        assertEqualsDeep(actualTableProperties, tableProperties);
        assertEndTransaction(txnSession, "commit");
    }

    private ConnectorTableMetadata getConnectorTableMetadata(String tableName, Session txnSession)
    {
        MaterializedResultWithPlan resultWithPlan = getQueryRunner().executeWithPlan(txnSession, format("select * from %s", tableName), WarningCollector.NOOP);
        TableScanNode tableScan = PlanNodeSearcher.searchFrom(resultWithPlan.getQueryPlan().getRoot()).where(planNode -> planNode instanceof TableScanNode).findOnlyElement();
        TableHandle handle = tableScan.getTable();
        return getQueryRunner().getMetadata().getTableMetadata(txnSession, handle).getMetadata();
    }
}
