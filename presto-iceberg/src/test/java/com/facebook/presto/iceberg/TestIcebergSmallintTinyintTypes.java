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

import com.facebook.presto.testing.MaterializedResult;
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;

public class TestIcebergSmallintTinyintTypes
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder().build().getQueryRunner();
    }

    @Test
    public void testCreateTableWithSmallint()
    {
        String tableName = "test_smallint_table";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        // Create table with SMALLINT column - should succeed with conversion to INTEGER
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, small_col SMALLINT)");
        // Insert data
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, SMALLINT '100')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, SMALLINT '32767')", 1);  // Max SMALLINT value
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, SMALLINT '-32768')", 1); // Min SMALLINT value
        // Verify data
        MaterializedResult result = computeActual("SELECT * FROM " + tableName + " ORDER BY id");
        assertEquals(result.getRowCount(), 3);
        assertEquals(result.getMaterializedRows().get(0).getField(1), 100);
        assertEquals(result.getMaterializedRows().get(1).getField(1), 32767);
        assertEquals(result.getMaterializedRows().get(2).getField(1), -32768);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableWithTinyint()
    {
        String tableName = "test_tinyint_table";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        // Create table with TINYINT column - should succeed with conversion to INTEGER
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, tiny_col TINYINT)");
        // Insert data
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, TINYINT '50')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, TINYINT '127')", 1);  // Max TINYINT value
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, TINYINT '-128')", 1); // Min TINYINT value
        // Verify data
        MaterializedResult result = computeActual("SELECT * FROM " + tableName + " ORDER BY id");
        assertEquals(result.getRowCount(), 3);
        assertEquals(result.getMaterializedRows().get(0).getField(1), 50);
        assertEquals(result.getMaterializedRows().get(1).getField(1), 127);
        assertEquals(result.getMaterializedRows().get(2).getField(1), -128);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableWithMixedIntegerTypes()
    {
        String tableName = "test_mixed_integer_types";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        // Create table with all integer types
        assertUpdate("CREATE TABLE " + tableName + " (" +
                "id INTEGER, " +
                "tiny_col TINYINT, " +
                "small_col SMALLINT, " +
                "int_col INTEGER, " +
                "big_col BIGINT)");
        // Insert data
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, TINYINT '10', SMALLINT '1000', 100000, BIGINT '10000000000')", 1);
        // Verify data
        MaterializedResult result = computeActual("SELECT * FROM " + tableName);
        assertEquals(result.getRowCount(), 1);
        assertEquals(result.getMaterializedRows().get(0).getField(0), 1);
        assertEquals(result.getMaterializedRows().get(0).getField(1), 10);
        assertEquals(result.getMaterializedRows().get(0).getField(2), 1000);
        assertEquals(result.getMaterializedRows().get(0).getField(3), 100000);
        assertEquals(result.getMaterializedRows().get(0).getField(4), 10000000000L);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInsertFromSelectWithSmallintTinyint()
    {
        String sourceTable = "test_source_table";
        String targetTable = "test_target_table";
        assertUpdate("DROP TABLE IF EXISTS " + sourceTable);
        assertUpdate("DROP TABLE IF EXISTS " + targetTable);
        // Create source table with SMALLINT and TINYINT
        assertUpdate("CREATE TABLE " + sourceTable + " (id INTEGER, small_col SMALLINT, tiny_col TINYINT)");
        assertUpdate("INSERT INTO " + sourceTable + " VALUES (1, SMALLINT '100', TINYINT '10')", 1);
        assertUpdate("INSERT INTO " + sourceTable + " VALUES (2, SMALLINT '200', TINYINT '20')", 1);
        // Create target table and insert from source
        assertUpdate("CREATE TABLE " + targetTable + " (id INTEGER, small_col SMALLINT, tiny_col TINYINT)");
        assertUpdate("INSERT INTO " + targetTable + " SELECT * FROM " + sourceTable, 2);
        // Verify data
        MaterializedResult result = computeActual("SELECT * FROM " + targetTable + " ORDER BY id");
        assertEquals(result.getRowCount(), 2);
        assertEquals(result.getMaterializedRows().get(0).getField(1), 100);
        assertEquals(result.getMaterializedRows().get(0).getField(2), 10);
        assertEquals(result.getMaterializedRows().get(1).getField(1), 200);
        assertEquals(result.getMaterializedRows().get(1).getField(2), 20);
        assertUpdate("DROP TABLE " + sourceTable);
        assertUpdate("DROP TABLE " + targetTable);
    }

    @Test
    public void testPartitionedTableWithSmallintTinyint()
    {
        String tableName = "test_partitioned_smallint_tinyint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        // Create partitioned table with SMALLINT partition column
        assertUpdate("CREATE TABLE " + tableName + " (" +
                "id INTEGER, " +
                "small_col SMALLINT, " +
                "tiny_col TINYINT, " +
                "data VARCHAR) " +
                "WITH (PARTITIONING = ARRAY['small_col'])");
        // Insert data
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, SMALLINT '10', TINYINT '1', 'data1')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, SMALLINT '20', TINYINT '2', 'data2')", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, SMALLINT '10', TINYINT '3', 'data3')", 1);
        // Verify data with partition filter
        MaterializedResult result = computeActual("SELECT * FROM " + tableName + " WHERE small_col = SMALLINT '10' ORDER BY id");
        assertEquals(result.getRowCount(), 2);
        assertEquals(result.getMaterializedRows().get(0).getField(0), 1);
        assertEquals(result.getMaterializedRows().get(1).getField(0), 3);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCastFromSmallintTinyintToInteger()
    {
        String tableName = "test_cast_smallint_tinyint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        // Create table with SMALLINT and TINYINT
        assertUpdate("CREATE TABLE " + tableName + " (small_col SMALLINT, tiny_col TINYINT)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (SMALLINT '100', TINYINT '10')", 1);
        // Query with explicit cast to INTEGER
        MaterializedResult result = computeActual("SELECT CAST(small_col AS INTEGER), CAST(tiny_col AS INTEGER) FROM " + tableName);
        assertEquals(result.getRowCount(), 1);
        assertEquals(result.getMaterializedRows().get(0).getField(0), 100);
        assertEquals(result.getMaterializedRows().get(0).getField(1), 10);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testArithmeticOperationsWithSmallintTinyint()
    {
        String tableName = "test_arithmetic_smallint_tinyint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        // Create table
        assertUpdate("CREATE TABLE " + tableName + " (small_col SMALLINT, tiny_col TINYINT)");
        assertUpdate("INSERT INTO " + tableName + " VALUES (SMALLINT '100', TINYINT '10')", 1);
        // Test arithmetic operations
        MaterializedResult result = computeActual("SELECT small_col + tiny_col, small_col - tiny_col, small_col * tiny_col FROM " + tableName);
        assertEquals(result.getRowCount(), 1);
        assertEquals(result.getMaterializedRows().get(0).getField(0), 110);
        assertEquals(result.getMaterializedRows().get(0).getField(1), 90);
        assertEquals(result.getMaterializedRows().get(0).getField(2), 1000);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithSmallint()
    {
        String tableName = "test_ctas_smallint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " AS " +
                "SELECT * FROM (VALUES (SMALLINT '1', 1), (SMALLINT '-32768', 2), (SMALLINT '32767', 3), (CAST(NULL AS SMALLINT), 4)) AS v(x, id)", 4);
        assertQuery("SELECT x, id FROM " + tableName + " ORDER BY id", "VALUES (1, 1), (-32768, 2), (32767, 3), (CAST(NULL AS INTEGER), 4)");
        assertQuery("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '" + tableName + "'", "VALUES ('x', 'integer'), ('id', 'integer')");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithTinyint()
    {
        String tableName = "test_ctas_tinyint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " AS " +
                "SELECT * FROM (VALUES (TINYINT '1', 1), (TINYINT '-128', 2), (TINYINT '127', 3), (CAST(NULL AS TINYINT), 4)) AS v(x, id)", 4);
        assertQuery("SELECT x, id FROM " + tableName + " ORDER BY id", "VALUES (1, 1), (-128, 2), (127, 3), (CAST(NULL AS INTEGER), 4)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithSmallintTinyintOrc()
    {
        String tableName = "test_ctas_smallint_tinyint_orc";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " WITH (format = 'ORC') AS " +
                "SELECT * FROM (VALUES (SMALLINT '-5', TINYINT '-6', 1), (CAST(NULL AS SMALLINT), CAST(NULL AS TINYINT), 2), (SMALLINT '7', TINYINT '8', 3)) AS v(s, t, id)", 3);
        assertQuery("SELECT s, t, id FROM " + tableName + " ORDER BY id", "VALUES (-5, -6, 1), (CAST(NULL AS INTEGER), CAST(NULL AS INTEGER), 2), (7, 8, 3)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithAllNullSmallint()
    {
        String tableName = "test_ctas_all_null_smallint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT CAST(NULL AS SMALLINT) AS x", 1);
        assertQuery("SELECT x FROM " + tableName, "VALUES CAST(NULL AS INTEGER)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreatePartitionedTableAsSelectWithSmallintTinyint()
    {
        String tableName = "test_ctas_partitioned_smallint_tinyint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['s', 't']) AS " +
                "SELECT * FROM (VALUES (1, SMALLINT '10', TINYINT '1'), (2, SMALLINT '20', TINYINT '2'), (3, CAST(NULL AS SMALLINT), CAST(NULL AS TINYINT))) AS v(id, s, t)", 3);
        assertQuery("SELECT id, s, t FROM " + tableName + " ORDER BY id", "VALUES (1, 10, 1), (2, 20, 2), (3, CAST(NULL AS INTEGER), CAST(NULL AS INTEGER))");
        assertQuery("SELECT id FROM " + tableName + " WHERE s = 20", "VALUES 2");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithNestedSmallintTinyint()
    {
        String tableName = "test_ctas_nested_smallint_tinyint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM (VALUES " +
                "(1, ARRAY[SMALLINT '1', SMALLINT '-32768', CAST(NULL AS SMALLINT), SMALLINT '32767'], ARRAY[TINYINT '1', TINYINT '-128', TINYINT '127'], " +
                "MAP(ARRAY[SMALLINT '5', SMALLINT '6'], ARRAY[TINYINT '7', CAST(NULL AS TINYINT)]), " +
                "CAST(ROW(SMALLINT '10', TINYINT '-11', 'a') AS ROW(s SMALLINT, t TINYINT, v VARCHAR)), ARRAY[ARRAY[SMALLINT '3'], ARRAY[CAST(NULL AS SMALLINT)]], " +
                "ARRAY[TRUE, FALSE, NULL], ARRAY[CAST(ROW(SMALLINT '8', TRUE) AS ROW(s SMALLINT, b BOOLEAN))]), " +
                "(2, CAST(NULL AS ARRAY(SMALLINT)), CAST(NULL AS ARRAY(TINYINT)), CAST(NULL AS MAP(SMALLINT, TINYINT)), " +
                "CAST(NULL AS ROW(s SMALLINT, t TINYINT, v VARCHAR)), CAST(NULL AS ARRAY(ARRAY(SMALLINT))), CAST(NULL AS ARRAY(BOOLEAN)), CAST(NULL AS ARRAY(ROW(s SMALLINT, b BOOLEAN)))), " +
                "(3, ARRAY[], ARRAY[], MAP(ARRAY[], ARRAY[]), CAST(ROW(CAST(NULL AS SMALLINT), CAST(NULL AS TINYINT), NULL) AS ROW(s SMALLINT, t TINYINT, v VARCHAR)), ARRAY[], ARRAY[], ARRAY[])" +
                ") AS v(id, a_s, a_t, m, r, aa, a_b, a_r)", 3);
        assertQuery("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '" + tableName + "'",
                "VALUES ('id', 'integer'), ('a_s', 'array(integer)'), ('a_t', 'array(integer)'), ('m', 'map(integer, integer)'), " +
                        "('r', 'row(\"s\" integer, \"t\" integer, \"v\" varchar)'), ('aa', 'array(array(integer))'), ('a_b', 'array(boolean)'), ('a_r', 'array(row(\"s\" integer, \"b\" boolean))')");
        MaterializedResult result = computeActual("SELECT id, a_s, a_t, json_format(CAST(m AS JSON)), r, aa, a_b, a_r FROM " + tableName + " ORDER BY id");
        assertEquals(result.getMaterializedRows().toString(),
                "[[1, [1, -32768, null, 32767], [1, -128, 127], {\"5\":7,\"6\":null}, [10, -11, a], [[3], [null]], [true, false, null], [[8, true]]], " +
                        "[2, null, null, null, null, null, null, null], " +
                        "[3, [], [], {}, [null, null, null], [], [], []]]");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsSelectWithNestedSmallintTinyintOrc()
    {
        String tableName = "test_ctas_nested_smallint_tinyint_orc";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " WITH (format = 'ORC') AS SELECT * FROM (VALUES " +
                "(1, ARRAY[SMALLINT '-5', SMALLINT '6'], MAP(ARRAY[TINYINT '1'], ARRAY[SMALLINT '2']), CAST(ROW(TINYINT '3', ARRAY[SMALLINT '4', NULL]) AS ROW(t TINYINT, a ARRAY(SMALLINT)))), " +
                "(2, CAST(NULL AS ARRAY(SMALLINT)), CAST(NULL AS MAP(TINYINT, SMALLINT)), CAST(NULL AS ROW(t TINYINT, a ARRAY(SMALLINT))))" +
                ") AS v(id, a, m, r)", 2);
        MaterializedResult result = computeActual("SELECT id, a, json_format(CAST(m AS JSON)), r FROM " + tableName + " ORDER BY id");
        assertEquals(result.getMaterializedRows().toString(), "[[1, [-5, 6], {\"1\":2}, [3, [4, null]]], [2, null, null, null]]");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreatePartitionedTableAsSelectWithNestedSmallint()
    {
        String tableName = "test_ctas_partitioned_nested_smallint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['id']) AS " +
                "SELECT * FROM (VALUES (1, ARRAY[SMALLINT '10', SMALLINT '20']), (2, ARRAY[SMALLINT '30']), (1, ARRAY[TINYINT '40'])) AS v(id, a)", 3);
        assertQuery("SELECT id, a[1] FROM " + tableName + " ORDER BY id, a[1]", "VALUES (1, 10), (1, 40), (2, 30)");
        assertQuery("SELECT a[1] FROM " + tableName + " WHERE id = 2", "VALUES 30");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInsertNestedSmallintStillWorks()
    {
        String tableName = "test_insert_nested_smallint";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("CREATE TABLE " + tableName + " (id INTEGER, a ARRAY(SMALLINT), r ROW(s SMALLINT, t TINYINT))");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, ARRAY[SMALLINT '1', NULL], CAST(ROW(SMALLINT '2', TINYINT '3') AS ROW(s SMALLINT, t TINYINT)))", 1);
        MaterializedResult result = computeActual("SELECT id, a, r FROM " + tableName);
        assertEquals(result.getMaterializedRows().toString(), "[[1, [1, null], [2, 3]]]");
        assertUpdate("DROP TABLE " + tableName);
    }
}
