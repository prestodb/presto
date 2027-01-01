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
package com.facebook.presto.sql.query;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class TestUnnest
{
    private QueryAssertions assertions;

    @BeforeClass
    public void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterClass(alwaysRun = true)
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testUnnestArrays()
    {
        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[2, 5])",
                "VALUES (2), (5)");

        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[2, 5], ARRAY['dog', 'cat', 'bird'])",
                "VALUES (2, 'dog'), (5, 'cat'), (null, 'bird')");

        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[2, 5, null], ARRAY['dog', 'cat', 'bird'])",
                "VALUES (2, 'dog'), (5, 'cat'), (null, 'bird')");
    }

    @Test
    public void testUnnestArrayRows()
    {
        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[ROW(1, 1.1), ROW(3, 3.3)], ARRAY[ROW('a', true), ROW('b', false)])",
                "VALUES (1, 1.1, 'a', true), (3, 3.3, 'b', false)");
        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[ROW(1, 1.1), ROW(3, 3.3)], ARRAY[ROW('a', true), null])",
                "VALUES (1, 1.1, 'a', true), (3, 3.3, null, null)");
        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[ROW(1, 1.1), ROW(3, 3.3)], ARRAY[null, ROW('a', true), null])",
                "VALUES (1, 1.1, null, null), (3, 3.3,  'a', true), (null, null, null, null)");
        assertions.assertQuery(
                "SELECT * FROM UNNEST(ARRAY[ROW(1, 1.1), ROW(3, 3.3)], ARRAY[null, ROW(null, true), null])",
                "VALUES (1, 1.1, null, null), (3, 3.3,  null, true), (null, null, null, null)");
        assertions.assertQuery(
                "SELECT x, y FROM (VALUES (ARRAY[ROW(1.0, 2), ROW(3, 4.123)])) AS t(a) CROSS JOIN UNNEST(a) t(x, y)",
                "VALUES (1.0, 2), (3, 4.123)");
        assertions.assertQuery(
                "SELECT x, y, z FROM (VALUES (ARRAY[ROW(1, 2), ROW(3, 4)])) t(a) CROSS JOIN (VALUES (1), (2)) s(z) CROSS JOIN UNNEST(a) t(x, y)",
                "VALUES (1, 2, 1), (1, 2, 2), (3, 4, 1), (3, 4, 2)");
    }

    @Test
    public void testUnnestPreserveColumnName()
    {
        assertions.assertQuery(
                "SELECT x FROM UNNEST(CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar))))",
                "VALUES (1), (2)");

        assertions.assertFails(
                "SELECT x FROM" +
                        "(VALUES (3)) AS t(x)" +
                        "CROSS JOIN UNNEST(CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar))))",
                ".*Column 'x' is ambiguous.*");

        assertions.assertQuery(
                "SELECT t.x FROM" +
                        "(VALUES (3)) AS t(x)" +
                        "CROSS JOIN UNNEST(CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar))))",
                "VALUES (3), (3)");

        assertions.assertQuery(
                "SELECT u.x FROM" +
                        "(VALUES (3)) AS t(x)" +
                        "CROSS JOIN UNNEST(CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar)))) u",
                "VALUES (1), (2)");
    }

    @Test
    public void testUnnestMultiExpr()
    {
        assertions.assertFails(
                "SELECT x " +
                        "FROM UNNEST(" +
                        "   CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar)))," +
                        "   CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar))))",
                ".*Column 'x' is ambiguous.*");

        assertions.assertQuery(
                "SELECT t3 " +
                        "FROM UNNEST(" +
                        "   CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(x int, y varchar)))," +
                        "   CAST(ARRAY[ROW(3, 'c'), ROW(4, 'd')] as ARRAY(ROW(x int, y varchar)))) t(t1,t2,t3,t4)",
                "VALUES (3), (4)");

        assertions.assertQuery(
                "SELECT x " +
                        "FROM UNNEST(" +
                        "   CAST(ARRAY[ROW(1, 'a'), ROW(2, 'b')] as ARRAY(ROW(a int, b varchar)))," +
                        "   CAST(ARRAY[ROW(3, 'c'), ROW(4, 'd')] as ARRAY(ROW(x int, y varchar))))",
                "VALUES (3), (4)");
    }

    @Test
    public void testLeftJoinUnnest()
    {
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) LEFT JOIN UNNEST(x) ON true",
                "VALUES (ARRAY[1, null], 1), (ARRAY[1, null], null)");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) LEFT OUTER JOIN UNNEST(x) WITH ORDINALITY ON true",
                "VALUES (ARRAY[1, null], 1, BIGINT '1'), (ARRAY[1, null], null, BIGINT '2')");

        // empty and NULL collections keep the left row, with NULL unnest columns and NULL ordinality
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[]) a(x) LEFT JOIN UNNEST(x) ON true",
                "VALUES (ARRAY[], null)");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[]) a(x) LEFT JOIN UNNEST(x) WITH ORDINALITY ON true",
                "VALUES (ARRAY[], null, CAST(NULL AS bigint))");
        assertions.assertQuery(
                "SELECT k, x, n FROM (VALUES (1, ARRAY[10, 20]), (2, ARRAY[]), (3, NULL), (4, ARRAY[CAST(NULL AS integer)])) t(k, a) " +
                        "LEFT JOIN UNNEST(a) WITH ORDINALITY AS u(x, n) ON true",
                "VALUES (1, 10, BIGINT '1'), (1, 20, BIGINT '2'), (2, null, null), (3, null, null), (4, null, BIGINT '1')");
        assertions.assertQuery(
                "SELECT * FROM (VALUES 'a', 'b') LEFT JOIN UNNEST(ARRAY[]) ON true",
                "VALUES ('a', null), ('b', null)");

        // maps
        assertions.assertQuery(
                "SELECT k, mk, mv FROM (VALUES (1, MAP(ARRAY['x'], ARRAY[1])), (2, MAP()), (3, CAST(NULL AS map(varchar, integer)))) t(k, m) " +
                        "LEFT JOIN UNNEST(m) AS u(mk, mv) ON true",
                "VALUES (1, CAST('x' AS varchar), 1), (2, null, null), (3, null, null)");

        // several arguments: the row count follows the longest argument and the others are padded with NULLs
        assertions.assertQuery(
                "SELECT * FROM (VALUES 1) LEFT JOIN UNNEST(MAP(ARRAY[1, 2], ARRAY['a', 'b']), ARRAY[ROW(3, 'c', true)]) WITH ORDINALITY ON true",
                "VALUES (1, 1, 'a', 3, 'c', true, BIGINT '1'), (1, 2, 'b', null, null, null, BIGINT '2')");
        assertions.assertQuery(
                "SELECT * FROM (VALUES 1) LEFT JOIN UNNEST(MAP(ARRAY[1], ARRAY['a']), ARRAY[true, false], ARRAY[]) WITH ORDINALITY ON true",
                "VALUES (1, 1, 'a', true, null, BIGINT '1'), (1, null, null, false, null, BIGINT '2')");
        assertions.assertQuery(
                "SELECT k, x, y FROM (VALUES (1, ARRAY[1, 2], ARRAY['p']), (2, ARRAY[], ARRAY['q']), (3, ARRAY[], NULL)) t(k, a, b) " +
                        "LEFT JOIN UNNEST(a, b) AS u(x, y) ON true",
                "VALUES (1, 1, 'p'), (1, 2, null), (2, null, 'q'), (3, null, null)");

        // the same expression unnested twice
        assertions.assertQuery(
                "SELECT k, x, y, n FROM (VALUES (1, ARRAY[7, 8]), (2, ARRAY[])) t(k, a) LEFT JOIN UNNEST(a, a) WITH ORDINALITY AS u(x, y, n) ON true",
                "VALUES (1, 7, 7, BIGINT '1'), (1, 8, 8, BIGINT '2'), (2, null, null, null)");

        // chained, filtered and aggregated
        assertions.assertQuery(
                "SELECT k, x, y FROM (VALUES (1, ARRAY[1, 2], ARRAY['p']), (2, ARRAY[], ARRAY['q']), (3, ARRAY[], NULL)) t(k, a, b) " +
                        "LEFT JOIN UNNEST(a) AS u(x) ON true LEFT JOIN UNNEST(b) AS v(y) ON true",
                "VALUES (1, 1, 'p'), (1, 2, 'p'), (2, null, 'q'), (3, null, null)");
        assertions.assertQuery(
                "SELECT k FROM (VALUES (1, ARRAY[1, 2]), (2, ARRAY[]), (3, NULL)) t(k, a) LEFT JOIN UNNEST(a) AS u(x) ON true WHERE x IS NULL",
                "VALUES 2, 3");
        assertions.assertQuery(
                "SELECT k, count(*), count(x) FROM (VALUES (1, ARRAY[1, 2]), (2, ARRAY[]), (3, NULL)) t(k, a) LEFT JOIN UNNEST(a) AS u(x) ON true GROUP BY k",
                "VALUES (1, BIGINT '2', BIGINT '2'), (2, BIGINT '1', BIGINT '0'), (3, BIGINT '1', BIGINT '0')");
    }

    @Test
    public void testLeftJoinUnnestArrayOfRows()
    {
        String query = "SELECT * FROM (VALUES (1, ARRAY[ROW(1, 'a'), ROW(2, 'b')]), (2, ARRAY[]), (3, NULL)) t(k, a) " +
                "LEFT JOIN UNNEST(a) WITH ORDINALITY ON true";
        assertions.assertQuery(
                query,
                "VALUES " +
                        "(1, ARRAY[ROW(1, 'a'), ROW(2, 'b')], 1, 'a', BIGINT '1'), " +
                        "(1, ARRAY[ROW(1, 'a'), ROW(2, 'b')], 2, 'b', BIGINT '2'), " +
                        "(2, ARRAY[], null, null, null), " +
                        "(3, null, null, null, null)");

        try (QueryAssertions legacyUnnest = new QueryAssertions(ImmutableMap.of("legacy_unnest", "true"))) {
            legacyUnnest.assertQuery(
                    query,
                    "VALUES " +
                            "(1, ARRAY[ROW(1, 'a'), ROW(2, 'b')], ROW(1, 'a'), BIGINT '1'), " +
                            "(1, ARRAY[ROW(1, 'a'), ROW(2, 'b')], ROW(2, 'b'), BIGINT '2'), " +
                            "(2, ARRAY[], null, null), " +
                            "(3, null, null, null)");
        }
    }

    @Test
    public void testInnerJoinUnnest()
    {
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) INNER JOIN UNNEST(x) ON true",
                "VALUES (ARRAY[1, null], 1), (ARRAY[1, null], null)");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) INNER JOIN UNNEST(x) WITH ORDINALITY ON true",
                "VALUES (ARRAY[1, null], 1, BIGINT '1'), (ARRAY[1, null], null, BIGINT '2')");
        assertEmptyResult("SELECT * FROM (VALUES ARRAY[]) a(x) INNER JOIN UNNEST(x) ON true");
        assertEmptyResult("SELECT * FROM (VALUES ARRAY[]) a(x) INNER JOIN UNNEST(x) WITH ORDINALITY ON true");
    }

    @Test
    public void testRightJoinUnnest()
    {
        // every unnested row comes from a left row, so RIGHT JOIN ... ON true behaves like INNER JOIN
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) RIGHT JOIN UNNEST(x) ON true",
                "VALUES (ARRAY[1, null], 1), (ARRAY[1, null], null)");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) RIGHT OUTER JOIN UNNEST(x) WITH ORDINALITY ON true",
                "VALUES (ARRAY[1, null], 1, BIGINT '1'), (ARRAY[1, null], null, BIGINT '2')");
        assertEmptyResult("SELECT * FROM (VALUES ARRAY[]) a(x) RIGHT JOIN UNNEST(x) ON true");
    }

    @Test
    public void testFullJoinUnnest()
    {
        // every unnested row comes from a left row, so FULL JOIN ... ON true behaves like LEFT JOIN
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) FULL JOIN UNNEST(x) ON true",
                "VALUES (ARRAY[1, null], 1), (ARRAY[1, null], null)");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[1, null]) a(x) FULL OUTER JOIN UNNEST(x) WITH ORDINALITY ON true",
                "VALUES (ARRAY[1, null], 1, BIGINT '1'), (ARRAY[1, null], null, BIGINT '2')");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[]) a(x) FULL JOIN UNNEST(x) ON true",
                "VALUES (ARRAY[], null)");
        assertions.assertQuery(
                "SELECT * FROM (VALUES ARRAY[]) a(x) FULL JOIN UNNEST(x) WITH ORDINALITY ON true",
                "VALUES (ARRAY[], null, CAST(NULL AS bigint))");
    }

    @Test
    public void testConditionalJoinUnnest()
    {
        for (String joinType : ImmutableList.of("INNER", "LEFT", "RIGHT", "FULL")) {
            assertions.assertFails(
                    "SELECT * FROM (VALUES ARRAY[1, null]) a(x) " + joinType + " JOIN UNNEST(x) b(y) ON b.y = 1",
                    "line .*: UNNEST in conditional JOIN is not supported");
            assertions.assertFails(
                    "SELECT * FROM (VALUES ARRAY[1, null]) a(x) " + joinType + " JOIN UNNEST(x) b(y) ON 1 = 1",
                    "line .*: UNNEST in conditional JOIN is not supported");
        }
    }

    private void assertEmptyResult(String query)
    {
        assertions.assertQuery("SELECT count(*) FROM (" + query + ")", "VALUES BIGINT '0'");
    }
}
