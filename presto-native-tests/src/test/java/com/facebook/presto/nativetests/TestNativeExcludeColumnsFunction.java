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
package com.facebook.presto.nativetests;

import com.facebook.presto.testing.ExpectedQueryRunner;
import com.facebook.presto.testing.QueryRunner;
import com.facebook.presto.tests.AbstractTestQueryFramework;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static com.facebook.presto.nativeworker.NativeQueryRunnerUtils.createOrders;
import static com.facebook.presto.nativeworker.PrestoNativeQueryRunnerUtils.javaHiveQueryRunnerBuilder;
import static com.facebook.presto.nativeworker.PrestoNativeQueryRunnerUtils.nativeHiveQueryRunnerBuilder;
import static com.facebook.presto.sidecar.NativeSidecarPluginQueryRunnerUtils.setupNativeSidecarPlugin;
import static java.lang.Boolean.parseBoolean;

/**
 * Test for exclude_columns table function with native execution, using inline VALUES data
 * and the tpch orders table.
 */
public class TestNativeExcludeColumnsFunction
        extends AbstractTestQueryFramework
{
    private String storageFormat;
    private boolean sidecarEnabled;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner expected = nativeHiveQueryRunnerBuilder()
                .setStorageFormat(storageFormat)
                .setAddStorageFormatToPath(true)
                .setUseThrift(true)
                .setCoordinatorSidecarEnabled(sidecarEnabled)
                .setLoadTvfPlugin(true)
                .build();
        if (sidecarEnabled) {
            setupNativeSidecarPlugin(expected);
        }
        return expected;
    }

    @Override
    protected ExpectedQueryRunner createExpectedQueryRunner()
            throws Exception
    {
        return javaHiveQueryRunnerBuilder()
                .setStorageFormat(storageFormat)
                .setAddStorageFormatToPath(true)
                .build();
    }

    @Override
    protected void createTables()
    {
        createOrders((QueryRunner) getExpectedQueryRunner(), storageFormat);
    }

    @BeforeClass
    @Override
    public void init()
            throws Exception
    {
        storageFormat = System.getProperty("storageFormat", "PARQUET");
        sidecarEnabled = parseBoolean(System.getProperty("sidecarEnabled", "true"));
        super.init();
    }

    @Test
    public void testExcludeColumnsFunction()
    {
        // Test excluding a single column
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment))," +
                        "    columns => DESCRIPTOR(comment)))",
                "SELECT * FROM (VALUES (1, 'USA', 2)) t(nationkey, name, regionkey)");

        // Test excluding multiple columns
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR(regionkey, nationkey)))",
                "SELECT * FROM (VALUES ('USA', 'United States')) t(name, comment)");
    }

    @Test
    public void testInvalidArgument()
    {
        // Test null descriptor
        assertQueryFails("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => CAST(null AS DESCRIPTOR)))",
                "COLUMNS descriptor is null");

        // Test empty descriptor
        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR()))",
                "line 1:156: Invalid descriptor argument COLUMNS. Descriptors should be formatted as 'DESCRIPTOR(name [type], ...)'");

        // Test non-existent columns
        assertQueryFailsExact("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR(foo, comment, bar)))",
                "Excluded columns: [foo, bar] not present in the table");

        // Test descriptor with types
        assertQueryFails("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR(nationkey bigint, comment)))",
                "COLUMNS descriptor contains types");

        assertQueryFails("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR(nationkey bigint, comment varchar)))",
                "COLUMNS descriptor contains types");

        // Test excluding all columns
        assertQueryFails("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR(nationkey, name, regionkey, comment)))",
                "All columns are excluded");
    }

    @Test
    public void testColumnResolution()
    {
        // excluded column names are matched case-insensitive
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT 1, 2, 3, 4, 5) t(a, B, \"c\", \"D\", e), " +
                        "    columns => DESCRIPTOR(\"A\", \"b\", C, d)))",
                "SELECT 5");
    }

    @Test
    public void testReturnedColumnNames()
    {
        // the function preserves the incoming column names. (However, due to how the analyzer handles identifiers, these are not the canonical names according to the SQL identifier semantics.)
        assertQuery("SELECT a, b, c, d " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT 1, 2, 3, 4, 5) t(a, B, \"c\", \"D\", e), " +
                        "    columns => DESCRIPTOR(e)))",
                "SELECT 1, 2, 3, 4");
    }

    @Test
    public void testAnonymousColumn()
    {
        // cannot exclude an unnamed columns. the unnamed columns are passed on unnamed.
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT 1 a, 2, 3 c, 4), " +
                        "    columns => DESCRIPTOR(a, c)))",
                "SELECT 2, 4");
    }

    @Test
    public void testDuplicateExcludedColumn()
    {
        // duplicates in excluded column names are allowed
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, 'USA', 2, 'United States')) t(nationkey, name, regionkey, comment)), " +
                        "    columns => DESCRIPTOR(comment, name, comment)))",
                "SELECT * FROM (VALUES (1, 2)) t(nationkey, regionkey)");
    }

    @Test
    public void testDuplicateInputColumn()
    {
        // all input columns with given name are excluded
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT 1, 2, 3, 4, 5) t(a, b, c, a, b), " +
                        "    columns => DESCRIPTOR(a, b)))",
                "SELECT 3");
    }

    @Test
    public void testBigInput()
    {
        // The 15k-row orders table spans several splits, pages and drivers.
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(orders), " +
                        "    columns => DESCRIPTOR(orderstatus, orderdate, orderpriority, clerk, shippriority, comment)))",
                "SELECT orderkey, custkey, totalprice FROM orders");
    }

    @Test
    public void testEmptyInput()
    {
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM orders WHERE false), " +
                        "    columns => DESCRIPTOR(orderstatus, orderdate, orderpriority, clerk, shippriority, comment)))",
                "SELECT orderkey, custkey, totalprice FROM orders WHERE false");
    }

    @Test
    public void testNullValues()
    {
        assertQuery("SELECT * " +
                        "FROM TABLE(exclude_columns( " +
                        "    input => TABLE(SELECT * FROM (VALUES (1, CAST(NULL AS bigint), 'x'), (CAST(NULL AS integer), 2, CAST(NULL AS varchar)), (3, CAST(NULL AS bigint), CAST(NULL AS varchar))) t(a, b, c)), " +
                        "    columns => DESCRIPTOR(b)))",
                "SELECT * FROM (VALUES (1, 'x'), (CAST(NULL AS integer), CAST(NULL AS varchar)), (3, CAST(NULL AS varchar))) t(a, c)");
    }
}
