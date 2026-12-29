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
import com.facebook.presto.common.CatalogSchemaName;
import com.facebook.presto.iceberg.function.IcebergTimeTransformFunctions;
import com.facebook.presto.metadata.FunctionExtractor;
import com.facebook.presto.operator.scalar.FunctionAssertions;
import com.facebook.presto.sql.analyzer.FeaturesConfig;
import com.facebook.presto.sql.analyzer.FunctionsConfig;
import com.google.common.collect.ImmutableList;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.TimeZoneKey.getTimeZoneKey;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;

/**
 * With legacy timestamp semantics, a TIMESTAMP is an instant that is displayed in the
 * session time zone. The Iceberg partition transform functions must use the session-local
 * value, as the Iceberg page sink does when writing partition values.
 * <p>
 * The session time zone is fixed per {@link FunctionAssertions}, so one is created for a zone
 * ahead of UTC (Asia/Kolkata, UTC+05:30) and one for a zone behind UTC (America/Los_Angeles,
 * UTC-08:00 in December).
 */
public class TestIcebergScalarFunctionsLegacyTimestamp
{
    private FunctionAssertions kolkata;
    private FunctionAssertions losAngeles;

    @BeforeClass
    public void setUp()
    {
        kolkata = createAssertions("Asia/Kolkata");
        losAngeles = createAssertions("America/Los_Angeles");
    }

    @AfterClass(alwaysRun = true)
    public void tearDown()
    {
        if (kolkata != null) {
            kolkata.close();
            kolkata = null;
        }
        if (losAngeles != null) {
            losAngeles.close();
            losAngeles = null;
        }
    }

    private static FunctionAssertions createAssertions(String timeZone)
    {
        Session session = testSessionBuilder()
                .setSystemProperty("legacy_timestamp", "true")
                .setTimeZoneKey(getTimeZoneKey(timeZone))
                .build();
        FunctionAssertions assertions = new FunctionAssertions(session, new FeaturesConfig(), new FunctionsConfig().setLegacyTimestamp(true), false, false);
        assertions.addConnectorFunctions(
                FunctionExtractor.extractFunctions(
                        ImmutableList.of(IcebergTimeTransformFunctions.class),
                        new CatalogSchemaName("iceberg", "system")),
                "iceberg");
        return assertions;
    }

    // Asia/Kolkata is ahead of UTC: 2024-01-01 02:00 local is 2023-12-31 20:30 UTC.
    // Iceberg partitions on the session-local value, so the results are for 2024-01-01.

    @Test
    public void testTimestampInZoneAheadOfUtc()
    {
        String timestamp = "cast('2024-01-01 02:00:00' as timestamp)";
        kolkata.assertFunction("iceberg.system.year(" + timestamp + ")", INTEGER, 54);
        kolkata.assertFunction("iceberg.system.month(" + timestamp + ")", INTEGER, 648);
        // 2024-01-01 is 19723 days after 1970-01-01
        kolkata.assertFunction("iceberg.system.day(" + timestamp + ")", INTEGER, 19723);
        // 19723 days * 24 hours + 2
        kolkata.assertFunction("iceberg.system.hour(" + timestamp + ")", INTEGER, 473354);
    }

    // America/Los_Angeles is behind UTC: 2023-12-31 20:00 local is 2024-01-01 04:00 UTC.
    // Iceberg partitions on the session-local value, so the results are for 2023-12-31.

    @Test
    public void testTimestampInZoneBehindUtc()
    {
        String timestamp = "cast('2023-12-31 20:00:00' as timestamp)";
        losAngeles.assertFunction("iceberg.system.year(" + timestamp + ")", INTEGER, 53);
        losAngeles.assertFunction("iceberg.system.month(" + timestamp + ")", INTEGER, 647);
        // 2023-12-31 is 19722 days after 1970-01-01
        losAngeles.assertFunction("iceberg.system.day(" + timestamp + ")", INTEGER, 19722);
        // 19722 days * 24 hours + 20
        losAngeles.assertFunction("iceberg.system.hour(" + timestamp + ")", INTEGER, 473348);
    }

    // With an explicit zone the value is the true UTC instant, whatever the session zone is.

    @Test
    public void testTimestampWithTimeZoneUsesUtcInstant()
    {
        // 2024-01-01 02:00 Asia/Kolkata is 2023-12-31 20:30 UTC
        kolkata.assertFunction("iceberg.system.month(cast('2024-01-01 02:00:00 Asia/Kolkata' as timestamp with time zone))", INTEGER, 647);
        kolkata.assertFunction("iceberg.system.year(cast('2024-01-01 02:00:00 Asia/Kolkata' as timestamp with time zone))", INTEGER, 53);

        // 2023-12-31 20:00 America/Los_Angeles is 2024-01-01 04:00 UTC
        losAngeles.assertFunction("iceberg.system.month(cast('2023-12-31 20:00:00 America/Los_Angeles' as timestamp with time zone))", INTEGER, 648);
        losAngeles.assertFunction("iceberg.system.year(cast('2023-12-31 20:00:00 America/Los_Angeles' as timestamp with time zone))", INTEGER, 54);
    }
}
