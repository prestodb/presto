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

import com.google.common.collect.ImmutableMap;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes.Counts;
import org.apache.iceberg.MetricsModes.Full;
import org.apache.iceberg.MetricsModes.MetricsMode;
import org.apache.iceberg.MetricsModes.None;
import org.apache.iceberg.MetricsModes.Truncate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.function.Function;

import static com.facebook.presto.iceberg.IcebergAbstractMetadata.getColumnMetricsModes;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.TableProperties.DEFAULT_WRITE_METRICS_MODE;
import static org.apache.iceberg.TableProperties.METRICS_MAX_INFERRED_COLUMN_DEFAULTS;
import static org.apache.iceberg.TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX;
import static org.testng.Assert.assertEquals;

public class TestIcebergColumnMetricsModes
{
    private static final MetricsMode DEFAULT_MODE = Truncate.withLength(16);

    @Test
    public void testUppercaseNameResolvesToItsColumnMode()
    {
        Function<String, MetricsMode> modes = modes(
                schema("ID", "VALUE"),
                ImmutableMap.of(METRICS_MODE_COLUMN_CONF_PREFIX + "VALUE", "none"));

        assertEquals(modes.apply("id"), DEFAULT_MODE);
        assertEquals(modes.apply("value"), None.get());
    }

    @Test
    public void testMixedCaseNamesResolveToTheirColumnModes()
    {
        Function<String, MetricsMode> modes = modes(
                schema("orderId", "Value", "Other"),
                ImmutableMap.of(
                        DEFAULT_WRITE_METRICS_MODE, "none",
                        METRICS_MODE_COLUMN_CONF_PREFIX + "orderId", "counts",
                        METRICS_MODE_COLUMN_CONF_PREFIX + "Value", "truncate(8)"));

        assertEquals(modes.apply("orderid"), Counts.get());
        assertEquals(modes.apply("value"), Truncate.withLength(8));
        assertEquals(modes.apply("other"), None.get());
    }

    @Test
    public void testExactMatchWinsOverNormalizedMatch()
    {
        Function<String, MetricsMode> modes = modes(
                schema("A", "a"),
                ImmutableMap.of(
                        METRICS_MODE_COLUMN_CONF_PREFIX + "A", "full",
                        METRICS_MODE_COLUMN_CONF_PREFIX + "a", "counts"));

        assertEquals(modes.apply("a"), Counts.get());
    }

    @Test
    public void testFirstColumnWinsWhenNormalizedNamesCollide()
    {
        Function<String, MetricsMode> modes = modes(
                schema("Ab", "AB"),
                ImmutableMap.of(
                        METRICS_MODE_COLUMN_CONF_PREFIX + "Ab", "counts",
                        METRICS_MODE_COLUMN_CONF_PREFIX + "AB", "full"));

        assertEquals(modes.apply("ab"), Counts.get());
    }

    @Test
    public void testNestedFieldsDifferingOnlyByCaseDoNotAffectLookup()
    {
        Schema schema = new Schema(
                NestedField.optional(1, "ID", IntegerType.get()),
                NestedField.optional(2, "S", StructType.of(
                        NestedField.optional(3, "a", IntegerType.get()),
                        NestedField.optional(4, "A", IntegerType.get()))));
        Function<String, MetricsMode> modes = modes(schema, ImmutableMap.of(METRICS_MODE_COLUMN_CONF_PREFIX + "ID", "counts"));

        assertEquals(modes.apply("id"), Counts.get());
    }

    @Test
    public void testNameWhoseLowercaseFormChangesLength()
    {
        // U+0130 lowercases to two characters, so equalsIgnoreCase cannot match the engine's name
        String dottedI = "\u0130X";
        Function<String, MetricsMode> modes = modes(schema("ID", dottedI), ImmutableMap.of(METRICS_MODE_COLUMN_CONF_PREFIX + dottedI, "none"));

        assertEquals(modes.apply(dottedI.toLowerCase(ENGLISH)), None.get());
    }

    @Test
    public void testUnknownNameGetsDefaultMode()
    {
        Function<String, MetricsMode> modes = modes(schema("ID"), ImmutableMap.of(METRICS_MODE_COLUMN_CONF_PREFIX + "ID", "none"));

        assertEquals(modes.apply("missing"), DEFAULT_MODE);
    }

    @Test
    public void testInferredDefaultsBeyondColumnLimit()
    {
        Function<String, MetricsMode> modes = modes(
                schema("ID", "VALUE", "ORDER_ID", "EXTRA"),
                ImmutableMap.of(METRICS_MAX_INFERRED_COLUMN_DEFAULTS, "2"));

        assertEquals(modes.apply("id"), DEFAULT_MODE);
        assertEquals(modes.apply("value"), DEFAULT_MODE);
        assertEquals(modes.apply("order_id"), None.get());
        assertEquals(modes.apply("extra"), None.get());
    }

    @Test
    public void testFullModeIsKept()
    {
        Function<String, MetricsMode> modes = modes(schema("ID"), ImmutableMap.of(METRICS_MODE_COLUMN_CONF_PREFIX + "ID", "full"));

        assertEquals(modes.apply("id"), Full.get());
    }

    private static Function<String, MetricsMode> modes(Schema schema, Map<String, String> tableProperties)
    {
        MetricsConfig metricsConfig = MetricsConfig.from(tableProperties, schema, SortOrder.unsorted());
        return getColumnMetricsModes(schema, metricsConfig, name -> name.toLowerCase(ENGLISH));
    }

    private static Schema schema(String... columnNames)
    {
        NestedField[] fields = new NestedField[columnNames.length];
        for (int i = 0; i < columnNames.length; i++) {
            fields[i] = NestedField.optional(i + 1, columnNames[i], IntegerType.get());
        }
        return new Schema(fields);
    }
}
