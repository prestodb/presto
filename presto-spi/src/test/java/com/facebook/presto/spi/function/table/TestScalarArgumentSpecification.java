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
package com.facebook.presto.spi.function.table;

import com.facebook.presto.common.type.DecimalType;
import com.facebook.presto.common.type.Type;
import io.airlift.slice.Slices;
import org.testng.annotations.Test;

import java.math.BigDecimal;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DateType.DATE;
import static com.facebook.presto.common.type.Decimals.encodeScaledValue;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.RealType.REAL;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;

/**
 * A native worker sends scalar default values as strings. They must be converted by the declared type.
 */
public class TestScalarArgumentSpecification
{
    private static Object defaultValue(Type type, String value)
    {
        return new ScalarArgumentSpecification("arg", type, false, value).getDefaultValue();
    }

    @Test
    public void testIntegralAndBooleanAndVarchar()
    {
        assertEquals(defaultValue(BIGINT, "42"), 42L);
        assertEquals(defaultValue(INTEGER, "7"), 7L);
        assertEquals(defaultValue(BOOLEAN, "true"), true);
        assertEquals(defaultValue(VARCHAR, "abc"), Slices.utf8Slice("abc"));
    }

    @Test
    public void testDouble()
    {
        assertEquals(defaultValue(DOUBLE, "1.5"), 1.5d);
        assertEquals(defaultValue(DOUBLE, "-2"), -2d);
    }

    @Test
    public void testReal()
    {
        // REAL is carried as the raw bits of a float in a long
        assertEquals(defaultValue(REAL, "1.5"), (long) floatToRawIntBits(1.5f));
    }

    @Test
    public void testDate()
    {
        // DATE is carried as days since the epoch
        assertEquals(defaultValue(DATE, "1970-01-02"), 1L);
        assertEquals(defaultValue(DATE, "2020-01-01"), 18262L);
    }

    @Test
    public void testShortDecimal()
    {
        // The unscaled value of 1.5 with scale 2 is 150
        assertEquals(defaultValue(DecimalType.createDecimalType(5, 2), "1.5"), 150L);
        assertEquals(defaultValue(DecimalType.createDecimalType(5, 2), "-3"), -300L);
    }

    @Test
    public void testLongDecimal()
    {
        assertEquals(
                defaultValue(DecimalType.createDecimalType(30, 2), "1.5"),
                encodeScaledValue(new BigDecimal("1.50")));
    }

    @Test
    public void testInvalidDefaultValues()
    {
        assertThatThrownBy(() -> defaultValue(DOUBLE, "abc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("default value 'abc' cannot be converted to the declared type: double");
        assertThatThrownBy(() -> defaultValue(REAL, "abc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("default value 'abc' cannot be converted to the declared type: real");
        assertThatThrownBy(() -> defaultValue(DATE, "not-a-date"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("default value 'not-a-date' cannot be converted to the declared type: date");
        assertThatThrownBy(() -> defaultValue(BIGINT, "1.5"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("default value '1.5' cannot be converted to the declared type: bigint");
        // More digits after the decimal point than the scale, so the value would be rounded
        assertThatThrownBy(() -> defaultValue(DecimalType.createDecimalType(5, 2), "1.234"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("default value '1.234' cannot be converted to the declared type: decimal(5,2)");
        // More digits than the precision
        assertThatThrownBy(() -> defaultValue(DecimalType.createDecimalType(5, 2), "12345.67"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("default value '12345.67' does not fit in the declared type: decimal(5,2)");
    }
}
