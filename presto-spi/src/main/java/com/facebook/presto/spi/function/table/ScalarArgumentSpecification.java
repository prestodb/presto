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

import com.facebook.presto.common.predicate.Primitives;
import com.facebook.presto.common.type.DateType;
import com.facebook.presto.common.type.DecimalType;
import com.facebook.presto.common.type.DoubleType;
import com.facebook.presto.common.type.RealType;
import com.facebook.presto.common.type.Type;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import jakarta.annotation.Nullable;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;

import static com.facebook.presto.common.type.Decimals.encodeScaledValue;
import static com.facebook.presto.common.type.Decimals.encodeShortScaledValue;
import static com.facebook.presto.spi.function.table.Preconditions.checkArgument;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.String.format;
import static java.math.RoundingMode.UNNECESSARY;
import static java.util.Objects.requireNonNull;

public class ScalarArgumentSpecification
        extends ArgumentSpecification
{
    public static final String argumentType = "ScalarArgumentSpecification";
    private final Type type;

    @JsonCreator
    public ScalarArgumentSpecification(
            @JsonProperty("name") String name,
            @JsonProperty("type") Type type,
            @JsonProperty("required") boolean required,
            @Nullable Object defaultValue)
    {
        super(name, required, convertDefaultValue(type, defaultValue));
        this.type = requireNonNull(type, "type is null");
        Object convertedValue = convertDefaultValue(type, defaultValue);
        if (convertedValue != null) {
            checkArgument(Primitives.wrap(type.getJavaType()).isInstance(convertedValue), format("default value %s does not match the declared type: %s", convertedValue, type));
        }
    }

    /**
     * Converts a default value sent as a string, for example by a native worker, to the Java value that
     * represents the type. The conversion depends on the Presto type, not on its Java container type:
     * REAL, DATE and short DECIMAL are all carried in a long, but their string forms differ.
     */
    private static Object convertDefaultValue(Type type, Object defaultValue)
    {
        if (defaultValue == null) {
            return null;
        }

        // If already the correct type, return as-is
        if (Primitives.wrap(type.getJavaType()).isInstance(defaultValue)) {
            return defaultValue;
        }

        if (!(defaultValue instanceof String)) {
            return defaultValue;
        }

        String stringValue = (String) defaultValue;
        try {
            if (type instanceof DoubleType) {
                return Double.parseDouble(stringValue);
            }
            if (type instanceof RealType) {
                return (long) floatToRawIntBits(Float.parseFloat(stringValue));
            }
            if (type instanceof DateType) {
                return LocalDate.parse(stringValue).toEpochDay();
            }
            if (type instanceof DecimalType) {
                return convertDecimal((DecimalType) type, stringValue);
            }
            return convertByJavaType(type, stringValue);
        }
        catch (NumberFormatException | ArithmeticException | DateTimeParseException e) {
            throw new IllegalArgumentException(format("default value '%s' cannot be converted to the declared type: %s", stringValue, type), e);
        }
    }

    private static Object convertDecimal(DecimalType type, String stringValue)
    {
        BigDecimal value = new BigDecimal(stringValue);
        // Fails with an ArithmeticException if the value would lose digits after the decimal point
        BigDecimal scaled = value.setScale(type.getScale(), UNNECESSARY);
        checkArgument(scaled.precision() <= type.getPrecision(), format("default value '%s' does not fit in the declared type: %s", stringValue, type));
        if (type.isShort()) {
            return encodeShortScaledValue(scaled, type.getScale());
        }
        return encodeScaledValue(scaled);
    }

    private static Object convertByJavaType(Type type, String stringValue)
    {
        Class<?> javaType = type.getJavaType();

        if (javaType == long.class || javaType == Long.class) {
            return Long.parseLong(stringValue);
        }
        else if (javaType == int.class || javaType == Integer.class) {
            return Integer.parseInt(stringValue);
        }
        else if (javaType == short.class || javaType == Short.class) {
            return Short.parseShort(stringValue);
        }
        else if (javaType == byte.class || javaType == Byte.class) {
            return Byte.parseByte(stringValue);
        }
        else if (javaType == boolean.class || javaType == Boolean.class) {
            return Boolean.parseBoolean(stringValue);
        }
        else if (javaType == Slice.class) {
            return Slices.utf8Slice(stringValue);
        }
        return stringValue;
    }

    @JsonProperty
    public Type getType()
    {
        return type;
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static final class Builder
    {
        private String name;
        private Type type;
        private boolean required = true;
        private Object defaultValue;

        private Builder() {}

        public Builder name(String name)
        {
            this.name = name;
            return this;
        }

        public Builder type(Type type)
        {
            this.type = type;
            return this;
        }

        public Builder defaultValue(Object defaultValue)
        {
            this.required = false;
            this.defaultValue = defaultValue;
            return this;
        }

        public ScalarArgumentSpecification build()
        {
            return new ScalarArgumentSpecification(name, type, required, defaultValue);
        }
    }

    @Override
    public String getArgumentType()
    {
        return argumentType;
    }
}
