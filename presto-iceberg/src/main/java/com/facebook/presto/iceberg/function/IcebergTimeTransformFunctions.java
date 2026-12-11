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
package com.facebook.presto.iceberg.function;

import com.facebook.presto.common.function.SqlFunctionProperties;
import com.facebook.presto.common.type.StandardTypes;
import com.facebook.presto.common.type.TimestampType;
import com.facebook.presto.iceberg.IcebergPageSink;
import com.facebook.presto.spi.function.ScalarFunction;
import com.facebook.presto.spi.function.SqlType;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;

import static com.facebook.presto.common.type.DateTimeEncoding.unpackMillisUtc;
import static com.facebook.presto.common.type.SqlTimestamp.MICROSECONDS_PER_MILLISECOND;

public final class IcebergTimeTransformFunctions
{
    private IcebergTimeTransformFunctions() {}

    @ScalarFunction("month")
    @SqlType(StandardTypes.INTEGER)
    public static long monthDate(@SqlType(StandardTypes.DATE) long value)
    {
        return Transforms.month()
                .bind(Types.DateType.get())
                .apply((int) value);
    }

    @ScalarFunction("month")
    @SqlType(StandardTypes.INTEGER)
    public static long monthTimestamp(SqlFunctionProperties properties, @SqlType(StandardTypes.TIMESTAMP) long value)
    {
        long adjusted = (long) IcebergPageSink.adjustTimestampForPartitionTransform(properties, TimestampType.TIMESTAMP, value);
        return Transforms.month()
                .bind(Types.TimestampType.withoutZone())
                .apply(adjusted * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("month")
    @SqlType(StandardTypes.INTEGER)
    public static long monthTimestampWithTimeZone(@SqlType(StandardTypes.TIMESTAMP_WITH_TIME_ZONE) long value)
    {
        return Transforms.month()
                .bind(Types.TimestampType.withZone())
                .apply(unpackMillisUtc(value) * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("year")
    @SqlType(StandardTypes.INTEGER)
    public static long yearDate(@SqlType(StandardTypes.DATE) long value)
    {
        return Transforms.year()
                .bind(Types.DateType.get())
                .apply((int) value);
    }

    @ScalarFunction("year")
    @SqlType(StandardTypes.INTEGER)
    public static long yearTimestamp(SqlFunctionProperties properties, @SqlType(StandardTypes.TIMESTAMP) long value)
    {
        long adjusted = (long) IcebergPageSink.adjustTimestampForPartitionTransform(properties, TimestampType.TIMESTAMP, value);
        return Transforms.year()
                .bind(Types.TimestampType.withoutZone())
                .apply(adjusted * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("year")
    @SqlType(StandardTypes.INTEGER)
    public static long yearTimestampWithTimeZone(@SqlType(StandardTypes.TIMESTAMP_WITH_TIME_ZONE) long value)
    {
        return Transforms.year()
                .bind(Types.TimestampType.withZone())
                .apply(unpackMillisUtc(value) * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("day")
    @SqlType(StandardTypes.INTEGER)
    public static long dayDate(@SqlType(StandardTypes.DATE) long value)
    {
        return Transforms.day()
                .bind(Types.DateType.get())
                .apply((int) value);
    }

    @ScalarFunction("day")
    @SqlType(StandardTypes.INTEGER)
    public static long dayTimestamp(SqlFunctionProperties properties, @SqlType(StandardTypes.TIMESTAMP) long value)
    {
        long adjusted = (long) IcebergPageSink.adjustTimestampForPartitionTransform(properties, TimestampType.TIMESTAMP, value);
        return Transforms.day()
                .bind(Types.TimestampType.withoutZone())
                .apply(adjusted * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("day")
    @SqlType(StandardTypes.INTEGER)
    public static long dayTimestampWithTimeZone(@SqlType(StandardTypes.TIMESTAMP_WITH_TIME_ZONE) long value)
    {
        return Transforms.day()
                .bind(Types.TimestampType.withZone())
                .apply(unpackMillisUtc(value) * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("hour")
    @SqlType(StandardTypes.INTEGER)
    public static long hourTimestamp(SqlFunctionProperties properties, @SqlType(StandardTypes.TIMESTAMP) long value)
    {
        long adjusted = (long) IcebergPageSink.adjustTimestampForPartitionTransform(properties, TimestampType.TIMESTAMP, value);
        return Transforms.hour()
                .bind(Types.TimestampType.withoutZone())
                .apply(adjusted * MICROSECONDS_PER_MILLISECOND);
    }

    @ScalarFunction("hour")
    @SqlType(StandardTypes.INTEGER)
    public static long hourTimestampWithTimeZone(@SqlType(StandardTypes.TIMESTAMP_WITH_TIME_ZONE) long value)
    {
        return Transforms.hour()
                .bind(Types.TimestampType.withZone())
                .apply(unpackMillisUtc(value) * MICROSECONDS_PER_MILLISECOND);
    }
}