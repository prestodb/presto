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
package com.facebook.presto.operator.aggregation;

import com.facebook.presto.common.block.Block;
import com.facebook.presto.common.block.BlockBuilder;
import com.facebook.presto.common.type.BigintType;
import com.facebook.presto.common.type.StandardTypes;
import com.facebook.presto.operator.aggregation.state.NullableLongState;
import com.facebook.presto.spi.function.AggregationFunction;
import com.facebook.presto.spi.function.AggregationState;
import com.facebook.presto.spi.function.BlockIndex;
import com.facebook.presto.spi.function.BlockPosition;
import com.facebook.presto.spi.function.CombineFunction;
import com.facebook.presto.spi.function.InputFunction;
import com.facebook.presto.spi.function.OutputFunction;
import com.facebook.presto.spi.function.SqlType;
import com.facebook.presto.type.BigintOperators;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;

@AggregationFunction(value = "sum_if", isCalledOnNullInput = true)
public final class LongSumIfAggregation
{
    private LongSumIfAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState NullableLongState state,
            @BlockPosition @SqlType(StandardTypes.BOOLEAN) @NullablePosition Block condition,
            @BlockIndex int position,
            @BlockPosition @SqlType(StandardTypes.BIGINT) @NullablePosition Block value)
    {
        if (condition.isNull(position) || !BOOLEAN.getBoolean(condition, position) || value.isNull(position)) {
            return;
        }
        addValue(state, BIGINT.getLong(value, position));
    }

    @InputFunction
    public static void input(
            @AggregationState NullableLongState state,
            @BlockPosition @SqlType(StandardTypes.BOOLEAN) @NullablePosition Block condition,
            @BlockIndex int position,
            @BlockPosition @SqlType(StandardTypes.BIGINT) @NullablePosition Block value,
            @BlockPosition @SqlType(StandardTypes.BIGINT) @NullablePosition Block defaultValue)
    {
        if (condition.isNull(position) || !BOOLEAN.getBoolean(condition, position)) {
            if (defaultValue.isNull(position)) {
                return;
            }
            addValue(state, BIGINT.getLong(defaultValue, position));
            return;
        }
        if (value.isNull(position)) {
            return;
        }
        addValue(state, BIGINT.getLong(value, position));
    }

    private static void addValue(NullableLongState state, long contribution)
    {
        state.setNull(false);
        state.setLong(BigintOperators.add(state.getLong(), contribution));
    }

    @CombineFunction
    public static void combine(@AggregationState NullableLongState state, @AggregationState NullableLongState otherState)
    {
        if (state.isNull()) {
            if (otherState.isNull()) {
                return;
            }
            state.setNull(false);
            state.setLong(otherState.getLong());
            return;
        }

        if (!otherState.isNull()) {
            state.setLong(BigintOperators.add(state.getLong(), otherState.getLong()));
        }
    }

    @OutputFunction(StandardTypes.BIGINT)
    public static void output(@AggregationState NullableLongState state, BlockBuilder out)
    {
        NullableLongState.write(BigintType.BIGINT, state, out);
    }
}
