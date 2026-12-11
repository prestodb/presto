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
import com.facebook.presto.common.type.StandardTypes;
import com.facebook.presto.operator.aggregation.state.NullableDoubleState;
import com.facebook.presto.spi.function.AggregationFunction;
import com.facebook.presto.spi.function.AggregationState;
import com.facebook.presto.spi.function.BlockIndex;
import com.facebook.presto.spi.function.BlockPosition;
import com.facebook.presto.spi.function.CombineFunction;
import com.facebook.presto.spi.function.InputFunction;
import com.facebook.presto.spi.function.OutputFunction;
import com.facebook.presto.spi.function.SqlType;

import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.RealType.REAL;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;

@AggregationFunction(value = "sum_if", isCalledOnNullInput = true)
public final class RealSumIfAggregation
{
    private RealSumIfAggregation() {}

    @InputFunction
    public static void input(
            @AggregationState NullableDoubleState state,
            @BlockPosition @SqlType(StandardTypes.BOOLEAN) @NullablePosition Block condition,
            @BlockIndex int position,
            @BlockPosition @SqlType(StandardTypes.REAL) @NullablePosition Block value)
    {
        if (condition.isNull(position) || !BOOLEAN.getBoolean(condition, position) || value.isNull(position)) {
            return;
        }
        addValue(state, intBitsToFloat((int) REAL.getLong(value, position)));
    }

    @InputFunction
    public static void input(
            @AggregationState NullableDoubleState state,
            @BlockPosition @SqlType(StandardTypes.BOOLEAN) @NullablePosition Block condition,
            @BlockIndex int position,
            @BlockPosition @SqlType(StandardTypes.REAL) @NullablePosition Block value,
            @BlockPosition @SqlType(StandardTypes.REAL) @NullablePosition Block defaultValue)
    {
        if (condition.isNull(position) || !BOOLEAN.getBoolean(condition, position)) {
            if (defaultValue.isNull(position)) {
                return;
            }
            addValue(state, intBitsToFloat((int) REAL.getLong(defaultValue, position)));
            return;
        }
        if (value.isNull(position)) {
            return;
        }
        addValue(state, intBitsToFloat((int) REAL.getLong(value, position)));
    }

    private static void addValue(NullableDoubleState state, double contribution)
    {
        state.setNull(false);
        state.setDouble(state.getDouble() + contribution);
    }

    @CombineFunction
    public static void combine(@AggregationState NullableDoubleState state, @AggregationState NullableDoubleState otherState)
    {
        if (state.isNull()) {
            if (otherState.isNull()) {
                return;
            }
            state.setNull(false);
            state.setDouble(otherState.getDouble());
            return;
        }

        if (!otherState.isNull()) {
            state.setDouble(state.getDouble() + otherState.getDouble());
        }
    }

    @OutputFunction(StandardTypes.REAL)
    public static void output(@AggregationState NullableDoubleState state, BlockBuilder out)
    {
        if (state.isNull()) {
            out.appendNull();
        }
        else {
            REAL.writeLong(out, floatToRawIntBits((float) state.getDouble()));
        }
    }
}
