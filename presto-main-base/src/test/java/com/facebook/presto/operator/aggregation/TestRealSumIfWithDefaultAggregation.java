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
import com.google.common.collect.ImmutableList;
import org.testng.annotations.Test;

import java.util.List;

import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.RealType.REAL;
import static java.lang.Float.floatToRawIntBits;

public class TestRealSumIfWithDefaultAggregation
        extends AbstractTestAggregationFunction
{
    private static final float DEFAULT_VALUE = 0.5f;

    @Override
    public Block[] getSequenceBlocks(int start, int length)
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, length);
        BlockBuilder values = REAL.createBlockBuilder(null, length);
        BlockBuilder defaults = REAL.createBlockBuilder(null, length);

        for (int i = start; i < start + length; i++) {
            BOOLEAN.writeBoolean(conditions, i % 2 == 0);
            REAL.writeLong(values, floatToRawIntBits((float) i));
            REAL.writeLong(defaults, floatToRawIntBits(DEFAULT_VALUE));
        }

        return new Block[] {conditions.build(), values.build(), defaults.build()};
    }

    @Override
    public Number getExpectedValue(int start, int length)
    {
        if (length == 0) {
            return null;
        }

        float sum = 0;

        for (int i = start; i < start + length; i++) {
            if (i % 2 == 0) {
                sum += i;
            }
            else {
                sum += DEFAULT_VALUE;
            }
        }

        return sum;
    }

    @Override
    protected String getFunctionName()
    {
        return "sum_if";
    }

    @Override
    protected List<String> getFunctionParameterTypes()
    {
        return ImmutableList.of(StandardTypes.BOOLEAN, StandardTypes.REAL, StandardTypes.REAL);
    }

    @Test
    public void testAllValuesNullWithTrueCondition()
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, 5);
        BlockBuilder values = REAL.createBlockBuilder(null, 5);
        BlockBuilder defaults = REAL.createBlockBuilder(null, 5);

        for (int i = 0; i < 5; i++) {
            BOOLEAN.writeBoolean(conditions, true);
            values.appendNull();
            REAL.writeLong(defaults, floatToRawIntBits(DEFAULT_VALUE));
        }

        Block[] blocks = new Block[] {conditions.build(), values.build(), defaults.build()};

        testAggregation(null, blocks);
    }

    @Test
    public void testAllConditionsFalse()
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, 5);
        BlockBuilder values = REAL.createBlockBuilder(null, 5);
        BlockBuilder defaults = REAL.createBlockBuilder(null, 5);

        for (int i = 0; i < 5; i++) {
            BOOLEAN.writeBoolean(conditions, false);
            REAL.writeLong(values, floatToRawIntBits((float) i));
            REAL.writeLong(defaults, floatToRawIntBits(DEFAULT_VALUE));
        }

        Block[] blocks = new Block[] {conditions.build(), values.build(), defaults.build()};

        testAggregation(5 * DEFAULT_VALUE, blocks);
    }

    @Test
    public void testAllConditionsNull()
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, 5);
        BlockBuilder values = REAL.createBlockBuilder(null, 5);
        BlockBuilder defaults = REAL.createBlockBuilder(null, 5);

        for (int i = 0; i < 5; i++) {
            conditions.appendNull();
            REAL.writeLong(values, floatToRawIntBits((float) i));
            REAL.writeLong(defaults, floatToRawIntBits(DEFAULT_VALUE));
        }

        Block[] blocks = new Block[] {conditions.build(), values.build(), defaults.build()};

        testAggregation(5 * DEFAULT_VALUE, blocks);
    }

    @Test
    public void testFalseConditionWithNullValue()
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, 5);
        BlockBuilder values = REAL.createBlockBuilder(null, 5);
        BlockBuilder defaults = REAL.createBlockBuilder(null, 5);

        for (int i = 0; i < 5; i++) {
            BOOLEAN.writeBoolean(conditions, false);
            values.appendNull();
            REAL.writeLong(defaults, floatToRawIntBits(DEFAULT_VALUE));
        }

        Block[] blocks = new Block[] {conditions.build(), values.build(), defaults.build()};

        testAggregation(5 * DEFAULT_VALUE, blocks);
    }

    @Test
    public void testTrueConditionWithNullDefault()
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, 5);
        BlockBuilder values = REAL.createBlockBuilder(null, 5);
        BlockBuilder defaults = REAL.createBlockBuilder(null, 5);

        for (int i = 0; i < 5; i++) {
            BOOLEAN.writeBoolean(conditions, true);
            REAL.writeLong(values, floatToRawIntBits((float) i));
            defaults.appendNull();
        }

        Block[] blocks = new Block[] {conditions.build(), values.build(), defaults.build()};

        testAggregation(10.0f, blocks);
    }

    @Test
    public void testNullConditionWithNullValue()
    {
        BlockBuilder conditions = BOOLEAN.createBlockBuilder(null, 5);
        BlockBuilder values = REAL.createBlockBuilder(null, 5);
        BlockBuilder defaults = REAL.createBlockBuilder(null, 5);

        for (int i = 0; i < 5; i++) {
            conditions.appendNull();
            values.appendNull();
            REAL.writeLong(defaults, floatToRawIntBits(DEFAULT_VALUE));
        }

        Block[] blocks = new Block[] {conditions.build(), values.build(), defaults.build()};

        testAggregation(5 * DEFAULT_VALUE, blocks);
    }
}
