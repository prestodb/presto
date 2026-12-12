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

import com.facebook.presto.common.type.RowType;
import com.google.common.collect.ImmutableList;
import org.testng.annotations.Test;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static org.testng.Assert.assertEquals;

/**
 * Plugins compiled against the previous table function SPI use the constructors checked here.
 */
@SuppressWarnings("deprecation")
public class TestTableFunctionSpiCompatibility
{
    @Test
    public void testReturnTypeSpecificationNoArgConstructors()
    {
        assertEquals(new GenericTableReturnTypeSpecification(), GenericTableReturnTypeSpecification.GENERIC_TABLE);
        assertEquals(new OnlyPassThroughReturnTypeSpecification().getReturnType(), OnlyPassThroughReturnTypeSpecification.ONLY_PASS_THROUGH.getReturnType());
    }

    @Test
    public void testTableArgumentThreeArgConstructor()
    {
        RowType rowType = RowType.withDefaultFieldNames(ImmutableList.of(BIGINT));
        TableArgument argument = new TableArgument(rowType, ImmutableList.of("a"), ImmutableList.of("b"));
        assertEquals(argument.getRowType(), rowType);
        assertEquals(argument.getFields(), rowType.getFields());
        assertEquals(argument.getPartitionBy(), ImmutableList.of("a"));
        assertEquals(argument.getOrderBy(), ImmutableList.of("b"));
    }
}
