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
package com.facebook.presto.common.type;

import org.testng.annotations.Test;

import java.util.List;

import static com.facebook.presto.common.block.MethodHandleUtil.methodHandle;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.TypeSignature.parseTypeSignature;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static java.util.Arrays.asList;
import static org.testng.Assert.assertEquals;

public class TestRowType
{
    @Test
    public void testRowDisplayName()
    {
        List<RowType.Field> fields = asList(
                RowType.field("bool_col", BOOLEAN),
                RowType.field("double_col", DOUBLE),
                RowType.field("array_col", new ArrayType(VARCHAR)),
                RowType.field("map_col", new MapType(
                        BOOLEAN,
                        DOUBLE,
                        methodHandle(TestRowType.class, "throwUnsupportedOperation"),
                        methodHandle(TestRowType.class, "throwUnsupportedOperation"))));

        RowType row = RowType.from(fields);
        assertEquals(
                row.getDisplayName(),
                "row(\"bool_col\" boolean, \"double_col\" double, \"array_col\" array(varchar), \"map_col\" map(boolean, double))");
    }

    @Test
    public void testRowDisplayNoColumnNames()
    {
        List<Type> types = asList(
                BOOLEAN,
                DOUBLE,
                new ArrayType(VARCHAR),
                new MapType(
                        BOOLEAN,
                        DOUBLE,
                        methodHandle(TestRowType.class, "throwUnsupportedOperation"),
                        methodHandle(TestRowType.class, "throwUnsupportedOperation")));
        RowType row = RowType.anonymous(types);
        assertEquals(
                row.getDisplayName(),
                "row(boolean, double, array(varchar), map(boolean, double))");
    }

    @Test
    public void testRowDisplayMixedUnnamedColumns()
    {
        List<RowType.Field> fields = asList(
                RowType.field(BOOLEAN),
                RowType.field("double_col", DOUBLE),
                RowType.field(new ArrayType(VARCHAR)),
                RowType.field("map_col", new MapType(
                        BOOLEAN,
                        DOUBLE,
                        methodHandle(TestRowType.class, "throwUnsupportedOperation"),
                        methodHandle(TestRowType.class, "throwUnsupportedOperation"))));

        RowType row = RowType.from(fields);
        assertEquals(
                row.getDisplayName(),
                "row(boolean, \"double_col\" double, array(varchar), \"map_col\" map(boolean, double))");
    }

    @Test
    public void testFieldNamesStartingWithDigitRoundTrip()
    {
        RowType inner = RowType.from(asList(RowType.field("adId", VARCHAR)));
        RowType row = RowType.from(asList(
                RowType.field("region", VARCHAR),
                RowType.field("2021IDefinitions", inner),
                RowType.field("a b", VARCHAR)));

        TypeSignature signature = row.getTypeSignature();

        assertEquals(signature.toString(), "row(region varchar,\"2021IDefinitions\" row(adId varchar),\"a b\" varchar)");
        assertEquals(parseTypeSignature(signature.toString()), signature);
    }

    @Test
    public void testNestedQuotedFieldNamesWithParenthesesRoundTrip()
    {
        RowType inner = RowType.from(asList(
                RowType.field("a)b", VARCHAR),
                RowType.field("c(d", DOUBLE),
                RowType.field("e,f", BOOLEAN),
                RowType.field("g\")h", VARCHAR)));

        ArrayType arrayOfRow = new ArrayType(inner);
        TypeSignature arraySignature = arrayOfRow.getTypeSignature();
        assertEquals(
                arraySignature.toString(),
                "array(row(\"a)b\" varchar,\"c(d\" double,\"e,f\" boolean,\"g\"\")h\" varchar))");
        assertEquals(parseTypeSignature(arraySignature.toString()), arraySignature);

        RowType nestedRow = RowType.from(asList(
                RowType.field("nested", inner),
                RowType.field("outer)field", inner),
                RowType.field(inner)));
        TypeSignature nestedSignature = nestedRow.getTypeSignature();
        assertEquals(
                nestedSignature.toString(),
                "row(nested row(\"a)b\" varchar,\"c(d\" double,\"e,f\" boolean,\"g\"\")h\" varchar)," +
                        "\"outer)field\" row(\"a)b\" varchar,\"c(d\" double,\"e,f\" boolean,\"g\"\")h\" varchar)," +
                        "row(\"a)b\" varchar,\"c(d\" double,\"e,f\" boolean,\"g\"\")h\" varchar))");
        assertEquals(parseTypeSignature(nestedSignature.toString()), nestedSignature);
    }

    public static void throwUnsupportedOperation()
    {
        throw new UnsupportedOperationException();
    }
}
