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
package com.facebook.presto.sql.analyzer;

import com.facebook.presto.Session;
import com.facebook.presto.common.type.ArrayType;
import com.facebook.presto.common.type.RowType;
import com.facebook.presto.common.type.Type;
import com.facebook.presto.metadata.AbstractMockMetadata;
import com.facebook.presto.metadata.FunctionAndTypeManager;
import com.facebook.presto.metadata.Metadata;
import com.facebook.presto.spi.ColumnMetadata;
import com.facebook.presto.spi.WarningCollector;
import com.facebook.presto.spi.derivedcolumns.DerivedColumnSpec;
import com.facebook.presto.sql.tree.Identifier;
import com.google.common.collect.ImmutableList;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Optional;

import static com.facebook.presto.common.type.BigintType.BIGINT;
import static com.facebook.presto.common.type.BooleanType.BOOLEAN;
import static com.facebook.presto.common.type.DecimalType.createDecimalType;
import static com.facebook.presto.common.type.DoubleType.DOUBLE;
import static com.facebook.presto.common.type.IntegerType.INTEGER;
import static com.facebook.presto.common.type.TimestampWithTimeZoneType.TIMESTAMP_WITH_TIME_ZONE;
import static com.facebook.presto.common.type.VarcharType.VARCHAR;
import static com.facebook.presto.metadata.FunctionAndTypeManager.createTestFunctionAndTypeManager;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.GENERATED_ALWAYS_PERSISTENT;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.PERSISTENT;
import static com.facebook.presto.spi.derivedcolumns.DerivedColumnType.VIRTUAL;
import static com.facebook.presto.sql.analyzer.DerivedColumnAnalyzer.checkCanAlterNestedFields;
import static com.facebook.presto.sql.analyzer.DerivedColumnAnalyzer.checkNoDependentDerivedColumns;
import static com.facebook.presto.sql.analyzer.DerivedColumnAnalyzer.getDependentDerivedColumns;
import static com.facebook.presto.sql.analyzer.DerivedColumnAnalyzer.validateDerivedColumn;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.INVALID_PARAMETER_USAGE;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.MISSING_ATTRIBUTE;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.NOT_SUPPORTED;
import static com.facebook.presto.sql.analyzer.SemanticErrorCode.TYPE_MISMATCH;
import static com.facebook.presto.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDerivedColumnAnalyzer
{
    private static final String CATALOG = "catalog";
    private static final Session SESSION = testSessionBuilder().build();
    private static final FunctionAndTypeManager FUNCTION_AND_TYPE_MANAGER = createTestFunctionAndTypeManager();
    private static final Metadata METADATA = new AbstractMockMetadata()
    {
        @Override
        public FunctionAndTypeManager getFunctionAndTypeManager()
        {
            return FUNCTION_AND_TYPE_MANAGER;
        }
    };

    private static final Type INFO_TYPE = RowType.from(ImmutableList.of(
            RowType.field("name", VARCHAR),
            RowType.field("score", INTEGER)));

    // "lowered" is an existing derived column and "$path" a hidden column; the derived column under test is added to these
    private static final List<ColumnMetadata> TABLE_COLUMNS = ImmutableList.of(
            column("c1", BIGINT),
            column("c2", VARCHAR),
            column("c3", DOUBLE),
            column("arr", new ArrayType(BIGINT)),
            column("info", INFO_TYPE),
            column("name", VARCHAR),
            ColumnMetadata.builder().setName("$path").setType(VARCHAR).setHidden(true).build(),
            derivedColumn("lowered", VARCHAR, "lower(c2)"));

    @Test
    public void testValidExpressions()
    {
        assertValid("lower(c2)", VARCHAR);
        // The text stored for a parsed expression quotes function names and keeps the original identifier case
        assertValid("\"lower\"(C2)", VARCHAR);
        assertValid("c1 * 2", BIGINT);
        assertValid("-c1 + abs(c3)", DOUBLE);
        assertValid("CASE WHEN c1 > 0 THEN 'positive' ELSE 'negative' END", VARCHAR);
        assertValid("IF(c2 IS NULL, 0, c1)", BIGINT);
        assertValid("c1 > 0 AND (c3 < 1.0 OR c2 IS NOT NULL)", BOOLEAN);
        assertValid("CAST(c1 AS varchar)", VARCHAR);
        assertValid("cardinality(arr) + c1", BIGINT);
        assertValid("upper(info.name)", VARCHAR);
        assertValid("info.score + 1", BIGINT);
        validate(derivedColumn("d", VARCHAR, new DerivedColumnSpec(GENERATED_ALWAYS_PERSISTENT, "lower(c2)", "d", -1, "varchar")));
    }

    @Test
    public void testExpressionMustBeInsertableIntoColumn()
    {
        // decimal(15,0) * decimal(3,1) is decimal(18,1), which widens to decimal(19,2)
        assertValid("CAST(c1 AS decimal(15,0)) * DECIMAL '10.5'", createDecimalType(19, 2));
        // An unparameterized decimal is decimal(38,0), so the product is decimal(38,1), which does not fit decimal(19,2)
        assertInvalid("CAST(c1 AS decimal) * DECIMAL '10.5'", createDecimalType(19, 2), TYPE_MISMATCH,
                "Derived column 'd' is of type decimal\\(19,2\\), but its expression is of type decimal\\(38,1\\)");
        assertInvalid("lower(c2)", BIGINT, TYPE_MISMATCH,
                "Derived column 'd' is of type bigint, but its expression is of type varchar");
    }

    @Test
    public void testExpressionMustBeDeterministic()
    {
        assertInvalid("c3 + random()", DOUBLE, NOT_SUPPORTED,
                "Derived column 'd': expression must be deterministic, but it uses random");
        // These are constant within a query, but change from one query to the next
        assertInvalid("IF(c1 > 0, now(), NULL)", TIMESTAMP_WITH_TIME_ZONE, NOT_SUPPORTED,
                "Derived column 'd': expression must be deterministic, but it uses now");
        assertInvalid("IF(c1 > 0, current_timestamp, NULL)", TIMESTAMP_WITH_TIME_ZONE, NOT_SUPPORTED,
                "Derived column 'd': expression must be deterministic, but it uses current_timestamp");
        assertInvalid("concat(c2, current_user)", VARCHAR, NOT_SUPPORTED,
                "Derived column 'd': expression must be deterministic, but it uses CURRENT_USER");
        // The engine treats functions that take a lambda as non-deterministic
        assertInvalid("transform(arr, x -> x + c1)", new ArrayType(BIGINT), NOT_SUPPORTED,
                "Derived column 'd': expression must be deterministic, but it uses transform");
    }

    @Test
    public void testExpressionCannotAggregate()
    {
        assertInvalid("count(c1)", BIGINT, CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING,
                "Derived column 'd': expression cannot contain aggregations, window functions or grouping operations: \"count\"\\(c1\\)");
        assertInvalid("rank() OVER (ORDER BY c1)", BIGINT, CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING,
                "Derived column 'd': expression cannot contain aggregations, window functions or grouping operations: .*rank.*");
        assertInvalid("max(c1) FILTER (WHERE c1 > 0)", BIGINT, CANNOT_HAVE_AGGREGATIONS_WINDOWS_OR_GROUPING,
                "Derived column 'd': expression cannot contain aggregations, window functions or grouping operations: .*max.*");
    }

    @Test
    public void testExpressionCannotContainSubquery()
    {
        String message = "Derived column 'd': expression cannot contain a subquery";
        assertInvalid("c1 + (SELECT 1)", BIGINT, NOT_SUPPORTED, message);
        assertInvalid("c1 IN (SELECT 1)", BOOLEAN, NOT_SUPPORTED, message);
        assertInvalid("EXISTS (SELECT 1) AND c1 > 0", BOOLEAN, NOT_SUPPORTED, message);
    }

    @Test
    public void testColumnReferences()
    {
        assertInvalid("lower(missing)", VARCHAR, MISSING_ATTRIBUTE,
                "Derived column 'd': Column 'missing' cannot be resolved");
        assertInvalid("upper(lowered)", VARCHAR, NOT_SUPPORTED,
                "Derived column 'd': expression cannot reference derived column 'lowered'");
        assertInvalid("lower(D)", VARCHAR, NOT_SUPPORTED,
                "Derived column 'd': expression cannot reference the column itself");
        assertInvalid("\"$path\"", VARCHAR, MISSING_ATTRIBUTE,
                "Derived column 'd': Column '\\$path' cannot be resolved");
        assertInvalid("'constant'", VARCHAR, NOT_SUPPORTED,
                "Derived column 'd': expression must reference at least one column");
        // A lambda argument named like a derived column shadows it, so this is rejected for its lambda function,
        // not for referencing the derived column
        assertInvalid("transform(arr, lowered -> lowered * 2)", new ArrayType(BIGINT), NOT_SUPPORTED,
                "Derived column 'd': expression must be deterministic, but it uses transform");
    }

    @Test
    public void testUnsupportedDefinitions()
    {
        assertInvalid("lower(?)", VARCHAR, INVALID_PARAMETER_USAGE,
                "Derived column 'd': expression cannot contain parameters");
        assertInvalid(derivedColumn("d", VARCHAR, new DerivedColumnSpec(VIRTUAL, "lower(c2)", "d", -1, "varchar")), NOT_SUPPORTED,
                "Derived column 'd': VIRTUAL derived columns are not supported");
        // Only a spec written outside of DDL, e.g. by another engine, can hold text that does not parse
        assertInvalid("lower(c2", VARCHAR, NOT_SUPPORTED,
                "Derived column 'd': expression 'lower\\(c2' cannot be parsed: .*");
    }

    @Test
    public void testDependentDerivedColumns()
    {
        List<ColumnMetadata> columns = ImmutableList.<ColumnMetadata>builder()
                .addAll(TABLE_COLUMNS)
                .add(derivedColumn("doubled", BIGINT, "c1 * 2"))
                .add(derivedColumn("upper_c2", VARCHAR, "upper(C2)"))
                // c1 is a lambda argument here, not the column
                .add(derivedColumn("shifted", new ArrayType(BIGINT), "transform(arr, c1 -> c1 + 1)"))
                // name is a field of info here, not the column
                .add(derivedColumn("info_name", VARCHAR, "info.name"))
                .add(derivedColumn("unparsable", VARCHAR, "lower(c2"))
                .add(derivedColumn("self", VARCHAR, "lower(self)"))
                .build();

        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "c2")).containsExactly("lowered", "upper_c2");
        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "c1")).containsExactly("doubled");
        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "arr")).containsExactly("shifted");
        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "info")).containsExactly("info_name");
        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "name")).isEmpty();
        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "c3")).isEmpty();
        // A derived column never blocks a change to itself
        assertThat(getDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "self")).isEmpty();
    }

    @Test
    public void testChangesToColumnsWithDependents()
    {
        List<ColumnMetadata> columns = ImmutableList.<ColumnMetadata>builder()
                .addAll(TABLE_COLUMNS)
                .add(derivedColumn("upper_c2", VARCHAR, "upper(c2)"))
                .add(derivedColumn("info_name", VARCHAR, "info.name"))
                .build();
        Identifier node = new Identifier("c");

        assertSemanticException(() -> checkNoDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "c2", "drop", node), NOT_SUPPORTED,
                "Cannot drop column 'c2': derived columns 'lowered', 'upper_c2' depend on it");
        assertSemanticException(() -> checkNoDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "info", "rename", node), NOT_SUPPORTED,
                "Cannot rename column 'info': derived column 'info_name' depends on it");
        checkNoDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "c3", "drop", node);
        checkNoDependentDerivedColumns(SESSION, METADATA, CATALOG, columns, "upper_c2", "drop", node);

        assertSemanticException(() -> checkCanAlterNestedFields(SESSION, METADATA, CATALOG, columns, "info", node), NOT_SUPPORTED,
                "Cannot alter nested fields of column 'info': derived column 'info_name' depends on it");
        assertSemanticException(() -> checkCanAlterNestedFields(SESSION, METADATA, CATALOG, columns, "info_name", node), NOT_SUPPORTED,
                "Cannot alter nested fields of derived column 'info_name'");
        checkCanAlterNestedFields(SESSION, METADATA, CATALOG, columns, "arr", node);
    }

    private static void assertValid(String expression, Type type)
    {
        validate(derivedColumn("d", type, expression));
    }

    private static void assertInvalid(String expression, Type type, SemanticErrorCode code, String messageRegex)
    {
        assertInvalid(derivedColumn("d", type, expression), code, messageRegex);
    }

    private static void assertInvalid(ColumnMetadata derivedColumn, SemanticErrorCode code, String messageRegex)
    {
        assertSemanticException(() -> validate(derivedColumn), code, messageRegex);
    }

    private static void validate(ColumnMetadata derivedColumn)
    {
        List<ColumnMetadata> tableColumns = ImmutableList.<ColumnMetadata>builder()
                .addAll(TABLE_COLUMNS)
                .add(derivedColumn)
                .build();
        validateDerivedColumn(SESSION, METADATA, CATALOG, derivedColumn, tableColumns, new Identifier(derivedColumn.getName()), WarningCollector.NOOP);
    }

    private static void assertSemanticException(ThrowingCallable callable, SemanticErrorCode code, String messageRegex)
    {
        assertThatThrownBy(callable)
                .isInstanceOfSatisfying(SemanticException.class, e -> {
                    assertThat(e.getCode()).isEqualTo(code);
                    assertThat(e.getMessage()).matches(messageRegex);
                });
    }

    private static ColumnMetadata column(String name, Type type)
    {
        return ColumnMetadata.builder()
                .setName(name)
                .setType(type)
                .build();
    }

    private static ColumnMetadata derivedColumn(String name, Type type, String expression)
    {
        return derivedColumn(name, type, new DerivedColumnSpec(PERSISTENT, expression, name, -1, type.getTypeSignature().toString()));
    }

    private static ColumnMetadata derivedColumn(String name, Type type, DerivedColumnSpec spec)
    {
        return ColumnMetadata.builder()
                .setName(name)
                .setType(type)
                .setDerivedColumnSpec(Optional.of(spec))
                .build();
    }
}
