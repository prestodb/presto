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
package com.facebook.presto.common.block;

import com.google.common.collect.ImmutableList;
import org.testng.annotations.Test;

import java.util.Optional;

import static com.facebook.presto.common.block.ColumnarRow.toColumnarRow;
import static com.facebook.presto.common.type.BigintType.BIGINT;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

public class TestColumnarRowOffset
{
    @Test
    public void testGetOffsetForDictionaryWrappedRowBlock()
    {
        // Base RowBlock: [row0=10, null, row2=20, null, row4=40]
        Block baseRowBlock = RowBlock.fromFieldBlocks(
                5,
                Optional.of(new boolean[] {false, true, false, true, false}),
                new Block[] {new LongArrayBlock(3, Optional.empty(), new long[] {10L, 20L, 40L})});

        Block filtered = baseRowBlock.getPositions(new int[] {0, 1, 2, 4}, 0, 4);
        assertTrue(filtered instanceof DictionaryBlock);

        ColumnarRow columnarRow = toColumnarRow(filtered);
        assertEquals(columnarRow.getPositionCount(), 4);
        assertEquals(columnarRow.getNonNullPositionCount(), 3);

        assertFalse(columnarRow.isNull(0));
        assertEquals(columnarRow.getOffset(0), 0);
        assertEquals(BIGINT.getLong(columnarRow.getField(0), columnarRow.getOffset(0)), 10L);

        assertTrue(columnarRow.isNull(1));
        assertEquals(columnarRow.getOffset(1), 1);
        assertEquals(columnarRow.getOffset(2) - columnarRow.getOffset(1), 0);

        assertFalse(columnarRow.isNull(2));
        assertEquals(columnarRow.getOffset(2), 1);
        assertEquals(BIGINT.getLong(columnarRow.getField(0), columnarRow.getOffset(2)), 20L);

        assertFalse(columnarRow.isNull(3));
        assertEquals(columnarRow.getOffset(3), 2);
        assertEquals(BIGINT.getLong(columnarRow.getField(0), columnarRow.getOffset(3)), 40L);
        assertEquals(columnarRow.getOffset(4), 3);

        assertThrows(IndexOutOfBoundsException.class, () -> columnarRow.getOffset(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> columnarRow.getOffset(5));
    }

    @Test
    public void testGetOffsetForNonNullDictionaryWrappedRowBlock()
    {
        Block baseRowBlock = RowBlock.fromFieldBlocks(
                3,
                Optional.empty(),
                new Block[] {new LongArrayBlock(3, Optional.empty(), new long[] {100L, 200L, 300L})});

        Block dictionaryBlock = new DictionaryBlock(baseRowBlock, new int[] {2, 0});
        ColumnarRow columnarRow = toColumnarRow(dictionaryBlock);
        assertEquals(columnarRow.getPositionCount(), 2);
        assertEquals(columnarRow.getNonNullPositionCount(), 2);
        assertEquals(columnarRow.getOffset(0), 0);
        assertEquals(columnarRow.getOffset(1), 1);
        assertEquals(columnarRow.getOffset(2), 2);
        assertEquals(BIGINT.getLong(columnarRow.getField(0), columnarRow.getOffset(0)), 300L);
        assertEquals(BIGINT.getLong(columnarRow.getField(0), columnarRow.getOffset(1)), 100L);

        assertThrows(IndexOutOfBoundsException.class, () -> columnarRow.getOffset(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> columnarRow.getOffset(3));
    }

    @Test
    public void testGetOffsetForRunLengthEncodedRowBlock()
    {
        Block singleNonNullRow = RowBlock.fromFieldBlocks(
                1,
                Optional.empty(),
                new Block[] {new LongArrayBlock(1, Optional.empty(), new long[] {77L})});
        ColumnarRow nonNullRle = toColumnarRow(new RunLengthEncodedBlock(singleNonNullRow, 3));
        assertEquals(nonNullRle.getNonNullPositionCount(), 3);
        for (int position = 0; position < 3; position++) {
            assertFalse(nonNullRle.isNull(position));
            assertEquals(nonNullRle.getOffset(position), position);
            assertEquals(nonNullRle.getOffset(position + 1) - nonNullRle.getOffset(position), 1);
            assertEquals(BIGINT.getLong(nonNullRle.getField(0), nonNullRle.getOffset(position)), 77L);
        }
        assertThrows(IndexOutOfBoundsException.class, () -> nonNullRle.getOffset(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> nonNullRle.getOffset(4));

        Block singleNullRow = RowBlock.fromFieldBlocks(
                1,
                Optional.of(new boolean[] {true}),
                new Block[] {new LongArrayBlock(0, Optional.empty(), new long[0])});
        ColumnarRow nullRle = toColumnarRow(new RunLengthEncodedBlock(singleNullRow, 3));
        assertEquals(nullRle.getNonNullPositionCount(), 0);
        for (int position = 0; position <= 3; position++) {
            assertEquals(nullRle.getOffset(position), 0);
        }
        assertThrows(IndexOutOfBoundsException.class, () -> nullRle.getOffset(4));
    }

    @Test
    public void testGetOffsetForAllNullEmptyAndNestedDictionaryRowBlocks()
    {
        Block allNullBase = RowBlock.fromFieldBlocks(
                2,
                Optional.of(new boolean[] {true, true}),
                new Block[] {new LongArrayBlock(0, Optional.empty(), new long[0])});
        ColumnarRow allNullDict = toColumnarRow(new DictionaryBlock(allNullBase, new int[] {0, 1}));
        assertEquals(allNullDict.getNonNullPositionCount(), 0);
        assertEquals(allNullDict.getOffset(0), 0);
        assertEquals(allNullDict.getOffset(1), 0);
        assertEquals(allNullDict.getOffset(2), 0);

        Block nonNullBase = RowBlock.fromFieldBlocks(
                1,
                Optional.empty(),
                new Block[] {new LongArrayBlock(1, Optional.empty(), new long[] {1L})});
        ColumnarRow emptyDict = toColumnarRow(new DictionaryBlock(nonNullBase, new int[0]));
        assertEquals(emptyDict.getPositionCount(), 0);
        assertEquals(emptyDict.getNonNullPositionCount(), 0);
        assertEquals(emptyDict.getOffset(0), 0);

        // Nested DictionaryBlock wrapping DictionaryBlock (e.g., two successive getPositions calls)
        RowBlockBuilder builder = new RowBlockBuilder(ImmutableList.of(BIGINT), null, 3);
        builder.appendNull();
        SingleRowBlockWriter writer = (SingleRowBlockWriter) builder.beginBlockEntry();
        BIGINT.writeLong(writer, 42L);
        builder.closeEntry();
        Block nested = builder.build().getPositions(new int[] {0, 1}, 0, 2).getPositions(new int[] {1, 0, 1}, 0, 3);
        ColumnarRow nestedRow = toColumnarRow(nested);
        assertEquals(nestedRow.getNonNullPositionCount(), 2);
        assertEquals(nestedRow.getOffset(0), 0);
        assertEquals(BIGINT.getLong(nestedRow.getField(0), nestedRow.getOffset(0)), 42L);
        assertTrue(nestedRow.isNull(1));
        assertEquals(nestedRow.getOffset(1), 1);
        assertEquals(nestedRow.getOffset(2), 1);
        assertEquals(BIGINT.getLong(nestedRow.getField(0), nestedRow.getOffset(2)), 42L);
        assertEquals(nestedRow.getOffset(3), 2);
    }
}
