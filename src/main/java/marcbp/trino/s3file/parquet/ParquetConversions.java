package marcbp.trino.s3file.parquet;

import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.Type;

final class ParquetConversions {
    private ParquetConversions() {}

    static Block convert(Block block, Type from, Type to) {
        if (from.equals(to)) {
            return block;
        }
        var result = to.createBlockBuilder(null, block.getPositionCount());
        for (int i = 0; i < block.getPositionCount(); i++) {
            append(block, i, from, to, result);
        }
        return result.build();
    }

    private static void append(Block block, int position, Type from, Type to, BlockBuilder out) {
        if (block.isNull(position)) {
            out.appendNull();
            return;
        }
        if (from.equals(to)) {
            out.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
            return;
        }
        switch (to) {
            case BigintType bigint -> bigint.writeLong(out, Integer.toUnsignedLong((int) from.getLong(block, position)));
            case DecimalType decimal -> decimal.writeObject(out, Int128.valueOf(0, from.getLong(block, position)));
            case TimeType time -> time.writeLong(out, Math.multiplyExact(from.getLong(block, position), 1000));
            case RealType real -> {
                float value = Float.float16ToFloat(from.getSlice(block, position).getShort(0));
                real.writeLong(out, Float.floatToRawIntBits(value));
            }
            case ArrayType array -> {
                var source = (ArrayType) from;
                var elements = source.getObject(block, position);
                ((ArrayBlockBuilder) out).buildEntry(builder -> {
                    for (int i = 0; i < elements.getPositionCount(); i++) {
                        append(elements, i, source.getElementType(), array.getElementType(), builder);
                    }
                });
            }
            case MapType map -> {
                var source = (MapType) from;
                var entries = source.getObject(block, position);
                ((MapBlockBuilder) out).buildEntry((keys, values) -> {
                    for (int i = 0; i < entries.getSize(); i++) {
                        int index = entries.getRawOffset() + i;
                        append(entries.getRawKeyBlock(), index, source.getKeyType(), map.getKeyType(), keys);
                        append(entries.getRawValueBlock(), index, source.getValueType(), map.getValueType(), values);
                    }
                });
            }
            case RowType row -> {
                var source = (RowType) from;
                var fields = source.getObject(block, position);
                ((RowBlockBuilder) out).buildEntry(builders -> {
                    for (int i = 0; i < fields.getFieldCount(); i++) {
                        append(fields.getRawFieldBlock(i), fields.getRawIndex(), source.getTypeParameters().get(i),
                                row.getTypeParameters().get(i), builders.get(i));
                    }
                });
            }
            default -> throw new IllegalStateException("Unexpected Parquet conversion from " + from + " to " + to);
        }
    }
}
