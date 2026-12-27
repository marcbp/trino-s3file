package marcbp.trino.s3file.file;

import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeUtils;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;

import java.util.ArrayList;
import java.util.List;

/** Maps the requested output order to data blocks, an optional error block and a constant path. */
final class ColumnProjection {
    private static final int PATH = -1;
    private final List<BaseTextFileHandle.Column> columns;
    private final List<Type> pageTypes = new ArrayList<>();
    private final int[] outputBlocks;
    private final Object[] converted;
    private final Block path;
    final List<S3FileColumnHandle> data = new ArrayList<>();
    final boolean[] required;
    final int errorIndex;

    ColumnProjection(BaseTextFileHandle handle, List<S3FileColumnHandle> requested, String sourcePath) {
        columns = handle.columns();
        required = new boolean[handle.dataCount()];
        converted = new Object[required.length];
        // Unprojected fields still need validation unless any text is valid.
        for (int i = 0; i < required.length; i++) {
            required[i] = !columns.get(i).type().equals(VarcharType.VARCHAR);
        }

        outputBlocks = new int[requested.size()];
        Block pathBlock = null;
        int errorOutput = -1;
        for (int i = 0; i < requested.size(); i++) {
            var field = requested.get(i);
            int index = field.getOrdinalPosition();
            var column = columns.get(index);
            switch (column.kind()) {
                case DATA -> {
                    required[index] = true;
                    outputBlocks[i] = data.size();
                    data.add(field);
                    pageTypes.add(column.type());
                }
                case ERROR -> errorOutput = i;
                case PATH -> {
                    outputBlocks[i] = PATH;
                    var builder = VarcharType.VARCHAR.createBlockBuilder(null, 1);
                    VarcharType.VARCHAR.writeSlice(builder, Slices.utf8Slice(sourcePath));
                    pathBlock = builder.build();
                }
            }
        }
        path = pathBlock;
        errorIndex = errorOutput < 0 ? -1 : data.size();
        if (errorOutput >= 0) {
            outputBlocks[errorOutput] = errorIndex;
            pageTypes.add(BaseTextFileHandle.ERROR_TYPE);
        }
    }

    PageBuilder newPage(int batchSize) {
        return new PageBuilder(batchSize, pageTypes);
    }

    void appendText(PageBuilder page, Object[] values, String sourcePath) {
        // Validate the entire row before committing any values to the page.
        for (int i = 0; i < required.length; i++) {
            if (required[i]) {
                var column = columns.get(i);
                converted[i] = DeclaredColumns.convert(column.type(), (String) values[i], column.name(), sourcePath);
            }
        }
        for (int i = 0; i < data.size(); i++) {
            int index = data.get(i).getOrdinalPosition();
            TypeUtils.writeNativeValue(columns.get(index).type(), page.getBlockBuilder(i), converted[index]);
        }
        page.declarePosition();
    }

    Page build(PageBuilder builder) {
        Page page = builder.build();
        if (path == null && errorIndex < 0) {
            return page;
        }
        Block[] blocks = new Block[outputBlocks.length];
        for (int i = 0; i < blocks.length; i++) {
            int index = outputBlocks[i];
            blocks[i] = index == PATH ? RunLengthEncodedBlock.create(path, page.getPositionCount()) : page.getBlock(index);
        }
        return new Page(page.getPositionCount(), blocks);
    }
}
