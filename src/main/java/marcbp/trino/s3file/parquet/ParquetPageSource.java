package marcbp.trino.s3file.parquet;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.parquet.Column;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.ParquetTypeUtils;
import io.trino.parquet.predicate.PredicateUtils;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.parquet.schema.MessageType;
import org.joda.time.DateTimeZone;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.VarcharType.VARCHAR;

final class ParquetPageSource implements ConnectorPageSource {
    private static final int DOMAIN_COMPACTION_THRESHOLD = 1000;

    private final S3ClientBuilder.SessionClient client;
    private final ParquetTableFunction.DataSource source;
    private final AggregatedMemoryContext memory = AggregatedMemoryContext.newSimpleAggregatedMemoryContext();
    private final ParquetReader reader;
    private final int pathIndex;
    private final Slice path;
    private boolean finished;

    ParquetPageSource(S3ClientBuilder.SessionClient client, ParquetTableFunction.Handle handle,
            FileSplit split, List<S3FileColumnHandle> requested, ParquetReaderOptions options) throws IOException {
        this.client = client;
        source = new ParquetTableFunction.DataSource(client, split.object(), options);
        var metadata = MetadataReader.readFooter(source, Optional.empty());
        var file = metadata.getFileMetaData();
        var schema = file.getSchema();
        int count = handle.dataCount();
        if (!schema.getFields().stream().map(org.apache.parquet.schema.Type::getName).toList().equals(handle.columnNames().subList(0, count))
                || !ParquetTableFunction.types(schema).equals(handle.resolveColumnTypes().subList(0, count))) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Inconsistent Parquet schema in " + source.getId());
        }

        var fields = new ArrayList<org.apache.parquet.schema.Type>();
        int pathOutput = -1;
        for (int i = 0; i < requested.size(); i++) {
            int index = requested.get(i).getOrdinalPosition();
            if (index == count) {
                pathOutput = i;
            }
            else {
                fields.add(schema.getType(index));
            }
        }
        pathIndex = pathOutput;
        path = pathIndex < 0 ? null : Slices.utf8Slice(split.object().path());
        var projection = new MessageType(schema.getName(), fields);
        var descriptors = ParquetTypeUtils.getDescriptors(schema, projection);
        var columnIO = ParquetTypeUtils.getColumnIO(schema, projection);
        var columns = new ArrayList<Column>();
        for (var field : fields) {
            var type = handle.resolveColumnTypes().get(schema.getFieldIndex(field.getName()));
            columns.add(new Column(field.getName(), ParquetTypeUtils.constructField(type, columnIO.getChild(field.getName())).orElseThrow()));
        }
        var domain = handle.predicate().transformKeys(index -> descriptors.get(List.of(schema.getFieldName(index))));
        var predicate = PredicateUtils.buildPredicate(projection, domain, descriptors, DateTimeZone.UTC);
        var groups = PredicateUtils.getFilteredRowGroups(split.startOffset(), split.primaryLength(), source, metadata,
                List.of(domain), List.of(predicate), descriptors, DateTimeZone.UTC, DOMAIN_COMPACTION_THRESHOLD, options);
        reader = new ParquetReader(Optional.ofNullable(file.getCreatedBy()), columns, false, groups, source,
                DateTimeZone.UTC, memory, options,
                e -> new TrinoException(GENERIC_INTERNAL_ERROR, "Error reading " + source.getId(), e),
                Optional.empty(), Optional.empty(), Optional.empty());
    }

    @Override
    public SourcePage getNextSourcePage() {
        if (finished) {
            return null;
        }
        try {
            var page = reader.nextPage();
            if (page == null) {
                close();
                return null;
            }
            if (path == null) {
                return page;
            }
            Block[] blocks = new Block[page.getChannelCount() + 1];
            for (int i = 0, channel = 0; i < blocks.length; i++) {
                blocks[i] = i == pathIndex ? RunLengthEncodedBlock.create(VARCHAR, path, page.getPositionCount()) : page.getBlock(channel++);
            }
            return SourcePage.create(new Page(page.getPositionCount(), blocks));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public long getCompletedBytes() {
        return source.getReadBytes();
    }

    @Override
    public long getReadTimeNanos() {
        return source.getReadTimeNanos();
    }

    @Override
    public long getMemoryUsage() {
        return memory.getBytes();
    }

    @Override
    public boolean isFinished() {
        return finished;
    }

    @Override
    public void close() throws IOException {
        if (!finished) {
            finished = true;
            try {
                reader.close();
            }
            finally {
                memory.close();
                client.close();
            }
        }
    }
}
