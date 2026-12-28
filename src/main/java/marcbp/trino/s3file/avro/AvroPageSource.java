package marcbp.trino.s3file.avro;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.hive.formats.avro.AvroPageDataReader;
import io.trino.hive.formats.avro.AvroTypeException;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileReader;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.VarcharType.VARCHAR;

final class AvroPageSource implements ConnectorPageSource {
    private final S3ClientBuilder.SessionClient client;
    private final FileSplit split;
    private final PageSettings settings;
    private final AvroInput input;
    private final DataFileReader<Optional<Page>> reader;
    private final AvroPageDataReader decoder;
    private final int pathIndex;
    private final Slice path;
    private long readNanos;
    private boolean finished;

    AvroPageSource(S3ClientBuilder.SessionClient client, AvroTableFunction.Handle handle, FileSplit split,
            List<S3FileColumnHandle> requested, PageSettings settings) {
        this.client = client;
        this.split = split;
        this.settings = settings;
        input = new AvroInput(client, split.object());
        long start = System.nanoTime();
        try {
            Schema schema = new Schema.Parser().parse(handle.schema());
            var fields = new ArrayList<Schema.Field>();
            int pathOutput = -1;
            for (int i = 0; i < requested.size(); i++) {
                int index = requested.get(i).getOrdinalPosition();
                if (index == schema.getFields().size()) {
                    pathOutput = i;
                }
                else {
                    var field = schema.getFields().get(index);
                    fields.add(new Schema.Field(field, field.schema()));
                }
            }
            pathIndex = pathOutput;
            path = pathIndex < 0 ? null : Slices.utf8Slice(split.object().path());
            var projection = Schema.createRecord(schema.getName(), null, schema.getNamespace(), false, fields);
            decoder = new AvroPageDataReader(projection, AvroTypes.INSTANCE);
            reader = new DataFileReader<>(input, decoder);
            if (!split.first()) {
                reader.sync(split.startOffset());
            }
            readNanos = System.nanoTime() - start;
        }
        catch (IOException | RuntimeException | AvroTypeException e) {
            close();
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot open Avro file " + split.object().path() + ": " + e.getMessage(), e);
        }
    }

    @Override
    public SourcePage getNextSourcePage() {
        if (finished) {
            return null;
        }
        long start = System.nanoTime();
        try {
            long bytes = input.bytesRead();
            int rows = 0;
            while (!reader.pastSync(split.endOffset())) {
                // A clean EOF is already covered by pastSync. Avro also returns false for truncated blocks.
                if (!reader.hasNext()) {
                    throw new EOFException("Incomplete Avro block");
                }
                var ready = reader.next();
                if (ready.isPresent()) {
                    return output(ready.orElseThrow());
                }
                if (++rows >= settings.batchSize() || input.bytesRead() - bytes >= settings.targetSizeBytes()) {
                    break;
                }
            }
            if (rows == 0) {
                close();
                return null;
            }
            return output(decoder.flush().orElseThrow());
        }
        catch (IOException | RuntimeException e) {
            close();
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot read Avro file " + split.object().path() + ": " + e.getMessage(), e);
        }
        finally {
            readNanos += System.nanoTime() - start;
        }
    }

    private SourcePage output(Page page) {
        if (path == null) {
            return SourcePage.create(page);
        }
        Block[] blocks = new Block[page.getChannelCount() + 1];
        for (int i = 0, channel = 0; i < blocks.length; i++) {
            blocks[i] = i == pathIndex ? RunLengthEncodedBlock.create(VARCHAR, path, page.getPositionCount()) : page.getBlock(channel++);
        }
        return SourcePage.create(new Page(page.getPositionCount(), blocks));
    }

    @Override
    public boolean isFinished() {
        return finished;
    }

    @Override
    public long getCompletedBytes() {
        return input.bytesRead();
    }

    @Override
    public long getReadTimeNanos() {
        return readNanos;
    }

    @Override
    public void close() {
        if (!finished) {
            finished = true;
            try {
                input.close();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            finally {
                client.close();
            }
        }
    }
}
