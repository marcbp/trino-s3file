package marcbp.trino.s3file.file;

import io.airlift.log.Logger;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.s3.S3ClientBuilder;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.Charset;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.Supplier;

import static io.airlift.slice.SizeOf.instanceSize;
import static java.util.Objects.requireNonNull;

public abstract class AbstractTextFilePageSource<H extends BaseTextFileHandle, T> implements ConnectorPageSource {
    private final ColumnProjection projection;
    private final long instanceSize = instanceSize(getClass());

    protected final Logger logger;
    protected final S3ClientBuilder.SessionClient sessionClient;
    protected final H handle;
    protected final FileSplit split;
    protected final Charset charset;
    protected final long primaryLength;
    private FileInput input;
    private long physicalBytes;
    private long alignmentBytes;
    private boolean finished;
    protected long bytesWithinPrimary;
    protected long completedPositions;
    protected long readTimeNanos;

    protected AbstractTextFilePageSource(
            ConnectorSession session,
            S3ClientBuilder s3ClientBuilder,
            H handle,
            FileSplit split,
            List<S3FileColumnHandle> projectedColumns) {
        this.logger = Logger.get(getClass());
        this.handle = requireNonNull(handle, "handle is null");
        this.split = requireNonNull(split, "split is null");
        this.charset = handle.charset();
        this.primaryLength = split.primaryLength();
        projection = new ColumnProjection(handle, projectedColumns, split.object().path());
        this.sessionClient = requireNonNull(s3ClientBuilder, "s3ClientBuilder is null").forSession(session);
    }

    protected final List<S3FileColumnHandle> projectedColumns() {
        return projection.data;
    }

    protected final boolean[] requiredColumns() {
        return projection.required;
    }

    protected final boolean capturesRaw() {
        return projection.errorIndex >= 0;
    }

    protected final void appendTextColumns(PageBuilder page, Object[] values) {
        projection.appendText(page, values, split.object().path());
    }

    private boolean append(PageBuilder page, RecordReadResult<T> record) throws IOException {
        addBytesWithinPrimary(record.bytesConsumed());
        return switch (record) {
            case RecordReadResult.End<T> ignored -> {
                close();
                yield false;
            }
            case RecordReadResult.Skip<T> ignored -> false;
            case RecordReadResult.Reject<T> rejected ->
                    reject(page, "INVALID_RECORD", null, rejected.raw(), rejected.failure());
            case RecordReadResult.Produce<T> produced -> {
                try {
                    appendRecord(page, produced.payload());
                    if (capturesRaw()) {
                        page.getBlockBuilder(projection.errorIndex).appendNull();
                    }
                    yield true;
                }
                catch (DeclaredColumns.InvalidValue e) {
                    yield reject(page, "INVALID_VALUE", e.column, produced.rawText(), e);
                }
            }
        };
    }

    private boolean reject(PageBuilder page, String code, String column, String raw, TrinoException failure) throws IOException {
        return switch (handle.scan().onError()) {
            case FAIL -> throw failure;
            case SKIP -> false;
            case CAPTURE -> {
                for (int i = 0; i < projection.data.size(); i++) {
                    page.getBlockBuilder(i).appendNull();
                }
                if (capturesRaw()) {
                    var errors = (RowBlockBuilder) page.getBlockBuilder(projection.errorIndex);
                    errors.buildEntry(fields -> {
                        writeText(fields.get(0), code);
                        writeText(fields.get(1), column);
                        writeText(fields.get(2), failure.getMessage());
                        writeText(fields.get(3), raw);
                    });
                }
                page.declarePosition();
                yield true;
            }
        };
    }

    private static void writeText(BlockBuilder builder, String value) {
        if (value == null) {
            builder.appendNull();
        }
        else {
            VarcharType.VARCHAR.writeString(builder, value);
        }
    }

    protected final void addBytesWithinPrimary(long delta) {
        bytesWithinPrimary += delta;
    }

    protected boolean finishWhenEmptySplit() {
        return primaryLength == 0 && split.object().compression() == Compression.NONE;
    }

    protected long pageInputBytes() {
        return input.decodedBytes();
    }

    protected abstract void openSource() throws IOException;

    protected abstract RecordReadResult<T> readNextRecord() throws IOException;

    protected abstract void appendRecord(PageBuilder pageBuilder, T payload);

    protected abstract void closeReader() throws IOException;

    protected final InputStream openStream() throws IOException {
        return openStream(split.startOffset());
    }

    protected final InputStream openStream(long start) throws IOException {
        alignmentBytes = split.startOffset() - start;
        input = FileInput.open(sessionClient, split.object(), start,
                split.isWholeFile() ? null : split.rangeEndExclusive());
        return input;
    }

    @Override
    public final long getCompletedBytes() {
        return Math.min(Math.max(0L, (input == null ? physicalBytes : input.physicalBytes()) - alignmentBytes), Math.max(0L, primaryLength));
    }

    @Override
    public final OptionalLong getCompletedPositions() {
        return OptionalLong.of(completedPositions);
    }

    @Override
    public final long getReadTimeNanos() {
        return readTimeNanos;
    }

    @Override
    public final boolean isFinished() {
        return finished;
    }

    @Override
    public final SourcePage getNextSourcePage() {
        long startNanos = System.nanoTime();
        try {
            if (finished) {
                return null;
            }
            if (finishWhenEmptySplit()) {
                close();
                return null;
            }
            if (input == null) {
                openSource();
            }

            PageBuilder page = projection.newPage(handle.scan().page().batchSize());
            long start = pageInputBytes();
            while (!finished && !page.isFull() && (split.last() || bytesWithinPrimary < primaryLength)) {
                if (append(page, readNextRecord())) {
                    completedPositions++;
                    if (pageInputBytes() - start >= handle.scan().page().targetSizeBytes()) {
                        break;
                    }
                }
            }
            if (!split.last() && bytesWithinPrimary >= primaryLength) {
                close();
            }
            return page.isEmpty() ? null : SourcePage.create(projection.build(page));
        }
        catch (IOException e) {
            close();
            throw new UncheckedIOException("Failed to process data for " + split.object().path(), e);
        }
        catch (RuntimeException e) {
            close();
            throw e;
        }
        finally {
            readTimeNanos += System.nanoTime() - startNanos;
        }
    }

    // Partial retained-heap accounting: reader/stream wrappers and known buffers only.
    // Shared handle metadata, opaque codec/parser/AWS state (including native memory)
    // and transient records/page builders are excluded; emitted pages belong to Trino.
    @Override
    public long getMemoryUsage() {
        return instanceSize + (input == null ? 0 : input.getRetainedSizeInBytes());
    }

    @Override
    public final void close() {
        if (finished) {
            return;
        }
        finished = true;
        try {
            closeReader();
        }
        catch (IOException | RuntimeException e) {
            logger.warn(e, "Failed to close reader for %s", split.object().path());
        }
        finally {
            try {
                if (input != null) {
                    physicalBytes = input.physicalBytes();
                    try {
                        input.close();
                    }
                    finally {
                        input = null;
                    }
                }
            }
            catch (IOException e) {
                logger.warn(e, "Failed to close input for %s", split.object().path());
            }
            finally {
                sessionClient.close();
            }
        }
    }

    public sealed interface RecordReadResult<T>
            permits RecordReadResult.End, RecordReadResult.Skip, RecordReadResult.Produce, RecordReadResult.Reject {
        long bytesConsumed();

        static <T> RecordReadResult<T> finished() {
            return new End<>();
        }

        static <T> RecordReadResult<T> skip(long bytesConsumed) {
            return new Skip<>(bytesConsumed);
        }

        static <T> RecordReadResult<T> produce(T payload, long bytesConsumed) {
            return new Produce<>(payload, bytesConsumed, null);
        }

        static <T> RecordReadResult<T> produce(T payload, long bytesConsumed, String raw) {
            return new Produce<>(payload, bytesConsumed, raw == null ? null : () -> raw);
        }

        record End<T>() implements RecordReadResult<T> {
            public long bytesConsumed() {
                return 0;
            }
        }

        record Skip<T>(long bytesConsumed) implements RecordReadResult<T> {}

        record Reject<T>(TrinoException failure, long bytesConsumed, String raw) implements RecordReadResult<T> {}

        record Produce<T>(T payload, long bytesConsumed, Supplier<String> raw) implements RecordReadResult<T> {
            String rawText() {
                return raw == null ? null : raw.get();
            }

            public Produce {
                payload = requireNonNull(payload, "payload is null");
            }
        }
    }
}
