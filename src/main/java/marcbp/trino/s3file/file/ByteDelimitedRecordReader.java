package marcbp.trino.s3file.file;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;

import static java.util.Objects.requireNonNull;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;

/**
 * Streams byte-delimited text records while preserving the exact byte count consumed from S3.
 */
public final class ByteDelimitedRecordReader implements Closeable {
    private static final int INSTANCE_SIZE = instanceSize(ByteDelimitedRecordReader.class);

    private final InputStream input;
    private byte[] buffer = new byte[8192];
    private final Charset charset;
    private final byte[] delimiter;
    private final Charset recordCharset;
    private final int characterWidth;
    private int start;
    private int limit;
    private int bomBytes;
    private final byte[] carriageReturn;

    public ByteDelimitedRecordReader(
            InputStream input,
            Charset charset,
            byte[] delimiter,
            boolean trimCarriageReturnBeforeLineFeed) throws IOException {
        this.input = requireNonNull(input, "input is null");
        this.charset = requireNonNull(charset, "charset is null");
        requireNonNull(delimiter, "delimiter is null");
        Charset encoding = charset;
        if (StandardCharsets.UTF_16.equals(charset)) {
            int first = input.read();
            int second = input.read();
            encoding = StandardCharsets.UTF_16BE;
            if (first == 0xfe && second == 0xff) {
                bomBytes = 2;
            }
            else if (first == 0xff && second == 0xfe) {
                encoding = StandardCharsets.UTF_16LE;
                bomBytes = 2;
            }
            else {
                if (first >= 0) {
                    buffer[limit++] = (byte) first;
                }
                if (second >= 0) {
                    buffer[limit++] = (byte) second;
                }
            }
        }
        this.recordCharset = encoding;
        this.characterWidth = characterWidth(encoding);
        this.delimiter = StandardCharsets.UTF_16.equals(charset)
                ? new String(delimiter, charset).getBytes(encoding) : delimiter.clone();
        if (this.delimiter.length == 0) {
            throw new IllegalArgumentException("delimiter must not be empty");
        }
        carriageReturn = trimCarriageReturnBeforeLineFeed && new String(this.delimiter, encoding).endsWith("\n")
                ? "\r".getBytes(encoding) : null;
    }

    public Optional<Record> readNext() throws IOException {
        return readNextView().map(record -> {
            byte[] copy = Arrays.copyOfRange(record.buffer(), record.offset(), record.offset() + record.length());
            return new Record(copy, 0, copy.length, record.bytesConsumed(), record.terminated());
        });
    }

    // The returned view is valid only until the next read.
    Optional<Record> readNextView() throws IOException {
        int scanned = 0;
        while (true) {
            int end = findDelimiter(start + scanned);
            if (end >= 0) {
                int contentEnd = end - delimiter.length;
                if (carriageReturn != null && contentEnd - start >= carriageReturn.length
                        && endsWith(buffer, contentEnd, carriageReturn)) {
                    contentEnd -= carriageReturn.length;
                }
                return Optional.of(record(contentEnd, end, true));
            }

            // Compact only the unfinished record. Keep the scan offset across short reads.
            scanned = limit - start;
            if (start > 0) {
                System.arraycopy(buffer, start, buffer, 0, scanned);
                start = 0;
                limit = scanned;
            }
            if (limit == buffer.length) {
                buffer = Arrays.copyOf(buffer, Math.multiplyExact(buffer.length, 2));
            }
            int count = input.read(buffer, limit, buffer.length - limit);
            if (count < 0) {
                return limit == 0 ? Optional.empty() : Optional.of(record(limit, limit, false));
            }
            limit += count;
        }
    }

    private int findDelimiter(int from) {
        if (delimiter.length == 1) {
            byte separator = delimiter[0];
            for (int i = from; i < limit; i++) {
                if (buffer[i] == separator) {
                    return i + 1;
                }
            }
            return -1;
        }
        for (int end = Math.max(start + delimiter.length, from + 1); end <= limit; end++) {
            if ((end - start) % characterWidth == 0 && endsWith(buffer, end, delimiter)) {
                return end;
            }
        }
        return -1;
    }

    static int characterWidth(Charset charset) {
        return StandardCharsets.UTF_16LE.equals(charset) || StandardCharsets.UTF_16BE.equals(charset) ? 2 : 1;
    }

    private Record record(int contentEnd, int end, boolean terminated) {
        long consumed = (long) (end - start) + bomBytes;
        bomBytes = 0;
        int offset = start;
        start = end;
        if (recordCharset.equals(charset)) {
            return new Record(buffer, offset, contentEnd - offset, consumed, terminated);
        }
        byte[] content = new String(buffer, offset, contentEnd - offset, recordCharset).getBytes(charset);
        return new Record(content, 0, content.length, consumed, terminated);
    }

    private static boolean endsWith(byte[] value, int length, byte[] suffix) {
        if (length < suffix.length) {
            return false;
        }
        int offset = length - suffix.length;
        for (int index = 0; index < suffix.length; index++) {
            if (value[offset + index] != suffix[index]) {
                return false;
            }
        }
        return true;
    }

    // Count this reader and its actual arrays, including buffer growth. The input is
    // accounted by the page source; temporary record builders and returned records are excluded.
    public long getRetainedSizeInBytes() {
        return INSTANCE_SIZE + sizeOf(buffer) + sizeOf(delimiter) + sizeOf(carriageReturn);
    }

    @Override
    public void close() throws IOException {
        input.close();
    }

    public record Record(byte[] buffer, int offset, int length, long bytesConsumed, boolean terminated) {
        public Record {
            java.util.Objects.checkFromIndexSize(offset, length, buffer.length);
        }

        public String value(Charset charset) {
            return new String(buffer, offset, length, charset);
        }

        public boolean isBlank(Charset charset) {
            if (StandardCharsets.UTF_8.equals(charset)) {
                for (int i = offset; i < offset + length; i++) {
                    if (!isJsonWhitespace(buffer[i])) {
                        return false;
                    }
                }
                return true;
            }
            return value(charset).isBlank();
        }

        private static boolean isJsonWhitespace(byte value) {
            return value == ' ' || value == '\t' || value == '\n' || value == '\r';
        }
    }
}
