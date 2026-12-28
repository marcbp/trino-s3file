package marcbp.trino.s3file.avro;

import marcbp.trino.s3file.file.S3ObjectRef;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.avro.file.SeekableInput;

import java.io.IOException;
import java.io.InputStream;

/** Avro reads the header, then seeks to the split's first synchronization marker. */
final class AvroInput implements SeekableInput {
    private final S3ClientBuilder.SessionClient client;
    private final S3ObjectRef object;
    private InputStream stream;
    private long position;
    private long bytesRead;

    AvroInput(S3ClientBuilder.SessionClient client, S3ObjectRef object) {
        this.client = client;
        this.object = object;
    }

    @Override
    public void seek(long offset) throws IOException {
        if (offset != position) {
            close();
            position = offset;
        }
    }

    @Override
    public long tell() {
        return position;
    }

    @Override
    public long length() {
        return object.size();
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        if (stream == null) {
            stream = client.openStream(object.path(), position, null, object.versionIdRef(), object.eTagRef());
        }
        int count = stream.read(buffer, offset, length);
        if (count > 0) {
            position += count;
            bytesRead += count;
        }
        return count;
    }

    long bytesRead() {
        return bytesRead;
    }

    @Override
    public void close() throws IOException {
        if (stream != null) {
            stream.close();
            stream = null;
        }
    }
}
