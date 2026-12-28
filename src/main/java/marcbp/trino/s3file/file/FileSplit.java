package marcbp.trino.s3file.file;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.connector.ConnectorSplit;

import static com.fasterxml.jackson.annotation.JsonAutoDetect.Visibility.NONE;
import static io.airlift.slice.SizeOf.instanceSize;
import static java.util.Objects.requireNonNull;

/**
 * Generic file-based split shared by the S3 table functions.
 */
@JsonAutoDetect(getterVisibility = NONE, isGetterVisibility = NONE)
public record FileSplit(
        @JsonProperty("object") S3ObjectRef object,
        @JsonProperty("startOffset") long startOffset,
        @JsonProperty("endOffset") long endOffset)
        implements ConnectorSplit {
    @JsonCreator
    public FileSplit {
        object = requireNonNull(object, "object is null");
    }

    public static FileSplit forWholeFile(S3ObjectRef object) {
        return new FileSplit(object, 0, object.size());
    }

    public long primaryLength() {
        return Math.max(0, endOffset - startOffset);
    }

    public boolean first() {
        return startOffset == 0;
    }

    public boolean last() {
        return endOffset == object.size();
    }

    public boolean isWholeFile() {
        return first() && last();
    }

    @Override
    public long getRetainedSizeInBytes() {
        // Shallow split/object storage only; strings and the shared compression enum are excluded.
        return instanceSize(FileSplit.class) + instanceSize(S3ObjectRef.class);
    }

}
