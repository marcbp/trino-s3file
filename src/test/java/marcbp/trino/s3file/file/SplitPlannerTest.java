package marcbp.trino.s3file.file;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SplitPlannerTest {
    public static List<FileSplit> collectSplits(SplitPlanner source) {
        List<FileSplit> splits = new ArrayList<>();
        while (!source.isFinished()) {
            source.getNextBatch(100, null).join().forEach(split -> splits.add((FileSplit) split));
        }
        return splits;
    }

    @Test
    void splitsRoundTripWithoutDerivedProperties() throws Exception {
        var object = new S3ObjectRef("s3://bucket/data.gz", 42, "etag", "version", Compression.GZIP);
        var split = FileSplit.forWholeFile(object);
        var mapper = new ObjectMapper();
        assertEquals(split, mapper.readValue(mapper.writeValueAsBytes(split), FileSplit.class));
        var range = new FileSplit(new S3ObjectRef("s3://bucket/data", 42, null, null, Compression.NONE), 10, 20);
        assertEquals(range, mapper.readValue(mapper.writeValueAsBytes(range), FileSplit.class));
    }

    @Test
    void resumesAcrossObjectBoundariesAndIncludesEmptyFiles() {
        var file = new S3ObjectRef("s3://bucket/file", 11, null, null, Compression.NONE);
        var empty = new S3ObjectRef("s3://bucket/empty", 0, null, null, Compression.NONE);
        var small = new S3ObjectRef("s3://bucket/small", 4, null, null, Compression.NONE);
        var source = new SplitPlanner(List.of(file, empty, small), 4);
        assertEquals(List.of(new FileSplit(file, 0, 4), new FileSplit(file, 4, 8)), source.getNextBatch(2, null).join());
        assertEquals(List.of(new FileSplit(file, 8, 11), FileSplit.forWholeFile(empty)), source.getNextBatch(2, null).join());
        assertEquals(List.of(FileSplit.forWholeFile(small)), source.getNextBatch(2, null).join());
        assertTrue(source.isFinished());
    }

    @Test
    void hugeScanCanBeCancelledAfterOneBatch() {
        var file = new S3ObjectRef("s3://bucket/large", 1L << 40, null, null, Compression.NONE);
        var source = new SplitPlanner(List.of(file), 1);
        var batch = source.getNextBatch(2048, null).join();
        assertEquals(2048, batch.size());
        assertEquals(new FileSplit(file, 0, 1), batch.getFirst());
        assertEquals(new FileSplit(file, 2047, 2048), batch.getLast());
        source.close();
        assertTrue(source.isFinished());
        assertTrue(source.getNextBatch(1, null).join().isEmpty());
    }

    @Test
    void rejectsInvalidSizes() {
        assertThrows(IllegalArgumentException.class, () -> new SplitPlanner(List.of(), 0));
        assertThrows(IllegalArgumentException.class, () -> new SplitPlanner(List.of(), -1));
    }
}
