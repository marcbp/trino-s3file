package marcbp.trino.s3file.file;

import io.airlift.log.Logger;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilterSnapshot;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Produce only the requested ranges, retaining a cursor across batches and objects. */
public final class SplitPlanner implements ConnectorSplitSource {
    private static final Logger LOG = Logger.get(SplitPlanner.class);

    private final List<S3ObjectRef> objects;
    private final long splitSize;
    private int index;
    private long offset;

    public SplitPlanner(List<S3ObjectRef> objects, long splitSize) {
        if (splitSize <= 0) {
            throw new IllegalArgumentException("splitSize must be positive");
        }
        this.objects = objects;
        this.splitSize = splitSize;
        long total = objects.stream()
                .mapToLong(object -> Math.max(1, Math.ceilDiv(object.size(), splitSizeFor(object))))
                .sum();
        LOG.info("Planned %s splits for %s S3 objects", total, objects.size());
    }

    private long splitSizeFor(S3ObjectRef object) {
        return object.compression() == Compression.NONE ? splitSize : Long.MAX_VALUE;
    }

    @Override
    public synchronized CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot filter) {
        List<ConnectorSplit> batch = new ArrayList<>();
        while (index < objects.size() && batch.size() < maxSize) {
            var object = objects.get(index);
            long size = splitSizeFor(object);
            if (object.size() - offset <= size) {
                batch.add(new FileSplit(object, offset, object.size()));
                index++;
                offset = 0;
            }
            else {
                batch.add(new FileSplit(object, offset, offset + size));
                offset += size;
            }
        }
        return CompletableFuture.completedFuture(batch);
    }

    @Override
    public synchronized boolean isFinished() {
        return index == objects.size();
    }

    @Override
    public synchronized void close() {
        index = objects.size();
    }
}
