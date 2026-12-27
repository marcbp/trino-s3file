package marcbp.trino.s3file.s3;

import io.airlift.log.Logger;
import io.trino.spi.connector.ConnectorSession;
import marcbp.trino.s3file.s3.S3UriUtils.S3Location;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static java.util.Objects.requireNonNull;

/**
 * Builder for query-scoped S3 clients with optional execution interceptors.
 */
public final class S3ClientBuilder implements Closeable {
    public static final ExecutionAttribute<ConnectorSession> SESSION_ATTRIBUTE =
            new ExecutionAttribute<>("trino.connector.session");
    private static final long IDLE_EVICTION_DELAY_SECONDS = 5L * 60L;

    public record ObjectMetadata(long size, Optional<String> eTag, Optional<String> versionId) {}
    public record ListedObject(
            String bucket,
            String key,
            long size,
            Optional<Instant> lastModified,
            Optional<String> eTag) {
        public String path() {
            return "s3://" + bucket + "/" + key;
        }

        public String name() {
            int lastSlash = key.lastIndexOf('/');
            return lastSlash >= 0 ? key.substring(lastSlash + 1) : key;
        }

        public String parent() {
            int lastSlash = key.lastIndexOf('/');
            return lastSlash >= 0 ? key.substring(0, lastSlash + 1) : "";
        }
    }

    public record ListedPrefix(String bucket, String prefix) {
        public String path() {
            return "s3://" + bucket + "/" + prefix;
        }

        public String name() {
            String normalized = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
            int lastSlash = normalized.lastIndexOf('/');
            return lastSlash >= 0 ? normalized.substring(lastSlash + 1) : normalized;
        }

        public String parent() {
            String normalized = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
            int lastSlash = normalized.lastIndexOf('/');
            return lastSlash >= 0 ? normalized.substring(0, lastSlash + 1) : "";
        }
    }

    public record ListObjectsPage(
            List<ListedObject> objects,
            List<ListedPrefix> prefixes,
            Optional<String> nextContinuationToken) {}

    public record ListedBucket(String name, Optional<Instant> creationDate) {
        public String path() {
            return "s3://" + name;
        }
    }

    private final Logger logger = Logger.get(S3ClientBuilder.class);
    private final S3ClientConfig config;
    private final SdkHttpClient transport;
    private final AtomicLong nextCleanupSeconds = new AtomicLong();
    private final ConcurrentHashMap<String, CachedS3Client> clients = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public S3ClientBuilder(S3ClientConfig clientConfig) {
        this.config = requireNonNull(clientConfig, "clientConfig is null");
        // Share connections across queries, keeping interceptors scoped to their session.
        transport = Apache5HttpClient.builder()
                .maxConnections(config.maxConnections())
                .connectionAcquisitionTimeout(config.connectionAcquisitionTimeout())
                .build();
    }

    public SessionClient forSession(ConnectorSession session) {
        if (closed.get()) {
            throw new IllegalStateException("S3ClientBuilder is closed");
        }
        return new SessionClient(session);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            clients.values().forEach(CachedS3Client::forceClose);
        }
        finally {
            clients.clear();
            transport.close();
        }
    }

    private CachedS3Client acquire(ConnectorSession session) {
        String queryId = requireNonNull(session.getQueryId(), "queryId is null");
        long now = System.currentTimeMillis() / 1000L;
        long next = nextCleanupSeconds.get();
        if (now >= next && nextCleanupSeconds.compareAndSet(next, now + 30)) {
            evictIdleEntries(now);
        }
        var entry = clients.compute(queryId, (id, existing) -> {
            if (existing == null) {
                return new CachedS3Client(createClient(session));
            }
            existing.acquire();
            return existing;
        });
        // A concurrent shutdown may have drained the map during client construction.
        if (closed.get()) {
            clients.remove(queryId, entry);
            entry.forceClose();
            throw new IllegalStateException("S3ClientBuilder is closed");
        }
        return entry;
    }

    private void evictIdleEntries(long now) {
        for (var item : clients.entrySet()) {
            var entry = item.getValue();
            if (!entry.isExpired(now, IDLE_EVICTION_DELAY_SECONDS)) {
                continue;
            }
            // Recheck under the same per-query lock as acquire, then close outside it.
            var retained = clients.computeIfPresent(item.getKey(), (_, current) ->
                    current == entry && current.isExpired(now, IDLE_EVICTION_DELAY_SECONDS) ? null : current);
            if (retained == null) {
                entry.forceClose();
            }
        }
    }

    private S3Client createClient(ConnectorSession session) {
        software.amazon.awssdk.services.s3.S3ClientBuilder builder = S3Client.builder();

        builder.region(Region.of(config.region()));

        config.endpoint().ifPresent(endpoint -> {
            logger.info("Using custom S3 endpoint: %s", endpoint);
            try {
                builder.endpointOverride(new URI(endpoint));
            }
            catch (URISyntaxException e) {
                throw new IllegalArgumentException("Invalid S3 endpoint: " + endpoint, e);
            }
        });

        if (config.accessKey().isPresent() ^ config.secretKey().isPresent()) {
            throw new IllegalArgumentException("Both s3.access-key and s3.secret-key must be provided together");
        }

        AwsCredentialsProvider credentialsProvider = switch (config.authMode()) {
            case DEFAULT -> {
                logger.info("Using AWS default credentials provider chain");
                yield DefaultCredentialsProvider.builder().build();
            }
            case STATIC -> {
                if (config.accessKey().isEmpty() || config.secretKey().isEmpty()) {
                    throw new IllegalArgumentException("Both s3.access-key and s3.secret-key must be provided for auth mode static");
                }
                logger.info("Using static AWS credentials from connector configuration");
                yield StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(config.accessKey().get(), config.secretKey().get()));
            }
            case ANONYMOUS -> {
                logger.info("Using anonymous AWS credentials provider");
                yield AnonymousCredentialsProvider.create();
            }
        };
        builder.credentialsProvider(credentialsProvider);

        config.interceptorClass().ifPresent(className -> {
            builder.overrideConfiguration(c -> {
                c.addExecutionInterceptor(new SessionAttributeInterceptor(session));
                c.addExecutionInterceptor(instantiateInterceptor(className));
                logger.debug("Registered execution interceptor %s", className);
            });
        });

        builder.serviceConfiguration(S3Configuration.builder()
                .pathStyleAccessEnabled(config.pathStyleAccess())
                .build());
        builder.httpClient(transport);
        return builder.build();
    }

    private ExecutionInterceptor instantiateInterceptor(String className) {
        try {
            Class<?> clazz = Class.forName(className);
            if (!ExecutionInterceptor.class.isAssignableFrom(clazz)) {
                throw new IllegalArgumentException("Class " + className + " must implement " + ExecutionInterceptor.class.getName());
            }
            return (ExecutionInterceptor) clazz.getDeclaredConstructor().newInstance();
        }
        catch (ClassNotFoundException e) {
            throw new IllegalArgumentException("Execution interceptor class not found: " + className, e);
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalArgumentException("Failed to instantiate execution interceptor: " + className, e);
        }
    }

    private final class SessionAttributeInterceptor implements ExecutionInterceptor {
        private final ConnectorSession session;

        private SessionAttributeInterceptor(ConnectorSession session) {
            this.session = session;
        }

        @Override
        public void beforeExecution(Context.BeforeExecution context, ExecutionAttributes executionAttributes) {
            executionAttributes.putAttribute(SESSION_ATTRIBUTE, session);
        }
    }

    public final class SessionClient implements Closeable {
        private final CachedS3Client entry;
        private boolean closed;

        private SessionClient(ConnectorSession session) {
            this.entry = acquire(session);
        }

        public int maxGlobFiles() {
            return config.maxGlobFiles();
        }

        public InputStream openStream(String s3Uri, long start, Long endExclusive, Optional<String> versionId, Optional<String> eTag) {
            ResponseInputStream<GetObjectResponse> stream = openObjectStream(s3Uri, start, endExclusive, versionId, eTag);
            logger.debug("Opened %s at offset %s", s3Uri, start);
            return new AbortOnCloseInputStream(stream);
        }

        public byte[] readBytes(String s3Uri, long start, Long endExclusive, Optional<String> versionId, Optional<String> eTag)
                throws IOException {
            try (ResponseInputStream<GetObjectResponse> stream = openObjectStream(s3Uri, start, endExclusive, versionId, eTag)) {
                return stream.readAllBytes();
            }
        }

        public ObjectMetadata getObjectMetadata(String s3Uri) {
            S3Location location = S3UriUtils.parse(s3Uri);
            HeadObjectResponse response = entry.client.headObject(HeadObjectRequest.builder()
                    .bucket(location.bucket())
                    .key(location.key())
                    .build());
            return new ObjectMetadata(
                    response.contentLength(),
                    Optional.ofNullable(response.eTag()),
                    Optional.ofNullable(response.versionId()));
        }

        public long getObjectSize(String s3Uri) {
            return getObjectMetadata(s3Uri).size();
        }

        public List<ListedBucket> listBuckets() {
            ListBucketsResponse response = entry.client.listBuckets();
            List<ListedBucket> buckets = new ArrayList<>(response.buckets().size());
            for (Bucket bucket : response.buckets()) {
                buckets.add(new ListedBucket(
                        bucket.name(),
                        Optional.ofNullable(bucket.creationDate())));
            }
            return List.copyOf(buckets);
        }

        public ListObjectsPage listObjects(String bucket, String prefix, boolean recursive, Optional<String> continuationToken) {
            ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .prefix(prefix);
            if (!recursive) {
                requestBuilder.delimiter("/");
            }
            continuationToken.ifPresent(requestBuilder::continuationToken);

            ListObjectsV2Response response = entry.client.listObjectsV2(requestBuilder.build());
            List<ListedObject> objects = new ArrayList<>(response.contents().size());
            for (S3Object object : response.contents()) {
                objects.add(new ListedObject(
                        bucket,
                        object.key(),
                        object.size(),
                        Optional.ofNullable(object.lastModified()),
                        Optional.ofNullable(object.eTag())));
            }

            List<ListedPrefix> prefixes = new ArrayList<>(response.commonPrefixes().size());
            for (CommonPrefix commonPrefix : response.commonPrefixes()) {
                prefixes.add(new ListedPrefix(bucket, commonPrefix.prefix()));
            }

            return new ListObjectsPage(
                    List.copyOf(objects),
                    List.copyOf(prefixes),
                    Optional.ofNullable(response.nextContinuationToken()));
        }

        @Override
        public synchronized void close() {
            if (closed) {
                return;
            }
            closed = true;
            entry.release();
        }

        private ResponseInputStream<GetObjectResponse> openObjectStream(
                String s3Uri,
                long start,
                Long endExclusive,
                Optional<String> versionId,
                Optional<String> eTag) {
            S3Location location = S3UriUtils.parse(s3Uri);
            GetObjectRequest.Builder requestBuilder = GetObjectRequest.builder()
                    .bucket(location.bucket())
                    .key(location.key());

            if (start > 0 || (endExclusive != null && endExclusive >= 0)) {
                if (endExclusive != null && endExclusive < start) {
                    endExclusive = start;
                }
                StringBuilder range = new StringBuilder("bytes=").append(start).append("-");
                if (endExclusive != null && endExclusive >= 0) {
                    long inclusiveEnd = Math.max(start, endExclusive - 1);
                    range.append(inclusiveEnd);
                }
                requestBuilder.range(range.toString());
            }

            versionId.ifPresentOrElse(
                    requestBuilder::versionId,
                    () -> eTag.ifPresent(requestBuilder::ifMatch));

            return entry.client.getObject(requestBuilder.build());
        }

    }

    private final class CachedS3Client {
        private final S3Client client;
        private long lastUsedAtSeconds = System.currentTimeMillis() / 1000L;
        private int references = 1;
        private boolean closed;

        private CachedS3Client(S3Client client) {
            this.client = requireNonNull(client, "client is null");
        }

        private synchronized void acquire() {
            if (closed) {
                throw new IllegalStateException("S3 client entry is closed");
            }
            references++;
            lastUsedAtSeconds = System.currentTimeMillis() / 1000L;
        }

        private synchronized void release() {
            if (references <= 0) {
                throw new IllegalStateException("S3 client entry reference count underflow");
            }
            references--;
            lastUsedAtSeconds = System.currentTimeMillis() / 1000L;
        }

        private synchronized boolean isExpired(long nowSeconds, long ttlSeconds) {
            if (references < 0) {
                throw new IllegalStateException("S3 client entry reference count must not be negative");
            }
            return !closed && references == 0 && nowSeconds - lastUsedAtSeconds >= ttlSeconds;
        }

        private void forceClose() {
            synchronized (this) {
                if (closed) {
                    return;
                }
                closed = true;
            }
            client.close();
        }
    }

}
