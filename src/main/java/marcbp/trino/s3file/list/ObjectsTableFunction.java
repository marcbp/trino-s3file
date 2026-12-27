package marcbp.trino.s3file.list;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.function.table.AbstractConnectorTableFunction;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ReturnTypeSpecification;
import io.trino.spi.function.table.ScalarArgumentSpecification;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DateTimeEncoding;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.RuntimeTableHandle;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import marcbp.trino.s3file.s3.S3Glob;
import marcbp.trino.s3file.s3.S3UriUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.util.Objects.requireNonNull;
import static marcbp.trino.s3file.util.TableFunctionArguments.optionalBoolean;
import static marcbp.trino.s3file.util.TableFunctionArguments.globEnabled;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.requirePath;

/**
 * Table function that lists objects and common prefixes from an S3 bucket or prefix.
 */
public final class ObjectsTableFunction extends AbstractConnectorTableFunction {
    public static final String CANONICAL_SCHEMA = "list";
    public static final String CANONICAL_NAME = "objects";
    private static final String RECURSIVE_ARGUMENT = "RECURSIVE_LISTING";
    private static final String INCLUDE_PREFIXES_ARGUMENT = "INCLUDE_PREFIXES";
    private static final List<String> COLUMN_NAMES = List.of(
            "path",
            "bucket",
            "key",
            "name",
            "parent",
            "size",
            "last_modified",
            "etag",
            "type");
    private static final List<Type> COLUMN_TYPES = List.of(
            VarcharType.createUnboundedVarcharType(),
            VarcharType.createUnboundedVarcharType(),
            VarcharType.createUnboundedVarcharType(),
            VarcharType.createUnboundedVarcharType(),
            VarcharType.createUnboundedVarcharType(),
            BigintType.BIGINT,
            TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS,
            VarcharType.createUnboundedVarcharType(),
            VarcharType.createUnboundedVarcharType());

    private final S3ClientBuilder s3ClientBuilder;
    private final PageSettings pageSettings;

    public ObjectsTableFunction(S3ClientBuilder s3ClientBuilder) {
        this(s3ClientBuilder, PageSettings.DEFAULT);
    }

    public ObjectsTableFunction(S3ClientBuilder s3ClientBuilder, PageSettings pageSettings) {
        super(
                CANONICAL_SCHEMA,
                CANONICAL_NAME,
                List.of(
                        pathArgumentSpecification(),
                        ScalarArgumentSpecification.builder().name("GLOB").type(BooleanType.BOOLEAN).defaultValue(true).build(),
                        ScalarArgumentSpecification.builder()
                                .name(RECURSIVE_ARGUMENT)
                                .type(BooleanType.BOOLEAN)
                                .defaultValue(true)
                                .build(),
                        ScalarArgumentSpecification.builder()
                                .name(INCLUDE_PREFIXES_ARGUMENT)
                                .type(BooleanType.BOOLEAN)
                                .defaultValue(false)
                                .build()
                ),
                ReturnTypeSpecification.GenericTable.GENERIC_TABLE);
        this.s3ClientBuilder = requireNonNull(s3ClientBuilder, "s3ClientBuilder is null");
        this.pageSettings = requireNonNull(pageSettings, "pageSettings is null");
    }

    @Override
    public TableFunctionAnalysis analyze(ConnectorSession session,
                                         ConnectorTransactionHandle transactionHandle,
                                         Map<String, Argument> arguments,
                                         ConnectorAccessControl accessControl) {
        String path = requirePath(arguments);
        boolean glob = globEnabled(arguments);
        selection(path, glob);
        boolean recursive = optionalBoolean(arguments, RECURSIVE_ARGUMENT, true);
        boolean includePrefixes = optionalBoolean(arguments, INCLUDE_PREFIXES_ARGUMENT, false);

        Descriptor descriptor = Descriptor.descriptor(COLUMN_NAMES, COLUMN_TYPES);
        return TableFunctionAnalysis.builder()
                .returnedType(descriptor)
                .handle(new Handle(path, glob, recursive, includePrefixes))
                .build();
    }

    public ConnectorPageSource createPageSource(ConnectorSession session, Handle handle, ListingSplit split, List<S3FileColumnHandle> columns) {
        var selection = selection(handle.path(), handle.glob());
        return new ListingPageSource(
                session,
                s3ClientBuilder,
                (sessionClient, continuationToken) -> {
                    S3ClientBuilder.ListObjectsPage page = sessionClient.listObjects(selection.bucket(), selection.prefix(), handle.recursive(), continuationToken);
                    List<ListingRow> rows = new ArrayList<>(page.objects().size() + (handle.includePrefixes() ? page.prefixes().size() : 0));
                    for (S3ClientBuilder.ListedObject object : page.objects()) {
                        if (!selection.isGlob() || selection.matches(object.key())) {
                            rows.add(Row.object(object));
                        }
                    }
                    if (handle.includePrefixes()) {
                        for (S3ClientBuilder.ListedPrefix prefix : page.prefixes()) {
                            if (!selection.isGlob() || selection.matches(prefix.prefix())) {
                                rows.add(Row.prefix(prefix));
                            }
                        }
                    }
                    return new ListingPage(rows, page.nextContinuationToken());
                },
                columns,
                handle.resolveColumnTypes(),
                pageSettings);
    }

    private static S3Glob selection(String path, boolean glob) {
        try {
            return S3Glob.parse(S3UriUtils.parsePrefix(path), glob);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid listing path: " + path, e);
        }
    }

    public record Handle(@JsonProperty("path") String path, @JsonProperty("glob") boolean glob,
                         @JsonProperty("recursive") boolean recursive,
                         @JsonProperty("includePrefixes") boolean includePrefixes) implements RuntimeTableHandle {
        @JsonIgnore
        @Override
        public String runtimeTableName() {
            return "objects_list";
        }

        @JsonIgnore
        @Override
        public List<String> columnNames() {
            return COLUMN_NAMES;
        }

        @JsonIgnore
        @Override
        public List<Type> resolveColumnTypes() {
            return COLUMN_TYPES;
        }
    }

    private record Row(
            String path,
            String bucket,
            String key,
            String name,
            String parent,
            Long size,
            Long lastModified,
            String etag,
            String type)
            implements ListingRow {
        static Row object(S3ClientBuilder.ListedObject object) {
            return new Row(
                    object.path(),
                    object.bucket(),
                    object.key(),
                    object.name(),
                    object.parent(),
                    object.size(),
                    object.lastModified().map(instant -> instant.toEpochMilli()).orElse(null),
                    object.eTag().orElse(null),
                    "object");
        }

        static Row prefix(S3ClientBuilder.ListedPrefix prefix) {
            return new Row(
                    prefix.path(),
                    prefix.bucket(),
                    prefix.prefix(),
                    prefix.name(),
                    prefix.parent(),
                    null,
                    null,
                    null,
                    "prefix");
        }

        @Override
        public Object valueFor(String columnName) {
            return switch (columnName) {
                case "path" -> path;
                case "bucket" -> bucket;
                case "key" -> key;
                case "name" -> name;
                case "parent" -> parent;
                case "size" -> size;
                case "last_modified" -> lastModified == null ? null : DateTimeEncoding.packDateTimeWithZone(lastModified, TimeZoneKey.UTC_KEY);
                case "etag" -> etag;
                case "type" -> type;
                default -> throw new IllegalArgumentException("Unexpected column: " + columnName);
            };
        }
    }
}
