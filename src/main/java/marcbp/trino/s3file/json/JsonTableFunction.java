package marcbp.trino.s3file.json;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.airlift.log.Logger;
import io.trino.spi.PageBuilder;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.function.table.AbstractConnectorTableFunction;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ReturnTypeSpecification;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.ScalarArgumentSpecification;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.Type;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.AbstractDelimitedFilePageSource;
import marcbp.trino.s3file.file.BaseTextFileHandle;
import marcbp.trino.s3file.file.ByteDelimitedRecordReader;
import marcbp.trino.s3file.file.DeclaredColumns;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.ScanSettings;
import marcbp.trino.s3file.json.JsonFormatSupport.ColumnType;
import marcbp.trino.s3file.json.JsonFormatSupport.ColumnsMetadata;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import marcbp.trino.s3file.s3.S3ClientConfig;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.Charset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import static java.util.Objects.requireNonNull;
import static marcbp.trino.s3file.util.TableFunctionArguments.columnsArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.compressionArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.encodingArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.globArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.onErrorArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathColumnArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.requirePath;
import static marcbp.trino.s3file.util.TableFunctionArguments.resolveEncoding;
import static marcbp.trino.s3file.util.TableFunctionArguments.resolveSplitSizeBytes;
import static marcbp.trino.s3file.util.TableFunctionArguments.splitSizeArgumentSpecification;

/**
 * Table function that streams newline-delimited JSON objects from S3-compatible storage.
 */
public final class JsonTableFunction extends AbstractConnectorTableFunction {

    static final String SAMPLE_ROWS_ARGUMENT = "SAMPLE_ROWS";
    private static final long DEFAULT_SAMPLE_ROWS = 100L;
    private final S3ClientBuilder s3ClientBuilder;
    private final int defaultSplitSizeBytes;
    private final PageSettings pageSettings;
    private final Logger logger = Logger.get(JsonTableFunction.class);

    public JsonTableFunction(S3ClientBuilder s3ClientBuilder) {
        this(s3ClientBuilder, S3ClientConfig.DEFAULT_SPLIT_SIZE_BYTES, PageSettings.DEFAULT);
    }

    public JsonTableFunction(S3ClientBuilder s3ClientBuilder, int defaultSplitSizeBytes) {
        this(s3ClientBuilder, defaultSplitSizeBytes, PageSettings.DEFAULT);
    }

    public JsonTableFunction(S3ClientBuilder s3ClientBuilder, int defaultSplitSizeBytes, PageSettings pageSettings) {
        super(
                "json",
                "load",
                List.of(
                        pathArgumentSpecification(),
                        columnsArgumentSpecification(),
                        ScalarArgumentSpecification.builder()
                                .name(SAMPLE_ROWS_ARGUMENT)
                                .type(BigintType.BIGINT)
                                .defaultValue(DEFAULT_SAMPLE_ROWS)
                                .build(),
                        encodingArgumentSpecification(),
                        compressionArgumentSpecification(),
                        onErrorArgumentSpecification(),
                        globArgumentSpecification(),
                        pathColumnArgumentSpecification(),
                        splitSizeArgumentSpecification()
                ),
                ReturnTypeSpecification.GenericTable.GENERIC_TABLE);
        this.s3ClientBuilder = requireNonNull(s3ClientBuilder, "s3ClientBuilder is null");
        this.defaultSplitSizeBytes = defaultSplitSizeBytes;
        this.pageSettings = requireNonNull(pageSettings, "pageSettings is null");
    }

    @Override
    public TableFunctionAnalysis analyze(ConnectorSession session,
                                         ConnectorTransactionHandle transactionHandle,
                                         Map<String, Argument> arguments,
                                         ConnectorAccessControl accessControl) {
        String s3Path = requirePath(arguments);
        var mode = ScanSettings.errorMode(arguments);
        var declared = DeclaredColumns.from(arguments);
        Charset charset = resolveEncoding(arguments);
        int splitSizeBytes = resolveSplitSizeBytes(arguments, defaultSplitSizeBytes);
        int schemaSampleRows = resolveSchemaSampleRows(arguments);

        JsonSchema schema;
        FileSelection selection;
        try (S3ClientBuilder.SessionClient s3 = s3ClientBuilder.forSession(session)) {
            selection = FileSelection.resolve(s3, s3Path, arguments);
            if (declared.names().isEmpty()) {
                ColumnsMetadata metadata = selection.infer(s3, charset, (reader, object) ->
                        JsonFormatSupport.inferColumns(reader, object.path(), schemaSampleRows, mode == ScanSettings.ErrorMode.FAIL));
                schema = new JsonSchema(metadata.names(), metadata.types());
            }
            else {
                schema = new JsonSchema(declared.names(), List.of(), declared.types());
            }
        }
        catch (IOException e) {
            logger.error(e, "Failed to analyze json for %s", s3Path);
            throw new UncheckedIOException("Failed to inspect JSON data", e);
        }

        Handle handle = new Handle(
                selection,
                new ScanSettings(splitSizeBytes, pageSettings, charset.name(), mode),
                schema);
        return handle.analysis();
    }

    private static int resolveSchemaSampleRows(Map<String, Argument> arguments) {
        ScalarArgument sampleRowsArgument = (ScalarArgument) arguments.get(SAMPLE_ROWS_ARGUMENT);
        if (sampleRowsArgument == null) {
            return (int) DEFAULT_SAMPLE_ROWS;
        }

        Object rawValue = sampleRowsArgument.getValue();
        if (!(rawValue instanceof Number sampleRowsValue)) {
            throw new TrinoException(StandardErrorCode.INVALID_FUNCTION_ARGUMENT, "SAMPLE_ROWS must be an integer");
        }

        long sampleRows = sampleRowsValue.longValue();
        if (sampleRows <= 0) {
            throw new TrinoException(StandardErrorCode.INVALID_FUNCTION_ARGUMENT, "SAMPLE_ROWS must be a positive integer");
        }
        if (sampleRows > Integer.MAX_VALUE) {
            throw new TrinoException(StandardErrorCode.INVALID_FUNCTION_ARGUMENT, "SAMPLE_ROWS is too large");
        }
        return (int) sampleRows;
    }

    public ConnectorPageSource createPageSource(ConnectorSession session, Handle handle, FileSplit split, List<S3FileColumnHandle> columns) {
        return new PageSource(session, s3ClientBuilder, handle, split, columns);
    }

    public record JsonSchema(
            @JsonProperty("columns") List<String> columns,
            @JsonProperty("columnTypes") List<ColumnType> columnTypes,
            @JsonProperty("declaredTypes") List<Type> declaredTypes) {
        public JsonSchema(List<String> columns, List<ColumnType> columnTypes) {
            this(columns, columnTypes, List.of());
        }

        @JsonCreator
        public JsonSchema {
            columns = List.copyOf(requireNonNull(columns, "columns is null"));
            columnTypes = List.copyOf(columnTypes);
            declaredTypes = List.copyOf(declaredTypes);
            if ((!declaredTypes.isEmpty() && !columnTypes.isEmpty())
                    || columnTypes.size() + declaredTypes.size() != columns.size()) {
                throw new IllegalArgumentException("Expected one inferred or declared type per JSON column");
            }
        }

        boolean declared() {
            return !declaredTypes.isEmpty();
        }

        List<Type> types() {
            return declared() ? declaredTypes : columnTypes.stream().map(ColumnType::trinoType).toList();
        }
    }

    public static final class Handle extends BaseTextFileHandle {
        private final JsonSchema schema;

        public Handle(
                FileSelection selection,
                ScanSettings scan,
                JsonSchema schema) {
            super(selection, scan, schema.columns(), schema.types());
            this.schema = requireNonNull(schema, "schema is null");
        }

        @JsonCreator
        public Handle(
                @JsonProperty("pathColumn") String pathColumn,
                @JsonProperty("scan") ScanSettings scan,
                @JsonProperty("schema") JsonSchema schema) {
            super(pathColumn, scan, schema.columns(), schema.types());
            this.schema = requireNonNull(schema, "schema is null");
        }

        @Override
        public String format() {
            return "json";
        }

        @JsonProperty("schema")
        public JsonSchema schema() {
            return schema;
        }
    }

    private static final class PageSource extends AbstractDelimitedFilePageSource<Handle, Object[]> {
        private final Map<String, Integer> columnIndexes;

        private PageSource(
                ConnectorSession session,
                S3ClientBuilder s3ClientBuilder,
                Handle handle,
                FileSplit split,
                List<S3FileColumnHandle> projectedColumns) {
            super(session, s3ClientBuilder, handle, split, projectedColumns, "\n", true);
            var names = handle.schema().columns();
            columnIndexes = !handle.schema().declared()
                    ? new HashMap<>()
                    : new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            for (int i = 0; i < names.size(); i++) {
                columnIndexes.put(names.get(i), i);
            }
        }

        @Override
        protected RecordReadResult<Object[]> readNextRecord() throws IOException {
            Optional<ByteDelimitedRecordReader.Record> record = readLine();
            if (record.isEmpty()) {
                return RecordReadResult.finished();
            }
            ByteDelimitedRecordReader.Record lineRecord = record.orElseThrow();
            long lineBytes = lineRecord.bytesConsumed();
            if (lineRecord.isBlank(charset)) {
                return RecordReadResult.skip(lineBytes);
            }
            try {
                Object[] values = JsonFormatSupport.parseRecord(lineRecord, charset,
                        split.object().path(), columnIndexes, handle.schema(), requiredColumns());
                return new RecordReadResult.Produce<>(values, lineBytes,
                        capturesRaw() ? () -> lineRecord.value(charset) : null);
            }
            catch (TrinoException e) {
                return new RecordReadResult.Reject<>(e, lineBytes, capturesRaw() ? lineRecord.value(charset) : null);
            }
        }

        @Override
        protected void appendRecord(PageBuilder pageBuilder, Object[] values) {
            if (handle.schema().declared()) {
                appendTextColumns(pageBuilder, values);
                return;
            }
            for (int outputIndex = 0; outputIndex < projectedColumns().size(); outputIndex++) {
                BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(outputIndex);
                int index = projectedColumns().get(outputIndex).getOrdinalPosition();
                handle.schema().columnTypes().get(index).writeValue(blockBuilder, values[index]);
            }
            pageBuilder.declarePosition();
        }
    }
}
