package marcbp.trino.s3file.csv;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.opencsv.CSVParser;
import io.airlift.log.Logger;
import io.airlift.slice.Slices;
import io.trino.spi.PageBuilder;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.function.table.AbstractConnectorTableFunction;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ReturnTypeSpecification;
import io.trino.spi.function.table.ScalarArgumentSpecification;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.AbstractDelimitedFilePageSource;
import marcbp.trino.s3file.file.BaseTextFileHandle;
import marcbp.trino.s3file.file.DeclaredColumns;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.ScanSettings;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import marcbp.trino.s3file.s3.S3ClientConfig;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;
import static marcbp.trino.s3file.util.TableFunctionArguments.columnsArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.compressionArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.encodingArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.globArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.onErrorArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.optionalBoolean;
import static marcbp.trino.s3file.util.TableFunctionArguments.optionalString;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathColumnArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.requirePath;
import static marcbp.trino.s3file.util.TableFunctionArguments.resolveEncoding;
import static marcbp.trino.s3file.util.TableFunctionArguments.resolveSplitSizeBytes;
import static marcbp.trino.s3file.util.TableFunctionArguments.splitSizeArgumentSpecification;

/**
 * Table function that reads CSV data from S3-compatible storage, inferring columns on the fly.
 */
public final class CsvTableFunction extends AbstractConnectorTableFunction {
    private static final String DELIMITER_ARGUMENT = "DELIMITER";
    private static final String MULTILINE_ARGUMENT = "MULTILINE";

    private final S3ClientBuilder s3ClientBuilder;
    private final int defaultSplitSizeBytes;
    private final PageSettings pageSettings;
    private final Logger logger = Logger.get(CsvTableFunction.class);

    public CsvTableFunction(S3ClientBuilder s3ClientBuilder) {
        this(s3ClientBuilder, S3ClientConfig.DEFAULT_SPLIT_SIZE_BYTES, PageSettings.DEFAULT);
    }

    public CsvTableFunction(S3ClientBuilder s3ClientBuilder, int defaultSplitSizeBytes) {
        this(s3ClientBuilder, defaultSplitSizeBytes, PageSettings.DEFAULT);
    }

    public CsvTableFunction(S3ClientBuilder s3ClientBuilder, int defaultSplitSizeBytes, PageSettings pageSettings) {
        super(
                "csv",
                "load",
                List.of(
                        pathArgumentSpecification(),
                        ScalarArgumentSpecification.builder()
                                .name(DELIMITER_ARGUMENT)
                                .type(VarcharType.VARCHAR)
                                .defaultValue(Slices.utf8Slice(";"))
                                .build(),
                        ScalarArgumentSpecification.builder()
                                .name("HEADER")
                                .type(BooleanType.BOOLEAN)
                                .defaultValue(true)
                                .build(),
                        ScalarArgumentSpecification.builder()
                                .name(MULTILINE_ARGUMENT)
                                .type(BooleanType.BOOLEAN)
                                .defaultValue(false)
                                .build(),
                        columnsArgumentSpecification(),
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

        char delimiter = resolveDelimiter(arguments);

        logger.info("Analyzing load table function for path %s with delimiter %s", s3Path, delimiter);
        boolean headerPresent = optionalBoolean(arguments, "HEADER", true);
        boolean multiline = optionalBoolean(arguments, MULTILINE_ARGUMENT, false);
        logger.info("Header present: %s", headerPresent);

        List<String> columnNames;
        FileSelection selection;
        try (S3ClientBuilder.SessionClient s3 = s3ClientBuilder.forSession(session)) {
            selection = FileSelection.resolve(s3, s3Path, arguments);
            columnNames = declared.names().isEmpty()
                    ? selection.infer(s3, charset, (reader, object) ->
                            CsvFormatSupport.inferColumnNames(reader, object.path(), delimiter, headerPresent, multiline))
                    : declared.names();
        }
        catch (IOException e) {
            logger.error(e, "Failed to infer column names for %s", s3Path);
            throw new UncheckedIOException("Failed to infer column names", e);
        }
        logger.info("Detected %s columns: %s", columnNames.size(), columnNames);

        Handle handle = new Handle(
                selection,
                new ScanSettings(splitSizeBytes, pageSettings, charset.name(), mode),
                new CsvSchema(columnNames, declared.types()),
                new CsvOptions(delimiter, headerPresent, multiline));
        return handle.analysis();
    }

    private static char resolveDelimiter(Map<String, Argument> arguments) {
        String delimiter = optionalString(arguments, DELIMITER_ARGUMENT, ";");
        if (delimiter.length() != 1) {
            throw new TrinoException(
                    StandardErrorCode.INVALID_FUNCTION_ARGUMENT,
                    "DELIMITER must be a single character");
        }
        return delimiter.charAt(0);
    }

    public ConnectorPageSource createPageSource(ConnectorSession session, Handle handle, FileSplit split, List<S3FileColumnHandle> columns) {
        return new PageSource(session, s3ClientBuilder, handle, split, columns);
    }

    public record CsvSchema(@JsonProperty("columns") List<String> columns,
            @JsonProperty("declaredTypes") List<Type> declaredTypes) {
        public CsvSchema(List<String> columns) {
            this(columns, List.of());
        }

        @JsonCreator
        public CsvSchema {
            columns = List.copyOf(columns);
            declaredTypes = List.copyOf(declaredTypes);
        }
    }

    public record CsvOptions(
            @JsonProperty("delimiter") char delimiter,
            @JsonProperty("header") boolean headerPresent,
            @JsonProperty("multiline") boolean multiline) {
        @JsonCreator
        public CsvOptions {}
    }

    public static final class Handle extends BaseTextFileHandle {
        private final CsvSchema schema;
        private final CsvOptions options;

        public Handle(
                FileSelection selection,
                ScanSettings scan,
                CsvSchema schema,
                CsvOptions options) {
            super(selection, scan, schema.columns(), schema.declaredTypes());
            this.schema = requireNonNull(schema, "schema is null");
            this.options = requireNonNull(options, "options is null");
        }

        @JsonCreator
        public Handle(
                @JsonProperty("pathColumn") String pathColumn,
                @JsonProperty("scan") ScanSettings scan,
                @JsonProperty("schema") CsvSchema schema,
                @JsonProperty("options") CsvOptions options) {
            super(pathColumn, scan, schema.columns(), schema.declaredTypes());
            this.schema = requireNonNull(schema, "schema is null");
            this.options = requireNonNull(options, "options is null");
        }

        @Override
        protected boolean splittable() {
            return !options.multiline();
        }

        @Override
        public String format() {
            return "csv";
        }

        @JsonProperty("schema")
        public CsvSchema schema() {
            return schema;
        }

        @JsonProperty("options")
        public CsvOptions options() {
            return options;
        }
    }

    private static final class PageSource extends AbstractDelimitedFilePageSource<Handle, String[]> {
        private final CSVParser parser;

        private PageSource(
                ConnectorSession session,
                S3ClientBuilder s3ClientBuilder,
                Handle handle,
                FileSplit split,
                List<S3FileColumnHandle> projectedColumns) {
            super(session, s3ClientBuilder, handle, split, projectedColumns, "\n", true);
            this.parser = CsvFormatSupport.newParser(handle.options().delimiter());
        }

        @Override
        protected void afterSourceOpened() throws IOException {
            if (handle.options().headerPresent() && split.first()) {
                switch (readCsvRecord(true)) {
                    case RecordReadResult.Reject<String[]> rejected -> throw rejected.failure();
                    case RecordReadResult.Produce<String[]> header -> addBytesWithinPrimary(header.bytesConsumed());
                    default -> {}
                }
            }
        }

        @Override
        protected RecordReadResult<String[]> readNextRecord() throws IOException {
            return readCsvRecord(false);
        }

        private RecordReadResult<String[]> readCsvRecord(boolean header) throws IOException {
            var record = readLine();
            if (record.isEmpty()) {
                return RecordReadResult.finished();
            }
            var line = record.orElseThrow();
            long bytesConsumed = line.bytesConsumed();
            String value = line.value(charset);
            String raw = capturesRaw() ? value : null;
            boolean blank = value.isBlank();
            String[] values;
            try {
                values = handle.options().multiline() ? parser.parseLineMulti(value) : parser.parseLine(value);
            }
            catch (IOException e) {
                if (handle.options().multiline()) {
                    throw e;
                }
                return new RecordReadResult.Reject<>(new TrinoException(StandardErrorCode.INVALID_FUNCTION_ARGUMENT,
                        "Invalid CSV record in " + split.object().path(), e), bytesConsumed, raw);
            }

            // Only a quoted field spanning physical lines needs accumulation.
            if (parser.isPending()) {
                var fields = new ArrayList<String>();
                var text = raw == null ? null : new StringBuilder(raw);
                Collections.addAll(fields, values);
                do {
                    var next = readLine().orElseThrow(() -> new IllegalArgumentException("Unterminated CSV record at end of input"));
                    String continuation = next.value(charset);
                    bytesConsumed += next.bytesConsumed();
                    blank &= continuation.isBlank();
                    if (text != null) {
                        text.append('\n').append(continuation);
                    }
                    Collections.addAll(fields, parser.parseLineMulti(continuation));
                }
                while (parser.isPending());
                values = fields.toArray(String[]::new);
                raw = text == null ? null : text.toString();
            }

            if (!header && blank) {
                return RecordReadResult.skip(bytesConsumed);
            }
            var columns = handle.schema().columns();
            if (header && handle.schema().declaredTypes().isEmpty()
                    && !Arrays.stream(values).map(String::trim).toList().equals(columns)) {
                throw new TrinoException(StandardErrorCode.INVALID_FUNCTION_ARGUMENT,
                        "CSV header does not match inferred schema in " + split.object().path());
            }
            if (values.length != columns.size()) {
                return new RecordReadResult.Reject<>(new TrinoException(StandardErrorCode.INVALID_FUNCTION_ARGUMENT,
                        "CSV column count does not match schema in " + split.object().path()
                                + ": expected " + columns.size() + ", got " + values.length), bytesConsumed, raw);
            }
            return RecordReadResult.produce(values, bytesConsumed, raw);
        }

        @Override
        protected void appendRecord(PageBuilder pageBuilder, String[] rawValues) {
            appendTextColumns(pageBuilder, rawValues);
        }
    }

}
