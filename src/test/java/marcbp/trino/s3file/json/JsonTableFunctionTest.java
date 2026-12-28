package marcbp.trino.s3file.json;

import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.Compression;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.S3ObjectRef;
import marcbp.trino.s3file.file.ScanSettings;
import marcbp.trino.s3file.s3.S3ClientBuilder.ObjectMetadata;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class JsonTableFunctionTest {
    private static final String PATH = "s3://bucket/events.jsonl";
    private static final int CONNECTOR_SPLIT_SIZE_BYTES = 16 * 1024 * 1024;

    private final S3ClientBuilder s3ClientBuilder = mock(S3ClientBuilder.class);
    private final S3ClientBuilder.SessionClient sessionClient = mock(S3ClientBuilder.SessionClient.class);
    private final JsonTableFunction function = new JsonTableFunction(s3ClientBuilder, CONNECTOR_SPLIT_SIZE_BYTES, PageSettings.DEFAULT);

    @BeforeEach
    void setUp() {
        reset(s3ClientBuilder, sessionClient);
        when(s3ClientBuilder.forSession(any(ConnectorSession.class))).thenReturn(sessionClient);
        doNothing().when(sessionClient).close();
    }

    @Test
    void rejectedRowsExhaustThePageBudgetWithoutEndingTheScan() throws IOException {
        String input = "bad\n{\"id\":1}\n";
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenReturn(stream(input, StandardCharsets.UTF_8));
        var object = new S3ObjectRef(PATH, input.length(), null, null, Compression.NONE);
        var handle = new JsonTableFunction.Handle(new FileSelection(List.of(object), ""),
                new ScanSettings(32, new PageSettings(100, 4), "UTF-8", ScanSettings.ErrorMode.SKIP),
                new JsonTableFunction.JsonSchema(List.of("id"), List.of(JsonFormatSupport.ColumnType.BIGINT)));
        try (var source = function.createPageSource(mock(ConnectorSession.class), handle, FileSplit.forWholeFile(object), allColumns(handle))) {
            assertNull(source.getNextSourcePage());
            assertFalse(source.isFinished());
            assertEquals(1L, BigintType.BIGINT.getObjectValue(nextPage(source).getBlock(0), 0));
        }
    }

    @Test
    void analyzeInfersTypesFromSampleRows() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        {"event_id":1,"active":true,"amount":12.5,"meta":{"source":"app"}}
                        {"event_id":2,"active":false,"amount":7.0,"note":"bye"}
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(512L, Optional.of("etag-json"), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        Descriptor descriptor = analysis.getReturnedType().orElseThrow();
        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("event_id", "active", "amount", "meta", "note"),
                List.of(
                        BigintType.BIGINT,
                        BooleanType.BOOLEAN,
                        DoubleType.DOUBLE,
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType()));
        assertEquals(expectedDescriptor, descriptor);

        JsonTableFunction.Handle handle = (JsonTableFunction.Handle) analysis.getHandle();
        assertEquals(PATH, handle.selection().objects().getFirst().path());
        assertEquals(expectedDescriptor, Descriptor.descriptor(handle.schema().columns(), handle.resolveColumnTypes()));
        assertEquals(512L, handle.selection().objects().getFirst().size());
        assertEquals(CONNECTOR_SPLIT_SIZE_BYTES, handle.scan().splitSizeBytes());
        assertEquals(1024, handle.scan().page().batchSize());
        assertEquals(8L * 1024L * 1024L, handle.scan().page().targetSizeBytes());
        assertEquals(Optional.of("etag-json"), handle.selection().objects().getFirst().eTagRef());
        assertEquals(Optional.empty(), handle.selection().objects().getFirst().versionIdRef());
        assertEquals(StandardCharsets.UTF_8.name(), handle.scan().charsetName());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.empty()), eq(Optional.of("etag-json")));
        verify(sessionClient).close();
    }

    @Test
    void analyzeHonorsSchemaSampleRowLimit() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        {"event_id":1,"active":true}
                        {"event_id":2,"active":false,"note":"later"}
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(128L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "SAMPLE_ROWS", new ScalarArgument(BigintType.BIGINT, 1L)
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        Descriptor descriptor = analysis.getReturnedType().orElseThrow();
        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("event_id", "active"),
                List.of(BigintType.BIGINT, BooleanType.BOOLEAN));
        assertEquals(expectedDescriptor, descriptor);

        verify(sessionClient).close();
    }

    @Test
    void analyzeAllowsSplitSizeOverridePerRequest() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        {"event_id":1}
                        {"event_id":2}
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(128L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "SPLIT_SIZE", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("2MB"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        JsonTableFunction.Handle handle = (JsonTableFunction.Handle) analysis.getHandle();
        assertEquals(2 * 1024 * 1024, handle.scan().splitSizeBytes());
    }

    @Test
    void analyzeInfersFieldsFromLaterRows() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        {"event_id":1}
                        {"event_id":2,"campaign":"spring","score":42.5}
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(256L, Optional.empty(), Optional.of("v2")));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "ENCODING", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("ISO-8859-1"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        Descriptor descriptor = analysis.getReturnedType().orElseThrow();
        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("event_id", "campaign", "score"),
                List.of(
                        BigintType.BIGINT,
                        VarcharType.createUnboundedVarcharType(),
                        DoubleType.DOUBLE));
        assertEquals(expectedDescriptor, descriptor);

        JsonTableFunction.Handle handle = (JsonTableFunction.Handle) analysis.getHandle();
        assertEquals(List.of("event_id", "campaign", "score"), handle.schema().columns());
        assertEquals(
                List.of(BigintType.BIGINT, VarcharType.createUnboundedVarcharType(), DoubleType.DOUBLE),
                handle.resolveColumnTypes());
        assertEquals("ISO-8859-1", handle.scan().charsetName());
        assertEquals(Optional.empty(), handle.selection().objects().getFirst().eTagRef());
        assertEquals(Optional.of("v2"), handle.selection().objects().getFirst().versionIdRef());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.of("v2")), eq(Optional.empty()));
        verify(sessionClient).close();
    }

    @Test
    void pageSourceWritesMissingVarcharFieldAsNull() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                stream("""
                        {"event_id":1}
                        {"event_id":2,"note":"bye"}
                        """, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id", "note"),
                List.of(JsonFormatSupport.ColumnType.BIGINT, JsonFormatSupport.ColumnType.VARCHAR),
                64,
                64);

        ConnectorPageSource pageSource = function.createPageSource(
                mock(ConnectorSession.class),
                handle,
                FileSplit.forWholeFile(handle.selection().objects().getFirst()),
                allColumns(handle));
        SourcePage page = nextPage(pageSource);

        assertEquals(2, page.getPositionCount());
        assertEquals(null, VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(1), 0));
        assertEquals("bye", VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(1), 1).toString());
    }

    @Test
    void pageSourceWritesProjectedNestedValueAsJsonText() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                stream("""
                        {"event_id":1,"meta":{"source":"app","tags":["a","b"]}}
                        {"event_id":2,"meta":{"a":1,"a":2,"values":[1.00,2e2]}}
                        {"event_id":3,"meta":[1.00,2e2,123456789012345678901234]}
                        """, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id", "meta"),
                List.of(JsonFormatSupport.ColumnType.BIGINT, JsonFormatSupport.ColumnType.VARCHAR),
                128,
                64);

        ConnectorPageSource pageSource = function.createPageSource(
                mock(ConnectorSession.class),
                handle,
                FileSplit.forWholeFile(handle.selection().objects().getFirst()),
                List.of(new S3FileColumnHandle("meta", 1)));
        SourcePage page = nextPage(pageSource);

        assertEquals(3, page.getPositionCount());
        assertEquals("{\"a\":2,\"values\":[1.0,200.0]}", VarcharType.VARCHAR.getObjectValue(page.getBlock(0), 1).toString());
        assertEquals("[1.0,200.0,123456789012345678901234]", VarcharType.VARCHAR.getObjectValue(page.getBlock(0), 2).toString());
        assertEquals("{\"source\":\"app\",\"tags\":[\"a\",\"b\"]}", VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(0), 0).toString());
    }

    @Test
    void pageSourceStillValidatesJsonWhenNoColumnsAreProjected() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                stream("""
                        {"event_id":1}
                        not-json
                        """, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id"),
                List.of(JsonFormatSupport.ColumnType.BIGINT),
                128,
                64);

        ConnectorPageSource pageSource = function.createPageSource(
                mock(ConnectorSession.class),
                handle,
                FileSplit.forWholeFile(handle.selection().objects().getFirst()),
                List.of());

        assertThrows(TrinoException.class, () -> countRows(pageSource));
        assertTrue(pageSource.isFinished());
        assertEquals(null, pageSource.getNextSourcePage());
        verify(sessionClient).close();
    }

    @Test
    void pageSourceSkipsPartialFirstLineOnNonInitialSplit() throws IOException {
        when(sessionClient.openStream(eq(PATH), eq(11L), eq(256L), any(), any())).thenAnswer(invocation ->
                stream("x" + """
                        ive":false}
                        {"event_id":2,"active":true}
                        """, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id", "active"),
                List.of(JsonFormatSupport.ColumnType.BIGINT, JsonFormatSupport.ColumnType.BOOLEAN),
                256,
                64);
        FileSplit split = new FileSplit(handle.selection().objects().getFirst(), 12, 32);

        ConnectorPageSource pageSource = function.createPageSource(mock(ConnectorSession.class), handle, split, allColumns(handle));
        SourcePage page = nextPage(pageSource);

        assertEquals(1, page.getPositionCount());
        assertEquals(2L, BigintType.BIGINT.getObjectValue(page.getBlock(0), 0));
        assertEquals(true, BooleanType.BOOLEAN.getObjectValue(page.getBlock(1), 0));
        assertEquals(null, pageSource.getNextSourcePage());

        verify(sessionClient).openStream(eq(PATH), eq(11L), eq(256L), any(), any());
    }

    @Test
    void pageSourceKeepsFirstLineWhenSplitAlreadyStartsAtBoundary() throws IOException {
        when(sessionClient.openStream(eq(PATH), eq(31L), eq(256L), any(), any())).thenAnswer(invocation ->
                stream("\n" + """
                        {"event_id":2,"active":true}
                        {"event_id":3,"active":false}
                        """, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id", "active"),
                List.of(JsonFormatSupport.ColumnType.BIGINT, JsonFormatSupport.ColumnType.BOOLEAN),
                256,
                64);
        FileSplit split = new FileSplit(handle.selection().objects().getFirst(), 32, 64);

        ConnectorPageSource pageSource = function.createPageSource(mock(ConnectorSession.class), handle, split, allColumns(handle));
        SourcePage page = nextPage(pageSource);

        assertEquals(2, page.getPositionCount());
        assertEquals(2L, BigintType.BIGINT.getObjectValue(page.getBlock(0), 0));
        assertEquals(3L, BigintType.BIGINT.getObjectValue(page.getBlock(0), 1));
        assertEquals(null, pageSource.getNextSourcePage());
    }

    @Test
    void adjacentSplitsDoNotDuplicateRecordStartingAtPrimaryBoundary() throws IOException {
        String firstRecord = "{\"event_id\":1,\"active\":true}\n";
        String secondRecord = "{\"event_id\":2,\"active\":false}\n";
        String content = firstRecord + secondRecord;
        long firstRecordBytes = firstRecord.getBytes(StandardCharsets.UTF_8).length;
        long contentBytes = content.getBytes(StandardCharsets.UTF_8).length;

        when(sessionClient.openStream(eq(PATH), eq(0L), eq(contentBytes), any(), any())).thenAnswer(invocation ->
                stream(content, StandardCharsets.UTF_8));
        when(sessionClient.openStream(eq(PATH), eq(firstRecordBytes - 1), eq(contentBytes), any(), any())).thenAnswer(invocation ->
                stream("\n" + secondRecord, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id", "active"),
                List.of(JsonFormatSupport.ColumnType.BIGINT, JsonFormatSupport.ColumnType.BOOLEAN),
                contentBytes,
                (int) firstRecordBytes);
        FileSplit firstSplit = new FileSplit(handle.selection().objects().getFirst(), 0, firstRecordBytes);
        FileSplit secondSplit = new FileSplit(handle.selection().objects().getFirst(), firstRecordBytes, contentBytes);

        int firstSplitRows = countRows(function.createPageSource(mock(ConnectorSession.class), handle, firstSplit, List.of()));
        int secondSplitRows = countRows(function.createPageSource(mock(ConnectorSession.class), handle, secondSplit, List.of()));

        assertEquals(1, firstSplitRows);
        assertEquals(1, secondSplitRows);
        assertEquals(2, firstSplitRows + secondSplitRows);
    }

    @Test
    void pageSourceReportsCompletedBytesForCrLfRecords() {
        String content = "{\"event_id\":1}\r\n{\"event_id\":2}\r\n";
        long contentBytes = content.getBytes(StandardCharsets.UTF_8).length;
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                stream(content, StandardCharsets.UTF_8));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id"),
                List.of(JsonFormatSupport.ColumnType.BIGINT),
                contentBytes,
                64);

        ConnectorPageSource pageSource = function.createPageSource(
                mock(ConnectorSession.class),
                handle,
                FileSplit.forWholeFile(handle.selection().objects().getFirst()),
                List.of());

        assertEquals(2, countRows(pageSource));
        assertEquals(contentBytes, pageSource.getCompletedBytes());
    }

    @Test
    void pageSourceKeepsUtf16RecordWhenSplitStartsAfterLineBreak() throws IOException {
        String firstRecord = "{\"event_id\":1}\n";
        String secondRecord = "{\"event_id\":2}\n";
        String thirdRecord = "{\"event_id\":3}\n";
        String content = firstRecord + secondRecord + thirdRecord;
        long firstRecordBytes = firstRecord.getBytes(StandardCharsets.UTF_16LE).length;
        long contentBytes = content.getBytes(StandardCharsets.UTF_16LE).length;

        when(sessionClient.openStream(eq(PATH), eq(firstRecordBytes - 2), eq(contentBytes), any(), any())).thenAnswer(invocation ->
                stream("\n" + secondRecord + thirdRecord, StandardCharsets.UTF_16LE));

        JsonTableFunction.Handle handle = handle(
                List.of("event_id"),
                List.of(JsonFormatSupport.ColumnType.BIGINT),
                contentBytes,
                (int) firstRecordBytes,
                StandardCharsets.UTF_16LE);
        FileSplit secondSplit = new FileSplit(handle.selection().objects().getFirst(), firstRecordBytes, contentBytes);

        int rows = countRows(function.createPageSource(mock(ConnectorSession.class), handle, secondSplit, List.of()));

        assertEquals(2, rows);
    }

    private static List<S3FileColumnHandle> allColumns(JsonTableFunction.Handle handle) {
        return IntStream.range(0, handle.schema().columns().size())
                .mapToObj(index -> new S3FileColumnHandle(handle.schema().columns().get(index), index))
                .toList();
    }

    private static JsonTableFunction.Handle handle(List<String> columns, List<JsonFormatSupport.ColumnType> columnTypes, long fileSize, int splitSizeBytes) {
        return handle(columns, columnTypes, fileSize, splitSizeBytes, StandardCharsets.UTF_8);
    }

    private static JsonTableFunction.Handle handle(
            List<String> columns,
            List<JsonFormatSupport.ColumnType> columnTypes,
            long fileSize,
            int splitSizeBytes,
            Charset charset) {
        return new JsonTableFunction.Handle(
                new FileSelection(List.of(new S3ObjectRef(PATH, fileSize, null, null, Compression.NONE)), ""),
                new ScanSettings(splitSizeBytes, new PageSettings(PageSettings.DEFAULT.batchSize(), 8L * 1024L * 1024L), charset.name()),
                new JsonTableFunction.JsonSchema(columns, columnTypes));
    }

    private static SourcePage nextPage(ConnectorPageSource pageSource) {
        SourcePage page = pageSource.getNextSourcePage();
        assertInstanceOf(SourcePage.class, page);
        return page;
    }

    private static ByteArrayInputStream stream(String value, Charset charset) {
        return new ByteArrayInputStream(value.getBytes(charset));
    }

    private static int countRows(ConnectorPageSource pageSource) {
        int count = 0;
        SourcePage page;
        while ((page = pageSource.getNextSourcePage()) != null) {
            count += page.getPositionCount();
        }
        return count;
    }
}
