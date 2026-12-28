package marcbp.trino.s3file.csv;

import io.airlift.slice.Slices;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.DescriptorArgument;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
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

import static marcbp.trino.s3file.file.SplitPlannerTest.collectSplits;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests that exercise the CSV table function's analysis workflow.
 */
class CsvTableFunctionTest {
    private static final String PATH = "s3://bucket/data.csv";
    private static final int DEFAULT_SPLIT_SIZE_BYTES = 32 * 1024 * 1024;

    private final S3ClientBuilder s3ClientBuilder = mock(S3ClientBuilder.class);
    private final S3ClientBuilder.SessionClient sessionClient = mock(S3ClientBuilder.SessionClient.class);
    private final CsvTableFunction function = new CsvTableFunction(s3ClientBuilder, DEFAULT_SPLIT_SIZE_BYTES, PageSettings.DEFAULT);

    @BeforeEach
    void setUp() {
        reset(s3ClientBuilder, sessionClient);
        when(s3ClientBuilder.forSession(any(ConnectorSession.class))).thenReturn(sessionClient);
        doNothing().when(sessionClient).close();
    }

    @Test
    void declaredColumnsAvoidSamplingTheObject() {
        when(sessionClient.getObjectMetadata(PATH)).thenReturn(new ObjectMetadata(64L, Optional.empty(), Optional.empty()));
        var columns = Descriptor.descriptor(List.of("id"), List.of(BigintType.BIGINT));
        var analysis = function.analyze(mock(ConnectorSession.class), new ConnectorTransactionHandle() {}, Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "COLUMNS", new DescriptorArgument(Optional.of(columns))), null);

        assertEquals(columns, analysis.getReturnedType().orElseThrow());
        verify(sessionClient, never()).openStream(any(), anyLong(), any(), any(), any());
    }

    @Test
    void analyzeInfersColumnsFromHeader() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("first;second\n1;2\n").getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(64L, Optional.of("etag-1"), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        CsvTableFunction.Handle handle = (CsvTableFunction.Handle) analysis.getHandle();
        assertEquals(PATH, handle.selection().objects().getFirst().path());
        assertEquals(List.of("first", "second"), handle.schema().columns());
        assertTrue(handle.options().headerPresent());
        assertFalse(handle.options().multiline());
        assertEquals(1024, handle.scan().page().batchSize());
        assertEquals(64L, handle.selection().objects().getFirst().size());
        assertEquals(Optional.of("etag-1"), handle.selection().objects().getFirst().eTagRef());
        assertEquals(Optional.empty(), handle.selection().objects().getFirst().versionIdRef());
        assertEquals(DEFAULT_SPLIT_SIZE_BYTES, handle.scan().splitSizeBytes());
        assertEquals(StandardCharsets.UTF_8.name(), handle.scan().charsetName());

        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("first", "second"),
                List.of(VarcharType.createUnboundedVarcharType(), VarcharType.createUnboundedVarcharType()));
        assertEquals(expectedDescriptor, analysis.getReturnedType().orElseThrow());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.empty()), eq(Optional.of("etag-1")));
        verify(sessionClient).close();
    }

    @Test
    void analyzeWithoutHeaderGeneratesDefaultColumns() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("value1;value2;value3\n1;2;3\n").getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(64L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "HEADER", new ScalarArgument(BooleanType.BOOLEAN, false)
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        CsvTableFunction.Handle handle = (CsvTableFunction.Handle) analysis.getHandle();
        assertEquals(List.of("column_1", "column_2", "column_3"), handle.schema().columns());
        assertTrue(handle.scan().page().batchSize() > 0);
        assertEquals(64L, handle.selection().objects().getFirst().size());
        assertEquals(StandardCharsets.UTF_8.name(), handle.scan().charsetName());

        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("column_1", "column_2", "column_3"),
                List.of(
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType()));
        assertEquals(expectedDescriptor, analysis.getReturnedType().orElseThrow());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.empty()), eq(Optional.empty()));
        verify(sessionClient).close();
    }

    @Test
    void analyzeAllowsSplitSizeOverridePerRequest() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("first;second\n1;2\n").getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(64L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "SPLIT_SIZE", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("4MB"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        CsvTableFunction.Handle handle = (CsvTableFunction.Handle) analysis.getHandle();
        assertEquals(4 * 1024 * 1024, handle.scan().splitSizeBytes());
    }

    @Test
    void multilineCsvUsesOneWholeFileSplit() {
        CsvTableFunction.Handle handle = handle(List.of("c1", "c2"), true, true, 25 * 1024 * 1024L, 8 * 1024 * 1024);

        List<FileSplit> splits = collectSplits(handle.createSplits());

        assertEquals(1, splits.size());
        assertTrue(splits.get(0).isWholeFile());
    }

    @Test
    void analyzeInfersMultilineHeaderWhenEnabled() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("\"first\nname\";second\n1;2\n").getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(64L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "MULTILINE", new ScalarArgument(BooleanType.BOOLEAN, true));

        CsvTableFunction.Handle handle = (CsvTableFunction.Handle) function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null).getHandle();

        assertTrue(handle.options().multiline());
        assertEquals(List.of("first\nname", "second"), handle.schema().columns());
        assertTrue(collectSplits(handle.createSplits()).get(0).isWholeFile());
    }

    @Test
    void pageSourceKeepsBoundaryAlignedFirstRowOnNonInitialSplit() throws IOException {
        when(sessionClient.openStream(eq(PATH), eq(9L), eq(128L), any(), any())).thenAnswer(invocation ->
                stream("\n3;4\n5;6\n", StandardCharsets.UTF_8));

        CsvTableFunction.Handle handle = handle(List.of("c1", "c2"), false, false, 128, 32);
        FileSplit split = new FileSplit(handle.selection().objects().getFirst(), 10, 20);

        ConnectorPageSource pageSource = function.createPageSource(mock(ConnectorSession.class), handle, split, allColumns(handle));
        SourcePage page = nextPage(pageSource);

        assertEquals(2, page.getPositionCount());
        assertEquals("3", VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(0), 0));
        assertEquals("5", VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(0), 1));
        assertEquals(null, pageSource.getNextSourcePage());
    }

    @Test
    void pageSourceReadsQuotedMultilineCsvRecordAsSingleRow() throws IOException {
        String content = "1;\"hello\nworld\"\n";
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                stream(content, StandardCharsets.UTF_8));

        CsvTableFunction.Handle handle = handle(List.of("id", "comment"), false, true, content.getBytes(StandardCharsets.UTF_8).length, 64);

        ConnectorPageSource pageSource = function.createPageSource(
                mock(ConnectorSession.class),
                handle,
                FileSplit.forWholeFile(handle.selection().objects().getFirst()),
                allColumns(handle));
        SourcePage page = nextPage(pageSource);

        assertEquals(1, page.getPositionCount());
        assertEquals("1", VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(0), 0));
        assertEquals("hello\nworld", VarcharType.createUnboundedVarcharType().getObjectValue(page.getBlock(1), 0));
        assertEquals(null, pageSource.getNextSourcePage());
    }

    private static List<S3FileColumnHandle> allColumns(CsvTableFunction.Handle handle) {
        return IntStream.range(0, handle.schema().columns().size())
                .mapToObj(index -> new S3FileColumnHandle(handle.schema().columns().get(index), index))
                .toList();
    }

    private static CsvTableFunction.Handle handle(
            List<String> columns,
            boolean headerPresent,
            boolean multiline,
            long fileSize,
            int splitSizeBytes) {
        return new CsvTableFunction.Handle(
                new FileSelection(List.of(new S3ObjectRef(PATH, fileSize, null, null, Compression.NONE)), ""),
                new ScanSettings(splitSizeBytes, new PageSettings(PageSettings.DEFAULT.batchSize(), 8L * 1024L * 1024L), StandardCharsets.UTF_8.name()),
                new CsvTableFunction.CsvSchema(columns),
                new CsvTableFunction.CsvOptions(';', headerPresent, multiline));
    }

    private static SourcePage nextPage(ConnectorPageSource pageSource) {
        SourcePage page = pageSource.getNextSourcePage();
        assertInstanceOf(SourcePage.class, page);
        return page;
    }

    private static ByteArrayInputStream stream(String value, Charset charset) {
        return new ByteArrayInputStream(value.getBytes(charset));
    }
}
