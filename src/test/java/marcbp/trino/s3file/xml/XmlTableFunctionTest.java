package marcbp.trino.s3file.xml;

import io.airlift.slice.Slices;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.file.AbstractTextFilePageSource.RecordReadResult;
import marcbp.trino.s3file.file.Compression;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.S3ObjectRef;
import marcbp.trino.s3file.file.ScanSettings;
import marcbp.trino.s3file.s3.S3ClientBuilder.ObjectMetadata;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import marcbp.trino.s3file.xml.XmlFormatSupport.Column;
import marcbp.trino.s3file.xml.XmlFormatSupport.ColumnSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.StringReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static marcbp.trino.s3file.file.SplitPlannerTest.collectSplits;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class XmlTableFunctionTest {
    private static final String PATH = "s3://bucket/books.xml";

    private final S3ClientBuilder s3ClientBuilder = mock(S3ClientBuilder.class);
    private final S3ClientBuilder.SessionClient sessionClient = mock(S3ClientBuilder.SessionClient.class);
    private final XmlTableFunction function = new XmlTableFunction(s3ClientBuilder, PageSettings.DEFAULT);

    @BeforeEach
    void setUp() {
        reset(s3ClientBuilder, sessionClient);
        when(s3ClientBuilder.forSession(any(ConnectorSession.class))).thenReturn(sessionClient);
        doNothing().when(sessionClient).close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"UTF-8", "ISO-8859-1", "UTF-16LE"})
    void completedBytesTrackEncodedInputThroughoutReading(String encoding) throws Exception {
        Charset charset = Charset.forName(encoding);
        byte[] bytes = ("<items>" + "<item><name>été</name></item>".repeat(10_000) + "</items>  ").getBytes(charset);
        var stream = spy(new ByteArrayInputStream(bytes));
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenReturn(stream);
        var object = new S3ObjectRef(PATH, bytes.length, null, null, Compression.NONE);
        var handle = new XmlTableFunction.Handle(new FileSelection(List.of(object), ""),
                new ScanSettings(1, new PageSettings(2, 1024), encoding),
                new XmlFormatSupport.Schema(List.of(new Column("name", ColumnSource.ELEMENT, "name"))),
                new XmlTableFunction.XmlOptions("item", false));
        var source = function.createPageSource(mock(ConnectorSession.class), handle, FileSplit.forWholeFile(object), List.of());
        assertEquals(0, source.getCompletedBytes());
        long initialMemory = source.getMemoryUsage();
        assertTrue(initialMemory > 0);
        var first = source.getNextSourcePage();
        assertEquals(2, first.getPositionCount());
        assertTrue(source.getMemoryUsage() > initialMemory);
        long completed = source.getCompletedBytes();
        assertTrue(completed > 0 && completed < bytes.length);
        long rows = first.getPositionCount();
        while (!source.isFinished()) {
            var page = source.getNextSourcePage();
            if (page != null) {
                rows += page.getPositionCount();
            }
            assertTrue(source.getCompletedBytes() >= completed);
            assertTrue(source.getCompletedBytes() <= bytes.length);
            completed = source.getCompletedBytes();
        }
        assertEquals(10_000, rows);
        assertEquals(bytes.length, completed);
        assertEquals(10_000, source.getCompletedPositions().orElseThrow());
        source.close();
        assertTrue(source.getMemoryUsage() <= initialMemory);
        verify(stream, atLeastOnce()).close();
    }

    @Test
    void documentWithoutRowsStillReportsItsBytes() throws Exception {
        byte[] bytes = "<items>été</items>".getBytes(StandardCharsets.UTF_8);
        var stream = spy(new ByteArrayInputStream(bytes));
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenReturn(stream);
        var object = new S3ObjectRef(PATH, bytes.length, null, null, Compression.NONE);
        var handle = new XmlTableFunction.Handle(new FileSelection(List.of(object), ""),
                new ScanSettings(1, new PageSettings(2, 1024), "UTF-8"), new XmlFormatSupport.Schema(List.of()),
                new XmlTableFunction.XmlOptions("item", false));
        var source = function.createPageSource(mock(ConnectorSession.class), handle, FileSplit.forWholeFile(object), List.of());
        assertNull(source.getNextSourcePage());
        assertTrue(source.isFinished());
        assertEquals(bytes.length, source.getCompletedBytes());
        assertEquals(0, source.getCompletedPositions().orElseThrow());
        verify(stream, atLeastOnce()).close();
    }

    @Test
    void analyzeInfersAttributesAndElements() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        <catalog>
                          <book id="bk101">
                            <author>Gambardella, Matthew</author>
                            <title>XML Developer's Guide</title>
                            <genre>Computer</genre>
                          </book>
                          <book id="bk102">
                            <author>Ralls, Kim</author>
                            <title>Midnight Rain</title>
                            <genre>Fantasy</genre>
                          </book>
                        </catalog>
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(512L, Optional.of("etag-xml"), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "ROW_ELEMENT", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("book"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        Descriptor descriptor = analysis.getReturnedType().orElseThrow();
        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("@id", "author", "title", "genre"),
                List.of(
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType()));
        assertEquals(expectedDescriptor, descriptor);

        XmlTableFunction.Handle handle = (XmlTableFunction.Handle) analysis.getHandle();
        assertEquals(PATH, handle.selection().objects().getFirst().path());
        assertEquals("book", handle.options().rowElement());
        assertEquals(List.of("@id", "author", "title", "genre"), handle.columnNames());
        assertEquals(StandardCharsets.UTF_8.name(), handle.scan().charsetName());
        assertEquals(512L, handle.selection().objects().getFirst().size());
        assertEquals(Optional.of("etag-xml"), handle.selection().objects().getFirst().eTagRef());
        assertEquals(Optional.empty(), handle.selection().objects().getFirst().versionIdRef());
        assertFalse(handle.options().emptyAsNull());

        List<FileSplit> splits = collectSplits(handle.createSplits());
        assertEquals(1, splits.size());
        assertTrue(splits.get(0).isWholeFile());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.empty()), eq(Optional.of("etag-xml")));
        verify(sessionClient).close();
    }

    @Test
    void analyzeKeepsTextColumnWhenRequested() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        <feed>
                          <entry status="new">Note<message>Hello</message></entry>
                          <entry status="done"><message>Bye</message></entry>
                        </feed>
                        """).getBytes(StandardCharsets.ISO_8859_1)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(1024L, Optional.empty(), Optional.of("version-text")));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "ROW_ELEMENT", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("entry")),
                "INCLUDE_TEXT", new ScalarArgument(BooleanType.BOOLEAN, true),
                "ENCODING", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("ISO-8859-1"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        Descriptor descriptor = analysis.getReturnedType().orElseThrow();
        Descriptor expectedDescriptor = Descriptor.descriptor(
                List.of("@status", "message", "text"),
                List.of(
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType()));
        assertEquals(expectedDescriptor, descriptor);

        XmlTableFunction.Handle handle = (XmlTableFunction.Handle) analysis.getHandle();
        assertEquals("entry", handle.options().rowElement());
        assertEquals("ISO-8859-1", handle.scan().charsetName());
        assertEquals(List.of("@status", "message", "text"), handle.columnNames());
        assertEquals(1024L, handle.selection().objects().getFirst().size());
        assertEquals(Optional.empty(), handle.selection().objects().getFirst().eTagRef());
        assertEquals(Optional.of("version-text"), handle.selection().objects().getFirst().versionIdRef());
        assertFalse(handle.options().emptyAsNull());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.of("version-text")), eq(Optional.empty()));
        verify(sessionClient).close();
    }

    @Test
    void analyzeMergesColumnsAcrossMultipleRows() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        <employees>
                          <employee id="1">
                            <firstname>André</firstname>
                            <lastname>Merlaux</lastname>
                          </employee>
                          <employee id="2">
                            <firstname>Georges</firstname>
                            <lastname>Préjean</lastname>
                            <nickname>Moïse</nickname>
                          </employee>
                        </employees>
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(768L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "ROW_ELEMENT", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("employee"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        XmlTableFunction.Handle handle = (XmlTableFunction.Handle) analysis.getHandle();
        assertEquals(List.of("@id", "firstname", "lastname", "nickname"), handle.columnNames());
    }

    @Test
    void analyzeHonoursEmptyAsNullFlag() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        <items>
                          <item code="">
                            <name></name>
                          </item>
                        </items>
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(128L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "ROW_ELEMENT", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("item")),
                "EMPTY_AS_NULL", new ScalarArgument(BooleanType.BOOLEAN, true)
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        XmlTableFunction.Handle handle = (XmlTableFunction.Handle) analysis.getHandle();
        assertTrue(handle.options().emptyAsNull());
        assertEquals(List.of("@code", "name"), handle.columnNames());

        verify(sessionClient).getObjectMetadata(eq(PATH));
        verify(sessionClient).openStream(eq(PATH), eq(0L), any(), eq(Optional.empty()), eq(Optional.empty()));
        verify(sessionClient).close();
    }

    @Test
    void analyzeAddsErrorsInCaptureMode() {
        when(sessionClient.openStream(eq(PATH), eq(0L), any(), any(), any())).thenAnswer(invocation ->
                new ByteArrayInputStream(("""
                        <items>
                          <item code="1"><name>Valid</name></item>
                        </items>
                        """).getBytes(StandardCharsets.UTF_8)));
        when(sessionClient.getObjectMetadata(eq(PATH))).thenReturn(new ObjectMetadata(256L, Optional.empty(), Optional.empty()));

        Map<String, Argument> arguments = Map.of(
                "PATH", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice(PATH)),
                "ROW_ELEMENT", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("item")),
                "ON_ERROR", new ScalarArgument(VarcharType.VARCHAR, Slices.utf8Slice("capture"))
        );

        TableFunctionAnalysis analysis = function.analyze(
                mock(ConnectorSession.class),
                new ConnectorTransactionHandle() {},
                arguments,
                null);

        Descriptor descriptor = analysis.getReturnedType().orElseThrow();
        Descriptor expected = Descriptor.descriptor(
                List.of("@code", "name", "_error"),
                List.of(
                        VarcharType.createUnboundedVarcharType(),
                        VarcharType.createUnboundedVarcharType(),
                        marcbp.trino.s3file.file.BaseTextFileHandle.ERROR_TYPE));
        assertEquals(expected, descriptor);

        XmlTableFunction.Handle handle = (XmlTableFunction.Handle) analysis.getHandle();
        assertEquals(List.of("@code", "name", "_error"), handle.columnNames());
    }

    @Test
    void unknownFieldsRejectTheRow() throws Exception {
        var schema = new XmlFormatSupport.Schema(List.of(
                new Column("name", ColumnSource.ELEMENT, "name")));
        for (String xml : List.of("<item extra=\"new\"><name>one</name></item>",
                "<item><name>one</name><extra>new</extra></item>")) {
            var reader = XmlFormatSupport.newXmlReader(new BufferedReader(new StringReader(xml)));
            try {
                var row = new XmlRowReader(schema).readNextRecord(reader, "item", false, true);
                assertTrue(assertInstanceOf(RecordReadResult.Reject.class, row).raw().contains("extra"));
            }
            finally {
                reader.close();
            }
        }
    }

    @Test
    void readNextRecordConvertsEmptyStringsWhenRequested() throws Exception {
        String xml = """
                <items>
                  <item code="">
                    <name></name>
                  </item>
                </items>
                """;

        XmlFormatSupport.Schema schema = new XmlFormatSupport.Schema(List.of(
                new Column("@code", ColumnSource.ATTRIBUTE, "code"),
                new Column("name", ColumnSource.ELEMENT, "name"),
                new Column("text", ColumnSource.TEXT, "")));

        var withoutNull = new XmlRowReader(schema).readNextRecord(
                XmlFormatSupport.newXmlReader(new BufferedReader(new StringReader(xml))),
                "item",
                false, true);
        assertArrayEquals(new String[] {"", "", null}, producedValues(withoutNull));

        var withNull = new XmlRowReader(schema).readNextRecord(
                XmlFormatSupport.newXmlReader(new BufferedReader(new StringReader(xml))),
                "item",
                true, false);
        assertArrayEquals(new String[] {null, null, null}, producedValues(withNull));

        var finished = new XmlRowReader(schema).readNextRecord(
                XmlFormatSupport.newXmlReader(new BufferedReader(new StringReader("<items></items>"))),
                "item",
                true, false);
        assertInstanceOf(RecordReadResult.End.class, finished);
    }

    @Test
    void declaredRowsRecoverAfterNestedAndDuplicateFields() throws Exception {
        String xml = """
                <items>
                  <item><name><nested/></name></item>
                  <item><name/><NAME>duplicate</NAME></item>
                  <item><ignored><name>hidden</name></ignored><Name>A<![CDATA[B]]></Name></item>
                  <item/>
                </items>
                """;
        var schema = new XmlFormatSupport.Schema(List.of(new Column("name", ColumnSource.ELEMENT, "name")),
                List.of(VarcharType.VARCHAR));
        var rows = new XmlRowReader(schema);
        var reader = XmlFormatSupport.newXmlReader(new BufferedReader(new StringReader(xml)));
        try {
            assertInstanceOf(RecordReadResult.Reject.class, rows.readNextRecord(reader, "item", true, true));
            assertInstanceOf(RecordReadResult.Reject.class, rows.readNextRecord(reader, "item", true, true));
            assertArrayEquals(new String[] {"AB"}, producedValues(rows.readNextRecord(reader, "item", true, true)));
            assertArrayEquals(new String[] {null}, producedValues(rows.readNextRecord(reader, "item", true, true)));
        }
        finally {
            reader.close();
        }
    }

    @Test
    void nestedElementsRejectTheRow() throws Exception {
        String xml = """
                <items>
                  <item code="1">
                    <name><first>Nested</first></name>
                  </item>
                </items>
                """;

        XmlFormatSupport.Schema schema = new XmlFormatSupport.Schema(List.of(
                new Column("@code", ColumnSource.ATTRIBUTE, "code"),
                new Column("name", ColumnSource.ELEMENT, "name")));

        var extraction = new XmlRowReader(schema).readNextRecord(
                XmlFormatSupport.newXmlReader(new BufferedReader(new StringReader(xml))),
                "item",
                false, true);

        String raw = assertInstanceOf(RecordReadResult.Reject.class, extraction).raw();
        assertTrue(raw.contains("<item"));
        assertTrue(raw.contains("<first>Nested</first>"));
    }

    private static String[] producedValues(RecordReadResult<String[]> result) {
        if (result instanceof RecordReadResult.Produce(var values, _, _)) {
            return values;
        }
        throw new AssertionError("Expected an XML row, got " + result);
    }
}
