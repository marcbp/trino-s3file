package marcbp.trino.s3file.avro;

import io.trino.spi.connector.ConnectorSession;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.Compression;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.S3ObjectRef;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import static io.trino.spi.type.BigintType.BIGINT;
import static marcbp.trino.s3file.file.SplitPlannerTest.collectSplits;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AvroTableFunctionTest {
    @ParameterizedTest
    @ValueSource(strings = {"null", "deflate", "snappy", "bzip2", "xz", "zstandard"})
    void readsEachRowExactlyOnceAcrossHeaderAndBlockBoundaries(String codec) throws Exception {
        var schema = new Schema.Parser().parse("""
                {"type":"record","name":"Event","fields":[{"name":"id","type":"long"}]}
                """);
        var bytes = new ByteArrayOutputStream();
        try (var writer = new DataFileWriter<>(new GenericDatumWriter<GenericData.Record>(schema))) {
            writer.setCodec(CodecFactory.fromString(codec)).setSyncInterval(64).create(schema, bytes);
            for (long i = 0; i < 500; i++) {
                var record = new GenericData.Record(schema);
                record.put("id", i);
                writer.append(record);
            }
        }
        byte[] file = bytes.toByteArray();
        var object = new S3ObjectRef("s3://bucket/data.avro", file.length, "etag", "v1", Compression.NONE);
        var clients = mock(S3ClientBuilder.class);
        var session = mock(ConnectorSession.class);
        var client = mock(S3ClientBuilder.SessionClient.class);
        when(clients.forSession(session)).thenReturn(client);
        when(client.openStream(eq(object.path()), anyLong(), isNull(), eq(object.versionIdRef()), eq(object.eTagRef())))
                .thenAnswer(call -> {
                    int start = Math.toIntExact(call.<Long>getArgument(1));
                    return new ByteArrayInputStream(file, start, file.length - start);
                });
        var function = new AvroTableFunction(clients, 53, new PageSettings(7, 1024));
        var handle = new AvroTableFunction.Handle(List.of("id"), List.of(BIGINT), schema.toString(),
                new FileSelection(List.of(object), ""), 53);
        var ids = new ArrayList<Long>();
        for (var split : collectSplits(handle.createSplits())) {
            try (var source = function.createPageSource(session, handle, split, List.of(new S3FileColumnHandle("id", 0)))) {
                while (!source.isFinished()) {
                    var page = source.getNextSourcePage();
                    if (page != null) {
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            ids.add(BIGINT.getLong(page.getBlock(0), i));
                        }
                    }
                }
            }
        }
        assertEquals(LongStream.range(0, 500).boxed().toList(), ids);
    }
}
