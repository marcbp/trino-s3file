package marcbp.trino.s3file.it;

import org.apache.avro.Schema;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.DecoderFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AvroIT extends TrinoIntegrationTest {
    @BeforeAll
    static void uploadFiles() throws IOException {
        String schema = """
                {"type":"record","name":"Event","fields":[
                  {"name":"id","type":"long"},
                  {"name":"label","type":["null","string"],"default":null},
                  {"name":"source","type":"string","default":"unknown"}
                ]}
                """;
        upload("events/a", schema, """
                {"id":1,"label":{"string":"été"},"source":"app"}
                """);
        upload("events/b", """
                {"type":"record","name":"Event","fields":[
                  {"name":"extra","type":"boolean"},{"name":"id","type":"int"}
                ]}
                """, """
                {"extra":true,"id":2}
                """);
        upload("empty", schema);
        byte[] primitives = upload("primitives", """
                {"type":"record","name":"Values","fields":[
                  {"name":"enabled","type":"boolean"},{"name":"ratio","type":"float"},
                  {"name":"score","type":"double"},{"name":"data","type":"bytes"},
                  {"name":"code","type":{"type":"fixed","name":"Code","size":2}},
                  {"name":"status","type":{"type":"enum","name":"Status","symbols":["OK","KO"]}},
                  {"name":"tm","type":{"type":"int","logicalType":"time-millis"}},
                  {"name":"tu","type":{"type":"long","logicalType":"time-micros"}},
                  {"name":"ts","type":{"type":"long","logicalType":"timestamp-millis"}}
                ]}
                """, """
                {"enabled":true,"ratio":1.5,"score":2.5,"data":"a","code":"bc","status":"OK",
                 "tm":1234,"tu":1234567,"ts":1234}
                """);
        environment.putObject("avro/truncated.avro", Arrays.copyOf(primitives, primitives.length - 1));
        upload("typed", """
                {"type":"record","name":"Typed","fields":[
                  {"name":"details","type":{"type":"record","name":"Details","fields":[
                    {"name":"scores","type":{"type":"array","items":"int"}},
                    {"name":"attrs","type":{"type":"map","values":"string"}}]}},
                  {"name":"choice","type":["null","string","long"]},
                  {"name":"day_col","type":{"type":"int","logicalType":"date"}},
                  {"name":"created","type":{"type":"long","logicalType":"timestamp-micros"}},
                  {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":8,"scale":2}},
                  {"name":"uid","type":{"type":"string","logicalType":"uuid"}}
                ]}
                """, """
                {"details":{"scores":[5,8],"attrs":{"color":"red"}},"choice":{"long":42},
                 "day_col":1,"created":123456,"amount":"d","uid":"00000000-0000-0000-0000-000000000001"}
                """);
        upload("unions", """
                {"type":"record","name":"Choice","fields":[{"name":"v","type":["null","string","long"]}]}
                """, "{\"v\":null}", "{\"v\":{\"string\":\"x\"}}", "{\"v\":{\"long\":8}}");
        upload("invalid/a", schema, "{\"id\":1,\"label\":null,\"source\":\"ok\"}");
        upload("invalid/b", """
                {"type":"record","name":"Event","fields":[{"name":"id","type":"string"}]}
                """, "{\"id\":\"bad\"}");
        environment.putObject("avro/broken.avro", new byte[] {1, 2, 3});
    }

    private static byte[] upload(String name, String definition, String... rows) throws IOException {
        var schema = new Schema.Parser().parse(definition);
        var reader = new GenericDatumReader<>(schema);
        var bytes = new ByteArrayOutputStream();
        try (var writer = new DataFileWriter<>(new GenericDatumWriter<>(schema))) {
            writer.setCodec(CodecFactory.snappyCodec()).create(schema, bytes);
            for (String row : rows) {
                writer.append(reader.read(null, DecoderFactory.get().jsonDecoder(schema, row)));
                writer.sync();
            }
        }
        byte[] file = bytes.toByteArray();
        environment.putObject("avro/" + name + ".avro", file);
        return file;
    }

    @Test
    void resolvesDefaultsAndPromotionsAcrossFiles() throws Exception {
        assertEquals(List.of(List.of("app", "s3://mybucket/avro/events/a.avro", "été", "1"),
                Arrays.asList("unknown", "s3://mybucket/avro/events/b.avro", null, "2")), environment.query("""
                SELECT source, _path, label, id
                FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/events/*.avro', split_size => '100B'))
                ORDER BY id
                """));
    }

    @Test
    void countsWithoutProjectingData() throws Exception {
        assertEquals(List.of(List.of("2", "2")), environment.query("""
                SELECT count(*), count(DISTINCT file_name)
                FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/events/*.avro', path_column => 'file_name'))
                """));
        assertEquals(List.of(List.of("2")), environment.query("""
                SELECT count(*) FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/events/*.avro'))
                """));
        assertEquals(List.of(List.of("0")), environment.query("""
                SELECT count(*) FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/empty.avro'))
                """));
    }

    @Test
    void readsPrimitivesAndTemporalTypes() throws Exception {
        assertEquals(List.of(List.of("true", "1.5", "2.5", "61", "6263", "OK", "00:00:01.234",
                "00:00:01.234567", "1970-01-01 00:00:01.234")), environment.query("""
                SELECT enabled, ratio, score, to_hex(data), to_hex(code), status,
                       CAST(tm AS VARCHAR), CAST(tu AS VARCHAR), CAST(ts AS VARCHAR)
                FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/primitives.avro'))
                """));
    }

    @Test
    void readsNestedAndLogicalTypes() throws Exception {
        assertEquals(List.of(List.of("8", "red", "42", "1970-01-02", "1970-01-01 00:00:00.123456", "1.00",
                "00000000-0000-0000-0000-000000000001")), environment.query("""
                SELECT details.scores[2], details.attrs['color'], choice.field1, day_col,
                       CAST(created AS VARCHAR), CAST(amount AS VARCHAR), CAST(uid AS VARCHAR)
                FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/typed.avro'))
                """));
    }

    @Test
    void preservesUnionTagsAndNulls() throws Exception {
        assertEquals(List.of(List.of("0", "x"), List.of("1", "8"), List.of("null", "null")), environment.query("""
                SELECT coalesce(CAST(v.tag AS VARCHAR), 'null'), coalesce(v.field0, CAST(v.field1 AS VARCHAR), 'null')
                FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/unions.avro', split_size => '32B'))
                ORDER BY 1
                """));
    }

    @Test
    void rejectsInvalidFilesAndPathCollisions() {
        for (String path : List.of("broken.avro", "truncated.avro", "invalid/*.avro")) {
            var failure = assertThrows(AssertionError.class, () -> environment.query(
                    "SELECT * FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/" + path + "'))"));
            assertTrue(failure.getMessage().contains("Avro") && failure.getMessage().contains(path.replace("*", "b")), failure.getMessage());
        }
        assertThrows(AssertionError.class, () -> environment.query("""
                SELECT * FROM TABLE(s3file.avro.load(path => 's3://mybucket/avro/events/a.avro', path_column => 'ID'))
                """));
    }
}
