package marcbp.trino.s3file.json;

import io.trino.spi.TrinoException;
import marcbp.trino.s3file.json.JsonFormatSupport.ColumnType;
import marcbp.trino.s3file.json.JsonFormatSupport.ColumnsMetadata;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.StringReader;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class JsonFormatSupportTest {
    @Test
    void inferColumnsDetectsNamesAndTypes() throws Exception {
        BufferedReader reader = new BufferedReader(new StringReader(
                "{\"id\":1,\"flag\":true,\"value\":12.5}\n"));

        ColumnsMetadata metadata = JsonFormatSupport.inferColumns(reader, "source", 100, true);

        assertEquals(List.of("id", "flag", "value"), metadata.names());
        assertEquals(List.of(ColumnType.BIGINT, ColumnType.BOOLEAN, ColumnType.DOUBLE), metadata.types());
    }

    @Test
    void inferColumnsUnionsFieldsAndWidensNumericTypes() throws Exception {
        BufferedReader reader = new BufferedReader(new StringReader("""
                {"id":1,"flag":true}
                {"id":2.5,"value":12.5}
                {"id":3,"nickname":"Neo"}
                """));

        ColumnsMetadata metadata = JsonFormatSupport.inferColumns(reader, "source", 3, true);

        assertEquals(List.of("id", "flag", "value", "nickname"), metadata.names());
        assertEquals(List.of(
                ColumnType.DOUBLE,
                ColumnType.BOOLEAN,
                ColumnType.DOUBLE,
                ColumnType.VARCHAR), metadata.types());
    }

    @Test
    void inferenceRejectsMultipleObjectsOnOneLine() throws Exception {
        String input = "{\"bad\":1} {\"bad\":2}\n{\"id\":3}\n";
        assertThrows(TrinoException.class, () -> JsonFormatSupport.inferColumns(
                new BufferedReader(new StringReader(input)), "source", 1, true));
        var schema = JsonFormatSupport.inferColumns(new BufferedReader(new StringReader(input)), "source", 1, false);
        assertEquals(List.of("id"), schema.names());
    }

    @Test
    void parseObjectValidatesJsonContent() {
        assertThrows(TrinoException.class, () -> JsonFormatSupport.parseObject("[1,2,3]", "source"));
    }

}
