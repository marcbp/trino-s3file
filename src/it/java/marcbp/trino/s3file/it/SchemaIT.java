package marcbp.trino.s3file.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SchemaIT extends TrinoIntegrationTest {
    @Test
    void explicitCsvColumnsUsePositionsAndSkipTheHeader() throws Exception {
        assertEquals(List.of(List.of("25", "André", "bigint")), environment.query("""
                SELECT years, first_name, typeof(employee_id)
                FROM TABLE(s3file.csv.load(path => 's3://mybucket/data.csv',
                    columns => DESCRIPTOR(employee_id BIGINT, first_name VARCHAR, last_name VARCHAR,
                                          nick VARCHAR, years INTEGER, state VARCHAR)))
                WHERE employee_id = 1
                """));
    }

    @Test
    void explicitJsonColumnsPreservePrecision() throws Exception {
        assertEquals(List.of(List.of("1234567890123456789.12", "2026-03-01 12:34:56.123456789",
                "2026-03-01", "123e4567-e89b-12d3-a456-426614174000")), environment.query("""
                SELECT CAST(amount AS VARCHAR), CAST(ts AS VARCHAR), CAST(day AS VARCHAR), CAST(uid AS VARCHAR)
                FROM TABLE(s3file.json.load(path => 's3://mybucket/typed.jsonl',
                    columns => DESCRIPTOR(uid UUID, day DATE, ts TIMESTAMP(9), amount DECIMAL(21,2))))
                """));
    }

    @Test
    void explicitJsonColumnsAllowEmptyFilesAndMissingFields() throws Exception {
        assertEquals(List.of(List.of("0")), environment.query("""
                SELECT count(*) FROM TABLE(s3file.json.load(path => 's3://mybucket/schema/00-empty.jsonl',
                    columns => DESCRIPTOR(id BIGINT)))
                """));
        assertEquals(List.of(List.of("1", "yes", "s3://mybucket/schema/01-reference.jsonl"),
                Arrays.asList("2", null, "s3://mybucket/schema/02-missing.jsonl")), environment.query("""
                SELECT id, optional, _path FROM TABLE(s3file.json.load(path => 's3://mybucket/schema/*.jsonl',
                    columns => DESCRIPTOR(id INTEGER, optional VARCHAR))) ORDER BY id
                """));
    }

    @Test
    void explicitXmlColumnsSelectAttributesAndElements() throws Exception {
        assertEquals(List.of(List.of("André", "26")), environment.query("""
                SELECT firstname, age + 1 FROM TABLE(s3file.xml.load(
                    path => 's3://mybucket/data.xml', row_element => 'employee',
                    columns => DESCRIPTOR(age SMALLINT, "@id" BIGINT, firstname VARCHAR)))
                WHERE "@id" = 1
                """));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "DESCRIPTOR(id)",
            "DESCRIPTOR(id BIGINT, id VARCHAR)",
            "DESCRIPTOR(id TIME)"
    })
    void explicitJsonColumnsRejectInvalidDeclarations(String declaration) {
        var error = assertThrows(AssertionError.class, () -> environment.query("""
                SELECT * FROM TABLE(s3file.json.load(path => 's3://mybucket/data.jsonl',
                    columns => %s))
                """.formatted(declaration)));
        assertTrue(error.getMessage().contains("INVALID_FUNCTION_ARGUMENT"), error.getMessage());
    }

    @Test
    void explicitColumnsRejectDecimalOverflow() {
        var error = assertThrows(AssertionError.class, () -> environment.query("""
                SELECT amount FROM TABLE(s3file.json.load(path => 's3://mybucket/typed.jsonl',
                    columns => DESCRIPTOR(amount DECIMAL(5,2))))
                """));
        assertTrue(error.getMessage().contains("Cannot read column"), error.getMessage());
    }
}
