package marcbp.trino.s3file.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ErrorHandlingIT extends TrinoIntegrationTest {
    @ParameterizedTest
    @ValueSource(strings = {"csv", "json", "xml"})
    void handlesInvalidValuesAcrossFormats(String format) throws Exception {
        String path = "s3://mybucket/reject/rows." + (format.equals("json") ? "jsonl" : format);
        String load = " FROM TABLE(s3file." + format + ".load(path => '" + path + "', path_column => 'source', "
                + "columns => DESCRIPTOR(id BIGINT, amount DECIMAL(12,2)), on_error => '%s'))";
        assertThrows(AssertionError.class, () -> environment.query("SELECT *" + load.formatted("fail")));
        assertEquals(List.of(List.of("2", "4")), environment.query("SELECT count(*), sum(id)" + load.formatted("skip")));
        var capture = load.formatted("capture");
        assertEquals(List.of(List.of("1", "12.50", path, "ok"), List.of("3", "19.90", path, "ok"),
                Arrays.asList(null, null, path, "INVALID_VALUE")), environment.query("""
                SELECT id, CAST(amount AS VARCHAR), source, coalesce(_error.code, 'ok')
                """ + capture + " ORDER BY id NULLS LAST"));
        assertEquals(List.of(List.of("amount", "true")), environment.query("""
                SELECT lower(_error.column_name), _error.raw LIKE '%abc%'
                """ + capture + " WHERE _error IS NOT NULL"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv:reject/width.csv", "json:malformed.jsonl", "xml:reject/structure.xml"})
    void captureIncludesParserErrorsDuringInferredReads(String input) throws Exception {
        String[] parts = input.split(":");
        var rows = environment.query("""
                SELECT count(*), count(id), count(_error.raw)
                FROM TABLE(s3file.%s.load(path => 's3://mybucket/%s', on_error => 'capture'))
                """.formatted(parts[0], parts[1]));
        assertEquals(List.of(parts[0].equals("json") ? List.of("2", "1", "1") : List.of("3", "2", "1")), rows);
    }

    @Test
    void unfinishedMultilineRecordRespectsErrorMode() throws Exception {
        String from = " FROM TABLE(s3file.csv.load(path => 's3://mybucket/reject/unfinished.csv', multiline => true, on_error => '%s'))";
        assertThrows(AssertionError.class, () -> environment.query("SELECT *" + from.formatted("fail")));
        assertEquals(List.of(List.of("1")), environment.query("SELECT id" + from.formatted("skip")));
        assertEquals(List.of(Arrays.asList(null, "INVALID_RECORD", "2;\"hello\nworld")),
                environment.query("SELECT id, _error.code, _error.raw" + from.formatted("capture") + " WHERE _error IS NOT NULL"));
    }

    @Test
    void capturePreservesTheEntireMultilineCsvRecord() throws Exception {
        assertEquals(List.of(List.of("1;\"hello\nfrom two physical lines\"")), environment.query("""
                SELECT _error.raw
                FROM TABLE(s3file.csv.load(path => 's3://mybucket/multiline.csv', multiline => true,
                    columns => DESCRIPTOR(id BIGINT, comment VARCHAR(5)), on_error => 'capture'))
                WHERE _error IS NOT NULL
                """));
    }

    @Test
    void unprojectedJsonFieldsStillEnforceDeclaredLength() throws Exception {
        assertEquals(List.of(List.of("2")), environment.query("""
                SELECT id FROM TABLE(s3file.json.load(path => 's3://mybucket/reject/rows.jsonl',
                    columns => DESCRIPTOR(id BIGINT, amount VARCHAR(3)), on_error => 'skip'))
                """));
    }

    @Test
    void countStillRejectsMalformedJsonAfterSchemaSample() {
        AssertionError error = assertThrows(AssertionError.class, () -> environment.query("""
                SELECT count(*) FROM TABLE(s3file.json.load(
                    path => 's3://mybucket/malformed.jsonl', sample_rows => 1
                ))
                """));
        assertTrue(error.getMessage().contains("Invalid JSON"), error.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "path => ''",
            "path => 's3://mybucket/data.txt', compression => 'zip'",
            "path => 's3://mybucket/data.txt', split_size => '0MB'",
            "path => 's3://mybucket/data.txt', encoding => 'not-a-charset'"
    })
    void invalidArgumentsProduceSqlErrors(String arguments) {
        AssertionError error = assertThrows(AssertionError.class, () -> environment.query(
                "SELECT * FROM TABLE(s3file.txt.load(" + arguments + "))"));
        assertTrue(error.getMessage().contains("INVALID_FUNCTION_ARGUMENT"), error.getMessage());
    }

    @Test
    void missingS3ObjectFailsQueryWithoutBreakingSubsequentReads() throws Exception {
        AssertionError error = assertThrows(AssertionError.class, () -> environment.query("""
                SELECT * FROM TABLE(s3file.txt.load(path => 's3://mybucket/missing-object.txt'))
                """));
        assertTrue(error.getMessage().contains("Status Code: 404"), error.getMessage());
        assertEquals(List.of(List.of("5")), environment.query("""
                SELECT count(*) FROM TABLE(s3file.txt.load(path => 's3://mybucket/data.txt'))
                """));
    }
}
