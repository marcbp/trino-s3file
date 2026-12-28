package marcbp.trino.s3file.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SplitIT extends TrinoIntegrationTest {
    @ParameterizedTest
    @ValueSource(strings = {"pipes", "crlf"})
    void splitInsideSeparatorKeepsFollowingRecord(String name) throws Exception {
        String separator = name.equals("pipes") ? "||" : "\\r\\n";
        var rows = environment.query("""
                SELECT length(line), substr(line, 1, 4)
                FROM TABLE(s3file.txt.load(path => 's3://mybucket/boundary/%s.txt',
                    record_delimiter => '%s', split_size => '1MB'))
                ORDER BY length(line)
                """.formatted(name, separator));
        assertEquals(List.of(List.of("4", "tail"), List.of("1048575", "xxxx")), rows);
    }

    @ParameterizedTest
    @ValueSource(strings = {"txt", "csv", "json"})
    void utf16BomIsResolvedSeparatelyForEachFile(String format) throws Exception {
        var rows = environment.query("""
                SELECT %s FROM TABLE(s3file.%s.load(
                    path => 's3://mybucket/utf16/*.%s', encoding => 'UTF-16'))
                ORDER BY 1
                """.formatted(format.equals("txt") ? "line" : "value", format, format.equals("json") ? "jsonl" : format));
        assertEquals(List.of(List.of("é"), List.of("é"), List.of("終"), List.of("終")), rows);
    }

    @Test
    void tinySplitsReadEveryTextRecordExactlyOnce() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT count(*), count(DISTINCT split_part(line, '|', 1)),
                       min(CAST(split_part(line, '|', 1) AS bigint)),
                       max(CAST(split_part(line, '|', 1) AS bigint)),
                       sum(CAST(split_part(line, '|', 1) AS bigint))
                FROM TABLE(s3file.txt.load(
                    path => 's3://mybucket/split-data.txt',
                    split_size => '1MB'
                ))
                """);

        assertEquals(List.of(List.of("25000", "25000", "1", "25000", "312512500")), rows);
    }

    @Test
    void tinySplitsReadEveryJsonRecordExactlyOnce() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT count(*), count(DISTINCT id), min(id), max(id), sum(id)
                FROM TABLE(s3file.json.load(
                    path => 's3://mybucket/split-data.jsonl',
                    split_size => '1MB',
                    sample_rows => 1
                ))
                """);

        assertEquals(List.of(List.of("25000", "25000", "1", "25000", "312512500")), rows);
    }

    @Test
    void tinySplitsReadEveryCsvRecordExactlyOnce() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT count(*), count(DISTINCT id), min(CAST(id AS bigint)), max(CAST(id AS bigint)), sum(CAST(id AS bigint))
                FROM TABLE(s3file.csv.load(
                    path => 's3://mybucket/split-data.csv',
                    header => true,
                    multiline => false,
                    split_size => '1MB'
                ))
                """);

        assertEquals(List.of(List.of("25000", "25000", "1", "25000", "312512500")), rows);
    }

    @Test
    void multilineCsvRemainsCorrectWithTinyRequestedSplit() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT id, comment
                FROM TABLE(s3file.csv.load(
                    path => 's3://mybucket/multiline.csv',
                    header => true,
                    multiline => true,
                    split_size => '1MB'
                ))
                ORDER BY CAST(id AS bigint)
                """);

        assertEquals(List.of(
                List.of("1", "hello\nfrom two physical lines"),
                List.of("2", "plain")), rows);
    }
}
