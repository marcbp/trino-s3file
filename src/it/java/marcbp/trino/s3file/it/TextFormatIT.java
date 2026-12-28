package marcbp.trino.s3file.it;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TextFormatIT extends TrinoIntegrationTest {
    @Test
    void csvAutoDetectsTheDelimiterWithAndWithoutDeclaredColumns() throws Exception {
        String from = " FROM TABLE(s3file.csv.load(path => 's3://mybucket/auto/pipe.csv', delimiter => 'auto'";
        assertEquals(List.of(List.of("Alice")), environment.query("SELECT name" + from + "))"));
        assertEquals(List.of(List.of("0")), environment.query("""
                SELECT count(*) FROM TABLE(s3file.csv.load(path => 's3://mybucket/schema/00-empty.jsonl',
                        columns => DESCRIPTOR(id BIGINT), delimiter => 'auto'))
                """));
        assertEquals(List.of(List.of("2")), environment.query("SELECT id + 1" + from
                + ", columns => DESCRIPTOR(id BIGINT, name VARCHAR)))"));
    }

    @Test
    void infersJsonColumnsFromSample() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT *
                FROM TABLE(
                    s3file.json.load(
                        path => 's3://mybucket/data.jsonl',
                        sample_rows => 100
                    )
                )
                ORDER BY CAST(id AS bigint)
                """);

        assertEquals(List.of(
                Arrays.asList("1", "André", "Merlaux", "25", "active", null),
                Arrays.asList("2", "Roger", "Moulinier", "46", "active", null),
                Arrays.asList("3", "Jacky", "Jacquard", "44", "active", null),
                Arrays.asList("4", "Jean-René", "Calot", "47", "active", null),
                Arrays.asList("5", "Georges", "Préjean", "67", "inactive", "Moïse")
        ), rows);
    }

    @Test
    void readsXmlAttributesAndElements() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT "@id", firstname, lastname, age, status, nickname
                FROM TABLE(
                    s3file.xml.load(
                        path => 's3://mybucket/data.xml',
                        row_element => 'employee',
                        empty_as_null => true,
                        encoding => 'UTF-8'
                    )
                )
                ORDER BY CAST("@id" AS bigint)
                """);

        assertEquals(List.of(
                Arrays.asList("1", "André", "Merlaux", "25", "active", null),
                Arrays.asList("2", "Roger", "Moulinier", "46", "active", null),
                Arrays.asList("3", "Jacky", "Jacquard", "44", "active", null),
                Arrays.asList("4", "Jean-René", "Calot", "47", "active", null),
                Arrays.asList("5", "Georges", "Préjean", "67", "inactive", "Moïse")
        ), rows);
    }

    @Test
    void readsCsvUsingHeader() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT *
                FROM TABLE(
                    s3file.csv.load(
                        path => 's3://mybucket/data.csv',
                        delimiter => ';',
                        header => true,
                        encoding => 'UTF-8'
                    )
                )
                ORDER BY CAST(id AS bigint)
                """);

        assertEquals(List.of(
                Arrays.asList("1", "André", "Merlaux", "", "25", "active"),
                Arrays.asList("2", "Roger", "Moulinier", "", "46", "active"),
                Arrays.asList("3", "Jacky", "Jacquard", "", "44", "active"),
                Arrays.asList("4", "Jean-René", "Calot", "", "47", "active"),
                Arrays.asList("5", "Georges", "Préjean", "Moïse", "67", "inactive")
        ), rows);
    }

    @Test
    void parsesTextLinesWithSql() throws Exception {
        List<List<String>> rows = environment.query("""
                WITH parsed AS (
                    SELECT split_to_map(line, ' ', '=') AS fields
                    FROM TABLE(
                        s3file.txt.load(
                            path => 's3://mybucket/data.txt',
                            record_delimiter => '\\n',
                            encoding => 'UTF-8'
                        )
                    )
                )
                SELECT
                    CAST(element_at(fields, 'id') AS bigint) AS id,
                    element_at(fields, 'firstname') AS firstname,
                    UPPER(element_at(fields, 'lastname')) AS lastname,
                    CAST(element_at(fields, 'age') AS bigint) AS age,
                    element_at(fields, 'nickname') AS nickname,
                    element_at(fields, 'status') AS status
                FROM parsed
                ORDER BY id
                """);

        assertEquals(List.of(
                Arrays.asList("1", "André", "MERLAUX", "25", null, "active"),
                Arrays.asList("2", "Roger", "MOULINIER", "46", null, "active"),
                Arrays.asList("3", "Jacky", "JACQUARD", "44", null, "active"),
                Arrays.asList("4", "Jean-René", "CALOT", "47", null, "active"),
                Arrays.asList("5", "Georges", "PRÉJEAN", "67", "Moïse", "inactive")
        ), rows);
    }

    @Test
    void jsonProjectionPreservesColumnOrderAndFilter() throws Exception {
        assertEquals(List.of(List.of("Moïse", "67")), environment.query("""
                SELECT nickname, age
                FROM TABLE(s3file.json.load(path => 's3://mybucket/data.jsonl'))
                WHERE age > 50
                """));
    }
}
