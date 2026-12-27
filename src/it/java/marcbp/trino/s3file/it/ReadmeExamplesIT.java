package marcbp.trino.s3file.it;

import marcbp.trino.s3file.file.CompressedTestData;
import marcbp.trino.s3file.file.Compression;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReadmeExamplesIT {
    private static TrinoIntegrationEnvironment environment;

    @BeforeAll
    static void setUp() throws Exception {
        environment = TrinoIntegrationEnvironment.create();
        environment.awaitReadiness();
        environment.seedSampleData();
    }

    @AfterAll
    static void tearDown() {
        if (environment != null) {
            environment.close();
        }
    }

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
    void parquetReadsLogicalTypesAndUnsignedLimits() throws Exception {
        String from = " FROM TABLE(s3file.parquet.load(path => 's3://mybucket/typed-parquet/types.parquet'))";
        assertEquals(List.of(List.of("255", "65535", "4294967295", "18446744073709551615", "-1.5")),
                environment.query("SELECT u8, u16, u32, u64, half" + from + " WHERE u32 > 2147483647"));
        assertEquals(List.of(List.of("00010203-0405-0607-0809-0a0b0c0d0e0f", "42", "00:00:12.345",
                        "00:00:12.345678", "00:00:12.345678901")),
                environment.query("SELECT CAST(uid AS VARCHAR), json_extract_scalar(doc, '$.id'), "
                        + "CAST(tm AS VARCHAR), CAST(tu AS VARCHAR), CAST(tn AS VARCHAR)" + from + " WHERE uid IS NOT NULL"));
    }

    @Test
    void parquetPreservesNestedNullsAndUnsignedValues() throws Exception {
        assertEquals(List.of(List.of("ok", "18446744073709551615", "true", "4294967295", "42", "true"),
                        Arrays.asList(null, null, "true", null, null, "true")),
                environment.query("""
                        SELECT nested.label, nested.numbers[1], nested.numbers[2] IS NULL,
                               nested.attrs['hi'], items[1].n, items[2] IS NULL
                        FROM TABLE(s3file.parquet.load(path => 's3://mybucket/typed-parquet/types.parquet'))
                        ORDER BY 1 NULLS LAST
                        """));
    }

    @Test
    void parquetReadsVariant() throws Exception {
        assertEquals(List.of(List.of("42")), environment.query("""
                SELECT CAST(v AS INTEGER) FROM TABLE(s3file.parquet.load(path => 's3://mybucket/typed-parquet/variant.parquet'))
                """));
    }

    @ParameterizedTest
    @ValueSource(strings = {"shredded:v", "precision:wide"})
    void parquetSkipsUnsupportedFieldsUntilProjected(String fixture) throws Exception {
        String[] parts = fixture.split(":");
        String from = " FROM TABLE(s3file.parquet.load(path => 's3://mybucket/typed-parquet/" + parts[0] + ".parquet'))";
        assertEquals(List.of(List.of("1")), environment.query("SELECT id" + from));
        var error = assertThrows(AssertionError.class, () -> environment.query("SELECT " + parts[1] + from));
        assertTrue(error.getMessage().contains("Unsupported Parquet type"), error.getMessage());
    }

    @Test
    void parquetRejectsInconsistentSchemasAndPathCollisions() {
        var mismatch = assertThrows(AssertionError.class, () -> environment.query("""
                SELECT count(*) FROM TABLE(s3file.parquet.load(path => 's3://mybucket/mixed-parquet/*.parquet'))
                """));
        assertTrue(mismatch.getMessage().contains("Inconsistent Parquet schema"), mismatch.getMessage());
        var collision = assertThrows(AssertionError.class, () -> environment.query("""
                SELECT * FROM TABLE(s3file.parquet.load(path => 's3://mybucket/parquet/snappy.parquet', path_column => 'ID'))
                """));
        assertTrue(collision.getMessage().contains("Duplicate Parquet column"), collision.getMessage());
    }

    @Test
    void parquetProjectsTypedColumnsAndCountsRowsAcrossCodecs() throws Exception {
        String from = " FROM TABLE(s3file.parquet.load(path => 's3://mybucket/parquet/*.parquet', path_column => 'source'))";
        assertEquals(List.of(List.of("9")), environment.query("SELECT count(*)" + from));
        assertEquals(List.of(List.of("3", "6", "18")), environment.query(
                "SELECT count(DISTINCT source), count(*) - count(label), sum(id)" + from));
        assertEquals(List.of(List.of("été", "12.50", "2026-01-02", "2026-01-02 12:34:56.000000")),
                environment.query("SELECT DISTINCT label, amount, day_col, CAST(ts AS VARCHAR)" + from + " WHERE id = 1"));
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

    @Test
    void listBucketsMatchesReadmeStyle() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT path, bucket
                FROM TABLE(s3file.list.buckets())
                ORDER BY bucket
                """);

        assertTrue(rows.contains(List.of("s3://mybucket", "mybucket")));
    }

    @Test
    void listObjectsMatchesReadmeStyle() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT path, bucket, key, name, parent, size, etag, type
                FROM TABLE(
                    s3file.list.objects(
                        path => 's3://mybucket'
                    )
                )
                ORDER BY key
                """);

        assertTrue(rows.size() >= 4, "expected at least the README example rows");
        assertHasObjectRow(rows, "s3://mybucket/data.csv", "mybucket", "data.csv", "data.csv", "", "object");
        assertHasObjectRow(rows, "s3://mybucket/data.jsonl", "mybucket", "data.jsonl", "data.jsonl", "", "object");
        assertHasObjectRow(rows, "s3://mybucket/data.txt", "mybucket", "data.txt", "data.txt", "", "object");
        assertHasObjectRow(rows, "s3://mybucket/data.xml", "mybucket", "data.xml", "data.xml", "", "object");
    }

    @Test
    void loadJsonMatchesReadmeExample() throws Exception {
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
    void loadXmlMatchesReadmeExample() throws Exception {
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
    void loadCsvMatchesReadmeExample() throws Exception {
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
    void loadTxtMatchesReadmeExample() throws Exception {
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

    @Test
    void jsonProjectionPreservesColumnOrderAndFilter() throws Exception {
        assertEquals(List.of(List.of("Moïse", "67")), environment.query("""
                SELECT nickname, age
                FROM TABLE(s3file.json.load(path => 's3://mybucket/data.jsonl'))
                WHERE age > 50
                """));
    }

    @Test
    void nonRecursiveListingReturnsImmediateObjectsAndPrefixes() throws Exception {
        assertEquals(List.of(
                List.of("listing/direct.txt", "object"),
                List.of("listing/nested/", "prefix")), environment.query("""
                SELECT key, type
                FROM TABLE(s3file.list.objects(
                    path => 's3://mybucket/listing/',
                    mode => 'directory'
                ))
                ORDER BY key
                """));
        assertEquals(List.of(List.of("listing/direct.txt")), environment.query("""
                SELECT key FROM TABLE(s3file.list.objects(path => 's3://mybucket/listing/', mode => 'objects'))
                """));
        assertEquals(List.of(List.of("listing/direct.txt"), List.of("listing/nested/child.txt")), environment.query("""
                SELECT key FROM TABLE(s3file.list.objects(path => 's3://mybucket/listing/**/*.txt')) ORDER BY key
                """));
        assertEquals(List.of(List.of("0")), environment.query("""
                SELECT count(*) FROM TABLE(s3file.list.objects(
                    path => 's3://mybucket/listing/missing/'
                ))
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

    @ParameterizedTest
    @ValueSource(strings = {"txt", "csv", "json"})
    void globKeepsMultipleSplitsPerObjectAndProvenance(String format) throws Exception {
        String extension = format.equals("json") ? "jsonl" : format;
        String id = format.equals("txt") ? "CAST(split_part(line, '|', 1) AS bigint)" : "CAST(id AS bigint)";
        var rows = environment.query("SELECT _path, count(*), count(DISTINCT " + id + "), sum(" + id + ") "
                + "FROM TABLE(s3file." + format + ".load(path => 's3://mybucket/multi/**/*." + extension
                + "', split_size => '1MB')) GROUP BY 1 ORDER BY 1");
        assertEquals(List.of(
                List.of("s3://mybucket/multi/a." + extension, "25000", "25000", "312512500"),
                List.of("s3://mybucket/multi/nested/b." + extension, "25000", "25000", "312512500")), rows);
    }

    @Test
    void schemaComesFromFirstNonEmptyFileAndMissingValuesAreNull() throws Exception {
        assertEquals(List.of(List.of("1", "yes"), Arrays.asList("2", null)), environment.query("""
                SELECT id, optional FROM TABLE(s3file.json.load(
                    path => 's3://mybucket/schema/*.jsonl', path_column => ''
                )) ORDER BY id
                """));
        assertEquals(List.of(List.of("s3://mybucket/schema/01-reference.jsonl"),
                List.of("s3://mybucket/schema/02-missing.jsonl")), environment.query("""
                SELECT source FROM TABLE(s3file.json.load(
                    path => 's3://mybucket/schema/*.jsonl', path_column => 'source'
                )) ORDER BY source
                """));
    }

    @Test
    void globSupportsMultilineCsvAndXmlWithMissingFields() throws Exception {
        assertEquals(List.of(List.of("1", "hello\nworld"), List.of("2", "plain")), environment.query("""
                SELECT id, comment FROM TABLE(s3file.csv.load(
                    path => 's3://mybucket/multi-line/*.csv', multiline => true
                )) ORDER BY id
                """));
        assertEquals(List.of(List.of("1", "one"), Arrays.asList("2", null)), environment.query("""
                SELECT "@id", name FROM TABLE(s3file.xml.load(
                    path => 's3://mybucket/xml-multi/*.xml'
                )) ORDER BY "@id"
                """));
    }

    @ParameterizedTest
    @ValueSource(strings = {"json:bad-type:jsonl", "json:bad-field:jsonl", "csv:bad-header:csv", "csv:bad-width:csv", "xml:bad-xml:xml"})
    void countRejectsIncompatibleFilesWithoutProjection(String scenario) {
        String[] parts = scenario.split(":");
        AssertionError error = assertThrows(AssertionError.class, () -> environment.query(
                "SELECT count(*) FROM TABLE(s3file." + parts[0] + ".load(path => 's3://mybucket/"
                        + parts[1] + "/*." + parts[2] + "'" + "))"));
        assertTrue(error.getMessage().contains("schema") || error.getMessage().contains("JSON")
                || error.getMessage().contains("XML"), error.getMessage());
    }

    @Test
    void emptyGlobAndPathColumnCollisionFailClearly() {
        for (String arguments : List.of("path => 's3://mybucket/no-matches/*.txt'",
                "path => 's3://mybucket/multi/*.txt', path_column => 'line'")) {
            AssertionError error = assertThrows(AssertionError.class, () -> environment.query(
                    "SELECT * FROM TABLE(s3file.txt.load(" + arguments + "))"));
            assertTrue(error.getMessage().contains("INVALID_FUNCTION_ARGUMENT"), error.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"txt", "csv", "json", "xml"})
    void literalKeysCanBeReadByDisablingGlobOrEscaping(String format) throws Exception {
        String extension = format.equals("json") ? "jsonl" : format;
        String column = format.equals("txt") ? "line" : "value";
        String query = "SELECT " + column + " FROM TABLE(s3file." + format + ".load(path => 's3://mybucket/escaped/";
        assertEquals(List.of(List.of("literal")), environment.query(
                query + "file[2026]*?." + extension + "', glob => false))"));
        assertEquals(List.of(List.of("literal")), environment.query(
                query + "file\\[2026\\]\\*\\?." + extension + "'))"));
        assertEquals(List.of(List.of("neighbor")), environment.query(
                query + "file[2026]*?." + extension + "', glob => true))"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"txt", "json", "csv", "xml"})
    void gzipGlobReadsEveryFileAndPreservesItsPath(String format) throws Exception {
        String extension = format.equals("json") ? "jsonl" : format;
        String id = format.equals("txt") ? "CAST(split_part(line, '|', 1) AS bigint)" : "CAST(id AS bigint)";
        String splitSize = format.equals("xml") ? "" : ", split_size => '1MB'";
        var rows = environment.query("SELECT _path, count(*), count(DISTINCT " + id + "), sum(" + id + ") "
                + "FROM TABLE(s3file." + format + ".load(path => 's3://mybucket/gzip/" + format + "/*." + extension
                + ".gz'" + splitSize + ")) GROUP BY 1 ORDER BY 1");
        assertEquals(IntStream.range(0, 24).mapToObj(part -> List.of(
                "s3://mybucket/gzip/" + format + "/part-%02d.".formatted(part) + extension + ".gz",
                "25000", "25000", "312512500")).toList(), rows);
    }

    @ParameterizedTest
    @ValueSource(strings = {"txt", "json", "csv", "xml"})
    void compressionAutoMixedFilesAndExplicitModes(String format) throws Exception {
        String expression = format.equals("txt") ? "line" : "value";
        assertEquals(List.of(List.of("2")), environment.query("SELECT count(*) FROM TABLE(s3file." + format
                + ".load(path => 's3://mybucket/gzip/mixed/" + format + "/*'))"));
        for (String mode : List.of("gzip", "none")) {
            String suffix = mode.equals("gzip") ? "forced/" + format + "/payload" : "plain/" + format + "/literal.gz";
            String expected = format.equals("txt") ? "1|été" : "été";
            assertEquals(List.of(List.of(expected)), environment.query("SELECT " + expression + " FROM TABLE(s3file."
                    + format + ".load(path => 's3://mybucket/gzip/" + suffix + "', compression => '" + mode + "'))"));
        }
    }

    @Test
    void gzipMultilineCsvStillStreamsLogicalRecords() throws Exception {
        assertEquals(List.of(List.of("1", "hello\nworld"), List.of("2", "plain")), environment.query("""
                SELECT id, comment FROM TABLE(s3file.csv.load(
                    path => 's3://mybucket/gzip/multiline.csv.gz', multiline => true)) ORDER BY id
                """));
    }

    @ParameterizedTest
    @ValueSource(strings = {"truncated", "crc", "header"})
    void invalidGzipFailsWithTheObjectPath(String kind) {
        String path = "s3://mybucket/gzip/errors/" + kind + ".gz";
        var error = assertThrows(AssertionError.class, () -> environment.query(
                "SELECT count(*) FROM TABLE(s3file.txt.load(path => '" + path + "'))"));
        assertTrue(error.getMessage().contains("INVALID_FUNCTION_ARGUMENT"), error.getMessage());
        assertTrue(error.getMessage().contains(path), error.getMessage());
    }

    static Stream<Arguments> codecsAndFormats() {
        return Arrays.stream(Compression.values()).filter(codec -> codec != Compression.NONE)
                .flatMap(codec -> Stream.of("txt", "csv", "json", "xml").map(format -> Arguments.of(codec, format)));
    }

    @ParameterizedTest
    @MethodSource("codecsAndFormats")
    void streamCodecsReadMultipleFilesWithAutoAndExplicitModes(Compression codec, String format) throws Exception {
        String prefix = "s3://mybucket/codecs/" + format + "/" + codec.name().toLowerCase(Locale.ROOT) + "/";
        String value = format.equals("txt") ? "line" : "value";
        String splitSize = format.equals("xml") ? "" : ", split_size => '1MB'";
        var rows = environment.query("SELECT _path, count(*), count(DISTINCT " + value + ") FROM TABLE(s3file."
                + format + ".load(path => '" + prefix + "part-*." + TrinoIntegrationEnvironment.compressionExtension(codec)
                + "'" + splitSize + ")) GROUP BY 1 ORDER BY 1");
        String count = Integer.toString(CompressedTestData.ROWS);
        assertEquals(List.of(List.of(prefix + "part-01." + TrinoIntegrationEnvironment.compressionExtension(codec), count, count),
                List.of(prefix + "part-02." + TrinoIntegrationEnvironment.compressionExtension(codec), count, count)), rows);
        String mode = codec.name().toLowerCase(Locale.ROOT).replace('_', '-');
        assertEquals(List.of(List.of(count)), environment.query("SELECT count(*) FROM TABLE(s3file." + format
                + ".load(path => '" + prefix + "extensionless', compression => '" + mode + "'))"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"txt", "csv", "json", "xml"})
    void aGlobCanMixAllCompressionAlgorithms(String format) throws Exception {
        assertEquals(List.of(List.of(Integer.toString(2 * 5 * CompressedTestData.ROWS), "10")), environment.query(
                "SELECT count(*), count(DISTINCT _path) FROM TABLE(s3file." + format
                        + ".load(path => 's3://mybucket/codecs/" + format + "/*/part-*'))"));
    }

    private static void assertHasObjectRow(List<List<String>> rows, String path, String bucket, String key, String name, String parent, String type) {
        boolean match = rows.stream().anyMatch(row ->
                path.equals(row.get(0))
                        && bucket.equals(row.get(1))
                        && key.equals(row.get(2))
                        && name.equals(row.get(3))
                        && parent.equals(row.get(4))
                        && Long.parseLong(row.get(5)) > 0
                        && row.get(6) != null
                        && !row.get(6).isBlank()
                        && type.equals(row.get(7)));
        assertTrue(match, () -> "missing row for " + path);
    }
}
