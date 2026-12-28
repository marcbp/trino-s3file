package marcbp.trino.s3file.it;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParquetIT extends TrinoIntegrationTest {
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
}
