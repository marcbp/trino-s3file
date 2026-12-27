package marcbp.trino.s3file.csv;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.StringReader;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Unit tests for the CSV format support utilities.
 */
class CsvFormatSupportTest {

    @Test
    void autoDelimiterIgnoresQuotedSeparatorsAndRewindsTheReader() throws Exception {
        for (String separator : List.of(";", ",", "\t", "|")) {
            String line = "\"a,,,;;;|||\"" + separator + "b";
            var reader = new BufferedReader(new StringReader(line));
            assertEquals(separator.charAt(0), CsvFormatSupport.detectDelimiter(reader));
            assertEquals(line, reader.readLine());
        }
    }

    @Test
    void inferColumnNamesWithHeader() {
        BufferedReader reader = new BufferedReader(new StringReader(" first ; second ; third \n"));

        List<String> columns = CsvFormatSupport.inferColumnNames(reader, "test.csv", ';', true, false);

        assertEquals(List.of("first", "second", "third"), columns);
    }

    @Test
    void inferColumnNamesWithoutHeaderGeneratesDefaults() {
        BufferedReader reader = new BufferedReader(new StringReader("value1;value2;value3\n"));

        List<String> columns = CsvFormatSupport.inferColumnNames(reader, "test.csv", ';', false, false);

        assertEquals(List.of("column_1", "column_2", "column_3"), columns);
    }

}
