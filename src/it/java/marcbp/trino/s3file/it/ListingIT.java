package marcbp.trino.s3file.it;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ListingIT extends TrinoIntegrationTest {
    @Test
    void listsBucketPathsAndNames() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT path, bucket
                FROM TABLE(s3file.list.buckets())
                ORDER BY bucket
                """);

        assertTrue(rows.contains(List.of("s3://mybucket", "mybucket")));
    }

    @Test
    void listsObjectMetadata() throws Exception {
        List<List<String>> rows = environment.query("""
                SELECT path, bucket, key, name, parent, size, etag, type
                FROM TABLE(
                    s3file.list.objects(
                        path => 's3://mybucket'
                    )
                )
                ORDER BY key
                """);

        assertTrue(rows.size() >= 4, "expected at least four objects");
        assertHasObjectRow(rows, "s3://mybucket/data.csv", "mybucket", "data.csv", "data.csv", "", "object");
        assertHasObjectRow(rows, "s3://mybucket/data.jsonl", "mybucket", "data.jsonl", "data.jsonl", "", "object");
        assertHasObjectRow(rows, "s3://mybucket/data.txt", "mybucket", "data.txt", "data.txt", "", "object");
        assertHasObjectRow(rows, "s3://mybucket/data.xml", "mybucket", "data.xml", "data.xml", "", "object");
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
