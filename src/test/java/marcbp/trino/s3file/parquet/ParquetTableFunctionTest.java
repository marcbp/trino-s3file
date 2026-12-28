package marcbp.trino.s3file.parquet;

import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.Compression;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.S3ObjectRef;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;

import static io.trino.spi.type.BigintType.BIGINT;
import static marcbp.trino.s3file.file.SplitPlannerTest.collectSplits;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ParquetTableFunctionTest {
    @Test
    void infersLegacyAnnotationsAndRepeatedFields() {
        var schema = MessageTypeParser.parseMessageType("""
                message legacy {
                    optional binary category (ENUM);
                    optional binary document (BSON);
                    optional fixed_len_byte_array(12) duration (INTERVAL);
                    repeated int64 numbers;
                    optional group names (LIST) {
                        repeated binary name (UTF8);
                    }
                }
                """);
        var types = new ParquetTypes(mock(TypeManager.class));
        assertEquals(List.of(VarcharType.VARCHAR, VarbinaryType.VARBINARY, VarbinaryType.VARBINARY,
                new ArrayType(BIGINT), new ArrayType(VarcharType.VARCHAR)), types.outputTypes(schema));
    }

    @Test
    void splitsOwnWholeRowGroupsAndFilterUsingFooterStatistics() throws IOException {
        // DuckDB range(4096), columns i and i + 100, two 2048-row groups.
        byte[] file;
        try (var input = getClass().getResourceAsStream("/parquet/groups.parquet")) {
            file = input.readAllBytes();
        }
        var session = mock(ConnectorSession.class);
        var clients = mock(S3ClientBuilder.class);
        var client = mock(S3ClientBuilder.SessionClient.class);
        when(clients.forSession(session)).thenReturn(client);
        var object = new S3ObjectRef("s3://bucket/groups.parquet", file.length, "etag", "v1", Compression.NONE);
        when(client.openStream(eq(object.path()), anyLong(), anyLong(), eq(object.versionIdRef()), eq(object.eTagRef())))
                .thenAnswer(call -> {
                    int start = Math.toIntExact(call.<Long>getArgument(1));
                    int end = Math.toIntExact(call.<Long>getArgument(2));
                    return new ByteArrayInputStream(file, start, end - start);
                });
        var function = new ParquetTableFunction(mock(TypeManager.class), clients, 8192, PageSettings.DEFAULT);
        var handle = new ParquetTableFunction.Handle(List.of("id", "value"), List.of(BIGINT, BIGINT), 2,
                TupleDomain.all(), new FileSelection(List.of(object), ""), 8192);
        var filtered = handle.withPredicate(TupleDomain.withColumnDomains(Map.of(0, Domain.singleValue(BIGINT, 3000L))));
        int rows = 0;
        int selected = 0;
        for (var split : collectSplits(handle.createSplits())) {
            try (var source = function.createPageSource(session, handle, split, List.of())) {
                while (!source.isFinished()) {
                    var page = source.getNextSourcePage();
                    if (page != null) {
                        rows += page.getPositionCount();
                    }
                }
            }
            try (var source = function.createPageSource(session, filtered, split, List.of(new S3FileColumnHandle("id", 0)))) {
                while (!source.isFinished()) {
                    var page = source.getNextSourcePage();
                    if (page != null) {
                        for (int i = 0; i < page.getPositionCount(); i++) {
                            assertEquals(2048L + selected++, BIGINT.getLong(page.getBlock(0), i));
                        }
                    }
                }
            }
        }
        assertEquals(4096, rows);
        assertEquals(2048, selected);
    }
}
