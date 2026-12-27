package marcbp.trino.s3file.json;

import com.fasterxml.jackson.core.JsonGenerationException;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.file.ByteDelimitedRecordReader;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringWriter;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.util.Objects.requireNonNull;

/**
 * Utilities encapsulating JSON-specific parsing and column inference logic.
 */
public final class JsonFormatSupport {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int DEFAULT_SCHEMA_SAMPLE_ROWS = 100;

    private JsonFormatSupport() {
    }

    public static ColumnsMetadata inferColumns(BufferedReader reader, String path) throws IOException {
        return inferColumns(reader, path, DEFAULT_SCHEMA_SAMPLE_ROWS);
    }

    public static ColumnsMetadata inferColumns(BufferedReader reader, String path, int sampleRows) throws IOException {
        return inferColumns(reader, path, sampleRows, true);
    }

    static ColumnsMetadata inferColumns(BufferedReader reader, String path, int sampleRows, boolean failFast) throws IOException {
        if (sampleRows <= 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "SCHEMA_SAMPLE_ROWS must be a positive integer");
        }

        Map<String, ColumnType> columns = new LinkedHashMap<>();
        int sampledRows = 0;
        String line;
        while (sampledRows < sampleRows && (line = reader.readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) {
                continue;
            }
            ObjectNode objectNode;
            try {
                objectNode = parseObject(line, path);
            }
            catch (TrinoException e) {
                if (failFast) {
                    throw e;
                }
                continue;
            }
            objectNode.fieldNames().forEachRemaining(field -> {
                ColumnType observedType = inferColumnType(objectNode.get(field));
                columns.merge(field, observedType, JsonFormatSupport::mergeColumnTypes);
            });
            sampledRows++;
            if (!columns.isEmpty() && sampledRows >= sampleRows) {
                break;
            }
        }
        if (sampledRows == 0) {
            return null;
        }
        if (columns.isEmpty()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "No JSON object found in " + path);
        }

        return new ColumnsMetadata(new ArrayList<>(columns.keySet()), new ArrayList<>(columns.values()), sampledRows);
    }

    public static ObjectNode parseObject(String json, String path) {
        try {
            JsonNode node = OBJECT_MAPPER.readTree(json);
            if (!(node instanceof ObjectNode objectNode)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "JSON row must be an object in " + path);
            }
            return objectNode;
        }
        catch (JsonProcessingException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid JSON content in " + path, e);
        }
    }

    public static Object[] parseRecord(
            ByteDelimitedRecordReader.Record line,
            Charset charset,
            String path,
            Map<String, Integer> columnIndexes,
            JsonTableFunction.JsonSchema schema,
            boolean[] required) {
        try {
            try {
                return parseRecord(line, charset, path, columnIndexes, schema, required, true);
            }
            catch (JsonGenerationException e) {
                // Duplicate keys need the tree model's last-value-wins semantics.
                return parseRecord(line, charset, path, columnIndexes, schema, required, false);
            }
        }
        catch (JsonProcessingException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid JSON content in " + path, e);
        }
        catch (IOException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Failed to read JSON content in " + path, e);
        }
    }

    private static Object[] parseRecord(
            ByteDelimitedRecordReader.Record line,
            Charset charset,
            String path,
            Map<String, Integer> columnIndexes,
            JsonTableFunction.JsonSchema schema,
            boolean[] required,
            boolean streamNested) throws IOException {
        boolean explicit = schema.declared();
        try (JsonParser parser = newParser(line, charset)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "JSON row must be an object in " + path);
            }

            Object[] values = new Object[schema.columns().size()];
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() != JsonToken.FIELD_NAME) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid JSON object in " + path);
                }
                String fieldName = parser.currentName();
                JsonToken valueToken = parser.nextToken();
                Integer index = columnIndexes.get(fieldName);
                if (index == null && !explicit) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unexpected JSON field '" + fieldName + "' in " + path);
                }
                if (index == null || !required[index]) {
                    parser.skipChildren();
                    continue;
                }
                ColumnType type = explicit ? ColumnType.VARCHAR : schema.columnTypes().get(index);
                Object value = streamNested && type == ColumnType.VARCHAR && valueToken != null && valueToken.isStructStart()
                        ? copyStructure(parser)
                        : type.read(parser, valueToken);
                if (value == null && valueToken != JsonToken.VALUE_NULL) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT,
                            "Incompatible JSON type for field '" + fieldName + "' in " + path + ": expected " + type);
                }
                values[index] = value;
                if (valueToken != null && valueToken.isStructStart()) {
                    parser.skipChildren();
                }
            }
            if (parser.nextToken() != null) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid JSON content in " + path);
            }
            return values;
        }
    }

    private static String copyStructure(JsonParser parser) throws IOException {
        var output = new StringWriter();
        try (var generator = OBJECT_MAPPER.getFactory().createGenerator(output)) {
            generator.enable(JsonGenerator.Feature.STRICT_DUPLICATE_DETECTION);
            generator.copyCurrentStructure(parser);
        }
        return output.toString();
    }

    private static JsonParser newParser(ByteDelimitedRecordReader.Record line, Charset charset) throws IOException {
        if (StandardCharsets.UTF_8.equals(charset)) {
            return OBJECT_MAPPER.getFactory().createParser(line.buffer(), line.offset(), line.length());
        }
        return OBJECT_MAPPER.getFactory().createParser(line.value(charset));
    }

    private static ColumnType inferColumnType(JsonNode node) {
        if (node == null || node.isNull()) {
            return ColumnType.VARCHAR;
        }
        if (node.isBoolean()) {
            return ColumnType.BOOLEAN;
        }
        if (node.isIntegralNumber() && node.canConvertToLong()) {
            return ColumnType.BIGINT;
        }
        if (node.isNumber()) {
            return ColumnType.DOUBLE;
        }
        if (node.isContainerNode()) {
            return ColumnType.VARCHAR;
        }
        return ColumnType.VARCHAR;
    }

    private static ColumnType mergeColumnTypes(ColumnType existing, ColumnType observed) {
        if (existing == observed) {
            return existing;
        }
        if (existing == ColumnType.VARCHAR || observed == ColumnType.VARCHAR) {
            return ColumnType.VARCHAR;
        }
        if ((existing == ColumnType.BIGINT && observed == ColumnType.DOUBLE) || (existing == ColumnType.DOUBLE && observed == ColumnType.BIGINT)) {
            return ColumnType.DOUBLE;
        }
        return ColumnType.VARCHAR;
    }

    public record ColumnsMetadata(List<String> names, List<ColumnType> types, int sampledRows) {
        public ColumnsMetadata {
            names = List.copyOf(requireNonNull(names, "names is null"));
            types = List.copyOf(requireNonNull(types, "types is null"));
            if (names.size() != types.size()) {
                throw new IllegalArgumentException("Column names and types must have the same size");
            }
            if (sampledRows < 0) {
                throw new IllegalArgumentException("sampledRows must be >= 0");
            }
        }
    }

    public enum ColumnType {
        BOOLEAN(BooleanType.BOOLEAN) {
            @Override
            Object read(JsonParser parser, JsonToken token) {
                if (token == JsonToken.VALUE_TRUE) {
                    return true;
                }
                if (token == JsonToken.VALUE_FALSE) {
                    return false;
                }
                return null;
            }

            @Override
            void writeValue(BlockBuilder blockBuilder, Object value) {
                if (!(value instanceof Boolean booleanValue)) {
                    blockBuilder.appendNull();
                    return;
                }
                ((BooleanType) type).writeBoolean(blockBuilder, booleanValue);
            }
        },
        BIGINT(BigintType.BIGINT) {
            @Override
            Object read(JsonParser parser, JsonToken token) throws IOException {
                if (token == null || !token.isNumeric()) {
                    return null;
                }
                return switch (parser.getNumberType()) {
                    case INT, LONG -> parser.getLongValue();
                    default -> null;
                };
            }

            @Override
            void writeValue(BlockBuilder blockBuilder, Object value) {
                if (!(value instanceof Long longValue)) {
                    blockBuilder.appendNull();
                    return;
                }
                ((BigintType) type).writeLong(blockBuilder, longValue);
            }
        },
        DOUBLE(DoubleType.DOUBLE) {
            @Override
            Object read(JsonParser parser, JsonToken token) throws IOException {
                if (token == null || !token.isNumeric()) {
                    return null;
                }
                return parser.getDoubleValue();
            }

            @Override
            void writeValue(BlockBuilder blockBuilder, Object value) {
                if (!(value instanceof Double doubleValue)) {
                    blockBuilder.appendNull();
                    return;
                }
                ((DoubleType) type).writeDouble(blockBuilder, doubleValue);
            }
        },
        VARCHAR(VarcharType.createUnboundedVarcharType()) {
            @Override
            Object read(JsonParser parser, JsonToken token) throws IOException {
                if (token == null || token == JsonToken.VALUE_NULL) {
                    return null;
                }
                if (token == JsonToken.VALUE_STRING) {
                    return parser.getText();
                }
                if (token.isStructStart()) {
                    return OBJECT_MAPPER.readTree(parser).toString();
                }
                return parser.getText();
            }

            @Override
            void writeValue(BlockBuilder blockBuilder, Object value) {
                if (!(value instanceof String text)) {
                    blockBuilder.appendNull();
                    return;
                }
                ((VarcharType) type).writeSlice(blockBuilder, Slices.utf8Slice(text));
            }
        };

        protected final Type type;

        ColumnType(Type type) {
            this.type = type;
        }

        Type trinoType() {
            return type;
        }

        abstract Object read(JsonParser parser, JsonToken token) throws IOException;

        abstract void writeValue(BlockBuilder blockBuilder, Object value);
    }

}
