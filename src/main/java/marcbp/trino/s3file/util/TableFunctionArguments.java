package marcbp.trino.s3file.util;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.ArgumentSpecification;
import io.trino.spi.function.table.DescriptorArgumentSpecification;
import io.trino.spi.function.table.ScalarArgument;
import io.trino.spi.function.table.ScalarArgumentSpecification;
import io.airlift.units.DataSize;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.VarcharType;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

/**
 * Shared helper for common S3-backed table function arguments.
 */
public final class TableFunctionArguments {
    public static final String PATH_ARGUMENT = "PATH";
    public static final String ENCODING_ARGUMENT = "ENCODING";
    public static final String SPLIT_SIZE_ARGUMENT = "SPLIT_SIZE";

    private TableFunctionArguments() {}

    public static List<ArgumentSpecification> fileArguments(ArgumentSpecification... formatArguments) {
        var arguments = new ArrayList<ArgumentSpecification>(List.of(
                pathArgumentSpecification(),
                ScalarArgumentSpecification.builder().name("PATH_COLUMN").type(VarcharType.VARCHAR).defaultValue(null).build(),
                ScalarArgumentSpecification.builder().name("GLOB").type(BooleanType.BOOLEAN).defaultValue(true).build(),
                ScalarArgumentSpecification.builder().name("COMPRESSION").type(VarcharType.VARCHAR).defaultValue(Slices.utf8Slice("auto")).build()));
        arguments.addAll(List.of(formatArguments));
        return List.copyOf(arguments);
    }

    public static ScalarArgumentSpecification onErrorArgumentSpecification() {
        return ScalarArgumentSpecification.builder().name("ON_ERROR").type(VarcharType.VARCHAR)
                .defaultValue(Slices.utf8Slice("fail")).build();
    }

    public static DescriptorArgumentSpecification columnsArgumentSpecification() {
        return DescriptorArgumentSpecification.builder().name("COLUMNS").defaultValue(null).build();
    }

    public static boolean globEnabled(Map<String, Argument> arguments) {
        return optionalBoolean(arguments, "GLOB", true);
    }

    public static String resolvePathColumn(Map<String, Argument> arguments, boolean glob) {
        ScalarArgument argument = scalarArgument(arguments, "PATH_COLUMN");
        if (argument == null || argument.getValue() == null) {
            return glob ? "_path" : "";
        }
        String column = stringValue(argument, "PATH_COLUMN");
        if (!column.isEmpty() && column.isBlank()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "PATH_COLUMN cannot be blank; use '' to disable it");
        }
        return column;
    }

    public static ScalarArgumentSpecification pathArgumentSpecification() {
        return ScalarArgumentSpecification.builder()
                .name(PATH_ARGUMENT)
                .type(VarcharType.VARCHAR)
                .build();
    }

    public static ScalarArgumentSpecification encodingArgumentSpecification() {
        return ScalarArgumentSpecification.builder()
                .name(ENCODING_ARGUMENT)
                .type(VarcharType.VARCHAR)
                .defaultValue(Slices.utf8Slice(StandardCharsets.UTF_8.name()))
                .build();
    }

    public static ScalarArgumentSpecification splitSizeArgumentSpecification() {
        return ScalarArgumentSpecification.builder()
                .name(SPLIT_SIZE_ARGUMENT)
                .type(VarcharType.VARCHAR)
                .defaultValue(null)
                .build();
    }

    public static String requirePath(Map<String, Argument> arguments) {
        String s3Path = requireString(arguments, PATH_ARGUMENT);
        if (s3Path.isBlank()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "PATH cannot be blank");
        }
        return s3Path;
    }

    public static String requireString(Map<String, Argument> arguments, String name) {
        ScalarArgument argument = scalarArgument(arguments, name);
        if (argument == null) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Argument " + name + " is required");
        }
        return stringValue(argument, name);
    }

    public static String optionalString(Map<String, Argument> arguments, String name, String defaultValue) {
        ScalarArgument argument = scalarArgument(arguments, name);
        if (argument == null) {
            return defaultValue;
        }
        return stringValue(argument, name);
    }

    public static boolean optionalBoolean(Map<String, Argument> arguments, String name, boolean defaultValue) {
        ScalarArgument argument = scalarArgument(arguments, name);
        if (argument == null) {
            return defaultValue;
        }
        if (argument.getValue() instanceof Boolean value) {
            return value;
        }
        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, name + " must be true or false");
    }

    public static ScalarArgument scalarArgument(Map<String, Argument> arguments, String name) {
        Argument argument = arguments.get(name);
        if (argument == null) {
            return null;
        }
        if (!(argument instanceof ScalarArgument scalarArgument)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, name + " must be a scalar argument");
        }
        return scalarArgument;
    }

    public static String stringValue(ScalarArgument argument, String name) {
        Object rawValue = argument.getValue();
        if (!(rawValue instanceof Slice slice)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, name + " must be a string");
        }
        return slice.toStringUtf8();
    }

    public static Charset resolveEncoding(Map<String, Argument> arguments) {
        return CharsetUtils.resolve(arguments, ENCODING_ARGUMENT);
    }

    public static int resolveSplitSizeBytes(Map<String, Argument> arguments, int defaultSplitSizeBytes) {
        var argument = scalarArgument(arguments, SPLIT_SIZE_ARGUMENT);
        if (argument == null || argument.getValue() == null) {
            return defaultSplitSizeBytes;
        }
        String size = stringValue(argument, SPLIT_SIZE_ARGUMENT);
        try {
            long bytes = DataSize.valueOf(size).toBytes();
            if (bytes > 0 && bytes <= Integer.MAX_VALUE) {
                return (int) bytes;
            }
        }
        catch (IllegalArgumentException | ArithmeticException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid SPLIT_SIZE: " + size + ". Use a size such as 32MB", e);
        }
        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "SPLIT_SIZE must be between 1B and 2147483647B");
    }
}
