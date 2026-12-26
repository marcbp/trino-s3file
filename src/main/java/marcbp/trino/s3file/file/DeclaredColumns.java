package marcbp.trino.s3file.file;

import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.DescriptorArgument;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.Timestamps;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarcharType;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

/** An empty declaration selects the format's normal schema inference. */
public record DeclaredColumns(List<String> names, List<Type> types) {
    public static DeclaredColumns from(Map<String, Argument> arguments) {
        if (!(arguments.get("COLUMNS") instanceof DescriptorArgument argument) || argument.getDescriptor().isEmpty()) {
            return new DeclaredColumns(List.of(), List.of());
        }
        var names = new ArrayList<String>();
        var types = new ArrayList<Type>();
        var seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (var field : argument.getDescriptor().orElseThrow().getFields()) {
            String name = field.getName().orElse("");
            if (name.isBlank() || !seen.add(name)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "COLUMNS requires nonempty, unique column names: " + name);
            }
            Type type = field.getType().orElseThrow(() ->
                    new TrinoException(INVALID_FUNCTION_ARGUMENT, "COLUMNS requires a type for " + name));
            switch (type) {
                case VarcharType _, BooleanType _, BigintType _, IntegerType _, SmallintType _, TinyintType _,
                        DoubleType _, DateType _, DecimalType _, UuidType _ -> {}
                case TimestampType timestamp when timestamp.getPrecision() <= 9 -> {}
                default -> throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unsupported COLUMNS type for " + name + ": " + type);
            }
            names.add(name);
            types.add(type);
        }
        if (names.isEmpty()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "COLUMNS requires at least one column");
        }
        return new DeclaredColumns(List.copyOf(names), List.copyOf(types));
    }

    static Object convert(Type type, String value, String name, String path) {
        if (value == null) {
            return null;
        }
        try {
            if (type instanceof VarcharType varchar) {
                if (!varchar.isUnbounded() && value.codePointCount(0, value.length()) > varchar.getBoundedLength()) {
                    throw new IllegalArgumentException("Value exceeds declared length");
                }
                return Slices.utf8Slice(value);
            }
            String text = value.strip();
            return switch (type) {
                case BooleanType _ -> {
                    if (!text.equalsIgnoreCase("true") && !text.equalsIgnoreCase("false")) {
                        throw new IllegalArgumentException("Expected true or false");
                    }
                    yield Boolean.parseBoolean(text);
                }
                case TinyintType _ -> (long) Byte.parseByte(text);
                case SmallintType _ -> (long) Short.parseShort(text);
                case IntegerType _ -> (long) Integer.parseInt(text);
                case BigintType _ -> Long.parseLong(text);
                case DoubleType _ -> Double.parseDouble(text);
                case DateType _ -> LocalDate.parse(text).toEpochDay();
                case UuidType _ -> UuidType.javaUuidToTrinoUuid(UUID.fromString(text));
                case DecimalType decimal -> {
                    BigDecimal number = Decimals.rescale(new BigDecimal(text), decimal);
                    yield decimal.isShort() ? Decimals.encodeShortScaledValue(number, decimal.getScale())
                            : Decimals.encodeScaledValue(number, decimal.getScale());
                }
                case TimestampType timestamp -> {
                    LocalDateTime time = LocalDateTime.parse(text.replace(' ', 'T'));
                    long nanos = Timestamps.round(time.getNano(), 9 - timestamp.getPrecision());
                    long micros = Math.addExact(Math.multiplyExact(time.toEpochSecond(ZoneOffset.UTC), 1_000_000L), nanos / 1000);
                    yield timestamp.isShort() ? micros : new LongTimestamp(micros, (int) (nanos % 1000) * 1000);
                }
                default -> throw new IllegalArgumentException("Unsupported column type");
            };
        }
        catch (RuntimeException e) {
            throw new InvalidValue(name, type, path, e);
        }
    }

    static final class InvalidValue extends TrinoException {
        final String column;

        InvalidValue(String column, Type type, String path, RuntimeException cause) {
            super(INVALID_FUNCTION_ARGUMENT, "Cannot read column " + column + " as " + type + " in " + path, cause);
            this.column = column;
        }
    }
}
