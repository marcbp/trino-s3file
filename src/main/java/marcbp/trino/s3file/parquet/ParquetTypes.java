package marcbp.trino.s3file.parquet;

import io.trino.spi.TrinoException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariantType;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

import java.util.List;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;

final class ParquetTypes {
    private final TypeManager manager;

    ParquetTypes(TypeManager manager) {
        this.manager = manager;
    }

    List<Type> outputTypes(MessageType schema) {
        return schema.getFields().stream().map(field -> {
            try {
                return type(field, false);
            }
            catch (TrinoException e) {
                if (!e.getErrorCode().equals(NOT_SUPPORTED.toErrorCode())) {
                    throw e;
                }
                // Keep the ordinal available for planning. Reject only when projected.
                return VarbinaryType.VARBINARY;
            }
        }).toList();
    }

    static boolean canPrune(org.apache.parquet.schema.Type field) {
        if (!field.isPrimitive() || field.isRepetition(REPEATED)) {
            return false;
        }
        return switch (field.getLogicalTypeAnnotation()) {
            case LogicalTypeAnnotation.IntLogicalTypeAnnotation integer -> integer.isSigned();
            case LogicalTypeAnnotation.DateLogicalTypeAnnotation ignored -> true;
            case LogicalTypeAnnotation.DecimalLogicalTypeAnnotation ignored -> true;
            case LogicalTypeAnnotation.StringLogicalTypeAnnotation ignored -> true;
            case null -> true;
            default -> false;
        };
    }

    Type readerType(org.apache.parquet.schema.Type field) {
        return type(field, true);
    }

    private Type type(org.apache.parquet.schema.Type field, boolean physical) {
        if (field.isRepetition(REPEATED)) {
            if (!field.isPrimitive()) {
                throw unsupported(field);
            }
            return new ArrayType(primitive(field.asPrimitiveType(), physical));
        }
        return element(field, physical);
    }

    private Type element(org.apache.parquet.schema.Type field, boolean physical) {
        if (field.isPrimitive()) {
            return primitive(field.asPrimitiveType(), physical);
        }
        GroupType group = field.asGroupType();
        return switch (group.getLogicalTypeAnnotation()) {
            case LogicalTypeAnnotation.ListLogicalTypeAnnotation ignored -> {
                if (group.getFieldCount() != 1) {
                    throw unsupported(group);
                }
                var item = group.getType(0);
                // Standard three-level lists wrap the element. Legacy lists can repeat the element directly.
                if (!item.isPrimitive() && item.getLogicalTypeAnnotation() == null && item.asGroupType().getFieldCount() == 1
                        && !item.getName().equals("array") && !item.getName().equals(group.getName() + "_tuple")) {
                    item = item.asGroupType().getType(0);
                }
                yield new ArrayType(element(item, physical));
            }
            case LogicalTypeAnnotation.MapLogicalTypeAnnotation ignored -> {
                if (group.getFieldCount() != 1 || group.getType(0).isPrimitive()) {
                    throw unsupported(group);
                }
                var entries = group.getType(0).asGroupType();
                if (entries.getFieldCount() != 2) {
                    throw unsupported(group);
                }
                var key = type(entries.getType(0), physical);
                if (!key.isComparable()) {
                    throw unsupported(group);
                }
                yield new MapType(key, type(entries.getType(1), physical), manager.getTypeOperators());
            }
            case LogicalTypeAnnotation.VariantLogicalTypeAnnotation ignored -> {
                if (group.getFieldCount() != 2 || !group.containsField("metadata") || !group.containsField("value")) {
                    throw unsupported(group);
                }
                yield VariantType.VARIANT;
            }
            case null -> RowType.from(group.getFields().stream()
                    .map(child -> RowType.field(child.getName(), type(child, physical))).toList());
            default -> throw unsupported(group);
        };
    }

    private Type primitive(PrimitiveType field, boolean physical) {
        return switch (field.getLogicalTypeAnnotation()) {
            case LogicalTypeAnnotation.StringLogicalTypeAnnotation ignored -> VarcharType.VARCHAR;
            case LogicalTypeAnnotation.EnumLogicalTypeAnnotation ignored -> VarcharType.VARCHAR;
            case LogicalTypeAnnotation.JsonLogicalTypeAnnotation ignored -> manager.fromSqlType("json");
            case LogicalTypeAnnotation.BsonLogicalTypeAnnotation ignored -> VarbinaryType.VARBINARY;
            case LogicalTypeAnnotation.UUIDLogicalTypeAnnotation ignored -> UuidType.UUID;
            case LogicalTypeAnnotation.GeometryLogicalTypeAnnotation ignored -> VarbinaryType.VARBINARY;
            case LogicalTypeAnnotation.GeographyLogicalTypeAnnotation ignored -> VarbinaryType.VARBINARY;
            case LogicalTypeAnnotation.IntervalLogicalTypeAnnotation ignored -> VarbinaryType.VARBINARY;
            case LogicalTypeAnnotation.Float16LogicalTypeAnnotation ignored -> physical ? VarbinaryType.VARBINARY : RealType.REAL;
            case LogicalTypeAnnotation.TimeLogicalTypeAnnotation time -> switch (time.getUnit()) {
                case MILLIS -> TimeType.createTimeType(3);
                case MICROS -> TimeType.createTimeType(6);
                case NANOS -> physical ? BigintType.BIGINT : TimeType.createTimeType(9);
            };
            case LogicalTypeAnnotation.IntLogicalTypeAnnotation integer when !integer.isSigned() -> switch (integer.getBitWidth()) {
                case 8 -> SmallintType.SMALLINT;
                case 16 -> IntegerType.INTEGER;
                case 32 -> physical ? IntegerType.INTEGER : BigintType.BIGINT;
                case 64 -> physical ? BigintType.BIGINT : DecimalType.createDecimalType(20, 0);
                default -> throw unsupported(field);
            };
            case LogicalTypeAnnotation.DateLogicalTypeAnnotation ignored -> DateType.DATE;
            case LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal -> {
                if (decimal.getPrecision() > Decimals.MAX_PRECISION) {
                    throw unsupported(field);
                }
                yield DecimalType.createDecimalType(decimal.getPrecision(), decimal.getScale());
            }
            case LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestamp -> {
                int precision = switch (timestamp.getUnit()) {
                    case MILLIS -> 3;
                    case MICROS -> 6;
                    case NANOS -> 9;
                };
                yield timestamp.isAdjustedToUTC()
                        ? TimestampWithTimeZoneType.createTimestampWithTimeZoneType(precision)
                        : TimestampType.createTimestampType(precision);
            }
            case LogicalTypeAnnotation.IntLogicalTypeAnnotation integer -> switch (integer.getBitWidth()) {
                case 8 -> TinyintType.TINYINT;
                case 16 -> SmallintType.SMALLINT;
                case 32 -> IntegerType.INTEGER;
                case 64 -> BigintType.BIGINT;
                default -> throw unsupported(field);
            };
            case null -> switch (field.getPrimitiveTypeName()) {
                case BOOLEAN -> BooleanType.BOOLEAN;
                case INT32 -> IntegerType.INTEGER;
                case INT64 -> BigintType.BIGINT;
                case FLOAT -> RealType.REAL;
                case DOUBLE -> DoubleType.DOUBLE;
                case INT96 -> TimestampType.TIMESTAMP_NANOS;
                case BINARY, FIXED_LEN_BYTE_ARRAY -> VarbinaryType.VARBINARY;
            };
            default -> throw unsupported(field);
        };
    }

    private static TrinoException unsupported(org.apache.parquet.schema.Type field) {
        return new TrinoException(NOT_SUPPORTED, "Unsupported Parquet type: " + field);
    }
}
