package marcbp.trino.s3file.parquet;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.parquet.AbstractParquetDataSource;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.reader.MetadataReader;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.function.table.AbstractConnectorTableFunction;
import io.trino.spi.function.table.Argument;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.ReturnTypeSpecification;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.Compression;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.RuntimeTableHandle;
import marcbp.trino.s3file.file.S3ObjectRef;
import marcbp.trino.s3file.file.SplitPlanner;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static marcbp.trino.s3file.util.TableFunctionArguments.fileArguments;
import static marcbp.trino.s3file.util.TableFunctionArguments.requirePath;
import static marcbp.trino.s3file.util.TableFunctionArguments.resolveSplitSizeBytes;
import static marcbp.trino.s3file.util.TableFunctionArguments.splitSizeMbArgumentSpecification;

public final class ParquetTableFunction extends AbstractConnectorTableFunction {
    private final ParquetReaderOptions options;
    private final S3ClientBuilder clients;
    private final int splitSize;

    public ParquetTableFunction(S3ClientBuilder clients, int splitSize, PageSettings settings) {
        super("parquet", "load", fileArguments(splitSizeMbArgumentSpecification()),
                ReturnTypeSpecification.GenericTable.GENERIC_TABLE);
        this.clients = clients;
        this.splitSize = splitSize;
        options = ParquetReaderOptions.builder()
                .withMaxReadBlockRowCount(settings.batchSize())
                .withMaxReadBlockSize(DataSize.ofBytes(settings.targetSizeBytes()))
                .build();
    }

    @Override
    public TableFunctionAnalysis analyze(ConnectorSession session, ConnectorTransactionHandle transaction,
            Map<String, Argument> arguments, ConnectorAccessControl accessControl) {
        int size = resolveSplitSizeBytes(arguments, splitSize);
        try (var client = clients.forSession(session)) {
            var selection = FileSelection.resolve(client, requirePath(arguments), arguments);
            if (selection.objects().stream().anyMatch(object -> object.compression() != Compression.NONE)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Parquet requires internal compression only");
            }
            var source = new DataSource(client, selection.objects().getFirst(), options);
            var schema = MetadataReader.readFooter(source, Optional.empty()).getFileMetaData().getSchema();
            var names = new ArrayList<>(schema.getFields().stream().map(org.apache.parquet.schema.Type::getName).toList());
            var types = new ArrayList<>(types(schema));
            if (!selection.pathColumn().isEmpty()) {
                names.add(selection.pathColumn());
                types.add(VarcharType.VARCHAR);
            }
            var unique = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
            for (String name : names) {
                if (!unique.add(name)) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Duplicate Parquet column: " + name);
                }
            }
            var splits = selection.objects().stream().flatMap(object -> SplitPlanner.planSplits(object, size).stream()).toList();
            var handle = new Handle(List.copyOf(names), List.copyOf(types), schema.getFieldCount(), TupleDomain.all(), splits);
            return TableFunctionAnalysis.builder().returnedType(Descriptor.descriptor(names, types)).handle(handle).build();
        }
        catch (IOException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot read Parquet footer for " + requirePath(arguments), e);
        }
    }

    public ConnectorPageSource createPageSource(ConnectorSession session, Handle handle, FileSplit split, List<S3FileColumnHandle> columns) {
        var client = clients.forSession(session);
        try {
            return new ParquetPageSource(client, handle, split, columns, options);
        }
        catch (IOException | RuntimeException e) {
            client.close();
            if (e instanceof TrinoException failure) {
                throw failure;
            }
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Cannot open Parquet file " + split.object().path(), e);
        }
    }

    public record Handle(@JsonProperty("names") List<String> columnNames,
                         @JsonProperty("types") List<Type> resolveColumnTypes,
                         @JsonProperty("dataCount") int dataCount,
                         @JsonProperty("predicate") TupleDomain<Integer> predicate,
                         @JsonIgnore List<FileSplit> splits) implements RuntimeTableHandle {
        public Handle withPredicate(TupleDomain<Integer> filter) {
            return new Handle(columnNames, resolveColumnTypes, dataCount, filter, splits);
        }

        @Override
        public String runtimeTableName() {
            return "parquet_load";
        }
    }

    static List<Type> types(MessageType schema) {
        return schema.getFields().stream().map(field -> {
            if (!field.isPrimitive() || field.isRepetition(org.apache.parquet.schema.Type.Repetition.REPEATED)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unsupported nested Parquet field: " + field.getName());
            }
            return type(field.asPrimitiveType());
        }).toList();
    }

    private static Type type(PrimitiveType field) {
        return switch (field.getLogicalTypeAnnotation()) {
            case LogicalTypeAnnotation.StringLogicalTypeAnnotation ignored -> VarcharType.VARCHAR;
            case LogicalTypeAnnotation.DateLogicalTypeAnnotation ignored -> DateType.DATE;
            case LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal ->
                    DecimalType.createDecimalType(decimal.getPrecision(), decimal.getScale());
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
            case LogicalTypeAnnotation.IntLogicalTypeAnnotation integer when integer.isSigned() -> switch (integer.getBitWidth()) {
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

    private static TrinoException unsupported(PrimitiveType field) {
        return new TrinoException(INVALID_FUNCTION_ARGUMENT, "Unsupported Parquet type: " + field);
    }

    static final class DataSource extends AbstractParquetDataSource {
        private final S3ClientBuilder.SessionClient client;
        private final S3ObjectRef object;

        DataSource(S3ClientBuilder.SessionClient client, S3ObjectRef object, ParquetReaderOptions options) {
            super(new ParquetDataSourceId(object.path()), object.size(), options);
            this.client = client;
            this.object = object;
        }

        @Override
        public Slice readTail(int length) throws IOException {
            // readFully already accounts for the bytes and time spent reading the footer.
            return readTailInternal(length);
        }

        @Override
        protected void readInternal(long position, byte[] buffer, int offset, int length) throws IOException {
            try (var input = client.openStream(object.path(), position, position + length, object.versionIdRef(), object.eTagRef())) {
                if (input.readNBytes(buffer, offset, length) != length) {
                    throw new EOFException("Short Parquet read at " + position + " in " + object.path());
                }
            }
        }
    }
}
