package marcbp.trino.s3file.file;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.TrinoException;
import io.trino.spi.function.table.Descriptor;
import io.trino.spi.function.table.TableFunctionAnalysis;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import marcbp.trino.s3file.util.CharsetUtils;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.util.Objects.requireNonNull;

/**
 * Common connector table function handle metadata shared by text-backed functions.
 */
public abstract class BaseTextFileHandle implements RuntimeTableHandle {
    sealed interface Source permits FileSelection, Worker {
        String pathColumn();
    }

    private record Worker(String pathColumn) implements Source {}

    private final Source source;
    private final ScanSettings scan;

    public static final RowType ERROR_TYPE = RowType.rowType(
            RowType.field("code", VarcharType.VARCHAR),
            RowType.field("column_name", VarcharType.VARCHAR),
            RowType.field("message", VarcharType.VARCHAR),
            RowType.field("raw", VarcharType.VARCHAR));

    enum Kind { DATA, ERROR, PATH }

    record Column(String name, Type type, Kind kind) {}

    private final List<Column> columns;
    private final List<String> names;
    private final List<Type> types;
    private final int dataCount;

    protected BaseTextFileHandle(FileSelection selection, ScanSettings scan, List<String> names, List<Type> types) {
        this((Source) selection, scan, names, types);
    }

    protected BaseTextFileHandle(String pathColumn, ScanSettings scan, List<String> names, List<Type> types) {
        this(new Worker(requireNonNull(pathColumn, "pathColumn is null")), scan, names, types);
    }

    private BaseTextFileHandle(Source source, ScanSettings scan, List<String> names, List<Type> types) {
        this.source = requireNonNull(source, "source is null");
        this.scan = requireNonNull(scan, "scan is null");
        dataCount = names.size();
        if (!types.isEmpty() && types.size() != dataCount) {
            throw new IllegalArgumentException("Column names and types must have the same size");
        }
        var output = new ArrayList<Column>();
        for (int i = 0; i < dataCount; i++) {
            output.add(new Column(names.get(i), types.isEmpty() ? VarcharType.VARCHAR : types.get(i), Kind.DATA));
        }
        if (scan.capture()) {
            if (names.stream().anyMatch("_error"::equalsIgnoreCase)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Capture conflicts with data column _error");
            }
            output.add(new Column("_error", ERROR_TYPE, Kind.ERROR));
        }
        String path = source.pathColumn();
        if (!path.isEmpty()) {
            if (output.stream().anyMatch(column -> path.equalsIgnoreCase(column.name()))) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "PATH_COLUMN conflicts with a data column: " + path);
            }
            output.add(new Column(path, VarcharType.VARCHAR, Kind.PATH));
        }
        columns = List.copyOf(output);
        this.names = columns.stream().map(Column::name).toList();
        this.types = columns.stream().map(Column::type).toList();
    }

    final List<Column> columns() {
        return columns;
    }

    final int dataCount() {
        return dataCount;
    }

    public final TableFunctionAnalysis analysis() {
        return TableFunctionAnalysis.builder()
                .returnedType(Descriptor.descriptor(names, types))
                .handle(this)
                .build();
    }

    @JsonIgnore
    public FileSelection selection() {
        return switch (source) {
            case FileSelection selection -> selection;
            case Worker _ -> throw new IllegalStateException("File selection is only available on the planning coordinator");
        };
    }

    @JsonProperty("pathColumn")
    public String pathColumn() {
        return source.pathColumn();
    }

    @JsonProperty("scan")
    public ScanSettings scan() {
        return scan;
    }

    @JsonIgnore
    public Charset charset() {
        return CharsetUtils.resolve(scan.charsetName());
    }

    public final List<FileSplit> createSplits() {
        // UTF-16 derives byte order from the file BOM; independent ranges lack that context.
        return selection().objects().stream()
                .flatMap(object -> (splittable() && !StandardCharsets.UTF_16.equals(charset()) && object.compression() == Compression.NONE
                        ? SplitPlanner.planSplits(object, scan.splitSizeBytes())
                        : List.of(FileSplit.forWholeFile(object))).stream())
                .toList();
    }

    protected boolean splittable() {
        return true;
    }

    @JsonIgnore
    public final List<String> columnNames() {
        return names;
    }

    @JsonIgnore
    public final List<Type> resolveColumnTypes() {
        return types;
    }

    @JsonIgnore
    public final String runtimeTableName() {
        return format() + "_load";
    }

    @JsonIgnore
    public abstract String format();
}
