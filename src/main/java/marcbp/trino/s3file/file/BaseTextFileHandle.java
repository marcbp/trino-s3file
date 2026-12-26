package marcbp.trino.s3file.file;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.TrinoException;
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

    protected BaseTextFileHandle(FileSelection selection, ScanSettings scan) {
        this.source = requireNonNull(selection, "selection is null");
        this.scan = requireNonNull(scan, "scan is null");
    }

    protected BaseTextFileHandle(String pathColumn, ScanSettings scan) {
        this.source = new Worker(requireNonNull(pathColumn, "pathColumn is null"));
        this.scan = requireNonNull(scan, "scan is null");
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
        var names = new ArrayList<>(dataColumnNames());
        if (scan.capture()) {
            if (names.stream().anyMatch("_errors"::equalsIgnoreCase)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Capture conflicts with data column _errors");
            }
            names.add("_errors");
        }
        if (!pathColumn().isEmpty()) {
            if (names.stream().anyMatch(name -> name.equalsIgnoreCase(pathColumn()))) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT,
                        "PATH_COLUMN conflicts with a data column: " + pathColumn());
            }
            names.add(pathColumn());
        }
        return List.copyOf(names);
    }

    @JsonIgnore
    public final List<Type> resolveColumnTypes() {
        var types = new ArrayList<>(dataColumnTypes());
        if (scan.capture()) {
            types.add(VarcharType.VARCHAR);
        }
        if (!pathColumn().isEmpty()) {
            types.add(VarcharType.VARCHAR);
        }
        return List.copyOf(types);
    }

    @JsonIgnore
    public final String runtimeTableName() {
        return format() + "_load";
    }

    @JsonIgnore
    public abstract String format();

    @JsonIgnore
    public abstract List<String> dataColumnNames();

    @JsonIgnore
    public abstract List<Type> dataColumnTypes();
}
