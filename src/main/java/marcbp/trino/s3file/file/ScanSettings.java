package marcbp.trino.s3file.file;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.TrinoException;
import io.trino.spi.function.table.Argument;

import java.util.Locale;
import java.util.Map;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.util.Objects.requireNonNull;
import static marcbp.trino.s3file.util.TableFunctionArguments.optionalString;

public record ScanSettings(
        @JsonProperty("splitSizeBytes") int splitSizeBytes,
        @JsonProperty("page") PageSettings page,
        @JsonProperty("charset") String charsetName,
        @JsonProperty("onError") ErrorMode onError) {
    public enum ErrorMode { FAIL, SKIP, CAPTURE }

    public ScanSettings(int splitSizeBytes, PageSettings page, String charsetName) {
        this(splitSizeBytes, page, charsetName, ErrorMode.FAIL);
    }

    public static ErrorMode errorMode(Map<String, Argument> arguments) {
        String mode = optionalString(arguments, "ON_ERROR", "fail");
        try {
            return ErrorMode.valueOf(mode.strip().toUpperCase(Locale.ROOT));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "ON_ERROR must be fail, skip or capture");
        }
    }

    public boolean capture() {
        return onError == ErrorMode.CAPTURE;
    }

    @JsonCreator
    public ScanSettings {
        onError = requireNonNull(onError, "onError is null");
        page = requireNonNull(page, "page is null");
        charsetName = requireNonNull(charsetName, "charsetName is null");
    }
}
