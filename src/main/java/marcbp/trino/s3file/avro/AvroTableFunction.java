package marcbp.trino.s3file.avro;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.hive.formats.avro.AvroTypeException;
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
import io.trino.spi.type.Type;
import marcbp.trino.s3file.S3FileColumnHandle;
import marcbp.trino.s3file.file.FileSelection;
import marcbp.trino.s3file.file.FileSplit;
import marcbp.trino.s3file.file.PageSettings;
import marcbp.trino.s3file.file.RuntimeTableHandle;
import marcbp.trino.s3file.file.SplitPlanner;
import marcbp.trino.s3file.s3.S3ClientBuilder;
import org.apache.avro.Schema;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static io.trino.hive.formats.avro.AvroTypeUtils.verifyNoCircularReferences;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static marcbp.trino.s3file.util.TableFunctionArguments.globArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.pathColumnArgumentSpecification;
import static marcbp.trino.s3file.util.TableFunctionArguments.requirePath;
import static marcbp.trino.s3file.util.TableFunctionArguments.resolveSplitSizeBytes;
import static marcbp.trino.s3file.util.TableFunctionArguments.splitSizeArgumentSpecification;

public final class AvroTableFunction extends AbstractConnectorTableFunction {
    private final S3ClientBuilder clients;
    private final int splitSize;
    private final PageSettings page;

    public AvroTableFunction(S3ClientBuilder clients, int splitSize, PageSettings page) {
        super("avro", "load", List.of(pathArgumentSpecification(), globArgumentSpecification(),
                pathColumnArgumentSpecification(), splitSizeArgumentSpecification()),
                ReturnTypeSpecification.GenericTable.GENERIC_TABLE, "Read Avro object container files from S3");
        this.clients = clients;
        this.splitSize = splitSize;
        this.page = page;
    }

    @Override
    public TableFunctionAnalysis analyze(ConnectorSession session, ConnectorTransactionHandle transaction,
            Map<String, Argument> arguments, ConnectorAccessControl accessControl) {
        int size = resolveSplitSizeBytes(arguments, splitSize);
        String path = requirePath(arguments);
        try (var client = clients.forSession(session)) {
            var selection = FileSelection.resolve(client, path, arguments, "none");
            var first = selection.objects().getFirst();
            try (var input = client.openStream(first.path(), 0, null, first.versionIdRef(), first.eTagRef());
                    var file = new DataFileStream<>(input, new GenericDatumReader<>())) {
                return analyzeSchema(file.getSchema(), selection, size);
            }
            catch (TrinoException e) {
                throw e;
            }
            catch (IOException | RuntimeException | AvroTypeException e) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot read Avro schema in " + first.path() + ": " + e.getMessage(), e);
            }
        }
    }

    private static TableFunctionAnalysis analyzeSchema(Schema schema, FileSelection selection, int size) throws AvroTypeException {
        if (schema.getType() != Schema.Type.RECORD) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Expected an Avro record in " + selection.objects().getFirst().path());
        }
        verifyNoCircularReferences(schema);
        var names = new ArrayList<String>();
        var types = new ArrayList<Type>();
        for (var field : schema.getFields()) {
            names.add(field.name());
            types.add(AvroTypes.INSTANCE.typeFor(field.schema()));
        }
        if (!selection.pathColumn().isEmpty()) {
            names.add(selection.pathColumn());
            types.add(VARCHAR);
        }
        var unique = new TreeSet<String>(String.CASE_INSENSITIVE_ORDER);
        for (String name : names) {
            if (!unique.add(name)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Duplicate Avro column: " + name);
            }
        }
        var handle = new Handle(List.copyOf(names), List.copyOf(types), schema.toString(), selection, size);
        return TableFunctionAnalysis.builder().returnedType(Descriptor.descriptor(names, types)).handle(handle).build();
    }

    public ConnectorPageSource createPageSource(ConnectorSession session, Handle handle, FileSplit split, List<S3FileColumnHandle> columns) {
        return new AvroPageSource(clients.forSession(session), handle, split, columns, page);
    }

    public record Handle(@JsonProperty("names") List<String> columnNames,
                         @JsonProperty("types") List<Type> resolveColumnTypes,
                         @JsonProperty("schema") String schema,
                         @JsonIgnore FileSelection selection,
                         @JsonIgnore int splitSize) implements RuntimeTableHandle {
        public SplitPlanner createSplits() {
            return new SplitPlanner(selection.objects(), splitSize);
        }

        @Override
        public String runtimeTableName() {
            return "avro_load";
        }
    }
}
