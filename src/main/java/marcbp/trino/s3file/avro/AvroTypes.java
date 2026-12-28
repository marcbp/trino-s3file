package marcbp.trino.s3file.avro;

import io.trino.hive.formats.avro.AvroTypeException;
import io.trino.hive.formats.avro.BlockBuildingDecoder;
import io.trino.hive.formats.avro.HiveAvroTypeBlockHandler.ReaderUnionCoercedIntoRowBlockBuildingDecoder;
import io.trino.hive.formats.avro.HiveAvroTypeBlockHandler.WriterUnionCoercedIntoRowBlockBuildingDecoder;
import io.trino.hive.formats.avro.NativeLogicalTypesAvroTypeBlockHandler;
import io.trino.hive.formats.avro.model.AvroReadAction;
import io.trino.hive.formats.avro.model.ReadingUnionReadAction;
import io.trino.hive.formats.avro.model.WrittenUnionReadAction;
import io.trino.spi.type.Type;
import org.apache.avro.Schema;

import java.util.ArrayList;

import static io.trino.hive.formats.UnionToRowCoercionUtils.rowTypeForUnionOfTypes;
import static io.trino.hive.formats.avro.AvroTypeUtils.isSimpleNullableUnion;

/** Keep native logical types, using Hive's tagged rows only for multi-branch unions. */
final class AvroTypes extends NativeLogicalTypesAvroTypeBlockHandler {
    static final AvroTypes INSTANCE = new AvroTypes();

    private static boolean tagged(Schema schema) {
        return schema.isUnion() && !isSimpleNullableUnion(schema);
    }

    @Override
    public Type typeFor(Schema schema) throws AvroTypeException {
        if (!tagged(schema)) {
            return super.typeFor(schema);
        }
        var variants = new ArrayList<Type>();
        for (var branch : schema.getTypes()) {
            if (branch.getType() != Schema.Type.NULL) {
                variants.add(typeFor(branch));
            }
        }
        return rowTypeForUnionOfTypes(variants);
    }

    @Override
    public BlockBuildingDecoder blockBuildingDecoderFor(AvroReadAction action) throws AvroTypeException {
        return switch (action) {
            case WrittenUnionReadAction union when tagged(union.readSchema()) ->
                    new WriterUnionCoercedIntoRowBlockBuildingDecoder(union, this);
            case ReadingUnionReadAction union when tagged(union.readSchema()) ->
                    new ReaderUnionCoercedIntoRowBlockBuildingDecoder(union, this);
            default -> super.blockBuildingDecoderFor(action);
        };
    }
}
