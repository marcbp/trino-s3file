package marcbp.trino.s3file.xml;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;
import marcbp.trino.s3file.file.DeclaredColumns;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.util.Objects.requireNonNull;

/**
 * XML-specific support utilities for inferring schemas and streaming rows.
 */
public final class XmlFormatSupport {
    private XmlFormatSupport() {}

    public static Schema inferSchema(BufferedReader reader, String sourceDescription, String rowElement) throws IOException {
        requireNonNull(reader, "reader is null");
        try {
            XMLStreamReader xmlReader = newXmlReader(reader);
            if (xmlReader == null) {
                return null;
            }
            try {
                return collectSchema(xmlReader, sourceDescription, rowElement);
            }
            finally {
                xmlReader.close();
            }
        }
        catch (XMLStreamException e) {
            throw new IOException("Failed to parse XML for " + sourceDescription, e);
        }
    }

    public static XMLStreamReader newXmlReader(BufferedReader reader) throws XMLStreamException, IOException {
        reader.mark(1);
        if (reader.read() < 0) {
            return null;
        }
        reader.reset();
        XMLInputFactory factory = XMLInputFactory.newFactory();
        factory.setProperty(XMLInputFactory.SUPPORT_DTD, false);
        factory.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
        factory.setXMLResolver((publicId, systemId, baseUri, namespace) -> {
            throw new XMLStreamException("External XML resources are disabled: " + systemId);
        });
        factory.setProperty(XMLInputFactory.IS_COALESCING, true);
        factory.setProperty(XMLInputFactory.IS_NAMESPACE_AWARE, false);
        return factory.createXMLStreamReader(reader);
    }

    private static Schema collectSchema(XMLStreamReader reader, String sourceDescription, String rowElement) throws XMLStreamException {
        Set<String> attributeNames = new LinkedHashSet<>();
        Set<String> elementNames = new LinkedHashSet<>();
        boolean includeText = false;
        boolean foundRow = false;

        while (reader.hasNext()) {
            int event = reader.next();
            if (event != XMLStreamConstants.START_ELEMENT) {
                continue;
            }
            if (!rowElement.equals(reader.getLocalName())) {
                continue;
            }
            foundRow = true;

            for (int i = 0; i < reader.getAttributeCount(); i++) {
                attributeNames.add(reader.getAttributeLocalName(i));
            }

            int depth = 1;
            while (reader.hasNext()) {
                int innerEvent = reader.next();
                if (innerEvent == XMLStreamConstants.START_ELEMENT) {
                    depth++;
                    if (depth == 2) {
                        elementNames.add(reader.getLocalName());
                    }
                }
                else if (innerEvent == XMLStreamConstants.END_ELEMENT) {
                    if (depth == 1) {
                        break;
                    }
                    depth--;
                }
                else if (innerEvent == XMLStreamConstants.CHARACTERS || innerEvent == XMLStreamConstants.CDATA) {
                    if (depth == 1 && !reader.isWhiteSpace()) {
                        includeText = true;
                    }
                }
            }
        }
        if (!foundRow) {
            return null;
        }
        return buildSchema(attributeNames, elementNames, includeText);
    }

    private static Schema buildSchema(Set<String> attributeNames, Set<String> elementNames, boolean includeText) {
        List<Column> columns = new ArrayList<>();
        Set<String> usedNames = new LinkedHashSet<>();

        for (String attribute : attributeNames) {
            String outputName = uniqueName("@" + attribute, usedNames);
            columns.add(new Column(outputName, ColumnSource.ATTRIBUTE, attribute));
            usedNames.add(outputName);
        }
        for (String element : elementNames) {
            String outputName = uniqueName(element, usedNames);
            columns.add(new Column(outputName, ColumnSource.ELEMENT, element));
            usedNames.add(outputName);
        }
        if (includeText) {
            String outputName = uniqueName("text", usedNames);
            columns.add(new Column(outputName, ColumnSource.TEXT, ""));
        }
        return new Schema(columns);
    }

    private static String uniqueName(String base, Set<String> usedNames) {
        if (!usedNames.contains(base)) {
            return base;
        }
        int suffix = 1;
        while (true) {
            String candidate = base + "_" + suffix;
            if (!usedNames.contains(candidate)) {
                return candidate;
            }
            suffix++;
        }
    }

    public record Schema(@JsonProperty("columns") List<Column> columns,
            @JsonProperty("declaredTypes") List<Type> declaredTypes) {
        public Schema(List<Column> columns) {
            this(columns, List.of());
        }

        @JsonCreator
        public Schema {
            columns = List.copyOf(columns);
            declaredTypes = List.copyOf(declaredTypes);
        }

        static Schema declared(DeclaredColumns declared, boolean includeText) {
            var columns = new ArrayList<Column>();
            for (String name : declared.names()) {
                if (name.startsWith("@")) {
                    if (name.length() == 1) {
                        throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Missing XML attribute name");
                    }
                    columns.add(new Column(name, ColumnSource.ATTRIBUTE, name.substring(1)));
                }
                else if (includeText && name.equalsIgnoreCase("text")) {
                    columns.add(new Column(name, ColumnSource.TEXT, ""));
                }
                else {
                    columns.add(new Column(name, ColumnSource.ELEMENT, name));
                }
            }
            return new Schema(columns, declared.types());
        }

        public List<String> columnNames() {
            List<String> names = new ArrayList<>(columns.size());
            for (Column column : columns) {
                names.add(column.name());
            }
            return names;
        }
    }

    public record Column(String name, ColumnSource source, String sourceName) {
        @JsonCreator
        public Column(@JsonProperty("name") String name,
                      @JsonProperty("source") ColumnSource source,
                      @JsonProperty("sourceName") String sourceName) {
            this.name = requireNonNull(name, "name is null");
            this.source = requireNonNull(source, "source is null");
            this.sourceName = Objects.requireNonNullElse(sourceName, "");
        }
    }

    public enum ColumnSource {
        ATTRIBUTE,
        ELEMENT,
        TEXT
    }
}
