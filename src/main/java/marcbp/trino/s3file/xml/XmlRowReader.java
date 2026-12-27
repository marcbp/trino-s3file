package marcbp.trino.s3file.xml;

import io.trino.spi.TrinoException;
import marcbp.trino.s3file.file.AbstractTextFilePageSource.RecordReadResult;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;

final class XmlRowReader {
    private final int columnCount;
    private final boolean explicit;
    private final Map<String, Integer> attributeIndex;
    private final Map<String, Integer> elementIndex;
    private final int textColumnIndex;

    XmlRowReader(XmlFormatSupport.Schema schema) {
        columnCount = schema.columns().size();
        explicit = !schema.declaredTypes().isEmpty();
        attributeIndex = explicit ? new TreeMap<>(String.CASE_INSENSITIVE_ORDER) : new LinkedHashMap<>();
        elementIndex = explicit ? new TreeMap<>(String.CASE_INSENSITIVE_ORDER) : new LinkedHashMap<>();
        int textIndex = -1;

        for (int columnIndex = 0; columnIndex < schema.columns().size(); columnIndex++) {
            var column = schema.columns().get(columnIndex);
            switch (column.source()) {
                case ATTRIBUTE -> attributeIndex.put(column.sourceName(), columnIndex);
                case ELEMENT -> elementIndex.putIfAbsent(column.sourceName(), columnIndex);
                case TEXT -> textIndex = columnIndex;
            }
        }
        textColumnIndex = textIndex;
    }

    RecordReadResult<String[]> readNextRecord(XMLStreamReader reader, String rowElement, boolean emptyAsNull, boolean capture) throws XMLStreamException {
        while (reader.hasNext()) {
            int event = reader.next();
            if (event != XMLStreamConstants.START_ELEMENT) {
                continue;
            }
            if (!rowElement.equals(reader.getLocalName())) {
                continue;
            }
            return extractRow(reader, rowElement, emptyAsNull, capture);
        }
        return RecordReadResult.finished();
    }

    private RecordReadResult<String[]> extractRow(XMLStreamReader reader, String rowElement, boolean emptyAsNull, boolean capture) throws XMLStreamException {
        String[] values = new String[columnCount];
        boolean[] seen = new boolean[columnCount];

        StringBuilder rawBuilder = capture ? new StringBuilder() : null;
        appendStartElementForRaw(reader, rawBuilder);

        boolean invalid = false;
        for (int i = 0; i < reader.getAttributeCount(); i++) {
            Integer index = attributeIndex.get(reader.getAttributeLocalName(i));
            if (index == null) {
                invalid |= !explicit;
            }
            else {
                values[index] = normalizeValue(reader.getAttributeValue(i), emptyAsNull);
            }
        }

        StringBuilder textBuilder = textColumnIndex >= 0 ? new StringBuilder() : null;
        // Only direct children can be columns. Skip deeper content without buffering it.
        int depth = 0;
        int child = -1;
        StringBuilder content = new StringBuilder();
        while (reader.hasNext()) {
            switch (reader.next()) {
                case XMLStreamConstants.START_ELEMENT -> {
                    appendStartElementForRaw(reader, rawBuilder);
                    if (depth == 0) {
                        child = elementIndex.getOrDefault(reader.getLocalName(), -1);
                        invalid |= child < 0 ? !explicit : seen[child];
                        content.setLength(0);
                    }
                    else {
                        invalid |= !explicit || child >= 0;
                    }
                    depth++;
                }
                case XMLStreamConstants.CHARACTERS, XMLStreamConstants.CDATA -> {
                    if (capture) {
                        appendTextForRaw(rawBuilder, reader.getText());
                    }
                    if (depth == 0) {
                        if (textBuilder != null) {
                            textBuilder.append(reader.getTextCharacters(), reader.getTextStart(), reader.getTextLength());
                        }
                        else {
                            invalid |= !explicit && !reader.isWhiteSpace();
                        }
                    }
                    else if (depth == 1 && child >= 0) {
                        content.append(reader.getTextCharacters(), reader.getTextStart(), reader.getTextLength());
                    }
                }
                case XMLStreamConstants.END_ELEMENT -> {
                    String localName = reader.getLocalName();
                    appendEndElementForRaw(localName, rawBuilder);
                    if (depth == 0) {
                        if (!rowElement.equals(localName)) {
                            throw new XMLStreamException("Unexpected closing tag </" + localName + "> inside <" + rowElement + ">");
                        }
                        String textValue = textBuilder == null ? null : textBuilder.toString().trim();
                        if (textValue != null && textValue.isEmpty()) {
                            textValue = null;
                        }
                        if (textColumnIndex >= 0) {
                            values[textColumnIndex] = normalizeValue(textValue, emptyAsNull);
                        }
                        if (invalid) {
                            return new RecordReadResult.Reject<>(new TrinoException(INVALID_FUNCTION_ARGUMENT,
                                    "Unable to project XML row because it contains unsupported structure"), 0, capture ? rawBuilder.toString() : null);
                        }
                        return new RecordReadResult.Produce<>(values, 0, capture ? rawBuilder::toString : null);
                    }

                    depth--;
                    if (depth == 0 && child >= 0) {
                        values[child] = normalizeValue(content.toString().trim(), emptyAsNull);
                        seen[child] = true;
                    }
                }
                default -> {
                    // Ignore
                }
            }
        }

        throw new XMLStreamException("Unexpected end of XML document while reading <" + rowElement + ">");
    }

    private static void appendStartElementForRaw(XMLStreamReader reader, StringBuilder rawBuilder) {
        if (rawBuilder == null) {
            return;
        }
        rawBuilder.append('<').append(reader.getLocalName());
        for (int i = 0; i < reader.getAttributeCount(); i++) {
            rawBuilder.append(' ')
                    .append(reader.getAttributeLocalName(i))
                    .append("=\"")
                    .append(escapeAttribute(reader.getAttributeValue(i)))
                    .append('"');
        }
        rawBuilder.append('>');
    }

    private static void appendEndElementForRaw(String localName, StringBuilder rawBuilder) {
        if (rawBuilder == null) {
            return;
        }
        rawBuilder.append("</").append(localName).append('>');
    }

    private static void appendTextForRaw(StringBuilder rawBuilder, String text) {
        if (rawBuilder == null || text == null || text.isEmpty()) {
            return;
        }
        rawBuilder.append(escapeText(text));
    }

    private static String escapeAttribute(String value) {
        if (value == null) {
            return "";
        }
        return value
                .replace("&", "&amp;")
                .replace("\"", "&quot;")
                .replace("<", "&lt;")
                .replace(">", "&gt;");
    }

    private static String escapeText(String value) {
        return value
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;");
    }

    private static String normalizeValue(String value, boolean emptyAsNull) {
        if (value == null) {
            return null;
        }
        if (emptyAsNull && value.isEmpty()) {
            return null;
        }
        return value;
    }
}
