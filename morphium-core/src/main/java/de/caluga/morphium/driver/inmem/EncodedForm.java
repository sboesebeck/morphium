package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.BsonDecoder;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.bson.UUIDRepresentation;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * #336 (MOR-127): the form a value has after the wire. A wire driver sends a command through {@link BsonEncoder}, and what it reads back from the server went through
 * {@link BsonDecoder}; the InMemoryDriver has no wire, so the values a caller supplies are sent through both here, before the command runs. An enum becomes its String, a
 * Character, a Short and a Byte an Integer, a Float a Double, a Set and an array a List, a Calendar a Date, an {@code org.bson.types.ObjectId} a MorphiumId, and what the
 * encoder refuses is refused with its exception. The UUID representation is STANDARD.
 *
 * <p>One value keeps more than the decoder of a wire driver returns: a {@link de.caluga.morphium.driver.bson.MongoTimestamp} stays one. A wire driver reads a BSON
 * timestamp back as a Long, but the server holds a timestamp, which it orders after the dates and never matches with a number; this driver is the server for its
 * documents (MixedTypeSortParityTest pins the order).
 *
 * <p>Nothing is changed in place: the answer is a new structure of {@link Doc} and {@link ArrayList}, the keys in the order of the input.
 */
final class EncodedForm {
    private EncodedForm() {
    }

    /**
     * @param value a document, a list of documents or a single value, as a caller supplies it in a command
     * @return what the decoder returns for the bytes the encoder writes for it; the same object for a value that has one form only
     * @throws RuntimeException the exception of the encoder for a value it does not encode (a POJO, a map with a key that is not a String, a BigDecimal beyond Decimal128)
     */
    @SuppressWarnings("unchecked")
    static Object of(Object value) {
        if (value == null || value instanceof String || value instanceof Integer || value instanceof Long || value instanceof Double || value instanceof Boolean) {
            return value;
        }

        try {
            if (value instanceof Map<?, ?> document) {
                return BsonDecoder.decodeDocumentKeepingTimestamps(BsonEncoder.encodeDocument((Map<String, Object>) document, UUIDRepresentation.STANDARD));
            }

            return BsonDecoder.decodeDocumentKeepingTimestamps(BsonEncoder.encodeDocument(Doc.of("v", value), UUIDRepresentation.STANDARD)).get("v");
        } catch (java.io.UnsupportedEncodingException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * {@link #of(Object)} for the pipeline of the typed aggregation. The InMemAggregator keeps the expressions of its builder methods as {@link Expr} objects in the
     * pipeline, next to the maps and values of the caller; a wire driver would send their document form. An Expr stays the object it is (the value inside it is not
     * touched), a map or a list that holds one is rebuilt as the decoder would return it, and everything else goes through the encoder and the decoder.
     *
     * @throws RuntimeException the exception of the encoder, as {@link #of(Object)}
     */
    static Object ofTypedPipeline(Object value) {
        if (value instanceof Expr || !holdsExpr(value)) {
            return value instanceof Expr ? value : of(value);
        }

        if (value instanceof Map<?, ?> map) {
            Doc ret = new Doc();

            for (Map.Entry<?, ?> e : map.entrySet()) {
                // a key that is not a String is refused, as the encoder refuses it
                ret.put((String) e.getKey(), ofTypedPipeline(e.getValue()));
            }

            return ret;
        }

        List<Object> ret = new ArrayList<>();

        for (Object member : (Collection<?>) value) {
            ret.add(ofTypedPipeline(member));
        }

        return ret;
    }

    private static boolean holdsExpr(Object value) {
        if (value instanceof Expr) {
            return true;
        }

        if (value instanceof Map<?, ?> map) {
            for (Object member : map.values()) {
                if (holdsExpr(member)) {
                    return true;
                }
            }
        } else if (value instanceof Collection<?> collection) {
            for (Object member : collection) {
                if (holdsExpr(member)) {
                    return true;
                }
            }
        }

        return false;
    }

    /** {@link #of(Object)} for a document; {@code null} stays {@code null} */
    static Map<String, Object> ofDocument(Map<String, Object> document) throws MorphiumDriverException {
        if (document == null) {
            return null;
        }

        try {
            return Doc.class.cast(of(document));
        } catch (RuntimeException e) {
            throw refused(e);
        }
    }

    /** {@link #of(Object)} for the documents of a list, each on its own; {@code null} stays {@code null} */
    static List<Map<String, Object>> ofDocuments(Collection<? extends Map<String, Object>> documents) throws MorphiumDriverException {
        if (documents == null) {
            return null;
        }

        List<Map<String, Object>> ret = new ArrayList<>(documents.size());

        for (Map<String, Object> document : documents) {
            ret.add(ofDocument(document));
        }

        return ret;
    }

    /** as a wire driver wraps what the encoder throws while a command is sent (SingleMongoConnection) */
    static MorphiumDriverException refused(RuntimeException encoderFailure) {
        return new MorphiumDriverException("Error sending Request: ", encoderFailure);
    }
}
