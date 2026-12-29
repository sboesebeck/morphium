package de.caluga.morphium;/**
 * Created by stephan on 25.11.15.
 */

import de.caluga.morphium.driver.bson.BinaryData;
import org.bson.types.Binary;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.temporal.Temporal;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Utility class
 **/
@SuppressWarnings("WeakerAccess")
public class Utils {

    private static final Logger log = LoggerFactory.getLogger(Utils.class);

    public static final String[] hexChars = {"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "A", "B", "C", "D", "E", "F",};


    public static String toJsonString(Object o) {
        StringWriter sw = new StringWriter();
        try {
            writeJson(o, sw);
        } catch (IOException e) {
            log.error("Could not write JSON representation", e);
        }
        return sw.toString();
    }


    public static <T, U>  Map<T, U> getMap(T k, U v) {
        return UtilsMap.of(k, v);
    }

    /** an element of a list or array: a null is written, so that the elements after it keep their place (#611) */
    private static void writeElement(Object o, Writer out) throws IOException {
        if (o == null) {
            out.write("null");
        } else {
            writeJson(o, out);
        }
    }

    @SuppressWarnings({"unchecked", "UnusedDeclaration"})
    public static void writeJson(Object o, Writer out) throws IOException {
        if (o == null) return;

        boolean comma = false;
        if (o instanceof Collection) {
            out.write(" [ ");

            for (Object obj : ((Collection) o)) {
                if (comma) {
                    out.write(", ");
                }
                comma = true;
                writeElement(obj, out);
            }
            out.write("]");
            return;
        } else if (o.getClass().isArray()) {
            out.write(" [ ");

            int length = Array.getLength(o);
            for (int i = 0; i < length; i++) {
                Object obj = Array.get(o, i);
                if (comma) {
                    out.write(", ");
                }
                comma = true;
                writeElement(obj, out);
            }
            out.write("]");
            return;
        } else if ((o instanceof String) || (o instanceof MorphiumId) || (o instanceof ObjectId) || (o instanceof Enum)) {
            writeEscapedJsonString(o.toString(), out);
            return;
        } else if (o instanceof Binary binary) {
            // MongoDB extended JSON, the subtype as two hex digits
            out.write("{\"$binary\":{\"base64\":\"" + Base64.getEncoder().encodeToString(binary.getData()) + "\",\"subType\":\""
                      + String.format("%02x", binary.getType() & 0xff) + "\"}}");
            return;
        } else if (o instanceof MongoTimestamp ts) {
            // MongoDB extended JSON, both halves unsigned
            out.write("{\"$timestamp\":{\"t\":" + (ts.getValue() >>> 32) + ",\"i\":" + (ts.getValue() & 0xFFFFFFFFL) + "}}");
            return;
        } else if (!(o instanceof Map)) {
            out.write(o.toString());
            return;
        }
        Map<String, Object> db = (Map<String, Object>) o;

        out.write("{ ");
        comma = false;
        for (Map.Entry<String, Object> e : db.entrySet()) {
            if (comma) {
                out.write(", ");
            }

            comma = true;
            writeEscapedJsonString(e.getKey(), out);

            out.write(" : ");
            if (e.getValue() == null) {
                out.write(" null");
            } else if (e.getValue() instanceof String) {
                writeEscapedJsonString((String) e.getValue(), out);
            } else if (e.getValue() instanceof Enum) {
                writeEscapedJsonString(e.getValue().toString(), out);
            } else {
                writeJson(e.getValue(), out);
            }

        }
        out.write(" } ");
    }

    /**
     * Writes s as a quoted, properly escaped JSON string literal. The previous behavior of
     * writing strings verbatim produced unparseable JSON as soon as the content contained a
     * quote, backslash or control character - which is how every dump of a database with real
     * text data became unrestorable (#306).
     */
    public static void writeEscapedJsonString(String s, Writer out) throws IOException {
        out.write('"');

        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);

            switch (c) {
                case '"' -> out.write("\\\"");
                case '\\' -> out.write("\\\\");
                case '\n' -> out.write("\\n");
                case '\r' -> out.write("\\r");
                case '\t' -> out.write("\\t");
                case '\b' -> out.write("\\b");
                case '\f' -> out.write("\\f");
                default -> {
                    if (c < 0x20) {
                        out.write(String.format("\\u%04x", (int) c));
                    } else {
                        out.write(c);
                    }
                }
            }
        }

        out.write('"');
    }

    public static String getHex(long i) {
        return (getHex((byte) (i >> 56 & 0xff)) + getHex((byte) (i >> 48 & 0xff)) + getHex((byte) (i >> 40 & 0xff)) + getHex((byte) (i >> 32 & 0xff)) + getHex((byte) (i >> 24 & 0xff)) + getHex((byte) (i >> 16 & 0xff)) + getHex((byte) (i >> 8 & 0xff)) + getHex((byte) (i & 0xff)));
    }

    public static String getHex(int i) {
        return (getHex((byte) (i >> 24 & 0xff)) + getHex((byte) (i >> 16 & 0xff)) + getHex((byte) (i >> 8 & 0xff)) + getHex((byte) (i & 0xff)));
    }

    public static String getHex(byte[] b) {
        return getHex(b, -1);
    }


    public static String getHex(byte[] b, int sz) {
        StringBuilder sb = new StringBuilder();

        int mainIdx = 0;

        int end = b.length;
        if (sz > 0 && sz < b.length) {
            end = sz;
        }
        while (mainIdx < end) {
            sb.append(getHex((byte) (mainIdx >> 24 & 0xff)));
            sb.append(getHex((byte) (mainIdx >> 16 & 0xff)));
            sb.append(getHex((byte) (mainIdx >> 8 & 0xff)));
            sb.append(getHex((byte) (mainIdx & 0xff)));

            sb.append(":  ");
            for (int i = mainIdx; i < mainIdx + 16 && i < b.length; i++) {
                byte by = b[i];
                sb.append(getHex(by));
                sb.append(" ");
            }
            if (mainIdx + 16 > b.length) {
                for (int i = b.length % 16; i < 16; i++) {
                    sb.append("   ");
                }
            }
            int l = 16;
            if (mainIdx + 16 > b.length) {
                l = b.length - mainIdx;
            }

            byte[] sr = new byte[l];
            int n = 0;
            for (int j = mainIdx; j < mainIdx + l; j++) {
                if (b[j] > 63) {
                    sr[n] = b[j];
                } else if (b[j] == 0) {
                    sr[n] = '-';
                } else {
                    sr[n] = '.';
                }
                n++;
            }
            String str = new String(sr, 0, l, StandardCharsets.UTF_8);
            sb.append("    ");
            sb.append(str);
            sb.append("\n");
            mainIdx += 16;
        }
        return sb.toString();

    }

    public static String getHex(byte by) {
        String ret = "";
        int idx = (by >>> 4) & 0x0f;
        ret += hexChars[idx];
        idx = by & 0x0f;
        ret += hexChars[idx];
        return ret;
    }

    public static String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort, Map<String, Object> projection, String collection, int skip, int limit, AnnotationAndReflectionHelper anHelper) {
        return getCacheKey(type, qo, sort, projection, collection, skip, limit, anHelper, null);
    }

    public static String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort, Map<String, Object> projection, String collection, int skip, int limit, AnnotationAndReflectionHelper anHelper,
        Map<String, Object> collation) {

        StringBuilder b = new StringBuilder();
        appendKeyValue(b, qo);
        b.append(" c:").append(collection);
        b.append(" l:");
        b.append(limit);
        b.append(" s:");
        b.append(skip);
        if (sort != null) {
            b.append(" sort:");
            // for a $meta sort the values are documents, not numbers
            appendKeyValue(b, sort);
        }
        if (projection != null) {
            List<Field> fields = anHelper.getAllFields(type);
            boolean addProjection = false;
            if (projection.size() == fields.size()) {
                for (Field f : fields) {
                    // only the plain inclusion of all fields is the full query, not an exclusion or an operator
                    if (!(projection.get(anHelper.getMongoFieldName(type, f.getName())) instanceof Number n && n.doubleValue() == 1)) {
                        addProjection = true;
                        break;
                    }
                }
            } else {
                addProjection = true;
            }

            if (addProjection) {
                b.append(" project:");
                appendKeyValue(b, projection);
            }
        }
        return appendCollation(b.toString(), collation);
    }

    /** makes the text of a value of an unknown type unique, so that such a cache key is never found again */
    private static final AtomicLong UNKNOWN_KEY_VALUES = new AtomicLong();

    /**
     * Appends a value of a query to a cache key. Values that can match different documents give different texts: the type is part of the text, strings are quoted and
     * escaped. Numbers of the same value share a text, as the server compares them across types. Maps and lists keep their iteration order.
     */
    private static void appendKeyValue(StringBuilder b, Object value) {
        if (value == null || value instanceof Boolean) {
            b.append(value);
        } else if (value instanceof String s) {
            appendQuoted(b, s);
        } else if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte) {
            b.append(((Number) value).longValue());
        } else if (value instanceof Float || value instanceof Double) {
            double d = ((Number) value).doubleValue();

            // 0x1p63 is the first value above the long range
            if (d == Math.rint(d) && d >= Long.MIN_VALUE && d < 0x1p63) {
                b.append((long) d);
            } else {
                b.append(d);
            }
        } else if (value instanceof Map<?, ?> map) {
            b.append('{');
            String separator = "";

            for (Map.Entry<?, ?> e : map.entrySet()) {
                b.append(separator);
                appendQuoted(b, String.valueOf(e.getKey()));
                b.append(':');
                appendKeyValue(b, e.getValue());
                separator = ",";
            }

            b.append('}');
        } else if (value instanceof Iterable<?> values) {
            b.append('[');
            String separator = "";

            for (Object o : values) {
                b.append(separator);
                appendKeyValue(b, o);
                separator = ",";
            }

            b.append(']');
        } else if (BinaryData.genericBytesOf(value) != null) {
            b.append("bytes:").append(Base64.getEncoder().encodeToString(BinaryData.genericBytesOf(value)));
        } else if (value instanceof Binary binary) {
            // GH-626: another subtype is another value
            b.append("bytes").append(binary.getType() & 0xff).append(':').append(Base64.getEncoder().encodeToString(binary.getData()));
        } else if (value.getClass().isArray()) {
            b.append('[');

            for (int i = 0; i < Array.getLength(value); i++) {
                if (i > 0) {
                    b.append(',');
                }

                appendKeyValue(b, Array.get(value, i));
            }

            b.append(']');
        } else if (value instanceof Expr expr) {
            appendKeyValue(b, expr.toQueryObject());
        } else if (value instanceof MorphiumId || value instanceof ObjectId) {
            // the same hex matches the same documents
            b.append("id:").append(value);
        } else if (value instanceof Date date) {
            b.append("Date:").append(date.getTime());
        } else if (value instanceof Pattern pattern) {
            b.append("Pattern:").append(pattern.flags()).append(':');
            appendQuoted(b, pattern.pattern());
        } else if (value instanceof Enum<?> e) {
            b.append(e.getDeclaringClass().getName()).append(':').append(e.name());
        } else if (value instanceof BigDecimal || value instanceof Decimal128 || value instanceof UUID || value instanceof Character || value instanceof MongoTimestamp
            || value instanceof MongoMinKey || value instanceof MongoMaxKey || value instanceof Temporal) {
            // toString() of these contains all that distinguishes two values, the min and max key have no state
            b.append(value.getClass().getName()).append(':');

            if (!(value instanceof MongoMinKey || value instanceof MongoMaxKey)) {
                appendQuoted(b, value.toString());
            }
        } else {
            // a wrong hit would be worse than none
            b.append(value.getClass().getName()).append('#').append(UNKNOWN_KEY_VALUES.incrementAndGet());
        }
    }

    private static void appendQuoted(StringBuilder b, String s) {
        b.append('"');

        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);

            if (c == '"' || c == '\\') {
                b.append('\\');
            }

            b.append(c);
        }

        b.append('"');
    }

    /**
     * Appends the collation part of a cache key: nothing for a null or empty collation, otherwise
     * " collation:{key=value,...}" with the keys sorted and the values through String.valueOf.
     */
    public static String appendCollation(String key, Map<String, Object> collation) {
        if (collation == null || collation.isEmpty()) {
            return key;
        }

        List<String> keys = new ArrayList<>(collation.keySet());
        Collections.sort(keys);
        StringBuilder b = new StringBuilder(key);
        b.append(" collation:{");

        for (int i = 0; i < keys.size(); i++) {
            if (i > 0) {
                b.append(",");
            }

            String k = keys.get(i);
            b.append(k).append("=").append(String.valueOf(collation.get(k)));
        }

        b.append("}");
        return b.toString();
    }



    public static Map<String, Object> getNoExprMap(Map<Object, Object> map) {
        Map<String, Object> ret = new LinkedHashMap<>();
        for (Map.Entry<Object, Object> e : map.entrySet()) {
            String k = e.getKey().toString();
            if (e.getValue() instanceof Expr) {
                ret.put(k, ((Expr) e.getValue()).toQueryObject());
            } else {
                ret.put(k, e.getValue());
            }
        }
        return ret;
    }

    public static Map<String, Object> getQueryObjectMap(Map<String, Expr> exprMap) {
        Map<String, Object> ret = new LinkedHashMap<>();
        for (Map.Entry<String, Expr> e : exprMap.entrySet()) {
            ret.put(e.getKey(), e.getValue().toQueryObject());
        }
        return ret;
    }
}
