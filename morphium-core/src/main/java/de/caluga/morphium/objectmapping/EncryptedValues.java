package de.caluga.morphium.objectmapping;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.bson.types.ObjectId;
import org.json.simple.parser.JSONParser;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.MorphiumException;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.encryption.EncryptionKeyProvider;

/**
 * The plain form of an {@code @Encrypted} field. A String is encrypted as it is, every other value as the JSON text of its stored form. JSON does not know a Date, so a
 * Date is written as {@code {"$date": millis}}; 7.0 reads the unquoted {@code Date.toString()} that 6.x wrote, too (without milliseconds, 6.x did not write them).
 * The keys are looked up here as well, so that a missing key is reported with its name and the field.
 */
public final class EncryptedValues {
    private static final String DATE = "$date";
    private static final Pattern OLD_DATE = Pattern.compile(
                    "(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) (?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) \\d{2} \\d{2}:\\d{2}:\\d{2} [^ ,}\\]]+ \\d{4,}");

    private EncryptedValues() {
    }

    /** the key to write with: the key name of the annotation as it is */
    public static byte[] encryptionKey(EncryptionKeyProvider provider, Encrypted enc, Class<?> type, String field) {
        String name = enc.keyName();
        byte[] key;

        try {
            key = provider.getEncryptionKey(name);
        } catch (RuntimeException e) {
            throw new MorphiumException(missing("encryption", "'" + name + "'", type, field), e);
        }

        if (key == null) {
            throw new MorphiumException(missing("encryption", "'" + name + "'", type, field));
        }

        return key;
    }

    /**
     * The key to read with. Without a key name, writing uses the name {@code "."}, reading has always asked for the name of the class: that one is used if the
     * provider has it, otherwise {@code "."}. Only the presence of a key decides, never the result of a decryption.
     */
    public static byte[] decryptionKey(EncryptionKeyProvider provider, Encrypted enc, Class<?> type, String field) {
        String name = enc.keyName();
        String asked = "'" + name + "'";

        if (name.equals(".")) {
            asked = "'" + type.getName() + "' or '.'";

            try {
                byte[] key = provider.getDecryptionKey(type.getName());

                if (key != null) {
                    return key;
                }
            } catch (RuntimeException e) {
                // a provider may throw for an unknown name: it has no key of the class name
            }
        }

        byte[] key;

        try {
            key = provider.getDecryptionKey(name);
        } catch (RuntimeException e) {
            throw new MorphiumException(missing("decryption", asked, type, field), e);
        }

        if (key == null) {
            throw new MorphiumException(missing("decryption", asked, type, field));
        }

        return key;
    }

    private static String missing(String kind, String names, Class<?> type, String field) {
        return "No " + kind + " key " + names + " for the @Encrypted field '" + field + "' of " + type.getName();
    }

    /** the stored form of a value, ready for the JSON writer. The value itself is written as before, only what is inside of it is made readable */
    public static Object jsonForm(Object value, boolean nested) {
        if (value instanceof Date d) {
            Map<String, Object> ret = new LinkedHashMap<>();
            ret.put(DATE, d.getTime());
            return ret;
        }

        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> ret = new LinkedHashMap<>();
            map.forEach((k, v) -> ret.put(k, jsonForm(v, true)));
            return ret;
        }

        if (value instanceof Collection<?> || value instanceof Object[]) {
            List<Object> ret = new ArrayList<>();

            for (Object o : value instanceof Collection<?> c ? c : java.util.Arrays.asList((Object[]) value)) {
                ret.add(jsonForm(o, true));
            }

            return ret;
        }

        // the JSON writer writes these bare: a value of its own is read that way, inside of a document it is no JSON
        if (nested && (value instanceof UUID || value instanceof Character)) {
            return value.toString();
        }

        return value;
    }

    /**
     * The decrypted text as the value that the document would hold without encryption, so that the field can be read like any other.
     *
     * @param helper used to find the fields of embedded documents
     */
    public static Object decode(AnnotationAndReflectionHelper helper, Field field, String text) {
        Class<?> type = field.getType();

        if (type == char.class) {
            return character(text);
        }

        if (type == String.class || type == UUID.class) {
            return text;
        }

        String trimmed = text.trim();

        // a field that can hold a String (Object, Serializable...): only a document or a list is parsed, as before
        if (type.isAssignableFrom(String.class) && !trimmed.startsWith("{") && !trimmed.startsWith("[")) {
            return text;
        }

        Object parsed;

        try {
            parsed = new JSONParser().parse(text);
        } catch (Exception e) {
            try {
                parsed = new JSONParser().parse(quoteOldDates(text));
            } catch (Exception stillNotJson) {
                return text;
            }
        }

        return retype(helper, revive(parsed), field.getGenericType());
    }

    /** a char is stored as {@code {"value": code}}; anything else that is not one character is left as it is */
    private static Object character(String text) {
        try {
            if (new JSONParser().parse(text) instanceof Map<?, ?> map && map.get("value") instanceof Number code) {
                return (char) code.intValue();
            }
        } catch (Exception e) {
            // not JSON: the character itself
        }

        return text.length() == 1 ? (Object) text.charAt(0) : text;
    }

    /** replaces every unquoted Date.toString() by the form this class writes */
    private static String quoteOldDates(String text) {
        StringBuilder out = new StringBuilder();
        Matcher m = OLD_DATE.matcher(text);
        boolean quoted = false;
        int i = 0;

        while (i < text.length()) {
            char c = text.charAt(i);

            if (quoted) {
                if (c == '\\' && i + 1 < text.length()) {
                    out.append(c).append(text.charAt(i + 1));
                    i += 2;
                    continue;
                }

                quoted = c != '"';
            } else if (c == '"') {
                quoted = true;
            } else if (m.region(i, text.length()).lookingAt()) {
                Date date = oldDate(m.group());

                if (date != null) {
                    out.append("{\"").append(DATE).append("\":").append(date.getTime()).append('}');
                    i = m.end();
                    continue;
                }
            }

            out.append(c);
            i++;
        }

        return out.toString();
    }

    private static Date oldDate(String text) {
        try {
            return new SimpleDateFormat("EEE MMM dd HH:mm:ss zzz yyyy", Locale.US).parse(text);
        } catch (ParseException e) {
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private static Object revive(Object value) {
        if (value instanceof Map<?, ?> map) {
            if (map.size() == 1 && map.get(DATE) instanceof Number millis) {
                return new Date(millis.longValue());
            }

            ((Map<Object, Object>) map).replaceAll((k, v) -> revive(v));
        } else if (value instanceof List<?> list) {
            ((List<Object>) list).replaceAll(EncryptedValues::revive);
        }

        return value;
    }

    /** JSON has no ids: a String where an id is declared becomes one, also inside of lists, maps and embedded documents */
    @SuppressWarnings("unchecked")
    private static Object retype(AnnotationAndReflectionHelper helper, Object value, Type type) {
        Class<?> raw = type instanceof Class<?> c ? c : type instanceof ParameterizedType p && p.getRawType() instanceof Class<?> r ? r : null;

        if (raw == null || value == null) {
            return value;
        }

        if (value instanceof String s && ObjectId.isValid(s)) {
            if (raw == MorphiumId.class) {
                return new MorphiumId(s);
            }

            if (raw == ObjectId.class) {
                return new ObjectId(s);
            }
        } else if (value instanceof List<?> list) {
            Type element = raw.isArray() ? raw.getComponentType() : type instanceof ParameterizedType p ? p.getActualTypeArguments()[0] : null;

            if (element != null) {
                ((List<Object>) list).replaceAll(o -> retype(helper, o, element));
            }
        } else if (value instanceof Map<?, ?> map) {
            if (Map.class.isAssignableFrom(raw)) {
                if (type instanceof ParameterizedType p) {
                    ((Map<Object, Object>) map).replaceAll((k, v) -> retype(helper, v, p.getActualTypeArguments()[1]));
                }
            } else {
                ((Map<Object, Object>) map).replaceAll((k, v) -> {
                    Field f = helper.getFieldOrNull(raw, String.valueOf(k));
                    return f == null || Modifier.isStatic(f.getModifiers()) ? v : retype(helper, v, f.getGenericType());
                });
            }
        }

        return value;
    }
}
