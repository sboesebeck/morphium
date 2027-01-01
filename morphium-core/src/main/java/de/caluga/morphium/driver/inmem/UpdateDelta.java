package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a pipeline-style update changed, as mongod logs it: a delta of the two documents (updated and removed fields, truncated arrays), or the
 * whole new document if the delta is not smaller. The sizes are those of the delta of the oplog of mongod, values are compared as their BSON
 * encoding (1 and 1.0 differ, and so does another order of the fields).
 */
final class UpdateDelta {
    /** mongod writes the delta only if it is smaller than the new document by more than this */
    private static final int PADDING = 15;

    final Map<String, Object> updatedFields = new LinkedHashMap<>();
    final List<String> removedFields = new ArrayList<>();
    final List<Map<String, Object>> truncatedArrays = new ArrayList<>();
    /** the change is a "replace" event */
    final boolean replacement;

    private UpdateDelta(Map<String, Object> before, Map<String, Object> after) {
        int size = document("", before, after);
        replacement = size + PADDING >= BsonEncoder.documentSizeOrZero(after);
    }

    /** null if both documents have the same BSON encoding */
    static UpdateDelta of(Map<String, Object> before, Map<String, Object> after) {
        return same(before, after) ? null : new UpdateDelta(before, after);
    }

    private static boolean same(Object a, Object b) {
        if (a == b) {
            return true;
        }

        if (a == null || b == null) {
            return false;
        }

        if (a instanceof String || a instanceof Integer || a instanceof Long || a instanceof Boolean || a instanceof Double) {
            return a.equals(b);
        }

        byte[] first = encoded(a);
        byte[] second = encoded(b);
        return first == null || second == null ? a.equals(b) : Arrays.equals(first, second);
    }

    /** null for a value the encoder does not know */
    private static byte[] encoded(Object value) {
        try {
            return BsonEncoder.encodeDocument(Collections.singletonMap("v", value));
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** the bytes of the value in a document: without the length, type, name "v" and end of the wrapper */
    private static int valueSize(Object value) {
        byte[] bytes = encoded(value);
        return bytes == null ? 0 : bytes.length - 8;
    }

    private static int element(String name, int valueSize) {
        return 1 + name.getBytes(StandardCharsets.UTF_8).length + 1 + valueSize;
    }

    /** a section of the delta, "d", "u" or "i" */
    private static int section(int elements) {
        return elements == 0 ? 0 : element("d", 4 + elements + 1);
    }

    /**
     * Collects the changes of a document and answers the size of its delta. A field stays where it is as long as the new document has the same
     * names in the same order; another one is deleted there and, if the new document still has it, added at the end.
     */
    @SuppressWarnings("unchecked")
    private int document(String prefix, Map<String, Object> before, Map<String, Object> after) {
        List<Map.Entry<String, Object>> old = new ArrayList<>(before.entrySet());
        List<Map.Entry<String, Object>> next = new ArrayList<>(after.entrySet());
        int deleted = 0;
        int updated = 0;
        int inserted = 0;
        int sub = 0;
        int i = 0;
        int j = 0;

        while (i < old.size() && j < next.size()) {
            String name = old.get(i).getKey();

            if (name.equals(next.get(j).getKey())) {
                Object was = old.get(i).getValue();
                Object is = next.get(j).getValue();

                if (!same(was, is)) {
                    int nested = nested(prefix + name, was, is);

                    if (nested < 0) {
                        updatedFields.put(prefix + name, is);
                        updated += element(name, valueSize(is));
                    } else {
                        sub += element("s" + name, nested);
                    }
                }

                i++;
                j++;
            } else {
                if (!after.containsKey(name)) {
                    removedFields.add(prefix + name);
                }

                deleted += element(name, 1);
                i++;
            }
        }

        for (; i < old.size(); i++) {
            String name = old.get(i).getKey();

            if (!after.containsKey(name)) {
                removedFields.add(prefix + name);
            }

            deleted += element(name, 1);
        }

        for (; j < next.size(); j++) {
            updatedFields.put(prefix + next.get(j).getKey(), next.get(j).getValue());
            inserted += element(next.get(j).getKey(), valueSize(next.get(j).getValue()));
        }

        return 4 + section(deleted) + section(updated) + section(inserted) + sub + 1;
    }

    /** the size of the delta of two documents or arrays, which is then collected, or -1 if the new value is taken as a whole */
    @SuppressWarnings("unchecked")
    private int nested(String path, Object was, Object is) {
        if (!(was instanceof Map && is instanceof Map) && !(was instanceof List && is instanceof List)) {
            return -1;
        }

        int updates = updatedFields.size();
        int removals = removedFields.size();
        int truncations = truncatedArrays.size();
        List<String> added = new ArrayList<>(updatedFields.keySet());
        int size = was instanceof Map ? document(path + ".", (Map<String, Object>) was, (Map<String, Object>) is)
                   : array(path, (List<Object>) was, (List<Object>) is);

        if (size < valueSize(is)) {
            return size;
        }

        if (updatedFields.size() > updates) {
            updatedFields.keySet().retainAll(added);
        }

        removedFields.subList(removals, removedFields.size()).clear();
        truncatedArrays.subList(truncations, truncatedArrays.size()).clear();
        return -1;
    }

    private int array(String path, List<Object> before, List<Object> after) {
        // "a": true marks the delta of an array
        int size = 4 + element("a", 1) + 1;

        if (after.size() < before.size()) {
            truncatedArrays.add(Doc.of("field", path, "newSize", after.size()));
            size += element("l", 4);
        }

        for (int i = 0; i < after.size(); i++) {
            Object is = after.get(i);

            if (i < before.size() && same(before.get(i), is)) {
                continue;
            }

            int nested = i < before.size() ? nested(path + "." + i, before.get(i), is) : -1;

            if (nested < 0) {
                updatedFields.put(path + "." + i, is);
                size += element("u" + i, valueSize(is));
            } else {
                size += element("s" + i, nested);
            }
        }

        return size;
    }
}
