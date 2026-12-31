package de.caluga.morphium.aggregation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Field paths as aggregation expressions read them (#697). An array on the way collects the values of its elements: an element without
 * the field is left out, a number in the path is no index, an array in an array is not entered. What is not there is {@link #MISSING},
 * which only the places that keep it apart from null see (projections, document literals, {@code $push}, {@code $type}).
 * <p>
 * {@code $sort}, the join keys of {@code $lookup} and {@code $graphLookup} and {@code $unwind} walk a path differently.
 */
public final class ExprPaths {

    /** the value of a path that leads nowhere */
    public static final Object MISSING = new Object() {
        @Override
        public String toString() {
            return "missing";
        }
    };

    private ExprPaths() {
    }

    /** the value at {@code path[from..]} below {@code value} */
    public static Object resolve(Object value, String[] path, int from) {
        while (from < path.length) {
            if (value instanceof Map<?, ?> m) {
                Object next = m.get(path[from]);

                if (next == null && !m.containsKey(path[from])) {
                    return MISSING;
                }

                value = next;
                from++;
            } else if (value instanceof List<?> l) {
                List<Object> ret = new ArrayList<>(l.size());

                for (Object element : l) {
                    if (element instanceof Map) {
                        Object found = resolve(element, path, from);

                        if (found != MISSING) {
                            ret.add(found);
                        }
                    }
                }

                return ret;
            } else {
                return MISSING;
            }
        }

        return value;
    }

    /** the value of the path {@code "a.b"} in the document */
    public static Object get(Map<String, Object> doc, String path) {
        if (path.indexOf('.') < 0) {
            Object ret = doc.get(path);
            return ret == null && !doc.containsKey(path) ? MISSING : ret;
        }

        return resolve(doc, path.split("\\."), 0);
    }
}
