package de.caluga.morphium.driver.inmem;

import java.util.List;
import java.util.Map;
import java.util.Set;

import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * A dotted path may have at most 255 dots. It is checked before the path is split or applied: that work grows with the square of the length, and
 * a long path creates a document as deep as the path. One limit everywhere, deliberately not the limits of mongod per place.
 */
final class PathLimit {

    static final int MAX_DOTS = 255;
    /** update keys and index keys */
    static final int KEY = 10396001;
    static final int FILTER = 5729100;
    static final int OTHER = 15;

    /** stage options whose string value is a path without a leading $ */
    private static final Set<String> PATH_VALUES = Set.of("$unset", "localField", "foreignField", "connectFromField", "connectToField", "as", "on",
            "field", "partitionByFields");

    private PathLimit() {
    }

    static boolean isPathError(Object code) {
        return Integer.valueOf(KEY).equals(code) || Integer.valueOf(FILTER).equals(code);
    }

    static void check(String path, int code) {
        check(path, code, "");
    }

    private static void check(String path, int code, String prefix) {
        int dots = 0;

        for (int i = path.indexOf('.'); i >= 0; i = path.indexOf('.', i + 1)) {
            if (++dots > MAX_DOTS) {
                MorphiumDriverException ex = new MorphiumDriverException(prefix
                        + (code == KEY ? "Field paths cannot contain more than " + MAX_DOTS + " '.'" : "FieldPath is too long"));
                ex.setMongoCode(code);
                throw ex;
            }
        }
    }

    static void checkFilter(Map<?, ?> filter) {
        checkFilter(filter, "");
    }

    static void checkArrayFilter(Map<?, ?> filter) {
        checkFilter(filter, "Error parsing array filter :: caused by :: ");
    }

    /** the field names of a filter, also those of sub-filters; values that are compared are not paths */
    private static void checkFilter(Map<?, ?> filter, String prefix) {
        if (filter == null) {
            return;
        }

        for (Map.Entry<?, ?> entry : filter.entrySet()) {
            String key = String.valueOf(entry.getKey());
            Object value = entry.getValue();

            if (key.equals("$expr")) {
                checkExpression(value, FILTER, prefix);
            } else if (key.startsWith("$")) {
                // $and, $or, $nor, $not and, inside a field condition, $elemMatch and $all
                checkSubFilters(value, prefix);
            } else {
                check(key, FILTER, prefix);

                if (value instanceof Map<?, ?> condition && condition.keySet().stream().anyMatch(k -> String.valueOf(k).startsWith("$"))) {
                    checkFilter(condition, prefix);
                }
            }
        }
    }

    private static void checkSubFilters(Object value, String prefix) {
        if (value instanceof Map<?, ?> map) {
            checkFilter(map, prefix);
        } else if (value instanceof List<?> list) {
            for (Object member : list) {
                if (member instanceof Map<?, ?> map) {
                    checkFilter(map, prefix);
                }
            }
        }
    }

    /** field names and "$a.b" references of a pipeline, a projection or an expression */
    static void checkExpression(Object expression, int code) {
        checkExpression(expression, code, "");
    }

    private static void checkExpression(Object expression, int code, String prefix) {
        if (expression instanceof String s) {
            if (s.startsWith("$")) {
                check(s, code, prefix);
            }
        } else if (expression instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                String key = String.valueOf(entry.getKey());
                Object value = entry.getValue();
                check(key, code, prefix);

                if (key.equals("$literal")) {
                    continue;
                }

                if (key.equals("$match") && value instanceof Map<?, ?> filter) {
                    // the compared values of a $match are no references
                    checkMatch(filter, code, prefix);
                    continue;
                }

                if (PATH_VALUES.contains(key)) {
                    checkPathValue(value, code, prefix);
                }

                checkExpression(value, code, prefix);
            }
        } else if (expression instanceof List<?> list) {
            for (Object member : list) {
                checkExpression(member, code, prefix);
            }
        }
    }

    private static void checkPathValue(Object value, int code, String prefix) {
        if (value instanceof String s) {
            check(s, code, prefix);
        } else if (value instanceof List<?> list) {
            for (Object member : list) {
                if (member instanceof String s) {
                    check(s, code, prefix);
                }
            }
        }
    }

    /** a $match stage: its filter, with the code of a pipeline */
    private static void checkMatch(Map<?, ?> filter, int code, String prefix) {
        try {
            checkFilter(filter, prefix);
        } catch (MorphiumDriverException e) {
            MorphiumDriverException ex = new MorphiumDriverException(e.getMessage());
            ex.setMongoCode(code);
            throw ex;
        }
    }
}
