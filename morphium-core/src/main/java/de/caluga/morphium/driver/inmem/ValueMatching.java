package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.MongoType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.text.Collator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * GH-401: the operators that look at more than one value of a field, shared by {@link QueryHelper} and {@link CompiledQuery}:
 * array operands (the whole array first, then the elements), arrays on a dotted path, {@code $type} and the {@code $bits}
 * operators. Messages and codes as MongoDB 9 answers.
 */
final class ValueMatching {

    /** the operators that make the operand of $elemMatch a filter on fields */
    private static final Set<String> LOGICAL = Set.of("$and", "$or", "$nor");

    private ValueMatching() {
    }

    // ---- which conditions are evaluated against all candidates ----------------------------------------------------------

    /** true when {@code operand} of {@code op} holds an array or a document, so that values have to be compared as a whole */
    static boolean hasStructuredOperand(String op, Object operand) {
        return switch (op) {
            case "$eq", "$ne" -> operand instanceof List || operand instanceof Map;
            case "$gt", "$gte", "$lt", "$lte" -> operand instanceof List;
            case "$in", "$nin" -> QueryHelper.isValueList(operand)
                && QueryHelper.asValueList(operand).stream().anyMatch(v -> v instanceof List || v instanceof Map);
            default -> false;
        };
    }

    /** the operators that a dotted path through an array answers from the candidates */
    static boolean traverses(String op, Object operand) {
        return switch (op) {
            case "$eq", "$ne", "$gt", "$gte", "$lt", "$lte" -> operand != null;
            case "$in", "$nin" -> QueryHelper.isValueList(operand) && QueryHelper.asValueList(operand).stream().noneMatch(Objects::isNull);
            case "$regex", "$regularExpression" -> true;
            default -> false;
        };
    }

    /** true when a part of the path before its last segment is an array */
    static boolean crossesArray(Map<String, Object> doc, String[] path) {
        Object current = doc;

        for (int i = 0; i < path.length - 1; i++) {
            if (!(current instanceof Map<?, ?> m)) {
                return false;
            }

            current = m.get(path[i]);

            if (current instanceof List) {
                return true;
            }
        }

        return false;
    }

    /**
     * The values a condition on {@code key} is asked for: the value and, of an array, its elements, along every array of a
     * dotted path. A missing field is one null.
     */
    static List<Object> candidates(Map<String, Object> doc, String key, String[] path) {
        if (path == null) {
            Object value = doc.get(key);

            if (value instanceof List<?> list) {
                List<Object> ret = new ArrayList<>(list);
                ret.add(value);
                return ret;
            }

            return Arrays.asList(value);
        }

        QueryHelper.LookupResult lookup = QueryHelper.resolveValuesForPath(doc, path, 0);
        return lookup.pathExists ? lookup.values : Arrays.asList((Object) null);
    }

    // ---- ranges bounded by MinKey or MaxKey ------------------------------------------------------------------------------

    /** a range operator with MinKey or MaxKey compares across the types, unlike every other operand (no type bracketing) */
    static boolean isExtremeRange(String op, Object operand) {
        return (operand instanceof MongoMinKey || operand instanceof MongoMaxKey)
               && ("$gt".equals(op) || "$gte".equals(op) || "$lt".equals(op) || "$lte".equals(op));
    }

    /** true when one of the candidates, the field as a whole, one of its elements or null for a missing field, is in the range */
    static boolean matchesExtremeRange(String op, Object operand, List<Object> candidates) {
        boolean greater = op.startsWith("$gt");
        boolean orEqual = op.endsWith("e");

        for (Object c : candidates) {
            int order = BsonOrder.compare(c, operand);

            if (greater ? order > 0 || orEqual && order == 0 : order < 0 || orEqual && order == 0) {
                return true;
            }
        }

        return false;
    }

    // ---- equality with null ---------------------------------------------------------------------------------------------

    /** true when the condition can be met by a null or a missing field */
    static boolean asksForNull(String op, Object operand) {
        return switch (op) {
            case "$eq", "$ne" -> operand == null;
            case "$in", "$nin" -> QueryHelper.isValueList(operand) && QueryHelper.asValueList(operand).stream().anyMatch(Objects::isNull);
            default -> false;
        };
    }

    /**
     * The candidates of a condition that asks for null: a field that is missing in a document on the path is null, and so is
     * the path below a scalar field. An array without a document on the way contributes nothing, neither does a scalar that
     * is an element of an array. A numeric segment is a position and also the name of a field in the documents of the array.
     */
    static List<Object> nullCandidates(Map<String, Object> doc, String key, String[] path) {
        if (path == null) {
            return candidates(doc, key, null);
        }

        List<Object> ret = new ArrayList<>();
        collectForNull(doc, path, 0, false, ret);
        return ret;
    }

    private static void collectForNull(Object current, String[] path, int position, boolean element, List<Object> into) {
        if (position == path.length) {
            // an array addressed by its position is one value, an array in a field is its elements and itself
            if (current instanceof List<?> list && !element) {
                into.addAll(list);
            }

            into.add(current);
        } else if (current instanceof Map<?, ?> m) {
            if (m.containsKey(path[position])) {
                collectForNull(m.get(path[position]), path, position + 1, false, into);
            } else {
                into.add(null);
            }
        } else if (current instanceof List<?> list) {
            int index = position(path[position]);

            if (index >= 0 && index < list.size()) {
                collectForNull(list.get(index), path, position + 1, true, into);
            }

            for (Object o : list) {
                if (o instanceof Map) {
                    collectForNull(o, path, position, true, into);
                }
            }
        } else if (!element) {
            into.add(null);
        }
    }

    /** the array position a path segment stands for, -1 for a name */
    private static int position(String segment) {
        if (segment.isEmpty() || !segment.chars().allMatch(Character::isDigit)) {
            return -1;
        }

        return segment.length() < 10 ? Integer.parseInt(segment) : Integer.MAX_VALUE;
    }

    static boolean matches(String op, Object operand, Pattern regex, List<Object> candidates, Collator coll) {
        switch (op) {
            case "$eq":
                return anyEquals(candidates, operand, coll);

            case "$ne":
                return !anyEquals(candidates, operand, coll);

            case "$in":
                return anyIn(candidates, QueryHelper.asValueList(operand), coll);

            case "$nin":
                return !anyIn(candidates, QueryHelper.asValueList(operand), coll);

            case "$regex":
            case "$regularExpression":
                return regex != null && anyMatches(candidates, regex);

            case "$gt":
            case "$gte":
            case "$lt":
            case "$lte": {
                boolean greater = op.startsWith("$gt");
                boolean orEqual = op.endsWith("e");

                for (Object c : candidates) {
                    if (operand instanceof List) {
                        // an array is compared with arrays only (type bracketing)
                        if (c instanceof List) {
                            int order = BsonOrder.compare(c, operand);

                            if (greater ? order > 0 || orEqual && order == 0 : order < 0 || orEqual && order == 0) {
                                return true;
                            }
                        }
                    } else if (c != null && !(c instanceof List)
                               && (greater ? QueryHelper.compareGreaterThan(c, operand, orEqual ? 0 : 1, coll)
                                   : QueryHelper.compareLessThan(c, operand, orEqual ? 0 : -1, coll))) {
                        return true;
                    }
                }

                return false;
            }

            default:
                throw new IllegalStateException("unreachable: " + op);
        }
    }

    private static boolean anyEquals(List<Object> candidates, Object operand, Collator coll) {
        for (Object c : candidates) {
            if (QueryHelper.compareValues(c, operand, coll)) {
                return true;
            }
        }

        return false;
    }

    private static boolean anyIn(List<Object> candidates, List<?> wanted, Collator coll) {
        for (Object w : wanted) {
            if (w instanceof Pattern) {
                if (anyMatches(candidates, QueryHelper.regexElements(List.of(w)).get(0))) {
                    return true;
                }
            } else if (anyEquals(candidates, w, coll)) {
                return true;
            }
        }

        return false;
    }

    /** the elements of an array are candidates of their own; an array never matches a regular expression */
    private static boolean anyMatches(List<Object> candidates, Pattern pattern) {
        for (Object c : candidates) {
            if (c != null && !(c instanceof List) && pattern.matcher(c.toString()).find()) {
                return true;
            }
        }

        return false;
    }

    // ---- $all -----------------------------------------------------------------------------------------------------------

    /**
     * The conditions that {@code $all} stands for, each to be met on its own: one {@code $eq}, {@code $regex} or
     * {@code $elemMatch} per element. Empty when nothing can match: no array, or an empty array.
     */
    static List<Map<String, Object>> allConditions(Object operand) {
        if (!(operand instanceof List<?> wanted)) {
            return List.of();
        }

        List<Map<String, Object>> conditions = new ArrayList<>(wanted.size());

        for (Object o : wanted) {
            if (o instanceof Pattern) {
                conditions.add(Doc.of("$regex", o));
            } else if (o instanceof Map<?, ?> m && m.size() == 1 && m.get("$elemMatch") instanceof Map) {
                conditions.add(Doc.of("$elemMatch", m.get("$elemMatch")));
            } else {
                conditions.add(Doc.of("$eq", o));
            }
        }

        return conditions;
    }

    // ---- $size and $elemMatch -------------------------------------------------------------------------------------------

    /**
     * The values at the end of a path, one per branch through the arrays on the way. An array at the end stays one value:
     * {@code $size} and {@code $elemMatch} ask each array, not the values collected from all of them.
     */
    static List<Object> leaves(Map<String, Object> doc, String key, String[] path) {
        if (path == null) {
            return Collections.singletonList(doc.get(key));
        }

        List<Object> ret = new ArrayList<>(1);
        collectLeaves(doc, path, 0, ret);
        return ret;
    }

    private static void collectLeaves(Object current, String[] path, int position, List<Object> into) {
        if (position == path.length) {
            into.add(current);
        } else if (current instanceof Map<?, ?> m) {
            if (m.containsKey(path[position])) {
                collectLeaves(m.get(path[position]), path, position + 1, into);
            }
        } else if (current instanceof List<?> list) {
            int index = position(path[position]);

            if (index >= 0) {
                if (index < list.size()) {
                    collectLeaves(list.get(index), path, position + 1, into);
                }
            } else {
                for (Object element : list) {
                    if (element instanceof Map) {
                        collectLeaves(element, path, position, into);
                    }
                }
            }
        }
    }

    static boolean matchesSize(Map<String, Object> doc, String key, String[] path, Object size) {
        if (size instanceof Number n) {
            for (Object leaf : leaves(doc, key, path)) {
                if (leaf instanceof List<?> list && list.size() == n.doubleValue()) {
                    return true;
                }
            }
        }

        return false;
    }

    /** true when an array at the end of the path has an element that meets {@code condition} */
    static boolean matchesElement(Map<String, Object> doc, String key, String[] path, Predicate<Object> condition) {
        for (Object leaf : leaves(doc, key, path)) {
            if (leaf instanceof List<?> list) {
                for (Object element : list) {
                    if (condition.test(element)) {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    /**
     * What {@code $elemMatch} asks of one element. With operators ({@code {$gt: 1}}) the element is the value itself; an
     * array is not opened once more. With field names (or {@code $and}, {@code $or}, {@code $nor}) the element has to be a
     * document or an array, whose positions are the field names.
     */
    static Predicate<Object> elementCondition(Object spec, Map<String, Object> collation) {
        if (!(spec instanceof Map)) {
            return element -> false;
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> conditions = (Map<String, Object>) spec;
        String first = conditions.isEmpty() ? "" : conditions.keySet().iterator().next();

        if (first.startsWith("$") && !FilterSyntax.QUERY_KEYS.contains(first)) {
            return valueCondition(conditions, collation);
        }

        CompiledQuery filter = CompiledQuery.compile(conditions, collation);
        return element -> {
            if (element instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> document = (Map<String, Object>) element;
                return filter.matches(document);
            }

            if (element instanceof List<?> list) {
                Map<String, Object> byPosition = new LinkedHashMap<>();

                for (int i = 0; i < list.size(); i++) {
                    byPosition.put(Integer.toString(i), list.get(i));
                }

                return filter.matches(byPosition);
            }

            return false;
        };
    }

    private static Predicate<Object> valueCondition(Map<String, Object> operators, Map<String, Object> collation) {
        Predicate<Object> all = element -> true;

        for (String op : operators.keySet()) {
            if (!"$options".equals(op)) {
                all = all.and(valueOperator(op, operators, collation));
            }
        }

        return all;
    }

    /** one operator on a value that is taken as it is; a value that is no array answers like a field of a document */
    private static Predicate<Object> valueOperator(String op, Map<String, Object> operators, Map<String, Object> collation) {
        Object operand = operators.get(op);

        if ("$not".equals(op)) {
            Map<String, Object> inner = operand instanceof Pattern ? Doc.of("$regex", operand) : asConditions(operand);
            return valueCondition(inner, collation).negate();
        }

        if ("$elemMatch".equals(op)) {
            Predicate<Object> condition = elementCondition(operand, collation);
            return element -> element instanceof List<?> list && list.stream().anyMatch(condition);
        }

        if ("$all".equals(op)) {
            List<Map<String, Object>> conditions = allConditions(operand);
            Predicate<Object> all = element -> !conditions.isEmpty();

            for (Map<String, Object> condition : conditions) {
                all = all.and(valueCondition(condition, collation));
            }

            return all;
        }

        Map<String, Object> single = Doc.of(op, operand);

        if (op.startsWith("$reg") && operators.containsKey("$options")) {
            single.put("$options", operators.get("$options"));
        }

        CompiledQuery asField = CompiledQuery.compile(Doc.of("v", single), collation);
        Collator coll = QueryHelper.getCollator(collation);
        return element -> {
            if (!(element instanceof List<?> list)) {
                return asField.matches(Collections.singletonMap("v", element));
            }

            return switch (op) {
                case "$eq", "$ne", "$in", "$nin", "$gt", "$gte", "$lt", "$lte" -> matches(op, operand, null, Collections.singletonList(element), coll);
                case "$regex", "$regularExpression", "$mod", "$bitsAllClear", "$bitsAllSet", "$bitsAnyClear", "$bitsAnySet" -> false;
                case "$type" -> parseTypes("$elemMatch", operand).stream().anyMatch(type -> QueryHelper.matchesType(list, type));
                // $exists, $size and what knows arrays of its own (a point for $geoWithin)
                default -> asField.matches(Collections.singletonMap("v", element));
            };
        };
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asConditions(Object o) {
        return (Map<String, Object>) o;
    }

    // ---- $type ----------------------------------------------------------------------------------------------------------

    static Set<MongoType> parseTypes(String field, Object spec) {
        List<?> specs = spec instanceof List<?> l ? l : Arrays.asList(spec);

        if (specs.isEmpty()) {
            throw refused(9, field + " must match at least one type");
        }

        Set<MongoType> types = EnumSet.noneOf(MongoType.class);

        for (Object t : specs) {
            if (t instanceof Number n) {
                double d = n.doubleValue();
                int code = (int) d;

                if (d != code || !(code == -1 || code == 127 || code >= 1 && code <= 19)) {
                    throw refused(2, "Invalid numerical type code: " + n + (d == 0 ? ". Instead use {$exists:false}." : ""));
                }

                types.add(MongoType.findByValue(code));
            } else if (t instanceof String s) {
                if ("number".equals(s)) {
                    types.addAll(EnumSet.of(MongoType.DOUBLE, MongoType.INTEGER, MongoType.LONG, MongoType.DECIMAL));
                } else if (MongoType.findByTxt(s) != null) {
                    types.add(MongoType.findByTxt(s));
                } else {
                    throw refused(2, "Unknown type name alias: " + s);
                }
            } else {
                throw refused(14, "type must be represented as a number or a string");
            }
        }

        return types;
    }

    /** $type: the value or an element of an array; "array" is the array itself. A missing field has no type. */
    static boolean matchesTypes(Map<String, Object> doc, String key, String[] path, Set<MongoType> types) {
        if (path == null ? !doc.containsKey(key) : !QueryHelper.resolveValuesForPath(doc, path, 0).pathExists) {
            return false;
        }

        for (Object c : candidates(doc, key, path)) {
            for (MongoType t : types) {
                if (QueryHelper.matchesType(c, t)) {
                    return true;
                }
            }
        }

        return false;
    }

    // ---- $bits ----------------------------------------------------------------------------------------------------------

    static boolean isBitsOperator(String op) {
        return op.startsWith("$bits");
    }

    /** the bit positions a mask asks for */
    static int[] parseBitPositions(String field, String op, Object mask) {
        if (mask instanceof Number n) {
            BigDecimal value = decimalOf(n);

            if (value == null || value.stripTrailingZeros().scale() > 0 || value.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
                throw refused(9, "Expected an integer: " + op + ": " + n);
            }

            if (value.signum() < 0) {
                throw refused(9, "Expected a non-negative number in: " + op + ": " + n);
            }

            long bits = value.longValueExact();
            return java.util.stream.IntStream.range(0, 63).filter(i -> (bits >>> i & 1) != 0).toArray();
        }

        if (mask instanceof List<?> list) {
            int[] positions = new int[list.size()];

            for (int i = 0; i < positions.length; i++) {
                if (!(list.get(i) instanceof Number n)) {
                    throw refused(2, "Failed to parse bit position. Expected a number in: " + i + ": " + list.get(i));
                }

                BigDecimal value = decimalOf(n);

                if (value == null || value.stripTrailingZeros().scale() > 0 || value.abs().compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
                    throw refused(2, "Failed to parse bit position. Expected an integer: " + i + ": " + n);
                }

                if (value.signum() < 0) {
                    throw refused(2, "Failed to parse bit position. Expected a non-negative number in: " + i + ": " + n);
                }

                positions[i] = value.intValueExact();
            }

            return positions;
        }

        byte[] bytes = bytesOf(mask);

        if (bytes != null) {
            return java.util.stream.IntStream.range(0, bytes.length * 8).filter(i -> (bytes[i / 8] >> (i % 8) & 1) != 0).toArray();
        }

        throw refused(2, field + " takes an Array, a number, or a BinData but received: " + op + ": " + mask);
    }

    /** $bitsAllSet and its siblings: the value or an element of an array; only binaries and whole numbers that fit a long take part */
    static boolean matchesBits(Map<String, Object> doc, String key, String[] path, String op, int[] positions) {
        for (Object c : candidates(doc, key, path)) {
            byte[] bytes = bytesOf(c);
            Long number = bytes == null && c instanceof Number n ? wholeLong(n) : null;

            if (bytes == null && number == null) {
                continue;
            }

            int set = 0;

            for (int p : positions) {
                boolean bit = bytes != null ? p / 8 < bytes.length && (bytes[p / 8] >> (p % 8) & 1) != 0
                              // positions above 63 follow the sign
                              : p >= 63 ? number < 0 : (number >> p & 1) != 0;

                if (bit) {
                    set++;
                }
            }

            boolean result = switch (op) {
                case "$bitsAllSet" -> set == positions.length;
                case "$bitsAllClear" -> set == 0;
                case "$bitsAnySet" -> set > 0;
                default -> set < positions.length;
            };

            if (result) {
                return true;
            }
        }

        return false;
    }

    private static byte[] bytesOf(Object o) {
        if (o instanceof byte[] b) {
            return b;
        }

        if (o instanceof org.bson.types.Binary b) {
            return b.getData();
        }

        if (o instanceof UUID u) {
            return ByteBuffer.allocate(16).putLong(u.getMostSignificantBits()).putLong(u.getLeastSignificantBits()).array();
        }

        return null;
    }

    private static Long wholeLong(Number n) {
        if (n instanceof Integer || n instanceof Long || n instanceof Short || n instanceof Byte) {
            return n.longValue();
        }

        BigDecimal value = decimalOf(n);

        if (value == null) {
            return null;
        }

        try {
            return value.longValueExact();
        } catch (ArithmeticException notWholeOrTooLarge) {
            return null;
        }
    }

    /** null for NaN and the infinities */
    private static BigDecimal decimalOf(Number n) {
        if (n instanceof BigDecimal bd) {
            return bd;
        }

        if (n instanceof BigInteger bi) {
            return new BigDecimal(bi);
        }

        if (n instanceof org.bson.types.Decimal128 d) {
            try {
                return d.bigDecimalValue();
            } catch (ArithmeticException e) {
                return null;
            }
        }

        if (n instanceof Double || n instanceof Float) {
            double d = n.doubleValue();
            return Double.isFinite(d) ? new BigDecimal(d) : null;
        }

        return BigDecimal.valueOf(n.longValue());
    }

    private static MorphiumDriverException refused(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }
}
