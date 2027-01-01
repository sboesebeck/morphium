package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.aggregation.ExprPaths;
import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * The specification of {@code $project}, {@code $addFields} and {@code $unset} as a tree of field names (#698): a dotted name and the
 * nested form of the same path are one thing, and an array on the way means each of its elements. Parsed once for a stage.
 * <p>
 * The projection of find and the {@code fields} of findAndModify are the same tree with their own operators ($slice, $elemMatch,
 * $meta, the positional "a.$") and rules (#701), parsed once for a command.
 * <p>
 * The document is never changed, everything that differs is a copy.
 */
final class ProjectionSpec {

    private enum Flag {
        INCLUDE, EXCLUDE
    }

    /** "a.$" of find: the element the filter matched */
    private static final Object POSITIONAL = new Object();

    /** {@code $slice} of find: the first or, if negative, the last {@code skip} elements, or {@code limit} elements after {@code skip} */
    private record Slice(int skip, Integer limit) {
    }

    private record ElemMatch(Map<String, Object> condition) {
    }

    /** metadata the InMemoryDriver does not have: the field is not there */
    private record Meta(String name) {
    }

    private record Computed(Object expression) {
    }

    private static final class Node {
        private final Map<String, Object> children = new LinkedHashMap<>();
        private boolean computed;
    }

    /** what an inclusion leaves out altogether */
    private static final Object ABSENT = new Object();

    private final Node root = new Node();
    private final boolean inclusion;
    /** of a $project: whether its first field asks for something, null as long as only _id is flagged */
    private Boolean including;
    /** answers the value of an expression for the document of the stage, {@link ExprPaths#MISSING} if it has none */
    private Function<Object, Object> evaluator;

    /** of a projection of find */
    private final boolean find;
    private Map<String, Object> filter;
    private Map<String, Object> collation;
    private String positionalPath;
    private boolean hasSlice;
    private boolean hasElemMatch;
    /** the element of "a.$" in the document at hand */
    private Map<String, Object> current;
    /** copies a value of the document into the result */
    private Function<Object, Object> copy = Function.identity();

    private ProjectionSpec(Map<String, Object> spec, boolean addFields) {
        this(spec, addFields, false);
    }

    private ProjectionSpec(Map<String, Object> spec, boolean addFields, boolean find) {
        this.find = find;
        parse(root, "", spec, addFields);

        if (addFields) {
            inclusion = false;
        } else if (including != null) {
            inclusion = including;
        } else {
            // only _id, $slice, $elemMatch and $meta: _id: 1 asks, as does $elemMatch without a $slice
            inclusion = root.children.get("_id") == Flag.INCLUDE || hasElemMatch && !hasSlice;
        }

        if (inclusion && !root.children.containsKey("_id")) {
            root.children.put("_id", Flag.INCLUDE);
        }
    }

    static ProjectionSpec project(Map<String, Object> spec) {
        if (spec.isEmpty()) {
            throw error(51272, "Invalid $project :: projection specification must have at least one field");
        }

        return new ProjectionSpec(spec, false);
    }

    /**
     * The projection of a find or the {@code fields} of a findAndModify.
     *
     * @param filter the filter of the command, which says the element "a.$" means
     * @return null if there is nothing to project
     */
    static ProjectionSpec find(Map<String, Object> spec, Map<String, Object> filter, Map<String, Object> sort, Map<String, Object> collation,
                               Function<Object, Object> copy) throws MorphiumDriverException {
        if (spec == null || spec.isEmpty()) {
            return null;
        }

        ProjectionSpec ret = new ProjectionSpec(spec, false, true);
        ret.filter = filter == null ? Map.of() : filter;
        ret.collation = collation;
        ret.copy = copy;

        if (ret.positionalPath != null && ret.hasElemMatch) {
            throw error(31256, "Cannot specify positional operator and $elemMatch.");
        }

        if (ret.positionalPath != null && mentions(ret.filter, "$expr")) {
            throw error(224, "$expr is not allowed in this context");
        }

        ret.checkMeta(ret.root, sort != null && !sort.isEmpty());
        return ret;
    }

    boolean isPositional() {
        return positionalPath != null;
    }

    private void checkMeta(Node node, boolean sorted) {
        for (Object child : node.children.values()) {
            if (child instanceof Node below) {
                checkMeta(below, sorted);
            } else if (child instanceof Meta meta) {
                switch (meta.name()) {
                    case "textScore" -> {
                        if (!mentions(filter, "$text")) {
                            throw error(40218, "query requires text score metadata, but it is not available");
                        }
                    }
                    case "searchScore", "geoNearDistance", "geoNearPoint" -> throw error(40218, "query requires " + meta.name()
                            + " metadata, but it is not available");
                    case "sortKey" -> {
                        if (!sorted) {
                            throw error(2, "cannot use sortKey $meta projection without a sort");
                        }
                    }
                    case "recordId", "indexKey", "randVal", "searchHighlights" -> {
                    }
                    default -> throw error(17308, "Unsupported $meta field: " + meta.name());
                }
            }
        }
    }

    private static boolean mentions(Object filter, String operator) {
        if (filter instanceof Map<?, ?> m) {
            return m.containsKey(operator) || m.values().stream().anyMatch(v -> mentions(v, operator));
        }

        return filter instanceof List<?> l && l.stream().anyMatch(v -> mentions(v, operator));
    }

    static ProjectionSpec addFields(Map<String, Object> spec) {
        return new ProjectionSpec(spec, true);
    }

    /** {@code $unset}: an exclusion of the names, which {@code translate} turns into the stored ones */
    static ProjectionSpec unset(Object names, Function<String, String> translate) {
        Object body = names instanceof Expr e ? e.toQueryObject() : names;

        if (!(body instanceof String) && !(body instanceof List)) {
            throw error(31002, "$unset specification must be a string or an array");
        }

        List<?> list = body instanceof List<?> l ? l : List.of(body);

        if (list.isEmpty()) {
            throw error(31119, "$unset specification must be a string or an array with at least one field");
        }

        Map<String, Object> spec = new LinkedHashMap<>();
        ProjectionSpec ret = new ProjectionSpec(spec, false);

        for (Object name : list) {
            if (!(name instanceof String s)) {
                throw error(31120, "$unset specification must be a string or an array containing only string values");
            }

            ret.put(ret.root, "", translate.apply(s), Flag.EXCLUDE, false);
        }

        return ret;
    }

    private void parse(Node node, String prefix, Map<?, ?> spec, boolean addFields) {
        for (Map.Entry<?, ?> e : spec.entrySet()) {
            String name = String.valueOf(e.getKey());
            Object value = e.getValue();

            if (!prefix.isEmpty()) {
                if (addFields && name.indexOf('.') >= 0) {
                    throw error(40183, "cannot use dotted field name '" + name + "' in a sub object");
                }

                if (addFields && name.startsWith("$")) {
                    throw error(40181, "an expression specification must contain exactly one field, the name of the expression");
                }
            }

            if (find && findLeaf(node, prefix + name, value)) {
                continue;
            }

            // a document that names no operator is the nested form of the paths below
            if (value instanceof Map<?, ?> m && !m.isEmpty() && !String.valueOf(m.keySet().iterator().next()).startsWith("$")) {
                parse(node, prefix + name + ".", m, addFields);
                continue;
            }

            if (value instanceof Map<?, ?> m && m.isEmpty() && !addFields) {
                throw error(51270, "Invalid empty sub-projection: " + prefix + name);
            }

            Object leaf = new Computed(value);

            if (!addFields && isFlag(value)) {
                leaf = isTrue(value) ? Flag.INCLUDE : Flag.EXCLUDE;
            }

            if (!addFields) {
                checkMode(prefix + name, leaf);
            }

            // an operator is parsed once for the stage, not for each document, and refused even if there is none
            if (leaf instanceof Computed && value instanceof Map) {
                leaf = new Computed(Expr.parse(value));
            }

            put(node, "", prefix + name, leaf, addFields);
        }
    }

    /** what only the projection of find knows; false for what it shares with $project */
    @SuppressWarnings("unchecked")
    private boolean findLeaf(Node node, String path, Object value) {
        if (path.isEmpty()) {
            throw error(40352, "FieldPath cannot be constructed with empty string");
        }

        List<String> parts = List.of(path.split("\\.", -1));
        int dollar = parts.indexOf("$");

        if (dollar > 0) {
            positional(node, path, dollar, parts.size(), value);
            return true;
        }

        if (!(value instanceof Map<?, ?> m) || m.keySet().stream().noneMatch(k -> String.valueOf(k).startsWith("$"))) {
            return false;
        }

        if (m.size() > 1) {
            throw error(16410, "FieldPath field names may not start with '$'.");
        }

        Map.Entry<?, ?> operator = m.entrySet().iterator().next();
        Object operand = operator.getValue();
        Object leaf;

        switch (String.valueOf(operator.getKey())) {
            case "$slice" -> {
                Slice slice = slice(operand);

                if (slice == null) {
                    return computedSlice(node, path, value, operand);
                }

                hasSlice = true;
                leaf = slice;
            }
            case "$elemMatch" -> {
                if (path.indexOf('.') >= 0) {
                    throw error(31275, "Cannot use $elemMatch projection on a nested field.");
                }

                if (!(operand instanceof Map)) {
                    throw error(31274, "elemMatch: Invalid argument, object required");
                }

                // the operand is a filter
                FilterSyntax.check(Map.of(path, value), FilterSyntax.Context.PROJECTION);
                hasElemMatch = true;
                leaf = new ElemMatch((Map<String, Object>) operand);
            }
            case "$meta" -> {
                if (!(operand instanceof String s)) {
                    throw error(17307, "$meta only supports string arguments");
                }

                leaf = new Meta(s);
            }
            default -> {
                return computed(node, path, value);
            }
        }

        put(node, "", path, leaf, false);
        return true;
    }

    private boolean computed(Node node, String path, Object value) {
        Object name = ((Map<?, ?>) value).keySet().iterator().next();

        // the parser knows these two, as accumulators: they would fail only for a document
        if ("$push".equals(name) || "$addToSet".equals(name)) {
            throw error(31325, "Unknown expression " + name);
        }

        Expr expression;

        try {
            expression = Expr.parse(value);
        } catch (MorphiumDriverException e) {
            // an unknown operator, or an accumulator that is no expression, has another code in a projection
            if (e.getMongoCode() == null || Integer.valueOf(168).equals(e.getMongoCode())) {
                throw error(31325, "Unknown expression " + name);
            }

            throw e;
        }

        Computed leaf = new Computed(expression);
        checkMode(path, leaf);
        put(node, "", path, leaf, false);
        return true;
    }

    /** a {@code $slice} that is not the one of find is the one of the expressions */
    private boolean computedSlice(Node node, String path, Object value, Object operand) {
        if (!(operand instanceof List<?> l) || l.size() < 2 || l.size() > 3) {
            throw error(28667, "Invalid $slice syntax. The given syntax did not match the find() syntax or the expression syntax");
        }

        Object first = l.get(0);

        if (first instanceof Number || first instanceof Boolean || first instanceof String s && !s.startsWith("$")) {
            throw error(28724, "First argument to $slice must be an array");
        }

        return computed(node, path, value);
    }

    /** null if the operand is not a number or a skip with a positive limit */
    private static Slice slice(Object operand) {
        if (operand instanceof Number n) {
            return new Slice(toInt(n), null);
        }

        if (operand instanceof List<?> l && l.size() == 2 && l.get(0) instanceof Number skip && l.get(1) instanceof Number limit && toInt(limit) > 0) {
            return new Slice(toInt(skip), toInt(limit));
        }

        return null;
    }

    /** as mongod takes the numbers of $slice: a fraction is cut off, NaN is 0, what is too big is the biggest int */
    private static int toInt(Number n) {
        if (n instanceof java.math.BigDecimal d) {
            return d.setScale(0, java.math.RoundingMode.HALF_EVEN).max(java.math.BigDecimal.valueOf(Integer.MIN_VALUE))
                    .min(java.math.BigDecimal.valueOf(Integer.MAX_VALUE)).intValue();
        }

        return n instanceof Double || n instanceof Float ? (int) n.doubleValue()
               : (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, n.longValue()));
    }

    private void positional(Node node, String path, int dollar, int length, Object value) {
        if (dollar != length - 1 || path.substring(0, path.length() - 2).contains("$")) {
            throw error(31394, "As of 4.4, it's illegal to specify positional operator in the middle of a path.");
        }

        if (value instanceof Map) {
            throw error(31271, "positional projection cannot be used with an expression or sub object");
        }

        if (!isFlag(value)) {
            throw error(31308, "positional projection cannot be used with a literal");
        }

        if (!isTrue(value)) {
            throw error(31395, "positional projection cannot be used with exclusion");
        }

        if (positionalPath != null) {
            throw error(31276, "Cannot specify more than one positional projection per query.");
        }

        positionalPath = path.substring(0, path.length() - 2);
        checkMode(path, POSITIONAL);
        put(node, "", positionalPath, POSITIONAL, false);
    }

    private void put(Node node, String prefix, String path, Object leaf, boolean addFields) {
        if (path.endsWith(".")) {
            throw error(40353, "FieldPath must not end with a '.'.");
        }

        String[] parts = path.split("\\.", -1);
        Node current = node;

        for (int i = 0; i < parts.length; i++) {
            String part = parts[i];

            if (part.isEmpty()) {
                throw error(15998, "FieldPath field names may not be empty strings.");
            }

            if (part.startsWith("$")) {
                throw error(16410, "FieldPath field names may not start with '$'.");
            }

            current.computed |= leaf instanceof Computed;
            Object child = current.children.get(part);

            if (i == parts.length - 1) {
                if (child != null) {
                    throw leaf instanceof Slice ? sliceCollision() : collision(addFields, 31250, "Path collision at " + path);
                }

                current.children.put(part, leaf);
            } else if (child == null) {
                Node next = new Node();
                current.children.put(part, next);
                current = next;
            } else if (child instanceof Node next) {
                current = next;
            } else {
                throw leaf instanceof Slice ? sliceCollision() : collision(addFields, 31249, "Path collision at " + path);
            }
        }
    }

    /** mongod takes a $slice that collides for the one of the expressions */
    private MorphiumDriverException sliceCollision() {
        return error(Boolean.FALSE.equals(including) ? 31252 : 28667, "Invalid $slice syntax. The given syntax did not match the find() syntax");
    }

    private static MorphiumDriverException collision(boolean addFields, int code, String message) {
        return addFields ? error(40176, "specification contains two conflicting paths: " + message) : error(code, message);
    }

    private static MorphiumDriverException error(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    /** a number, a boolean or a constant of the Java API says whether the field stays */
    private static boolean isFlag(Object value) {
        Object v = constant(value);
        return v instanceof Boolean || v instanceof Number;
    }

    private static boolean isTrue(Object value) {
        Object v = constant(value);
        return v instanceof Boolean b ? b : ((Number) v).doubleValue() != 0.0;
    }

    private static Object constant(Object value) {
        return value instanceof Expr.ValueExpr e ? e.evaluate(new HashMap<>()) : value;
    }

    /** a $project either asks for fields or leaves fields out; only the flag of _id may go the other way */
    private void checkMode(String path, Object leaf) {
        if (path.equals("_id") && leaf instanceof Flag) {
            return;
        }

        boolean asks = leaf != Flag.EXCLUDE;

        if (including == null) {
            including = asks;
        } else if (including != asks) {
            if (!asks) {
                throw error(31254, "Cannot do exclusion on field " + path + " in inclusion projection");
            }

            if (leaf == Flag.INCLUDE || leaf == POSITIONAL) {
                throw error(31253, "Cannot do inclusion on field " + path + " in exclusion projection");
            }

            Object expression = ((Computed) leaf).expression();

            if (expression instanceof Expr e) {
                expression = e.toQueryObject();
            }

            if (expression instanceof Map) {
                throw error(31252, "Cannot use expression other than $meta in exclusion projection");
            }

            throw error(31310, "Cannot use an expression in an exclusion projection: " + path);
        }
    }

    /**
     * The document find and findAndModify answer.
     *
     * @param evaluate the value of an expression of the projection for the document, {@link ExprPaths#MISSING} if there is none
     */
    Map<String, Object> project(Map<String, Object> document, BiFunction<Object, Map<String, Object>, Object> evaluate) throws MorphiumDriverException {
        current = document;

        try {
            return apply(document, evaluate, false);
        } catch (Refused e) {
            throw (MorphiumDriverException) e.getCause();
        }
    }

    /**
     * The document the stage makes of this one.
     *
     * @param evaluate the value of an expression of the specification for the document, {@link ExprPaths#MISSING} if there is none
     */
    Map<String, Object> apply(Map<String, Object> document, BiFunction<Object, Map<String, Object>, Object> evaluate, boolean addFields) {
        evaluator = expression -> evaluate.apply(expression, document);

        if (addFields) {
            return set(document, root);
        }

        return inclusion ? include(document, root) : exclude(document, root);
    }

    /** the fields of the document that are asked for, in its order; the computed ones follow in the order of the specification */
    @SuppressWarnings("unchecked")
    private Map<String, Object> include(Map<String, Object> document, Node node) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (Map.Entry<String, Object> field : document.entrySet()) {
            Object child = node.children.get(field.getKey());

            if (child == Flag.INCLUDE) {
                ret.put(field.getKey(), copy.apply(field.getValue()));
            } else if (child instanceof Slice slice) {
                ret.put(field.getKey(), sliced(field.getValue(), slice));
            } else if (child == POSITIONAL) {
                ret.put(field.getKey(), positioned(field.getValue()));
            } else if (child instanceof Node below) {
                Object value = includeBelow(field.getValue(), below);

                if (value != ABSENT) {
                    ret.put(field.getKey(), value);
                }
            }
        }

        for (Map.Entry<String, Object> entry : node.children.entrySet()) {
            if (entry.getValue() instanceof Computed c) {
                Object value = evaluator.apply(c.expression());

                if (value != ExprPaths.MISSING) {
                    ret.put(entry.getKey(), copy.apply(value));
                }
            } else if (entry.getValue() instanceof ElemMatch em) {
                Object match = firstMatch(entry.getKey(), document.get(entry.getKey()), em);

                if (match != ABSENT) {
                    ret.put(entry.getKey(), match);
                }
            } else if (entry.getValue() instanceof Node below && below.computed && !document.containsKey(entry.getKey())) {
                ret.put(entry.getKey(), include(Map.of(), below));
            }
        }

        return ret;
    }

    @SuppressWarnings("unchecked")
    private Object includeBelow(Object value, Node node) {
        if (value instanceof Map) {
            return include((Map<String, Object>) value, node);
        }

        if (value instanceof List<?> l) {
            List<Object> ret = new ArrayList<>(l.size());

            for (Object element : l) {
                Object included = includeBelow(element, node);

                if (included != ABSENT) {
                    ret.add(included);
                }
            }

            return ret;
        }

        // no document: only what is computed makes one
        return node.computed ? include(Map.of(), node) : ABSENT;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> exclude(Map<String, Object> document, Node node) {
        Map<String, Object> ret = new LinkedHashMap<>(document.size() * 2);

        for (Map.Entry<String, Object> field : document.entrySet()) {
            Object child = node.children.get(field.getKey());

            if (child == Flag.EXCLUDE) {
                continue;
            }

            if (child instanceof Node below) {
                ret.put(field.getKey(), excludeBelow(field.getValue(), below));
            } else if (child instanceof Slice slice) {
                ret.put(field.getKey(), sliced(field.getValue(), slice));
            } else if (child instanceof ElemMatch em) {
                Object match = firstMatch(field.getKey(), field.getValue(), em);

                if (match != ABSENT) {
                    ret.put(field.getKey(), match);
                }
            } else {
                ret.put(field.getKey(), copy.apply(field.getValue()));
            }
        }

        return ret;
    }

    @SuppressWarnings("unchecked")
    private Object excludeBelow(Object value, Node node) {
        if (value instanceof Map) {
            return exclude((Map<String, Object>) value, node);
        }

        if (value instanceof List<?> l) {
            List<Object> ret = new ArrayList<>(l.size());
            l.forEach(element -> ret.add(excludeBelow(element, node)));
            return ret;
        }

        return copy.apply(value);
    }

    private Object sliced(Object value, Slice slice) {
        if (!(value instanceof List<?> l)) {
            return copy.apply(value);
        }

        int size = l.size();
        int from;
        int to;

        if (slice.limit() == null) {
            from = slice.skip() >= 0 ? 0 : (int) Math.max(0L, (long) size + slice.skip());
            to = slice.skip() >= 0 ? Math.min(slice.skip(), size) : size;
        } else {
            from = slice.skip() >= 0 ? Math.min(slice.skip(), size) : (int) Math.max(0L, (long) size + slice.skip());
            to = (int) Math.min((long) from + slice.limit(), size);
        }

        List<Object> ret = new ArrayList<>(to - from);
        l.subList(from, to).forEach(element -> ret.add(copy.apply(element)));
        return ret;
    }

    /** a list with the first element that matches, {@link #ABSENT} without one */
    @SuppressWarnings("unchecked")
    private Object firstMatch(String field, Object value, ElemMatch em) {
        if (value instanceof List<?> l) {
            boolean operators = !em.condition().isEmpty() && em.condition().keySet().iterator().next().startsWith("$")
                    && !em.condition().containsKey("$and") && !em.condition().containsKey("$or") && !em.condition().containsKey("$nor");

            for (Object element : l) {
                boolean matches;

                if (operators) {
                    matches = QueryHelper.matchesQuery(Map.of("value", em.condition()), Collections.singletonMap("value", element), collation);
                } else if (element instanceof Map) {
                    matches = QueryHelper.matchesQuery(em.condition(), (Map<String, Object>) element, collation);
                } else if (element instanceof List<?> nested) {
                    Map<String, Object> byIndex = new LinkedHashMap<>();

                    for (int i = 0; i < nested.size(); i++) {
                        byIndex.put(String.valueOf(i), nested.get(i));
                    }

                    matches = QueryHelper.matchesQuery(em.condition(), byIndex, collation);
                } else {
                    matches = false;
                }

                if (matches) {
                    return new ArrayList<>(List.of(copy.apply(element)));
                }
            }
        }

        return ABSENT;
    }

    private Object positioned(Object value) {
        if (!(value instanceof List<?> l)) {
            return copy.apply(value);
        }

        Integer index = matchedIndex(filter);

        if (index == null) {
            throw unchecked(error(51246, "Executor error during find command :: caused by :: positional operator '.$' couldn't find a matching element in the array"));
        }

        if (index >= l.size()) {
            throw unchecked(error(51247, "Executor error during find command :: caused by :: positional operator '.$' element mismatch"));
        }

        return new ArrayList<>(List.of(copy.apply(l.get(index))));
    }

    /** the element the last condition on an array matched, null if none did; negations and $or of several say nothing */
    private Integer matchedIndex(Map<String, Object> conditions) {
        Integer ret = null;

        for (Map.Entry<String, Object> condition : conditions.entrySet()) {
            String key = condition.getKey();
            Integer index = null;

            if (key.startsWith("$")) {
                if ((key.equals("$and") || key.equals("$or")) && condition.getValue() instanceof List<?> l && (key.equals("$and") || l.size() == 1)) {
                    for (Object branch : l) {
                        if (branch instanceof Map<?, ?> m) {
                            @SuppressWarnings("unchecked")
                            Integer below = matchedIndex((Map<String, Object>) m);
                            index = below == null ? index : below;
                        }
                    }
                }
            } else {
                index = matchedIndex(key, condition.getValue());
            }

            ret = index == null ? ret : index;
        }

        return ret;
    }

    private Integer matchedIndex(String path, Object condition) {
        if (condition instanceof Map<?, ?> m && !m.isEmpty()) {
            if (m.containsKey("$all") && m.get("$all") instanceof List<?> all) {
                Integer ret = null;

                for (Object value : all) {
                    Integer index = matchedIndex(path, value);
                    ret = index == null ? ret : index;
                }

                return ret;
            }

            if (m.keySet().stream().anyMatch(k -> List.of("$ne", "$nin", "$not", "$size", "$near", "$nearSphere").contains(String.valueOf(k)))) {
                return null;
            }
        }

        String[] parts = path.split("\\.");
        Object value = current;

        for (int i = 0; i < parts.length; i++) {
            value = value instanceof Map<?, ?> m ? m.get(parts[i]) : null;

            if (value instanceof List<?> l) {
                for (int element = 0; element < l.size(); element++) {
                    Map<String, Object> one = withOneElement(current, parts, 0, i, l.get(element));

                    if (QueryHelper.matchesQuery(Collections.singletonMap(path, condition), one, collation)) {
                        return element;
                    }
                }

                return null;
            }
        }

        return null;
    }

    /** the document with only this element in the array at {@code parts[0..at]} */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> withOneElement(Map<String, Object> document, String[] parts, int from, int at, Object element) {
        Map<String, Object> ret = new LinkedHashMap<>(document);
        ret.put(parts[from], from == at ? List.of(element) : withOneElement((Map<String, Object>) document.get(parts[from]), parts, from + 1, at, element));
        return ret;
    }

    /** carries a refusal for a document through the traversal */
    private static final class Refused extends RuntimeException {
        private Refused(MorphiumDriverException cause) {
            super(cause);
        }
    }

    private static Refused unchecked(MorphiumDriverException e) {
        return new Refused(e);
    }

    /** fields that exist keep their place, new ones follow; a value that is missing removes the field */
    private Map<String, Object> set(Map<String, Object> document, Node node) {
        Map<String, Object> ret = new LinkedHashMap<>(document);

        for (Map.Entry<String, Object> entry : node.children.entrySet()) {
            if (entry.getValue() instanceof Computed c) {
                Object value = evaluator.apply(c.expression());

                if (value == ExprPaths.MISSING) {
                    ret.remove(entry.getKey());
                } else {
                    ret.put(entry.getKey(), value);
                }
            } else {
                ret.put(entry.getKey(), setBelow(ret.get(entry.getKey()), (Node) entry.getValue()));
            }
        }

        return ret;
    }

    @SuppressWarnings("unchecked")
    private Object setBelow(Object value, Node node) {
        if (value instanceof List<?> l) {
            List<Object> ret = new ArrayList<>(l.size());
            l.forEach(element -> ret.add(setBelow(element, node)));
            return ret;
        }

        return set(value instanceof Map ? (Map<String, Object>) value : Map.of(), node);
    }
}
