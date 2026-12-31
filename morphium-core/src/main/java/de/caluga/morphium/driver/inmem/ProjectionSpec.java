package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.aggregation.ExprPaths;
import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.ArrayList;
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
 * The document is never changed, everything that differs is a copy.
 */
final class ProjectionSpec {

    private enum Flag {
        INCLUDE, EXCLUDE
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

    private ProjectionSpec(Map<String, Object> spec, boolean addFields) {
        parse(root, "", spec, addFields);
        inclusion = !addFields && (including != null ? including : root.children.get("_id") == Flag.INCLUDE);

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
                    throw collision(addFields, 31250, "Path collision at " + path);
                }

                current.children.put(part, leaf);
            } else if (child == null) {
                Node next = new Node();
                current.children.put(part, next);
                current = next;
            } else if (child instanceof Node next) {
                current = next;
            } else {
                throw collision(addFields, 31249, "Path collision at " + path);
            }
        }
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

            if (leaf == Flag.INCLUDE) {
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
                ret.put(field.getKey(), field.getValue());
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
                    ret.put(entry.getKey(), value);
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
        Map<String, Object> ret = new LinkedHashMap<>(document);

        for (Map.Entry<String, Object> entry : node.children.entrySet()) {
            if (entry.getValue() == Flag.EXCLUDE) {
                ret.remove(entry.getKey());
            } else if (entry.getValue() instanceof Node below && ret.containsKey(entry.getKey())) {
                ret.put(entry.getKey(), excludeBelow(ret.get(entry.getKey()), below));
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

        return value;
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
