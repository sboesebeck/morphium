package de.caluga.morphium.driver.inmem;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import de.caluga.morphium.MongoType;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.MorphiumDriverException;

/**
 * Checks a validator when it is set (#630), with the codes of mongod. A query on a collection accepts more than the engine can enforce; a validator must not:
 * whatever is not listed here is refused, so that no rule is stored that is silently not applied.
 */
final class ValidatorSyntax {
    private static final Set<String> SIMPLE_OPERATORS = Set.of("$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$exists", "$comment",
            "$bitsAllClear", "$bitsAllSet", "$bitsAnyClear", "$bitsAnySet", "$geoWithin", "$within", "$geoIntersects");

    private static final Set<String> JSON_TYPES = Set.of("object", "array", "number", "boolean", "string", "null");

    private static final Set<String> SYSTEM_VARIABLES = Set.of("ROOT", "CURRENT", "NOW", "REMOVE", "CLUSTER_TIME", "DESCEND", "PRUNE", "KEEP");

    /** keywords that mongod knows and does not support, and dependencies, which this engine does not evaluate */
    private static final Set<String> NOT_SUPPORTED = Set.of("$schema", "id", "default", "format", "definitions", "$ref", "dependencies");

    private ValidatorSyntax() {
    }

    static void check(Map<String, Object> validator) throws MorphiumDriverException {
        query(validator);
    }

    private static MorphiumDriverException bad(int code, String message) {
        String codeName = code == 14 ? "TypeMismatch" : code == 9 ? "FailedToParse" : "BadValue";
        return CollectionValidator.refusal(code, codeName, message);
    }

    private static void query(Map<?, ?> query) throws MorphiumDriverException {
        for (var e : query.entrySet()) {
            String key = String.valueOf(e.getKey());
            Object value = e.getValue();

            if (!key.startsWith("$")) {
                field(value);
                continue;
            }

            switch (key) {
                case "$and", "$or", "$nor" -> {
                    if (!(value instanceof List<?> list) || list.isEmpty()) {
                        throw bad(2, key + " argument must be a non-empty array");
                    }

                    for (Object entry : list) {
                        if (!(entry instanceof Map<?, ?> sub)) {
                            throw bad(2, key + " argument's entries must be objects");
                        }

                        query(sub);
                    }
                }
                case "$expr" -> expression(value);
                case "$jsonSchema" -> {
                    if (!(value instanceof Map<?, ?> schema)) {
                        throw bad(14, "$jsonSchema must be an object");
                    }

                    schema(schema);
                }
                case "$comment" -> { }
                case "$where" -> throw bad(2, "$where is not allowed in this context");
                case "$text" -> throw bad(2, "$text is not allowed in this context");
                default -> throw bad(2, "unknown top level operator: " + key);
            }
        }
    }

    /** the value of a field: an operator document or a value to compare with */
    private static void field(Object value) throws MorphiumDriverException {
        if (value instanceof Map<?, ?> map && QueryHelper.isOperatorMap(map)) {
            operators(map);
        }
    }

    private static void operators(Map<?, ?> map) throws MorphiumDriverException {
        if (map.containsKey("$options") && !map.containsKey("$regex")) {
            throw bad(2, "$options needs a $regex");
        }

        for (var e : map.entrySet()) {
            String op = String.valueOf(e.getKey());
            Object value = e.getValue();

            if (SIMPLE_OPERATORS.contains(op) || "$options".equals(op)) {
                continue;
            }

            switch (op) {
                case "$in", "$nin", "$all" -> {
                    if (!(value instanceof List)) {
                        throw bad(2, op + " needs an array");
                    }
                }
                case "$size" -> {
                    if (!(value instanceof Number n) || n.doubleValue() != Math.rint(n.doubleValue())) {
                        throw bad(2, "Failed to parse $size. Expected an integer");
                    }
                }
                case "$mod" -> {
                    if (!(value instanceof List<?> l) || l.size() != 2 || !(l.get(0) instanceof Number divisor) || !(l.get(1) instanceof Number)
                            || divisor.longValue() == 0) {
                        throw bad(2, "malformed mod, expected a divisor other than 0 and a remainder");
                    }
                }
                case "$type" -> {
                    for (Object type : value instanceof List<?> l ? l : List.of(value)) {
                        if (type instanceof String s) {
                            typeName(s);
                        } else if (!(type instanceof Number n) || n.doubleValue() != n.intValue() || MongoType.findByValue(n.intValue()) == null) {
                            throw bad(2, "Invalid numerical type code in $type");
                        }
                    }
                }
                case "$regex", "$regularExpression" -> {
                    if (value instanceof String s) {
                        regex(s);
                    } else if (!(value instanceof Pattern) && !(value instanceof Map)) {
                        throw bad(2, op + " has to be a string");
                    }
                }
                case "$not" -> {
                    if (value instanceof Map<?, ?> sub && !sub.isEmpty() && QueryHelper.isOperatorMap(sub)) {
                        operators(sub);
                    } else if (!(value instanceof Pattern)) {
                        throw bad(2, "$not argument must be a regex or an object");
                    }
                }
                case "$elemMatch" -> {
                    if (!(value instanceof Map<?, ?> sub)) {
                        throw bad(2, "$elemMatch needs an Object");
                    }

                    String first = sub.isEmpty() ? "" : String.valueOf(sub.keySet().iterator().next());

                    if (first.startsWith("$") && !Set.of("$and", "$or", "$nor").contains(first)) {
                        operators(sub);
                    } else {
                        query(sub);
                    }
                }
                case "$near", "$nearSphere" -> throw CollectionValidator.refusal(5626500, "Location5626500",
                        "$geoNear, $near, and $nearSphere are not allowed in this context");
                default -> throw bad(2, "unknown operator: " + op);
            }
        }
    }

    private static void regex(String regex) throws MorphiumDriverException {
        try {
            Pattern.compile(regex);
        } catch (PatternSyntaxException e) {
            throw CollectionValidator.refusal(51091, "Location51091", "Regular expression is invalid: " + e.getDescription());
        }
    }

    private static void expression(Object expression) throws MorphiumDriverException {
        variables(expression);

        try {
            Expr.parse(expression);
        } catch (RuntimeException e) {
            throw CollectionValidator.refusal(168, "InvalidPipelineOperator", "Unrecognized expression in the validator");
        }
    }

    /** every $$variable of an expression is a system variable or bound by $let, $map, $filter or $reduce around it */
    private static void variables(Object value, Set<String> bound) throws MorphiumDriverException {
        if (value instanceof String s && s.startsWith("$$")) {
            String name = s.substring(2).split("\\.", 2)[0];

            if (!bound.contains(name)) {
                throw CollectionValidator.refusal(17276, "Location17276", "Use of undefined variable: " + name);
            }
        } else if (value instanceof List<?> list) {
            for (Object o : list) {
                variables(o, bound);
            }
        } else if (value instanceof Map<?, ?> map) {
            for (var e : map.entrySet()) {
                String op = String.valueOf(e.getKey());

                if ("$literal".equals(op)) {
                    continue;
                }

                Set<String> inner = bound;

                if (e.getValue() instanceof Map<?, ?> spec) {
                    if ("$let".equals(op) && spec.get("vars") instanceof Map<?, ?> vars) {
                        inner = new HashSet<>(bound);

                        for (Object name : vars.keySet()) {
                            inner.add(String.valueOf(name));
                        }
                    } else if ("$map".equals(op) || "$filter".equals(op) || "$reduce".equals(op)) {
                        inner = new HashSet<>(bound);
                        inner.add(loopName(spec, "as", "this"));
                        inner.add(loopName(spec, "arrayIndexAs", "IDX"));

                        if ("$reduce".equals(op)) {
                            inner.add(loopName(spec, "valueAs", "value"));
                        }
                    }
                }

                variables(e.getValue(), inner);
            }
        }
    }

    private static String loopName(Map<?, ?> spec, String key, String dflt) {
        return spec.get(key) instanceof String name ? name : dflt;
    }

    private static void typeName(String name) throws MorphiumDriverException {
        if (!"number".equals(name) && MongoType.findByTxt(name) == null) {
            throw bad(2, "Unknown type name alias: " + name);
        }
    }

    /** every $$variable of an expression is a system variable or bound by an operator around it */
    static void variables(Object expression) throws MorphiumDriverException {
        variables(expression, new HashSet<>(SYSTEM_VARIABLES));
    }

    /** the syntax of a $jsonSchema, also of one in a query */
    static void schema(Map<?, ?> schema) throws MorphiumDriverException {
        if (schema.containsKey("type") && schema.containsKey("bsonType")) {
            throw bad(9, "Cannot specify both $jsonSchema keywords 'type' and 'bsonType'");
        }

        for (var e : schema.entrySet()) {
            String keyword = String.valueOf(e.getKey());
            Object value = e.getValue();

            switch (keyword) {
                case "bsonType", "type" -> types(keyword, value);
                case "required" -> required(value);
                case "properties", "patternProperties" -> {
                    if (!(value instanceof Map<?, ?> properties)) {
                        throw bad(14, "$jsonSchema keyword '" + keyword + "' must be an object");
                    }

                    for (var p : properties.entrySet()) {
                        if ("patternProperties".equals(keyword)) {
                            try {
                                Pattern.compile(String.valueOf(p.getKey()));
                            } catch (PatternSyntaxException ex) {
                                throw bad(2, "Invalid regular expression: " + ex.getDescription());
                            }
                        }

                        subSchema(keyword, p.getValue());
                    }
                }
                case "additionalProperties", "additionalItems" -> {
                    if (!(value instanceof Boolean)) {
                        subSchema(keyword, value);
                    }
                }
                case "items" -> {
                    if (value instanceof List<?> list) {
                        for (Object o : list) {
                            subSchema(keyword, o);
                        }
                    } else {
                        subSchema(keyword, value);
                    }
                }
                case "not" -> subSchema(keyword, value);
                case "allOf", "anyOf", "oneOf" -> {
                    if (!(value instanceof List<?> list)) {
                        throw bad(14, "$jsonSchema keyword '" + keyword + "' must be an array");
                    }

                    if (list.isEmpty()) {
                        throw bad(2, "$jsonSchema keyword '" + keyword + "' must be a non-empty array");
                    }

                    for (Object o : list) {
                        subSchema(keyword, o);
                    }
                }
                case "minProperties", "maxProperties", "minItems", "maxItems", "minLength", "maxLength" -> {
                    if (!(value instanceof Number n) || n.doubleValue() < 0 || n.doubleValue() != Math.rint(n.doubleValue())) {
                        throw bad(9, "$jsonSchema keyword '" + keyword + "' must be a non-negative integer");
                    }
                }
                case "uniqueItems" -> {
                    if (!(value instanceof Boolean)) {
                        throw bad(14, "$jsonSchema keyword 'uniqueItems' must be a boolean");
                    }
                }
                case "minimum", "maximum" -> number(keyword, value);
                case "multipleOf" -> {
                    number(keyword, value);

                    if (((Number) value).doubleValue() <= 0) {
                        throw bad(9, "$jsonSchema keyword 'multipleOf' must have a positive value");
                    }
                }
                case "exclusiveMinimum", "exclusiveMaximum" -> {
                    if (!(value instanceof Boolean exclusive)) {
                        throw bad(14, "$jsonSchema keyword '" + keyword + "' must be a boolean");
                    }

                    String bound = "exclusiveMinimum".equals(keyword) ? "minimum" : "maximum";

                    if (exclusive && !schema.containsKey(bound)) {
                        throw bad(9, "$jsonSchema keyword '" + bound + "' must be present if " + keyword + " is");
                    }
                }
                case "pattern" -> {
                    if (!(value instanceof String s)) {
                        throw bad(14, "$jsonSchema keyword 'pattern' must be a string");
                    }

                    regex(s);
                }
                case "enum" -> {
                    if (!(value instanceof List<?> list)) {
                        throw bad(14, "$jsonSchema keyword 'enum' must be an array");
                    }

                    if (list.isEmpty()) {
                        throw bad(9, "$jsonSchema keyword 'enum' cannot be an empty array");
                    }

                    if (new HashSet<>(list).size() != list.size()) {
                        throw bad(9, "$jsonSchema keyword 'enum' array cannot contain duplicate values");
                    }
                }
                case "title", "description" -> {
                    if (!(value instanceof String)) {
                        throw bad(14, "$jsonSchema keyword '" + keyword + "' must be of type string");
                    }
                }
                default -> throw bad(9, NOT_SUPPORTED.contains(keyword)
                        ? "$jsonSchema keyword '" + keyword + "' is not supported here"
                        : "Unknown $jsonSchema keyword: " + keyword);
            }
        }
    }

    private static void subSchema(String keyword, Object value) throws MorphiumDriverException {
        if (!(value instanceof Map<?, ?> sub)) {
            throw bad(14, "$jsonSchema keyword '" + keyword + "' needs a schema object");
        }

        schema(sub);
    }

    private static void number(String keyword, Object value) throws MorphiumDriverException {
        if (!(value instanceof Number)) {
            throw bad(14, "$jsonSchema keyword '" + keyword + "' must be a number");
        }
    }

    private static void required(Object value) throws MorphiumDriverException {
        if (!(value instanceof List<?> list) || list.stream().anyMatch(o -> !(o instanceof String))) {
            throw bad(14, "$jsonSchema keyword 'required' must be an array of strings");
        }

        if (list.isEmpty() || new HashSet<>(list).size() != list.size()) {
            throw bad(9, "$jsonSchema keyword 'required' needs at least one field and no duplicates");
        }
    }

    private static void types(String keyword, Object value) throws MorphiumDriverException {
        if (!(value instanceof String) && !(value instanceof List)) {
            throw bad(14, "$jsonSchema keyword '" + keyword + "' must be either a string or an array of strings");
        }

        List<?> types = value instanceof List<?> l ? l : List.of(value);

        if (types.isEmpty()) {
            throw bad(9, "$jsonSchema keyword '" + keyword + "' must name at least one type");
        }

        for (Object type : types) {
            if (!(type instanceof String name)) {
                throw bad(14, "$jsonSchema keyword '" + keyword + "' array elements must be strings");
            }

            if ("bsonType".equals(keyword)) {
                typeName(name);
            } else if ("integer".equals(name)) {
                throw bad(9, "$jsonSchema type 'integer' is not currently supported.");
            } else if (!JSON_TYPES.contains(name)) {
                throw bad(2, "Unknown type name alias: " + name);
            }
        }

        if (new HashSet<>(types).size() != types.size()) {
            throw bad(9, "$jsonSchema keyword '" + keyword + "' has a duplicate value");
        }
    }
}
