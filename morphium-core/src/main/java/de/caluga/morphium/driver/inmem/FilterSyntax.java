package de.caluga.morphium.driver.inmem;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.RegexOptions;

/**
 * The syntax of a filter (#584, #697), with the codes of mongod: checked once per command, before the collection is looked at, so that a filter that mongod refuses is
 * refused here too, also when there is nothing to match. The matcher itself does not check. The {@link Context} only takes operators away. No message quotes a value of
 * the filter.
 */
final class FilterSyntax {

    /** where the filter stands */
    enum Context {
        /** a query of find, count, update, delete, findAndModify, a validator or a partial filter */
        QUERY,
        /** a stage of an aggregation: $$variables can come from a $lookup "let", $near is not allowed */
        AGGREGATION,
        ARRAY_FILTER,
        /** the condition of a $pull */
        PULL,
        CHANGE_STREAM,
        /** a $elemMatch of a projection */
        PROJECTION
    }

    /** the keys that make the operand of $elemMatch a filter on fields instead of operators on the element */
    static final Set<String> QUERY_KEYS = Set.of("$and", "$or", "$nor", "$where", "$expr", "$text", "$jsonSchema", "$comment", "$alwaysTrue",
            "$alwaysFalse", "$sampleRate");

    /** expression operators that take exactly two arguments */
    private static final Set<String> BINARY_EXPRESSIONS = Set.of("$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$cmp", "$subtract", "$divide", "$mod", "$pow", "$log",
            "$atan2", "$strcasecmp", "$setDifference", "$setIsSubset", "$arrayElemAt");

    private FilterSyntax() {
    }

    static void check(Map<?, ?> filter) throws MorphiumDriverException {
        check(filter, Context.QUERY);
    }

    static void check(Map<?, ?> filter, Context context) throws MorphiumDriverException {
        // the common filter, {_id: x} or {a: 1, b: "x"}, has nothing to check and costs no allocation
        if (filter == null || !needsCheck(filter)) {
            return;
        }

        new Walk(context).query(filter, false, false);
    }

    private static boolean needsCheck(Map<?, ?> filter) {
        for (Map.Entry<?, ?> e : filter.entrySet()) {
            if (!(e.getKey() instanceof String key) || key.startsWith("$") || e.getValue() instanceof Map) {
                return true;
            }
        }

        return false;
    }

    /**
     * The filters of a pipeline: $match, sub pipelines, restrictSearchWithMatch and the query of $geoNear, and the specifications of $count and
     * $unionWith, all before any stage runs.
     */
    static void checkPipeline(List<?> pipeline) throws MorphiumDriverException {
        if (pipeline == null) {
            return;
        }

        for (int i = 0; i < pipeline.size(); i++) {
            if (!(pipeline.get(i) instanceof Map<?, ?> stage)) {
                continue;
            }

            if (stage.containsKey("$count")) {
                checkCount(stage.get("$count"));
            }

            if (stage.get("$unionWith") instanceof Map<?, ?> union) {
                checkUnionWith(union);
            }

            Object match = stage.get("$match");

            if (match instanceof Map<?, ?> filter) {
                if (i > 0 && containsText(filter)) {
                    throw refused(17313, "$match with $text is only allowed as the first pipeline stage");
                }

                check(filter, Context.AGGREGATION);
            } else if (stage.get("$lookup") instanceof Map<?, ?> lookup && lookup.get("pipeline") instanceof List<?> sub) {
                checkPipeline(sub);
            } else if (stage.get("$facet") instanceof Map<?, ?> facets) {
                for (Object sub : facets.values()) {
                    if (sub instanceof List<?> list) {
                        checkPipeline(list);
                    }
                }
            } else if (stage.get("$graphLookup") instanceof Map<?, ?> graph && graph.get("restrictSearchWithMatch") instanceof Map<?, ?> filter) {
                check(filter, Context.AGGREGATION);
            } else if (stage.get("$geoNear") instanceof Map<?, ?> near && near.get("query") instanceof Map<?, ?> filter) {
                check(filter, Context.AGGREGATION);
            }
        }
    }

    private static void checkCount(Object field) throws MorphiumDriverException {
        if (field instanceof de.caluga.morphium.aggregation.Expr expression) {
            field = expression.toQueryObject();
        }

        if (!(field instanceof String name)) {
            throw refused(40156, "the count field must be a non-empty string");
        }

        if (name.isEmpty()) {
            throw refused(40157, "the count field must be a non-empty string");
        }

        if (name.startsWith("$")) {
            throw refused(40158, "the count field cannot be a $-prefixed path");
        }

        if (name.indexOf('\0') >= 0) {
            throw refused(40159, "the count field cannot contain a null byte");
        }

        if (name.contains(".")) {
            throw refused(40160, "the count field cannot contain '.'");
        }

        if (name.equals("_id")) {
            throw refused(9039800, "the count field cannot be '_id'");
        }
    }

    private static final Set<String> UNION_WITH_FIELDS = Set.of("coll", "pipeline");

    private static void checkUnionWith(Map<?, ?> union) throws MorphiumDriverException {
        for (Object field : union.keySet()) {
            if (!UNION_WITH_FIELDS.contains(String.valueOf(field))) {
                throw refused(40415, "BSON field '$unionWith." + field + "' is an unknown field.");
            }
        }

        Object coll = union.get("coll");
        Object pipeline = union.get("pipeline");

        if (union.containsKey("pipeline") && !(pipeline instanceof List)) {
            throw refused(14, "A pipeline must be an array of objects");
        }

        boolean documentsFirst = pipeline instanceof List<?> stages && !stages.isEmpty() && stages.get(0) instanceof Map<?, ?> first
                && first.containsKey("$documents");

        if (coll == null && !documentsFirst) {
            throw refused(9, "$unionWith stage without explicit collection must have a pipeline with $documents as first stage");
        }

        if (coll != null && !(coll instanceof String)) {
            throw refused(14, "BSON field '$unionWith.coll' is the wrong type, expected type 'string'");
        }

        if (coll != null && documentsFirst) {
            throw refused(73, "'$documents' can only be run with database or cluster-level aggregation {aggregate: 1}");
        }

        if (pipeline instanceof List<?> stages) {
            for (Object stage : stages) {
                if (!(stage instanceof Map<?, ?> spec)) {
                    throw refused(14, "Each element of the 'pipeline' array must be an object");
                }

                if (spec.size() != 1) {
                    throw refused(40323, "A pipeline stage specification object must contain exactly one field.");
                }
            }

            checkPipeline(stages);
        }
    }

    /** whether the condition of a {@code $pull} is a query on the element, and not operators on its value */
    static boolean isElementQuery(Map<?, ?> condition) {
        return !QueryHelper.isOperatorMap(condition) || QUERY_KEYS.contains(String.valueOf(condition.keySet().iterator().next()));
    }

    static void checkPull(Map<?, ?> condition) throws MorphiumDriverException {
        Walk walk = new Walk(Context.PULL);

        // a $not at the top is refused like any unknown operator of a query
        if (isElementQuery(condition) || condition.containsKey("$not")) {
            walk.query(condition, false, false);
        } else {
            walk.operators("$pull", condition, false, false, false);
        }
    }

    static boolean containsText(Object filter) {
        if (filter instanceof Map<?, ?> map) {
            if (map.containsKey("$text")) {
                return true;
            }

            for (String key : new String[] {"$and", "$or", "$nor"}) {
                if (containsText(map.get(key))) {
                    return true;
                }
            }
        } else if (filter instanceof List<?> list) {
            for (Object o : list) {
                if (containsText(o)) {
                    return true;
                }
            }
        }

        return false;
    }

    private static MorphiumDriverException refused(int code, String message) {
        // the cause is what a refused filter raised before it had a code, callers look for it
        MorphiumDriverException ex = new MorphiumDriverException(message, new IllegalArgumentException(message));
        ex.setMongoCode(code);
        return ex;
    }

    private static MorphiumDriverException bad(String message) {
        return refused(2, message);
    }

    private static MorphiumDriverException unknownTopLevel(String key) {
        return bad("unknown top level operator: " + key + ". If you have a field name that starts with a '$' symbol, consider using $getField or $setField.");
    }

    private static final class Walk {
        private final Context context;
        private int textExpressions;

        private Walk(Context context) {
            this.context = context;
        }

        private boolean restricted() {
            return context == Context.ARRAY_FILTER || context == Context.PULL;
        }

        void query(Map<?, ?> query, boolean inNor, boolean inElemMatch) throws MorphiumDriverException {
            for (Map.Entry<?, ?> e : query.entrySet()) {
                String key = String.valueOf(e.getKey());
                Object value = e.getValue();

                if (!key.startsWith("$")) {
                    field(key, value, inNor, inElemMatch);
                    continue;
                }

                switch (key) {
                    case "$and", "$or", "$nor" -> {
                        if (!(value instanceof List<?> list)) {
                            throw bad(key + " argument must be an array");
                        }

                        if (list.isEmpty()) {
                            throw bad(key + " argument must be a non-empty array");
                        }

                        for (Object entry : list) {
                            if (!(entry instanceof Map<?, ?> sub)) {
                                throw bad(key + " argument's entries must be objects");
                            }

                            query(sub, inNor || "$nor".equals(key), inElemMatch);
                        }
                    }
                    case "$comment" -> { }
                    case "$expr" -> {
                        if (restricted()) {
                            throw refused(224, "$expr is not allowed in this context");
                        }

                        if (inElemMatch || context == Context.PROJECTION) {
                            throw bad("$expr can only be applied to the top-level document");
                        }

                        expression(value);
                    }
                    case "$where" -> where(value, inElemMatch);
                    case "$text" -> text(value, inNor, inElemMatch);
                    case "$jsonSchema" -> {
                        if (restricted() || context == Context.PROJECTION) {
                            throw refused(224, "$jsonSchema is not allowed in this context");
                        }

                        if (!(value instanceof Map<?, ?> schema)) {
                            throw refused(14, "$jsonSchema must be an object");
                        }

                        ValidatorSyntax.schema(schema);
                    }
                    case "$alwaysTrue", "$alwaysFalse" -> {
                        if (!(value instanceof Number n) || n.doubleValue() != 1) {
                            throw refused(9, key + " must be an integer value of 1");
                        }
                    }
                    // the fields of a DBRef are no operators
                    case "$ref", "$id", "$db" -> field(key, value, inNor, inElemMatch);
                    // what $text is rewritten to before the matching
                    case "$textSearch" -> { }
                    default -> throw unknownTopLevel(key);
                }
            }
        }

        private void where(Object value, boolean inElemMatch) throws MorphiumDriverException {
            if (context == Context.ARRAY_FILTER || context == Context.PULL || context == Context.CHANGE_STREAM || context == Context.PROJECTION) {
                throw bad("$where is not allowed in this context");
            }

            if (inElemMatch) {
                throw bad("$where can only be applied to the top-level document");
            }

            if (!(value instanceof String source)) {
                throw bad("$where got bad type");
            }

            JsSandbox.validateWhereSource(source);
        }

        private void text(Object value, boolean inNor, boolean inElemMatch) throws MorphiumDriverException {
            if (restricted()) {
                throw bad("$text is not allowed in this context");
            }

            if (context == Context.CHANGE_STREAM) {
                throw refused(17313, "$match with $text is only allowed as the first pipeline stage");
            }

            if (inElemMatch || context == Context.PROJECTION) {
                throw bad("$text can only be applied to the top-level document");
            }

            if (inNor) {
                throw bad("text expression not allowed in nor");
            }

            if (++textExpressions > 1) {
                throw bad("Too many text expressions");
            }

            if (!(value instanceof Map<?, ?> spec)) {
                throw bad("$text expects an object");
            }

            if (!spec.containsKey("$search")) {
                throw refused(4, "Missing expected field \"$search\"");
            }

            for (Map.Entry<?, ?> e : spec.entrySet()) {
                String key = String.valueOf(e.getKey());

                switch (key) {
                    case "$search", "$language" -> {
                        if (!(e.getValue() instanceof String)) {
                            throw refused(14, "\"" + key + "\" had the wrong type. Expected string");
                        }
                    }
                    case "$caseSensitive", "$diacriticSensitive" -> {
                        if (!(e.getValue() instanceof Boolean)) {
                            throw refused(14, "\"" + key + "\" had the wrong type. Expected bool");
                        }
                    }
                    default -> throw bad("extra fields in $text");
                }
            }
        }

        private void field(String field, Object value, boolean inNor, boolean inElemMatch) throws MorphiumDriverException {
            if (value instanceof Map<?, ?> map && QueryHelper.isOperatorMap(map)) {
                operators(field, map, inNor, inElemMatch, false);
            }
        }

        private void operators(String field, Map<?, ?> map, boolean inNor, boolean inElemMatch, boolean inNot) throws MorphiumDriverException {
            boolean near = map.containsKey("$near") || map.containsKey("$nearSphere");
            boolean regex = map.containsKey("$regex") || map.containsKey("$regularExpression");

            if (map.containsKey("$options")) {
                if (!(map.get("$options") instanceof String options)) {
                    throw bad("$options has to be a string");
                }

                if (!regex) {
                    throw bad("$options needs a $regex");
                }

                RegexOptions.toFlagsStrict(options);

                if (map.get("$regex") instanceof Pattern p && !RegexOptions.fromFlags(p.flags()).isEmpty()) {
                    throw refused(51075, "options set in both $regex and $options");
                }
            }

            for (Map.Entry<?, ?> e : map.entrySet()) {
                String op = String.valueOf(e.getKey());
                Object operand = e.getValue();

                if (!op.startsWith("$")) {
                    throw bad("unknown operator: " + op);
                }

                switch (op) {
                    case "$eq", "$exists", "$options" -> { }
                    case "$gt", "$gte", "$lt", "$lte" -> {
                        if (operand instanceof Pattern) {
                            throw bad("Can't have RegEx as arg to non-equality predicate over field '" + field + "'.");
                        }
                    }
                    case "$ne" -> {
                        if (operand instanceof Pattern) {
                            throw bad("Can't have regex as arg to $ne.");
                        }
                    }
                    case "$in", "$nin" -> in(op, operand);
                    case "$type" -> ValueMatching.parseTypes(field, operand);
                    case "$not" -> not(field, operand, inNor, inElemMatch);
                    case "$regex", "$regularExpression" -> regex(op, operand);
                    case "$mod" -> mod(operand);
                    case "$size" -> size(operand);
                    case "$elemMatch" -> elemMatch(operand, inNor);
                    case "$all" -> all(operand, inNor);
                    case "$bitsAllSet", "$bitsAllClear", "$bitsAnySet", "$bitsAnyClear" -> ValueMatching.parseBitPositions(field, op, operand);
                    case "$geoWithin", "$within", "$geoIntersects" -> {
                        if (!(operand instanceof Map<?, ?> geometry)) {
                            throw bad("geometry must be an object");
                        }

                        if (geometry.isEmpty()) {
                            throw bad("geo query doesn't have any geometry");
                        }
                    }
                    case "$near", "$nearSphere" -> {
                        if (context != Context.QUERY) {
                            throw GeoMatching.nearInAggregation();
                        }

                        if (inNot || inNor || inElemMatch) {
                            throw bad("geo $near must be top-level expr");
                        }
                    }
                    case "$maxDistance", "$minDistance" -> {
                        if (!near) {
                            throw bad("unknown operator: " + op);
                        }
                    }
                    case "$where" -> throw bad("$where cannot be applied to a field");
                    default -> throw bad("unknown operator: " + op);
                }
            }
        }

        private void in(String op, Object operand) throws MorphiumDriverException {
            if (!QueryHelper.isValueList(operand)) {
                throw bad(op + " needs an array");
            }

            for (Object o : QueryHelper.asValueList(operand)) {
                if (o instanceof Map<?, ?> m && QueryHelper.isOperatorMap(m)) {
                    // mongod names $in for $nin as well
                    throw bad("cannot nest $ under $in");
                }
            }
        }

        private void not(String field, Object operand, boolean inNor, boolean inElemMatch) throws MorphiumDriverException {
            if (operand instanceof Pattern) {
                return;
            }

            if (!(operand instanceof Map<?, ?> map)) {
                throw bad("$not argument must be a regex or an object");
            }

            if (map.isEmpty()) {
                throw bad("$not argument must be a non-empty object");
            }

            operators(field, map, inNor, inElemMatch, true);
        }

        private void regex(String op, Object operand) throws MorphiumDriverException {
            if (operand instanceof String pattern) {
                try {
                    Pattern.compile(pattern);
                } catch (PatternSyntaxException e) {
                    throw refused(51091, "Regular expression is invalid: " + e.getDescription());
                }
            } else if (!(operand instanceof Pattern) && !("$regularExpression".equals(op) && operand instanceof Map)) {
                throw bad("$regex has to be a string");
            }
        }

        private void mod(Object operand) throws MorphiumDriverException {
            if (!QueryHelper.isValueList(operand)) {
                throw bad("malformed mod, needs to be an array");
            }

            List<?> parts = QueryHelper.asValueList(operand);

            if (parts.size() != 2) {
                throw bad(parts.size() < 2 ? "malformed mod, not enough elements" : "malformed mod, too many elements");
            }

            if (!(parts.get(0) instanceof Number divisor)) {
                throw bad("malformed mod, divisor not a number");
            }

            if (!(parts.get(1) instanceof Number remainder)) {
                throw bad("malformed mod, remainder not a number");
            }

            if (!Double.isFinite(divisor.doubleValue())) {
                throw bad("malformed mod, divisor value is invalid :: caused by :: Unable to coerce NaN/Inf to integral type");
            }

            if (!Double.isFinite(remainder.doubleValue())) {
                throw bad("malformed mod, remainder value is invalid :: caused by :: Unable to coerce NaN/Inf to integral type");
            }

            if (divisor.longValue() == 0) {
                throw bad("divisor cannot be 0");
            }
        }

        private void size(Object operand) throws MorphiumDriverException {
            if (!(operand instanceof Number n)) {
                throw bad("Failed to parse $size. Expected a number");
            }

            double d = n.doubleValue();

            if (d != Math.rint(d)) {
                throw bad("Failed to parse $size. Expected an integer");
            }

            if (d > Integer.MAX_VALUE || d < Integer.MIN_VALUE) {
                throw bad("Failed to parse $size. Cannot represent the value in an int");
            }

            if (d < 0) {
                throw bad("Failed to parse $size. Expected a non-negative number");
            }
        }

        private void elemMatch(Object operand, boolean inNor) throws MorphiumDriverException {
            if (!(operand instanceof Map<?, ?> map)) {
                throw bad("$elemMatch needs an Object");
            }

            String first = map.isEmpty() ? "" : String.valueOf(map.keySet().iterator().next());

            if (first.startsWith("$") && !QUERY_KEYS.contains(first)) {
                operators("$elemMatch", map, inNor, true, false);
            } else {
                query(map, inNor, true);
            }
        }

        private void all(Object operand, boolean inNor) throws MorphiumDriverException {
            if (!QueryHelper.isValueList(operand)) {
                throw bad("$all needs an array");
            }

            List<?> wanted = QueryHelper.asValueList(operand);
            boolean elemMatch = false;

            for (Object o : wanted) {
                elemMatch = elemMatch || isElemMatch(o);
            }

            for (Object o : wanted) {
                if (elemMatch) {
                    if (!isElemMatch(o)) {
                        throw bad("$all/$elemMatch has to be consistent");
                    }

                    elemMatch(((Map<?, ?>) o).get("$elemMatch"), inNor);
                } else if (o instanceof Map<?, ?> m && QueryHelper.isOperatorMap(m)) {
                    throw bad("no $ expressions in $all");
                }
            }
        }

        private static boolean isElemMatch(Object o) {
            return o instanceof Map<?, ?> m && !m.isEmpty() && "$elemMatch".equals(m.keySet().iterator().next());
        }

        private void expression(Object value) throws MorphiumDriverException {
            if (value instanceof Expr) {
                return;
            }

            operatorArguments(value);

            // a $lookup "let" declares variables that the sub pipeline cannot see here
            if (context == Context.QUERY) {
                ValidatorSyntax.variables(value);
            }

            try {
                Expr.parse(value);
            } catch (MorphiumDriverException e) {
                throw e;
            } catch (RuntimeException e) {
                String message = e.getMessage();
                String prefix = "could not parse operation ";

                if (message != null && message.startsWith(prefix)) {
                    throw refused(168, "Unrecognized expression '$" + message.substring(prefix.length()) + "'");
                }

                throw refused(168, "Failed to parse the expression");
            }
        }

        /** the shape of an operator object and the number of arguments, which the parser does not check */
        private static void operatorArguments(Object value) throws MorphiumDriverException {
            if (value instanceof List<?> list) {
                for (Object o : list) {
                    operatorArguments(o);
                }
            } else if (value instanceof Map<?, ?> map && !map.isEmpty()) {
                String first = String.valueOf(map.keySet().iterator().next());

                if (first.startsWith("$")) {
                    if (map.size() > 1) {
                        throw refused(15983, "An object representing an expression must have exactly one field");
                    }

                    if ("$literal".equals(first)) {
                        return;
                    }

                    Object argument = map.values().iterator().next();
                    int count = argument instanceof List<?> list ? list.size() : 1;

                    if (BINARY_EXPRESSIONS.contains(first) && count != 2 || "$not".equals(first) && count != 1) {
                        throw refused(16020, "Expression " + first + " takes exactly " + ("$not".equals(first) ? 1 : 2) + " arguments. " + count + " were passed in.");
                    }
                }

                for (Object o : map.values()) {
                    operatorArguments(o);
                }
            }
        }
    }
}
