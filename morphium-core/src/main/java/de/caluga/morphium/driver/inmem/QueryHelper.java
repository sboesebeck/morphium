package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.MorphiumException;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.Collator;
import java.text.ParseException;
import java.text.RuleBasedCollator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.Set;


import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.Collation;
import de.caluga.morphium.MongoType;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.RegexOptions;

public class QueryHelper {
    private static final Logger log = LoggerFactory.getLogger(QueryHelper.class);

    // Pre-compiled patterns for $text search - avoid regex compilation on every query
    private static final Pattern TEXT_PHRASE_PATTERN = Pattern.compile("\"([^\"]+)\"");
    private static final Pattern TEXT_CLEANUP_PATTERN = Pattern.compile("[^a-z0-9 ]");
    private static final Pattern TEXT_SPLIT_PATTERN = Pattern.compile(" +");

    // Known MongoDB query operators - prevents false positives when checking for unknown operators
    private static final Set<String> KNOWN_OPERATORS = Set.of(
        // Comparison
        "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin",
        // Logical
        "$and", "$or", "$not", "$nor",
        // Element
        "$exists", "$type",
        // Evaluation
        "$expr", "$jsonSchema", "$mod", "$regex", "$options", "$text", "$where",
        // Array
        "$all", "$elemMatch", "$size",
        // Bitwise
        "$bitsAllClear", "$bitsAllSet", "$bitsAnyClear", "$bitsAnySet",
        // Geospatial
        "$geoIntersects", "$geoWithin", "$near", "$nearSphere", "$box", "$center",
        "$centerSphere", "$geometry", "$maxDistance", "$minDistance", "$polygon",
        // Miscellaneous
        "$comment", "$meta", "$slice", "$natural",
        // Internal operators (transformed by InMemoryDriver)
        "$textSearch"
    );

    static boolean isKnownOperator(String op) {
        return KNOWN_OPERATORS.contains(op);
    }

    // Operators whose payload is itself a query document (or list of query documents).
    // Only recurse into these — other operators carry expressions (e.g. aggregation
    // operators like $dateFromString inside $expr), regex options, geometry, bit masks
    // etc., which must not be validated as if they were query operators.
    private static final Set<String> QUERY_CONTAINER_OPERATORS = Set.of(
        "$and", "$or", "$nor", "$not", "$elemMatch"
    );

    /**
     * Validates a query for unknown operators before execution.
     * Should be called before processing to catch invalid queries even on empty collections.
     * @param query the query to validate
     * @throws IllegalArgumentException if an unknown operator is found
     */
    @SuppressWarnings("unchecked")
    public static void validateQuery(Map<String, Object> query) {
        if (query == null || query.isEmpty()) {
            return;
        }
        validateWherePlacement(query, true);
        validateRegexCondition(query);
        for (String key : query.keySet()) {
            // Check for unknown $ operators at top level (field names starting with $ that aren't known operators)
            if (key.startsWith("$") && !isKnownOperator(key)) {
                throw new IllegalArgumentException("unknown top level operator: " + key);
            }
            if (("$in".equals(key) || "$nin".equals(key)) && !isValueList(query.get(key))) {
                throw new IllegalArgumentException(key + " requires an array operand");
            }

            // Skip recursion into operators whose payload is not a query document
            // (e.g. $expr/$jsonSchema/$where carry aggregation expressions, not queries).
            if (key.startsWith("$") && !QUERY_CONTAINER_OPERATORS.contains(key)) {
                continue;
            }

            Object value = query.get(key);
            if (value instanceof Map) {
                @SuppressWarnings("unchecked")
                Map<String, Object> subQuery = (Map<String, Object>) value;
                validateRegexCondition(subQuery);
                // For field queries like {"field": {"$eq": value}}, validate the operators
                for (String subKey : subQuery.keySet()) {
                    if (subKey.startsWith("$") && !isKnownOperator(subKey)) {
                        throw new IllegalArgumentException("unknown operator: " + subKey);
                    }
                    if (("$in".equals(subKey) || "$nin".equals(subKey)) && !isValueList(subQuery.get(subKey))) {
                        throw new IllegalArgumentException(subKey + " requires an array operand");
                    }
                    // Only recurse into operators whose payload is itself a query document.
                    if (!QUERY_CONTAINER_OPERATORS.contains(subKey)) {
                        continue;
                    }
                    Object subValue = subQuery.get(subKey);
                    if (subValue instanceof Map) {
                        validateQuery((Map<String, Object>) subValue);
                    } else if (subValue instanceof List) {
                        for (Object item : (List<?>) subValue) {
                            if (item instanceof Map) {
                                validateQuery((Map<String, Object>) item);
                            }
                        }
                    }
                }
            } else if (value instanceof List) {
                // Handle top-level $and, $or, $nor
                for (Object item : (List<?>) value) {
                    if (item instanceof Map) {
                        validateQuery((Map<String, Object>) item);
                    }
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void validateWherePlacement(Map<?, ?> query, boolean topLevel) {
        if (query == null) {
            return;
        }
        for (Map.Entry<?, ?> e : query.entrySet()) {
            String key = String.valueOf(e.getKey());
            Object value = e.getValue();
            if ("$in".equals(key) || "$nin".equals(key)) {
                rejectWhereNestedUnderIn(value);
            }
            if ("$where".equals(key)) {
                if (!topLevel) {
                    throw JsSandbox.coded(JsSandbox.CODE_BAD_VALUE,
                            "$where can only be applied to the top-level document");
                }
                if (!(value instanceof String)) {
                    throw JsSandbox.coded(JsSandbox.CODE_BAD_VALUE, "$where got bad type");
                }
                JsSandbox.validateWhereSource((String) value);
            } else if ("$and".equals(key) || "$or".equals(key) || "$nor".equals(key)) {
                if (value instanceof List<?> list) {
                    for (Object item : list) {
                        if (item instanceof Map<?, ?> m) {
                            validateWherePlacement(m, topLevel);
                        }
                    }
                }
            } else if ("$not".equals(key)) {
                rejectWhereInContext(value, "$where can only be applied to the top-level document");
            } else if (key.startsWith("$")) {
                rejectWhereInContext(value, "$where can only be applied to the top-level document");
            } else if (value instanceof Map<?, ?> fieldMap) {
                if (fieldMap.containsKey("$where")) {
                    throw JsSandbox.coded(JsSandbox.CODE_BAD_VALUE, "$where cannot be applied to a field");
                }
                for (Map.Entry<?, ?> fe : fieldMap.entrySet()) {
                    String fk = String.valueOf(fe.getKey());
                    if ("$in".equals(fk) || "$nin".equals(fk)) {
                        rejectWhereNestedUnderIn(fe.getValue());
                    }
                }
                if (fieldMap.containsKey("$elemMatch")) {
                    rejectWhereInContext(fieldMap.get("$elemMatch"),
                            "$where can only be applied to the top-level document");
                }
                if (fieldMap.containsKey("$not")) {
                    rejectWhereInContext(fieldMap.get("$not"), "$where cannot be applied to a field");
                }
            }
        }
    }


    private static void rejectWhereNestedUnderIn(Object value) {
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if ("$where".equals(String.valueOf(e.getKey()))) {
                    throw JsSandbox.coded(JsSandbox.CODE_BAD_VALUE, "cannot nest $ under $in");
                }
                rejectWhereNestedUnderIn(e.getValue());
            }
        } else if (value instanceof List<?> list) {
            for (Object item : list) {
                rejectWhereNestedUnderIn(item);
            }
        }
    }

    /** Refuses a $where anywhere in the given document or pipeline (aggregation, validators, arrayFilters, $pull, projection). */
    public static void rejectWhereInContext(Object value, String message) {
        if (value instanceof Map<?, ?> map) {
            for (Map.Entry<?, ?> e : map.entrySet()) {
                String key = String.valueOf(e.getKey());
                if ("$where".equals(key)) {
                    throw JsSandbox.coded(JsSandbox.CODE_BAD_VALUE, message);
                }
                rejectWhereInContext(e.getValue(), message);
            }
        } else if (value instanceof List<?> list) {
            for (Object item : list) {
                rejectWhereInContext(item, message);
            }
        }
    }

    public static void rejectWhereInContext(Object value) {
        rejectWhereInContext(value, "$where is not allowed in this context");
    }

    /**
     * Flattens a legacy-coordinate value into a list of [x,y] points. Accepts either a single
     * coordinate pair ({@code [x,y]}) or a list of such pairs. Used by the {@code $geoWithin}
     * shapes (#242).
     */
    @SuppressWarnings("rawtypes")
    private static List<double[]> extractGeoPoints(Object raw) {
        List<double[]> points = new ArrayList<>();

        if (!(raw instanceof List)) {
            return points;
        }

        List list = (List) raw;

        if (list.size() == 2 && list.get(0) instanceof Number && list.get(1) instanceof Number) {
            points.add(new double[] {((Number) list.get(0)).doubleValue(), ((Number) list.get(1)).doubleValue()});
            return points;
        }

        for (Object o : list) {
            if (o instanceof List) {
                List p = (List) o;

                if (p.size() >= 2 && p.get(0) instanceof Number && p.get(1) instanceof Number) {
                    points.add(new double[] {((Number) p.get(0)).doubleValue(), ((Number) p.get(1)).doubleValue()});
                }
            }
        }

        return points;
    }

    /**
     * {@code $geoWithin: {$center: [[x,y], r]}} (planar) and {@code $centerSphere: [[lon,lat], rRad]}
     * (spherical, radius in radians). Every point of the checked value must lie inside the circle,
     * mirroring the {@code $box} branch's semantics.
     */
    @SuppressWarnings("rawtypes")
    private static boolean geoWithinCircle(Object checkValue, Object shape, boolean spherical) {
        if (!(shape instanceof List) || ((List) shape).size() < 2) {
            return false;
        }

        List shapeList = (List) shape;

        if (!(shapeList.get(0) instanceof List) || !(shapeList.get(1) instanceof Number)) {
            return false;
        }

        List centerList = (List) shapeList.get(0);

        if (centerList.size() < 2 || !(centerList.get(0) instanceof Number) || !(centerList.get(1) instanceof Number)) {
            return false;
        }

        double cx = ((Number) centerList.get(0)).doubleValue();
        double cy = ((Number) centerList.get(1)).doubleValue();
        double radius = ((Number) shapeList.get(1)).doubleValue();
        List<double[]> points = extractGeoPoints(checkValue);

        if (points.isEmpty()) {
            return false;
        }

        for (double[] p : points) {
            double distance = spherical ? centralAngleRadians(cx, cy, p[0], p[1])
                              : Math.hypot(p[0] - cx, p[1] - cy);

            if (distance > radius) {
                return false;
            }
        }

        return true;
    }

    /**
     * Great-circle central angle (in radians) between two lon/lat points - the unit
     * {@code $centerSphere} expresses its radius in.
     */
    private static double centralAngleRadians(double lon1, double lat1, double lon2, double lat2) {
        double phi1 = Math.toRadians(lat1);
        double phi2 = Math.toRadians(lat2);
        double dPhi = phi2 - phi1;
        double dLambda = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dPhi / 2) * Math.sin(dPhi / 2)
                   + Math.cos(phi1) * Math.cos(phi2) * Math.sin(dLambda / 2) * Math.sin(dLambda / 2);
        return 2 * Math.asin(Math.min(1.0, Math.sqrt(a)));
    }

    /**
     * {@code $geoWithin: {$polygon: [[x,y], ...]}} - ray-casting point-in-polygon test. Every point of
     * the checked value must lie inside the polygon.
     */
    private static boolean geoWithinPolygon(Object checkValue, Object shape) {
        List<double[]> polygon = extractGeoPoints(shape);

        if (polygon.size() < 3) {
            return false;
        }

        List<double[]> points = extractGeoPoints(checkValue);

        if (points.isEmpty()) {
            return false;
        }

        for (double[] p : points) {
            if (!pointInPolygon(p[0], p[1], polygon)) {
                return false;
            }
        }

        return true;
    }

    private static boolean pointInPolygon(double x, double y, List<double[]> polygon) {
        boolean inside = false;

        for (int i = 0, j = polygon.size() - 1; i < polygon.size(); j = i++) {
            double xi = polygon.get(i)[0];
            double yi = polygon.get(i)[1];
            double xj = polygon.get(j)[0];
            double yj = polygon.get(j)[1];

            if (((yi > y) != (yj > y)) && (x < (xj - xi) * (y - yi) / (yj - yi) + xi)) {
                inside = !inside;
            }
        }

        return inside;
    }

    /**
     * Public entry point. Delegates to a compiled, cached predicate (see {@link CompiledQuery})
     * instead of re-interpreting the query document-by-document. The interpreter itself lives on
     * as {@link #matchesQueryInterpreted} - it is the differential-testing oracle CompiledQuery is
     * validated against, and driver hot paths should compile once per operation via
     * {@link CompiledQuery#compile(Map, Map)} rather than calling this per document.
     */
    public static boolean matchesQuery(Map<String, Object> query, Map<String, Object> toCheck, Map<String, Object> collation) {
        if (query == null || query.isEmpty()) {
            return true;
        }

        return CompiledQuery.matchesQueryCached(query, toCheck, collation);
    }

    /**
     * Reference interpreter for {@link #matchesQuery}. Kept intact (this phase) as the
     * differential-testing oracle for {@link CompiledQuery} - do not delete or "fix" it, even
     * where its behavior looks wrong vs real MongoDB; any such divergence is intentionally
     * mirrored by CompiledQuery and flagged at the call site instead.
     */
    @SuppressWarnings("unchecked")
    public static boolean matchesQueryInterpreted(Map<String, Object> query, Map<String, Object> toCheck, Map<String, Object> collation) {
        if (query.isEmpty()) {
            return true;
        }

        // Special handling for map field queries and array index queries
        Set<String> consumedKeys = new HashSet<>();
        for (String key : query.keySet()) {
            if (query.get(key) instanceof Map) {
                Map<String, Object> queryMap = (Map<String, Object>) query.get(key);

                if (toCheck.get(key) instanceof Map) {
                    // Both query and document have Maps - standard map field query
                    Map<String, Object> checkMap = (Map<String, Object>) toCheck.get(key);

                    // Check if all key-value pairs in the query map are present in the check map
                    boolean allMatched = true;
                    for (String mapKey : queryMap.keySet()) {
                        if (!checkMap.containsKey(mapKey) || !compareValues(checkMap.get(mapKey), queryMap.get(mapKey), null)) {
                            allMatched = false;
                            break;
                        }
                    }

                    if (allMatched) {
                        consumedKeys.add(key);
                    }
                } else if (toCheck.get(key) instanceof List) {
                    // Query has Map but document has List - this could be array index access
                    List<?> checkList = (List<?>) toCheck.get(key);

                    // Check if all query map keys are array index operations
                    boolean allMatched = true;
                    for (String mapKey : queryMap.keySet()) {
                        try {
                            int idx = Integer.parseInt(mapKey);
                            Object indexQuery = queryMap.get(mapKey);

                            // Check if the index is within bounds
                            if (idx < 0 || idx >= checkList.size()) {
                                // Index out of bounds
                                if (indexQuery instanceof Map && ((Map<?, ?>) indexQuery).containsKey("$exists")) {
                                    // For $exists queries on out-of-bounds indices, return false
                                    Object existsValue = ((Map<?, ?>) indexQuery).get("$exists");
                                    if (Boolean.TRUE.equals(existsValue) || "true".equals(existsValue) || Integer.valueOf(1).equals(existsValue)) {
                                        allMatched = false;
                                        break;
                                    } else {
                                        // exists: false on out-of-bounds index should return true
                                        continue;
                                    }
                                } else {
                                    allMatched = false;
                                    break;
                                }
                            } else {
                                // Index is within bounds
                                if (indexQuery instanceof Map && ((Map<?, ?>) indexQuery).containsKey("$exists")) {
                                    // For $exists queries on valid indices, return true if exists query expects true
                                    Object existsValue = ((Map<?, ?>) indexQuery).get("$exists");
                                    if (Boolean.TRUE.equals(existsValue) || "true".equals(existsValue) || Integer.valueOf(1).equals(existsValue)) {
                                        // Element exists, so $exists: true should match
                                        continue;
                                    } else {
                                        // Element exists, but $exists: false doesn't match
                                        allMatched = false;
                                        break;
                                    }
                                } else {
                                    // Non-$exists queries on array elements - handle normally
                                    Object arrayElement = checkList.get(idx);
                                    if (arrayElement instanceof Map) {
                                        if (!matchesQueryInterpreted((Map<String, Object>) indexQuery, (Map<String, Object>) arrayElement, collation)) {
                                            allMatched = false;
                                            break;
                                        }
                                    } else {
                                        // For primitive array elements, create synthetic document
                                        Map<String, Object> syntheticDoc = Map.of("value", arrayElement);
                                        Map<String, Object> elementQuery = Map.of("value", indexQuery);
                                        if (!matchesQueryInterpreted(elementQuery, syntheticDoc, collation)) {
                                            allMatched = false;
                                            break;
                                        }
                                    }
                                }
                            }
                        } catch (NumberFormatException e) {
                            // Not a numeric index, so this doesn't match
                            allMatched = false;
                            break;
                        }
                    }

                    if (allMatched) {
                        consumedKeys.add(key);
                    }
                }
            }
        }

        // if (query.containsKey("$where")) {
        //     System.setProperty("polyglot.engine.WarnInterpreterOnly", "false");
        //     ScriptEngineManager mgr = new ScriptEngineManager();
        //     ScriptEngine engine = mgr.getEngineByExtension("js");
        //     // engine.eval("print('Hello World!');");
        //     engine.getContext().setAttribute("obj", toCheck, ScriptContext.ENGINE_SCOPE);
        //
        //     for (String k : toCheck.keySet()) {
        //         engine.getContext().setAttribute(k, toCheck.get(k), ScriptContext.ENGINE_SCOPE);
        //     }
        //
        //     // engine.getContext().setAttribute("this", toCheck, ScriptContext.ENGINE_SCOPE);
        //     try {
        //         Object result = engine.eval((String) query.get("$where"));
        //
        //         if (result == null || result.equals(Boolean.FALSE)) { return false; }
        //     } catch (ScriptException e) {
        //         throw new RuntimeException("Scripting error", e);
        //     }
        // }
        //noinspection LoopStatementThatDoesntLoop
        boolean ret = false;

        for (String keyQuery : query.keySet()) {
            if (consumedKeys.contains(keyQuery)) {
                ret = true;
                continue;
            }
            switch (keyQuery) {
                case "$and": {
                        // list of field queries - ANDs with any sibling top-level keys (#396)
                        @SuppressWarnings("unchecked")
                        List<Map<String, Object>> lst = ((List<Map<String, Object >> ) query.get(keyQuery));

                        for (Map<String, Object> q : lst) {
                            if (!matchesQueryInterpreted(q, toCheck, collation)) {
                                return false;
                            }
                        }

                        ret = true;
                        continue;
                    }

                case "$or": {
                        // list of or queries - ANDs with any sibling top-level keys (#396)
                        @SuppressWarnings("unchecked")
                        List<Map<String, Object>> lst = ((List<Map<String, Object >> ) query.get(keyQuery));
                        boolean anyMatch = false;

                        for (Map<String, Object> q : lst) {
                            if (matchesQueryInterpreted(q, toCheck, collation)) {
                                anyMatch = true;
                                break;
                            }
                        }

                        if (!anyMatch) {
                            return false;
                        }

                        ret = true;
                        continue;
                    }

                case "$not": {
                        //noinspection unchecked
                        if (matchesQueryInterpreted((Map<String, Object>) query.get(keyQuery), toCheck, collation)) {
                            return false;
                        }

                        ret = true;
                        continue;
                    }

                case "$nor": {
                        // list of or queries - ANDs with any sibling top-level keys (#396)
                        @SuppressWarnings("unchecked")
                        List<Map<String, Object>> lst = ((List<Map<String, Object >> ) query.get(keyQuery));

                        for (Map<String, Object> q : lst) {
                            if (matchesQueryInterpreted(q, toCheck, collation)) {
                                return false;
                            }
                        }

                        ret = true;
                        continue;
                    }

                case "$expr": {
                        org.slf4j.LoggerFactory.getLogger(QueryHelper.class).debug("QueryHelper: evaluating $expr = {}", query.get(keyQuery));
                        Collator exprCollator = getCollator(collation);
                        Object result;
                        if (exprCollator != null) {
                            result = evaluateExprWithCollation(query.get(keyQuery), toCheck, exprCollator);
                        } else {
                            Expr expr = Expr.parse(query.get(keyQuery));
                            result = expr.evaluate(toCheck);

                            if (result instanceof Expr) {
                                result = ((Expr) result).evaluate(toCheck);
                            }
                        }

                        org.slf4j.LoggerFactory.getLogger(QueryHelper.class).debug("QueryHelper: $expr result = {}", result);

                        if (exprCollator != null ? !exprTruthy(result) : !Boolean.TRUE.equals(result)) {
                            return false;
                        }

                        ret = true;
                        continue;
                    }

                case "$jsonSchema": {
                        Object schema = query.get(keyQuery);

                        if (!(schema instanceof Map)) {
                            return false;
                        }

                        if (!matchesJsonSchema((Map<String, Object>) schema, toCheck)) {
                            return false;
                        }

                        ret = true;
                        continue;
                    }

                case "$where":
                    if (!runWhere(query, toCheck)) {
                        return false;
                    }

                    ret = true;
                    continue;

                case "$textSearch":
                    // Internal operator for root-level $text queries (transformed by InMemoryDriver)
                    // Format: { $textSearch: { search: "terms", fields: ["field1", "field2"], caseSensitive: false } }
                    if (!matchesTextSearch(query.get(keyQuery), toCheck)) {
                        return false;
                    }
                    ret = true;
                    continue;

                default:
                    // Check if this is an unknown $ operator (like $big$)
                    // But allow known operators that may appear in recursive calls
                    if (keyQuery.startsWith("$") && !isKnownOperator(keyQuery)) {
                        throw new IllegalArgumentException("unknown top level operator: " + keyQuery);
                    }

                    if (!matchesFieldCondition(keyQuery, query, toCheck, collation)) {
                        return false;
                    }
                    ret = true;
                    continue;
            }
        }

        return ret;
    }

    /**
     * Evaluates a single field condition within a query document.
     * Extracted from matchesQuery so that multi-field queries correctly AND
     * all field conditions (previously, early returns in this block would
     * short-circuit the outer loop, skipping remaining fields).
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static boolean matchesFieldCondition(String keyQuery,
                                                  Map<String, Object> query,
                                                  Map<String, Object> toCheck,
                                                  Map<String, Object> collation) {
                    // field check
                    if (query.get(keyQuery) instanceof Pattern) {
                        // MOR-133: a regular expression as the value of a field is a predicate, as on mongod
                        return matchesFieldCondition(keyQuery, Doc.of(keyQuery, Doc.of("$regex", query.get(keyQuery))), toCheck, collation);
                    }
                    if (query.get(keyQuery) instanceof Map && isOperatorMap((Map<?, ?>) query.get(keyQuery))) {
                        // probably a query operand
                        @SuppressWarnings("unchecked")
                        Map<String, Object> commandMap = (Map<String, Object>) query.get(keyQuery);
                        validateRegexCondition(commandMap);
                        List<String> operators = new ArrayList<>();

                        for (String opKey : commandMap.keySet()) {
                            if (!"$options".equals(opKey)) {
                                operators.add(opKey);
                            }
                        }

                        if (operators.size() > 1) {
                            for (String opKey : operators) {
                                Map<String, Object> singleCommand = new LinkedHashMap<>();
                                singleCommand.put(opKey, commandMap.get(opKey));

                                if (commandMap.containsKey("$options") && ("$regex".equals(opKey) || "$regularExpression".equals(opKey))) {
                                    singleCommand.put("$options", commandMap.get("$options"));
                                }

                                Map<String, Object> singleQuery = new LinkedHashMap<>();
                                singleQuery.put(keyQuery, singleCommand);

                                if (!matchesQueryInterpreted(singleQuery, toCheck, collation)) {
                                    return false;
                                }
                            }

                            return true;
                        }
                        var it = commandMap.keySet().iterator();
                        String commandKey = it.next();

                        while (commandKey.equals("$options") && it.hasNext()) {
                            commandKey = it.next();
                        }

                        if (keyQuery.equals("$expr")) {
                            Expr e = Expr.parse(commandMap);
                            return Boolean.TRUE.equals(e.evaluate(toCheck));
                        }

                        Collator coll = null;

                        if (collation != null && !collation.isEmpty()) {
                            coll = getCollator(collation);
                            // add support for caseLevel: <boolean>,
                            //   caseFirst: <string>,
                            //   strength: <int>,
                            //   numericOrdering: <boolean>,
                            //   alternate: <string>,
                            //   maxVariable: <string>,
                            //   backwards: <boolean>
                        }

                        Object checkValue = toCheck;

                        if (keyQuery.contains(".")) {
                            // Optimization: split once and reuse the path array
                            String[] pth = keyQuery.split("\\.");
                            // Special handling for map field queries like "stringMap.key1"
                            if (pth.length >= 2 && toCheck.get(pth[0]) instanceof Map) {
                                Map<String, Object> mapField = (Map<String, Object>) toCheck.get(pth[0]);
                                if (pth.length == 2 && mapField.containsKey(pth[1])) {
                                    checkValue = mapField.get(pth[1]);
                                } else {
                                    // Handle nested paths - reuse already split pth
                                    checkValue = toCheck;

                                    for (String p : pth) {
                                        if (checkValue == null) {
                                            break;
                                        }

                                        if (checkValue instanceof Map) {
                                            checkValue = ((Map) checkValue).get(p);
                                        } else if (checkValue instanceof List) {
                                            try {
                                                int idx = Integer.valueOf(p);
                                                checkValue = ((List) checkValue).get(Integer.valueOf(p));
                                            } catch (Exception e) {
                                                //not an integer, probably some reference _internal_ to the list
                                                var lst = new ArrayList<>();

                                                for (var o : ((List) checkValue)) {
                                                    if (o instanceof Map) {
                                                        lst.add(((Map) o).get(p));
                                                    }
                                                }

                                                checkValue = lst;
                                            }
                                        }
                                    }
                                }
                            } else {
                                // Handle nested paths - reuse already split pth
                                checkValue = toCheck;

                                for (String p : pth) {
                                    if (checkValue == null) {
                                        break;
                                    }

                                    if (checkValue instanceof Map) {
                                        checkValue = ((Map) checkValue).get(p);
                                    } else if (checkValue instanceof List) {
                                        try {
                                            int idx = Integer.valueOf(p);
                                            checkValue = ((List) checkValue).get(Integer.valueOf(p));
                                        } catch (Exception e) {
                                            //not an integer, probably some reference _internal_ to the list
                                            var lst = new ArrayList<>();

                                            for (var o : ((List) checkValue)) {
                                                if (o instanceof Map) {
                                                    lst.add(((Map) o).get(p));
                                                }
                                            }

                                            checkValue = lst;
                                        }
                                    }
                                }
                            }
                        } else {
                            checkValue = toCheck.get(keyQuery);
                        }

                        switch (commandKey) {
                            case "$where":
                                return runWhere(query, toCheck);

                            case "$eq":
                                if (checkValue == null && commandMap.get(commandKey) == null) {
                                    return true;
                                }

                                if (checkValue == null || commandMap.get(commandKey) == null) {
                                    return false;
                                }

                                if (checkValue instanceof List) {
                                    for (Object value : (List) checkValue) {
                                        if (compareValues(value, commandMap.get(commandKey), coll)) {
                                            return true;
                                        }
                                    }

                                    return false;
                                }

                                return compareValues(checkValue, commandMap.get(commandKey), coll);

                            case "$lte":
                            case "$lt":
                                List lst = null;
                                int offset = 0;

                                if (commandKey.equals("$lt")) {
                                    offset = -1;
                                }

                                if (checkValue instanceof List) {
                                    lst = (List) checkValue;
                                } else if (checkValue != null) {
                                    lst = List.of(checkValue);
                                }

                                if (lst == null) {
                                    return false;
                                }

                                for (var cv : lst) {
                                    if (cv == null) {
                                        continue;
                                    }

                                    if (compareLessThan(cv, commandMap.get(commandKey), offset, coll)) {
                                        return true;
                                    }
                                }

                                return false;

                            case "$gte":
                            case "$gt":
                                lst = null;
                                offset = 0;

                                if (commandKey.equals("$gt")) {
                                    offset = 1;
                                }

                                if (checkValue instanceof List) {
                                    lst = (List) checkValue;
                                } else if (checkValue != null) {
                                    lst = List.of(checkValue);
                                }

                                if (lst == null) {
                                    return false;
                                }

                                for (var cv : lst) {
                                    if (cv == null) {
                                        continue;
                                    }

                                    if (compareGreaterThan(cv, commandMap.get(commandKey), offset, coll)) {
                                        return true;
                                    }
                                }

                                return false;

                            case "$mod":
                                List modArr = (List) commandMap.get(commandKey);
                                int div = ((Number) modArr.get(0)).intValue();
                                int rem = ((Number) modArr.get(1)).intValue();

                                // Array-valued fields match per element, like the sibling comparison
                                // operators. The old code cast straight to Number and threw a
                                // ClassCastException on a List (#251).
                                if (checkValue instanceof List) {
                                    for (Object element : (List) checkValue) {
                                        if (element instanceof Number && ((Number) element).intValue() % div == rem) {
                                            return true;
                                        }
                                    }

                                    return false;
                                }

                                if (!(checkValue instanceof Number)) {
                                    return false;
                                }

                                return ((Number) checkValue).intValue() % div == rem;

                            case "$ne":
                                if (checkValue instanceof List) {
                                    for (Object element : (List) checkValue) {
                                        if (compareValues(element, commandMap.get(commandKey), coll)) {
                                            return false;
                                        }
                                    }

                                    return true;
                                }

                                if (checkValue == null && commandMap.get(commandKey) == null) {
                                    return false;
                                }

                                return !compareValues(checkValue, commandMap.get(commandKey), coll);

                            case "$exists":
                                boolean exists;

                                if (keyQuery.contains(".")) {
                                    LookupResult lookup = resolveValuesForPath(toCheck, keyQuery.split("\\."), 0);
                                    exists = lookup.pathExists;
                                } else {
                                    exists = fieldExists(toCheck, keyQuery);

                                    if (!exists && keyQuery.contains("_")) {
                                        String camelCaseField = convertSnakeToCamelCase(keyQuery);
                                        exists = fieldExists(toCheck, camelCaseField);
                                    }

                                    if (!exists && !keyQuery.contains("_")) {
                                        String snakeCaseField = convertCamelToSnakeCase(keyQuery);
                                        exists = fieldExists(toCheck, snakeCaseField);
                                    }
                                }

                                Object existsOperand = commandMap.get(commandKey);
                                boolean expectExists = Boolean.TRUE.equals(existsOperand)
                                 || "true".equals(existsOperand)
                                 || Integer.valueOf(1).equals(existsOperand);

                                return expectExists ? exists : !exists;

                            case "$nin":
                                List<?> ninList = asValueList(commandMap.get(commandKey));
                                boolean foundNin = false;

                                if (anyRegexMatches(regexElements(ninList), checkValue)) {
                                    return false;
                                }

                                // When collation is present, use O(n) comparison that respects collation
                                // Otherwise use O(1) HashSet lookup
                                if (coll != null) {
                                    for (Object v : ninList) {
                                        Object normalized = normalizeId(v);
                                        if (checkValue instanceof List) {
                                            for (Object element : (List) checkValue) {
                                                if (compareValues(element, normalized, coll)) {
                                                    foundNin = true;
                                                    break;
                                                }
                                            }
                                        } else if (compareValues(checkValue, normalized, coll)) {
                                            foundNin = true;
                                        }
                                        if (foundNin) break;
                                    }
                                } else {
                                    // Optimize: use HashSet for O(1) lookup when no collation
                                    Set<Object> ninSet = new HashSet<>(ninList.size());
                                    for (Object v : ninList) {
                                        ninSet.add(normalizeId(v));
                                    }
                                    if (checkValue instanceof List) {
                                        for (Object element : (List) checkValue) {
                                            Object normalizedElement = normalizeId(element);
                                            if (ninSet.contains(normalizedElement)) {
                                                foundNin = true;
                                                break;
                                            }
                                        }
                                    } else {
                                        Object normalizedCheck = normalizeId(checkValue);
                                        foundNin = ninSet.contains(normalizedCheck);
                                    }
                                }
                                return !foundNin;

                            case "$in":
                                List<?> inList = asValueList(commandMap.get(commandKey));

                                if (anyRegexMatches(regexElements(inList), checkValue)) {
                                    return true;
                                }

                                // When collation is present, use O(n) comparison that respects collation
                                // Otherwise use O(1) HashSet lookup
                                if (coll != null) {
                                    for (Object v : inList) {
                                        Object normalized = normalizeId(v);
                                        if (checkValue instanceof List) {
                                            for (Object element : (List) checkValue) {
                                                if (compareValues(element, normalized, coll)) {
                                                    return true;
                                                }
                                            }
                                        } else if (compareValues(checkValue, normalized, coll)) {
                                            return true;
                                        }
                                    }
                                    return false;
                                } else {
                                    // Optimize: use HashSet for O(1) lookup when no collation
                                    Set<Object> inSet = new HashSet<>(inList.size());
                                    for (Object v : inList) {
                                        inSet.add(normalizeId(v));
                                    }
                                    if (checkValue instanceof List) {
                                        for (Object element : (List) checkValue) {
                                            Object normalizedElement = normalizeId(element);
                                            if (inSet.contains(normalizedElement)) {
                                                return true;
                                            }
                                        }
                                    } else {
                                        Object normalizedCheck = normalizeId(checkValue);
                                        if (inSet.contains(normalizedCheck)) {
                                            return true;
                                        }
                                    }
                                    return false;
                                }

                            case "$comment":
                                return true;

                            case "$expr":
                                Object exprOperand = commandMap.get(commandKey);
                                Collator fieldExprCollator = getCollator(collation);
                                if (fieldExprCollator != null) {
                                    return exprTruthy(evaluateExprWithCollation(exprOperand, toCheck, fieldExprCollator));
                                }
                                Object ev = ((Expr) exprOperand).evaluate(toCheck);
                                return ev != null && (ev.equals(Boolean.TRUE) || ev.equals(1) || ev.equals("true"));

                            case "$not":
                                // $not on field level: {field: {$not: {$regex: ...}}}
                                // Wrap the $not content back into a field query so matchesQuery
                                // can apply it against the correct field value.
                                Map<String, Object> notInner = commandMap.get(commandKey) instanceof Pattern ? Doc.of("$regex", commandMap.get(commandKey))
                                                               : (Map<String, Object>) commandMap.get(commandKey);
                                return !(matchesQueryInterpreted(Map.of(keyQuery, notInner), toCheck, collation));

                            case "$regex":
                            case "$regularExpression":
                            case "$text":
                                Object valtoCheck = null;

                                if (keyQuery.contains(".")) {
                                    // path
                                    String[] b = keyQuery.split("\\.");
                                    Map<String, Object> val = toCheck;

                                    for (int i = 0; i < b.length; i++) {
                                        String el = b[i];
                                        Object candidate = val.get(el);

                                        if (candidate == null) {
                                            // did not find path in object
                                            return false;
                                        }

                                        if (!(candidate instanceof Map) && i < b.length - 1) {
                                            // found path element, but it is not a map
                                            return false;
                                        } else if (i < b.length - 1) {
                                            val = (Map) candidate;
                                        }

                                        if (i == b.length - 1) {
                                            valtoCheck = candidate;
                                        }
                                    }
                                } else {
                                    valtoCheck = checkValue;
                                }

                                int opts = regexOptionFlags(commandMap);

                                if (valtoCheck == null) {
                                    return false;
                                }

                                if (commandKey.equals("$text")) {
                                    String srch = commandMap.get("$text").toString().toLowerCase();
                                    List<String> tokens = new ArrayList<>();

                                    // Use pre-compiled patterns for performance
                                    var matcher = TEXT_PHRASE_PATTERN.matcher(srch);
                                    while (matcher.find()) {
                                        tokens.add(matcher.group(1));
                                    }

                                    srch = matcher.replaceAll(" ");
                                    srch = TEXT_CLEANUP_PATTERN.matcher(srch).replaceAll(" ");
                                    tokens.addAll(Arrays.asList(TEXT_SPLIT_PATTERN.split(srch.trim())));

                                    String valueText = valtoCheck.toString().toLowerCase();

                                    for (String token : tokens) {
                                        if (token == null || token.isBlank()) {
                                            continue;
                                        }

                                        if (!valueText.contains(token)) {
                                            return false;
                                        }
                                    }

                                    return !tokens.isEmpty();
                                } else {
                                    Pattern regexPattern = buildRegexPattern(commandMap, opts);

                                    if (regexPattern == null) {
                                        return false;
                                    }

                                    return regexMatches(regexPattern, valtoCheck);
                                }

                            case "$type":
                                Object typeSpec = commandMap.get(commandKey);
                                List<MongoType> types = new ArrayList<>();

                                if (typeSpec instanceof List) {
                                    // MongoDB's array form: match if the field is ANY of the listed
                                    // types. This previously fell into the else-branch below and always
                                    // returned false (#251).
                                    for (Object t : (List) typeSpec) {
                                        if (t instanceof Number) {
                                            types.add(MongoType.findByValue(((Number) t).intValue()));
                                        } else if (t instanceof String) {
                                            types.add(MongoType.findByTxt((String) t));
                                        }
                                    }
                                } else if (typeSpec instanceof Number) {
                                    types.add(MongoType.findByValue(((Number) typeSpec).intValue()));
                                } else if (typeSpec instanceof String) {
                                    types.add(MongoType.findByTxt((String) typeSpec));
                                } else {
                                    log.error("Type specification needs to be an int, a string or an array of those - not "
                                              + (typeSpec == null ? "null" : typeSpec.getClass().getName()));
                                    return false;
                                }

                                List elements = new ArrayList();

                                if (checkValue instanceof List) {
                                    elements = (List) checkValue;
                                } else {
                                    elements.add(checkValue);
                                }

                                for (Object o : elements) {
                                    for (MongoType t : types) {
                                        if (t != null && matchesType(o, t)) {
                                            return true;
                                        }
                                    }
                                }

                                return false;

                            case "$jsonSchema":
                                // $jsonSchema is only valid as a top-level predicate in MongoDB
                                // ({ $jsonSchema: <schema> }). In field position mongod rejects the
                                // query; previously this break fell through to `return true` and
                                // silently matched every document (#397).
                                throw new IllegalArgumentException("unknown operator: $jsonSchema");

                            case "$geoIntersects":
                                if (!geoIntersects(checkValue, commandMap.get(commandKey))) {
                                    return false;
                                }

                                return true;

                            case "$nearSphere":
                            case "$near":
                                if (!(checkValue instanceof List)) {
                                    log.warn("No proper coordinates found");
                                    return false;
                                }

                                if ((commandMap.get(commandKey) instanceof Map)) {
                                    Map qmap = ((Map) commandMap.get(commandKey));
                                    Map geo = (Map) qmap.get("$geometry");

                                    if (geo.containsKey("type")) {
                                        if (!geo.get("type").equals("Point")) {
                                            log.warn("$near needs a point as parameter");
                                            return false;
                                        }

                                        List<Double> coord = (List<Double>) geo.get("coordinates");

                                        if (coord == null || coord.size() != 2) {
                                            log.warn("Coordinates for point wrong!");
                                            return false;
                                        }

                                        double lat1 = (Double) coord.get(1);
                                        double lon1 = (Double) coord.get(0);
                                        double lat2 = ((List<Double>) checkValue).get(1);
                                        double lon2 = ((List<Double>) checkValue).get(0);
                                        // The math module contains a function
                                        // named toRadians which converts from
                                        // degrees to radians.
                                        lon1 = Math.toRadians(lon1);
                                        lon2 = Math.toRadians(lon2);
                                        lat1 = Math.toRadians(lat1);
                                        lat2 = Math.toRadians(lat2);
                                        // Haversine toRadiansent,eol,start
                                        double dlon = lon2 - lon1;
                                        double dlat = lat2 - lat1;
                                        double a = Math.pow(Math.sin(dlat / 2), 2) + Math.cos(lat1) * Math.cos(lat2) * Math.pow(Math.sin(dlon / 2), 2);
                                        double c = 2 * Math.asin(Math.sqrt(a));
                                        // Radius of earth
                                        double r = 6371;
                                        double distance = c * r;

                                        if (qmap.containsKey("$minDistance") && distance < (Double) qmap.get("$minDistance")) {
                                            return false;
                                        }

                                        if (qmap.containsKey("$maxDistance") && distance > (Double) qmap.get("$maxDistance")) {
                                            return false;
                                        }

                                        if (!qmap.containsKey("$maxDistance") && !qmap.containsKey("$minDistance")) {
                                            log.warn("No distance given?");
                                            return true;
                                        }

                                        return true;
                                    }

                                    return false;
                                } else {
                                    log.error("Could not parse near query");
                                    return false;
                                }

                            case "$geoWithin":
                                if (!(checkValue instanceof List)) {
                                    log.warn("No proper coordinates found");
                                    return false;
                                }

                                if (!(commandMap.get(commandKey) instanceof Map)) {
                                    log.warn("No proper geoWithin query for " + keyQuery);
                                    return false;
                                }

                                Map<String, Object> geoQuery = (Map<String, Object>) commandMap.get(commandKey);
                                List coordToCheckWithin = (List) checkValue;

                                if (geoQuery.containsKey("$box")) {
                                    // coordinates=list of 2 points
                                    List coords = (List) geoQuery.get("$box");

                                    if (coords.size() > 2) {
                                        log.error("Box coordinates should be 2 Points!");
                                    } else if (coords.size() < 2) {
                                        log.error("No proper box coordinates");
                                        return false;
                                    }

                                    // checking on a flat surface!
                                    var upperLeftX = (Double)((List)(coords.get(0))).get(0);
                                    var upperLeftY = (Double)((List)(coords.get(0))).get(1);
                                    var lowerRightX = (Double)((List)(coords.get(1))).get(0);
                                    var lowerRightY = (Double)((List)(coords.get(1))).get(1);

                                    if (lowerRightX < upperLeftX) {
                                        var tmp = upperLeftX;
                                        upperLeftX = lowerRightX;
                                        lowerRightX = tmp;
                                    }

                                    if (lowerRightY < upperLeftY) {
                                        var tmp = upperLeftY;
                                        upperLeftY = lowerRightY;
                                        lowerRightY = tmp;
                                    }

                                    if (coordToCheckWithin.size() == 2 && coordToCheckWithin.get(0) instanceof Double) {
                                        // single coordinate
                                        var x = (Double)((List) coordToCheckWithin).get(0);
                                        var y = (Double)((List) coordToCheckWithin).get(1);

                                        if (x > lowerRightX || x < upperLeftX) {
                                            return false;
                                        }

                                        if (y > lowerRightY || y < upperLeftY) {
                                            return false;
                                        }

                                        return true;
                                    }

                                    for (Object o : coordToCheckWithin) {
                                        for (List<Double> coord : ((List<List<Double >> ) o)) {
                                            var x = coord.get(0);
                                            var y = coord.get(1);

                                            if (x > lowerRightX || x < upperLeftX) {
                                                return false;
                                            }

                                            if (y > lowerRightY || y < upperLeftY) {
                                                return false;
                                            }
                                        }
                                    }

                                    return true;
                                }

                                // #242: $center/$centerSphere/$polygon previously matched no branch here
                                // and fell through to the method's unconditional "return true", so EVERY
                                // document silently matched. Like $box above, a multi-point field must
                                // have all of its points inside the shape.
                                if (geoQuery.containsKey("$center")) {
                                    return geoWithinCircle(coordToCheckWithin, geoQuery.get("$center"), false);
                                }

                                if (geoQuery.containsKey("$centerSphere")) {
                                    return geoWithinCircle(coordToCheckWithin, geoQuery.get("$centerSphere"), true);
                                }

                                if (geoQuery.containsKey("$polygon")) {
                                    return geoWithinPolygon(coordToCheckWithin, geoQuery.get("$polygon"));
                                }

                                // Unknown/unimplemented shape (e.g. GeoJSON $geometry): fail closed rather
                                // than matching the whole collection.
                                log.error("Unsupported $geoWithin shape " + geoQuery.keySet() + " - not matching");
                                return false;

                            case "$all":
                                if (!(commandMap.get(commandKey) instanceof List)) {
                                    log.warn("Syntax: $all: [ v1,v2,v3... ]");
                                    return false;
                                }

                                // a value that is no array is its only element, a missing field is null (GH-401)
                                List toCheckValList = checkValue instanceof List ? (List) checkValue : Collections.singletonList(checkValue);
                                List queryValues = (List) commandMap.get(commandKey);

                                // $all with an empty array never matches in MongoDB. The old code's loop
                                // body simply never ran and fell through to "return true" (#251).
                                if (queryValues.isEmpty()) {
                                    return false;
                                }

                                // Optimize: use HashSet for O(1) lookups instead of O(n) List.contains().
                                // #342/#344: both sides are canonicalized exactly like the $in/$nin sets
                                // (integral wrappers and exactly-integral Doubles lifted to Long), or
                                // {$all: [2]} misses a stored [2L] / [2.0] while $in hits it.
                                Set<Object> checkSet = new HashSet<>(toCheckValList.size());
                                for (Object element : toCheckValList) {
                                    checkSet.add(normalizeNumeric(normalizeId(element)));
                                }

                                for (Object o : queryValues) {
                                    // {$all: [{$elemMatch: {...}}, ...]}: each entry is a sub-query to be
                                    // evaluated against the array's elements. The old code looked the
                                    // literal {$elemMatch:...} map up by equality in checkSet, so this
                                    // combination never matched anything (#251).
                                    if (o instanceof Map && ((Map<?, ?>) o).size() == 1
                                            && ((Map<?, ?>) o).get("$elemMatch") instanceof Map) {
                                        Map<String, Object> criteria = (Map<String, Object>) ((Map<?, ?>) o).get("$elemMatch");
                                        boolean anyMatch = false;

                                        for (Object element : toCheckValList) {
                                            Map<String, Object> asDoc = element instanceof Map
                                                                        ? (Map<String, Object>) element : Doc.of("value", element);

                                            if (matchesQueryInterpreted(criteria, asDoc, null)
                                                    || matchesQueryInterpreted(Doc.of("value", criteria), asDoc, null)) {
                                                anyMatch = true;
                                                break;
                                            }
                                        }

                                        if (!anyMatch) {
                                            return false;
                                        }

                                        continue;
                                    }

                                    if (o instanceof Pattern) {
                                        // MOR-133: a regular expression in $all is a predicate on the elements
                                        if (!anyRegexMatches(regexElements(List.of(o)), toCheckValList)) {
                                            return false;
                                        }

                                        continue;
                                    }

                                    if (!checkSet.contains(normalizeNumeric(normalizeId(o)))) {
                                        return false;
                                    }
                                }

                                return true;

                            case "$size":
                                if (checkValue == null) {
                                    // A missing field is not an empty array - MongoDB never matches it
                                    // against $size (the old code matched it against $size: 0) (#251).
                                    return false;
                                }

                                if (!(checkValue instanceof List)) {
                                    log.warn("Trying $size on non-list value");
                                    return false;
                                }

                                return commandMap.get(commandKey).equals(((List) checkValue).size());

                            case "$elemMatch":
                                if (checkValue == null) {
                                    return false;
                                }

                                if (!(checkValue instanceof List)) {
                                    log.warn("Trying $elemMatch on non-list value");
                                    return false;
                                }

                                if (!(commandMap.get(commandKey) instanceof Map)) {
                                    log.warn("Syntax: $elemMatch { field: QUERYMAP}");
                                    return false;
                                }

                                List valList = (List) checkValue;
                                Map<String, Object> queryMap = (Map<String, Object>) commandMap.get(commandKey);

                                for (Object o : valList) {
                                    if (!(o instanceof Map)) {
                                        o = Doc.of("value", o);
                                    }

                                    if (matchesQueryInterpreted(queryMap, (Map<String, Object>) o, null) || matchesQueryInterpreted(Doc.of("value", queryMap), (Map<String, Object>) o, null)) {
                                        return true;
                                    }
                                }

                                return false;

                            case "$bitsAnySet":
                            case "$bitsAllClear":
                            case "$bitsAllSet":
                            case "$bitsAnyClear":
                                if (checkValue == null) {
                                    return false;
                                }

                                long value = 0;

                                if (commandMap.get(commandKey) instanceof Integer) {
                                    value = ((Integer) commandMap.get(commandKey)).longValue();
                                } else if (commandMap.get(commandKey) instanceof Long) {
                                    value = ((Long) commandMap.get(commandKey));
                                } else if (commandMap.get(commandKey) instanceof List) {
                                    for (Object o : ((List) commandMap.get(commandKey))) {
                                        if (o instanceof Number) {
                                            value = value | 1L << ((Number) o).intValue();
                                        }
                                    }
                                } else if (commandMap.get(commandKey) instanceof byte[]) {
                                    var b = (byte[]) commandMap.get(commandKey);
                                    // long
                                    var bits = 0;

                                    // Walk from the least significant (last) byte down to index 0. The
                                    // old loop counted UP from b.length-1, so a multi-byte mask threw
                                    // an ArrayIndexOutOfBoundsException and a single-byte mask never
                                    // entered the loop at all, silently decoding to 0 (#251).
                                    // The & 0xFF keeps a high-bit byte from sign-extending.
                                    for (int idx = b.length - 1; idx >= 0; idx--) {
                                        value = value | ((b[idx] & 0xFFL) << bits);
                                        bits += 8;
                                    }
                                }

                                long chkVal = 0;

                                if (checkValue instanceof Integer) {
                                    chkVal = ((Integer) checkValue).longValue();
                                } else if (checkValue instanceof Long) {
                                    chkVal = ((Long) checkValue);
                                } else if (checkValue instanceof Byte) {
                                    chkVal = ((Byte) checkValue).byteValue();
                                }

                                if (commandKey.equals("$bitsAnySet")) {
                                    return (value & chkVal) != 0;
                                } else if (commandKey.equals("$bitsAllSet")) {
                                    return (value & chkVal) == value;
                                } else if (commandKey.equals("$bitsAnyClear")) {
                                    return (value & chkVal) < value;
                                } else {                                                                                         // if (k.equals("$bitsAllClear")
                                    return (value & chkVal) == 0;
                                }

                            case "$options":
                                break;

                            default:
                                // Check if this is an unknown $ operator
                                if (commandKey.startsWith("$") && !isKnownOperator(commandKey)) {
                                    throw new IllegalArgumentException("unknown operator: " + commandKey);
                                }

                                //equals check
                                if (toCheck.containsKey(commandKey)) {
                                    return toCheck.get(commandKey).equals(commandMap.get(commandKey));
                                }

                                if (keyQuery.equals("value")) {
                                    return false;
                                }

                                return commandMap.equals(toCheck);
                        }
                        // Fallthrough from the $options modifier case only
                        return true;
                    } else {
                        if (keyQuery.contains(".")) {
                            String[] path = keyQuery.split("\\.");
                            LookupResult lookup = resolveValuesForPath(toCheck, path, 0);
                            Object expected = query.get(keyQuery);

                            if (!lookup.pathExists) {
                                return expected == null;
                            }

                            if (expected == null) {
                                if (lookup.values.isEmpty()) {
                                    return true;
                                }

                                for (Object candidate : lookup.values) {
                                    if (candidate == null) {
                                        return true;
                                    }
                                }

                                return false;
                            }

                            Collator coll = null;

                            if (collation != null && !collation.isEmpty()) {
                                coll = getCollator(collation);
                            }

                            for (Object candidate : lookup.values) {
                                if (candidate instanceof List) {
                                    if (expected instanceof List && listEquals((List<?>) candidate, (List<?>) expected, coll)) {
                                        return true;
                                    }

                                    for (Object element : (List) candidate) {
                                        if (compareValues(element, expected, coll)) {
                                            return true;
                                        }
                                    }
                                    continue;
                                }

                                if (compareValues(candidate, expected, coll)) {
                                    return true;
                                }
                            }

                            return false;
                        }

                        if (toCheck.get(keyQuery) == null && query.get(keyQuery) == null) {
                            return true;
                        }

                        if (toCheck.get(keyQuery) == null && query.get(keyQuery) != null) {
                            return false;
                        }

                        // value comparison - checking specific field in query
                        // Note: query may contain multiple fields due to auto-variables, but we only check keyQuery

                        if (toCheck.get(keyQuery) instanceof MorphiumId || toCheck.get(keyQuery) instanceof ObjectId) {
                            // GH-604: an id equals an id, never the String of its digits
                            Object queryValue = query.get(keyQuery);
                            return queryValue != null && valueEquals(toCheck.get(keyQuery), queryValue);
                        }

                        if (toCheck.get(keyQuery) instanceof List) {
                            List lst = (List) toCheck.get(keyQuery);
                            Object qv = query.get(keyQuery);
                            if (collation != null && qv instanceof String) {
                                var c = getCollator(collation);
                                if (c != null) {
                                    for (Object v2 : lst) {
                                        if (v2 instanceof String && c.equals((String) v2, (String) qv)) return true;
                                    }
                                    return false;
                                }
                            }
                            if (qv instanceof List
                                    && listEquals(lst, (List<?>) qv, collation != null ? getCollator(collation) : null)) {
                                return true;
                            }
                            if (lst.contains(qv)) {
                                return true;
                            }
                            if ((qv instanceof MorphiumId || qv instanceof ObjectId) && lst.stream().anyMatch(e -> e != null && valueEquals(e, qv))) {
                                return true;
                            }
                            // #342: contains() is equals-based - a Long element never equals an
                            // Integer probe. Integral wrappers compare numerically; #344 adds
                            // Double, exactly (see numericEquals); MOR-137 content bytes and
                            // MOR-143 BigDecimal round-trip through valueEquals.
                            if (isNumericWrapper(qv) || qv instanceof byte[] || isDecimalWrapper(qv)) {
                                for (Object element : lst) {
                                    if (valueEquals(element, qv)) {
                                        return true;
                                    }
                                }
                            }
                            return false;
                        }

                        if (collation != null && toCheck.get(keyQuery) instanceof String && query.get(keyQuery) instanceof String) {
                            var c = getCollator(collation);
                            if (c != null) {
                                return c.equals((String) toCheck.get(keyQuery), (String) query.get(keyQuery));
                            }
                        }
                        // #342: equals() alone misses cross-wrapper integral matches - a long
                        // field never matched its own integer query literal, and after a
                        // dump/restore (every number a Long) even int fields stopped matching.
                        // #344: the same for a stored 2.0 against the literal 2 - the $eq
                        // operator path already said yes, this direct path said no.
                        Object docVal = toCheck.get(keyQuery);
                        Object queryVal = query.get(keyQuery);
                        return docVal != null && valueEquals(docVal, queryVal);
                    }
    }

    /**
     * True when the map holds query operators ($in, $gte, ...). A map WITHOUT any $-prefixed key
     * is a literal document value on mongodb: {@code {field: {a: 1}}} matches a document (or an
     * array element) equal to it, not an operator expression.
     */
    static boolean isOperatorMap(Map<?, ?> m) {
        for (Object k : m.keySet()) {
            if (k instanceof String ks && ks.startsWith("$")) {
                return true;
            }
        }
        return false;
    }

    static boolean matchesJsonSchema(Map<String, Object> schema, Map<String, Object> document) {
        if (schema == null) {
            return true;
        }

        try {
            return validateJsonSchema(schema, document);
        } catch (ClassCastException e) {
            log.debug("$jsonSchema evaluation failed because of incompatible schema definition: {}", e.getMessage());
            return false;
        }
    }

    private interface Geometry {
        boolean intersects(Geometry other);
    }

    private static final class PointGeometry implements Geometry {
        private final double x;
        private final double y;

        PointGeometry(List<?> coordinates) {
            this.x = toDouble(coordinates, 0);
            this.y = toDouble(coordinates, 1);
        }

        @Override
        public boolean intersects(Geometry other) {
            if (other instanceof PointGeometry) {
                PointGeometry p = (PointGeometry) other;
                return Double.compare(x, p.x) == 0 && Double.compare(y, p.y) == 0;
            }

            if (other instanceof LineStringGeometry) {
                return ((LineStringGeometry) other).contains(x, y);
            }

            if (other instanceof PolygonGeometry) {
                return ((PolygonGeometry) other).contains(x, y);
            }

            if (other instanceof MultiGeometry) {
                return ((MultiGeometry) other).intersects(this);
            }

            return false;
        }
    }

    private static final class LineStringGeometry implements Geometry {
        private final double[] xs;
        private final double[] ys;

        LineStringGeometry(List<?> coordinates) {
            int len = coordinates.size();
            xs = new double[len];
            ys = new double[len];

            for (int i = 0; i < len; i++) {
                List<?> point = toListView(coordinates.get(i));
                xs[i] = toDouble(point, 0);
                ys[i] = toDouble(point, 1);
            }
        }

        boolean contains(double px, double py) {
            for (int i = 0; i < xs.length - 1; i++) {
                double x1 = xs[i];
                double y1 = ys[i];
                double x2 = xs[i + 1];
                double y2 = ys[i + 1];

                if (pointOnSegment(px, py, x1, y1, x2, y2)) {
                    return true;
                }
            }

            return false;
        }

        boolean intersectsLine(LineStringGeometry other) {
            for (int i = 0; i < xs.length - 1; i++) {
                double x1 = xs[i];
                double y1 = ys[i];
                double x2 = xs[i + 1];
                double y2 = ys[i + 1];

                for (int j = 0; j < other.xs.length - 1; j++) {
                    double x3 = other.xs[j];
                    double y3 = other.ys[j];
                    double x4 = other.xs[j + 1];
                    double y4 = other.ys[j + 1];

                    if (segmentsIntersect(x1, y1, x2, y2, x3, y3, x4, y4)) {
                        return true;
                    }
                }
            }

            return false;
        }

        @Override
        public boolean intersects(Geometry other) {
            if (other instanceof PointGeometry) {
                PointGeometry p = (PointGeometry) other;
                return contains(p.x, p.y);
            }

            if (other instanceof LineStringGeometry) {
                LineStringGeometry line = (LineStringGeometry) other;
                return intersectsLine(line) || line.intersectsLine(this);
            }

            if (other instanceof PolygonGeometry) {
                PolygonGeometry polygon = (PolygonGeometry) other;
                if (polygon.contains(xs[0], ys[0])) {
                    return true;
                }

                return polygon.intersectsLine(this);
            }

            if (other instanceof MultiGeometry) {
                return other.intersects(this);
            }

            return false;
        }
    }

    private static final class PolygonGeometry implements Geometry {
        private final List<LineStringGeometry> rings;

        PolygonGeometry(List<?> coordinates) {
            rings = new ArrayList<>();

            for (Object ringObj : coordinates) {
                List<?> ring = toListView(ringObj);
                if (ring == null || ring.size() < 4) {
                    continue;
                }

                rings.add(new LineStringGeometry(ring));
            }
        }

        boolean contains(double px, double py) {
            if (rings.isEmpty()) {
                return false;
            }

            if (!pointInPolygon(px, py, rings.get(0))) {
                return false;
            }

            for (int i = 1; i < rings.size(); i++) {
                if (pointInPolygon(px, py, rings.get(i))) {
                    return false;
                }
            }

            return true;
        }

        boolean intersectsLine(LineStringGeometry line) {
            if (contains(line.xs[0], line.ys[0])) {
                return true;
            }

            for (LineStringGeometry ring : rings) {
                if (ring.intersectsLine(line)) {
                    return true;
                }
            }

            return false;
        }

        @Override
        public boolean intersects(Geometry other) {
            if (other instanceof PointGeometry) {
                PointGeometry point = (PointGeometry) other;
                return contains(point.x, point.y);
            }

            if (other instanceof LineStringGeometry) {
                return intersectsLine((LineStringGeometry) other);
            }

            if (other instanceof PolygonGeometry) {
                PolygonGeometry polygon = (PolygonGeometry) other;

                if (this.contains(polygon.rings.get(0).xs[0], polygon.rings.get(0).ys[0])
                 || polygon.contains(rings.get(0).xs[0], rings.get(0).ys[0])) {
                    return true;
                }

                for (LineStringGeometry ring : rings) {
                    if (polygon.intersectsLine(ring)) {
                        return true;
                    }
                }

                for (LineStringGeometry otherRing : polygon.rings) {
                    if (this.intersectsLine(otherRing)) {
                        return true;
                    }
                }

                return false;
            }

            if (other instanceof MultiGeometry) {
                return other.intersects(this);
            }

            return false;
        }
    }

    private static final class MultiGeometry implements Geometry {
        private final List<Geometry> components = new ArrayList<>();

        MultiGeometry(List<?> coordinates, String componentType) {
            for (Object component : coordinates) {
                Geometry geometry = toGeometry(componentType, toListView(component));

                if (geometry != null) {
                    components.add(geometry);
                }
            }
        }

        @Override
        public boolean intersects(Geometry other) {
            for (Geometry component : components) {
                if (component.intersects(other)) {
                    return true;
                }
            }

            return false;
        }
    }

    private static Geometry toGeometry(String type, List<?> coordinates) {
        if (type == null || coordinates == null) {
            return null;
        }

        type = type.toLowerCase(Locale.ROOT);

        switch (type) {
        case "point":
            return new PointGeometry(coordinates);

        case "linestring":
            return new LineStringGeometry(coordinates);

        case "polygon":
            return new PolygonGeometry(coordinates);

        case "multipoint":
            return new MultiGeometry(coordinates, "point");

        case "multilinestring":
            return new MultiGeometry(coordinates, "linestring");

        case "multipolygon":
            return new MultiGeometry(coordinates, "polygon");

        default:
            log.warn("Unsupported geo type '{}'", type);
            return null;
        }
    }

    private static double toDouble(List<?> point, int index) {
        if (point == null || point.size() <= index) {
            return Double.NaN;
        }

        Object value = point.get(index);

        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }

        if (value instanceof String) {
            try {
                return Double.parseDouble((String) value);
            } catch (NumberFormatException ignored) {
                return Double.NaN;
            }
        }

        return Double.NaN;
    }

    private static boolean pointOnSegment(double px, double py, double x1, double y1, double x2, double y2) {
        double cross = (px - x1) * (y2 - y1) - (py - y1) * (x2 - x1);

        if (Math.abs(cross) > 1e-9) {
            return false;
        }

        double dot = (px - x1) * (px - x2) + (py - y1) * (py - y2);
        return dot <= 0;
    }

    private static boolean segmentsIntersect(double x1, double y1, double x2, double y2,
            double x3, double y3, double x4, double y4) {
        double d1 = direction(x3, y3, x4, y4, x1, y1);
        double d2 = direction(x3, y3, x4, y4, x2, y2);
        double d3 = direction(x1, y1, x2, y2, x3, y3);
        double d4 = direction(x1, y1, x2, y2, x4, y4);

        if (((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0))
         && ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0))) {
            return true;
        }

        if (Math.abs(d1) < 1e-9 && pointOnSegment(x1, y1, x3, y3, x4, y4)) {
            return true;
        }

        if (Math.abs(d2) < 1e-9 && pointOnSegment(x2, y2, x3, y3, x4, y4)) {
            return true;
        }

        if (Math.abs(d3) < 1e-9 && pointOnSegment(x3, y3, x1, y1, x2, y2)) {
            return true;
        }

        if (Math.abs(d4) < 1e-9 && pointOnSegment(x4, y4, x1, y1, x2, y2)) {
            return true;
        }

        return false;
    }

    private static double direction(double xi, double yi, double xj, double yj, double xk, double yk) {
        return (xk - xi) * (yj - yi) - (xj - xi) * (yk - yi);
    }

    private static boolean pointInPolygon(double px, double py, LineStringGeometry ring) {
        int intersections = 0;

        for (int i = 0; i < ring.xs.length - 1; i++) {
            double x1 = ring.xs[i];
            double y1 = ring.ys[i];
            double x2 = ring.xs[i + 1];
            double y2 = ring.ys[i + 1];

            if (pointOnSegment(px, py, x1, y1, x2, y2)) {
                return true;
            }

            boolean intersect = ((y1 > py) != (y2 > py))
                               && (px < (x2 - x1) * (py - y1) / (y2 - y1 + 1e-12) + x1);

            if (intersect) {
                intersections++;
            }
        }

        return intersections % 2 == 1;
    }
    private static Map<String, Object> asGeometry(Object value) {
        if (!(value instanceof Map)) {
            return null;
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> map = (Map<String, Object>) value;
        if (!map.containsKey("type") || !map.containsKey("coordinates")) {
            return null;
        }

        return map;
    }

    @SuppressWarnings("unchecked")
    private static boolean geoIntersects(Object documentGeometry, Object queryGeometry) {
        Map<String, Object> docGeo = asGeometry(documentGeometry);
        Map<String, Object> queryGeo = asGeometry(queryGeometry instanceof Map && ((Map<?, ?>) queryGeometry).containsKey("$geometry")
                                   ? ((Map<String, Object>) queryGeometry).get("$geometry")
                                   : queryGeometry);

        if (docGeo == null || queryGeo == null) {
            return false;
        }

        String docType = (String) docGeo.get("type");
        String queryType = (String) queryGeo.get("type");

        if (docType == null || queryType == null) {
            return false;
        }

        List<?> docCoords = toListView(docGeo.get("coordinates"));
        List<?> queryCoords = toListView(queryGeo.get("coordinates"));

        if (docCoords == null || queryCoords == null) {
            return false;
        }

        Geometry docGeometryObj = toGeometry(docType, docCoords);
        Geometry queryGeometryObj = toGeometry(queryType, queryCoords);

        if (docGeometryObj == null || queryGeometryObj == null) {
            return false;
        }

        return docGeometryObj.intersects(queryGeometryObj);
    }

    @SuppressWarnings("unchecked")
    private static boolean validateJsonSchema(Map<String, Object> schema, Object value) {
        if (schema == null) {
            return true;
        }

        if (schema.containsKey("allOf")) {
            for (Object entry : asList(schema.get("allOf"))) {
                if (entry instanceof Map) {
                    if (!validateJsonSchema((Map<String, Object>) entry, value)) {
                        return false;
                    }
                }
            }
        }

        if (schema.containsKey("anyOf")) {
            boolean matched = false;

            for (Object entry : asList(schema.get("anyOf"))) {
                if (entry instanceof Map && validateJsonSchema((Map<String, Object>) entry, value)) {
                    matched = true;
                    break;
                }
            }

            if (!matched) {
                return false;
            }
        }

        if (schema.containsKey("oneOf")) {
            int matches = 0;

            for (Object entry : asList(schema.get("oneOf"))) {
                if (entry instanceof Map && validateJsonSchema((Map<String, Object>) entry, value)) {
                    matches++;
                }
            }

            if (matches != 1) {
                return false;
            }
        }

        if (schema.containsKey("not") && schema.get("not") instanceof Map) {
            if (validateJsonSchema((Map<String, Object>) schema.get("not"), value)) {
                return false;
            }
        }

        if (schema.containsKey("if") && schema.get("if") instanceof Map) {
            boolean condition = validateJsonSchema((Map<String, Object>) schema.get("if"), value);

            if (condition) {
                Object thenSchema = schema.get("then");

                if (thenSchema instanceof Map && !validateJsonSchema((Map<String, Object>) thenSchema, value)) {
                    return false;
                }
            } else {
                Object elseSchema = schema.get("else");

                if (elseSchema instanceof Map && !validateJsonSchema((Map<String, Object>) elseSchema, value)) {
                    return false;
                }
            }
        }

        if (schema.containsKey("enum")) {
            List<Object> allowedValues = asList(schema.get("enum"));

            if (!allowedValues.isEmpty()) {
                boolean anyMatch = false;

                for (Object allowed : allowedValues) {
                    if (compareValues(value, allowed, null)) {
                        anyMatch = true;
                        break;
                    }
                }

                if (!anyMatch) {
                    return false;
                }
            }
        }

        if (schema.containsKey("const")) {
            if (!compareValues(value, schema.get("const"), null)) {
                return false;
            }
        }

        if (schema.containsKey("bsonType") || schema.containsKey("type")) {
            Object typeSpec = schema.containsKey("bsonType") ? schema.get("bsonType") : schema.get("type");
            List<Object> types = asList(typeSpec);
            boolean typeMatch = false;

            for (Object spec : types) {
                if (matchesTypeSpecification(value, spec)) {
                    typeMatch = true;
                    break;
                }
            }

            if (!typeMatch) {
                return false;
            }
        }

        if (value == null) {
            return true;
        }

        BigDecimal numeric = toBigDecimal(value);

        if (numeric != null) {
            if (schema.containsKey("minimum")) {
                BigDecimal minimum = toBigDecimal(schema.get("minimum"));

                if (minimum != null && numeric.compareTo(minimum) < 0) {
                    return false;
                }
            }

            if (schema.containsKey("maximum")) {
                BigDecimal maximum = toBigDecimal(schema.get("maximum"));

                if (maximum != null && numeric.compareTo(maximum) > 0) {
                    return false;
                }
            }

            if (schema.containsKey("exclusiveMinimum")) {
                Object exclusiveMinimum = schema.get("exclusiveMinimum");

                if (exclusiveMinimum instanceof Boolean) {
                    if ((Boolean) exclusiveMinimum && schema.containsKey("minimum")) {
                        BigDecimal minimum = toBigDecimal(schema.get("minimum"));

                        if (minimum != null && numeric.compareTo(minimum) <= 0) {
                            return false;
                        }
                    }
                } else {
                    BigDecimal minimum = toBigDecimal(exclusiveMinimum);

                    if (minimum != null && numeric.compareTo(minimum) <= 0) {
                        return false;
                    }
                }
            }

            if (schema.containsKey("exclusiveMaximum")) {
                Object exclusiveMaximum = schema.get("exclusiveMaximum");

                if (exclusiveMaximum instanceof Boolean) {
                    if ((Boolean) exclusiveMaximum && schema.containsKey("maximum")) {
                        BigDecimal maximum = toBigDecimal(schema.get("maximum"));

                        if (maximum != null && numeric.compareTo(maximum) >= 0) {
                            return false;
                        }
                    }
                } else {
                    BigDecimal maximum = toBigDecimal(exclusiveMaximum);

                    if (maximum != null && numeric.compareTo(maximum) >= 0) {
                        return false;
                    }
                }
            }

            if (schema.containsKey("multipleOf")) {
                BigDecimal multiple = toBigDecimal(schema.get("multipleOf"));

                if (multiple != null && multiple.compareTo(BigDecimal.ZERO) != 0) {
                    BigDecimal remainder = numeric.remainder(multiple);

                    if (remainder == null || remainder.compareTo(BigDecimal.ZERO) != 0) {
                        return false;
                    }
                }
            }
        }

        if (value instanceof String) {
            String str = (String) value;

            if (schema.containsKey("minLength")) {
                Number minLength = asNumber(schema.get("minLength"));

                if (minLength != null && str.codePointCount(0, str.length()) < minLength.intValue()) {
                    return false;
                }
            }

            if (schema.containsKey("maxLength")) {
                Number maxLength = asNumber(schema.get("maxLength"));

                if (maxLength != null && str.codePointCount(0, str.length()) > maxLength.intValue()) {
                    return false;
                }
            }

            if (schema.containsKey("pattern") && schema.get("pattern") instanceof String patternText) {
                try {
                    Pattern compiled = Pattern.compile(patternText);

                    if (!compiled.matcher(str).find()) {
                        return false;
                    }
                } catch (PatternSyntaxException pse) {
                    log.warn("Invalid regex in $jsonSchema pattern '{}': {}", patternText, pse.getMessage());
                    return false;
                }
            }
        }

        List<?> listValue = toListView(value);

        if (listValue != null) {
            if (schema.containsKey("minItems")) {
                Number minItems = asNumber(schema.get("minItems"));

                if (minItems != null && listValue.size() < minItems.intValue()) {
                    return false;
                }
            }

            if (schema.containsKey("maxItems")) {
                Number maxItems = asNumber(schema.get("maxItems"));

                if (maxItems != null && listValue.size() > maxItems.intValue()) {
                    return false;
                }
            }

            if (Boolean.TRUE.equals(schema.get("uniqueItems"))) {
                Set<Object> seen = new HashSet<>();

                for (Object element : listValue) {
                    Object normalized = normalizeId(element);

                    if (normalized instanceof byte[]) {
                        normalized = Arrays.hashCode((byte[]) normalized);
                    }

                    if (!seen.add(normalized)) {
                        return false;
                    }
                }
            }

            if (schema.containsKey("items")) {
                Object items = schema.get("items");

                if (items instanceof Map) {
                    for (Object element : listValue) {
                        if (!validateJsonSchema((Map<String, Object>) items, element)) {
                            return false;
                        }
                    }
                } else if (items instanceof List<?>) {
                    List<?> tupleSchemas = (List<?>) items;
                    int index = 0;

                    for (; index < tupleSchemas.size() && index < listValue.size(); index++) {
                        Object tupleSchema = tupleSchemas.get(index);

                        if (tupleSchema instanceof Map && !validateJsonSchema((Map<String, Object>) tupleSchema, listValue.get(index))) {
                            return false;
                        }
                    }

                    if (listValue.size() > tupleSchemas.size()) {
                        Object additionalItems = schema.get("additionalItems");

                        if (additionalItems instanceof Boolean) {
                            if (!(Boolean) additionalItems) {
                                return false;
                            }
                        } else if (additionalItems instanceof Map) {
                            for (int i = tupleSchemas.size(); i < listValue.size(); i++) {
                                if (!validateJsonSchema((Map<String, Object>) additionalItems, listValue.get(i))) {
                                    return false;
                                }
                            }
                        }
                    }
                }
            }

            if (schema.containsKey("contains") && schema.get("contains") instanceof Map) {
                boolean containsMatch = false;

                for (Object element : listValue) {
                    if (validateJsonSchema((Map<String, Object>) schema.get("contains"), element)) {
                        containsMatch = true;
                        break;
                    }
                }

                if (!containsMatch) {
                    return false;
                }
            }
        }

        if (value instanceof Map) {
            Map<String, Object> mapValue = (Map<String, Object>) value;

            if (schema.containsKey("minProperties")) {
                Number minProperties = asNumber(schema.get("minProperties"));

                if (minProperties != null && mapValue.size() < minProperties.intValue()) {
                    return false;
                }
            }

            if (schema.containsKey("maxProperties")) {
                Number maxProperties = asNumber(schema.get("maxProperties"));

                if (maxProperties != null && mapValue.size() > maxProperties.intValue()) {
                    return false;
                }
            }

            if (schema.containsKey("required")) {
                for (Object requiredField : asList(schema.get("required"))) {
                    if (requiredField instanceof String fieldName) {
                        if (!mapValue.containsKey(fieldName)) {
                            return false;
                        }
                    }
                }
            }

            Map<String, Object> properties = schema.get("properties") instanceof Map
                                            ? (Map<String, Object>) schema.get("properties")
                                            : Collections.emptyMap();
            Set<String> allowedKeys = new HashSet<>(properties.keySet());
            allowedKeys.add("_id");

            for (Map.Entry<String, Object> entry : properties.entrySet()) {
                if (!(entry.getValue() instanceof Map)) {
                    continue;
                }

                if (mapValue.containsKey(entry.getKey())) {
                    if (!validateJsonSchema((Map<String, Object>) entry.getValue(), mapValue.get(entry.getKey()))) {
                        return false;
                    }
                }
            }

            Map<String, Object> patternProperties = schema.get("patternProperties") instanceof Map
                                                     ? (Map<String, Object>) schema.get("patternProperties")
                                                     : Collections.emptyMap();

            if (!patternProperties.isEmpty()) {
                for (Map.Entry<String, Object> patternEntry : patternProperties.entrySet()) {
                    try {
                        Pattern compiled = Pattern.compile(patternEntry.getKey());

                        for (Map.Entry<String, Object> docEntry : mapValue.entrySet()) {
                            if (compiled.matcher(docEntry.getKey()).find()) {
                                allowedKeys.add(docEntry.getKey());

                                if (patternEntry.getValue() instanceof Map && !validateJsonSchema((Map<String, Object>) patternEntry.getValue(), docEntry.getValue())) {
                                    return false;
                                }
                            }
                        }
                    } catch (PatternSyntaxException pse) {
                        log.warn("Invalid regex in patternProperties '{}': {}", patternEntry.getKey(), pse.getMessage());
                        return false;
                    }
                }
            }

            if (schema.containsKey("additionalProperties")) {
                Object additional = schema.get("additionalProperties");

                if (additional instanceof Boolean) {
                    if (!(Boolean) additional) {
                        for (String key : mapValue.keySet()) {
                            if (!allowedKeys.contains(key)) {
                                return false;
                            }
                        }
                    }
                } else if (additional instanceof Map) {
                    for (Map.Entry<String, Object> entry : mapValue.entrySet()) {
                        if (!allowedKeys.contains(entry.getKey())) {
                            if (!validateJsonSchema((Map<String, Object>) additional, entry.getValue())) {
                                return false;
                            }
                        }
                    }
                }
            }
        }

        return true;
    }

    @SuppressWarnings("unchecked")
    private static boolean matchesTypeSpecification(Object value, Object specification) {
        if (specification == null) {
            return true;
        }

        if (specification instanceof Map) {
            return validateJsonSchema((Map<String, Object>) specification, value);
        }

        if (specification instanceof Number) {
            MongoType mongoType = MongoType.findByValue(((Number) specification).intValue());
            return mongoType != null && matchesType(value, mongoType);
        }

        if (specification instanceof String typeName) {
            String normalized = typeName.toLowerCase(Locale.ROOT);
            MongoType mongoType = MongoType.findByTxt(normalized);

            if (mongoType != null) {
                return matchesType(value, mongoType);
            }

            switch (normalized) {
            case "number":
                return value instanceof Number || value instanceof BigDecimal;

            case "integer":
                return isIntegralNumber(value);

            case "object":
                return value instanceof Map;

            case "array":
                return value instanceof List || (value != null && value.getClass().isArray());

            case "boolean":
                return value instanceof Boolean;

            case "string":
                return value instanceof String;

            case "null":
                return value == null;

            case "date":
                return value instanceof Date;

            case "timestamp":
                return value instanceof Date || matchesType(value, MongoType.TIMESTAMP);

            case "decimal128":
            case "decimal":
                return matchesType(value, MongoType.DECIMAL);

            case "objectid":
                return value instanceof MorphiumId || value instanceof ObjectId;

            default:
                return false;
            }
        }

        return false;
    }

    @SuppressWarnings("unchecked")
    private static List<Object> asList(Object value) {
        if (value == null) {
            return Collections.emptyList();
        }

        if (value instanceof List) {
            return (List<Object>) value;
        }

        if (value.getClass().isArray()) {
            int length = Array.getLength(value);
            List<Object> result = new ArrayList<>(length);

            for (int i = 0; i < length; i++) {
                result.add(Array.get(value, i));
            }

            return result;
        }

        return Collections.singletonList(value);
    }

    private static List<?> toListView(Object value) {
        if (value instanceof List) {
            return (List<?>) value;
        }

        if (value != null && value.getClass().isArray()) {
            int length = Array.getLength(value);
            List<Object> result = new ArrayList<>(length);

            for (int i = 0; i < length; i++) {
                result.add(Array.get(value, i));
            }

            return result;
        }

        return null;
    }

    private static Number asNumber(Object value) {
        if (value instanceof Number) {
            return (Number) value;
        }

        if (value instanceof String) {
            try {
                return new BigDecimal((String) value);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }

        return null;
    }

    private static BigDecimal toBigDecimal(Object value) {
        if (value instanceof BigDecimal) {
            return (BigDecimal) value;
        }

        if (value instanceof BigInteger) {
            return new BigDecimal((BigInteger) value);
        }

        if (value instanceof Number) {
            if (value instanceof Double || value instanceof Float) {
                return BigDecimal.valueOf(((Number) value).doubleValue());
            }

            return BigDecimal.valueOf(((Number) value).longValue());
        }

        if (value instanceof String) {
            try {
                return new BigDecimal((String) value);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }

        return null;
    }

    private static boolean isIntegralNumber(Object value) {
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long || value instanceof BigInteger) {
            return true;
        }

        if (value instanceof BigDecimal) {
            BigDecimal bd = ((BigDecimal) value).stripTrailingZeros();
            return bd.scale() <= 0;
        }

        if (value instanceof Float || value instanceof Double) {
            double dbl = ((Number) value).doubleValue();
            return Math.rint(dbl) == dbl;
        }

        return false;
    }

    static LookupResult resolveValuesForPath(Object current, String[] path, int position) {
        LookupResult result = new LookupResult();

        if (position >= path.length) {
            result.pathExists = true;

            if (current instanceof List) {
                for (Object element : (List) current) {
                    result.values.add(element);
                }

                // The array itself is a match candidate too, not only its elements:
                // {path: [..]} must support whole-array equality (and {path: []} would
                // otherwise contribute no candidates at all). Only the literal-equality
                // branches consume values; $exists only reads pathExists.
                result.values.add(current);
                return result;
            }

            result.values.add(current);
            return result;
        }

        if (current instanceof Map) {
            Map<?, ?> map = (Map<?, ?>) current;
            String key = path[position];

            if (!map.containsKey(key)) {
                return result;
            }

            Object next = map.get(key);

            if (next == null) {
                if (position == path.length - 1) {
                    result.pathExists = true;
                    result.values.add(null);
                }

                return result;
            }

            LookupResult sub = resolveValuesForPath(next, path, position + 1);
            result.pathExists = sub.pathExists;
            result.values.addAll(sub.values);
            return result;
        }

        if (current instanceof List) {
            List<?> list = (List<?>) current;
            String key = path[position];

            if (isInteger(key)) {
                int index = Integer.parseInt(key);

                if (index < 0 || index >= list.size()) {
                    return result;
                }

                LookupResult sub = resolveValuesForPath(list.get(index), path, position + 1);
                result.pathExists = sub.pathExists;
                result.values.addAll(sub.values);
                return result;
            }

            boolean anyExists = false;

            for (Object element : list) {
                LookupResult sub = resolveValuesForPath(element, path, position);

                if (sub.pathExists) {
                    anyExists = true;
                }

                result.values.addAll(sub.values);
            }

            result.pathExists = anyExists;
            return result;
        }

        return result;
    }

    private static boolean isInteger(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }

        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);

            if (i == 0 && ch == '-') {
                if (value.length() == 1) {
                    return false;
                }

                continue;
            }

            if (!Character.isDigit(ch)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Optimized check for non-negative integer strings (equivalent to regex \\d+ but O(n) faster)
     * Used for array index validation without regex compilation overhead
     */
    private static boolean isNonNegativeInteger(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        for (int i = 0; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True for the integral wrapper types this driver treats as numerically equivalent for
     * EQUALITY purposes (#342): Byte, Short, Integer, Long. Deliberately narrow - Double/Float
     * and BigDecimal stay out (precision questions, {@code 1.0} vs {@code 1}, and the
     * BigDecimal side is #334 symptom 2), and so do the atomic wrappers (they never appear as
     * stored values or query literals).
     *
     * <p>NOT the same predicate as the private {@code isIntegralNumber} above, which asks
     * whether a VALUE is mathematically integral (a {@code 2.0} Double qualifies there) for
     * JSON-schema {@code type: integer} validation. This one asks about the wrapper TYPE.
     */
    static boolean isIntegralWrapper(Object o) {
        return o instanceof Integer || o instanceof Long || o instanceof Short || o instanceof Byte;
    }

    /**
     * Exact cross-wrapper equality for integral numbers (#342): {@code 2} equals {@code 2L}
     * equals {@code (short) 2}. Compared via {@code longValue()}, never via {@code double} -
     * longs past 2^53 must not collapse. False whenever either side is not an integral
     * wrapper, so callers can OR this behind a plain {@code equals} without widening any
     * non-integral behavior.
     */
    static boolean integralEquals(Object a, Object b) {
        return isIntegralWrapper(a) && isIntegralWrapper(b)
               && ((Number) a).longValue() == ((Number) b).longValue();
    }

    /**
     * Canonical form for hash-based lookups (#342): lifts Byte/Short/Integer to {@code Long}
     * so a set/map built from query literals and a probe built from a stored value land on the
     * same key regardless of wrapper type. Everything else - including Double/Float/BigDecimal
     * - passes through unchanged (see {@link #isIntegralWrapper} for why).
     */
    static Object normalizeIntegral(Object v) {
        if (v instanceof Integer || v instanceof Short || v instanceof Byte) {
            return ((Number) v).longValue();
        }

        return v;
    }

    /**
     * True for the number wrappers that take part in cross-type EQUALITY (#342, #344): the
     * integral wrappers plus {@code Double}. {@code Float} needs no entry - {@code BsonEncoder}
     * writes it as a BSON double, so it never survives a write as {@code Float}. BigDecimal
     * stays out: that is the decimal128 side, #343.
     */
    static boolean isNumericWrapper(Object o) {
        return isIntegralWrapper(o) || o instanceof Double;
    }

    /**
     * True iff {@code d} is an integer value with an exact {@code long} counterpart (#344). The
     * range guard matters: {@code (long) 2^63} saturates to {@code Long.MAX_VALUE}, whose own
     * double form is 2^63 again, so without it {@code Long.MAX_VALUE} would "equal" a double
     * it is not. NaN and the infinities fail the comparisons and stay out.
     */
    static boolean isExactLong(double d) {
        return d >= -0x1p63 && d < 0x1p63 && d == (long) d;
    }

    /**
     * Exact cross-type numeric equality (#344, extending {@link #integralEquals} from #342):
     * an integral wrapper equals a {@code Double} only when the double is an integer value and
     * converts back to the very same long. Never via {@code doubleValue()} on the long side -
     * {@code 9007199254740993L} (2^53+1) has no exact double form and would collapse onto
     * {@code 9007199254740992.0}, turning a missed match into a wrong match. Double vs Double
     * is left to the caller's plain {@code equals} (unchanged by #344). False whenever either
     * side is not a numeric wrapper, so callers can OR this behind {@code equals}.
     */
    static boolean numericEquals(Object a, Object b) {
        if (integralEquals(a, b)) {
            return true;
        }
        if (a instanceof Double && isIntegralWrapper(b)) {
            return doubleEqualsLong((Double) a, ((Number) b).longValue());
        }
        if (b instanceof Double && isIntegralWrapper(a)) {
            return doubleEqualsLong((Double) b, ((Number) a).longValue());
        }
        // MOR-143: a BigDecimal compares against every other number by its exact value, as mongod
        // does (2.5 == 2.5d, but 0.1 != 0.1d - the double is the nearest binary approximation).
        if (isDecimalWrapper(a) || isDecimalWrapper(b)) {
            if (a instanceof Number && b instanceof Number) {
                return compareNumbers((Number) a, (Number) b) == 0;
            }
        }
        return false;
    }

    private static boolean isDecimalWrapper(Object o) {
        return o instanceof BigDecimal || o instanceof BigInteger || o instanceof org.bson.types.Decimal128;
    }

    /**
     * Exact mathematical value of a number as a BigDecimal: a {@code Double} widens via
     * {@code new BigDecimal(double)} (the exact binary value, NOT {@code valueOf} which would
     * round 0.1 to the decimal 0.1), an integral wrapper exactly. {@code null} for NaN and the
     * infinities, which have no BigDecimal counterpart.
     */
    private static BigDecimal exactDecimal(Object n) {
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
        if (isIntegralWrapper(n)) {
            return BigDecimal.valueOf(((Number) n).longValue());
        }
        if (n instanceof Double || n instanceof Float) {
            double d = ((Number) n).doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                return null;
            }
            return new BigDecimal(d);
        }
        return null;
    }

    /** Exact comparison whenever a BigDecimal/BigInteger takes part (MOR-143); null if not applicable. */
    private static Integer compareDecimals(Number a, Number b) {
        BigDecimal da = exactDecimal(a);
        BigDecimal db = exactDecimal(b);
        if (da == null || db == null) {
            return null;
        }
        return Integer.signum(da.compareTo(db));
    }

    /**
     * The order mongod gives two BSON binaries of the same subtype: the shorter one first, then the
     * bytes as unsigned values (MOR-137). Every place of the InMemoryDriver that orders values
     * (the matcher, the index, a sort, {@code $min}/{@code $max}, the aggregation) uses this one
     * method, so they cannot disagree about a {@code byte[]}. Returns -1/0/1 only.
     */
    public static int compareBytes(byte[] a, byte[] b) {
        int c = Integer.compare(a.length, b.length);
        if (c != 0) {
            return c;
        }
        for (int i = 0; i < a.length; i++) {
            int d = (a[i] & 0xff) - (b[i] & 0xff);
            if (d != 0) {
                return d < 0 ? -1 : 1;
            }
        }
        return 0;
    }

    /**
     * BSON document comparison for the range operators (MOR-142): fields in document order, for
     * every pair of fields the type of the value first, then the field name, then the value; a
     * document that is a prefix of the other is smaller. Equal documents (in any key order)
     * compare 0. The order is the one of {@link BsonOrder} (MOR-151).
     */
    static int compareDocuments(Map<?, ?> a, Map<?, ?> b) {
        if (a.equals(b)) {
            return 0;
        }
        return BsonOrder.compare(a, b);
    }

    private static boolean doubleEqualsLong(double d, long l) {
        return isExactLong(d) && (long) d == l;
    }

    /**
     * Canonical form for hash-based lookups across ALL numeric wrappers (#344, extending
     * {@link #normalizeIntegral}): a {@code Double} that is exactly a long value becomes that
     * {@code Long}, so {@code 2}, {@code 2L} and {@code 2.0} land on one key. Doubles that are
     * not exact longs ({@code 2.5}, NaN, 1e19, ...) pass through unchanged - they cannot equal
     * any integral wrapper under {@link #numericEquals}, so keeping them apart is correct, and
     * it keeps the 2^53 collapse out of the index the same way it is kept out of the matcher.
     */
    static Object normalizeNumeric(Object v) {
        if (v instanceof Long || v instanceof String) {
            // already the canonical form, and by far the most frequent: skip the cascade
            return v;
        }
        if (v instanceof Double) {
            double d = (Double) v;
            return isExactLong(d) ? Long.valueOf((long) d) : v;
        }
        if (v instanceof byte[] b) {
            // content-based key for hash lookups ($in/$nin/$all, index buckets): a byte[] hashes
            // by identity, so a stored array would never equal an equal query array (MOR-137)
            return java.nio.ByteBuffer.wrap(b);
        }
        if (v instanceof Float f) {
            // MOR-151: the wire driver writes a float as a double, and compareNumbers compares it as one
            return normalizeNumeric((double) f);
        }
        if (v instanceof java.util.concurrent.atomic.AtomicLong || v instanceof java.util.concurrent.atomic.AtomicInteger) {
            return Long.valueOf(((Number) v).longValue());
        }
        if (v instanceof BigInteger bi) {
            v = new BigDecimal(bi);
        } else if (v instanceof org.bson.types.Decimal128 d) {
            // MOR-151: a live Decimal128 (a raw command on the InMemoryDriver; the wire decoder hands out a BigDecimal) is the
            // number it holds. NaN, the infinities and -0 have no BigDecimal and stay a key of their own.
            try {
                v = d.bigDecimalValue();
            } catch (ArithmeticException e) {
                return v;
            }
        }
        if (v instanceof BigDecimal bd) {
            // MOR-143: a BigDecimal that equals a Double/Long exactly must hash to the same key
            // (2.5 -> 2.5d); one that does not (0.1) stays apart, keeping the hash lookup
            // consistent with compareNumbers/numericEquals.
            BigDecimal s = bd.stripTrailingZeros();
            if (s.scale() <= 0) {
                try {
                    return Long.valueOf(s.longValueExact());
                } catch (ArithmeticException ignored) {
                    // too large for a long - fall through
                }
            }
            double d = s.doubleValue();
            if (!Double.isNaN(d) && !Double.isInfinite(d) && new BigDecimal(d).compareTo(s) == 0) {
                return normalizeNumeric(d);
            }
            return s;
        }

        return normalizeIntegral(v);
    }

    /**
     * Exact three-way numeric comparison across wrapper types (#379) - the ordering counterpart
     * of {@link #numericEquals}. Every operator that orders or equates numbers ({@code $eq},
     * {@code $ne}, {@code $lt}..{@code $gte}, the interpreted {@code $in}, {@link #listEquals})
     * and the {@code IndexKey} TreeMap comparator go through here, so a range scan served by an
     * index and a collscan can never disagree.
     *
     * <p>Until #379 all of them compared via {@code doubleValue()}, which is exact only for
     * |v| <= 2^53: past that, adjacent longs share one double, so {@code {$eq: 2^53+1}} matched a
     * stored 2^53 and {@code {$lt: 2^53+1}} missed it. Snowflake ids (~1.8e18), nanosecond
     * timestamps and long-stored hashes all live there. A cast cannot fix ORDERING (a long and
     * a double past 2^53 have no common exact type short of BigDecimal), hence a cascade:
     * <ul>
     *   <li>integral wrapper vs integral wrapper: {@code Long.compare}, exact;</li>
     *   <li>integral wrapper vs {@code Double}: {@link #compareLongToDouble}, exact by value -
     *       equality here is precisely #344's {@code doubleEqualsLong} rule, so {@code -0.0}
     *       equals the long 0 ({@code {$eq: 0}} hits a stored {@code -0.0}, {@code {$lt: 0}}
     *       does not - as in MongoDB and in the direct path since #344);</li>
     *   <li>{@code Double} vs {@code Double}: {@code Double.compare}, unchanged (NaN equals NaN
     *       and sorts last, {@code -0.0} below {@code 0.0});</li>
     *   <li>anything else ({@code Float}, {@code BigDecimal}, {@code BigInteger}, atomics):
     *       {@code doubleValue()} as before - {@code Float} never survives a write (BsonEncoder
     *       emits BSON double) and BigDecimal is #343.</li>
     * </ul>
     * Returns -1/0/1 only, so callers may negate the result.
     *
     * <p>Public since #381: the aggregation pipeline ({@code InMemAggregator}'s bucket and
     * window comparators, {@code Expr}'s $sortArray/$maxN/$minN and set membership) uses the
     * same cascade, so a pipeline that {@code $match}es exactly cannot bucket or sort the same
     * values inexactly.
     */
    public static int compareNumbers(Number a, Number b) {
        if (isDecimalWrapper(a) || isDecimalWrapper(b)) {
            Integer exact = compareDecimals(a, b);
            if (exact != null) {
                return exact;
            }
        }
        boolean aIntegral = isIntegralWrapper(a);
        boolean bIntegral = isIntegralWrapper(b);

        if (aIntegral && bIntegral) {
            return Long.compare(a.longValue(), b.longValue());
        }
        if (aIntegral && b instanceof Double) {
            return compareLongToDouble(a.longValue(), (Double) b);
        }
        if (a instanceof Double && bIntegral) {
            return -compareLongToDouble(b.longValue(), (Double) a);
        }
        if (a instanceof Double && b instanceof Double) {
            return Integer.signum(Double.compare((Double) a, (Double) b));
        }
        if (isAtomicIntegral(a) || isAtomicIntegral(b)) {
            // MOR-151: an AtomicLong or AtomicInteger is the long it holds - exact past 2^53, as the
            // sort of the InMemoryDriver compared it before it came here. Down here, behind the
            // wrapper types a document really holds, so that they do not pay for the check.
            return compareNumbers(unwrapAtomic(a), unwrapAtomic(b));
        }

        return Integer.signum(Double.compare(a.doubleValue(), b.doubleValue()));
    }

    private static boolean isAtomicIntegral(Number n) {
        return n instanceof java.util.concurrent.atomic.AtomicLong || n instanceof java.util.concurrent.atomic.AtomicInteger;
    }

    private static Number unwrapAtomic(Number n) {
        return isAtomicIntegral(n) ? Long.valueOf(n.longValue()) : n;
    }

    /**
     * Orders a {@code long} against a {@code double} by exact mathematical value, without
     * BigDecimal and without ever widening the long to double (#379). The split is by the
     * double's integer part: {@code (long) d} truncates toward zero and is exact for every
     * finite {@code |d| < 2^63}. If that integer part already differs from {@code l}, the sign
     * is decided (a fraction can never bridge a whole unit). If it equals {@code l}, only the
     * fraction {@code d - t} remains - and that subtraction is exact in both regimes: for
     * {@code |d| < 2^53} the truncated value is itself a representable double, for
     * {@code |d| >= 2^53} every double is an integer, so the fraction is zero.
     *
     * <p>{@code -0.0} truncates to 0 with a fraction of {@code -0.0}, which is neither
     * {@code > 0} nor {@code < 0}, so {@code -0.0} compares EQUAL to the long 0 - the same verdict
     * {@link #isExactLong} gives it. NaN keeps {@code Double.compare}'s placement above every
     * number, the infinities and every double at or beyond 2^63 in magnitude sit outside the
     * whole long range (note {@code 2^63} itself is exactly {@code Long.MAX_VALUE + 1}).
     */
    private static int compareLongToDouble(long l, double d) {
        if (Double.isNaN(d) || d >= 0x1p63) {
            return -1;
        }
        if (d < -0x1p63) {
            return 1;
        }

        long truncated = (long) d;
        if (l != truncated) {
            return l < truncated ? -1 : 1;
        }

        double fraction = d - (double) truncated;
        if (fraction > 0) {
            return -1;
        }
        return fraction < 0 ? 1 : 0;
    }

    /**
     * A key for a {@code HashSet}/{@code HashMap} that is equal for equal BSON values where the Java
     * object is not (MOR-137): a {@code byte[]} hashes and equals by identity, so two documents with
     * an equal array would be two distinct values of a {@code distinct}, two groups of a
     * {@code $group} and two elements of an {@code $addToSet}. The array is wrapped, also inside
     * lists and sub-documents; a value that holds no {@code byte[]} is returned as it is (no copy).
     * The key is for lookups only, never store it or hand it out.
     */
    public static Object contentKey(Object v) {
        if (v instanceof byte[] b) {
            return java.nio.ByteBuffer.wrap(b);
        }
        if (v instanceof List<?> l) {
            List<Object> copy = null;
            int i = 0;
            for (Object e : l) {
                Object k = contentKey(e);
                if (k != e && copy == null) {
                    copy = new ArrayList<>(l);
                }
                if (copy != null) {
                    copy.set(i, k);
                }
                i++;
            }
            return copy == null ? v : copy;
        }
        if (v instanceof Map<?, ?> m) {
            Map<Object, Object> copy = null;
            for (Map.Entry<?, ?> e : m.entrySet()) {
                Object k = contentKey(e.getValue());
                if (k != e.getValue() && copy == null) {
                    copy = new java.util.LinkedHashMap<>(m);
                }
                if (copy != null) {
                    copy.put(e.getKey(), k);
                }
            }
            return copy == null ? v : copy;
        }
        return v;
    }

    /**
     * {@code Objects.equals} for two values that may hold a {@code byte[]}, also inside lists and
     * sub-documents: the arrays are equal by content (MOR-137). Everything else is compared as
     * {@code Objects.equals} always did.
     */
    public static boolean contentEquals(Object a, Object b) {
        return java.util.Objects.equals(contentKey(a), contentKey(b));
    }

    /** content equality for byte arrays, equality/numeric equality for scalars (MOR-137/143) */
    static boolean valueEquals(Object a, Object b) {
        if (a instanceof byte[] x && b instanceof byte[] y) {
            return Arrays.equals(x, y);
        }
        if (a.equals(b) || numericEquals(a, b)) {
            return true;
        }
        // an ObjectId and a MorphiumId of the same bytes are one BSON value
        return (a instanceof ObjectId && b instanceof MorphiumId || a instanceof MorphiumId && b instanceof ObjectId)
               && normalizeId(a).equals(normalizeId(b));
    }

    static boolean compareValues(Object left, Object right, Collator coll) {
        Object normalizedLeft = normalizeId(left);
        Object normalizedRight = normalizeId(right);

        if (normalizedLeft == null || normalizedRight == null) {
            return normalizedLeft == null && normalizedRight == null;
        }

        if (normalizedLeft instanceof byte[] x && normalizedRight instanceof byte[] y) {
            return Arrays.equals(x, y);
        }

        if (normalizedLeft instanceof String && normalizedRight instanceof String && coll != null) {
            return coll.compare((String) normalizedLeft, (String) normalizedRight) == 0;
        }

        if (normalizedLeft instanceof Number && normalizedRight instanceof Number) {
            // #379: exact across wrapper types - never via doubleValue(), see compareNumbers.
            return compareNumbers((Number) normalizedLeft, (Number) normalizedRight) == 0;
        }

        return normalizedLeft.equals(normalizedRight);
    }

    /**
     * MongoDB whole-array equality: a literal query {@code {field: [..]}} matches a document
     * whose array IS equal to the operand (order-sensitive, element count equal) — in addition
     * to the multikey "array contains the operand as an element" case the callers handle.
     * Elements are compared via {@link #compareValues} so id and numeric-type normalization
     * stay consistent with scalar equality ([1, 2] matches [1L, 2.0]).
     */
    static boolean listEquals(List<?> docList, List<?> expected, Collator coll) {
        if (docList.size() != expected.size()) {
            return false;
        }

        for (int i = 0; i < docList.size(); i++) {
            if (!compareValues(docList.get(i), expected.get(i), coll)) {
                return false;
            }
        }

        return true;
    }

    static Object normalizeId(Object value) {
        if (value instanceof ObjectId o) {
            // one class for the BSON type ObjectId; a String stays a String (GH-604)
            return new MorphiumId(o);
        }
        if (value instanceof byte[] b) {
            // content-based hash key (MOR-137), see normalizeNumeric
            return java.nio.ByteBuffer.wrap(b);
        }

        return value;
    }

    /**
     * Normalizes a query operand that is expected to be a list of values (as used
     * by $in / $nin). MongoDB/BSON serialization would deliver a List, but when the
     * InMemoryDriver operates directly on a raw in-memory query the value may still
     * be a Java array (e.g. a String[] passed into rawQuery) or another Iterable.
     * Accept all of them instead of hard-casting to List.
     */
    @SuppressWarnings("unchecked")
    static List<Object> asValueList(Object value) {
        if (value instanceof List) {
            return (List<Object>) value;
        }

        if (value instanceof Object[]) {
            return Arrays.asList((Object[]) value);
        }

        if (value != null && value.getClass().isArray()) {
            int len = Array.getLength(value);
            List<Object> list = new ArrayList<>(len);

            for (int i = 0; i < len; i++) {
                list.add(Array.get(value, i));
            }

            return list;
        }

        if (value instanceof Iterable) {
            List<Object> list = new ArrayList<>();

            for (Object o : (Iterable<Object>) value) {
                list.add(o);
            }

            return list;
        }

        throw new IllegalArgumentException("$in/$nin requires an array operand");
    }

    static boolean isValueList(Object value) {
        return value instanceof List
               || value instanceof Iterable
               || value != null && value.getClass().isArray();
    }

    static final class LookupResult {
        boolean pathExists;
        final List<Object> values = new ArrayList<>();
    }

    /**
     * {@code $lt} (offset -1) and {@code $lte} (offset 0). A range operator only compares values
     * of the type of its operand (type bracketing, as mongod does): numbers with numbers by exact
     * value across the wrapper types (#379), binaries by length and unsigned bytes (MOR-137), two
     * documents field by field (MOR-142), a live java.time value with the form the mapper stores
     * for it. Which values are of one type and how they order is decided by {@link BsonOrder}
     * (MOR-151), the same place the sort and the index ask. An array is never compared as a whole
     * here: the callers compare its elements.
     */
    static boolean compareLessThan(Object left, Object right, int offset, Collator coll) {
        if (!rangeComparable(left, right)) {
            return false;
        }

        return BsonOrder.compare(left, right, coll) <= offset;
    }

    /** {@code $gt} (offset 1) and {@code $gte} (offset 0), see {@link #compareLessThan} */
    static boolean compareGreaterThan(Object left, Object right, int offset, Collator coll) {
        if (!rangeComparable(left, right)) {
            return false;
        }

        return BsonOrder.compare(left, right, coll) >= offset;
    }

    private static boolean rangeComparable(Object left, Object right) {
        if (left == null || right == null) {
            return false;
        }

        return BsonOrder.sameBracket(left, right) && BsonOrder.typeRank(left) != BsonOrder.ARRAY;
    }

    /**
     * Unified normalisation: tries toEpochNanos first (LocalDateTime, Instant),
     * then toTemporalLong (LocalDate, LocalTime), then plain Number extraction.
     * This allows comparisons between raw java.time objects (from query filters)
     * and their serialised forms (stored as Map or Long in documents).
     *
     * <p>Package-private so {@link IndexKey}'s comparator can share the exact same
     * temporal normalisation instead of duplicating it.
     */
    static Long toTemporalNumber(Object value) {
        Long result = toEpochNanos(value);
        if (result != null) return result;
        result = toTemporalLong(value);
        if (result != null) return result;
        // A stored LocalDate/LocalTime value is already a Long (Number)
        if (value instanceof Number) return ((Number) value).longValue();
        return null;
    }

    /**
     * Tries to extract a comparable epoch-nanos value from temporal types.
     * Handles both raw java.time objects (from query filters) and their
     * serialised Map/Long forms (from stored documents).
     * <p>Supports:
     * <ul>
     *   <li>Raw: {@code LocalDateTime}, {@code Instant}</li>
     *   <li>Map: {@code {sec: epochSecond, n: nano}} (LocalDateTime format)</li>
     *   <li>Map: {@code {type: "instant", seconds: epochSecond, nanos: nano}} (Instant format)</li>
     * </ul>
     * Returns null if the object is not a recognised temporal type.
     */
    @SuppressWarnings("unchecked")
    private static Long toEpochNanos(Object value) {
        // Raw java.time objects (from query filters — not serialised)
        if (value instanceof java.time.LocalDateTime ldt) {
            return ldt.toEpochSecond(java.time.ZoneOffset.UTC) * 1_000_000_000L + ldt.getNano();
        }
        if (value instanceof java.time.Instant inst) {
            return inst.getEpochSecond() * 1_000_000_000L + inst.getNano();
        }
        // Map-encoded forms (from stored documents — serialised by TypeMapper)
        if (value instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) value;
            // LocalDateTime format: {sec, n}
            if (map.containsKey("sec") && map.containsKey("n")) {
                long sec = ((Number) map.get("sec")).longValue();
                long n = ((Number) map.get("n")).longValue();
                return sec * 1_000_000_000L + n;
            }
            // Instant format: {type: "instant", seconds, nanos}
            if ("instant".equals(map.get("type")) && map.containsKey("seconds") && map.containsKey("nanos")) {
                long sec = ((Number) map.get("seconds")).longValue();
                long n = ((Number) map.get("nanos")).longValue();
                return sec * 1_000_000_000L + n;
            }
        }
        return null;
    }

    /**
     * Tries to normalise temporal values to a comparable Long.
     * Handles both raw java.time objects and their Long-encoded forms.
     * <p>Supports:
     * <ul>
     *   <li>Raw: {@code LocalDate} → epoch day</li>
     *   <li>Raw: {@code LocalTime} → nano of day</li>
     * </ul>
     * Returns null if the object is not a recognised simple temporal type.
     * (Number values are already handled by the Number comparison path.)
     */
    private static Long toTemporalLong(Object value) {
        if (value instanceof java.time.LocalDate ld) {
            return ld.toEpochDay();
        }
        if (value instanceof java.time.LocalTime lt) {
            return lt.toNanoOfDay();
        }
        return null;
    }

    /** a filter that mongod refuses when it parses it, with the code and the message of mongod (MOR-133) */
    private static MorphiumDriverException refusedFilter(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    /**
     * MOR-133: refuses the operators of one field condition where mongod refuses them: {@code $options} that is not a String (BadValue), {@code $options} without
     * {@code $regex} (BadValue), an option letter mongod does not know (51108), flags in the Pattern of {@code $regex} and {@code $options} at once (51075), a Pattern as
     * the operand of {@code $ne} (BadValue). Messages and codes as mongod 9.0.4 answers.
     */
    static void validateRegexCondition(Map<String, Object> commandMap) {
        if (commandMap.get("$ne") instanceof Pattern) {
            throw refusedFilter(2, "Can't have regex as arg to $ne.");
        }

        if (!commandMap.containsKey("$options")) {
            return;
        }

        if (!(commandMap.get("$options") instanceof String options)) {
            throw refusedFilter(2, "$options has to be a string");
        }

        if (!commandMap.containsKey("$regex") && !commandMap.containsKey("$regularExpression")) {
            throw refusedFilter(2, "$options needs a $regex");
        }

        RegexOptions.toFlagsStrict(options);

        if (commandMap.get("$regex") instanceof Pattern p && !RegexOptions.fromFlags(p.flags()).isEmpty()) {
            throw refusedFilter(51075, "options set in both $regex and $options");
        }
    }

    /** the flags of the {@code $options} next to a {@code $regex}; what is not a String was refused by {@link #validateRegexCondition} */
    static int regexOptionFlags(Map<String, Object> commandMap) {
        return commandMap.get("$options") instanceof String options ? RegexOptions.toFlagsStrict(options) : 0;
    }

    /** the Patterns among the elements of a {@code $in}, {@code $nin} or {@code $all}, compiled to match as mongod does; they are predicates, not values (MOR-133) */
    static List<Pattern> regexElements(List<?> operands) {
        List<Pattern> patterns = null;

        for (Object o : operands) {
            if (o instanceof Pattern p) {
                if (patterns == null) {
                    patterns = new ArrayList<>();
                }

                patterns.add(Pattern.compile(p.pattern(), RegexOptions.matchFlags(p.flags())));
            }
        }

        return patterns == null ? List.of() : patterns;
    }

    static boolean anyRegexMatches(List<Pattern> patterns, Object value) {
        for (Pattern p : patterns) {
            if (regexMatches(p, value)) {
                return true;
            }
        }

        return false;
    }

    /** a value, or any element of a list, matches the regular expression; a value that is not a String is matched by its toString(), as $regex always was here */
    static boolean regexMatches(Pattern pattern, Object value) {
        if (value == null) {
            return false;
        }

        if (value instanceof List) {
            for (Object element : (List<?>) value) {
                if (element != null && pattern.matcher(element.toString()).find()) {
                    return true;
                }
            }

            return false;
        }

        return pattern.matcher(value.toString()).find();
    }

    static Pattern buildRegexPattern(Map<String, Object> commandMap, int baseFlags) {
        int flags = baseFlags;
        Object regexObject = commandMap.get("$regex");

        if (regexObject instanceof Pattern) {
            // MOR-133: the flags of the Pattern or, when it has none, those of $options; having both was refused by validateRegexCondition
            return Pattern.compile(((Pattern) regexObject).pattern(), RegexOptions.matchFlags(((Pattern) regexObject).flags() | flags));
        }

        String pattern = null;

        if (regexObject instanceof String) {
            pattern = (String) regexObject;
        }

        Object regularExpression = commandMap.get("$regularExpression");

        if (regularExpression instanceof Map) {
            Map <?, ? > regexMap = (Map <?, ? >) regularExpression;

            if (regexMap.get("pattern") instanceof String) {
                pattern = (String) regexMap.get("pattern");
            }

            Object opt = regexMap.get("options");
            if (opt instanceof String) {
                flags = applyRegexOptions(((String) opt), flags);
            }
        }

        if (pattern == null) {
            return null;
        }

        return Pattern.compile(pattern, RegexOptions.matchFlags(flags));
    }

    static int applyRegexOptions(String options, int flags) {
        return flags | RegexOptions.toFlagsStrict(options);
    }

    static boolean matchesType(Object value, MongoType type) {
        if (value == null) {
            return type.equals(MongoType.NULL);
        }

        if (value instanceof byte[]) {
            return type.equals(MongoType.BINARY_DATA);
        }

        if (value instanceof List || value.getClass().isArray()) {
            return type.equals(MongoType.ARRAY);
        }

        if (value instanceof Pattern) {
            return type.equals(MongoType.REGEX);
        }

        if (value instanceof Map) {
            return type.equals(MongoType.OBJECT);
        }

        if (value instanceof Double || value instanceof Float) {
            return type.equals(MongoType.DOUBLE);
        }

        if (value instanceof Date) {
            return type.equals(MongoType.DATE);
        }

        if (value instanceof MongoTimestamp) {
            return type.equals(MongoType.TIMESTAMP);
        }

        if (value instanceof MorphiumId || value instanceof ObjectId) {
            return type.equals(MongoType.OBJECT_ID);
        }

        if (value instanceof BigDecimal) {
            return type.equals(MongoType.DECIMAL);
        }

        if (value instanceof String) {
            return type.equals(MongoType.STRING);
        }

        if (value instanceof Boolean) {
            return type.equals(MongoType.BOOLEAN);
        }

        if (value instanceof Long) {
            return type.equals(MongoType.LONG);
        }

        if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return type.equals(MongoType.INTEGER);
        }

        return false;
    }

    static boolean fieldExists(Map<String, Object> document, String fieldPath) {
        if (document == null || fieldPath == null) {
            return false;
        }

        if (!fieldPath.contains(".")) {
            return document.containsKey(fieldPath);
        }

        String[] parts = fieldPath.split("\\.");
        return fieldExists(document, parts, 0);
    }

    private static boolean fieldExists(Object current, String[] parts, int idx) {
        if (current == null) {
            return false;
        }

        if (idx >= parts.length) {
            return true;
        }

        String part = parts[idx];

        if (current instanceof Map) {
            Map <?, ? > map = (Map <?, ? >) current;

            if (!map.containsKey(part)) {
                return false;
            }
            if (idx + 1 >= parts.length) {
                return true;
            }

            return fieldExists(map.get(part), parts, idx + 1);
        }

        if (current instanceof List) {
            List<?> list = (List<?>) current;

            if (isNonNegativeInteger(part)) {
                int pos = Integer.parseInt(part);
                if (pos < 0 || pos >= list.size()) {
                    return false;
                }
                if (idx + 1 >= parts.length) {
                    return true;
                }
                return fieldExists(list.get(pos), parts, idx + 1);
            }

            for (Object entry : list) {
                if (fieldExists(entry, parts, idx)) {
                    return true;
                }
            }

            return false;
        }

        return false;
    }

    static String convertSnakeToCamelCase(String fieldPath) {
        if (!fieldPath.contains("_")) {
            return fieldPath;
        }

        String[] parts = fieldPath.split("\\.");
        StringBuilder result = new StringBuilder();

        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                result.append(".");
            }
            String part = parts[i];
            if (isNonNegativeInteger(part)) {
                // This is an array index, keep as is
                result.append(part);
            } else {
                // Convert snake_case to camelCase
                String[] words = part.split("_");
                result.append(words[0]);
                for (int j = 1; j < words.length; j++) {
                    if (words[j].length() > 0) {
                        result.append(Character.toUpperCase(words[j].charAt(0)));
                        if (words[j].length() > 1) {
                            result.append(words[j].substring(1));
                        }
                    }
                }
            }
        }

        return result.toString();
    }

    static String convertCamelToSnakeCase(String fieldPath) {
        String[] parts = fieldPath.split("\\.");
        StringBuilder result = new StringBuilder();

        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                result.append(".");
            }
            String part = parts[i];
            if (isNonNegativeInteger(part)) {
                // This is an array index, keep as is
                result.append(part);
            } else {
                // Convert camelCase to snake_case
                StringBuilder converted = new StringBuilder();
                for (int j = 0; j < part.length(); j++) {
                    char c = part.charAt(j);
                    if (Character.isUpperCase(c)) {
                        if (j > 0) {
                            converted.append("_");
                        }
                        converted.append(Character.toLowerCase(c));
                    } else {
                        converted.append(c);
                    }
                }
                result.append(converted.toString());
            }
        }

        return result.toString();
    }

    /**
     * Matches a document against a $textSearch query (internal format for root-level $text).
     * Format: { search: "terms", fields: ["field1", "field2"], caseSensitive: false }
     * If fields is empty, searches all string fields in the document.
     */
    @SuppressWarnings("unchecked")
    static boolean matchesTextSearch(Object textSearchParams, Map<String, Object> toCheck) {
        if (!(textSearchParams instanceof Map)) {
            return false;
        }
        Map<String, Object> params = (Map<String, Object>) textSearchParams;
        String searchString = params.get("search") != null ? params.get("search").toString() : "";
        if (searchString.isEmpty()) {
            return false;
        }

        List<String> fields = (List<String>) params.get("fields");
        boolean caseSensitive = Boolean.TRUE.equals(params.get("caseSensitive"));

        // Parse search string into tokens (handling phrases in quotes)
        String srch = caseSensitive ? searchString : searchString.toLowerCase();
        List<String> tokens = new ArrayList<>();
        List<String> negatedTokens = new ArrayList<>();

        // Extract quoted phrases first (can also be negated like -"phrase")
        var matcher = TEXT_PHRASE_PATTERN.matcher(srch);
        while (matcher.find()) {
            String phrase = matcher.group(1);
            // Check if preceded by minus for negation
            int start = matcher.start();
            if (start > 0 && srch.charAt(start - 1) == '-') {
                negatedTokens.add(phrase);
            } else {
                tokens.add(phrase);
            }
        }
        // Remove phrases (and their potential negation prefix)
        srch = srch.replaceAll("-?\"[^\"]+\"", " ");

        // Split on spaces first, then check for negation before cleaning
        for (String rawToken : srch.trim().split("\\s+")) {
            if (rawToken == null || rawToken.isBlank()) {
                continue;
            }
            boolean negated = rawToken.startsWith("-");
            if (negated) {
                rawToken = rawToken.substring(1);
            }
            // Clean up the token (remove punctuation)
            String cleanToken = TEXT_CLEANUP_PATTERN.matcher(rawToken).replaceAll("").trim();
            if (cleanToken.isEmpty()) {
                continue;
            }
            if (negated) {
                negatedTokens.add(cleanToken);
            } else {
                tokens.add(cleanToken);
            }
        }

        if (tokens.isEmpty() && negatedTokens.isEmpty()) {
            return false;
        }

        // Collect text from specified fields (or all string fields if none specified)
        StringBuilder combinedText = new StringBuilder();
        if (fields == null || fields.isEmpty()) {
            // Search all string fields in the document
            collectStringValues(toCheck, combinedText);
        } else {
            // Search only specified fields
            for (String field : fields) {
                Object value = getNestedValue(toCheck, field);
                if (value != null) {
                    appendStringValue(value, combinedText);
                }
            }
        }

        String textToSearch = caseSensitive ? combinedText.toString() : combinedText.toString().toLowerCase();

        // All positive tokens must be present
        for (String token : tokens) {
            if (!textToSearch.contains(token)) {
                return false;
            }
        }

        // No negated tokens should be present
        for (String negToken : negatedTokens) {
            if (textToSearch.contains(negToken)) {
                return false;
            }
        }

        return !tokens.isEmpty() || !negatedTokens.isEmpty();
    }

    /**
     * Recursively collects all string values from a document into a StringBuilder.
     */
    private static void collectStringValues(Map<String, Object> doc, StringBuilder sb) {
        for (Object value : doc.values()) {
            appendStringValue(value, sb);
        }
    }

    /**
     * Appends string representation of a value to StringBuilder, recursing into maps and lists.
     */
    @SuppressWarnings("unchecked")
    private static void appendStringValue(Object value, StringBuilder sb) {
        if (value instanceof String) {
            sb.append(" ").append(value);
        } else if (value instanceof Map) {
            collectStringValues((Map<String, Object>) value, sb);
        } else if (value instanceof List) {
            for (Object item : (List<?>) value) {
                appendStringValue(item, sb);
            }
        }
    }

    /**
     * Gets a nested value from a document using dot notation (e.g., "address.city").
     */
    private static Object getNestedValue(Map<String, Object> doc, String field) {
        if (!field.contains(".")) {
            return doc.get(field);
        }
        String[] parts = field.split("\\.", 2);
        Object value = doc.get(parts[0]);
        if (value instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> nested = (Map<String, Object>) value;
            return getNestedValue(nested, parts[1]);
        }
        return null;
    }

    static boolean runWhere(Map<String, Object> query, Map<String, Object> toCheck) {
        Object source = query.get("$where");
        if (!(source instanceof String)) {
            throw JsSandbox.coded(JsSandbox.CODE_BAD_VALUE, "$where got bad type");
        }
        return JsSandbox.evalWhere((String) source, toCheck);
    }

    /**
     * Evaluates an aggregation expression (the operand of $expr) with a collator for string
     * comparisons (MOR-197). Comparison and logical operators are evaluated here; everything else
     * falls back to {@link Expr#parse(Object)} and {@link Expr#evaluate(Map)}. Without a collator
     * the caller keeps its old path.
     */
    public static Object evaluateExprWithCollation(Object spec, Map<String, Object> doc, Collator coll) {
        if (spec instanceof Expr e) {
            return evaluateExprWithCollation(e.toQueryObject(), doc, coll);
        }
        if (spec instanceof Map<?, ?> m) {
            if (m.size() == 1) {
                Map.Entry<?, ?> entry = m.entrySet().iterator().next();
                String op = String.valueOf(entry.getKey());
                Object arg = entry.getValue();
                switch (op) {
                    case "$eq":
                    case "$ne":
                    case "$gt":
                    case "$gte":
                    case "$lt":
                    case "$lte":
                    case "$cmp": {
                        List<?> args = arg instanceof List<?> l ? l : Collections.singletonList(arg);
                        if (args.size() == 2) {
                            Object a = evaluateExprWithCollation(args.get(0), doc, coll);
                            Object b = evaluateExprWithCollation(args.get(1), doc, coll);
                            int cmp;
                            if (a == null || b == null) {
                                cmp = a == null && b == null ? 0 : (a == null ? -1 : 1);
                            } else if (a instanceof String sa && b instanceof String sb) {
                                cmp = coll.compare(sa, sb);
                            } else {
                                cmp = BsonOrder.compare(a, b);
                            }
                            switch (op) {
                                case "$eq": return cmp == 0;
                                case "$ne": return cmp != 0;
                                case "$gt": return cmp > 0;
                                case "$gte": return cmp >= 0;
                                case "$lt": return cmp < 0;
                                case "$lte": return cmp <= 0;
                                default: return cmp;
                            }
                        }
                        break;
                    }
                    case "$and":
                        if (arg instanceof List<?> lst) {
                            for (Object e : lst) {
                                if (!exprTruthy(evaluateExprWithCollation(e, doc, coll))) {
                                    return false;
                                }
                            }
                            return true;
                        }
                        break;
                    case "$or":
                        if (arg instanceof List<?> lst) {
                            for (Object e : lst) {
                                if (exprTruthy(evaluateExprWithCollation(e, doc, coll))) {
                                    return true;
                                }
                            }
                            return false;
                        }
                        break;
                    case "$not": {
                        Object notArg = arg instanceof List<?> lst && lst.size() == 1 ? lst.get(0) : arg;
                        return !exprTruthy(evaluateExprWithCollation(notArg, doc, coll));
                    }
                    default:
                        break;
                }
            }
            Object r = Expr.parse(m).evaluate(doc);
            if (r instanceof Expr nested) {
                r = evaluateExprWithCollation(nested.toQueryObject(), doc, coll);
            }
            return r;
        }
        if (spec instanceof String str && str.startsWith("$")) {
            return Expr.parse(spec).evaluate(doc);
        }
        return spec;
    }

    static boolean exprTruthy(Object v) {
        if (v == null) {
            return false;
        }
        if (v instanceof Boolean b) {
            return b;
        }
        if (v instanceof Number n) {
            if (n instanceof BigDecimal bd) {
                return bd.signum() != 0;
            }
            return n.doubleValue() != 0.0;
        }
        return true;
    }

    public static Collator getCollator(Map<String, Object> collation) {
        if (collation == null || collation.isEmpty()) {
            return null;
        }

        Object localeValue = collation.get("locale");
        if ("simple".equals(localeValue)) {
            return null;
        }

        Locale locale = Locale.ROOT;
        if (localeValue instanceof String localeString && !localeString.isEmpty()) {
            locale = Locale.forLanguageTag(localeString);
        }

        var coll = Collator.getInstance(locale);

        if (collation.containsKey("caseFirst")) {
            Object caseFirst = collation.get("caseFirst");
            String caseFirstText = caseFirst instanceof Collation.CaseFirst cf ? cf.getMongoText() : String.valueOf(caseFirst);
            if (Collation.CaseFirst.UPPER.getMongoText().equals(caseFirstText)) {
                try {
                    coll = new RuleBasedCollator(
                                    ((RuleBasedCollator) coll).getRules() + ",A<a,B<b,C<c,D<d,E<e,F<f,G<g,H<h,I<i,J<j,K<k,L<l,M<m,N<n,O<o,P<p,Q<q,R<r,S<s,T<t,U<u,V<v,W<w,X<x,Y<y,Z<z,\u00d6<\u00f6,\u00dc<\u00fc,\u00c4<\u00e4");
                } catch (ParseException e) {
                    throw new MorphiumException(e);
                }
            }
        }

        if (collation.containsKey("strength")) {
            coll.setStrength(mapMongoStrength(collation.get("strength")));
        }

        return coll;
    }

    /**
     * MongoDB collation strength is 1-5 (primary..identical), {@link Collator} strength is 0-3
     * (PRIMARY..IDENTICAL). Passed through unmapped, every level shifted by one and 4/5 threw
     * IllegalArgumentException. Java has no quaternary level, so 4 and 5 both map to IDENTICAL -
     * the closest level at least as strong as what mongo promises. Accepts the wire form (any
     * Number) and the {@link Collation.Strength} enum.
     */
    private static int mapMongoStrength(Object strength) {
        int mongoStrength;
        if (strength instanceof Collation.Strength enumValue) {
            mongoStrength = enumValue.getMongoValue();
        } else if (strength instanceof Number number) {
            mongoStrength = number.intValue();
        } else {
            throw new IllegalArgumentException("Invalid collation strength type: "
                    + (strength == null ? "null" : strength.getClass().getName())
                    + " (" + strength + "), expected a Number or Collation.Strength");
        }
        switch (mongoStrength) {
            case 1:
                return Collator.PRIMARY;
            case 2:
                return Collator.SECONDARY;
            case 3:
                return Collator.TERTIARY;
            case 4:
            case 5:
                return Collator.IDENTICAL;
            default:
                throw new IllegalArgumentException("Invalid collation strength: " + mongoStrength + " (must be 1-5)");
        }
    }

    /**
     * A key for distinct merging under a collation (MOR-197): Strings are keyed by the collator
     * (so the collator decides equality), lists element-wise, maps by their values, everything
     * else through {@link #contentKey}. The map's own keys stay binary as BSON field names are.
     */
    public static Object collationKey(Object v, Collator coll) {
        if (coll == null) {
            return contentKey(v);
        }
        if (v instanceof String s) {
            return coll.getCollationKey(s);
        }
        if (v instanceof List<?> l) {
            List<Object> copy = new ArrayList<>(l.size());
            for (Object e : l) {
                copy.add(collationKey(e, coll));
            }
            return copy;
        }
        if (v instanceof Map<?, ?> m) {
            Map<Object, Object> copy = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) {
                copy.put(e.getKey(), collationKey(e.getValue(), coll));
            }
            return copy;
        }
        return contentKey(v);
    }
}
