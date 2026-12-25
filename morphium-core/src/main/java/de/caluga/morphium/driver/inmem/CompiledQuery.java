package de.caluga.morphium.driver.inmem;

import java.text.Collator;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import org.bson.types.ObjectId;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;

/**
 * Compiles a query document into a tree of predicate nodes ONCE, so that matching it against many
 * documents (e.g. scanning a collection) does not repeat per-document work the interpreter
 * ({@link QueryHelper#matchesQueryInterpreted}) does on every single call: splitting dotted paths
 * via regex, compiling regex patterns, building $in/$nin HashSets, parsing {@link Expr} trees, and
 * resolving the collation Collator.
 *
 * <p>CORRECTNESS CONTRACT: {@link #matches(Map)} must behave bit-identically to
 * {@code QueryHelper.matchesQueryInterpreted} for every query/document pair, including its known
 * quirks (see {@code // KNOWN-DIVERGENCE} markers below for the narrow, deliberately-not-replicated
 * corners). This is enforced by the differential test {@code CompiledQueryTest}.
 *
 * <p>Operators that are rare, exotic, or already effectively free of per-document redundant work
 * (geo predicates, bitwise predicates, $jsonSchema, $text, $where, $comment, and any operator this
 * class does not special-case) are NOT hand-compiled; a leaf node for those delegates straight to
 * {@link QueryHelper#matchesFieldCondition}, which is byte-for-byte the same code the interpreter
 * runs. This keeps the interpreter as the single source of truth for those operators while still
 * caching the split path / lookup once per field where relevant.
 */
public final class CompiledQuery {
    private final Node root;

    private CompiledQuery(Node root) {
        this.root = root;
    }

    public static CompiledQuery compile(Map<String, Object> query) {
        return compile(query, null);
    }

    public static CompiledQuery compile(Map<String, Object> query, Map<String, Object> collation) {
        Ctx ctx = new Ctx(collation);
        Node node = (query == null || query.isEmpty()) ? TrueNode.INSTANCE : compileQueryNode(query, ctx);
        return new CompiledQuery(node);
    }

    public boolean matches(Map<String, Object> doc) {
        return root.test(doc);
    }

    // ------------------------------------------------------------------
    // Identity-keyed bounded LRU used by QueryHelper.matchesQuery(query, doc, collation).
    // Keyed by query-map IDENTITY (not deep-equals): drivers/aggregators re-pass the very same
    // Map instance for every document of one operation, so identity is both sufficient and much
    // cheaper than hashing/deep-equality of a potentially large query document.
    // ------------------------------------------------------------------
    private static final int LRU_CAPACITY = 256;

    static final AtomicLong CACHE_HITS = new AtomicLong();
    static final AtomicLong CACHE_MISSES = new AtomicLong();

    private static final class IdentityKey {
        private final Map<String, Object> query;

        IdentityKey(Map<String, Object> query) {
            this.query = query;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof IdentityKey && ((IdentityKey) o).query == query;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(query);
        }
    }

    private static final Map<IdentityKey, CompiledQuery> CACHE = java.util.Collections.synchronizedMap(
    new LinkedHashMap<>(LRU_CAPACITY, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<IdentityKey, CompiledQuery> eldest) {
            return size() > LRU_CAPACITY;
        }
    });

    /**
     * Used by {@link QueryHelper#matchesQuery}. Queries with a non-empty collation are compiled
     * fresh (uncached) - collation is a second dynamic axis on top of the query map identity, and
     * caching by query-identity alone would silently reuse the wrong collation for a differently
     * collated call using the same query map instance.
     *
     * <p>INVARIANT: the identity key assumes a query map is NOT mutated in place after its first
     * compile - otherwise the cached compilation would go stale while the key still matches. All
     * known callers treat a query map as immutable for the lifetime of one operation. The driver
     * hot paths (find/count/existsMatchingDocument) do not even reach this cache - they call
     * {@link #compile} explicitly per operation - so only the incidental external callers
     * (aggregator $match, TTL fallback, $pull, elemMatch projection) rely on this invariant.
     *
     * <p>The get-then-put below is intentionally unsynchronized across the gap: under concurrent
     * misses for the same key two threads may both compile and both put, but compilation is pure
     * and deterministic, so the race is benign (one redundant compile, last write wins, identical
     * result either way).
     */
    static boolean matchesQueryCached(Map<String, Object> query, Map<String, Object> toCheck, Map<String, Object> collation) {
        if (collation != null && !collation.isEmpty()) {
            return compile(query, collation).matches(toCheck);
        }

        IdentityKey key = new IdentityKey(query);
        CompiledQuery cached = CACHE.get(key);

        if (cached != null) {
            CACHE_HITS.incrementAndGet();
            return cached.matches(toCheck);
        }

        CACHE_MISSES.incrementAndGet();
        CompiledQuery compiled = compile(query);
        CACHE.put(key, compiled);
        return compiled.matches(toCheck);
    }

    // ------------------------------------------------------------------
    // Compile-time context: the collation map is resolved to Collator variants once. Since MOR-197
    // QueryHelper.getCollator returns null for null, an empty map and locale "simple", so the
    // isEmpty() guard of some branches and the unchecked branches agree: both compare binary for
    // those. The two fields are kept because the interpreter branches still differ in their guard.
    // ------------------------------------------------------------------
    static final class Ctx {
        final Map<String, Object> collationMap;
        /** Collator honoring the {@code collation != null && !collation.isEmpty()} interpreter check. */
        final Collator collChecked;
        /** Collator honoring only the {@code collation != null} interpreter check (no isEmpty()). */
        final Collator collUnchecked;

        Ctx(Map<String, Object> collationMap) {
            this.collationMap = collationMap;
            this.collChecked = (collationMap != null && !collationMap.isEmpty()) ? QueryHelper.getCollator(collationMap) : null;
            this.collUnchecked = (collationMap != null) ? QueryHelper.getCollator(collationMap) : null;
        }
    }

    // ------------------------------------------------------------------
    // Node model
    // ------------------------------------------------------------------
    interface Node {
        boolean test(Map<String, Object> doc);
    }

    private static final class TrueNode implements Node {
        static final TrueNode INSTANCE = new TrueNode();
        @Override
        public boolean test(Map<String, Object> doc) {
            return true;
        }
    }

    /**
     * ANDs every top-level predicate. MongoDB requires all top-level keys of a query document to
     * match: boolean operators ($and/$or/$nor/$not), $expr, $where, $jsonSchema and $textSearch are
     * ordinary predicates here, so no operator can skip or be undone by a sibling key and the order
     * of keys is irrelevant (see #396).
     */
    private static final class SequenceNode implements Node {
        final Node[] nodes;

        SequenceNode(List<Node> nodes) {
            this.nodes = nodes.toArray(new Node[0]);
        }

        @Override
        public boolean test(Map<String, Object> doc) {
            for (Node node : nodes) {
                if (!node.test(doc)) {
                    return false;
                }
            }

            return true;
        }
    }

    private static Node compileQueryNode(Map<String, Object> query, Ctx ctx) {
        if (query.isEmpty()) {
            return TrueNode.INSTANCE;
        }

        List<Node> nodes = new ArrayList<>(query.size());

        for (String key : query.keySet()) {
            nodes.add(compileTopLevelKey(key, query, ctx));
        }

        if (nodes.size() == 1) {
            return nodes.get(0);
        }

        return new SequenceNode(nodes);
    }

    @SuppressWarnings("unchecked")
    private static Node compileTopLevelKey(String key, Map<String, Object> query, Ctx ctx) {
        Object value = query.get(key);

        switch (key) {
            case "$and": {
                List<Node> children = compileList((List<Map<String, Object>>) value, ctx);
                return doc -> {
                    for (Node c : children) {
                        if (!c.test(doc)) {
                            return false;
                        }
                    }
                    return true;
                };
            }

            case "$or": {
                List<Node> children = compileList((List<Map<String, Object>>) value, ctx);
                return doc -> {
                    for (Node c : children) {
                        if (c.test(doc)) {
                            return true;
                        }
                    }
                    return false;
                };
            }

            case "$nor": {
                List<Node> children = compileList((List<Map<String, Object>>) value, ctx);
                return doc -> {
                    for (Node c : children) {
                        if (c.test(doc)) {
                            return false;
                        }
                    }
                    return true;
                };
            }

            case "$not": {
                Node inner = compileQueryNode((Map<String, Object>) value, ctx);
                return doc -> !inner.test(doc);
            }

            case "$expr": {
                if (ctx.collUnchecked != null) {
                    Collator exprCollator = ctx.collUnchecked;
                    return doc -> Boolean.TRUE.equals(QueryHelper.evaluateExprWithCollation(value, doc, exprCollator));
                }
                Expr expr = Expr.parse(value);
                return doc -> {
                    Object result = expr.evaluate(doc);
                    if (result instanceof Expr) {
                        result = ((Expr) result).evaluate(doc);
                    }
                    return Boolean.TRUE.equals(result);
                };
            }

            case "$jsonSchema": {
                if (!(value instanceof Map)) {
                    return doc -> false;
                }
                Map<String, Object> schema = (Map<String, Object>) value;
                return doc -> QueryHelper.matchesJsonSchema(schema, doc);
            }

            case "$where": {
                return doc -> QueryHelper.runWhere(query, doc);
            }

            case "$textSearch": {
                return doc -> QueryHelper.matchesTextSearch(value, doc);
            }

            default:
                if (key.startsWith("$") && !QueryHelper.isKnownOperator(key)) {
                    throw new IllegalArgumentException("unknown top level operator: " + key);
                }

                return compileFieldKey(key, query, ctx);
        }
    }

    private static List<Node> compileList(List<Map<String, Object>> list, Ctx ctx) {
        List<Node> nodes = new ArrayList<>(list.size());
        for (Map<String, Object> q : list) {
            nodes.add(compileQueryNode(q, ctx));
        }
        return nodes;
    }

    // ------------------------------------------------------------------
    // Field-level compilation: mirrors the "map field query / array index query" pre-pass
    // (matchesQueryInterpreted lines ~151-245) plus, when not consumed by it, matchesFieldCondition.
    // ------------------------------------------------------------------
    @SuppressWarnings("unchecked")
    private static Node compileFieldKey(String key, Map<String, Object> query, Ctx ctx) {
        Object value = query.get(key);
        Node standard = compileStandardFieldCondition(key, query, ctx);

        if (!(value instanceof Map)) {
            return standard;
        }

        Map<String, Object> queryMap = (Map<String, Object>) value;
        // Precompiled entries mirror queryMap's own iteration order exactly (query maps are
        // treated as immutable for the lifetime of a compiled query, matching the identity-cache
        // assumption elsewhere in this class).
        List<Map.Entry<String, Object>> entries = new ArrayList<>(queryMap.entrySet());

        List<MapFieldEntry> mapFieldEntries = new ArrayList<>(entries.size());
        for (Map.Entry<String, Object> e : entries) {
            mapFieldEntries.add(new MapFieldEntry(e.getKey(), e.getValue()));
        }

        List<ArrayIndexEntry> arrayIndexEntries = new ArrayList<>(entries.size());
        for (Map.Entry<String, Object> e : entries) {
            arrayIndexEntries.add(compileArrayIndexEntry(e.getKey(), e.getValue(), ctx));
        }

        return doc -> {
            Object docVal = doc.get(key);

            if (docVal instanceof Map) {
                if (matchesMapFieldQuery((Map<String, Object>) docVal, mapFieldEntries)) {
                    return true;
                }
                // not consumed -> fall through to standard handling
            } else if (docVal instanceof List) {
                if (matchesArrayIndexQuery((List<?>) docVal, arrayIndexEntries)) {
                    return true;
                }
                // not consumed -> fall through
            }

            return standard.test(doc);
        };
    }

    private static final class MapFieldEntry {
        final String mapKey;
        final Object expected;
        MapFieldEntry(String mapKey, Object expected) {
            this.mapKey = mapKey;
            this.expected = expected;
        }
    }

    private static boolean matchesMapFieldQuery(Map<String, Object> checkMap, List<MapFieldEntry> entries) {
        for (MapFieldEntry e : entries) {
            // Note: the interpreter compares with a null Collator here regardless of the outer
            // collation - preserved exactly.
            if (!checkMap.containsKey(e.mapKey) || !QueryHelper.compareValues(checkMap.get(e.mapKey), e.expected, null)) {
                return false;
            }
        }
        return true;
    }

    private static final class ArrayIndexEntry {
        final Integer idx; // null if mapKey doesn't parse as an int -> always fails
        final boolean isExists;
        final boolean expectExists;
        final Node direct;   // compiled indexQuery, used when arrayElement instanceof Map
        final Node wrapped;  // compiled {value: indexQuery}, used otherwise

        ArrayIndexEntry(Integer idx, boolean isExists, boolean expectExists, Node direct, Node wrapped) {
            this.idx = idx;
            this.isExists = isExists;
            this.expectExists = expectExists;
            this.direct = direct;
            this.wrapped = wrapped;
        }
    }

    @SuppressWarnings("unchecked")
    private static ArrayIndexEntry compileArrayIndexEntry(String mapKey, Object indexQuery, Ctx ctx) {
        Integer idx;
        try {
            idx = Integer.parseInt(mapKey);
        } catch (NumberFormatException e) {
            return new ArrayIndexEntry(null, false, false, null, null);
        }

        if (indexQuery instanceof Map && ((Map<?, ?>) indexQuery).containsKey("$exists")) {
            Object existsValue = ((Map<?, ?>) indexQuery).get("$exists");
            boolean expectExists = Boolean.TRUE.equals(existsValue) || "true".equals(existsValue) || Integer.valueOf(1).equals(existsValue);
            return new ArrayIndexEntry(idx, true, expectExists, null, null);
        }

        Node direct = (indexQuery instanceof Map)
        ? compileQueryNode((Map<String, Object>) indexQuery, ctx)
        : null;
        Node wrapped = compileQueryNode(Doc.of("value", indexQuery), ctx);
        return new ArrayIndexEntry(idx, false, false, direct, wrapped);
    }

    private static boolean matchesArrayIndexQuery(List<?> checkList, List<ArrayIndexEntry> entries) {
        for (ArrayIndexEntry e : entries) {
            if (e.idx == null) {
                return false;
            }

            int idx = e.idx;
            boolean outOfBounds = idx < 0 || idx >= checkList.size();

            if (e.isExists) {
                if (outOfBounds) {
                    if (e.expectExists) {
                        return false;
                    }
                    // exists:false on out-of-bounds index -> this entry passes, continue
                    continue;
                } else {
                    if (e.expectExists) {
                        continue;
                    }
                    return false;
                }
            }

            if (outOfBounds) {
                return false;
            }

            Object arrayElement = checkList.get(idx);

            if (arrayElement instanceof Map) {
                if (e.direct == null || !e.direct.test((Map<String, Object>) arrayElement)) {
                    return false;
                }
            } else {
                Map<String, Object> syntheticDoc = Doc.of("value", arrayElement);
                if (!e.wrapped.test(syntheticDoc)) {
                    return false;
                }
            }
        }
        return true;
    }

    // ------------------------------------------------------------------
    // Standard field condition (matchesFieldCondition equivalent)
    // ------------------------------------------------------------------
    private static final Set<String> HAND_COMPILED_OPS = Set.of(
        "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$exists",
        "$mod", "$size", "$all", "$type", "$regex", "$regularExpression", "$not", "$elemMatch", "$expr"
    );

    @SuppressWarnings("unchecked")
    private static Node compileStandardFieldCondition(String key, Map<String, Object> query, Ctx ctx) {
        Object value = query.get(key);

        if (value instanceof Pattern) {
            // MOR-133: a regular expression as the value of a field is a predicate, as on mongod
            return compileStandardFieldCondition(key, Doc.of(key, Doc.of("$regex", value)), ctx);
        }

        if (!(value instanceof Map) || !QueryHelper.isOperatorMap((Map<?, ?>) value)) {
            return compileEqLiteral(key, query, ctx);
        }

        Map<String, Object> commandMap = (Map<String, Object>) value;
        QueryHelper.validateRegexCondition(commandMap);
        List<String> operators = new ArrayList<>();
        for (String opKey : commandMap.keySet()) {
            if (!"$options".equals(opKey)) {
                operators.add(opKey);
            }
        }

        if (operators.isEmpty()) {
            // e.g. {field: {$options: "i"}} alone - the interpreter's iterator loop would then
            // pick "$options" itself as commandKey (its while-skip only triggers if there IS a
            // next() after it), landing on the "$options: break;" -> "return true" fallthrough.
            return doc -> true;
        }

        boolean allHandCompiled = true;
        for (String op : operators) {
            if (!HAND_COMPILED_OPS.contains(op)) {
                allHandCompiled = false;
                break;
            }
        }

        if (!allHandCompiled) {
            // Rare/exotic operator(s) on this field (geo*, bits*, $text, $jsonSchema, $where,
            // $comment, or an unknown-but-KNOWN_OPERATORS entry) - delegate the WHOLE field
            // condition to the interpreter's own field-level method. This is byte-for-byte
            // identical behavior by construction, including its own multi-operator splitting.
            return doc -> QueryHelper.matchesFieldCondition(key, query, doc, ctx.collationMap);
        }

        if (operators.size() == 1) {
            return compileSingleOp(key, operators.get(0), commandMap, ctx);
        }

        // KNOWN-DIVERGENCE: for a field with MULTIPLE operators (e.g. {a: {$gt:1, $lt:5}}), the
        // interpreter re-enters the top-level matchesQuery loop (via a synthetic 1-key sub-query)
        // for EACH operator - which means the "map field query / array index query" pre-pass at
        // the top of matchesQueryInterpreted also re-runs for each operator, using the SAME
        // top-level document field. That pre-pass can only ever succeed if the document field is
        // itself a Map/List whose keys/indices happen to collide with operator names like "$gt"
        // (impossible for ordinary BSON documents - "$"-prefixed field names are not valid Mongo
        // field names). We do not replicate that re-entrant pre-pass here; multi-operator fields
        // go straight to hand-compiled per-operator evaluation, ANDed together. This only differs
        // from the interpreter for the deliberately pathological case of a document field literally
        // containing "$"-prefixed keys/values that would coincidentally satisfy that pre-pass.
        List<Node> opNodes = new ArrayList<>(operators.size());
        for (String op : operators) {
            opNodes.add(compileSingleOp(key, op, commandMap, ctx));
        }
        return doc -> {
            for (Node n : opNodes) {
                if (!n.test(doc)) {
                    return false;
                }
            }
            return true;
        };
    }

    // ---- checkValue resolution (mirrors matchesFieldCondition lines ~450-522) ----
    @SuppressWarnings("unchecked")
    private static Object resolveOperatorCheckValue(String[] pth, Map<String, Object> toCheck) {
        Object checkValue;

        if (pth.length >= 2 && toCheck.get(pth[0]) instanceof Map) {
            Map<String, Object> mapField = (Map<String, Object>) toCheck.get(pth[0]);
            if (pth.length == 2 && mapField.containsKey(pth[1])) {
                return mapField.get(pth[1]);
            }
            checkValue = toCheck;
        } else {
            checkValue = toCheck;
        }

        for (String p : pth) {
            if (checkValue == null) {
                break;
            }
            if (checkValue instanceof Map) {
                checkValue = ((Map<String, Object>) checkValue).get(p);
            } else if (checkValue instanceof List) {
                try {
                    int idx = Integer.parseInt(p);
                    checkValue = ((List<Object>) checkValue).get(idx);
                } catch (Exception e) {
                    List<Object> lst = new ArrayList<>();
                    for (Object o : (List<Object>) checkValue) {
                        if (o instanceof Map) {
                            lst.add(((Map<String, Object>) o).get(p));
                        }
                    }
                    checkValue = lst;
                }
            }
            // else: neither Map nor List - checkValue is left unchanged for remaining path
            // segments, matching the interpreter (a quirk, not "fixed" here).
        }

        return checkValue;
    }

    private static Object resolveCheckValue(String key, String[] path, Map<String, Object> doc) {
        if (path == null) {
            return doc.get(key);
        }
        return resolveOperatorCheckValue(path, doc);
    }

    @SuppressWarnings("unchecked")
    private static Node compileSingleOp(String key, String op, Map<String, Object> commandMap, Ctx ctx) {
        Object operand = commandMap.get(op);
        String[] path = key.contains(".") ? key.split("\\.") : null;
        Collator coll = ctx.collChecked;

        switch (op) {
            case "$eq": {
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (checkValue == null && operand == null) {
                        return true;
                    }
                    if (checkValue == null || operand == null) {
                        return false;
                    }
                    if (checkValue instanceof List) {
                        for (Object v : (List<Object>) checkValue) {
                            if (QueryHelper.compareValues(v, operand, coll)) {
                                return true;
                            }
                        }
                        return false;
                    }
                    return QueryHelper.compareValues(checkValue, operand, coll);
                };
            }

            case "$ne": {
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (checkValue instanceof List) {
                        for (Object v : (List<Object>) checkValue) {
                            if (QueryHelper.compareValues(v, operand, coll)) {
                                return false;
                            }
                        }
                        return true;
                    }
                    if (checkValue == null && operand == null) {
                        return false;
                    }
                    return !QueryHelper.compareValues(checkValue, operand, coll);
                };
            }

            case "$lte":
            case "$lt": {
                int offset = "$lt".equals(op) ? -1 : 0;
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    List<Object> lst;
                    if (checkValue instanceof List) {
                        lst = (List<Object>) checkValue;
                    } else if (checkValue != null) {
                        lst = List.of(checkValue);
                    } else {
                        return false;
                    }
                    for (Object cv : lst) {
                        if (cv == null) {
                            continue;
                        }
                        if (QueryHelper.compareLessThan(cv, operand, offset, coll)) {
                            return true;
                        }
                    }
                    return false;
                };
            }

            case "$gte":
            case "$gt": {
                int offset = "$gt".equals(op) ? 1 : 0;
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    List<Object> lst;
                    if (checkValue instanceof List) {
                        lst = (List<Object>) checkValue;
                    } else if (checkValue != null) {
                        lst = List.of(checkValue);
                    } else {
                        return false;
                    }
                    for (Object cv : lst) {
                        if (cv == null) {
                            continue;
                        }
                        if (QueryHelper.compareGreaterThan(cv, operand, offset, coll)) {
                            return true;
                        }
                    }
                    return false;
                };
            }

            case "$mod": {
                List<?> arr = (List<?>) operand;
                int div = ((Number) arr.get(0)).intValue();
                int rem = ((Number) arr.get(1)).intValue();
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    // Array-valued fields match per element, like the sibling comparison operators;
                    // the old code cast straight to Number and threw a ClassCastException (#251).
                    if (checkValue instanceof List) {
                        for (Object element : (List<?>) checkValue) {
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
                };
            }

            case "$exists": {
                boolean expectExists = Boolean.TRUE.equals(operand) || "true".equals(operand) || Integer.valueOf(1).equals(operand);
                boolean dotted = key.contains(".");
                String camelCase = dotted ? null : QueryHelper.convertSnakeToCamelCase(key);
                String snakeCase = dotted ? null : QueryHelper.convertCamelToSnakeCase(key);
                return doc -> {
                    boolean exists;
                    if (dotted) {
                        QueryHelper.LookupResult lookup = QueryHelper.resolveValuesForPath(doc, path, 0);
                        exists = lookup.pathExists;
                    } else {
                        exists = QueryHelper.fieldExists(doc, key);
                        if (!exists && key.contains("_")) {
                            exists = QueryHelper.fieldExists(doc, camelCase);
                        }
                        if (!exists && !key.contains("_")) {
                            exists = QueryHelper.fieldExists(doc, snakeCase);
                        }
                    }
                    return expectExists ? exists : !exists;
                };
            }

            case "$nin": {
                List<?> ninList = QueryHelper.asValueList(operand);
                List<Pattern> ninPatterns = QueryHelper.regexElements(ninList);
                Set<Object> ninSet = new HashSet<>(ninList.size());
                for (Object v : ninList) {
                    // #342: integral wrappers are lifted to Long on BOTH sides of the set
                    // lookup, or an Integer operand never matches a stored Long (and the
                    // compiled path silently diverges from the interpreted $nin, which goes
                    // through compareValues). #344: exactly-integral Doubles are lifted too,
                    // so [2] finds a stored 2.0 - a HashSet has no comparator to lean on.
                    ninSet.add(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(v)));
                }
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (QueryHelper.anyRegexMatches(ninPatterns, checkValue)) {
                        return false;
                    }
                    boolean found;
                    if (coll != null) {
                        found = false;
                        for (Object v : ninList) {
                            Object normalized = QueryHelper.normalizeId(v);
                            if (checkValue instanceof List) {
                                for (Object element : (List<Object>) checkValue) {
                                    if (QueryHelper.compareValues(element, normalized, coll)) {
                                        found = true;
                                        break;
                                    }
                                }
                            } else if (QueryHelper.compareValues(checkValue, normalized, coll)) {
                                found = true;
                            }
                            if (found) break;
                        }
                    } else if (checkValue instanceof List) {
                        found = false;
                        for (Object element : (List<Object>) checkValue) {
                            if (ninSet.contains(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(element)))) {
                                found = true;
                                break;
                            }
                        }
                    } else {
                        found = ninSet.contains(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(checkValue)));
                    }
                    return !found;
                };
            }

            case "$in": {
                List<?> inList = QueryHelper.asValueList(operand);
                List<Pattern> inPatterns = QueryHelper.regexElements(inList);
                Set<Object> inSet = new HashSet<>(inList.size());
                for (Object v : inList) {
                    // #342/#344: same numeric normalization as $nin above.
                    inSet.add(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(v)));
                }
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (QueryHelper.anyRegexMatches(inPatterns, checkValue)) {
                        return true;
                    }
                    if (coll != null) {
                        for (Object v : inList) {
                            Object normalized = QueryHelper.normalizeId(v);
                            if (checkValue instanceof List) {
                                for (Object element : (List<Object>) checkValue) {
                                    if (QueryHelper.compareValues(element, normalized, coll)) {
                                        return true;
                                    }
                                }
                            } else if (QueryHelper.compareValues(checkValue, normalized, coll)) {
                                return true;
                            }
                        }
                        return false;
                    }
                    if (checkValue instanceof List) {
                        for (Object element : (List<Object>) checkValue) {
                            if (inSet.contains(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(element)))) {
                                return true;
                            }
                        }
                        return false;
                    }
                    return inSet.contains(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(checkValue)));
                };
            }

            case "$expr": {
                // Field-level $expr assumes the operand is ALREADY a parsed Expr instance (the
                // interpreter casts directly, no Expr.parse call) - preserved as-is.
                if (ctx.collUnchecked != null) {
                    Object spec = operand instanceof Expr e ? e.toQueryObject() : operand;
                    return doc -> {
                        Object ev = QueryHelper.evaluateExprWithCollation(spec, doc, ctx.collUnchecked);
                        return ev != null && (ev.equals(Boolean.TRUE) || ev.equals(1) || ev.equals("true"));
                    };
                }
                Expr e = (Expr) operand;
                return doc -> {
                    Object ev = e.evaluate(doc);
                    return ev != null && (ev.equals(Boolean.TRUE) || ev.equals(1) || ev.equals("true"));
                };
            }

            case "$not": {
                Map<String, Object> notInner = operand instanceof Pattern ? Doc.of("$regex", operand) : (Map<String, Object>) operand;
                CompiledQuery notCompiled = compile(Doc.of(key, notInner), ctx.collationMap);
                return doc -> !notCompiled.matches(doc);
            }

            case "$regex":
            case "$regularExpression": {
                // buildRegexPattern itself reads $options straight out of commandMap for the
                // $regularExpression map form; the interpreter's own base-flags computation (from
                // commandMap's $options, for the plain $regex string form) happens one level up in
                // matchesFieldCondition and is passed in as baseFlags - replicate that here.
                int opts = QueryHelper.regexOptionFlags(commandMap);
                Pattern pattern = QueryHelper.buildRegexPattern(commandMap, opts);
                return doc -> {
                    Object valtoCheck = resolveRegexCheckValue(key, path, doc);
                    if (valtoCheck == null || pattern == null) {
                        return false;
                    }
                    return QueryHelper.regexMatches(pattern, valtoCheck);
                };
            }

            case "$type": {
                // MongoDB also accepts an array of types ("match if the field is any of these"),
                // which previously fell into the null-type branch and never matched (#251).
                List<de.caluga.morphium.MongoType> types = new ArrayList<>();
                if (operand instanceof List) {
                    for (Object t : (List<?>) operand) {
                        if (t instanceof Number) {
                            types.add(de.caluga.morphium.MongoType.findByValue(((Number) t).intValue()));
                        } else if (t instanceof String) {
                            types.add(de.caluga.morphium.MongoType.findByTxt((String) t));
                        }
                    }
                } else if (operand instanceof Number) {
                    types.add(de.caluga.morphium.MongoType.findByValue(((Number) operand).intValue()));
                } else if (operand instanceof String) {
                    types.add(de.caluga.morphium.MongoType.findByTxt((String) operand));
                }
                return doc -> {
                    if (types.isEmpty()) {
                        return false;
                    }
                    Object checkValue = resolveCheckValue(key, path, doc);
                    List<Object> elements = new ArrayList<>();
                    if (checkValue instanceof List) {
                        elements.addAll((List<Object>) checkValue);
                    } else {
                        elements.add(checkValue);
                    }
                    for (Object o : elements) {
                        for (de.caluga.morphium.MongoType t : types) {
                            if (t != null && QueryHelper.matchesType(o, t)) {
                                return true;
                            }
                        }
                    }
                    return false;
                };
            }

            case "$all": {
                List<?> queryValues = (operand instanceof List) ? (List<?>) operand : null;
                return doc -> {
                    if (queryValues == null) {
                        return false;
                    }
                    // $all with an empty array never matches in MongoDB (#251).
                    if (queryValues.isEmpty()) {
                        return false;
                    }
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (checkValue == null || !(checkValue instanceof List)) {
                        return false;
                    }
                    List<Object> checkList = (List<Object>) checkValue;
                    // #342/#344: same canonicalization as the $in/$nin sets above, so $all and $in
                    // cannot disagree on a stored [2L] or [2.0] probed with the literal 2.
                    Set<Object> checkSet = new HashSet<>(checkList.size());
                    for (Object element : checkList) {
                        checkSet.add(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(element)));
                    }
                    for (Object o : queryValues) {
                        // {$all: [{$elemMatch: {...}}]}: each entry is a sub-query evaluated against
                        // the array's elements, not a literal value looked up by equality (#251).
                        if (o instanceof Map && ((Map<?, ?>) o).size() == 1
                                && ((Map<?, ?>) o).get("$elemMatch") instanceof Map) {
                            Map<String, Object> criteria = (Map<String, Object>) ((Map<?, ?>) o).get("$elemMatch");
                            boolean anyMatch = false;
                            for (Object element : checkList) {
                                Map<String, Object> asDoc = element instanceof Map
                                    ? (Map<String, Object>) element : Doc.of("value", element);
                                if (QueryHelper.matchesQueryInterpreted(criteria, asDoc, null)
                                        || QueryHelper.matchesQueryInterpreted(Doc.of("value", criteria), asDoc, null)) {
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
                            if (!QueryHelper.anyRegexMatches(QueryHelper.regexElements(List.of(o)), checkList)) {
                                return false;
                            }
                            continue;
                        }
                        if (!checkSet.contains(QueryHelper.normalizeNumeric(QueryHelper.normalizeId(o)))) {
                            return false;
                        }
                    }
                    return true;
                };
            }

            case "$size": {
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (checkValue == null) {
                        // A missing field is not an empty array - it never matches $size (#251).
                        return false;
                    }
                    if (!(checkValue instanceof List)) {
                        return false;
                    }
                    return operand.equals(((List<?>) checkValue).size());
                };
            }

            case "$elemMatch": {
                if (!(operand instanceof Map)) {
                    return doc -> false;
                }
                Map<String, Object> queryMap = (Map<String, Object>) operand;
                // The interpreter tries BOTH interpretations with null collation regardless of
                // the outer collation - preserved exactly.
                CompiledQuery direct = compile(queryMap, null);
                CompiledQuery wrapped = compile(Doc.of("value", queryMap), null);
                return doc -> {
                    Object checkValue = resolveCheckValue(key, path, doc);
                    if (checkValue == null || !(checkValue instanceof List)) {
                        return false;
                    }
                    for (Object o : (List<Object>) checkValue) {
                        Map<String, Object> el = (o instanceof Map) ? (Map<String, Object>) o : Doc.of("value", o);
                        if (direct.matches(el) || wrapped.matches(el)) {
                            return true;
                        }
                    }
                    return false;
                };
            }

            default:
                throw new IllegalStateException("unreachable: " + op);
        }
    }

    /** Mirrors matchesFieldCondition's own (simpler, Map-only) dotted-path walk used by $regex. */
    @SuppressWarnings("unchecked")
    private static Object resolveRegexCheckValue(String key, String[] path, Map<String, Object> doc) {
        if (path == null) {
            return doc.get(key);
        }
        Object val = doc;
        Object result = null;
        for (int i = 0; i < path.length; i++) {
            if (!(val instanceof Map)) {
                return null;
            }
            Object candidate = ((Map<String, Object>) val).get(path[i]);
            if (candidate == null) {
                return null;
            }
            if (!(candidate instanceof Map) && i < path.length - 1) {
                return null;
            } else if (i < path.length - 1) {
                val = candidate;
            }
            if (i == path.length - 1) {
                result = candidate;
            }
        }
        return result;
    }

    // ------------------------------------------------------------------
    // Implicit / literal equality (matchesFieldCondition else-branch, ~lines 1193-1282)
    // ------------------------------------------------------------------
    @SuppressWarnings("unchecked")
    private static Node compileEqLiteral(String key, Map<String, Object> query, Ctx ctx) {
        Object expected = query.get(key);

        if (key.contains(".")) {
            String[] path = key.split("\\.");
            Collator coll = ctx.collChecked; // dotted branch DOES check collation.isEmpty()
            return doc -> {
                QueryHelper.LookupResult lookup = QueryHelper.resolveValuesForPath(doc, path, 0);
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
                for (Object candidate : lookup.values) {
                    if (candidate instanceof List) {
                        if (expected instanceof List
                                && QueryHelper.listEquals((List<?>) candidate, (List<?>) expected, coll)) {
                            return true;
                        }
                        for (Object element : (List<Object>) candidate) {
                            if (QueryHelper.compareValues(element, expected, coll)) {
                                return true;
                            }
                        }
                        continue;
                    }
                    if (QueryHelper.compareValues(candidate, expected, coll)) {
                        return true;
                    }
                }
                return false;
            };
        }

        // KNOWN-DIVERGENCE(interpreter quirk, preserved not fixed): these two non-dotted branches
        // check `collation != null` WITHOUT the `!collation.isEmpty()` guard the other branches
        // use, so a non-null-but-EMPTY collation map still resolves a real (ROOT-locale) Collator
        // here while it resolves to "no collation" everywhere else in matchesFieldCondition.
        Collator collUnchecked = ctx.collUnchecked;
        Map<String, Object> collationMap = ctx.collationMap;
        // the text an id is compared with is the same for every document of the scan: built once (MOR-127: a find by _id is a scan, and since the stored _id is a
        // MorphiumId its text costs more than that of the ObjectId the mapper used to hand to this driver)
        String expectedIdText = expected instanceof MorphiumId || expected instanceof ObjectId || expected instanceof String ? expected.toString() : null;

        return doc -> {
            Object docValue = doc.get(key);

            if (docValue == null && expected == null) {
                return true;
            }
            if (docValue == null) {
                return false;
            }

            if (docValue instanceof MorphiumId || docValue instanceof ObjectId) {
                if (expected == null) {
                    return false;
                }
                return docValue.toString().equals(expectedIdText != null ? expectedIdText : expected.toString());
            }

            if (docValue instanceof List) {
                List<?> lst = (List<?>) docValue;
                if (collationMap != null && expected instanceof String) {
                    if (collUnchecked != null) {
                        for (Object v2 : lst) {
                            if (v2 instanceof String && collUnchecked.equals((String) v2, (String) expected)) {
                                return true;
                            }
                        }
                        return false;
                    }
                }
                if (expected instanceof List
                        && QueryHelper.listEquals(lst, (List<?>) expected, collUnchecked)) {
                    return true;
                }
                if (lst.contains(expected)) {
                    return true;
                }
                // #342: contains() is equals-based - integral wrappers compare numerically,
                // mirroring the interpreted matcher's multikey branch. #344: Double too.
                // MOR-137/143: byte[] content and BigDecimal exact value via valueEquals.
                for (Object element : lst) {
                    if (QueryHelper.valueEquals(element, expected)) {
                        return true;
                    }
                }
                return false;
            }

            if (collationMap != null && docValue instanceof String && expected instanceof String) {
                if (collUnchecked != null) {
                    return collUnchecked.equals((String) docValue, (String) expected);
                }
            }

            // #342/#344: equals() alone misses cross-wrapper numeric matches - mirroring the
            // interpreted matcher's direct-equality path (MOR-137/143 include byte[] and BigDecimal).
            return QueryHelper.valueEquals(docValue, expected);
        };
    }
}
