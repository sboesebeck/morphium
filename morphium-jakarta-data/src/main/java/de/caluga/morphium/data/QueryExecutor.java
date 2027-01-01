package de.caluga.morphium.data;

import de.caluga.morphium.FilterExpression;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.StoredForms;
import de.caluga.morphium.data.QueryDescriptor.*;


import java.lang.reflect.Field;
import java.util.*;
import java.util.regex.Pattern;

/**
 * Executes a {@link QueryDescriptor} against a Morphium instance at runtime.
 * <p>
 * This is the runtime counterpart of {@link MethodNameParser}: {@link QueryMethodBridge} parses
 * the method name into a {@link QueryDescriptor} once (cached there) and calls {@link #execute}
 * for every invocation. {@link #execute} builds a Morphium {@link Query} from the descriptor's
 * conditions and sort order, resolving Java field names to MongoDB field names via
 * {@code morphium.getARHelper().getMongoFieldName()}, and — for single-result return types —
 * delegates result-cardinality checks to {@link QueryResultHelper}. This mirrors what
 * {@link JdqlMethodBridge} does for {@code @Query} methods and what {@link FindMethodBridge}
 * does for {@code @Find} methods.
 */
public final class QueryExecutor {

    private QueryExecutor() {}

    /**
     * Executes the given query descriptor and returns the result.
     *
     * @param descriptor the parsed query
     * @param args       the method arguments
     * @param repo       the repository instance (provides Morphium + metadata)
     * @return the query result (List, single entity, long, boolean, or Stream)
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static Object execute(QueryDescriptor descriptor,
                                 Object[] args,
                                 AbstractMorphiumRepository<?, ?> repo) {
        Morphium morphium = repo.getMorphium();
        Class entityClass = repo.getMetadata().entityClass();
        Query query = morphium.createQueryFor(entityClass);

        // Apply conditions
        applyConditions(query, descriptor, args, morphium, entityClass);

        // Apply sorting
        if (descriptor.orderBy() != null && !descriptor.orderBy().isEmpty()) {
            applySorting(query, descriptor.orderBy(), morphium, entityClass);
        }

        // findFirstBy... / findFirst3By...
        if (descriptor.limit() > 0) {
            query.limit(descriptor.limit());
        }

        // Execute based on prefix
        return switch (descriptor.prefix()) {
            case FIND -> switch (descriptor.returnType()) {
                // findFirstBy...: the first match, more matches are no error
                case SINGLE -> descriptor.limit() > 0 ? QueryResultHelper.requireFirst(query) : QueryResultHelper.requireSingle(query);
                case OPTIONAL -> descriptor.limit() > 0 ? QueryResultHelper.optionalFirst(query) : QueryResultHelper.optionalSingle(query);
                case STREAM -> query.stream();
                default -> query.asList();
            };
            case COUNT -> query.countAll();
            case EXISTS -> query.countAll() > 0;
            // Uses bulk deleteMany — does NOT fire @PreRemove/@PostRemove lifecycle
            // callbacks. This is intentional for performance (avoids loading all entities
            // into memory). Entities requiring lifecycle hooks should use Morphium.delete()
            // directly instead of derived deleteBy* methods.
            //
            // The returned count is read from the "n" key of the MongoDB delete-command
            // result map (matches wire-protocol convention; see InMemoryDriver.delete() and
            // AliasesTest, which read the analogous store-result the same way). If for any
            // reason the driver's result map does not contain a numeric "n" entry, we fall
            // back to a pre-delete countAll(); in that fallback path there is a narrow
            // concurrency window between the count and the actual delete where concurrent
            // inserts/deletes on the same query could make the returned number slightly
            // inaccurate.
            case DELETE -> {
                long preCount = query.countAll();
                Map<String, Object> deleteResult = query.delete();
                Object n = deleteResult == null ? null : deleteResult.get("n");
                yield (n instanceof Number) ? ((Number) n).longValue() : preCount;
            }
        };
    }

    // Visible for testing — called directly by QueryExecutorAliasTest
    @SuppressWarnings({"unchecked", "rawtypes"})
    static void applyConditions(Query query,
                                QueryDescriptor descriptor,
                                Object[] args,
                                Morphium morphium,
                                Class entityClass) {
        boolean isOr = descriptor.combinator() == Combinator.OR;

        if (isOr && descriptor.conditions().size() > 1) {
            // Build OR query using Morphium's or() mechanism
            List<Query> orQueries = new ArrayList<>();
            for (Condition cond : descriptor.conditions()) {
                Query sub = morphium.createQueryFor(entityClass);
                applyCondition(sub, cond, args, morphium, entityClass);
                orQueries.add(sub);
            }
            OrFilter.add(query, orQueries);
        } else {
            for (Condition cond : descriptor.conditions()) {
                applyCondition(query, cond, args, morphium, entityClass);
            }
        }
    }

    // Visible for testing — called indirectly via applyConditions
    @SuppressWarnings({"unchecked", "rawtypes"})
    static void applyCondition(Query query,
                               Condition cond,
                               Object[] args,
                               Morphium morphium,
                               Class entityClass) {
        PropertyResolver.Property property = new PropertyResolver(morphium.getARHelper(), entityClass).property(cond.field());
        // the values as the caller gave them: an enum or a custom mapped value of a list or map has more than one stored form
        Object[] given = args;
        args = marshallEnums(args, cond, morphium, property.leaf());
        args = convertIds(args, cond, morphium, property.leaf());

        if (property.storedPaths().size() > 1) {
            addAliasCondition(query, property, cond, args, given, morphium, entityClass);
        } else {
            // No aliases — build raw condition and add as FilterExpression.
            // Uses the same buildRawCondition() as the alias path, keeping
            // operator handling in a single place.
            addRawConditionToQuery(query, buildRawCondition(property.storedPaths().get(0), property.storedPaths().get(0), cond, args, given, morphium, entityClass));
        }
    }

    /** the equality of {@code property} with {@code value}, under its current stored name only: a {@code @Find} or {@code @Delete} parameter (MOR-236) */
    @SuppressWarnings("rawtypes")
    static void applyEquals(Query query, PropertyResolver.Property property, Object value, Morphium morphium, Class<?> entityClass) {
        Condition cond = new Condition(property.path(), Operator.EQ, 0);
        Object[] given = {value};
        Object[] args = convertIds(marshallEnums(given, cond, morphium, property.leaf()), cond, morphium, property.leaf());
        String stored = property.storedPaths().get(0);
        addRawConditionToQuery(query, buildRawCondition(stored, stored, cond, args, given, morphium, entityClass));
    }

    /**
     * The condition on a field with {@code @Aliases}, over the current mongo name and all aliases. A document holds the value under one of the names, the others are missing there, so
     * a condition that a missing field satisfies ({@code IsNull}, equals null, a negated value) has to hold for EVERY name ({@code $and}): with {@code $or} it would be true for almost
     * every document, and a {@code deleteBy} would remove them all. A condition that a missing field does not satisfy holds if ONE name satisfies it ({@code $or}).
     */
    @SuppressWarnings("rawtypes")
    private static void addAliasCondition(Query query, PropertyResolver.Property property, Condition cond, Object[] args, Object[] given, Morphium morphium, Class<?> type) {
        // "not in [a, null]" is "not a under any name, and not null under one of them"
        if (cond.operator() == Operator.NIN && !cond.ignoreCase() && containsNull(args[cond.paramIndex()])) {
            Object[] rest = withoutNulls(args, cond.paramIndex());
            addAliasBranches(query, "$and", property, cond, rest, withoutNulls(given, cond.paramIndex()), morphium, type);
            addAliasBranches(query, "$or", property, new Condition(cond.field(), Operator.IS_NOT_NULL, -1), args, given, morphium, type);
            return;
        }

        addAliasBranches(query, everyName(cond, args) ? "$and" : "$or", property, cond, args, given, morphium, type);
    }

    @SuppressWarnings("rawtypes")
    private static void addAliasBranches(Query query, String combinator, PropertyResolver.Property property, Condition cond, Object[] args, Object[] given, Morphium morphium,
                                         Class<?> type) {
        List<Map<String, Object>> branches = new ArrayList<>();

        for (String name : property.storedPaths()) {
            branches.add(buildRawCondition(name, property.storedPaths().get(0), cond, args, given, morphium, type));
        }

        FilterExpression fe = new FilterExpression();
        fe.setField(combinator);
        fe.setValue(branches);
        query.addChild(fe);
    }

    /** whether the condition has to hold under every name: it is a negation of a value, or a missing field satisfies it */
    private static boolean everyName(Condition cond, Object[] args) {
        Object first = cond.paramIndex() >= 0 && cond.paramIndex() < args.length ? args[cond.paramIndex()] : null;

        return switch (cond.operator()) {
            case NIN, NOT_CONTAINS, IS_NOT_EMPTY, IS_NULL -> true;
            case NE -> first != null;
            case EQ -> first == null;
            case IN -> !cond.ignoreCase() && containsNull(first);
            // with IgnoreCase a range compares $toLower of the field, which is "" for a missing one
            case LT -> cond.ignoreCase() && first != null && !text(first).isEmpty();
            case LTE -> first == null || cond.ignoreCase();
            case GT -> false;
            case GTE -> first == null || cond.ignoreCase() && text(first).isEmpty();
            case BETWEEN -> cond.ignoreCase() && first != null ? text(first).isEmpty() : first == null && args[cond.paramIndex2()] == null;
            default -> false;
        };
    }

    private static boolean containsNull(Object value) {
        return value instanceof Collection<?> collection && collection.stream().anyMatch(Objects::isNull);
    }

    private static Object[] withoutNulls(Object[] args, int index) {
        Object[] copy = args.clone();

        if (copy[index] instanceof Collection<?> collection) {
            copy[index] = collection.stream().filter(Objects::nonNull).toList();
        }

        return copy;
    }

    /**
     * Converts a raw condition map (from {@link #buildRawCondition}) to
     * {@link FilterExpression}s and adds them to the query.
     */
    @SuppressWarnings("rawtypes")
    private static void addRawConditionToQuery(Query query, Map<String, Object> rawCondition) {
        for (Map.Entry<String, Object> entry : rawCondition.entrySet()) {
            FilterExpression fe = new FilterExpression();
            fe.setField(entry.getKey());
            fe.setValue(entry.getValue());
            query.addChild(fe);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static void applySorting(Query query,
                             List<OrderSpec> orderSpecs,
                             Morphium morphium,
                             Class entityClass) {
        PropertyResolver resolver = new PropertyResolver(morphium.getARHelper(), entityClass);
        SortPlan.apply(query, SortPlan.fromOrderSpecs(orderSpecs), property -> resolver.property(property).storedPaths().get(0));
    }

    @SuppressWarnings("unchecked")
    static String resolveMongoField(Morphium morphium,
                                             Class entityClass,
                                             String javaFieldName) {
        try {
            return morphium.getARHelper().getMongoFieldName(entityClass, javaFieldName);
        } catch (Exception e) {
            return javaFieldName;
        }
    }

    /**
     * Builds a raw MongoDB query condition map for the given field name and operator.
     * Intended for internal use by alias handling, where this map is wrapped in a
     * {@link FilterExpression} and attached to the main query via {@code query.addChild()}.
     * <p>
     * Comparison operators (EQ, NE, GT, GTE, LT, LTE, IN, NIN, IS_NULL, IS_NOT_NULL,
     * IS_TRUE, IS_FALSE) are null-safe. String-based operators (LIKE, STARTS_WITH,
     * ENDS_WITH, MATCHES, IGNORE_CASE) call {@code toString()} on the argument and
     * will throw {@link NullPointerException} if the argument is null.
     * <p>
     * <b>Comparison-operator arguments are run through {@link Morphium#getMapper()}'s
     * {@code marshallIfCustomMapped(Object)}</b> before they reach the filter map,
     * mirroring what {@link de.caluga.morphium.query.MongoFieldImpl#checkValue} does for
     * the {@code query.f(...)} API. Without this, a comparison against a field of a
     * custom-mapped type (e.g. {@code Instant} with {@code useBsonDateForJavaTime}
     * enabled) built the way {@code @Query}(JDQL) methods do — via {@code f(...)}, see
     * {@link JdqlMethodBridge#applyCondition} — matched correctly, while the equivalent
     * derived method ({@code findBy}/{@code countBy}/{@code existsBy}/{@code deleteBy})
     * silently returned zero matches: the argument reached {@code BsonEncoder} unmapped
     * and was encoded in Morphium's legacy per-type format regardless of the flag, a
     * different BSON type than the native date the flag wrote to disk. {@code IN}/{@code
     * NIN} map every element individually, since {@code marshallIfCustomMapped} only
     * matches a value whose own class is registered as a custom mapper — a
     * {@code Collection} itself never is.
     */
    private static Map<String, Object> buildRawCondition(String fieldName,
                                                          String typedPath,
                                                          Condition cond,
                                                          Object[] args,
                                                          Object[] given,
                                                          Morphium morphium,
                                                          Class<?> type) {
        Map<String, Object> result = new LinkedHashMap<>();

        if (cond.ignoreCase() && buildIgnoreCaseCondition(fieldName, cond, args, result)) {
            return result;
        }

        switch (cond.operator()) {
            // MOR-125: a member of a list or map is stored in another form than a field, a condition asks for all of them
            case EQ, NE -> result.put(fieldName, equality(morphium, type, typedPath, cond.operator() == Operator.NE, args[cond.paramIndex()], given[cond.paramIndex()]));
            case GT -> {
                var range = rangeCondition(morphium, type, typedPath, fieldName, "$gt", args[cond.paramIndex()], given[cond.paramIndex()]);
                result.put(range.key(), range.value());
            }
            case GTE -> {
                var range = rangeCondition(morphium, type, typedPath, fieldName, "$gte", args[cond.paramIndex()], given[cond.paramIndex()]);
                result.put(range.key(), range.value());
            }
            case LT -> {
                var range = rangeCondition(morphium, type, typedPath, fieldName, "$lt", args[cond.paramIndex()], given[cond.paramIndex()]);
                result.put(range.key(), range.value());
            }
            case LTE -> {
                var range = rangeCondition(morphium, type, typedPath, fieldName, "$lte", args[cond.paramIndex()], given[cond.paramIndex()]);
                result.put(range.key(), range.value());
            }
            case BETWEEN -> {
                var from = rangeCondition(morphium, type, typedPath, fieldName, "$gte", args[cond.paramIndex()], given[cond.paramIndex()]);
                var to = rangeCondition(morphium, type, typedPath, fieldName, "$lte", args[cond.paramIndex2()], given[cond.paramIndex2()]);

                if (from.isLogical() || to.isLogical()) {
                    // MOR-270: each bound asks for both stored forms on its own
                    result.put("$and", List.of(Map.of(from.key(), from.value()), Map.of(to.key(), to.value())));
                } else {
                    Map<String, Object> range = new LinkedHashMap<>();
                    range.put("$gte", from.operand());
                    range.put("$lte", to.operand());
                    result.put(fieldName, range);
                }
            }
            case IN -> result.put(fieldName, nullSafeOp("$in", mapCollection(morphium, type, typedPath, true, args[cond.paramIndex()], given[cond.paramIndex()])));
            case NIN -> result.put(fieldName, nullSafeOp("$nin", mapCollection(morphium, type, typedPath, false, args[cond.paramIndex()], given[cond.paramIndex()])));
            case LIKE -> {
                String regex = likeToRegex(args[cond.paramIndex()].toString());
                result.put(fieldName, Map.of("$regex", regex));
            }
            case STARTS_WITH -> result.put(fieldName, Map.of("$regex", "^" + Pattern.quote(args[cond.paramIndex()].toString())));
            case ENDS_WITH -> result.put(fieldName, Map.of("$regex", Pattern.quote(args[cond.paramIndex()].toString()) + "$"));
            case CONTAINS -> result.put(fieldName, Map.of("$regex", Pattern.quote(args[cond.paramIndex()].toString())));
            case NOT_CONTAINS -> result.put(fieldName, Map.of("$not", Map.of("$regex", Pattern.quote(args[cond.paramIndex()].toString()))));
            case MATCHES -> result.put(fieldName, Map.of("$regex", args[cond.paramIndex()].toString()));
            case IGNORE_CASE -> {
                Map<String, Object> regex = new LinkedHashMap<>();
                regex.put("$regex", "^" + Pattern.quote(args[cond.paramIndex()].toString()) + "$");
                regex.put("$options", "i");
                result.put(fieldName, regex);
            }
            case IS_NULL -> result.put(fieldName, null);
            case IS_NOT_NULL -> result.put(fieldName, nullSafeOp("$ne", null));
            case IS_TRUE -> result.put(fieldName, true);
            case IS_FALSE -> result.put(fieldName, false);
            case IS_EMPTY -> result.put(fieldName, Map.of("$size", 0));
            case IS_NOT_EMPTY -> result.put("$nor", List.of(Map.of(fieldName, Map.of("$size", 0))));
            case SIZE -> result.put(fieldName, Map.of("$size", ((Number) args[cond.paramIndex()]).intValue()));
        }
        return result;
    }

    /**
     * The arguments of the condition with the enums in them as the field stores them: the name or the ordinal (MOR-093). The array of the caller is not changed.
     */
    private static Object[] marshallEnums(Object[] args, Condition cond, Morphium morphium, Field field) {
        if (field == null) {
            return args;
        }

        Object[] marshalled = args;

        for (int index : new int[] {cond.paramIndex(), cond.paramIndex2()}) {
            if (index >= 0 && index < args.length && args[index] != null) {
                Object value = morphium.getMapper().marshallEnumsIn(args[index], field);

                if (value != args[index]) {
                    if (marshalled == args) {
                        marshalled = args.clone();
                    }

                    marshalled[index] = value;
                }
            }
        }

        return marshalled;
    }

    /**
     * The arguments of the condition with an id in the type the field stores, as {@code Query.f(...)} does it (MOR-132): the String form of an id for a field declared as
     * {@code MorphiumId} becomes the id, a {@code MorphiumId} for a String field its String form; for {@code In} and {@code NotIn} every element of the collection. Without it the
     * String went to MongoDB as a String: {@code findByOwner(String)} found nothing and {@code deleteByOwnerNot(String)} matched every document. Applies to the equality, {@code In},
     * {@code NotIn} and the ranges, not to the text operators and not with {@code IgnoreCase}. The array of the caller is not changed.
     */
    private static Object[] convertIds(Object[] args, Condition cond, Morphium morphium, Field declared) {
        boolean applies = switch (cond.operator()) {
            case EQ, NE, GT, GTE, LT, LTE, BETWEEN, IN, NIN -> !cond.ignoreCase();
            default -> false;
        };
        Field field = applies ? declared : null;

        if (field == null) {
            return args;
        }

        Object[] converted = args;

        for (int index : new int[] {cond.paramIndex(), cond.paramIndex2()}) {
            if (index >= 0 && index < args.length && args[index] != null) {
                Object value = args[index];

                if (value instanceof Collection<?> collection && (cond.operator() == Operator.IN || cond.operator() == Operator.NIN)) {
                    List<Object> elements = new ArrayList<>(collection.size());

                    for (Object element : collection) {
                        elements.add(morphium.getMapper().convertIdValue(element, field));
                    }

                    value = elements;
                } else {
                    value = morphium.getMapper().convertIdValue(value, field);
                }

                if (value != args[index]) {
                    if (converted == args) {
                        converted = args.clone();
                    }

                    converted[index] = value;
                }
            }
        }

        return converted;
    }

    /**
     * The condition with the {@code IgnoreCase} modifier (MOR-092): a regular expression with the option {@code i} for the equality, the text operators, {@code In} and {@code NotIn} (an {@code $or}
     * or {@code $nor} of them), and for the ranges a comparison of the lower-cased values with {@code $expr}.
     *
     * @return false if the operator has nothing to ignore (a check for null, for example); the caller builds the plain condition
     */
    private static boolean buildIgnoreCaseCondition(String fieldName, Condition cond, Object[] args, Map<String, Object> result) {
        // a null has no case: the plain condition, which is null-safe, decides
        if ((cond.paramIndex() >= 0 && args[cond.paramIndex()] == null) || (cond.paramIndex2() >= 0 && args[cond.paramIndex2()] == null)) {
            return false;
        }

        switch (cond.operator()) {
            case EQ -> result.put(fieldName, caseInsensitive("^" + Pattern.quote(text(args[cond.paramIndex()])) + "$"));
            case NE -> result.put(fieldName, Map.of("$not", caseInsensitive("^" + Pattern.quote(text(args[cond.paramIndex()])) + "$")));
            case LIKE -> result.put(fieldName, caseInsensitive(likeToRegex(text(args[cond.paramIndex()]))));
            case STARTS_WITH -> result.put(fieldName, caseInsensitive("^" + Pattern.quote(text(args[cond.paramIndex()]))));
            case ENDS_WITH -> result.put(fieldName, caseInsensitive(Pattern.quote(text(args[cond.paramIndex()])) + "$"));
            case CONTAINS -> result.put(fieldName, caseInsensitive(Pattern.quote(text(args[cond.paramIndex()]))));
            case NOT_CONTAINS -> result.put(fieldName, Map.of("$not", caseInsensitive(Pattern.quote(text(args[cond.paramIndex()])))));
            case MATCHES -> result.put(fieldName, caseInsensitive(text(args[cond.paramIndex()])));
            case IN, NIN -> {
                List<Map<String, Object>> branches = new ArrayList<>();

                for (Object value : (Collection<?>) args[cond.paramIndex()]) {
                    branches.add(Map.of(fieldName, caseInsensitive("^" + Pattern.quote(text(value)) + "$")));
                }

                result.put(cond.operator() == Operator.IN ? "$or" : "$nor", branches);
            }
            case GT, GTE, LT, LTE -> result.put("$expr", Map.of(mongoComparison(cond.operator()), List.of(Map.of("$toLower", "$" + fieldName), text(args[cond.paramIndex()]).toLowerCase(Locale.ROOT))));
            case BETWEEN -> result.put("$expr", Map.of("$and", List.of(
                Map.of("$gte", List.of(Map.of("$toLower", "$" + fieldName), text(args[cond.paramIndex()]).toLowerCase(Locale.ROOT))),
                Map.of("$lte", List.of(Map.of("$toLower", "$" + fieldName), text(args[cond.paramIndex2()]).toLowerCase(Locale.ROOT))))));
            default -> {
                return false;
            }
        }

        return true;
    }

    private static Map<String, Object> caseInsensitive(String regex) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("$regex", regex);
        m.put("$options", "i");
        return m;
    }

    private static String text(Object value) {
        return String.valueOf(value);
    }

    private static String mongoComparison(Operator operator) {
        return switch (operator) {
            case GT -> "$gt";
            case GTE -> "$gte";
            case LT -> "$lt";
            default -> "$lte";
        };
    }

    /**
     * Creates a single-entry operator map that tolerates null values.
     * {@code Map.of()} throws NPE for null values; this does not.
     */
    private static Map<String, Object> nullSafeOp(String op, Object value) {
        Map<String, Object> map = new LinkedHashMap<>(1);
        map.put(op, value);
        return map;
    }

    /**
     * Routes a comparison-operator argument through {@code Morphium#getMapper()}'s
     * {@code marshallIfCustomMapped(Object)}, so a value of a custom-mapped type (e.g.
     * {@code Instant}) is stored in the same on-disk shape a {@code query.f(...)} filter
     * or {@code store()} would use. {@code null} is passed through unchanged, matching
     * {@code marshallIfCustomMapped}'s own null handling and every operator's null-safety
     * contract above.
     */
    private static Object mapValue(Morphium morphium, Object value) {
        // an enum is stored by its name; a plain equality is encoded that way later, but a value inside {$ne: ...}, {$in: [...]} or {$gt: ...} is not (MOR-090)
        if (value instanceof Enum<?> constant) {
            return constant.name();
        }

        return morphium.getMapper().marshallIfCustomMapped(value);
    }

    /** the value of {@code eq} and, with {@code negated}, {@code ne}: one stored form, or all of them as {@code $in}/{@code $nin} */
    private static Object equality(Morphium morphium, Class<?> type, String typedPath, boolean negated, Object value, Object given) {
        StoredForms.check(morphium, given, false);
        Object sent = mapValue(morphium, value);
        List<Object> forms = StoredForms.of(morphium, type, typedPath, given, sent);

        if (forms.isEmpty()) {
            return negated ? nullSafeOp("$ne", sent) : sent;
        }

        return nullSafeOp(negated ? "$nin" : "$in", new StoredForms(forms, negated ? null : sent));
    }

    /** the condition of {@code lt}, {@code lte}, {@code gt} and {@code gte}, with every stored form of a member of a list or map (MOR-270) */
    private static StoredForms.RangeCondition rangeCondition(Morphium morphium, Class<?> type, String typedPath, String fieldName, String operator, Object value,
                                                             Object given) {
        StoredForms.check(morphium, given, true);
        return StoredForms.range(morphium, type, typedPath, fieldName, operator, given, mapValue(morphium, value), false);
    }

    /**
     * Same mapping as {@link #mapValue}, applied to every element of an {@code IN}/{@code
     * NIN} argument individually, with every stored form of each. {@code marshallIfCustomMapped} only matches a value
     * whose own runtime class is registered as a custom mapper — a {@code Collection}
     * itself never is, so mapping the collection as a whole would be a no-op and leave
     * every element unmapped.
     */
    private static Object mapCollection(Morphium morphium, Class<?> type, String typedPath, boolean seeds, Object value, Object given) {
        if (!(value instanceof Collection<?> collection)) {
            return value;
        }
        Iterator<?> originals = given instanceof Collection<?> g ? g.iterator() : collection.iterator();
        List<Object> mapped = new ArrayList<>(collection.size());
        Object seed = null;
        boolean several = false;

        for (Object element : collection) {
            Object original = originals.next();
            StoredForms.check(morphium, original, false);
            Object sent = mapValue(morphium, element);
            List<Object> forms = StoredForms.of(morphium, type, typedPath, original, sent);

            if (forms.isEmpty()) {
                mapped.add(sent);
            } else {
                several = true;
                seed = sent;
                forms.stream().filter(form -> !mapped.contains(form)).forEach(mapped::add);
            }
        }

        return several ? new StoredForms(mapped, seeds && collection.size() == 1 ? seed : null) : mapped;
    }

    /**
     * Converts a SQL LIKE pattern to a regex, escaping regex metacharacters
     * while converting {@code %} to {@code .*} and {@code _} to {@code .}.
     */
    static String likeToRegex(String likePattern) {
        StringBuilder regex = new StringBuilder();
        StringBuilder literal = new StringBuilder();
        for (int i = 0; i < likePattern.length(); i++) {
            char c = likePattern.charAt(i);
            if (c == '%' || c == '_') {
                if (literal.length() > 0) {
                    regex.append(Pattern.quote(literal.toString()));
                    literal.setLength(0);
                }
                regex.append(c == '%' ? ".*" : ".");
            } else {
                literal.append(c);
            }
        }
        if (literal.length() > 0) {
            regex.append(Pattern.quote(literal.toString()));
        }
        return "^" + regex + "$";
    }
}
