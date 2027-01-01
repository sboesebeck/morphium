package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.query.Query;
import jakarta.data.Limit;
import jakarta.data.Order;
import jakarta.data.Sort;
import jakarta.data.exceptions.EmptyResultException;
import jakarta.data.exceptions.NonUniqueResultException;
import jakarta.data.page.Page;
import jakarta.data.page.PageRequest;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

/**
 * Runtime bridge called by Gizmo-generated repository methods for
 * {@code @Find}, {@code @Delete} annotated methods with {@code @By} parameters.
 * <p>
 * The build-time annotation processor does not generate query-building bytecode itself; instead
 * it encodes the query specification as simple strings (field:paramIndex pairs for {@code @By}
 * conditions, {@code field:ASC/DESC} pairs for {@code @OrderBy}) and emits a call into this class.
 * At runtime, {@link #executeFind} decodes those strings, builds a Morphium {@link Query}, applies
 * any dynamic {@code Sort}/{@code Order}/{@code Limit}/{@code PageRequest} parameters, delegates
 * offset paging to {@link MorphiumPage} and cursor paging to {@link CursorHelper}, and finally
 * turns the query into the shape the repository method declares (single entity via
 * {@link QueryResultHelper}, {@code Optional}, {@code Stream}, {@code List}, {@code Page}, or
 * {@code CursoredPage}). This mirrors what {@link QueryExecutor} does for {@code findBy*}-style
 * derived methods, but for methods explicitly annotated with {@code @Find}.
 */
public final class FindMethodBridge {

    private FindMethodBridge() {}

    /**
     * Executes a {@code @Find} annotated method.
     *
     * @param repo               the repository instance
     * @param conditionsSpec     encoded conditions: "field1:0,field2:1" (fieldName:paramIndex, all EQ)
     * @param orderBySpec        encoded ordering: "field1:ASC,field2:DESC" or "" for none
     * @param sortParamIndex     index of Sort parameter, -1 if absent
     * @param orderParamIndex    index of Order parameter, -1 if absent
     * @param pageRequestParamIndex index of PageRequest parameter, -1 if absent
     * @param limitParamIndex    index of Limit parameter, -1 if absent
     * @param args               the method arguments
     * @param returnsSingle      true if method returns a single entity T (not List/Stream/Page/Optional)
     * @param returnsOptional    true if method returns Optional&lt;T&gt;
     * @param returnsCursoredPage true if method returns CursoredPage&lt;T&gt;
     * @param returnsStream      true if method returns Stream&lt;T&gt;
     * @return the query result
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static Object executeFind(AbstractMorphiumRepository<?, ?> repo,
                                     String conditionsSpec,
                                     String orderBySpec,
                                     int sortParamIndex,
                                     int orderParamIndex,
                                     int pageRequestParamIndex,
                                     int limitParamIndex,
                                     Object[] args,
                                     boolean returnsSingle,
                                     boolean returnsOptional,
                                     boolean returnsCursoredPage,
                                     boolean returnsStream) {
        Morphium morphium = repo.getMorphium();
        Class entityClass = repo.getMetadata().entityClass();
        Query query = morphium.createQueryFor(entityClass);

        // Apply equality conditions from @By parameters
        applyEquals(query, morphium, entityClass, conditionsSpec, args);

        // The static @OrderBy first, then every dynamic Sort / Sort... / Order in the order of the parameters (MOR-081). The merged list is also the keyset of a CursoredPage.
        // Every property is the Java path of the resolver, so that address_City and address.city are one sort and the cursor can read the value; an unknown one is refused.
        PropertyResolver resolver = new PropertyResolver(morphium.getARHelper(), entityClass);
        List<SortPlan.Entry> allSorts = SortPlan.merge(javaPaths(resolver, SortPlan.fromSpec(orderBySpec)), javaPaths(resolver, SortPlan.dynamic(args)));
        SortPlan.apply(query, allSorts, property -> resolver.property(property).storedPaths().get(0));

        // Apply Limit parameter
        if (limitParamIndex >= 0 && args[limitParamIndex] != null) {
            Limit limit = (Limit) args[limitParamIndex];
            query.skip((int) (limit.startAt() - 1));
            query.limit(limit.maxResults());
        }

        // Apply PageRequest parameter → return Page<T> or CursoredPage<T>
        if (pageRequestParamIndex >= 0 && args[pageRequestParamIndex] != null) {
            PageRequest pageRequest = (PageRequest) args[pageRequestParamIndex];

            if (returnsCursoredPage) {
                return executeCursoredFind(query, pageRequest, conditionsSpec,
                        morphium, entityClass, args,
                        allSorts.stream().map(e -> new CursorHelper.SortSpec(e.property(), e.ascending())).toList());
            }

            int size = pageRequest.size();
            long page = pageRequest.page();
            int skip = (int) ((page - 1) * size);
            query.skip(skip).limit(size);

            List content = query.asList();
            long totalElements = -1;
            if (pageRequest.requestTotal()) {
                // Re-create query for total count (without skip/limit)
                Query countQuery = morphium.createQueryFor(entityClass);
                applyEquals(countQuery, morphium, entityClass, conditionsSpec, args);
                totalElements = countQuery.countAll();
            }
            return new MorphiumPage<>(content, totalElements, pageRequest);
        }

        // Execute
        if (returnsOptional) {
            return QueryResultHelper.optionalSingle(query);
        }
        if (returnsSingle) {
            return QueryResultHelper.requireSingle(query);
        }
        if (returnsStream) {
            return query.stream();
        }
        return query.asList();
    }

    /**
     * Executes the cursor-paged branch of {@link #executeFind} for {@code @Find} methods
     * returning {@code CursoredPage<T>}.
     *
     * @param query          the base query with conditions and ordering already applied
     * @param pageRequest    the requested page (cursor/offset mode, size, whether to compute totals)
     * @param conditionsSpec encoded conditions, used to rebuild an unrestricted count query
     * @param morphium       the Morphium instance
     * @param entityClass    the entity class
     * @param args           the method arguments (for re-applying conditions to the count query)
     * @param sortSpecs      the keyset: the static {@code @OrderBy} and every dynamic sort, as Java paths
     * @return the cursored page of results
     * @throws IllegalArgumentException if {@code pageRequest} requires a cursor but none is present
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object executeCursoredFind(Query query, PageRequest pageRequest, String conditionsSpec,
                                               Morphium morphium, Class entityClass,
                                               Object[] args, List<CursorHelper.SortSpec> sortSpecs) {
        return CursorHelper.page(query, pageRequest, sortSpecs, () -> {
            Query countQuery = morphium.createQueryFor(entityClass);
            applyEquals(countQuery, morphium, entityClass, conditionsSpec, args);
            return countQuery;
        }, morphium, entityClass);
    }

    /**
     * Executes a {@code @Delete} annotated method with {@code @By} parameters, without
     * reporting how many entities were removed. Kept for callers whose method is declared
     * {@code void} (Jakarta Data permits {@code void}, {@code int}, or {@code long} for a
     * parameter-based {@code @Delete} method).
     *
     * @param repo           the repository instance
     * @param conditionsSpec encoded conditions (same format as executeFind)
     * @param args           the method arguments
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static void executeAnnotatedDelete(AbstractMorphiumRepository<?, ?> repo,
                                              String conditionsSpec,
                                              Object[] args) {
        executeAnnotatedDeleteCounted(repo, conditionsSpec, args);
    }

    /**
     * Executes a {@code @Delete} annotated method with {@code @By} parameters and returns the
     * number of deleted entities. Jakarta Data requires a parameter-based {@code @Delete}
     * method declared {@code int} or {@code long} to return this count.
     *
     * @param repo           the repository instance
     * @param conditionsSpec encoded conditions (same format as executeFind)
     * @param args           the method arguments
     * @return the number of entities deleted
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static long executeAnnotatedDeleteCounted(AbstractMorphiumRepository<?, ?> repo,
                                              String conditionsSpec,
                                              Object[] args) {
        Morphium morphium = repo.getMorphium();
        Class entityClass = repo.getMetadata().entityClass();
        Query query = morphium.createQueryFor(entityClass);

        applyEquals(query, morphium, entityClass, conditionsSpec, args);

        // Query-based delete (single round-trip, server-side) instead of loading every matching
        // entity into memory and deleting one by one: more efficient for large deletes, and more
        // accurate -- "n" below is the driver's own count of documents actually removed, whereas
        // counting the entities loaded by a prior query() would drift from the real delete count
        // under concurrent modification (a document deleted or changed by another writer between
        // the load and the per-entity delete).
        Map<String, Object> result = query.delete();
        Object n = result == null ? null : result.get("n");
        return n instanceof Number num ? num.longValue() : 0L;
    }

    /**
     * Asynchronous variant of {@link #executeFind}, running the query on the repository's
     * async executor.
     *
     * @param repo               the repository instance
     * @param conditionsSpec     encoded conditions, see {@link #executeFind}
     * @param orderBySpec        encoded ordering, see {@link #executeFind}
     * @param sortParamIndex     index of Sort parameter, -1 if absent
     * @param orderParamIndex    index of Order parameter, -1 if absent
     * @param pageRequestParamIndex index of PageRequest parameter, -1 if absent
     * @param limitParamIndex    index of Limit parameter, -1 if absent
     * @param args               the method arguments
     * @param returnsSingle      true if method returns a single entity T
     * @param returnsOptional    true if method returns Optional&lt;T&gt;
     * @param returnsCursoredPage true if method returns CursoredPage&lt;T&gt;
     * @param returnsStream      true if method returns Stream&lt;T&gt;
     * @return a completion stage yielding the result of {@link #executeFind}
     */
    public static CompletionStage<Object> executeFindAsync(AbstractMorphiumRepository<?, ?> repo,
                                                              String conditionsSpec,
                                                              String orderBySpec,
                                                              int sortParamIndex,
                                                              int orderParamIndex,
                                                              int pageRequestParamIndex,
                                                              int limitParamIndex,
                                                              Object[] args,
                                                              boolean returnsSingle,
                                                              boolean returnsOptional,
                                                              boolean returnsCursoredPage,
                                                              boolean returnsStream) {
        return CompletableFuture.supplyAsync(
                () -> executeFind(repo, conditionsSpec, orderBySpec, sortParamIndex, orderParamIndex,
                        pageRequestParamIndex, limitParamIndex, args, returnsSingle, returnsOptional,
                        returnsCursoredPage, returnsStream),
                repo.getAsyncExecutor());
    }

    /**
     * The equality conditions of the {@code @By} / named parameters of a method. Every name is resolved before a condition is added, so an unknown one leaves nothing executed
     * (MOR-236). A field of the entity keeps {@code f(...)}, which converts references and ids; a path is asked for under its stored name.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void applyEquals(Query query, Morphium morphium, Class entityClass, String conditionsSpec, Object[] args) {
        if (conditionsSpec.isEmpty()) {
            return;
        }

        PropertyResolver resolver = new PropertyResolver(morphium.getARHelper(), entityClass);
        List<Object[]> resolved = new ArrayList<>();

        for (String part : conditionsSpec.split(",")) {
            String[] fieldAndIdx = part.split(":");

            // {$comment: ...} and the like are no condition: the statement would run without it
            if (fieldAndIdx[0].startsWith("$")) {
                throw new IllegalArgumentException("'" + fieldAndIdx[0] + "' is no property of " + entityClass.getSimpleName());
            }

            resolved.add(new Object[] {resolver.parameterProperty(fieldAndIdx[0]), args[Integer.parseInt(fieldAndIdx[1])]});
        }

        for (Object[] condition : resolved) {
            PropertyResolver.Property property = (PropertyResolver.Property) condition[0];

            if (property.path().indexOf('.') < 0 && morphium.getARHelper().getField(entityClass, property.path()) != null) {
                query.f(property.path()).eq(condition[1]);
            } else {
                QueryExecutor.applyEquals(query, property, condition[1], morphium, entityClass);
            }
        }
    }

    private static List<SortPlan.Entry> javaPaths(PropertyResolver resolver, List<SortPlan.Entry> entries) {
        return entries.stream().map(e -> new SortPlan.Entry(resolver.property(e.property()).path(), e.ascending())).toList();
    }
}
