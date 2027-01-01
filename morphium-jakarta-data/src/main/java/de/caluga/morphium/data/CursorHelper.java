package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.query.Query;
import jakarta.data.page.PageRequest;

import java.lang.reflect.Field;
import jakarta.data.page.CursoredPage;
import jakarta.data.page.impl.CursoredPageRecord;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Utility for cursor-based (keyset) pagination.
 * <p>
 * Called from {@link AbstractMorphiumRepository#doFindAllCursored}, {@link FindMethodBridge}, and
 * {@link JdqlMethodBridge} whenever a {@code @Find} or {@code @Query} method returns a
 * {@code CursoredPage<T>}. It has two responsibilities: turning a sort order into a MongoDB
 * {@code $or}/comparison condition that continues a result set after (or before) a given cursor
 * ({@link #applyCursorCondition}), and extracting new cursors from the returned entities for the
 * next/previous page ({@link #extractCursor}, {@link #extractCursors}). It does not parse queries
 * itself; the caller has already built the base {@link Query} and just needs cursor support added.
 */
public final class CursorHelper {

    private CursorHelper() {}

    public record SortSpec(String javaField, boolean ascending) {}

    /**
     * Parses an orderBySpec string ("field1:ASC,field2:DESC") into SortSpec list.
     *
     * @param orderBySpec the encoded sort spec, e.g. {@code "field1:ASC,field2:DESC"}; may be
     *                     {@code null} or empty
     * @return the parsed sort specs, empty if {@code orderBySpec} was {@code null} or empty
     */
    public static List<SortSpec> parseSortSpecs(String orderBySpec) {
        List<SortSpec> specs = new ArrayList<>();
        if (orderBySpec == null || orderBySpec.isEmpty()) return specs;
        for (String part : orderBySpec.split(",")) {
            String[] fieldAndDir = part.split(":");
            specs.add(new SortSpec(fieldAndDir[0], !"DESC".equals(fieldAndDir[1])));
        }
        return specs;
    }

    /**
     * Extracts a cursor from an entity based on the sort fields.
     * The cursor contains the values of the sort fields in order.
     *
     * @param entity      the entity to extract the cursor values from
     * @param sortFields  the Java field names, in sort order, that make up the cursor key
     * @param morphium    the Morphium instance (for field resolution/reflection)
     * @param entityClass the entity class
     * @return a cursor holding the values of {@code sortFields} for {@code entity}, in order
     * @throws IllegalStateException if a field value cannot be extracted from the entity
     */
    @SuppressWarnings("unchecked")
    public static PageRequest.Cursor extractCursor(Object entity, List<String> sortFields,
                                                    Morphium morphium, Class<?> entityClass) {
        Object[] values = new Object[sortFields.size()];
        for (int i = 0; i < sortFields.size(); i++) {
            values[i] = getFieldValue(entity, sortFields.get(i), morphium, entityClass);
        }
        return PageRequest.Cursor.forKey(values);
    }

    /**
     * Extracts cursors for all entities in a content list.
     *
     * @param content     the entities to extract cursors from
     * @param sortFields  the Java field names, in sort order, that make up the cursor key
     * @param morphium    the Morphium instance (for field resolution/reflection)
     * @param entityClass the entity class
     * @return one cursor per entity in {@code content}, in the same order
     * @throws IllegalStateException if a field value cannot be extracted from an entity
     */
    public static List<PageRequest.Cursor> extractCursors(List<?> content, List<String> sortFields,
                                                           Morphium morphium, Class<?> entityClass) {
        List<PageRequest.Cursor> cursors = new ArrayList<>(content.size());
        for (Object entity : content) {
            cursors.add(extractCursor(entity, sortFields, morphium, entityClass));
        }
        return cursors;
    }

    /**
     * Applies a cursor condition to the query for keyset pagination.
     * <p>
     * For CURSOR_NEXT with sort [amount ASC, id ASC] and cursor [200, "abc"]:
     * <pre>
     * $or: [
     *   { amount: { $gt: 200 } },
     *   { amount: 200, _id: { $gt: "abc" } }
     * ]
     * </pre>
     * For CURSOR_PREVIOUS, comparison operators are inverted and sort direction is flipped.
     *
     * @param query       the query to add the cursor condition to (modified in place)
     * @param cursor      the cursor to continue from
     * @param sortSpecs   the sort fields defining the keyset, in sort order
     * @param morphium    the Morphium instance (for field resolution)
     * @param entityClass the entity class
     * @param isForward   true for {@code CURSOR_NEXT}, false for {@code CURSOR_PREVIOUS}
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static void applyCursorCondition(Query query, PageRequest.Cursor cursor,
                                             List<SortSpec> sortSpecs,
                                             Morphium morphium, Class entityClass,
                                             boolean isForward) {
        if (sortSpecs == null || sortSpecs.isEmpty()) {
            throw new IllegalArgumentException(
                    "Cursor-based pagination requires a non-empty sort order to define the keyset; got no sort fields");
        }

        List orQueries = new ArrayList();

        for (int i = 0; i < sortSpecs.size(); i++) {
            Query sub = morphium.createQueryFor(entityClass);

            // All preceding fields must be equal
            for (int j = 0; j < i; j++) {
                String mongoField = resolveMongoField(morphium, entityClass, sortSpecs.get(j).javaField());
                field(sub, morphium, mongoField).eq(cursor.get(j));
            }

            // The i-th field uses a comparison operator
            SortSpec spec = sortSpecs.get(i);
            String mongoField = resolveMongoField(morphium, entityClass, spec.javaField());
            Object cursorValue = cursor.get(i);

            // Determine comparison direction:
            // CURSOR_NEXT + ASC → $gt, CURSOR_NEXT + DESC → $lt
            // CURSOR_PREVIOUS + ASC → $lt, CURSOR_PREVIOUS + DESC → $gt
            boolean useGt = isForward == spec.ascending();

            if (useGt) {
                field(sub, morphium, mongoField).gt(cursorValue);
            } else {
                field(sub, morphium, mongoField).lt(cursorValue);
            }

            orQueries.add(sub);
        }

        // a filter of its own, ANDed with the conditions of the method (MOR-091)
        OrFilter.add(query, orQueries);
    }

    /** the field of a key: a stored path is not translated again by {@code f()} */
    @SuppressWarnings("rawtypes")
    private static de.caluga.morphium.query.MongoField field(Query query, Morphium morphium, String mongoField) {
        return mongoField.indexOf('.') >= 0 ? StoredField.of(query, morphium, mongoField) : query.f(mongoField);
    }

    /**
     * Applies sort to a query, inverting direction for CURSOR_PREVIOUS.
     *
     * @param query       the query to sort (modified in place)
     * @param sortSpecs   the sort fields to apply, in sort order
     * @param morphium    the Morphium instance (for field resolution)
     * @param entityClass the entity class
     * @param isForward   true for {@code CURSOR_NEXT}/offset paging, false for {@code CURSOR_PREVIOUS}
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static void applySort(Query query, List<SortSpec> sortSpecs,
                                  Morphium morphium, Class entityClass,
                                  boolean isForward) {
        Map<String, Integer> sortMap = new LinkedHashMap<>();
        for (SortSpec spec : sortSpecs) {
            String mongoField = resolveMongoField(morphium, entityClass, spec.javaField());
            boolean ascending = isForward ? spec.ascending() : !spec.ascending();
            sortMap.put(mongoField, ascending ? 1 : -1);
        }
        query.sort(sortMap);
    }

    /**
     * One page of a keyset pagination (MOR-086), shared by {@code @Find}, {@code @Query} and the derived queries: the condition that continues after (or before) the cursor, the
     * sort (inverted for {@code CURSOR_PREVIOUS}), one row more than asked for to know whether there is a next page, and the cursors of the rows.
     *
     * @param query     the query with the conditions of the method, not yet sorted by the keyset
     * @param sortSpecs the keyset; it must not be empty for a cursor request
     * @param countQuery makes a new query with the conditions of the method; only called when the request asks for totals
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static CursoredPage<?> page(Query query, PageRequest pageRequest, List<SortSpec> sortSpecs, Supplier<Query> countQuery, Morphium morphium, Class entityClass) {
        boolean isForward = pageRequest.mode() != PageRequest.Mode.CURSOR_PREVIOUS;
        int requestedSize = pageRequest.size();

        // a cursor holds one value per key: a path through a list or map has none
        for (SortSpec spec : sortSpecs == null ? List.<SortSpec>of() : sortSpecs) {
            if (spec.javaField().indexOf('.') >= 0 && new PropertyResolver(morphium.getARHelper(), entityClass).property(spec.javaField()).throughContainer()) {
                throw new IllegalArgumentException("A CursoredPage cannot be sorted by '" + spec.javaField() + "', a path through a list or map");
            }
        }

        if (pageRequest.mode() != PageRequest.Mode.OFFSET) {
            PageRequest.Cursor cursor = pageRequest.cursor()
                    .orElseThrow(() -> new IllegalArgumentException("PageRequest mode is " + pageRequest.mode() + " but no cursor provided"));
            applyCursorCondition(query, cursor, sortSpecs, morphium, entityClass, isForward);
        } else {
            // a CursoredPage in classic offset mode: no cursor condition, but the page is skipped to like for a Page<T>
            query.skip((int) ((pageRequest.page() - 1) * requestedSize));
        }

        applySort(query, sortSpecs, morphium, entityClass, isForward);
        // one row more than asked for tells whether there is a next page
        query.limit(requestedSize + 1);

        List content = query.asList();
        boolean hasMore = content.size() > requestedSize;

        if (hasMore) {
            content = new ArrayList(content.subList(0, requestedSize));
        }

        if (!isForward) {
            Collections.reverse(content);
        }

        List<String> sortFields = sortSpecs.stream().map(SortSpec::javaField).toList();
        List<PageRequest.Cursor> cursors = extractCursors(content, sortFields, morphium, entityClass);
        long totalElements = pageRequest.requestTotal() ? countQuery.get().countAll() : -1;

        if (content.isEmpty()) {
            return new CursoredPageRecord<>(content, cursors, totalElements, pageRequest, (PageRequest) null, (PageRequest) null);
        }

        return new CursoredPageRecord<>(content, cursors, totalElements, pageRequest, pageRequest.mode() == PageRequest.Mode.OFFSET, !hasMore);
    }

    /**
     * Reads the value of the given Java field from an entity via reflection.
     *
     * @param entity        the entity instance
     * @param javaFieldName the Java field name
     * @param morphium      the Morphium instance (for field resolution)
     * @param entityClass   the entity class
     * @return the field value
     * @throws IllegalStateException if the field cannot be found or read
     */
    @SuppressWarnings("unchecked")
    private static Object getFieldValue(Object entity, String javaFieldName,
                                         Morphium morphium, Class<?> entityClass) {
        try {
            Object value = entity;
            Class<?> type = entityClass;

            for (String segment : javaFieldName.split("\\.")) {
                if (value == null) {
                    return null;
                }

                Field field = morphium.getARHelper().getField(type, segment);

                if (field == null) {
                    throw new IllegalStateException();
                }

                field.setAccessible(true);
                value = field.get(value);
                type = value == null ? type : value.getClass();
            }

            return value;
        } catch (Exception e) {
            // fallback below
        }
        throw new IllegalStateException(
                "Cannot extract cursor value for field '" + javaFieldName + "' on " + entityClass.getName());
    }

    /**
     * Resolves a Java field name to its MongoDB field name, falling back to the Java name.
     *
     * @param morphium      the Morphium instance
     * @param entityClass   the entity class
     * @param javaFieldName the Java field name
     * @return the MongoDB field name, or {@code javaFieldName} if it cannot be resolved
     */
    @SuppressWarnings("unchecked")
    static String resolveMongoField(Morphium morphium, Class<?> entityClass, String javaFieldName) {
        try {
            if (javaFieldName.indexOf('.') >= 0) {
                return new PropertyResolver(morphium.getARHelper(), entityClass).property(javaFieldName).storedPaths().get(0);
            }

            return morphium.getARHelper().getMongoFieldName(entityClass, javaFieldName);
        } catch (Exception e) {
            return javaFieldName;
        }
    }
}
