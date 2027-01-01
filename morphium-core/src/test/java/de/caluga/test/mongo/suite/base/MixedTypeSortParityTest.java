package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MOR-151: a sort over values of DIFFERENT BSON types. mongod orders them by the type first (MinKey, null and a missing field, numbers, strings, documents, arrays, binaries,
 * ObjectIds, booleans, dates, timestamps, regular expressions, MaxKey) and inside a type by the value; numbers are one type whatever their width. Every expectation in this class
 * is what mongod 8 answers; the InMemoryDriver has to answer the same for a find with a sort (collection scan, the top-N heap of a limit, an index that serves the sort), for the
 * {@code $sort} stage, for {@code $push} with {@code $sort} and for the aggregation operators that order values.
 *
 * <p>The documents are written with raw commands, because a mapped field has one type. A document is identified by its {@code name}: several of the values do not come back from
 * the wire as they were sent.
 */
@Tag("core")
public class MixedTypeSortParityTest extends MultiDriverTestBase {

    private static final String COLL = "mixed_type_sort_parity";

    /** every type the wire driver can write, in the order mongod gives them ascending; null and the missing field are equal and are told apart by the second sort key */
    private static final List<String> ALL_ASCENDING = List.of("minkey", "missing", "null", "int-1", "decimal-1.5", "double-2.5", "long-3", "string-a", "string-b", "doc-a1", "doc-a2",
            "doc-b0", "doc-a-string", "array-in-array", "bin-1", "bin-200", "bin-1-2", "uuid", "oid-1", "oid-2", "false", "true", "date-1", "date-2", "timestamp", "regex");

    // ---- raw commands ------------------------------------------------------------------------------------------------------

    private static void insert(Morphium m, String coll, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static List<Map<String, Object>> find(Morphium m, String coll, Map<String, Object> filter, Map<String, Object> sort, int skip, int limit) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setFilter(filter).setSort(sort);

        if (skip > 0) {
            find.setSkip(skip);
        }

        if (limit > 0) {
            find.setLimit(limit);
        }

        try {
            return find.execute();
        } finally {
            find.releaseConnection();
        }
    }

    private static List<Map<String, Object>> find(Morphium m, String coll, Map<String, Object> filter, Map<String, Object> sort) throws Exception {
        return find(m, coll, filter, sort, 0, 0);
    }

    private static List<Map<String, Object>> aggregate(Morphium m, String coll, List<Map<String, Object>> pipeline) throws Exception {
        AggregateMongoCommand agg = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setPipeline(pipeline);

        try {
            return agg.execute();
        } finally {
            agg.releaseConnection();
        }
    }

    private static void update(Morphium m, String coll, Map<String, Object> filter, Map<String, Object> update) throws Exception {
        UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            upd.addUpdate(filter, update, null, false, false, null, null, null);
            upd.execute();
        } finally {
            upd.releaseConnection();
        }
    }

    private static void createIndex(Morphium m, String coll, Map<String, Object> key) throws Exception {
        CreateIndexesCommand idx = new CreateIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            idx.addIndex(key, Doc.of());
            idx.execute();
        } finally {
            idx.releaseConnection();
        }
    }

    private static void drop(Morphium m, String coll) throws Exception {
        DropMongoCommand d = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            d.execute();
        } catch (Exception e) {
            // the collection did not exist
        } finally {
            d.releaseConnection();
        }
    }

    private static List<String> names(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> (String) d.get("name")).collect(Collectors.toList());
    }

    private static <T> List<T> reversed(List<T> l) {
        List<T> r = new ArrayList<>(l);
        Collections.reverse(r);
        return r;
    }

    /** what a value read back from an array is, so that the order of an array of several types can be asserted on both drivers */
    private static String text(Object o) {
        if (o == null) {
            return "null";
        }

        if (o instanceof byte[] x) {
            return "bin" + Arrays.toString(x);
        }

        if (o instanceof Number n) {
            return "num:" + new BigDecimal(n.toString()).stripTrailingZeros().toPlainString();
        }

        if (o instanceof String s) {
            return "str:" + s;
        }

        if (o instanceof Map<?, ?> map) {
            return "doc:" + map.entrySet().stream().map(e -> e.getKey() + "=" + text(e.getValue())).collect(Collectors.joining(","));
        }

        if (o instanceof Collection<?> c) {
            return c.stream().map(MixedTypeSortParityTest::text).collect(Collectors.joining(", ", "[", "]"));
        }

        if (o instanceof Date d) {
            return "date:" + d.getTime();
        }

        if (o instanceof Boolean) {
            return "bool:" + o;
        }

        return "oid:" + o;
    }

    private static byte[] b(int... v) {
        byte[] r = new byte[v.length];

        for (int i = 0; i < v.length; i++) {
            r[i] = (byte) v[i];
        }

        return r;
    }

    /** one document for every type; inserted in an order that is not the order of the types */
    private static void fillAllTypes(Morphium m, String coll) throws Exception {
        drop(m, coll);
        List<Map<String, Object>> docs = new ArrayList<>();
        docs.add(Doc.of("name", "regex", "v", Pattern.compile("^a")));
        docs.add(Doc.of("name", "true", "v", true));
        docs.add(Doc.of("name", "string-b", "v", "b"));
        docs.add(Doc.of("name", "doc-a2", "v", Doc.of("a", 2)));
        docs.add(Doc.of("name", "long-3", "v", 3L));
        docs.add(Doc.of("name", "date-2", "v", new Date(2000)));
        docs.add(Doc.of("name", "oid-2", "v", new MorphiumId("64b000000000000000000002")));
        docs.add(Doc.of("name", "bin-1-2", "v", b(1, 2)));
        docs.add(Doc.of("name", "null", "v", null));
        docs.add(Doc.of("name", "timestamp", "v", new MongoTimestamp(1, 1)));
        docs.add(Doc.of("name", "uuid", "v", UUID.fromString("00000000-0000-0001-0000-000000000001")));
        docs.add(Doc.of("name", "double-2.5", "v", 2.5));
        docs.add(Doc.of("name", "array-in-array", "v", List.of(List.of(1))));
        docs.add(Doc.of("name", "doc-b0", "v", Doc.of("b", 0)));
        docs.add(Doc.of("name", "false", "v", false));
        // two documents are compared field by field: the type of the value first, then the name of the field, then the value. {a: "s"} is after {b: 0}
        docs.add(Doc.of("name", "doc-a-string", "v", Doc.of("a", "s")));
        docs.add(Doc.of("name", "minkey", "v", new MongoMinKey()));
        docs.add(Doc.of("name", "string-a", "v", "a"));
        docs.add(Doc.of("name", "bin-200", "v", b(200)));
        docs.add(Doc.of("name", "decimal-1.5", "v", new BigDecimal("1.5")));
        docs.add(Doc.of("name", "missing"));
        docs.add(Doc.of("name", "date-1", "v", new Date(1000)));
        docs.add(Doc.of("name", "oid-1", "v", new MorphiumId("64b000000000000000000001")));
        docs.add(Doc.of("name", "doc-a1", "v", Doc.of("a", 1)));
        docs.add(Doc.of("name", "bin-1", "v", b(1)));
        docs.add(Doc.of("name", "int-1", "v", 1));

        for (Map<String, Object> d : docs) {
            insert(m, coll, d);
        }
    }

    private static void assertAllTypesSorted(Morphium m, String coll, String how) throws Exception {
        List<String> ascending = ALL_ASCENDING;
        assertEquals(ascending, names(find(m, coll, Doc.of(), Doc.of("v", 1, "name", 1))), how + ": find, ascending");
        // descending the types are reversed; null and missing stay in the order of the second key
        List<String> descending = reversed(ascending);
        Collections.swap(descending, descending.indexOf("null"), descending.indexOf("missing"));
        assertEquals(descending, names(find(m, coll, Doc.of(), Doc.of("v", -1, "name", 1))), how + ": find, descending");
        // a limit takes the top-N heap of the InMemoryDriver, not the full sort
        assertEquals(ascending.subList(0, 9), names(find(m, coll, Doc.of(), Doc.of("v", 1, "name", 1), 0, 9)), how + ": find, ascending, limit 9");
        assertEquals(ascending.subList(5, 14), names(find(m, coll, Doc.of(), Doc.of("v", 1, "name", 1), 5, 9)), how + ": find, ascending, skip 5, limit 9");
        assertEquals(descending.subList(3, 10), names(find(m, coll, Doc.of(), Doc.of("v", -1, "name", 1), 3, 7)), how + ": find, descending, skip 3, limit 7");
        // a sort on the one field only: null and missing are equal, so their order is not defined
        List<String> single = names(find(m, coll, Doc.of("name", Doc.of("$ne", "missing")), Doc.of("v", 1)));
        assertEquals(ascending.stream().filter(n -> !n.equals("missing")).toList(), single, how + ": find, ascending on v only");
        assertEquals(ascending, names(aggregate(m, coll, List.of(Doc.of("$sort", Doc.of("v", 1, "name", 1))))), how + ": $sort, ascending");
        assertEquals(descending, names(aggregate(m, coll, List.of(Doc.of("$sort", Doc.of("v", -1, "name", 1))))), how + ": $sort, descending");
        // a range only matches values of the type of its operand, in the same order as the sort: for two documents the type of a value is compared before the name of its field
        assertEquals(List.of("doc-b0", "doc-a-string"), names(find(m, coll, Doc.of("v", Doc.of("$gt", Doc.of("a", 2))), Doc.of("v", 1))), how + ": $gt a document");
        assertEquals(List.of("doc-b0", "doc-a2", "doc-a1"), names(find(m, coll, Doc.of("v", Doc.of("$lt", Doc.of("a", "s"))), Doc.of("v", -1))), how + ": $lt a document, descending");
        assertEquals(List.of("string-b"), names(find(m, coll, Doc.of("v", Doc.of("$gt", "a")), Doc.of("v", 1))), how + ": $gt a string");
        assertEquals(List.of("int-1", "decimal-1.5", "double-2.5"), names(find(m, coll, Doc.of("v", Doc.of("$lt", 3)), Doc.of("v", 1))), how + ": $lt a number");
        assertEquals(List.of("true"), names(find(m, coll, Doc.of("v", Doc.of("$gt", false)), Doc.of("v", 1))), how + ": $gt a boolean");
        assertEquals(List.of("oid-2"), names(find(m, coll, Doc.of("v", Doc.of("$gt", new MorphiumId("64b000000000000000000001"))), Doc.of("v", 1))), how + ": $gt an ObjectId");
    }

    // ---- the acceptance criterion of the ledger ----------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aNumberSortsBeforeASubDocument(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("name", "doc", "boxed", Doc.of("_b64data", "AAE=")));
            insert(m, COLL, Doc.of("name", "number", "boxed", 32767));
            assertEquals(List.of("number", "doc"), names(find(m, COLL, Doc.of(), Doc.of("boxed", 1))), "ascending: the number first");
            assertEquals(List.of("doc", "number"), names(find(m, COLL, Doc.of(), Doc.of("boxed", -1))), "descending: the document first");
            assertEquals(List.of("number", "doc"), names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("boxed", 1))))), "$sort ascending");
            assertEquals(List.of("doc", "number"), names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("boxed", -1))))), "$sort descending");
        }
    }

    // ---- the order of the types --------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyTypeSortsInTheOrderOfTheBsonTypes(Morphium m) throws Exception {
        try (m) {
            fillAllTypes(m, COLL);
            assertAllTypesSorted(m, COLL, "collection scan");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyTypeSortsInTheOrderOfTheBsonTypesWithAnIndex(Morphium m) throws Exception {
        try (m) {
            fillAllTypes(m, COLL);
            createIndex(m, COLL, Doc.of("v", 1, "name", 1));
            assertAllTypesSorted(m, COLL, "index on v and name");
            // an index on v alone: the array makes it multikey
            fillAllTypes(m, COLL);
            createIndex(m, COLL, Doc.of("v", 1));
            assertAllTypesSorted(m, COLL, "index on v");
            // without the array, so that the index can serve the sort on the InMemoryDriver
            fillAllTypes(m, COLL + "_flat");
            DropFromCollection.one(m, COLL + "_flat", "array-in-array");
            createIndex(m, COLL + "_flat", Doc.of("v", 1));
            List<String> flat = ALL_ASCENDING.stream().filter(n -> !n.equals("array-in-array") && !n.equals("missing")).toList();
            assertEquals(flat, names(find(m, COLL + "_flat", Doc.of("name", Doc.of("$ne", "missing")), Doc.of("v", 1))), "index on v serves the sort, ascending");
            assertEquals(reversed(flat), names(find(m, COLL + "_flat", Doc.of("name", Doc.of("$ne", "missing")), Doc.of("v", -1))), "index on v serves the sort, descending");
            assertEquals(flat.subList(4, 12), names(find(m, COLL + "_flat", Doc.of("name", Doc.of("$ne", "missing")), Doc.of("v", 1), 4, 8)), "index on v serves the sort, skip and limit");
            drop(m, COLL + "_flat");
        }
    }

    // ---- MOR-229: an operator on _id answers in the order of the _id -----------------------------------------------------------------

    private static final List<String> ID_ORDER = List.of("num:1", "num:2", "num:2.5", "num:3", "num:10", "str:A", "str:a", "str:b", "doc:x=num:1", "bool:true");

    private static List<String> ids(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> text(d.get("_id"))).collect(Collectors.toList());
    }

    private static void fillIds(Morphium m, String coll) throws Exception {
        drop(m, coll);

        for (Object id : List.of("b", 3, "A", 1, 2L, Doc.of("x", 1), true, "a", 10, 2.5)) {
            insert(m, coll, Doc.of("_id", id, "k", 1));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anOperatorOnIdAnswersInTheOrderOfTheId(Morphium m) throws Exception {
        try (m) {
            String coll = COLL + "_ids";
            List<Object> all = List.of(10, 1, "b", "a", "A", 3, 2, 2.5, true, Doc.of("x", 1), 1L, 1.0);

            for (boolean secondIndex : new boolean[] {false, true}) {
                fillIds(m, coll);

                if (secondIndex) {
                    createIndex(m, coll, Doc.of("other", 1));
                }

                String how = secondIndex ? "two indexes" : "_id index only";
                assertEquals(ID_ORDER.stream().filter(i -> !i.startsWith("doc:")).toList(),
                        ids(find(m, coll, Doc.of("_id", Doc.of("$in", all.stream().filter(v -> !(v instanceof Map)).toList())), null)), how + ": $in");
                assertEquals(List.of("num:2.5", "num:3", "num:10"), ids(find(m, coll, Doc.of("_id", Doc.of("$gt", 2)), null)), how + ": $gt");
                assertEquals(List.of("num:2", "num:2.5", "num:3"), ids(find(m, coll, Doc.of("_id", Doc.of("$gte", 2, "$lt", 10)), null)), how + ": two sided");
                assertEquals(List.of("str:A", "str:a", "str:b"), ids(find(m, coll, Doc.of("_id", Doc.of("$gt", "")), null)), how + ": $gt a string");
                assertEquals(List.of(), ids(find(m, coll, Doc.of("_id", Doc.of("$gt", 0, "$lt", "z")), null)), how + ": two types");
                assertEquals(List.of("num:1", "num:3"), ids(find(m, coll, Doc.of("_id", Doc.of("$in", List.of(3, 1)), "k", 1), null)), how + ": $in and a field");
                assertEquals(List.of("num:2", "num:3"), ids(find(m, coll, Doc.of("_id", Doc.of("$in", List.of(3, 1, 2))), null, 1, 2)), how + ": skip and limit");
                assertEquals(List.of("num:3", "num:2", "num:1"),
                        ids(find(m, coll, Doc.of("_id", Doc.of("$in", List.of(3, 1, 2))), Doc.of("_id", -1))), how + ": a sort wins");
                assertEquals(List.of("num:1", "num:2", "num:3"),
                        ids(aggregate(m, coll, List.of(Doc.of("$match", Doc.of("_id", Doc.of("$in", List.of(3, 2, 1))))))), how + ": $match");

                // one document writes hit the smallest _id of the list
                update(m, coll, Doc.of("_id", Doc.of("$in", List.of(3, 1, 2))), Doc.of("$set", Doc.of("hit", true)));
                assertEquals(List.of("num:1"), ids(find(m, coll, Doc.of("hit", true), null)), how + ": updateOne");
                var del = new de.caluga.morphium.driver.commands.DeleteMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

                try {
                    del.addDelete(Doc.of("q", Doc.of("_id", Doc.of("$in", List.of(10, 3))), "limit", 1));
                    del.execute();
                } finally {
                    del.releaseConnection();
                }

                assertEquals(List.of("num:10"), ids(find(m, coll, Doc.of("_id", Doc.of("$in", List.of(3, 10))), null)), how + ": deleteOne");
            }

            drop(m, coll);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void minKeyAndMaxKeyCompareAcrossTheTypes(Morphium m) throws Exception {
        try (m) {
            String coll = COLL + "_minmax";
            drop(m, coll);
            List<Map<String, Object>> docs = new ArrayList<>();
            docs.add(Doc.of("_id", 1, "a", new MongoMinKey()));
            docs.add(Doc.of("_id", 2, "a", new MongoMaxKey()));
            docs.add(Doc.of("_id", 3, "a", null));
            docs.add(Doc.of("_id", 4));
            docs.add(Doc.of("_id", 5, "a", 1));
            docs.add(Doc.of("_id", 6, "a", "x"));
            docs.add(Doc.of("_id", 7, "a", List.of()));
            docs.add(Doc.of("_id", 8, "a", List.of(1, new MongoMaxKey())));
            docs.add(Doc.of("_id", 9, "a", Doc.of("b", 1)));

            for (Map<String, Object> d : docs) {
                insert(m, coll, d);
            }

            MongoMinKey min = new MongoMinKey();
            MongoMaxKey max = new MongoMaxKey();
            Map<List<Object>, List<Integer>> expected = new java.util.LinkedHashMap<>();
            expected.put(List.of("$gt", min), List.of(2, 3, 4, 5, 6, 7, 8, 9));
            expected.put(List.of("$gt", max), List.of());
            expected.put(List.of("$gte", min), List.of(1, 2, 3, 4, 5, 6, 7, 8, 9));
            expected.put(List.of("$gte", max), List.of(2, 8));
            expected.put(List.of("$lt", min), List.of());
            expected.put(List.of("$lt", max), List.of(1, 3, 4, 5, 6, 7, 8, 9));
            expected.put(List.of("$lte", min), List.of(1));
            expected.put(List.of("$lte", max), List.of(1, 2, 3, 4, 5, 6, 7, 8, 9));

            for (var e : expected.entrySet()) {
                Map<String, Object> filter = Doc.of("a", Doc.of((String) e.getKey().get(0), e.getKey().get(1)));
                List<Integer> got = find(m, coll, filter, Doc.of("_id", 1)).stream().map(d -> ((Number) d.get("_id")).intValue()).toList();
                assertEquals(e.getValue(), got, "a " + e.getKey().get(0) + " " + e.getKey().get(1).getClass().getSimpleName());
            }

            fillIds(m, coll);
            assertEquals(ID_ORDER, ids(find(m, coll, Doc.of("_id", Doc.of("$gt", min)), null)), "_id $gt MinKey");
            assertEquals(ID_ORDER, ids(find(m, coll, Doc.of("_id", Doc.of("$lt", max)), null)), "_id $lt MaxKey");
            assertEquals(ID_ORDER, ids(find(m, coll, Doc.of("_id", Doc.of("$gt", min, "$lt", max)), null)), "_id between MinKey and MaxKey");
            drop(m, coll);
        }
    }

    /** removes one document by name (a raw delete, kept out of the way of the helpers above) */
    private static final class DropFromCollection {
        static void one(Morphium m, String coll, String name) throws Exception {
            var del = new de.caluga.morphium.driver.commands.DeleteMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

            try {
                del.addDelete(Doc.of("name", name), 0, null, null);
                del.execute();
            } finally {
                del.releaseConnection();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void numbersSortByValueWhateverTheirType(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("name", "long-2^53+1", "v", 9007199254740993L));
            insert(m, COLL, Doc.of("name", "double-2^53", "v", 9007199254740992.0));
            insert(m, COLL, Doc.of("name", "int-2", "v", 2));
            insert(m, COLL, Doc.of("name", "decimal-2.25", "v", new BigDecimal("2.25")));
            insert(m, COLL, Doc.of("name", "double-2.5", "v", 2.5));
            insert(m, COLL, Doc.of("name", "long-3", "v", 3L));
            insert(m, COLL, Doc.of("name", "double--1", "v", -1.0));
            insert(m, COLL, Doc.of("name", "string", "v", "0"));
            List<String> asc = List.of("double--1", "int-2", "decimal-2.25", "double-2.5", "long-3", "double-2^53", "long-2^53+1", "string");
            assertEquals(asc, names(find(m, COLL, Doc.of(), Doc.of("v", 1))), "find ascending");
            assertEquals(reversed(asc), names(find(m, COLL, Doc.of(), Doc.of("v", -1))), "find descending");
            assertEquals(asc, names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("v", 1))))), "$sort ascending");
            assertEquals(reversed(asc), names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("v", -1))))), "$sort descending");
        }
    }

    // ---- a string next to a number: the defect behind MOR-151 --------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStringNextToANumberWithFilterSkipAndLimit(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("name", "s-b", "kind", "string", "v", "b"));
            insert(m, COLL, Doc.of("name", "n-7", "kind", "number", "v", 7));
            insert(m, COLL, Doc.of("name", "s-a", "kind", "string", "v", "a"));
            insert(m, COLL, Doc.of("name", "n-3", "kind", "number", "v", 3));
            insert(m, COLL, Doc.of("name", "s-10", "kind", "string", "v", "10"));
            insert(m, COLL, Doc.of("name", "n-5", "kind", "number", "v", 5L));
            assertEquals(List.of("n-3", "n-5", "n-7", "s-10", "s-a", "s-b"), names(find(m, COLL, Doc.of(), Doc.of("v", 1))), "both, ascending");
            assertEquals(List.of("s-b", "s-a", "s-10", "n-7", "n-5", "n-3"), names(find(m, COLL, Doc.of(), Doc.of("v", -1))), "both, descending");
            // the filter leaves one type only: nothing of the other type may get in the way
            assertEquals(List.of("n-3", "n-5", "n-7"), names(find(m, COLL, Doc.of("kind", "number"), Doc.of("v", 1))), "numbers only");
            assertEquals(List.of("s-b", "s-a", "s-10"), names(find(m, COLL, Doc.of("kind", "string"), Doc.of("v", -1))), "strings only, descending");
            // skip and limit count the documents that match, in the order of the sort
            assertEquals(List.of("s-a", "s-b"), names(find(m, COLL, Doc.of("kind", "string"), Doc.of("v", 1), 1, 2)), "strings, skip 1, limit 2");
            assertEquals(List.of("s-a"), names(find(m, COLL, Doc.of("kind", "string"), Doc.of("v", 1), 1, 1)), "strings, skip 1, limit 1");
            assertEquals(List.of("s-a", "s-b"), names(find(m, COLL, Doc.of("kind", "string"), Doc.of("v", 1), 1, 0)), "strings, skip 1, no limit");
            assertEquals(List.of("n-7", "s-10"), names(find(m, COLL, Doc.of(), Doc.of("v", 1), 2, 2)), "both, skip 2, limit 2");
            assertEquals(List.of("s-10", "n-7", "n-5"), names(find(m, COLL, Doc.of("name", Doc.of("$nin", List.of("s-a", "s-b"))), Doc.of("v", -1), 0, 3)), "a filter, descending, limit 3");
            assertEquals(List.of("n-5", "n-7", "s-10"), names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("v", 1)), Doc.of("$skip", 1), Doc.of("$limit", 3)))), "$sort, $skip, $limit");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aSortOnTwoFieldsAndOnADottedPath(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("name", "a", "v", "x", "w", 1, "sub", Doc.of("k", "s")));
            insert(m, COLL, Doc.of("name", "b", "v", "x", "w", "one", "sub", Doc.of("k", 4)));
            insert(m, COLL, Doc.of("name", "c", "v", 1, "w", true, "sub", Doc.of("k", Doc.of("z", 1))));
            insert(m, COLL, Doc.of("name", "d", "v", 1, "w", Doc.of("q", 1), "sub", Doc.of("k", true)));
            insert(m, COLL, Doc.of("name", "e", "v", 1, "w", null, "sub", 5));
            assertEquals(List.of("e", "d", "c", "a", "b"), names(find(m, COLL, Doc.of(), Doc.of("v", 1, "w", 1))), "v ascending, w ascending");
            assertEquals(List.of("c", "d", "e", "b", "a"), names(find(m, COLL, Doc.of(), Doc.of("v", 1, "w", -1))), "v ascending, w descending");
            assertEquals(List.of("b", "a", "c", "d", "e"), names(find(m, COLL, Doc.of(), Doc.of("v", -1, "w", -1))), "v descending, w descending");
            assertEquals(List.of("c", "d", "e", "b", "a"), names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("v", 1, "w", -1))))), "$sort: v ascending, w descending");
            // sub.k: missing (sub is a number), 4, "s", {z: 1}, true
            assertEquals(List.of("e", "b", "a", "c", "d"), names(find(m, COLL, Doc.of(), Doc.of("sub.k", 1))), "find on a dotted path");
            assertEquals(List.of("d", "c", "a", "b", "e"), names(find(m, COLL, Doc.of(), Doc.of("sub.k", -1))), "find on a dotted path, descending");
            assertEquals(List.of("b", "a", "c"), names(find(m, COLL, Doc.of(), Doc.of("sub.k", 1), 1, 3)), "find on a dotted path, skip and limit");
            assertEquals(List.of("e", "b", "a", "c", "d"), names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("sub.k", 1))))), "$sort on a dotted path");
        }
    }

    /**
     * The wire driver writes a {@code Character} as the int32 of its code point, so for mongod 'b' is the number 98 and sorts between 50 and 200. The InMemoryDriver sends a
     * command through the encoder as well since MOR-127 (#336); before, it kept the {@code Character}, ordered it as the string "b" and handed it back as a
     * {@code Character}, and this test pinned that disagreement in a branch of its own.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aCharacterNextToNumbers(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("name", "n-200", "v", 200));
            insert(m, COLL, Doc.of("name", "char-b", "v", 'b'));
            insert(m, COLL, Doc.of("name", "n-50", "v", 50));
            insert(m, COLL, Doc.of("name", "s-a", "v", "a"));
            insert(m, COLL, Doc.of("name", "s-c", "v", "c"));
            List<String> asc = names(find(m, COLL, Doc.of(), Doc.of("v", 1)));
            List<String> below100 = names(find(m, COLL, Doc.of("v", Doc.of("$lt", 100)), Doc.of("v", 1)));
            Object back = find(m, COLL, Doc.of("name", "char-b"), Doc.of("v", 1)).get(0).get("v");
            assertEquals(List.of("n-50", "char-b", "n-200", "s-a", "s-c"), asc, "the Character is the number 98");
            assertEquals(List.of("n-50", "char-b"), below100, "the Character is found as the number 98");
            assertEquals(98, back, "the int32 of the code point comes back");
        }
    }

    // ---- arrays ------------------------------------------------------------------------------------------------------------------

    private static void fillArrays(Morphium m, String coll) throws Exception {
        drop(m, coll);
        insert(m, coll, Doc.of("name", "arr-3-9", "v", List.of(3, 9)));
        insert(m, coll, Doc.of("name", "arr-1-20", "v", List.of(1, 20)));
        insert(m, coll, Doc.of("name", "num-5", "v", 5));
        insert(m, coll, Doc.of("name", "empty", "v", List.of()));
        insert(m, coll, Doc.of("name", "null", "v", null));
        insert(m, coll, Doc.of("name", "str-s", "v", "s"));
        insert(m, coll, Doc.of("name", "arr-a-2", "v", List.of("a", 2)));
        insert(m, coll, Doc.of("name", "arr-true-4", "v", List.of(true, 4)));
        insert(m, coll, Doc.of("name", "arr-null-6", "v", Arrays.asList(null, 6)));
        insert(m, coll, Doc.of("name", "nested-0", "v", List.of(List.of(0))));
        insert(m, coll, Doc.of("name", "doc", "v", Doc.of("a", 1)));
    }

    /** an array sorts by its smallest element ascending and by its largest element descending; an empty array sorts before null */
    private static void assertArraysSorted(Morphium m, String coll, String how) throws Exception {
        // ascending by: [] | null, null (of [null, 6]) | 1 (of [1, 20]) | 2 (of [a, 2]) | 3 (of [3, 9]) | 4 (of [true, 4]) | 5 | "s" | {a: 1} | [0] (of [[0]])
        List<String> asc = List.of("empty", "arr-null-6", "null", "arr-1-20", "arr-a-2", "arr-3-9", "arr-true-4", "num-5", "str-s", "doc", "nested-0");
        // descending by: true (of [true, 4]) | [0] | {a: 1} | "s" | "a" (of [a, 2]) | 20 | 9 | 6 (of [null, 6]) | 5 | null | []
        List<String> desc = List.of("arr-true-4", "nested-0", "doc", "str-s", "arr-a-2", "arr-1-20", "arr-3-9", "arr-null-6", "num-5", "null", "empty");
        assertEquals(asc, names(find(m, coll, Doc.of(), Doc.of("v", 1, "name", 1))), how + ": find ascending");
        assertEquals(desc, names(find(m, coll, Doc.of(), Doc.of("v", -1, "name", 1))), how + ": find descending");
        assertEquals(asc.subList(2, 7), names(find(m, coll, Doc.of(), Doc.of("v", 1, "name", 1), 2, 5)), how + ": find ascending, skip 2, limit 5");
        assertEquals(desc.subList(0, 6), names(find(m, coll, Doc.of(), Doc.of("v", -1, "name", 1), 0, 6)), how + ": find descending, limit 6");
        assertEquals(asc, names(aggregate(m, coll, List.of(Doc.of("$sort", Doc.of("v", 1, "name", 1))))), how + ": $sort ascending");
        assertEquals(desc, names(aggregate(m, coll, List.of(Doc.of("$sort", Doc.of("v", -1, "name", 1))))), how + ": $sort descending");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anArraySortsByItsSmallestOrLargestElement(Morphium m) throws Exception {
        try (m) {
            fillArrays(m, COLL);
            assertArraysSorted(m, COLL, "collection scan");
            createIndex(m, COLL, Doc.of("v", 1));
            assertArraysSorted(m, COLL, "index on v");
        }
    }

    // ---- $push with $sort, and the operators of the aggregation that order values ------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void pushWithSortOrdersAnArrayOfSeveralTypes(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", 1, "arr", List.of()));
            insert(m, COLL, Doc.of("_id", 2, "arr", List.of()));
            insert(m, COLL, Doc.of("_id", 3, "arr", List.of()));
            List<Object> values = Arrays.asList(true, "b", Doc.of("a", 1), 2.5, List.of(1, 2), null, b(7), new Date(5), 1, "a", List.of(0, 9), false, 3L);
            update(m, COLL, Doc.of("_id", 1), Doc.of("$push", Doc.of("arr", Doc.of("$each", values, "$sort", 1))));
            update(m, COLL, Doc.of("_id", 2), Doc.of("$push", Doc.of("arr", Doc.of("$each", values, "$sort", -1))));
            // in an array the elements are compared as they are: an array is an array, not its smallest element
            List<String> asc = List.of("null", "num:1", "num:2.5", "num:3", "str:a", "str:b", "doc:a=num:1", "[num:0, num:9]", "[num:1, num:2]", "bin[7]", "bool:false", "bool:true", "date:5");
            assertEquals(asc, ((List<?>) find(m, COLL, Doc.of("_id", 1), Doc.of("_id", 1)).get(0).get("arr")).stream().map(MixedTypeSortParityTest::text).toList(), "$sort: 1");
            assertEquals(reversed(asc), ((List<?>) find(m, COLL, Doc.of("_id", 2), Doc.of("_id", 1)).get(0).get("arr")).stream().map(MixedTypeSortParityTest::text).toList(), "$sort: -1");
            // by a field of the elements
            List<Object> docs = List.of(Doc.of("n", "s", "k", "x"), Doc.of("n", "t", "k", true), Doc.of("n", "u", "k", 3), Doc.of("n", "v"), Doc.of("n", "w", "k", Doc.of("z", 1)), Doc.of("n", "x", "k", 2.5));
            update(m, COLL, Doc.of("_id", 3), Doc.of("$push", Doc.of("arr", Doc.of("$each", docs, "$sort", Doc.of("k", 1)))));
            List<?> sorted = (List<?>) find(m, COLL, Doc.of("_id", 3), Doc.of("_id", 1)).get(0).get("arr");
            assertEquals(List.of("v", "x", "u", "s", "w", "t"), sorted.stream().map(e -> ((Map<?, ?>) e).get("n")).toList(), "$sort: {k: 1}");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theAggregationOrdersValuesOfSeveralTypes(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("name", "a", "g", 1, "v", "text", "arr", Arrays.asList(true, "b", Doc.of("a", 1), 2.5, null, 1, "a")));
            insert(m, COLL, Doc.of("name", "b", "g", 1, "v", 7, "arr", List.of()));
            insert(m, COLL, Doc.of("name", "c", "g", 1, "v", Doc.of("a", 1), "arr", List.of()));
            insert(m, COLL, Doc.of("name", "d", "g", 1, "v", true, "arr", List.of()));
            insert(m, COLL, Doc.of("name", "e", "g", 1, "v", 2.5, "arr", List.of()));
            // $sortArray
            Map<String, Object> first = aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("name", "a")),
                                                  Doc.of("$project", Doc.of("up", Doc.of("$sortArray", Doc.of("input", "$arr", "sortBy", 1)), "down", Doc.of("$sortArray", Doc.of("input", "$arr", "sortBy", -1)))))).get(0);
            List<String> asc = List.of("null", "num:1", "num:2.5", "str:a", "str:b", "doc:a=num:1", "bool:true");
            assertEquals(asc, ((List<?>) first.get("up")).stream().map(MixedTypeSortParityTest::text).toList(), "$sortArray ascending");
            assertEquals(reversed(asc), ((List<?>) first.get("down")).stream().map(MixedTypeSortParityTest::text).toList(), "$sortArray descending");
            // the accumulators $min and $max
            Map<String, Object> group = aggregate(m, COLL, List.of(Doc.of("$group", Doc.of("_id", "$g", "min", Doc.of("$min", "$v"), "max", Doc.of("$max", "$v"))))).get(0);
            assertEquals("num:2.5", text(group.get("min")), "$min of a $group: the smallest number");
            assertEquals("bool:true", text(group.get("max")), "$max of a $group: the boolean is the last type");
            // the comparison expressions: by the type, then by the value
            List<Map<String, Object>> lt = aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("$expr", Doc.of("$lt", List.of("$v", "a")))), Doc.of("$sort", Doc.of("name", 1))));
            assertEquals(List.of("b", "e"), names(lt), "$expr $lt a string: the numbers");
            List<Map<String, Object>> gt = aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("$expr", Doc.of("$gt", List.of("$v", "a")))), Doc.of("$sort", Doc.of("name", 1))));
            assertEquals(List.of("a", "c", "d"), names(gt), "$expr $gt a string: the larger string, the document, the boolean");
            List<Map<String, Object>> cmp = aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("name", 1)), Doc.of("$project", Doc.of("name", 1, "c", Doc.of("$cmp", List.of("$v", 7))))));
            assertEquals(List.of(1, 0, 1, 1, -1), cmp.stream().map(d -> ((Number) d.get("c")).intValue()).toList(), "$cmp with the number 7");
            // the expressions $min and $max over an array
            Map<String, Object> minMax = aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("name", "a")), Doc.of("$project", Doc.of("lo", Doc.of("$min", "$arr"), "hi", Doc.of("$max", "$arr"))))).get(0);
            assertEquals("num:1", text(minMax.get("lo")), "$min of an array: null is left out");
            assertEquals("bool:true", text(minMax.get("hi")), "$max of an array");
            // a window sorted by the mixed field
            List<Map<String, Object>> window = aggregate(m, COLL, List.of(Doc.of("$setWindowFields", Doc.of("sortBy", Doc.of("v", 1), "output", Doc.of("pos", Doc.of("$documentNumber", Doc.of())))),
                                               Doc.of("$sort", Doc.of("pos", 1))));
            assertEquals(List.of("e", "b", "a", "c", "d"), names(window), "$setWindowFields sortBy");
        }
    }
}
