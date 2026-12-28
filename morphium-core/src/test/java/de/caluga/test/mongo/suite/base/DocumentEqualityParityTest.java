package de.caluga.test.mongo.suite.base;

import java.util.HashMap;
import java.util.LinkedHashMap;
import de.caluga.test.mongo.suite.data.EmbeddedObject;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * GH-401: a document as an operand is equal as a whole only: the same keys in the same order, numbers by value at every
 * depth. Every expectation is the answer of MongoDB 9.
 */
@Tag("core")
public class DocumentEqualityParityTest extends MultiDriverTestBase {

    private static final String COLL = "document_equality_parity";

    private interface Command<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T with(Morphium m, Command<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static final Object MISSING = new Object();

    private static Map<String, Object> d(Object... keyValues) {
        Map<String, Object> ret = Doc.of();

        for (int i = 0; i < keyValues.length; i += 2) {
            ret.put((String) keyValues[i], keyValues[i + 1]);
        }

        return ret;
    }

    private static List<Object> list(Object... v) {
        return Arrays.asList(v);
    }

    /** the values get the ids 1, 2, ... */
    private static void fill(Morphium m, Map<String, Object> index, Object... values) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute());

        if (index != null) {
            with(m, con -> new CreateIndexesCommand(con).addIndex(index, Doc.of("name", "idx")).setDb(m.getDatabase()).setColl(COLL).execute());
        }

        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < values.length; i++) {
            docs.add(values[i] == MISSING ? d("_id", i + 1) : d("_id", i + 1, "f", values[i]));
        }

        insert(m, docs);
    }

    private static void insert(Morphium m, List<Map<String, Object>> docs) throws Exception {
        if (docs.isEmpty()) {
            return;
        }

        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setDocuments(docs).execute());
    }

    private static List<Map<String, Object>> query(Morphium m, Map<String, Object> filter) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).execute());
    }

    private static List<Integer> find(Morphium m, Map<String, Object> filter) throws Exception {
        return query(m, filter).stream().map(doc -> ((Number) doc.get("_id")).intValue()).sorted().collect(Collectors.toList());
    }

    private static void check(Morphium m, String key, Object condition, Integer... ids) throws Exception {
        assertEquals(Arrays.asList(ids), find(m, d(key, condition)), key + " " + condition);
    }

    private static void update(Morphium m, Map<String, Object> update) throws Exception {
        with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
             .addUpdate(Doc.of("q", Doc.of(), "u", update, "multi", false)).execute());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDocumentOperandIsEqualAsAWholeOnly(Morphium m) throws Exception {
        try (m) {
            for (Map<String, Object> index : Arrays.<Map<String, Object>>asList(null, d("f", 1), d("f.a", 1))) {
                fill(m, index, d("a", 1), d("a", 1, "b", 2), d("b", 2, "a", 1), list(d("a", 1), d("a", 1, "b", 2)), d(), d("a", 1L), MISSING,
                     d("a", d("c", list(1, d("d", null)))), d("a", d("c", list(1.0, d("d", null)))), list(list(d("a", 1))));
                check(m, "f", d("a", 1), 1, 4, 6);
                check(m, "f", d("a", 1.0), 1, 4, 6);
                check(m, "f", d("a", 1, "b", 2), 2, 4);
                check(m, "f", d("b", 2, "a", 1), 3);
                check(m, "f", d(), 5);
                check(m, "f", d("a", d("c", list(1L, d("d", null)))), 8, 9);
                check(m, "f", d("a", d("c", list(1, d()))));
                check(m, "f", d("a", null));
                check(m, "f", list(d("a", 1.0)), 10);
                check(m, "f", list(d("a", 1L), d("a", 1, "b", 2)), 4);
                check(m, "f", list(d("a", 1), d("b", 2, "a", 1)));
                check(m, "f", d("$eq", d("a", 1)), 1, 4, 6);
                check(m, "f", d("$ne", d("a", 1)), 2, 3, 5, 7, 8, 9, 10);
                check(m, "f", d("$in", list(d("a", 1))), 1, 4, 6);
                check(m, "f", d("$in", list(d(), d("b", 2, "a", 1L))), 3, 5);
                check(m, "f", d("$nin", list(d("a", 1))), 2, 3, 5, 7, 8, 9, 10);
                check(m, "f", d("$all", list(d("a", 1))), 1, 4, 6);
                check(m, "f", d("$all", list(d())), 5);
                check(m, "f", d("$all", list(d("a", 1), d("a", 1.0, "b", 2))), 4);
                check(m, "f", d("$not", d("$eq", d("a", 1))), 2, 3, 5, 7, 8, 9, 10);
                check(m, "f", d("$elemMatch", d("$eq", d("a", 1))), 4);
                check(m, "f", d("$elemMatch", d("$in", list(d("a", 1, "b", 2)))), 4);
                check(m, "f.a", d("c", list(1, d("d", null))), 8, 9);
                check(m, "f.a", d("$in", list(d("c", list(1, d("d", null))))), 8, 9);
                check(m, "f.0", d("a", 1), 4);
                check(m, "f.a.c", list(1, d("d", null)), 8, 9);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rangesOnDocumentsFollowTheOrderOfTheKeys(Morphium m) throws Exception {
        try (m) {
            fill(m, null, d("a", 1), d("a", 1, "b", 2), d("b", 2, "a", 1), d(), d("a", 2), 5, "x");
            check(m, "f", d("$gt", d("a", 1)), 2, 3, 5);
            check(m, "f", d("$gte", d("a", 1.0)), 1, 2, 3, 5);
            check(m, "f", d("$lt", d("a", 1)), 4);
            check(m, "f", d("$lte", d("a", 1L)), 1, 4);
            check(m, "f", d("$gt", d()), 1, 2, 3, 5);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDocumentAsIdIsEqualAsAWhole(Morphium m) throws Exception {
        try (m) {
            fill(m, null);
            insert(m, list2(d("_id", d("a", 1, "b", 2), "x", 1), d("_id", d("b", 2, "a", 1), "x", 2)));
            assertEquals(List.of(1), xs(m, d("_id", d("a", 1L, "b", 2))));
            assertEquals(List.of(2), xs(m, d("_id", d("$in", list(d("b", 2, "a", 1))))));
            assertEquals(List.of(), xs(m, d("_id", d("a", 1))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aUniqueIndexTellsDocumentsApartAsAQueryDoes(Morphium m) throws Exception {
        try (m) {
            fill(m, null);
            with(m, con -> new CreateIndexesCommand(con).addIndex(d("f", 1), Doc.of("name", "idx", "unique", true)).setDb(m.getDatabase()).setColl(COLL).execute());
            insert(m, list2(d("_id", 1, "f", d("a", 1, "b", 2)), d("_id", 2, "f", d("b", 2, "a", 1))));
            assertThrows(Exception.class, () -> insert(m, List.of(d("_id", 3, "f", d("a", 1L, "b", 2.0)))));
            assertEquals(List.of(1, 2), find(m, d()));
        }
    }

    private static List<Map<String, Object>> list2(Map<String, Object> a, Map<String, Object> b) {
        return Arrays.asList(a, b);
    }

    private static List<Integer> xs(Morphium m, Map<String, Object> filter) throws Exception {
        return query(m, filter).stream().map(doc -> ((Number) doc.get("x")).intValue()).sorted().collect(Collectors.toList());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStoredDocumentKeepsTheOrderOfItsKeys(Morphium m) throws Exception {
        try (m) {
            fill(m, null);
            insert(m, List.of(d("_id", 1, "z", 1, "f", d("d", 1, "c", list(d("y", 1, "b", 2))))));
            assertEquals("[d, c]", keys(query(m, d()).get(0).get("f")));
            update(m, d("$set", d("f.a", 1, "f.d", 5)));
            Map<?, ?> f = (Map<?, ?>) query(m, d()).get(0).get("f");
            assertEquals("[d, c, a]", keys(f));
            assertEquals("[y, b]", keys(((List<?>) f.get("c")).get(0)));
            assertEquals(List.of(1), find(m, d("f", d("d", 5, "c", list(d("y", 1, "b", 2)), "a", 1))));
            // the same fields in another order are another document
            update(m, d("$set", d("f", d("a", 1, "c", list(d("y", 1, "b", 2)), "d", 5))));
            assertEquals("[a, c, d]", keys(query(m, d()).get(0).get("f")));
            assertEquals(List.of(), find(m, d("f", d("d", 5, "c", list(d("y", 1, "b", 2)), "a", 1))));
        }
    }

    private static String keys(Object doc) {
        return ((Map<?, ?>) doc).keySet().toString();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void deleteWithAnEmptyDocumentAsValueRemovesThoseOnly(Morphium m) throws Exception {
        try (m) {
            fill(m, null, d("a", 1), d(), 1, MISSING);
            with(m, con -> new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                 .addDelete(Doc.of("q", d("f", d()), "limit", 0)).execute());
            assertEquals(List.of(1, 3, 4), find(m, d()));
        }
    }

    private static Object[] elements() {
        return new Object[] {d("a", 1), d("a", 1, "b", 2), d("b", 2, "a", 1), d("a", 1L), d(), 1, list(d("a", 1))};
    }

    private static void pulled(Morphium m, Map<String, Object> update, Object... left) throws Exception {
        fill(m, null, (Object) Arrays.asList(elements()));
        update(m, update);
        assertEquals(normalized(Arrays.asList(left)), normalized(query(m, d()).get(0).get("f")), update.toString());
    }

    /** keys in their order, every number as an int */
    private static String normalized(Object o) {
        if (o instanceof Map<?, ?> map) {
            return map.entrySet().stream().map(e -> e.getKey() + "=" + normalized(e.getValue())).collect(Collectors.joining(",", "{", "}"));
        }

        if (o instanceof List<?> l) {
            return l.stream().map(DocumentEqualityParityTest::normalized).collect(Collectors.joining(",", "[", "]"));
        }

        return o instanceof Number n ? Integer.toString(n.intValue()) : String.valueOf(o);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void pullPullAllAndAddToSet(Morphium m) throws Exception {
        try (m) {
            Object ab = d("a", 1, "b", 2);
            Object ba = d("b", 2, "a", 1);
            Object nested = list(d("a", 1));
            // a document without operators is a filter on the fields of the elements that are documents
            pulled(m, d("$pull", d("f", d("a", 1))), d(), 1, nested);
            pulled(m, d("$pull", d("f", d())), 1, nested);
            // with operators an element answers like a field: an array is looked into
            pulled(m, d("$pull", d("f", d("$eq", d("a", 1)))), ab, ba, d(), 1);
            // with operators an element answers like a field: an array is looked into
            pulled(m, d("$pull", d("f", d("$in", list(d("a", 1))))), ab, ba, d(), 1);
            pulled(m, d("$pullAll", d("f", list(d("a", 1)))), ab, ba, d(), 1, nested);
            pulled(m, d("$pullAll", d("f", list(ba, d()))), d("a", 1), ab, d("a", 1), 1, nested);
            pulled(m, d("$addToSet", d("f", d("a", 1.0))), elements());
            Object[] withNew = Arrays.copyOf(elements(), 9);
            withNew[7] = d("b", 1, "a", 2);
            withNew[8] = d("a", 5);
            pulled(m, d("$addToSet", d("f", d("$each", list(d("b", 1, "a", 2), d("a", 1L), d("a", 5), d("a", 5.0))))), withNew);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void distinctGroupAndExpressionsCompareTheSameWay(Morphium m) throws Exception {
        try (m) {
            fill(m, null, d("a", 1, "b", 2), d("b", 2, "a", 1), d("a", 1L, "b", 2), d("a", 1), d("a", 1.0));
            List<?> values = with(m, con -> new DistinctMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setKey("f").execute());
            assertEquals(List.of("{a=1,b=2}", "{a=1}", "{b=2,a=1}"), values.stream().map(DocumentEqualityParityTest::normalized).sorted().collect(Collectors.toList()));
            List<Map<String, Object>> groups = with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                                               .setPipeline(List.of(d("$group", d("_id", "$f", "n", d("$sum", 1))))).execute());
            assertEquals(List.of("{a=1,b=2}2", "{a=1}2", "{b=2,a=1}1"),
                         groups.stream().map(g -> normalized(g.get("_id")) + normalized(g.get("n"))).sorted().collect(Collectors.toList()));
            check(m, "$expr", d("$eq", list("$f", d("a", 1, "b", 2))), 1, 3);
            check(m, "$expr", d("$in", list("$f", list(d("a", 1, "b", 2)))), 1, 3);
        }
    }

    /** what Morphium itself sends as a document operand is equal to what it stored */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anEmbeddedObjectAndAMapFieldAreFoundByEquals(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Holder.class);
            Holder h = new Holder();
            h.embedded = new EmbeddedObject("n", "v", 5);
            h.values = new LinkedHashMap<>();
            h.values.put("z", 1);
            h.values.put("a", 2);
            m.store(h);
            assertEquals(1, m.createQueryFor(Holder.class).f("embedded").eq(m.getMapper().serialize(new EmbeddedObject("n", "v", 5))).countAll());
            // the mapper stores a map in the order of a HashMap, so that is the order a query has to send
            assertEquals(1, m.createQueryFor(Holder.class).f("values").eq(new HashMap<>(h.values)).countAll());
            assertEquals(0, m.createQueryFor(Holder.class).f("embedded").eq(m.getMapper().serialize(new EmbeddedObject("n", "other", 5))).countAll());
        }
    }

    @Entity
    public static class Holder {
        @Id
        MorphiumId id;
        EmbeddedObject embedded;
        Map<String, Integer> values;
    }
}
