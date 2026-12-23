package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-137: a {@code byte[]} (BSON binary, subtype 0) is a value, not an object. Every expectation in this class
 * is what mongod 8 answers; the InMemoryDriver has to answer the same, also when the array of the filter is
 * equal to the stored one and not the same object. That is why every filter value comes from {@link #b(int...)},
 * which builds a new array on every call, and why the documents are written with raw commands: the wire driver
 * encodes them, the InMemoryDriver keeps what it was given.
 *
 * <p>mongod orders binaries by length first, then by subtype, then by the bytes as unsigned values, and a range
 * operator only matches values of the type of its operand (type bracketing).
 */
@Tag("core")
public class ByteArrayValueParityTest extends MultiDriverTestBase {

    private static final String COLL = "byte_array_value_parity";

    @Entity(collectionName = "byte_array_value_parity_entity")
    public static class BinaryHolder {
        @Id
        public MorphiumId id;
        public String name;
        public byte[] bytes;
        public List<byte[]> chunks;
    }

    /** a NEW array on every call */
    private static byte[] b(int... v) {
        byte[] r = new byte[v.length];

        for (int i = 0; i < v.length; i++) {
            r[i] = (byte) v[i];
        }

        return r;
    }

    // ---- raw commands ------------------------------------------------------------------------------------------------------

    private static void insert(Morphium m, String coll, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static List<Map<String, Object>> find(Morphium m, String coll, Map<String, Object> filter, Map<String, Object> sort) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setFilter(filter);

        if (sort != null) {
            find.setSort(sort);
        }

        try {
            return find.execute();
        } finally {
            find.releaseConnection();
        }
    }

    private static Map<String, Object> update(Morphium m, String coll, Map<String, Object> filter, Map<String, Object> update, boolean upsert, boolean multi) throws Exception {
        UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            upd.addUpdate(filter, update, null, upsert, multi, null, null, null);
            return upd.execute();
        } finally {
            upd.releaseConnection();
        }
    }

    private static int delete(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        DeleteMongoCommand del = new DeleteMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            del.addDelete(Doc.of(filter), 0, null, null);
            return ((Number) del.execute().get("n")).intValue();
        } finally {
            del.releaseConnection();
        }
    }

    private static List<Object> distinct(Morphium m, String coll, String key) throws Exception {
        DistinctMongoCommand d = new DistinctMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setKey(key);

        try {
            return d.execute();
        } finally {
            d.releaseConnection();
        }
    }

    private static List<Map<String, Object>> aggregate(Morphium m, String coll, List<Map<String, Object>> pipeline) throws Exception {
        AggregateMongoCommand agg = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setPipeline(pipeline);

        try {
            return agg.execute();
        } finally {
            agg.releaseConnection();
        }
    }

    private static void createIndex(Morphium m, String coll, Map<String, Object> key, boolean unique) throws Exception {
        CreateIndexesCommand idx = new CreateIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            idx.addIndex(key, unique ? Doc.of("unique", true) : Doc.of());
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

    private static int count(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        CountMongoCommand c = new CountMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setQuery(filter);

        try {
            return c.getCount();
        } finally {
            c.releaseConnection();
        }
    }

    /** true when the write is refused as a duplicate key (E11000) */
    private static boolean refusedAsDuplicate(Callable<?> write) {
        try {
            write.call();
            return false;
        } catch (Exception e) {
            StringBuilder all = new StringBuilder();

            for (Throwable t = e; t != null && t != t.getCause(); t = t.getCause()) {
                all.append(t.getMessage()).append(' ');
            }

            String msg = all.toString().toLowerCase();
            assertTrue(msg.contains("11000") || msg.contains("duplicate"), "refused, and not as a duplicate key: " + all);
            return true;
        }
    }

    private static String text(Object o) {
        if (o instanceof byte[] x) {
            return "bin" + Arrays.toString(x);
        }

        if (o instanceof Collection<?> c) {
            return c.stream().map(ByteArrayValueParityTest::text).collect(Collectors.joining(", ", "[", "]"));
        }

        return String.valueOf(o);
    }

    private static List<String> names(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> (String) d.get("name")).collect(Collectors.toList());
    }

    private static List<String> sortedNames(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> (String) d.get("name")).sorted().collect(Collectors.toList());
    }

    /**
     * The documents every query test asks: six binaries (two of them equal), and a string, a number, a null and
     * a missing field, which a range on a binary must not match.
     */
    private static void fill(Morphium m, String coll) throws Exception {
        fill(m, coll, null);
    }

    /** as {@link #fill(Morphium, String)}, without the document of that name */
    private static void fill(Morphium m, String coll, String without) throws Exception {
        drop(m, coll);
        String skip = String.valueOf(without);
        insertUnless(skip, m, coll, Doc.of("_id", 1, "name", "abc", "bytes", b(1, 2, 3)));
        insertUnless(skip, m, coll, Doc.of("_id", 2, "name", "abc-twin", "bytes", b(1, 2, 3)));
        insertUnless(skip, m, coll, Doc.of("_id", 3, "name", "abd", "bytes", b(1, 2, 4)));
        insertUnless(skip, m, coll, Doc.of("_id", 4, "name", "empty", "bytes", b()));
        insertUnless(skip, m, coll, Doc.of("_id", 5, "name", "four-zeros", "bytes", b(0, 0, 0, 0)));
        insertUnless(skip, m, coll, Doc.of("_id", 6, "name", "high-bit", "bytes", b(0x80, 0, 0)));
        insertUnless(skip, m, coll, Doc.of("_id", 7, "name", "one", "bytes", b(2)));
        insertUnless(skip, m, coll, Doc.of("_id", 8, "name", "z-string", "bytes", "abc"));
        insertUnless(skip, m, coll, Doc.of("_id", 9, "name", "z-number", "bytes", 5));
        insertUnless(skip, m, coll, Doc.of("_id", 10, "name", "z-null", "bytes", null));
        insertUnless(skip, m, coll, Doc.of("_id", 11, "name", "z-missing"));
    }

    private static void insertUnless(String skip, Morphium m, String coll, Map<String, Object> doc) throws Exception {
        if (!skip.equals(doc.get("name"))) {
            insert(m, coll, doc);
        }
    }

    /**
     * A sort: null and missing first, then numbers, strings, and binaries by length and then by the unsigned bytes. The collection holds the string OR the number next to the
     * binaries, never both: a sort over a field that holds a string and a number is refused by the InMemoryDriver whatever else the field holds (compareSortValues casts one to
     * the other, MOR-151), which is no question of a byte[].
     */
    private static void assertSort(Morphium m, String coll, String how) throws Exception {
        boolean string = !find(m, coll, Doc.of("name", "z-string"), null).isEmpty();
        String other = string ? "z-string" : "z-number";
        assertEquals(List.of("z-missing", "z-null", other, "empty", "one", "abc", "abc-twin", "abd", "high-bit", "four-zeros"),
                     names(find(m, coll, Doc.of(), Doc.of("bytes", 1, "name", 1))), how + ": sort ascending next to " + other);
        assertEquals(List.of("four-zeros", "high-bit", "abd", "abc", "abc-twin", "one", "empty", other, "z-missing", "z-null"),
                     names(find(m, coll, Doc.of(), Doc.of("bytes", -1, "name", 1))), how + ": sort descending next to " + other);
        assertEquals(List.of("abd", "high-bit", "four-zeros"), names(find(m, coll, Doc.of("bytes", Doc.of("$gt", b(1, 2, 3))), Doc.of("bytes", 1))), how + ": a range, sorted");
        assertEquals(List.of("four-zeros", "high-bit"), names(find(m, coll, Doc.of("bytes", Doc.of("$gt", b(1, 2, 4))), Doc.of("bytes", -1))), how + ": a range, sorted descending");
    }

    private static void assertQueries(Morphium m, String coll, String how) throws Exception {
        // equality
        assertEquals(List.of("abc", "abc-twin"), sortedNames(find(m, coll, Doc.of("bytes", b(1, 2, 3)), null)), how + ": implicit equality");
        assertEquals(List.of("abc", "abc-twin"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$eq", b(1, 2, 3))), null)), how + ": $eq");
        assertEquals(List.of("empty"), sortedNames(find(m, coll, Doc.of("bytes", b()), null)), how + ": equality with the empty array");
        assertEquals(List.of(), sortedNames(find(m, coll, Doc.of("bytes", b(1, 2)), null)), how + ": a prefix is not equal");
        // $ne: everything else, also the other types and the missing field
        assertEquals(List.of("abd", "empty", "four-zeros", "high-bit", "one", "z-missing", "z-null", "z-number", "z-string"),
                     sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$ne", b(1, 2, 3))), null)), how + ": $ne");
        assertEquals(List.of("abd", "empty", "four-zeros", "high-bit", "one", "z-missing", "z-null", "z-number", "z-string"),
                     sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$not", Doc.of("$eq", b(1, 2, 3)))), null)), how + ": $not $eq");
        // $in, $nin
        assertEquals(List.of("abc", "abc-twin", "one"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$in", List.of(b(1, 2, 3), b(2), b(9, 9)))), null)), how + ": $in");
        assertEquals(List.of("abd", "z-string"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$in", List.of(b(1, 2, 4), "abc"))), null)), how + ": $in with two types");
        assertEquals(List.of("abd", "empty", "four-zeros", "high-bit", "z-missing", "z-null", "z-number", "z-string"),
                     sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$nin", List.of(b(1, 2, 3), b(2)))), null)), how + ": $nin");
        // ranges: length first, then the bytes as unsigned values; only binaries match
        assertEquals(List.of("abd", "four-zeros", "high-bit"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$gt", b(1, 2, 3))), null)), how + ": $gt");
        assertEquals(List.of("abc", "abc-twin", "abd", "four-zeros", "high-bit"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$gte", b(1, 2, 3))), null)), how + ": $gte");
        assertEquals(List.of("empty", "one"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$lt", b(1, 2, 3))), null)), how + ": $lt");
        assertEquals(List.of("abc", "abc-twin", "empty", "one"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$lte", b(1, 2, 3))), null)), how + ": $lte");
        assertEquals(List.of("abc", "abc-twin"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$gte", b(1, 2, 3), "$lte", b(1, 2, 3))), null)), how + ": $gte and $lte with the value");
        assertEquals(List.of("abc", "abc-twin", "abd"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$gt", b(2), "$lt", b(0x80, 0, 0))), null)), how + ": $gt and $lt");
        assertEquals(List.of("four-zeros", "high-bit"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$gt", b(0x7f, 0xff, 0xff))), null)), how + ": 0x80 is larger than 0x7f");
        assertEquals(List.of("empty"), sortedNames(find(m, coll, Doc.of("bytes", Doc.of("$lt", b(0))), null)), how + ": only the empty array is smaller than one byte");
        // distinct: equal arrays are one value. The null of "z-null" is left out: mongod answers it, the InMemoryDriver drops a null of any field (not a question of a byte[]).
        List<String> distinct = distinct(m, coll, "bytes").stream().filter(v -> v != null).map(ByteArrayValueParityTest::text).sorted().collect(Collectors.toList());
        assertEquals(List.of("5", "abc", "bin[-128, 0, 0]", "bin[0, 0, 0, 0]", "bin[1, 2, 3]", "bin[1, 2, 4]", "bin[2]", "bin[]"), distinct, how + ": distinct holds every value once");
    }

    // ---- queries -----------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void queriesCompareAByteArrayByContent(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL);
            assertQueries(m, COLL, "collection scan");
            fill(m, COLL, "z-number");
            assertSort(m, COLL, "collection scan");
            fill(m, COLL, "z-string");
            assertSort(m, COLL, "collection scan");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void queriesCompareAByteArrayByContentWithAnIndex(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL);
            createIndex(m, COLL, Doc.of("bytes", 1), false);
            assertQueries(m, COLL, "index on bytes");
            // the same when the index is filled by the inserts and not built over existing documents
            drop(m, COLL + "_idx");
            createIndex(m, COLL + "_idx", Doc.of("bytes", 1), false);

            for (Map<String, Object> d : find(m, COLL, Doc.of(), Doc.of("_id", 1))) {
                insert(m, COLL + "_idx", d);
            }

            assertQueries(m, COLL + "_idx", "index on bytes, filled by inserts");

            for (String without : List.of("z-number", "z-string")) {
                fill(m, COLL, without);
                createIndex(m, COLL, Doc.of("bytes", 1), false);
                assertSort(m, COLL, "index on bytes");
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void countDeleteAndFindAndModifyFindAnEqualArray(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL);
            assertEquals(2, count(m, COLL, Doc.of("bytes", b(1, 2, 3))), "count");
            FindAndModifyMongoCommand fam = new FindAndModifyMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL)
            .setQuery(Doc.of("bytes", b(1, 2, 4))).setUpdate(Doc.of("$set", Doc.of("seen", true))).setNewFlag(true);

            try {
                Map<String, Object> got = fam.execute();
                assertNotNull(got, "findAndModify finds the document by an equal array");
                assertEquals("abd", got.get("name"));
                assertEquals(Boolean.TRUE, got.get("seen"));
            } finally {
                fam.releaseConnection();
            }

            Map<String, Object> upd = update(m, COLL, Doc.of("bytes", b(1, 2, 3)), Doc.of("$set", Doc.of("seen", true)), false, true);
            assertEquals(2, ((Number) upd.get("n")).intValue(), "a multi update by an equal array matches both documents");
            assertEquals(2, delete(m, COLL, Doc.of("bytes", b(1, 2, 3))), "delete by an equal array");
            assertEquals(0, find(m, COLL, Doc.of("bytes", b(1, 2, 3)), null).size());
            assertEquals(9, find(m, COLL, Doc.of(), null).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUpsertByAnEqualArrayUpdatesTheDocumentItInserted(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            update(m, COLL, Doc.of("bytes", b(7, 7)), Doc.of("$inc", Doc.of("n", 1)), true, false);
            update(m, COLL, Doc.of("bytes", b(7, 7)), Doc.of("$inc", Doc.of("n", 1)), true, false);
            List<Map<String, Object>> all = find(m, COLL, Doc.of(), null);
            assertEquals(1, all.size(), "the second upsert finds what the first one inserted");
            assertEquals(2, ((Number) all.get(0).get("n")).intValue());
            assertEquals("bin[7, 7]", text(all.get(0).get("bytes")), "the upsert takes the array of the filter into the new document");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUpdateToAnEqualArrayModifiesNothing(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", 1, "bytes", b(1, 2, 3), "chunks", new ArrayList<>(List.of(b(1), b(2))), "sub", Doc.of("bytes", b(4, 5)), "n", 1));
            Map<String, Object> r = update(m, COLL, Doc.of("_id", 1), Doc.of("$set", Doc.of("bytes", b(1, 2, 3))), false, false);
            assertEquals(1, ((Number) r.get("n")).intValue());
            assertEquals(0, ((Number) r.get("nModified")).intValue(), "$set of an equal array");
            r = update(m, COLL, Doc.of("_id", 1), Doc.of("$set", Doc.of("chunks", List.of(b(1), b(2)), "sub", Doc.of("bytes", b(4, 5)))), false, false);
            assertEquals(0, ((Number) r.get("nModified")).intValue(), "$set of an equal list of arrays and of an equal sub-document");
            r = update(m, COLL, Doc.of("_id", 1), Doc.of("$set", Doc.of("sub.bytes", b(4, 5))), false, false);
            assertEquals(0, ((Number) r.get("nModified")).intValue(), "$set of an equal array below a sub-document");
            r = update(m, COLL, Doc.of("_id", 1), Doc.of("$set", Doc.of("n", 1)), false, false);
            assertEquals(0, ((Number) r.get("nModified")).intValue(), "$set of another field to its value, in a document that holds arrays");
            r = update(m, COLL, Doc.of("_id", 1), Doc.of("$set", Doc.of("bytes", b(1, 2, 4))), false, false);
            assertEquals(1, ((Number) r.get("nModified")).intValue(), "$set of another array");
            assertEquals("bin[1, 2, 4]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("bytes")));
        }
    }

    // ---- uniqueness --------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aUniqueIndexTreatsEqualArraysAsOneValue(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("bytes", 1), true);
            insert(m, COLL, Doc.of("_id", 1, "bytes", b(1, 2, 3)));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("_id", 2, "bytes", b(1, 2, 3)));
                return null;
            }), "an equal array is a duplicate key");
            insert(m, COLL, Doc.of("_id", 3, "bytes", b(1, 2, 4)));
            insert(m, COLL, Doc.of("_id", 4, "bytes", b(1, 2)));
            assertTrue(refusedAsDuplicate(() -> update(m, COLL, Doc.of("_id", 3), Doc.of("$set", Doc.of("bytes", b(1, 2, 3))), false, false)), "an update to an equal array is a duplicate key");
            assertEquals(3, find(m, COLL, Doc.of(), null).size());
            // the value is free again once its document is gone
            assertEquals(1, delete(m, COLL, Doc.of("bytes", b(1, 2, 3))));
            insert(m, COLL, Doc.of("_id", 5, "bytes", b(1, 2, 3)));
            assertEquals(List.of(5), find(m, COLL, Doc.of("bytes", b(1, 2, 3)), null).stream().map(d -> d.get("_id")).collect(Collectors.toList()));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aCompoundUniqueIndexTreatsEqualArraysAsOneValue(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("owner", 1, "bytes", 1), true);
            insert(m, COLL, Doc.of("_id", 1, "owner", "a", "bytes", b(1, 2, 3)));
            insert(m, COLL, Doc.of("_id", 2, "owner", "b", "bytes", b(1, 2, 3)));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("_id", 3, "owner", "a", "bytes", b(1, 2, 3)));
                return null;
            }), "the same owner and an equal array are a duplicate key");
            assertEquals(2, find(m, COLL, Doc.of(), null).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aByteArrayIsAnId(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", b(1, 2, 3), "name", "first"));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("_id", b(1, 2, 3), "name", "second"));
                return null;
            }), "an equal array is the same _id");
            insert(m, COLL, Doc.of("_id", b(1, 2, 4), "name", "other"));
            assertEquals(List.of("first"), names(find(m, COLL, Doc.of("_id", b(1, 2, 3)), null)), "find by _id");
            assertEquals(List.of("first", "other"), sortedNames(find(m, COLL, Doc.of("_id", Doc.of("$in", List.of(b(1, 2, 3), b(1, 2, 4)))), null)), "$in on _id");
            assertEquals(List.of("other"), names(find(m, COLL, Doc.of("_id", Doc.of("$gt", b(1, 2, 3))), null)), "range on _id");
            assertEquals(List.of("first", "other"), names(find(m, COLL, Doc.of(), Doc.of("_id", 1))), "sort by _id");
            assertEquals(1, ((Number) update(m, COLL, Doc.of("_id", b(1, 2, 3)), Doc.of("$set", Doc.of("name", "renamed")), false, false).get("n")).intValue(), "update by _id");
            assertEquals(List.of("renamed"), names(find(m, COLL, Doc.of("_id", b(1, 2, 3)), null)));
            // an upsert by _id replaces, it does not add a second document
            update(m, COLL, Doc.of("_id", b(1, 2, 3)), Doc.of("$set", Doc.of("name", "upserted")), true, false);
            assertEquals(2, find(m, COLL, Doc.of(), null).size(), "upsert by an equal _id");
            assertEquals(1, delete(m, COLL, Doc.of("_id", b(1, 2, 3))), "delete by _id");
            assertEquals(List.of("other"), names(find(m, COLL, Doc.of(), null)));
        }
    }

    // ---- arrays of binaries ------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anArrayOfByteArraysIsQueriedByContent(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", 1, "name", "one-two", "chunks", new ArrayList<>(List.of(b(1), b(2)))));
            insert(m, COLL, Doc.of("_id", 2, "name", "two-three", "chunks", new ArrayList<>(List.of(b(2), b(3)))));
            insert(m, COLL, Doc.of("_id", 3, "name", "none", "chunks", new ArrayList<>()));
            assertEquals(List.of("one-two"), sortedNames(find(m, COLL, Doc.of("chunks", b(1)), null)), "an element equals the array");
            assertEquals(List.of("one-two", "two-three"), sortedNames(find(m, COLL, Doc.of("chunks", b(2)), null)));
            assertEquals(List.of("one-two"), sortedNames(find(m, COLL, Doc.of("chunks", List.of(b(1), b(2))), null)), "the whole array is equal");
            assertEquals(List.of(), sortedNames(find(m, COLL, Doc.of("chunks", List.of(b(2), b(1))), null)), "the order of the array counts");
            assertEquals(List.of("none", "two-three"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$ne", b(1))), null)), "$ne");
            assertEquals(List.of("one-two", "two-three"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$in", List.of(b(1), b(3)))), null)), "$in");
            assertEquals(List.of("none"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$nin", List.of(b(1), b(3)))), null)), "$nin");
            assertEquals(List.of("one-two"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$all", List.of(b(2), b(1)))), null)), "$all");
            assertEquals(List.of("two-three"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$elemMatch", Doc.of("$eq", b(3)))), null)), "$elemMatch $eq");
            assertEquals(List.of("one-two", "two-three"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$elemMatch", Doc.of("$gte", b(2), "$lt", b(3)))), null)), "$elemMatch range");
            assertEquals(List.of("two-three"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$elemMatch", Doc.of("$in", List.of(b(3), b(9))))), null)), "$elemMatch $in");
            assertEquals(List.of("two-three"), sortedNames(find(m, COLL, Doc.of("chunks", Doc.of("$gt", b(2))), null)), "a range on the elements");
            assertEquals(new TreeSet<>(List.of("bin[1]", "bin[2]", "bin[3]")), distinct(m, COLL, "chunks").stream().map(ByteArrayValueParityTest::text).collect(Collectors.toCollection(TreeSet::new)),
                         "distinct unwinds the array and holds every value once");
            assertEquals(3, distinct(m, COLL, "chunks").size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arrayUpdateOperatorsCompareAByteArrayByContent(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", 1, "chunks", new ArrayList<>(List.of(b(1), b(2)))));
            Map<String, Object> r = update(m, COLL, Doc.of("_id", 1), Doc.of("$addToSet", Doc.of("chunks", b(1))), false, false);
            assertEquals("[bin[1], bin[2]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$addToSet with an equal array adds nothing");
            assertEquals(0, ((Number) r.get("nModified")).intValue(), "$addToSet with an equal array modifies nothing");
            update(m, COLL, Doc.of("_id", 1), Doc.of("$addToSet", Doc.of("chunks", b(3))), false, false);
            assertEquals("[bin[1], bin[2], bin[3]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$addToSet with a new array");
            update(m, COLL, Doc.of("_id", 1), Doc.of("$addToSet", Doc.of("chunks", Doc.of("$each", List.of(b(3), b(4), b(4), b(1))))), false, false);
            assertEquals("[bin[1], bin[2], bin[3], bin[4]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$addToSet $each");
            update(m, COLL, Doc.of("_id", 1), Doc.of("$pull", Doc.of("chunks", b(2))), false, false);
            assertEquals("[bin[1], bin[3], bin[4]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$pull with an equal array");
            update(m, COLL, Doc.of("_id", 1), Doc.of("$pull", Doc.of("chunks", Doc.of("$in", List.of(b(3), b(9))))), false, false);
            assertEquals("[bin[1], bin[4]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$pull $in");
            update(m, COLL, Doc.of("_id", 1), Doc.of("$pull", Doc.of("chunks", Doc.of("$gte", b(4)))), false, false);
            assertEquals("[bin[1]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$pull with a range");
            update(m, COLL, Doc.of("_id", 1), Doc.of("$push", Doc.of("chunks", Doc.of("$each", List.of(b(5), b(1), b(6))))), false, false);
            update(m, COLL, Doc.of("_id", 1), Doc.of("$pullAll", Doc.of("chunks", List.of(b(1), b(6)))), false, false);
            assertEquals("[bin[5]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "$pullAll removes every equal array");
            // the positional operator finds the element by an equal array
            update(m, COLL, Doc.of("_id", 1), Doc.of("$push", Doc.of("chunks", b(7))), false, false);
            update(m, COLL, Doc.of("_id", 1, "chunks", b(7)), Doc.of("$set", Doc.of("chunks.$", b(8))), false, false);
            assertEquals("[bin[5], bin[8]]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("chunks")), "the positional operator");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void minAndMaxOrderByteArraysLikeTheServer(Morphium m) throws Exception {
        try (m) {
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", 1, "lo", b(1, 2, 3), "hi", b(1, 2, 3)));
            // a shorter array is smaller, whatever its bytes are
            update(m, COLL, Doc.of("_id", 1), Doc.of("$min", Doc.of("lo", b(9)), "$max", Doc.of("hi", b(9))), false, false);
            Map<String, Object> d = find(m, COLL, Doc.of("_id", 1), null).get(0);
            assertEquals("bin[9]", text(d.get("lo")), "$min takes the shorter array");
            assertEquals("bin[1, 2, 3]", text(d.get("hi")), "$max keeps the longer array");
            // the bytes are unsigned
            update(m, COLL, Doc.of("_id", 1), Doc.of("$max", Doc.of("hi", b(0x80, 0, 0))), false, false);
            assertEquals("bin[-128, 0, 0]", text(find(m, COLL, Doc.of("_id", 1), null).get(0).get("hi")), "$max: 0x80 is larger than 0x01");
            Map<String, Object> r = update(m, COLL, Doc.of("_id", 1), Doc.of("$max", Doc.of("hi", b(0x80, 0, 0))), false, false);
            assertEquals(0, ((Number) r.get("nModified")).intValue(), "$max with an equal array modifies nothing");
        }
    }

    // ---- aggregation -------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aggregationComparesAByteArrayByContent(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL);
            // $match
            assertEquals(List.of("abc", "abc-twin"), sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("bytes", b(1, 2, 3)))))), "$match");
            assertEquals(List.of("abd", "four-zeros", "high-bit"), sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("bytes", Doc.of("$gt", b(1, 2, 3))))))), "$match $gt");
            // $expr
            assertEquals(List.of("abc", "abc-twin"), sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("$expr", Doc.of("$eq", List.of("$bytes", b(1, 2, 3)))))))), "$expr $eq");
            assertEquals(List.of("abc", "abc-twin", "one"),
                         sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("$expr", Doc.of("$in", List.of("$bytes", List.of(b(1, 2, 3), b(2))))))))), "$expr $in");
            assertEquals(List.of("abc", "abc-twin", "abd", "four-zeros", "high-bit"),
                         sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("_id", Doc.of("$lte", 7), "$expr", Doc.of("$gte", List.of("$bytes", b(1, 2, 3)))))))), "$expr $gte");
            assertEquals(List.of("empty", "one"),
                         sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("_id", Doc.of("$lte", 7), "$expr", Doc.of("$lt", List.of("$bytes", b(1, 2, 3)))))))), "$expr $lt");
            assertEquals(List.of("abd", "empty", "four-zeros", "high-bit", "one"),
                         sortedNames(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("_id", Doc.of("$lte", 7), "$expr", Doc.of("$ne", List.of("$bytes", b(1, 2, 3)))))))), "$expr $ne");
            // expressions of a $project
            Map<String, Object> project = new LinkedHashMap<>();
            project.put("cmpLonger", Doc.of("$cmp", List.of("$bytes", b(0, 0, 0, 0))));
            project.put("cmpSame", Doc.of("$cmp", List.of("$bytes", b(0x80, 0, 0))));
            project.put("cmpUnsigned", Doc.of("$cmp", List.of("$bytes", b(0x7f, 0xff, 0xff))));
            project.put("max", Doc.of("$max", List.of("$bytes", b(1, 2, 3))));
            project.put("min", Doc.of("$min", List.of("$bytes", b(1, 2, 3))));
            Map<String, Object> p = aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("_id", 6)), Doc.of("$project", project))).get(0);
            assertEquals(-1, ((Number) p.get("cmpLonger")).intValue(), "$cmp: the shorter array is smaller");
            assertEquals(0, ((Number) p.get("cmpSame")).intValue(), "$cmp: equal arrays");
            assertEquals(1, ((Number) p.get("cmpUnsigned")).intValue(), "$cmp: the bytes are unsigned");
            assertEquals("bin[-128, 0, 0]", text(p.get("max")), "$max of two expressions");
            assertEquals("bin[1, 2, 3]", text(p.get("min")), "$min of two expressions");
            // set expressions and array lookups over stored arrays
            drop(m, COLL + "_arr");
            insert(m, COLL + "_arr", Doc.of("_id", 1, "chunks", new ArrayList<>(List.of(b(1), b(2))), "more", new ArrayList<>(List.of(b(2), b(3))), "bytes", b(2)));
            Map<String, Object> sets = new LinkedHashMap<>();
            sets.put("union", Doc.of("$setUnion", List.of("$chunks", "$more")));
            sets.put("common", Doc.of("$setIntersection", List.of("$chunks", "$more")));
            sets.put("only", Doc.of("$setDifference", List.of("$chunks", "$more")));
            sets.put("isIn", Doc.of("$in", List.of(b(3), "$more")));
            sets.put("isNotIn", Doc.of("$in", List.of(b(1), "$more")));
            sets.put("at", Doc.of("$indexOfArray", List.of("$more", b(3), 0, 10)));
            Map<String, Object> r = aggregate(m, COLL + "_arr", List.of(Doc.of("$project", sets))).get(0);
            assertEquals(List.of("bin[1]", "bin[2]", "bin[3]"), ((List<?>) r.get("union")).stream().map(ByteArrayValueParityTest::text).sorted().collect(Collectors.toList()), "$setUnion holds an equal array once");
            assertEquals("[bin[2]]", text(r.get("common")), "$setIntersection");
            assertEquals("[bin[1]]", text(r.get("only")), "$setDifference");
            assertEquals(Boolean.TRUE, r.get("isIn"), "$in finds an equal array");
            assertEquals(Boolean.FALSE, r.get("isNotIn"), "$in");
            assertEquals(1, ((Number) r.get("at")).intValue(), "$indexOfArray finds an equal array");
            // $sort
            assertEquals(List.of("z-missing", "z-null", "z-number", "z-string", "empty", "one", "abc", "abc-twin", "abd", "high-bit", "four-zeros"),
                         names(aggregate(m, COLL, List.of(Doc.of("$sort", Doc.of("bytes", 1, "name", 1))))), "$sort");
            assertEquals(List.of("four-zeros", "high-bit", "abd"),
                         names(aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("bytes", Doc.of("$gt", b(1, 2, 3)))), Doc.of("$sort", Doc.of("bytes", -1))))), "$sort descending");
            // $group: equal arrays are one group
            Map<String, Integer> groups = new LinkedHashMap<>();

            for (Map<String, Object> g : aggregate(m, COLL, List.of(Doc.of("$group", Doc.of("_id", "$bytes", "n", Doc.of("$sum", 1)))))) {
                assertFalse(groups.containsKey(text(g.get("_id"))), "$group answers a group twice: " + text(g.get("_id")));
                groups.put(text(g.get("_id")), ((Number) g.get("n")).intValue());
            }

            assertEquals(2, groups.get("bin[1, 2, 3]"), "$group counts both documents with an equal array");
            assertEquals(2, groups.get("null"), "$group: null and missing are one group");
            assertEquals(9, groups.size(), "$group: " + groups);
            // $addToSet and $min/$max as accumulators
            Map<String, Object> acc = aggregate(m, COLL, List.of(Doc.of("$match", Doc.of("_id", Doc.of("$lte", 7))),
                                      Doc.of("$group", Doc.of("_id", null, "set", Doc.of("$addToSet", "$bytes"), "min", Doc.of("$min", "$bytes"), "max", Doc.of("$max", "$bytes"))))).get(0);
            assertEquals(6, ((List<?>) acc.get("set")).size(), "$addToSet holds every value once: " + text(acc.get("set")));
            assertEquals("bin[]", text(acc.get("min")), "$min");
            assertEquals("bin[0, 0, 0, 0]", text(acc.get("max")), "$max");
        }
    }

    // ---- the mapper --------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anEntityIsFoundByAnEqualArray(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(BinaryHolder.class);

            for (int i = 0; i < 3; i++) {
                BinaryHolder h = new BinaryHolder();
                h.name = "h" + i;
                h.bytes = i < 2 ? b(1, 2, 3) : b(1, 2, 4);
                h.chunks = new ArrayList<>(List.of(b(i), b(10)));
                m.store(h);
            }

            assertEquals(2, m.createQueryFor(BinaryHolder.class).f("bytes").eq(b(1, 2, 3)).countAll(), "eq");
            assertEquals(1, m.createQueryFor(BinaryHolder.class).f("bytes").ne(b(1, 2, 3)).countAll(), "ne");
            assertEquals(2, m.createQueryFor(BinaryHolder.class).f("bytes").in(List.of(b(1, 2, 3), b(5))).countAll(), "in");
            assertEquals(1, m.createQueryFor(BinaryHolder.class).f("bytes").nin(List.of(b(1, 2, 3), b(5))).countAll(), "nin");
            assertEquals(2, m.createQueryFor(BinaryHolder.class).f("bytes").gte(b(1, 2, 3)).f("bytes").lte(b(1, 2, 3)).countAll(), "range with the value");
            assertEquals(1, m.createQueryFor(BinaryHolder.class).f("bytes").gt(b(1, 2, 3)).countAll(), "gt");
            assertEquals(List.of("h2", "h0", "h1"), m.createQueryFor(BinaryHolder.class).sort("-bytes", "name").asList().stream().map(h -> h.name).collect(Collectors.toList()), "sort");
            assertEquals(new TreeSet<>(List.of("bin[1, 2, 3]", "bin[1, 2, 4]")),
                         m.createQueryFor(BinaryHolder.class).distinct("bytes").stream().map(ByteArrayValueParityTest::text).collect(Collectors.toCollection(TreeSet::new)), "distinct");
            assertEquals(2, m.createQueryFor(BinaryHolder.class).distinct("bytes").size(), "distinct holds an equal array once");
            assertEquals(3, m.createQueryFor(BinaryHolder.class).f("chunks").eq(b(10)).countAll(), "an element of a list");
            assertEquals(1, m.createQueryFor(BinaryHolder.class).f("chunks").eq(b(1)).countAll(), "an element of a list");
            BinaryHolder back = m.createQueryFor(BinaryHolder.class).f("bytes").eq(b(1, 2, 4)).get();
            assertNotNull(back);
            assertEquals("h2", back.name);
            assertEquals("bin[1, 2, 4]", text(back.bytes));
            assertEquals("[bin[2], bin[10]]", text(back.chunks));
        }
    }
}
