package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-151: two values that an index orders at the same place and that are not the same key. An index of the InMemoryDriver has a hash map for equality and an ordered
 * map for ranges and sorts; when the order calls two values equal that the hash map keeps apart (a date and a calendar of the same instant, the long 1 and a decimal 1, a
 * live {@code Instant} and the document the mapper stores for it), both documents have to stay in the ordered map. Every test asks with an index on the field and without
 * one, on the InMemoryDriver and on a real MongoDB: an index must never change an answer.
 *
 * <p>null and a missing field are one key ({@code IndexKey.MISSING}) in both maps; the tests for them pin what mongod answers for the two next to each other.
 */
@Tag("core")
public class IndexEqualKeysParityTest extends MultiDriverTestBase {

    private static final String COLL = "index_equal_keys_parity";

    public enum Color {
        RED, GREEN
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

    private static List<Map<String, Object>> find(Morphium m, String coll, Map<String, Object> filter, Map<String, Object> sort, int limit) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setFilter(filter);

        if (sort != null) {
            find.setSort(sort);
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

    private static long count(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        CountMongoCommand c = new CountMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setQuery(filter);

        try {
            return c.getCount();
        } finally {
            c.releaseConnection();
        }
    }

    private static void delete(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        DeleteMongoCommand del = new DeleteMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            del.addDelete(Doc.of(filter), 0, null, null);
            del.execute();
        } finally {
            del.releaseConnection();
        }
    }

    private static void createIndex(Morphium m, String coll, Map<String, Object> key, Map<String, Object> options) throws Exception {
        CreateIndexesCommand idx = new CreateIndexesCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

        try {
            idx.addIndex(key, options);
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

    private static List<String> sortedNames(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> (String) d.get("name")).sorted().collect(Collectors.toList());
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

    /** an index to create: its key and its options; a null key is "no index" */
    private record Index(String how, Map<String, Object> key, Map<String, Object> options) {
    }

    private static final List<Index> INDEXES = List.of(
                new Index("collection scan", null, null),
                new Index("index on f", Doc.of("f", 1), Doc.of()),
                new Index("descending index on f", Doc.of("f", -1), Doc.of()),
                new Index("sparse index on f", Doc.of("f", 1), Doc.of("sparse", true)),
                new Index("index on f and name", Doc.of("f", 1, "name", 1), Doc.of()),
                new Index("index on f and g", Doc.of("f", 1, "g", 1), Doc.of()),
                new Index("sparse index on f and g", Doc.of("f", 1, "g", 1), Doc.of("sparse", true)));

    // ---- null next to a missing field ----------------------------------------------------------------------------------------

    private static void fillNullAndMissing(Morphium m, Index index) throws Exception {
        drop(m, COLL);

        if (index.key() != null) {
            createIndex(m, COLL, index.key(), index.options());
        }

        insert(m, COLL, Doc.of("name", "two", "f", 2));
        insert(m, COLL, Doc.of("name", "null", "f", null));
        insert(m, COLL, Doc.of("name", "one", "f", 1));
        insert(m, COLL, Doc.of("name", "missing"));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nullAndAMissingFieldAreBothInTheIndex(Morphium m) throws Exception {
        try (m) {
            for (Index index : INDEXES) {
                String how = index.how();
                fillNullAndMissing(m, index);
                // a sort: null and missing are equal, the second key tells them apart
                assertEquals(List.of("missing", "null", "one", "two"), names(find(m, COLL, Doc.of(), Doc.of("f", 1, "name", 1), 0)), how + ": sort ascending");
                assertEquals(List.of("two", "one", "missing", "null"), names(find(m, COLL, Doc.of(), Doc.of("f", -1, "name", 1), 0)), how + ": sort descending");
                assertEquals(List.of("missing", "null", "one", "two"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort on f only holds all four");
                assertEquals(List.of("missing", "null"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1), 2)), how + ": sort on f only, limit 2");
                assertEquals(List.of("missing", "null"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", -1), 0).subList(2, 4)), how + ": sort on f only, descending: the two are last");
                // equality and $exists
                assertEquals(List.of("missing", "null"), sortedNames(find(m, COLL, Doc.of("f", null), null, 0)), how + ": {f: null}");
                assertEquals(List.of("missing", "null"), sortedNames(find(m, COLL, Doc.of("f", null), Doc.of("f", 1), 0)), how + ": {f: null}, sorted");
                assertEquals(List.of("missing"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$exists", false)), null, 0)), how + ": $exists false");
                assertEquals(List.of("null", "one", "two"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$exists", true)), null, 0)), how + ": $exists true");
                assertEquals(List.of("null", "one", "two"), names(find(m, COLL, Doc.of("f", Doc.of("$exists", true)), Doc.of("f", 1), 0)), how + ": $exists true, sorted");
                assertEquals(List.of("one", "two"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$ne", null)), null, 0)), how + ": $ne null");
                assertEquals(List.of("missing", "null", "one"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$in", Arrays.asList(null, 1))), null, 0)), how + ": $in with null");
                // ranges
                assertEquals(List.of("one", "two"), names(find(m, COLL, Doc.of("f", Doc.of("$gte", 1)), Doc.of("f", 1), 0)), how + ": $gte 1");
                assertEquals(List.of("one"), names(find(m, COLL, Doc.of("f", Doc.of("$lt", 2)), Doc.of("f", 1), 0)), how + ": $lt 2 does not match null or missing");
                // counts
                assertEquals(4, count(m, COLL, Doc.of()), how + ": count");
                assertEquals(2, count(m, COLL, Doc.of("f", null)), how + ": count {f: null}");
                assertEquals(1, count(m, COLL, Doc.of("f", Doc.of("$exists", false))), how + ": count $exists false");
                // delete the one, find the other
                delete(m, COLL, Doc.of("name", "null"));
                assertEquals(List.of("missing"), sortedNames(find(m, COLL, Doc.of("f", null), null, 0)), how + ": {f: null} after the delete of the null");
                assertEquals(List.of("missing", "one", "two"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort after the delete of the null");
                assertEquals(List.of("two", "one", "missing"), names(find(m, COLL, Doc.of(), Doc.of("f", -1), 0)), how + ": sort descending after the delete of the null");
                insert(m, COLL, Doc.of("name", "null", "f", null));
                delete(m, COLL, Doc.of("name", "missing"));
                assertEquals(List.of("null"), sortedNames(find(m, COLL, Doc.of("f", null), null, 0)), how + ": {f: null} after the delete of the missing one");
                assertEquals(List.of("null", "one", "two"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort after the delete of the missing one");
                assertEquals(0, count(m, COLL, Doc.of("f", Doc.of("$exists", false))), how + ": count $exists false after the delete");
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aUniqueIndexTakesNullAndMissingForOneValue(Morphium m) throws Exception {
        try (m) {
            // not sparse: null and missing are the same key
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("f", 1), Doc.of("unique", true));
            insert(m, COLL, Doc.of("name", "null", "f", null));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("name", "missing"));
                return null;
            }), "unique: a missing field after a null");
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("name", "null-2", "f", null));
                return null;
            }), "unique: a second null");
            insert(m, COLL, Doc.of("name", "one", "f", 1));
            assertEquals(List.of("null", "one"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), "unique: what is stored");
            delete(m, COLL, Doc.of("name", "null"));
            insert(m, COLL, Doc.of("name", "missing"));
            assertEquals(List.of("missing"), sortedNames(find(m, COLL, Doc.of("f", null), null, 0)), "unique: the missing one after the delete of the null");
            // the other way round
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("f", 1), Doc.of("unique", true));
            insert(m, COLL, Doc.of("name", "missing"));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("name", "null", "f", null));
                return null;
            }), "unique: a null after a missing field");
            // compound: a missing second field is the null of the other document
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("f", 1, "g", 1), Doc.of("unique", true));
            insert(m, COLL, Doc.of("name", "missing", "f", 1));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("name", "null", "f", 1, "g", null));
                return null;
            }), "compound unique: {f: 1} and {f: 1, g: null}");
            insert(m, COLL, Doc.of("name", "other", "f", 2));
            assertEquals(2, count(m, COLL, Doc.of()), "compound unique: what is stored");
            // sparse: a document without the field is not in the index
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("f", 1), Doc.of("unique", true, "sparse", true));
            insert(m, COLL, Doc.of("name", "missing-1"));
            insert(m, COLL, Doc.of("name", "missing-2"));
            insert(m, COLL, Doc.of("name", "null", "f", null));
            assertEquals(List.of("missing-1", "missing-2", "null"), sortedNames(find(m, COLL, Doc.of("f", null), null, 0)), "sparse unique: two without the field and a null");
            assertEquals(List.of("missing-1", "missing-2", "null"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), "sparse unique: sorted");
        }
    }

    // ---- two values at one place of the order --------------------------------------------------------------------------------

    /**
     * Two documents whose values the index orders at the same place (or might), and one below: whatever the index is, both are in every sort and every range, and
     * deleting the one leaves the other. With {@code equal} the two are the same value for mongod, and a filter with the one finds both.
     */
    private static void assertBothStay(Morphium m, String pair, Object a, Object b, boolean equal) throws Exception {
        for (Index index : INDEXES) {
            String how = pair + ", " + index.how();
            drop(m, COLL);

            if (index.key() != null) {
                createIndex(m, COLL, index.key(), index.options());
            }

            insert(m, COLL, Doc.of("name", "a", "f", a));
            insert(m, COLL, Doc.of("name", "b", "f", b));
            insert(m, COLL, Doc.of("name", "min", "f", new de.caluga.morphium.driver.bson.MongoMinKey()));
            assertEquals(List.of("a", "b", "min"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort ascending");
            assertEquals("min", names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)).get(0), how + ": sort ascending, MinKey first");
            assertEquals(List.of("a", "b", "min"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", -1), 0)), how + ": sort descending");
            assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", -1), 2)), how + ": sort descending, limit 2");
            assertEquals(List.of("a", "b", "min"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1, "name", 1), 3)), how + ": sort on f and name, limit 3");
            assertEquals(3, count(m, COLL, Doc.of()), how + ": count");
            assertTrue(sortedNames(find(m, COLL, Doc.of("f", Doc.of("$gte", a)), Doc.of("f", 1), 0)).contains("a"), how + ": $gte a holds a");
            assertTrue(sortedNames(find(m, COLL, Doc.of("f", Doc.of("$lte", b)), Doc.of("f", -1), 0)).contains("b"), how + ": $lte b holds b");
            assertTrue(sortedNames(find(m, COLL, Doc.of("f", a), null, 0)).contains("a"), how + ": equality with a holds a");
            assertTrue(sortedNames(find(m, COLL, Doc.of("f", b), null, 0)).contains("b"), how + ": equality with b holds b");

            if (equal) {
                assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of("f", a), null, 0)), how + ": equality with a");
                assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of("f", b), Doc.of("f", 1), 0)), how + ": equality with b, sorted");
                assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$gte", a)), Doc.of("f", 1), 0)), how + ": $gte a");
                assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$gte", b, "$lte", a)), Doc.of("f", -1), 0)), how + ": $gte b and $lte a");
                assertEquals(List.of(), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$gt", a)), Doc.of("f", 1), 0)), how + ": $gt a");
                assertEquals(2, count(m, COLL, Doc.of("f", b)), how + ": count with b");
            }

            delete(m, COLL, Doc.of("name", "a"));
            assertEquals(List.of("b", "min"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort after the delete of a");
            assertEquals(List.of("b"), sortedNames(find(m, COLL, Doc.of("f", b), Doc.of("f", 1), 0)), how + ": equality with b after the delete of a");
            assertEquals(List.of("b"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$gte", b)), Doc.of("f", 1), 0)), how + ": $gte b after the delete of a");
            insert(m, COLL, Doc.of("name", "a", "f", a));
            delete(m, COLL, Doc.of("name", "b"));
            assertEquals(List.of("a", "min"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", -1), 0)), how + ": sort after the delete of b");
            assertEquals(List.of("a"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$lte", a)), Doc.of("f", 1), 0)), how + ": $lte a after the delete of b");
            delete(m, COLL, Doc.of("name", "a"));
            assertEquals(List.of("min"), sortedNames(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort after the delete of both");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void numbersOfTheSameValueAndDifferentTypes(Morphium m) throws Exception {
        try (m) {
            assertBothStay(m, "long 1 and double 1.0", 1L, 1.0, true);
            assertBothStay(m, "int 1 and long 1", 1, 1L, true);
            assertBothStay(m, "BigDecimal 1 and long 1", new BigDecimal("1"), 1L, true);
            assertBothStay(m, "BigDecimal 1.50 and double 1.5", new BigDecimal("1.50"), 1.5, true);
            assertBothStay(m, "Decimal128 1 and long 1", new Decimal128(1L), 1L, true);
            assertBothStay(m, "Decimal128 2.5 and double 2.5", new Decimal128(new BigDecimal("2.5")), 2.5, true);
            // equal for mongod, which stores a double for both; for the InMemoryDriver too since MOR-127 (it kept the live Float apart from the Double before)
            assertBothStay(m, "float 1.5 and double 1.5", 1.5f, 1.5, true);
            assertBothStay(m, "long 2^53+1 and double 2^53", 9007199254740993L, 9007199254740992.0, false);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void datesAndJavaTimeValuesOfTheSameInstant(Morphium m) throws Exception {
        try (m) {
            Calendar cal = Calendar.getInstance();
            cal.setTimeInMillis(1_700_000_000_000L);
            assertBothStay(m, "Date and Calendar", new Date(1_700_000_000_000L), cal, false);
            Instant instant = Instant.ofEpochSecond(1_700_000_000L, 5);
            assertBothStay(m, "Instant and the document of the mapper", instant, Doc.of("type", "instant", "seconds", 1_700_000_000L, "nanos", 5), false);
            LocalDateTime ldt = LocalDateTime.ofEpochSecond(1_700_000_000L, 7, ZoneOffset.UTC);
            assertBothStay(m, "LocalDateTime and the document of the mapper", ldt, Doc.of("sec", 1_700_000_000L, "n", 7), false);
            assertBothStay(m, "two documents with a number of the same value", Doc.of("a", 1), Doc.of("a", 1L), true);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void stringsAndWhatIsStoredAsAString(Morphium m) throws Exception {
        try (m) {
            assertBothStay(m, "enum and its name", Color.RED, "RED", false);
            assertBothStay(m, "Character and a String of one character", 'a', "a", false);
            assertBothStay(m, "Character and the number of its code point", 'a', 97, false);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aUuidAndABinaryOfItsBytesAreTwoValues(Morphium m) throws Exception {
        try (m) {
            UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
            byte[] bytes = java.nio.ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array();
            assertBothStay(m, "UUID and byte[16]", uuid, bytes, false);

            for (Index index : INDEXES) {
                drop(m, COLL);

                if (index.key() != null) {
                    createIndex(m, COLL, index.key(), index.options());
                }

                insert(m, COLL, Doc.of("name", "uuid", "f", uuid));
                insert(m, COLL, Doc.of("name", "bytes", "f", bytes));
                assertEquals(List.of("uuid"), names(find(m, COLL, Doc.of("f", UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")), null, 0)), index.how() + ": the UUID finds the UUID only");
                assertEquals(List.of("bytes"), names(find(m, COLL, Doc.of("f", bytes.clone()), null, 0)), index.how() + ": the bytes find the bytes only");
                // a binary of subtype 0 is before a UUID of the same length
                assertEquals(List.of("bytes", "uuid"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), index.how() + ": sort ascending");
                assertEquals(List.of("uuid", "bytes"), names(find(m, COLL, Doc.of(), Doc.of("f", -1), 0)), index.how() + ": sort descending");
            }
        }
    }

    // ---- an id is one key, as an ObjectId and as a MorphiumId ------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anObjectIdAndAMorphiumIdOfTheSameValueAreOneKey(Morphium m) throws Exception {
        try (m) {
            String hex1 = "64b0000000000000000000a1";
            String hex2 = "64b0000000000000000000a2";
            String hex3 = "64b0000000000000000000a3";
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", new ObjectId(hex2), "name", "two"));
            insert(m, COLL, Doc.of("_id", new MorphiumId(hex1), "name", "one"));
            insert(m, COLL, Doc.of("_id", new ObjectId(hex3), "name", "three"));
            // the _id index: a lookup with either class finds the document, whatever class wrote it
            assertEquals(List.of("two"), names(find(m, COLL, Doc.of("_id", new MorphiumId(hex2)), null, 0)), "_id: a MorphiumId finds what an ObjectId wrote");
            assertEquals(List.of("two"), names(find(m, COLL, Doc.of("_id", new ObjectId(hex2)), null, 0)), "_id: an ObjectId finds what an ObjectId wrote");
            assertEquals(List.of("one"), names(find(m, COLL, Doc.of("_id", new ObjectId(hex1)), null, 0)), "_id: an ObjectId finds what a MorphiumId wrote");
            assertEquals(List.of("one"), names(find(m, COLL, Doc.of("_id", new MorphiumId(hex1)), null, 0)), "_id: a MorphiumId finds what a MorphiumId wrote");
            assertEquals(List.of("one", "three"), sortedNames(find(m, COLL, Doc.of("_id", Doc.of("$in", List.of(new MorphiumId(hex1), new ObjectId(hex3)))), null, 0)), "_id: $in with both classes");
            assertEquals(List.of("two", "three"), names(find(m, COLL, Doc.of("_id", Doc.of("$gt", new MorphiumId(hex1))), Doc.of("_id", 1), 0)), "_id: $gt a MorphiumId");
            assertEquals(List.of("one", "two"), names(find(m, COLL, Doc.of("_id", Doc.of("$lt", new ObjectId(hex3))), Doc.of("_id", 1), 0)), "_id: $lt an ObjectId");
            assertEquals(List.of("one", "two", "three"), names(find(m, COLL, Doc.of(), Doc.of("_id", 1), 0)), "_id: sort ascending");
            assertEquals(List.of("three", "two", "one"), names(find(m, COLL, Doc.of(), Doc.of("_id", -1), 0)), "_id: sort descending");
            assertEquals(1, count(m, COLL, Doc.of("_id", new MorphiumId(hex3))), "_id: count with a MorphiumId");
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("_id", new MorphiumId(hex2), "name", "two-again"));
                return null;
            }), "_id: a MorphiumId of an ObjectId that is stored is a duplicate");
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("_id", new ObjectId(hex1), "name", "one-again"));
                return null;
            }), "_id: an ObjectId of a MorphiumId that is stored is a duplicate");
            delete(m, COLL, Doc.of("_id", new MorphiumId(hex2)));
            assertEquals(List.of("one", "three"), names(find(m, COLL, Doc.of(), Doc.of("_id", 1), 0)), "_id: after the delete with a MorphiumId");
            assertFalse(names(find(m, COLL, Doc.of("_id", new ObjectId(hex1)), null, 0)).isEmpty(), "_id: the neighbour is still found");

            // a field with an id, with and without an index
            for (Index index : INDEXES) {
                String how = index.how();
                drop(m, COLL);

                if (index.key() != null) {
                    createIndex(m, COLL, index.key(), index.options());
                }

                insert(m, COLL, Doc.of("name", "a", "f", new ObjectId(hex1)));
                insert(m, COLL, Doc.of("name", "b", "f", new MorphiumId(hex1)));
                insert(m, COLL, Doc.of("name", "c", "f", new ObjectId(hex2)));
                insert(m, COLL, Doc.of("name", "n", "f", 7));
                assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of("f", new MorphiumId(hex1)), null, 0)), how + ": a MorphiumId finds both");
                assertEquals(List.of("a", "b"), sortedNames(find(m, COLL, Doc.of("f", new ObjectId(hex1)), Doc.of("f", 1), 0)), how + ": an ObjectId finds both");
                assertEquals(List.of("n", "a", "b", "c"), names(find(m, COLL, Doc.of(), Doc.of("f", 1, "name", 1), 0)), how + ": sort ascending");
                assertEquals(List.of("c", "a", "b", "n"), names(find(m, COLL, Doc.of(), Doc.of("f", -1, "name", 1), 0)), how + ": sort descending");
                assertEquals(List.of("c"), names(find(m, COLL, Doc.of("f", Doc.of("$gt", new MorphiumId(hex1))), Doc.of("f", 1), 0)), how + ": $gt a MorphiumId");
                assertEquals(List.of("a", "b", "c"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$gte", new MorphiumId(hex1))), Doc.of("f", 1), 0)), how + ": $gte a MorphiumId");
                delete(m, COLL, Doc.of("name", "a"));
                assertEquals(List.of("b"), sortedNames(find(m, COLL, Doc.of("f", new ObjectId(hex1)), null, 0)), how + ": after the delete of a");
                assertEquals(List.of("n", "b", "c"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort after the delete of a");
            }

            drop(m, COLL);
            createIndex(m, COLL, Doc.of("f", 1), Doc.of("unique", true));
            insert(m, COLL, Doc.of("name", "a", "f", new ObjectId(hex1)));
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("name", "b", "f", new MorphiumId(hex1)));
                return null;
            }), "unique: a MorphiumId of the ObjectId that is stored");
        }
    }

    /**
     * An ObjectId and the string of its 24 hex digits are two values for mongod. The matcher of the InMemoryDriver has always taken them for equal (an id is compared
     * by its {@code toString()}), which this test does not judge: it asks that an index gives the answer of the collection scan, and that the order is the one of the
     * types (a string before an ObjectId).
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anObjectIdAndTheStringOfItsDigits(Morphium m) throws Exception {
        try (m) {
            String hex = "64b0000000000000000000a1";
            // what the driver answers for a filter with the string where the id is stored: mongod nothing, the InMemoryDriver the document
            boolean idIsItsString = isInMemoryBacked(m);

            for (Index index : INDEXES) {
                String how = index.how();
                drop(m, COLL);

                if (index.key() != null) {
                    createIndex(m, COLL, index.key(), index.options());
                }

                insert(m, COLL, Doc.of("name", "id", "f", new ObjectId(hex)));
                assertEquals(idIsItsString ? List.of("id") : List.of(), names(find(m, COLL, Doc.of("f", hex), null, 0)), how + ": the string asks for the id");
                insert(m, COLL, Doc.of("name", "string", "f", hex));
                insert(m, COLL, Doc.of("name", "true", "f", true));
                assertEquals(idIsItsString ? List.of("id", "string") : List.of("string"), sortedNames(find(m, COLL, Doc.of("f", hex), null, 0)), how + ": the string");
                // the other way round both drivers agree: an id does not ask for a string
                assertEquals(List.of("id"), sortedNames(find(m, COLL, Doc.of("f", new MorphiumId(hex)), null, 0)), how + ": the id");
                assertEquals(List.of("id"), sortedNames(find(m, COLL, Doc.of("f", new ObjectId(hex)), Doc.of("f", 1), 0)), how + ": the id, sorted");
                assertEquals(idIsItsString ? 2 : 1, count(m, COLL, Doc.of("f", hex)), how + ": count with the string");
                assertEquals(idIsItsString ? List.of("id", "string") : List.of("string"), sortedNames(find(m, COLL, Doc.of("f", Doc.of("$in", List.of(hex, "x"))), null, 0)), how + ": $in with the string");
                // the order is the one of the types on both drivers, and a range only matches its own type
                assertEquals(List.of("string", "id", "true"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort ascending");
                assertEquals(List.of("true", "id", "string"), names(find(m, COLL, Doc.of(), Doc.of("f", -1), 0)), how + ": sort descending");
                assertEquals(List.of("id"), names(find(m, COLL, Doc.of("f", Doc.of("$gte", new MorphiumId(hex))), Doc.of("f", 1), 0)), how + ": $gte the id");
                assertEquals(List.of("string"), names(find(m, COLL, Doc.of("f", Doc.of("$lte", hex)), Doc.of("f", 1), 0)), how + ": $lte the string");
                delete(m, COLL, Doc.of("name", "string"));
                assertEquals(List.of("id", "true"), names(find(m, COLL, Doc.of(), Doc.of("f", 1), 0)), how + ": sort after the delete of the string");
                assertEquals(List.of("id"), names(find(m, COLL, Doc.of("f", new MorphiumId(hex)), null, 0)), how + ": the id after the delete of the string");
            }

            // a unique index holds both: they are two values
            drop(m, COLL);
            createIndex(m, COLL, Doc.of("f", 1), Doc.of("unique", true));
            insert(m, COLL, Doc.of("name", "id", "f", new ObjectId(hex)));
            insert(m, COLL, Doc.of("name", "string", "f", hex));
            assertEquals(2, count(m, COLL, Doc.of()), "unique: the id and the string of its digits");
            assertTrue(refusedAsDuplicate(() -> {
                insert(m, COLL, Doc.of("name", "string-2", "f", hex));
                return null;
            }), "unique: the string a second time");
            // the _id index
            drop(m, COLL);
            insert(m, COLL, Doc.of("_id", new ObjectId(hex), "name", "id"));
            assertEquals(idIsItsString ? List.of("id") : List.of(), names(find(m, COLL, Doc.of("_id", hex), null, 0)), "_id: the string asks for the id");
            assertEquals(List.of("id"), names(find(m, COLL, Doc.of("_id", new MorphiumId(hex)), null, 0)), "_id: the id");
            insert(m, COLL, Doc.of("_id", hex, "name", "string"));
            assertEquals(idIsItsString ? List.of("id", "string") : List.of("string"), sortedNames(find(m, COLL, Doc.of("_id", hex), null, 0)), "_id: both are stored");
            assertEquals(List.of("string", "id"), names(find(m, COLL, Doc.of(), Doc.of("_id", 1), 0)), "_id: sort ascending, the string first");
        }
    }

}
