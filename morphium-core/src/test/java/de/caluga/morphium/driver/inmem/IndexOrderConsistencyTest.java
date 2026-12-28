package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Comparator;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The invariant of {@link CollectionIndexStore} (MOR-151): an index has a hash map (equality) and an ordered map (ranges, sorts). The comparator of the ordered map,
 * {@link IndexKey#comparator}, may call two keys equal that the hash map keeps apart - the long 1 and a LocalDate of day 1, a date and a calendar of the same instant, a live
 * Instant and the document the mapper stores for it. The ordered map therefore holds ALL hash buckets of one position; it must never replace the one by the other.
 *
 * <p>The tests take a corpus of values of every type, find every pair that compares 0 without being the same key, and run the store through insert, scans, update and
 * remove for each of them. A value that is added to the corpus and collides with one that is there is found by itself; so is a comparator that is no total order.
 */
@Tag("inmemory")
public class IndexOrderConsistencyTest {

    private enum Color {
        RED, GREEN
    }

    private static final IndexDefinition DEF = IndexDefinition.fromIndexMap(new LinkedHashMap<>(Doc.of("f", 1)));
    private static final String INDEX = "f_1";

    private static Calendar calendar(long millis) {
        Calendar c = Calendar.getInstance();
        c.setTimeInMillis(millis);
        return c;
    }

    /** values of every type the driver can meet in a document or in a query, with everything that could be taken for the same value next to each other */
    private static List<Object> corpus() {
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        List<Object> c = new ArrayList<>(Arrays.asList(
                null, new MongoMinKey(), new MongoMaxKey(),
                1, 1L, (short) 1, (byte) 1, 1.0, 1.0f, new BigDecimal("1"), new BigDecimal("1.00"), new Decimal128(1L), BigInteger.ONE, new AtomicLong(1), new AtomicInteger(1),
                1.5, 1.5f, new BigDecimal("1.5"), new Decimal128(new BigDecimal("1.50")),
                0.0, -0.0, 0, 0.1, new BigDecimal("0.1"), Double.NaN, Double.POSITIVE_INFINITY, Decimal128.NaN, Decimal128.POSITIVE_INFINITY,
                9007199254740992.0, 9007199254740992L, 9007199254740993L, new AtomicLong(9007199254740993L), Long.MAX_VALUE, 0x1p63,
                LocalDate.ofEpochDay(1), LocalTime.ofNanoOfDay(1),
                "a", 'a', "RED", Color.RED, new StringBuilder("a"), "", "1",
                Doc.of("a", 1), Doc.of("a", 1L), Doc.of("a", 1.0), Doc.of("a", "1"), Doc.of("b", 1), Doc.of("a", 1, "b", 2), Doc.of(),
                Instant.ofEpochSecond(1_700_000_000L, 5), Doc.of("type", "instant", "seconds", 1_700_000_000L, "nanos", 5), Doc.of("type", "instant", "seconds", 1_700_000_000, "nanos", 5L),
                LocalDateTime.ofEpochSecond(1_700_000_000L, 7, ZoneOffset.UTC), Doc.of("sec", 1_700_000_000L, "n", 7), Doc.of("sec", 1_700_000_000, "n", 7L),
                List.of(), List.of(1), List.of(1L), Arrays.asList((Object) null), List.of(1, 2), List.of(List.of(1)), List.of("a"), List.of('a'),
                new byte[0], new byte[] {1}, new byte[] {1}, new byte[] {(byte) 200}, new byte[] {1, 2},
                uuid, java.nio.ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits()).array(),
                new ObjectId("64b0000000000000000000a1"), new MorphiumId("64b0000000000000000000a1"), "64b0000000000000000000a1", new ObjectId("64b0000000000000000000a2"),
                true, false, Boolean.TRUE,
                new Date(1_700_000_000_000L), calendar(1_700_000_000_000L), new java.sql.Timestamp(1_700_000_000_000L), new Date(0),
                new MongoTimestamp(1, 1), new MongoTimestamp(1, 2), new MongoTimestamp(4294967297L),
                Pattern.compile("a"), Pattern.compile("a"), Pattern.compile("a", Pattern.CASE_INSENSITIVE), Pattern.compile("b"),
                new de.caluga.morphium.driver.bson.MongoJSScript("x"), new de.caluga.morphium.driver.bson.MongoJSScript("x"),
                java.time.ZonedDateTime.ofInstant(Instant.ofEpochSecond(1), ZoneOffset.UTC), java.time.Duration.ofSeconds(1), new Object(), new Object()));
        return c;
    }

    private static Map<String, Object> doc(int i, Object value) {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("_id", i);
        d.put("f", value);
        return d;
    }

    private static List<Map<String, Object>> drain(Iterator<Map<String, Object>> it) {
        List<Map<String, Object>> l = new ArrayList<>();
        it.forEachRemaining(l::add);
        return l;
    }

    private static Set<Object> ids(List<Map<String, Object>> docs) {
        Set<Object> s = new TreeSet<>();

        for (Map<String, Object> d : docs) {
            assertTrue(s.add(d.get("_id")), "a document comes once out of a scan: " + d);
        }

        return s;
    }

    private static String describe(Object o) {
        return o == null ? "null" : o.getClass().getSimpleName() + "(" + (o instanceof byte[] b ? Arrays.toString(b) : o) + ")";
    }

    @Test
    void theComparatorIsATotalOrderAndEqualKeysCompareEqual() {
        List<Object> corpus = corpus();
        Comparator<IndexKey> cmp = IndexKey.comparator(DEF);
        List<IndexKey> keys = new ArrayList<>();

        for (int i = 0; i < corpus.size(); i++) {
            keys.add(IndexKey.extract(doc(i, corpus.get(i)), DEF));
        }

        for (int i = 0; i < keys.size(); i++) {
            assertEquals(0, cmp.compare(keys.get(i), keys.get(i)), "a key compares 0 with itself: " + describe(corpus.get(i)));

            for (int j = 0; j < keys.size(); j++) {
                int ij = Integer.signum(cmp.compare(keys.get(i), keys.get(j)));
                assertEquals(-ij, Integer.signum(cmp.compare(keys.get(j), keys.get(i))), "antisymmetric: " + describe(corpus.get(i)) + " / " + describe(corpus.get(j)));

                if (keys.get(i).equals(keys.get(j))) {
                    assertEquals(0, ij, "the same hash key has one place in the order: " + describe(corpus.get(i)) + " / " + describe(corpus.get(j)));
                    assertEquals(keys.get(i).hashCode(), keys.get(j).hashCode(), "equal keys, equal hash: " + describe(corpus.get(i)) + " / " + describe(corpus.get(j)));
                }

                for (int k = 0; k < keys.size(); k++) {
                    int jk = Integer.signum(cmp.compare(keys.get(j), keys.get(k)));

                    if (ij <= 0 && jk <= 0) {
                        int ik = Integer.signum(cmp.compare(keys.get(i), keys.get(k)));
                        assertTrue(ik <= 0, "transitive: " + describe(corpus.get(i)) + " <= " + describe(corpus.get(j)) + " <= " + describe(corpus.get(k)));

                        if (ij == 0 && jk == 0) {
                            assertEquals(0, ik, "equality is transitive: " + describe(corpus.get(i)) + " / " + describe(corpus.get(j)) + " / " + describe(corpus.get(k)));
                        }
                    }
                }
            }
        }
    }

    /** every pair of the corpus that the order calls equal and the hash map keeps apart goes through the life of two documents in a store */
    @Test
    void theOrderedMapKeepsEveryHashKeyOfOnePosition() throws Exception {
        List<Object> corpus = corpus();
        Comparator<IndexKey> cmp = IndexKey.comparator(DEF);
        List<String> pairs = new ArrayList<>();

        for (int i = 0; i < corpus.size(); i++) {
            for (int j = 0; j < corpus.size(); j++) {
                if (i == j) {
                    continue;
                }

                IndexKey ka = IndexKey.extract(doc(1, corpus.get(i)), DEF);
                IndexKey kb = IndexKey.extract(doc(2, corpus.get(j)), DEF);

                if (cmp.compare(ka, kb) != 0 || ka.equals(kb)) {
                    continue;
                }

                String pair = describe(corpus.get(i)) + " / " + describe(corpus.get(j));
                pairs.add(pair);
                assertTwoDocumentsLive(corpus.get(i), corpus.get(j), pair);
            }
        }

        // the test must not pass because it found nothing to test
        assertTrue(pairs.stream().anyMatch(p -> p.startsWith("Date(") && p.contains("GregorianCalendar(")), "a date and a calendar are such a pair: " + pairs);
        assertTrue(pairs.stream().anyMatch(p -> p.startsWith("Instant(") && p.contains("Doc(")), "an Instant and its document are such a pair: " + pairs);
        assertTrue(pairs.stream().anyMatch(p -> p.startsWith("Color(RED) / String(RED)")), "an enum and its name are such a pair: " + pairs);
        // GH-401: documents that differ in the type of a number only are one value, at the top level and nested: one hash key
        assertFalse(pairs.stream().anyMatch(p -> p.startsWith("Doc({a=1}) / Doc({a=1})")), "documents with a number of two types share a bucket: " + pairs);
    }

    private static void assertTwoDocumentsLive(Object va, Object vb, String pair) throws Exception {
        CollectionIndexStore store = new CollectionIndexStore();
        store.addIndex(DEF, List.of());
        Map<String, Object> low = doc(0, new MongoMinKey());
        Map<String, Object> a = doc(1, va);
        Map<String, Object> b = doc(2, vb);
        Map<String, Object> high = doc(3, new MongoMaxKey());
        IndexKey ka = IndexKey.extract(a, DEF);
        IndexKey kb = IndexKey.extract(b, DEF);
        store.onInsert(low);
        store.onInsert(a);
        store.onInsert(high);
        store.onInsert(b);

        // both are there, in both directions, at their place between the neighbours
        assertEquals(Set.of(0, 1, 2, 3), ids(drain(store.orderedScan(INDEX, false))), pair + ": ordered scan");
        assertEquals(0, drain(store.orderedScan(INDEX, false)).get(0).get("_id"), pair + ": ordered scan starts with the smallest");
        assertEquals(3, drain(store.orderedScan(INDEX, false)).get(3).get("_id"), pair + ": ordered scan ends with the largest");
        assertEquals(3, drain(store.orderedScan(INDEX, true)).get(0).get("_id"), pair + ": descending scan starts with the largest");
        assertEquals(Set.of(0, 1, 2, 3), ids(drain(store.orderedScan(INDEX, true))), pair + ": descending scan");
        // a range with either key as its bounds holds both
        assertEquals(Set.of(1, 2), ids(drain(store.rangeScan(INDEX, ka, true, ka, true, false))), pair + ": range [a, a]");
        assertEquals(Set.of(1, 2), ids(drain(store.rangeScan(INDEX, kb, true, kb, true, true))), pair + ": range [b, b] descending");
        assertEquals(Set.of(1, 2, 3), ids(drain(store.rangeScan(INDEX, kb, true, null, false, false))), pair + ": range [b, ...");
        assertEquals(Set.of(3), ids(drain(store.rangeScan(INDEX, ka, false, null, false, false))), pair + ": range (a, ...");
        assertEquals(Set.of(0), ids(drain(store.rangeScan(INDEX, null, false, kb, false, false))), pair + ": range ..., b)");
        // the hash map finds each under its own key
        assertTrue(store.equalityLookup(INDEX, ka).contains(a), pair + ": equality with the key of a");
        assertTrue(store.equalityLookup(INDEX, kb).contains(b), pair + ": equality with the key of b");

        // remove a: b stays, at the same place
        store.onRemove(a);
        assertEquals(List.of(0, 2, 3), drain(store.orderedScan(INDEX, false)).stream().map(d -> d.get("_id")).toList(), pair + ": after the removal of a");
        assertEquals(Set.of(2), ids(drain(store.rangeScan(INDEX, ka, true, ka, true, false))), pair + ": range [a, a] after the removal of a");
        assertEquals(List.of(b), store.equalityLookup(INDEX, kb), pair + ": equality with b after the removal of a");
        assertFalse(store.equalityLookup(INDEX, ka).contains(a), pair + ": a is gone from the hash map");
        // a again, then b away
        store.onInsert(a);
        store.onRemove(b);
        assertEquals(List.of(0, 1, 3), drain(store.orderedScan(INDEX, false)).stream().map(d -> d.get("_id")).toList(), pair + ": after the removal of b");
        assertEquals(Set.of(1), ids(drain(store.rangeScan(INDEX, kb, true, kb, true, false))), pair + ": range [b, b] after the removal of b");
        // an update moves a document from another key onto the position, and away again
        Map<String, Object> mover = doc(4, "somewhere else");
        store.onInsert(mover);
        Map<String, Object> before = new LinkedHashMap<>(mover);
        mover.put("f", vb);
        store.onUpdate(before, mover);
        assertEquals(Set.of(1, 4), ids(drain(store.rangeScan(INDEX, ka, true, ka, true, false))), pair + ": an update onto the position");
        assertEquals(Set.of(0, 1, 3, 4), ids(drain(store.orderedScan(INDEX, true))), pair + ": the scan after the update onto the position");
        before = new LinkedHashMap<>(a);
        a.put("f", "somewhere else");
        store.onUpdate(before, a);
        assertEquals(Set.of(4), ids(drain(store.rangeScan(INDEX, ka, true, ka, true, false))), pair + ": an update of the first one away from the position");
        assertEquals(Set.of(0, 1, 3, 4), ids(drain(store.orderedScan(INDEX, false))), pair + ": the scan after the update away");
        before = new LinkedHashMap<>(mover);
        mover.put("f", va);
        store.onUpdate(before, mover);
        assertEquals(Set.of(4), ids(drain(store.rangeScan(INDEX, kb, true, kb, true, false))), pair + ": an update from the one key to the other of the position");
        // everything away: nothing is left behind, in either map
        store.onRemove(mover);
        assertEquals(Set.of(0, 1, 3), ids(drain(store.orderedScan(INDEX, false))), pair + ": the position is empty");
        assertFalse(store.rangeScan(INDEX, ka, true, ka, true, false).hasNext(), pair + ": range [a, a] is empty");
        store.onRemove(a);
        store.onRemove(low);
        store.onRemove(high);
        assertFalse(store.orderedScan(INDEX, false).hasNext(), pair + ": the index is empty");
        assertEquals(0, store.totalIndexedEntries(), pair + ": no entry is left");
        assertEquals(0, store.orderedPositions(INDEX), pair + ": no position is left in the ordered map");
    }

    /** many documents at one position under several hash keys, removed in an order that is not the order of the inserts */
    @Test
    void manyDocumentsAtOnePosition() throws Exception {
        CollectionIndexStore store = new CollectionIndexStore();
        store.addIndex(DEF, List.of());
        List<Object> values = List.of(new Date(5), calendar(5), new java.sql.Timestamp(5), new Date(5), calendar(5));
        List<Map<String, Object>> docs = new ArrayList<>();
        Map<Map<String, Object>, Boolean> live = new IdentityHashMap<>();

        for (int i = 0; i < 40; i++) {
            Map<String, Object> d = doc(i, values.get(i % values.size()));
            docs.add(d);
            store.onInsert(d);
            live.put(d, true);
        }

        store.onInsert(doc(100, new Date(4)));
        store.onInsert(doc(101, new Date(6)));
        assertEquals(42, drain(store.orderedScan(INDEX, false)).size());
        assertEquals(3, store.orderedPositions(INDEX), "three positions: 4, 5 and 6");

        for (int step : new int[] {7, 3, 1}) {
            for (int i = 0; i < docs.size(); i += step) {
                Map<String, Object> d = docs.get(i);

                if (live.remove(d) != null) {
                    store.onRemove(d);
                    List<Map<String, Object>> scan = drain(store.orderedScan(INDEX, false));
                    assertEquals(live.size() + 2, scan.size(), "after the removal of " + d);
                    assertEquals(100, scan.get(0).get("_id"));
                    assertEquals(101, scan.get(scan.size() - 1).get("_id"));

                    for (Map<String, Object> s : scan.subList(1, scan.size() - 1)) {
                        assertTrue(live.containsKey(s), "only live documents: " + s);
                    }
                }
            }
        }

        assertEquals(2, store.orderedPositions(INDEX));
    }
}
