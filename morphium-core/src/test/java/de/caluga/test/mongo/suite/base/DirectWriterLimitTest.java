package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageListener.UpdateTypes;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * #595: {@code query.limit()} means the same in every update and delete of the direct writer.
 */
@Tag("core")
public class DirectWriterLimitTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    public static class Item {
        @Id
        public String id;
        public String status;
        public String owner;
        public int counter;
        public int rank;
        public List<Integer> nums;
    }

    @Entity
    @NoCache
    @Index({"loc:2dsphere", "note:text"})
    public static class Place {
        @Id
        public String id;
        public String note;
        public String status;
        public Map<String, Object> loc;
    }

    private interface Write {
        Object run(MorphiumWriter w, Query<Item> q);
    }

    private static Item item(String id, String status, int rank) {
        Item i = new Item();
        i.id = id;
        i.status = status;
        i.rank = rank;
        i.nums = new ArrayList<>(List.of(1, 2, 3));
        return i;
    }

    private static String collection() {
        return "dwlimit_" + UUID.randomUUID().toString().replace("-", "");
    }

    private static Query<Item> query(Morphium m, String coll) {
        Query<Item> q = m.createQueryFor(Item.class);
        q.setCollectionName(coll);
        return q;
    }

    /** ids 1..count, all "open", the rank counts down so that the rank order is not the insert order */
    private static String insert(Morphium m, int count) throws Exception {
        String coll = collection();
        List<Item> docs = new ArrayList<>();

        for (int i = 1; i <= count; i++) {
            docs.add(item(String.valueOf(i), "open", count - i));
        }

        m.storeList(docs, coll);
        waitForCount(m, coll, count);
        return coll;
    }

    private static void waitForCount(Morphium m, String coll, int count) throws Exception {
        long end = System.currentTimeMillis() + 15000;

        while (query(m, coll).countAll() != count && System.currentTimeMillis() < end) {
            Thread.sleep(50);
        }
    }

    private static List<Item> all(Morphium m, String coll) {
        Query<Item> q = query(m, coll);
        q.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        return q.sort("_id").asList();
    }

    private static long matching(Morphium m, String coll, Predicate<Item> p) {
        return all(m, coll).stream().filter(p).count();
    }

    private static Map<String, Write> writes() {
        return Map.of(
                               "set", (w, q) -> w.set(q, Map.of("owner", "x"), false, true, null),
                               "incSingle", (w, q) -> w.inc(q, "counter", 1, false, true, null),
                               "incMap", (w, q) -> w.inc(q, Map.of("counter", 1), false, true, null),
                               "unset", (w, q) -> w.unset(q, null, true, "rank"),
                               "push", (w, q) -> w.pushPull(UpdateTypes.PUSH, q, "nums", 9, false, true, null),
                               "pull", (w, q) -> w.pushPull(UpdateTypes.PULL, q, "nums", 2, false, true, null),
                               "addToSet", (w, q) -> w.pushPull(UpdateTypes.ADD_TO_SET, q, "nums", 9, false, true, null),
                               "pushAll", (w, q) -> w.pushPullAll(UpdateTypes.PUSH, q, "nums", List.of(9, 9), false, true, null),
                               "pullAll", (w, q) -> w.pushPullAll(UpdateTypes.PULL, q, "nums", List.of(2, 3), false, true, null));
    }

    private static Predicate<Item> changed(String write) {
        return switch (write) {
            case "set" -> i -> "x".equals(i.owner);
            case "incSingle", "incMap" -> i -> i.counter != 0;
            case "unset" -> i -> i.rank == 0;
            default -> i -> !i.nums.equals(List.of(1, 2, 3));
        };
    }

    /** every method changes exactly limit documents, each of them once, although the filter still matches them afterwards */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyUpdateChangesExactlyTheLimit(Morphium morphium) throws Exception {
        try (morphium) {
            List<String> failures = new ArrayList<>();

            for (var e : writes().entrySet()) {
                for (int limit : new int[] {1, 3}) {
                    String coll = insert(morphium, 6);
                    // the last document has the rank 0 already, it is taken out for unset
                    Query<Item> q = query(morphium, coll).f("rank").gt(0).limit(limit);
                    e.getValue().run(morphium.getWriterForClass(Item.class), q);
                    List<Item> docs = all(morphium, coll).stream().filter(i -> !"6".equals(i.id)).toList();
                    long n = docs.stream().filter(changed(e.getKey())).count();
                    boolean once = docs.stream().allMatch(i -> i.counter <= 1 && i.nums.stream().filter(v -> v == 9).count() <= 2
                                   && (e.getKey().equals("pushAll") || i.nums.stream().filter(v -> v == 9).count() <= 1));

                    if (n != limit || !once) {
                        failures.add(e.getKey() + " limit " + limit + " changed " + n + ", each once: " + once);
                    }
                }
            }

            assertEquals(List.of(), failures);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void deleteRemovesExactlyTheLimit(Morphium morphium) throws Exception {
        try (morphium) {
            for (int limit : new int[] {1, 3}) {
                String coll = insert(morphium, 5);
                Map<String, Object> ret = query(morphium, coll).limit(limit).remove();
                assertEquals(limit, ((Number) ret.get("n")).intValue());
                assertEquals(5 - limit, all(morphium, coll).size());
            }
        }
    }

    /** the use that worked before: the update takes the document out of the filter */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void claimingTakesExactlyTheLimit(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 8);
            Map<String, Object> ret = query(morphium, coll).f("status").eq("open").limit(3).set("status", "taken", false, true);
            assertEquals(3, matching(morphium, coll, i -> "taken".equals(i.status)));
            assertEquals(3, ((Number) ret.get("n")).intValue());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortAndSkipSelectTheDocuments(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 5);
            query(morphium, coll).sort("rank").limit(2).set("owner", "x", false, true);
            assertEquals(List.of("4", "5"), all(morphium, coll).stream().filter(i -> "x".equals(i.owner)).map(i -> i.id).toList());

            query(morphium, coll).sort("rank").limit(1).set("owner", "y", false, true);
            assertEquals(List.of("5"), all(morphium, coll).stream().filter(i -> "y".equals(i.owner)).map(i -> i.id).toList());

            query(morphium, coll).sort("rank").skip(1).limit(1).set("owner", "z", false, true);
            assertEquals(List.of("4"), all(morphium, coll).stream().filter(i -> "z".equals(i.owner)).map(i -> i.id).toList());

            query(morphium, coll).sort("rank").limit(2).remove();
            assertEquals(List.of("1", "2", "3"), all(morphium, coll).stream().map(i -> i.id).toList());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void upsertInsertsOnlyWithoutAMatch(Morphium morphium) throws Exception {
        try (morphium) {
            MorphiumWriter w = morphium.getWriterForClass(Item.class);
            Map<String, Consumer<Query<Item>>> upserts = Map.of(
                                    "set", q -> w.set(q, Map.of("owner", "x"), true, true, null),
                                    "incSingle", q -> w.inc(q, "counter", 1, true, true, null),
                                    "incMap", q -> w.inc(q, Map.of("counter", 1), true, true, null),
                                    "push", q -> w.pushPull(UpdateTypes.PUSH, q, "nums", 9, true, true, null),
                                    "pushAll", q -> w.pushPullAll(UpdateTypes.PUSH, q, "nums", List.of(9), true, true, null));
            List<String> failures = new ArrayList<>();

            for (var e : upserts.entrySet()) {
                String coll = insert(morphium, 2);
                e.getValue().accept(query(morphium, coll).f("status").eq("new").limit(3));

                if (matching(morphium, coll, i -> "new".equals(i.status)) != 1) {
                    failures.add(e.getKey() + " did not insert one document");
                }

                // with a match nothing is inserted, and only the limit is changed
                e.getValue().accept(query(morphium, coll).f("status").eq("open").limit(3));

                if (all(morphium, coll).size() != 3) {
                    failures.add(e.getKey() + " inserted with a match, size " + all(morphium, coll).size());
                }
            }

            assertEquals(List.of(), failures);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitAboveTheNumberOfMatches(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 3);
            Map<String, Object> ret = query(morphium, coll).limit(10).inc("counter", 1, false, true);
            assertEquals(3, matching(morphium, coll, i -> i.counter == 1));
            assertEquals(3, ((Number) ret.get("n")).intValue());

            ret = query(morphium, coll).f("status").eq("none").limit(10).set("owner", "x", false, true);
            assertEquals(0, ((Number) ret.get("n")).intValue());
        }
    }

    private static double stat(Morphium m, DriverStatsKey key) {
        return m.getDriver().getDriverStats().getOrDefault(key, 0.0);
    }

    /** a read that returned fewer ids than asked for found everything: no second read */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void fewerMatchesThanTheLimitAreReadOnce(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 3);
            Query<Item> q = query(morphium, coll).limit(10);
            double borrowed = stat(morphium, DriverStatsKey.CONNECTIONS_BORROWED);
            q.inc("counter", 1, false, true);
            // one for the read of the ids, one for the statements
            assertEquals(2, stat(morphium, DriverStatsKey.CONNECTIONS_BORROWED) - borrowed);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyConnectionIsReleasedOnce(Morphium morphium) throws Exception {
        assumeFalse(morphium.getDriver().getName().contains("InMem"), "the InMemoryDriver has no pool");

        try (morphium) {
            String coll = insert(morphium, 8);
            MorphiumWriter w = morphium.getWriterForClass(Item.class);
            List<Runnable> limited = List.of(
                                    () -> w.set(query(morphium, coll).limit(3), Map.of("owner", "x"), false, true, null),
                                    () -> w.unset(query(morphium, coll).limit(3), null, true, "owner"),
                                    () -> query(morphium, coll).limit(3).remove());

            for (Runnable write : limited) {
                double borrowed = stat(morphium, DriverStatsKey.CONNECTIONS_BORROWED);
                double released = stat(morphium, DriverStatsKey.CONNECTIONS_RELEASED);
                double closed = stat(morphium, DriverStatsKey.CONNECTIONS_CLOSED);
                write.run();
                assertEquals(stat(morphium, DriverStatsKey.CONNECTIONS_BORROWED) - borrowed, stat(morphium, DriverStatsKey.CONNECTIONS_RELEASED) - released);
                assertEquals(0, stat(morphium, DriverStatsKey.CONNECTIONS_CLOSED) - closed);
            }
        }
    }

    /** the statements keep a condition of the filter on {@code _id} */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void filterWithItsOwnIdCondition(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 5);
            query(morphium, coll).f("_id").in(List.of("2", "3", "4")).limit(2).inc("counter", 1, false, true);
            assertEquals(2, matching(morphium, coll, i -> i.counter == 1 && !i.id.equals("1") && !i.id.equals("5")));
            query(morphium, coll).f("_id").gt("2").limit(2).remove();
            assertEquals(3, all(morphium, coll).size());
            assertEquals(2, matching(morphium, coll, i -> i.id.compareTo("2") <= 0));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void positionalOperatorKeepsWorking(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 3);
            query(morphium, coll).f("nums").eq(2).limit(2).set("nums.$", 7, false, true);
            assertEquals(2, matching(morphium, coll, i -> i.nums.equals(List.of(1, 7, 3))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void collationIsAppliedAndTheLimitHolds(Morphium morphium) throws Exception {
        try (morphium) {
            Collation collation = new Collation().locale("en").strength(Collation.Strength.SECONDARY);
            String coll = collection();
            morphium.storeList(List.of(item("a", "open", 1), item("A", "OPEN", 2), item("b", "Open", 3)), coll);
            waitForCount(morphium, coll, 3);
            Query<Item> q = query(morphium, coll).f("status").eq("open").limit(2);
            q.setCollation(collation);
            q.inc("counter", 1, false, true);
            int sum = all(morphium, coll).stream().mapToInt(i -> i.counter).sum();
            assertEquals(2, sum);
            assertTrue(matching(morphium, coll, i -> i.counter > 0) <= 2);

            q = query(morphium, coll).f("status").eq("open").limit(2);
            q.setCollation(collation);
            q.remove();
            assertEquals(1, all(morphium, coll).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void twoClientsClaimingInParallelEachGetTheirLimit(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 60);
            ExecutorService pool = Executors.newFixedThreadPool(2);

            try {
                CountDownLatch go = new CountDownLatch(1);
                List<Future<?>> runs = new ArrayList<>();

                for (String owner : List.of("one", "two")) {
                    runs.add(pool.submit(() -> {
                        go.await();

                        for (int i = 0; i < 3; i++) {
                            query(morphium, coll).f("status").eq("open").limit(10).set(Map.of("status", "taken", "owner", owner), false, true);
                        }

                        return null;
                    }));
                }

                go.countDown();

                for (Future<?> run : runs) {
                    run.get(60, TimeUnit.SECONDS);
                }
            } finally {
                pool.shutdownNow();
            }

            assertEquals(30, matching(morphium, coll, i -> "one".equals(i.owner)));
            assertEquals(30, matching(morphium, coll, i -> "two".equals(i.owner)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitInATransaction(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 5);
            morphium.startTransaction();
            query(morphium, coll).limit(2).inc("counter", 1, false, true);
            query(morphium, coll).sort("rank").limit(2).remove();
            morphium.abortTransaction();
            assertEquals(5, all(morphium, coll).size());
            assertEquals(0, matching(morphium, coll, i -> i.counter != 0));

            morphium.startTransaction();
            Item added = item("0", "open", -1);
            morphium.insert(added, coll, null);
            // the read of the ids sees what the transaction wrote
            query(morphium, coll).sort("rank").limit(2).inc("counter", 1, false, true);
            morphium.commitTransaction();
            assertEquals(List.of("0", "5"), all(morphium, coll).stream().filter(i -> i.counter == 1).map(i -> i.id).toList());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitAboveTheBatchSize(Morphium morphium) throws Exception {
        try (morphium) {
            int batch = morphium.getConfig().getCursorBatchSize();
            String coll = insert(morphium, batch * 2 + 10);
            Map<String, Object> ret = query(morphium, coll).limit(batch * 2 + 5).inc("counter", 1, false, true);
            assertEquals(batch * 2 + 5, matching(morphium, coll, i -> i.counter == 1));
            assertEquals(batch * 2 + 5, ((Number) ret.get("n")).intValue());
            assertEquals(1.0, ((Number) ret.get("ok")).doubleValue());
            ret = query(morphium, coll).limit(batch + 3).remove();
            assertEquals(batch + 3, ((Number) ret.get("n")).intValue());
            assertEquals(1.0, ((Number) ret.get("ok")).doubleValue());
            assertEquals(batch + 7, all(morphium, coll).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitHonoursOverrideDB(Morphium morphium) throws Exception {
        try (morphium) {
            String db = morphium.getConfig().connectionSettings().getDatabase() + "_other";
            String coll = collection();

            try {
                for (int i = 1; i <= 3; i++) {
                    Query<Item> q = query(morphium, coll).f("_id").eq(String.valueOf(i));
                    q.overrideDB(db);
                    q.set("status", "open", true, false);
                }

                Query<Item> q = query(morphium, coll).f("status").eq("open").limit(2);
                q.overrideDB(db);
                q.set("owner", "x", false, true);
                Query<Item> check = query(morphium, coll).f("owner").eq("x");
                check.overrideDB(db);
                assertEquals(2, check.asList().size());
            } finally {
                var drop = new de.caluga.morphium.driver.commands.DropDatabaseMongoCommand(morphium.getDriver().getPrimaryConnection(null));

                try {
                    drop.setDb(db).setComment("test cleanup");
                    drop.execute();
                } finally {
                    drop.releaseConnection();
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void negativeLimitIsRefused(Morphium morphium) throws Exception {
        try (morphium) {
            String coll = insert(morphium, 2);
            MorphiumWriter w = morphium.getWriterForClass(Item.class);

            for (var e : writes().entrySet()) {
                assertThrows(IllegalArgumentException.class, () -> e.getValue().run(w, query(morphium, coll).limit(-1)), e.getKey());
            }

            assertThrows(IllegalArgumentException.class, () -> query(morphium, coll).limit(-1).remove());
            assertEquals(0, matching(morphium, coll, i -> i.counter != 0 || i.owner != null));
            assertEquals(2, all(morphium, coll).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nearQueryWithALimit(Morphium morphium) throws Exception {
        assumeFalse(morphium.getDriver().getName().contains("InMem") || morphium.getDriver().isPoppyDB(),
                "the InMemoryDriver and PoppyDB find no GeoJSON points with $near and do not sort by distance (#401)");

        try (morphium) {
            String coll = insertPlaces(morphium);
            Query<Place> near = morphium.createQueryFor(Place.class).setCollectionName(coll);
            near.rawQuery(Doc.of("loc", Doc.of("$near", Doc.of("$geometry", Doc.of("type", "Point", "coordinates", List.of(10.0, 50.0))))));
            near.limit(2).set("status", "near", false, true);

            assertEquals(List.of("1", "2"), places(morphium, coll).stream().filter(p -> "near".equals(p.status)).map(p -> p.id).toList());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void textQueryWithALimit(Morphium morphium) throws Exception {
        assumeFalse(morphium.getDriver().getName().contains("InMem"), "text behaviour is checked against a server");

        try (morphium) {
            String coll = insertPlaces(morphium);
            Query<Place> text = morphium.createQueryFor(Place.class).setCollectionName(coll);
            text.rawQuery(Doc.of("$text", Doc.of("$search", "coffee")));
            text.limit(3).set("note", "tea", false, true);

            assertEquals(3, places(morphium, coll).stream().filter(p -> "tea".equals(p.note)).count());
        }
    }

    /** four places, the one with the id 1 is the nearest to 10/50 */
    private String insertPlaces(Morphium morphium) throws Exception {
        String coll = collection();
        morphium.ensureIndicesFor(Place.class, coll);

        for (int i = 1; i <= 4; i++) {
            Place p = new Place();
            p.id = String.valueOf(i);
            p.note = "coffee " + i;
            p.status = "open";
            p.loc = Doc.of("type", "Point", "coordinates", List.of(10.0, 50.0 + i / 1000.0));
            morphium.insert(p, coll, null);
        }

        return coll;
    }

    private List<Place> places(Morphium morphium, String coll) {
        return morphium.createQueryFor(Place.class).setCollectionName(coll).sort("_id").asList();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void explainRemoveWithALimit(Morphium morphium) throws Exception {
        assumeFalse(morphium.getDriver().getName().contains("InMem"), "the InMemoryDriver does not explain");

        try (morphium) {
            String coll = insert(morphium, 3);
            var w = morphium.getWriterForClass(Item.class);
            assertTrue(!w.explainRemove(de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity.queryPlanner, query(morphium, coll).limit(3)).isEmpty());
            assertEquals(3, all(morphium, coll).size());
        }
    }
}
