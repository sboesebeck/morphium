package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-203: {@code Query.get()} cached its one-element list under the key of the caller's limit, the key {@code asList()} of the same query uses.
 * {@code get()} reads and warms the entry of the same query with limit 1 and does not change the query object.
 */
@Tag("core")
public class GetAsListCacheKeyTest extends MultiDriverTestBase {

    private static final String GROUP = "g";
    private static final int MATCHING = 6;

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class GetAsListItem {
        @Id
        public MorphiumId id;
        public String grp;
        public int counter;

        public GetAsListItem() {
        }

        public GetAsListItem(String grp, int counter) {
            this.grp = grp;
            this.counter = counter;
        }
    }

    private static boolean isInMemory(Morphium m) {
        return InMemoryDriver.driverName.equals(m.getDriver().getName());
    }

    private static void skipInMemory(Morphium m, String testName) {
        if (isInMemory(m)) {
            log.info("Skipping test {} for InMemoryDriver (read cache is off)", testName);
            m.close();
            // reported as skipped, not as passed
            Assumptions.abort("the read cache is off on the InMemoryDriver");
        }
    }

    /** stores {@code matching} documents of the group (counter 1..matching) and two of another group; returns the ids of the group ordered by counter */
    private static List<MorphiumId> resetFixture(Morphium m, int matching) {
        m.clearCachefor(GetAsListItem.class);
        m.dropCollection(GetAsListItem.class);
        TestUtils.waitForConditionToBecomeTrue(10000, "collection not deleted", () -> !m.exists(GetAsListItem.class));
        List<MorphiumId> ids = new ArrayList<>();
        // stored in descending counter order: the natural order is not the sort order
        for (int i = matching; i >= 1; i--) {
            GetAsListItem item = new GetAsListItem(GROUP, i);
            m.store(item);
            ids.add(0, item.id);
        }
        m.store(new GetAsListItem("other", 0));
        m.store(new GetAsListItem("other", 100));
        TestUtils.waitForConditionToBecomeTrue(15000, "objects not persisted",
            () -> m.createQueryFor(GetAsListItem.class).countAll() == matching + 2);
        TestUtils.waitForWrites(m, log);
        m.clearCachefor(GetAsListItem.class);
        return ids;
    }

    private static Query<GetAsListItem> groupQuery(Morphium m) {
        return m.createQueryFor(GetAsListItem.class).f("grp").eq(GROUP).sort("counter");
    }

    private static List<MorphiumId> ids(List<GetAsListItem> list) {
        List<MorphiumId> ret = new ArrayList<>();
        for (GetAsListItem item : list) {
            ret.add(item.id);
        }
        return ret;
    }

    private static double chits(Morphium m) {
        return m.getStatistics().get("CHITS");
    }

    private static Query<GetAsListItem> rejectedQuery(Morphium m) {
        return m.createQueryFor(GetAsListItem.class).rawQuery(Map.of("x", Map.of("$bogus", 1))).sort("counter");
    }

    // R1, caller limit 0
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getThenAsListReturnsAllMatchingDocuments(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "getThenAsListReturnsAllMatchingDocuments");
            return;
        }
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        GetAsListItem first = groupQuery(m).get();
        assertNotNull(first, "get() finds a document");
        assertEquals(expected.get(0), first.id, "get() returns the first document in sort order");
        List<GetAsListItem> all = groupQuery(m).asList();
        assertEquals(expected, ids(all), "asList() after get() of an equal query returns all matching documents, not the one-element list of get()");
    }

    // R1, caller limit 5
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getThenAsListWithLimitFiveReturnsFiveDocuments(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "getThenAsListWithLimitFiveReturnsFiveDocuments");
            return;
        }
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        GetAsListItem first = groupQuery(m).limit(5).get();
        assertNotNull(first, "get() finds a document");
        assertEquals(expected.get(0), first.id, "limit(5).get() returns the first document in sort order");
        List<GetAsListItem> five = groupQuery(m).limit(5).asList();
        assertEquals(expected.subList(0, 5), ids(five), "limit(5).asList() after limit(5).get() returns five documents, not the one-element list of get()");
    }

    // R2
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void asListThenGetReturnsFirstDocument(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "asListThenGetReturnsFirstDocument");
            return;
        }
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        List<GetAsListItem> all = groupQuery(m).asList();
        assertEquals(expected, ids(all), "asList() returns all matching documents in sort order");
        GetAsListItem first = groupQuery(m).get();
        assertNotNull(first, "get() finds a document");
        assertEquals(expected.get(0), first.id, "get() after asList() returns the first document in sort order");
        assertEquals(expected, ids(groupQuery(m).asList()), "asList() after that get() still returns all matching documents");
    }

    // R3
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void secondGetIsACacheHit(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "secondGetIsACacheHit");
            return;
        }
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        GetAsListItem first = groupQuery(m).get();
        assertNotNull(first, "get() finds a document");
        assertEquals(expected.get(0), first.id, "the first get() returns the first document in sort order");
        double chitsBefore = chits(m);
        GetAsListItem second = groupQuery(m).get();
        assertNotNull(second, "the second get() finds a document");
        assertEquals(expected.get(0), second.id, "the second get() returns the same document");
        assertEquals(chitsBefore + 1.0, chits(m), 0.0001, "the second get() of an equal query is a cache hit");
    }

    // R4
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getSharesItsEntryWithLimitOneAsList(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "getSharesItsEntryWithLimitOneAsList");
            return;
        }
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        GetAsListItem first = groupQuery(m).get();
        assertNotNull(first, "get() finds a document");
        assertEquals(expected.get(0), first.id, "get() returns the first document in sort order");
        double chitsBefore = chits(m);
        List<GetAsListItem> one = groupQuery(m).limit(1).asList();
        assertEquals(List.of(expected.get(0)), ids(one), "limit(1).asList() returns the document get() returned");
        assertEquals(chitsBefore + 1.0, chits(m), 0.0001, "limit(1).asList() after get() of the same query is a cache hit");
    }

    // R4, the whole query shape: filter, sort, skip, projection, collation
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getSharesItsEntryWithLimitOneAsListOfTheSameShape(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "getSharesItsEntryWithLimitOneAsListOfTheSameShape");
            return;
        }
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        GetAsListItem got = shapedQuery(m).limit(4).get();
        assertNotNull(got, "get() finds a document");
        assertEquals(expected.get(2), got.id, "get() with skip(2) returns the third document in sort order");
        assertNull(got.grp, "the projection hides grp");
        double chitsBefore = chits(m);
        List<GetAsListItem> one = shapedQuery(m).limit(1).asList();
        assertEquals(List.of(expected.get(2)), ids(one), "limit(1).asList() of the same shape returns the document get() returned");
        assertEquals(chitsBefore + 1.0, chits(m), 0.0001, "limit(1).asList() of the same shape after get() is a cache hit");
        List<GetAsListItem> four = shapedQuery(m).limit(4).asList();
        assertEquals(expected.subList(2, 6), ids(four), "limit(4).asList() of the same shape returns four documents, not the one-element list of get()");
    }

    private static Query<GetAsListItem> shapedQuery(Morphium m) {
        // strength 2: G matches g
        return m.createQueryFor(GetAsListItem.class).setCollation(new Collation().locale("en").strength(Collation.Strength.SECONDARY))
            .f("grp").eq("G").sort("counter").skip(2).addProjection("counter");
    }

    // R5
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getWithoutMatchThenStoreThenAsListReturnsTheStoredDocument(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "getWithoutMatchThenStoreThenAsListReturnsTheStoredDocument");
            return;
        }
        resetFixture(m, MATCHING);
        assertNull(m.createQueryFor(GetAsListItem.class).f("grp").eq("late").sort("counter").get(), "nothing matches yet");
        GetAsListItem late = new GetAsListItem("late", 7);
        m.store(late);
        TestUtils.waitForConditionToBecomeTrue(15000, "object not persisted",
            () -> m.createQueryFor(GetAsListItem.class).countAll() == MATCHING + 3);
        List<GetAsListItem> found = m.createQueryFor(GetAsListItem.class).f("grp").eq("late").sort("counter").asList();
        assertEquals(List.of(late.id), ids(found), "asList() returns the document stored after a get() without a match");
        GetAsListItem got = m.createQueryFor(GetAsListItem.class).f("grp").eq("late").sort("counter").get();
        assertNotNull(got, "get() finds the stored document, not the cached empty answer");
        assertEquals(late.id, got.id, "get() returns the stored document");
    }

    // R6: runs on both drivers
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getKeepsTheLimitOfTheQuery(Morphium m) {
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        Query<GetAsListItem> q = groupQuery(m).limit(5);
        GetAsListItem first = q.get();
        assertNotNull(first, "get() finds a document");
        assertEquals(expected.get(0), first.id, "get() returns the first document in sort order");
        assertEquals(5, q.getLimit(), "the limit of the query is unchanged after a get() that executed");
        // on MongoDB a cache hit, on the InMemoryDriver a second execution
        GetAsListItem second = q.get();
        assertNotNull(second, "the second get() finds a document");
        assertEquals(expected.get(0), second.id, "the second get() returns the same document");
        assertEquals(5, q.getLimit(), "the limit of the query is unchanged after the second get()");
        assertEquals(expected.subList(0, 5), ids(q.asList()), "asList() of the same query object returns five documents");

        Query<GetAsListItem> rejected = rejectedQuery(m).limit(5);
        assertThrows(RuntimeException.class, rejected::get, "the server rejects the operator $bogus");
        assertEquals(5, rejected.getLimit(), "the limit of the query is unchanged after a get() that threw");
    }

    // R7 (v2): runs on both drivers
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getDoesNotChangeTheCacheKeyOfTheQuery(Morphium m) {
        List<MorphiumId> expected = resetFixture(m, MATCHING);
        Query<GetAsListItem> rejected = rejectedQuery(m).limit(5);
        String rejectedKey = m.getCache().getCacheKey(rejected);
        assertThrows(RuntimeException.class, rejected::get, "the server rejects the operator $bogus");
        assertEquals(rejectedKey, m.getCache().getCacheKey(rejected), "the cache key of the query is unchanged after a get() that threw");

        Query<GetAsListItem> q = groupQuery(m).limit(5);
        String key = m.getCache().getCacheKey(q);
        assertTrue(key.contains("l:5"), "the key carries the limit of the caller: " + key);
        assertEquals(expected.get(0), q.get().id, "get() returns the first document in sort order");
        assertEquals(key, m.getCache().getCacheKey(q), "the cache key of the query is unchanged after a get() that executed");
        // on MongoDB a cache hit, on the InMemoryDriver a second execution
        assertEquals(expected.get(0), q.get().id, "the second get() returns the same document");
        assertEquals(key, m.getCache().getCacheKey(q), "the cache key of the query is unchanged after the second get()");
    }

    // concurrency guard (v2 C6): runs on both drivers
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void concurrentGetAndAsListOnOneQueryObject(Morphium m) throws Exception {
        final int threads = 8;
        final int phases = 20;
        final int roundsPerPhase = 10;
        List<MorphiumId> expected = resetFixture(m, 3);
        Query<GetAsListItem> shared = groupQuery(m);
        ConcurrentLinkedQueue<String> problems = new ConcurrentLinkedQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(threads);

        try {
            // 200 rounds per thread. The cache answers everything after the first round, so it is cleared before each phase - by this thread and
            // while no reader runs: a clear between isCached() and getFromCache() of a reader is another matter than the one this row guards.
            for (int phase = 0; phase < phases; phase++) {
                final int currentPhase = phase;
                m.clearCachefor(GetAsListItem.class);
                List<Callable<Void>> tasks = new ArrayList<>();

                for (int t = 0; t < threads; t++) {
                    final int thread = t;
                    tasks.add(() -> {
                        for (int i = 0; i < roundsPerPhase; i++) {
                            String where = "thread " + thread + " phase " + currentPhase + " round " + i;

                            try {
                                GetAsListItem got = shared.get();

                                if (got == null || !expected.get(0).equals(got.id)) {
                                    problems.add(where + ": get() returned " + (got == null ? null : got.id));
                                }

                                List<MorphiumId> listed = ids(shared.asList());

                                if (!expected.equals(listed)) {
                                    problems.add(where + ": asList() returned " + listed.size() + " ids " + listed);
                                }
                            } catch (Throwable e) {
                                problems.add(where + ": " + e);
                            }
                        }

                        return null;
                    });
                }

                for (Future<Void> f : pool.invokeAll(tasks, 120, TimeUnit.SECONDS)) {
                    assertTrue(f.isDone() && !f.isCancelled(), "the threads of phase " + phase + " finish");
                }
            }
        } finally {
            pool.shutdownNow();
        }

        assertTrue(problems.isEmpty(), problems.size() + " wrong answers of " + (2 * threads * phases * roundsPerPhase) + ", first: " + problems.peek()
            + ", limit of the shared query afterwards: " + shared.getLimit());
        assertEquals(0, shared.getLimit(), "the shared query still has no limit");
    }
}
