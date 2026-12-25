package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.VersionMismatchException;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-190: {@code saveList(list, collection, callback)} and the methods that end there
 * ({@code storeList(list, collection)}, {@code saveList(list, collection)}, {@code storeList(list, collection, callback)},
 * {@code store(list, collection)}, {@code store(list, collection, callback)}, {@code save(list, collection, callback)})
 * hand the exception of the writer to the caller when no callback is given, as the single store does.
 */
@Tag("core")
public class SaveListErrorPropagationTest extends MultiDriverTestBase {
    private static final String VER_COLL = "mor190_ver";
    private static final String UNIQUE_COLL = "mor190_unique";
    private static final String MIXED_COLL = "mor190_mixed";
    private static final String BUFFERED_VER_COLL = "mor190_buffered_ver";
    private static final String BUFFERED_COLL = "mor190_buffered";

    @Entity(collectionName = VER_COLL)
    @NoCache
    public static class Ver {
        @Id
        public String id;
        public String name;
        @Version
        public long version;

        public Ver() {
        }

        public Ver(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    @Entity(collectionName = UNIQUE_COLL)
    @NoCache
    public static class First {
        @Id
        public String id;
        public String code;

        public First() {
        }

        public First(String id, String code) {
            this.id = id;
            this.code = code;
        }
    }

    @Entity(collectionName = "mor190_second")
    @NoCache
    public static class Second {
        @Id
        public String id;
        public String code;

        public Second() {
        }

        public Second(String id, String code) {
            this.id = id;
            this.code = code;
        }
    }

    @Entity(collectionName = BUFFERED_VER_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class BufferedVer {
        @Id
        public String id;
        public String name;
        @Version
        public long version;

        public BufferedVer() {
        }

        public BufferedVer(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    @Entity(collectionName = BUFFERED_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class BufferedPlain {
        @Id
        public String id;
        public String name;

        public BufferedPlain() {
        }

        public BufferedPlain(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    private static class Outcome<T> implements AsyncOperationCallback<T> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        final CountDownLatch done = new CountDownLatch(1);
        volatile Throwable error;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded.incrementAndGet();
            done.countDown();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            failed.incrementAndGet();
            this.error = t;
            done.countDown();
        }

        /** waits for the first call and then long enough for a second one to show up */
        void await() throws InterruptedException {
            assertTrue(done.await(15, TimeUnit.SECONDS), "the callback was not called");
            Thread.sleep(500);
        }
    }

    private static void prepare(Morphium m) throws Exception {
        for (String coll : List.of(VER_COLL, UNIQUE_COLL, MIXED_COLL, BUFFERED_VER_COLL, BUFFERED_COLL, "mor190_second")) {
            DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

            try {
                drop.execute();
            } catch (Exception e) {
                // the collection is not there
            } finally {
                drop.releaseConnection();
            }
        }

        m.ensureIndex(First.class, UNIQUE_COLL, Map.of("code", 1), Map.of("unique", true));
        m.ensureIndex(First.class, MIXED_COLL, Map.of("code", 1), Map.of("unique", true));
    }

    private static List<Map<String, Object>> rawAll(Morphium m, String collection) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setFilter(Doc.of());

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    private static Map<String, Object> rawById(Morphium m, String collection, Object id) throws Exception {
        for (Map<String, Object> doc : rawAll(m, collection)) {
            if (Objects.equals(String.valueOf(doc.get("_id")), String.valueOf(id))) {
                return doc;
            }
        }

        return null;
    }

    private static <T> List<T> listOf(T o) {
        return new ArrayList<>(List.of(o));
    }

    /** the entry points without a callback that end in saveList(list, collection, callback) */
    private static <T> Map<String, Executable> entryPoints(Morphium m, T entity, String collection) {
        Map<String, Executable> ret = new LinkedHashMap<>();
        ret.put("storeList(list, collection)", () -> m.storeList(listOf(entity), collection));
        ret.put("saveList(list, collection)", () -> m.saveList(listOf(entity), collection));
        ret.put("store(list, collection)", () -> m.store(listOf(entity), collection));
        ret.put("storeList(list, collection, null)", () -> m.storeList(listOf(entity), collection, null));
        ret.put("saveList(list, collection, null)", () -> m.saveList(listOf(entity), collection, null));
        // a list that is not a List for the compiler: store(T, String, callback); a List goes to Morphium.store(List, String, callback), see the control row
        ret.put("store((Object) list, collection, null)", () -> m.store((Object) listOf(entity), collection, null));
        ret.put("save(list, collection, null)", () -> m.save(listOf(entity), collection, null));
        ret.put("store(set, collection)", () -> m.store(new java.util.LinkedHashSet<>(List.of(entity)), collection));
        return ret;
    }

    /** a stored Ver at version 2 and a copy of it that is still at version 1 */
    private static Ver staleVer(Morphium m) {
        Ver current = new Ver("v0", "first");
        m.store(current, VER_COLL);
        assertEquals(1L, current.version, "version after the insert");
        Ver stale = new Ver("v0", "stale");
        stale.version = current.version;
        current.name = "second";
        m.store(current, VER_COLL);
        assertEquals(2L, current.version, "version after the update");
        return stale;
    }

    /** two stored documents and an entity whose update violates the unique index on code */
    private static First rejectedFirst(Morphium m, String collection) {
        m.store(new First("f0", "c0"), collection);
        First rejected = new First("f1", "c1");
        m.store(rejected, collection);
        rejected.code = "c0";
        return rejected;
    }

    // row 1
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_aStaleVersionInAListThrowsWhatTheSingleStoreThrows(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Ver stale = staleVer(m);
            Throwable single = assertThrows(Throwable.class, () -> m.store(stale, VER_COLL), "control: the single store");
            assertEquals(VersionMismatchException.class, single.getClass(), "control: the single store");

            for (Map.Entry<String, Executable> e : entryPoints(m, stale, VER_COLL).entrySet()) {
                Throwable t = assertThrows(Throwable.class, e.getValue(), e.getKey() + " did not throw");
                assertEquals(single.getClass(), t.getClass(), e.getKey() + ": " + t);
            }

            assertEquals("second", rawById(m, VER_COLL, "v0").get("name"), "nothing was written");
        }
    }

    // row 2
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_aRejectedUpdateInAListThrowsWhatTheSingleStoreThrows(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            First rejected = rejectedFirst(m, UNIQUE_COLL);
            Throwable single = assertThrows(Throwable.class, () -> m.store(rejected, UNIQUE_COLL), "control: the single store");
            assertTrue(single instanceof MorphiumDriverException mde && mde.isDuplicateKey(), "control: the single store: " + single);

            for (Map.Entry<String, Executable> e : entryPoints(m, rejected, UNIQUE_COLL).entrySet()) {
                Throwable t = assertThrows(Throwable.class, e.getValue(), e.getKey() + " did not throw");
                assertEquals(single.getClass(), t.getClass(), e.getKey() + ": " + t);
                assertTrue(((MorphiumDriverException) t).isDuplicateKey(), e.getKey() + ": " + t);
            }

            assertEquals("c1", rawById(m, UNIQUE_COLL, "f1").get("code"), "the rejected update changed nothing");
        }
    }

    // row 3: a regression guard, the direct writer reports the error to the callback itself
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_withACallbackTheErrorIsReportedOnceAndNothingIsThrown(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Ver stale = staleVer(m);
            First rejected = rejectedFirst(m, UNIQUE_COLL);

            Outcome<Ver> staleOutcome = new Outcome<>();
            assertDoesNotThrow(() -> m.storeList(listOf(stale), VER_COLL, staleOutcome), "stale version, storeList(list, collection, callback)");
            staleOutcome.await();
            assertEquals(1, staleOutcome.failed.get(), "onOperationError for the stale version");
            assertEquals(0, staleOutcome.succeeded.get(), "onOperationSucceeded for the stale version");
            assertTrue(staleOutcome.error instanceof VersionMismatchException, String.valueOf(staleOutcome.error));

            Outcome<Object> rejectedOutcome = new Outcome<>();
            assertDoesNotThrow(() -> m.store((Object) listOf(rejected), UNIQUE_COLL, rejectedOutcome), "rejected update, store((Object) list, collection, callback)");
            rejectedOutcome.await();
            assertEquals(1, rejectedOutcome.failed.get(), "onOperationError for the rejected update");
            assertEquals(0, rejectedOutcome.succeeded.get(), "onOperationSucceeded for the rejected update");
            assertTrue(rejectedOutcome.error instanceof MorphiumDriverException mde && mde.isDuplicateKey(), String.valueOf(rejectedOutcome.error));
        }
    }

    // row 4: the classes are written in the order of their first occurrence in the list
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_whenTheFirstClassFailsTheSecondClassIsNotWritten(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            First rejected = rejectedFirst(m, MIXED_COLL);
            Second after = new Second("s-after", "c-after");

            MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> m.storeList(new ArrayList<Object>(List.of(rejected, after)), MIXED_COLL));
            assertTrue(e.isDuplicateKey(), String.valueOf(e));
            assertNull(rawById(m, MIXED_COLL, "s-after"), "the class after the failing one is not written");

            // the other way round: the class that comes first in the list is written before the failing one
            Second before = new Second("s-before", "c-before");
            e = assertThrows(MorphiumDriverException.class, () -> m.store(new ArrayList<Object>(List.of(before, rejected)), MIXED_COLL));
            assertTrue(e.isDuplicateKey(), String.valueOf(e));
            assertNotNull(rawById(m, MIXED_COLL, "s-before"), "the class before the failing one is written");
            assertEquals("c1", rawById(m, MIXED_COLL, "f1").get("code"), "the rejected update changed nothing");
        }
    }

    // row 5
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_aListOfTwoClassesWithoutAFailureIsWritten(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            First first = new First("f-ok", "c-f");
            Second second = new Second("s-ok", "c-s");

            assertDoesNotThrow(() -> m.storeList(new ArrayList<Object>(List.of(first, second)), MIXED_COLL));
            assertEquals(2, rawAll(m, MIXED_COLL).size(), "documents");

            first.code = "c-f2";
            second.code = "c-s2";
            assertDoesNotThrow(() -> m.store(new ArrayList<Object>(List.of(second, first)), MIXED_COLL));
            assertEquals(2, rawAll(m, MIXED_COLL).size(), "documents after the update");
            assertEquals("c-f2", rawById(m, MIXED_COLL, "f-ok").get("code"));
            assertEquals("c-s2", rawById(m, MIXED_COLL, "s-ok").get("code"));
        }
    }

    // row 6: a class with @WriteBuffer and @Version is handed to the direct writer (MOR-184) and throws, too
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_aBufferedClassWithAVersionThrowsTheVersionMismatch(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            BufferedVer current = new BufferedVer("b0", "first");
            m.store(current, BUFFERED_VER_COLL);
            assertEquals(1L, current.version, "version after the insert");
            BufferedVer stale = new BufferedVer("b0", "stale");
            stale.version = 1L;
            current.name = "second";
            m.store(current, BUFFERED_VER_COLL);
            assertEquals(2L, current.version, "version after the update");

            assertThrows(VersionMismatchException.class, () -> m.store(stale, BUFFERED_VER_COLL), "control: the single store");
            assertThrows(VersionMismatchException.class, () -> m.storeList(listOf(stale), BUFFERED_VER_COLL), "storeList(list, collection)");
            assertThrows(VersionMismatchException.class, () -> m.store(listOf(stale), BUFFERED_VER_COLL), "store(list, collection)");
            assertEquals("second", rawById(m, BUFFERED_VER_COLL, "b0").get("name"), "nothing was written");
        }
    }

    // row 6: a buffered class without @Version is queued; the calling thread sees no write and no exception
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_aBufferedClassWithoutAVersionIsQueuedAsBefore(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            boolean buffered = !"InMemDriver".equals(m.getDriver().getName()); // the InMemoryDriver always uses the direct writer
            BufferedPlain entity = new BufferedPlain("p0", "first");
            assertDoesNotThrow(() -> m.storeList(listOf(entity), BUFFERED_COLL));

            if (buffered) {
                assertNull(rawById(m, BUFFERED_COLL, "p0"), "the store is queued, not written");
                flushAndWait(m);
            }

            assertEquals("first", rawById(m, BUFFERED_COLL, "p0").get("name"), "written");
            entity.name = "second";
            assertDoesNotThrow(() -> m.store(listOf(entity), BUFFERED_COLL));

            if (buffered) {
                assertEquals("first", rawById(m, BUFFERED_COLL, "p0").get("name"), "the update is queued, not written");
                flushAndWait(m);
            }

            assertEquals("second", rawById(m, BUFFERED_COLL, "p0").get("name"), "updated");
        }
    }

    // control (v2 item 6): store(list) without a collection never reached the swallowing method and throws before and after
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_storeOfAListWithoutACollectionThrowsAsBefore(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Ver stale = staleVer(m);
            assertThrows(VersionMismatchException.class, () -> m.store(listOf(stale)), "store(list)");
            assertThrows(VersionMismatchException.class, () -> m.storeList(listOf(stale)), "storeList(list)");
            assertThrows(VersionMismatchException.class, () -> m.saveList(listOf(stale)), "saveList(list)");
            // Morphium.store(List, String, callback) ends in saveList(list, collection, callback) since MOR-192; without a callback it throws as before
            assertThrows(VersionMismatchException.class, () -> m.store(listOf(stale), VER_COLL, (AsyncOperationCallback<Ver>) null), "store(List, collection, callback)");
        }
    }

    // v2 item 9: what a post store listener throws reaches the caller on these paths as well
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor190_aThrowingPostStoreListenerReachesTheCaller(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            MorphiumStorageAdapter<Object> thrower = new MorphiumStorageAdapter<>() {
                @Override
                public void postStore(Morphium mo, Object r, boolean isNew) {
                    throw new IllegalStateException("listener failed");
                }
            };
            m.addListener(thrower);

            try {
                IllegalStateException e = assertThrows(IllegalStateException.class, () -> m.storeList(listOf(new First("f-listener", "c-listener")), UNIQUE_COLL));
                assertEquals("listener failed", e.getMessage());
                assertNotNull(rawById(m, UNIQUE_COLL, "f-listener"), "the write itself happened before the listener was called");
            } finally {
                m.removeListener(thrower);
            }
        }
    }

    private static void flushAndWait(Morphium m) {
        BufferedMorphiumWriterImpl bw = (BufferedMorphiumWriterImpl) m.getConfig().writerSettings().getBufferedWriter();
        bw.flush();
        TestUtils.waitForConditionToBecomeTrue(10000, "write buffer did not drain", () -> bw.writeBufferCount() == 0);
    }
}
