package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.VersionMismatchException;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-192: {@code Morphium.store(List, String, callback)} hands every class of the list to the writer of that class,
 * as {@code saveList(List, String, callback)} does. Before, the writer of the first element got the whole list.
 * <p>
 * The routing rows (1 to 3) need a driver that gets the buffered writer from {@code Morphium.getWriterForClass}; the
 * InMemoryDriver always gets the direct writer, so there is nothing to tell apart and these rows are skipped there.
 * They are not filtered out by the method source: an empty method source is an error, not a skip.
 */
@Tag("core")
public class StoreListOverloadWriterRoutingTest extends MultiDriverTestBase {
    private static final String DIRECT_COLL = "mor192_direct";
    private static final String BUFFERED_COLL = "mor192_buffered";
    private static final String VERSIONED_COLL = "mor192_versioned";

    @Entity(collectionName = DIRECT_COLL)
    @NoCache
    public static class DirectEntity {
        @Id
        public String id;
        public String name;

        public DirectEntity() {
        }

        public DirectEntity(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    // the timeout is large, so nothing is flushed by time during a test
    @Entity(collectionName = BUFFERED_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class BufferedEntity {
        @Id
        public String id;
        public String name;

        public BufferedEntity() {
        }

        public BufferedEntity(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    @Entity(collectionName = VERSIONED_COLL)
    @NoCache
    public static class VersionedEntity {
        @Id
        public String id;
        public String name;
        @Version
        public long version;

        public VersionedEntity() {
        }

        public VersionedEntity(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    /** counts the calls and keeps the list the direct writer passes as the first param of its success call */
    private static class Outcome implements AsyncOperationCallback<Object> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        final List<Object> successParams = new CopyOnWriteArrayList<>();
        volatile Throwable error;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<Object> q, long duration, List<Object> result, Object entity, Object... param) {
            successParams.add(param != null && param.length > 0 && param[0] != null ? param[0] : "no param");
            succeeded.incrementAndGet();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<Object> q, long duration, String error, Throwable t, Object entity, Object... param) {
            this.error = t;
            failed.incrementAndGet();
        }

        int calls() {
            return succeeded.get() + failed.get();
        }
    }

    private static boolean isInMem(Morphium m) {
        return m.getDriver() instanceof InMemoryDriver;
    }

    private static void prepare(Morphium m) throws Exception {
        for (String coll : List.of(DIRECT_COLL, BUFFERED_COLL, VERSIONED_COLL)) {
            DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

            try {
                drop.execute();
            } catch (Exception e) {
                // the collection is not there
            } finally {
                drop.releaseConnection();
            }
        }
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

    private static boolean present(Morphium m, String collection, Object id) {
        try {
            return rawById(m, collection, id) != null;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static List<Object> listOf(Object... o) {
        return new ArrayList<>(List.of(o));
    }

    private static BufferedMorphiumWriterImpl bufferedWriter(Morphium m) {
        return (BufferedMorphiumWriterImpl) m.getConfig().writerSettings().getBufferedWriter();
    }

    private static void flushAndWait(Morphium m) {
        BufferedMorphiumWriterImpl bw = bufferedWriter(m);
        bw.flush();
        TestUtils.waitForConditionToBecomeTrue(10000, "write buffer did not drain", () -> bw.writeBufferCount() == 0);
    }

    /**
     * The overload under test. The type variable keeps the compiler away from store(T, String, callback): with a
     * List of Object and a callback of Object both overloads match and the call does not compile.
     */
    private static <T> void storeOverload(Morphium m, List<T> lst, String collection, AsyncOperationCallback<T> callback) {
        m.store(lst, collection, callback);
    }

    /** stores a versioned entity twice through a copy, so that the returned instance carries an outdated version */
    private static VersionedEntity staleVersioned(Morphium m, String id) {
        VersionedEntity stale = new VersionedEntity(id, "first");
        m.store(stale);
        VersionedEntity current = m.findById(VersionedEntity.class, id);
        current.name = "second";
        m.store(current);
        assertEquals(1, stale.version, "the stale copy still has version 1");
        return stale;
    }

    // row 1: red before the fix, the direct writer (first element) wrote the buffered entity as well
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_directFirst_theBufferedClassIsQueued(Morphium m) throws Exception {
        try (m) {
            Assumptions.assumeFalse(isInMem(m), "the InMemoryDriver always gets the direct writer, the routing cannot differ");
            prepare(m);
            storeOverload(m, listOf(new DirectEntity("d1", "direct"), new BufferedEntity("b1", "buffered")), null, null);
            assertNotNull(rawById(m, DIRECT_COLL, "d1"), "[direct, buffered]: the direct entity is written by the call");
            assertNull(rawById(m, BUFFERED_COLL, "b1"), "[direct, buffered]: the buffered entity is queued, not written, until the flush");
            assertEquals(1, bufferedWriter(m).writeBufferCount(), "[direct, buffered]: one entry in the write buffer");
            flushAndWait(m);
            assertNotNull(rawById(m, BUFFERED_COLL, "b1"), "[direct, buffered]: the buffered entity is written by the flush");
        }
    }

    // row 2: red before the fix, the buffered writer (first element) queued the direct entity as well
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_bufferedFirst_theDirectClassIsWrittenByTheCall(Morphium m) throws Exception {
        try (m) {
            Assumptions.assumeFalse(isInMem(m), "the InMemoryDriver always gets the direct writer, the routing cannot differ");
            prepare(m);
            storeOverload(m, listOf(new BufferedEntity("b1", "buffered"), new DirectEntity("d1", "direct")), null, null);
            assertNotNull(rawById(m, DIRECT_COLL, "d1"), "[buffered, direct]: the direct entity is written by the call");
            assertNull(rawById(m, BUFFERED_COLL, "b1"), "[buffered, direct]: the buffered entity is queued, not written, until the flush");
            assertEquals(1, bufferedWriter(m).writeBufferCount(), "[buffered, direct]: one entry in the write buffer");
            flushAndWait(m);
            assertNotNull(rawById(m, BUFFERED_COLL, "b1"), "[buffered, direct]: the buffered entity is written by the flush");
        }
    }

    // row 3, both orders: the same routing with a callback. The callback contract, as the writers deliver it:
    // - direct class: ONE onOperationSucceeded for the list of that class, with the list as the first param
    //   (MorphiumWriterImpl.store(List, String, callback), the call after all writes). With a callback the direct
    //   writer runs the write on its executor (submitAndBlockIfNecessary), so the call arrives shortly after
    //   store() returned, not necessarily before; the test waits for it.
    // - buffered class: ONE onOperationSucceeded for the queued entry, without a param, and only after the flush
    //   (BufferedMorphiumWriterImpl.reportSuccess).
    // So: 1 call before the flush, 2 after it, no onOperationError.
    // Red before the fix: [direct, buffered] wrote the buffered entity before the flush (one call for both
    // classes); [buffered, direct] queued the direct entity (no call and no document before the flush).
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_withACallback_directFirst_sameRoutingAndOneCallPerClass(Morphium m) throws Exception {
        try (m) {
            Assumptions.assumeFalse(isInMem(m), "the InMemoryDriver always gets the direct writer, the routing cannot differ");
            routingWithACallback(m, true);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_withACallback_bufferedFirst_sameRoutingAndOneCallPerClass(Morphium m) throws Exception {
        try (m) {
            Assumptions.assumeFalse(isInMem(m), "the InMemoryDriver always gets the direct writer, the routing cannot differ");
            routingWithACallback(m, false);
        }
    }

    private static void routingWithACallback(Morphium m, boolean directFirst) throws Exception {
        String row = directFirst ? "[direct, buffered] with a callback" : "[buffered, direct] with a callback";
        prepare(m);
        DirectEntity direct = new DirectEntity("d1", "direct");
        BufferedEntity buffered = new BufferedEntity("b1", "buffered");
        Outcome outcome = new Outcome();
        List<Object> lst = directFirst ? listOf(direct, buffered) : listOf(buffered, direct);
        assertDoesNotThrow(() -> storeOverload(m, lst, null, outcome), row);
        TestUtils.waitForConditionToBecomeTrue(10000, row + ": the direct entity is not written before the flush", () -> present(m, DIRECT_COLL, "d1"));
        TestUtils.waitForConditionToBecomeTrue(10000, row + ": no onOperationSucceeded for the direct class before the flush", () -> outcome.succeeded.get() >= 1);
        Thread.sleep(500); // long enough for a write that should not happen to show up
        assertNull(rawById(m, BUFFERED_COLL, "b1"), row + ": the buffered entity is queued, not written, until the flush");
        assertEquals(1, outcome.succeeded.get(), row + ": onOperationSucceeded calls before the flush (the direct class)");
        assertEquals(List.of(direct), outcome.successParams.get(0), row + ": the direct writer reports the list of its class");
        assertEquals(1, bufferedWriter(m).writeBufferCount(), row + ": one entry in the write buffer");
        flushAndWait(m);
        TestUtils.waitForConditionToBecomeTrue(10000, row + ": no onOperationSucceeded for the buffered class after the flush", () -> outcome.succeeded.get() >= 2);
        Thread.sleep(500);
        assertNotNull(rawById(m, BUFFERED_COLL, "b1"), row + ": the buffered entity is written by the flush");
        assertEquals(2, outcome.succeeded.get(), row + ": onOperationSucceeded calls after the flush (one per class)");
        assertEquals("no param", outcome.successParams.get(1), row + ": the buffered writer reports its entry without a param");
        assertEquals(0, outcome.failed.get(), row + ": onOperationError calls");
    }

    // row 4: a list of one class, unchanged (green before and after)
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_singleClassLists_unchanged(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            boolean buffered = !isInMem(m); // the InMemoryDriver always uses the direct writer
            storeOverload(m, listOf(new DirectEntity("d1", "direct"), new DirectEntity("d2", "direct")), null, null);
            assertEquals(2, rawAll(m, DIRECT_COLL).size(), "a list of the direct class is written by the call");
            storeOverload(m, listOf(new BufferedEntity("b1", "buffered"), new BufferedEntity("b2", "buffered")), null, null);

            if (buffered) {
                assertEquals(0, rawAll(m, BUFFERED_COLL).size(), "a list of the buffered class is queued, not written");
                flushAndWait(m);
            }

            assertEquals(2, rawAll(m, BUFFERED_COLL).size(), "a list of the buffered class is written");
            // an explicit collection name is used for the direct class as before
            storeOverload(m, listOf(new DirectEntity("d3", "direct")), VERSIONED_COLL, null);
            assertNotNull(rawById(m, VERSIONED_COLL, "d3"), "the collection name of the call is used");
            assertEquals(2, rawAll(m, DIRECT_COLL).size(), "nothing more in the collection of the class");
        }
    }

    // row 5: null and empty list, unchanged (green before and after): no exception, nothing written, no callback call
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_nullAndEmptyList_nothingHappens(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Outcome outcome = new Outcome();
            assertDoesNotThrow(() -> storeOverload(m, null, null, null), "null list, no callback");
            assertDoesNotThrow(() -> storeOverload(m, null, DIRECT_COLL, outcome), "null list, callback");
            assertDoesNotThrow(() -> storeOverload(m, new ArrayList<>(), null, null), "empty list, no callback");
            assertDoesNotThrow(() -> storeOverload(m, new ArrayList<>(), DIRECT_COLL, outcome), "empty list, callback");
            Thread.sleep(300);
            assertEquals(0, rawAll(m, DIRECT_COLL).size(), "nothing written");
            assertEquals(0, m.getWriteBufferCount(), "nothing queued");
            assertEquals(0, outcome.calls(), "the callback is not called for a null or empty list");
        }
    }

    // row 6: a regression guard, not a red row. Before the fix the buffered writer got [buffered, versioned] and
    // BufferedMorphiumWriterImpl.store(List) sent the whole list to the direct writer because of the @Version element
    // (isWrittenDirectly), so the version was handled before as well (MOR-184). Now the versioned class goes to its own
    // writer, the direct one. Either way: version 1 after the first store, 2 after the second.
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_versionedClassBehindABufferedFirstElement_versionIsCounted(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            BufferedEntity buffered = new BufferedEntity("b1", "buffered");
            VersionedEntity versioned = new VersionedEntity("v1", "versioned");
            List<Object> lst = listOf(buffered, versioned);
            storeOverload(m, lst, null, null);
            assertEquals(1, versioned.version, "version of the entity after the first store");
            assertEquals(1L, ((Number) rawById(m, VERSIONED_COLL, "v1").get("version")).longValue(), "stored version after the first store");
            storeOverload(m, lst, null, null);
            assertEquals(2, versioned.version, "version of the entity after the second store");
            assertEquals(2L, ((Number) rawById(m, VERSIONED_COLL, "v1").get("version")).longValue(), "stored version after the second store");
            flushAndWait(m);
            assertNotNull(rawById(m, BUFFERED_COLL, "b1"), "the buffered element is written, at the latest by the flush");
        }
    }

    // row 7, error reporting without a callback (green before and after): what the writer throws reaches the caller and
    // the class after the failing one is not written
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_noCallback_theExceptionIsThrownAndLaterClassesAreNotWritten(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            VersionedEntity stale = staleVersioned(m, "v1");
            assertThrows(VersionMismatchException.class, () -> storeOverload(m, listOf(stale, new DirectEntity("d1", "direct")), null, null), "[stale version, direct] without a callback");
            assertNull(rawById(m, DIRECT_COLL, "d1"), "without a callback the class after the failing one is not written");
            assertEquals("second", rawById(m, VERSIONED_COLL, "v1").get("name"), "the stale entity did not overwrite the stored one");
        }
    }

    // row 8, error reporting with a callback. Nothing is thrown, before and after: with a callback the direct writer
    // runs on its executor and reports what the task throws to onOperationError (submitAndBlockIfNecessary).
    // Red before the fix on both drivers: one writer task wrote the whole list, the stale version aborted it and the
    // direct class was never written. Now each class is an own call of its writer: one onOperationError for the
    // versioned class, one onOperationSucceeded for the direct class.
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor192_withACallback_theErrorIsReportedAndLaterClassesAreWritten(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            VersionedEntity stale = staleVersioned(m, "v1");
            DirectEntity direct = new DirectEntity("d1", "direct");
            Outcome outcome = new Outcome();
            assertDoesNotThrow(() -> storeOverload(m, listOf(stale, direct), null, outcome), "[stale version, direct] with a callback");
            TestUtils.waitForConditionToBecomeTrue(10000, "[stale version, direct] with a callback: no onOperationError for the stale version", () -> outcome.failed.get() >= 1);
            TestUtils.waitForConditionToBecomeTrue(10000, "[stale version, direct] with a callback: the class after the failing one is not written", () -> present(m, DIRECT_COLL, "d1"));
            TestUtils.waitForConditionToBecomeTrue(10000, "[stale version, direct] with a callback: no onOperationSucceeded for the direct class", () -> outcome.succeeded.get() >= 1);
            Thread.sleep(500);
            assertEquals(1, outcome.failed.get(), "onOperationError calls (the versioned class)");
            assertTrue(outcome.error instanceof VersionMismatchException, String.valueOf(outcome.error));
            assertEquals(1, outcome.succeeded.get(), "onOperationSucceeded calls (the direct class)");
            assertEquals(List.of(direct), outcome.successParams.get(0), "the direct writer reports the list of its class");
            assertEquals("second", rawById(m, VERSIONED_COLL, "v1").get("name"), "the stale entity did not overwrite the stored one");
        }
    }
}
