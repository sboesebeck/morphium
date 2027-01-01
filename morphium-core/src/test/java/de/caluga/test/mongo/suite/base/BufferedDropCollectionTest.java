package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.annotations.Capped;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.writer.MorphiumWriter;
import de.caluga.morphium.writer.MorphiumWriterImpl;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** #674: a buffered dropCollection runs where it was queued, on the flushing thread, and reports exactly once */
@Tag("core")
public class BufferedDropCollectionTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    @WriteBuffer(size = 100, timeout = 600000, ordered = true)
    public static class Ordered {
        @Id
        public String id;
        @Index
        public int counter;
    }

    @Entity
    @NoCache
    @WriteBuffer(size = 100, timeout = 600000, ordered = false)
    public static class Unordered {
        @Id
        public String id;
        @Index
        public int counter;
    }

    @Entity
    @NoCache
    @Capped(maxSize = 100000, maxEntries = 100)
    @WriteBuffer(size = 100, timeout = 600000)
    public static class CappedOne {
        @Id
        public String id;
        @Index
        public int counter;
    }

    @Entity
    @NoCache
    @WriteBuffer(size = 1, timeout = 600000, strategy = WriteBuffer.STRATEGY.WRITE_NEW)
    public static class WriteNew {
        @Id
        public String id;
    }

    @Entity
    @NoCache
    public static class NotBuffered {
        @Id
        public String id;
    }

    @Entity(collectionName = "gh684_order")
    @NoCache
    @WriteBuffer(size = 100, timeout = 50)
    public static class Order {
        @Id
        public String id;
        @Index
        public int counter;
    }

    /** its name contains the one of Order */
    @Entity(collectionName = "gh684_orders")
    @NoCache
    public static class Orders {
        @Id
        public String id;
    }

    /** records what is reported, and whether the collection still existed at that moment */
    private static class Cb<T> implements AsyncOperationCallback<T> {
        final List<String> events;
        final String name;
        final Morphium m;
        final String collection;

        Cb(List<String> events, String name, Morphium m, String collection) {
            this.events = events;
            this.name = name;
            this.m = m;
            this.collection = collection;
        }

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            events.add(name + " ok" + (name.startsWith("drop") && exists(m, collection) ? " but the collection is there" : ""));
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            events.add(name + " error");
        }
    }

    /** the test base switches the index creation on writes off */
    private static void createIndexesOnWrite(Morphium m) {
        m.getConfig().collectionCheckSettings().setIndexCheck(IndexCheck.CREATE_ON_WRITE_NEW_COL);
    }

    private static boolean exists(Morphium m, String collection) {
        try {
            return m.exists(m.getDatabase(), collection);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static MorphiumWriter buffered(Morphium m) {
        return m.getConfig().writerSettings().getBufferedWriter();
    }

    private static String coll(Morphium m, Class<?> cls) {
        return m.getMapper().getCollectionName(cls);
    }

    private static Object doc(Class<?> cls, String id) {
        try {
            Object o = cls.getDeclaredConstructor().newInstance();
            cls.getField("id").set(o, id);
            return o;
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T> void insert(Morphium m, MorphiumWriter w, List<String> events, Class<T> cls, String id) {
        w.insert((T) doc(cls, id), null, new Cb<T>(events, id, m, coll(m, cls)));
    }

    private static <T> void drop(Morphium m, MorphiumWriter w, List<String> events, Class<T> cls) {
        w.dropCollection(cls, coll(m, cls), new Cb<T>(events, "drop", m, coll(m, cls)));
    }

    private static List<String> ids(Morphium m, Class<?> cls) {
        return m.createQueryFor(cls).sort("_id").asMapList().stream().map(d -> String.valueOf(d.get("_id"))).toList();
    }

    private static void flush(MorphiumWriter w) throws Exception {
        w.flush();
        TestUtils.waitForConditionToBecomeTrue(30000, "buffer not empty", () -> w.writeBufferCount() == 0);
    }

    /** slows the drop down, so that a report before its end is seen */
    private static MorphiumStorageAdapter<Object> slowDrop() {
        return new MorphiumStorageAdapter<>() {
            @Override
            public void preDrop(Morphium m, Class<?> cls) throws MorphiumAccessVetoException {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
    }

    private static MorphiumStorageAdapter<Object> failingDrop() {
        return new MorphiumStorageAdapter<>() {
            @Override
            public void preDrop(Morphium m, Class<?> cls) throws MorphiumAccessVetoException {
                throw new MorphiumAccessVetoException("no drop");
            }
        };
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void successIsReportedOnceAndAfterTheDrop(Morphium m) throws Exception {
        try (m) {
            for (Class<?> cls : List.of(Ordered.class, Unordered.class)) {
                List<String> events = new CopyOnWriteArrayList<>();
                m.getConfig().writerSettings().getWriter().store(doc(cls, "old"), coll(m, cls), null);
                var slow = slowDrop();
                m.addListener(slow);
                drop(m, buffered(m), events, cls);
                flush(buffered(m));
                Thread.sleep(500);
                m.removeListener(slow);
                assertEquals(List.of("drop ok"), events, cls.getSimpleName());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aFailedDropIsReportedOnceAndTheOtherWritesRun(Morphium m) throws Exception {
        try (m) {
            for (Class<?> cls : List.of(Ordered.class, Unordered.class)) {
                List<String> events = new CopyOnWriteArrayList<>();
                var failing = failingDrop();
                m.addListener(failing);
                insert(m, buffered(m), events, cls, "a");
                drop(m, buffered(m), events, cls);
                insert(m, buffered(m), events, cls, "b");
                flush(buffered(m));
                Thread.sleep(300);
                m.removeListener(failing);
                assertEquals(List.of("a ok", "drop error", "b ok"), events, cls.getSimpleName());
                assertEquals(List.of("a", "b"), ids(m, cls));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theDropRunsBetweenTheWritesQueuedAroundIt(Morphium m) throws Exception {
        try (m) {
            for (Class<?> cls : List.of(Ordered.class, Unordered.class)) {
                for (int i = 0; i < 20; i++) {
                    List<String> events = new CopyOnWriteArrayList<>();
                    insert(m, buffered(m), events, cls, "a" + i);
                    drop(m, buffered(m), events, cls);
                    insert(m, buffered(m), events, cls, "b" + i);
                    flush(buffered(m));
                    assertEquals(List.of("b" + i), ids(m, cls), cls.getSimpleName());
                    // the success of the drop may see the collection only if it was created again, which happens after it
                    assertEquals(List.of("a" + i + " ok", "drop ok", "b" + i + " ok"), events);
                }

                List<String> events = new CopyOnWriteArrayList<>();
                insert(m, buffered(m), events, cls, "c");
                drop(m, buffered(m), events, cls);
                flush(buffered(m));
                assertEquals(false, exists(m, coll(m, cls)), "insert, drop: the collection is gone");
                assertEquals(List.of("c ok", "drop ok"), events);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCollectionIsSetUpAgainAfterTheDrop(Morphium m) throws Exception {
        try (m) {
            createIndexesOnWrite(m);

            for (Class<?> cls : List.of(Ordered.class, Unordered.class, CappedOne.class)) {
                List<String> events = new CopyOnWriteArrayList<>();
                insert(m, buffered(m), events, cls, "a");
                flush(buffered(m));
                insert(m, buffered(m), events, cls, "b");
                drop(m, buffered(m), events, cls);
                insert(m, buffered(m), events, cls, "c");
                flush(buffered(m));
                Thread.sleep(300);
                assertEquals(List.of("c"), ids(m, cls), cls.getSimpleName());
                assertTrue(m.getIndexesFromMongo(cls).stream().anyMatch(i -> i.getKey().containsKey("counter")), "index of " + cls.getSimpleName());

                if (cls == CappedOne.class) {
                    assertTrue(m.getDriver().isCapped(m.getDatabase(), coll(m, cls)), "capped again");
                }

                assertEquals(List.of("a ok", "b ok", "drop ok", "c ok"), events);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEarlierFailedWriteDoesNotStopTheDrop(Morphium m) throws Exception {
        try (m) {
            List<String> events = new CopyOnWriteArrayList<>();
            m.getConfig().writerSettings().getWriter().store(doc(Ordered.class, "dup"), coll(m, Ordered.class), null);
            insert(m, buffered(m), events, Ordered.class, "dup");
            drop(m, buffered(m), events, Ordered.class);
            insert(m, buffered(m), events, Ordered.class, "dup");
            flush(buffered(m));
            assertEquals(List.of("dup error", "drop ok", "dup ok"), events);
            assertEquals(List.of("dup"), ids(m, Ordered.class));
        }
    }

    /** WRITE_NEW on a full buffer and a class without @WriteBuffer: the drop runs at once, on the calling thread */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aDropThatIsNotBufferedIsDoneWhenTheCallReturns(Morphium m) throws Exception {
        try (m) {
            var slow = slowDrop();
            // a writer without housekeeping, nothing is flushed behind the back of the test. setMorphium() starts the thread, close() waits for its end:
            // closed before, the thread would still start and flush what is queued when it gets its turn
            BufferedMorphiumWriterImpl w = new BufferedMorphiumWriterImpl();
            w.setMorphium(m);
            w.close();

            for (Class<?> cls : List.of(WriteNew.class, NotBuffered.class)) {
                List<String> events = new CopyOnWriteArrayList<>();
                m.getConfig().writerSettings().getWriter().store(doc(cls, "old"), coll(m, cls), null);

                if (cls == WriteNew.class) {
                    insert(m, w, events, cls, "queued");
                    assertEquals(1, w.writeBufferCount(), "the buffer is full now");
                }

                m.addListener(slow);
                drop(m, w, events, cls);
                m.removeListener(slow);
                assertEquals(List.of("drop ok"), events, cls.getSimpleName());
                assertEquals(false, exists(m, coll(m, cls)));
                flush(w);
            }
        }
    }

    /** the error of the index creation on a new collection is the error of the write, as for a direct one, and reported once */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aFailedIndexCreationIsReportedOnce(Morphium m) throws Exception {
        try (m) {
            createIndexesOnWrite(m);
            MorphiumWriter original = m.getConfig().writerSettings().getWriter();
            MorphiumWriterImpl broken = new MorphiumWriterImpl() {
                @Override
                public <T> void createIndex(Class<T> cls, String collection, IndexDescription index, AsyncOperationCallback<T> callback) {
                    super.createIndex(cls, collection, IndexDescription.fromMaps(Map.of("no_such_field", 1), null), callback);
                }
            };
            broken.setMorphium(m);
            BufferedMorphiumWriterImpl w = new BufferedMorphiumWriterImpl();
            m.getConfig().writerSettings().setWriter(broken);

            try {
                w.setMorphium(m);
                List<String> events = new CopyOnWriteArrayList<>();
                insert(m, w, events, Ordered.class, "a");
                flush(w);
                Thread.sleep(500);
                assertEquals(List.of("a error"), events);
                assertEquals(1, w.getUnresolvedWrites().size());
                assertEquals(new ArrayList<>(), ids(m, Ordered.class));
            } finally {
                w.close();
                broken.onShutdown(m);
                m.getConfig().writerSettings().setWriter(original);
            }
        }
    }

    /** #684: a collection whose name contains the one of the class is another collection */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aSimilarNameIsAnotherCollection(Morphium m) throws Exception {
        try (m) {
            createIndexesOnWrite(m);
            m.store(doc(Orders.class, "x"));
            assertTrue(m.exists(Orders.class));
            assertFalse(m.exists(Order.class));

            List<String> events = new CopyOnWriteArrayList<>();
            long start = System.currentTimeMillis();
            drop(m, buffered(m), events, Order.class);
            insert(m, buffered(m), events, Order.class, "a");
            flush(buffered(m));
            assertEquals(List.of("drop ok", "a ok"), events);
            assertTrue(System.currentTimeMillis() - start < 9000, "the drop waited for the other collection");
            assertTrue(m.getIndexesFromMongo(Order.class).stream().anyMatch(i -> i.getKey().containsKey("counter")), "no index");
        }
    }

    /** #685: close() waits for a flush that runs, it does not interrupt it */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void closeLetsARunningFlushFinish(Morphium m) throws Exception {
        try (m) {
            List<String> events = new CopyOnWriteArrayList<>();
            CountDownLatch dropping = new CountDownLatch(1);
            m.addListener(new MorphiumStorageAdapter<>() {
                @Override
                public void preDrop(Morphium morphium, Class<?> cls) throws MorphiumAccessVetoException {
                    dropping.countDown();

                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        events.add("interrupted");
                        Thread.currentThread().interrupt();
                    }
                }
            });
            BufferedMorphiumWriterImpl w = new BufferedMorphiumWriterImpl();
            w.setMorphium(m);
            drop(m, w, events, Order.class);
            insert(m, w, events, Order.class, "a");
            assertTrue(dropping.await(10, TimeUnit.SECONDS), "no flush");
            w.close();
            assertEquals(List.of("drop ok", "a ok"), events);
            assertEquals(List.of("a"), ids(m, Order.class));
        }
    }
}
