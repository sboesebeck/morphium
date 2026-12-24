package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-185: the buffered writer decides isNew from the id alone, keeps the order and the identity
 * of the entities of a list.
 * <p>
 * All writes go through the buffered writer directly and are flushed by the test; the write
 * buffer timeout is far away. Documents are read raw from the collection, not through the mapper.
 */
@Tag("core")
public class BufferedIsNewAndListIdentityTest extends MultiDriverTestBase {
    private static final String STRING_ID_DEFAULT = "mor185_string_id";
    private static final String OTHER_COLL = "mor185_other_coll";
    private static final String EQUAL_COLL = "mor185_equal";
    private static final String ORDER_COLL = "mor185_order";
    private static final String SAME_COLL = "mor185_same";
    private static final String LONG_ID_COLL = "mor185_long_id";
    private static final String INSERT_EQUAL_COLL = "mor185_insert_equal";

    @Entity(collectionName = STRING_ID_DEFAULT)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class StringIdEntity {
        @Id
        public String id;
        public String name;

        public StringIdEntity() {
        }

        public StringIdEntity(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    @Entity(collectionName = EQUAL_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class EqualEntity {
        @Id
        public MorphiumId id;
        public String label;

        public EqualEntity() {
        }

        public EqualEntity(String label) {
            this.label = label;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof EqualEntity e && Objects.equals(label, e.label);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(label);
        }
    }

    @Entity(collectionName = ORDER_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class OrderEntity {
        @Id
        public MorphiumId id;
        public int seq;

        public OrderEntity() {
        }

        public OrderEntity(int seq) {
            this.seq = seq;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof OrderEntity e && seq == e.seq;
        }

        @Override
        public int hashCode() {
            return 15 - seq;
        }
    }

    @Entity(collectionName = SAME_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class SameEntity {
        @Id
        public MorphiumId id;
        public String name;

        public SameEntity(String name) {
            this.name = name;
        }

        public SameEntity() {
        }
    }

    @Entity(collectionName = LONG_ID_COLL)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class LongIdEntity {
        @Id
        public long id;
        public String name;

        public LongIdEntity() {
        }

        public LongIdEntity(long id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    private static class Outcome<T> implements AsyncOperationCallback<T> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        volatile Throwable error;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded.incrementAndGet();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            failed.incrementAndGet();
            this.error = t;
        }

        String failure() {
            StringBuilder b = new StringBuilder();

            for (Throwable c = error; c != null; c = c.getCause() == c ? null : c.getCause()) {
                b.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append(" | ");
            }

            return b.toString();
        }
    }

    private static class Recorder extends MorphiumStorageAdapter<Object> {
        final Map<Object, List<String>> calls = Collections.synchronizedMap(new IdentityHashMap<>());
        final List<Object> preMapOrder = Collections.synchronizedList(new ArrayList<>());
        final List<Object> postMapOrder = Collections.synchronizedList(new ArrayList<>());

        private void note(Object o, String what) {
            calls.computeIfAbsent(o, k -> Collections.synchronizedList(new ArrayList<>())).add(what);
        }

        @Override
        public void preStore(Morphium m, Object r, boolean isNew) {
            note(r, "pre isNew=" + isNew);
        }

        @Override
        public void preStore(Morphium m, Map<Object, Boolean> isNew) {
            for (Map.Entry<Object, Boolean> e : isNew.entrySet()) {
                note(e.getKey(), "pre isNew=" + e.getValue());
                preMapOrder.add(e.getKey());
            }
        }

        @Override
        public void postStore(Morphium m, Object r, boolean isNew) {
            note(r, "post isNew=" + isNew);
        }

        @Override
        public void postStore(Morphium m, Map<Object, Boolean> isNew) {
            for (Map.Entry<Object, Boolean> e : isNew.entrySet()) {
                note(e.getKey(), "post isNew=" + e.getValue());
                postMapOrder.add(e.getKey());
            }
        }

        List<String> of(Object o) {
            return calls.getOrDefault(o, List.of());
        }
    }

    private static Morphium prepare(Morphium m) throws Exception {
        for (String coll : List.of(STRING_ID_DEFAULT, OTHER_COLL, EQUAL_COLL, ORDER_COLL, SAME_COLL, LONG_ID_COLL, INSERT_EQUAL_COLL)) {
            DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

            try {
                drop.execute();
            } catch (Exception e) {
                // the collection is not there
            } finally {
                drop.releaseConnection();
            }
        }

        return m;
    }

    private static BufferedMorphiumWriterImpl buffered(Morphium m) {
        return (BufferedMorphiumWriterImpl) m.getConfig().writerSettings().getBufferedWriter();
    }

    private static void flushAndWait(Morphium m) {
        BufferedMorphiumWriterImpl bw = buffered(m);
        bw.flush();
        TestUtils.waitForConditionToBecomeTrue(10000, "write buffer did not drain", () -> bw.writeBufferCount() == 0);
    }

    private static void discardUnresolved(Morphium m) {
        BufferedMorphiumWriterImpl bw = buffered(m);
        bw.getUnresolvedWrites().forEach(bw::discardUnresolvedWrite);
    }

    private static List<Map<String, Object>> rawAll(Morphium m, String collection) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setFilter(Doc.of());

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storeOfAStringIdIntoAnotherCollectionUpdatesOnTheSecondStore(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            StringIdEntity o = new StringIdEntity("string-id-1", "first");
            Outcome<StringIdEntity> first = new Outcome<>();
            buffered(m).store(o, OTHER_COLL, first);
            flushAndWait(m);

            o.name = "second";
            Outcome<StringIdEntity> second = new Outcome<>();
            buffered(m).store(o, OTHER_COLL, second);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, first.failed.get(), "first store callback failure: " + first.failure());
            assertEquals(1, first.succeeded.get(), "first store callback success");
            assertEquals(0, second.failed.get(), "second store callback failure: " + second.failure());
            assertEquals(1, second.succeeded.get(), "second store callback success");

            List<Map<String, Object>> docs = rawAll(m, OTHER_COLL);
            assertEquals(1, docs.size(), "documents in " + OTHER_COLL);
            assertEquals("second", docs.get(0).get("name"), "second value stored");
            assertTrue(rawAll(m, STRING_ID_DEFAULT).isEmpty(), "nothing in the default collection " + STRING_ID_DEFAULT);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aPresetStringIdIsNotNewForTheSingleStoreListeners(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Recorder counter = new Recorder();
            m.addListener(counter);
            StringIdEntity o = new StringIdEntity("preset-not-stored", "value");
            Outcome<StringIdEntity> outcome = new Outcome<>();
            buffered(m).store(o, null, outcome);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, outcome.failed.get(), "callback failure: " + outcome.failure());
            assertEquals(1, outcome.succeeded.get(), "callback success");
            assertEquals(List.of("pre isNew=false", "post isNew=false"), counter.of(o), "listener calls");

            List<Map<String, Object>> docs = rawAll(m, STRING_ID_DEFAULT);
            assertEquals(1, docs.size(), "document inserted by the upsert in the default collection");
            assertEquals("value", docs.get(0).get("name"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void singleAndListStoreReportTheSameIsNewForAStoredStringId(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            StringIdEntity o = new StringIdEntity("stored-in-default", "first");
            Outcome<StringIdEntity> seed = new Outcome<>();
            buffered(m).store(o, null, seed);
            flushAndWait(m);
            discardUnresolved(m);
            assertEquals(1, seed.succeeded.get(), "seed store callback success");

            Recorder single = new Recorder();
            m.addListener(single);
            Outcome<StringIdEntity> singleOutcome = new Outcome<>();
            buffered(m).store(o, null, singleOutcome);
            flushAndWait(m);
            discardUnresolved(m);
            List<String> singleCalls = List.copyOf(single.of(o));
            assertEquals(List.of("pre isNew=false", "post isNew=false"), singleCalls, "store(T) listener calls");

            Recorder list = new Recorder();
            m.addListener(list);
            Outcome<StringIdEntity> listOutcome = new Outcome<>();
            buffered(m).store(new ArrayList<>(List.of(o)), null, listOutcome);
            flushAndWait(m);
            discardUnresolved(m);
            assertEquals(List.of("pre isNew=false", "post isNew=false"), list.of(o), "store(List) listener calls");

            assertEquals(singleCalls, list.of(o), "same isNew from store(T) and store(List)");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void equalButDifferentInstancesInAListAreTwoDocuments(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            EqualEntity a = new EqualEntity("same");
            EqualEntity b = new EqualEntity("same");
            assertEquals(a, b, "the two instances are equal");
            Outcome<EqualEntity> outcome = new Outcome<>();
            buffered(m).store(new ArrayList<>(List.of(a, b)), EQUAL_COLL, outcome);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, outcome.failed.get(), "callback failure: " + outcome.failure());
            assertEquals(2, rawAll(m, EQUAL_COLL).size(), "documents for two equal instances");
            assertNotNull(a.id);
            assertNotNull(b.id);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aListOfNewEntitiesIsWrittenAndReportedInListOrder(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            // hashCode 15 - seq: a HashMap of the default capacity iterates seq 4..0
            List<OrderEntity> list = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                list.add(new OrderEntity(i));
            }

            Recorder counter = new Recorder();
            m.addListener(counter);
            Outcome<OrderEntity> outcome = new Outcome<>();
            buffered(m).store(list, ORDER_COLL, outcome);
            flushAndWait(m);
            discardUnresolved(m);
            assertEquals(0, outcome.failed.get(), "callback failure: " + outcome.failure());

            List<Map<String, Object>> docs = new ArrayList<>(rawAll(m, ORDER_COLL));
            assertEquals(5, docs.size(), "documents");
            docs.sort((x, y) -> x.get("_id").toString().compareTo(y.get("_id").toString()));
            List<Integer> storedOrder = new ArrayList<>();
            for (Map<String, Object> d : docs) {
                storedOrder.add(((Number) d.get("seq")).intValue());
            }
            assertEquals(List.of(0, 1, 2, 3, 4), storedOrder, "stored order by generated _id");

            List<Integer> preOrder = new ArrayList<>();
            for (Object o : counter.preMapOrder) {
                preOrder.add(((OrderEntity) o).seq);
            }
            List<Integer> postOrder = new ArrayList<>();
            for (Object o : counter.postMapOrder) {
                postOrder.add(((OrderEntity) o).seq);
            }
            assertEquals(List.of(0, 1, 2, 3, 4), preOrder, "preStore map order");
            assertEquals(List.of(0, 1, 2, 3, 4), postOrder, "postStore map order");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theSameInstanceTwiceInAListIsOneDocumentAndOneListenerCall(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            SameEntity a = new SameEntity("once");
            Recorder counter = new Recorder();
            m.addListener(counter);
            Outcome<SameEntity> outcome = new Outcome<>();
            buffered(m).store(new ArrayList<>(List.of(a, a)), SAME_COLL, outcome);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, outcome.failed.get(), "callback failure: " + outcome.failure());
            assertEquals(1, rawAll(m, SAME_COLL).size(), "documents");
            assertEquals(List.of("pre isNew=true", "post isNew=true"), counter.of(a), "listener calls");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aPresetPrimitiveLongIdIsNotNewAndTheSecondStoreUpdates(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Recorder counter = new Recorder();
            m.addListener(counter);
            LongIdEntity o = new LongIdEntity(42L, "first");
            Outcome<LongIdEntity> first = new Outcome<>();
            buffered(m).store(o, LONG_ID_COLL, first);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, first.failed.get(), "first callback failure: " + first.failure());
            assertEquals(List.of("pre isNew=false", "post isNew=false"), counter.of(o), "first store listener calls");
            List<Map<String, Object>> docs = rawAll(m, LONG_ID_COLL);
            assertEquals(1, docs.size(), "document inserted by the upsert");
            assertEquals("first", docs.get(0).get("name"));

            o.name = "second";
            Outcome<LongIdEntity> second = new Outcome<>();
            buffered(m).store(o, LONG_ID_COLL, second);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, second.failed.get(), "second callback failure: " + second.failure());
            assertEquals(List.of("pre isNew=false", "post isNew=false", "pre isNew=false", "post isNew=false"), counter.of(o), "listener calls after the second store");
            docs = rawAll(m, LONG_ID_COLL);
            assertEquals(1, docs.size(), "still one document");
            assertEquals("second", docs.get(0).get("name"), "second value stored");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void insertListWithEqualInstancesWritesTwoDocumentsAndCallsTheListenersForBoth(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            EqualEntity a = new EqualEntity("same");
            EqualEntity b = new EqualEntity("same");
            assertEquals(a, b, "the two instances are equal");
            Recorder counter = new Recorder();
            m.addListener(counter);
            Outcome<EqualEntity> outcome = new Outcome<>();
            buffered(m).insert(new ArrayList<>(List.of(a, b)), INSERT_EQUAL_COLL, outcome);
            flushAndWait(m);
            discardUnresolved(m);

            assertEquals(0, outcome.failed.get(), "callback failure: " + outcome.failure());
            assertEquals(2, rawAll(m, INSERT_EQUAL_COLL).size(), "documents");
            assertEquals(List.of("pre isNew=true", "post isNew=true"), counter.of(a), "listener calls for a");
            assertEquals(List.of("pre isNew=true", "post isNew=true"), counter.of(b), "listener calls for b");
        }
    }
}
