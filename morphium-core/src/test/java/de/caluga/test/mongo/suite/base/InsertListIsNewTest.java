package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MOR-193: {@code insert(List)} always creates the documents, so the listeners are told {@code isNew = true} for every entity, also for one with a preset id, on the direct
 * and on the buffered writer. The callback of one call is called once, not once per class of the list.
 */
@Tag("core")
public class InsertListIsNewTest extends MultiDriverTestBase {

    @Entity(collectionName = "mor193_a")
    @NoCache
    @WriteBuffer(size = 100, timeout = 600000)
    public static class A {
        @Id
        public String id;
        public String name;

        public A() {
        }

        A(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    @Entity(collectionName = "mor193_b")
    @NoCache
    @WriteBuffer(size = 100, timeout = 600000)
    public static class B {
        @Id
        public String id;
        public String name;

        public B() {
        }

        B(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    /** what the listener was told, per instance */
    private static class Recorder extends MorphiumStorageAdapter<Object> {
        final Map<Object, List<String>> calls = Collections.synchronizedMap(new IdentityHashMap<>());

        private void note(Object o, String what) {
            calls.computeIfAbsent(o, k -> Collections.synchronizedList(new ArrayList<>())).add(what);
        }

        @Override
        public void preStore(Morphium m, Map<Object, Boolean> isNew) {
            isNew.forEach((o, n) -> note(o, "pre " + n));
        }

        @Override
        public void postStore(Morphium m, Map<Object, Boolean> isNew) {
            isNew.forEach((o, n) -> note(o, "post " + n));
        }
    }

    private static class Counter<T> implements AsyncOperationCallback<T> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded.incrementAndGet();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            failed.incrementAndGet();
        }
    }

    private static void clear(Morphium m) {
        // the direct writer drops at once; for a @WriteBuffer class Morphium.dropCollection() only queues the drop, which then runs beside the inserts of the test
        MorphiumWriter direct = m.getConfig().writerSettings().getWriter();
        direct.dropCollection(A.class, null, null);
        direct.dropCollection(B.class, null, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void run(Morphium m, boolean buffered) throws Exception {
        clear(m);
        Recorder recorder = new Recorder();
        m.addListener(recorder);
        MorphiumWriter w = buffered ? m.getConfig().writerSettings().getBufferedWriter() : m.getConfig().writerSettings().getWriter();

        A withId = new A("preset-a", "a1");
        A withoutId = new A(null, "a2");
        B otherClass = new B("preset-b", "b1");
        List<Object> list = new ArrayList<>(List.of(withId, withoutId, otherClass));
        Counter counter = new Counter();

        w.insert((List) list, counter);

        if (buffered) {
            w.flush();
            TestUtils.waitForConditionToBecomeTrue(10000, "buffer not empty", () -> w.writeBufferCount() == 0);
        }

        // an insert with a callback runs in the background: the callback is its last step
        TestUtils.waitForConditionToBecomeTrue(10000, "no callback", () -> counter.succeeded.get() + counter.failed.get() > 0);
        // time for a second callback, which must not come
        Thread.sleep(300);

        for (Object o : list) {
            assertEquals(List.of("pre true", "post true"), recorder.calls.get(o), (buffered ? "buffered " : "direct ") + o.getClass().getSimpleName() + (o == withId ? " with an id" : ""));
        }

        assertEquals(1, counter.succeeded.get(), (buffered ? "buffered" : "direct") + ": the callback is called once per call, not once per class of the list");
        assertEquals(0, counter.failed.get());
        assertEquals(2, m.createQueryFor(A.class).countAll());
        assertEquals(1, m.createQueryFor(B.class).countAll());
        m.removeListener(recorder);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theDirectWriterReportsIsNewForEveryEntity(Morphium m) throws Exception {
        try (m) {
            run(m, false);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theBufferedWriterReportsIsNewForEveryEntity(Morphium m) throws Exception {
        try (m) {
            run(m, true);
        }
    }
}
