package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.WatchCommand;

/**
 * #607: events get their sequence in the order of the writes and are delivered in the order of the sequence. Whoever
 * applies the events of a change stream one after the other ends with the state of the store.
 */
@Tag("core")
@Tag("inmemory")
public class InMemChangeStreamOrderTest {

    private static final String DB = "orderdb";
    private static final String COLL = "c";
    private static final int DOCS = 2000;
    private static final int THREADS = 6;

    private final List<InMemoryDriver> drivers = new ArrayList<>();
    private final AtomicBoolean watching = new AtomicBoolean(true);

    @AfterEach
    public void tearDown() {
        watching.set(false);
        drivers.forEach(InMemoryDriver::close);
    }

    private InMemoryDriver driver(boolean serverMode) throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.setServerMode(serverMode);
        d.setChangeStreamHistoryLimit(200_000);
        d.connect();
        drivers.add(d);
        return d;
    }

    private static long tokenOf(Map<String, Object> event) {
        return Long.parseUnsignedLong((String) ((Map<?, ?>) event.get("_id")).get("_data"), 16);
    }

    /** a watch that records the events in the order of delivery */
    private List<Map<String, Object>> watch(InMemoryDriver d, String coll, Map<String, Object> resumeAfter,
            java.util.function.Consumer<Map<String, Object>> onEvent) throws Exception {
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        WatchCommand cmd = new WatchCommand(d).setDb(DB).setColl(coll).setMaxTimeMS(500).setPipeline(List.of())
                .setFullDocument(WatchCommand.FullDocumentEnum.updateLookup);

        if (resumeAfter != null) {
            cmd.setResumeAfter(resumeAfter);
        }

        cmd.setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);

                if (onEvent != null) {
                    onEvent.accept(data);
                }
            }

            @Override
            public boolean isContinued() {
                return watching.get();
            }
        });
        d.readSingleAnswer(d.runCommand(cmd));
        return events;
    }

    private static void await(Callable<Boolean> condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;

        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, "timeout: " + what);
            Thread.sleep(10);
        }
    }

    /** waits until everything written so far has been delivered */
    private void drain(InMemoryDriver d, List<Map<String, Object>> events) throws Exception {
        d.insert(DB, COLL, List.of(Doc.of("_id", "sentinel")), null);
        await(() -> events.stream().anyMatch(e -> e.get("documentKey") instanceof Map<?, ?> k && "sentinel".equals(k.get("_id"))),
                "the sentinel event");
    }

    private interface Write {
        void write(InMemoryDriver d, int doc, int thread) throws Exception;
    }

    /** every document is written by all threads at the same moment */
    private static void race(InMemoryDriver d, int docs, Write write) throws Exception {
        ExecutorService ex = Executors.newFixedThreadPool(THREADS);
        CyclicBarrier barrier = new CyclicBarrier(THREADS);

        try {
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < THREADS; t++) {
                int thread = t;
                futures.add(ex.submit(() -> {
                    for (int doc = 0; doc < docs; doc++) {
                        barrier.await(20, TimeUnit.SECONDS);
                        write.write(d, doc, thread);
                    }

                    return null;
                }));
            }

            Exception failure = null;

            for (Future<?> f : futures) {
                try {
                    f.get(120, TimeUnit.SECONDS);
                } catch (Exception e) {
                    // a broken or timed out barrier only says that another thread failed
                    if (failure == null || isBarrier(failure)) {
                        failure = e;
                    }
                }
            }

            if (failure != null) {
                throw failure;
            }
        } finally {
            ex.shutdownNow();
        }
    }

    private static boolean isBarrier(Exception e) {
        return e.getCause() instanceof java.util.concurrent.BrokenBarrierException
               || e.getCause() instanceof java.util.concurrent.TimeoutException;
    }

    private static void assertDeliveredInOrder(List<Map<String, Object>> events) {
        long last = 0;
        int late = 0;

        for (Map<String, Object> e : events) {
            long token = tokenOf(e);

            if (token <= last) {
                late++;
            }

            last = Math.max(last, token);
        }

        assertEquals(0, late, "events delivered after an event with a later sequence, of " + events.size());
    }

    /** applies the events in the order of their sequence and compares the outcome with the store */
    private static void assertEventsLeadToStore(InMemoryDriver d, List<Map<String, Object>> events) throws Exception {
        List<Map<String, Object>> sorted = new ArrayList<>(events);
        sorted.sort((a, b) -> Long.compare(tokenOf(a), tokenOf(b)));
        Map<Object, Object> replayed = new HashMap<>();

        for (Map<String, Object> e : sorted) {
            String op = (String) e.get("operationType");

            if ("drop".equals(op)) {
                replayed.clear();
            } else if (e.get("documentKey") instanceof Map<?, ?> key) {
                if ("delete".equals(op)) {
                    replayed.remove(key.get("_id"));
                } else {
                    replayed.put(key.get("_id"), ((Map<?, ?>) e.get("fullDocument")).get("v"));
                }
            }
        }

        Map<Object, Object> stored = new HashMap<>();

        for (Map<String, Object> doc : d.find(DB, COLL, Doc.of(), null, null, 0, 0)) {
            stored.put(doc.get("_id"), doc.get("v"));
        }

        List<Object> differing = new ArrayList<>();

        for (Object id : stored.keySet()) {
            if (!replayed.containsKey(id) || !java.util.Objects.equals(stored.get(id), replayed.get(id))) {
                differing.add(id);
            }
        }

        for (Object id : replayed.keySet()) {
            if (!stored.containsKey(id)) {
                differing.add(id);
            }
        }

        assertEquals(0, differing.size(), "documents whose events lead to another state than the store: "
                + differing.subList(0, Math.min(5, differing.size())));
    }

    private void check(boolean serverMode, boolean prefill, Write write) throws Exception {
        InMemoryDriver d = driver(serverMode);
        List<Map<String, Object>> events = watch(d, COLL, null, null);

        if (prefill) {
            for (int i = 0; i < DOCS; i++) {
                d.insert(DB, COLL, List.of(Doc.of("_id", i, "v", "init")), null);
            }
        }

        race(d, DOCS, write);
        drain(d, events);
        assertEventsLeadToStore(d, events);
        assertDeliveredInOrder(events);
    }

    private static final Write UPDATE = (d, doc, t) -> d.update(DB, COLL, Doc.of("_id", doc), null,
            Doc.of("$set", Doc.of("v", "t" + t)), false, false, null, null);

    @Test
    public void parallelUpdatesInServerMode() throws Exception {
        check(true, true, UPDATE);
    }

    @Test
    public void parallelUpdatesInClientMode() throws Exception {
        check(false, true, UPDATE);
    }

    @Test
    public void parallelReplacements() throws Exception {
        check(true, true, (d, doc, t) -> d.update(DB, COLL, Doc.of("_id", doc), null, Doc.of("v", "t" + t), false, false, null, null));
    }

    @Test
    public void parallelStores() throws Exception {
        check(true, true, (d, doc, t) -> d.store(DB, COLL, List.of(Doc.of("_id", doc, "v", "t" + t)), null));
    }

    @Test
    public void parallelDeletesAndInserts() throws Exception {
        check(true, true, (d, doc, t) -> {
            if (t % 2 == 0) {
                d.delete(DB, COLL, Doc.of("_id", doc), null, false, null, null);
            } else {
                try {
                    d.insert(DB, COLL, List.of(Doc.of("_id", doc, "v", "t" + t)), null);
                } catch (de.caluga.morphium.driver.MorphiumDriverException e) {
                    // the document is there: nothing is written, no event
                    assertTrue(e.getMessage().contains("Duplicate"), e.getMessage());
                }
            }
        });
    }

    @Test
    public void parallelFindAndModify() throws Exception {
        check(true, true, (d, doc, t) -> {
            if (t % 2 == 0) {
                d.findAndOneAndUpdate(DB, COLL, Doc.of("_id", doc), Doc.of("$set", Doc.of("v", "t" + t)), null, null);
            } else {
                d.findAndOneAndReplace(DB, COLL, Doc.of("_id", doc), Doc.of("v", "t" + t), null, null);
            }
        });
    }

    @Test
    public void writesAndDropsOfTheCollection() throws Exception {
        InMemoryDriver d = driver(true);
        List<Map<String, Object>> events = watch(d, COLL, null, null);
        race(d, 500, (drv, i, t) -> {
            if (t == 0 && i % 20 == 0) {
                drv.drop(DB, COLL, null);
            } else {
                drv.store(DB, COLL, List.of(Doc.of("_id", i % 7, "v", i + "-" + t)), null);
            }
        });
        drain(d, events);
        assertEventsLeadToStore(d, events);
        assertDeliveredInOrder(events);
    }

    @Test
    public void createAndDropOfAnIndex() throws Exception {
        InMemoryDriver d = driver(true);
        d.insert(DB, COLL, List.of(Doc.of("_id", 1, "v", 1)), null);
        WatchCommand cmd = new WatchCommand(d).setDb(DB).setColl(COLL).setMaxTimeMS(500).setPipeline(List.of())
                .setShowExpandedEvents(true);
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        cmd.setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);
            }

            @Override
            public boolean isContinued() {
                return watching.get();
            }
        });
        d.readSingleAnswer(d.runCommand(cmd));
        race(d, 300, (drv, i, t) -> {
            if (t % 2 == 0) {
                drv.createIndex(DB, COLL, Doc.of("v", 1), Doc.of("name", "v_1"));
            } else {
                drv.readSingleAnswer(drv.runCommand(new GenericCommand(drv).setDb(DB).setColl(COLL)
                        .setCmdData(Doc.of("dropIndexes", COLL, "index", "v_1", "$db", DB))));
            }
        });
        drain(d, events);
        assertDeliveredInOrder(events);
        // create and drop take turns: a secondary applying them ends with the primary's indexes
        String previous = "dropIndexes";

        for (Map<String, Object> e : events) {
            String op = (String) e.get("operationType");

            if (op.endsWith("Indexes")) {
                assertFalse(op.equals(previous), "two " + op + " events in a row");
                previous = op;
            }
        }

        boolean there = d.getIndexes(DB, COLL).stream().anyMatch(i -> i.containsKey("v"));
        assertEquals(there ? "createIndexes" : "dropIndexes", previous);
    }

    @Test
    public void parallelChangesOfOneUser() throws Exception {
        InMemoryDriver d = driver(true);
        createUser(d);
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        WatchCommand cmd = new WatchCommand(d).setDb("admin").setColl("system.users").setMaxTimeMS(500).setPipeline(List.of());
        cmd.setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);
            }

            @Override
            public boolean isContinued() {
                return watching.get();
            }
        });
        d.readSingleAnswer(d.runCommand(cmd));
        race(d, 200, (drv, i, t) -> drv.readSingleAnswer(drv.runCommand(new GenericCommand(drv).setDb("admin").setColl("$cmd")
                .setCmdData(Doc.of("updateUser", "u", "customData", Doc.of("v", i + "-" + t), "$db", "admin")))));
        await(() -> events.size() >= 200 * THREADS, "all user events, got " + events.size());
        assertDeliveredInOrder(events);
        Map<String, Object> stored = d.find("admin", "system.users", Doc.of("_id", "admin.u"), null, null, 0, 0).get(0);
        assertEquals(stored.get("customData"), ((Map<?, ?>) events.get(events.size() - 1).get("fullDocument")).get("customData"));
    }

    private static void createUser(InMemoryDriver d) throws Exception {
        Map<String, Object> answer = d.readSingleAnswer(d.runCommand(new GenericCommand(d).setDb("admin").setColl("$cmd")
                .setCmdData(Doc.of("createUser", "u", "pwd", "secret", "roles", List.of(), "$db", "admin"))));
        assertEquals(1.0, ((Number) answer.get("ok")).doubleValue(), String.valueOf(answer));
    }

    /** a callback may write and read: it runs without a lock of the store, its own events come after the current one */
    @Test
    public void callbackThatWritesAndWaitsForAReader() throws Exception {
        InMemoryDriver d = driver(true);
        ExecutorService other = Executors.newSingleThreadExecutor();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        List<Map<String, Object>> first = watch(d, COLL, null, e -> {
            try {
                Object id = ((Map<?, ?>) e.get("documentKey")).get("_id");
                other.submit(() -> d.find(DB, COLL, Doc.of(), null, null, 0, 0)).get(5, TimeUnit.SECONDS);

                if (id.equals("a")) {
                    d.insert(DB, COLL, List.of(Doc.of("_id", "b")), null);
                }
            } catch (Exception ex) {
                failures.add(ex);
            }
        });
        List<Map<String, Object>> second = watch(d, COLL, null, null);

        try {
            d.insert(DB, COLL, List.of(Doc.of("_id", "a")), null);
            await(() -> first.size() == 2 && second.size() == 2, "both events for both watches");
        } finally {
            other.shutdownNow();
        }

        assertEquals(List.of(), failures);
        assertDeliveredInOrder(first);
        assertDeliveredInOrder(second);
    }

    /** an event that is still waiting for its delivery is not delivered to a watch that resumes behind it */
    @Test
    public void resumedWatchDoesNotGetAnEventFromBeforeItsResumeToken() throws Exception {
        InMemoryDriver d = driver(true);
        CountDownLatch delivering = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<Map<String, Object>> first = watch(d, COLL, null, e -> {
            if ("a".equals(((Map<?, ?>) e.get("documentKey")).get("_id"))) {
                delivering.countDown();

                try {
                    release.await(20, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        ExecutorService writers = Executors.newFixedThreadPool(2);

        try {
            Future<?> a = writers.submit(() -> d.insert(DB, COLL, List.of(Doc.of("_id", "a")), null));
            assertTrue(delivering.await(10, TimeUnit.SECONDS), "a is being delivered");
            long before = d.getChangeStreamSequence();
            Future<?> b = writers.submit(() -> d.insert(DB, COLL, List.of(Doc.of("_id", "b")), null));
            await(() -> d.getChangeStreamSequence() > before, "b has its sequence");
            List<Map<String, Object>> resumed = watch(d, COLL,
                    Doc.of("_data", String.format("%016x", d.getChangeStreamSequence())), null);
            release.countDown();
            a.get(10, TimeUnit.SECONDS);
            b.get(10, TimeUnit.SECONDS);
            drain(d, resumed);
            assertEquals(List.of("sentinel"), Collections.unmodifiableList(resumed.stream()
                    .map(e -> ((Map<?, ?>) e.get("documentKey")).get("_id")).toList()));
            assertEquals(3, first.size());
        } finally {
            release.countDown();
            writers.shutdownNow();
        }
    }

    /** server mode: a subscriber that failed to take an event gets no later one, its position must not move past the gap */
    @Test
    public void failedDeliveryEndsTheStreamInServerMode() throws Exception {
        InMemoryDriver d = driver(true);
        List<Map<String, Object>> failing = watch(d, COLL, null, e -> {
            throw new IllegalStateException("cannot take " + e.get("documentKey"));
        });
        List<Map<String, Object>> other = watch(d, COLL, null, null);
        d.insert(DB, COLL, List.of(Doc.of("_id", "a")), null);
        d.insert(DB, COLL, List.of(Doc.of("_id", "b")), null);
        await(() -> other.size() == 2, "both events for the other watch");
        assertEquals(1, failing.size(), "nothing after the event that could not be delivered");
    }

    /** a value whose copy for the change stream event fails */
    private static final class Uncopyable extends java.util.LinkedHashMap<String, Object> {
        private volatile boolean armed;

        @Override
        public java.util.Set<Map.Entry<String, Object>> entrySet() {
            if (armed && StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getMethodName().equals("buildChangeStreamEvent")))) {
                throw new IllegalStateException("cannot be copied");
            }

            return super.entrySet();
        }
    }

    @Test
    public void eventThatCannotBeBuiltLeavesNoLockBehind() throws Exception {
        Map<String, Write> writes = new java.util.LinkedHashMap<>();
        writes.put("store", (d, i, t) -> d.store(DB, COLL, List.of(Doc.of("_id", 1, "x", uncopyable(true))), null));
        writes.put("insert", (d, i, t) -> d.insert(DB, COLL, List.of(Doc.of("_id", 2, "x", new Unsizable())), null));
        writes.put("update", (d, i, t) -> d.update(DB, COLL, Doc.of("_id", 1), null, Doc.of("$set", Doc.of("v", 2)), false, false, null, null));
        writes.put("delete", (d, i, t) -> d.delete(DB, COLL, Doc.of("_id", 1), null, false, null, null));
        writes.put("findAndModify", (d, i, t) -> d.findAndOneAndUpdate(DB, COLL, Doc.of("_id", 1), Doc.of("$set", Doc.of("v", 3)), null, null));
        writes.put("findAndReplace", (d, i, t) -> d.findAndOneAndReplace(DB, COLL, Doc.of("_id", 1), Doc.of("x", uncopyable(true)), null, null));
        List<String> locked = new ArrayList<>();

        for (var write : writes.entrySet()) {
            InMemoryDriver d = driver(true);
            WatchCommand cmd = new WatchCommand(d).setDb(DB).setColl(COLL).setMaxTimeMS(500).setPipeline(List.of())
                    .setFullDocumentBeforeChange(WatchCommand.FullDocumentBeforeChangeEnum.whenAvailable);
            cmd.setCb(new DriverTailableIterationCallback() {
                @Override
                public void incomingData(Map<String, Object> data, long dur) {
                }

                @Override
                public boolean isContinued() {
                    return watching.get();
                }
            });
            d.readSingleAnswer(d.runCommand(cmd));
            Uncopyable stored = uncopyable(false);
            d.store(DB, COLL, List.of(Doc.of("_id", 1, "v", 1, "x", stored)), null);
            stored.armed = true;

            try {
                write.getValue().write(d, 0, 0);
            } catch (Exception expected) {
                // the write fails or not: what counts is the lock
            }

            ExecutorService other = Executors.newSingleThreadExecutor();

            try {
                other.submit(() -> d.insert(DB, COLL, List.of(Doc.of("_id", "next")), null)).get(2, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException e) {
                locked.add(write.getKey());
            } finally {
                other.shutdownNow();
            }
        }

        assertEquals(List.of(), locked, "writes that left the lock of the collection behind");
    }

    /** a value whose size estimate for the event fails; insert keeps it, it copies maps and lists only */
    private static final class Unsizable extends java.util.HashSet<Object> {
        @Override
        public java.util.Iterator<Object> iterator() {
            if (StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getMethodName().equals("buildChangeStreamEvent")))) {
                throw new IllegalStateException("cannot be sized");
            }

            return super.iterator();
        }
    }

    /** an insert batch records the events behind the one that cannot be built as well */
    @Test
    public void insertBatchPublishesTheEventsBehindTheOneThatFails() throws Exception {
        InMemoryDriver d = driver(true);
        d.insert(DB, COLL, List.of(Doc.of("_id", "before")), null);
        long start = d.getChangeStreamSequence();

        try {
            d.insert(DB, COLL, List.of(Doc.of("_id", 1), Doc.of("_id", 2, "x", new Unsizable()), Doc.of("_id", 3)), null);
        } catch (Exception expected) {
            // the write is applied, its event is not there
        }

        assertEquals(start + 3, d.getChangeStreamSequence());
        List<Map<String, Object>> events = watch(d, COLL, Map.of("_data", String.format("%016x", start + 2)), null);
        await(() -> !events.isEmpty(), "the event of the third document");
        assertEquals(3, ((Map<?, ?>) events.get(0).get("documentKey")).get("_id"));
    }

    /** a secondary must not continue past a write it gets no event for: the stream ends and cannot be resumed */
    @Test
    public void eventThatCannotBeBuiltEndsTheStreams() throws Exception {
        for (boolean serverMode : new boolean[] {true, false}) {
            InMemoryDriver d = driver(serverMode);
            CountDownLatch ended = new CountDownLatch(1);
            java.util.concurrent.atomic.AtomicReference<String> error = new java.util.concurrent.atomic.AtomicReference<>();
            List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
            WatchCommand cmd = new WatchCommand(d).setDb(DB).setColl(COLL).setMaxTimeMS(500).setPipeline(List.of());
            cmd.setOnTerminalError(reason -> {
                error.set(reason);
                ended.countDown();
            });
            cmd.setCb(new DriverTailableIterationCallback() {
                @Override
                public void incomingData(Map<String, Object> data, long dur) {
                    events.add(data);
                }

                @Override
                public boolean isContinued() {
                    return watching.get();
                }
            });
            d.readSingleAnswer(d.runCommand(cmd));
            d.insert(DB, COLL, List.of(Doc.of("_id", "before")), null);
            long token = d.getChangeStreamSequence();

            try {
                d.store(DB, COLL, List.of(Doc.of("_id", "lost", "x", uncopyable(true))), null);
            } catch (Exception expected) {
                // the write is applied, its event is not there
            }

            d.insert(DB, COLL, List.of(Doc.of("_id", "after")), null);
            assertTrue(ended.await(10, TimeUnit.SECONDS), "stream ended, server mode " + serverMode);
            assertTrue(error.get().contains("ChangeStreamHistoryLost"), error.get());
            assertEquals(1, events.size(), "only the event before the gap, server mode " + serverMode);
            assertFalse(d.canResumeChangeStream(token), "resume across the gap");
            assertTrue(d.canResumeChangeStream(d.getChangeStreamSequence()), "resume behind the gap");
        }
    }

    private static Uncopyable uncopyable(boolean armed) {
        Uncopyable u = new Uncopyable();
        u.put("a", 1);
        u.armed = armed;
        return u;
    }

    /** a thread that holds a read lock does not wait for the delivery: the callback may need the write lock */
    @Test
    public void noThreadWaitsForTheDeliveryWhileItHoldsAReadLock() throws Exception {
        InMemoryDriver d = driver(true);
        d.insert(DB, "a", List.of(Doc.of("_id", 1)), null);
        CountDownLatch delivering = new CountDownLatch(1);
        CountDownLatch written = new CountDownLatch(1);
        watch(d, COLL, null, e -> {
            if ("first".equals(((Map<?, ?>) e.get("documentKey")).get("_id"))) {
                delivering.countDown();

                try {
                    written.await(10, TimeUnit.SECONDS);
                    d.insert(DB, "a", List.of(Doc.of("_id", 2)), null);
                } catch (Exception ex) {
                    throw new RuntimeException(ex);
                }
            }
        });
        java.lang.reflect.Method getLock = InMemoryDriver.class.getDeclaredMethod("getCollectionLock", String.class, String.class);
        getLock.setAccessible(true);
        var read = ((java.util.concurrent.locks.ReadWriteLock) getLock.invoke(d, DB, "a")).readLock();
        ExecutorService writers = Executors.newFixedThreadPool(2);

        try {
            writers.submit(() -> d.insert(DB, COLL, List.of(Doc.of("_id", "first")), null));
            assertTrue(delivering.await(10, TimeUnit.SECONDS));
            Future<?> second = writers.submit(() -> {
                read.lock();

                try {
                    d.insert(DB, COLL, List.of(Doc.of("_id", "second")), null);
                    written.countDown();
                } finally {
                    read.unlock();
                }

                return null;
            });
            second.get(5, TimeUnit.SECONDS);
            assertEquals(2, d.find(DB, "a", Doc.of(), null, null, 0, 0).size());
        } finally {
            written.countDown();
            writers.shutdownNow();
        }
    }

    /** writes into collections that are just being created, while the database is dropped again and again */
    @Test
    public void writesAndDropsOfTheDatabase() throws Exception {
        InMemoryDriver d = driver(true);
        List<Map<String, Object>> events = watch(d, "1", null, null);
        race(d, 1500, (drv, i, t) -> {
            if (t == 0) {
                drv.drop(DB, null);
            } else {
                drv.store(DB, "coll" + i + "_" + t, List.of(Doc.of("_id", i + "_" + t, "v", 1)), null);
            }
        });
        d.insert(DB, COLL, List.of(Doc.of("_id", "sentinel", "v", 1)), null);
        await(() -> events.stream().anyMatch(e -> e.get("documentKey") instanceof Map<?, ?> k && "sentinel".equals(k.get("_id"))),
                "the sentinel event");
        assertDeliveredInOrder(events);
        java.util.Set<Object> replayed = new java.util.HashSet<>();

        for (Map<String, Object> e : events) {
            if (((String) e.get("operationType")).startsWith("drop")) {
                replayed.clear();
            } else if (e.get("documentKey") instanceof Map<?, ?> key) {
                replayed.add(key.get("_id"));
            }
        }

        java.util.Set<Object> stored = new java.util.HashSet<>();

        for (String coll : d.listCollections(DB, null)) {
            d.find(DB, coll, Doc.of(), null, null, 0, 0).forEach(doc -> stored.add(doc.get("_id")));
        }

        assertEquals(stored, replayed);
    }
}
