package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;
import de.caluga.test.support.WatchTestSupport;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static de.caluga.test.support.WatchTestSupport.await;
import static de.caluga.test.support.WatchTestSupport.repeatUntil;
import static de.caluga.test.support.WatchTestSupport.watchThreads;
import static org.junit.jupiter.api.Assertions.*;

/** GH-618: an async watch runs on a thread of its own and ends with the Morphium instance. */
@Tag("inmemory")
public class AsyncWatchInMemTest extends MorphiumInMemTestBase {

    private void write() {
        morphium.store(new UncachedObject("value", 1));
    }

    @Test
    public void threeWatchesRunSideBySide() {
        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger();
        AtomicInteger third = new AtomicInteger();
        morphium.watchAsync(UncachedObject.class, true, evt -> first.incrementAndGet() > 0);
        morphium.watchAsync(morphium.getMapper().getCollectionName(UncachedObject.class), true, evt -> second.incrementAndGet() > 0);
        morphium.watchDbAsync(true, (List<Map<String, Object>>) null, evt -> third.incrementAndGet() > 0);

        repeatUntil("all three watches got an event", this::write, () -> first.get() > 0 && second.get() > 0 && third.get() > 0);
        assertTrue(watchThreads().stream().allMatch(t -> t.isDaemon() && !t.isVirtual()));
        assertEquals(3, watchThreads().size());
        assertEquals(0, morphium.getActiveThreads(), "watches do not occupy the async pool");
    }

    @Test
    public void asyncQueryCompletesWhileWatchesRun() throws Exception {
        write();
        morphium.watchAsync(UncachedObject.class, true, evt -> true);
        morphium.watchDbAsync(true, (List<Map<String, Object>>) null, evt -> true);
        CountDownLatch done = new CountDownLatch(1);
        morphium.createQueryFor(UncachedObject.class).countAll(new AsyncOperationCallback<UncachedObject>() {
            @Override
            public void onOperationSucceeded(AsyncOperationType type, Query<UncachedObject> q, long duration, List<UncachedObject> result, UncachedObject entity, Object... param) {
                done.countDown();
            }

            @Override
            public void onOperationError(AsyncOperationType type, Query<UncachedObject> q, long duration, String error, Throwable t, UncachedObject entity, Object... param) {
            }
        });

        assertTrue(done.await(10, TimeUnit.SECONDS), "the async count never ran");
    }

    @Test
    public void watchDbAsyncUsesItsPipeline() {
        String wanted = "watch_wanted";
        Set<String> seen = ConcurrentHashMap.newKeySet();
        morphium.watchDbAsync(morphium.getDatabase(), true, List.of(Map.of("$match", Map.of("ns.coll", wanted))), evt -> {
            seen.add(evt.getNs().get("coll"));
            return true;
        });

        repeatUntil("an event of the wanted collection", () -> {
            // the unwanted event goes first, so it would have arrived when the wanted one does
            morphium.store(new UncachedObject("no", 1), "watch_unwanted", null);
            morphium.store(new UncachedObject("yes", 2), wanted, null);
        }, () -> seen.contains(wanted));
        assertEquals(Set.of(wanted), seen);
    }

    @Test
    public void flagOfTheCallerStopsTheWatch() {
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicInteger events = new AtomicInteger();
        AtomicBoolean returned = morphium.watchDbAsync(true, running, evt -> events.incrementAndGet() > 0);

        assertSame(running, returned);
        repeatUntil("the watch got an event", this::write, () -> events.get() > 0);
        assertFalse(watchThreads().isEmpty());

        running.set(false);
        await("the watch thread ended", () -> watchThreads().isEmpty());
    }

    @Test
    public void closeEndsRunningWatchesQuickly() {
        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger();
        morphium.watchAsync(UncachedObject.class, true, evt -> first.incrementAndGet() > 0);
        morphium.watchDbAsync(true, (List<Map<String, Object>>) null, evt -> second.incrementAndGet() > 0);
        repeatUntil("both watches got an event", this::write, () -> first.get() > 0 && second.get() > 0);
        List<Thread> threads = watchThreads();
        assertEquals(2, threads.size());

        try (var logs = new WatchTestSupport.LogCapture()) {
            long start = System.currentTimeMillis();
            morphium.close();
            long duration = System.currentTimeMillis() - start;
            log.info("close() with two running watches took {}ms, logged {}", duration, logs.all());

            assertTrue(threads.stream().noneMatch(Thread::isAlive), "watch threads left after close()");
            assertTrue(duration < 3000, "close() took " + duration + "ms");
            assertEquals(List.of(), logs.warningsAndErrors());
        }
    }

    @Test
    public void closeFromAWatchCallback() {
        AtomicBoolean closed = new AtomicBoolean();
        morphium.watchAsync(UncachedObject.class, true, evt -> true);
        var instance = morphium;
        instance.watchDbAsync(true, (List<Map<String, Object>>) null, evt -> {
            instance.close();
            closed.set(true);
            return true;
        });
        assertEquals(2, watchThreads().size());

        repeatUntil("close() returned in the callback", () -> {
            if (instance.getConfig() != null) {
                try {
                    write();
                } catch (RuntimeException e) {
                    log.debug("closed while writing", e);
                }
            }
        }, closed::get);
        await("the watch threads ended", () -> watchThreads().isEmpty());
    }

    @Test
    public void watchAfterCloseIsRejected() {
        String collection = morphium.getMapper().getCollectionName(UncachedObject.class);
        morphium.close();

        assertThrows(RejectedExecutionException.class, () -> morphium.watchAsync(UncachedObject.class, true, evt -> true));
        assertThrows(RejectedExecutionException.class, () -> morphium.watchAsync(collection, true, evt -> true));
        assertThrows(RejectedExecutionException.class, () -> morphium.watchDbAsync("test", true, null, evt -> true));
        assertThrows(RejectedExecutionException.class, () -> morphium.watchDbAsync(true, new AtomicBoolean(true), evt -> true));
        assertThrows(RejectedExecutionException.class, () -> morphium.watchDbAsync(true, (List<Map<String, Object>>) null, evt -> true));
    }
}
