package de.caluga.test.morphium.driver;

import ch.qos.logback.classic.Level;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.test.mongo.suite.data.UncachedObject;
import de.caluga.test.support.TestConfig;
import de.caluga.test.support.WatchTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static de.caluga.test.support.WatchTestSupport.await;
import static de.caluga.test.support.WatchTestSupport.repeatUntil;
import static de.caluga.test.support.WatchTestSupport.watchThreads;
import static org.junit.jupiter.api.Assertions.*;

/** GH-618: async watches against a server: they end with close(), which logs neither WARN nor ERROR. */
@Tag("external")
@Tag("driver")
@Timeout(value = 2, unit = TimeUnit.MINUTES)
public class AsyncWatchServerTest {
    private final Logger log = LoggerFactory.getLogger(AsyncWatchServerTest.class);
    private final List<Morphium> instances = new ArrayList<>();

    private Morphium create(String driverName, int maxWaitTime, boolean shared) {
        MorphiumConfig cfg = TestConfig.load();
        cfg.driverSettings().setDriverName(driverName);
        cfg.driverSettings().setSharedConnectionPool(shared);
        cfg.connectionSettings().setMaxWaitTime(maxWaitTime);
        Morphium m = new Morphium(cfg);
        instances.add(m);
        return m;
    }

    private Morphium pooled() {
        return create(PooledDriver.driverName, 2000, false);
    }

    @AfterEach
    public void closeAll() {
        instances.forEach(Morphium::close);
        instances.clear();
    }

    private static void write(Morphium m) {
        m.store(new UncachedObject("value", 1));
    }

    /** Starts a collection watch and, if asked for, a database watch, and waits until each got an event. */
    private void startWatches(Morphium watcher, Morphium writer, boolean databaseToo) {
        AtomicInteger first = new AtomicInteger();
        AtomicInteger second = new AtomicInteger(databaseToo ? 0 : 1);
        watcher.watchAsync(UncachedObject.class, true, evt -> first.incrementAndGet() > 0);

        if (databaseToo) {
            watcher.watchDbAsync(true, (List<Map<String, Object>>) null, evt -> second.incrementAndGet() > 0);
        }

        repeatUntil("every watch got an event", () -> write(writer), () -> first.get() > 0 && second.get() > 0);
    }

    private long closeQuietly(Morphium m, List<Thread> threads, long limit) {
        try (var logs = new WatchTestSupport.LogCapture()) {
            String driver = m.getDriver().getName();
            long start = System.currentTimeMillis();
            m.close();
            long duration = System.currentTimeMillis() - start;
            log.info("close() with {} running watches ({}) took {}ms, logged {}", threads.size(), driver, duration, logs.all());

            assertTrue(threads.stream().noneMatch(Thread::isAlive), "watch threads left after close()");
            assertTrue(duration < limit, "close() took " + duration + "ms");
            assertEquals(List.of(), logs.warningsAndErrors());
            return duration;
        }
    }

    @Test
    public void pooledCloseWithRunningWatches() {
        Morphium m = pooled();
        startWatches(m, m, true);
        List<Thread> threads = watchThreads();
        assertEquals(2, threads.size());

        closeQuietly(m, threads, 5000);
    }

    /** The server answers the getMore only after 20s, close() does not wait for that. */
    @Test
    public void closeDoesNotWaitForALongGetMore() {
        Morphium m = create(PooledDriver.driverName, 20_000, false);
        startWatches(m, m, true);
        List<Thread> threads = watchThreads();
        assertEquals(2, threads.size());

        closeQuietly(m, threads, 8000);
    }

    @Test
    public void closeEndsAWatchWhoseListenerHangs() {
        Morphium m = pooled();
        CountDownLatch entered = new CountDownLatch(1);
        m.watchAsync(UncachedObject.class, true, evt -> {
            entered.countDown();

            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            return true;
        });
        repeatUntil("the listener was called", () -> write(m), () -> entered.getCount() == 0);
        List<Thread> threads = watchThreads();
        assertEquals(1, threads.size());

        long start = System.currentTimeMillis();
        m.close();
        assertTrue(System.currentTimeMillis() - start < 8000);
        await("the watch thread ended", () -> watchThreads().isEmpty());
    }

    @Test
    public void sharedPoolSurvivesOneInstanceClosing() {
        Morphium first = create(PooledDriver.driverName, 2000, true);
        Morphium second = create(PooledDriver.driverName, 2000, true);
        assertSame(first.getDriver(), second.getDriver());
        startWatches(first, first, false);
        List<Thread> firstThreads = watchThreads();
        assertEquals(1, firstThreads.size());

        AtomicInteger events = new AtomicInteger();
        second.watchAsync(UncachedObject.class, true, evt -> events.incrementAndGet() > 0);
        repeatUntil("the watch of the second instance got an event", () -> write(second), () -> events.get() > 0);

        closeQuietly(first, firstThreads, 5000);

        int before = events.get();
        repeatUntil("the other watch still gets events", () -> write(second), () -> events.get() > before);
        List<Thread> secondThreads = watchThreads();
        assertEquals(1, secondThreads.size());
        closeQuietly(second, secondThreads, 5000);
    }

    @Test
    public void singleConnectCloseWithRunningWatch() {
        Morphium watcher = create(SingleMongoConnectDriver.driverName, 2000, false);
        startWatches(watcher, pooled(), false);
        List<Thread> threads = watchThreads();
        assertEquals(1, threads.size());

        closeQuietly(watcher, threads, 5000);
    }

    @Test
    public void closeFromAWatchCallback() {
        Morphium m = pooled();
        Morphium writer = pooled();
        AtomicBoolean closed = new AtomicBoolean();
        m.watchAsync(UncachedObject.class, true, evt -> {
            m.close();
            closed.set(true);
            return true;
        });
        assertEquals(1, watchThreads().size());

        repeatUntil("close() returned in the callback", () -> write(writer), closed::get);
        await("the watch thread ended", () -> watchThreads().isEmpty());
    }

    @Test
    public void failingWatchIsLoggedWithoutDocumentContents() {
        Morphium m = pooled();

        try (var logs = new WatchTestSupport.LogCapture()) {
            m.watchAsync(UncachedObject.class, true, evt -> {
                throw new IllegalStateException("cannot handle " + evt.getFullDocument());
            });
            repeatUntil("the failure was logged", () -> m.store(new UncachedObject("confidential", 1)),
                    () -> logs.events().stream().anyMatch(e -> e.getLevel() == Level.ERROR));

            var error = logs.events().stream().filter(e -> e.getLevel() == Level.ERROR).findFirst().orElseThrow();
            assertTrue(error.getFormattedMessage().contains(".uncached_object"), error.getFormattedMessage());
            assertTrue(error.getFormattedMessage().contains(IllegalStateException.class.getName()), error.getFormattedMessage());
            assertFalse(error.getFormattedMessage().contains("confidential"));
            assertNull(error.getThrowableProxy(), "the cause is only logged at DEBUG");
        }

        await("the watch thread ended", () -> watchThreads().isEmpty());
    }
}
