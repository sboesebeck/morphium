package de.caluga.morphium;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.query.Query;

/** GH-644: the pool of the async operations grows to its configured maximum. */
@Tag("core")
class AsyncOperationPoolTest {

    @Entity
    public static class Item {
        @Id
        MorphiumId id;
    }

    private static Morphium morphium(Consumer<MorphiumConfig> settings) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("pool_" + UUID.randomUUID().toString().replace("-", ""));
        cfg.driverSettings().setDriverName("InMemDriver");
        cfg.connectionSettings().setMaxConnections(250); // the default; the test run sets less
        settings.accept(cfg);
        return new Morphium(cfg);
    }

    /** queues the tasks and returns how many of them ran at the same time */
    private static int concurrency(Morphium m, int tasks, int expected) throws Exception {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        CountDownLatch together = new CountDownLatch(expected);
        CountDownLatch done = new CountDownLatch(tasks);

        for (int i = 0; i < tasks; i++) {
            m.queueTask(() -> {
                peak.accumulateAndGet(running.incrementAndGet(), Math::max);
                together.countDown();

                try {
                    together.await(1, TimeUnit.SECONDS);
                    Thread.sleep(20); // lets a task above the limit show up
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }

                running.decrementAndGet();
                done.countDown();
            });
        }

        assertTrue(done.await(30, TimeUnit.SECONDS), "tasks not finished");
        return peak.get();
    }

    @Test
    void slowAsyncReadsRunAtTheSameTime() throws Exception {
        try (Morphium m = morphium(c -> {})) {
            CountDownLatch together = new CountDownLatch(4);
            CountDownLatch done = new CountDownLatch(4);
            AtomicInteger alone = new AtomicInteger();

            for (int i = 0; i < 4; i++) {
                m.createQueryFor(Item.class).asList(new AsyncOperationCallback<Item>() {
                    @Override
                    public void onOperationSucceeded(AsyncOperationType type, Query<Item> q, long duration,
                            List<Item> result, Item entity, Object... param) {
                        together.countDown();

                        try {
                            if (!together.await(2, TimeUnit.SECONDS)) {
                                alone.incrementAndGet();
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }

                        done.countDown();
                    }

                    @Override
                    public void onOperationError(AsyncOperationType type, Query<Item> q, long duration, String error,
                            Throwable t, Item entity, Object... param) {
                        alone.incrementAndGet();
                        done.countDown();
                    }
                });
            }

            assertTrue(done.await(30, TimeUnit.SECONDS), "callbacks missing");
            assertEquals(0, alone.get(), "the async reads ran one after the other");
        }
    }

    @Test
    void theMaximumIsALimit() throws Exception {
        try (Morphium m = morphium(c -> c.threadPoolSettings().setThreadPoolAsyncOpMaxSize(2))) {
            assertEquals(2, concurrency(m, 4, 2));
        }
    }

    @Test
    void maximumOfOneIsSerial() throws Exception {
        try (Morphium m = morphium(c -> c.threadPoolSettings().setThreadPoolAsyncOpMaxSize(1))) {
            assertEquals(1, concurrency(m, 3, 1));
        }
    }

    @Test
    void sizeIsAQuarterOfTheConnectionsAndAtLeastTheCoreSize() {
        try (Morphium m = morphium(c -> c.connectionSettings().setMaxConnections(40))) {
            assertEquals(10, m.getAsyncOperationsThreadPool().getMaximumPoolSize());
            assertEquals(10, m.getNumberOfAvailableThreads());
        }

        try (Morphium m = morphium(c -> {
            c.connectionSettings().setMaxConnections(2);
            c.threadPoolSettings().setThreadPoolAsyncOpCoreSize(0);
        })) {
            assertEquals(1, m.getAsyncOperationsThreadPool().getMaximumPoolSize());
        }

        try (Morphium m = morphium(c -> {
            c.connectionSettings().setMaxConnections(8);
            c.threadPoolSettings().setThreadPoolAsyncOpCoreSize(5);
        })) {
            assertEquals(5, m.getAsyncOperationsThreadPool().getCorePoolSize());
            assertEquals(5, m.getAsyncOperationsThreadPool().getMaximumPoolSize());
        }
    }

    @Test
    void maximumBelowCoreSizeIsStillRefused() {
        assertThrows(IllegalArgumentException.class, () -> morphium(c -> {
            c.threadPoolSettings().setThreadPoolAsyncOpCoreSize(5);
            c.threadPoolSettings().setThreadPoolAsyncOpMaxSize(2);
        }));
    }

    @Test
    void idlePoolShrinks() throws Exception {
        try (Morphium m = morphium(c -> c.threadPoolSettings().setThreadPoolAsyncOpKeepAliveTime(0))) {
            concurrency(m, 4, 4);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);

            while (m.getAsyncOperationsThreadPool().getPoolSize() > 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            assertEquals(0, m.getAsyncOperationsThreadPool().getPoolSize());
        }
    }

    @Test
    void threadNumbersAfterCloseAreZero() {
        Morphium m = morphium(c -> {});
        m.close();

        assertDoesNotThrow(() -> {
            assertEquals(0, m.getActiveThreads());
            assertEquals(0, m.getNumberOfAvailableThreads());
        });
    }
}
