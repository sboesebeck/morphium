package de.caluga.test.morphium;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The write buffer count has to cover a flush in progress. Callers (and TestUtils.waitForWrites)
 * read "count == 0" as "everything is written and the cache is cleared"; the count used to drop to
 * 0 when a flush started, because the queue leaves the buffer before it is written.
 */
@Tag("inmemory")
class BufferedWriterInFlightCountTest {

    @Entity(collectionName = "buffered_inflight_entity")
    @Cache(maxEntries = 1000, timeout = 600_000)
    @WriteBuffer(size = 100, strategy = WriteBuffer.STRATEGY.JUST_WARN, timeout = 150)
    public static class CachedBufferedEntity {
        @Id
        public String id;
        public String value;
    }

    private static class FailingAfterInsertDriver extends InMemoryDriver {
        @Override
        public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objects,
                                                Map<String, Object> wc) {
            super.insert(db, collection, objects, wc);
            throw new MorphiumDriverException("reply lost after insert");
        }
    }

    private static class ReaderDuringInsertDriver extends InMemoryDriver {
        volatile Runnable afterInsert;

        @Override
        public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objects,
                                                Map<String, Object> wc) {
            List<Map<String, Object>> ret = super.insert(db, collection, objects, wc);
            Runnable hook = afterInsert;

            if (hook != null) {
                hook.run();
            }

            return ret;
        }
    }

    /** Blocks the flush inside the success callback until the test releases it. */
    private static class BlockingCallback implements AsyncOperationCallback<CachedBufferedEntity> {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger errors = new AtomicInteger();

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<CachedBufferedEntity> query, long duration,
                                         List<CachedBufferedEntity> result, CachedBufferedEntity entity, Object... param) {
            entered.countDown();

            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<CachedBufferedEntity> query, long duration,
                                     String error, Throwable throwable, CachedBufferedEntity entity, Object... param) {
            errors.incrementAndGet();
            entered.countDown();
        }
    }

    private Morphium morphium;

    @AfterEach
    void tearDown() {
        if (morphium != null) {
            morphium.close();
        }
    }

    private BufferedMorphiumWriterImpl initializeMorphium(int granularityMs) {
        MorphiumConfig config = new MorphiumConfig("buffered_inflight_test_db", 10, 10_000, 10_000);
        config.driverSettings().setDriverName(InMemoryDriver.driverName);
        config.writerSettings().setWriteBufferTimeGranularity(granularityMs);
        morphium = new Morphium(config);
        return (BufferedMorphiumWriterImpl) morphium.getConfig().writerSettings().getBufferedWriter();
    }

    private static CachedBufferedEntity entity(String id) {
        CachedBufferedEntity e = new CachedBufferedEntity();
        e.id = id;
        e.value = "value of " + id;
        return e;
    }

    /**
     * Fills the result cache for the entity, as a reading query would, and returns the cache key.
     * Done by hand because queries do not use the read cache on the InMemoryDriver.
     */
    private String fillCache() {
        Query<CachedBufferedEntity> q = morphium.createQueryFor(CachedBufferedEntity.class);
        String key = morphium.getCache().getCacheKey(q);
        List<CachedBufferedEntity> result = q.asList();
        assertThat(result).isNotEmpty();
        morphium.getCache().addToCache(key, CachedBufferedEntity.class, result);
        assertThat(morphium.getCache().isCached(CachedBufferedEntity.class, key)).isTrue();
        return key;
    }

    @Test
    void countCoversExplicitFlushInProgressIncludingCacheClear() throws Exception {
        // housekeeping practically off: only the explicit flush below runs
        BufferedMorphiumWriterImpl writer = initializeMorphium(300_000);
        BlockingCallback callback = new BlockingCallback();
        writer.insert(entity("one"), null, callback);
        writer.insert(entity("two"), null, null);
        assertThat(writer.writeBufferCount()).isEqualTo(2);

        AtomicReference<Throwable> flushError = new AtomicReference<>();
        Thread flusher = new Thread(() -> {
            try {
                writer.flush();
            } catch (Throwable t) {
                flushError.set(t);
            }
        }, "inflight-test-flusher");
        flusher.start();

        try {
            assertThat(callback.entered.await(10, TimeUnit.SECONDS)).isTrue();
            // The bulk is written and the queue has left the buffer, but the flush is not done:
            // callbacks are running and the cache clear after them is still to come.
            assertThat(morphium.createQueryFor(CachedBufferedEntity.class).countAll()).isEqualTo(2);
            assertThat(writer.writeBufferCount()).isEqualTo(2);
            assertThat(morphium.getBufferedWriterBufferCount()).isEqualTo(2);
            assertThat(morphium.getWriteBufferCount()).isGreaterThan(0);
            // a second flush from another thread must neither take the queue again nor reset the count
            writer.flush();
            writer.flush(CachedBufferedEntity.class);
            assertThat(writer.writeBufferCount()).isEqualTo(2);

            // A reader caches a result while the flush is still running...
            String key = fillCache();
            // ...and polls the count like TestUtils.waitForWrites does.
            AtomicBoolean cachedWhenCountReachedZero = new AtomicBoolean(true);
            Thread poller = new Thread(() -> {
                while (writer.writeBufferCount() > 0) {
                    Thread.onSpinWait();
                }

                cachedWhenCountReachedZero.set(morphium.getCache().isCached(CachedBufferedEntity.class, key));
            }, "inflight-test-poller");
            poller.start();
            Thread.sleep(200);
            assertThat(poller.isAlive()).as("count must stay above 0 while the flush is blocked").isTrue();

            callback.release.countDown();
            poller.join(10_000);
            assertThat(poller.isAlive()).isFalse();
            // count 0 is only reported after the cache clear of the flush
            assertThat(cachedWhenCountReachedZero).isFalse();
        } finally {
            callback.release.countDown();
            flusher.join(10_000);
        }

        assertThat(flusher.isAlive()).isFalse();
        assertThat(flushError.get()).isNull();
        assertThat(callback.errors).hasValue(0);
        assertThat(writer.writeBufferCount()).isZero();
        assertThat(morphium.getWriteBufferCount()).isZero();
    }

    @Test
    void countCoversHousekeepingFlushInProgress() throws Exception {
        // the housekeeping thread flushes by timeout (150ms on the entity)
        BufferedMorphiumWriterImpl writer = initializeMorphium(20);
        BlockingCallback callback = new BlockingCallback();
        writer.insert(entity("one"), null, callback);

        try {
            assertThat(callback.entered.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(callback.errors).hasValue(0);
            assertThat(morphium.createQueryFor(CachedBufferedEntity.class).countAll()).isEqualTo(1);
            assertThat(writer.writeBufferCount()).isEqualTo(1);
            String key = fillCache();
            Thread.sleep(200);
            assertThat(writer.writeBufferCount()).isEqualTo(1);

            callback.release.countDown();
            long deadline = System.currentTimeMillis() + 10_000;

            while (writer.writeBufferCount() > 0 && System.currentTimeMillis() < deadline) {
                Thread.onSpinWait();
            }

            assertThat(writer.writeBufferCount()).isZero();
            assertThat(morphium.getCache().isCached(CachedBufferedEntity.class, key)).isFalse();
        } finally {
            callback.release.countDown();
        }
    }

    @Test
    void successCallbackRunsAfterCacheClear() throws Exception {
        BufferedMorphiumWriterImpl writer = initializeMorphium(300_000);
        MorphiumDriver original = morphium.getDriver();
        ReaderDuringInsertDriver driver = new ReaderDuringInsertDriver();
        driver.connect();
        morphium.setDriver(driver);

        try {
            writer.insert(entity("one"), null, null);
            writer.flush();
            AtomicReference<String> key = new AtomicReference<>();
            AtomicReference<Boolean> cachedInCallback = new AtomicReference<>();
            // a reader that caches a result while the bulk is on its way, after the clear of the queue phase
            driver.afterInsert = () -> key.set(fillCache());

            writer.insert(entity("two"), null, new AsyncOperationCallback<CachedBufferedEntity>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<CachedBufferedEntity> query, long duration,
                                                 List<CachedBufferedEntity> result, CachedBufferedEntity entity, Object... param) {
                    cachedInCallback.set(morphium.getCache().isCached(CachedBufferedEntity.class, key.get()));
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<CachedBufferedEntity> query, long duration,
                                             String error, Throwable throwable, CachedBufferedEntity entity, Object... param) {
                }
            });
            writer.flush();

            assertThat(key.get()).as("the reader ran during the bulk").isNotNull();
            assertThat(cachedInCallback.get()).isEqualTo(Boolean.FALSE);
            assertThat(morphium.createQueryFor(CachedBufferedEntity.class).countAll()).isEqualTo(2);
        } finally {
            driver.afterInsert = null;
            morphium.setDriver(original);
            driver.close();
        }
    }

    @Test
    void countIsZeroAfterFlushWhoseBulkThrows() throws Exception {
        BufferedMorphiumWriterImpl writer = initializeMorphium(300_000);
        MorphiumDriver original = morphium.getDriver();
        FailingAfterInsertDriver failing = new FailingAfterInsertDriver();
        failing.connect();
        morphium.setDriver(failing);
        BlockingCallback callback = new BlockingCallback();

        try {
            writer.insert(entity("possibly-written"), null, callback);
            assertThat(writer.writeBufferCount()).isEqualTo(1);
            writer.flush();

            assertThat(callback.errors).hasValue(1);
            assertThat(writer.getUnresolvedWrites()).hasSize(1);
            assertThat(writer.writeBufferCount()).isZero();
            assertThat(morphium.getBufferedWriterBufferCount()).isZero();
        } finally {
            morphium.setDriver(original);
            failing.close();
        }
    }

    @Test
    void countIsZeroAfterFlushThatThrows() {
        BufferedMorphiumWriterImpl writer = initializeMorphium(300_000);
        // an Error is not swallowed by the callback handling, so it leaves the flush itself
        writer.insert(entity("one"), null, new AsyncOperationCallback<CachedBufferedEntity>() {
            @Override
            public void onOperationSucceeded(AsyncOperationType type, Query<CachedBufferedEntity> query, long duration,
                                             List<CachedBufferedEntity> result, CachedBufferedEntity entity, Object... param) {
                throw new AssertionError("callback failed hard");
            }

            @Override
            public void onOperationError(AsyncOperationType type, Query<CachedBufferedEntity> query, long duration,
                                         String error, Throwable throwable, CachedBufferedEntity entity, Object... param) {
            }
        });
        assertThat(writer.writeBufferCount()).isEqualTo(1);

        assertThatThrownBy(writer::flush).isInstanceOf(AssertionError.class).hasMessageContaining("callback failed hard");

        assertThat(writer.writeBufferCount()).isZero();
        assertThat(morphium.createQueryFor(CachedBufferedEntity.class).countAll()).isEqualTo(1);
    }
}
