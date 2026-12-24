package de.caluga.test.morphium;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.AsyncWriterImpl;
import de.caluga.morphium.writer.WriterTask;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The writer's submit/retry loop must not repeat a failed operation:
 * driver errors are handled (and retried, if at all) by the driver, and
 * everything else is a real failure. Before the retriesOnNetworkError default
 * moved from 1 to 5 (#394) the loop was dead by default; afterwards every
 * exception got four extra attempts.
 */
@Tag("inmemory")
public class WriterRetryIsolationTest {

    @Entity(collectionName = "writer_retry_unique")
    public static class UniqueEntity {
        @Id
        public String id;

        @Index(options = {"unique:true"})
        public String uniqueKey;

        public UniqueEntity() {}

        public UniqueEntity(String id, String uniqueKey) {
            this.id = id;
            this.uniqueKey = uniqueKey;
        }
    }

    private Morphium morphium;
    private AsyncWriterImpl writer;

    @BeforeEach
    public void setup() {
        MorphiumConfig cfg = new MorphiumConfig("writer_retry_isolation_db", 10, 10_000, 1_000);
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        cfg.connectionSettings().setRetriesOnNetworkError(5);
        cfg.connectionSettings().setSleepBetweenNetworkErrorRetries(1);
        morphium = new Morphium(cfg);
        writer = new AsyncWriterImpl();
        writer.setMorphium(morphium);
    }

    @AfterEach
    public void tearDown() {
        if (morphium != null) {
            morphium.close();
        }
    }

    private static class CountingCallback implements AsyncOperationCallback<Object> {
        final AtomicInteger errors = new AtomicInteger();
        final CountDownLatch done = new CountDownLatch(1);
        volatile Throwable last;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<Object> q, long duration, List<Object> result, Object entity, Object... param) {
            done.countDown();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<Object> q, long duration, String error, Throwable t, Object entity, Object... param) {
            errors.incrementAndGet();
            last = t;
            done.countDown();
        }
    }

    private static WriterTask<Object> failingTask(AtomicInteger attempts, RuntimeException toThrow, boolean reportToCallback) {
        return new WriterTask<>() {
            @Override
            public void setCallback(AsyncOperationCallback<Object> cb) {
            }

            @Override
            public void run() {
                attempts.incrementAndGet();
                throw toThrow;
            }
        };
    }

    @Test
    public void asyncDriverErrorIsReportedOnceAndNotResent() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        CountingCallback cb = new CountingCallback();
        writer.submitAndBlockIfNecessary(cb, failingTask(attempts, new MorphiumDriverException("duplicate key"), false));

        assertThat(cb.done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(attempts.get()).as("driver error must not be retried by the writer").isEqualTo(1);
        assertThat(cb.errors.get()).as("callback must see the error exactly once").isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void asyncInsertListWithDuplicateKeyReportsOneError() throws Exception {
        morphium.ensureIndicesFor(UniqueEntity.class);
        morphium.store(new UniqueEntity("id-1", "same-key"));

        CountingCallback cb = new CountingCallback();
        List<Object> list = List.of(new UniqueEntity("id-2", "same-key"));
        writer.insert((List) list, cb);

        assertThat(cb.done.await(5, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(100); // give a (buggy) retry loop time to fire again
        assertThat(cb.errors.get()).as("callback must see the error exactly once").isEqualTo(1);
        assertThat(cb.last).isInstanceOf(MorphiumDriverException.class);
    }

    @Test
    public void asyncOtherRuntimeErrorIsNotRetried() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        CountingCallback cb = new CountingCallback();
        writer.submitAndBlockIfNecessary(cb, failingTask(attempts, new IllegalStateException("mapping failed"), false));

        assertThat(cb.done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(attempts.get()).isEqualTo(1);
        assertThat(cb.errors.get()).isEqualTo(1);
    }

    @Test
    public void syncOtherRuntimeErrorIsNotRetried() {
        AtomicInteger attempts = new AtomicInteger();
        WriterTask<Object> task = new WriterTask<>() {
            @Override
            public void setCallback(AsyncOperationCallback<Object> cb) {
            }

            @Override
            public void run() {
                attempts.incrementAndGet();
                throw new IllegalStateException("mapping failed");
            }
        };

        de.caluga.morphium.writer.MorphiumWriterImpl syncWriter = new de.caluga.morphium.writer.MorphiumWriterImpl();
        syncWriter.setMorphium(morphium);
        assertThatThrownBy(() -> syncWriter.submitAndBlockIfNecessary(null, task))
            // #210: the exception of the task itself, not a RuntimeException around it
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("mapping failed")
            .hasNoCause();
        assertThat(attempts.get()).isEqualTo(1);
    }
}
