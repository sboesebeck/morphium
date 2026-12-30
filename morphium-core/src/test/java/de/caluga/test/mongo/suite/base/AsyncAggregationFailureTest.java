package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-157: a failed asynchronous aggregation has to tell its callback. {@code AggregatorImpl} (the wire drivers) caught the driver exception, logged it and never called
 * the callback, so whoever waited for the answer waited for ever.
 */
@Tag("core")
public class AsyncAggregationFailureTest extends MultiDriverTestBase {

    /** The callback of a test: exactly one of the two answers counts down the latch. */
    private static final class Answer<T> implements AsyncOperationCallback<T> {
        final CountDownLatch answered = new CountDownLatch(1);
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicBoolean succeeded = new AtomicBoolean();

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded.set(true);
            answered.countDown();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            this.error.set(t);
            answered.countDown();
        }
    }

    private Aggregator<UncachedObject, Map> failingAggregation(Morphium morphium) throws Exception {
        createUncachedObjects(morphium, 3);
        Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
        // an operator that no server knows: the command fails
        agg.project(Map.of("x", Map.of("$noSuchOperator", 1)));
        return agg;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    @SuppressWarnings("unchecked")
    public void aFailedAsynchronousAggregationTellsTheCallback(Morphium morphium) throws Exception {
        try (morphium) {
            Answer<Map> answer = new Answer<>();
            failingAggregation(morphium).aggregate(answer);

            assertTrue(answer.answered.await(10, TimeUnit.SECONDS), "the callback is told: it waits for an answer");
            assertNotNull(answer.error.get());
            assertFalse(answer.succeeded.get());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    @SuppressWarnings("unchecked")
    public void aFailedAsynchronousMapAggregationTellsTheCallback(Morphium morphium) throws Exception {
        try (morphium) {
            Answer<Map<String, Object>> answer = new Answer<>();
            failingAggregation(morphium).aggregateMap(answer);

            assertTrue(answer.answered.await(10, TimeUnit.SECONDS), "the callback is told: it waits for an answer");
            assertNotNull(answer.error.get());
            assertFalse(answer.succeeded.get());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    @SuppressWarnings("unchecked")
    public void aGoodAsynchronousAggregationStillSucceeds(Morphium morphium) throws Exception {
        try (morphium) {
            createUncachedObjects(morphium, 3);
            Answer<Map> answer = new Answer<>();
            morphium.createAggregator(UncachedObject.class, Map.class).project("counter").aggregate(answer);

            assertTrue(answer.answered.await(10, TimeUnit.SECONDS));
            assertTrue(answer.succeeded.get());
            assertNull(answer.error.get());
        }
    }
}
