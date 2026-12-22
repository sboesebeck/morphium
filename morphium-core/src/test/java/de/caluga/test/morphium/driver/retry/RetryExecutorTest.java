package de.caluga.test.morphium.driver.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.retry.FailurePhase;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;
import de.caluga.test.DriverMock;

/**
 * #293 phase 1 executor behaviour: retry budget, send-failed vs reply-lost by phase, the
 * retryReads/retryWrites gate, and backoff bounds.
 */
@Tag("core")
public class RetryExecutorTest {

    private static class FastDriver extends DriverMock {
        int retries = 3;
        int sleep = 1;
        boolean retryReads = true;
        boolean retryWrites = true;

        @Override
        public int getRetriesOnNetworkError() {
            return retries;
        }

        @Override
        public int getSleepBetweenErrorRetries() {
            return sleep;
        }

        @Override
        public boolean isRetryReads() {
            return retryReads;
        }

        @Override
        public boolean isRetryWrites() {
            return retryWrites;
        }
    }

    @Test
    public void sendFailedReadIsRetriedUpToTheBudgetAndSucceedsInBetween() throws Exception {
        FastDriver drv = new FastDriver();
        drv.retries = 3;
        AtomicInteger calls = new AtomicInteger();

        String result = RetryExecutor.execute(OpKind.READ, RetryPolicy.forReads(drv), "read", "", false, () -> {
            if (calls.incrementAndGet() < 3) {
                MorphiumDriverNetworkException e = new MorphiumDriverNetworkException("broken pipe");
                e.setFailurePhase(FailurePhase.SENDING);
                throw e;
            }
            return "ok";
        });

        assertEquals("ok", result);
        assertEquals(3, calls.get(), "two transient failures, third attempt succeeds");
    }

    @Test
    public void sendFailedRetriesAreBoundedByThePolicyBudget() {
        FastDriver drv = new FastDriver();
        drv.retries = 3; // NetworkCallHelper's total-attempt semantics kept: 3 attempts
        AtomicInteger calls = new AtomicInteger();

        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> RetryExecutor.execute(
                OpKind.READ, RetryPolicy.forReads(drv), "read", "", false, () -> {
            calls.incrementAndGet();
            MorphiumDriverNetworkException net = new MorphiumDriverNetworkException("broken pipe");
            net.setFailurePhase(FailurePhase.SENDING);
            throw net;
        }));

        assertTrue(e instanceof MorphiumDriverNetworkException);
        assertEquals(3, calls.get(), "attempts are bounded by the policy (the old doCall budget)");
    }

    @Test
    public void lostReplyOnAReadIsRetriedBecauseAReadIsIdempotent() throws Exception {
        FastDriver drv = new FastDriver();
        AtomicInteger calls = new AtomicInteger();

        String result = RetryExecutor.execute(OpKind.READ, RetryPolicy.forReads(drv), "read", "", false, () -> {
            if (calls.incrementAndGet() < 2) {
                throw new MorphiumDriverNoReplyException("no reply");
            }
            return "ok";
        });

        assertEquals("ok", result);
        assertEquals(2, calls.get());
    }

    @Test
    public void lostReplyOnAWriteIsNeverRetriedAndThrowsWriteStateUnknown() {
        FastDriver drv = new FastDriver();
        AtomicInteger calls = new AtomicInteger();

        MorphiumWriteStateUnknownException thrown = assertThrows(MorphiumWriteStateUnknownException.class,
                () -> RetryExecutor.execute(OpKind.WRITE, RetryPolicy.forWrites(drv), "insert", "db.coll", false, () -> {
            calls.incrementAndGet();
            throw new MorphiumDriverNoReplyException("no reply");
        }));

        assertEquals(1, calls.get(), "a lost-reply write must not be re-sent (spec decision 5)");
        assertEquals("insert", thrown.getCommandName());
        assertEquals("db.coll", thrown.getNamespace());
        assertEquals(1, thrown.getAttempts());
    }

    @Test
    public void fatalErrorIsNotRetried() {
        FastDriver drv = new FastDriver();
        AtomicInteger calls = new AtomicInteger();

        MorphiumDriverException dup = new MorphiumDriverException("E11000 duplicate key");
        dup.setMongoCode(11000);
        assertThrows(MorphiumDriverException.class, () -> RetryExecutor.execute(
                OpKind.WRITE, RetryPolicy.forWrites(drv), "insert", "db.coll", false, () -> {
            calls.incrementAndGet();
            throw dup;
        }));
        assertEquals(1, calls.get(), "a deterministic error is never retried");
    }

    @Test
    public void transientTxnIsPropagatedNotRetried() {
        FastDriver drv = new FastDriver();
        AtomicInteger calls = new AtomicInteger();

        MorphiumDriverException conflict = new MorphiumDriverException("WriteConflict");
        conflict.setMongoCode(112);
        assertThrows(MorphiumDriverException.class, () -> RetryExecutor.execute(
                OpKind.WRITE, RetryPolicy.forWrites(drv), "insert", "db.coll", true, () -> {
            calls.incrementAndGet();
            throw conflict;
        }));
        assertEquals(1, calls.get(), "a transient transaction error goes to the transaction layer");
    }

    @Test
    public void retryReadsFalseDisablesReadRetriesEntirely() {
        FastDriver drv = new FastDriver();
        drv.retryReads = false;
        AtomicInteger calls = new AtomicInteger();

        assertThrows(MorphiumDriverNetworkException.class, () -> RetryExecutor.execute(
                OpKind.READ, RetryPolicy.forReads(drv), "read", "", false, () -> {
            calls.incrementAndGet();
            MorphiumDriverNetworkException net = new MorphiumDriverNetworkException("broken pipe");
            net.setFailurePhase(FailurePhase.SENDING);
            throw net;
        }));

        assertEquals(1, calls.get(), "retryReads=false: errors propagate on the first failure");
    }

    @Test
    public void retryWritesFalseDisablesWriteRetries() {
        FastDriver drv = new FastDriver();
        drv.retryWrites = false;
        AtomicInteger calls = new AtomicInteger();

        assertThrows(MorphiumDriverNetworkException.class, () -> RetryExecutor.execute(
                OpKind.WRITE, RetryPolicy.forWrites(drv), "insert", "db.coll", false, () -> {
            calls.incrementAndGet();
            MorphiumDriverNetworkException net = new MorphiumDriverNetworkException("broken pipe");
            net.setFailurePhase(FailurePhase.SENDING);
            throw net;
        }));

        assertEquals(1, calls.get());
    }

    @Test
    public void backoffGrowsExponentiallyAndStaysBounded() {
        FastDriver drv = new FastDriver();
        drv.sleep = 100;
        RetryPolicy policy = RetryPolicy.forReads(drv);
        long first = policy.delayMs(2);   // the attempt about to run: attempt 2 -> base delay
        // jitter is 20%: delays are in [base*2^n, base*2^n*1.2]
        assertTrue(first >= 100 && first <= 120, "first retry delay " + first);
        long later = policy.delayMs(4);   // attempt 4 -> base * 2^2
        assertTrue(later >= 400 && later <= 480, "exponential backoff with jitter, got " + later);
        long capped = policy.delayMs(30);
        assertTrue(capped <= 6000, "delay stays capped at maxDelay (+jitter), got " + capped);
    }
}
