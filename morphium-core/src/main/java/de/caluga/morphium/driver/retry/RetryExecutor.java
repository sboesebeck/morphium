package de.caluga.morphium.driver.retry;

import de.caluga.morphium.driver.MorphiumDriverException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Predicate;

/**
 * The one retry mechanism (#293, section 5.1): run an operation under a {@link RetryPolicy},
 * classify every failure with {@link ErrorClassifier}, retry what the table says is retryable
 * for this operation kind, and give up loudly when it is not. Replaces {@code NetworkCallHelper}
 * and the retry loops of the command layer; the old loops are deleted, not kept behind a flag.
 *
 * <p>Phase 1 semantics for {@link ErrorCategory#REPLY_LOST}: a read retries (it is
 * idempotent), a write throws {@link MorphiumWriteStateUnknownException} - the command may or
 * may not have been executed and must never be blindly re-sent (spec decision 5; phase 2 makes
 * the retry safe with {@code (lsid, txnNumber)}).
 */
public final class RetryExecutor {

    private static final Logger log = LoggerFactory.getLogger(RetryExecutor.class);

    private RetryExecutor() {
    }

    /** One attempt of the operation; {@code describe} names it for the log and the exceptions. */
    @FunctionalInterface
    public interface RetryableOperation<T> {
        T attempt() throws MorphiumDriverException;
    }

    /**
     * Runs {@code op} under {@code policy}: retries classified-retryable failures for
     * {@code kind} up to the policy's budget with exponential backoff, and propagates
     * everything else.
     *
     * @param describe operation name for log lines and {@link MorphiumWriteStateUnknownException}
     * @param namespace the namespace the operation targets (may be {@code null})
     */
    public static <T> T execute(OpKind kind, RetryPolicy policy, String describe, String namespace,
            boolean inTransaction, RetryableOperation<T> op) throws MorphiumDriverException {
        return execute(kind, policy, describe, namespace, inTransaction, cls -> true, op);
    }

    /**
     * As {@link #execute(OpKind, RetryPolicy, String, String, boolean, RetryableOperation)}, but a
     * failure is only retried if {@code mayRetry} accepts it as well - for an operation that must not be
     * sent again in cases in which others of its kind are.
     */
    public static <T> T execute(OpKind kind, RetryPolicy policy, String describe, String namespace,
            boolean inTransaction, Predicate<ErrorClassification> mayRetry, RetryableOperation<T> op)
            throws MorphiumDriverException {
        int maxAttempts = policy.maxAttempts(kind);
        int attempt = 0;

        while (true) {
            attempt++;
            try {
                return op.attempt();
            } catch (RuntimeException e) {
                // the connection layer tagged the phase it saw the failure in (#293 5.3);
                // an untagged failure is classified by the exception's own shape
                ErrorClassification cls = ErrorClassifier.classify(e, null,
                        e instanceof de.caluga.morphium.driver.MorphiumDriverException mde ? mde.getFailurePhase() : null,
                        inTransaction);

                if (!cls.retryable(kind) || !mayRetry.test(cls)) {
                    if (kind == OpKind.WRITE && cls.category() == ErrorCategory.REPLY_LOST) {
                        // spec decision 5: never blindly re-send a write whose outcome is unknown
                        throw new de.caluga.morphium.driver.MorphiumWriteStateUnknownException(describe, namespace, attempt, e);
                    }
                    throw asDriverException(e);
                }

                if (attempt >= maxAttempts) {
                    log.debug("{}: retries exhausted after {} attempt(s) - rethrowing {}", describe, attempt, cls);
                    throw asDriverException(e);
                }

                long delay = policy.delayMs(attempt + 1);
                log.warn("{} failed ({}) - retry {}/{} in {} ms", describe, cls, attempt, maxAttempts, delay);
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw asDriverException(e);
                }
            }
        }
    }

    private static MorphiumDriverException asDriverException(Throwable e) {
        if (e instanceof MorphiumDriverException mde) {
            return mde;
        }
        if (e instanceof java.io.IOException ioe) {
            return new de.caluga.morphium.driver.MorphiumDriverNetworkException(ioe.getMessage(), ioe);
        }
        return new MorphiumDriverException(e.getMessage(), e);
    }
}
