package de.caluga.morphium.driver.retry;

import de.caluga.morphium.driver.MorphiumDriver;

/**
 * How often and how the {@link RetryExecutor} retries (#293, section 5.1): max attempts,
 * exponential backoff with jitter (replacing the fixed {@code Thread.sleep(1000)} of the old
 * {@code NetworkCallHelper}), and the hooks the write loop needs (release the connection,
 * re-resolve the primary, wait one heartbeat on step-down).
 *
 * <p>The budgets keep what the two old layers had, so upgrading does not shorten anyone's
 * retry budget: the read/admin layer retried {@code getRetriesOnNetworkError()} times total
 * (the old {@code NetworkCallHelper} loop), the write layer tolerated
 * {@code getRetriesOnNetworkError() + 5} failures before giving up (the old
 * {@code WriteMongoCommand} loop). {@code retryReads}/{@code retryWrites} gate their kind
 * entirely: off means one attempt, errors propagate on the first failure (#293, section 5.2).
 */
public class RetryPolicy {

    /** Total attempts (first attempt included) for read/admin operations. */
    private final int maxAttempts;
    private final long baseDelayMs;
    private final long maxDelayMs;
    /** Jitter as a fraction of the computed delay, 0..1 (spec: exponential backoff with jitter). */
    private final double jitterRatio;
    private final OpKind gatedBy;
    private final boolean retriesEnabled;

    private RetryPolicy(int maxAttempts, long baseDelayMs, long maxDelayMs, double jitterRatio,
            OpKind gatedBy, boolean retriesEnabled) {
        this.maxAttempts = Math.max(1, maxAttempts);
        this.baseDelayMs = Math.max(1, baseDelayMs);
        this.maxDelayMs = Math.max(this.baseDelayMs, maxDelayMs);
        this.jitterRatio = Math.min(1.0, Math.max(0.0, jitterRatio));
        this.gatedBy = gatedBy;
        this.retriesEnabled = retriesEnabled;
    }

    /**
     * The read/admin policy of the old {@code NetworkCallHelper} call sites: total attempts =
     * {@code getRetriesOnNetworkError()} (as the old loop had), base delay =
     * {@code getSleepBetweenErrorRetries()}, capped so a long base delay cannot run away.
     */
    public static RetryPolicy forReads(MorphiumDriver driver) {
        int attempts = Math.max(1, driver.getRetriesOnNetworkError());
        long base = Math.max(1, driver.getSleepBetweenErrorRetries());
        return new RetryPolicy(attempts, base, Math.max(base, 5_000), 0.2, OpKind.READ, driver.isRetryReads());
    }

    /** Same budget as {@link #forReads(MorphiumDriver)} for the admin-flavoured call sites. */
    public static RetryPolicy forAdmin(MorphiumDriver driver) {
        int attempts = Math.max(1, driver.getRetriesOnNetworkError());
        long base = Math.max(1, driver.getSleepBetweenErrorRetries());
        return new RetryPolicy(attempts, base, Math.max(base, 5_000), 0.2, OpKind.ADMIN, true);
    }

    /**
     * The write policy of the old {@code WriteMongoCommand} loop: it tolerated
     * {@code getRetriesOnNetworkError() + 5} failures, i.e. that many retries after the first
     * attempt - kept here so no installation's write budget shrinks.
     */
    public static RetryPolicy forWrites(MorphiumDriver driver) {
        int retries = Math.max(0, driver.getRetriesOnNetworkError()) + 5;
        long base = Math.max(1, driver.getSleepBetweenErrorRetries());
        return new RetryPolicy(retries + 1, base, Math.max(base, 5_000), 0.2, OpKind.WRITE, driver.isRetryWrites());
    }

    /**
     * The delay before attempt {@code attempt} (1-based, the attempt about to run): exponential
     * backoff from {@code baseDelayMs}, capped at {@code maxDelayMs}, plus up to
     * {@code jitterRatio} of the delay as jitter so retries of many clients do not sync up.
     */
    public long delayMs(int attempt) {
        int exp = Math.min(Math.max(0, attempt - 2), 16);
        long delay = baseDelayMs << Math.min(exp, 16);
        if (delay < 0 || delay > maxDelayMs) {
            delay = maxDelayMs;
        }
        if (jitterRatio > 0 && delay > 0) {
            long jitter = (long) (delay * jitterRatio * java.util.concurrent.ThreadLocalRandom.current().nextDouble());
            delay += jitter;
        }
        return delay;
    }

    /** Attempts allowed for this kind, honouring the retryReads/retryWrites gate. */
    public int maxAttempts(OpKind kind) {
        if (gatedBy != null && gatedBy != kind) {
            return maxAttempts;
        }
        return retriesEnabled ? maxAttempts : 1;
    }

    public OpKind gatedBy() {
        return gatedBy;
    }
}
