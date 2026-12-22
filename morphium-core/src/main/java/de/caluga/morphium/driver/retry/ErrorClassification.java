package de.caluga.morphium.driver.retry;

/**
 * The verdict of {@link ErrorClassifier} for one failure (#293): what the failure means and
 * whether the retry policy may act on it for the kind of operation that failed.
 */
public final class ErrorClassification {

    private final ErrorCategory category;
    private final FailurePhase phase;
    /** For a rejection the server gave while the session was unusable (251 outside a txn):
     *  safe to retry on a fresh connection for reads/admin as well. */
    private final boolean retryableOnRead;

    public ErrorClassification(ErrorCategory category, FailurePhase phase) {
        this(category, phase, false);
    }

    public ErrorClassification(ErrorCategory category, FailurePhase phase, boolean retryableOnRead) {
        this.category = category;
        this.phase = phase;
        this.retryableOnRead = retryableOnRead;
    }

    public ErrorCategory category() {
        return category;
    }

    /** The phase the failure was tagged with; {@code null} when it could not be determined. */
    public FailurePhase phase() {
        return phase;
    }

    /**
     * Whether the executor may retry this failure for the given operation kind. Reads and
     * writes differ only for {@link ErrorCategory#REPLY_LOST}: a read is idempotent and
     * retries, a write in phase 1 fails loudly (see {@code MorphiumWriteStateUnknownException}).
     * {@link ErrorCategory#TRANSIENT_TXN} is never retried here - the transaction layer
     * restarts the whole transaction.
     */
    public boolean retryable(OpKind kind) {
        switch (category) {
            case REJECTED_TRANSIENT:
                // The read path already re-resolves the primary for a step-down rejection
                // itself (ReadMongoCommand.openCursor, #393) with its own targeting rules -
                // the executor must not stack a second budget on top of it, and for a read
                // that did not ask for the primary the error must surface immediately.
                // The write loop consults the classifier directly and keeps its own budget.
                // A 251 outside a transaction left the session poisoned but did not execute
                // the command; retrying that on a fresh connection is safe for reads too.
                return kind == OpKind.WRITE || retryableOnRead;
            case NETWORK_SEND_FAILED:
                return true;
            case REPLY_LOST:
                // reads and admin are idempotent (or fire-and-forget) and retry as before;
                // only a write whose outcome is unknown must not be re-sent (spec decision 5)
                return kind != OpKind.WRITE;
            case TRANSIENT_TXN:
            case FATAL:
            default:
                return false;
        }
    }

    @Override
    public String toString() {
        return category + (phase == null ? "" : "(" + phase + ")");
    }
}
