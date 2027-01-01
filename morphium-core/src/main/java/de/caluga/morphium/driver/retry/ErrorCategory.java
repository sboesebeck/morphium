package de.caluga.morphium.driver.retry;

/**
 * What a driver-level failure means for retrying (#293, section 4): one classification of
 * every failure, table-driven, replacing the four uncoordinated retry layers that existed
 * before (NetworkCallHelper, the write loop, the transaction layer, messaging).
 */
public enum ErrorCategory {
    /** The server provably did <b>not</b> execute the command - safe to send again. */
    REJECTED_TRANSIENT,
    /** The failure happened in {@link FailurePhase#CONNECT}/{@link FailurePhase#SENDING}: the
     *  command never fully reached the server - safe to send again. */
    NETWORK_SEND_FAILED,
    /** The failure happened in {@link FailurePhase#AWAITING_REPLY}: the command may or may not
     *  have been executed. Reads retry (idempotent); in phase 1 a write fails loudly with
     *  {@code MorphiumWriteStateUnknownException} instead of being blindly re-executed; a retryable write (#568) is sent once more first. */
    REPLY_LOST,
    /** The transaction must be restarted as a whole - never retried here, propagated up. */
    TRANSIENT_TXN,
    /** Deterministic failure (duplicate key, validation, oversize, auth, ...). */
    FATAL
}
