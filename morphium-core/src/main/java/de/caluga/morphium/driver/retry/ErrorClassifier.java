package de.caluga.morphium.driver.retry;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.commands.StepDownErrors;

import java.util.List;
import java.util.Map;

/**
 * One classification of every driver-level failure, in one place (#293, section 4): a pure,
 * static, table-driven function. The table is the specification:
 *
 * <ul>
 *   <li>{@link ErrorCategory#REJECTED_TRANSIENT} - the server provably did not execute the
 *       command: a step-down rejection (10107, 189, 91, 11600, 11602, 13435, 13436), a
 *       WriteConflict outside a transaction (112), a NoSuchTransaction outside a transaction
 *       (251 - poisoned session, retried on a fresh connection), "database is being dropped"
 *       (215), the InMemoryDriver/PoppyDB heap-watermark refuse (146, refused before anything
 *       is created), or a {@code RetryableWriteError} label on one of those rejection codes.</li>
 *   <li>{@link ErrorCategory#NETWORK_SEND_FAILED} - the failure happened while connecting or
 *       sending: the command never fully reached the server.</li>
 *   <li>{@link ErrorCategory#REPLY_LOST} - the failure happened while awaiting the reply: the
 *       command may or may not have been executed. Reads retry (idempotent), a write is not
 *       blindly re-executed: only a retryable write (#568, with {@code lsid} and {@code txnNumber})
 *       is sent once more, everything else fails loudly.</li>
 *   <li>{@link ErrorCategory#TRANSIENT_TXN} - 251 inside a transaction, a WriteConflict inside a
 *       transaction (112), or a {@code TransientTransactionError} label: the transaction
 *       restarts as a whole.</li>
 *   <li>{@link ErrorCategory#FATAL} - everything else (duplicate key 11000, validation, oversize
 *       10334, auth, ...).</li>
 * </ul>
 *
 * <p>Notes from the spec: the retryable network codes (6, 7, 89, 9001, 262) map to
 * NETWORK_SEND_FAILED or REPLY_LOST strictly by <b>phase</b>, never by code alone. At
 * {@code POST_REPLY} the server answered with such a code - a deterministic answer, FATAL;
 * never retried. Error labels
 * are a corroborating signal only: the label {@code RetryableWriteError} lifts a rejection it
 * accompanies, it never turns an unknown state into a retry - what is safe to send again is decided
 * by the write's own session and number. Message-substring
 * matching ({@code "not primary"}, {@code "being dropped"}) is kept as a fallback for
 * pre-label servers and PoppyDB; codes and labels take precedence.
 */
public final class ErrorClassifier {

    /** mongod's retryable network error codes (#293 section 4) - classified by phase, not code. */
    private static final int HOST_UNREACHABLE = 6;
    private static final int HOST_NOT_FOUND = 7;
    private static final int NETWORK_TIMEOUT = 89;
    private static final int SOCKET_EXCEPTION = 9001;
    private static final int EXCEEDED_TIME_LIMIT = 262;

    private ErrorClassifier() {
    }

    /**
     * The classifier of the specification: a failure with the reply it came from (or none),
     * the phase the connection layer saw it in, and whether a transaction is in progress.
     */
    public static ErrorClassification classify(Throwable t, Map<String, Object> reply, FailurePhase phase, boolean inTransaction) {
        // the phase the connection layer tagged wins; fall back to what the exception says
        FailurePhase effectivePhase = phase;
        if (effectivePhase == null && t instanceof MorphiumDriverException mde) {
            effectivePhase = mde.getFailurePhase();
        }

        // A write that was applied but missed its write concern must never be retried, not
        // even when its code is a step-down code (189) or it carries a retryable label (#408).
        if (t instanceof de.caluga.morphium.driver.WriteConcernNotSatisfiedException) {
            return new ErrorClassification(ErrorCategory.FATAL, effectivePhase);
        }

        // 1. labels first: they are the server's own verdict (corroborating in phase 1 - see class doc)
        List<String> labels = errorLabelsOf(t, reply);
        boolean transientTxnLabel = labels != null && labels.contains("TransientTransactionError");

        // 2. the server's own verdict: a TransientTransactionError label restarts the whole
        //    transaction, with or without a code - the transaction layer owns it
        if (transientTxnLabel) {
            return new ErrorClassification(ErrorCategory.TRANSIENT_TXN, effectivePhase);
        }

        // 3. a reply (or an exception carrying the server's code) - the server answered
        Integer code = serverCodeOf(t, reply);
        String message = messageOf(t, reply);

        if (code != null) {
            if (code == 251) {
                // outside a transaction a NoSuchTransaction is a poisoned session: the command
                // was rejected, a fresh connection heals it; inside, the transaction is gone
                if (inTransaction) {
                    return new ErrorClassification(ErrorCategory.TRANSIENT_TXN, effectivePhase);
                }
                return new ErrorClassification(ErrorCategory.REJECTED_TRANSIENT, effectivePhase, true);
            }
            if (code == 112 && inTransaction) {
                return new ErrorClassification(ErrorCategory.TRANSIENT_TXN, effectivePhase);
            }
            if (isRejectionCode(code) || code == 112 || code == 215 || code == 146) {
                // a RetryableWriteError label on a rejection is the spec's corroborating case
                return new ErrorClassification(ErrorCategory.REJECTED_TRANSIENT, effectivePhase);
            }
            if (isNetworkCode(code)) {
                // classified by phase, never by code alone; a reply that carries one of these
                // codes is a deterministic server answer - never blindly retried
                if (effectivePhase == FailurePhase.CONNECT || effectivePhase == FailurePhase.SENDING) {
                    return new ErrorClassification(ErrorCategory.NETWORK_SEND_FAILED, effectivePhase);
                }
                if (effectivePhase == null || effectivePhase == FailurePhase.AWAITING_REPLY) {
                    return new ErrorClassification(ErrorCategory.REPLY_LOST,
                            effectivePhase == null ? FailurePhase.AWAITING_REPLY : effectivePhase);
                }
                return new ErrorClassification(ErrorCategory.FATAL, effectivePhase);
            }
            return new ErrorClassification(ErrorCategory.FATAL, effectivePhase);
        }

        // 3. no code: transport failures, classified by phase
        if (t instanceof MorphiumDriverNoReplyException) {
            return new ErrorClassification(ErrorCategory.REPLY_LOST, FailurePhase.AWAITING_REPLY);
        }
        // phase CONNECT: SingleMongoConnection throws a plain MorphiumDriverException for
        // "Connection failed" and "closed" - both mean the command never reached the server.
        // Only CONNECT is judged by phase alone: a MorphiumDriverException tagged SENDING can
        // be an encoding failure and stays FATAL.
        if (t instanceof MorphiumDriverNetworkException || t instanceof java.io.IOException
                || effectivePhase == FailurePhase.CONNECT) {
            if (effectivePhase == FailurePhase.CONNECT || effectivePhase == FailurePhase.SENDING) {
                return new ErrorClassification(ErrorCategory.NETWORK_SEND_FAILED, effectivePhase);
            }
            // AWAITING_REPLY, or unknown phase on a network failure: the outcome is unknown -
            // never assume the command was not executed (spec decision 5)
            return new ErrorClassification(ErrorCategory.REPLY_LOST,
                    effectivePhase == null ? FailurePhase.AWAITING_REPLY : effectivePhase);
        }

        // 4. message-substring fallback for pre-label servers and PoppyDB (codes take precedence)
        if (message != null) {
            String lower = message.toLowerCase();
            if (lower.contains("not primary") || lower.contains("not master")) {
                return new ErrorClassification(ErrorCategory.REJECTED_TRANSIENT, effectivePhase);
            }
            if (lower.contains("being dropped") || lower.contains("process of being dropped")) {
                return new ErrorClassification(ErrorCategory.REJECTED_TRANSIENT, effectivePhase);
            }
        }

        // 5. everything else is a deterministic failure
        return new ErrorClassification(ErrorCategory.FATAL, effectivePhase);
    }

    /** Convenience: classify without a reply or transaction state. */
    public static ErrorClassification classify(Throwable t, FailurePhase phase) {
        return classify(t, null, phase, false);
    }

    private static boolean isNetworkCode(int code) {
        return code == HOST_UNREACHABLE || code == HOST_NOT_FOUND || code == NETWORK_TIMEOUT
                || code == SOCKET_EXCEPTION || code == EXCEEDED_TIME_LIMIT;
    }

    private static boolean isRejectionCode(int code) {
        switch (code) {
            case StepDownErrors.NOT_WRITABLE_PRIMARY:
            case StepDownErrors.PRIMARY_STEPPED_DOWN:
            case StepDownErrors.SHUTDOWN_IN_PROGRESS:
            case StepDownErrors.INTERRUPTED_AT_SHUTDOWN:
            case StepDownErrors.INTERRUPTED_DUE_TO_REPL_STATE_CHANGE:
            case StepDownErrors.NOT_PRIMARY_NO_SECONDARY_OK:
            case StepDownErrors.NOT_PRIMARY_OR_SECONDARY:
                return true;
            default:
                return false;
        }
    }

    private static List<String> errorLabelsOf(Throwable t, Map<String, Object> reply) {
        if (t instanceof MorphiumDriverException mde && mde.getErrorLabels() != null) {
            return mde.getErrorLabels();
        }
        if (reply != null && reply.get("errorLabels") instanceof List<?> l) {
            return l.stream().map(String::valueOf).collect(java.util.stream.Collectors.toList());
        }
        return null;
    }

    private static Integer serverCodeOf(Throwable t, Map<String, Object> reply) {
        if (t instanceof MorphiumDriverException mde && mde.getMongoCode() instanceof Number n) {
            return n.intValue();
        }
        if (reply != null && reply.get("code") instanceof Number n) {
            return n.intValue();
        }
        return null;
    }

    private static String messageOf(Throwable t, Map<String, Object> reply) {
        if (t != null && t.getMessage() != null) {
            return t.getMessage();
        }
        if (reply != null && reply.get("errmsg") instanceof String s) {
            return s;
        }
        return null;
    }
}
