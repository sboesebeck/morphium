package de.caluga.test.morphium.driver.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.retry.ErrorCategory;
import de.caluga.morphium.driver.retry.ErrorClassification;
import de.caluga.morphium.driver.retry.ErrorClassifier;
import de.caluga.morphium.driver.retry.FailurePhase;
import de.caluga.morphium.driver.retry.OpKind;

/**
 * The specification table of #293, section 4, as the test fixture: every (code | label |
 * phase | txn-state) row must map to exactly one category, and the retry action per operation
 * kind follows from the category.
 */
@Tag("core")
public class ErrorClassifierTest {

    private static MorphiumDriverException code(int code, String msg) {
        MorphiumDriverException e = new MorphiumDriverException(msg);
        e.setMongoCode(code);
        return e;
    }

    private static ErrorClassification classify(Throwable t, FailurePhase phase, boolean inTxn) {
        return ErrorClassifier.classify(t, null, phase, inTxn);
    }

    @Test
    public void everyStepDownCodeIsRejectedTransientForReadsAndWrites() {
        for (int code : new int[] {10107, 189, 91, 11600, 11602, 13435, 13436}) {
            ErrorClassification cls = classify(code(code, "not primary"), FailurePhase.POST_REPLY, false);
            assertEquals(ErrorCategory.REJECTED_TRANSIENT, cls.category(), "code " + code);
            assertTrue(cls.retryable(OpKind.WRITE), "write retries a rejected command, code " + code);
            // reads: the read path owns its stepdown retry (ReadMongoCommand.openCursor, #393)
            assertFalse(cls.retryable(OpKind.READ), "the executor must not stack a second read budget, code " + code);
        }
    }

    @Test
    public void writeConflictIsTransientTxnInsideATransactionAndRejectedTransientOutside() {
        ErrorClassification inside = classify(code(112, "WriteConflict"), FailurePhase.POST_REPLY, true);
        assertEquals(ErrorCategory.TRANSIENT_TXN, inside.category());
        assertFalse(inside.retryable(OpKind.WRITE));
        assertFalse(inside.retryable(OpKind.READ));

        ErrorClassification outside = classify(code(112, "WriteConflict"), FailurePhase.POST_REPLY, false);
        assertEquals(ErrorCategory.REJECTED_TRANSIENT, outside.category());
        assertTrue(outside.retryable(OpKind.WRITE));
    }

    @Test
    public void noSuchTransactionOutsideATransactionIsRetriedInsideItIsTransientTxn() {
        // outside a transaction a NoSuchTransaction is a poisoned session: the command was
        // rejected, a fresh connection heals it - reads retry it like any other rejection
        ErrorClassification outside = classify(code(251, "NoSuchTransaction"), FailurePhase.POST_REPLY, false);
        assertEquals(ErrorCategory.REJECTED_TRANSIENT, outside.category());
        assertTrue(outside.retryable(OpKind.READ), "a read self-heals on a fresh connection");

        // inside a transaction the server has aborted it - the transaction layer restarts
        ErrorClassification inside = classify(code(251, "NoSuchTransaction"), FailurePhase.POST_REPLY, true);
        assertEquals(ErrorCategory.TRANSIENT_TXN, inside.category());
        assertFalse(inside.retryable(OpKind.READ));
        assertFalse(inside.retryable(OpKind.WRITE));
    }

    @Test
    public void connectFailuresThrownAsDriverExceptionAreTransportFailures() {
        // SingleMongoConnection throws MorphiumDriverException("Connection failed: ...") with
        // phase CONNECT, and MorphiumDriverException("closed") with phase CONNECT as well
        MorphiumDriverException connectFailed = new MorphiumDriverException("Connection failed: localhost:27017",
                new java.io.IOException("Connection refused"));
        connectFailed.setFailurePhase(FailurePhase.CONNECT);
        assertEquals(ErrorCategory.NETWORK_SEND_FAILED, classify(connectFailed, null, false).category());

        MorphiumDriverException closed = new MorphiumDriverException("closed");
        closed.setFailurePhase(FailurePhase.CONNECT);
        assertEquals(ErrorCategory.NETWORK_SEND_FAILED, classify(closed, null, false).category());

        // but not every MorphiumDriverException in SENDING is a network error: an encoding
        // failure wraps a plain RuntimeException and must stay fatal
        MorphiumDriverException encoding = new MorphiumDriverException("Error sending Request: bad value",
                new IllegalArgumentException("cannot encode"));
        encoding.setFailurePhase(FailurePhase.SENDING);
        assertEquals(ErrorCategory.FATAL, classify(encoding, null, false).category());
    }

    @Test
    public void retryableNetworkCodesAreClassifiedStrictlyByPhase() {
        for (int code : new int[] {6, 7, 89, 9001, 262}) {
            MorphiumDriverNetworkException inConnect = new MorphiumDriverNetworkException("network " + code);
            inConnect.setMongoCode(code);
            assertEquals(ErrorCategory.NETWORK_SEND_FAILED, classify(inConnect, FailurePhase.CONNECT, false).category(),
                    "code " + code + " while connecting");
            assertEquals(ErrorCategory.NETWORK_SEND_FAILED, classify(inConnect, FailurePhase.SENDING, false).category(),
                    "code " + code + " while sending");
            assertEquals(ErrorCategory.REPLY_LOST, classify(inConnect, FailurePhase.AWAITING_REPLY, false).category(),
                    "code " + code + " while awaiting the reply");
            assertEquals(ErrorCategory.REPLY_LOST, classify(inConnect, null, false).category(),
                    "code " + code + " with unknown phase");
            // the server answered with a network code: a deterministic answer, never retried
            assertEquals(ErrorCategory.FATAL, classify(inConnect, FailurePhase.POST_REPLY, false).category(),
                    "code " + code + " after a reply");
        }
    }

    @Test
    public void beingDroppedAndHeapWatermarkRefuseAreRejectedTransient() {
        assertEquals(ErrorCategory.REJECTED_TRANSIENT,
                classify(code(215, "database is being dropped"), FailurePhase.POST_REPLY, false).category());
        assertEquals(ErrorCategory.REJECTED_TRANSIENT,
                ErrorClassifier.classify(new MorphiumDriverException("Error: 215 - being dropped"), null, null, false).category());
        assertEquals(ErrorCategory.REJECTED_TRANSIENT,
                classify(code(146, "heap occupancy above watermark"), FailurePhase.POST_REPLY, false).category());
    }

    @Test
    public void aMissedWriteConcernIsNeverRetriedEvenWithAStepDownCodeOrLabel() {
        // #408: the write WAS applied - retrying it in the driver would apply it twice
        WriteConcernNotSatisfiedException wc = new WriteConcernNotSatisfiedException("applied, concern not met");
        wc.setMongoCode(189);
        wc.setErrorLabels(List.of("TransientTransactionError", "RetryableWriteError"));
        ErrorClassification cls = classify(wc, FailurePhase.POST_REPLY, false);
        assertEquals(ErrorCategory.FATAL, cls.category());
        assertFalse(cls.retryable(OpKind.READ));
        assertFalse(cls.retryable(OpKind.WRITE));
        assertFalse(cls.retryable(OpKind.ADMIN));
    }

    @Test
    public void deterministicAnswersAreFatal() {
        for (int code : new int[] {11000, 121, 10334, 18, 13}) {
            ErrorClassification cls = classify(code(code, "error"), FailurePhase.POST_REPLY, false);
            assertEquals(ErrorCategory.FATAL, cls.category(), "code " + code);
            assertFalse(cls.retryable(OpKind.READ));
            assertFalse(cls.retryable(OpKind.WRITE));
        }
    }

    @Test
    public void networkFailuresAreClassifiedByPhaseNotByCode() {
        MorphiumDriverNetworkException net = new MorphiumDriverNetworkException("broken pipe");
        assertEquals(ErrorCategory.NETWORK_SEND_FAILED, classify(net, FailurePhase.CONNECT, false).category());
        assertEquals(ErrorCategory.NETWORK_SEND_FAILED, classify(net, FailurePhase.SENDING, false).category());
        assertEquals(ErrorCategory.REPLY_LOST, classify(net, FailurePhase.AWAITING_REPLY, false).category());
        // an untagged network failure has an unknown outcome - never assume "not sent" (decision 5)
        assertEquals(ErrorCategory.REPLY_LOST, classify(net, null, false).category());

        // the phase the connection layer tagged on the exception is used when no phase is passed
        net.setFailurePhase(FailurePhase.SENDING);
        assertEquals(ErrorCategory.NETWORK_SEND_FAILED, ErrorClassifier.classify(net, null, null, false).category());
    }

    @Test
    public void noReplyExceptionIsReplyLostAndWritesFailLoudReadsRetry() {
        MorphiumDriverNoReplyException noReply = new MorphiumDriverNoReplyException("no reply");
        ErrorClassification cls = classify(noReply, null, false);
        assertEquals(ErrorCategory.REPLY_LOST, cls.category());
        assertTrue(cls.retryable(OpKind.READ), "a read is idempotent and retries");
        assertTrue(cls.retryable(OpKind.ADMIN));
        assertFalse(cls.retryable(OpKind.WRITE), "a write whose outcome is unknown must not be re-sent");
    }

    @Test
    public void errorLabelsAreHonored() {
        MorphiumDriverException txn = code(1, "some failure");
        txn.setErrorLabels(List.of("TransientTransactionError"));
        assertEquals(ErrorCategory.TRANSIENT_TXN, classify(txn, FailurePhase.POST_REPLY, false).category());

        // RetryableWriteError is corroborating only: on a rejection it confirms REJECTED_TRANSIENT
        MorphiumDriverException label = code(10107, "not primary");
        label.setErrorLabels(List.of("RetryableWriteError"));
        assertEquals(ErrorCategory.REJECTED_TRANSIENT, classify(label, FailurePhase.POST_REPLY, false).category());

        // label from a reply map instead of the exception
        assertEquals(ErrorCategory.TRANSIENT_TXN, ErrorClassifier.classify(new MorphiumDriverException("x"),
                Doc.of("errorLabels", List.of("TransientTransactionError")), FailurePhase.POST_REPLY, false).category());
    }

    @Test
    public void messageSubstringFallbackForPreLabelServers() {
        assertEquals(ErrorCategory.REJECTED_TRANSIENT,
                classify(new MorphiumDriverException("not primary and secondaryOk=false"), FailurePhase.POST_REPLY, false).category());
        assertEquals(ErrorCategory.REJECTED_TRANSIENT,
                classify(new MorphiumDriverException("database is being dropped"), FailurePhase.POST_REPLY, false).category());
        // codes take precedence over the message
        MorphiumDriverException coded = code(11000, "E11000 duplicate key - not primary gossip in errmsg?");
        assertEquals(ErrorCategory.FATAL, classify(coded, FailurePhase.POST_REPLY, false).category());
    }

    @Test
    public void replyMapClassification() {
        Map<String, Object> reply = Doc.of("ok", 0.0, "code", 10107, "errmsg", "not primary");
        assertEquals(ErrorCategory.REJECTED_TRANSIENT,
                ErrorClassifier.classify(null, reply, FailurePhase.POST_REPLY, false).category());
    }
}
