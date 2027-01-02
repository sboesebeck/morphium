package de.caluga.morphium.driver.commands;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.retry.ErrorCategory;
import de.caluga.morphium.driver.retry.ErrorClassification;
import de.caluga.morphium.driver.retry.ErrorClassifier;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryableSessions;
import de.caluga.morphium.driver.retry.RetryPolicy;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class WriteMongoCommand<T extends MongoCommand> extends MongoCommand<T> {
    private Map<String, Object> writeConcern;
    private Boolean bypassDocumentValidation;
    @Transient
    private boolean retryNetworkErrors = true;
    /**
     * Whether a rejected reply ({@code writeErrors} / {@code writeConcernError}) is thrown from
     * {@link #execute()} (default, GitHub #408). Callers that must inspect and normalise the
     * reply themselves - the writer and query paths with their cache/event ordering and the
     * per-query {@code raiseOnWriteErrors(false)} override, or a bulk context that collects
     * the failures into one exception - switch this off.
     */
    @Transient
    private boolean raiseOnWriteErrors = true;

    public WriteMongoCommand(MongoConnection d) {
        super(d);
    }

    /** set while a message is being sent: its session and transaction number (#568) */
    @Transient
    private RetryableSessions.Session sendAs;

    /**
     * Disable retries when a lost reply would make a non-idempotent write ambiguous. A retryable write (#568) is not ambiguous there: it is
     * still sent again after a lost reply, as the server applies it only once.
     */
    public void setRetryNetworkErrors(boolean retryNetworkErrors) {
        this.retryNetworkErrors = retryNetworkErrors;
    }

    boolean isRetryNetworkErrors() {
        return retryNetworkErrors;
    }

    @Override
    public Map<String, Object> asMap() {
        Map<String, Object> map = super.asMap();

        if (sendAs != null) {
            map.put("lsid", Doc.of("id", sendAs.getLsid()));
            map.put("txnNumber", sendAs.getTxnNumber());
        }

        return map;
    }

    public Map<String, Object> getWriteConcern() {
        return writeConcern;
    }

    @SuppressWarnings("unchecked")
    public T setWriteConcern(Map<String, Object> writeConcern) {
        this.writeConcern = writeConcern;
        return (T) this;
    }

    public boolean isRaiseOnWriteErrors() {
        return raiseOnWriteErrors;
    }

    @SuppressWarnings("unchecked")
    public T setRaiseOnWriteErrors(boolean raiseOnWriteErrors) {
        this.raiseOnWriteErrors = raiseOnWriteErrors;
        return (T) this;
    }

    public Boolean getBypassDocumentValidation() {
        return bypassDocumentValidation;
    }

    public WriteMongoCommand<T> setBypassDocumentValidation(Boolean bypassDocumentValidation) {
        this.bypassDocumentValidation = bypassDocumentValidation;
        return this;
    }

    // Room for the command envelope (db name, writeConcern, session/txn fields) next to
    // the payload statements inside one wire message; the floor keeps pathological
    // maxMessageSize configurations from producing a useless budget.
    private static final int MESSAGE_ENVELOPE_SLACK = 16 * 1024;

    /**
     * The list-shaped payload this write command carries (insert: documents, update:
     * updates, delete: deletes) - null when the concrete command is not list-based.
     * Commands overriding this MUST also override {@link #setPayloadStatements(List)};
     * together they let execute() split an oversized payload across several wire messages.
     */
    protected List<Map<String, Object>> getPayloadStatements() {
        return null;
    }

    protected void setPayloadStatements(List<Map<String, Object>> statements) {
        throw new UnsupportedOperationException("command declares a payload but cannot rewrite it");
    }

    /** Ordered semantics (mongod default): stop after the first sub-batch with writeErrors. */
    protected boolean isOrderedWrite() {
        return true;
    }

    public Map<String, Object> execute() throws MorphiumDriverException {
        List<Map<String, Object>> statements = getPayloadStatements();

        if (statements != null && statements.size() > 1) {
            MorphiumDriver drv = getConnection().getDriver();
            int budget = Math.max(4096, drv.getMaxMessageSize() - MESSAGE_ENVELOPE_SLACK);
            int maxCount = Math.max(1, drv.getMaxWriteBatchSize());
            List<List<Map<String, Object>>> chunks = WriteBatchSplitter.split(statements, budget, maxCount);

            if (chunks != null) {
                return checkReply(executeChunked(statements, chunks));
            }
        }

        return checkReply(executeSingleMessage());
    }

    /**
     * One place where a write reply becomes an exception (GitHub #408): {@link WriteReplyErrors}
     * turns {@code writeErrors} / {@code writeConcernError} into the exception, the driver's
     * {@link DriverStatsKey#WRITE_CONCERN_ERRORS} counter sees every missed write concern even
     * when raising is switched off for the caller, and the exception is only thrown when
     * {@link #isRaiseOnWriteErrors()} is on.
     */
    protected Map<String, Object> checkReply(Map<String, Object> result) throws MorphiumDriverException {
        if (result == null) {
            return null;
        }

        MorphiumDriverException rejection = WriteReplyErrors.rejectionOf(getDb(), getColl(), result);

        if (rejection instanceof de.caluga.morphium.driver.WriteConcernNotSatisfiedException) {
            MorphiumDriver driver = getConnection() != null ? getConnection().getDriver() : null;

            if (driver != null) {
                driver.incrementDriverStat(DriverStatsKey.WRITE_CONCERN_ERRORS);
            }
        }

        if (rejection != null && raiseOnWriteErrors) {
            throw rejection;
        }

        return result;
    }

    /**
     * Runs the payload chunk by chunk - each chunk one wire message through the full
     * single-shot retry path below - and folds the results into one mongod-shaped answer
     * (see {@link WriteBatchSplitter#mergeInto}). Ordered writes stop after the first
     * chunk reporting writeErrors, a command-level failure (ok != 1) always stops.
     */
    private Map<String, Object> executeChunked(List<Map<String, Object>> originalStatements,
            List<List<Map<String, Object>>> chunks) throws MorphiumDriverException {
        Map<String, Object> aggregate = new java.util.LinkedHashMap<>();
        int offset = 0;

        try {
            for (List<Map<String, Object>> chunk : chunks) {
                setPayloadStatements(chunk);
                Map<String, Object> result = executeSingleMessage();
                WriteBatchSplitter.mergeInto(aggregate, result, offset);
                offset += chunk.size();

                boolean failed = aggregate.get("ok") instanceof Number ok && ok.doubleValue() != 1.0;
                boolean hasWriteErrors = aggregate.get("writeErrors") instanceof List<?> we && !we.isEmpty();

                if (failed || (isOrderedWrite() && hasWriteErrors)) {
                    break;
                }
            }
        } finally {
            setPayloadStatements(originalStatements);
        }

        return aggregate;
    }

    private Map<String, Object> executeSingleMessage() throws MorphiumDriverException {
        if (!getConnection().isConnected()) {
            throw new MorphiumDriverException("Not connected");
        }

        MorphiumDriver drv = getConnection().getDriver();
        RetryableWrite retryable = new RetryableWrite(this, drv);

        try {
            return retryable.answered(writeLoop(drv, retryable));
        } catch (RuntimeException e) {
            throw retryable.failed(e);
        } finally {
            // the number belongs to this one message, a later execute() of this command draws its own
            sendAs = null;
        }
    }

    /** All attempts of one message: they all carry the same number, if any. */
    private Map<String, Object> writeLoop(MorphiumDriver drv, RetryableWrite retryable) throws MorphiumDriverException {
        Logger log = LoggerFactory.getLogger(WriteMongoCommand.class);
        int attempts = 0;
        // The write loop stays (it retries replies by their own semantics - 146 heap reject,
        // 215 dropped db, 112 conflict, step-down - and re-resolves the primary between
        // attempts), but it takes its budget and the retryWrites gate from RetryPolicy so
        // retryWrites=false really means one attempt with the error going out at once.
        int maxAttempts = RetryPolicy.forWrites(drv).maxAttempts(OpKind.WRITE) - 1;
        // A retry gives the connection back through releaseConnection(), which also takes it off this
        // command: if no new one can be had, the caller must not release the old one a second time - the
        // pool may have handed it to somebody else by then (#617).
        while (true) {
            // If the connection was closed (e.g. corrupt stream on previous attempt), get a fresh one
            MongoConnection con;

            try {
                con = replaceClosedConnection(() -> drv.getPrimaryConnection(null));
            } catch (RuntimeException e) {
                // after a lost reply a failover may still be running: no primary yet must not end the repetition
                if (!retryable.replyLost() || attempts++ >= maxAttempts) {
                    throw e;
                }

                pause(drv.getHeartbeatFrequency(), e);
                continue;
            }

            sendAs = retryable.beforeSend(con);
            //noinspection unchecked
            setMetaData("server", con.getConnectedTo());
            long start = System.currentTimeMillis();

            try {
                int msg = con.sendCommand(this);
                var crs = con.readSingleAnswer(msg);
                if (crs == null) {
                    // No reply: either the connection was closed while waiting (dead host
                    // evicted during failover) or the reply did not arrive within the
                    // timeout. Either way the connection is in an undefined state (a late
                    // reply would corrupt the next command) - close it and retry on a
                    // fresh one, like any other network error.
                    try {
                        con.close();
                    } catch (Exception ignore) {
                    }
                    // #293: the request went out, no reply came back - outcome unknown
                    throw ((MorphiumDriverNetworkException) new MorphiumDriverNetworkException("No reply for write request (connection closed or timeout)")
                            .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY));
                }
                long dur = System.currentTimeMillis() - start;
                setMetaData("duration", dur);

                // a missed write concern is never repeated (#568)
                if (crs.containsKey("writeConcernError")) {
                    return crs;
                }

                // "database is in the process of being dropped" is a transient state on real MongoDB
                // (especially in parallel test runs that drop DBs a lot). Retry these writes with backoff.
                if (isDbBeingDroppedWriteError(crs) && attempts++ < maxAttempts) {
                    try {
                        Thread.sleep(Math.max(50, drv.getSleepBetweenErrorRetries()));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return crs;
                    }
                    continue;
                }

                // PoppyDB's direct insert dispatch (MongoCommandHandler.processInsertDirect)
                // reports the heap-watermark refuse as ok:1 with a single writeErrors entry
                // carrying code 146 rather than as a command failure - same contract as the
                // thrown shape handled in the catch below, see there for why re-sending is safe.
                // Once the retries are used up the answer is returned as sent, so the
                // command-level writeErrors handling surfaces the full heap to the caller.
                if (isHeapWatermarkRejectResult(crs) && attempts++ < maxAttempts) {
                    if (!backoffForHeapWatermarkReject(drv, log, attempts, maxAttempts)) {
                        return crs;
                    }
                    continue;
                }

                return crs;
            } catch (MorphiumDriverException e) {
                if (retryable.resendWithoutNumber(e, con)) {
                    continue;
                }

                if (!retryNetworkErrors && e instanceof MorphiumDriverNetworkException
                        && !(retryable.mayRepeat() && ErrorClassifier.classify(e, e.getFailurePhase()).category() == ErrorCategory.REPLY_LOST)) {
                    throw e;
                }
                // the server's verdict on the whole transaction: one command of it cannot be sent again, the refused one may even
                // have been the one that had to start it
                if (drv.isTransactionInProgress() && e.getErrorLabels() != null
                        && e.getErrorLabels().contains("TransientTransactionError")) {
                    throw e;
                }

                String errMsg = e.getMessage() == null ? "" : e.getMessage().toLowerCase();
                if (StepDownErrors.isStepDownError(e)) {
                    // Primary stepped down / is shutting down: the write was rejected, so
                    // retrying on the newly elected primary is safe.
                    if (attempts++ >= maxAttempts) {
                        throw e;
                    }
                    log.warn("Primary step-down ({}) - waiting for failover, retry {}/{}", e.getMessage(), attempts, maxAttempts);

                    // as the read path does (#393): a node that stops closes its connections soon after this answer, and a write sent to it
                    // once more would end with an unknown outcome (#715)
                    try {
                        drv.refreshPrimaryAfterStepDown(con);
                    } catch (Exception ignore) {
                        // the contract says it does not throw; a driver that does must not cost the retry
                    }

                    dropConnection();
                    pause(drv.getHeartbeatFrequency(), e);
                    continue;
                } else if (e.getMongoCode() instanceof Number mc && mc.intValue() == 251
                    && !drv.isTransactionInProgress() && attempts++ < maxAttempts) {
                    // Error 251 (NoSuchTransaction) outside a transaction: a left-over server-side session on this connection
                    log.warn("Transient transaction error (code 251) - retrying");
                    dropConnection();
                    continue;
                } else if ((errMsg.contains("error: 215") || errMsg.contains("being dropped") || errMsg.contains("process of being dropped"))
                    && attempts++ < maxAttempts) {
                    // Transient on real MongoDB when DB/collection is being dropped concurrently.
                    pause(drv.getSleepBetweenErrorRetries(), e);
                    // refresh connection in case the underlying server got stepped down / closed
                    dropConnection();
                    continue;
                } else if (e.getMongoCode() instanceof Number mc && mc.intValue() == 112) {
                    // Error 112 (WriteConflict): transient error — either a real write conflict
                    // between concurrent sessions OR the WiredTiger storage engine evicted the
                    // pinned transaction due to cache pressure ("-31800: oldest pinned transaction
                    // ID rolled back for eviction").
                    // Inside a transaction, the server has already aborted it — retrying the
                    // individual command is futile. Propagate immediately so the caller (e.g.
                    // MorphiumTransactionalInterceptor) can restart the entire transaction.
                    if (drv.isTransactionInProgress()) {
                        log.warn("WriteConflict (code 112) inside transaction — propagating to transaction layer");
                        throw e;
                    }
                    if (attempts++ < maxAttempts) {
                        log.warn("Transient WriteConflict (code 112) — retrying (attempt {}/{})", attempts, maxAttempts);
                        try {
                            Thread.sleep(Math.max(50, drv.getSleepBetweenErrorRetries()));
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw e;
                        }
                        continue;
                    }
                    throw e;
                } else if (isHeapWatermarkReject(e)) {
                    // Error 146 (ExceededMemoryLimit): InMemoryDriver/PoppyDB refused a
                    // document-creating write because heap occupancy crossed the reject
                    // watermark. That reading is an upper bound - it can still include garbage
                    // the last collection did not look at - which is why the server designs the
                    // refuse as a retryable error: the collector's next cycle corrects it.
                    //
                    // Re-sending the whole command is safe: checkMemoryWatermark() is the first
                    // statement of insert() and store(), before the collection lock and before
                    // any document is created, so a 146 refuses the entire command atomically -
                    // no partial batch, no partial state. This is the opposite of the lost-reply
                    // case (#359), where the first attempt may have committed and the retry needs
                    // the E11000 reconciliation; here nothing happened, so nothing can double.
                    //
                    // Unlike WriteConflict (112) the refuse does not abort a server-side
                    // transaction - the write simply did not take place - so it is retried inside
                    // a transaction as well. No connection re-resolution: the primary is fine, we
                    // are only waiting for a GC cycle. A heap that stays full surfaces after
                    // maxAttempts, never a retry-forever.
                    if (attempts++ < maxAttempts && backoffForHeapWatermarkReject(drv, log, attempts, maxAttempts)) {
                        continue;
                    }
                    throw e;
                } else {
                    // #293: one classification, one table - the network branch above is gone.
                    // NETWORK_SEND_FAILED (the request never fully reached the server) retries on
                    // the re-resolved primary as before; REPLY_LOST (sent, no usable reply) must
                    // NOT be re-sent blindly - only a write with a transaction number is sent again (#568),
                    // everything else fails loudly (spec decision 5).
                    ErrorClassification cls = ErrorClassifier.classify(e, null, e.getFailurePhase(),
                            drv.isTransactionInProgress());
                    if (cls.category() == ErrorCategory.REPLY_LOST) {
                        // the first repetition is outside of the budget, every further one counts
                        if (retryable.replyLost() && attempts++ >= maxAttempts || !retryable.repeatAfter(e)) {
                            throw retryable.unknown(e);
                        }

                        // whatever is still to come on this connection is not for the next command
                        try {
                            con.close();
                        } catch (Exception ignore) {
                        }

                        dropConnection();
                        pause(drv.getSleepBetweenErrorRetries(), e);
                        continue;
                    }
                    if (cls.category() != ErrorCategory.NETWORK_SEND_FAILED || attempts++ >= maxAttempts) {
                        throw e;
                    }
                    log.warn("Network error during write ({}) - re-resolving primary, retry {}/{}", e.getMessage(), attempts, maxAttempts);
                    dropConnection();
                    pause(drv.getSleepBetweenErrorRetries(), e);
                    continue;
                }
            }
        }

    }

    /** gives the connection back; the next attempt borrows a new one */
    private void dropConnection() {
        try {
            releaseConnection();
        } catch (Exception ignore) {
        }

        setConnection(null);
    }

    /** waits at least 50ms before the next attempt; an interrupt ends the write with {@code failure} */
    private static void pause(long ms, RuntimeException failure) {
        try {
            Thread.sleep(Math.max(50, ms));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw failure;
        }
    }

    /** ExceededMemoryLimit - InMemoryDriver.checkMemoryWatermark refuses document-creating writes with it. */
    private static final int EXCEEDED_MEMORY_LIMIT = 146;

    private static boolean isHeapWatermarkReject(MorphiumDriverException e) {
        return e.getMongoCode() instanceof Number mc && mc.intValue() == EXCEEDED_MEMORY_LIMIT;
    }

    /**
     * True for an answer whose writeErrors are non-empty and ALL carry code 146. Only that
     * shape is a watermark refuse: the check runs before any document is created, so it can
     * never sit next to a per-document error. A mixed answer describes documents that did
     * land and must not be re-sent.
     */
    private static boolean isHeapWatermarkRejectResult(Map<String, Object> crs) {
        if (crs == null || !(crs.get("writeErrors") instanceof List<?> writeErrors) || writeErrors.isEmpty()) {
            return false;
        }

        for (Object o : writeErrors) {
            if (!(o instanceof Map<?, ?> err) || !(err.get("code") instanceof Number code)
                || code.intValue() != EXCEEDED_MEMORY_LIMIT) {
                return false;
            }
        }
        return true;
    }

    /**
     * Sleeps sleepBetweenErrorRetries (at least 50ms) before a 146 retry. Returns false when
     * interrupted - the caller then gives up on the retry and surfaces what it has.
     */
    private static boolean backoffForHeapWatermarkReject(MorphiumDriver drv, Logger log, int attempt, int maxAttempts) {
        log.warn("Heap watermark reject (code 146) - retrying after backoff (attempt {}/{})", attempt, maxAttempts);
        try {
            Thread.sleep(Math.max(50, drv.getSleepBetweenErrorRetries()));
            return true;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private boolean isDbBeingDroppedWriteError(Map<String, Object> crs) {
        if (crs == null) {
            return false;
        }
        Object we = crs.get("writeErrors");
        if (!(we instanceof List) || ((List<?>) we).isEmpty()) {
            return false;
        }

        for (Object o : (List<?>) we) {
            if (!(o instanceof Map)) {
                return false;
            }
            Map<String, Object> err = (Map<String, Object>) o;
            Object codeObj = err.get("code");
            int code = (codeObj instanceof Number) ? ((Number) codeObj).intValue() : -1;
            if (code != 215) {
                return false;
            }
            Object msgObj = err.get("errmsg");
            String msg = msgObj == null ? "" : msgObj.toString().toLowerCase();
            if (!msg.contains("being dropped") && !msg.contains("process of being dropped")) {
                return false;
            }
        }
        return true;
    }
}
