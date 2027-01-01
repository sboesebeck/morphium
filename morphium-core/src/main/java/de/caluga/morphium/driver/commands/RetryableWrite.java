package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.CommandStatus;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.retry.RetryableSessions;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.RetryableWriteSupport;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Every decision about one wire message of a write as a retryable write (#568): does it get a session and a transaction number, may it be sent again
 * after a lost reply, and what does an outcome mean once a reply was lost. The write loop of {@link WriteMongoCommand} does the sending.
 */
final class RetryableWrite {

    private static final Logger log = LoggerFactory.getLogger(RetryableWrite.class);

    private static final int ILLEGAL_OPERATION = 20;
    private static final int RETRYABLE_WRITES_NOT_SUPPORTED = 301;
    // mongod: "Retryable findAndModify on a timeseries is not supported" (remove and update)
    private static final int TIMESERIES_REMOVE_NOT_RETRYABLE = 7308305;
    private static final int TIMESERIES_UPDATE_NOT_RETRYABLE = 7314600;

    private final MorphiumDriver drv;
    private final String command;
    private final String namespace;
    /** null: this write never gets a number */
    private final RetryableSessions sessions;
    private RetryableSessions.Session session;
    /** whether the last send carried the number */
    private boolean numbered;
    /** the server cannot run this very command with a number */
    private boolean unnumberable;
    private String processId;
    private MorphiumDriverException lost;
    private long firstLossNanos;
    private int sends;

    RetryableWrite(WriteMongoCommand<?> cmd, MorphiumDriver drv) {
        this.drv = drv;
        command = cmd.getCommandName();
        namespace = cmd.getDb() + "." + cmd.getColl();
        sessions = isRetryable(cmd, drv) ? drv.getRetryableSessions() : null;
    }

    private static boolean isRetryable(WriteMongoCommand<?> cmd, MorphiumDriver drv) {
        if (!drv.isRetryWrites() || drv.isTransactionInProgress() || drv.isCosmosDB()) {
            return false;
        }

        String db = cmd.getDb();

        if ("admin".equals(db) || "config".equals(db) || "local".equals(db)) {
            return false;
        }

        if (cmd.getWriteConcern() != null && cmd.getWriteConcern().get("w") instanceof Number w && w.intValue() == 0) {
            return false;
        }

        // by name: drop, createIndexes and the like are write commands as well, mongod refuses a number on them
        String name = String.valueOf(cmd.getCommandName());

        if (name.equals("insert") || name.equals("findAndModify")) {
            return true;
        }

        List<Map<String, Object>> statements = cmd.getPayloadStatements();

        if (statements == null || statements.isEmpty()) {
            return false;
        }

        // only statements which touch one document at most
        if (name.equals("update")) {
            return statements.stream().allMatch(s -> s.get("multi") == null || Boolean.FALSE.equals(s.get("multi")));
        }

        return name.equals("delete") && statements.stream().allMatch(s -> s.get("limit") instanceof Number limit && limit.doubleValue() == 1.0);
    }

    /**
     * @return the session and number this send has to carry, null for none
     * @throws MorphiumWriteStateUnknownException when a reply was lost and sending on this connection could apply the write a second time
     */
    RetryableSessions.Session beforeSend(MongoConnection con) {
        RetryableWriteSupport support = sessions == null ? RetryableWriteSupport.NONE : con.getRetryableWriteSupport();
        numbered = support.supported() && !unnumberable && !sessions.isRefused(con.getConnectedTo());

        // a PoppyDB keeps its results per process: only the one which may have applied the write knows that it did
        if (lost != null && (!numbered || !Objects.equals(processId, support.processId()) || Thread.currentThread().isInterrupted())) {
            throw unknown(lost);
        }

        sends++;

        if (!numbered) {
            return null;
        }

        processId = support.processId();

        if (session == null) {
            session = sessions.borrow(support.sessionTimeoutMinutes());
        }

        return session;
    }

    boolean replyLost() {
        return lost != null;
    }

    /**
     * The server applies the number once, however often it gets it. What limits the repetitions is the time: one which waited for its reply in vain is
     * the last, one whose connection broke is not - after a failover the pool can still hold connections to the dead server.
     */
    boolean mayRepeat() {
        return numbered && (lost == null || System.nanoTime() - firstLossNanos < TimeUnit.MILLISECONDS.toNanos(drv.getMaxWaitTime()));
    }

    /** @return true when the write whose reply was lost is to be sent again */
    boolean repeatAfter(MorphiumDriverException lostReply) {
        if (!mayRepeat()) {
            return false;
        }

        if (lost == null) {
            firstLossNanos = System.nanoTime();
        }

        lost = lostReply;
        drv.incrementDriverStat(DriverStatsKey.RETRIED_WRITES);
        log.warn("The reply to {} on {} was lost - sending it again with the same transaction number", command, namespace);
        return true;
    }

    /** @return true when the server does not take a number after all: nothing was applied, the write goes out again without */
    boolean resendWithoutNumber(MorphiumDriverException e, MongoConnection con) {
        if (!numbered || lost != null || !(e.getMongoCode() instanceof Number code)) {
            return false;
        }

        // without this a findAndModify on a time series collection, which works without a number, would fail since it gets one
        if (code.intValue() == TIMESERIES_REMOVE_NOT_RETRYABLE || code.intValue() == TIMESERIES_UPDATE_NOT_RETRYABLE) {
            unnumberable = true;
            session = null;
            return true;
        }

        boolean refused = code.intValue() == RETRYABLE_WRITES_NOT_SUPPORTED
            || code.intValue() == ILLEGAL_OPERATION && String.valueOf(e.getMessage()).contains("Transaction numbers are only allowed on");

        if (refused) {
            log.warn("{} does not take retryable writes, sending them without transaction numbers from now on", con.getConnectedTo());
            sessions.refuse(con.getConnectedTo());
            session = null;
        }

        return refused;
    }

    Map<String, Object> answered(Map<String, Object> reply) {
        if (lost != null && !CommandStatus.of(reply).isOk()) {
            throw unknown(lost);
        }

        giveSessionBack();
        return reply;
    }

    /**
     * What to throw for an exception which leaves the write loop. After a lost reply only the server's decision about this very write is the truth,
     * anything else says nothing about the first send.
     */
    RuntimeException failed(RuntimeException e) {
        if (e instanceof MorphiumDriverException mde && mde.getMongoCode() instanceof Number code
                && (code.intValue() == 11000 || code.intValue() == 121 || code.intValue() == 10334)) {
            giveSessionBack();
            return e;
        }

        return lost == null || e instanceof MorphiumWriteStateUnknownException ? e : unknown(e);
    }

    MorphiumWriteStateUnknownException unknown(Throwable cause) {
        return new MorphiumWriteStateUnknownException(command, namespace, sends, cause);
    }

    /** only with a known outcome: otherwise the server may still be working on the number */
    private void giveSessionBack() {
        if (session != null) {
            sessions.giveBack(session);
            session = null;
        }
    }
}
