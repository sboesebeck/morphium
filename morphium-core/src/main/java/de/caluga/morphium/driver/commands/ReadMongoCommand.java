package de.caluga.morphium.driver.commands;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.driver.SingleBatchCursor;
import de.caluga.morphium.driver.SingleElementCursor;
import de.caluga.morphium.driver.*;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.retry.ErrorCategory;
import de.caluga.morphium.driver.retry.FailurePhase;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public abstract class ReadMongoCommand<T extends MongoCommand> extends MongoCommand<T> implements MultiResultCommand, Iterable<Map<String, Object>> {

    private static final Logger log = LoggerFactory.getLogger(ReadMongoCommand.class);

    public ReadMongoCommand(MongoConnection d) {
        super(d);
    }



    @Override
    public Iterator<Map<String, Object>> iterator() {
        return executeIterable(getConnection().getDriver().getDefaultBatchSize());
    }

    public List<Map<String, Object>> execute() throws MorphiumDriverException {
        MongoConnection connection = getConnection();
        if (connection == null) throw new IllegalArgumentException("you need to set the connection!");
        MorphiumDriver driver = connection.getDriver();
        // taken now: a closed connection is given back before its successor is borrowed
        ReadPreference borrowedFor = readPreferenceForReconnect(connection);
        // a command that writes gets the budget and the gate of the writes, and is sent again only if it
        // surely did not reach the server: no answer of the server, and no lost reply (#667)
        boolean writes = writesData();

        if (getMetaData() != null) {
            getMetaData().remove("partialResultsReturned");
        }

        AtomicBoolean answered = new AtomicBoolean();
        //noinspection unchecked
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(writes ? OpKind.WRITE : OpKind.READ,
                writes ? RetryPolicy.forWrites(driver) : RetryPolicy.forReads(driver),
                getCommandName() + " (" + getDb() + "." + getColl() + ")", getDb() + "." + getColl(),
                driver.isTransactionInProgress(),
                cls -> !writes || (!answered.get() && cls.category() == ErrorCategory.NETWORK_SEND_FAILED), () -> {
            // If the connection was closed (e.g. due to a transient transaction error on
            // a previous attempt), acquire a fresh connection from the pool.
            MongoConnection activeCon = replaceClosedConnection(
                    () -> writes ? primaryForRetry(driver) : driver.getReadConnection(borrowedFor));
            List<Map<String, Object>> ret = new ArrayList<>();
            long start = System.currentTimeMillis();
            MorphiumCursor crs = openCursor(activeCon, driver.getDefaultBatchSize());
            answered.set(true);
            while (crs.hasNext()) {
                List<Map<String, Object>> batch = crs.getBatch();
                if (batch.size() == 1 && CommandStatus.of(batch.get(0)).isFailure()) {
                    Map<String, Object> failed = batch.get(0);
                    MorphiumDriverException err = new MorphiumDriverException(
                            "Error: " + failed.get("code") + ": " + failed.get("errmsg"));
                    if (failed.get("code") instanceof Number code) {
                        err.setMongoCode(code);
                    }
                    throw err;
                }
                ret.addAll(batch);
                crs.ahead(batch.size());
            }
            if (crs.isPartialResultsReturned()) {
                setMetaData("partialResultsReturned", true);
            }
            if (isWithoutConnection(crs)) {
                releaseConnection();
            }
            setConnection(null); //was released!
            long dur = System.currentTimeMillis() - start;
            setMetaData("duration", dur);
            return ret;
        });
    }

    /** the cursor of a reply that is complete already (explain, for example): it does not give the connection back when it is read */
    private static boolean isWithoutConnection(MorphiumCursor cursor) {
        return cursor instanceof SingleElementCursor || cursor instanceof SingleBatchCursor;
    }

    /**
     * Whether this command changes data although it is sent like a read: then it must not run twice.
     */
    protected boolean writesData() {
        return false;
    }

    /** For a command that can be answered with ok:1 and an error beside the result: throws it. */
    protected void checkFirstReply(MorphiumDriver driver, MorphiumCursor cursor) throws MorphiumDriverException {
    }

    private MongoConnection primaryForRetry(MorphiumDriver driver) throws MorphiumDriverException {
        try {
            return driver.getPrimaryConnection(null);
        } catch (MorphiumDriverException e) {
            // no connection, nothing sent: without the phase a removed host would count as a lost reply
            if (e.getFailurePhase() == null) {
                e.setFailurePhase(FailurePhase.CONNECT);
            }

            throw e;
        }
    }

    /**
     * What a replacement connection is borrowed for: what this read asked for, not the driver default -
     * behind a mongos the retry would otherwise be routed differently than the first attempt.
     */
    private ReadPreference readPreferenceForReconnect(MongoConnection connection) {
        ReadPreference rp = getReadPreference();

        if (rp == null) {
            rp = connection.getEffectiveReadPreference();
        }

        return rp != null ? rp : connection.getDriver().getDefaultReadPreference();
    }

    @Override
    public MorphiumCursor executeIterable(int batchsize) throws MorphiumDriverException {
        MongoConnection connection = getConnection();
        if (connection == null) throw new IllegalArgumentException("you need to set the connection!");
        long start = System.currentTimeMillis();
        MorphiumCursor crs;

        try {
            crs = writesData() ? openCursorOnce(connection, batchsize) : openCursor(connection, batchsize);
        } catch (RuntimeException e) {
            // there is no cursor which would give the connection back later
            releaseConnection();
            throw e;
        }

        if (isWithoutConnection(crs)) {
            releaseConnection();
        }

        long dur = System.currentTimeMillis() - start;
        setMetaData("duration", dur);
        return crs;
    }

    /** As {@link #openCursor}, sent once: a lost reply leaves the outcome of the write unknown. */
    private MorphiumCursor openCursorOnce(MongoConnection con, int batchSize) throws MorphiumDriverException {
        MorphiumDriver driver = con.getDriver();
        return RetryExecutor.execute(OpKind.WRITE, RetryPolicy.forWrites(driver),
                getCommandName() + " (" + getDb() + "." + getColl() + ")", getDb() + "." + getColl(),
                driver.isTransactionInProgress(), cls -> false, () -> openCursor(con, batchSize));
    }

    /**
     * Sends the command on {@code con} and reads its first reply.
     *
     * <p>A not-primary/stepdown answer ({@link StepDownErrors}) on a read that targets the
     * primary is retried on the re-resolved primary (#393): the driver is asked to refresh its
     * primary from the very node that rejected the read
     * ({@link MorphiumDriver#refreshPrimaryAfterStepDown}), the rejected connection is given
     * back, and after {@code sleepBetweenErrorRetries} (at least 50 ms) the read goes out again
     * on {@link MorphiumDriver#getPrimaryConnection}, at most {@code retriesOnNetworkError}
     * times - then the last error is thrown. A rejected read has not touched the server, so
     * re-sending it is safe; this is what the write path has done for a rejected write all
     * along. A read that asked for a secondary or the nearest node keeps the error: there it is
     * the caller's read preference meeting a node that does not serve it, not a failover. Inside
     * a transaction the error is not retried either - the transaction is bound to the node that
     * just stepped down, and the transaction layer restarts it as a whole.
     *
     * <p>A command that {@linkplain #writesData() writes} is never sent again: it may already have written
     * when the server answers with such a code.
     *
     * <p>Only the first reply is covered. A getMore of a partially consumed cursor cannot be
     * re-sent to another node - the cursor lives on the node that stepped down, and MongoDB
     * kills it there - and re-running the query from the start would hand the caller documents
     * it has already seen. Such an error still reaches the caller.
     */
    private MorphiumCursor openCursor(MongoConnection con, int batchSize) throws MorphiumDriverException {
        MorphiumDriver driver = con.getDriver();
        int maxRetries = Math.max(0, driver.getRetriesOnNetworkError());
        int retry = 0;

        while (true) {
            setMetaData("server", con.getConnectedTo());
            MorphiumCursor first = null;

            try {
                int msg = con.sendCommand(this);
                first = con.getAnswerFor(msg, batchSize);
            } catch (MorphiumDriverException e) {
                if (writesData() || retry >= maxRetries || !StepDownErrors.isStepDownError(e) || !targetsPrimary(con)
                    || driver.isTransactionInProgress()) {
                    throw e;
                }

                retry++;
                log.warn("Primary step-down during read ({}) - re-resolving primary, retry {}/{}", e.getMessage(), retry, maxRetries);

                try {
                    driver.refreshPrimaryAfterStepDown(con);
                } catch (Exception ignore) {
                    // the contract says it does not throw; a driver that does must not cost the retry
                }

                try {
                    driver.releaseConnection(con);
                } catch (Exception ignore) {
                }

                setConnection(null);
                con = null;

                while (con == null) {
                    try {
                        Thread.sleep(Math.max(50, driver.getSleepBetweenErrorRetries()));
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }

                    try {
                        con = driver.getPrimaryConnection(null);
                    } catch (MorphiumDriverException noPrimary) {
                        // the driver waited its server selection timeout for a primary and found
                        // none: the election is still running. Stays within the same retry budget.
                        if (retry >= maxRetries) {
                            throw noPrimary;
                        }

                        retry++;
                        log.warn("No primary after step-down ({}) - retry {}/{}", noPrimary.getMessage(), retry, maxRetries);
                    }
                }

                setConnection(con);
                continue;
            }

            // outside of the try: it must never lead to a second send, whatever its code
            checkFirstReply(driver, first);
            return first;
        }
    }

    /**
     * @return true when this read goes to the primary: by the command's own read preference,
     *         else by the one its connection was handed out for; none at all is sent as
     *         primaryPreferred (see {@code MongoCommand#readPreferenceAsDoc}) and counts as such
     */
    private boolean targetsPrimary(MongoConnection con) {
        ReadPreference rp = getReadPreference();

        if (rp == null) {
            rp = con.getEffectiveReadPreference();
        }

        if (rp == null || rp.getType() == null) {
            return true;
        }

        return rp.getType() == ReadPreferenceType.PRIMARY || rp.getType() == ReadPreferenceType.PRIMARY_PREFERRED;
    }

}
