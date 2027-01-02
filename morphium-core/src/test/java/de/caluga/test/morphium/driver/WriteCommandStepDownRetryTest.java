package de.caluga.test.morphium.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;

/**
 * Failover behavior of the write path: a primary step-down
 * (e.g. "Error: 10107 - not primary") must be retried on a freshly
 * resolved primary connection instead of failing the write.
 */
public class WriteCommandStepDownRetryTest {

    /** connection that always succeeds and records the writes it received */
    private static class GoodConnection extends ConnectionMock {
        private final MorphiumDriver drv;
        final AtomicInteger writes = new AtomicInteger();

        GoodConnection(MorphiumDriver drv) {
            this.drv = drv;
        }

        @Override
        public MorphiumDriver getDriver() {
            return drv;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public String getConnectedTo() {
            return "goodhost:27017";
        }

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            return 1;
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
            writes.incrementAndGet();
            return Doc.of("ok", 1.0, "n", 1);
        }
    }

    /** connection that fails each attempt with the given exception */
    private static class FailingConnection extends ConnectionMock {
        private final MorphiumDriver drv;
        private final MorphiumDriverException toThrow;
        final AtomicInteger attempts = new AtomicInteger();

        FailingConnection(MorphiumDriver drv, MorphiumDriverException toThrow) {
            this.drv = drv;
            this.toThrow = toThrow;
        }

        @Override
        public MorphiumDriver getDriver() {
            return drv;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public String getConnectedTo() {
            return "oldprimary:27017";
        }

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            return 1;
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
            attempts.incrementAndGet();
            throw toThrow;
        }
    }

    /** connection that fails in sendCommand - the request never reaches the server */
    private static class SendFailingConnection extends ConnectionMock {
        private final MorphiumDriver drv;
        private final MorphiumDriverException toThrow;
        final AtomicInteger sends = new AtomicInteger();

        SendFailingConnection(MorphiumDriver drv, MorphiumDriverException toThrow) {
            this.drv = drv;
            this.toThrow = toThrow;
        }

        @Override
        public MorphiumDriver getDriver() {
            return drv;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public String getConnectedTo() {
            return "oldprimary:27017";
        }

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            sends.incrementAndGet();
            throw toThrow;
        }
    }

    /** driver whose getPrimaryConnection returns the given (new primary) connection */
    private static class FailoverDriverMock extends DriverMock {
        GoodConnection newPrimary;
        final AtomicInteger primaryRequests = new AtomicInteger();
        boolean retryWrites = true;
        boolean inTransaction = false;
        MongoConnection rejectedBy;
        int primaryRequestsBeforeRefresh = -1;

        @Override
        public void refreshPrimaryAfterStepDown(MongoConnection con) {
            rejectedBy = con;
            primaryRequestsBeforeRefresh = primaryRequests.get();
        }

        @Override
        public boolean isRetryWrites() {
            return retryWrites;
        }

        @Override
        public boolean isTransactionInProgress() {
            return inTransaction;
        }

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) {
            primaryRequests.incrementAndGet();
            if (newPrimary == null) {
                newPrimary = new GoodConnection(this);
            }
            return newPrimary;
        }

        @Override
        public int getRetriesOnNetworkError() {
            return 3;
        }

        @Override
        public int getSleepBetweenErrorRetries() {
            return 10;
        }

        @Override
        public int getHeartbeatFrequency() {
            return 10; // keep step-down wait short in tests
        }
    }

    private static MorphiumDriverException stepDown(int code, String errmsg) {
        MorphiumDriverException e = new MorphiumDriverException("Error: " + code + " - " + errmsg);
        e.setMongoCode(code);
        return e;
    }

    private InsertMongoCommand insertOn(MongoConnection con) {
        InsertMongoCommand ins = new InsertMongoCommand(con);
        ins.setDb("testdb").setColl("testcoll");
        ins.setDocuments(List.of(Doc.of("value", 42)));
        return ins;
    }

    @Test
    public void retriesWriteOnNotWritablePrimary10107() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        FailingConnection oldPrimary = new FailingConnection(drv, stepDown(10107, "not primary"));

        var result = insertOn(oldPrimary).execute();

        assertEquals(1.0, result.get("ok"));
        assertTrue(drv.primaryRequests.get() >= 1, "must re-resolve primary after step-down");
        assertEquals(1, drv.newPrimary.writes.get(), "write must be retried on new primary");
    }

    /** #715: the driver must not hand out the node that has just refused the write, it may be about to close its connections */
    @Test
    public void forgetsTheOldPrimaryBeforeTheRetry() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        FailingConnection oldPrimary = new FailingConnection(drv, stepDown(10107, "not primary"));

        insertOn(oldPrimary).execute();

        assertSame(oldPrimary, drv.rejectedBy);
        assertEquals(0, drv.primaryRequestsBeforeRefresh, "refreshed before the next primary is asked for");
    }

    @Test
    public void retriesWriteOnPrimarySteppedDown189() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        FailingConnection oldPrimary = new FailingConnection(drv, stepDown(189, "The server is in quiesce mode and will shut down"));

        var result = insertOn(oldPrimary).execute();

        assertEquals(1.0, result.get("ok"));
        assertEquals(1, drv.newPrimary.writes.get());
    }

    @Test
    public void retriesWriteOnInterruptedDueToReplStateChange11602() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        FailingConnection oldPrimary = new FailingConnection(drv, stepDown(11602, "operation was interrupted"));

        var result = insertOn(oldPrimary).execute();

        assertEquals(1.0, result.get("ok"));
        assertEquals(1, drv.newPrimary.writes.get());
    }

    @Test
    public void retriesWriteOnNetworkErrorWhenRetryWritesEnabled() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        // #293: a failure while SENDING is NETWORK_SEND_FAILED - the request never reached the
        // server, so retrying is safe. A failure while awaiting the reply would be REPLY_LOST
        // and must NOT be retried (see noReplyArrives below).
        MorphiumDriverNetworkException netErr = new MorphiumDriverNetworkException("Error sending Request: Broken pipe");
        netErr.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING);
        FailingConnection oldPrimary = new FailingConnection(drv, netErr);

        var result = insertOn(oldPrimary).execute();

        assertEquals(1.0, result.get("ok"));
        assertEquals(1, drv.newPrimary.writes.get(), "network error during failover must be retried on new primary");
    }

    @Test
    public void sendFailureIsClassifiedAndRetriedOnTheNewPrimary() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        MorphiumDriverNetworkException netErr = new MorphiumDriverNetworkException("Error sending Request: Broken pipe");
        netErr.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING);
        SendFailingConnection oldPrimary = new SendFailingConnection(drv, netErr);

        var result = insertOn(oldPrimary).execute();

        assertEquals(1.0, result.get("ok"));
        assertEquals(1, oldPrimary.sends.get(), "the failed send is not repeated on the same connection");
        assertEquals(1, drv.newPrimary.writes.get(), "a NETWORK_SEND_FAILED write is retried on the new primary");
    }

    @Test
    public void sendFailureIsNotRetriedWhenRetryNetworkErrorsIsOff() {
        FailoverDriverMock drv = new FailoverDriverMock();
        MorphiumDriverNetworkException netErr = new MorphiumDriverNetworkException("Error sending Request: Broken pipe");
        netErr.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING);
        SendFailingConnection oldPrimary = new SendFailingConnection(drv, netErr);
        InsertMongoCommand ins = insertOn(oldPrimary);
        ins.setRetryNetworkErrors(false);

        assertThrows(MorphiumDriverException.class, ins::execute);
        assertEquals(1, oldPrimary.sends.get());
        assertEquals(0, drv.primaryRequests.get(), "retryNetworkErrors=false still forbids the retry");
    }

    @Test
    public void retryWritesOffMeansOneAttemptAndTheErrorGoesOut() {
        FailoverDriverMock drv = new FailoverDriverMock();
        drv.retryWrites = false;
        FailingConnection oldPrimary = new FailingConnection(drv, stepDown(10107, "not primary"));

        assertThrows(MorphiumDriverException.class, () -> insertOn(oldPrimary).execute());

        assertEquals(1, oldPrimary.attempts.get(), "retryWrites=false allows a single attempt");
        assertEquals(0, drv.primaryRequests.get());
    }

    @Test
    public void noSuchTransactionOutsideATransactionIsRetriedOnANewConnection() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        MorphiumDriverNetworkException e = new MorphiumDriverNetworkException("NoSuchTransaction");
        e.setMongoCode(251);
        e.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.POST_REPLY);
        FailingConnection oldPrimary = new FailingConnection(drv, e);

        var result = insertOn(oldPrimary).execute();

        assertEquals(1.0, result.get("ok"));
        assertEquals(1, drv.newPrimary.writes.get());
    }

    @Test
    public void noSuchTransactionInsideATransactionPropagates() {
        FailoverDriverMock drv = new FailoverDriverMock();
        drv.inTransaction = true;
        MorphiumDriverNetworkException e = new MorphiumDriverNetworkException("NoSuchTransaction");
        e.setMongoCode(251);
        e.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.POST_REPLY);
        FailingConnection oldPrimary = new FailingConnection(drv, e);

        assertThrows(MorphiumDriverException.class, () -> insertOn(oldPrimary).execute());

        assertEquals(1, oldPrimary.attempts.get(), "inside a transaction 251 belongs to the transaction layer");
        assertEquals(0, drv.primaryRequests.get());
    }

    /** connection that answers null (reply timeout) on every attempt */
    private static class NullAnswerConnection extends ConnectionMock {
        private final MorphiumDriver drv;
        boolean closed = false;

        NullAnswerConnection(MorphiumDriver drv) {
            this.drv = drv;
        }

        @Override
        public MorphiumDriver getDriver() {
            return drv;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public String getConnectedTo() {
            return "slowhost:27017";
        }

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            return 1;
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
            return null; // reply never arrived within maxWaitTime
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    /**
     * #293 phase 1, decision 5: a write whose reply is lost may or may not have been applied -
     * it is NOT re-sent (the old at-least-once retry is removed). The caller gets
     * MorphiumWriteStateUnknownException and has to reconcile or retry idempotently.
     */
    @Test
    public void lostReplyOnAWriteThrowsWriteStateUnknownInsteadOfRetrying() throws Exception {
        FailoverDriverMock drv = new FailoverDriverMock();
        NullAnswerConnection slow = new NullAnswerConnection(drv);

        MorphiumWriteStateUnknownException thrown = assertThrows(MorphiumWriteStateUnknownException.class,
                () -> insertOn(slow).execute());

        assertEquals(0, drv.primaryRequests.get(),
                "a write whose reply was lost must not be re-sent on another connection");
        assertTrue(slow.closed, "connection with pending unanswered request must be closed, not reused");
        assertEquals(1, thrown.getAttempts(), "the attempt count names the attempt whose reply was lost");
        assertTrue(thrown.getMessage().contains("state unknown"), thrown.getMessage());
    }

    @Test
    public void doesNotRetryOnOrdinaryWriteError() {
        FailoverDriverMock drv = new FailoverDriverMock();
        // e.g. duplicate key - must NOT be retried
        MorphiumDriverException dup = stepDown(11000, "E11000 duplicate key error");
        FailingConnection con = new FailingConnection(drv, dup);

        assertThrows(MorphiumDriverException.class, () -> insertOn(con).execute());
        assertEquals(1, con.attempts.get(), "non-transient errors must not be retried");
        assertEquals(0, drv.primaryRequests.get());
    }

    @Test
    public void givesUpAfterMaxRetriesIfStepDownPersists() {
        FailoverDriverMock drv = new FailoverDriverMock() {
            @Override
            public MongoConnection getPrimaryConnection(WriteConcern wc) {
                primaryRequests.incrementAndGet();
                // failover never completes: always hand out another failing connection
                return new FailingConnection(this, stepDown(10107, "not primary"));
            }
        };
        FailingConnection con = new FailingConnection(drv, stepDown(10107, "not primary"));

        assertThrows(MorphiumDriverException.class, () -> insertOn(con).execute());
    }

    /** driver that finds no new primary and counts how often each connection is given back */
    private static class NoPrimaryDriverMock extends FailoverDriverMock {
        final Map<MongoConnection, Integer> releases = new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) throws MorphiumDriverException {
            throw new MorphiumDriverException("no primary");
        }

        @Override
        public void releaseConnection(MongoConnection con) {
            releases.merge(con, 1, Integer::sum);
        }
    }

    private void assertReleasedOnce(java.util.function.Function<MorphiumDriver, MongoConnection> connection) {
        NoPrimaryDriverMock drv = new NoPrimaryDriverMock();
        MongoConnection con = connection.apply(drv);
        InsertMongoCommand insert = new InsertMongoCommand(con).setDb("db").setColl("coll").setDocuments(List.of(Doc.of("a", 1)));

        try {
            assertThrows(MorphiumDriverException.class, insert::execute);
        } finally {
            insert.releaseConnection(); // what every caller does
        }

        assertEquals(Map.of(con, 1), drv.releases);
    }

    /** #617: after the first release the pool may hand the connection to somebody else, a second one takes it away */
    @Test
    public void connectionIsReleasedOnceWhenNoNewPrimaryIsFound() {
        for (int code : List.of(10107, 251, 215)) {
            MorphiumDriverException error = new MorphiumDriverException("Error: " + code);
            error.setMongoCode(code);
            assertReleasedOnce(drv -> new FailingConnection(drv, error));
        }

        assertReleasedOnce(drv -> new SendFailingConnection(drv, new MorphiumDriverNetworkException("broken pipe")));
    }
}
