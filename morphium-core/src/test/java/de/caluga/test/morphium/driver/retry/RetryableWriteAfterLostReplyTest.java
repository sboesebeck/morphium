package de.caluga.test.morphium.driver.retry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.retry.FailurePhase;
import de.caluga.morphium.driver.retry.RetryableSessions;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.RetryableWriteSupport;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;

/**
 * What happens between a lost reply and the repetition of a retryable write (#568): no primary, an interrupt, a broken connection source.
 */
@Tag("core")
public class RetryableWriteAfterLostReplyTest {

    private static class Driver extends DriverMock {
        final RetryableSessions sessions = new RetryableSessions();
        final List<Map<String, Object>> sent = new ArrayList<>();
        /** the next getPrimaryConnection calls fail that often */
        int noPrimary;
        RuntimeException connectionFailure = new MorphiumDriverException("No primary node found - not connected yet?");

        @Override
        public RetryableSessions getRetryableSessions() {
            return sessions;
        }

        @Override
        public boolean isRetryWrites() {
            return true;
        }

        @Override
        public boolean isTransactionInProgress() {
            return false;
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
            return 10;
        }

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) throws MorphiumDriverException {
            if (noPrimary > 0) {
                noPrimary--;
                throw connectionFailure;
            }

            return new Connection(this, false);
        }

        @Override
        public void releaseConnection(MongoConnection con) {
        }
    }

    private static class Connection extends ConnectionMock {
        private final Driver drv;
        private final boolean losesReply;
        Runnable onLoss = () -> { };

        Connection(Driver drv, boolean losesReply) {
            this.drv = drv;
            this.losesReply = losesReply;
        }

        @Override
        public de.caluga.morphium.driver.MorphiumDriver getDriver() {
            return drv;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public String getConnectedTo() {
            return "host:27017";
        }

        @Override
        public RetryableWriteSupport getRetryableWriteSupport() {
            return new RetryableWriteSupport(true, null, 30);
        }

        @Override
        public int sendCommand(MongoCommand cmd) {
            drv.sent.add(cmd.asMap());
            return 1;
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) {
            if (losesReply) {
                onLoss.run();
                throw (MorphiumDriverException) new MorphiumDriverNoReplyException("No reply").setFailurePhase(FailurePhase.AWAITING_REPLY);
            }

            return Doc.of("ok", 1.0, "n", 1);
        }
    }

    private static InsertMongoCommand insert(MongoConnection con) {
        return new InsertMongoCommand(con).setDb("db").setColl("coll").setDocuments(List.of(Doc.of("v", 1)));
    }

    @Test
    public void aFailoverWithoutAPrimaryYetIsWaitedOut() throws Exception {
        Driver drv = new Driver();
        drv.noPrimary = 2;

        insert(new Connection(drv, true)).execute();

        assertEquals(2, drv.sent.size());
        assertEquals(drv.sent.get(0).get("txnNumber"), drv.sent.get(1).get("txnNumber"));
    }

    @Test
    public void noPrimaryForGoodIsUnknown() {
        Driver drv = new Driver();
        drv.noPrimary = 100;

        assertThrows(MorphiumWriteStateUnknownException.class, () -> insert(new Connection(drv, true)).execute());
        assertEquals(1, drv.sent.size());
        assertEquals(0, drv.sessions.drain().size(), "the session of a write with unknown state is dropped");
    }

    @Test
    public void aRuntimeExceptionFromGettingTheConnectionIsUnknown() {
        Driver drv = new Driver();
        drv.noPrimary = 100;
        drv.connectionFailure = new IllegalStateException("boom");

        assertThrows(MorphiumWriteStateUnknownException.class, () -> insert(new Connection(drv, true)).execute());
        assertEquals(1, drv.sent.size());
    }

    @Test
    public void anInterruptIsUnknownNothingIsSentAndTheFlagStays() {
        Driver drv = new Driver();
        Connection con = new Connection(drv, true);
        con.onLoss = () -> Thread.currentThread().interrupt();

        try {
            assertThrows(MorphiumWriteStateUnknownException.class, () -> insert(con).execute());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(1, drv.sent.size());
        } finally {
            Thread.interrupted();
        }
    }
}
