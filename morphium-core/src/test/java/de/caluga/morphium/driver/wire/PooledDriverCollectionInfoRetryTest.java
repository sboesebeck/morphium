package de.caluga.morphium.driver.wire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.test.ConnectionMock;

/**
 * #658: listCollections of the driver had a retry around a command that retries itself. One budget is left for the
 * command, and every borrowed connection is given back exactly once.
 */
@Tag("core")
public class PooledDriverCollectionInfoRetryTest {

    private enum Mode { OK, COMMAND_FAILS, COMMAND_CLOSES_THE_CONNECTION, STEP_DOWN_ONCE }

    private static class StubDriver extends PooledDriver {
        final Mode mode;
        boolean borrowFails;
        int borrowAttempts;
        int commands;
        int borrowed;
        int released;
        final Set<MongoConnection> out = new HashSet<>();
        final List<String> wrongReleases = new ArrayList<>();

        StubDriver(Mode mode) throws Exception {
            this.mode = mode;
            setRetriesOnNetworkError(3);
            setSleepBetweenErrorRetries(1);
            Field running = PooledDriver.class.getDeclaredField("running");
            running.setAccessible(true);
            running.set(this, true);
        }

        private MongoConnection borrow() throws MorphiumDriverException {
            borrowAttempts++;

            if (borrowFails) {
                throw new MorphiumDriverNetworkException("no connection");
            }

            borrowed++;
            StubConnection con = new StubConnection(this);
            out.add(con);
            return con;
        }

        @Override
        public MongoConnection getReadConnection(ReadPreference rp) {
            MongoConnection con = borrow();
            con.setEffectiveReadPreference(rp);
            return con;
        }

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) throws MorphiumDriverException {
            MongoConnection con = borrow();
            con.setEffectiveReadPreference(ReadPreference.primary());
            return con;
        }

        @Override
        public void refreshPrimaryAfterStepDown(MongoConnection rejectedBy) {
        }

        @Override
        public void releaseConnection(MongoConnection con) {
            if (out.remove(con)) {
                released++;
            } else if (con.isConnected()) {
                // PooledDriver closes such a connection, it may be in use by somebody else
                wrongReleases.add("released twice");
            }
        }
    }

    private static class StubConnection extends ConnectionMock {
        private final StubDriver drv;
        private boolean connected = true;

        StubConnection(StubDriver drv) {
            this.drv = drv;
        }

        @Override
        public MorphiumDriver getDriver() {
            return drv;
        }

        @Override
        public boolean isConnected() {
            return connected;
        }

        @Override
        public int sendCommand(MongoCommand cmd) {
            drv.commands++;
            return 1;
        }

        @Override
        public MorphiumCursor getAnswerFor(int queryId, int batchSize) throws MorphiumDriverException {
            if (drv.mode == Mode.COMMAND_FAILS) {
                throw new MorphiumDriverNetworkException("reply lost");
            }

            if (drv.mode == Mode.COMMAND_CLOSES_THE_CONNECTION) {
                // as SingleMongoConnection does: closing gives the connection back to the driver
                connected = false;
                drv.releaseConnection(this);
                throw new MorphiumDriverNetworkException("reply lost");
            }

            if (drv.mode == Mode.STEP_DOWN_ONCE && drv.commands == 1) {
                MorphiumDriverException e = new MorphiumDriverException("Error: 10107 - not primary");
                e.setMongoCode(10107);
                throw e;
            }

            OpMsg reply = new OpMsg();
            reply.setFirstDoc(Doc.of("ok", 1.0, "cursor", Doc.of("id", 0L, "ns", "db.$cmd.listCollections",
                              "firstBatch", List.of(Doc.of("name", "coll", "options", Doc.of("capped", true))))));
            return new SingleMongoConnectionCursor(this, batchSize, true, reply);
        }
    }

    private static void assertAllGivenBack(StubDriver drv) {
        assertEquals(drv.borrowed, drv.released, "every borrowed connection is given back");
        assertTrue(drv.out.isEmpty());
        assertEquals(List.of(), drv.wrongReleases);
    }

    @Test
    public void successGivesTheConnectionBackOnce() throws Exception {
        StubDriver drv = new StubDriver(Mode.OK);

        assertTrue(drv.isCapped("db", "coll"));

        assertEquals(1, drv.borrowed);
        assertEquals(1, drv.commands);
        assertAllGivenBack(drv);
    }

    @Test
    public void failingBorrowIsRetriedWithinOneBudget() throws Exception {
        StubDriver drv = new StubDriver(Mode.OK);
        drv.borrowFails = true;

        assertThrows(MorphiumDriverException.class, () -> drv.isCapped("db", "coll"));

        assertEquals(3, drv.borrowAttempts);
        assertEquals(0, drv.commands);
    }

    @Test
    public void failingCommandIsSentOnceOfTheBudget() throws Exception {
        StubDriver drv = new StubDriver(Mode.COMMAND_FAILS);

        assertThrows(MorphiumDriverException.class, () -> drv.isCapped("db", "coll"));

        assertEquals(3, drv.commands, "one retry budget, not one inside the other");
        assertEquals(1, drv.borrowed);
        assertAllGivenBack(drv);
    }

    @Test
    public void connectionTakenForARetryIsGivenBack() throws Exception {
        StubDriver drv = new StubDriver(Mode.COMMAND_CLOSES_THE_CONNECTION);

        assertThrows(MorphiumDriverException.class, () -> drv.isCapped("db", "coll"));

        assertEquals(3, drv.commands);
        assertEquals(3, drv.borrowed);
        assertAllGivenBack(drv);
    }

    @Test
    public void connectionTakenAfterAStepDownIsGivenBack() throws Exception {
        StubDriver drv = new StubDriver(Mode.STEP_DOWN_ONCE);

        assertTrue(drv.isCapped("db", "coll"));

        assertEquals(2, drv.borrowed);
        assertAllGivenBack(drv);
    }
}
