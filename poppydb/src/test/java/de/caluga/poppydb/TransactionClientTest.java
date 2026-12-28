package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;

/**
 * #602, the client side of a transaction, with both wire drivers. Runs against a PoppyDB of its own; with
 * {@code -Dtx.client.hosts=host:port,...} the same tests run against that replica set (database {@code txclient}), a real MongoDB
 * included.
 */
@Tag("server")
public class TransactionClientTest {

    private static final String DB = "txclient";
    private static final String COLL = "c";
    private static final String HOSTS = System.getProperty("tx.client.hosts");

    /** fails to hand out a connection while {@link #cutOff}: nothing can be sent */
    private static class CutOffPooledDriver extends PooledDriver {
        volatile boolean cutOff;

        @Override
        public MongoConnection getPrimaryConnection(de.caluga.morphium.driver.WriteConcern wc) throws MorphiumDriverException {
            if (cutOff) {
                throw new MorphiumDriverException("cut off");
            }

            return super.getPrimaryConnection(wc);
        }
    }

    private PoppyDB server;
    private String[] hosts;
    private final List<MorphiumDriver> drivers = new ArrayList<>();
    private CutOffPooledDriver pooled;
    private SingleMongoConnectDriver single;

    @BeforeEach
    public void setup() throws Exception {
        if (HOSTS == null) {
            int port = TestPorts.next();
            server = new PoppyDB(port, "localhost", 50, 5);
            server.start();
            hosts = new String[] {"localhost:" + port};
        } else {
            hosts = HOSTS.split(",");
        }

        pooled = new CutOffPooledDriver();
        single = new SingleMongoConnectDriver();

        for (MorphiumDriver d : List.of(pooled, single)) {
            d.setHostSeed(hosts);
            d.setMaxWaitTime(60_000);
            d.setHeartbeatFrequency(500);
            d.setServerSelectionTimeout(30_000);
            d.connect();
            drivers.add(d);
        }

        insert(pooled, "base" + System.nanoTime());
    }

    @AfterEach
    public void tearDown() throws Exception {
        drivers.forEach(d -> {
            try {
                d.close();
            } catch (Exception ignored) {
            }
        });

        if (server != null) {
            server.shutdown();
        }
    }

    private static void insert(MorphiumDriver d, String id) throws MorphiumDriverException {
        MongoConnection con = d.getPrimaryConnection(null);
        InsertMongoCommand cmd = null;

        try {
            cmd = new InsertMongoCommand(con).setDb(DB).setColl(COLL).setDocuments(new ArrayList<>(List.of(Doc.of("_id", id))));
            cmd.execute();
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else {
                d.releaseConnection(con);
            }
        }
    }

    private long stored(String id) throws MorphiumDriverException {
        FindCommand cmd = null;

        try {
            cmd = new FindCommand(pooled.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setFilter(Doc.of("_id", id));
            return cmd.execute().size();
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    /** a transaction the server does not know: the next statement is answered with 251 */
    private static void startUnknownTransaction(MorphiumDriver d) {
        d.startTransaction(false).setStarted(true);
    }

    private static int code(MorphiumDriverException e) {
        return ((Number) e.getMongoCode()).intValue();
    }

    @Test
    public void commitAndAbortWithBothDrivers() throws Exception {
        for (MorphiumDriver d : drivers) {
            String kept = "kept" + System.nanoTime();
            d.startTransaction(false);
            insert(d, kept);
            d.commitTransaction();
            assertEquals(1, stored(kept));
            String dropped = "dropped" + System.nanoTime();
            d.startTransaction(false);
            insert(d, dropped);
            d.abortTransaction();
            assertEquals(0, stored(dropped));
        }
    }

    @Test
    public void a251IsNoNetworkError() throws Exception {
        for (MorphiumDriver d : drivers) {
            startUnknownTransaction(d);
            MongoConnection con = d.getPrimaryConnection(null);

            try {
                InsertMongoCommand cmd = new InsertMongoCommand(con).setDb(DB).setColl(COLL)
                        .setDocuments(new ArrayList<>(List.of(Doc.of("_id", "never" + System.nanoTime()))));
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, cmd::execute);
                assertFalse(e instanceof MorphiumDriverNetworkException, e.toString());
                assertEquals(251, code(e));
                assertTrue(e.getErrorLabels().contains("TransientTransactionError"), String.valueOf(e.getErrorLabels()));
                assertTrue(con.isConnected(), "the connection is fine");
            } finally {
                d.releaseConnection(con);
                // ends the transaction of this thread
                d.abortTransaction();
            }
        }
    }

    @Test
    public void aFailedCommitOrAbortLeavesNoTransactionBehind() throws Exception {
        for (MorphiumDriver d : drivers) {
            startUnknownTransaction(d);
            assertEquals(251, code(assertThrows(MorphiumDriverException.class, d::commitTransaction)));
            assertFalse(d.isTransactionInProgress(), d.getClass().getSimpleName() + " commit");
            // the server has aborted it already (or never had it): that is what an abort wants
            startUnknownTransaction(d);
            assertDoesNotThrow(d::abortTransaction, d.getClass().getSimpleName() + " abort");
            assertFalse(d.isTransactionInProgress(), d.getClass().getSimpleName() + " abort");
        }
    }

    @Test
    public void aCommitWithoutAnAnswerHasAnUnknownResult() throws Exception {
        assumeTrue(server != null, "shuts its own server down");
        for (MorphiumDriver d : drivers) {
            d.startTransaction(false);
            insert(d, "unanswered" + System.nanoTime());
        }

        server.shutdown();

        for (MorphiumDriver d : drivers) {
            MorphiumDriverException e = assertThrows(MorphiumDriverException.class, d::commitTransaction);
            assertTrue(e.getErrorLabels() != null && e.getErrorLabels().contains("UnknownTransactionCommitResult"),
                    d.getClass().getSimpleName() + ": " + e + " " + e.getErrorLabels());
            assertFalse(d.isTransactionInProgress());
        }

        server = null;
    }

    @Test
    public void withoutAConnectionNoTransactionStaysBehind() throws Exception {
        startUnknownTransaction(pooled);
        pooled.cutOff = true;
        assertThrows(MorphiumDriverException.class, pooled::commitTransaction);
        assertFalse(pooled.isTransactionInProgress(), "commit");
        startUnknownTransaction(pooled);
        assertThrows(MorphiumDriverException.class, pooled::abortTransaction);
        assertFalse(pooled.isTransactionInProgress(), "abort");
    }

    @Test
    public void anEmptyTransactionSendsNothing() throws Exception {
        // neither driver has a connection to send with
        pooled.cutOff = true;
        single.getConnection().close();

        for (MorphiumDriver d : drivers) {
            d.startTransaction(false);
            assertDoesNotThrow(d::commitTransaction, d.getClass().getSimpleName() + " commit");
            d.startTransaction(false);
            assertDoesNotThrow(d::abortTransaction, d.getClass().getSimpleName() + " abort");
            assertFalse(d.isTransactionInProgress());
        }
    }

    @Test
    public void aTransactionRefusedForMemoryReachesTheCallerAsThat() throws Exception {
        assumeTrue(server != null, "needs the watermarks of its own server");
        // the server runs in this JVM: above one percent of the heap
        byte[] ballast = new byte[(int) Math.min(Runtime.getRuntime().maxMemory() / 50, Integer.MAX_VALUE - 8)];
        System.gc();
        server.setMemoryWatermarks(1, 1);
        pooled.startTransaction(false);
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> insert(pooled, "refused"));
        // not the 251 of a second attempt without startTransaction
        assertEquals(146, code(e), e.getMessage());
        assertTrue(e.getErrorLabels().contains("TransientTransactionError"), String.valueOf(e.getErrorLabels()));
        assertEquals(1, ballast[0] + 1);
    }
}
