package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.CommitTransactionCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.poppydb.election.ElectionConfig;

/** #599: the commit of a transaction waits for its write concern, majority if it names none. */
@Tag("server")
public class TransactionWriteConcernTest {

    private static final String DB = "txwc";
    private static final String COLL = "c";

    private PoppyDB primary;
    private PoppyDB secondary;
    private PooledDriver driver;

    private static ElectionConfig fastElections() {
        return new ElectionConfig().setElectionTimeoutMinMs(2000).setElectionTimeoutMaxMs(4000).setHeartbeatIntervalMs(250)
                .setPriorityTakeoverEnabled(false);
    }

    @BeforeEach
    public void setup() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        primary = new PoppyDB(port1, "localhost", 50, 60);
        secondary = new PoppyDB(port2, "localhost", 50, 60);
        primary.configureReplicaSet("rsWc", hosts, prio, true, fastElections());
        secondary.configureReplicaSet("rsWc", hosts, prio, true, fastElections());

        for (PoppyDB node : List.of(primary, secondary)) {
            node.start();
        }

        for (int port : new int[] {port1, port2}) {
            await(() -> {
                try (Socket s = new Socket()) {
                    s.connect(new InetSocketAddress("localhost", port), 250);
                    return true;
                } catch (Exception e) {
                    return false;
                }
            }, "server on port " + port);
        }

        await(primary::isPrimary, "node 1 is primary");
        await(() -> secondary.getStats().get("replication") instanceof Map<?, ?> r && Boolean.TRUE.equals(r.get("initialSyncComplete")),
                "initial sync of the secondary");
        driver = new PooledDriver();
        driver.setHostSeed("localhost:" + port1, "localhost:" + port2);
        driver.setReplicaSet(true);
        driver.setMaxWaitTime(60_000);
        driver.setServerSelectionTimeout(30_000);
        // the wtimeout of the commits of this driver
        driver.setDefaultWriteTimeout(1500);
        driver.connect();
        // with a healthy secondary the commit is acknowledged, and the primary has heard from it
        openTransaction();
        driver.commitTransaction();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (driver != null) {
            driver.close();
        }

        secondary.shutdown();
        primary.shutdown();
    }

    private static void await(java.util.concurrent.Callable<Boolean> condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, "timeout: " + what);
            Thread.sleep(20);
        }
    }

    private void holdSecondary(boolean hold) {
        secondary.getReplicationManagerForTest().holdProgressReportsForTest(hold);
    }

    private record Txn(UUID lsid, long number) {
    }

    /** a transaction with one insert, not yet committed */
    private Txn openTransaction() throws Exception {
        driver.startTransaction(false);
        MongoConnection con = driver.getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(DB).setColl(COLL)
                    .setDocuments(new ArrayList<>(List.of(Doc.of("_id", "x" + System.nanoTime())))).execute();
        } finally {
            driver.releaseConnection(con);
        }

        return new Txn(driver.getTransactionContext().getLsid(), driver.getTransactionContext().getTxnNumber());
    }

    private Map<String, Object> commit(Txn txn, Map<String, Object> writeConcern) throws Exception {
        MongoConnection con = driver.getPrimaryConnection(null);

        try {
            return new CommitTransactionCommand(con).setTxnNumber(txn.number()).setAutocommit(false).setLsid(txn.lsid())
                    .setWriteConcern(writeConcern).execute();
        } finally {
            driver.releaseConnection(con);
        }
    }

    private static void assertNotSatisfied(int code, MorphiumDriverException e) {
        assertTrue(e instanceof WriteConcernNotSatisfiedException, e.toString());
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), e.getMessage());
        assertEquals(List.of("UnknownTransactionCommitResult"), e.getErrorLabels());
    }

    @Test
    public void theCommitWaitsForTheMajorityAndARepeatedOneAgain() throws Exception {
        holdSecondary(true);
        Txn txn = openTransaction();
        // no write concern named: majority
        assertNotSatisfied(64, assertThrows(MorphiumDriverException.class, driver::commitTransaction));
        Map<String, Object> majority = Doc.of("w", "majority", "wtimeout", 500);
        assertNotSatisfied(64, assertThrows(MorphiumDriverException.class, () -> commit(txn, majority)));
        holdSecondary(false);
        Map<String, Object> reply = commit(txn, Doc.of("w", "majority", "wtimeout", 30_000));
        assertNull(reply.get("writeConcernError"), String.valueOf(reply));
    }

    @Test
    public void theWriteConcernOfTheCommitIsSent() throws Exception {
        holdSecondary(true);
        Txn txn = openTransaction();
        // the context of the transaction is still on the thread
        assertDoesNotThrow(() -> commit(txn, Doc.of("w", 1)));
    }

    @Test
    public void aStepDownReleasesTheWait() throws Exception {
        holdSecondary(true);
        Txn txn = openTransaction();
        assertThrows(MorphiumDriverException.class, driver::commitTransaction);
        CompletableFuture<MorphiumDriverException> waiting = CompletableFuture.supplyAsync(() -> {
            try {
                commit(txn, Doc.of("w", "majority", "wtimeout", 45_000));
                return null;
            } catch (MorphiumDriverException e) {
                return e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        Thread.sleep(1000);
        assertTrue(!waiting.isDone(), () -> "the commit waits: " + waiting.join());
        primary.getElectionManager().stepDown(30, 5, true);
        MorphiumDriverException e = waiting.get(20, TimeUnit.SECONDS);
        assertNotNull(e, "no acknowledgement after a step down");
        assertNotSatisfied(189, e);
    }

    @Test
    public void outMergeAndCollModWaitForTheirWriteConcern() throws Exception {
        holdSecondary(true);
        Map<String, Object> wc = Doc.of("w", 2, "wtimeout", 500);
        MongoConnection con = driver.getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(DB).setColl(COLL).setDocuments(new ArrayList<>(List.of(Doc.of("_id", 1)))).execute();

            for (Map<String, Object> command : List.of(
                    Doc.of("aggregate", COLL, "pipeline", List.of(Doc.of("$out", "target")), "cursor", Doc.of(), "writeConcern", wc),
                    Doc.of("aggregate", COLL, "pipeline", List.of(Doc.of("$merge", Doc.of("into", "merged"))), "cursor", Doc.of(),
                            "writeConcern", wc),
                    Doc.of("collMod", COLL, "writeConcern", wc))) {
                command.put("$db", DB);
                GenericCommand cmd = new GenericCommand(con).fromMap(command);
                cmd.setDb(DB).setColl(COLL).setCmdData(command);
                con.sendCommand(cmd);
                Map<String, Object> reply = con.readNextMessage(30_000).getFirstDoc();
                assertTrue(reply.get("writeConcernError") instanceof Map<?, ?>, command.keySet() + ": " + reply);
            }
        } finally {
            driver.releaseConnection(con);
        }
    }
}
