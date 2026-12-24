package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/**
 * MOR-181 part C end to end: one insert command with 25000 documents of about 500 bytes must not
 * overflow the replication watch cursor's event queue (replay-buffer-events, default 100000) and
 * therefore must not make the secondary fall back to a full re-sync.
 */
@Tag("server")
public class ReplicationBulkInsertResyncE2ETest {

    private static final String DB = "bulkresynctest";
    private static final String COLL = "objs";
    private static final String RS_NAME = "rsBulkResyncE2E";
    private static final int DOCS = 25_000;

    private final List<PoppyDB> nodes = new ArrayList<>();
    private ReplicationManager rm;
    private InMemoryDriver local;

    @AfterEach
    public void tearDown() {
        if (rm != null) {
            try {
                rm.stop();
            } catch (Exception ignored) {
            }
        }
        if (local != null) {
            try {
                local.close();
            } catch (Exception ignored) {
            }
        }
        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }
        nodes.clear();
    }

    private int nextPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private PoppyDB startPrimary(int port) throws Exception {
        PoppyDB srv = new PoppyDB(port, "localhost", 20, 5);
        srv.configureReplicaSet(RS_NAME,
                List.of("localhost:" + port, "localhost:" + (port + 1)), null, false, null);
        nodes.add(srv);
        // One worker thread: the insert command delivers its 25000 change events synchronously on
        // the event loop, with no second worker draining the replication cursor concurrently -
        // the incident's "synchronously on the writer thread" condition. Without workerThreads=1
        // this test is green on the old code as well, because the in-process secondary drains
        // concurrently; the property makes it the deterministic worst case (no drain during the
        // insert).
        String previousWorkers = System.getProperty("morphiumserver.workerThreads");
        System.setProperty("morphiumserver.workerThreads", "1");
        try {
            srv.start();
        } finally {
            if (previousWorkers == null) {
                System.clearProperty("morphiumserver.workerThreads");
            } else {
                System.setProperty("morphiumserver.workerThreads", previousWorkers);
            }
        }
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return srv;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    private boolean poll(long timeoutMs, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.call())) {
                return true;
            }
            Thread.sleep(100);
        }
        return Boolean.TRUE.equals(condition.call());
    }

    private Morphium writerFor(int port, String db) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setHostSeed("localhost:" + port);
        cfg.connectionSettings().setDatabase(db);
        cfg.connectionSettings().setMaxConnections(10);
        cfg.cacheSettings().setBufferedWritesEnabled(false);
        return new Morphium(cfg);
    }

    private int primaryWatchCursorCount(PoppyDB primary) {
        return (int) primary.getCursorManagerForTest().getStats().get("watchCursors");
    }

    @Test
    public void oneInsertOf25000DocumentsDoesNotKillTheReplicationCursorOrResync() throws Exception {
        int port = nextPort();
        PoppyDB primary = startPrimary(port);
        Morphium writer = writerFor(port, DB);
        try {
            local = new InMemoryDriver();
            local.connect();
            rm = new ReplicationManager(local, "localhost", port);
            rm.start();

            assertTrue(poll(20_000, () -> rm.isInitialSyncComplete() && primaryWatchCursorCount(primary) >= 1),
                    "precondition: the secondary must complete its initial sync and establish its replication watch");

            // One already-applied event in a separate collection seeds lastAppliedSequence > 0,
            // so a watch that dies during the big insert resumes with a token instead of silently
            // starting "from now".
            primary.getDriver().store(DB, "seed", List.of(Doc.of("_id", "seed-1")), null);
            assertTrue(poll(20_000, () -> local.count(DB, "seed", Doc.of(), null, null) == 1),
                    "precondition: the seed event must be replicated and applied");
            long generationBefore = rm.watchGeneration.get();

            List<Map<String, Object>> docs = new ArrayList<>(DOCS);
            for (int i = 0; i < DOCS; i++) {
                docs.add(Doc.of("_id", "bulk-" + i, "payload", "x".repeat(400), "n", i));
            }

            InsertMongoCommand insert = new InsertMongoCommand(writer.getDriver().getPrimaryConnection(null))
                    .setDb(DB).setColl(COLL).setDocuments(docs);
            Map<String, Object> reply;
            try {
                reply = insert.execute();
            } finally {
                insert.releaseConnection();
            }
            assertEquals(DOCS, ((Number) reply.get("n")).intValue(),
                    "the one insert command must be acknowledged: " + reply);
            assertFalse(reply.containsKey("writeErrors"), "the insert must have no write errors: " + reply);

            assertTrue(poll(60_000, () -> rm.isInitialSyncComplete()
                            && local.count(DB, COLL, Doc.of(), null, null) == DOCS),
                    "the secondary must converge to 25000 documents, got "
                            + local.count(DB, COLL, Doc.of(), null, null)
                            + ", sync complete: " + rm.isInitialSyncComplete());

            assertEquals(0, rm.getResyncCount(),
                    "one insert command must not cause a full re-sync on the secondary");
            assertEquals(generationBefore, rm.watchGeneration.get(),
                    "the replication watch must not be killed and re-registered");
            assertEquals(1, primaryWatchCursorCount(primary),
                    "the replication cursor on the primary must still be alive");
        } finally {
            writer.close();
        }
    }
}
