package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * #568: retryable writes on a running server: the connection that is lost while the write waits for replication, and the repetition that has to wait for
 * the first execution without holding up its event loop.
 */
@Timeout(180)
public class RetryableWriteClusterTest {
    private static final String DB = "retrycluster";
    private static final AtomicInteger MSG_ID = new AtomicInteger(1);

    private static final class Conn implements AutoCloseable {
        private final Socket sock = new Socket();

        Conn(int port) throws Exception {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(15_000);
        }

        void send(Map<String, Object> cmd) throws Exception {
            OpMsg msg = new OpMsg();
            msg.setMessageId(MSG_ID.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
        }

        Map<String, Object> read() throws Exception {
            return ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
        }

        Map<String, Object> command(Map<String, Object> cmd) throws Exception {
            send(cmd);
            return read();
        }

        @Override
        public void close() throws Exception {
            sock.close();
        }
    }

    private static Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Conn c = new Conn(port)) {
            return c.command(cmd);
        }
    }

    private static Map<String, Object> inc(UUID lsid, Map<String, Object> writeConcern) {
        Map<String, Object> cmd = Doc.of("update", "c", "updates", List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$inc", Doc.of("n", 1)), "upsert", true)),
                "lsid", Doc.of("id", lsid), "txnNumber", 1L, "$db", DB);
        cmd.put("writeConcern", writeConcern);
        return cmd;
    }

    @SuppressWarnings("unchecked")
    private static int counter(int port) throws Exception {
        Map<String, Object> reply = command(port, Doc.of("find", "c", "filter", Doc.of("_id", 1), "$db", DB));
        List<Map<String, Object>> batch = (List<Map<String, Object>>) ((Map<String, Object>) reply.get("cursor")).get("firstBatch");
        return ((Number) batch.get(0).get("n")).intValue();
    }

    @SuppressWarnings("unchecked")
    private static int number(int port, String section, String field) throws Exception {
        Map<String, Object> status = command(port, Doc.of("serverStatus", 1, "$db", "admin"));
        return ((Number) ((Map<String, Object>) status.get(section)).get(field)).intValue();
    }

    private static void waitUntil(Check condition, String message) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.get()) {
            assertTrue(System.currentTimeMillis() < deadline, message);
            Thread.sleep(50);
        }
    }

    private interface Check {
        boolean get() throws Exception;
    }

    private static void start(PoppyDB server, int port) throws Exception {
        server.start();
        waitUntil(() -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        }, "server must listen on " + port);
    }

    @Test
    public void aConnectionLostWhileTheWriteWaitsForReplicationDoesNotRunItAgain() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        PoppyDB primary = new PoppyDB(port1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 20, 5);
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        primary.configureReplicaSet("rsRetry", hosts, prio);
        secondary.configureReplicaSet("rsRetry", hosts, prio);
        ReplicationManager rm = null;
        UUID lsid = UUID.randomUUID();

        try {
            start(primary, port1);
            waitUntil(primary::isPrimary, "node1 must become primary");
            start(secondary, port2);
            waitUntil(() -> secondary.getReplicationManagerForTest() != null && secondary.getReplicationManagerForTest().isInitialSyncComplete(),
                    "secondary must sync");
            rm = secondary.getReplicationManagerForTest();
            // the secondary has to be known to the primary, or a wait gives up at once
            assertNull(command(port1, Doc.of("insert", "warmup", "documents", List.of(Doc.of("_id", 1)), "writeConcern", Doc.of("w", 2, "wtimeout", 30_000),
                    "$db", DB)).get("writeConcernError"));
            rm.pauseReplicationForTest();
            Map<String, Object> w2 = Doc.of("w", 2, "wtimeout", 60_000);

            try (Conn first = new Conn(port1)) {
                first.send(inc(lsid, w2));
                waitUntil(() -> number(port1, "writeConcernWaits", "waiting") == 1, "the wait for the secondary is pending");
                assertEquals(1, counter(port1), "applied, not yet acknowledged");
            }

            // the closing connection counts until the server has seen it go
            int withoutIt = connectionsAfterClose(port1);
            assertTrue(withoutIt >= 0);

            Map<String, Object> short2 = command(port1, inc(lsid, Doc.of("w", 2, "wtimeout", 500)));
            assertNotNull(short2.get("writeConcernError"), "the repetition waits for its own write concern: " + short2);
            assertEquals(1, ((Number) short2.get("n")).intValue(), "reply: " + short2);
            assertEquals(1, counter(port1), "applied once");

            rm.resumeReplicationForTest();
            Map<String, Object> again = command(port1, inc(lsid, w2));
            assertNull(again.get("writeConcernError"), "reply: " + again);
            assertEquals(1, ((Number) again.get("n")).intValue(), "reply: " + again);
            assertEquals(1, counter(port1), "applied once");
        } finally {
            if (rm != null) {
                rm.resumeReplicationForTest();
            }

            secondary.shutdown();
            primary.shutdown();
        }
    }

    /** waits until the number of client connections stops falling, the closed one is gone then */
    private static int connectionsAfterClose(int port) throws Exception {
        int last = number(port, "connections", "current");

        for (int stable = 0; stable < 10; ) {
            Thread.sleep(50);
            int now = number(port, "connections", "current");
            stable = now == last ? stable + 1 : 0;
            last = now;
        }

        return last;
    }

    @Test
    public void aRepetitionWaitingForTheFirstExecutionDoesNotBlockItsEventLoop() throws Exception {
        String before = System.getProperty("morphiumserver.workerThreads");
        System.setProperty("morphiumserver.workerThreads", "1");
        int port = TestPorts.next();
        PoppyDB server = new PoppyDB(port, "127.0.0.1", 100, 10);

        try {
            start(server, port);
            UUID lsid = UUID.randomUUID();
            // the first execution, still running: its ticket, opened directly in the ledger
            var ledger = server.getDriver().retryableWriteLedger();
            var first = ledger.begin(lsid + "|", 1L, server.getReplicationCoordinator());

            try (Conn duplicate = new Conn(port); Conn other = new Conn(port)) {
                duplicate.send(inc(lsid, Doc.of("w", 1)));
                duplicate.send(Doc.of("ping", 1, "$db", "admin", "comment", "behind"));
                Thread.sleep(200);
                assertEquals(1.0, other.command(Doc.of("ping", 1, "$db", "admin")).get("ok"), "the one event loop is free");
                assertEquals(0, duplicate.sock.getInputStream().available(), "the duplicate and what is behind it wait");
                ledger.complete(first.ticket(), Doc.of("ok", 1.0, "n", 1, "nModified", 1));
                Map<String, Object> replay = duplicate.read();
                assertEquals(1, ((Number) replay.get("nModified")).intValue(), "the replay comes first: " + replay);
                Map<String, Object> behind = duplicate.read();
                assertNull(behind.get("nModified"), "then the ping: " + behind);
                assertEquals(1.0, behind.get("ok"));
            }
        } finally {
            if (before == null) {
                System.clearProperty("morphiumserver.workerThreads");
            } else {
                System.setProperty("morphiumserver.workerThreads", before);
            }

            server.shutdown();
        }
    }
}
