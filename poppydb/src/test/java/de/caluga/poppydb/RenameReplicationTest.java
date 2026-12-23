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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** #569: a rename on the primary reaches the secondary, and only the primary accepts one. */
@Tag("server")
public class RenameReplicationTest {

    private static final AtomicInteger MSG_ID = new AtomicInteger(1);
    private final List<PoppyDB> nodes = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }
        nodes.clear();
    }

    // ---- RS bootstrap helpers (pattern of UserWritePrimaryOnlyTest / InitialSyncTest) ----

    private int nextPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void startServer(PoppyDB srv, int port) throws Exception {
        nodes.add(srv);
        srv.start();
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private boolean initialSyncComplete(PoppyDB node) {
        Object rep = node.getStats().get("replication");
        if (rep instanceof Map) {
            return Boolean.TRUE.equals(((Map<String, Object>) rep).get("initialSyncComplete"));
        }
        return false;
    }

    private void waitForPrimary(PoppyDB node) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (!node.isPrimary() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(node.isPrimary(), "node must become primary");
    }

    private void waitForInitialSync(PoppyDB node) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (!initialSyncComplete(node) && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(initialSyncComplete(node), "initial sync must complete within 60s");
    }

    /** Poll a condition with generous timeout - replication is asynchronous, never fixed-sleep. */
    private boolean poll(long timeoutMs, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.call())) {
                return true;
            }
            Thread.sleep(100);
        }
        return false;
    }

    // ---- wire helpers --------------------------------------------------------------------

    /** Send one OP_MSG command over a raw socket to a node and return the reply's first document. */
    private Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(15_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(MSG_ID.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            OpMsg reply = (OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream());
            return reply.getFirstDoc();
        }
    }

    private double okOf(Map<String, Object> reply) {
        Object v = reply.get("ok");
        return v instanceof Number ? ((Number) v).doubleValue() : 0.0;
    }

    /**
     * Real SCRAM client login against ONE specific node (modeled on AuthTlsWireE2ETest's
     * connect): SingleMongoConnection performs the SCRAM handshake during connect, and the
     * server verifies it against its own local admin.system.users. True iff the handshake
     * succeeds.
     */
    private boolean scramLoginWorks(int port, String user, String password) {
        PooledDriver carrier = new PooledDriver();
        carrier.setConnectionTimeout(3000);
        SingleMongoConnection con = new SingleMongoConnection();
        con.setCredentials("admin", user, password);
        try {
            con.connect(carrier, "localhost", port);
            return true;
        } catch (Exception e) {
            return false;
        } finally {
            try {
                con.close();
            } catch (Exception ignored) {
            }
            try {
                carrier.close();
            } catch (Exception ignored) {
            }
        }
    }

    // ---- tests ---------------------------------------------------------------------------

    private List<Map<String, Object>> docs(PoppyDB node, String db, String coll) throws Exception {
        return node.getDriver().find(db, coll, Doc.of(), null, null, 0, 0);
    }

    @Test
    public void renameReplicatesAndIsRefusedOnTheSecondary() throws Exception {
        int port1 = nextPort();
        int port2 = nextPort();
        PoppyDB primary = new PoppyDB(port1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 20, 5);
        List<String> hosts = List.of("localhost:" + port1, "localhost:" + port2);
        Map<String, Integer> prio = Map.of("localhost:" + port1, 100, "localhost:" + port2, 0);
        primary.configureReplicaSet("rsRename", hosts, prio, true, null);
        secondary.configureReplicaSet("rsRename", hosts, prio, true, null);
        startServer(primary, port1);
        startServer(secondary, port2);
        waitForPrimary(primary);
        waitForInitialSync(secondary);

        command(port1, Doc.of("insert", "a.b", "documents", List.of(Doc.of("_id", 1)), "$db", "rn1"));
        command(port1, Doc.of("insert", "a", "documents", List.of(Doc.of("_id", 2)), "$db", "rn1"));
        assertTrue(poll(20_000, () -> docs(secondary, "rn1", "a").size() == 1 && docs(secondary, "rn1", "a.b").size() == 1),
                "precondition: both collections are on the secondary");

        Map<String, Object> refused = command(port2, Doc.of("renameCollection", "rn1.a.b", "to", "rn2.c", "$db", "admin"));
        assertEquals(10107, ((Number) refused.get("code")).intValue(), "a secondary must not rename: " + refused);

        Map<String, Object> renamed = command(port1, Doc.of("renameCollection", "rn1.a.b", "to", "rn2.c.d", "$db", "admin",
                "writeConcern", Doc.of("w", 2, "wtimeout", 15_000)));
        assertEquals(1.0, renamed.get("ok"), "rename: " + renamed);
        command(port1, Doc.of("insert", "c.d", "documents", List.of(Doc.of("_id", 3)), "$db", "rn2"));

        assertTrue(poll(20_000, () -> docs(secondary, "rn2", "c.d").size() == 2),
                "the secondary has the renamed collection and what was written after: " + docs(secondary, "rn2", "c.d"));
        assertTrue(docs(secondary, "rn1", "a.b").isEmpty(), "the old name is gone on the secondary");
        assertEquals(1, docs(secondary, "rn1", "a").size(), "the collection named like the prefix is untouched");
    }
}
