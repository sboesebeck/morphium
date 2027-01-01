package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.election.ElectionConfig;

/**
 * #713: a write a majority has acknowledged must survive the loss of the primary, also when the
 * member that lags behind has the higher priority. Priorities 100/10/50: the prio-50 member is cut
 * off from replication (heartbeats go on), w:majority writes are acknowledged by the other two, then
 * the primary goes down. The up-to-date prio-10 member must win; afterwards the prio-50 member
 * catches up and takes over by priority.
 */
@Tag("server")
public class StaleCandidateClusterTest {

    private static final String DB = "stalecandidate";
    private static final String COLL = "docs";
    private static final int BEFORE_PAUSE = 10;
    private static final int WHILE_PAUSED = 50;

    private final List<PoppyDB> nodes = new ArrayList<>();
    private int msgId = 1;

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

    @Test
    @Timeout(180)
    public void upToDateMemberWinsOverLaggingPreferredMember() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        int port3 = TestPorts.next();
        List<String> hosts = List.of("localhost:" + port1, "localhost:" + port2, "localhost:" + port3);
        Map<String, Integer> prio = Map.of(hosts.get(0), 100, hosts.get(1), 10, hosts.get(2), 50);
        PoppyDB node1 = start(port1, hosts, prio);
        PoppyDB node2 = start(port2, hosts, prio);
        PoppyDB node3 = start(port3, hosts, prio);

        await("node1 leads and both secondaries report", () -> node1.isPrimary()
                && node1.getReplicationCoordinator() != null
                && node1.getReplicationCoordinator().getActiveSecondaryCount() == 2
                && synced(node2) && synced(node3));

        for (int i = 0; i < BEFORE_PAUSE; i++) {
            insertMajority(port1, "before-" + i);
        }
        await("both secondaries hold the first writes",
                () -> count(node2) == BEFORE_PAUSE && count(node3) == BEFORE_PAUSE);

        node3.getReplicationManagerForTest().pauseReplicationForTest();
        for (int i = 0; i < WHILE_PAUSED; i++) {
            insertMajority(port1, "paused-" + i);
        }
        assertEquals(BEFORE_PAUSE, count(node3), "precondition: node3 lags behind");

        node1.shutdown();

        await("a new leader", () -> node2.isPrimary() || node3.isPrimary());
        assertTrue(node2.isPrimary(), "the up-to-date member must win, not the lagging one with the higher priority");
        assertEquals(BEFORE_PAUSE + WHILE_PAUSED, count(node2), "no acknowledged write may be missing");

        // priority takeover still works once node3 has caught up
        await("node3 takes over by priority", node3::isPrimary);
        assertEquals(BEFORE_PAUSE + WHILE_PAUSED, count(node3), "no acknowledged write may be missing after the takeover");
    }

    private PoppyDB start(int port, List<String> hosts, Map<String, Integer> prio) throws Exception {
        PoppyDB node = new PoppyDB(port, "localhost", 20, 5);
        // hold window of the position veto: 5 x 1600ms
        node.configureReplicaSet("rsStaleCandidate", hosts, prio, true, new ElectionConfig()
                .setElectionTimeoutMinMs(800)
                .setElectionTimeoutMaxMs(1600)
                .setHeartbeatIntervalMs(150)
                .setLeaderLeaseTimeoutMs(4000)
                .setPriorityTakeoverEnabled(true)
                .setPriorityTakeoverCheckIntervalMs(300)
                .setPriorityTakeoverMinStabilityMs(3000)
                .setPriorityTakeoverStepDownSecs(1));
        nodes.add(node);
        node.start();
        return node;
    }

    private static boolean synced(PoppyDB node) {
        ReplicationManager rm = node.getReplicationManagerForTest();
        return rm != null && rm.isInitialSyncComplete();
    }

    private static long count(PoppyDB node) throws Exception {
        return node.getDriver().count(DB, COLL, Doc.of(), null, null);
    }

    private static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + 40_000;
        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, "timed out: " + what);
            Thread.sleep(20);
        }
    }

    private void insertMajority(int port, String id) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(20_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(msgId++);
            msg.setFlags(0);
            msg.setFirstDoc(Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", id)), "$db", DB,
                    "writeConcern", Doc.of("w", "majority", "wtimeout", 10_000)));
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            Map<String, Object> reply = ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
            assertEquals(1.0, ((Number) reply.get("ok")).doubleValue(), "insert: " + reply);
            assertTrue(!reply.containsKey("writeConcernError") && !reply.containsKey("writeErrors"), "insert: " + reply);
        }
    }
}
