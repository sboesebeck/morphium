package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.election.ElectionConfig;

/** #659: a capped collection is capped on every node and holds the same documents there */
public class CappedReplicationTest {

    private static final String DB = "cappedrs";
    private static final String COLL = "capped";
    private static final String EMPTY = "empty";

    private final List<PoppyDB> nodes = new ArrayList<>();
    private final AtomicInteger messageIds = new AtomicInteger(1);

    @AfterEach
    public void tearDown() {
        nodes.forEach(PoppyDB::shutdown);
    }

    private PoppyDB start(int port, List<String> hosts, Map<String, Integer> priorities) throws Exception {
        PoppyDB node = new PoppyDB(port, "localhost", 10, 1);
        node.configureReplicaSet("rsCapped", hosts, priorities, true, new ElectionConfig().setPriorityTakeoverEnabled(false));
        nodes.add(node);
        node.start();
        await("node listens", () -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        });
        return node;
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 30_000;

        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, what);
            Thread.sleep(50);
        }
    }

    private Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(15_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(messageIds.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            Map<String, Object> answer = ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
            assertEquals(1.0, answer.get("ok"), String.valueOf(answer));
            return answer;
        }
    }

    private void insert(int port, int from, int count) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = from; i < from + count; i++) {
            docs.add(Doc.of("_id", i));
        }

        command(port, Doc.of("insert", COLL, "documents", docs, "$db", DB));
    }

    private static List<Integer> ids(PoppyDB node) {
        try {
            return node.getDriver().find(DB, COLL, Doc.of(), null, null, 0, 0).stream().map(d -> ((Number) d.get("_id")).intValue()).toList();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static Object options(PoppyDB node, String coll) {
        try {
            var cmd = new ListCollectionsCommand(node.getDriver().getPrimaryConnection(null)).setDb(DB).setFilter(Doc.of("name", coll));

            try {
                var found = cmd.execute();
                return found.isEmpty() ? null : found.get(0).get("options");
            } finally {
                cmd.releaseConnection();
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void sameEverywhere(List<Integer> expected, PoppyDB... replicas) throws Exception {
        for (PoppyDB node : replicas) {
            long deadline = System.currentTimeMillis() + 15_000;

            while (!(expected.equals(ids(node)) && options(node, COLL) != null && options(node, EMPTY) != null)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }

            assertEquals(expected, ids(node));
            assertEquals(Map.of("capped", true, "size", 100000, "max", 5), options(node, COLL));
            assertEquals(Map.of("capped", true, "size", 5000), options(node, EMPTY));
        }
    }

    @Test
    public void allNodesKeepTheSameDocuments() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        int port3 = TestPorts.next();
        var hosts = List.of("localhost:" + port1, "localhost:" + port2, "localhost:" + port3);
        var priorities = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100, "localhost:" + port3, 10);
        PoppyDB primary = start(port1, hosts, priorities);
        PoppyDB secondary = start(port2, hosts, priorities);
        await("primary", primary::isPrimary);
        await("secondary synced", () -> secondary.getStats().get("replication") instanceof Map<?, ?> stats
              && Boolean.TRUE.equals(stats.get("initialSyncComplete")));

        command(port1, Doc.of("create", COLL, "capped", true, "size", 100000, "max", 5, "$db", DB));
        command(port1, Doc.of("create", EMPTY, "capped", true, "size", 5000, "$db", DB));
        insert(port1, 0, 1);
        insert(port1, 1, 4);
        insert(port1, 5, 2);
        insert(port1, 7, 5);
        List<Integer> expected = List.of(7, 8, 9, 10, 11);
        sameEverywhere(expected, primary, secondary);

        PoppyDB late = start(port3, hosts, priorities);
        sameEverywhere(expected, late);

        primary.shutdown();
        nodes.remove(primary);
        await("new primary", () -> secondary.isPrimary() || late.isPrimary());
        insert(secondary.isPrimary() ? port2 : port3, 12, 2);
        sameEverywhere(List.of(9, 10, 11, 12, 13), secondary, late);
    }
}
