package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.GenericCommand;

/** #551 part B C8 T3: initial sync and index sync for an existing invalid namespace. */
@Timeout(120)
public class NamespaceRulesReplicationPoppyTest {

    private static int nextPort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static void startServer(PoppyDB srv, int port) throws Exception {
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
    private static boolean initialSyncComplete(PoppyDB node) {
        Object rep = node.getStats().get("replication");
        return rep instanceof Map<?, ?> m && Boolean.TRUE.equals(((Map<String, Object>) m).get("initialSyncComplete"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> dbHash(PoppyDB node, String db) throws Exception {
        int id = node.getDriver().runCommand(new GenericCommand(node.getDriver()).fromMap(
                Doc.of("dbHash", 1, "$db", db)));
        Map<String, Object> answer = node.getDriver().readSingleAnswer(id);
        return answer.get("collections") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();
    }

    @Test
    public void freshSecondaryReceivesInvalidNamespacesDataIndexesAndMatchingDbHash() throws Exception {
        int p1 = nextPort();
        int p2 = nextPort();
        PoppyDB primary = new PoppyDB(p1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(p2, "localhost", 20, 5);
        var hosts = List.of("localhost:" + p1, "localhost:" + p2);
        var prio = Map.of("localhost:" + p1, 300, "localhost:" + p2, 100);
        primary.configureReplicaSet("rsNsRules", hosts, prio);
        secondary.configureReplicaSet("rsNsRules", hosts, prio);
        try {
            startServer(primary, p1);
            long deadline = System.currentTimeMillis() + 15_000;
            while (!primary.isPrimary() && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertTrue(primary.isPrimary(), "node1 must become primary");

            Map<String, List<Map<String, Object>>> db = new HashMap<>();
            db.put(".a", new ArrayList<>(List.of(Doc.of("_id", 1, "v", "one"))));
            db.put("a$b", new ArrayList<>(List.of(Doc.of("_id", 2, "v", "two"))));
            primary.getDriver().setDatabase("a b", db);
            primary.getDriver().createIndex("a b", ".a", Doc.of("v", 1), Doc.of("name", "v_1"));

            startServer(secondary, p2);
            long syncDeadline = System.currentTimeMillis() + 60_000;
            while (System.currentTimeMillis() < syncDeadline && !initialSyncComplete(secondary)) {
                Thread.sleep(50);
            }
            assertTrue(initialSyncComplete(secondary), "secondary must complete initial sync");

            assertTrue(secondary.getDriver().exists("a b", ".a"));
            assertTrue(secondary.getDriver().exists("a b", "a$b"));
            assertEquals(1, secondary.getDriver().find("a b", ".a", Doc.of(), null, null, 0, 0).size());
            assertEquals(1, secondary.getDriver().find("a b", "a$b", Doc.of(), null, null, 0, 0).size());
            assertTrue(secondary.getDriver().getIndexes("a b", ".a").stream()
                    .anyMatch(i -> i.containsKey("v") || (i.get("key") instanceof Map<?, ?> k && k.containsKey("v"))),
                    "secondary index must arrive: " + secondary.getDriver().getIndexes("a b", ".a"));
            assertEquals(dbHash(primary, "a b"), dbHash(secondary, "a b"));
        } finally {
            secondary.shutdown();
            primary.shutdown();
        }
    }
}
