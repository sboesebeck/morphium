package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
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
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** #399: pipeline-style updates and the other commands of the follow-up over the wire, and their replication. */
@Tag("server")
public class PipelineUpdateWireTest {

    private static final AtomicInteger MSG_ID = new AtomicInteger(1);
    private static final String DB = "pipeline_update_wire";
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
            return command(sock, cmd);
        }
    }

    private Map<String, Object> command(Socket sock, Map<String, Object> cmd) throws Exception {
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

    private static List<Object> list(Object... o) {
        return new ArrayList<>(List.of(o));
    }

    private static Map<String, Object> statement(Object q, Object u) {
        return Doc.of("q", q, "u", u);
    }

    private static int code(Map<String, Object> reply) {
        return ((Number) reply.get("code")).intValue();
    }

    @SuppressWarnings("unchecked")
    private static int writeErrorCode(Map<String, Object> reply) {
        return ((Number) ((List<Map<String, Object>>) reply.get("writeErrors")).get(0).get("code")).intValue();
    }

    private Map<String, Object> update(int port, Object... statements) throws Exception {
        return command(port, Doc.of("update", "c", "updates", list(statements), "$db", DB));
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> all(int port) throws Exception {
        Map<String, Object> reply = command(port, Doc.of("find", "c", "filter", Doc.of(), "sort", Doc.of("_id", 1), "$db", DB));
        return (List<Map<String, Object>>) ((Map<String, Object>) reply.get("cursor")).get("firstBatch");
    }

    private int start() throws Exception {
        int port = TestPorts.next();
        startServer(new PoppyDB(port, "localhost", 20, 5), port);
        command(port, Doc.of("insert", "c", "documents", list(Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2), Doc.of("_id", 3, "a", 3)), "$db", DB));
        return port;
    }

    @Test
    public void pipelineUpdatesRunAndAreRefusedLikeMongod() throws Exception {
        int port = start();
        Map<String, Object> reply = update(port, Doc.of("q", Doc.of("_id", 1), "c", Doc.of("k", 5),
                "u", list(Doc.of("$set", Doc.of("b", "$$k")))));
        assertEquals(1, ((Number) reply.get("nModified")).intValue(), reply.toString());
        assertEquals(Doc.of("_id", 1, "a", 1, "b", 5), all(port).get(0));

        Map<String, Object> good = statement(Doc.of("_id", 2), Doc.of("$set", Doc.of("a", 9)));
        assertEquals(9, code(update(port, good, statement(Doc.of(), "x"))));
        assertEquals(14, code(update(port, good, statement("x", Doc.of("a", 1)))));
        assertEquals(14, code(update(port, good, statement(Doc.of(), list("x")))));
        assertEquals(40414, code(update(port, good, Doc.of("q", Doc.of()))));
        assertEquals(2, ((Number) all(port).get(1).get("a")).intValue(), "no statement has run");

        assertEquals(40324, code(update(port, statement(Doc.of("_id", 99), list(Doc.of("$nope", 1))))));
        assertEquals(40323, code(update(port, statement(Doc.of("_id", 99), list(Doc.of())))));
        assertEquals(168, writeErrorCode(update(port, statement(Doc.of("_id", 99), list(Doc.of("$set", Doc.of("b", Doc.of("$nope", 1))))))));
        assertEquals(72, writeErrorCode(update(port, statement(Doc.of("_id", 1), list(Doc.of("$match", Doc.of()))))));
        assertEquals(40228, writeErrorCode(update(port, statement(Doc.of("_id", 1), list(Doc.of("$replaceWith", "$nix"))))));
    }

    @Test
    public void findAndModifyCountExplainAndAggregationAnswerLikeMongod() throws Exception {
        int port = start();
        Map<String, Object> query = Doc.of("_id", 1);
        assertEquals(9, code(command(port, Doc.of("findAndModify", "c", "query", query, "update", "x", "$db", DB))));
        assertEquals(9, code(command(port, Doc.of("findAndModify", "c", "query", query, "update", list(), "remove", true, "$db", DB))));
        assertEquals(9, code(command(port, Doc.of("findAndModify", "c", "query", query, "$db", DB))));
        assertEquals(3, all(port).size());

        Map<String, Object> count = command(port, Doc.of("count", "c", "skip", 1, "limit", 1, "$db", DB));
        assertEquals(1, ((Number) count.get("n")).intValue(), count.toString());

        command(port, Doc.of("createIndexes", "c", "indexes", list(Doc.of("key", Doc.of("a", 1), "name", "a_1")), "$db", DB));
        Map<String, Object> explain = command(port, Doc.of("explain", Doc.of("findAndModify", "c", "query", Doc.of("a", 2),
                "update", Doc.of("$set", Doc.of("z", 1))), "verbosity", "executionStats", "$db", DB));
        assertTrue(explain.toString().contains("IXSCAN"), "the collection of the command is planned: " + explain);
        Map<String, Object> delete = Doc.of("q", query, "limit", 1);
        assertEquals(16, code(command(port, Doc.of("explain", Doc.of("delete", "c", "deletes", list(delete, delete)), "$db", DB))));

        assertEquals(40415, code(command(port, Doc.of("aggregate", "c", "pipeline", list(Doc.of("$unionWith", Doc.of("coll", "o", "foo", 1))),
                "cursor", Doc.of(), "$db", DB))));
        assertEquals(40157, code(command(port, Doc.of("aggregate", "c", "pipeline", list(Doc.of("$count", "")), "cursor", Doc.of(), "$db", DB))));
    }

    /** an event that nobody has read yet keeps what the update wrote, whatever happens to the document afterwards */
    @Test
    @SuppressWarnings("unchecked")
    public void aLaterWriteDoesNotChangeAnEventThatWasNotReadYet() throws Exception {
        int port = start();
        String big = "x".repeat(300);
        command(port, Doc.of("insert", "c", "documents", list(Doc.of("_id", 9, "big", big, "l", list(big, 2, 3))), "$db", DB));

        // a cursor lives as long as its connection
        try (Socket sock = new Socket("localhost", port)) {
            Map<String, Object> opened = command(sock, Doc.of("aggregate", "c", "pipeline", list(Doc.of("$changeStream", Doc.of())), "cursor", Doc.of(), "$db", DB));
            long cursor = ((Number) ((Map<String, Object>) opened.get("cursor")).get("id")).longValue();

            update(port, statement(Doc.of("_id", 9), list(Doc.of("$set", Doc.of("e", Doc.of("$literal", Doc.of("x", 1, "l", list(1))))))));
            update(port, statement(Doc.of("_id", 9), Doc.of("$inc", Doc.of("e.x", 5), "$push", Doc.of("e.l", 9))));
            Map<String, Object> session = Doc.of("id", java.util.UUID.randomUUID());
            Map<String, Object> inTransaction = Doc.of("update", "c", "updates",
                    list(statement(Doc.of("_id", 9), list(Doc.of("$set", Doc.of("l", Doc.of("$slice", list("$l", 1))))))), "lsid", session, "txnNumber", 1L);
            inTransaction.putAll(Doc.of("startTransaction", true, "autocommit", false, "$db", DB));
            command(port, inTransaction);
            command(port, Doc.of("commitTransaction", 1, "lsid", session, "txnNumber", 1L, "autocommit", false, "$db", "admin"));

            List<Map<String, Object>> descriptions = new ArrayList<>();
            assertTrue(poll(10_000, () -> {
                Map<String, Object> reply = command(sock, Doc.of("getMore", cursor, "collection", "c", "maxTimeMS", 200, "$db", DB));

                for (Map<String, Object> event : (List<Map<String, Object>>) ((Map<String, Object>) reply.get("cursor")).get("nextBatch")) {
                    assertEquals("update", event.get("operationType"), event.toString());
                    descriptions.add((Map<String, Object>) event.get("updateDescription"));
                }

                return descriptions.size() >= 3;
            }), "three events: " + descriptions.size());
            assertEquals(Doc.of("e", Doc.of("x", 1, "l", List.of(1))), descriptions.get(0).get("updatedFields"));
            assertEquals(List.of(Doc.of("field", "l", "newSize", 1)), descriptions.get(2).get("truncatedArrays"));
        }
    }

    @Test
    public void pipelineUpdatesReachTheSecondary() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        PoppyDB primary = new PoppyDB(port1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 20, 5);
        List<String> hosts = List.of("localhost:" + port1, "localhost:" + port2);
        Map<String, Integer> prio = Map.of("localhost:" + port1, 100, "localhost:" + port2, 0);
        primary.configureReplicaSet("rsPipeline", hosts, prio, true, null);
        secondary.configureReplicaSet("rsPipeline", hosts, prio, true, null);
        startServer(primary, port1);
        startServer(secondary, port2);
        waitForPrimary(primary);
        waitForInitialSync(secondary);

        String big = "x".repeat(100);
        command(port1, Doc.of("insert", "c", "documents", list(Doc.of("_id", 1, "a", 1, "big", big, "l", list(big, big), "e", Doc.of("x", 1, "big", big)),
                Doc.of("_id", 2, "a", 2, "big", big), Doc.of("_id", 3, "a", 3)), "$db", DB));
        update(port1, statement(Doc.of("_id", 1), list(Doc.of("$set", Doc.of("b", "$a", "e.x", 2, "l", list(big))))));
        update(port1, statement(Doc.of("_id", 2), list(Doc.of("$unset", "a"))));
        update(port1, statement(Doc.of("_id", 3), list(Doc.of("$replaceWith", Doc.of("n", "$a")))));
        command(port1, Doc.of("findAndModify", "c", "query", Doc.of("_id", 2), "update", list(Doc.of("$set", Doc.of("f", 1))), "$db", DB));

        List<Map<String, Object>> expected = List.of(Doc.of("_id", 1, "a", 1, "big", big, "l", List.of(big), "e", Doc.of("x", 2, "big", big), "b", 1),
                Doc.of("_id", 2, "big", big, "f", 1), Doc.of("_id", 3, "n", 3));
        assertEquals(expected, all(port1));
        assertTrue(poll(20_000, () -> expected.equals(secondary.getDriver().find(DB, "c", Doc.of(), Doc.of("_id", 1), null, 0, 0))),
                "the secondary has what the primary has: " + secondary.getDriver().find(DB, "c", Doc.of(), null, null, 0, 0));
    }
}
