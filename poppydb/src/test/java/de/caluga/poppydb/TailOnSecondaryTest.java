package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** #677: a tailable cursor on a secondary gets what the primary inserts, which arrives there through replication */
public class TailOnSecondaryTest {

    private static final String DB = "tailrs";
    private static final String COLL = "c";

    private final List<PoppyDB> nodes = new ArrayList<>();
    private final AtomicInteger messageIds = new AtomicInteger(1);

    @AfterEach
    public void tearDown() {
        nodes.forEach(PoppyDB::shutdown);
    }

    private PoppyDB start(int port, List<String> hosts, Map<String, Integer> priorities) throws Exception {
        PoppyDB node = new PoppyDB(port, "localhost", 10, 1);
        node.configureReplicaSet("rsTail", hosts, priorities);
        nodes.add(node);
        node.start();
        long deadline = System.currentTimeMillis() + 10_000;

        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return node;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }

                Thread.sleep(50);
            }
        }
    }

    /** one command over a connection of its own */
    private Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = connect(port)) {
            return command(sock, cmd);
        }
    }

    private Socket connect(int port) throws Exception {
        Socket sock = new Socket();
        sock.connect(new InetSocketAddress("localhost", port), 2000);
        sock.setSoTimeout(15_000);
        return sock;
    }

    private Map<String, Object> command(Socket sock, Map<String, Object> cmd) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(messageIds.incrementAndGet());
        msg.setFlags(0);
        msg.setFirstDoc(cmd);
        sock.getOutputStream().write(msg.bytes());
        sock.getOutputStream().flush();
        return ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
    }

    private void insert(int port, String... ids) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (String id : ids) {
            docs.add(Doc.of("_id", id));
        }

        assertEquals(1.0, command(port, Doc.of("insert", COLL, "documents", docs, "$db", DB)).get("ok"));
    }

    private static boolean pause() throws InterruptedException {
        Thread.sleep(50);
        return true;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void aTailOnASecondaryGetsTheInsertsOfThePrimary() throws Exception {
        int primaryPort = TestPorts.next();
        int secondaryPort = TestPorts.next();
        var hosts = List.of("localhost:" + primaryPort, "localhost:" + secondaryPort);
        var priorities = Map.of("localhost:" + primaryPort, 300, "localhost:" + secondaryPort, 100);
        PoppyDB primary = start(primaryPort, hosts, priorities);
        long deadline = System.currentTimeMillis() + 15_000;

        while (!primary.isPrimary() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }

        insert(primaryPort, "base");
        PoppyDB secondary = start(secondaryPort, hosts, priorities);
        deadline = System.currentTimeMillis() + 30_000;

        while (System.currentTimeMillis() < deadline
                && !(secondary.getStats().get("replication") instanceof Map<?, ?> stats && Boolean.TRUE.equals(stats.get("initialSyncComplete")))) {
            Thread.sleep(50);
        }

        Map<String, Object> readPreference = Doc.of("mode", "secondary");
        // the cursor ends with the connection that opened it, so the tail keeps one
        Socket tail = connect(secondaryPort);
        Map<String, Object> found;
        deadline = System.currentTimeMillis() + 15_000;

        // the node serves reads a moment after it reports the initial sync as complete
        do {
            found = command(tail, Doc.of("find", COLL, "filter", Doc.of(), "tailable", true, "$db", DB, "$readPreference", readPreference));
        } while (Integer.valueOf(13436).equals(found.get("code")) && System.currentTimeMillis() < deadline && pause());

        assertEquals(1.0, found.get("ok"), String.valueOf(found));
        Map<String, Object> cursor = (Map<String, Object>) found.get("cursor");
        assertEquals(1, ((List<?>) cursor.get("firstBatch")).size());
        long cursorId = ((Number) cursor.get("id")).longValue();
        insert(primaryPort, "a", "b");
        assertEquals(1.0, command(primaryPort, Doc.of("update", COLL, "updates",
                                  List.of(Doc.of("q", Doc.of("_id", "base"), "u", Doc.of("$set", Doc.of("v", 1)))), "$db", DB)).get("ok"));
        insert(primaryPort, "c");
        List<Object> received = new ArrayList<>();
        deadline = System.currentTimeMillis() + 8000;

        while (!received.contains("c") && System.currentTimeMillis() < deadline && pause()) {
            Map<String, Object> more = command(tail, Doc.of("getMore", cursorId, "collection", COLL, "$db", DB, "maxTimeMS", 200,
                                              "$readPreference", readPreference));
            assertEquals(1.0, more.get("ok"), () -> String.valueOf(more));
            ((List<Map<String, Object>>) ((Map<String, Object>) more.get("cursor")).get("nextBatch")).forEach(d -> received.add(d.get("_id")));
        }

        assertEquals(List.of("a", "b", "c"), received);
        assertTrue(primary.isPrimary());
        tail.close();
    }
}
