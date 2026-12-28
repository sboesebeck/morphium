package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** #576: a timestamp that arrives over the wire stays one in the server, on the secondary and in a dump. */
@Tag("server")
public class MongoTimestampReplicationTest {

    private static final MongoTimestamp TS = new MongoTimestamp((int) 3_000_000_000L, 7);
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

    private void start(PoppyDB srv, int port) throws Exception {
        nodes.add(srv);
        srv.start();
        assertThat(poll(10_000, () -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        })).as("server listens").isTrue();
    }

    private static boolean poll(long timeoutMs, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;

        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.call())) {
                return true;
            }

            Thread.sleep(100);
        }

        return false;
    }

    private static void insert(int port, String db, String id) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(30_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(1);
            msg.setFlags(0);
            msg.setFirstDoc(Doc.of("insert", "c", "documents", List.of(Doc.of("_id", id, "v", TS, "list", List.of(TS))), "$db", db));
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            OpMsg reply = (OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream());
            assertThat(reply.getFirstDoc().get("ok")).isEqualTo(1.0);
        }
    }

    private static List<Map<String, Object>> docs(PoppyDB node, String db) throws Exception {
        return node.getDriver().find(db, "c", Doc.of(), null, null, 0, 0);
    }

    @SuppressWarnings("unchecked")
    private static void assertTimestamps(List<Map<String, Object>> docs) {
        assertThat(docs).isNotEmpty();

        for (Map<String, Object> d : docs) {
            assertThat(d.get("v")).isEqualTo(TS);
            assertThat((List<Object>) d.get("list")).containsExactly(TS);
        }
    }

    @Test
    public void theSecondaryKeepsTheType() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        PoppyDB primary = new PoppyDB(port1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 20, 5);
        List<String> hosts = List.of("localhost:" + port1, "localhost:" + port2);
        Map<String, Integer> prio = Map.of("localhost:" + port1, 100, "localhost:" + port2, 0);
        primary.configureReplicaSet("rsTs", hosts, prio, true, null);
        secondary.configureReplicaSet("rsTs", hosts, prio, true, null);
        start(primary, port1);
        start(secondary, port2);
        assertThat(poll(30_000, primary::isPrimary)).isTrue();
        insert(port1, "tsdb", "streamed");
        assertThat(poll(60_000, () -> docs(secondary, "tsdb").size() == 1)).isTrue();
        assertTimestamps(docs(secondary, "tsdb"));

        // a new secondary gets the document by its initial sync
        secondary.shutdown();
        nodes.remove(secondary);
        PoppyDB fresh = new PoppyDB(port2, "localhost", 20, 5);
        fresh.configureReplicaSet("rsTs", hosts, prio, true, null);
        start(fresh, port2);
        assertThat(poll(60_000, () -> docs(fresh, "tsdb").size() == 1)).isTrue();

        assertTimestamps(docs(fresh, "tsdb"));
        assertTimestamps(docs(primary, "tsdb"));
    }

    @Test
    public void aDumpAndRestoreKeepsTheType(@TempDir Path dir) throws Exception {
        int port1 = TestPorts.next();
        PoppyDB first = new PoppyDB(port1, "localhost", 20, 5);
        first.setDumpDirectory(dir.toFile());
        start(first, port1);
        insert(port1, "tsdump", "a");
        first.dumpNow();
        first.shutdown();

        PoppyDB second = new PoppyDB(TestPorts.next(), "localhost", 20, 5);
        second.setDumpDirectory(dir.toFile());
        nodes.add(second);
        second.restoreFromDump();

        assertTimestamps(docs(second, "tsdump"));
    }
}
