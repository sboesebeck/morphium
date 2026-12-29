package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import org.bson.types.Binary;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** GH-626: the subtype of a binary that arrives over the wire survives in the server, on the secondary and in an answer. */
@Tag("server")
public class BinarySubtypeReplicationTest {

    private static final int[] SUBTYPES = {1, 2, 5, 6, 7, 8, 9, 0x80, 0xFF};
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
        assertThat(await(10, () -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        })).as("server listens").isTrue();
    }

    private static boolean await(int seconds, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);

        while (System.nanoTime() < deadline) {
            if (Boolean.TRUE.equals(condition.call())) {
                return true;
            }

            TimeUnit.MILLISECONDS.sleep(50);
        }

        return false;
    }

    private static Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(30_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(1);
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            return ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
        }
    }

    private static List<Map<String, Object>> docs(PoppyDB node) throws Exception {
        return node.getDriver().find("bindb", "c", Doc.of(), null, null, 0, 0);
    }

    private static Binary of(int subtype) {
        return new Binary((byte) subtype, subtype == 2 ? new byte[] {1, 0, 0, 0, 7} : new byte[] {0x27, 0, 1});
    }

    @Test
    public void aBinaryKeepsItsSubtypeOverTheWireAndOnTheSecondary() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        PoppyDB primary = new PoppyDB(port1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 20, 5);
        List<String> hosts = List.of("localhost:" + port1, "localhost:" + port2);
        Map<String, Integer> prio = Map.of("localhost:" + port1, 100, "localhost:" + port2, 0);
        primary.configureReplicaSet("rsBin", hosts, prio, true, null);
        secondary.configureReplicaSet("rsBin", hosts, prio, true, null);
        start(primary, port1);
        start(secondary, port2);
        assertThat(await(30, primary::isPrimary)).isTrue();

        List<Map<String, Object>> documents = new ArrayList<>();

        for (int subtype : SUBTYPES) {
            documents.add(Doc.of("_id", subtype, "v", of(subtype), "list", List.of(of(subtype))));
        }

        assertThat(command(port1, Doc.of("insert", "c", "documents", documents, "$db", "bindb")).get("ok")).isEqualTo(1.0);
        assertThat(await(60, () -> docs(secondary).size() == SUBTYPES.length)).isTrue();

        Map<String, Object> answer = command(port1, Doc.of("find", "c", "filter", Doc.of(), "$db", "bindb"));
        List<Map<String, Object>> overTheWire = (List<Map<String, Object>>) ((Map<String, Object>) answer.get("cursor")).get("firstBatch");

        for (List<Map<String, Object>> found : List.of(overTheWire, docs(secondary))) {
            assertThat(found).hasSize(SUBTYPES.length);

            for (Map<String, Object> d : found) {
                Binary expected = of((Integer) d.get("_id"));
                assertThat(d.get("v")).isEqualTo(expected);
                assertThat((List<Object>) d.get("list")).containsExactly(expected);
            }
        }
    }
}
