package de.caluga.poppydb;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

import static org.assertj.core.api.Assertions.assertThat;

/** The nesting limit of stored documents on PoppyDB: the replies over the wire, and no limit for replication. */
@Tag("server")
public class StoredNestingDepthPoppyTest {

    private static final String FAM_MSG = "Plan executor error during findAndModify :: caused by :: Document exceeds maximum nesting depth of 180";

    private int lastId = 100;

    private static Object nested(int containers) {
        Object value = Doc.of();

        for (int i = 1; i < containers; i++) {
            value = Doc.of("a", value);
        }

        return value;
    }

    private Map<String, Object> send(Socket sock, Doc command) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setFlags(0);
        msg.setFirstDoc(command);
        byte[] payload = msg.getPayload();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(16 + payload.length, out);
        WireProtocolMessage.writeInt(++lastId, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(OpMsg.OP_CODE, out);
        out.write(payload);
        sock.getOutputStream().write(out.toByteArray());
        sock.getOutputStream().flush();
        return ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
    }

    @Test
    public void repliesOverTheWire() throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = new PoppyDB(port, "127.0.0.1", 10, 60);
        srv.start();

        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
            sock.setSoTimeout(5000);

            Map<String, Object> insert = send(sock, Doc.of("insert", "c", "$db", "test", "documents", List.of(Doc.of("_id", 1, "x", nested(181)))));
            assertThat(insert.get("n")).isEqualTo(0);
            assertThat((List<?>) insert.get("writeErrors")).hasSize(1);
            assertThat(send(sock, Doc.of("insert", "c", "$db", "test", "documents", List.of(Doc.of("_id", 1)))).get("ok")).isEqualTo(1.0);

            Map<String, Object> update = send(sock, Doc.of("update", "c", "$db", "test", "updates",
                    List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("x", nested(181)))))));
            assertThat(update.get("ok")).isEqualTo(1.0);
            assertThat((List<?>) update.get("writeErrors")).hasSize(1);

            Map<String, Object> fam = send(sock, Doc.of("findAndModify", "c", "$db", "test", "query", Doc.of("_id", 1),
                    "update", Doc.of("$set", Doc.of("x", nested(181)))));
            assertThat(fam.get("ok")).isEqualTo(0.0);
            assertThat(fam.get("code")).isEqualTo(15);
            assertThat(fam.get("codeName")).isEqualTo("Overflow");
            assertThat(fam.get("errmsg")).isEqualTo(FAM_MSG);

            send(sock, Doc.of("update", "c", "$db", "test", "updates",
                    List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("y", nested(100)))))));
            Map<String, Object> out = send(sock, Doc.of("aggregate", "c", "$db", "test", "cursor", Doc.of(),
                    "pipeline", List.of(Doc.of("$out", "target"))));
            assertThat(out.get("ok")).as(String.valueOf(out.get("errmsg"))).isEqualTo(1.0);
        } finally {
            srv.shutdown();
        }
    }

    private static long seq = 1;

    private static Map<String, Object> event(String operation, Object id, Map<String, Object> fullDocument, Map<String, Object> updated) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("_id", Doc.of("_data", String.format("%016x", seq++)));
        event.put("operationType", operation);
        event.put("ns", Doc.of("db", "test", "coll", "c"));
        event.put("documentKey", Doc.of("_id", id));

        if (fullDocument != null) {
            event.put("fullDocument", fullDocument);
        }

        if (updated != null) {
            event.put("updateDescription", Doc.of("updatedFields", updated, "removedFields", List.of()));
        }

        return event;
    }

    @Test
    public void replicationStoresWhatThePrimaryAccepted() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();

        try {
            ReplicationManager rm = new ReplicationManager(drv, "127.0.0.1", 1);
            // one bulk of inserts, a single insert, an update and a replace
            rm.applyEventsInOrder(new ArrayList<>(List.of(
                    event("insert", 1, Doc.of("_id", 1, "x", nested(300)), null),
                    event("insert", 2, Doc.of("_id", 2, "x", nested(300)), null))));
            rm.applyEventsInOrder(new ArrayList<>(List.of(
                    event("update", 1, Doc.of("_id", 1, "x", nested(300), "y", nested(300)), Doc.of("y", nested(300))),
                    event("replace", 2, Doc.of("_id", 2, "z", nested(300)), null),
                    event("insert", 3, Doc.of("_id", 3, "x", nested(300)), null))));

            assertThat(drv.find("test", "c", Doc.of("_id", 1), null, null, 0, 0).get(0)).containsKeys("x", "y");
            assertThat(drv.find("test", "c", Doc.of("_id", 2), null, null, 0, 0).get(0)).containsKey("z");
            assertThat(drv.find("test", "c", Doc.of(), null, null, 0, 0)).hasSize(3);
            // the scope ends with the apply
            assertThat(drv.insert("test", "c", new ArrayList<>(List.of(Doc.of("_id", 4, "x", nested(181)))), null, true)).hasSize(1);
        } finally {
            drv.close();
        }
    }
}
