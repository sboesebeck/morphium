package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * GH-709: PoppyDB brings icu4j, so an explicit collation over the wire matches as on mongod. The Cyrillic pair and {@code ss} against
 * the sharp s at strength 2 are answered differently by {@code java.text.Collator}, so a run that passes has used ICU.
 */
@Tag("server")
@SuppressWarnings("unchecked")
public class CollationWireE2ETest {

    private static final String DB = "collation_wire";
    private static final Map<String, Object> STRENGTH_2 = Doc.of("locale", "en", "strength", 2);

    private int requestId;

    private static PoppyDB start(int port) throws Exception {
        PoppyDB srv = new PoppyDB(port, "localhost", 20, 60);
        srv.start();
        long deadline = System.currentTimeMillis() + 10_000;

        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return srv;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }

                Thread.sleep(50);
            }
        }
    }

    private Map<String, Object> send(Socket socket, Map<String, Object> command) throws Exception {
        command.putIfAbsent("$db", DB);
        OpMsg msg = new OpMsg();
        msg.setMessageId(++requestId);
        msg.setFirstDoc(command);
        socket.getOutputStream().write(msg.bytes());
        socket.getOutputStream().flush();
        Map<String, Object> answer = ((OpMsg) WireProtocolMessage.parseFromStream(socket.getInputStream())).getFirstDoc();
        assertEquals(1.0, ((Number) answer.get("ok")).doubleValue(), command + " -> " + answer);
        return answer;
    }

    private List<Object> ids(Socket socket, Map<String, Object> filter) throws Exception {
        Map<String, Object> answer = send(socket, Doc.of("find", "c", "filter", filter, "sort", Doc.of("_id", 1), "collation", STRENGTH_2,
                                          "batchSize", 1));
        Map<String, Object> cursor = (Map<String, Object>) answer.get("cursor");
        List<Map<String, Object>> docs = new ArrayList<>((List<Map<String, Object>>) cursor.get("firstBatch"));
        long id = ((Number) cursor.get("id")).longValue();

        while (id != 0) {
            cursor = (Map<String, Object>) send(socket, Doc.of("getMore", id, "collection", "c", "batchSize", 1)).get("cursor");
            docs.addAll((List<Map<String, Object>>) cursor.get("nextBatch"));
            id = ((Number) cursor.get("id")).longValue();
        }

        return new ArrayList<>(docs.stream().map(d -> d.get("_id")).toList());
    }

    private void fill(Socket socket) throws Exception {
        send(socket, Doc.of("drop", "c"));
        send(socket, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1, "s", "\u0430"), Doc.of("_id", 2, "s", "\u0410"),
                            Doc.of("_id", 3, "s", "ss"), Doc.of("_id", 4, "s", "\u00df"))));
    }

    /** {@code $group}, and the update operators of update, findAndModify (which matches the pinned _id binary) and bulkWrite */
    private void stagesAndOperators(Socket socket) throws Exception {
        fill(socket);
        Map<String, Object> grouped = send(socket, Doc.of("aggregate", "c", "pipeline",
                                           List.of(Doc.of("$group", Doc.of("_id", "$s", "n", Doc.of("$sum", 1)))), "cursor", Doc.of(), "collation", STRENGTH_2));
        assertEquals(3, ((List<?>) ((Map<String, Object>) grouped.get("cursor")).get("firstBatch")).size());

        send(socket, Doc.of("drop", "c"));
        send(socket, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1, "a", List.of("\u0430", "\u0410", "b")))));
        Map<String, Object> positional = Doc.of("q", Doc.of("a", "B"), "u", Doc.of("$set", Doc.of("a.$", "c")), "collation", STRENGTH_2);
        send(socket, Doc.of("update", "c", "updates", List.of(positional)));
        assertEquals(List.of("\u0430", "\u0410", "c"), array(socket));
        send(socket, Doc.of("update", "c", "updates", List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$addToSet", Doc.of("a", "C")), "collation", STRENGTH_2))));
        assertEquals(List.of("\u0430", "\u0410", "c"), array(socket));

        Map<String, Object> pulled = send(socket, Doc.of("findAndModify", "c", "query", Doc.of("_id", 1), "update",
                                          Doc.of("$pull", Doc.of("a", "\u0410")), "new", true, "collation", STRENGTH_2));
        assertEquals(List.of("c"), ((Map<String, Object>) pulled.get("value")).get("a"));
        Map<String, Object> filtered = Doc.of("findAndModify", "c", "query", Doc.of("_id", 1), "update", Doc.of("$set", Doc.of("a.$[e]", "d")),
                                              "new", true, "collation", STRENGTH_2);
        filtered.put("arrayFilters", List.of(Doc.of("e", "C")));
        assertEquals(List.of("d"), ((Map<String, Object>) send(socket, filtered).get("value")).get("a"));

        Map<String, Object> bulk = Doc.of("bulkWrite", 1, "ops", List.of(Doc.of("update", 0, "filter", Doc.of("_id", 1), "updateMods",
                                          Doc.of("$pull", Doc.of("a", "D")), "collation", STRENGTH_2)), "nsInfo", List.of(Doc.of("ns", DB + ".c")));
        bulk.put("$db", "admin");
        send(socket, bulk);
        assertEquals(List.of(), array(socket));
    }

    private Object array(Socket socket) throws Exception {
        Map<String, Object> answer = send(socket, Doc.of("find", "c", "filter", Doc.of()));
        return ((List<Map<String, Object>>) ((Map<String, Object>) answer.get("cursor")).get("firstBatch")).get(0).get("a");
    }

    @Test
    public void anExplicitCollationOverTheWire() throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = start(port);

        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(10_000);
            fill(socket);
            assertEquals(List.of(1, 2), ids(socket, Doc.of("s", "\u0410")));
            assertEquals(List.of(3), ids(socket, Doc.of("s", "SS")));
            assertEquals(2, ((Number) send(socket, Doc.of("count", "c", "query", Doc.of("s", "\u0430"), "collation", STRENGTH_2)).get("n")).intValue());
            assertEquals(3, ((List<?>) send(socket, Doc.of("distinct", "c", "key", "s", "collation", STRENGTH_2)).get("values")).size());
            Map<String, Object> aggregated = send(socket, Doc.of("aggregate", "c", "pipeline",
                                                  List.of(Doc.of("$match", Doc.of("s", "\u0410")), Doc.of("$sort", Doc.of("_id", 1))), "cursor", Doc.of(),
                                                  "collation", STRENGTH_2));
            assertEquals(2, ((List<?>) ((Map<String, Object>) aggregated.get("cursor")).get("firstBatch")).size());

            Map<String, Object> updated = send(socket, Doc.of("update", "c", "updates", List.of(
                                                   Doc.of("q", Doc.of("s", "\u0430"), "u", Doc.of("$set", Doc.of("hit", true)), "multi", true, "collation", STRENGTH_2))));
            assertEquals(2, ((Number) updated.get("n")).intValue());
            assertEquals(List.of(1, 2), ids(socket, Doc.of("hit", true)));

            Map<String, Object> modified = send(socket, Doc.of("findAndModify", "c", "query", Doc.of("s", "SS"), "update", Doc.of("$set", Doc.of("fam", true)),
                                                "new", true, "collation", STRENGTH_2));
            assertEquals(3, ((Map<String, Object>) modified.get("value")).get("_id"));
            Map<String, Object> removed = send(socket, Doc.of("findAndModify", "c", "query", Doc.of("s", "\u0410"), "sort", Doc.of("_id", -1), "remove", true,
                                               "collation", STRENGTH_2));
            assertEquals(2, ((Map<String, Object>) removed.get("value")).get("_id"));

            fill(socket);
            Map<String, Object> deleted = send(socket, Doc.of("delete", "c", "deletes",
                                               List.of(Doc.of("q", Doc.of("s", "ss"), "limit", 0, "collation", STRENGTH_2))));
            assertEquals(1, ((Number) deleted.get("n")).intValue());
            assertEquals(List.of(1, 2, 4), ids(socket, Doc.of()));

            stagesAndOperators(socket);
        } finally {
            srv.shutdown();
        }
    }
}
