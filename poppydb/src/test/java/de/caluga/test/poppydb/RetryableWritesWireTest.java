package de.caluga.test.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.TestPorts;

/**
 * #568: a write that carries a session and a transaction number is executed once, however often it is sent. The repetition gets the reply of the first
 * execution - also on another connection, which is what a client does that lost the reply of the first one. Raw OP_MSG, like a driver with retryable writes
 * sends it.
 */
@Tag("server")
public class RetryableWritesWireTest {
    private static final AtomicInteger MSG_ID = new AtomicInteger(1);
    private static final String DB = "retrydb";
    private static final String COLL = "counters";

    private PoppyDB server;
    private int port;

    @BeforeEach
    public void start() throws Exception {
        port = TestPorts.next();
        server = new PoppyDB(port, "127.0.0.1", 1000, 10);
        server.start();
    }

    @AfterEach
    public void stop() {
        if (server != null && server.isRunning()) {
            server.shutdown();
        }
    }

    private Map<String, Object> command(Map<String, Object> cmd) throws Exception {
        // a new connection for each command: the repetition of a lost reply arrives on another one
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
            sock.setSoTimeout(15000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(MSG_ID.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            return ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
        }
    }

    private static Map<String, Object> session(UUID id) {
        return Doc.of("id", id);
    }

    private Object counter(int id) throws Exception {
        Map<String, Object> reply = command(Doc.of("find", COLL, "filter", Doc.of("_id", id), "$db", DB));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> batch = (List<Map<String, Object>>) ((Map<String, Object>) reply.get("cursor")).get("firstBatch");
        return batch.isEmpty() ? null : batch.get(0).get("n");
    }

    private Map<String, Object> inc(UUID lsid, Long txn, boolean multi) throws Exception {
        Map<String, Object> cmd = Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$inc", Doc.of("n", 1)), "upsert", true, "multi", multi)), "$db", DB);

        if (lsid != null) {
            cmd.put("lsid", session(lsid));
        }

        if (txn != null) {
            cmd.put("txnNumber", txn);
        }

        return command(cmd);
    }

    private static int n(Map<String, Object> reply) {
        return ((Number) reply.get("n")).intValue();
    }

    @Test
    public void aRepeatedIncrementCountsOnce() throws Exception {
        UUID lsid = UUID.randomUUID();
        Map<String, Object> first = inc(lsid, 1L, false);
        Map<String, Object> again = inc(lsid, 1L, false);
        assertEquals(1.0, ((Number) again.get("ok")).doubleValue());
        assertEquals(n(first), n(again), "the repetition answers what the first execution answered");
        assertEquals(first.get("upserted"), again.get("upserted"));
        assertEquals(1, ((Number) counter(1)).intValue(), "applied once");
    }

    @Test
    public void aNewTransactionNumberIsANewWrite() throws Exception {
        UUID lsid = UUID.randomUUID();
        inc(lsid, 1L, false);
        inc(lsid, 2L, false);
        inc(lsid, 2L, false);
        assertEquals(2, ((Number) counter(1)).intValue());
    }

    @Test
    public void aRepeatedInsertIsNotADuplicateKeyError() throws Exception {
        UUID lsid = UUID.randomUUID();
        Map<String, Object> cmd = Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 7, "n", 1)), "lsid", session(lsid), "txnNumber", 1L, "$db", DB);
        Map<String, Object> first = command(cmd);
        Map<String, Object> again = command(Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 7, "n", 1)), "lsid", session(lsid), "txnNumber", 1L, "$db", DB));
        assertEquals(1, n(first));
        assertEquals(1, n(again));
        assertNull(again.get("writeErrors"), "a normal reply, not E11000: " + again);
    }

    @Test
    public void aRepeatedFindAndModifyReturnsTheSameValueAndChangesOnce() throws Exception {
        UUID lsid = UUID.randomUUID();
        command(Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 3, "n", 10)), "$db", DB));
        Map<String, Object> first = command(findAndModify(lsid, 1L));
        Map<String, Object> again = command(findAndModify(lsid, 1L));
        assertEquals(first.get("value"), again.get("value"));
        assertEquals(11, ((Number) counter(3)).intValue());
    }

    private static Map<String, Object> findAndModify(UUID lsid, long txn) {
        Map<String, Object> cmd = Doc.of("findAndModify", COLL, "query", Doc.of("_id", 3), "update", Doc.of("$inc", Doc.of("n", 1)), "new", true, "$db", DB);
        cmd.put("lsid", session(lsid));
        cmd.put("txnNumber", txn);
        return cmd;
    }

    @Test
    public void anOlderTransactionNumberIsRefused() throws Exception {
        UUID lsid = UUID.randomUUID();
        inc(lsid, 5L, false);
        Map<String, Object> old = inc(lsid, 4L, false);
        assertEquals(0.0, ((Number) old.get("ok")).doubleValue());
        assertEquals(225, ((Number) old.get("code")).intValue());
        assertEquals(1, ((Number) counter(1)).intValue());
    }

    @Test
    public void otherSessionsAndWritesWithoutASessionAreNotDeduplicated() throws Exception {
        inc(UUID.randomUUID(), 1L, false);
        inc(UUID.randomUUID(), 1L, false);
        inc(null, null, false);
        inc(null, null, false);
        assertEquals(4, ((Number) counter(1)).intValue());
    }

    @Test
    public void aMultiUpdateIsNeverRetryable() throws Exception {
        UUID lsid = UUID.randomUUID();
        inc(lsid, 1L, true);
        inc(lsid, 1L, true);
        assertEquals(2, ((Number) counter(1)).intValue(), "mongod does not retry multi updates, so there is nothing to deduplicate");
    }

    @Test
    public void helloSaysThatRetryableWritesNeedThePrimary() throws Exception {
        @SuppressWarnings("unchecked")
        Map<String, Object> caps = (Map<String, Object>) command(Doc.of("hello", 1, "$db", "admin")).get("poppyCapabilities");
        assertEquals("primary-only", caps.get("retryableWrites"));
    }
}
