package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * #602: transactions over the wire. Two channels are two connections of a client; they share the registry as the channels of a server
 * do. The codes are those of mongod 9.0.
 */
abstract class TransactionWireTestBase {

    static final String DB = "txdb";
    static final String COLL = "c";

    InMemoryDriver drv;
    WatchCursorManager cursors;
    MongoCommandHandler handler;
    final List<EmbeddedChannel> channels = new ArrayList<>();
    final AtomicInteger requestIds = new AtomicInteger(1);
    EmbeddedChannel one;
    EmbeddedChannel two;

    @BeforeEach
    public void setup() throws Exception {
        cursors = new WatchCursorManager();
        drv = new InMemoryDriver();
        drv.connect();
        drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", "base", "v", 0))), null);
        handler = handler(true);
        one = channel(handler);
        MongoCommandHandler second = handler(true);
        share(second);
        two = channel(second);
    }

    /** the second connection shares the transactions of the first one */
    void share(MongoCommandHandler other) {
        other.setTransactionRegistry(handler.transactionRegistry());
    }

    @AfterEach
    public void tearDown() {
        channels.forEach(EmbeddedChannel::finishAndReleaseAll);
        cursors.shutdown();
        drv.close();
    }

    MongoCommandHandler handler(boolean primary) {
        return new MongoCommandHandler(drv, cursors, new FindCursorRegistry(), null, new AtomicInteger(1), "localhost", 17017, "rs0",
                List.of("localhost:17017"), primary, "localhost:17017", 0, () -> null);
    }

    EmbeddedChannel channel(MongoCommandHandler h) {
        EmbeddedChannel c = new EmbeddedChannel(h);
        channels.add(c);
        return c;
    }

    Map<String, Object> send(EmbeddedChannel channel, Map<String, Object> command) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(requestIds.incrementAndGet());
        msg.setFirstDoc(command);
        channel.writeInbound(msg);
        OpMsg reply = channel.readOutbound();
        return reply.getFirstDoc();
    }

    static Map<String, Object> inTxn(Map<String, Object> command, UUID session, long txnNumber, boolean start) {
        command.put("$db", command.containsKey("commitTransaction") || command.containsKey("abortTransaction") ? "admin" : DB);
        command.put("lsid", Doc.of("id", session));
        command.put("txnNumber", txnNumber);
        command.put("autocommit", false);

        if (start) {
            command.put("startTransaction", true);
        }

        return command;
    }

    static Map<String, Object> insert(Object id) {
        return Doc.of("insert", COLL, "documents", new ArrayList<>(List.of(Doc.of("_id", id, "v", 1))));
    }

    static Map<String, Object> commit(UUID session, long txnNumber) {
        return inTxn(Doc.of("commitTransaction", 1), session, txnNumber, false);
    }

    static Map<String, Object> abort(UUID session, long txnNumber) {
        return inTxn(Doc.of("abortTransaction", 1), session, txnNumber, false);
    }

    int stored(Object id) throws Exception {
        return drv.find(DB, COLL, Doc.of("_id", id), null, null, 0, 0).size();
    }

    static void assertOk(Map<String, Object> answer) {
        assertEquals(1.0, ((Number) answer.get("ok")).doubleValue(), () -> String.valueOf(answer));
        assertNull(answer.get("writeErrors"), () -> String.valueOf(answer));
    }

    static void assertError(int code, String label, Map<String, Object> answer) {
        assertEquals(0.0, ((Number) answer.get("ok")).doubleValue(), () -> String.valueOf(answer));
        assertEquals(code, ((Number) answer.get("code")).intValue(), () -> String.valueOf(answer));
        assertEquals(label == null ? null : List.of(label), answer.get("errorLabels"), () -> String.valueOf(answer));
    }

    static final String TRANSIENT = "TransientTransactionError";
    static final String UNKNOWN = "UnknownTransactionCommitResult";
}
