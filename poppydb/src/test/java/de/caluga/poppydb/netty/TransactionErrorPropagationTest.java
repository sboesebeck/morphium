package de.caluga.poppydb.netty;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * commitTransaction/abortTransaction answered ok:1 unconditionally - a commit that threw was
 * only logged, the client believed its transaction was committed. Failures must surface as a
 * mongo-shaped error response.
 */
public class TransactionErrorPropagationTest {

    private InMemoryDriver drv;
    private MongoCommandHandler handler;
    private EmbeddedChannel channel;
    private final Map<String, Object> session = Doc.of("id", java.util.UUID.randomUUID());

    private Map<String, Object> command(String name) {
        return Doc.of(name, 1, "lsid", session, "txnNumber", 1L, "autocommit", false);
    }

    /** a transaction with an open update of document 1, started over the wire */
    private void startUpdate() throws Exception {
        drv.insert("db", "c", new ArrayList<>(List.of(Doc.of("_id", 1, "a", 1))), null);
        OpMsg msg = new OpMsg();
        msg.setMessageId(1);
        Map<String, Object> update = command("update");
        update.put("update", "c");
        update.put("updates", new ArrayList<>(List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("a", 2))))));
        update.put("$db", "db");
        update.put("startTransaction", true);
        msg.setFirstDoc(update);
        channel.writeInbound(msg);
    }

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        handler = new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017",
                0, () -> null);
        channel = new EmbeddedChannel(handler);
    }

    @AfterEach
    public void tearDown() {
        channel.finishAndReleaseAll();
        if (drv != null) {
            drv.close();
        }
    }

    @Test
    public void commitFailureIsReportedToTheClient() throws Exception {
        startUpdate();
        // a write of somebody else to a document of the transaction makes the commit fail
        drv.update("db", "c", Doc.of("_id", 1), null, Doc.of("$set", Doc.of("a", 3)), false, false, null, null);

        Map<String, Object> answer = handler.handleCommitTransaction(command("commitTransaction"));

        assertEquals(0.0, ((Number) answer.get("ok")).doubleValue(),
            "a commit that threw must not be acknowledged with ok:1");
        assertNotNull(answer.get("errmsg"), "the client needs the failure reason");
        assertEquals(112, answer.get("code"), "mongo-shaped errors carry a code");
    }

    @Test
    public void successfulCommitStillAnswersOk() throws Exception {
        startUpdate();

        Map<String, Object> answer = handler.handleCommitTransaction(command("commitTransaction"));

        assertEquals(1.0, ((Number) answer.get("ok")).doubleValue());
    }

    @Test
    public void commitWithoutTransactionIsNotAcknowledged() {
        Map<String, Object> answer = handler.handleCommitTransaction(command("commitTransaction"));
        assertEquals(251, answer.get("code"), "an ok here claimed a commit that never happened (#602)");
    }

    @Test
    public void abortWithoutTransactionIsNotAcknowledged() {
        Map<String, Object> answer = handler.handleAbortTransaction(command("abortTransaction"));
        assertEquals(251, answer.get("code"));
    }
}
