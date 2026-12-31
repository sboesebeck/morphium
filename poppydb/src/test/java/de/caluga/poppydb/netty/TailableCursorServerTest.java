package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.TailSubscriptions;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import io.netty.channel.embedded.EmbeddedChannel;

/** #677: a tailable cursor of the server delivers exactly what was written, and tells its client when it cannot go on */
public class TailableCursorServerTest extends TransactionWireTestBase {

    @BeforeEach
    public void asAServerDoesIt() {
        drv.setServerMode(true);
    }

    private static Map<String, Object> tailFind(Map<String, Object> filter) {
        return Doc.of("find", COLL, "$db", DB, "filter", filter, "tailable", true, "awaitData", true);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cursorOf(Map<String, Object> answer) {
        assertOk(answer);
        return (Map<String, Object>) answer.get("cursor");
    }

    private long open(EmbeddedChannel channel, Map<String, Object> filter) {
        return ((Number) cursorOf(send(channel, tailFind(filter))).get("id")).longValue();
    }

    private long open() {
        return open(one, Doc.of());
    }

    private void write(EmbeddedChannel channel, long cursorId, int batchSize, int maxTimeMs) {
        Map<String, Object> getMore = Doc.of("getMore", cursorId, "collection", COLL, "$db", DB, "maxTimeMS", maxTimeMs);

        if (batchSize > 0) {
            getMore.put("batchSize", batchSize);
        }

        OpMsg msg = new OpMsg();
        msg.setMessageId(requestIds.incrementAndGet());
        msg.setFirstDoc(getMore);
        channel.writeInbound(msg);
    }

    private static Map<String, Object> read(EmbeddedChannel channel) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;

        while (System.currentTimeMillis() < deadline) {
            channel.runPendingTasks();
            OpMsg reply = channel.readOutbound();

            if (reply != null) {
                return reply.getFirstDoc();
            }

            Thread.sleep(5);
        }

        return fail("no answer");
    }

    private Map<String, Object> getMore(long cursorId, int batchSize) throws InterruptedException {
        write(one, cursorId, batchSize, 50);
        return read(one);
    }

    @SuppressWarnings("unchecked")
    private List<Object> ids(Map<String, Object> answer, String batch) {
        return ((List<Map<String, Object>>) cursorOf(answer).get(batch)).stream().map(d -> d.get("_id")).toList();
    }

    private List<Object> next(long cursorId) throws InterruptedException {
        return ids(getMore(cursorId, 0), "nextBatch");
    }

    private Map<String, Object> run(Map<String, Object> command) {
        command.putIfAbsent("$db", DB);
        return send(two, command);
    }

    private void insert(Object... ids) {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (Object id : ids) {
            docs.add(Doc.of("_id", id));
        }

        run(Doc.of("insert", COLL, "documents", docs, "ordered", false));
    }

    private void insertMany(int count) {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < count; i++) {
            docs.add(Doc.of("_id", i));
        }

        assertOk(run(Doc.of("insert", COLL, "documents", docs)));
    }

    private int subscriptions() {
        return TailSubscriptions.count(drv, DB, COLL);
    }

    private static void assertEnded(int code, String codeName, Map<String, Object> answer) {
        assertError(code, null, answer);
        assertEquals(codeName, answer.get("codeName"), () -> String.valueOf(answer));
        assertNull(answer.get("cursor"));
    }

    // T2

    @Test
    public void aRefusedDocumentIsNotDelivered() throws Exception {
        long id = open();
        insert("base");
        assertEquals(List.of(), next(id), "a refused single insert");
        insert("a", "base", "b");
        assertEquals(List.of("a", "b"), next(id), "a refused document in the middle of an unordered insert");
    }

    // T3

    @Test
    public void documentsWrittenByOtherCommandsAreDelivered() throws Exception {
        drv.insert(DB, "source", new ArrayList<>(List.of(Doc.of("_id", "merged"))), null);
        long id = open();
        assertOk(run(Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of("_id", "upserted"), "u", Doc.of("$set", Doc.of("v", 1)), "upsert", true)))));
        assertOk(run(Doc.of("findAndModify", COLL, "query", Doc.of("_id", "modified"), "update", Doc.of("$set", Doc.of("v", 1)), "upsert", true)));
        assertOk(run(Doc.of("bulkWrite", 1, "ops", List.of(Doc.of("insert", 0, "document", Doc.of("_id", "bulk"))),
                                "nsInfo", List.of(Doc.of("ns", DB + "." + COLL)), "$db", "admin")));
        assertOk(run(Doc.of("aggregate", "source", "pipeline", List.of(Doc.of("$merge", Doc.of("into", COLL))), "cursor", Doc.of())));
        assertOk(run(Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of("_id", "base"), "u", Doc.of("$set", Doc.of("v", 2)))))));
        assertEquals(List.of("upserted", "modified", "bulk", "merged"), next(id));
        assertEquals(List.of(), next(id), "each of them once");
    }

    // T4: tailable cursors and inserts into capped collections are refused inside a transaction, so the cursor is opened outside, on a plain one

    @Test
    public void aTransactionIsDeliveredWithItsCommit() throws Exception {
        long id = open();
        UUID session = UUID.randomUUID();
        assertOk(send(two, inTxn(insert("t1"), session, 1, true)));
        assertOk(send(two, inTxn(insert("t2"), session, 1, false)));
        assertEquals(List.of(), next(id), "nothing before the commit");
        assertOk(send(two, commit(session, 1)));
        assertEquals(List.of("t1", "t2"), next(id));
        assertOk(send(two, inTxn(insert("t3"), session, 2, true)));
        assertOk(send(two, abort(session, 2)));
        assertEquals(List.of(), next(id), "nothing of an aborted transaction");
    }

    // T6: every end of a cursor ends its subscription

    @Test
    public void killCursorsEndsTheSubscription() {
        long id = open();
        assertEquals(1, subscriptions());
        assertOk(send(one, Doc.of("killCursors", COLL, "cursors", List.of(id), "$db", DB)));
        assertEquals(0, subscriptions());
    }

    @Test
    public void aDisconnectEndsTheSubscription() throws Exception {
        open();
        assertEquals(1, subscriptions());
        one.close().sync();
        assertEquals(0, subscriptions());
    }

    @Test
    public void theShutdownEndsTheSubscriptionAndTellsAWaitingReader() throws Exception {
        long id = open();
        write(one, id, 0, 60_000);
        long start = System.nanoTime();
        cursors.shutdown();
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(millis < 2000, "the timeout of the getMore held up the shutdown for " + millis + " ms");
        assertEnded(11600, "InterruptedAtShutdown", read(one));
        assertEquals(0, subscriptions());
    }

    @Test
    public void aFindThatFailsLeavesNoSubscription() {
        Map<String, Object> answer = send(one, tailFind(Doc.of("v", Doc.of("$noSuchOperator", 1))));
        assertEquals(0.0, ((Number) answer.get("ok")).doubleValue(), () -> String.valueOf(answer));
        assertEquals(0, subscriptions());
        assertEquals(0, cursors.getStats().get("tailableCursors"));
    }

    @Test
    public void aFilterThatFailsOnALaterDocumentEndsTheCursor() throws Exception {
        // the conversion fails for a value that is no number, and there is none when the cursor is opened
        Map<String, Object> filter = Doc.of("$expr", Doc.of("$gt", List.of(Doc.of("$toInt", "$d"), 0)));
        drv.delete(DB, COLL, Doc.of("_id", "base"), null, true, null, null);
        long id = open(one, filter);
        write(one, id, 0, 60_000);
        assertOk(run(Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", "text", "d", "nan")))));
        assertEnded(175, "QueryPlanKilled", read(one));
        assertEnded(175, "QueryPlanKilled", getMore(id, 0));
        assertEquals(0, subscriptions());
    }

    // T7

    @Test
    public void anOverflowEndsTheCursorWithAnError() throws Exception {
        long id = open();
        insertMany(10_001);
        assertEnded(136, "CappedPositionLost", getMore(id, 0));
        assertEquals(0, subscriptions());
    }

    @Test
    public void aWaitingGetMoreOfAKilledCursorGetsAnError() throws Exception {
        long id = open();
        write(one, id, 0, 60_000);
        assertOk(send(two, Doc.of("killCursors", COLL, "cursors", List.of(id), "$db", DB)));
        assertEnded(237, "CursorKilled", read(one));
    }

    // T8

    @Test
    public void aBatchRespectsTheBatchSizeOfTheGetMore() throws Exception {
        long id = open();
        insert(1, 2, 3, 4, 5);
        assertEquals(List.of(1, 2), ids(getMore(id, 2), "nextBatch"));
        assertEquals(List.of(3, 4), ids(getMore(id, 2), "nextBatch"));
        assertEquals(List.of(5), ids(getMore(id, 2), "nextBatch"));
    }

    @Test
    public void aBatchWithoutBatchSizeHasAtMost100Documents() throws Exception {
        long id = open();
        insertMany(150);
        assertEquals(100, next(id).size());
        assertEquals(50, next(id).size());
    }

    @Test
    public void aBatchIsCappedByItsBytes() throws Exception {
        drv.setMaxBsonObjectSize(1000);
        long id = open();

        for (int i = 1; i <= 5; i++) {
            assertOk(run(Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", i, "text", "x".repeat(400))))));
        }

        assertEquals(List.of(1, 2), next(id));
        assertEquals(List.of(3, 4), next(id));
        assertEquals(List.of(5), next(id));
    }

    // T9

    @Test
    public void openingAndKillingWhileAWriterRunsLeavesNothing() throws Exception {
        AtomicBoolean stop = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                for (int i = 0; !stop.get(); i++) {
                    drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", "w" + i))), null);

                    if (i % 200 == 199) {
                        drv.delete(DB, COLL, Doc.of(), null, true, null, null);
                    }
                }
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        writer.start();

        try {
            for (int i = 0; i < 200; i++) {
                long id = open();
                assertOk(send(one, Doc.of("killCursors", COLL, "cursors", List.of(id), "$db", DB)));
            }
        } finally {
            stop.set(true);
            writer.join(10_000);
        }

        assertNull(failure.get());
        assertEquals(0, subscriptions());
        assertEquals(0, cursors.getStats().get("tailableCursors"));
    }

    // T10

    @Test
    public void aResyncEndsTheCursorWithAnError() throws Exception {
        long id = open();
        write(one, id, 0, 60_000);
        cursors.failAllUnservable("ChangeStreamHistoryLost: re-syncing");
        assertEnded(175, "QueryPlanKilled", read(one));
        assertEnded(175, "QueryPlanKilled", getMore(id, 0));
        assertEquals(0, subscriptions());
        assertTrue(cursors.getStats().get("tailableCursors").equals(0));
    }
}
