package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import io.netty.channel.embedded.EmbeddedChannel;

/** #602: the answers of the transaction commands, over two connections of one client. The codes are those of mongod 9.0. */
public class TransactionProtocolTest extends TransactionWireTestBase {

    @Test
    public void statementsAndCommitOverDifferentConnections() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        assertOk(send(two, inTxn(insert("b"), s, 1, false)));
        assertEquals(0, stored("a"), "visible before the commit");
        assertOk(send(two, commit(s, 1)));
        assertEquals(1, stored("a"));
        assertEquals(1, stored("b"));
        assertOk(send(one, commit(s, 1)));
    }

    @Test
    public void aClosedConnectionKeepsTheTransaction() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        one.close();
        assertOk(send(two, commit(s, 1)));
        assertEquals(1, stored("a"));
    }

    @Test
    public void abortAndWhatFollowsIt() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        assertOk(send(two, abort(s, 1)));
        assertEquals(0, stored("a"));
        assertError(251, TRANSIENT, send(one, commit(s, 1)));
        assertError(251, TRANSIENT, send(one, abort(s, 1)));
        assertError(251, TRANSIENT, send(one, inTxn(insert("b"), s, 1, false)));
        assertEquals(0, stored("b"), "a statement of an aborted transaction was executed");
    }

    @Test
    public void afterTheCommit() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        assertOk(send(one, commit(s, 1)));
        assertError(256, null, send(one, inTxn(insert("b"), s, 1, false)));
        assertError(256, null, send(one, abort(s, 1)));
        assertEquals(0, stored("b"));
        assertError(225, null, send(one, inTxn(insert("b"), s, 0, true)));
        assertOk(send(one, inTxn(insert("c"), s, 2, true)));
        assertOk(send(one, commit(s, 2)));
    }

    @Test
    public void unknownTransactions() throws Exception {
        UUID s = UUID.randomUUID();
        // a commit may have happened before a restart: never "transient", the client would run it a second time
        assertError(251, UNKNOWN, send(one, commit(s, 1)));
        assertError(251, TRANSIENT, send(one, abort(s, 1)));
        assertError(251, TRANSIENT, send(one, inTxn(insert("a"), s, 1, false)));
        assertEquals(0, stored("a"), "a statement of an unknown transaction was executed outside of any transaction");
    }

    @Test
    public void startWhileOpen() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 5, true)));
        assertError(117, null, send(one, inTxn(insert("b"), s, 5, true)));
        assertError(225, null, send(one, inTxn(insert("b"), s, 4, true)));
        assertOk(send(one, inTxn(insert("c"), s, 6, true)));
        assertError(251, UNKNOWN, send(one, commit(s, 5)));
        assertOk(send(one, commit(s, 6)));
        assertEquals(0, stored("a"), "the older transaction was not aborted");
        assertEquals(1, stored("c"));
    }

    @Test
    public void emptyCommit() {
        UUID s = UUID.randomUUID();
        Map<String, Object> command = commit(s, 1);
        command.put("startTransaction", true);
        assertOk(send(one, command));
        assertOk(send(one, commit(s, 1)));
    }

    @Test
    public void writeErrorAborts() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        Map<String, Object> duplicate = send(one, inTxn(insert("base"), s, 1, false));
        assertTrue(duplicate.get("writeErrors") != null, () -> String.valueOf(duplicate));
        assertError(251, TRANSIENT, send(one, commit(s, 1)));
        assertEquals(0, stored("a"));
    }

    @Test
    public void refusedCommandsKeepTheTransaction() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        assertError(263, null, send(one, inTxn(Doc.of("count", COLL), s, 1, false)));
        assertError(263, null, send(one, inTxn(Doc.of("listCollections", 1), s, 1, false)));
        assertError(263, null, send(one, inTxn(Doc.of("listIndexes", COLL), s, 1, false)));
        assertError(263, null, send(one, inTxn(Doc.of("drop", COLL), s, 1, false)));
        assertOk(send(one, commit(s, 1)));
        assertEquals(1, stored("a"));
    }

    @Test
    public void conflictingCommitAnswersWriteConflict() throws Exception {
        UUID s = UUID.randomUUID();
        Map<String, Object> update = Doc.of("update", COLL, "updates",
                new ArrayList<>(List.of(Doc.of("q", Doc.of("_id", "base"), "u", Doc.of("$set", Doc.of("v", 1))))));
        assertOk(send(one, inTxn(update, s, 1, true)));
        drv.update(DB, COLL, Doc.of("_id", "base"), null, Doc.of("$set", Doc.of("v", 2)), false, false, null, null);
        assertError(112, TRANSIENT, send(one, commit(s, 1)));
        assertEquals(2, drv.find(DB, COLL, Doc.of("_id", "base"), null, null, 0, 0).get(0).get("v"));
    }

    /** getMore carries the fields of the transaction, the cursor holds what the transaction saw when it opened it */
    @Test
    public void cursorOfATransactionStaysOnItsSnapshot() throws Exception {
        for (int i = 0; i < 5; i++) {
            drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", i, "v", 0))), null);
        }

        UUID s = UUID.randomUUID();
        Map<String, Object> first = send(one, inTxn(Doc.of("find", COLL, "batchSize", 2), s, 1, true));
        assertOk(first);
        @SuppressWarnings("unchecked")
        Map<String, Object> cursor = (Map<String, Object>) first.get("cursor");
        drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", "later", "v", 0))), null);
        int seen = ((List<?>) cursor.get("firstBatch")).size();
        long id = ((Number) cursor.get("id")).longValue();

        while (id != 0) {
            Map<String, Object> more = send(one, inTxn(Doc.of("getMore", id, "collection", COLL, "batchSize", 2), s, 1, false));
            assertOk(more);
            @SuppressWarnings("unchecked")
            Map<String, Object> next = (Map<String, Object>) more.get("cursor");
            seen += ((List<?>) next.get("nextBatch")).size();
            id = ((Number) next.get("id")).longValue();
        }

        assertEquals(6, seen);
        assertOk(send(one, commit(s, 1)));
    }

    @Test
    public void killSessionsAbortsEndSessionsDoesNot() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        assertOk(send(two, Doc.of("endSessions", new ArrayList<>(List.of(Doc.of("id", s))), "$db", "admin")));
        assertOk(send(one, inTxn(insert("b"), s, 1, false)));
        assertOk(send(two, Doc.of("killSessions", new ArrayList<>(List.of(Doc.of("id", s))), "$db", "admin")));
        assertError(251, TRANSIENT, send(one, commit(s, 1)));
        assertEquals(0, stored("a"));
    }

    @Test
    public void aSecondaryExecutesNothing() throws Exception {
        MongoCommandHandler secondary = handler(false);
        share(secondary);
        EmbeddedChannel toSecondary = channel(secondary);
        UUID s = UUID.randomUUID();
        assertError(10107, TRANSIENT, send(toSecondary, inTxn(insert("a"), s, 1, true)));
        assertOk(send(one, inTxn(insert("b"), s, 2, true)));
        // whether a commit has happened elsewhere this node cannot tell
        assertError(10107, UNKNOWN, send(toSecondary, commit(s, 2)));
        assertEquals(0, stored("a"));
        assertEquals(0, stored("b"));
    }

    @Test
    public void aRepeatedCommitAfterAStepDownNeverAsksToRunTheTransactionAgain() throws Exception {
        MongoCommandHandler secondary = handler(false);
        share(secondary);
        EmbeddedChannel steppedDown = channel(secondary);
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        assertOk(send(one, commit(s, 1)));
        // the reply was lost, the node stepped down, the client repeats the commit
        assertError(10107, UNKNOWN, send(steppedDown, commit(s, 1)));
        assertEquals(1, stored("a"));
    }

    @Test
    public void aCommitOnASteppedDownNodeAnswersARecordedAbort() throws Exception {
        MongoCommandHandler secondary = handler(false);
        share(secondary);
        EmbeddedChannel steppedDown = channel(secondary);
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        handler.transactionRegistry().abortAll();
        assertError(251, TRANSIENT, send(steppedDown, commit(s, 1)));
        assertEquals(0, stored("a"));
    }

    @Test
    public void aSessionIdSentAsPlainBinaryIsTheSameSessionEveryTime() throws Exception {
        byte[] id = new byte[16];
        id[3] = 7;
        Map<String, Object> first = inTxn(insert("a"), UUID.randomUUID(), 1, true);
        first.put("lsid", Doc.of("id", id.clone()));
        assertOk(send(one, first));
        Map<String, Object> commit = commit(UUID.randomUUID(), 1);
        commit.put("lsid", Doc.of("id", id.clone()));
        assertOk(send(two, commit));
        assertEquals(1, stored("a"));
    }

    @Test
    public void startingATransactionRespectsTheMemoryWatermark() throws Exception {
        drv.setMemoryWatermarks(1, 1);
        // any JVM with a small heap is above one percent; make sure of it for a large one
        byte[] ballast = new byte[(int) Math.min(Runtime.getRuntime().maxMemory() / 50, Integer.MAX_VALUE - 8)];
        System.gc();
        assertError(146, TRANSIENT, send(one, inTxn(insert("a"), UUID.randomUUID(), 1, true)));
        assertEquals(0, handler.transactionRegistry().openTransactions());
        assertEquals(1, ballast[0] + 1);
    }

    @Test
    public void anErrorDuringTheCommitEndsTheTransaction() throws Exception {
        UUID s = UUID.randomUUID();
        assertOk(send(one, inTxn(insert("a"), s, 1, true)));
        TransactionRegistry registry = handler.transactionRegistry();
        TransactionRegistry.Key key = new TransactionRegistry.Key(s.toString(), null);
        Map<String, Object> answer = registry.commit(key, 1, false, () -> {
            throw new StackOverflowError("test");
        }, null);
        assertError(8, UNKNOWN, answer);
        assertEquals(0, registry.openTransactions());
        assertError(8, UNKNOWN, send(one, commit(s, 1)));
    }

    @Test
    public void anErrorInAStatementAbortsTheTransaction() throws Exception {
        drv.close();
        drv = new InMemoryDriver() {
            @Override
            public Map<String, Object> delete(String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                    boolean multiple, Map<String, Object> collation, WriteConcern wc) throws MorphiumDriverException {
                throw new StackOverflowError("test");
            }
        };
        drv.connect();
        handler = handler(true);
        EmbeddedChannel channel = channel(handler);
        UUID s = UUID.randomUUID();
        assertOk(send(channel, inTxn(insert("a"), s, 1, true)));
        Map<String, Object> delete = Doc.of("delete", COLL, "deletes", new ArrayList<>(List.of(Doc.of("q", Doc.of("_id", "a"), "limit", 1))));

        try {
            send(channel, inTxn(delete, s, 1, false));
        } catch (Throwable expected) {
            // without a reply: the channel reports the error
        }

        // half a statement must never be committed
        assertError(251, TRANSIENT, send(channel, commit(s, 1)));
        assertEquals(0, stored("a"));
    }

    @Test
    public void aStatementMayNotCarryAWriteConcern() throws Exception {
        UUID s = UUID.randomUUID();
        Map<String, Object> first = inTxn(insert("a"), s, 1, true);
        first.put("writeConcern", Doc.of("w", 1));
        assertError(72, null, send(one, first));
        assertEquals(0, handler.transactionRegistry().openTransactions());
        assertOk(send(one, inTxn(insert("b"), s, 2, true)));
        Map<String, Object> later = inTxn(insert("c"), s, 2, false);
        later.put("writeConcern", Doc.of("w", "majority"));
        assertError(72, null, send(one, later));
        assertOk(send(one, commit(s, 2)));
        assertEquals(1, stored("b"));
        assertEquals(0, stored("c"));
    }
}
