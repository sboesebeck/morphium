package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.ReplicationCoordinator;
import de.caluga.poppydb.messaging.MessagingOptimizer;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * #568: what the handler tells the ledger about a retryable write. A repetition of a write that changed data is never executed again, whatever became of
 * the reply of the first execution.
 */
@Timeout(60)
public class RetryableWriteHandlerTest {
    private static final String DB = "retryh";
    private static final String COLL = "c";
    private static final List<String> SET = List.of("localhost:27017", "localhost:27018", "localhost:27019");

    private final AtomicInteger msgId = new AtomicInteger(1);
    private final AtomicReference<ReplicationCoordinator> coordinator = new AtomicReference<>();
    private final List<EmbeddedChannel> channels = new ArrayList<>();
    private final List<ReplicationCoordinator> coordinators = new ArrayList<>();
    /** thrown by the driver after it has done the write, once */
    private volatile Throwable afterInsert;
    private volatile Throwable afterCommand;
    private volatile RuntimeException fromPostWrite;
    private volatile Error fromLockNotification;
    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver() {
            @Override
            public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objs,
                    Map<String, Object> wc, boolean ordered) throws MorphiumDriverException {
                var ret = super.insert(db, collection, objs, wc, ordered);
                Throwable t = afterInsert;
                afterInsert = null;
                raise(t);
                return ret;
            }

            @Override
            public int runCommand(GenericCommand cmd) {
                int ret = super.runCommand(cmd);
                Throwable t = afterCommand;
                afterCommand = null;

                if (t instanceof RuntimeException r) {
                    throw r;
                }

                return ret;
            }
        };
        drv.connect();
        drv.setServerMode(true);
    }

    private static void raise(Throwable t) throws MorphiumDriverException {
        if (t instanceof MorphiumDriverException m) {
            throw m;
        }

        if (t instanceof RuntimeException r) {
            throw r;
        }

        if (t instanceof Error e) {
            throw e;
        }
    }

    @AfterEach
    public void tearDown() {
        channels.forEach(EmbeddedChannel::finishAndReleaseAll);
        coordinators.forEach(ReplicationCoordinator::close);
        drv.close();
    }

    private ReplicationCoordinator newCoordinator() {
        ReplicationCoordinator c = new ReplicationCoordinator(3, 60_000, null, null, false);
        coordinators.add(c);
        return c;
    }

    /** one connection: a handler of its own, as on the server */
    private EmbeddedChannel connection() {
        MessagingOptimizer optimizer = new MessagingOptimizer(drv) {
            @Override
            public boolean isLockCollection(String db, String collection) {
                Error e = fromLockNotification;
                fromLockNotification = null;

                if (e != null) {
                    throw e;
                }

                return super.isLockCollection(db, collection);
            }
        };
        MongoCommandHandler handler = new MongoCommandHandler(drv, new WatchCursorManager(), new FindCursorRegistry(), optimizer, msgId, "localhost", 27017,
                "rs0", SET, true, "localhost:27017", 0, coordinator::get) {
            @Override
            boolean postWrite(io.netty.channel.ChannelHandlerContext ctx, Map<String, Object> doc, String cmd, Map<String, Object> answer, int requestId,
                    ReplicationCoordinator atApply) {
                RuntimeException e = fromPostWrite;
                fromPostWrite = null;

                if (e != null) {
                    throw e;
                }

                return super.postWrite(ctx, doc, cmd, answer, requestId, atApply);
            }
        };
        EmbeddedChannel ch = new EmbeddedChannel(handler);
        channels.add(ch);
        return ch;
    }

    private void write(EmbeddedChannel ch, Map<String, Object> cmd) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        ch.runPendingTasks();
    }

    private static Map<String, Object> read(EmbeddedChannel ch) {
        ch.runPendingTasks();
        OpMsg reply = ch.readOutbound();
        return reply == null ? null : reply.getFirstDoc();
    }

    private Map<String, Object> send(EmbeddedChannel ch, Map<String, Object> cmd) {
        write(ch, cmd);
        Map<String, Object> reply = read(ch);
        assertNotNull(reply, "no reply to " + cmd.keySet());
        return reply;
    }

    private static Map<String, Object> retryable(Map<String, Object> cmd, UUID lsid) {
        cmd.put("lsid", Doc.of("id", lsid));
        cmd.put("txnNumber", 1L);
        return cmd;
    }

    private static Map<String, Object> insert(UUID lsid) {
        return retryable(Doc.of("insert", COLL, "documents", List.of(Doc.of("v", 1)), "$db", DB), lsid);
    }

    private static Map<String, Object> incCommand(UUID lsid, int id) {
        return retryable(Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of("_id", id), "u", Doc.of("$inc", Doc.of("n", 1)), "upsert", true)),
                "$db", DB), lsid);
    }

    private long count() {
        return drv.count(DB, COLL, Doc.of(), null, null);
    }

    private int counter(int id) throws Exception {
        return ((Number) drv.find(DB, COLL, Doc.of("_id", id), null, null, 0, 0).get(0).get("n")).intValue();
    }

    private static void assertCode(int code, Map<String, Object> reply) {
        assertEquals(0.0, ((Number) reply.get("ok")).doubleValue(), "reply: " + reply);
        assertEquals(code, ((Number) reply.get("code")).intValue(), "reply: " + reply);
    }

    @Test
    public void aBatchRefusedAtALaterStatementIsNotRunAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        send(connection(), Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1, "n", 0)), "$db", DB));
        Map<String, Object> cmd = retryable(Doc.of("update", COLL, "updates", List.of(
                Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$inc", Doc.of("n", 1))),
                Doc.of("q", Doc.of("_id", 1), "u", List.of(Doc.of("$nosuchstage", Doc.of())))), "$db", DB), lsid);
        Map<String, Object> first = send(connection(), cmd);
        assertEquals(0.0, ((Number) first.get("ok")).doubleValue(), "the command fails at the second statement: " + first);
        Map<String, Object> again = send(connection(), cmd);
        assertEquals(1, counter(1), "the first statement was applied once");
        assertEquals(first.get("code"), again.get("code"), "the repetition gets the stored answer");
    }

    @Test
    public void anUnexpectedFailureAfterTheWriteIsNotRunAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        afterInsert = new IllegalStateException("boom");
        send(connection(), insert(lsid));
        assertCode(217, send(connection(), insert(lsid)));
        assertEquals(1, count());
    }

    @Test
    public void anUnexpectedFailureOfTheGenericPathIsNotRunAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        send(connection(), Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1, "n", 0)), "$db", DB));
        Map<String, Object> cmd = retryable(Doc.of("findAndModify", COLL, "query", Doc.of("_id", 1), "update", Doc.of("$inc", Doc.of("n", 1)), "$db", DB), lsid);
        afterCommand = new IllegalStateException("boom");
        send(connection(), cmd);
        assertCode(217, send(connection(), cmd));
        assertEquals(1, counter(1));
    }

    @Test
    public void aCodedFailureAfterTheWriteIsNotRunAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        MorphiumDriverException late = new MorphiumDriverException("over the watermark");
        late.setMongoCode(146);
        afterInsert = late;
        Map<String, Object> first = send(connection(), insert(lsid));
        Map<String, Object> again = send(connection(), insert(lsid));
        assertEquals(1, count(), "the document is there, whatever the reply says");
        assertEquals(first.get("writeErrors"), again.get("writeErrors"));
    }

    @Test
    public void aRefusalThatChangedNothingRunsAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        Map<String, Object> cmd = retryable(Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1)), "$db", DB), lsid);
        send(connection(), Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1)), "$db", DB));
        assertNotNull(send(connection(), cmd).get("writeErrors"));
        send(connection(), Doc.of("delete", COLL, "deletes", List.of(Doc.of("q", Doc.of("_id", 1), "limit", 1)), "$db", DB));
        Map<String, Object> again = send(connection(), cmd);
        assertNull(again.get("writeErrors"), "nothing had been applied, so it runs: " + again);
        assertEquals(1, count());
    }

    @Test
    public void aDeleteWhoseNotificationFailsIsNotRunAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        send(connection(), Doc.of("insert", COLL, "documents", List.of(Doc.of("v", 1), Doc.of("v", 1)), "$db", DB));
        Map<String, Object> cmd = retryable(Doc.of("delete", COLL, "deletes", List.of(Doc.of("q", Doc.of("v", 1), "limit", 1)), "$db", DB), lsid);
        fromLockNotification = new AssertionError("boom");
        EmbeddedChannel first = connection();

        try {
            write(first, cmd);
        } catch (Throwable expected) {
            // the embedded channel rethrows what reached the end of the pipeline
        }

        first.close();
        assertEquals(1.0, ((Number) send(connection(), cmd).get("ok")).doubleValue());
        assertEquals(1, count(), "one of the two documents was deleted, once");
    }

    @Test
    public void aFailureAfterTheWriteWasAppliedDoesNotRunItAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        fromPostWrite = new IllegalStateException("boom");
        send(connection(), incCommand(lsid, 1));
        Map<String, Object> again = send(connection(), incCommand(lsid, 1));
        assertEquals(1.0, ((Number) again.get("ok")).doubleValue(), "reply: " + again);
        assertEquals(1, counter(1));
    }

    @Test
    public void aConnectionLostDuringTheReplicationWaitDoesNotRunTheWriteAgain() throws Exception {
        UUID lsid = UUID.randomUUID();
        coordinator.set(newCoordinator());
        EmbeddedChannel first = connection();
        Map<String, Object> cmd = incCommand(lsid, 1);
        cmd.put("writeConcern", Doc.of("w", 2, "wtimeout", 60_000));
        write(first, cmd);
        assertNull(read(first), "the wait for the secondary is pending");
        first.close();

        cmd.put("writeConcern", Doc.of("w", 1));
        Map<String, Object> again = send(connection(), cmd);
        assertEquals(1, ((Number) again.get("n")).intValue(), "reply: " + again);
        assertNull(again.get("writeConcernError"), "its own write concern counts: " + again);
        assertEquals(1, counter(1));
    }

    @Test
    public void aRepetitionWaitsForItsOwnWriteConcern() throws Exception {
        UUID lsid = UUID.randomUUID();
        coordinator.set(newCoordinator());
        Map<String, Object> cmd = incCommand(lsid, 1);
        send(connection(), cmd);
        cmd.put("writeConcern", Doc.of("w", 2, "wtimeout", 60_000));
        EmbeddedChannel ch = connection();
        write(ch, cmd);
        assertNull(read(ch), "not acknowledged by a secondary yet");
        coordinator.get().reportProgress("localhost:27018", drv.getChangeStreamSequence());
        Map<String, Object> reply = read(ch);
        assertNotNull(reply);
        assertNull(reply.get("writeConcernError"), "reply: " + reply);
        assertEquals(1, counter(1));
    }

    @Test
    public void otherRepliesOfTheConnectionDoNotTouchTheTicket() throws Exception {
        UUID lsid = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        coordinator.set(newCoordinator());
        EmbeddedChannel ch = connection();
        Map<String, Object> cmd = incCommand(lsid, 1);
        cmd.put("writeConcern", Doc.of("w", 2, "wtimeout", 60_000));
        write(ch, cmd);
        send(ch, Doc.of("ping", 1, "$db", "admin"));
        send(ch, incCommand(other, 2));

        cmd.put("writeConcern", Doc.of("w", 1));
        Map<String, Object> again = send(connection(), cmd);
        assertEquals(1, ((Number) again.get("n")).intValue(), "the answer of the write, not of the ping: " + again);
        assertEquals(1, counter(1));
        assertEquals(1, ((Number) send(connection(), incCommand(other, 2)).get("n")).intValue());
        assertEquals(1, counter(2));
    }

    @Test
    public void underAnotherLeadershipTheRepetitionIsRefused() throws Exception {
        UUID lsid = UUID.randomUUID();
        coordinator.set(newCoordinator());
        send(connection(), incCommand(lsid, 1));
        coordinator.set(newCoordinator());
        assertCode(217, send(connection(), incCommand(lsid, 1)));
        assertEquals(1, counter(1), "never executed, never reported as success");
    }

    @Test
    public void aRepetitionThatWaitsTooLongIsAnswered24AndWhatIsBehindItRuns() throws Exception {
        UUID lsid = UUID.randomUUID();
        drv.retryableWriteLedger().begin(lsid + "|", 1L, null);
        EmbeddedChannel ch = connection();
        ((MongoCommandHandler) ch.pipeline().first()).setRetryableWaitMillis(50);
        write(ch, incCommand(lsid, 1));
        write(ch, Doc.of("ping", 1, "$db", "admin"));
        assertNull(read(ch), "both wait");
        assertFalse(ch.config().isAutoRead());
        Thread.sleep(100);
        ch.runScheduledPendingTasks();
        assertCode(24, read(ch));
        assertEquals(1.0, read(ch).get("ok"), "the ping");
        assertTrue(ch.config().isAutoRead());
        assertEquals(0, count(), "never executed");
    }

    @Test
    public void aRepetitionWhoseConnectionIsGoneDoesNotRun() throws Exception {
        UUID lsid = UUID.randomUUID();
        var first = drv.retryableWriteLedger().begin(lsid + "|", 1L, null);
        EmbeddedChannel ch = connection();
        write(ch, incCommand(lsid, 1));
        ch.close();
        drv.retryableWriteLedger().abandon(first.ticket());
        ch.runPendingTasks();
        assertEquals(0, count(), "nobody is there to answer");
    }

    @Test
    public void aRepetitionRunsWhenTheFirstExecutionChangedNothing() throws Exception {
        UUID lsid = UUID.randomUUID();
        var first = drv.retryableWriteLedger().begin(lsid + "|", 1L, null);
        EmbeddedChannel ch = connection();
        write(ch, incCommand(lsid, 1));
        assertNull(read(ch));
        drv.retryableWriteLedger().abandon(first.ticket());
        assertEquals(1, ((Number) read(ch).get("n")).intValue());
        assertTrue(ch.config().isAutoRead());
        assertEquals(1, counter(1));
    }

    @Test
    public void aStepDownDoesNotAnswerAheadOfAWaitingRepetition() throws Exception {
        UUID lsid = UUID.randomUUID();
        var first = drv.retryableWriteLedger().begin(lsid + "|", 1L, null);
        EmbeddedChannel ch = connection();
        write(ch, incCommand(lsid, 1));
        write(ch, Doc.of("ping", 1, "$db", "admin"));
        var answer = MongoCommandHandler.class.getDeclaredMethod("answerParkedWritesNotPrimary", io.netty.channel.Channel.class);
        answer.setAccessible(true);
        answer.invoke(ch.pipeline().first(), ch);
        assertNull(read(ch), "the order of the connection is kept");
        drv.retryableWriteLedger().complete(first.ticket(), Doc.of("ok", 1.0, "n", 1));
        assertEquals(1, ((Number) read(ch).get("n")).intValue());
        assertEquals(1.0, read(ch).get("ok"), "then the ping");
    }
}
