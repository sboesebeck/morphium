package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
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
import de.caluga.poppydb.WriteConcernWaitStats;
import de.caluga.poppydb.election.ElectionConfig;
import de.caluga.poppydb.election.ElectionManager;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * #597: a w&gt;1 write around a change of the primary must never be answered as a plain success
 * without a confirmation. The role and the coordinator are switched from inside the apply of the
 * write, so the order of the events is fixed by the test and not by timing.
 */
public class WriteConcernLeadershipWindowTest {

    private static final List<String> SET = List.of("localhost:27017", "localhost:27018", "localhost:27019");

    private final AtomicBoolean leader = new AtomicBoolean(true);
    private final AtomicReference<ReplicationCoordinator> coordinator = new AtomicReference<>();
    /** Runs while the write is being applied. */
    private Runnable duringApply = () -> { };
    private InMemoryDriver drv;
    private EmbeddedChannel ch;
    private MongoCommandHandler handler;
    private final AtomicInteger msgId = new AtomicInteger(1);

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver() {
            @Override
            public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objs,
                    Map<String, Object> wc, boolean ordered) throws MorphiumDriverException {
                duringApply.run();
                return super.insert(db, collection, objs, wc, ordered);
            }

            @Override
            public int runCommand(GenericCommand cmd) {
                duringApply.run();
                return super.runCommand(cmd);
            }
        };
        drv.connect();
        drv.setServerMode(true);
    }

    @AfterEach
    public void tearDown() {
        if (ch != null) {
            ch.finishAndReleaseAll();
        }
        ReplicationCoordinator current = coordinator.get();
        if (current != null) {
            current.close();
        }
        drv.close();
    }

    private void handler(String rsName, List<String> hosts) {
        ElectionManager election = new ElectionManager("localhost:27017", hosts, new ElectionConfig()) {
            @Override
            public boolean isLeader() {
                return leader.get();
            }
        };
        handler = new MongoCommandHandler(drv, null, null, null, msgId, "localhost", 27017,
                rsName, hosts, true, "localhost:27017", 0, coordinator::get, election);
        ch = new EmbeddedChannel(handler);
    }

    /** Sends one command; the answer has to be there at once, without any wait. */
    private Map<String, Object> send(Map<String, Object> cmd) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        ch.runPendingTasks();
        OpMsg reply = ch.readOutbound();
        assertNotNull(reply, "the write must be answered at once");
        return reply.getFirstDoc();
    }

    private static Map<String, Object> insert(Object w) {
        return Doc.of("insert", "docs", "$db", "gh597", "documents", List.of(Doc.of("v", 1)),
                "writeConcern", Doc.of("w", w, "wtimeout", 60_000));
    }

    @SuppressWarnings("unchecked")
    private static void assertSteppedDown(Map<String, Object> reply) {
        assertEquals(1.0, ((Number) reply.get("ok")).doubleValue(), "the write was executed: " + reply);
        Map<String, Object> wce = (Map<String, Object>) reply.get("writeConcernError");
        assertNotNull(wce, "no plain success without a confirmation: " + reply);
        assertEquals(189, ((Number) wce.get("code")).intValue(), "reply: " + reply);
    }

    @Test
    @Timeout(30)
    public void leaderWithoutCoordinatorDoesNotConfirm() {
        handler("rs0", SET);
        WriteConcernWaitStats stats = new WriteConcernWaitStats();
        handler.setWriteConcernWaitStats(stats);

        assertSteppedDown(send(insert("majority")));
        assertEquals(1L, stats.snapshot(0, 0).get("steppedDown"), "counted like an ended wait");
    }

    @Test
    @Timeout(30)
    public void stepDownBetweenApplyAndAnswerDoesNotConfirm() {
        coordinator.set(new ReplicationCoordinator(3));
        handler("rs0", SET);
        duringApply = () -> leader.set(false);

        assertSteppedDown(send(insert(2)));
    }

    @Test
    @Timeout(30)
    public void anotherCoordinatorThanAtApplyDoesNotConfirmOnTheFastPath() {
        coordinator.set(new ReplicationCoordinator(3));
        handler("rs0", SET);
        duringApply = () -> coordinator.getAndSet(new ReplicationCoordinator(3)).close();

        assertSteppedDown(send(insert(2)));
    }

    @Test
    @Timeout(30)
    public void anotherCoordinatorThanAtApplyDoesNotConfirmOnTheGenericPath() {
        coordinator.set(new ReplicationCoordinator(3));
        handler("rs0", SET);
        duringApply = () -> coordinator.getAndSet(new ReplicationCoordinator(3)).close();

        assertSteppedDown(send(Doc.of("create", "other", "$db", "gh597",
                "writeConcern", Doc.of("w", 2, "wtimeout", 60_000))));
    }

    @Test
    @Timeout(30)
    public void standaloneAndOneMemberSetNeitherWaitNorFail() {
        for (String rsName : List.of("", "rs0")) {
            handler(rsName, List.of("localhost:27017"));

            for (Object w : List.of("majority", 2)) {
                Map<String, Object> reply = send(insert(w));
                assertEquals(1.0, ((Number) reply.get("ok")).doubleValue(), "reply: " + reply);
                assertNull(reply.get("writeConcernError"), "rsName '" + rsName + "', w " + w + ": " + reply);
            }

            ch.finishAndReleaseAll();
        }
    }

    /** A command that failed wrote nothing, so it gets no write concern error. */
    @Test
    @Timeout(30)
    public void failedCommandGetsNoWriteConcernError() {
        handler("rs0", SET);
        Map<String, Object> answer = Doc.of("ok", 0.0, "code", 26);

        handler.postWrite(null, insert(2), "insert", answer, 1, null);

        assertNull(answer.get("writeConcernError"), "answer: " + answer);
    }
}
