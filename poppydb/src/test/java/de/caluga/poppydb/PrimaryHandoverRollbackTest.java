package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.poppydb.netty.ReplicationFlowControlSettings;

/** #715: what happens to waiting commands when a handover does not end in a step down, and a second handover. */
@Tag("server")
@Timeout(240)
public class PrimaryHandoverRollbackTest extends HandoverTestBase {

    /** holding commands back must not depend on flow control, so it is off in this class */
    @Override
    void beforeStart(Node node) {
        node.setReplicationFlowControlSettings(new ReplicationFlowControlSettings(false, 50, 25, 1_000));
    }

    /** a set whose secondaries hold their reports: every catch-up takes the two seconds until they count as stalled */
    private Node stalledSet(String rsName) throws Exception {
        startSet(rsName, 3);
        nodes.get(1).getReplicationManagerForTest().holdProgressReportsForTest(true);
        nodes.get(2).getReplicationManagerForTest().holdProgressReportsForTest(true);
        assertTrue(ok(command(nodes.get(0).port, insert("before", 1))));
        return nodes.get(0);
    }

    private static Map<String, Object> stepDown() {
        return Doc.of("replSetStepDown", 30, "$db", "admin");
    }

    @Test
    public void aFailedStepDownExecutesTheWaitingWritesInOrder() throws Exception {
        Node first = stalledSet("rsHandoverRollback");
        first.getHandoverForTest().setBeforeStepDownForTest(() -> {
            throw new IllegalStateException("no step down in this test");
        });
        var answer = commandAsync(first.port, stepDown());
        Thread.sleep(500);

        try (Conn c = new Conn(first.port)) {
            // two writes and a read in one go: all wait, and are answered in this order
            c.send(insert("one", 1));
            c.send(Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of("_id", "one"), "u",
                    Doc.of("$set", Doc.of("v", 2)))), "$db", DB));
            c.send(Doc.of("find", COLL, "filter", Doc.of("_id", "one"), "$db", DB));
            Thread.sleep(300);
            assertFalse(ids(first).contains("one"), "nothing is executed during the catch-up");
            assertTrue(ok(c.read()));
            assertEquals(1, ((Number) c.read().get("nModified")).intValue());
            assertTrue(c.read().toString().contains("v=2"));
        }

        assertEquals(189, code(answer.get(30, TimeUnit.SECONDS)));
        assertTrue(first.isPrimary());
        assertTrue(ok(command(first.port, insert("after", 1))));
    }

    @Test
    public void lostLeadershipRefusesTheWaitingWrites() throws Exception {
        Node first = stalledSet("rsHandoverLost");
        first.getHandoverForTest().setBeforeStepDownForTest(() -> first.getElectionManager().stepDown(30, 0, true));
        var answer = commandAsync(first.port, stepDown());
        Thread.sleep(500);

        Map<String, Object> reply = command(first.port, insert("refused", 1));
        assertEquals(10107, code(reply), String.valueOf(reply));
        assertFalse(ok(answer.get(30, TimeUnit.SECONDS)));
        assertFalse(ids(newPrimary(first)).contains("refused"));
    }

    @Test
    public void aSecondStepDownIsRefusedAndCommandsBehindTheFirstKeepTheirOrder() throws Exception {
        Node first = stalledSet("rsHandoverSecond");

        try (Conn c = new Conn(first.port)) {
            c.send(stepDown());
            c.send(Doc.of("ping", 1, "$db", "admin"));
            Thread.sleep(500);
            Map<String, Object> second = command(first.port, stepDown());
            assertEquals(117, code(second), String.valueOf(second));
            Map<String, Object> answer = c.read();
            assertTrue(ok(answer), String.valueOf(answer));
            assertTrue(ok(c.read()), "the ping");
        }

        assertFalse(first.isPrimary());
    }

    @Test
    public void shutdownDuringAStepDownWaitsForIt() throws Exception {
        Node first = stalledSet("rsHandoverShutdownDuring");
        var answer = commandAsync(first.port, stepDown());
        Thread.sleep(500);
        var waiting = commandAsync(first.port, insert("waiting", 1));
        Thread.sleep(200);

        long start = System.nanoTime();
        CompletableFuture<Void> down = CompletableFuture.runAsync(first::shutdown, r -> new Thread(r).start());
        assertEquals(10107, code(waiting.get(20, TimeUnit.SECONDS)));
        down.get(20, TimeUnit.SECONDS);
        assertTrue(millisSince(start) < 5000, "shutdown took " + millisSince(start));
        assertTrue(ok(answer.get(20, TimeUnit.SECONDS)));
    }

    @Test
    public void aRepeatedRetryableWriteWaitsAndRunsOnce() throws Exception {
        Node first = stalledSet("rsHandoverRetry");
        var lsid = java.util.UUID.randomUUID();
        Map<String, Object> inc = Doc.of("update", "counters", "updates",
                List.of(Doc.of("q", Doc.of("_id", "n"), "u", Doc.of("$inc", Doc.of("n", 1)), "upsert", true)),
                "lsid", Doc.of("id", lsid), "txnNumber", 1L, "$db", DB);
        first.getHandoverForTest().setBeforeStepDownForTest(() -> {
            throw new IllegalStateException("no step down in this test");
        });
        var answer = commandAsync(first.port, stepDown());
        Thread.sleep(500);
        var one = commandAsync(first.port, inc);
        var two = commandAsync(first.port, inc);

        assertTrue(ok(one.get(30, TimeUnit.SECONDS)));
        assertTrue(ok(two.get(30, TimeUnit.SECONDS)));
        assertEquals(189, code(answer.get(30, TimeUnit.SECONDS)));
        assertEquals(1, counter(first, "n"));
    }

    @Test
    public void messagingIndexesAreCreatedAfterTheHandover() throws Exception {
        Node first = stalledSet("rsHandoverMessaging");
        var driver = (de.caluga.morphium.driver.inmem.InMemoryDriver) first.getDriver();
        var answer = commandAsync(first.port, stepDown());
        Thread.sleep(500);
        long sequence = driver.getChangeStreamSequence();

        assertTrue(ok(command(first.port, Doc.of("registerMessagingCollection", "msg", "$db", DB))));
        Thread.sleep(500);
        assertEquals(sequence, driver.getChangeStreamSequence(), "no index during the catch-up");
        assertTrue(ok(answer.get(30, TimeUnit.SECONDS)));
        await("the indexes come afterwards", () -> driver.getIndexes(DB, "msg").size() > 1);
    }
}
