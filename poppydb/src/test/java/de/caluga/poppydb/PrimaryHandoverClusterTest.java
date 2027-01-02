package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.poppydb.netty.ReplicationFlowControlSettings;

/** #715: a primary that is stopped or told to step down hands over first: park, catch up, step down, answer. */
@Tag("server")
@Timeout(240)
public class PrimaryHandoverClusterTest extends HandoverTestBase {

    /** longer than any handover here: a write parked by flow control must not run out of its wait meanwhile */
    @Override
    void beforeStart(Node node) {
        node.setReplicationFlowControlSettings(new ReplicationFlowControlSettings(true, 50, 25, 30_000));
    }

    @Test
    public void shutdownUnderLoadLosesNothingAndTheNewPrimaryIsThereBeforeTheDumpEnds() throws Exception {
        startSet("rsHandoverLoad", 3);
        Node first = nodes.get(0);
        first.dumpDelayMs = 8000;
        Writer fast = writer("w1", 1);
        Writer safe = writer("maj", "majority");
        Writer inc = counterWriter("inc", "majority");
        Thread.sleep(1500);

        CompletableFuture<Void> down = CompletableFuture.runAsync(first::shutdown, r -> new Thread(r).start());
        Node next = newPrimary(first);
        assertFalse(first.dumped, "the new primary must be there before the dump has ended");
        down.get(60, TimeUnit.SECONDS);
        Thread.sleep(1000);
        stop(fast, safe, inc);
        Thread.sleep(500);

        assertNoneMissing(fast.acknowledged, next);
        assertNoneMissing(safe.acknowledged, next);
        long counter = counter(next, "inc");
        assertTrue(counter >= inc.acknowledged.size(), "increments lost: " + counter + " < " + inc.acknowledged.size());
        assertTrue(counter <= inc.applied.get() + inc.unknown.get(),
                "incremented too often: " + counter + " > " + inc.applied.get() + "+" + inc.unknown.get());
        int errors = fast.concernErrors.get() + safe.concernErrors.get() + inc.concernErrors.get();
        assertTrue(errors <= 5, "write concern errors: " + errors);
    }

    /** a stopped member gets no events any more: its clients must not wait for the end of the final dump to find out */
    @Test
    public void changeStreamsOfClientsEndBeforeTheFinalDump() throws Exception {
        startSet("rsHandoverStreams", 3);
        Node first = nodes.get(0);
        first.dumpDelayMs = 5000;
        Map<String, Object> watch = Doc.of("aggregate", COLL, "pipeline", List.of(Doc.of("$changeStream", Doc.of())), "cursor", Doc.of(), "$db", DB);

        try (Conn stream = new Conn(first.port); Conn late = new Conn(first.port)) {
            Map<?, ?> cursor = (Map<?, ?>) stream.command(watch).get("cursor");
            assertEquals(1.0, late.command(Doc.of("ping", 1, "$db", "admin")).get("ok"));
            CompletableFuture<Void> down = CompletableFuture.runAsync(first::shutdown, r -> new Thread(r).start());
            assertThrows(Exception.class, () -> {
                while (true) {
                    stream.command(Doc.of("getMore", cursor.get("id"), "collection", COLL, "maxTimeMS", 200, "$db", DB));
                }
            });
            assertFalse(first.dumped, "the stream must end before the dump has ended");
            watch.put("$readPreference", Doc.of("mode", "nearest"));
            assertEquals(11600, code(late.command(watch)), "no new stream on a node that stops");
            assertFalse(first.dumped);
            down.get(60, TimeUnit.SECONDS);
        }
    }

    /** both secondaries are behind when the step down is asked for and come back during it */
    @Test
    public void replSetStepDownWaitsForLaggingSecondaries() throws Exception {
        stepDownWithLaggingSecondaries("rsHandoverStepDown");
    }

    @Test
    public void replSetStepDownWithOneWorkerThreadDoesNotHang() throws Exception {
        System.setProperty("morphiumserver.workerThreads", "1");

        try {
            stepDownWithLaggingSecondaries("rsHandoverOneWorker");
        } finally {
            System.clearProperty("morphiumserver.workerThreads");
        }
    }

    private void stepDownWithLaggingSecondaries(String rsName) throws Exception {
        startSet(rsName, 3);
        Node first = nodes.get(0);
        // a secondary that has applied nothing yet has no position to resume from
        assertTrue(ok(command(first.port, insert("before", 3))));
        nodes.get(1).getReplicationManagerForTest().pauseReplicationForTest();
        nodes.get(2).getReplicationManagerForTest().pauseReplicationForTest();
        Set<String> acknowledged = ConcurrentHashMap.newKeySet();

        try (Conn c = new Conn(first.port)) {
            for (int i = 0; i < 50; i++) {
                assertTrue(ok(c.command(insert("lag-" + i, 1))));
                acknowledged.add("lag-" + i);
            }
        }

        long start = System.nanoTime();
        var reply = commandAsync(first.port, Doc.of("replSetStepDown", 30, "secondaryCatchUpPeriodSecs", 10, "$db", "admin"));
        Thread.sleep(700);
        // the secondaries report to whoever hello calls primary: it must not change while they catch up
        assertTrue(Boolean.TRUE.equals(command(first.port, Doc.of("hello", 1, "$db", "admin")).get("isWritablePrimary")),
                "the node stays primary during the catch-up");
        assertFalse(reply.isDone(), "the step down waits for the secondaries");
        nodes.get(1).getReplicationManagerForTest().resumeReplicationForTest();
        nodes.get(2).getReplicationManagerForTest().resumeReplicationForTest();

        Map<String, Object> answer = reply.get(30, TimeUnit.SECONDS);
        assertTrue(ok(answer), String.valueOf(answer));
        assertTrue(millisSince(start) < 8000, "the catch-up must not run into its limit: " + millisSince(start));
        assertNoneMissing(acknowledged, newPrimary(first));
    }

    /** one secondary receives but never reports, one is gone: bounded by the time without an advance */
    @Test
    public void aStuckAndADeadSecondaryDoNotHoldTheShutdown() throws Exception {
        startSet("rsHandoverStuck", 3);
        Node first = nodes.get(0);
        nodes.get(1).getReplicationManagerForTest().holdProgressReportsForTest(true);
        nodes.get(2).shutdown();

        assertTrue(ok(command(first.port, insert("a", 1))));
        long start = System.nanoTime();
        first.shutdown();
        assertTrue(millisSince(start) < 6000, "shutdown took " + millisSince(start));
        assertFalse(first.isPrimary());
    }

    @Test
    public void aStuckSecondaryDoesNotHoldTheStepDown() throws Exception {
        startSet("rsHandoverStuckStepDown", 3);
        Node first = nodes.get(0);
        nodes.get(1).getReplicationManagerForTest().holdProgressReportsForTest(true);
        nodes.get(2).getReplicationManagerForTest().holdProgressReportsForTest(true);
        assertTrue(ok(command(first.port, insert("a", 1))));

        long start = System.nanoTime();
        assertTrue(ok(command(first.port, Doc.of("replSetStepDown", 30, "secondaryCatchUpPeriodSecs", 30, "$db", "admin"))));
        assertTrue(millisSince(start) >= 1800, "waited for the members to stall: " + millisSince(start));
        assertTrue(millisSince(start) < 5000, "step down took " + millisSince(start));
    }

    @Test
    public void membersThatAreKnownToBeGoneAreNotWaitedFor() throws Exception {
        startSet("rsHandoverGone", 3, config().setLeaderLeaseTimeoutMs(30_000));
        Node first = nodes.get(0);
        nodes.get(1).shutdown();
        nodes.get(2).shutdown();
        assertTrue(ok(command(first.port, insert("a", 1))));
        Thread.sleep(2500);

        long start = System.nanoTime();
        first.shutdown();
        assertTrue(millisSince(start) < 1500, "shutdown took " + millisSince(start));
    }

    @Test
    public void allThreeStoppedAtOnceUnderLoadEveryNodeDumps() throws Exception {
        startSet("rsHandoverAll", 3);
        Writer fast = writer("w1", 1);
        Writer safe = writer("maj", "majority");
        Thread.sleep(1000);

        long start = System.nanoTime();
        List<CompletableFuture<Void>> down = nodes.stream()
                .map(n -> CompletableFuture.runAsync(n::shutdown, r -> new Thread(r).start())).toList();
        CompletableFuture.allOf(down.toArray(CompletableFuture[]::new)).get(60, TimeUnit.SECONDS);
        assertTrue(millisSince(start) < 8000, "shutdown took " + millisSince(start));
        stop(fast, safe);

        for (Node node : nodes) {
            assertTrue(node.dumped, "no dump on " + node.port);
        }
    }

    @Test
    public void writesParkedByFlowControlAreRefusedAtShutdown() throws Exception {
        startSet("rsHandoverFlow", 3);
        Node first = nodes.get(0);
        first.setCursorQueueByteBudget(16 * 1024);
        var gate = first.getCursorManagerForTest().replicationFlowControl();
        gate.onReplicationCursorBytes("nobody", 1024 * 1024);
        assertTrue(gate.isEngaged(), "precondition: the gate is closed");

        try (Conn c = new Conn(first.port)) {
            c.send(insert("parked", 1));
            Thread.sleep(500);
            long start = System.nanoTime();
            CompletableFuture<Void> down = CompletableFuture.runAsync(first::shutdown, r -> new Thread(r).start());
            Map<String, Object> reply = c.read();
            assertEquals(10107, code(reply), String.valueOf(reply));
            down.get(30, TimeUnit.SECONDS);
            assertTrue(millisSince(start) < 8000, "shutdown took " + millisSince(start));
        }

        assertFalse(ids(newPrimary(first)).contains("parked"), "a refused write must not be executed");
    }

    @Test
    public void aCommitSentDuringTheHandoverIsTransient() throws Exception {
        startSet("rsHandoverTxn", 3);
        Node first = nodes.get(0);
        UUID lsid = UUID.randomUUID();

        try (Conn c = new Conn(first.port)) {
            Map<String, Object> start = Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", "in-txn")), "$db", DB,
                    "lsid", Doc.of("id", lsid), "txnNumber", 1L);
            start.put("startTransaction", true);
            start.put("autocommit", false);
            assertTrue(ok(c.command(start)));
            nodes.get(1).getReplicationManagerForTest().holdProgressReportsForTest(true);
            nodes.get(2).getReplicationManagerForTest().holdProgressReportsForTest(true);
            assertTrue(ok(command(first.port, insert("other", 1))));
            var stepDown = commandAsync(first.port, Doc.of("replSetStepDown", 30, "$db", "admin"));
            Thread.sleep(500);

            Map<String, Object> reply = c.command(Doc.of("commitTransaction", 1, "lsid", Doc.of("id", lsid),
                    "txnNumber", 1L, "autocommit", false, "$db", "admin"));
            assertEquals(10107, code(reply), String.valueOf(reply));
            assertEquals(List.of("TransientTransactionError"), reply.get("errorLabels"), String.valueOf(reply));
            assertTrue(ok(stepDown.get(30, TimeUnit.SECONDS)));
        }

        assertFalse(ids(newPrimary(first)).contains("in-txn"));
    }

    /** documents expire on every member by itself: the sweep must not keep the handover from ending */
    @Test
    public void aTtlCollectionDoesNotMoveTheCatchUpTarget() throws Exception {
        startSet("rsHandoverTtl", 3);
        Node first = nodes.get(0);
        assertTrue(ok(command(first.port, Doc.of("createIndexes", "expiring", "indexes",
                List.of(Doc.of("key", Doc.of("at", 1), "name", "ttl", "expireAfterSeconds", 0)), "$db", DB))));
        long now = System.currentTimeMillis();
        var documents = new java.util.ArrayList<Map<String, Object>>();

        for (int i = 0; i < 2000; i++) {
            documents.add(Doc.of("_id", i, "at", new java.util.Date(now + i)));
        }

        assertTrue(ok(command(first.port, Doc.of("insert", "expiring", "documents", documents, "$db", DB,
                "writeConcern", Doc.of("w", 3)))));
        var driver = (de.caluga.morphium.driver.inmem.InMemoryDriver) first.getDriver();
        long sequence = driver.getChangeStreamSequence();
        await("documents expire", () -> driver.find(DB, "expiring", Doc.of(), null, null, 0, 0).size() < 2000);
        assertEquals(sequence, driver.getChangeStreamSequence(), "expiry is not part of the replicated sequence");

        long start = System.nanoTime();
        first.shutdown();
        assertTrue(millisSince(start) < 4000, "shutdown took " + millisSince(start));
    }

    @Test
    public void withTwoNodesTheOtherOneIsElectedWhileTheOldPrimaryDumps() throws Exception {
        startSet("rsHandoverTwo", 2);
        Node first = nodes.get(0);
        first.dumpDelayMs = 8000;
        Writer fast = writer("w1", 1);
        Thread.sleep(1000);

        CompletableFuture<Void> down = CompletableFuture.runAsync(first::shutdown, r -> new Thread(r).start());
        Node next = newPrimary(first);
        assertFalse(first.dumped, "the new primary must be there before the dump has ended");
        stop(fast);
        assertNoneMissing(fast.acknowledged, next);
        down.get(60, TimeUnit.SECONDS);
    }

    @Test
    public void aSingleNodeShutsDownAtOnce() throws Exception {
        int port = TestPorts.next();
        Node node = new Node(port);
        nodes.add(node);
        node.start();
        long start = System.nanoTime();
        node.shutdown();
        assertTrue(millisSince(start) < 3000, "shutdown took " + millisSince(start));
    }

    @Test
    public void aStaticPrimaryShutsDownAtOnce() throws Exception {
        int port = TestPorts.next();
        Node node = new Node(port);
        node.configureReplicaSet("rsHandoverStatic", List.of("localhost:" + port, "localhost:" + TestPorts.next()), null);
        nodes.add(node);
        node.start();
        assertTrue(ok(command(port, insert("a", 1))));
        long start = System.nanoTime();
        node.shutdown();
        assertTrue(millisSince(start) < 3000, "shutdown took " + millisSince(start));
    }

    @Test
    public void theShutdownCommandHandsOverAndForceDoesNot() throws Exception {
        startSet("rsHandoverCommand", 3);
        Node first = nodes.get(0);
        nodes.get(1).getReplicationManagerForTest().holdProgressReportsForTest(true);
        nodes.get(2).getReplicationManagerForTest().holdProgressReportsForTest(true);
        assertTrue(ok(command(first.port, insert("a", 1))));

        long start = System.nanoTime();
        assertTrue(ok(command(first.port, Doc.of("shutdown", 1, "timeoutSecs", 30, "$db", "admin"))));
        assertTrue(millisSince(start) >= 1800, "the command waits for the secondaries: " + millisSince(start));

        Node next = newPrimary(first);
        await("the new primary has its secondary", () -> next.getReplicationCoordinator() != null
                && next.getReplicationCoordinator().getActiveSecondaryCount() >= 1);
        next.getReplicationCoordinator().reportProgress("localhost:1", -1);
        start = System.nanoTime();
        assertTrue(ok(command(next.port, Doc.of("shutdown", 1, "force", true, "$db", "admin"))));
        await("stopped", () -> !next.isRunning());
        assertTrue(millisSince(start) < 1500, "force took " + millisSince(start));
    }
}
