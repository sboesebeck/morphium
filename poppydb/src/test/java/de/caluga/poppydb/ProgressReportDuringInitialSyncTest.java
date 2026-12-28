package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.poppydb.ReplicationCoordinator.WaitOutcome;

/**
 * #600: at watch registration the secondary takes over the primary's sequence as its resume point,
 * before the snapshot is copied. Reported as progress, it acknowledged writes the secondary did not
 * have. The sync is held before the copy here, so the secondary is empty while it must not report.
 */
@Tag("server")
public class ProgressReportDuringInitialSyncTest {

    private static final String DB = "earlyprogress";
    private static final String COLL = "objs";
    private static final int DOCS = 10;

    @Test
    @Timeout(120)
    public void writesAreAcknowledgedOnlyAfterTheSnapshotIsCopied() throws Exception {
        int port = TestPorts.next();
        String secondary = "localhost:" + TestPorts.next();
        PoppyDB primary = new PoppyDB(port, "localhost", 20, 5);
        // static mode: the second member only has to be in the list, nothing connects to it
        primary.configureReplicaSet("rsEarlyProgress", List.of("localhost:" + port, secondary), null, false, null);
        InMemoryDriver local = new InMemoryDriver();
        ReplicationManager rm = null;

        try {
            primary.start();
            local.connect();

            for (int i = 0; i < DOCS; i++) {
                primary.getDriver().store(DB, COLL, List.of(Doc.of("_id", "pre-" + i)), null);
            }

            long writeSeq = primary.getDriver().getChangeStreamSequence();
            ReplicationCoordinator coordinator = primary.getReplicationCoordinator();

            rm = new ReplicationManager(local, "localhost", port);
            rm.setMyAddress(secondary);
            rm.armTestPauseInShortcutForTest();
            rm.start();
            ReplicationManager manager = rm;
            poll("the sync must be held before the copy", () -> manager.getConsistencyShortcutAttemptsForTest() >= 1);
            poll("the resume point must be taken over", () -> manager.getLastAppliedSequence() >= writeSeq);

            rm.reportProgressToPrimary();

            assertFalse(rm.isInitialSyncComplete());
            assertEquals(0, local.count(DB, COLL, Doc.of(), null, null), "precondition: nothing is copied yet");
            assertTrue(coordinator.getAcknowledgedSequence(secondary) < writeSeq,
                    "an empty secondary must not acknowledge anything");
            AtomicReference<WaitOutcome> outcome = new AtomicReference<>();
            // the timeout is spent already: answered at once, on this thread
            coordinator.awaitReplication(writeSeq, 2, 1, System.currentTimeMillis() - 1000, outcome::set);
            assertEquals(WaitOutcome.TIMEOUT, outcome.get(), "w:2 must not be confirmed by an empty secondary");

            rm.releaseTestPauseInShortcutForTest();

            poll("the copied snapshot must be acknowledged",
                    () -> coordinator.getAcknowledgedSequence(secondary) >= writeSeq);
            assertEquals(DOCS, local.count(DB, COLL, Doc.of(), null, null));
        } finally {
            if (rm != null) {
                rm.releaseTestPauseInShortcutForTest();
                rm.stop();
            }

            primary.shutdown();
            local.close();
        }
    }

    private static void poll(String message, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;

        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, message);
            Thread.sleep(20);
        }
    }
}
