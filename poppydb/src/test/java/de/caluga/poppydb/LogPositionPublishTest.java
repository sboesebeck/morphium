package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/**
 * #713: the secondary publishes its data position only once it holds the primary's data, and before it
 * acknowledges that sequence.
 */
@Tag("server")
public class LogPositionPublishTest {

    private static final String DB = "positionpublish";
    private static final String COLL = "objs";

    @Test
    @Timeout(120)
    public void positionIsPublishedAfterTheSyncAndBeforeTheAcknowledgement() throws Exception {
        int port = TestPorts.next();
        String secondary = "localhost:" + TestPorts.next();
        PoppyDB primary = new PoppyDB(port, "localhost", 20, 5);
        primary.configureReplicaSet("rsPositionPublish", List.of("localhost:" + port, secondary), null, false, null);
        InMemoryDriver local = new InMemoryDriver();
        ReplicationManager rm = null;

        try {
            primary.start();
            local.connect();
            primary.getDriver().store(DB, COLL, List.of(Doc.of("_id", "one")), null);
            long writeSeq = primary.getDriver().getChangeStreamSequence();
            ReplicationCoordinator coordinator = primary.getReplicationCoordinator();

            List<Long> published = new CopyOnWriteArrayList<>();
            AtomicBoolean mayAcknowledge = new AtomicBoolean(false);
            rm = new ReplicationManager(local, "localhost", port);
            rm.setMyAddress(secondary);
            rm.setPositionPublisher(sequence -> {
                published.add(sequence);
                return mayAcknowledge.get();
            });
            rm.armTestPauseInShortcutForTest();
            rm.start();
            ReplicationManager manager = rm;
            poll("the sync must be held before the copy", () -> manager.getConsistencyShortcutAttemptsForTest() >= 1);
            poll("the resume point must be taken over", () -> manager.getLastAppliedSequence() >= writeSeq);

            rm.reportProgressToPrimary();
            assertEquals(List.of(), published, "no position before the data is there (kept as it was)");

            rm.releaseTestPauseInShortcutForTest();
            poll("the position must be published", () -> published.contains(writeSeq));
            rm.reportProgressToPrimary();
            assertTrue(coordinator.getAcknowledgedSequence(secondary) < writeSeq,
                    "a refused publish must keep the sequence unacknowledged");

            mayAcknowledge.set(true);
            poll("the sequence must be acknowledged",
                    () -> coordinator.getAcknowledgedSequence(secondary) >= writeSeq);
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
