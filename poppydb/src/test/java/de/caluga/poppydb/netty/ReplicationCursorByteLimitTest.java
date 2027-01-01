package de.caluga.poppydb.netty;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/**
 * MOR-195: a replication cursor is bounded by bytes only. The flow control gate measures bytes;
 * an event count cap below the byte high water mark killed the cursor before any writer was
 * braked.
 */
public class ReplicationCursorByteLimitTest {

    private static final String DB = "repl_byte_limit";
    private static final String COLL = "data";

    private InMemoryDriver drv;
    private WatchCursorManager cursors;

    @BeforeEach
    public void setUp() {
        drv = new InMemoryDriver();
        drv.connect();
        drv.setServerMode(true);
        cursors = new WatchCursorManager();
    }

    @AfterEach
    public void tearDown() {
        cursors.shutdown();
        drv.close();
    }

    private long replicationCursor() {
        WatchCommand wcmd = new WatchCommand(drv).setDb(DB).setColl(COLL)
                .setPoppyReplicationWatch(true).setPoppyMember("secondary:27017");
        return cursors.createWatchCursor(drv, wcmd, true, "secondary:27017");
    }

    private static List<Map<String, Object>> smallDocs(int from, int count) {
        List<Map<String, Object>> docs = new ArrayList<>(count);

        for (int i = from; i < from + count; i++) {
            docs.add(Doc.of("_id", i, "v", i));
        }

        return docs;
    }

    private void awaitBuffered(long cursorId, int count) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;

        while (System.currentTimeMillis() < deadline && cursors.hasCursor(cursorId)
                && cursors.bufferedEventCount(cursorId) < count) {
            Thread.sleep(20);
        }
    }

    @Test
    public void manySmallEventsBeyondTheFormerCountCapEngageTheGateAndKeepTheCursor() throws Exception {
        long cursorId = replicationCursor();

        for (int i = 0; i < 150; i++) {
            drv.store(DB, COLL, smallDocs(i * 1000, 1000), null);
        }

        awaitBuffered(cursorId, 150_000);
        assertThat(cursors.hasCursor(cursorId))
                .as("150000 undelivered small events are far below the byte limit").isTrue();
        assertThat(cursors.bufferedEventCount(cursorId)).isEqualTo(150_000);
        assertThat(cursors.replicationFlowControl().statusSnapshot().get("engaged"))
                .as("the byte high water mark is passed, writers must be braked").isEqualTo(true);
    }

    @Test
    public void oneCommandAboveTheFormerCountCapAndAboveTheReferenceBudgetKeepsTheCursor() throws Exception {
        long cursorId = replicationCursor();
        String payload = "x".repeat(200);
        List<Map<String, Object>> docs = new ArrayList<>(120_000);

        for (int i = 0; i < 120_000; i++) {
            docs.add(Doc.of("_id", i, "payload", payload));
        }

        drv.store(DB, COLL, docs, null);
        awaitBuffered(cursorId, 120_000);
        assertThat(cursors.hasCursor(cursorId)).as("one legal command must not kill the secondary").isTrue();
        assertThat(cursors.queuedByteCount(cursorId))
                .as("the command really is above the reference budget of 64 MB")
                .isGreaterThan(64L * 1024 * 1024)
                .isLessThan(256L * 1024 * 1024);
    }

    private static List<Map<String, Object>> kiloDocs(int from, int count) {
        String payload = "x".repeat(1024);
        List<Map<String, Object>> docs = new ArrayList<>(count);

        for (int i = from; i < from + count; i++) {
            docs.add(Doc.of("_id", i, "payload", payload));
        }

        return docs;
    }

    private void awaitGone(long cursorId) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;

        while (System.currentTimeMillis() < deadline && cursors.hasCursor(cursorId)) {
            Thread.sleep(20);
        }
    }

    @Test
    public void theReplayBufferBudgetIsTheHardLimit() throws Exception {
        cursors.setCursorQueueByteBudget(16 * 1024);
        cursors.setReplayBufferByteBudget(256 * 1024);
        cursors.setReplicationCursorQueueSize(10);
        assertThat(cursors.replicationByteLimit()).isEqualTo(256 * 1024);
        long within = replicationCursor();
        drv.store(DB, COLL, kiloDocs(0, 50), null);
        awaitBuffered(within, 50);
        assertThat(cursors.hasCursor(within)).as("above budget and count cap, below the limit").isTrue();
        drv.store(DB, COLL, kiloDocs(50, 500), null);
        awaitGone(within);
        assertThat(cursors.hasCursor(within)).as("above the hard limit").isFalse();
    }

    @Test
    public void withoutAReplayBufferBudgetTheLimitIsFourTimesTheCursorBudget() {
        cursors.setCursorQueueByteBudget(16 * 1024);
        cursors.setReplayBufferByteBudget(0);
        assertThat(cursors.replicationByteLimit()).isEqualTo(64 * 1024);
        cursors.setCursorQueueByteBudget(Long.MAX_VALUE / 2);
        assertThat(cursors.replicationByteLimit()).isEqualTo(Long.MAX_VALUE);
    }

    @Test
    public void withoutACursorBudgetTheEventCountCapStillKills() throws Exception {
        cursors.setCursorQueueByteBudget(0);
        cursors.setReplicationCursorQueueSize(10);
        long cursorId = replicationCursor();
        drv.store(DB, COLL, smallDocs(0, 20), null);
        awaitGone(cursorId);
        assertThat(cursors.hasCursor(cursorId)).isFalse();
    }
}
