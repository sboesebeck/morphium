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
 * MOR-181 part C: a replication cursor's queue has the replay-buffer event capacity
 * (replay-buffer-events, default 100000), while a client cursor keeps cursor-queue-events
 * (default 10000).
 */
public class ReplicationCursorCapacityTest {

    private static final String DB = "replcap";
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
        if (cursors != null) {
            cursors.shutdown();
        }
        if (drv != null) {
            drv.close();
        }
    }

    private void storeEvents(int count) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            docs.add(Doc.of("_id", i, "v", i));
        }
        drv.store(DB, COLL, docs, null);
    }

    private void await(java.util.function.BooleanSupplier cond) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline && !cond.getAsBoolean()) {
            Thread.sleep(20);
        }
    }

    @Test
    public void replicationCursorAcceptsMoreThanTheClientQueueCapacity() throws Exception {
        WatchCommand wcmd = new WatchCommand(drv).setDb(DB).setColl(COLL)
                .setPoppyReplicationWatch(true).setPoppyMember("secondary:27017");
        long cursorId = cursors.createWatchCursor(drv, wcmd, true, "secondary:27017");

        storeEvents(10_001);
        await(() -> cursors.bufferedEventCount(cursorId) >= 10_001 || !cursors.hasCursor(cursorId));

        assertThat(cursors.hasCursor(cursorId))
                .as("a replication cursor must survive 10001 buffered events (replay-buffer-events capacity)")
                .isTrue();
        assertThat(cursors.bufferedEventCount(cursorId))
                .as("all 10001 events must be buffered on the replication cursor")
                .isEqualTo(10_001);
    }

    @Test
    public void clientCursorIsStillKilledAtTheClientQueueCapacity() throws Exception {
        WatchCommand wcmd = new WatchCommand(drv).setDb(DB).setColl(COLL);
        long cursorId = cursors.createWatchCursor(drv, wcmd);

        storeEvents(10_001);
        await(() -> !cursors.hasCursor(cursorId));

        assertThat(cursors.hasCursor(cursorId))
                .as("a client cursor must still be killed when the 10000-event cursor-queue-events cap overflows")
                .isFalse();
    }
}
