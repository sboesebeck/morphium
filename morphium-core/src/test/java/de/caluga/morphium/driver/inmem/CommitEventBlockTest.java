package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.WatchCommand;

/** #599: applying a commit of another node */
public class CommitEventBlockTest {

    private InMemoryDriver driver;

    @BeforeEach
    public void setup() throws Exception {
        driver = new InMemoryDriver();
        driver.connect();
        driver.createIndex("db", "c", Doc.of("v", 1), Doc.of("unique", true));
        driver.insert("db", "c", new ArrayList<>(List.of(Doc.of("_id", 1, "v", "a"), Doc.of("_id", 2, "v", "b"))), null);
    }

    @AfterEach
    public void tearDown() {
        driver.close();
    }

    private static Map<String, Object> event(String op, String coll, int id, String value) {
        Map<String, Object> event = Doc.of("operationType", op, "ns", Doc.of("db", "db", "coll", coll), "documentKey", Doc.of("_id", id));

        if (value != null) {
            event.put("fullDocument", Doc.of("_id", id, "v", value));
        }

        return event;
    }

    private List<String> content(String coll) throws Exception {
        return driver.find("db", coll, Doc.of(), null, null, 0, 0).stream().map(d -> d.get("_id") + "" + d.get("v")).sorted().toList();
    }

    @Test
    public void onlyAReplicationWatchSeesWhichEventsBelongTogether() throws Exception {
        List<Map<String, Object>> replication = new CopyOnWriteArrayList<>();
        List<Map<String, Object>> application = new CopyOnWriteArrayList<>();
        watch(replication, true);
        watch(application, false);
        driver.startTransaction(false);
        driver.insert("db", "c", new ArrayList<>(List.of(Doc.of("_id", 3, "v", "c"), Doc.of("_id", 4, "v", "d"))), null);
        driver.commitTransaction();
        long deadline = System.currentTimeMillis() + 10_000;

        while ((replication.size() < 2 || application.size() < 2) && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }

        assertEquals(List.of("0/2", "1/2"), replication.stream().map(e -> (Map<?, ?>) e.get(InMemoryDriver.COMMIT_MARKER))
                .map(m -> m.get("index") + "/" + m.get("count")).toList());
        assertEquals(2, application.size());
        assertTrue(application.stream().noneMatch(e -> e.containsKey(InMemoryDriver.COMMIT_MARKER)), application.toString());
    }

    private void watch(List<Map<String, Object>> events, boolean replication) throws Exception {
        WatchCommand cmd = new WatchCommand(driver).setDb("db").setColl("c");
        cmd.setPoppyReplicationWatch(replication);
        cmd.setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);
            }

            @Override
            public boolean isContinued() {
                return true;
            }
        });
        driver.runCommand(cmd);
    }

    @Test
    public void allOfItIsAppliedAndAUniqueIndexSeesTheEndState() throws Exception {
        // applied one by one, the first event would be a duplicate key
        driver.applyReplicatedCommit(List.of(event("update", "c", 1, "b"), event("update", "c", 2, "a"), event("insert", "c", 3, "c"),
                event("delete", "c", 3, null), event("insert", "other", 1, "x")));
        assertEquals(List.of("1b", "2a"), content("c"));
        assertEquals(List.of("1x"), content("other"));
        // the same commit again, after an initial sync or a resume
        driver.applyReplicatedCommit(List.of(event("update", "c", 1, "b"), event("insert", "other", 1, "x")));
        assertEquals(List.of("1b", "2a"), content("c"));
        assertEquals(List.of("1x"), content("other"));
    }

    @Test
    public void nothingIsAppliedIfTheResultIsNotPossible() throws Exception {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class,
                () -> driver.applyReplicatedCommit(List.of(event("insert", "other", 1, "x"), event("insert", "c", 3, "a"))));
        assertTrue(e.getMessage().contains("WriteConflict"), e.getMessage());
        assertEquals(List.of("1a", "2b"), content("c"));
        assertFalse(content("other").contains("1x"));
    }
}
