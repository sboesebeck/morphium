package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/** #675: the filter and the collation of a tailable find count for the documents that are inserted later, as they do for its first batch */
public class TailableCursorFilterTest {

    private static final String DB = "taildb";
    private static final String COLL = "tailed";

    private final WatchCursorManager manager = new WatchCursorManager();
    private final InMemoryDriver drv = new InMemoryDriver();

    @BeforeEach
    public void setUp() throws Exception {
        drv.connect();
        drv.setServerMode(true);
    }

    @AfterEach
    public void tearDown() {
        manager.shutdown();
        drv.forceShutdown();
    }

    private long open(Map<String, Object> filter, Map<String, Object> collation) throws Exception {
        Map<String, Object> find = Doc.of("find", COLL, "$db", DB, "tailable", true);

        if (filter != null) {
            find.put("filter", filter);
        }

        if (collation != null) {
            find.put("collation", collation);
        }

        return manager.openTailableCursor(drv, find).id();
    }

    @SafeVarargs
    private void insert(Map<String, Object>... documents) throws Exception {
        drv.insert(DB, COLL, new ArrayList<>(List.of(documents)), null);
    }

    private List<Object> delivered(Map<String, Object> filter, Map<String, Object> collation) throws Exception {
        drv.delete(DB, COLL, Doc.of(), null, true, null, null);
        long id = open(filter, collation);
        insert(Doc.of("_id", "t1", "number", 1, "sub", Doc.of("name", "a")),
                Doc.of("_id", "t5", "number", 5, "sub", Doc.of("name", "b")),
                Doc.of("_id", "t8", "number", 8L));
        List<Map<String, Object>> batch = manager.getMore(id, 50).get(5, TimeUnit.SECONDS);
        manager.killCursor(id);
        return batch.stream().map(d -> d.get("_id")).toList();
    }

    @Test
    public void operatorsOfTheFilterAreApplied() throws Exception {
        assertEquals(List.of("t5", "t8"), delivered(Doc.of("number", Doc.of("$gt", 1)), null));
        assertEquals(List.of("t1", "t8"), delivered(Doc.of("$or", List.of(Doc.of("number", Doc.of("$lt", 2)), Doc.of("_id", Doc.of("$in", List.of("t8"))))), null));
        assertEquals(List.of("t5"), delivered(Doc.of("sub.name", "b"), null));
        assertEquals(List.of("t8"), delivered(Doc.of("number", 8), null), "numbers are compared by value");
        assertEquals(List.of("t1", "t5", "t8"), delivered(null, null));
    }

    @Test
    public void theCollationIsApplied() throws Exception {
        assertEquals(List.of("t5"), delivered(Doc.of("_id", "T5"), Doc.of("locale", "en", "strength", 2)));
        assertEquals(List.of(), delivered(Doc.of("_id", "T5"), null));
    }

    @Test
    public void aFilterThatFailsEndsOnlyItsOwnCursor() throws Exception {
        long failing = open(Doc.of("$expr", Doc.of("$gt", List.of(Doc.of("$toInt", "$d"), 0))), null);
        long other = open(null, null);
        insert(Doc.of("_id", "t1", "d", "nan"));
        assertFalse(manager.hasCursor(failing));
        assertTrue(manager.hasCursor(other));
        assertEquals(1, manager.getMore(other, 50).get(5, TimeUnit.SECONDS).size());
    }
}
