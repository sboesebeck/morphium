package de.caluga.poppydb.netty;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;

/** #675: the filter and the collation of a tailable find count for the documents that are inserted later, as they do for its first batch */
public class TailableCursorFilterTest {

    private static final String DB = "taildb";
    private static final String COLL = "tailed";

    private final WatchCursorManager manager = new WatchCursorManager();

    @AfterEach
    public void tearDown() {
        manager.shutdown();
    }

    private List<Object> delivered(Map<String, Object> filter, Map<String, Object> collation) throws Exception {
        manager.registerTailableCursor(1, DB, COLL, filter, collation);
        manager.notifyTailableCursors(DB, COLL, List.of(
            Doc.of("_id", "t1", "number", 1, "sub", Doc.of("name", "a")),
            Doc.of("_id", "t5", "number", 5, "sub", Doc.of("name", "b")),
            Doc.of("_id", "t8", "number", 8L)));
        List<Map<String, Object>> batch = manager.getMore(1, 50).get(5, TimeUnit.SECONDS);
        manager.killCursor(1);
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
        manager.registerTailableCursor(1, DB, COLL, Doc.of("number", Doc.of("$noSuchOperator", 1)), null);
        manager.registerTailableCursor(2, DB, COLL, null, null);
        manager.notifyTailableCursors(DB, COLL, List.of(Doc.of("_id", "t1", "number", 1)));
        assertFalse(manager.hasCursor(1));
        assertTrue(manager.hasCursor(2));
        assertEquals(1, manager.getMore(2, 50).get(5, TimeUnit.SECONDS).size());
    }
}
