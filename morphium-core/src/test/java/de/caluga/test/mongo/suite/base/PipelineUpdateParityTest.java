package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * #399: an update whose {@code u} is an array of stages (MongoDB 4.2), and {@code findAndModify} with such an update. A statement of the wrong shape is
 * refused with the code of mongod instead of a raw exception. Every test runs on a real mongod and on the InMemoryDriver.
 */
@Tag("core")
public class PipelineUpdateParityTest extends MultiDriverTestBase {
    private static final String C = "pipeline_update_399";

    private static List<Map<String, Object>> stages(Object... stage) {
        List<Map<String, Object>> ret = new java.util.ArrayList<>();

        for (Object s : stage) {
            @SuppressWarnings("unchecked")
            Map<String, Object> st = (Map<String, Object>) s;
            ret.add(st);
        }

        return ret;
    }

    private void fill(Morphium m) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            try {
                new DropMongoCommand(con).setDb(m.getDatabase()).setColl(C).execute();
            } catch (Exception e) {
                // not there yet
            }
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(C)
                .setDocuments(List.of(Doc.of("_id", 1, "a", 2, "b", 3), Doc.of("_id", 2, "a", 5, "b", 7))).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private Map<String, Object> update(Morphium m, Object q, Object u, boolean multi, boolean upsert) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            return new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(C)
                .addUpdate(Doc.of("q", q, "u", u, "multi", multi, "upsert", upsert)).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private Map<String, Object> read(Morphium m, Object id) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            List<Map<String, Object>> rows = new FindCommand(con).setDb(m.getDatabase()).setColl(C).setFilter(Doc.of("_id", id)).execute();
            return rows.isEmpty() ? null : rows.get(0);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private Map<String, Object> findAndModify(Morphium m, Object id, List<Map<String, Object>> pipeline, boolean returnNew, boolean upsert) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            return new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(C).setQuery(Doc.of("_id", id)).setPipeline(pipeline)
                .setNewFlag(returnNew).setUpsert(upsert).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static int code(MorphiumDriverException e) {
        assertNotNull(e.getMongoCode(), "the refusal has the code of mongod: " + e.getMessage());
        return ((Number) e.getMongoCode()).intValue();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStageComputesFromTheFieldsOfTheDocument(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> reply = update(m, Doc.of("_id", 1), stages(Doc.of("$set", Doc.of("c", Doc.of("$add", List.of("$a", "$b"))))), false, false);
        assertEquals(1, ((Number) reply.get("n")).intValue());
        assertEquals(1, ((Number) reply.get("nModified")).intValue());
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3, "c", 5), read(m, 1));
        assertEquals(Doc.of("_id", 2, "a", 5, "b", 7), read(m, 2), "the other document is not touched");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void stagesRunOneAfterTheOtherOnEveryDocumentOfAMultiUpdate(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> reply = update(m, Doc.of(), stages(Doc.of("$set", Doc.of("c", Doc.of("$add", List.of("$a", "$b")))), Doc.of("$unset", "b"),
                                                   Doc.of("$set", Doc.of("d", Doc.of("$multiply", List.of("$c", 2))))), true, false);
        assertEquals(2, ((Number) reply.get("nModified")).intValue());
        assertEquals(Doc.of("_id", 1, "a", 2, "c", 5, "d", 10), read(m, 1));
        assertEquals(Doc.of("_id", 2, "a", 5, "c", 12, "d", 24), read(m, 2));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void replaceWithReplacesTheDocumentAndKeepsTheId(Morphium m) throws Exception {
        fill(m);
        update(m, Doc.of("_id", 1), stages(Doc.of("$replaceWith", Doc.of("_id", 1, "z", 1))), false, false);
        assertEquals(Doc.of("_id", 1, "z", 1), read(m, 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anEmptyPipelineMatchesAndChangesNothing(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> reply = update(m, Doc.of("_id", 1), List.of(), false, false);
        assertEquals(1, ((Number) reply.get("n")).intValue());
        assertEquals(0, ((Number) reply.get("nModified")).intValue());
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUpsertRunsTheStagesOnTheSeededDocument(Morphium m) throws Exception {
        fill(m);
        update(m, Doc.of("_id", 9, "a", 4), stages(Doc.of("$set", Doc.of("c", Doc.of("$add", List.of("$a", 1))))), false, true);
        assertEquals(Doc.of("_id", 9, "a", 4, "c", 5), read(m, 9));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStageThatSelectsIsRefusedWithCode72(Morphium m) throws Exception {
        fill(m);
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> update(m, Doc.of("_id", 1), stages(Doc.of("$match", Doc.of("a", 1))), false, false));
        assertEquals(72, code(e));
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStageThatIsNoDocumentIsRefusedWithCode14(Morphium m) throws Exception {
        fill(m);
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> update(m, Doc.of("_id", 1), List.of(5), false, false));
        assertEquals(14, code(e));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aPipelineCannotChangeTheId(Morphium m) throws Exception {
        fill(m);
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> update(m, Doc.of("_id", 1), stages(Doc.of("$set", Doc.of("_id", 99))), false, false));
        assertEquals(66, code(e));
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
        assertNull(read(m, 99));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUpdateThatIsNeitherObjectNorArrayIsRefusedWithCode9(Morphium m) throws Exception {
        fill(m);
        assertEquals(9, code(assertThrows(MorphiumDriverException.class, () -> update(m, Doc.of("_id", 1), 5, false, false))));
        assertEquals(9, code(assertThrows(MorphiumDriverException.class, () -> update(m, Doc.of("_id", 1), "x", false, false))));
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findAndModifyReturnsTheOldOrTheNewDocument(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> before = findAndModify(m, 1, stages(Doc.of("$set", Doc.of("c", Doc.of("$add", List.of("$a", "$b"))))), false, false);
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), before);
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3, "c", 5), read(m, 1));

        Map<String, Object> after = findAndModify(m, 2, stages(Doc.of("$set", Doc.of("c", Doc.of("$add", List.of("$a", "$b"))))), true, false);
        assertEquals(Doc.of("_id", 2, "a", 5, "b", 7, "c", 12), after);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findAndModifyWithoutAMatchReturnsNullAndUpsertInserts(Morphium m) throws Exception {
        fill(m);
        assertNull(findAndModify(m, 9, stages(Doc.of("$set", Doc.of("c", 1))), true, false));
        assertNull(read(m, 9));
        assertEquals(Doc.of("_id", 9, "c", 1), findAndModify(m, 9, stages(Doc.of("$set", Doc.of("c", 1))), true, true));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findAndModifyRefusesAStageThatSelects(Morphium m) throws Exception {
        fill(m);
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> findAndModify(m, 1, stages(Doc.of("$match", Doc.of("a", 1))), false, false));
        assertEquals(72, code(e));
    }
}
