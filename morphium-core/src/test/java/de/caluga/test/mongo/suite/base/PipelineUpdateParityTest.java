package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.changestream.ChangeStreamEvent;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand;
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
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    private Map<String, Object> run(Morphium m, Map<String, Object> let, Object... statements) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            UpdateMongoCommand cmd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(C);
            cmd.setUpdates(stages(statements));

            if (let != null) {
                cmd.setLet(let);
            }

            return cmd.execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private int codeOf(Morphium m, Object... statements) {
        return code(assertThrows(MorphiumDriverException.class, () -> run(m, null, statements)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aStatementOfTheWrongShapeIsRefusedBeforeAnyStatementRuns(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> good = Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("a", 9)));
        assertEquals(9, codeOf(m, good, Doc.of("q", Doc.of(), "u", "x")));
        assertEquals(14, codeOf(m, good, Doc.of("q", "x", "u", Doc.of("a", 1))));
        assertEquals(14, codeOf(m, good, Doc.of("q", Doc.of(), "u", List.of("x"))));
        assertEquals(40414, codeOf(m, good, Doc.of("q", Doc.of())));
        assertEquals(40414, codeOf(m, good, Doc.of("u", Doc.of("a", 1))));
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aMalformedStageFailsTheCommandAfterTheStatementsBeforeIt(Morphium m) throws Exception {
        fill(m);
        assertEquals(40324, codeOf(m, Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("a", 9))),
                                   Doc.of("q", Doc.of("_id", 99), "u", stages(Doc.of("$nope", 1)))));
        assertEquals(9, ((Number) read(m, 1).get("a")).intValue());
        assertEquals(40323, codeOf(m, Doc.of("q", Doc.of("_id", 99), "u", stages(Doc.of()))));
        assertEquals(40323, codeOf(m, Doc.of("q", Doc.of("_id", 99), "u", stages(Doc.of("$set", Doc.of("a", 1), "$unset", "b")))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aPipelineIsCheckedAlsoWhenNothingMatches(Morphium m) throws Exception {
        fill(m);
        Object none = Doc.of("_id", 99);
        assertEquals(168, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$set", Doc.of("c", Doc.of("$nope", 1)))))));
        assertEquals(31254, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$project", Doc.of("a", 1, "b", 0))))));
        assertEquals(17276, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$set", Doc.of("c", "$$k"))))));
        assertEquals(72, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$sort", Doc.of("a", 1))))));
        assertEquals(40272, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$set", "x")))));
        assertEquals(40414, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$replaceRoot", Doc.of())))));
        assertEquals(9, codeOf(m, Doc.of("q", none, "u", stages(Doc.of("$set", Doc.of("c", 1))), "arrayFilters", List.of(Doc.of("x", 1)))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void constantsAndLetAreVariablesOfThePipeline(Morphium m) throws Exception {
        fill(m);
        run(m, Doc.of("l", 7), Doc.of("q", Doc.of("_id", 1), "c", Doc.of("k", 5),
                                      "u", stages(Doc.of("$set", Doc.of("c", "$$k", "d", Doc.of("$add", List.of("$$l", "$a")))))));
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3, "c", 5, "d", 9), read(m, 1));
        // a constant does not hide the field of the same name
        run(m, null, Doc.of("q", Doc.of("_id", 2), "c", Doc.of("a", 100), "u", stages(Doc.of("$set", Doc.of("x", "$a", "y", "$$a")))));
        assertEquals(Doc.of("_id", 2, "a", 5, "b", 7, "x", 5, "y", 100), read(m, 2));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void literalsAndFieldValuesAreNotShared(Morphium m) throws Exception {
        fill(m);
        update(m, Doc.of(), stages(Doc.of("$set", Doc.of("z", Doc.of("$literal", Doc.of("n", 1)), "w", Doc.of("$literal", List.of(1))))), true, false);
        update(m, Doc.of("_id", 1), Doc.of("$inc", Doc.of("z.n", 5), "$push", Doc.of("w", 9)), false, false);
        assertEquals(Doc.of("n", 1), read(m, 2).get("z"));
        assertEquals(List.of(1), read(m, 2).get("w"));

        update(m, Doc.of("_id", 1), stages(Doc.of("$set", Doc.of("z2", "$z", "w2", "$w"))), false, false);
        update(m, Doc.of("_id", 1), Doc.of("$inc", Doc.of("z.n", 1), "$push", Doc.of("w", 10)), false, false);
        assertEquals(Doc.of("n", 6), read(m, 1).get("z2"));
        assertEquals(List.of(1, 9), read(m, 1).get("w2"));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void modifiedCountsOfADroppedIdAndOfAnUpsert(Morphium m) throws Exception {
        fill(m);
        assertEquals(1, ((Number) update(m, Doc.of("_id", 1), stages(Doc.of("$unset", "_id")), false, false).get("nModified")).intValue());
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
        Map<String, Object> reply = update(m, Doc.of("k", "v"), stages(Doc.of("$set", Doc.of("_id", 77))), false, true);
        assertEquals(0, ((Number) reply.get("nModified")).intValue());
        assertEquals(List.of("_id", "k"), List.copyOf(read(m, 77).keySet()));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void thePipelineChangeIsAnUpdateEventUnlessTheDocumentIsReplaced(Morphium m) throws Exception {
        fill(m);
        update(m, Doc.of("_id", 1), Doc.of("$set", Doc.of("big", "x".repeat(100), "e", Doc.of("x", 1, "y", "y".repeat(40)), "l", List.of("l".repeat(30), 2, 3))), false, false);
        List<ChangeStreamEvent> events = new CopyOnWriteArrayList<>();
        ChangeStreamMonitor monitor = new ChangeStreamMonitor(m, C, false, null);
        monitor.addListener(events::add);
        monitor.start();

        try {
            waitFor(events, () -> {
                update(m, Doc.of("_id", 2), Doc.of("$inc", Doc.of("tick", 1)), false, false);
                return !events.isEmpty();
            });
            Thread.sleep(500);
            events.clear();
            Object one = Doc.of("_id", 1);
            update(m, one, stages(Doc.of("$set", Doc.of("a", 3))), false, false);
            update(m, one, stages(Doc.of("$unset", "b")), false, false);
            update(m, one, stages(Doc.of("$set", Doc.of("a", 3))), false, false);
            update(m, one, stages(Doc.of("$set", Doc.of("e.x", 2, "l", List.of("l".repeat(30))))), false, false);
            findAndModify(m, 1, stages(Doc.of("$set", Doc.of("f", 1))), false, false);
            update(m, one, stages(Doc.of("$replaceWith", Doc.of("n", 1))), false, false);
            waitFor(events, () -> events.size() >= 5);
            Thread.sleep(500);
        } finally {
            monitor.terminate();
        }

        assertEquals(List.of("update", "update", "update", "update", "replace"), events.stream().map(ChangeStreamEvent::getOperationType).toList());
        assertDescription(events.get(0), Doc.of("a", 3), List.of(), List.of());
        assertDescription(events.get(1), Doc.of(), List.of("b"), List.of());
        assertDescription(events.get(2), Doc.of("e.x", 2), List.of(), List.of(Doc.of("field", "l", "newSize", 1)));
        assertDescription(events.get(3), Doc.of("f", 1), List.of(), List.of());
    }

    private static void assertDescription(ChangeStreamEvent event, Map<String, Object> updated, List<String> removed, List<Object> truncated) {
        Map<String, Object> description = event.getUpdateDescription();
        assertEquals(updated, description.get("updatedFields"));
        assertEquals(removed, description.get("removedFields"));
        assertEquals(truncated, description.get("truncatedArrays"));
    }

    private interface Condition {
        boolean met() throws Exception;
    }

    private static void waitFor(List<?> events, Condition condition) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;

        while (!condition.met()) {
            assertTrue(System.currentTimeMillis() < deadline, "no events: " + events);
            Thread.sleep(100);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findAndModifyNeedsExactlyOneOfUpdateAndRemove(Morphium m) throws Exception {
        fill(m);

        for (boolean remove : new boolean[] {true, false}) {
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                FindAndModifyMongoCommand cmd = new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(C).setQuery(Doc.of("_id", 1))
                    .setRemove(remove).setPipeline(remove ? stages(Doc.of("$set", Doc.of("a", 1))) : null);
                assertEquals(9, code(assertThrows(MorphiumDriverException.class, cmd::execute)), "remove=" + remove);
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }

        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void countAppliesSkipAndLimit(Morphium m) throws Exception {
        fill(m);
        assertEquals(1, count(m, 1, null));
        assertEquals(1, count(m, null, 1));
        assertEquals(2, count(m, null, -5));
        assertEquals(0, count(m, 5, 1));
    }

    private int count(Morphium m, Integer skip, Integer limit) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            CountMongoCommand cmd = new CountMongoCommand(con).setDb(m.getDatabase()).setColl(C).setQuery(Doc.of());

            if (skip != null) {
                cmd.setSkip(skip);
            }

            if (limit != null) {
                cmd.setLimit(limit);
            }

            return cmd.getCount();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private Map<String, Object> explain(Morphium m, Map<String, Object> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            ExplainCommand cmd = new ExplainCommand(con);
            cmd.setCommand(command);
            cmd.setVerbosity(ExplainCommand.ExplainVerbosity.executionStats);
            cmd.setDb(m.getDatabase()).setColl(C);
            int id = cmd.executeAsync();
            return con.readSingleAnswer(id);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    @SuppressWarnings("unchecked")
    private static int returned(Map<String, Object> explain) {
        return ((Number) ((Map<String, Object>) explain.get("executionStats")).get("nReturned")).intValue();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void explainOfAWrite(Morphium m) throws Exception {
        fill(m);
        Map<String, Object> one = Doc.of("q", Doc.of("_id", 1), "limit", 1);
        assertEquals(0, returned(explain(m, Doc.of("delete", C, "deletes", List.of(one)))));
        assertEquals(0, returned(explain(m, Doc.of("update", C, "updates", List.of(Doc.of("q", Doc.of("_id", 1), "u", stages(Doc.of("$set", Doc.of("a", 1)))))))));
        assertEquals(1, returned(explain(m, Doc.of("findAndModify", C, "query", Doc.of("_id", 1), "update", Doc.of("$set", Doc.of("a", 1))))));
        assertEquals(16, code(assertThrows(MorphiumDriverException.class, () -> explain(m, Doc.of("delete", C, "deletes", List.of(one, one))))));
        assertEquals(Doc.of("_id", 1, "a", 2, "b", 3), read(m, 1));
    }
}
