package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GetMoreMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** #701: the projection of find and the fields of findAndModify. Every expectation is MongoDB 9.0's. */
@Tag("core")
public class FindProjectionParityTest extends ExprParityTestBase {

    private static final String COLL = "find_projection_parity";
    private static final String MISSING = "find_projection_parity_missing";

    private static void seed(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "a", 1, "arr", list(1, 2, 3, 4), "b", 2, "o", list(doc("x", 1, "y", 1), doc("x", 2, "y", 2), doc("x", 2, "y", 3)),
                          "c", doc("x", 1, "y", 2, "arr", list(5, 6, 7)), "d", list(doc("e", 1, "f", 2), 3, list(doc("e", 4, "f", 5)), doc("f", 6)), "s", "s"));
    }

    private static List<Map<String, Object>> find(Morphium m, String coll, Map<String, Object> projection, Map<String, Object> filter) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(filter).setProjection(projection).execute());
    }

    /** the fields, their order and their values */
    private static void answers(Morphium m, Map<String, Object> projection, Map<String, Object> filter, Map<String, Object> expected) throws Exception {
        Map<String, Object> actual;

        try {
            actual = find(m, COLL, projection, filter).get(0);
        } catch (Exception e) {
            throw new AssertionError(projection + ": " + e.getMessage(), e);
        }

        same(expected, actual, String.valueOf(projection));
        assertEquals(new ArrayList<>(expected.keySet()), new ArrayList<>(actual.keySet()), "order of " + projection);
    }

    private static void answers(Morphium m, Map<String, Object> projection, Map<String, Object> expected) throws Exception {
        answers(m, projection, doc(), expected);
    }

    /** refused by find on the collection and on a missing one, and by findAndModify */
    private static void refusedProjection(Morphium m, int code, Map<String, Object> projection) {
        for (String coll : List.of(COLL, MISSING)) {
            MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> find(m, coll, projection, doc()), "find " + projection + " on " + coll);
            assertEquals(code, e.getMongoCode() instanceof Number n ? n.intValue() : -1, "find " + projection + " on " + coll + ": " + e.getMessage());
        }

        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> findAndModify(m, doc("_id", 1), projection, false), "fam " + projection);
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), "fam " + projection + ": " + e.getMessage());
    }

    private static Object findAndModify(Morphium m, Map<String, Object> query, Map<String, Object> fields, boolean returnNew) throws Exception {
        return with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setQuery(query)
                    .setUpdate(doc("$inc", doc("w", 1))).setNewFlag(returnNew).setFields(fields).execute());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void inclusionExclusionAndId(Morphium m) throws Exception {
        try (m) {
            seed(m);
            answers(m, doc("_id", 0, "a", 1), doc("a", 1));
            answers(m, doc("_id", false, "a", true, "b", 0.5), doc("a", 1, "b", 2));
            answers(m, doc("s", 1, "a", 1), doc("_id", 1, "a", 1, "s", "s"));
            answers(m, doc("_id", 1), doc("_id", 1));
            answers(m, doc("a", 0, "_id", 1, "arr", 0, "o", 0, "d", 0, "c", 0), doc("_id", 1, "b", 2, "s", "s"));
            answers(m, doc("_id", 0, "a", 0, "arr", 0, "o", 0, "d", 0, "c", 0), doc("b", 2, "s", "s"));
            answers(m, doc("_id", 0, "c.x", 1), doc("c", doc("x", 1)));
            answers(m, doc("c", doc("x", 1)), doc("_id", 1, "c", doc("x", 1)));
            answers(m, doc("d.e", 1), doc("_id", 1, "d", list(doc("e", 1), list(doc("e", 4)), doc())));
            answers(m, doc("d", 1, "_id", 0), doc("d", list(doc("e", 1, "f", 2), 3, list(doc("e", 4, "f", 5)), doc("f", 6))));
            answers(m, doc("d.e", 0, "arr", 0, "o", 0, "c", 0), doc("_id", 1, "a", 1, "b", 2, "d", list(doc("f", 2), 3, list(doc("f", 5)), doc("f", 6)), "s", "s"));
            answers(m, doc("s.x", 1, "nope.x", 1), doc("_id", 1));
            answers(m, doc("_id.x", 1, "a", 1), doc("a", 1));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void expressions(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 4, 4);
            seed(m);
            answers(m, doc("a", 1, "z", "$b"), doc("_id", 1, "a", 1, "z", 2));
            answers(m, doc("z", "$b", "s", 1, "y", doc("$literal", 1), "a", 1), doc("_id", 1, "a", 1, "s", "s", "z", 2, "y", 1));
            answers(m, doc("z", doc("$add", list("$a", 1))), doc("_id", 1, "z", 2));
            answers(m, doc("z", "lit"), doc("_id", 1, "z", "lit"));
            answers(m, doc("z", null), doc("_id", 1, "z", null));
            answers(m, doc("z", list(1, "$a")), doc("_id", 1, "z", list(1, 1)));
            answers(m, doc("a", "$b", "s", 1), doc("_id", 1, "s", "s", "a", 2));
            answers(m, doc("z", "$nope", "a", 1), doc("_id", 1, "a", 1));
            answers(m, doc("a", 1, "z", "$$REMOVE"), doc("_id", 1, "a", 1));
            answers(m, doc("z", "$$ROOT.a"), doc("_id", 1, "z", 1));
            answers(m, doc("_id", "$a", "a", 1), doc("a", 1, "_id", 1));
            answers(m, doc("z", doc("k", "$a")), doc("_id", 1, "z", doc("k", 1)));
            answers(m, doc("z", doc("$sum", "$arr")), doc("_id", 1, "z", 10));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void slice(Morphium m) throws Exception {
        try (m) {
            seed(m);
            Map<Object, List<Object>> slices = new java.util.LinkedHashMap<>();
            slices.put(1, list(1));
            slices.put(-2, list(3, 4));
            slices.put(0, list());
            slices.put(10, list(1, 2, 3, 4));
            slices.put(1.9, list(1));
            slices.put(-1.9, list(4));
            slices.put(list(1, 2), list(2, 3));
            slices.put(list(-2, 1), list(3));
            slices.put(list(-10, 2), list(1, 2));
            slices.put(list(10, 1), list());

            for (var e : slices.entrySet()) {
                answers(m, doc("_id", 1, "arr", doc("$slice", e.getKey())), doc("_id", 1, "arr", e.getValue()));
            }

            answers(m, doc("arr", doc("$slice", 1), "o", 0, "c", 0, "d", 0), doc("_id", 1, "a", 1, "arr", list(1), "b", 2, "s", "s"));
            answers(m, doc("_id", 0, "arr", doc("$slice", 1), "o", 0, "c", 0, "d", 0), doc("a", 1, "arr", list(1), "b", 2, "s", "s"));
            answers(m, doc("b", 1, "arr", doc("$slice", 1)), doc("_id", 1, "arr", list(1), "b", 2));
            answers(m, doc("c.x", 1, "c.arr", doc("$slice", 1)), doc("_id", 1, "c", doc("x", 1, "arr", list(5))));
            answers(m, doc("s", doc("$slice", 1), "nope", doc("$slice", 1), "a", 1), doc("_id", 1, "a", 1, "s", "s"));
            answers(m, doc("c", doc("arr", doc("$slice", -1)), "a", 1), doc("_id", 1, "a", 1, "c", doc("arr", list(7))));
            answers(m, doc("_id", 1, "arr", doc("$slice", list("$arr", 2))), doc("_id", 1, "arr", list(1, 2)));
            answers(m, doc("z", doc("$slice", list("$arr", 1, 2))), doc("_id", 1, "z", list(2, 3)));
            Map<String, Object> all = find(m, COLL, doc("c.arr", doc("$slice", 1)), doc()).get(0);
            same(doc("x", 1, "y", 2, "arr", list(5)), all.get("c"), "a slice alone keeps the other fields");
            assertEquals(8, all.size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void elemMatch(Morphium m) throws Exception {
        try (m) {
            seed(m);
            Map<String, Object> second = doc("$elemMatch", doc("x", 2));
            answers(m, doc("o", second), doc("_id", 1, "o", list(doc("x", 2, "y", 2))));
            answers(m, doc("_id", 0, "o", second), doc("o", list(doc("x", 2, "y", 2))));
            answers(m, doc("o", second, "b", 1), doc("_id", 1, "b", 2, "o", list(doc("x", 2, "y", 2))));
            answers(m, doc("o", second, "a", 0, "arr", 0, "c", 0, "d", 0), doc("_id", 1, "b", 2, "o", list(doc("x", 2, "y", 2)), "s", "s"));
            answers(m, doc("q", "$b", "arr", doc("$elemMatch", doc("$gt", 2)), "w", doc("$literal", 1), "a", 1),
                    doc("_id", 1, "a", 1, "q", 2, "arr", list(3), "w", 1));
            answers(m, doc("o", doc("$elemMatch", doc("x", 9))), doc("_id", 1));
            answers(m, doc("s", second, "nope", second), doc("_id", 1));
            answers(m, doc("arr", doc("$elemMatch", doc())), doc("_id", 1));
            answers(m, doc("_id", 1, "o", second, "arr", doc("$slice", 1)), doc("_id", 1, "arr", list(1), "o", list(doc("x", 2, "y", 2))));
            answers(m, doc("_id", 0, "o", second, "arr", doc("$slice", 1), "c", 0, "d", 0),
                    doc("a", 1, "arr", list(1), "b", 2, "o", list(doc("x", 2, "y", 2)), "s", "s"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void positional(Morphium m) throws Exception {
        try (m) {
            seed(m);
            answers(m, doc("arr.$", 1), doc("arr", doc("$gt", 1)), doc("_id", 1, "arr", list(2)));
            answers(m, doc("o.$", 1), doc("o.x", 2), doc("_id", 1, "o", list(doc("x", 2, "y", 2))));
            answers(m, doc("o.$", true, "a", 1, "_id", 0), doc("o", doc("$elemMatch", doc("y", 3))), doc("a", 1, "o", list(doc("x", 2, "y", 3))));
            answers(m, doc("o.$", 1), doc("$and", list(doc("o.x", 2), doc("o.y", 3))), doc("_id", 1, "o", list(doc("x", 2, "y", 3))));
            answers(m, doc("o.$", 1), doc("arr", 2), doc("_id", 1, "o", list(doc("x", 2, "y", 2))));
            answers(m, doc("arr.$", 1), doc("arr", doc("$in", list(3, 2))), doc("_id", 1, "arr", list(2)));
            answers(m, doc("arr.$", 1), doc("arr", doc("$all", list(3, 2))), doc("_id", 1, "arr", list(2)));
            answers(m, doc("arr.$", 1), doc("$and", list(doc("$or", list(doc("arr", 3))))), doc("_id", 1, "arr", list(3)));
            answers(m, doc("c.arr.$", 1), doc("c.arr", 6), doc("_id", 1, "c", doc("arr", list(6))));
            answers(m, doc("s.$", 1), doc("s", "s"), doc("_id", 1, "s", "s"));
            answers(m, doc("nope.$", 1), doc("a", 1), doc("_id", 1));

            for (Map<String, Object> filter : List.of(doc("a", 1), doc(), doc("$or", list(doc("o.x", 2), doc("a", 1))), doc("arr", doc("$size", 4)),
                    doc("arr", doc("$not", doc("$gt", 9))))) {
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> find(m, COLL, doc("arr.$", 1), filter), String.valueOf(filter));
                assertEquals(51246, ((Number) e.getMongoCode()).intValue(), filter + ": " + e.getMessage());
            }

            // refused only when a document is there
            assertEquals(List.of(), find(m, MISSING, doc("arr.$", 1), doc("a", 1)));

            // but $expr never goes with it
            for (String coll : List.of(COLL, MISSING)) {
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class,
                        () -> find(m, coll, doc("arr.$", 1), doc("$expr", doc("$eq", list(1, 1)), "arr", 3)));
                assertEquals(224, ((Number) e.getMongoCode()).intValue(), coll + ": " + e.getMessage());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void meta(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 4, 4);
            seed(m);
            refusedProjection(m, 17308, doc("z", doc("$meta", "bogus")));
            refusedProjection(m, 17307, doc("z", doc("$meta", 1)));
            // findAndModify takes them without a word
            for (String meta : List.of("textScore", "searchScore")) {
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> find(m, MISSING, doc("z", doc("$meta", meta)), doc()));
                assertEquals(40218, ((Number) e.getMongoCode()).intValue(), e.getMessage());
            }
            answers(m, doc("_id", 1, "z", doc("$meta", "indexKey")), doc("_id", 1));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void refusals(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 4, 4);
            seed(m);
            Map<String, Object> em = doc("$elemMatch", doc("x", 1));
            Map<String, Object> one = doc("$slice", 1);
            refusedProjection(m, 31254, doc("a", 1, "b", 0));
            refusedProjection(m, 31253, doc("a", 0, "b", 1));
            refusedProjection(m, 31254, doc("c.x", 1, "c.y", 0));
            refusedProjection(m, 31254, doc("c", doc("x", 1, "y", 0)));
            refusedProjection(m, 31249, doc("c", 1, "c.x", 1));
            refusedProjection(m, 31250, doc("c.x", 1, "c", 1));
            refusedProjection(m, 31252, doc("a", 0, "z", doc("$add", list("$a", 1))));
            refusedProjection(m, 31310, doc("a", 0, "z", "x"));
            refusedProjection(m, 16410, doc("$a", 1));
            refusedProjection(m, 16410, doc("$and", 1));
            refusedProjection(m, 16410, doc("a.$x", 1));
            refusedProjection(m, 16410, doc("z", doc("$add", list(1, 1), "$x", 1)));
            refusedProjection(m, 16410, doc("z", doc("x", 1, "$add", list(1, 1))));
            refusedProjection(m, 40352, doc("", 1));
            refusedProjection(m, 40353, doc("a.", 1));
            refusedProjection(m, 15998, doc("a..b", 1));
            refusedProjection(m, 51270, doc("a", doc()));
            refusedProjection(m, 31325, doc("a", doc("$foo", 1)));
            refusedProjection(m, 31325, doc("a", doc("$push", "$b")));
            refusedProjection(m, 16020, doc("z", doc("$eq", list(1))));

            for (Object bad : list(list(1), "a", null, doc())) {
                refusedProjection(m, 28667, doc("arr", doc("$slice", bad)));
            }

            for (Object bad : list(list(1, 0), list(1, -1), list(1, 2, 3), list("a", 1), list(1, "a"))) {
                refusedProjection(m, 28724, doc("arr", doc("$slice", bad)));
            }

            refusedProjection(m, 31252, doc("a", 0, "arr", doc("$slice", list("$arr", 1))));
            refusedProjection(m, 28667, doc("c", 1, "c.arr", one));
            refusedProjection(m, 28667, doc("c", one, "c.arr", one));
            refusedProjection(m, 31252, doc("c", 0, "c.arr", one));
            refusedProjection(m, 31250, doc("c.arr", one, "c", 1));
            refusedProjection(m, 31275, doc("c.arr", em));
            refusedProjection(m, 31275, doc("c", doc("arr", em)));
            refusedProjection(m, 31274, doc("o", doc("$elemMatch", 1)));
            refusedProjection(m, 2, doc("o", doc("$elemMatch", doc("x", doc("$foo", 1)))));
            refusedProjection(m, 2, doc("o", doc("$elemMatch", doc("$text", doc("$search", "x")))));
            refusedProjection(m, 31249, doc("o", em, "o.x", 1));
            refusedProjection(m, 31253, doc("a", 0, "o.$", 1));
            refusedProjection(m, 31395, doc("o.$", 0));
            refusedProjection(m, 31276, doc("o.$", 1, "arr.$", 1));
            refusedProjection(m, 31394, doc("o.$.x", 1));
            refusedProjection(m, 16410, doc("$", 1));
            refusedProjection(m, 31308, doc("o.$", "x"));
            refusedProjection(m, 31271, doc("o.$", one));
            refusedProjection(m, 31256, doc("o", em, "arr.$", 1));
            refusedProjection(m, 31250, doc("arr.$", 1, "arr", 1));
            MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> with(m, con -> new FindCommand(con).setDb(m.getDatabase())
                    .setColl(COLL).setProjection(doc("a", 1, "b", 0)).explain(ExplainVerbosity.queryPlanner)), "explain");
            assertEquals(31254, ((Number) e.getMongoCode()).intValue(), e.getMessage());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void fieldsOfFindAndModify(Morphium m) throws Exception {
        try (m) {
            seed(m);
            same(doc("a", 1), findAndModify(m, doc("_id", 1), doc("_id", 0, "a", 1), false), "inclusion without _id");
            same(doc("_id", 1, "arr", list(2)), findAndModify(m, doc("arr", 2), doc("arr.$", 1), false), "positional");
            same(doc("_id", 1, "o", list(doc("x", 2, "y", 2))), findAndModify(m, doc("_id", 1), doc("o", doc("$elemMatch", doc("x", 2))), true), "elemMatch");
            same(doc("_id", 1, "arr", list(4)), findAndModify(m, doc("_id", 1), doc("_id", 1, "arr", doc("$slice", -1)), true), "slice");
            same(doc("_id", 1, "z", 2), findAndModify(m, doc("_id", 1), doc("z", "$b"), false), "expression");
            MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> findAndModify(m, doc("arr", 2), doc("arr.$", 1), true));
            assertEquals(2, ((Number) e.getMongoCode()).intValue(), e.getMessage());
            assertEquals(5, find(m, COLL, doc("w", 1), doc()).get(0).get("w"), "nothing is written when the command is refused");
            e = assertThrows(MorphiumDriverException.class, () -> findAndModify(m, doc("_id", 1), doc("arr.$", 1), false));
            assertEquals(51246, ((Number) e.getMongoCode()).intValue(), e.getMessage());
            Object removed = with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setQuery(doc("_id", 1))
                                  .setRemove(true).setFields(doc("_id", 0, "b", 1)).execute());
            same(doc("b", 2), removed, "remove");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void tailableCursorProjectsTheInsertsToo(Morphium m) throws Exception {
        try (m) {
            String coll = COLL + "_capped";
            with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(coll).execute());
            MongoConnection create = m.getDriver().getPrimaryConnection(null);

            try {
                new CreateCommand(create).setDb(m.getDatabase()).setColl(coll).setCapped(true).setSize(100000).execute();
            } finally {
                m.getDriver().releaseConnection(create);
            }

            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(doc("_id", 1, "a", 1, "b", 1))).execute());
            MongoConnection con = m.getDriver().getPrimaryConnection(null);

            try {
                new FindCommand(con).setTailable(true).setAwaitData(true).setDb(m.getDatabase()).setColl(coll).setFilter(doc())
                .setProjection(doc("_id", 0, "a", 1)).executeAsync();
                Map<String, Object> cursor = cursorOf(con);
                same(list(doc("a", 1)), cursor.get("firstBatch"), "first batch");
                long id = ((Number) cursor.get("id")).longValue();
                new GetMoreMongoCommand(con).setCursorId(id).setDb(m.getDatabase()).setColl(coll).executeAsync();
                with(m, other -> new InsertMongoCommand(other).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(doc("_id", 2, "a", 2, "b", 2))).execute());
                same(list(doc("a", 2)), cursorOf(con).get("nextBatch"), "a later insert");
                new KillCursorsCommand(con).setCursorIds(id).setDb(m.getDatabase()).setColl(coll).execute();
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cursorOf(MongoConnection con) throws Exception {
        return (Map<String, Object>) con.readNextMessage(5000).getFirstDoc().get("cursor");
    }

    @Entity(collectionName = "find_projection_entity")
    public static class Projected {
        @Id
        public Integer id;
        public String name;
        public int count;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void projectionsOfTheJavaApi(Morphium m) throws Exception {
        try (m) {
            with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl("find_projection_entity").execute());
            Projected p = new Projected();
            p.id = 1;
            p.name = "n";
            p.count = 3;
            m.store(p);
            Thread.sleep(200);
            var all = m.createQueryFor(Projected.class).f("_id").eq(1).get();
            assertEquals(3, all.count);
            var noName = m.createQueryFor(Projected.class).hideFieldInProjection("name").asMapList().get(0);
            assertEquals(java.util.Set.of("_id", "count"), noName.keySet());
            var noId = m.createQueryFor(Projected.class).hideFieldInProjection("_id").asMapList().get(0);
            assertEquals(java.util.Set.of("name", "count"), noId.keySet().stream().filter(k -> !k.equals("class_name")).collect(java.util.stream.Collectors.toSet()));
            var only = m.createQueryFor(Projected.class).addProjection("name").hideFieldInProjection("_id").asMapList().get(0);
            assertEquals(java.util.Set.of("name"), only.keySet());
        }
    }
}
