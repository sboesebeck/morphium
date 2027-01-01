package de.caluga.test.mongo.suite.base;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.IndexDescription;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #697: a field path through an array collects the values of its elements, and a missing value is not null where mongod keeps them
 * apart. Every expectation is the answer of MongoDB 9.0.
 */
@Tag("core")
public class ExprArrayPathParityTest extends ExprParityTestBase {

    private static final String COLL = "array_path_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL,
             doc("_id", 1, "arr", list(doc("b", 1, "k", "x"), doc("b", 2), doc("c", 3)), "n", list(list(doc("b", 9))),
                 "m", list(doc("b", list(1, 2)), doc("b", list()), doc("b", null), 5, list(doc("b", 7))), "e", list(), "z", null),
             doc("_id", 2, "arr", doc("b", 7)),
             doc("_id", 3, "arr", list(doc("c", 1))),
             doc("_id", 4));
    }

    private static Map<String, Object> stage(String name, Object spec) {
        return op(name, spec);
    }

    private static Map<String, Object> byId(Object id) {
        return stage("$match", doc("_id", id));
    }

    private static Map<String, Object> sortById() {
        return stage("$sort", doc("_id", 1));
    }

    private static Map<String, Object> project(Object... pairs) {
        return stage("$project", doc(pairs));
    }

    private static List<Map<String, Object>> run(Morphium m, Object... stages) throws Exception {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> pipeline = (List<Map<String, Object>>) (List<?>) list(stages);
        return aggregate(m, COLL, pipeline);
    }

    /** the groups come in no particular order */
    private static void groups(List<Object> ids, List<Map<String, Object>> result) {
        assertEquals(ids.size(), result.size(), String.valueOf(result));

        for (Map<String, Object> group : result) {
            assertTrue(ids.contains(group.get("_id")), "unexpected group in " + result);
        }
    }

    /** the field "v" of the first document, which is the one with _id 1 */
    private static void v(Morphium m, Object expected, Object expression) throws Exception {
        check(m, COLL, expected, expression);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void pathsThroughArrays(Morphium m) throws Exception {
        try (m) {
            docs(m);
            v(m, list(1, 2), "$arr.b");
            v(m, list(1, 2), "$$ROOT.arr.b");
            v(m, list(1, 2), "$$CURRENT.arr.b");
            v(m, list(list(1, 2), list(), null), "$m.b");
            v(m, list(), "$e.b");
            v(m, list(), "$arr.0.b");
            v(m, list(), "$arr.nix");
            v(m, list(1, 2), op("$let", doc("vars", doc("a", "$arr"), "in", "$$a.b")));
            v(m, list(list(9)), op("$map", doc("input", "$n", "as", "x", "in", "$$x.b")));
            v(m, 3, op("$sum", "$arr.b"));
            v(m, 2, op("$size", "$arr.b"));
            v(m, true, op("$in", list(2, "$arr.b")));
            v(m, "array", op("$type", "$arr.b"));

            var all = run(m, sortById(), project("v", "$arr.b"));
            same(list(doc("_id", 1, "v", list(1, 2)), doc("_id", 2, "v", 7), doc("_id", 3, "v", list()), doc("_id", 4)), all, "project");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void missingIsNotNull(Morphium m) throws Exception {
        try (m) {
            docs(m);
            same(list(doc()), run(m, byId(1), project("_id", 0, "v", "$z.b")), "path through null");
            same(list(doc()), run(m, byId(1), project("_id", 0, "v", "$nix")), "missing");
            v(m, "missing", op("$type", "$z.b"));
            v(m, "missing", op("$type", "$nix"));
            v(m, "null", op("$type", "$z"));
            same(list(doc("x", list(1, 2), "y", list(list(1, 2), null), "o", doc())),
                 run(m, byId(1), project("_id", 0, "x", "$arr.b", "y", list("$arr.b", "$q.b"), "o", doc("p", "$nix"))), "literals");
            same(list(doc("lt", "missing")),
                 run(m, byId(2), project("_id", 0, "c", op("$cond", list(true, "$nix", 1)),
                         "l", op("$let", doc("vars", doc("x", "$nix"), "in", "$$x")),
                         "lt", op("$type", op("$let", doc("vars", doc("x", "$nix"), "in", "$$x"))))), "cond and let");
            same(list(doc("_id", 4, "w", 1)), run(m, byId(4), stage("$addFields", doc("_id", "$_id", "w", 1, "v", "$nix"))), "addFields");
            same(list(doc("_id", 2)), run(m, byId(2), stage("$addFields", doc("arr", "$nix"))), "addFields removes the field");
            same(list(doc("_id", 2, "arr", doc())), run(m, byId(2), stage("$addFields", doc("arr.b", "$nix"))), "dotted removes");
            same(list(doc("_id", 4, "x", doc())), run(m, byId(4), stage("$addFields", doc("x.y", "$nix"))), "dotted creates the parent");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void groupOfPaths(Morphium m) throws Exception {
        try (m) {
            docs(m);
            var ids = run(m, stage("$group", doc("_id", "$arr.b", "n", op("$sum", 1))));
            groups(list(null, 7, list(), list(1, 2)), ids);
            var compound = run(m, stage("$group", doc("_id", doc("a", "$arr.b", "q", "$q"), "n", op("$sum", 1))));
            groups(list(doc(), doc("a", 7), doc("a", list()), doc("a", list(1, 2))), compound);

            var res = run(m, sortById(), stage("$group", doc("_id", null, "v", op("$addToSet", "$arr.b"), "s", op("$push", "$arr.b"),
                            "p", op("$push", "$q.b"), "f", op("$first", "$q.b"), "mn", op("$min", "$arr.b"), "mx", op("$max", "$arr.b"),
                            "o", op("$push", doc("x", "$arr.b"))))).get(0);
            same(list(list(1, 2), 7, list()), res.get("s"), "$push skips missing");
            same(3, ((List<?>) res.get("v")).size(), "$addToSet");
            same(list(), res.get("p"), "$push of nothing");
            same(null, res.get("f"), "$first of missing");
            same(7, res.get("mn"), "$min");
            same(list(1, 2), res.get("mx"), "$max");
            same(list(doc("x", list(1, 2)), doc("x", 7), doc("x", list()), doc()), res.get("o"), "$push of a literal document");

            // $topN and $firstN keep a missing value as null, unlike $push
            var sbc = run(m, stage("$sortByCount", "$arr.b"), sortById());
            same(4, sbc.size(), "$sortByCount");
            var root = run(m, byId(2), stage("$group", doc("_id", "$$ROOT.arr.b")));
            same(7, root.get(0).get("_id"), "$$ROOT in _id");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void otherConsumers(Morphium m) throws Exception {
        try (m) {
            docs(m);
            var bucket = run(m, stage("$bucket", doc("groupBy", "$arr.b", "boundaries", list(0, 10), "default", "other",
                            "output", doc("ids", op("$push", "$_id")))));
            same(2, bucket.size(), "$bucket: arrays go to the default");
            same(list(2), bucket.get(0).get("ids"), "$bucket");
            refusedPipeline(m, COLL, 14, List.of(stage("$setWindowFields",
                            doc("partitionBy", "$arr.b", "output", doc("n", op("$sum", 1))))));
            refusedPipeline(m, COLL, 40228, List.of(byId(1), stage("$replaceRoot", doc("newRoot", "$arr.b"))));
            var swf = run(m, stage("$setWindowFields", doc("sortBy", doc("_id", 1), "output",
                            doc("p", doc("$push", "$arr.b", "window", doc("documents", list("unbounded", "unbounded")))))), sortById());
            same(list(list(1, 2), 7, list()), swf.get(0).get("p"), "$push in a window skips missing");

            var lookup = run(m, byId(1), stage("$lookup", doc("from", COLL, "let", doc("x", "$arr.b", "y", "$nix"), "pipeline",
                            list(stage("$limit", 1), project("_id", 0, "x", "$$x", "y", "$$y", "t", op("$type", "$$y"))), "as", "j")));
            same(list(doc("x", list(1, 2), "t", "missing")), lookup.get(0).get("j"), "$lookup let");
            v(m, true, op("$eq", list(op("$literal", list(1, 2)), "$arr.b")));
        }
    }

    /** $unwind goes through documents only: an array on the way means there is nothing to unwind */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void unwindDoesNotEnterArrays(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL,
                 doc("_id", 1, "a", list(doc("b", list(1, 2)), doc("b", 3))),
                 doc("_id", 2, "a", doc("b", list(4))),
                 doc("_id", 3, "a", doc("b", list())),
                 doc("_id", 4),
                 doc("_id", 5, "a", 5),
                 doc("_id", 6, "a", doc("b", null)),
                 doc("_id", 7, "a", doc("b", 6)),
                 doc("_id", 8, "a", list()));
            same(list(doc("_id", 2, "a", doc("b", 4)), doc("_id", 7, "a", doc("b", 6))),
                 run(m, stage("$unwind", "$a.b"), sortById()), "unwind");
            var kept = run(m, stage("$unwind", doc("path", "$a.b", "preserveNullAndEmptyArrays", true, "includeArrayIndex", "i")), sortById());
            same(list(doc("_id", 1, "a", list(doc("b", list(1, 2)), doc("b", 3)), "i", null), doc("_id", 2, "a", doc("b", 4), "i", 0L),
                      doc("_id", 3, "a", doc(), "i", null), doc("_id", 4, "i", null), doc("_id", 5, "a", 5, "i", null),
                      doc("_id", 6, "a", doc("b", null), "i", null), doc("_id", 7, "a", doc("b", 6), "i", null),
                      doc("_id", 8, "a", list(), "i", null)), kept, "preserve");
        }
    }

    /** $merge refuses an array as value of an "on" field, also one on the way to it */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void mergeOnThroughAnArray(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 0);
            String target = "array_path_merge_target";
            with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(target).execute());
            with(m, con -> new CreateIndexesCommand(con).setDb(m.getDatabase()).setColl(target)
                 .addIndex(IndexDescription.fromMaps(doc("a.b", 1), doc("unique", true))).execute());

            for (Object a : new Object[] {list(doc("b", 1)), list(), doc("b", list(1)), list(doc("c", 1))}) {
                fill(m, COLL, doc("_id", 1, "a", a));
                refusedPipeline(m, COLL, 51185, List.of(stage("$merge", doc("into", target, "on", "a.b"))));
            }
        }
    }

    /** #698: a missing "on" field is null, unless the unique index is sparse */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void mergeOnAMissingField(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 0);
            String target = "missing_on_merge_target";
            Map<String, Object> intoTarget = stage("$merge", doc("into", target, "on", "a.b"));

            for (boolean sparse : new boolean[] {false, true}) {
                with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(target).execute());
                with(m, con -> new CreateIndexesCommand(con).setDb(m.getDatabase()).setColl(target)
                     .addIndex(IndexDescription.fromMaps(doc("a.b", 1), doc("unique", true, "sparse", sparse))).execute());

                for (Object a : new Object[] {doc(), doc("b", null)}) {
                    fill(m, COLL, doc("_id", 1, "a", a));

                    if (sparse) {
                        refusedPipeline(m, COLL, 51132, List.of(intoTarget));
                    } else {
                        aggregate(m, COLL, List.of(intoTarget));
                    }
                }

                var written = with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(target).setFilter(doc()).execute());
                assertEquals(sparse ? 0 : 1, written.size(), "sparse " + sparse);
            }

            // a document without _id gets one
            with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(target).execute());
            fill(m, COLL, doc("_id", 1, "v", 1));
            aggregate(m, COLL, List.of(stage("$project", doc("_id", 0, "v", 1)), stage("$merge", doc("into", target))));
            var written = with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(target).setFilter(doc()).execute());
            assertEquals(1, written.size());
            assertNotNull(written.get(0).get("_id"));
        }
    }

    /** $densify generates at most 500000 documents */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void densifyLimit(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "x", 0));
            refusedPipeline(m, COLL, 5897900, List.of(stage("$densify", doc("field", "x", "range", doc("step", 1, "bounds", list(0, 500002))))));
        }
    }
}
