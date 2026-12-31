package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #698: dotted field names in the stages that build documents. Every expectation is the answer of MongoDB 9.0. */
@Tag("core")
public class DottedFieldNamesParityTest extends ExprParityTestBase {

    private static final String COLL = "dotted_names_parity";

    private static List<Map<String, Object>> run(Morphium m, Object... stages) throws Exception {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> pipeline = (List<Map<String, Object>>) (List<?>) list(stages);
        return aggregate(m, COLL, pipeline);
    }

    /** the field names of the document at the path, in their order */
    private static List<String> keys(Object document, String... path) {
        Object current = document;

        for (String part : path) {
            current = ((Map<?, ?>) current).get(part);
        }

        List<String> ret = new ArrayList<>();
        ((Map<?, ?>) current).keySet().forEach(k -> ret.add(k.toString()));
        return ret;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void orderOfFields(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "m", doc("z", 1, "y", 2, "x", 3, "w", 4, "b", 5, "a", 6),
                              "o", doc("q", 1, "c", 2, "k", 3, "a", 4)));
            var removed = run(m, op("$addFields", doc("m.x", "$nix"))).get(0);
            assertEquals(List.of("z", "y", "w", "b", "a"), keys(removed, "m"), "a missing value removes the field only");
            var merged = run(m, op("$group", doc("_id", null, "v", op("$mergeObjects", "$m"), "w", op("$mergeObjects", "$o")))).get(0);
            assertEquals(List.of("z", "y", "x", "w", "b", "a"), keys(merged, "v"), "$mergeObjects accumulator");
            assertEquals(List.of("q", "c", "k", "a"), keys(merged, "w"), "$mergeObjects accumulator");
            var expression = run(m, op("$project", doc("_id", 0, "v", op("$mergeObjects", list("$m", "$o"))))).get(0);
            assertEquals(List.of("z", "y", "x", "w", "b", "a", "q", "c", "k"), keys(expression, "v"), "$mergeObjects expression");
            var id = run(m, op("$group", doc("_id", doc("z", "$m.z", "a", "$m.a", "k", "$o.k")))).get(0);
            assertEquals(List.of("z", "a", "k"), keys(id, "_id"), "compound _id");
        }
    }

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "a", list(doc("b", 1, "c", 2), 5, list(doc("b", 3, "c", 4), 6), doc("c", 7), null),
                          "s", 5, "n", null, "m", doc("z", 1, "y", 2), "e", list(), "o", doc()));
    }

    /** the result of the stage, without _id */
    private static void project(Morphium m, Map<String, Object> expected, Map<String, Object> spec) throws Exception {
        Map<String, Object> withoutId = doc("_id", 0);
        withoutId.putAll(spec);
        same(expected, run(m, op("$project", withoutId)).get(0), "$project " + spec);
    }

    /** one field of the result of the stage */
    private static void field(Morphium m, String name, Object expected, Map<String, Object> stage) throws Exception {
        same(expected, run(m, stage).get(0).get(name), String.valueOf(stage));
    }

    private static Object seven() {
        return doc("$literal", 1);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void inclusion(Morphium m) throws Exception {
        try (m) {
            docs(m);
            project(m, doc("a", list(doc("b", 1), list(doc("b", 3)), doc())), doc("a.b", 1));
            project(m, doc(), doc("s.x", 1));
            project(m, doc(), doc("n.x", 1));
            project(m, doc("m", doc()), doc("m.nix", 1));
            project(m, doc("e", list()), doc("e.x", 1));
            project(m, doc(), doc("nix.x", 1));
            project(m, doc("a", list(doc("b", 1), list(doc("b", 3)), doc()), "m", doc("z", 1)), doc("m", doc("z", 1), "a", doc("b", 1)));
            same(doc("_id", 1, "m", doc("y", 2)), run(m, op("$project", doc("m.y", 1))).get(0), "_id stays");
            var ordered = run(m, op("$project", doc("_id", 0, "m.y", 1, "s", 1, "a.c", 1))).get(0);
            assertEquals(List.of("a", "s", "m"), keys(ordered), "included fields keep the order of the document");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void exclusion(Morphium m) throws Exception {
        try (m) {
            docs(m);
            var expected = list(doc("c", 2), 5, list(doc("c", 4), 6), doc("c", 7), null);
            field(m, "a", expected, op("$project", doc("a.b", 0, "m", 0)));
            field(m, "a", expected, op("$unset", "a.b"));
            field(m, "a", expected, op("$unset", list("a.b")));
            field(m, "s", 5, op("$project", doc("s.x", 0)));
            field(m, "s", 5, op("$unset", "s.x"));
            field(m, "m", doc("z", 1), op("$project", doc("m", doc("y", 0))));
            same(run(m).get(0), run(m, op("$unset", "nix.x")).get(0), "nothing to remove");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void computed(Morphium m) throws Exception {
        try (m) {
            docs(m);
            Map<String, Object> x = doc("x", 1);
            project(m, doc("a", list(x, x, list(x, x), x, x)), doc("a.x", seven()));
            project(m, doc("s", x), doc("s.x", seven()));
            project(m, doc("n", doc("x", 5)), doc("n.x", "$s"));
            project(m, doc("nix", doc("x", 5)), doc("nix.x", "$s"));
            project(m, doc("q", doc()), doc("q.x", "$zz"));
            project(m, doc("a", list(doc(), doc(), list(doc(), doc()), doc(), doc())), doc("a.x", "$zz"));
            Map<String, Object> path = doc("x", list(1));
            project(m, doc("a", list(path, path, list(path, path), path, path)), doc("a.x", "$a.b"));
            project(m, doc("e", list()), doc("e.x", "$s"));
            project(m, doc("m", doc("z", 1, "k", 5)), doc("m.z", 1, "m.k", "$s"));
            project(m, doc("m", doc("z", 1, "k", 5)), doc("m.k", "$s", "m.z", 1));
            project(m, doc("m", doc("z", 1, "k", 5)), doc("m", doc("k", "$s", "z", 1)));
            project(m, doc("m", doc("k", doc("j", 5))), doc("m", doc("k", doc("j", "$s"))));
            project(m, doc("m", doc("k", 3)), doc("m", doc("k", doc("$add", list(1, 2)))));
            project(m, doc("m", doc()), doc("m", doc("x.y", 1)));
            same(doc("_id", doc("x", 5)), run(m, op("$project", doc("_id.x", "$s"))).get(0), "_id.x");
            var ordered = run(m, op("$project", doc("_id", 0, "x", "$s", "s", 1, "m.z", "$s", "a", 1))).get(0);
            assertEquals(List.of("a", "s", "m", "x"), keys(ordered), "computed fields come last");
            var inner = run(m, op("$project", doc("_id", 0, "m.k", "$s", "m.y", 1, "m.z", 1))).get(0);
            assertEquals(List.of("z", "y", "k"), keys(inner, "m"), "also inside of a document");
            var moved = run(m, op("$project", doc("_id", 0, "n", "$s", "s", 1, "m", 1))).get(0);
            assertEquals(List.of("s", "m", "n"), keys(moved), "a computed field that existed");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void addFields(Morphium m) throws Exception {
        try (m) {
            docs(m);
            Map<String, Object> x = doc("x", 1);
            var intoArray = list(doc("b", 1, "c", 2, "x", 1), x, list(doc("b", 3, "c", 4, "x", 1), x), doc("c", 7, "x", 1), x);
            field(m, "a", intoArray, op("$addFields", doc("a.x", 1)));
            field(m, "a", intoArray, op("$set", doc("a", doc("x", 1))));
            field(m, "s", x, op("$addFields", doc("s.x", 1)));
            field(m, "s", x, op("$addFields", doc("s", doc("x", 1))));
            field(m, "n", x, op("$addFields", doc("n.x", 1)));
            field(m, "e", list(), op("$addFields", doc("e.x", 1)));
            field(m, "a", list(doc("c", 2), doc(), list(doc("c", 4), doc()), doc("c", 7), doc()), op("$addFields", doc("a.b", "$zz")));
            field(m, "s", doc(), op("$addFields", doc("s.x", "$zz")));
            field(m, "m", doc("z", 1, "y", 2, "a", 1), op("$addFields", doc("m", doc("a", 1))));
            field(m, "m", doc(), op("$addFields", doc("m", doc())));
            field(m, "m", doc("a", 1), op("$addFields", doc("m", doc("$literal", doc("a", 1)))));
            field(m, "m", doc("y", 2), op("$addFields", doc("m", doc("z", "$zz"))));
            field(m, "m", list(doc("k", 5)), op("$addFields", doc("m", list(doc("k", "$s", "j", "$zz")))));
            field(m, "new", doc("a", doc("b", 5)), op("$addFields", doc("new.a.b", "$s")));
            var changed = run(m, op("$addFields", doc("m.z", 9, "new", "$m.z", "m.a", 1))).get(0);
            assertEquals(List.of("_id", "a", "s", "n", "m", "e", "o", "new"), keys(changed), "order");
            assertEquals(List.of("z", "y", "a"), keys(changed, "m"), "order");
            same(1, changed.get("new"), "expressions see the document before the stage");
            // the stored document is untouched
            same(doc("_id", 1, "a", list(doc("b", 1, "c", 2), 5, list(doc("b", 3, "c", 4), 6), doc("c", 7), null),
                     "s", 5, "n", null, "m", doc("z", 1, "y", 2), "e", list(), "o", doc()), run(m).get(0), "input");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void refusedSpecifications(Morphium m) throws Exception {
        try (m) {
            docs(m);
            refused(m, 31249, op("$project", doc("a", 1, "a.b", 1)));
            refused(m, 31250, op("$project", doc("a.b", 1, "a", 1)));
            refused(m, 31250, op("$project", doc("a.b", "$s", "a", "$s")));
            refused(m, 31250, op("$project", doc("a.b", 0, "a", 0)));
            refused(m, 31250, op("$project", doc("a", doc("b", 1), "a.b", 1)));
            refused(m, 31250, op("$project", doc("a", doc("b", 1, "c", 1), "a.c", 1)));
            refused(m, 40176, op("$addFields", doc("a", 1, "a.b", 1)));
            refused(m, 40176, op("$addFields", doc("a.b", 1, "a", 1)));
            refused(m, 40176, op("$set", doc("a", doc("b", 1), "a.b", 1)));
            refused(m, 31249, op("$unset", list("a", "a.b")));
            refused(m, 31250, op("$unset", list("a.b", "a")));
            refused(m, 15998, op("$project", doc("a..b", 1)));
            refused(m, 16410, op("$project", doc("a.$b", 1)));
            refused(m, 40353, op("$project", doc("a.", 1)));
            refused(m, 16410, op("$addFields", doc("$a", 1)));
            refused(m, 51270, op("$project", doc("m", doc())));
            refused(m, 40183, op("$addFields", doc("m", doc("q.r", 1))));
            refused(m, 31002, op("$unset", 5));
            refused(m, 31119, op("$unset", list()));
            refused(m, 31120, op("$unset", list(5)));
        }
    }

    private static void refused(Morphium m, int code, Map<String, Object> stage) {
        refusedPipeline(m, COLL, code, List.of(stage));
    }
}
