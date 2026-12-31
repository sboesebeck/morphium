package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #627: $setUnion and $concatArrays as accumulators */
@Tag("core")
public class GroupArrayAccumulatorParityTest extends ExprParityTestBase {

    private static final String COLL = "group_array_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, Doc.of("_id", 1, "k", 1, "a", list(8, 9)), Doc.of("_id", 2, "k", 1, "a", list(9, 10)),
             Doc.of("_id", 3, "k", 2, "a", list(1)), Doc.of("_id", 4, "k", 2), Doc.of("_id", 5, "k", 3, "a", null));
    }

    private static List<Map<String, Object>> group(Object accumulator, Object... ids) {
        return List.of(Doc.of("$match", Doc.of("_id", Doc.of("$in", list(ids)))), Doc.of("$sort", Doc.of("_id", 1)),
                       Doc.of("$group", Doc.of("_id", "$k", "r", accumulator)), Doc.of("$sort", Doc.of("_id", 1)));
    }

    /** the order of $setUnion is not defined, so it is sorted here */
    private static Object sorted(Object o) {
        return ((List<?>) o).stream().sorted().collect(java.util.stream.Collectors.toList());
    }

    /** #697: what mongod refuses as an accumulator, also without documents */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void accumulatorChecks(Morphium m) throws Exception {
        try (m) {
            docs(m);
            Map<Object, Object> refused = new java.util.LinkedHashMap<>();

            for (String name : List.of("$abs", "$add", "$toString", "$literal", "$nope", "$concat")) {
                refused.put(op(name, 1), 15952);
            }

            refused.put(1, 40234);
            refused.put("$a", 40234);
            refused.put(doc(), 40234);
            refused.put(doc("a", 1), 40234);
            refused.put(doc("$sum", 1, "$avg", 1), 40238);
            refused.put(doc("$sum", 1, "a", 1), 40238);
            refused.put(op("$count", 1), 14);
            refused.put(op("$count", doc("a", 1)), 14);
            refused.put(op("$count", list()), 40237);

            for (var e : refused.entrySet()) {
                int code = (Integer) e.getValue();

                for (String coll : List.of(COLL, "group_no_such_collection")) {
                    refusedPipeline(m, coll, code, List.of(op("$group", doc("_id", null, "v", e.getKey()))));
                    refusedPipeline(m, coll, code, List.of(op("$bucket", doc("groupBy", "$_id", "boundaries", list(0, 10),
                                    "output", doc("v", e.getKey())))));
                    refusedPipeline(m, coll, code, List.of(op("$bucketAuto", doc("groupBy", "$_id", "buckets", 1,
                                    "output", doc("v", e.getKey())))));
                }
            }

            refusedPipeline(m, COLL, 40235, List.of(op("$group", doc("_id", null, "a.b", op("$sum", 1)))));
            refusedPipeline(m, COLL, 40236, List.of(op("$group", doc("_id", null, "$v", op("$sum", 1)))));
            refusedPipeline(m, COLL, 15947, List.of(op("$group", 1)));
            refusedPipeline(m, COLL, 15952, List.of(op("$match", doc("_id", 99)), op("$group", doc("_id", null, "v", op("$abs", 1)))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void countAccumulator(Morphium m) throws Exception {
        try (m) {
            docs(m);
            var output = doc("v", op("$count", doc()));
            same(5, aggregate(m, COLL, List.of(op("$group", doc("_id", null, "v", op("$count", doc()))))).get(0).get("v"), "$group");

            for (var stage : List.of(op("$bucket", doc("groupBy", "$_id", "boundaries", list(0, 10), "output", output)),
                                     op("$bucketAuto", doc("groupBy", "$_id", "buckets", 1, "output", output)))) {
                same(5, aggregate(m, COLL, List.of(stage)).get(0).get("v"), stage.toString());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void group(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 1);
            docs(m);
            var union = aggregate(m, COLL, group(op("$setUnion", "$a"), 1, 2, 3));
            same(list(8, 9, 10), sorted(union.get(0).get("r")), "setUnion");
            same(list(1), union.get(1).get("r"), "setUnion of the second group");
            var concat = aggregate(m, COLL, group(op("$concatArrays", "$a"), 1, 2, 3, 4));
            same(list(8, 9, 9, 10), concat.get(0).get("r"), "concat");
            same(list(1), concat.get(1).get("r"), "missing is skipped");
            same(list(), aggregate(m, COLL, group(op("$concatArrays", "$a"), 4)).get(0).get("r"), "only missing");
            same(list(), aggregate(m, COLL, group(op("$setUnion", "$nix"), 1)).get(0).get("r"), "only missing");
            same(list(1, 1, 1, 1), aggregate(m, COLL, group(op("$concatArrays", op("$literal", list(1, 1))), 1, 2)).get(0).get("r"),
                 "a literal array");

            for (String name : List.of("$setUnion", "$concatArrays")) {
                refusedPipeline(m, COLL, 14, group(op(name, "$a"), 5));
                refusedPipeline(m, COLL, 14, group(op(name, "$_id"), 1));
                refusedPipeline(m, COLL, 40237, group(op(name, list("$a")), 1));
                refusedPipeline(m, COLL, 40237, group(op(name, list("$a")), 99));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void bucketAndWindow(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 1);
            docs(m);
            var match = Doc.of("$match", Doc.of("_id", Doc.of("$lt", 5)));
            var output = Doc.of("r", op("$concatArrays", "$a"), "u", op("$setUnion", "$a"));

            for (var stage : List.of(op("$bucket", Doc.of("groupBy", "$_id", "boundaries", list(0, 10), "output", output)),
                                     op("$bucketAuto", Doc.of("groupBy", "$_id", "buckets", 1, "output", output)))) {
                var res = aggregate(m, COLL, List.of(match, stage)).get(0);
                same(list(8, 9, 9, 10, 1), res.get("r"), stage.toString());
                same(list(1, 8, 9, 10), sorted(res.get("u")), stage.toString());
            }

            refusedPipeline(m, COLL, 14, List.of(op("$bucket", Doc.of("groupBy", "$_id", "boundaries", list(0, 10), "output", output))));
            refusedPipeline(m, COLL, 40237, List.of(match,
                            op("$bucket", Doc.of("groupBy", "$_id", "boundaries", list(0, 10), "output", Doc.of("r", op("$setUnion", list("$a")))))));

            var windows = aggregate(m, COLL, List.of(match, op("$setWindowFields", Doc.of("sortBy", Doc.of("_id", 1), "output",
                    Doc.of("u", Doc.of("$setUnion", "$a", "window", Doc.of("documents", list("unbounded", "current"))),
                           "c", Doc.of("$concatArrays", "$a", "window", Doc.of("documents", list(1, "unbounded"))),
                           "r", Doc.of("$concatArrays", "$a", "window", Doc.of("range", list(0, 1))))))));
            same(list(8, 9), sorted(windows.get(0).get("u")), "first window");
            same(list(1, 8, 9, 10), sorted(windows.get(3).get("u")), "last window");
            same(list(9, 10, 1), windows.get(0).get("c"), "documents window");
            same(list(), windows.get(3).get("c"), "empty window");
            same(list(8, 9, 9, 10), windows.get(0).get("r"), "range window");
            refusedPipeline(m, COLL, 14, List.of(op("$setWindowFields", Doc.of("sortBy", Doc.of("_id", 1), "output",
                            Doc.of("u", op("$setUnion", "$a"))))));
        }
    }
}
