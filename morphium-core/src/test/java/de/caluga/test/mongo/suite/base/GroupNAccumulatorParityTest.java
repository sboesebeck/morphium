package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** #698: the accumulators of $group, $bucket and $bucketAuto that look at several documents. Every expectation is MongoDB 9.0's. */
@Tag("core")
public class GroupNAccumulatorParityTest extends ExprParityTestBase {

    private static final String COLL = "group_n_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "g", "a", "v", 5, "w", 1, "o", doc("a", 1)), doc("_id", 2, "g", "a", "w", 3, "o", doc("b", 2)),
             doc("_id", 3, "g", "a", "v", null, "w", 2), doc("_id", 4, "g", "a", "v", "x", "w", 4, "o", null),
             doc("_id", 5, "g", "a", "v", 1, "w", 0, "o", doc("a", 9)), doc("_id", 6, "g", "b", "w", 7));
    }

    private static List<Object> groups(Morphium m, Object accumulator) throws Exception {
        List<Object> ret = new ArrayList<>();
        aggregate(m, COLL, List.of(op("$group", doc("_id", "$g", "r", accumulator)), op("$sort", doc("_id", 1))))
                .forEach(d -> ret.add(d.get("r")));
        return ret;
    }

    private static void group(Morphium m, Object a, Object b, String operator, Object operand) throws Exception {
        same(list(a, b), groups(m, op(operator, operand)), operator + " " + operand);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nAccumulators(Morphium m) throws Exception {
        try (m) {
            docs(m);
            Map<String, Object> two = doc("n", 2, "input", "$v");
            group(m, list(5, null), list((Object) null), "$firstN", two);
            group(m, list("x", 1), list((Object) null), "$lastN", two);
            group(m, list(1, 5), list(), "$minN", two);
            group(m, list("x", 5, 1), list(), "$maxN", doc("n", 10, "input", "$v"));
            group(m, list(5), list((Object) null), "$firstN", doc("n", 1.5, "input", "$v"));
            group(m, list(5, null), list((Object) null), "$firstN", doc("n", op("$add", list(1, 1)), "input", "$v"));
            group(m, 1, null, "$top", doc("sortBy", doc("w", 1), "output", "$v"));
            group(m, "x", null, "$bottom", doc("sortBy", doc("w", 1), "output", "$v"));
            group(m, list(1, 5, null), list((Object) null), "$topN", doc("n", 3, "sortBy", doc("w", 1), "output", "$v"));
            group(m, list(list(1, 0), list(5, 1)), list(list(null, 7)), "$topN",
                  doc("n", 2, "sortBy", doc("w", 1), "output", list("$v", "$w")));
            group(m, list(5, "x"), list((Object) null), "$bottomN", doc("n", 2, "sortBy", doc("v", 1), "output", "$v"));
            group(m, 1.0, null, "$median", doc("input", "$v", "method", "approximate"));
            group(m, list(0.0, 2.0, 4.0), list(7.0, 7.0, 7.0), "$percentile",
                  doc("input", "$w", "p", list(0, 0.5, 1), "method", "approximate"));
            group(m, list((Object) null), list((Object) null), "$percentile", doc("input", "$zz", "p", list(0.5), "method", "approximate"));
            same(list(doc("a", 9, "b", 2), doc()), groups(m, op("$mergeObjects", "$o")), "$mergeObjects");
            // n may depend on the _id of the group
            var byId = aggregate(m, COLL, List.of(op("$group", doc("_id", doc("g", "$g"), "r", op("$firstN",
                    doc("n", op("$cond", list(op("$eq", list("$g", "a")), 2, 1)), "input", "$w")))), op("$sort", doc("_id", 1))));
            same(list(1, 3), byId.get(0).get("r"), "n from _id");
            same(list(7), byId.get(1).get("r"), "n from _id");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void buckets(Morphium m) throws Exception {
        try (m) {
            docs(m);
            bucket(m, doc("a", 9), doc("b", 2), op("$mergeObjects", "$o"));
            bucket(m, 0.816496580927726, 1.699673171197595, op("$stdDevPop", "$w"));
            bucket(m, 1.0, 2.0816659994661326, op("$stdDevSamp", "$w"));
            bucket(m, list(5, null), list(null, "x"), op("$firstN", doc("n", 2, "input", "$v")));
            bucket(m, list(null, 1), list("x", null), op("$lastN", doc("n", 2, "input", "$v")));
            bucket(m, list(1), list("x"), op("$minN", doc("n", 1, "input", "$v")));
            bucket(m, list(5), list("x"), op("$maxN", doc("n", 1, "input", "$v")));
            bucket(m, 1, null, op("$top", doc("sortBy", doc("w", 1), "output", "$v")));
            bucket(m, list(1, 5), list(null, "x"), op("$topN", doc("n", 2, "sortBy", doc("w", 1), "output", "$v")));
            bucket(m, 1.0, null, op("$median", doc("input", "$v", "method", "approximate")));
        }
    }

    /** buckets over w: 0 to 2 and 3 to 7, in the order of the documents inside of each bucket for $bucket */
    private static void bucket(Morphium m, Object first, Object second, Object accumulator) throws Exception {
        var ret = aggregate(m, COLL, List.of(op("$sort", doc("_id", 1)),
                op("$bucket", doc("groupBy", "$w", "boundaries", list(0, 3, 10), "output", doc("r", accumulator)))));
        same(first, ret.get(0).get("r"), "$bucket " + accumulator);
        same(second, ret.get(1).get("r"), "$bucket " + accumulator);
        var auto = aggregate(m, COLL, List.of(op("$bucketAuto", doc("groupBy", "$w", "buckets", 2, "output", doc("r", op("$count", doc())))))) ;
        same(3, auto.get(0).get("r"), "$bucketAuto");
        aggregate(m, COLL, List.of(op("$bucketAuto", doc("groupBy", "$w", "buckets", 2, "output", doc("r", accumulator)))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void refusedSpecifications(Morphium m) throws Exception {
        try (m) {
            docs(m);
            refusedGroup(m, 7548606, "$firstN", doc("n", 0, "input", "$v"));
            refusedGroup(m, 7548606, "$maxN", doc("n", -1, "input", "$v"));
            refusedGroup(m, 7548606, "$minN", doc("n", "a", "input", "$v"));
            refusedGroup(m, 7548607, "$firstN", doc("n", "$w", "input", "$v"));
            refusedGroup(m, 5787906, "$firstN", doc("input", "$v"));
            refusedGroup(m, 5787907, "$firstN", doc("n", 1));
            refusedGroup(m, 5787901, "$firstN", doc("n", 1, "input", "$v", "x", 1));
            refusedGroup(m, 5787801, "$firstN", 5);
            refusedGroup(m, 40237, "$firstN", list(1, 2));
            refusedGroup(m, 5788005, "$top", doc("output", 1));
            refusedGroup(m, 5788004, "$top", doc("sortBy", doc("w", 1)));
            refusedGroup(m, 5788002, "$top", doc("n", 1, "sortBy", doc("w", 1), "output", 1));
            refusedGroup(m, 5788003, "$topN", doc("sortBy", doc("w", 1), "output", 1));
            refusedGroup(m, 40414, "$median", doc("input", "$v"));
            refusedGroup(m, 2, "$median", doc("input", "$v", "method", "x"));
            refusedGroup(m, 40414, "$percentile", doc("input", "$v", "method", "approximate"));
            refusedGroup(m, 7750303, "$percentile", doc("input", "$v", "p", list(2), "method", "approximate"));
            refusedGroup(m, 40415, "$median", doc("input", "$v", "p", list(1), "method", "approximate"));
            refusedGroup(m, 5911200, "$mergeObjects", "$w");
        }
    }

    private static void refusedGroup(Morphium m, int code, String operator, Object operand) {
        refusedPipeline(m, COLL, code, List.of(op("$group", doc("_id", "$g", "r", op(operator, operand)))));
    }
}
