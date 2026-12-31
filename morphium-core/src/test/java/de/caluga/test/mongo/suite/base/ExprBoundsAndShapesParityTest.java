package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #696: operators that gave wrong answers, or unbounded ones */
@Tag("core")
public class ExprBoundsAndShapesParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_bounds_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "s", "a.b..c..", "u", "abc\u00e9", "a", list(1, 2, 1, 2, 1), "o", doc("x", 1, "y", doc("z", 2)),
                          "arr", list(doc("b", list(1)), doc("b", 2), doc("c", 1)), "n", null));
    }

    private Object group(Morphium m, Object accumulator) throws Exception {
        return aggregate(m, COLL, List.of(Doc.of("$group", doc("_id", null, "v", accumulator)))).get(0).get("v");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void range(Morphium m) throws Exception {
        try (m) {
            docs(m);
            refused(m, COLL, 34449, op("$range", list(1, 5, 0)));
            refused(m, COLL, 34449, op("$range", list(5, 1, 0)));

            // not on a real server: the list would be 32 GB there
            if (isInMemoryBacked(m)) {
                refused(m, COLL, 146, op("$range", list(0, 2000000000)));
            }

            check(m, COLL, list(), op("$range", list(5, 1, 1)));
            check(m, COLL, list(), op("$range", list(1, 5, -1)));
            check(m, COLL, list(5, 3), op("$range", list(5, 1, -2)));
            check(m, COLL, list(1, 2, 3, 4), op("$range", list(1, 5)));
            check(m, COLL, list(2147483640, 2147483645), op("$range", list(2147483640, 2147483647, 5)));
            check(m, COLL, list(1, 2), op("$range", list(1.0, 3.0)));
            refused(m, COLL, 34443, op("$range", list("a", 3)));
            refused(m, COLL, 34443, op("$range", list(null, 3)));
            refused(m, COLL, 34445, op("$range", list(1, "a")));
            refused(m, COLL, 34447, op("$range", list(1, 5, null)));
            refused(m, COLL, 34444, op("$range", list(1.5, 3)));
            refused(m, COLL, 34446, op("$range", list(1, 3.5)));
            refused(m, COLL, 34448, op("$range", list(1, 5, 1.5)));
            refused(m, COLL, 28667, op("$range", list(1)));
            refused(m, COLL, 28667, op("$range", list(1, 2, 3, 4)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void roundAndTruncPlaces(Morphium m) throws Exception {
        try (m) {
            docs(m);

            for (String o : List.of("$round", "$trunc")) {
                check(m, COLL, 12.5, op(o, list(12.5, 100)));
                check(m, COLL, 0.0, op(o, list(12.5, -20)));
                check(m, COLL, 5L, op(o, list(5L, 100)));
                refused(m, COLL, 51083, op(o, list(12.5, 101)));
                refused(m, COLL, 51083, op(o, list(12.5, -21)));
                refused(m, COLL, 51082, op(o, list(12.5, 1.5)));
            }

            check(m, COLL, 2147483650L, op("$round", list(2147483647, -1)));
            refused(m, COLL, 51080, op("$round", list(9000000000000000000L, -19)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void multiplySplitIndexOfArrayObjectToArray(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 24, op("$multiply", list(2, 3, 4)));
            check(m, COLL, 2, op("$multiply", list(2)));
            check(m, COLL, 1, op("$multiply", list()));
            check(m, COLL, 5, op("$multiply", 5));
            check(m, COLL, null, op("$multiply", list(2, null, 3)));

            check(m, COLL, list("a", "b", "", "c", "", ""), op("$split", list("$s", ".")));
            check(m, COLL, list("a.b", "c", ""), op("$split", list("$s", "..")));
            check(m, COLL, list("a.b..c.."), op("$split", list("$s", "x")));
            check(m, COLL, list(""), op("$split", list("", ",")));
            check(m, COLL, list("a", "b"), op("$split", list("a|b", "|")));
            check(m, COLL, null, op("$split", list("$n", ".")));
            refused(m, COLL, 40087, op("$split", list("$s", "")));
            refused(m, COLL, 40086, op("$split", list("$s", 5)));

            check(m, COLL, 0, op("$indexOfArray", list("$a", 1)));
            check(m, COLL, 2, op("$indexOfArray", list("$a", 1, 1)));
            check(m, COLL, -1, op("$indexOfArray", list("$a", 1, 1, 2)));
            check(m, COLL, -1, op("$indexOfArray", list("$a", 1, 3, 2)));
            check(m, COLL, -1, op("$indexOfArray", list("$a", 1, 20)));
            check(m, COLL, -1, op("$indexOfArray", list("$a", 9)));
            check(m, COLL, 1, op("$indexOfArray", list("$a", 2.0)));
            check(m, COLL, null, op("$indexOfArray", list("$n", 1)));
            refused(m, COLL, 9711601, op("$indexOfArray", list("$a", 1, -1)));
            refused(m, COLL, 9711601, op("$indexOfArray", list("$a", 1, 0, -1)));
            refused(m, COLL, 9711600, op("$indexOfArray", list("$a", 1, "x")));
            refused(m, COLL, 9711600, op("$indexOfArray", list("$a", 1, 1.5)));
            refused(m, COLL, 40090, op("$indexOfArray", list("$s", 1)));
            refused(m, COLL, 28667, op("$indexOfArray", list("$a")));

            check(m, COLL, list(doc("k", "x", "v", 1), doc("k", "y", "v", doc("z", 2))), op("$objectToArray", "$o"));
            check(m, COLL, null, op("$objectToArray", "$n"));
            check(m, COLL, null, op("$objectToArray", "$nope"));
            refused(m, COLL, 40390, op("$objectToArray", "$a"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rootsAndLogarithms(Morphium m) throws Exception {
        try (m) {
            docs(m);
            refused(m, COLL, 28714, op("$sqrt", -1));
            refused(m, COLL, 28766, op("$ln", -1));
            refused(m, COLL, 28766, op("$ln", 0));
            refused(m, COLL, 28761, op("$log10", -1));
            refused(m, COLL, 28761, op("$log10", 0));
            refused(m, COLL, 28758, op("$log", list(-1, 2)));
            refused(m, COLL, 28759, op("$log", list(8, 1)));
            refused(m, COLL, 28759, op("$log", list(8, 0)));
            check(m, COLL, 0.0, op("$sqrt", 0));
            check(m, COLL, 3.0, op("$log", list(8, 2)));
            check(m, COLL, Double.NaN, op("$ln", Double.NaN));
            check(m, COLL, null, op("$sqrt", null));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void substrings(Morphium m) throws Exception {
        try (m) {
            docs(m);

            for (String o : List.of("$substr", "$substrBytes", "$substrCP")) {
                check(m, COLL, "12", op(o, list(12.5, 0, 2)));
                check(m, COLL, "1.5", op(o, list(new BigDecimal("1.5"), 0, 9)));
                check(m, COLL, "1e+20", op(o, list(1e20, 0, 9)));
                check(m, COLL, "2026-01-02T03:04:05.000Z", op(o, list(new Date(1767323045000L), 0, 30)));
                check(m, COLL, "", op(o, list("$n", 0, 1)));
                check(m, COLL, "", op(o, list("abc", 5, 1)));
                refused(m, COLL, 16007, op(o, list(true, 0, 1)));
                refused(m, COLL, 16007, op(o, list("$a", 0, 1)));
            }

            for (String o : List.of("$substr", "$substrBytes")) {
                check(m, COLL, "bc", op(o, list("abc", 1, -1)));
                check(m, COLL, "b", op(o, list("abc", 1.5, 1)));
                refused(m, COLL, 50752, op(o, list("abc", -1, 2)));
                refused(m, COLL, 16034, op(o, list("abc", "0", 1)));
                refused(m, COLL, 16035, op(o, list("abc", 0, "1")));
                refused(m, COLL, 28656, op(o, list("$u", 4, 1)));
                refused(m, COLL, 28657, op(o, list("$u", 3, 1)));
            }

            check(m, COLL, "\u00e9", op("$substrCP", list("$u", 3, 1)));
            refused(m, COLL, 34455, op("$substrCP", list("abc", -1, 2)));
            refused(m, COLL, 34454, op("$substrCP", list("abc", 1, -1)));
            refused(m, COLL, 34451, op("$substrCP", list("abc", 1.5, 1)));
            refused(m, COLL, 34453, op("$substrCP", list("abc", 0, 1.5)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void groupIdsAndAccumulators(Morphium m) throws Exception {
        try (m) {
            docs(m);
            refusedPipeline(m, COLL, 2, List.of(Doc.of("$group", Doc.of("_id", doc("a", op("$divide", list(1, 0)))))));
            refusedPipeline(m, COLL, 2, List.of(Doc.of("$group", Doc.of("_id", doc("a", doc("b", op("$divide", list(1, 0))))))));
            same(doc("a", doc()), aggregate(m, COLL, List.of(Doc.of("$group", Doc.of("_id", doc("a", doc()))))).get(0).get("_id"), "empty");

            requireMongo(m, 8, 1);

            // a set has no order
            assertEquals(Set.of(List.of(1), 2), new HashSet<Object>((List<?>) group(m, op("$setUnion", "$arr.b"))));
            same(list(list(1), 2), group(m, op("$concatArrays", "$arr.b")), "$concatArrays");

            for (String o : List.of("$setUnion", "$concatArrays")) {
                same(list(), group(m, op(o, "$arr.zz")), o);
                same(list(), group(m, op(o, "$nope.b")), o);
                same(list(), group(m, op(o, "$a.b")), o);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sumOfDecimalAndNonFiniteDouble(Morphium m) throws Exception {
        try (m) {
            for (Object special : List.of(Double.POSITIVE_INFINITY, Double.NaN)) {
                fill(m, COLL, doc("_id", 1, "v", new BigDecimal("1")), doc("_id", 2, "v", special));
                Object expected = org.bson.types.Decimal128.parse(special.toString());
                Map<String, Object> ret = aggregate(m, COLL,
                        List.of(Doc.of("$group", doc("_id", null, "s", op("$sum", "$v"), "a", op("$avg", "$v"))))).get(0);
                same(expected, ret.get("s"), "sum " + special);
                same(expected, ret.get("a"), "avg " + special);
            }
        }
    }
}
