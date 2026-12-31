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

/** #693 and MOR-228: null and missing operands */
@Tag("core")
public class ExprNullOperandParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_null_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, Doc.of("_id", 1, "n", null, "s", "x", "a", list(1, 2), "i", 3, "d", new Date(0)));
    }

    /** every operator gets a null and a missing field */
    private static void each(Morphium m, Object expected, java.util.function.Function<Object, Object> expression) throws Exception {
        check(m, COLL, expected, expression.apply("$n"));
        check(m, COLL, expected, expression.apply("$nix"));
    }

    private static void eachRefused(Morphium m, int code, java.util.function.Function<Object, Object> expression) {
        refused(m, COLL, code, expression.apply("$n"));
        refused(m, COLL, code, expression.apply("$nix"));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arithmetic(Morphium m) throws Exception {
        try (m) {
            docs(m);

            for (String name : List.of("$abs", "$ceil", "$floor", "$exp", "$ln", "$log10", "$sqrt", "$trunc", "$round", "$sin", "$cos",
                                       "$tan", "$asin", "$acos", "$atan", "$sinh", "$cosh", "$tanh", "$asinh", "$acosh", "$atanh",
                                       "$degreesToRadians", "$radiansToDegrees")) {
                each(m, null, x -> op(name, x));
            }

            for (String name : List.of("$add", "$subtract", "$multiply", "$divide", "$mod", "$pow", "$log", "$atan2")) {
                each(m, null, x -> op(name, list(1, x)));
                each(m, null, x -> op(name, list(x, 1)));
            }

            each(m, null, x -> op("$round", list("$i", x)));
            each(m, null, x -> op("$trunc", list("$i", x)));
            each(m, null, x -> op("$round", list(x, 1)));
            each(m, null, x -> op("$trunc", list(x, 1)));
            each(m, null, x -> op("$add", list("$d", x)));
        }
    }

    /** mongod looks at the operands of $add, $multiply, $concat and $concatArrays one after the other */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void leftToRight(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, null, op("$add", list("$n", "$s")));
            refused(m, COLL, 14, op("$add", list("$s", "$n")));
            refused(m, COLL, 14, op("$add", list(1, "$s")));
            refused(m, COLL, 14, op("$add", list(1, true)));
            refused(m, COLL, 14, op("$add", list(1, "$a")));
            refused(m, COLL, 14, op("$multiply", list("$s", "$n")));
            check(m, COLL, null, op("$multiply", list("$n", "$s")));
            check(m, COLL, null, op("$subtract", list("$s", "$n")));
            check(m, COLL, null, op("$divide", list("$s", "$n")));
            check(m, COLL, null, op("$concat", list("a", "$n", "$i")));
            refused(m, COLL, 16702, op("$concat", list("a", "$i", "$n")));
            check(m, COLL, null, op("$concatArrays", list("$n", "$i")));
            refused(m, COLL, 28664, op("$concatArrays", list("$i", "$n")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void strings(Morphium m) throws Exception {
        try (m) {
            docs(m);
            each(m, null, x -> op("$concat", list("a", x)));
            each(m, null, x -> op("$split", list(x, ",")));
            each(m, null, x -> op("$split", list("a", x)));

            for (String name : List.of("$trim", "$ltrim", "$rtrim")) {
                each(m, null, x -> op(name, Doc.of("input", x)));
                each(m, null, x -> op(name, Doc.of("input", " a ", "chars", x)));
            }

            each(m, "", x -> op("$toLower", x));
            each(m, "", x -> op("$toUpper", x));
            each(m, "", x -> op("$substr", list(x, 0, 1)));
            each(m, "", x -> op("$substrBytes", list(x, 0, 1)));
            each(m, "", x -> op("$substrCP", list(x, 0, 1)));
            eachRefused(m, 16034, x -> op("$substrBytes", list("abc", x, 1)));
            eachRefused(m, 16035, x -> op("$substrBytes", list("abc", 0, x)));
            eachRefused(m, 34450, x -> op("$substrCP", list("abc", x, 1)));
            eachRefused(m, 34452, x -> op("$substrCP", list("abc", 0, x)));
            eachRefused(m, 34471, x -> op("$strLenCP", x));
            eachRefused(m, 34473, x -> op("$strLenBytes", x));
            each(m, -1, x -> op("$strcasecmp", list(x, "a")));
            each(m, null, x -> op("$indexOfBytes", list(x, "a", 0, 1)));
            each(m, null, x -> op("$indexOfCP", list(x, "a", 0, 1)));
            eachRefused(m, 40092, x -> op("$indexOfBytes", list("abc", x, 0, 1)));
            eachRefused(m, 40094, x -> op("$indexOfCP", list("abc", x, 0, 1)));
            each(m, false, x -> op("$regexMatch", Doc.of("input", x, "regex", "a")));
            each(m, null, x -> op("$regexFind", Doc.of("input", x, "regex", "a")));
            each(m, list(), x -> op("$regexFindAll", Doc.of("input", x, "regex", "a")));
            each(m, null, x -> op("$replaceOne", Doc.of("input", x, "find", "a", "replacement", "b")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void dates(Morphium m) throws Exception {
        try (m) {
            docs(m);

            for (String name : List.of("$year", "$month", "$dayOfMonth", "$dayOfWeek", "$dayOfYear", "$hour", "$minute", "$second",
                                       "$millisecond", "$week", "$isoWeek", "$isoWeekYear", "$isoDayOfWeek")) {
                each(m, null, x -> op(name, x));
                each(m, null, x -> op(name, Doc.of("date", x)));
                check(m, COLL, null, op(name, Doc.of("date", "$d", "timezone", null)));
            }

            check(m, COLL, 1970, op("$year", Doc.of("date", "$d")));
            check(m, COLL, 1, op("$hour", Doc.of("date", "$d", "timezone", "+01:00")));
            check(m, COLL, 5, op("$dayOfWeek", "$d"));
            each(m, null, x -> op("$dateToString", Doc.of("date", "$d", "format", x)));
            each(m, null, x -> op("$dateToString", Doc.of("date", "$d", "timezone", x)));
            each(m, "N", x -> op("$dateToString", Doc.of("date", x, "onNull", "N", "format", null)));
            each(m, null, x -> op("$dateToParts", Doc.of("date", "$d", "timezone", x)));
            each(m, null, x -> op("$dateFromParts", Doc.of("year", x)));
            each(m, null, x -> op("$dateFromParts", Doc.of("year", 2020, "month", x)));
            each(m, null, x -> op("$dateFromParts", Doc.of("year", 2020, "timezone", x)));
            each(m, null, x -> op("$dateTrunc", Doc.of("date", "$d", "unit", "day", "binSize", x)));
            each(m, null, x -> op("$dateTrunc", Doc.of("date", "$d", "unit", "day", "timezone", x)));
            each(m, null, x -> op("$dateTrunc", Doc.of("date", "$d", "unit", "week", "startOfWeek", x)));
            each(m, null, x -> op("$dateAdd", Doc.of("startDate", "$d", "unit", "day", "amount", x)));
            each(m, null, x -> op("$dateAdd", Doc.of("startDate", "$d", "unit", "day", "amount", 1, "timezone", x)));
            each(m, null, x -> op("$dateDiff", Doc.of("startDate", x, "endDate", "$d", "unit", "day")));
            each(m, null, x -> op("$toDate", x));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arraysSetsAndBooleans(Morphium m) throws Exception {
        try (m) {
            docs(m);
            each(m, null, x -> op("$arrayElemAt", list(x, 0)));
            each(m, null, x -> op("$arrayElemAt", list("$a", x)));
            each(m, null, x -> op("$concatArrays", list("$a", x)));
            each(m, null, x -> op("$filter", Doc.of("input", x, "cond", true)));
            each(m, null, x -> op("$map", Doc.of("input", x, "in", 1)));
            each(m, null, x -> op("$reduce", Doc.of("input", x, "initialValue", 0, "in", 1)));
            each(m, null, x -> op("$indexOfArray", list(x, 1, 0, 1)));
            eachRefused(m, 9711600, x -> op("$indexOfArray", list("$a", 1, x, 1)));
            eachRefused(m, 9711600, x -> op("$indexOfArray", list("$a", 1, 0, x)));
            each(m, null, x -> op("$objectToArray", x));
            each(m, null, x -> op("$reverseArray", x));
            each(m, null, x -> op("$slice", list(x, 1)));
            each(m, null, x -> op("$slice", list("$a", x)));
            each(m, null, x -> op("$arrayToObject", x));
            each(m, null, x -> op("$first", x));
            each(m, null, x -> op("$last", x));
            each(m, null, x -> op("$zip", Doc.of("inputs", list("$a", x))));
            each(m, null, x -> op("$setUnion", list("$a", x)));
            each(m, null, x -> op("$setIntersection", list("$a", x)));
            each(m, null, x -> op("$setDifference", list("$a", x)));
            eachRefused(m, 17124, x -> op("$size", x));
            eachRefused(m, 40081, x -> op("$in", list(1, x)));
            each(m, false, x -> op("$in", list(x, "$a")));
            eachRefused(m, 34443, x -> op("$range", list(x, 2, 1)));
            eachRefused(m, 34445, x -> op("$range", list(0, x, 1)));
            eachRefused(m, 34447, x -> op("$range", list(0, 2, x)));
            eachRefused(m, 17044, x -> op("$setEquals", list("$a", x)));
            eachRefused(m, 17046, x -> op("$setIsSubset", list(x, "$a")));
            eachRefused(m, 17042, x -> op("$setIsSubset", list("$a", x)));
            each(m, false, x -> op("$and", list(x)));
            each(m, false, x -> op("$or", list(x)));
            each(m, true, x -> op("$not", list(x)));
            check(m, COLL, false, op("$not", list("$s")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nOperatorsAndStatistics(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 7, 0);
            docs(m);

            for (String name : List.of("$firstN", "$lastN", "$maxN", "$minN")) {
                eachRefused(m, 5788200, x -> op(name, Doc.of("n", 1, "input", x)));
            }

            each(m, Doc.of(), x -> op("$mergeObjects", x));
            each(m, null, x -> op("$max", x));
            each(m, null, x -> op("$min", x));
            each(m, null, x -> op("$avg", x));
            each(m, null, x -> op("$stdDevPop", x));
            each(m, 0, x -> op("$sum", x));
            each(m, 1, x -> op("$max", list(1, x)));
            each(m, 1, x -> op("$min", list(x, 1)));
            each(m, list((Object) null), x -> op("$percentile", Doc.of("input", x, "p", list(0.5), "method", "approximate")));
            each(m, null, x -> op("$median", Doc.of("input", x, "method", "approximate")));
            each(m, null, x -> op("$convert", Doc.of("input", x, "to", "int")));
        }
    }

    /** the same expressions decide what find with $expr matches */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findWithExpr(Morphium m) throws Exception {
        try (m) {
            docs(m);
            var match = List.of(Doc.of("$match", op("$expr", op("$eq", list(op("$add", list(1, "$n")), null)))));
            assertEquals(1, aggregate(m, COLL, List.<Map<String, Object>>copyOf(match)).size());
            refusedPipeline(m, COLL, 14, List.of(Doc.of("$match", op("$expr", op("$add", list(1, "$s"))))));
        }
    }
}
