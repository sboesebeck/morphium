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

/** #693 and MOR-168: the types of numbers */
@Tag("core")
public class ExprNumberTypesParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_types_parity";

    private static BigDecimal dec(String s) {
        return new BigDecimal(s);
    }

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "i", 3, "l", 5L, "d", 2.5, "dec", dec("1.5"), "s", "x", "max", Long.MAX_VALUE,
                             "min", Long.MIN_VALUE, "a", list(2, 4, 9)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void addSubtractMultiplyMod(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 4, op("$add", list("$i", 1)));
            check(m, COLL, 8L, op("$add", list("$i", "$l")));
            check(m, COLL, 5.5, op("$add", list("$i", "$d")));
            check(m, COLL, dec("4.5"), op("$add", list("$i", "$dec")));
            check(m, COLL, 2147483648L, op("$add", list(2147483647, 1)));
            check(m, COLL, 2147483646, op("$add", list(2147483647, 1, -2)));
            check(m, COLL, 9.223372036854775807E18, op("$add", list("$max", 1)));
            check(m, COLL, dec("0.1"), op("$add", list(dec("0"), 0.1)));
            check(m, COLL, 2, op("$subtract", list("$i", 1)));
            check(m, COLL, -2L, op("$subtract", list("$i", "$l")));
            check(m, COLL, dec("1.5"), op("$subtract", list("$i", "$dec")));
            check(m, COLL, 9.223372036854775807E18, op("$subtract", list("$max", -1)));
            check(m, COLL, 9, op("$multiply", list("$i", "$i")));
            check(m, COLL, 15L, op("$multiply", list("$i", "$l")));
            check(m, COLL, 4294967294L, op("$multiply", list(2147483647, 2)));
            check(m, COLL, 1.8446744073709551614E19, op("$multiply", list("$max", 2)));
            check(m, COLL, dec("4.5"), op("$multiply", list("$i", "$dec")));
            check(m, COLL, 1, op("$mod", list(4, "$i")));
            check(m, COLL, 2L, op("$mod", list("$l", "$i")));
            check(m, COLL, 0.5, op("$mod", list("$d", 2)));
            check(m, COLL, dec("1.5"), op("$mod", list("$dec", 2)));
            refused(m, COLL, 16610, op("$mod", list("$i", 0)));
            refused(m, COLL, 16611, op("$mod", list("$s", 1)));
            refused(m, COLL, 14, op("$subtract", list("$s", 1)));
            refused(m, COLL, 14, op("$multiply", list("$s", 1)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void divideAndPow(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 2.0, op("$divide", list(4, 2)));
            check(m, COLL, dec("0.3333333333333333333333333333333333"), op("$divide", list(dec("1"), 3)));
            refused(m, COLL, 2, op("$divide", list(1, 0)));
            refused(m, COLL, 2, op("$divide", list(dec("1"), 0.0)));
            refused(m, COLL, 14, op("$divide", list("$s", 1)));
            check(m, COLL, 8, op("$pow", list(2, "$i")));
            check(m, COLL, 1099511627776L, op("$pow", list(2, 40)));
            check(m, COLL, 1.1805916207174113E21, op("$pow", list(2, 70)));
            check(m, COLL, 0.5, op("$pow", list(2, -1)));
            check(m, COLL, 125L, op("$pow", list("$l", "$i")));
            check(m, COLL, dec("2.25"), op("$pow", list("$dec", 2)));
            refused(m, COLL, 28764, op("$pow", list(0, -1)));
            refused(m, COLL, 28762, op("$pow", list("$s", 2)));
            refused(m, COLL, 28763, op("$pow", list(2, "$s")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void absCeilFloorTruncRound(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 3, op("$abs", -3));
            check(m, COLL, 5L, op("$abs", "$l"));
            check(m, COLL, 2147483648L, op("$abs", Integer.MIN_VALUE));
            refused(m, COLL, 28680, op("$abs", "$min"));
            refused(m, COLL, 28765, op("$abs", "$s"));

            for (String name : List.of("$ceil", "$floor", "$trunc", "$round")) {
                check(m, COLL, 3, op(name, "$i"));
                check(m, COLL, 5L, op(name, "$l"));
            }

            check(m, COLL, 3.0, op("$ceil", "$d"));
            check(m, COLL, 2.0, op("$floor", "$d"));
            check(m, COLL, 2.0, op("$trunc", "$d"));
            check(m, COLL, -1.0, op("$trunc", list(-1.7, 0)));
            check(m, COLL, dec("2"), op("$ceil", "$dec"));
            check(m, COLL, dec("1"), op("$floor", "$dec"));
            check(m, COLL, 1200, op("$trunc", list(1234, -2)));
            check(m, COLL, dec("1.2"), op("$trunc", list(dec("1.259"), 1)));
            check(m, COLL, dec("1.2"), op("$round", list(dec("1.25"), 1)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sumAndAvg(Morphium m) throws Exception {
        try (m) {
            docs(m);

            for (Object operand : list("$i", list("$i"))) {
                check(m, COLL, 3, op("$sum", operand));
                check(m, COLL, 3.0, op("$avg", operand));
            }

            check(m, COLL, 5L, op("$sum", "$l"));
            check(m, COLL, 2.5, op("$sum", "$d"));
            check(m, COLL, dec("1.5"), op("$sum", "$dec"));
            check(m, COLL, dec("1.5"), op("$avg", "$dec"));
            check(m, COLL, 0, op("$sum", "$s"));
            check(m, COLL, null, op("$avg", "$s"));
            check(m, COLL, 0, op("$sum", list()));
            check(m, COLL, null, op("$avg", list()));
            check(m, COLL, 15, op("$sum", "$a"));
            check(m, COLL, 5.0, op("$avg", list("$a")));
            // with several operands an array does not count
            check(m, COLL, 3, op("$sum", list("$a", "$i")));
            check(m, COLL, 3.0, op("$avg", list("$a", "$i")));
            check(m, COLL, 3.0, op("$avg", list("$i", "$s")));
            check(m, COLL, 2147483648L, op("$sum", list(2147483647, 1)));
            check(m, COLL, 2147483643, op("$sum", list(2147483647, 1, -5)));
            check(m, COLL, 0.6, op("$sum", list(0.1, 0.2, 0.3)));
            check(m, COLL, dec("2.5"), op("$avg", list(dec("3"), 2)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void accumulators(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, Doc.of("_id", 1, "i", 2147483647, "s", 1, "d", 0.1), Doc.of("_id", 2, "i", 1, "s", 2, "d", 0.2),
                 Doc.of("_id", 3, "i", 1, "s", 3, "d", 0.3, "x", "x"));
            var res = aggregate(m, COLL, List.of(Doc.of("$group", doc("_id", null, "i", op("$sum", "$i"), "s", op("$sum", "$s"),
                    "one", op("$sum", 1), "d", op("$sum", "$d"), "nix", op("$sum", "$nix"), "avg", op("$avg", "$s"),
                    "none", op("$avg", "$x"))))).get(0);
            same(doc("i", 2147483649L, "s", 6, "one", 3, "d", 0.6, "nix", 0, "avg", 2.0, "none", null, "_id", null), res, "$group");

            var output = doc("s", op("$sum", "$s"), "nix", op("$sum", "$nix"), "avg", op("$avg", "$nix"), "max", op("$max", "$x"),
                                "min", op("$min", "$d"), "n", op("$sum", 1));

            for (var stage : List.of(op("$bucket", Doc.of("groupBy", "$_id", "boundaries", list(0, 10), "output", output)),
                                     op("$bucketAuto", Doc.of("groupBy", "$_id", "buckets", 1, "output", output)))) {
                var bucket = aggregate(m, COLL, List.of(stage)).get(0);
                bucket.remove("_id");
                same(doc("s", 6, "nix", 0, "avg", null, "max", "x", "min", 0.1, "n", 3), bucket, stage.toString());
            }

            var window = aggregate(m, COLL, List.of(op("$setWindowFields", Doc.of("sortBy", Doc.of("_id", 1), "output",
                    Doc.of("sw", op("$sum", "$s"), "aw", op("$avg", "$s"), "nw", op("$avg", "$nix")))))).get(0);
            same(6, window.get("sw"), "window $sum");
            same(2.0, window.get("aw"), "window $avg");
            same(null, window.get("nw"), "window $avg of nothing");
        }
    }
}
