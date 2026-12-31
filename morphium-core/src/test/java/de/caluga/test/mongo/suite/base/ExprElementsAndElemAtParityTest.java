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

/** MOR-167 and MOR-228: $allElementsTrue, $anyElementTrue and $arrayElemAt */
@Tag("core")
public class ExprElementsAndElemAtParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_elements_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, Doc.of("_id", 1, "t", list(true, 1, "a"), "z", list(true, 0), "a", list(1, 2, 3), "i", 3, "n", null));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void elementsTrue(Morphium m) throws Exception {
        try (m) {
            docs(m);

            for (Object operand : list("$t", list("$t"))) {
                check(m, COLL, true, op("$allElementsTrue", operand));
                check(m, COLL, true, op("$anyElementTrue", operand));
            }

            check(m, COLL, false, op("$allElementsTrue", list("$z")));
            check(m, COLL, false, op("$allElementsTrue", list(list("a", null))));
            check(m, COLL, false, op("$anyElementTrue", list(list())));

            for (Object operand : list("$i", "$n", "$nix")) {
                refused(m, COLL, 17040, op("$allElementsTrue", list(operand)));
                refused(m, COLL, 17041, op("$anyElementTrue", list(operand)));
            }

            refused(m, COLL, 16020, op("$allElementsTrue", list(true, true)));
            refused(m, COLL, 16020, op("$anyElementTrue", list()));
            // the builders with several arguments send them as one array
            check(m, COLL, false, Expr.allElementsTrue(Expr.bool(true), Expr.bool(false), Expr.bool(true)).toQueryObject());
            check(m, COLL, true, Expr.anyElementTrue(Expr.bool(false), Expr.bool(true)).toQueryObject());
            check(m, COLL, true, Expr.allElementsTrue(Expr.field("t")).toQueryObject());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arrayElemAt(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 3, op("$arrayElemAt", list("$a", -1)));
            check(m, COLL, 1, op("$arrayElemAt", list("$a", -3L)));
            check(m, COLL, 2, op("$arrayElemAt", list("$a", 1.0)));
            check(m, COLL, 2, op("$arrayElemAt", list("$a", new BigDecimal("1"))));
            check(m, COLL, 2, Expr.arrayElemAt(Expr.field("a"), Expr.intExpr(-2)).toQueryObject());
            refused(m, COLL, 28689, op("$arrayElemAt", list("$i", 0)));
            refused(m, COLL, 28690, op("$arrayElemAt", list("$a", "0")));
            refused(m, COLL, 28691, op("$arrayElemAt", list("$a", 1.5)));
            refused(m, COLL, 28691, op("$arrayElemAt", list("$a", 3000000000L)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortByCountGroupsNumbersByValue(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, Doc.of("_id", 1, "v", 1), Doc.of("_id", 2, "v", 1L), Doc.of("_id", 3, "v", 1.0),
                 Doc.of("_id", 4, "v", new BigDecimal("1")), Doc.of("_id", 5, "v", 2));
            var res = aggregate(m, COLL, List.of(op("$sortByCount", "$v")));
            assertEquals(2, res.size(), res.toString());
            same(4, res.get(0).get("count"), "count");
            same(1, res.get(1).get("count"), "count");
        }
    }
}
