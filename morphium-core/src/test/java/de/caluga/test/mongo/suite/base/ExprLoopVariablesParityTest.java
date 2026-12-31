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

/** #628: the index of $map, $filter and $reduce, and the names of $reduce */
@Tag("core")
public class ExprLoopVariablesParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_loop_parity";

    private static Map<String, Object> map(Object... spec) {
        return op("$map", doc(spec));
    }

    private static Map<String, Object> reduce(Object... spec) {
        return op("$reduce", doc(spec));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void indexAndAliases(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 3);
            fill(m, COLL, Doc.of("_id", 1, "a", list(8, 9)));
            check(m, COLL, list(0, 1), map("input", "$a", "in", "$$IDX"));
            check(m, COLL, list(0, 1), map("input", "$a", "arrayIndexAs", "i", "in", "$$i"));
            check(m, COLL, list(8), op("$filter", doc("input", "$a", "cond", op("$eq", list("$$IDX", 0)))));
            check(m, COLL, list(9), op("$filter", doc("input", "$a", "arrayIndexAs", "i", "cond", op("$eq", list("$$i", 1)))));
            check(m, COLL, 17, reduce("input", "$a", "initialValue", 0, "as", "e", "valueAs", "s", "in", op("$add", list("$$s", "$$e"))));
            check(m, COLL, 1, reduce("input", "$a", "initialValue", 0, "in", op("$add", list("$$value", "$$IDX"))));
            check(m, COLL, 1, reduce("input", "$a", "initialValue", 0, "arrayIndexAs", "i", "in", op("$add", list("$$value", "$$i"))));

            // an inner loop hides only the names it declares itself
            check(m, COLL, list(list(8, 8), list(10, 10)), map("input", "$a", "as", "x", "arrayIndexAs", "i",
                    "in", map("input", "$a", "as", "y", "arrayIndexAs", "j", "in", op("$add", list("$$x", "$$i")))));
            check(m, COLL, list(list(0, 0), list(1, 1)), map("input", "$a", "in",
                    map("input", "$a", "as", "y", "arrayIndexAs", "j", "in", "$$IDX")));
            check(m, COLL, list(list(8, 8), list(9, 9)), map("input", "$a", "in", map("input", "$a", "as", "y", "in", "$$this")));

            refused(m, COLL, 17276, map("input", "$a", "arrayIndexAs", "i", "in", "$$IDX"));
            refused(m, COLL, 17276, map("input", "$a", "as", "x", "in", "$$this"));
            refused(m, COLL, 17276, reduce("input", "$a", "initialValue", 0, "valueAs", "s", "in", "$$value"));
            refused(m, COLL, 17276, reduce("input", "$a", "initialValue", 0, "as", "e", "in", "$$this"));
            refused(m, COLL, 17276, "$$IDX");
            refused(m, COLL, 9375801, map("input", "$a", "as", "i", "arrayIndexAs", "i", "in", 1));
            refused(m, COLL, 9298401, reduce("input", "$a", "initialValue", 0, "as", "e", "valueAs", "e", "in", 1));
            refused(m, COLL, 9, map("input", "$a", "as", "IDX", "in", 1));
            refused(m, COLL, 9, map("input", "$a", "arrayIndexAs", "1", "in", 1));
            refused(m, COLL, 9, op("$let", doc("vars", Doc.of("IDX", 1), "in", 1)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void builders(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 3);
            fill(m, COLL, Doc.of("_id", 1, "a", list(8, 9)));
            Expr a = Expr.field("a");
            check(m, COLL, list(0, 1), Expr.map(a, null, Expr.string("i"), Expr.field("$$i")).toQueryObject());
            check(m, COLL, list(8), Expr.filter(a, null, "i", Expr.eq(Expr.field("$$i"), Expr.intExpr(0)), null).toQueryObject());
            check(m, COLL, list(8), Expr.filter(a, "x", null, Expr.bool(true), Expr.intExpr(1)).toQueryObject());
            check(m, COLL, 18, Expr.reduce(a, Expr.intExpr(0), Expr.add(Expr.field("$$s"), Expr.field("$$e"), Expr.field("$$i")),
                    "e", "s", "i").toQueryObject());
        }
    }
}
