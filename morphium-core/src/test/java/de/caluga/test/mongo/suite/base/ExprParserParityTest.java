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

/** #692: an operator document as the only operand, and a raw $filter */
@Tag("core")
public class ExprParserParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_parser_parity";

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void operatorAsOnlyOperand(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, Doc.of("_id", 1, "a", list(1, 2), "t", list(true, true)));
            check(m, COLL, 2, op("$abs", op("$add", list(-3, 1))));
            check(m, COLL, 3, op("$size", op("$setUnion", list("$a", list(9)))));
            check(m, COLL, 6, op("$sum", op("$map", Doc.of("input", "$a", "as", "x", "in", op("$multiply", list("$$x", 2))))));
            check(m, COLL, 1.5, op("$avg", op("$map", Doc.of("input", "$a", "as", "x", "in", "$$x"))));
            check(m, COLL, true, op("$allElementsTrue", op("$map", Doc.of("input", "$t", "as", "x", "in", "$$x"))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawFilter(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, Doc.of("_id", 1, "a", list(1, 2, 3)));
            check(m, COLL, list(2, 3), op("$filter", Doc.of("input", "$a", "as", "x", "cond", op("$gt", list("$$x", 1)))));
            check(m, COLL, list(2, 3), op("$filter", Doc.of("input", "$a", "cond", op("$gt", list("$$this", 1)))));
            check(m, COLL, list(2, 3), Expr.filter(Expr.field("a"), "x", Expr.gt(Expr.field("$$x"), Expr.intExpr(1))).toQueryObject());
            check(m, COLL, null, op("$filter", Doc.of("input", "$nix", "cond", true)));
            refused(m, COLL, 28651, op("$filter", Doc.of("input", "x", "cond", true)));
            refused(m, COLL, 28650, op("$filter", Doc.of("input", "$a")));
            refused(m, COLL, 28647, op("$filter", Doc.of("input", "$a", "cond", true, "nope", 1)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void filterLimit(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 6, 0);
            fill(m, COLL, Doc.of("_id", 1, "a", list(1, 2, 3)));
            check(m, COLL, list(1), op("$filter", Doc.of("input", "$a", "cond", true, "limit", 1)));
            check(m, COLL, list(1, 2, 3), op("$filter", Doc.of("input", "$a", "cond", true, "limit", null)));
            check(m, COLL, list(1, 2, 3), op("$filter", Doc.of("input", "$a", "cond", true, "limit", 7L)));
            refused(m, COLL, 327392, op("$filter", Doc.of("input", "$a", "cond", true, "limit", 0)));
            refused(m, COLL, 327391, op("$filter", Doc.of("input", "$a", "cond", true, "limit", 1.5)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawLet(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, Doc.of("_id", 1, "a", 4));
            check(m, COLL, 5, op("$let", Doc.of("vars", Doc.of("v", "$a"), "in", op("$add", list("$$v", 1)))));
            check(m, COLL, 4, op("$let", Doc.of("vars", Doc.of("value", "$a"), "in", "$$value")));
        }
    }
}
