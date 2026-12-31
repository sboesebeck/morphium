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

/** #691: the builders send operator names that mongod knows */
@Tag("core")
public class ExprOperatorNamesParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_names_parity";

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void buildersSendKnownNames(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, Doc.of("_id", 1, "t", list(true, 0)));
            assertEquals(Doc.of("$subtract", list(3, 1)), Expr.subtract(Expr.intExpr(3), Expr.intExpr(1)).toQueryObject());
            check(m, COLL, 2, Expr.subtract(Expr.intExpr(3), Expr.intExpr(1)).toQueryObject());
            check(m, COLL, true, Expr.anyElementTrue(Expr.field("t")).toQueryObject());
            check(m, COLL, false, Expr.allElementsTrue(Expr.field("t")).toQueryObject());
        }
    }
}
