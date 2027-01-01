package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #698: which values are true. Every expectation is the answer of MongoDB 9.0. */
@Tag("core")
public class ExprTruthParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_truth_parity";

    private static Map<String, Object> answers(boolean truth) {
        return doc("cond", truth ? 1 : 0, "and", truth, "or", truth, "not", !truth, "switch", truth ? 1 : 0, "filter", truth ? 1 : 0,
                   "any", truth, "all", truth);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void truthOfValues(Morphium m) throws Exception {
        try (m) {
            List<Object> falsy = Arrays.asList(0, 0L, 0.0, -0.0, new BigDecimal("0"), new BigDecimal("0.00"), null, false);
            List<Object> truthy = Arrays.asList(1, -1L, 0.5, Double.NaN, Double.POSITIVE_INFINITY, new BigDecimal("0.1"), "", "0",
                    list(), doc(), true);
            Map<String, Object> operators = doc("_id", 0, "cond", op("$cond", list("$v", 1, 0)), "and", op("$and", list("$v")),
                    "or", op("$or", list("$v")), "not", op("$not", list("$v")),
                    "switch", op("$switch", doc("branches", list(doc("case", "$v", "then", 1)), "default", 0)),
                    "filter", op("$size", op("$filter", doc("input", list(1), "cond", "$v"))),
                    "any", op("$anyElementTrue", list(list("$v"))), "all", op("$allElementsTrue", list(list("$v"))));

            for (int k = 0; k < falsy.size() + truthy.size(); k++) {
                boolean truth = k >= falsy.size();
                Object value = truth ? truthy.get(k - falsy.size()) : falsy.get(k);
                fill(m, COLL, doc("_id", 1, "v", value));
                same(answers(truth), aggregate(m, COLL, List.of(op("$project", operators))).get(0), "value " + value);
                assertEquals(truth ? 1 : 0, (int) with(m, con -> new CountMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .setQuery(doc("$expr", "$v")).getCount()), "find with $expr, value " + value);
            }

            // a missing value
            fill(m, COLL, doc("_id", 1));
            same(answers(false), aggregate(m, COLL, List.of(op("$project", operators))).get(0), "missing");
        }
    }
}
