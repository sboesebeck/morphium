package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.commands.FindCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #698: a missing value is not null. Every expectation is the answer of MongoDB 9.0. */
@Tag("core")
public class ExprMissingOrderParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_missing_parity";

    private static void both(Morphium m, Object expected, String operator, Object a, Object b) throws Exception {
        check(m, COLL, expected, op(operator, list(a, b)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void comparisons(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "a", list(1, null), "o", doc(), "oa", list(doc("x", 1), doc("y", 2))));
            String[] operators = {"$eq", "$ne", "$lt", "$lte", "$gt", "$gte", "$cmp"};
            Object[][] operands = {{"$q", null}, {null, "$q"}, {"$q", "$qq"}, {"$q", 0}};
            Object[][] expected = {
                {false, true, true, true, false, false, -1},
                {false, true, false, false, true, true, 1},
                {true, false, false, true, false, true, 0},
                {false, true, true, true, false, false, -1}
            };

            for (int k = 0; k < operands.length; k++) {
                for (int i = 0; i < operators.length; i++) {
                    both(m, expected[k][i], operators[i], operands[k][0], operands[k][1]);
                }
            }

            both(m, true, "$eq", list("$q"), list((Object) null));
            both(m, true, "$eq", doc("k", "$q"), doc());
            both(m, true, "$lt", "$o.q", null);
            both(m, true, "$lt", "$$ROOT.q", null);
            both(m, true, "$lt", op("$cond", list(true, "$q", 1)), null);
            both(m, true, "$lt", op("$arrayElemAt", list("$a", 9)), null);
            both(m, true, "$lt", op("$first", list(list())), null);
            both(m, true, "$lt", op("$ifNull", list("$q", "$qq")), null);
            both(m, true, "$eq", op("$ifNull", list("$q", null)), null);
            check(m, COLL, false, op("$let", doc("vars", doc("v", "$q"), "in", op("$eq", list("$$v", null)))));
            check(m, COLL, list(false, true), op("$map", doc("input", "$oa", "in", op("$lt", list("$$this.x", null)))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void otherOperators(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "n", null));
            both(m, false, "$in", "$q", list((Object) null));
            both(m, false, "$in", "$q", list("$qq"));
            both(m, true, "$in", null, list("$q"));
            check(m, COLL, null, op("$ifNull", list("$q", null)));
            check(m, COLL, 5, op("$ifNull", list("$q", "$n", 5)));
            check(m, COLL, true, op("$setEquals", list(list("$q"), list((Object) null))));
            refused(m, COLL, 17044, op("$setEquals", list("$q", list())));
            // a missing result leaves the field out
            Map<String, Object> spec = doc("_id", 0, "ifNull", op("$ifNull", list("$q", "$qq")), "ifNull2", op("$ifNull", list(null, "$q")),
                    "switch", op("$switch", doc("branches", list(doc("case", true, "then", "$q")), "default", 1)),
                    "default", op("$switch", doc("branches", list(doc("case", false, "then", 1)), "default", "$q")),
                    "elem", op("$arrayElemAt", list(list(), 0)), "first", op("$first", list(list())), "last", op("$last", list(list())));
            same(doc(), aggregate(m, COLL, List.of(op("$project", spec))).get(0), "missing results");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findWithExpr(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1), doc("_id", 2, "v", null), doc("_id", 3, "v", 1));
            Map<String, List<Integer>> expected = Map.of("$eq", List.of(2), "$lt", List.of(1), "$lte", List.of(1, 2), "$ne", List.of(1, 3));

            for (var e : expected.entrySet()) {
                for (Map<String, Object> collation : Arrays.asList(null, doc("locale", "de"))) {
                    List<Object> ids = new ArrayList<>();
                    with(m, con -> {
                        FindCommand find = new FindCommand(con).setDb(m.getDatabase()).setColl(COLL)
                                .setFilter(doc("$expr", op(e.getKey(), list("$v", null))));

                        if (collation != null) {
                            find.setCollation(collation);
                        }

                        return find.execute();
                    }).forEach(d -> ids.add(d.get("_id")));
                    assertEquals(e.getValue().toString(), ids.toString(), e.getKey() + " collation " + collation);
                }
            }
        }
    }
}
