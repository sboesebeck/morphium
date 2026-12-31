package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;

/** #698: refusals of expressions carry mongod's codes, and the order of $sort over nested arrays. Expectations are MongoDB 9.0's. */
@Tag("core")
public class ExprErrorCodeParityTest extends ExprParityTestBase {

    private static final String COLL = "expr_code_parity";

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void mergeObjects(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "a", list(1, 2), "d", list(doc("x", 1), null, doc("y", 2))));
            refused(m, COLL, 40400, op("$mergeObjects", 5));
            refused(m, COLL, 40400, op("$mergeObjects", list(5)));
            refused(m, COLL, 40400, op("$mergeObjects", "$a"));
            refused(m, COLL, 40400, op("$mergeObjects", list(doc("a", 1), "$a")));
            check(m, COLL, doc(), op("$mergeObjects", list(null, "$zz")));
            check(m, COLL, doc("x", 1, "y", 2), op("$mergeObjects", "$d"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void codesInsideOfOperands(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1));
            // the operator that is refused is an operand of another one
            refused(m, COLL, 168, op("$add", list(1, op("$foo", 1))));
            refused(m, COLL, 168, op("$abs", op("$foo", 1)));
            refused(m, COLL, 16410, op("$size", list(doc("a", 1, "$b", 1))));
            refused(m, COLL, 3041702, op("$abs", op("$getField", doc())));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortOverNestedArrays(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "a", list(list(3), list(1))), doc("_id", 2, "a", list(list(2, 9))), doc("_id", 3, "a", list()),
                 doc("_id", 4, "a", list(list())), doc("_id", 5, "a", 2), doc("_id", 6, "a", list(1, list(0))),
                 doc("_id", 7, "a", list(list(list(0)))), doc("_id", 8), doc("_id", 9, "a", null));
            sorted(m, 1, List.of(3, 8, 9, 6, 5, 4, 1, 2, 7));
            sorted(m, -1, List.of(7, 1, 2, 6, 4, 5, 8, 9, 3));
        }
    }

    private static void sorted(Morphium m, int direction, List<Integer> expected) throws Exception {
        List<Object> ids = new ArrayList<>();
        aggregate(m, COLL, List.of(op("$sort", doc("a", direction, "_id", 1)))).forEach(d -> ids.add(d.get("_id")));
        same(expected, ids, "$sort " + direction);
    }
}
