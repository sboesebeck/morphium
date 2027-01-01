package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

/** #697: a literal document as the operand of an operator, and $getField. Every expectation is the answer of MongoDB 9.0. */
@Tag("core")
public class ExprLiteralAndGetFieldParityTest extends ExprParityTestBase {

    private static final String COLL = "literal_operand_parity";

    private static void docs(Morphium m) throws Exception {
        fill(m, COLL, doc("_id", 1, "a", 1, "name", "a", "arr", list(doc("b", 1), doc("b", 2))));
    }

    private static Map<String, Object> getField(Object... spec) {
        return op("$getField", spec.length == 1 ? spec[0] : doc("field", spec[0], "input", spec[1]));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void literalDocumentOperand(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, list(doc("k", "a", "v", 1)), op("$objectToArray", doc("a", 1)));
            check(m, COLL, list(doc("k", "x", "v", list(1, 2)), doc("k", "y", "v", doc())),
                  op("$objectToArray", doc("x", "$arr.b", "y", doc("z", "$nix"))));
            check(m, COLL, list(), op("$objectToArray", doc()));
            check(m, COLL, "object", op("$type", doc("a", 1)));
            check(m, COLL, false, op("$isArray", doc("a", 1)));
            check(m, COLL, doc("a", 1), op("$mergeObjects", doc("a", 1)));
            check(m, COLL, false, op("$not", doc("a", 1)));
            check(m, COLL, true, op("$and", doc("a", 1)));
            check(m, COLL, true, op("$toBool", doc("a", 1)));
            refused(m, COLL, 17124, op("$size", doc("a", 1)));
            refused(m, COLL, 14, op("$add", doc("a", 1)));
            refused(m, COLL, 16410, op("$type", doc("a", 1, "$x", 1)));
            refused(m, COLL, 16410, doc("a", 1, "$x", 1));
        }
    }

    /** older MongoDB versions refuse a document in $toString */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void literalDocumentToString(Morphium m) throws Exception {
        try (m) {
            requireMongo(m, 8, 3);
            docs(m);
            check(m, COLL, "{\"a\":1}", op("$toString", doc("a", 1)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void getField(Morphium m) throws Exception {
        try (m) {
            docs(m);
            check(m, COLL, 1, getField("a"));
            check(m, COLL, 1, getField("a", "$$ROOT"));
            check(m, COLL, 1, getField("$name", "$$ROOT"));
            check(m, COLL, 1, getField(op("$concat", list("a", "")), "$$ROOT"));
            check(m, COLL, 1, op("$let", doc("vars", doc("f", "a"), "in", getField("$$f", "$$ROOT"))));
            check(m, COLL, 7, getField("a.b", op("$literal", doc("a.b", 7))));
            check(m, COLL, 8, getField(op("$literal", "$x"), op("$literal", doc("$x", 8))));
            check(m, COLL, 1, getField("a", doc("a", "$a")));
            check(m, COLL, "missing", op("$type", getField("zz", "$$ROOT")));
            check(m, COLL, "missing", op("$type", getField("arr.b", "$$ROOT")));
            check(m, COLL, "missing", op("$type", getField("b", "$arr")));
            check(m, COLL, "missing", op("$type", getField("a", 5)));
            check(m, COLL, "null", op("$type", getField("a", null)));
            check(m, COLL, "missing", op("$type", getField("a", "$zz")));
            same(list(doc("_id", 1)), aggregate(m, COLL, List.of(op("$project", doc("v", getField("zz"))))), "omitted");
            refused(m, COLL, 3041702, op("$getField", doc("input", "$$ROOT")));
            refused(m, COLL, 3041703, op("$getField", doc("field", "a")));
            refused(m, COLL, 3041701, op("$getField", doc("field", "a", "input", 1, "x", 1)));

            for (Object field : new Object[] {5, "$a", "$$ROOT", list("a"), null}) {
                refused(m, COLL, 3041704, getField(field));
            }
        }
    }
}
