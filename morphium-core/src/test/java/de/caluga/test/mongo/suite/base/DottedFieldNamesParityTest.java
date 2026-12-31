package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** #698: dotted field names in the stages that build documents. Every expectation is the answer of MongoDB 9.0. */
@Tag("core")
public class DottedFieldNamesParityTest extends ExprParityTestBase {

    private static final String COLL = "dotted_names_parity";

    private static List<Map<String, Object>> run(Morphium m, Object... stages) throws Exception {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> pipeline = (List<Map<String, Object>>) (List<?>) list(stages);
        return aggregate(m, COLL, pipeline);
    }

    /** the field names of the document at the path, in their order */
    private static List<String> keys(Object document, String... path) {
        Object current = document;

        for (String part : path) {
            current = ((Map<?, ?>) current).get(part);
        }

        List<String> ret = new ArrayList<>();
        ((Map<?, ?>) current).keySet().forEach(k -> ret.add(k.toString()));
        return ret;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void orderOfFields(Morphium m) throws Exception {
        try (m) {
            fill(m, COLL, doc("_id", 1, "m", doc("z", 1, "y", 2, "x", 3, "w", 4, "b", 5, "a", 6),
                              "o", doc("q", 1, "c", 2, "k", 3, "a", 4)));
            var removed = run(m, op("$addFields", doc("m.x", "$nix"))).get(0);
            assertEquals(List.of("z", "y", "w", "b", "a"), keys(removed, "m"), "a missing value removes the field only");
            var merged = run(m, op("$group", doc("_id", null, "v", op("$mergeObjects", "$m"), "w", op("$mergeObjects", "$o")))).get(0);
            assertEquals(List.of("z", "y", "x", "w", "b", "a"), keys(merged, "v"), "$mergeObjects accumulator");
            assertEquals(List.of("q", "c", "k", "a"), keys(merged, "w"), "$mergeObjects accumulator");
            var expression = run(m, op("$project", doc("_id", 0, "v", op("$mergeObjects", list("$m", "$o"))))).get(0);
            assertEquals(List.of("z", "y", "x", "w", "b", "a", "q", "c", "k"), keys(expression, "v"), "$mergeObjects expression");
            var id = run(m, op("$group", doc("_id", doc("z", "$m.z", "a", "$m.a", "k", "$o.k")))).get(0);
            assertEquals(List.of("z", "a", "k"), keys(id, "_id"), "compound _id");
        }
    }
}
