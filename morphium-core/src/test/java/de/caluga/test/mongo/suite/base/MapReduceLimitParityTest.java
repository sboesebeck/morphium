package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** MOR-201: the mapReduce command applies its limit to the input, in the order of its sort. Every expectation is what mongod 9.0 answers. */
@Tag("core")
@SuppressWarnings("unchecked")
public class MapReduceLimitParityTest extends MultiDriverTestBase {

    private static final String COLL = "map_reduce_limit_parity";

    /** the sum over the input, or the code of the refusal */
    private static Object sum(Morphium m, Object limit) {
        Map<String, Object> command = Doc.of("mapReduce", COLL, "map", "function(){emit(1, this.a)}", "reduce", "function(k, v){var s = 0; for (var i = 0; i < v.length; i++) { s += v[i]; } return s;}",
                "out", Doc.of("inline", 1), "sort", Doc.of("a", -1));
        command.put("limit", limit);
        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), command);

        if (answer.get("ok") instanceof Number n && n.doubleValue() == 0) {
            return answer.get("code");
        }

        return ((Number) ((List<Map<String, Object>>) answer.get("results")).get(0).get("value")).intValue();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limit(Morphium m) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("insert", COLL, "documents", List.of(Doc.of("a", 1), Doc.of("a", 2), Doc.of("a", 3))));

        assertEquals(3, sum(m, 1));
        assertEquals(5, sum(m, 2L));
        assertEquals(5, sum(m, 2.5));
        assertEquals(15958, sum(m, 0));
        assertEquals(15958, sum(m, -1));
        assertEquals(15958, sum(m, 0.5));
        assertEquals(14, sum(m, "2"));
    }
}
