package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** GH-711: the options of an update operation of the {@code bulkWrite} command. Every expectation is what mongod 9.0.4 answers. */
@Tag("core")
@SuppressWarnings("unchecked")
public class BulkWriteParityTest extends MultiDriverTestBase {

    private static final String COLL = "bulk_write_parity";

    private static final Map<String, Object> ONE = Doc.of("_id", 1, "a", 1, "l", List.of(1, 5, 9));
    private static final Map<String, Object> TWO = Doc.of("_id", 2, "a", 2, "l", List.of(7));

    private static Map<String, Object> reply(Morphium m, Map<String, Object> op) {
        String db = m.getDatabase();
        CollationParityTest.reply(m, db, Doc.of("drop", COLL));
        CollationParityTest.reply(m, db, Doc.of("insert", COLL, "documents", List.of(ONE, TWO)));
        return CollationParityTest.reply(m, "admin", Doc.of("bulkWrite", 1, "ops", List.of(op), "nsInfo", List.of(Doc.of("ns", db + "." + COLL)),
                                           "let", Doc.of("outer", 8)));
    }

    /** an operation that works, and the documents after it */
    private static void works(Morphium m, int modified, Map<String, Object> op, Map<String, Object>... after) {
        Map<String, Object> reply = reply(m, op);
        assertEquals(0, CollectionValidatorTest.codeOf(reply), op + " -> " + reply);
        assertEquals(0, ((Number) reply.get("nErrors")).intValue(), op + " -> " + reply);
        assertEquals(modified, ((Number) reply.get("nModified")).intValue(), op + " -> " + reply);
        assertEquals(List.of(after), documents(m), op.toString());
    }

    /** an operation that fails alone, the command does not */
    private static void failsAlone(Morphium m, int code, Map<String, Object> op) {
        Map<String, Object> reply = reply(m, op);
        assertEquals(1, ((Number) reply.get("nErrors")).intValue(), op + " -> " + reply);
        Map<String, Object> result = ((List<Map<String, Object>>) ((Map<String, Object>) reply.get("cursor")).get("firstBatch")).get(0);
        assertEquals(code, ((Number) result.get("code")).intValue(), op + " -> " + reply);
        assertEquals(0, ((Number) result.get("nModified")).intValue(), op + " -> " + reply);
        assertEquals(List.of(ONE, TWO), documents(m), op.toString());
    }

    private static void failsTheCommand(Morphium m, int code, Map<String, Object> op) {
        Map<String, Object> reply = reply(m, op);
        assertEquals(code, CollectionValidatorTest.codeOf(reply), op + " -> " + reply);
        assertEquals(List.of(ONE, TWO), documents(m), op.toString());
    }

    private static List<Map<String, Object>> documents(Morphium m) {
        Map<String, Object> reply = CollationParityTest.reply(m, m.getDatabase(), Doc.of("find", COLL, "filter", Doc.of(), "sort", Doc.of("_id", 1)));
        return (List<Map<String, Object>>) ((Map<String, Object>) reply.get("cursor")).get("firstBatch");
    }

    private static Map<String, Object> update(Map<String, Object> filter, Object mods, Object... more) {
        Map<String, Object> op = Doc.of("update", 0, "filter", filter, "updateMods", mods);

        for (int i = 0; i < more.length; i += 2) {
            op.put((String) more[i], more[i + 1]);
        }

        return op;
    }

    private static Map<String, Object> id(int id) {
        return Doc.of("_id", id);
    }

    private static Map<String, Object> set(String field, Object value) {
        return Doc.of("$set", Doc.of(field, value));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortChoosesTheDocument(Morphium m) {
        works(m, 1, update(Doc.of(), set("z", 1), "sort", Doc.of("_id", -1)), ONE, Doc.of("_id", 2, "a", 2, "l", List.of(7), "z", 1));
        failsAlone(m, 9, update(Doc.of(), set("z", 1), "sort", Doc.of("_id", -1), "multi", true));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arrayFiltersChooseTheElements(Morphium m) {
        List<Object> filters = List.of(Doc.of("x", Doc.of("$gt", 4)));
        works(m, 1, update(id(1), set("l.$[x]", 0), "arrayFilters", filters), Doc.of("_id", 1, "a", 1, "l", List.of(1, 0, 0)), TWO);
        works(m, 2, update(Doc.of(), set("l.$[x]", 0), "arrayFilters", filters, "multi", true), Doc.of("_id", 1, "a", 1, "l", List.of(1, 0, 0)),
              Doc.of("_id", 2, "a", 2, "l", List.of(0)));
        failsAlone(m, 9, update(id(1), set("a", 3), "arrayFilters", filters));
        failsAlone(m, 2, update(id(1), set("l.$[x]", 0)));
        failsTheCommand(m, 14, update(id(1), set("a", 3), "arrayFilters", Doc.of("x", 1)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aPipelineRuns(Morphium m) {
        works(m, 1, update(id(1), List.of(set("b", Doc.of("$add", List.of("$a", 1))))), Doc.of("_id", 1, "a", 1, "l", List.of(1, 5, 9), "b", 2), TWO);
        works(m, 1, update(id(1), List.of(set("b", "$$k")), "constants", Doc.of("k", 7)), Doc.of("_id", 1, "a", 1, "l", List.of(1, 5, 9), "b", 7), TWO);
        works(m, 1, update(id(1), List.of(set("b", "$$outer"))), Doc.of("_id", 1, "a", 1, "l", List.of(1, 5, 9), "b", 8), TWO);
        works(m, 0, update(id(9), List.of(set("b", 1)), "upsert", true), ONE, TWO, Doc.of("_id", 9, "b", 1));
        failsAlone(m, 51198, update(id(1), set("b", 1), "constants", Doc.of("k", 7)));
        failsAlone(m, 72, update(id(1), List.of(Doc.of("$match", Doc.of()))));
        failsAlone(m, 40324, update(id(1), List.of(Doc.of("$nope", 1))));
        failsAlone(m, 9, update(id(1), List.of(set("b", 1)), "arrayFilters", List.of(Doc.of("x", 1))));
        failsTheCommand(m, 9, update(id(1), "x"));
        failsTheCommand(m, 14, update(id(1), List.of("x")));
    }
}
