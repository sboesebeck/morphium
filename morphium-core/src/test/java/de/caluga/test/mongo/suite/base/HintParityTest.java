package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** MOR-110: a hint that names no index is refused like mongod does, on every command that takes one. Every expectation is what mongod 9.0 answers. */
@Tag("core")
@SuppressWarnings("unchecked")
public class HintParityTest extends MultiDriverTestBase {

    private static final String COLL = "hint_parity";
    private static final String MISSING = "hint_parity_missing";

    private static String outcome(Morphium m, Map<String, Object> command) {
        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), command);

        if (answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            return String.valueOf(((Map<String, Object>) errors.get(0)).get("code"));
        }

        return answer.get("ok") instanceof Number n && n.doubleValue() == 0 ? String.valueOf(answer.get("code")) : "ok";
    }

    private static void fill(Morphium m) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("insert", COLL, "documents",
                List.of(Doc.of("_id", 1, "a", 1, "b", 1, "s", "x"), Doc.of("_id", 2, "a", 2, "b", 2, "s", "y"))));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("createIndexes", COLL, "indexes",
                List.of(Doc.of("key", Doc.of("a", 1, "b", -1), "name", "ab"), Doc.of("key", Doc.of("b", 1), "name", "sparse_b", "sparse", true),
                        Doc.of("key", Doc.of("s", 1), "name", "hidden_s", "hidden", true), Doc.of("key", Doc.of("s", "text"), "name", "text_s"))));
    }

    private static void check(Morphium m, String expected, Object... hints) {
        for (Object hint : hints) {
            assertEquals(expected, outcome(m, Doc.of("find", COLL, "filter", Doc.of(), "hint", hint)), String.valueOf(hint));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void whatIsAnIndex(Morphium m) {
        fill(m);
        // lists, not a map: two documents with another order of their fields are equal as keys
        check(m, "ok", "ab", "_id_", "sparse_b", "text_s", Doc.of("_id", 1), Doc.of("a", 1, "b", -1), Doc.of("a", 1.0, "b", -1L), Doc.of(),
                Doc.of("$natural", 1), Doc.of("$natural", -1), Doc.of("b", 1));
        check(m, "2", "nope", "", "hidden_s", Doc.of("s", 1), Doc.of("s", "text"), Doc.of("b", -1, "a", 1), Doc.of("a", 1, "b", 1),
                Doc.of("a", "1", "b", -1), Doc.of("a", 1), Doc.of("_id", -1), Doc.of("$natural", 2), Doc.of("$natural", 1, "a", 1));
        check(m, "9", 5, true, List.of("a"));

        assertEquals("2", outcome(m, Doc.of("find", COLL, "filter", Doc.of("$text", Doc.of("$search", "x")), "hint", Doc.of("$natural", 1))));
        assertEquals("ok", outcome(m, Doc.of("find", MISSING, "filter", Doc.of(), "hint", "nope")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyCommandChecks(Morphium m) {
        fill(m);
        Map<String, String> got = new LinkedHashMap<>();
        Map<String, String> expected = new LinkedHashMap<>();
        Map<String, Map<String, Object>> commands = new LinkedHashMap<>();
        commands.put("count", Doc.of("count", COLL, "hint", "nope"));
        commands.put("distinct", Doc.of("distinct", COLL, "key", "a", "hint", "nope"));
        commands.put("aggregate", Doc.of("aggregate", COLL, "pipeline", List.of(), "cursor", Doc.of(), "hint", "nope"));
        commands.put("update", Doc.of("update", COLL, "updates", List.of(Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("z", 1)), "hint", "nope"))));
        commands.put("delete", Doc.of("delete", COLL, "deletes", List.of(Doc.of("q", Doc.of("_id", 99), "limit", 0, "hint", "nope"))));
        commands.put("findAndModify", Doc.of("findAndModify", COLL, "query", Doc.of("_id", 99), "remove", true, "hint", "nope"));
        commands.put("explain", Doc.of("explain", Doc.of("find", COLL, "hint", "nope")));
        commands.put("upsert of a missing collection", Doc.of("update", MISSING, "updates",
                List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("z", 1)), "upsert", true, "hint", "nope"))));

        for (var e : commands.entrySet()) {
            got.put(e.getKey(), outcome(m, e.getValue()));
            expected.put(e.getKey(), "2");
        }

        assertEquals(expected, got);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void naturalOrderBackwards(Morphium m) throws Exception {
        fill(m);
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(COLL).setHint(Doc.of("$natural", -1));

        try {
            assertEquals(List.of(2, 1), find.execute().stream().map(d -> d.get("_id")).collect(Collectors.toList()));
        } finally {
            find.releaseConnection();
        }
    }
}
