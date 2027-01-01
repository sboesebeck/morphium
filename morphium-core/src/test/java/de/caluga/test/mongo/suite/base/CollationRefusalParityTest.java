package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** MOR-154: a collation mongod does not accept is refused with its code, on every command that takes one. Every expectation is what mongod 9.0 answers. */
@Tag("core")
@SuppressWarnings("unchecked")
public class CollationRefusalParityTest extends MultiDriverTestBase {

    private static final String COLL = "collation_refusal_parity";
    private static final String MISSING = "collation_refusal_parity_missing";

    private static String outcome(Morphium m, Map<String, Object> command) {
        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), command);

        if (answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            return String.valueOf(((Map<String, Object>) errors.get(0)).get("code"));
        }

        return answer.get("ok") instanceof Number n && n.doubleValue() == 0 ? String.valueOf(answer.get("code")) : "ok";
    }

    private static Map<String, Object> find(Object collation) {
        return Doc.of("find", COLL, "filter", Doc.of(), "collation", collation);
    }

    private static void fill(Morphium m) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1, "a", "x"))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void values(Morphium m) {
        fill(m);
        Map<Map<String, Object>, String> rows = new LinkedHashMap<>();
        rows.put(Doc.of(), "ok");
        rows.put(Doc.of("locale", "simple"), "ok");

        for (String locale : List.of("de", "de_AT", "en_US_POSIX", "zh_Hant", "de@collation=phonebook", "es@collation=traditional")) {
            rows.put(Doc.of("locale", locale), "ok");
        }

        for (String locale : List.of("de_DE", "en-US", "DE", "root", "xx", "no_such_locale_xx", "")) {
            rows.put(Doc.of("locale", locale), "2");
        }

        rows.put(Doc.of("strength", 1), "40414");
        rows.put(Doc.of("locale", 5), "14");
        rows.put(Doc.of("locale", "de", "foo", 1), "40415");
        rows.put(Doc.of("locale", "simple", "foo", 1), "40415");
        rows.put(Doc.of("locale", "de", "strength", 0), "2");
        rows.put(Doc.of("locale", "de", "strength", 6), "2");
        rows.put(Doc.of("locale", "de", "strength", 2.5), "ok");
        rows.put(Doc.of("locale", "de", "strength", null), "ok");
        rows.put(Doc.of("locale", "de", "strength", "2"), "14");
        rows.put(Doc.of("locale", "de", "caseLevel", 1), "14");
        rows.put(Doc.of("locale", "de", "backwards", "x"), "14");
        rows.put(Doc.of("locale", "de", "caseFirst", "x"), "2");
        rows.put(Doc.of("locale", "de", "caseFirst", 1), "14");
        rows.put(Doc.of("locale", "de", "alternate", "x"), "2");
        rows.put(Doc.of("locale", "de", "maxVariable", "x"), "2");
        rows.put(Doc.of("locale", "de", "caseFirst", "upper", "strength", 1), "2");
        rows.put(Doc.of("locale", "de", "caseFirst", "upper", "strength", 1, "caseLevel", true), "ok");
        // GH-709: on the effective collator, the defaults of the locale included (da: upper first, fr_CA: backwards)
        rows.put(Doc.of("locale", "en", "caseFirst", "upper", "strength", 2), "2");
        rows.put(Doc.of("locale", "en", "caseFirst", "lower", "strength", 1), "2");
        rows.put(Doc.of("locale", "en", "caseFirst", "lower", "strength", 2, "caseLevel", true), "ok");
        rows.put(Doc.of("locale", "en", "caseFirst", "off", "strength", 1), "ok");
        rows.put(Doc.of("locale", "da"), "ok");
        rows.put(Doc.of("locale", "da", "strength", 1), "2");
        rows.put(Doc.of("locale", "da", "strength", 2), "2");
        rows.put(Doc.of("locale", "da", "strength", 2, "caseFirst", "off"), "ok");
        rows.put(Doc.of("locale", "en", "strength", 1, "backwards", true), "2");
        rows.put(Doc.of("locale", "en", "strength", 2, "backwards", true), "ok");
        rows.put(Doc.of("locale", "fr_CA", "strength", 1), "2");
        rows.put(Doc.of("locale", "fr_CA", "strength", 1, "backwards", false), "ok");
        rows.put(Doc.of("locale", "simple", "strength", 1, "backwards", true, "caseFirst", "upper"), "ok");
        rows.put(Doc.of("locale", "de", "version", "57.1"), "ok");
        rows.put(Doc.of("locale", "de", "version", "1"), "161");

        for (var row : rows.entrySet()) {
            assertEquals(row.getValue(), outcome(m, find(row.getKey())), row.getKey().toString());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void everyCommandChecks(Morphium m) {
        fill(m);
        Map<String, Object> bad = Doc.of("locale", "xx");
        Map<String, String> got = new LinkedHashMap<>();
        Map<String, String> expected = new LinkedHashMap<>();

        for (String coll : List.of(COLL, MISSING)) {
            Map<String, Map<String, Object>> commands = new LinkedHashMap<>();
            commands.put("find", Doc.of("find", coll, "collation", bad));
            commands.put("count", Doc.of("count", coll, "collation", bad));
            commands.put("distinct", Doc.of("distinct", coll, "key", "a", "collation", bad));
            commands.put("aggregate", Doc.of("aggregate", coll, "pipeline", List.of(), "cursor", Doc.of(), "collation", bad));
            commands.put("update", Doc.of("update", coll, "updates", List.of(Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("z", 1)), "collation", bad))));
            commands.put("delete", Doc.of("delete", coll, "deletes", List.of(Doc.of("q", Doc.of(), "limit", 0, "collation", bad))));
            commands.put("findAndModify", Doc.of("findAndModify", coll, "query", Doc.of(), "remove", true, "collation", bad));
            commands.put("createIndexes", Doc.of("createIndexes", coll, "indexes", List.of(Doc.of("key", Doc.of("a", 1), "name", "c", "collation", bad))));
            commands.put("explain", Doc.of("explain", Doc.of("find", coll, "collation", bad)));

            for (var e : commands.entrySet()) {
                got.put(e.getKey() + " " + coll, outcome(m, e.getValue()));
                expected.put(e.getKey() + " " + coll, "2");
            }
        }

        got.put("create", outcome(m, Doc.of("create", MISSING, "collation", bad)));
        expected.put("create", "2");
        got.put("empty index collation", outcome(m,
                Doc.of("createIndexes", COLL, "indexes", List.of(Doc.of("key", Doc.of("a", 1), "name", "c", "collation", Doc.of())))));
        expected.put("empty index collation", "2");
        assertEquals(expected, got);
    }
}
