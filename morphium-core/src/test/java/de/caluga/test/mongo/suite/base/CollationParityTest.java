package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * GH-709: an explicit collation matches and sorts as on mongod. Every expectation is what mongod 9.0.4 answers. The collations of the
 * collection and of its indexes are not covered here (MOR-260, MOR-198).
 */
@Tag("core")
@SuppressWarnings("unchecked")
public class CollationParityTest extends MultiDriverTestBase {

    private static final String COLL = "collation_parity";

    /** the whole reply, cursor and all: {@code readSingleAnswer} would give only the first document of a cursor */
    private static Map<String, Object> run(Morphium m, Map<String, Object> command) {
        MongoConnection con = null;

        try {
            con = m.getDriver().getPrimaryConnection(null);
            GenericCommand cmd = new GenericCommand(con);
            cmd.setDb(m.getDatabase());
            cmd.setColl(COLL);
            Map<String, Object> data = new LinkedHashMap<>(command);
            data.put("$db", m.getDatabase());
            cmd.setCmdData(Doc.of(data));
            int id = con.sendCommand(cmd);
            // in memory only a tailable find is answered as a pushed reply, everything else is stored under its id
            Map<String, Object> answer = m.getDriver() instanceof InMemoryDriver
                                         ? con.readSingleAnswer(id) : con.readNextMessage(10_000).getFirstDoc();
            assertEquals(0, CollectionValidatorTest.codeOf(answer), command + " -> " + answer);
            return answer;
        } catch (MorphiumDriverException e) {
            throw new AssertionError(command + " -> " + e.getMongoCode() + " " + e.getMessage(), e);
        } finally {
            if (con != null) {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    private static Map<String, Object> en(int strength) {
        return Doc.of("locale", "en", "strength", strength);
    }

    /** a collection with one document per value, {@code _id} counting from 1 */
    private static void fill(Morphium m, String field, Object... values) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < values.length; i++) {
            docs.add(Doc.of("_id", i + 1, field, values[i]));
        }

        run(m, Doc.of("insert", COLL, "documents", docs));
    }

    private static List<Map<String, Object>> batch(Map<String, Object> answer, String name) {
        return (List<Map<String, Object>>) ((Map<String, Object>) answer.get("cursor")).get(name);
    }

    private static List<Map<String, Object>> find(Morphium m, Map<String, Object> filter, Map<String, Object> collation, Map<String, Object> sort) {
        Map<String, Object> command = Doc.of("find", COLL, "filter", filter, "collation", collation, "batchSize", 1000);
        command.put("sort", sort == null ? Doc.of("_id", 1) : sort);
        return batch(run(m, command), "firstBatch");
    }

    private static List<Object> values(List<Map<String, Object>> docs, String field) {
        return new ArrayList<>(docs.stream().map(d -> d.get(field)).toList());
    }

    private static List<Object> matching(Morphium m, String field, Map<String, Object> filter, Map<String, Object> collation) {
        return values(find(m, filter, collation, null), field);
    }

    private static int count(Morphium m, Map<String, Object> filter, Map<String, Object> collation) {
        return ((Number) run(m, Doc.of("count", COLL, "query", filter, "collation", collation)).get("n")).intValue();
    }

    private static List<Object> sorted(Morphium m, Map<String, Object> collation) {
        return values(find(m, Doc.of(), collation, Doc.of("s", 1, "_id", 1)), "s");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void equalityByStrength(Morphium m) {
        // pairs and the strengths at which they are equal
        Map<List<String>, Integer> pairs = new LinkedHashMap<>();

        for (String[] p : new String[][] {{"ab", "a\u00adb"}, {"ab", "a\u200bb"}, {"ab", "a\u0001b"}, {"a", "a\u0000"}, {"\u00e9", "e\u0301"}}) {
            pairs.put(List.of(p), 3);
        }

        for (String[] p : new String[][] {{"a", "A"}, {"1", "\uff11"}, {"a", "\uff41"}, {"\u304b", "\u30ab"}, {"\u0430", "\u0410"}, {"\u03c3", "\u03c2"},
                {"k", "\u212a"}, {"\ud801\udc00", "\ud801\udc28"}
             }) {
            pairs.put(List.of(p), 2);
        }

        for (String[] p : new String[][] {{"\u00e9", "e"}, {"\u00df", "ss"}, {"\u00e6", "ae"}, {"\u00f8", "o"}, {"I", "\u0130"},
                {"x\u0323\u0302", "x\u0302\u0323"}
             }) {
            pairs.put(List.of(p), 1);
        }

        for (String[] p : new String[][] {{"ab", "a-b"}, {"ab", "a b"}, {"ab", "a_b"}, {"ab", "a.b"}, {"ab", "ab "}, {"ab", "ab\t"}, {"coop", "co-op"},
                {"\u00e4", "ae"}, {"\u0131", "i"}
             }) {
            pairs.put(List.of(p), 0);
        }

        List<List<String>> order = new ArrayList<>(pairs.keySet());
        fill(m, "s", order.stream().map(p -> p.get(1)).toArray());
        Map<String, Integer> expected = new LinkedHashMap<>();
        Map<String, Integer> found = new LinkedHashMap<>();
        Map<String, Integer> counted = new LinkedHashMap<>();

        for (int strength = 1; strength <= 3; strength++) {
            for (int i = 0; i < order.size(); i++) {
                String row = strength + ": " + escape(order.get(i).get(0)) + " = " + escape(order.get(i).get(1));
                Map<String, Object> filter = Doc.of("_id", i + 1, "s", order.get(i).get(0));
                expected.put(row, strength <= pairs.get(order.get(i)) ? 1 : 0);
                found.put(row, find(m, filter, en(strength), null).size());
                counted.put(row, count(m, filter, en(strength)));
            }
        }

        assertEquals(expected, found);
        assertEquals(expected, counted);
    }

    private static String escape(String s) {
        StringBuilder ret = new StringBuilder();
        s.chars().forEach(c -> ret.append(c > 0x20 && c < 0x7f ? String.valueOf((char) c) : String.format("\\u%04x", c)));
        return ret.toString();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void numericOrdering(Morphium m) {
        Map<String, Object> numeric = Doc.of("locale", "en", "numericOrdering", true);
        fill(m, "s", "10", "9", "009", "a10", "a9", "-2", "1.5", "1.10", "x");
        assertEquals(List.of("-2", "1.5", "1.10", "9", "009", "10", "a9", "a10", "x"), sorted(m, numeric));
        assertEquals(List.of("9", "009"), matching(m, "s", Doc.of("s", "9"), numeric));
        assertEquals(List.of("10", "a10", "a9", "x"), matching(m, "s", Doc.of("s", Doc.of("$gt", "9")), numeric));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void caseOptions(Morphium m) {
        Map<String, Object> caseLevel = Doc.of("locale", "en", "strength", 1, "caseLevel", true);
        fill(m, "s", "a", "A", "e", "\u00e9");
        assertEquals(List.of("a"), matching(m, "s", Doc.of("s", "a"), caseLevel));
        assertEquals(List.of("e", "\u00e9"), matching(m, "s", Doc.of("s", "e"), caseLevel));
        fill(m, "s", "b", "a", "B", "A");
        assertEquals(List.of("A", "a", "B", "b"), sorted(m, Doc.of("locale", "en", "caseFirst", "upper")));
        assertEquals(List.of("a", "A", "b", "B"), sorted(m, Doc.of("locale", "en", "caseFirst", "lower")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void alternateShifted(Morphium m) {
        fill(m, "s", "ab", "a-b", "a b", "a$b");
        assertEquals(List.of("ab", "a-b", "a b"), matching(m, "s", Doc.of("s", "ab"), Doc.of("locale", "en", "alternate", "shifted")));
        assertEquals(List.of("ab", "a b"), matching(m, "s", Doc.of("s", "ab"), Doc.of("locale", "en", "alternate", "shifted", "maxVariable", "space")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void tailoringsOfTheLocale(Morphium m) {
        fill(m, "s", "cote", "cot\u00e9", "c\u00f4te", "c\u00f4t\u00e9");
        assertEquals(List.of("cote", "cot\u00e9", "c\u00f4te", "c\u00f4t\u00e9"), sorted(m, Doc.of("locale", "en")));
        assertEquals(List.of("cote", "c\u00f4te", "cot\u00e9", "c\u00f4t\u00e9"), sorted(m, Doc.of("locale", "fr_CA")));
        fill(m, "s", "a", "A", "z", "\u00e6", "\u00f8", "\u00e5", "aa", "b");
        assertEquals(List.of("A", "a", "b", "z", "\u00e6", "\u00f8", "\u00e5", "aa"), sorted(m, Doc.of("locale", "da")));
        fill(m, "s", "ab", "a-b");
        assertEquals(List.of("ab", "a-b"), matching(m, "s", Doc.of("s", "ab"), Doc.of("locale", "th")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void operators(Morphium m) {
        fill(m, "s", "a", "B", "c", "D");
        assertEquals(List.of("c", "D"), matching(m, "s", Doc.of("s", Doc.of("$gt", "b")), en(2)));
        assertEquals(List.of("a", "B"), matching(m, "s", Doc.of("s", Doc.of("$lte", "b")), en(2)));
        assertEquals(List.of("a", "c"), matching(m, "s", Doc.of("s", Doc.of("$in", List.of("A", "C"))), en(2)));
        assertEquals(List.of("B", "D"), matching(m, "s", Doc.of("s", Doc.of("$nin", List.of("A", "C"))), en(2)));
        assertEquals(List.of("a", "c", "D"), matching(m, "s", Doc.of("s", Doc.of("$ne", "b")), en(2)));
        assertEquals(List.of("B"), matching(m, "s", Doc.of("$expr", Doc.of("$eq", List.of("$s", "b"))), en(2)));
        assertEquals(List.of("c", "D"), matching(m, "s", Doc.of("$expr", Doc.of("$gt", List.of("$s", "b"))), en(2)));

        fill(m, "arr", List.of("a", "b"), List.of("c"));
        assertEquals(1, count(m, Doc.of("arr", Doc.of("$all", List.of("A", "B"))), en(2)));
        assertEquals(1, count(m, Doc.of("arr", Doc.of("$elemMatch", Doc.of("$eq", "A"))), en(2)));
        assertEquals(1, count(m, Doc.of("arr", List.of("A", "B")), en(2)));
        assertEquals(1, count(m, Doc.of("arr", "A"), en(2)));
        assertEquals(1, count(m, Doc.of("arr.0", "C"), en(2)));
        Map<String, Object> projected = batch(run(m, Doc.of("find", COLL, "filter", Doc.of("_id", 1), "projection",
                                              Doc.of("arr", Doc.of("$elemMatch", Doc.of("$eq", "B"))), "collation", en(2))), "firstBatch").get(0);
        assertEquals(List.of("b"), projected.get("arr"));

        fill(m, "o", Doc.of("x", "a"), Doc.of("x", "b"));
        assertEquals(1, count(m, Doc.of("o", Doc.of("x", "A")), en(2)));
        assertEquals(1, count(m, Doc.of("o.x", "B"), en(2)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void distinctValues(Morphium m) {
        fill(m, "v", 1, 1.0, 2L, "a", "A", Doc.of("x", 3), Doc.of("x", 3.0));
        List<Object> values = (List<Object>) run(m, Doc.of("distinct", COLL, "key", "v", "collation", en(2))).get("values");
        assertEquals(4, values.size(), values.toString());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void laterBatchesAndTailableCursors(Morphium m) throws Exception {
        Object[] values = new Object[60];

        for (int i = 0; i < values.length; i++) {
            values[i] = i % 3 == 0 ? "ab" : i % 3 == 1 ? "AB" : "cd";
        }

        fill(m, "s", values);
        Map<String, Object> answer = run(m, Doc.of("find", COLL, "filter", Doc.of("s", "Ab"), "collation", en(2), "batchSize", 7));
        int found = batch(answer, "firstBatch").size();
        long cursor = ((Number) ((Map<String, Object>) answer.get("cursor")).get("id")).longValue();

        while (cursor != 0) {
            answer = run(m, Doc.of("getMore", cursor, "collection", COLL, "batchSize", 7));
            found += batch(answer, "nextBatch").size();
            cursor = ((Number) ((Map<String, Object>) answer.get("cursor")).get("id")).longValue();
        }

        assertEquals(40, found);

        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        run(m, Doc.of("create", COLL, "capped", true, "size", 100_000));
        run(m, Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1, "s", "a"), Doc.of("_id", 2, "s", "A"), Doc.of("_id", 3, "s", "b"))));
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            new FindCommand(con).setTailable(true).setDb(m.getDatabase()).setColl(COLL).setFilter(Doc.of("s", "a")).setCollation(en(2)).executeAsync();
            answer = con.readNextMessage(10_000).getFirstDoc();
            assertEquals(2, batch(answer, "firstBatch").size());
            cursor = ((Number) ((Map<String, Object>) answer.get("cursor")).get("id")).longValue();

            if (cursor != 0) {
                new KillCursorsCommand(con).setCursorIds(cursor).setDb(m.getDatabase()).setColl(COLL).execute();
            }
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void validator(Morphium m) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", COLL));
        run(m, Doc.of("create", COLL, "collation", en(2), "validator", Doc.of("s", "abc")));
        run(m, Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 1, "s", "ABC"))));
        Map<String, Object> refused = CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", 2, "s", "abd"))));
        assertEquals(121, CollectionValidatorTest.codeOf(refused), refused.toString());
    }

    private static final Object[] WRITE_VALUES = {"ss", "\u00df", "a-b", "ab", "\u0430", "\u0410"};

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void writesHitTheDocumentsOfTheCollation(Morphium m) {
        Map<String, List<Object>> expected = new LinkedHashMap<>();
        expected.put("1 ss", List.of(1, 2));
        expected.put("2 ss", List.of(1));
        expected.put("1 ab", List.of(4));
        expected.put("2 ab", List.of(4));
        expected.put("1 \u0430", List.of(5, 6));
        expected.put("2 \u0430", List.of(5, 6));
        Map<String, List<Object>> updated = new LinkedHashMap<>();
        Map<String, List<Object>> deleted = new LinkedHashMap<>();

        for (String row : expected.keySet()) {
            Map<String, Object> collation = en(row.charAt(0) - '0');
            Map<String, Object> filter = Doc.of("s", row.substring(2));
            fill(m, "s", WRITE_VALUES);
            run(m, Doc.of("update", COLL, "updates", List.of(Doc.of("q", filter, "u", Doc.of("$set", Doc.of("hit", true)), "multi", true, "collation", collation))));
            updated.put(row, matching(m, "_id", Doc.of("hit", true), en(3)));
            run(m, Doc.of("delete", COLL, "deletes", List.of(Doc.of("q", filter, "limit", 0, "collation", collation))));
            List<Object> gone = new ArrayList<>(List.of(1, 2, 3, 4, 5, 6));
            gone.removeAll(matching(m, "_id", Doc.of(), en(3)));
            deleted.put(row, gone);
        }

        assertEquals(expected, updated);
        assertEquals(expected, deleted);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findAndModify(Morphium m) {
        fill(m, "s", WRITE_VALUES);
        Map<String, Object> answer = run(m, Doc.of("findAndModify", COLL, "query", Doc.of("s", "\u0410"), "sort", Doc.of("_id", -1), "update",
                                         Doc.of("$set", Doc.of("hit", true)), "new", true, "collation", en(2)));
        assertEquals(6, ((Map<String, Object>) answer.get("value")).get("_id"));
        answer = run(m, Doc.of("findAndModify", COLL, "query", Doc.of("s", "SS"), "remove", true, "collation", en(2)));
        assertEquals(1, ((Map<String, Object>) answer.get("value")).get("_id"));
        answer = run(m, Doc.of("findAndModify", COLL, "query", Doc.of("s", "AB"), "update", Doc.of("$set", Doc.of("hit", true)), "upsert", true, "new", true,
                               "collation", en(2)));
        assertEquals(4, ((Map<String, Object>) answer.get("value")).get("_id"));
        run(m, Doc.of("findAndModify", COLL, "query", Doc.of("s", "zz"), "update", Doc.of("$set", Doc.of("hit", true)), "upsert", true, "collation", en(2)));
        assertEquals(6, count(m, Doc.of(), en(3)));
        assertEquals(1, count(m, Doc.of("s", "ZZ"), en(2)));
    }
}
