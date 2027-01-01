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
        return runOn(m, m.getDatabase(), command);
    }

    private static Map<String, Object> runOn(Morphium m, String db, Map<String, Object> command) {
        Map<String, Object> answer = reply(m, db, command);
        assertEquals(0, CollectionValidatorTest.codeOf(answer), command + " -> " + answer);
        return answer;
    }

    /** the whole reply, also one that says the command failed */
    static Map<String, Object> reply(Morphium m, String db, Map<String, Object> command) {
        MongoConnection con = null;

        try {
            con = m.getDriver().getPrimaryConnection(null);
            GenericCommand cmd = new GenericCommand(con);
            cmd.setDb(db);
            cmd.setColl(COLL);
            Map<String, Object> data = new LinkedHashMap<>(command);
            data.put("$db", db);
            cmd.setCmdData(Doc.of(data));
            int id = con.sendCommand(cmd);
            // in memory only a tailable find is answered as a pushed reply, everything else is stored under its id
            Map<String, Object> answer = m.getDriver() instanceof InMemoryDriver
                                         ? con.readSingleAnswer(id) : con.readNextMessage(10_000).getFirstDoc();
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

    // ------------------------------------------------------------------
    // the stages and update operators (GH-709, section 3)
    // ------------------------------------------------------------------

    private static final String FROM = COLL + "_from";

    private static List<Map<String, Object>> aggregate(Morphium m, Map<String, Object> collation, Object... stages) {
        return batch(run(m, Doc.of("aggregate", COLL, "pipeline", List.of(stages), "cursor", Doc.of("batchSize", 1000), "collation", collation)),
                     "firstBatch");
    }

    private static void fillDocs(Morphium m, String collection, List<Map<String, Object>> docs) {
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", collection));

        if (!docs.isEmpty()) {
            run(m, Doc.of("insert", collection, "documents", docs));
        }
    }

    private static List<Map<String, Object>> all(Morphium m, String collection) {
        return batch(run(m, Doc.of("find", collection, "filter", Doc.of(), "sort", Doc.of("_id", 1), "batchSize", 1000)), "firstBatch");
    }

    private static String lower(Object o) {
        return String.valueOf(o).toLowerCase(java.util.Locale.ROOT);
    }

    /** which of two strings the collation holds for equal is kept is not what is compared here */
    private static List<String> lowered(Object list) {
        return ((List<Object>) list).stream().map(CollationParityTest::lower).sorted().toList();
    }

    private static int number(Object o) {
        return ((Number) o).intValue();
    }

    private static Map<String, Object> one(Object id, Object... fields) {
        Map<String, Object> ret = Doc.of("_id", id);

        for (int i = 0; i < fields.length; i += 2) {
            ret.put((String) fields[i], fields[i + 1]);
        }

        return ret;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void groupKeys(Morphium m) {
        fillDocs(m, COLL, List.of(one(1, "s", "a", "n", 1), one(2, "s", "A", "n", 1.0), one(3, "s", "b", "n", 2)));
        Map<String, Integer> expected = Map.of("a", 2, "b", 1);
        Map<String, Integer> got = new LinkedHashMap<>();
        aggregate(m, en(2), Doc.of("$group", Doc.of("_id", "$s", "c", Doc.of("$sum", 1))))
        .forEach(d -> got.put(lower(d.get("_id")), number(d.get("c"))));
        assertEquals(expected, got, "a field");
        got.clear();
        aggregate(m, en(2), Doc.of("$group", Doc.of("_id", Doc.of("k", "$s", "n", "$n"), "c", Doc.of("$sum", 1))))
        .forEach(d -> got.put(lower(((Map<String, Object>) d.get("_id")).get("k")), number(d.get("c"))));
        assertEquals(expected, got, "a document");
        assertEquals(2, aggregate(m, en(2), Doc.of("$group", Doc.of("_id", Doc.of("$concat", List.of("$s", "x")), "c", Doc.of("$sum", 1)))).size(),
                     "an expression");
        got.clear();
        aggregate(m, en(2), Doc.of("$sortByCount", "$s")).forEach(d -> got.put(lower(d.get("_id")), number(d.get("count"))));
        assertEquals(expected, got, "$sortByCount");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void accumulators(Morphium m) {
        fillDocs(m, COLL, List.of(one(1, "s", "a", "a", List.of("x")), one(2, "s", "B", "a", List.of("X", "y")), one(3, "s", "c", "a", List.of("Y")),
                                  one(4, "s", "D", "a", List.of()), one(5, "s", "A", "a", List.of())));
        Map<String, Object> group = aggregate(m, en(2), Doc.of("$group", Doc.of("_id", null, "set", Doc.of("$addToSet", "$s"), "union",
                                    Doc.of("$setUnion", "$a"), "min", Doc.of("$min", "$s"), "max", Doc.of("$max", "$s")))).get(0);
        assertEquals(List.of("a", "b", "c", "d"), lowered(group.get("set")));
        assertEquals(List.of("x", "y"), lowered(group.get("union")));
        assertEquals("a", lower(group.get("min")));
        assertEquals("d", lower(group.get("max")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void bucket(Morphium m) {
        fillDocs(m, COLL, List.of(one(1, "s", "A"), one(2, "s", "b"), one(3, "s", "B"), one(4, "s", "C")));
        List<Map<String, Object>> buckets = aggregate(m, en(2), Doc.of("$bucket", Doc.of("groupBy", "$s", "boundaries", List.of("a", "b", "d"), "output",
                                            Doc.of("n", Doc.of("$sum", 1), "max", Doc.of("$max", "$s"), "set", Doc.of("$addToSet", "$s")))));
        assertEquals(List.of("a", "b"), buckets.stream().map(d -> lower(d.get("_id"))).sorted().toList());
        Map<String, Object> second = buckets.stream().filter(d -> "b".equals(lower(d.get("_id")))).findFirst().orElseThrow();
        assertEquals(3, number(second.get("n")));
        assertEquals("c", lower(second.get("max")));
        assertEquals(List.of("b", "c"), lowered(second.get("set")));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void lookupAndGraphLookup(Morphium m) {
        fillDocs(m, FROM, List.of(one(1, "k", "a"), one(2, "k", List.of("b", "C"))));
        fillDocs(m, COLL, List.of(one(1, "k", List.of("A", "c"))));
        List<Map<String, Object>> joined = (List<Map<String, Object>>) aggregate(m, en(2),
                                           Doc.of("$lookup", Doc.of("from", FROM, "localField", "k", "foreignField", "k", "as", "r"))).get(0).get("r");
        assertEquals(List.of(1, 2), joined.stream().map(d -> number(d.get("_id"))).sorted().toList());

        fillDocs(m, FROM, List.of(one(1, "name", "a", "next", "B", "t", "Y"), one(2, "name", "b", "next", "A", "t", "y"),
                                  one(3, "name", "c", "next", "a", "t", "no")));
        fillDocs(m, COLL, List.of(one(1, "start", "A")));
        Map<String, Object> stage = Doc.of("from", FROM, "startWith", "$start", "connectFromField", "next", "connectToField", "name", "as", "r");
        stage.put("depthField", "depth");
        stage.put("restrictSearchWithMatch", Doc.of("t", "y"));
        Map<String, Object> graph = aggregate(m, en(2), Doc.of("$graphLookup", stage)).get(0);
        Map<String, Integer> depths = new LinkedHashMap<>();
        ((List<Map<String, Object>>) graph.get("r")).forEach(d -> depths.put((String) d.get("name"), number(d.get("depth"))));
        assertEquals(Map.of("a", 0, "b", 1), depths);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void unionFacetAndCounting(Morphium m) {
        fillDocs(m, FROM, List.of(one(10, "s", "A"), one(11, "s", "b")));
        fillDocs(m, COLL, List.of(one(1, "s", "a"), one(2, "s", "A"), one(3, "s", "b")));
        assertEquals(3, aggregate(m, en(2), Doc.of("$match", Doc.of("s", "a")),
                                  Doc.of("$unionWith", Doc.of("coll", FROM, "pipeline", List.of(Doc.of("$match", Doc.of("s", "a")))))).size());
        Map<String, Object> facet = aggregate(m, en(2), Doc.of("$facet", Doc.of("f", List.of(Doc.of("$match", Doc.of("s", "a"))), "g",
                                    List.of(Doc.of("$group", Doc.of("_id", "$s")))))).get(0);
        assertEquals(2, ((List<?>) facet.get("f")).size());
        assertEquals(2, ((List<?>) facet.get("g")).size());
        assertEquals(2, number(aggregate(m, en(2), Doc.of("$match", Doc.of("s", "a")),
                                         Doc.of("$group", Doc.of("_id", 1, "n", Doc.of("$sum", 1)))).get(0).get("n")));
        assertEquals(2, number(aggregate(m, en(2), Doc.of("$match", Doc.of("s", "a")), Doc.of("$count", "n")).get(0).get("n")));
    }

    /** the error code of a $merge of {@link #COLL} into a target, 0 if it ran */
    private static int merge(Morphium m, String into, String on, Map<String, Object> collation) {
        return CollectionValidatorTest.codeOf(CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("aggregate", COLL, "pipeline",
                                              List.of(Doc.of("$project", "_id".equals(on) ? Doc.of("s", 1, "v", 1) : Doc.of("_id", 0, "s", 1, "v", 1)),
                                                      Doc.of("$merge", Doc.of("into", into, "on", on))), "cursor", Doc.of(), "collation", collation)));
    }

    private static void target(Morphium m, String name, Map<String, Object> indexCollation) {
        fillDocs(m, name, List.of(one(9, "s", "a", "keep", 1)));
        run(m, Doc.of("createIndexes", name, "indexes", List.of(Doc.of("key", Doc.of("s", 1), "name", "s_1", "unique", true, "collation", indexCollation))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void merge(Morphium m) {
        fillDocs(m, COLL, List.of(one(1, "s", "A", "v", 2)));
        target(m, FROM, en(2));
        assertEquals(0, merge(m, FROM, "s", en(2)));
        assertEquals(List.of(one(9, "s", "A", "keep", 1, "v", 2)), all(m, FROM));

        Map<String, Integer> expected = new LinkedHashMap<>();
        Map<String, Integer> got = new LinkedHashMap<>();
        Object[][] rows = {
            {Doc.of("locale", "en"), Doc.of("locale", "en", "strength", 2), 51183},
            {Doc.of("locale", "en", "strength", 2), Doc.of("locale", "en"), 51183},
            {Doc.of("locale", "en", "strength", 3), Doc.of("locale", "en"), 0},
            {Doc.of("locale", "da"), Doc.of("locale", "da", "caseFirst", "upper"), 0},
            {Doc.of("locale", "da"), Doc.of("locale", "da", "caseFirst", "off"), 51183},
            {Doc.of("locale", "en", "strength", 2), Doc.of("locale", "en", "strength", 2, "numericOrdering", false, "backwards", false), 0},
        };

        for (Object[] row : rows) {
            target(m, FROM, (Map<String, Object>) row[0]);
            expected.put(row[0] + " / " + row[1], (Integer) row[2]);
            got.put(row[0] + " / " + row[1], merge(m, FROM, "s", (Map<String, Object>) row[1]));
        }

        assertEquals(expected, got);

        // _id: its index is binary, so a collation needs a target that does not exist yet
        fillDocs(m, FROM, List.of(one(9, "s", "x")));
        assertEquals(51183, merge(m, FROM, "_id", en(2)));
        assertEquals(0, merge(m, FROM, "_id", Doc.of("locale", "simple")));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", FROM));
        assertEquals(0, merge(m, FROM, "_id", en(2)));
        assertEquals(List.of(1), values(all(m, FROM), "_id"));
        // ids the collation holds for equal stay two documents: the _id of the new target is binary
        fillDocs(m, COLL, List.of(one("A", "v", 1), one("a", "v", 2)));
        CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("drop", FROM));
        assertEquals(0, merge(m, FROM, "_id", en(2)));
        assertEquals(List.of("A", "a"), values(all(m, FROM), "_id"));
    }

    private static Map<String, Object> update(Morphium m, Map<String, Object> q, Object u, Object... options) {
        Map<String, Object> statement = Doc.of("q", q, "u", u, "collation", en(2));

        for (int i = 0; i < options.length; i += 2) {
            statement.put((String) options[i], options[i + 1]);
        }

        return run(m, Doc.of("update", COLL, "updates", List.of(statement)));
    }

    /** the document after an update of the one document of the collection, and how many were modified */
    private static List<Object> after(Morphium m, Map<String, Object> before, Map<String, Object> q, Object u, Object... options) {
        fillDocs(m, COLL, List.of(before));
        int modified = number(update(m, q, u, options).get("nModified"));
        return List.of(all(m, COLL).get(0), modified);
    }

    private record Row(String name, Map<String, Object> before, Map<String, Object> q, Map<String, Object> u, List<Map<String, Object>> filters,
                       Map<String, Object> expected, int modified) {
    }

    private static List<Row> updateRows() {
        Map<String, Object> id = Doc.of("_id", 1);
        List<Row> rows = new ArrayList<>();
        rows.add(new Row("$pull value", one(1, "a", List.of("a", "A", "b")), id, Doc.of("$pull", Doc.of("a", "A")), null, one(1, "a", List.of("b")), 1));
        rows.add(new Row("$pull $in", one(1, "a", List.of("a", "b", "B")), id, Doc.of("$pull", Doc.of("a", Doc.of("$in", List.of("A")))), null,
                         one(1, "a", List.of("b", "B")), 1));
        rows.add(new Row("$pull operator", one(1, "a", List.of("a", "B", "c")), id, Doc.of("$pull", Doc.of("a", Doc.of("$gte", "b"))), null,
                         one(1, "a", List.of("a")), 1));
        rows.add(new Row("$pull condition", one(1, "a", List.of(Doc.of("k", "a", "n", 1), Doc.of("k", "A", "n", 2), Doc.of("k", "b", "n", 3))), id,
                         Doc.of("$pull", Doc.of("a", Doc.of("k", "a"))), null, one(1, "a", List.of(Doc.of("k", "b", "n", 3))), 1));
        rows.add(new Row("$pull array element", one(1, "a", List.of(List.of("a"), List.of("A", "x"))), id, Doc.of("$pull", Doc.of("a", List.of("A"))), null,
                         one(1, "a", List.of(List.of("A", "x"))), 1));
        rows.add(new Row("$pullAll", one(1, "a", List.of("a", "A", "b", Doc.of("k", "c"))), id,
                         Doc.of("$pullAll", Doc.of("a", List.of("A", Doc.of("k", "C")))), null, one(1, "a", List.of("b")), 1));
        rows.add(new Row("$addToSet present", one(1, "a", List.of("a")), id, Doc.of("$addToSet", Doc.of("a", "A")), null, one(1, "a", List.of("a")), 0));
        rows.add(new Row("$addToSet $each", one(1, "a", List.of("a"), "o", List.of(Doc.of("k", "a"))), id,
                         Doc.of("$addToSet", Doc.of("a", Doc.of("$each", List.of("A", "b", "B")), "o", Doc.of("k", "A"))), null,
                         one(1, "a", List.of("a", "b"), "o", List.of(Doc.of("k", "a"))), 1));
        rows.add(new Row("$max equal", one(1, "s", "a"), id, Doc.of("$max", Doc.of("s", "A")), null, one(1, "s", "a"), 0));
        rows.add(new Row("$max", one(1, "s", "B"), id, Doc.of("$max", Doc.of("s", "a")), null, one(1, "s", "B"), 0));
        rows.add(new Row("$min", one(1, "s", "B"), id, Doc.of("$min", Doc.of("s", "a")), null, one(1, "s", "a"), 1));
        rows.add(new Row("$min equal", one(1, "s", "a"), id, Doc.of("$min", Doc.of("s", "A")), null, one(1, "s", "a"), 0));
        rows.add(new Row("$set another case", one(1, "s", "a"), id, Doc.of("$set", Doc.of("s", "A")), null, one(1, "s", "A"), 1));
        rows.add(new Row("$push $sort", one(1, "a", List.of("b", "C")), id,
                         Doc.of("$push", Doc.of("a", Doc.of("$each", List.of("a", "D"), "$sort", 1))), null, one(1, "a", List.of("a", "b", "C", "D")), 1));
        rows.add(new Row("$push $sort by field", one(1, "a", List.of(Doc.of("k", "b"), Doc.of("k", "C"))), id,
                         Doc.of("$push", Doc.of("a", Doc.of("$each", List.of(Doc.of("k", "a")), "$sort", Doc.of("k", -1)))), null,
                         one(1, "a", List.of(Doc.of("k", "C"), Doc.of("k", "b"), Doc.of("k", "a"))), 1));
        rows.add(new Row("arrayFilters", one(1, "a", List.of("a", "A", "b")), id, Doc.of("$set", Doc.of("a.$[e]", "hit")), List.of(Doc.of("e", "A")),
                         one(1, "a", List.of("hit", "hit", "b")), 1));
        rows.add(new Row("arrayFilters field", one(1, "a", List.of(Doc.of("k", "a"), Doc.of("k", "b"))), id, Doc.of("$set", Doc.of("a.$[e].hit", 1)),
                         List.of(Doc.of("e.k", "A")), one(1, "a", List.of(Doc.of("k", "a", "hit", 1), Doc.of("k", "b"))), 1));
        rows.add(new Row("positional", one(1, "a", List.of("x", "a", "A")), Doc.of("a", "A"), Doc.of("$set", Doc.of("a.$", "hit")), null,
                         one(1, "a", List.of("x", "hit", "A")), 1));
        rows.add(new Row("positional field", one(1, "a", List.of(Doc.of("k", "x"), Doc.of("k", "a"))), Doc.of("a.k", "A"), Doc.of("$set", Doc.of("a.$.hit", 1)),
                         null, one(1, "a", List.of(Doc.of("k", "x"), Doc.of("k", "a", "hit", 1))), 1));
        rows.add(new Row("positional $elemMatch", one(1, "a", List.of("x", "a")), Doc.of("a", Doc.of("$elemMatch", Doc.of("$eq", "A"))),
                         Doc.of("$set", Doc.of("a.$", "hit")), null, one(1, "a", List.of("x", "hit")), 1));
        return rows;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void updateOperators(Morphium m) {
        Map<String, Object> expected = new LinkedHashMap<>();
        Map<String, Object> got = new LinkedHashMap<>();

        for (Row row : updateRows()) {
            expected.put(row.name(), List.of(row.expected(), row.modified()));
            got.put(row.name(), row.filters() == null ? after(m, row.before(), row.q(), row.u())
                    : after(m, row.before(), row.q(), row.u(), "arrayFilters", row.filters()));
        }

        assertEquals(expected, got);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findAndModifyOperators(Morphium m) {
        Map<String, Object> expected = new LinkedHashMap<>();
        Map<String, Object> got = new LinkedHashMap<>();

        for (Row row : updateRows()) {
            fillDocs(m, COLL, List.of(row.before()));
            Map<String, Object> command = Doc.of("findAndModify", COLL, "query", row.q(), "update", row.u(), "new", true, "collation", en(2));

            if (row.filters() != null) {
                command.put("arrayFilters", row.filters());
            }

            expected.put(row.name(), row.expected());
            got.put(row.name(), run(m, command).get("value"));
        }

        assertEquals(expected, got);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void pipelineUpdateAndUpsert(Morphium m) {
        fillDocs(m, COLL, List.of(one(1, "s", "a"), one(2, "s", "A"), one(3, "s", "b")));
        assertEquals(2, number(update(m, Doc.of("s", "A"), List.of(Doc.of("$set", Doc.of("hit", true))), "multi", true).get("nModified")));
        assertEquals(List.of(1, 2), matching(m, "_id", Doc.of("hit", true), en(3)));
        // an upsert that inserts runs its operators under the collation as well
        fillDocs(m, COLL, List.of());
        update(m, Doc.of("_id", 5), Doc.of("$addToSet", Doc.of("a", Doc.of("$each", List.of("a", "A")))), "upsert", true);
        assertEquals(List.of(one(5, "a", List.of("a"))), all(m, COLL));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void bulkWriteCommand(Morphium m) {
        fillDocs(m, COLL, List.of(one(1, "s", "a", "a", List.of("a", "A", "b"))));
        String ns = m.getDatabase() + "." + COLL;
        runOn(m, "admin", Doc.of("bulkWrite", 1, "ops", List.of(Doc.of("update", 0, "filter", Doc.of("s", "A"), "updateMods",
                                 Doc.of("$pull", Doc.of("a", "A")), "collation", en(2))), "nsInfo", List.of(Doc.of("ns", ns))));
        assertEquals(List.of("b"), all(m, COLL).get(0).get("a"));
    }
}
