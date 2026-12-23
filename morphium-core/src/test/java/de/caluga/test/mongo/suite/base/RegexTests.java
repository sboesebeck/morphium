package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.RegexOptions;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import de.caluga.morphium.Morphium;

@Tag("core")
public class RegexTests extends MultiDriverTestBase {

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void simpleRegexTests(Morphium morphium) throws Exception  {
        createTestData(morphium);
        Query<UncachedObject> waitQuery = morphium.createQueryFor(UncachedObject.class);
        waitQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        TestUtils.waitForConditionToBecomeTrue(1500, "Writes failed??!?", () -> waitQuery.countAll() == 100);

        Query<UncachedObject> uppercaseQuery = morphium.createQueryFor(UncachedObject.class);
        uppercaseQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> uppercaseMatches = uppercaseQuery.f(UncachedObject.Fields.strValue).matches("VALUE.*").asList();
        assertEquals(50, uppercaseMatches.size());

        Query<UncachedObject> endingNineQuery = morphium.createQueryFor(UncachedObject.class);
        endingNineQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> lst = endingNineQuery.f(UncachedObject.Fields.strValue).matches("9$").asList();
        assertTrue(lst.size() > 1);
        for (UncachedObject o : lst) {
            assertTrue (o.getStrValue().endsWith("9"));
        }

    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void patternRegexTest(Morphium morphium) throws Exception  {
        createTestData(morphium);
        Query<UncachedObject> waitQuery = morphium.createQueryFor(UncachedObject.class);
        waitQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        TestUtils.waitForConditionToBecomeTrue(1500, "Writes failed??!?", ()->waitQuery.countAll() == 100);

        Query<UncachedObject> uppercaseQuery = morphium.createQueryFor(UncachedObject.class);
        uppercaseQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> uppercaseMatches = uppercaseQuery.f(UncachedObject.Fields.strValue).matches(Pattern.compile("VALUE.*")).asList();
        assertEquals(50, uppercaseMatches.size());

        Query<UncachedObject> endingNineQuery = morphium.createQueryFor(UncachedObject.class);
        endingNineQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> lst = endingNineQuery.f(UncachedObject.Fields.strValue).matches(Pattern.compile("9$")).asList();
        assertTrue(lst.size() > 1);
        for (UncachedObject o : lst) {
            assertTrue(o.getStrValue().endsWith("9"));
        }

    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void regexOptionTest(Morphium morphium) throws Exception  {
        createTestData(morphium);
        Query<UncachedObject> waitQuery = morphium.createQueryFor(UncachedObject.class);
        waitQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        TestUtils.waitForConditionToBecomeTrue(1500, "Writes failed??!?", ()->waitQuery.countAll() == 100);

        Query<UncachedObject> exactMatchQuery = morphium.createQueryFor(UncachedObject.class);
        exactMatchQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> exactMatch = exactMatchQuery.f(UncachedObject.Fields.strValue).matches("value 9$", "i").asList();
        assertEquals(1, exactMatch.size());
        Query<UncachedObject> regexQuery = morphium.createQueryFor(UncachedObject.class);
        regexQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> lst = regexQuery.f(UncachedObject.Fields.strValue).matches("value .*9$", "i").asList();
        assertTrue(lst.size() > 1);
        for (UncachedObject o : lst) {
            assertTrue(o.getStrValue().endsWith("9"));
        }

    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void patternOptionTest(Morphium morphium) throws Exception  {
        createTestData(morphium);
        Query<UncachedObject> waitQuery = morphium.createQueryFor(UncachedObject.class);
        waitQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        TestUtils.waitForConditionToBecomeTrue(1500, "Writes failed??!?", ()->waitQuery.countAll() == 100);

        Query<UncachedObject> exactMatchQuery = morphium.createQueryFor(UncachedObject.class);
        exactMatchQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> exactMatch = exactMatchQuery.f(UncachedObject.Fields.strValue)
                                                        .matches(Pattern.compile("value 9$", Pattern.CASE_INSENSITIVE))
                                                        .asList();
        assertEquals(1, exactMatch.size());
        Query<UncachedObject> regexQuery = morphium.createQueryFor(UncachedObject.class);
        regexQuery.setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY);
        List<UncachedObject> lst = regexQuery.f(UncachedObject.Fields.strValue).matches(Pattern.compile("value .*9$", Pattern.CASE_INSENSITIVE)).asList();
        assertTrue(lst.size() > 1);
        for (UncachedObject o : lst) {
            assertTrue(o.getStrValue().endsWith("9"));
        }

    }


    // ---- MOR-133: regular expression flags -------------------------------------------------------------------------------------------------------------------
    // Every expected value below was probed on mongod 9.0.4 (mongosh, the same documents).

    private static final AtomicInteger COUNTER = new AtomicInteger();

    @FunctionalInterface
    private interface Action {
        void run(MongoConnection con) throws Exception;
    }

    private static void with(Morphium m, Action action) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            action.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> doc(Object... keyValue) {
        Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 0; i < keyValue.length; i += 2) {
            map.put((String) keyValue[i], keyValue[i + 1]);
        }

        return map;
    }

    /**
     * a collection of its own: 1 "x\nab", 2 "a\nb", 3 A-umlaut, 4 "a\r\nb", 5 arr [foo, bar], 6 "A B", 7 a stored regex /a/i, 8 "a\rb", 9 the number 5
     */
    private static String regexCollection(Morphium m) throws Exception {
        String coll = "regex_flags_" + COUNTER.incrementAndGet() + "_" + System.nanoTime();
        List<Map<String, Object>> docs = new ArrayList<>();
        docs.add(doc("_id", 1, "txt", "x\nab"));
        docs.add(doc("_id", 2, "txt", "a\nb"));
        docs.add(doc("_id", 3, "txt", "\u00c4"));
        docs.add(doc("_id", 4, "txt", "a\r\nb"));
        docs.add(doc("_id", 5, "arr", new ArrayList<>(List.of("foo", "bar"))));
        docs.add(doc("_id", 6, "txt", "A B"));
        docs.add(doc("_id", 7, "re", Pattern.compile("a", Pattern.CASE_INSENSITIVE)));
        docs.add(doc("_id", 8, "txt", "a\rb"));
        docs.add(doc("_id", 9, "n", 5));
        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(docs).execute());
        return coll;
    }

    private static List<Object> ids(Morphium m, String coll, Map<String, Object> filter) throws Exception {
        List<Object> ids = new ArrayList<>();
        with(m, con -> {
            for (Map<String, Object> d : new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(filter).setSort(Doc.of("_id", 1)).execute()) {
                ids.add(d.get("_id"));
            }
        });
        return ids;
    }

    private static MorphiumDriverException driverException(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException mde) {
                return mde;
            }
        }

        throw new AssertionError("no MorphiumDriverException in the cause chain", t);
    }

    private static void assertRefused(Morphium m, String coll, Map<String, Object> filter, int code, String message) {
        Throwable t = assertThrows(Throwable.class, () -> ids(m, coll, filter), filter + " answered instead of raising");
        MorphiumDriverException mde = driverException(t);
        assertNotNull(mde.getMongoCode(), filter + ": no code, " + mde.getMessage());
        assertEquals(code, ((Number) mde.getMongoCode()).intValue(), filter + ": " + mde.getMessage());
        assertTrue(mde.getMessage().contains(message), filter + ": " + mde.getMessage());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRawPatternWithTwoFlagsFindsWhatTheOptionsFind(Morphium m) throws Exception {
        try (m) {
            // reproduction 1 of MOR-133: the encoder sent "m" only, the InMemoryDriver compared the Pattern as a value
            String coll = regexCollection(m);
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", "^AB", "$options", "im"))));
            assertEquals(List.of(1), ids(m, coll, doc("txt", Pattern.compile("^AB", Pattern.CASE_INSENSITIVE | Pattern.MULTILINE))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void matchesWithADotallPatternFindsTheDocument(Morphium m) throws Exception {
        try (m) {
            // reproduction 2 of MOR-133: f().matches(Pattern) knew i and m only
            m.dropCollection(UncachedObject.class);
            m.store(new UncachedObject("a\nb", 1));
            m.store(new UncachedObject("a b", 2));
            TestUtils.waitForConditionToBecomeTrue(10000, "the documents did not arrive", () -> m.createQueryFor(UncachedObject.class).countAll() == 2);
            List<UncachedObject> hits = m.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.strValue).matches(Pattern.compile("a.b", Pattern.DOTALL)).sort("counter").asList();
            assertEquals(2, hits.size());
            assertEquals("a\nb", hits.get(0).getStrValue());
            hits = m.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.strValue).matches(Pattern.compile("A # the first letter\n.B", Pattern.DOTALL | Pattern.COMMENTS | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE))
                    .sort("counter").asList();
            assertEquals(2, hits.size(), "s, x, i and u together");
            hits = m.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.strValue).not().matches(Pattern.compile("a.b", Pattern.DOTALL)).asList();
            assertEquals(0, hits.size(), "negated");
            hits = m.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.strValue).matches(Pattern.compile("a.b")).asList();
            assertEquals(1, hits.size(), "without DOTALL the dot does not match the line feed");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRawDotallPatternFindsTheDocument(Morphium m) throws Exception {
        try (m) {
            // reproduction 3 of MOR-133: 1 hit on MongoDB, 0 on the InMemoryDriver
            String coll = regexCollection(m);
            assertEquals(List.of(2, 8), ids(m, coll, doc("txt", Pattern.compile("a.b", Pattern.DOTALL))));
            assertEquals(List.of(2, 6, 8), ids(m, coll, doc("txt", Pattern.compile("^a . b$", Pattern.DOTALL | Pattern.COMMENTS | Pattern.MULTILINE | Pattern.CASE_INSENSITIVE))));
            assertEquals(List.of(3), ids(m, coll, doc("txt", Pattern.compile("^\u00e4$", Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE))));
            assertEquals(List.of(8), ids(m, coll, doc("txt", Pattern.compile("a.b", Pattern.UNIX_LINES))), "UNIX_LINES is what mongod does anyway");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyOptionLetterWorks(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            assertEquals(List.of(2, 8), ids(m, coll, doc("txt", doc("$regex", "a.b", "$options", "s"))), "s");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", "a # c\n b", "$options", "x"))), "x");
            assertEquals(List.of(), ids(m, coll, doc("txt", doc("$regex", "A B", "$options", "x"))), "x ignores the blank");
            assertEquals(List.of(2, 4, 8), ids(m, coll, doc("txt", doc("$regex", "^a", "$options", "u"))), "u");
            assertEquals(List.of(2, 6, 8), ids(m, coll, doc("txt", doc("$regex", "^a . b$", "$options", "imsx"))), "imsx");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", "^AB", "$options", "mimi"))), "repeated and unsorted letters");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$options", "im", "$regex", "^AB"))), "$options before $regex");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", "^AB", "$options", "im", "$ne", "q"))), "next to another operator");
            assertEquals(List.of(2, 3, 4, 5, 6, 7, 8, 9), ids(m, coll, doc("txt", doc("$not", doc("$regex", "^AB", "$options", "im")))), "inside $not");
            assertEquals(List.of(5), ids(m, coll, doc("arr", doc("$elemMatch", doc("$regex", "^FO", "$options", "i")))), "inside $elemMatch");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void caseInsensitiveIsUnicodeWide(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            assertEquals(List.of(3), ids(m, coll, doc("txt", doc("$regex", "^\u00e4$", "$options", "i"))));
            assertEquals(List.of(3), ids(m, coll, doc("txt", Pattern.compile("^\u00e4$", Pattern.CASE_INSENSITIVE))), "the i of a Pattern is the i of mongod on the server");
            assertEquals(List.of(), ids(m, coll, doc("txt", doc("$regex", "^\u00e4$"))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void onlyTheLineFeedEndsALine(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            assertEquals(List.of(2), ids(m, coll, doc("txt", doc("$regex", "a$", "$options", "m"))), "a$ with m: not before \\r\\n, not before \\r");
            assertEquals(List.of(), ids(m, coll, doc("txt", doc("$regex", "a$"))), "a$ without m");
            assertEquals(List.of(8), ids(m, coll, doc("txt", doc("$regex", "a.b"))), "the dot matches \\r, not \\n");
            assertEquals(List.of(2), ids(m, coll, doc("txt", Pattern.compile("a$", Pattern.MULTILINE))), "the same for a raw Pattern");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRawPatternIsAPredicateInEveryPosition(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            Pattern ab = Pattern.compile("^ab", Pattern.CASE_INSENSITIVE | Pattern.MULTILINE);
            assertEquals(List.of(1), ids(m, coll, doc("txt", ab)), "as the value of a field");
            assertEquals(List.of(5), ids(m, coll, doc("arr", Pattern.compile("^fo"))), "against an array: any element");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$in", List.of(ab, "zzz")))), "in $in");
            assertEquals(List.of(1, 6), ids(m, coll, doc("txt", doc("$in", List.of(ab, "A B")))), "in $in next to a value that matches");
            assertEquals(List.of(2, 3, 4, 5, 6, 7, 8, 9), ids(m, coll, doc("txt", doc("$nin", List.of(ab)))), "in $nin");
            assertEquals(List.of(2, 3, 4, 5, 7, 8, 9), ids(m, coll, doc("txt", doc("$nin", List.of(ab, "A B")))), "in $nin next to a value");
            assertEquals(List.of(5), ids(m, coll, doc("arr", doc("$all", List.of(Pattern.compile("^fo"), Pattern.compile("^BA", Pattern.CASE_INSENSITIVE))))), "in $all");
            assertEquals(List.of(), ids(m, coll, doc("arr", doc("$all", List.of(Pattern.compile("^fo"), Pattern.compile("^BA"))))), "in $all, one does not match");
            assertEquals(List.of(5), ids(m, coll, doc("arr", doc("$all", List.of(Pattern.compile("^fo"), "bar")))), "in $all next to a value");
            assertEquals(List.of(2, 3, 4, 5, 6, 7, 8, 9), ids(m, coll, doc("txt", doc("$not", ab))), "as the operand of $not");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", Pattern.compile("^AB"), "$options", "im"))), "$regex: Pattern without flags takes the $options");
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", ab))), "$regex: Pattern with flags");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRawPatternIsAPredicateOnAnIndexedField(Morphium m) throws Exception {
        try (m) {
            // the InMemoryDriver planned {txt: Pattern} as an equality lookup in the index
            String coll = regexCollection(m);
            with(m, con -> new de.caluga.morphium.driver.commands.CreateIndexesCommand(con).setDb(m.getDatabase()).setColl(coll)
                 .addIndex(new de.caluga.morphium.IndexDescription().setKey(Doc.of("txt", 1)).setName("txt_1")).execute());
            Pattern ab = Pattern.compile("^ab", Pattern.CASE_INSENSITIVE | Pattern.MULTILINE);
            assertEquals(List.of(1), ids(m, coll, doc("txt", ab)));
            assertEquals(List.of(1, 6), ids(m, coll, doc("txt", doc("$in", List.of(ab, "A B")))));
            assertEquals(List.of(6), ids(m, coll, doc("txt", "A B")), "a value is still found through the index");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void eqWithAPatternComparesTheValue(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            Pattern stored = Pattern.compile("a", Pattern.CASE_INSENSITIVE);
            assertEquals(List.of(), ids(m, coll, doc("txt", doc("$eq", stored))), "$eq does not match the regular expression against a string");
            assertEquals(List.of(), ids(m, coll, doc("txt", doc("$eq", Pattern.compile("^ab", Pattern.CASE_INSENSITIVE | Pattern.MULTILINE)))), "the same for the Pattern that finds 1 as a predicate");
            assertEquals(List.of(), ids(m, coll, doc("re", doc("$eq", Pattern.compile("a")))), "other flags than the stored regular expression: another value");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whatMongodRefusesIsRefused(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            assertRefused(m, coll, doc("txt", doc("$ne", Pattern.compile("a"))), 2, "Can't have regex as arg to $ne.");
            assertRefused(m, coll, doc("txt", doc("$regex", Pattern.compile("^AB", Pattern.CASE_INSENSITIVE), "$options", "m")), 51075, "options set in both $regex and $options");
            assertRefused(m, coll, doc("txt", doc("$regex", Pattern.compile("^AB", Pattern.CASE_INSENSITIVE), "$options", "")), 51075, "options set in both $regex and $options");
            assertRefused(m, coll, doc("txt", doc("$regex", "a", "$options", 1)), 2, "$options has to be a string");
            assertRefused(m, coll, doc("txt", doc("$options", "i")), 2, "$options needs a $regex");
            assertRefused(m, coll, doc("txt", doc("$in", List.of("a"), "$options", "i")), 2, "$options needs a $regex");
            assertRefused(m, coll, doc("$or", List.of(doc("txt", doc("$regex", "a", "$options", "q")))), 51108, "invalid flag in regex options: q");
            assertRefused(m, coll, doc("txt", doc("$not", doc("$regex", "a", "$options", "q"))), 51108, "invalid flag in regex options: q");
            // the collection is as it was, and the connection serves the next read
            assertEquals(List.of(1), ids(m, coll, doc("txt", doc("$regex", "^AB", "$options", "im"))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anUnknownOptionLetterIsRefusedOnAnEmptyCollection(Morphium m) throws Exception {
        try (m) {
            String empty = "regex_flags_empty_" + COUNTER.incrementAndGet() + "_" + System.nanoTime();
            assertEquals(List.of(), ids(m, empty, doc("txt", doc("$regex", "a", "$options", "i"))), "a good letter: no hit, no error");

            for (String letter : new String[] {"q", "l", "I"}) {
                assertRefused(m, empty, doc("txt", doc("$regex", "a", "$options", letter)), 51108, "invalid flag in regex options: " + letter);
                assertRefused(m, empty, doc("txt", doc("$regex", "a", "$options", "i" + letter)), 51108, "invalid flag in regex options: " + letter);
            }

            // a count and a delete are refused like the find
            Throwable fromCount = assertThrows(Throwable.class, () -> m.createQueryFor(UncachedObject.class).setCollectionName(empty).rawQuery(doc("txt", doc("$regex", "a", "$options", "q"))).countAll());
            assertEquals(51108, ((Number) driverException(fromCount).getMongoCode()).intValue(), "countAll: " + fromCount);
            Throwable fromDelete = assertThrows(Throwable.class, () -> m.createQueryFor(UncachedObject.class).setCollectionName(empty).rawQuery(doc("txt", doc("$regex", "a", "$options", "q"))).delete());
            assertTrue(String.valueOf(driverException(fromDelete).getMessage()).contains("invalid flag in regex options: q"), "delete: " + fromDelete);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aJavaFlagWithoutAnOptionIsRefused(Morphium m) throws Exception {
        try (m) {
            String coll = regexCollection(m);
            Map<String, Integer> refused = new LinkedHashMap<>();
            refused.put("LITERAL", Pattern.LITERAL);
            refused.put("CANON_EQ", Pattern.CANON_EQ);
            refused.put("UNICODE_CHARACTER_CLASS", Pattern.UNICODE_CHARACTER_CLASS);

            for (var entry : refused.entrySet()) {
                Pattern bad = Pattern.compile("a", entry.getValue());
                // the mapping itself says what the message is: it is the cause on every driver
                String expected = assertThrows(IllegalArgumentException.class, () -> RegexOptions.fromFlags(bad.flags())).getMessage();
                assertTrue(expected.contains(entry.getKey()), expected);

                // through the query API: at the call
                IllegalArgumentException atTheCall = assertThrows(IllegalArgumentException.class,
                                                     () -> m.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.strValue).matches(bad), entry.getKey());
                assertEquals(expected, atTheCall.getMessage());

                // through a raw filter: a good Pattern before and after must not change the answer
                assertEquals(List.of(1, 2, 4, 8), ids(m, coll, doc("txt", Pattern.compile("a"))));

                for (Map<String, Object> filter : List.of(doc("txt", bad), doc("txt", doc("$in", List.of(bad))), doc("txt", doc("$regex", bad)), doc("txt", doc("$not", bad)))) {
                    Throwable t = assertThrows(Throwable.class, () -> ids(m, coll, filter), entry.getKey() + " answered instead of raising: " + filter);
                    MorphiumDriverException mde = driverException(t);
                    assertTrue(mde.getMessage().startsWith("Error sending Request"), entry.getKey() + ": " + mde.getMessage());
                    assertNotNull(mde.getCause(), entry.getKey() + ": the cause of the refusal");
                    assertEquals(expected, mde.getCause().getMessage(), entry.getKey());
                }

                // a document with such a Pattern is not stored either
                Throwable t = assertThrows(Throwable.class, () -> with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll)
                                           .setDocuments(new ArrayList<>(List.of(doc("_id", 100, "re", bad)))).execute()), entry.getKey() + " was stored");
                assertEquals(expected, driverException(t).getCause().getMessage(), entry.getKey());
                assertEquals(List.of(1, 2, 4, 8), ids(m, coll, doc("txt", Pattern.compile("a"))));
                assertEquals(List.of(), ids(m, coll, doc("_id", 100)));
            }

            // UNIX_LINES has no option and needs none
            assertEquals(List.of(2), ids(m, coll, doc("txt", Pattern.compile("a$", Pattern.MULTILINE | Pattern.UNIX_LINES))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStoredPatternKeepsItsFlags(Morphium m) throws Exception {
        try (m) {
            String coll = "regex_flags_stored_" + COUNTER.incrementAndGet() + "_" + System.nanoTime();
            int flags = Pattern.CASE_INSENSITIVE | Pattern.MULTILINE | Pattern.DOTALL | Pattern.UNICODE_CASE | Pattern.COMMENTS;
            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(new ArrayList<>(List.of(doc("_id", 1, "re", Pattern.compile("a b", flags))))).execute());
            List<Map<String, Object>> docs = new ArrayList<>();
            with(m, con -> docs.addAll(new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(doc("_id", 1)).execute()));
            assertEquals(1, docs.size());
            Pattern back = (Pattern) docs.get(0).get("re");
            assertEquals("a b", back.pattern());
            assertEquals(flags, back.flags());
        }
    }


    public void createTestData(Morphium morphium) {
        for (int i = 0; i < 100; i++) {
            String v;
            if (i % 2 == 0) {
                v = "VALUE " + (i + 1);
            } else {
                v = "value " + (i + 1);
            }
            UncachedObject o = new UncachedObject(v, i);
            morphium.store(o);
        }
    }
}
