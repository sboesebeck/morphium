package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.MongoType;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.QueryHelper;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.base.GeoSearchTests;
import de.caluga.test.mongo.suite.data.EmbeddedObject;
import de.caluga.test.mongo.suite.data.ListContainer;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@Tag("inmemory")
public class QueryHelperTest extends MorphiumInMemTestBase {

    @Test
    public void typeTest() {
        UncachedObject uc = new UncachedObject("strVal", 12);
        uc.setDval(12.0);
        uc.setMorphiumId(new MorphiumId());
        uc.setBinaryData(new byte[] {1, 2, 3, 4});
        uc.setLongData(new long[] {12L, 10202L});
        uc.setFloatData(new float[] {12.0f, 122f});

        var query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.morphiumId).type(MongoType.OBJECT_ID).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.morphiumId).type(MongoType.INTEGER).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.counter).type(MongoType.INTEGER).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.counter).type(MongoType.STRING).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.binaryData).type(MongoType.BINARY_DATA).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.longData).type(MongoType.LONG).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.longData).type(MongoType.STRING).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));

        // the mapper leaves a null field out, and MongoDB's $type: "null" matches a stored null only, not a missing field (GH-401)
        query = morphium.createQueryFor(UncachedObject.class).f(UncachedObject.Fields.boolData).type(MongoType.NULL).toQueryObject();
        assertFalse(morphium.getMapper().serialize(uc).containsKey("bool_data"));
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(uc), null));
        assertTrue(QueryHelper.matchesQuery(query, Doc.of("bool_data", null), null));

    }
    @Test
    public void geoSearchWithinBoxTest()  {
        GeoSearchTests.Place p = new GeoSearchTests.Place();
        List<Double> pos = new ArrayList<>();
        pos.add(100.0);
        pos.add(100.0);
        p.setName("P100");
        p.setPosition(pos);

        var query = morphium.createQueryFor(GeoSearchTests.Place.class).f(GeoSearchTests.Place.Fields.position).geoWithinBox(90.0, 90.0, 110.0, 110.0).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(p), null));

        query = morphium.createQueryFor(GeoSearchTests.Place.class).f(GeoSearchTests.Place.Fields.position).geoWithinBox(110.0, 90.0, 130.0, 110.0).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(p), null));

    }

    @Test
    public void elemAllTest() {
        ListContainer c = new ListContainer();
        c.addString("test 1");
        c.addString("test 2");
        c.addString("test 3");
        Map<String, Object> query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.stringList).all("test 1", "test 2").toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));
        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.stringList).all("test 1", "test not").toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.stringList).size(3).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.stringList).size(1).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));
    }

    @Test
    public void elemMatchTest() {
        ListContainer c = new ListContainer();
        c.addString("test 1");
        c.addString("test 2");
        c.addString("test 3");

        Map<String, Object> query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.stringList).elemMatch(Doc.of("$eq", "test 1")).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.stringList).elemMatch(Doc.of("$eq", "test no")).toQueryObject();

        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));
        c = new ListContainer();
        c.addEmbedded(new EmbeddedObject("test1", "val1", 12));
        c.addEmbedded(new EmbeddedObject("test2", "val2", 42));
        c.addEmbedded(new EmbeddedObject("test3", "val3", 451));

        var embQ = morphium.createQueryFor(EmbeddedObject.class).f(EmbeddedObject.Fields.name).eq("test1");
        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.embeddedObjectList).elemMatch(embQ).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        embQ = morphium.createQueryFor(EmbeddedObject.class).f(EmbeddedObject.Fields.name).eq("test no");
        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.embeddedObjectList).elemMatch(embQ).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        embQ = morphium.createQueryFor(EmbeddedObject.class).f(EmbeddedObject.Fields.testValueLong).gt(42);
        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.embeddedObjectList).elemMatch(embQ).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        embQ = morphium.createQueryFor(EmbeddedObject.class).f(EmbeddedObject.Fields.testValueLong).gt(45).f(EmbeddedObject.Fields.testValueLong).lt(400);
        query = morphium.createQueryFor(ListContainer.class).f(ListContainer.Fields.embeddedObjectList).elemMatch(embQ).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, morphium.getMapper().serialize(c), null));

        assertTrue(QueryHelper.matchesQuery(
            Doc.of("arr", Doc.of("$elemMatch", Doc.of("x", Doc.of("$gt", 2)))),
            Doc.of("arr", List.of(Doc.of("x", 3))),
            null
        ));
    }

    @Test
    public void bitMatchTest() {
        Map<String, Object> doc = UtilsMap.of("counter",12, "str_value", "hello");
        Map<String, Object> query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAllClear(0, 1).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, doc, null));
        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAllClear(0, 1, 2).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, doc, null));

        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAllSet(2, 3).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, doc, null));
        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAllSet(0, 2, 3).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, doc, null));

        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAnySet(0, 1, 2, 3).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, doc, null));
        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAnySet(0, 1).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, doc, null));

        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAnyClear(0, 1, 2, 3).toQueryObject();
        assertTrue(QueryHelper.matchesQuery(query, doc, null));
        query = morphium.createQueryFor(UncachedObject.class).f("counter").bitsAnyClear(2, 3).toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void simpleMatchTest() {
        Map<String, Object> doc = UtilsMap.of("counter", 12, "str_value", "hello");

        Map<String, Object> query = morphium.createQueryFor(UncachedObject.class).f("counter").eq(12)
         .f("str_value").eq("not hello").toQueryObject();
        assertFalse(QueryHelper.matchesQuery(query, doc, null));

        query = morphium.createQueryFor(UncachedObject.class).f("counter").eq(12)
         .f("strValue").eq("hello").toQueryObject();

        assertTrue(QueryHelper.matchesQuery(query, doc, null));

    }

    @Test
    public void referenceListSimpleEqTest() {
        UncachedObject referenced = new UncachedObject();
        referenced.setMorphiumId(new MorphiumId());
        ListContainer container = new ListContainer();
        container.addRef(referenced);

        Map<String, Object> serialized = morphium.getMapper().serialize(container);
        Map<String, Object> query = morphium.createQueryFor(ListContainer.class)
         .f(ListContainer.Fields.refList).eq(referenced).toQueryObject();

        assertTrue(query.containsKey("ref_list.refid"), () -> "Missing ref_list.refid key: " + query.keySet());
        assertInstanceOf(ObjectId.class, query.get("ref_list.refid"), () -> "Unexpected value type: " + query.get("ref_list.refid").getClass());

        assertTrue(QueryHelper.matchesQuery(query, serialized, null));
    }

    @Test
    public void referenceListQueryMatches() {
        morphium.dropCollection(ListContainer.class);
        morphium.dropCollection(UncachedObject.class);

        UncachedObject referenced = new UncachedObject();
        referenced.setStrValue("ref");
        referenced.setCounter(42);
        morphium.store(referenced);
        waitForWrites();

        ListContainer container = new ListContainer();
        container.addRef(referenced);
        morphium.store(container);
        waitForWrites();

        assertEquals(1, morphium.createQueryFor(ListContainer.class)
         .f("refList").eq(referenced).countAll());
    }

    @Test
    public void combinedRangeOperatorTest() {
        Map<String, Object> doc = UtilsMap.of("value", 10);

        Map<String, Object> query = Doc.of("value", Doc.of("$gte", 5, "$lte", 15));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("value", Doc.of("$gte", 11, "$lte", 12));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void regexOptionsTest() {
        Map<String, Object> doc = UtilsMap.of("text", "Hello\nWorld");

        Map<String, Object> query = Doc.of("text", Doc.of("$regex", "world", "$options", "i"));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("text", Doc.of("$regex", "^world", "$options", "im"));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("text", Doc.of("$regex", "^world"));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void regexFlagsAndRawPatternTest() {
        // MOR-133, through matchesQuery (the compiled evaluator) and the interpreter; expected values as mongod answers
        Map<String, Object> doc = UtilsMap.of("text", "x\nab", "tags", List.of("foo", "bar"));
        java.util.regex.Pattern abIm = java.util.regex.Pattern.compile("^AB", java.util.regex.Pattern.CASE_INSENSITIVE | java.util.regex.Pattern.MULTILINE);
        Map<Map<String, Object>, Boolean> expected = new java.util.LinkedHashMap<>();
        expected.put(Doc.of("text", abIm), true);
        expected.put(Doc.of("text", java.util.regex.Pattern.compile("^AB", java.util.regex.Pattern.MULTILINE)), false);
        expected.put(Doc.of("text", java.util.regex.Pattern.compile("x.ab", java.util.regex.Pattern.DOTALL)), true);
        expected.put(Doc.of("text", java.util.regex.Pattern.compile("x.ab")), false);
        expected.put(Doc.of("text", Doc.of("$regex", "x.ab", "$options", "s")), true);
        expected.put(Doc.of("text", Doc.of("$regex", "x . a b", "$options", "sx")), true);
        expected.put(Doc.of("text", Doc.of("$regex", "^ab$", "$options", "mu")), true);
        expected.put(Doc.of("text", Doc.of("$in", List.of(abIm, "q"))), true);
        expected.put(Doc.of("text", Doc.of("$nin", List.of(abIm, "q"))), false);
        expected.put(Doc.of("text", Doc.of("$not", abIm)), false);
        expected.put(Doc.of("text", Doc.of("$eq", abIm)), false);
        expected.put(Doc.of("tags", java.util.regex.Pattern.compile("^BA", java.util.regex.Pattern.CASE_INSENSITIVE)), true);
        expected.put(Doc.of("tags", Doc.of("$all", List.of(java.util.regex.Pattern.compile("^fo"), java.util.regex.Pattern.compile("r$")))), true);
        expected.put(Doc.of("tags", Doc.of("$all", List.of(java.util.regex.Pattern.compile("^fo"), java.util.regex.Pattern.compile("^r")))), false);

        for (var entry : expected.entrySet()) {
            assertEquals(entry.getValue(), QueryHelper.matchesQuery(entry.getKey(), doc, null), "compiled: " + entry.getKey());
            assertEquals(entry.getValue(), QueryHelper.matchesQueryInterpreted(entry.getKey(), doc, null), "interpreted: " + entry.getKey());
        }

        assertTrue(QueryHelper.matchesQuery(Doc.of("text", Doc.of("$regex", "^\u00e4$", "$options", "i")), UtilsMap.of("text", "\u00c4"), null), "i is Unicode-wide");
        assertFalse(QueryHelper.matchesQuery(Doc.of("text", Doc.of("$regex", "a$", "$options", "m")), UtilsMap.of("text", "a\r\nb"), null), "only \\n ends a line");

        for (Map<String, Object> refused : List.of(Doc.of("text", Doc.of("$regex", "a", "$options", "q")), Doc.of("text", Doc.of("$regex", "a", "$options", "I")),
                Doc.of("text", Doc.of("$regex", "a", "$options", 1)), Doc.of("text", Doc.of("$options", "i")), Doc.of("text", Doc.of("$ne", abIm)),
                Doc.of("text", Doc.of("$regex", abIm, "$options", "s")))) {
            assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class, () -> QueryHelper.matchesQuery(refused, doc, null), "compiled: " + refused);
            assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class, () -> QueryHelper.matchesQueryInterpreted(refused, doc, null), "interpreted: " + refused);
            assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class, () -> QueryHelper.validateQuery(refused), "validateQuery: " + refused);
        }
    }

    @Test
    public void textSearchTokenizationTest() {
        Map<String, Object> doc = UtilsMap.of("description",  "The quick brown fox jumps over the lazy dog");

        Map<String, Object> query = Doc.of("description", Doc.of("$text", "quick \"brown fox\""));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("description", Doc.of("$text", "hedgehog"));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void rootLevelTextSearchTest() {
        // Test MongoDB-compatible root-level $text query format
        // { $text: { $search: "search terms" } }

        // Create test documents
        Map<String, Object> doc1 = UtilsMap.of(
            "title",  "The quick brown fox",
            "content", "jumps over the lazy dog"
        );
        Map<String, Object> doc2 = UtilsMap.of(
            "title", "A slow hedgehog",
            "content", "walks in the garden"
        );

        // Internal format for $textSearch (as transformed by InMemoryDriver)
        // This tests the QueryHelper.matchesTextSearch method directly
        Map<String, Object> textSearchQuery = Doc.of("$textSearch", Doc.of(
            "search", "quick fox",
            "fields", List.of("title", "content"),
            "caseSensitive", false
        ));

        assertTrue(QueryHelper.matchesQuery(textSearchQuery, doc1, null),
            "Should match doc1 with 'quick fox' in title");
        assertFalse(QueryHelper.matchesQuery(textSearchQuery, doc2, null),
            "Should not match doc2 - no 'quick' or 'fox'");

        // Test phrase search
        textSearchQuery = Doc.of("$textSearch", Doc.of(
            "search", "\"brown fox\"",
            "fields", List.of("title"),
            "caseSensitive", false
        ));
        assertTrue(QueryHelper.matchesQuery(textSearchQuery, doc1, null),
            "Should match phrase 'brown fox' in title");

        // Test negation
        textSearchQuery = Doc.of("$textSearch", Doc.of(
            "search", "quick -lazy",
            "fields", List.of("title", "content"),
            "caseSensitive", false
        ));
        assertFalse(QueryHelper.matchesQuery(textSearchQuery, doc1, null),
            "Should not match - has 'lazy' (negated)");

        // Test case sensitivity
        textSearchQuery = Doc.of("$textSearch", Doc.of(
            "search", "QUICK",
            "fields", List.of("title"),
            "caseSensitive", true
        ));
        assertFalse(QueryHelper.matchesQuery(textSearchQuery, doc1, null),
            "Case sensitive search for 'QUICK' should not match 'quick'");

        textSearchQuery = Doc.of("$textSearch", Doc.of(
            "search", "QUICK",
            "fields", List.of("title"),
            "caseSensitive", false
        ));
        assertTrue(QueryHelper.matchesQuery(textSearchQuery, doc1, null),
            "Case insensitive search for 'QUICK' should match 'quick'");

        // Test search across all fields (empty fields list)
        textSearchQuery = Doc.of("$textSearch", Doc.of(
            "search", "garden",
            "fields", List.of(),
            "caseSensitive", false
        ));
        assertTrue(QueryHelper.matchesQuery(textSearchQuery, doc2, null),
            "Should find 'garden' when searching all fields");
        assertFalse(QueryHelper.matchesQuery(textSearchQuery, doc1, null),
            "Should not find 'garden' in doc1");
    }

    @Test
    public void inOperatorMatchesObjectIds() {
        MorphiumId morphiumId = new MorphiumId();
        Map<String, Object> doc = UtilsMap.of("_id", morphiumId);

        Map<String, Object> query = Doc.of("_id", Doc.of("$in", List.of(morphiumId)));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("_id", Doc.of("$in", List.of(new ObjectId(morphiumId.toString()))));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("_id", Doc.of("$nin", List.of(new ObjectId(morphiumId.toString()))));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void existsOnDottedPathTest() {
        Map<String, Object> doc = Doc.of("profile", Doc.of("email", null), "items", List.of(Doc.of("name", "foo")));

        Map<String, Object> query = Doc.of("profile.email", Doc.of("$exists", true));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("profile.phone", Doc.of("$exists", true));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("items.name", Doc.of("$exists", true));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        query = Doc.of("items.age", Doc.of("$exists", true));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void orMatchTest() {
        Map<String, Object> doc = UtilsMap.of("counter", 12, "str_value", "hello");

        Query<UncachedObject> query = morphium.createQueryFor(UncachedObject.class);
        query.or(query.q().f("counter").eq(12), query.q().f("strValue").eq("not hello"));
        assertTrue(QueryHelper.matchesQuery(query.toQueryObject(), doc, null));

        query = morphium.createQueryFor(UncachedObject.class);
        query.or(query.q().f("strValue").eq("not hello"), query.q().f("counter").eq(12));
        assertTrue(QueryHelper.matchesQuery(query.toQueryObject(), doc, null));

        query = morphium.createQueryFor(UncachedObject.class);
        query.or(query.q().f("str_value").eq("not hello"), query.q().f("counter").eq(22));
        assertFalse(QueryHelper.matchesQuery(query.toQueryObject(), doc, null));
    }

    /** GH-401: $near orders a result and is no predicate; the driver takes it out of the query before matching */
    @Test
    public void nearIsNoPredicate() {
        Map<String, Object> near = Doc.of("position", Doc.of("$near", Doc.of("$geometry",
                                          Doc.of("type", "Point", "coordinates", Arrays.asList(-73.9966, 40.77)))));
        var e = assertThrows(RuntimeException.class,
                             () -> QueryHelper.matchesQuery(near, Doc.of("position", Arrays.asList(-73.9667, 40.78)), null));
        assertEquals(2, ((Number) ((de.caluga.morphium.driver.MorphiumDriverException) e).getMongoCode()).intValue());
    }

    @Test
    public void multiFieldMatchAndsAllConditions() {
        // Regression test: multi-field $match must AND all conditions.
        // Previously, matchesQuery returned true after the first field matched,
        // ignoring remaining fields.
        Map<String, Object> doc = Doc.of("count", 5, "total", 1500.0);
        Map<String, Object> query = Doc.of(
                "count", Doc.of("$gt", 2),
                "total", Doc.of("$gte", 2000.0));
        // count=5 > 2 (pass), but total=1500 < 2000 (fail) → overall: false
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void multiFieldMatchAllPass() {
        Map<String, Object> doc = Doc.of("count", 5, "total", 2100.0);
        Map<String, Object> query = Doc.of(
                "count", Doc.of("$gt", 2),
                "total", Doc.of("$gte", 2000.0));
        // count=5 > 2 (pass), total=2100 >= 2000 (pass) → overall: true
        assertTrue(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void multiFieldMatchFirstFails() {
        Map<String, Object> doc = Doc.of("count", 1, "total", 3000.0);
        Map<String, Object> query = Doc.of(
                "count", Doc.of("$gt", 2),
                "total", Doc.of("$gte", 2000.0));
        // count=1 <= 2 (fail) → short-circuit false
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void multiFieldMatchWithEqAndGt() {
        Map<String, Object> doc = Doc.of("status", "OPEN", "amount", 500);
        // {status: "OPEN", amount: {$gt: 100}} — mixed equality + operator
        Map<String, Object> query = Doc.of(
                "status", "OPEN",
                "amount", Doc.of("$gt", 100));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));

        Map<String, Object> doc2 = Doc.of("status", "CLOSED", "amount", 500);
        assertFalse(QueryHelper.matchesQuery(query, doc2, null));
    }

    @Test
    public void mapFieldPlusOperatorBothPass() {
        Map<String, Object> doc = Doc.of(
                "metadata", Doc.of("type", "invoice", "region", "EU"),
                "amount", 250);
        Map<String, Object> query = Doc.of(
                "metadata", Doc.of("type", "invoice", "region", "EU"),
                "amount", Doc.of("$gt", 100));
        assertTrue(QueryHelper.matchesQuery(query, doc, null));
        // GH-401: a document literal is equal as a whole only, not a match of some of its fields
        assertFalse(QueryHelper.matchesQuery(Doc.of("metadata", Doc.of("type", "invoice")), doc, null));
    }

    @Test
    public void mapFieldPassesButOperatorFails() {
        // Regression: map match must not short-circuit; amount 50 is NOT > 100
        Map<String, Object> doc = Doc.of(
                "metadata", Doc.of("type", "invoice", "region", "EU"),
                "amount", 50);
        Map<String, Object> query = Doc.of(
                "metadata", Doc.of("type", "invoice"),
                "amount", Doc.of("$gt", 100));
        assertFalse(QueryHelper.matchesQuery(query, doc, null),
                "Map match must not short-circuit; amount 50 is NOT > 100");
    }

    @Test
    public void mapFieldFailsOperatorPasses() {
        Map<String, Object> doc = Doc.of(
                "metadata", Doc.of("type", "receipt"),
                "amount", 250);
        Map<String, Object> query = Doc.of(
                "metadata", Doc.of("type", "invoice"),
                "amount", Doc.of("$gt", 100));
        assertFalse(QueryHelper.matchesQuery(query, doc, null));
    }

    @Test
    public void arrayIndexPlusOperatorCondition() {
        Map<String, Object> doc = Doc.of(
                "items", List.of(Doc.of("name", "Widget")),
                "status", "DRAFT");
        Map<String, Object> query = Doc.of(
                "items", Doc.of("0", Doc.of("name", "Widget")),
                "status", "PUBLISHED");
        assertFalse(QueryHelper.matchesQuery(query, doc, null),
                "Array index match must not short-circuit; status mismatch");
    }

    /**
     * Reproduces a query that uses $expr containing $dateFromString (an aggregation
     * expression operator). validateQuery must not treat operators inside $expr as
     * query operators — otherwise it raises "unknown top level operator: $dateFromString".
     */
    @Test
    public void validateQueryAllowsAggregationOperatorsInsideExpr() {
        Map<String, Object> query = Map.of(
                "$and", List.of(
                        Map.of("date_validation", UtilsMap.of("$ne", null)),
                        Map.of("last_validated_at", UtilsMap.of("$ne", null)),
                        UtilsMap.of("soft_deleted", null),
                        UtilsMap.of("permanent_deleted", null),
                        Map.of("DATE_VALIDATION", UtilsMap.of("$lte", "2026-05-26")),
                        Map.of("$expr",
                                UtilsMap.of("$lt",
                                        List.of(
                                                "$last_validated_at",
                                                UtilsMap.of("$dateFromString",
                                                        Map.of("dateString", "$DATE_VALIDATION",
                                                                "format", "%Y-%m-%d"))
                                        )))
                ));

        assertDoesNotThrow(() -> QueryHelper.validateQuery(query),
                "$dateFromString inside $expr must not trip the query validator");
    }

    @Test
    public void validateQueryStillRejectsUnknownTopLevelOperator() {
        Map<String, Object> query = Map.of("$bogusOperator", 1);
        assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class, () -> QueryHelper.validateQuery(query));
    }

    @Test
    public void validateQueryStillRejectsUnknownFieldOperator() {
        Map<String, Object> query = Map.of("field", Map.of("$bogusOperator", 1));
        assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class, () -> QueryHelper.validateQuery(query));
    }

    // #251: query-operator correctness cluster.

    @Test
    public void size_doesNotMatchMissingField() {
        Map<String, Object> query = Doc.of("tags", Doc.of("$size", 0));

        assertTrue(QueryHelper.matchesQuery(query, Doc.of("tags", List.of()), null),
            "an explicitly empty array has size 0");
        assertFalse(QueryHelper.matchesQuery(query, Doc.of("other", 1), null),
            "a missing field is not an empty array and must not match $size: 0");
    }

    @Test
    public void allWithEmptyArray_matchesNothing() {
        Map<String, Object> query = Doc.of("tags", Doc.of("$all", List.of()));

        assertFalse(QueryHelper.matchesQuery(query, Doc.of("tags", List.of("a", "b")), null),
            "$all with an empty array never matches in MongoDB");
    }

    @Test
    public void allWithElemMatch_evaluatesTheSubQuery() {
        Map<String, Object> query = Doc.of("results",
            Doc.of("$all", List.of(Doc.of("$elemMatch", Doc.of("score", 8)))));

        assertTrue(QueryHelper.matchesQuery(query,
                Doc.of("results", List.of(Doc.of("score", 8), Doc.of("score", 3))), null),
            "$all + $elemMatch must evaluate the sub-query against the array elements");
        assertFalse(QueryHelper.matchesQuery(query,
                Doc.of("results", List.of(Doc.of("score", 3))), null),
            "no element matches the $elemMatch criteria");
    }

    @Test
    public void mod_onArrayField_matchesPerElement() {
        Map<String, Object> query = Doc.of("vals", Doc.of("$mod", List.of(4, 0)));

        assertTrue(QueryHelper.matchesQuery(query, Doc.of("vals", List.of(3, 8)), null),
            "$mod on an array field matches if any element matches (like the other comparison ops)");
        assertFalse(QueryHelper.matchesQuery(query, Doc.of("vals", List.of(3, 5)), null),
            "no element is divisible by 4");
    }

    @Test
    public void type_acceptsArrayOfTypes() {
        // 2 = string, 16 = 32-bit int
        Map<String, Object> query = Doc.of("f", Doc.of("$type", List.of(2, 16)));

        assertTrue(QueryHelper.matchesQuery(query, Doc.of("f", "hello"), null),
            "$type with an array matches if the field is any of the listed types");
        assertTrue(QueryHelper.matchesQuery(query, Doc.of("f", 42), null));
        assertFalse(QueryHelper.matchesQuery(query, Doc.of("f", 1.5), null),
            "a double is neither a string nor a 32-bit int");
    }

    @Test
    public void bitsOperators_decodeByteArrayMasks() {
        // single byte: mask 0x01 -> bit 0
        assertTrue(QueryHelper.matchesQuery(
                Doc.of("f", Doc.of("$bitsAnySet", new byte[] {1})), Doc.of("f", 1), null),
            "a single-byte mask must decode to its value, not silently to zero");

        // two bytes, the first one holds bits 0-7 as on MongoDB: {0x00, 0x01} -> 256
        assertTrue(QueryHelper.matchesQuery(
                Doc.of("f", Doc.of("$bitsAnySet", new byte[] {0, 1})), Doc.of("f", 256), null),
            "a multi-byte mask must decode without going out of bounds");
        assertFalse(QueryHelper.matchesQuery(
                Doc.of("f", Doc.of("$bitsAnySet", new byte[] {0, 1})), Doc.of("f", 1), null),
            "bit 0 is not set in a mask of bit 8");
    }

    // #242: $geoWithin with $center/$centerSphere/$polygon used to fall through to an
    // unconditional "return true", so every document matched regardless of its location.

    @Test
    public void geoWithinCenter_onlyMatchesPointsInsideTheCircle() {
        Map<String, Object> query = Doc.of("loc",
            Doc.of("$geoWithin", Doc.of("$center", List.of(List.of(0.0, 0.0), 5.0))));

        assertTrue(QueryHelper.matchesQuery(query, Doc.of("loc", List.of(1.0, 1.0)), null),
            "point inside the circle must match");
        assertFalse(QueryHelper.matchesQuery(query, Doc.of("loc", List.of(10.0, 10.0)), null),
            "point outside the circle must NOT match");
    }

    @Test
    public void geoWithinCenterSphere_onlyMatchesPointsInsideTheSphericalCircle() {
        // radius is in radians: 0.02 rad is roughly 127km
        Map<String, Object> query = Doc.of("loc",
            Doc.of("$geoWithin", Doc.of("$centerSphere", List.of(List.of(0.0, 0.0), 0.02))));

        assertTrue(QueryHelper.matchesQuery(query, Doc.of("loc", List.of(0.5, 0.0)), null),
            "point inside the spherical circle must match");
        assertFalse(QueryHelper.matchesQuery(query, Doc.of("loc", List.of(20.0, 20.0)), null),
            "point outside the spherical circle must NOT match");
    }

    @Test
    public void geoWithinPolygon_onlyMatchesPointsInsideThePolygon() {
        Map<String, Object> query = Doc.of("loc",
            Doc.of("$geoWithin", Doc.of("$polygon",
                List.of(List.of(0.0, 0.0), List.of(0.0, 10.0), List.of(10.0, 10.0), List.of(10.0, 0.0)))));

        assertTrue(QueryHelper.matchesQuery(query, Doc.of("loc", List.of(5.0, 5.0)), null),
            "point inside the polygon must match");
        assertFalse(QueryHelper.matchesQuery(query, Doc.of("loc", List.of(15.0, 15.0)), null),
            "point outside the polygon must NOT match");
    }

}
