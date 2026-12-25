package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.text.Collator;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-197: the remaining collation gaps of the InMemoryDriver. Expected values of the distinct rows and
 * the binary comparison of the simple/empty collation were verified against mongod on port 27020.
 */
@Tag("inmemory")
public class InMemCollationGapsTest {
    private static final String DB = "mor197gapsdb";
    private static final String COLL = "mor197gapscoll";

    private final List<InMemoryDriver> drivers = new ArrayList<>();
    private final List<Morphium> morphiums = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        for (Morphium m : morphiums) {
            try {
                m.close();
            } catch (Exception ignored) {
            }
        }
        morphiums.clear();
        for (InMemoryDriver drv : drivers) {
            try {
                drv.close();
            } catch (Exception ignored) {
            }
        }
        drivers.clear();
    }

    private static Collation fullCollation() {
        return new Collation("en", false, Collation.CaseFirst.OFF, Collation.Strength.SECONDARY,
                true, Collation.Alternate.SHIFTED, Collation.MaxVariable.SPACE, true, true);
    }

    private static Map<String, Object> fullWireCollation() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("locale", "en");
        m.put("caseLevel", false);
        m.put("caseFirst", "off");
        m.put("strength", 2);
        m.put("numericOrdering", true);
        m.put("alternate", "shifted");
        m.put("maxVariable", "space");
        m.put("backwards", true);
        m.put("normalization", true);
        return m;
    }

    private static Map<String, Object> ciCollation() {
        return Doc.of("locale", "en", "strength", 2);
    }

    private InMemoryDriver seeded() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        drivers.add(drv);
        drv.insert(DB, COLL, List.of(
                Doc.of("_id", "A", "s", "A", "arr", List.of("A", "b"), "o", Doc.of("x", "A"), "x", 0),
                Doc.of("_id", "a", "s", "a", "arr", List.of("a", "b"), "o", Doc.of("x", "a"), "x", 1),
                Doc.of("_id", "b", "s", "b", "arr", List.of("c"), "o", Doc.of("x", "b"), "x", 2)), null);
        return drv;
    }

    private InMemoryDriver indexedStrings() throws Exception {
        InMemoryDriver drv = seeded();
        new CreateIndexesCommand(drv).setDb(DB).setColl(COLL)
                .addIndex(new IndexDescription().setKey(Doc.of("s", 1)))
                .execute();
        return drv;
    }

    private static Map<String, Object> winningPlan(Map<String, Object> explain) {
        @SuppressWarnings("unchecked")
        Map<String, Object> queryPlanner = (Map<String, Object>) explain.get("queryPlanner");
        assertNotNull(queryPlanner);
        @SuppressWarnings("unchecked")
        Map<String, Object> plan = (Map<String, Object>) queryPlanner.get("winningPlan");
        return plan;
    }

    private static Set<String> stringValues(List<Object> values) {
        return values.stream().map(String::valueOf).collect(Collectors.toSet());
    }

    // ---- C1: toQueryObject emits wire values, encoder receives the same bytes -----------------

    @Test
    void toQueryObjectEmitsWireValuesAndEncodesLikeTheLiteralDocument() {
        Collation c = fullCollation();
        Map<String, Object> expected = fullWireCollation();
        assertEquals(expected, c.toQueryObject(), "toQueryObject must emit mongo wire values, including normalization");
        assertArrayEquals(
                BsonEncoder.encodeDocument(Doc.of("find", COLL, "filter", Doc.of(), "collation", expected)),
                BsonEncoder.encodeDocument(Doc.of("find", COLL, "filter", Doc.of(), "collation", c.toQueryObject())),
                "the encoder must receive the same collation document as the literal wire form");
    }

    @Test
    void getCollatorReadsStrengthAsNumberOrEnumAndCaseFirstAsStringOrEnum() {
        assertEquals(Collator.SECONDARY, QueryHelper.getCollator(Doc.of("locale", "en", "strength", 2L)).getStrength(),
                "strength as a Long");
        assertEquals(Collator.SECONDARY,
                QueryHelper.getCollator(Doc.of("locale", "en", "strength", Collation.Strength.SECONDARY)).getStrength(),
                "strength as the enum");
        Collator upperString = QueryHelper.getCollator(Doc.of("locale", "en", "strength", 3, "caseFirst", "upper"));
        Collator upperEnum = QueryHelper.getCollator(Doc.of("locale", "en", "strength", 3, "caseFirst", Collation.CaseFirst.UPPER));
        assertNotNull(upperString);
        assertNotNull(upperEnum);
        assertTrue(upperString.compare("A", "a") < 0, "caseFirst upper as string puts the upper case first");
        assertTrue(upperEnum.compare("A", "a") < 0, "caseFirst upper as enum puts the upper case first");
    }

    @Test
    void getCollatorIsNullForNullEmptyAndSimple() {
        assertNull(QueryHelper.getCollator(null), "null collation");
        assertNull(QueryHelper.getCollator(new HashMap<>()), "empty collation map");
        assertNull(QueryHelper.getCollator(Doc.of("locale", "simple")), "locale simple");
        assertNull(QueryHelper.getCollator(Doc.of("locale", "simple", "strength", 2)),
                "locale simple with more options");
    }

    // ---- C6: empty and simple compare binary (equality, sort, explain) -----------------------

    private InMemoryDriver decomposed() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        drivers.add(drv);
        new CreateIndexesCommand(drv).setDb(DB).setColl(COLL)
                .addIndex(new IndexDescription().setKey(Doc.of("s", 1)))
                .execute();
        drv.insert(DB, COLL, List.of(
                Doc.of("_id", "decomposed", "s", "e\u0301"),
                Doc.of("_id", "precomposed", "s", "\u00e9"),
                Doc.of("_id", "z", "s", "z")), null);
        return drv;
    }

    private void assertBinaryComparison(InMemoryDriver drv, Map<String, Object> collation) throws Exception {
        List<Map<String, Object>> eq = drv.find(DB, COLL, Doc.of("s", "\u00e9"), null, null, collation, 0, 0);
        assertEquals(List.of("precomposed"), eq.stream().map(d -> d.get("_id")).collect(Collectors.toList()),
                "equality of the precomposed e-acute under " + collation);
        List<Map<String, Object>> sorted = drv.find(DB, COLL, Doc.of(), Doc.of("s", 1), null, collation, 0, 0);
        assertEquals(List.of("e\u0301", "z", "\u00e9"),
                sorted.stream().map(d -> d.get("s")).collect(Collectors.toList()),
                "sort is binary under " + collation);
        Map<String, Object> explain = new FindCommand(drv).setDb(DB).setColl(COLL)
                .setFilter(Doc.of("s", "z")).setCollation(collation)
                .explain(ExplainVerbosity.queryPlanner);
        assertEquals("IXSCAN", winningPlan(explain).get("stage"), "explain uses the index under " + collation);
    }

    @Test
    void emptyCollationComparesBinary() throws Exception {
        assertBinaryComparison(decomposed(), new HashMap<>());
    }

    @Test
    void simpleCollationComparesBinary() throws Exception {
        assertBinaryComparison(decomposed(), Doc.of("locale", "simple"));
    }

    // ---- C4: distinct merges by the collation, recursively -----------------------------------

    @Test
    void distinctOnAStringFieldMergesUnderTheCollationAndKeepsTheFirstValue() throws Exception {
        InMemoryDriver drv = seeded();
        List<Object> res = drv.distinct(DB, COLL, "s", Doc.of(), ciCollation());
        assertEquals(Set.of("A", "b"), stringValues(res), "values merged under the collation");
        assertTrue(res.contains("A"), "the first encountered value A is kept, not a");
        assertEquals(Set.of("A", "a", "b"), stringValues(drv.distinct(DB, COLL, "s", Doc.of(), null)),
                "without a collation the values stay distinct");
    }

    @Test
    void distinctOnIdWithAFilterMergesUnderTheCollation() throws Exception {
        InMemoryDriver drv = seeded();
        List<Object> res = drv.distinct(DB, COLL, "_id", Doc.of("s", "a"), ciCollation());
        assertEquals(List.of("A"), res, "filter matches A and a, _id distinct keeps the first A");
    }

    @Test
    void distinctOnAnArrayOfStringsMergesUnderTheCollation() throws Exception {
        InMemoryDriver drv = seeded();
        List<Object> res = drv.distinct(DB, COLL, "arr", Doc.of(), ciCollation());
        assertEquals(Set.of("A", "b", "c"), stringValues(res), "arrays are unwound and merged under the collation");
        assertTrue(res.contains("A"), "the first encountered A is kept, not a");
    }

    @Test
    @SuppressWarnings("unchecked")
    void distinctOnASubDocumentMergesRecursivelyUnderTheCollation() throws Exception {
        InMemoryDriver drv = seeded();
        List<Object> res = drv.distinct(DB, COLL, "o", Doc.of(), ciCollation());
        Set<Map<String, Object>> values = new HashSet<>();
        for (Object v : res) {
            values.add((Map<String, Object>) v);
        }
        assertEquals(Set.of(Doc.of("x", "A"), Doc.of("x", "b")), values,
                "sub-documents are merged recursively under the collation");
    }

    // ---- C5/F2: mapReduce command and direct overload pass their collation -------------------

    private Map<String, Object> mapReduceResponse(InMemoryDriver drv, MapReduceCommand cmd) throws Exception {
        int ret = drv.runCommand(cmd);
        return drv.readSingleAnswer(ret);
    }

    @Test
    @SuppressWarnings("unchecked")
    void mapReduceCommandPassesItsCollationToTheQuery() throws Exception {
        InMemoryDriver drv = seeded();
        MapReduceCommand cmd = new MapReduceCommand(drv).setDb(DB).setColl(COLL)
                .setMap("function(){ emit('k', 1); }")
                .setReduce("function(key, values){ var s=0; for (var i=0; i<values.length; i++) s+=values[i]; return s; }")
                .setQuery(Doc.of("s", "a")).setSort(Doc.of("x", 1)).setCollation(Doc.of("locale", "en", "strength", 2));
        Map<String, Object> response = mapReduceResponse(drv, cmd);
        assertEquals(1.0, ((Number) response.get("ok")).doubleValue(), "mapReduce command ok: " + response);
        List<Map<String, Object>> results = (List<Map<String, Object>>) response.get("results");
        assertEquals(1, results.size());
        assertEquals(2, ((Number) results.get(0).get("value")).intValue(),
                "mapReduce query with the collation sees both A and a");
    }

    // ---- C3: every typed direct entry point takes a full Collation ---------------------------

    @Test
    void countWithTypedCollationEveryOptionSet() throws Exception {
        InMemoryDriver drv = seeded();
        long count = drv.count(DB, COLL, Doc.of("s", "a"), fullCollation(), null);
        assertEquals(2, count, "count with the typed full collation");
    }

    @Test
    void initAndNextIterationWithTypedCollationEveryOptionSet() throws Exception {
        InMemoryDriver drv = seeded();
        MorphiumCursor cur = drv.initIteration(DB, COLL, Doc.of(), Doc.of("x", 1), null, 0, 0, 1,
                (ReadPreference) null, fullCollation(), null);
        List<Object> ids = new ArrayList<>();
        while (cur != null) {
            for (Map<String, Object> d : cur.getBatch()) {
                ids.add(d.get("_id"));
            }
            cur = drv.nextIteration(cur);
        }
        assertEquals(List.of("A", "a", "b"), ids, "initIteration and nextIteration with the typed full collation");
    }

    @Test
    void directMapReduceWithTypedCollationEveryOptionSet() throws Exception {
        InMemoryDriver drv = seeded();
        List<Map<String, Object>> results = drv.mapReduce(DB, COLL,
                "function(){ emit('k', 1); }",
                "function(key, values){ var s=0; for (var i=0; i<values.length; i++) s+=values[i]; return s; }",
                Doc.of("s", "a"), null, fullCollation());
        assertEquals(1, results.size());
        assertEquals(2, ((Number) results.get(0).get("value")).intValue(),
                "direct mapReduce with the typed full collation sees both A and a");
    }

    @Test
    void directWireCollationGuardStillWorks() throws Exception {
        InMemoryDriver drv = seeded();
        assertEquals(2, drv.countWithCollation(DB, COLL, Doc.of("s", "a"), ciCollation(), null),
                "count with the wire collation guard");
    }

    @Entity(collectionName = "mor197_gaps_items")
    public static class DocItem {
        @Id
        public String id;
        public String s;
        public int x;
    }

    private InMemoryDriver morphiumWithItems() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig(DB, 10, 10000, 1000);
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        Morphium m = new Morphium(cfg);
        morphiums.add(m);
        InMemoryDriver drv = (InMemoryDriver) m.getDriver();
        drivers.add(drv);
        drv.insert(DB, "mor197_gaps_items", List.of(
                Doc.of("_id", "A", "s", "A", "x", 0),
                Doc.of("_id", "a", "s", "a", "x", 1),
                Doc.of("_id", "b", "s", "b", "x", 2)), null);
        return drv;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private List<Map<String, Object>> runAggregator(InMemoryDriver drv, Map<String, Object>... stages) {
        Morphium m = morphiums.get(morphiums.size() - 1);
        Aggregator<DocItem, Map> agg = (Aggregator<DocItem, Map>) (Aggregator) drv.createAggregator(m, DocItem.class, Map.class);
        agg.setCollectionName("mor197_gaps_items");
        agg.collation(fullCollation());
        for (Map<String, Object> stage : stages) {
            agg.addOperator(stage);
        }
        return agg.aggregateMap();
    }

    private static List<Object> aggIds(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> d.get("_id")).collect(Collectors.toList());
    }

    @Test
    void inMemAggregatorTypedCollationLeadingMatchEveryOptionSet() throws Exception {
        InMemoryDriver drv = morphiumWithItems();
        List<Map<String, Object>> res = runAggregator(drv, Map.of("$match", Doc.of("s", "a")));
        assertEquals(List.of("A", "a"), aggIds(res), "leading $match with the typed full collation");
    }

    @Test
    void inMemAggregatorTypedCollationLaterMatchEveryOptionSet() throws Exception {
        InMemoryDriver drv = morphiumWithItems();
        List<Map<String, Object>> res = runAggregator(drv,
                Map.of("$sort", Doc.of("x", 1)),
                Map.of("$match", Doc.of("s", "a")));
        assertEquals(List.of("A", "a"), aggIds(res), "later $match with the typed full collation");
    }

    @Test
    void inMemAggregatorTypedCollationSortEveryOptionSet() throws Exception {
        InMemoryDriver drv = morphiumWithItems();
        List<Map<String, Object>> res = runAggregator(drv, Map.of("$sort", Doc.of("s", 1)));
        assertEquals(List.of("A", "a", "b"), aggIds(res), "$sort with the typed full collation");
    }
}
