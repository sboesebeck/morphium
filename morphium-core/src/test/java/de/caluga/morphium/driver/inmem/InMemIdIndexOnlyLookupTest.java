package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-181 part A: an equality on {@code _id} uses the always-present _id index even when it is
 * the only plannable index. Result tests pin the exact answers; the no-scan tests use the
 * package-private fullScans/indexHits counters, mirroring InMemoryDriverIndexPlanningTest.
 */
@Tag("inmemory")
public class InMemIdIndexOnlyLookupTest {

    private static final String DB = "idonlydb";
    private static final String COLL = "idonlycoll";

    private final List<InMemoryDriver> drivers = new ArrayList<>();

    private InMemoryDriver newDriver() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        drivers.add(drv);
        return drv;
    }

    @AfterEach
    public void tearDown() {
        for (InMemoryDriver drv : drivers) {
            try {
                drv.close();
            } catch (Exception ignored) {
            }
        }
        drivers.clear();
    }

    private List<Map<String, Object>> docsWithIds(Object... ids) {
        List<Map<String, Object>> docs = new ArrayList<>();
        for (int i = 0; i < ids.length; i++) {
            docs.add(Doc.of("_id", ids[i], "payload", "p" + i, "x", i));
        }
        return docs;
    }

    /** 25000 documents, only the default _id index exists. */
    private InMemoryDriver idOnlyCollection(int count) throws Exception {
        InMemoryDriver drv = newDriver();
        List<Map<String, Object>> docs = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            docs.add(Doc.of("_id", "doc-" + i, "x", i));
        }
        drv.insert(DB, COLL, docs, null);
        return drv;
    }

    // ---- explicit result cases ------------------------------------------------------------

    @Test
    void findByIdWorksForAllSupportedIdTypes() throws Exception {
        InMemoryDriver drv = newDriver();
        ObjectId objectId = new ObjectId();
        MorphiumId morphiumId = new MorphiumId();
        String hex = "0123456789abcdef01234567";
        String plain = "plain-id";
        Long longId = 42L;
        drv.insert(DB, COLL, docsWithIds(objectId, morphiumId, hex, plain, longId), null);

        assertEquals(1, drv.find(DB, COLL, Doc.of("_id", objectId), null, null, 0, 0).size(),
                "ObjectId _id lookup must find the document");
        assertEquals(1, drv.find(DB, COLL, Doc.of("_id", morphiumId), null, null, 0, 0).size(),
                "MorphiumId _id lookup must find the document");
        assertEquals(1, drv.find(DB, COLL, Doc.of("_id", hex), null, null, 0, 0).size(),
                "24-hex String _id lookup must find the stored String id");
        assertEquals(1, drv.find(DB, COLL, Doc.of("_id", plain), null, null, 0, 0).size(),
                "plain String _id lookup must find the document");
        assertEquals(1, drv.find(DB, COLL, Doc.of("_id", longId), null, null, 0, 0).size(),
                "Long _id lookup must find the document");
        assertEquals("p3", drv.find(DB, COLL, Doc.of("_id", plain), null, null, 0, 0).get(0).get("payload"));
    }

    @Test
    void find24HexStringAgainstStoredObjectId() throws Exception {
        InMemoryDriver drv = newDriver();
        ObjectId objectId = new ObjectId("0123456789abcdef01234567");
        drv.insert(DB, COLL, docsWithIds(objectId), null);

        List<Map<String, Object>> result = drv.find(DB, COLL,
                Doc.of("_id", "0123456789abcdef01234567"), null, null, 0, 0);

        assertEquals(1, result.size(), "a 24-hex String filter must match a stored ObjectId _id");
        assertEquals("p0", result.get(0).get("payload"));
    }

    @Test
    void twentyFourHexStringIdLookupScansBecauseThePlannerExpandsIdVariants() throws Exception {
        InMemoryDriver drv = newDriver();
        String hex = "0123456789abcdef01234567";
        drv.insert(DB, COLL, List.of(
                Doc.of("_id", new ObjectId(hex), "which", "objectid", "updated", false),
                Doc.of("_id", hex, "which", "string", "updated", false)), null);

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        List<Map<String, Object>> found = drv.find(DB, COLL, Doc.of("_id", hex), null, null, 0, 0);
        assertEquals(2, found.size(), "both the ObjectId and the String hex id must match {_id: hex}");
        assertEquals("objectid", found.get(0).get("which"),
                "the scan returns both documents in insertion order");
        assertEquals("string", found.get(1).get("which"),
                "the scan returns both documents in insertion order");
        assertEquals(fullScansBefore + 1, drv.fullScans,
                "a 24-hex String _id lookup must bypass the _id-only index and scan");
        assertEquals(indexHitsBefore, drv.indexHits,
                "a 24-hex String _id lookup must not count as an index hit");

        drv.update(DB, COLL, Doc.of("_id", hex), null,
                Doc.of("$set", Doc.of("updated", true)), false, false, null, null);
        assertEquals(fullScansBefore + 2, drv.fullScans,
                "an update by 24-hex String _id must bypass the _id-only index and scan");
        assertEquals(indexHitsBefore, drv.indexHits,
                "an update by 24-hex String _id must not count as an index hit");

        List<Map<String, Object>> after = drv.find(DB, COLL, Doc.of("_id", hex), null, null, 0, 0);
        assertEquals(Boolean.TRUE, after.get(0).get("updated"),
                "multi=false update must modify the first inserted document, the one the scan picks");
        assertEquals(Boolean.FALSE, after.get(1).get("updated"),
                "the second inserted document must stay unchanged");
    }

    @Test
    void emptyCollationBypassesIdOnlyLookupForFindAndCount() throws Exception {
        InMemoryDriver drv = newDriver();
        drv.insert(DB, COLL, docsWithIds("a", "a\u0001"), null);
        Map<String, Object> emptyCollation = new java.util.HashMap<>();

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        List<Map<String, Object>> found = drv.find(DB, COLL, Doc.of("_id", "a"),
                null, null, emptyCollation, 0, 0);
        assertEquals(2, found.size(),
                "an empty non-null collation resolves a ROOT collator, so {_id: \"a\"} matches both ids");
        assertEquals(fullScansBefore + 1, drv.fullScans,
                "an empty non-null collation must bypass the _id-only lookup and scan");
        assertEquals(indexHitsBefore, drv.indexHits,
                "an empty non-null collation must not count as an index hit");

        long count = drv.countWithCollation(DB, COLL, Doc.of("_id", "a"), emptyCollation, null);
        assertEquals(2, count,
                "count with an empty non-null collation must return the scan result");
        assertEquals(fullScansBefore + 2, drv.fullScans,
                "count with an empty non-null collation must bypass the _id-only lookup and scan");
        assertEquals(indexHitsBefore, drv.indexHits,
                "count with an empty non-null collation must not count as an index hit");
    }

    @Test
    void findByIdWithNonMatchingSecondFieldIsEmpty() throws Exception {
        InMemoryDriver drv = newDriver();
        drv.insert(DB, COLL, List.of(Doc.of("_id", "id-1", "x", 2)), null);

        assertTrue(drv.find(DB, COLL, Doc.of("_id", "id-1", "x", 1), null, null, 0, 0).isEmpty(),
                "{_id: v, x: 1} with x not matching must return empty");
    }

    @Test
    void multikeySecondIndexStillUsesIdIndexForPlanning() throws Exception {
        InMemoryDriver drv = newDriver();
        new CreateIndexesCommand(drv).setDb(DB).setColl(COLL)
                .addIndex(new IndexDescription().setKey(Doc.of("tags", 1)))
                .execute();
        drv.insert(DB, COLL, List.of(Doc.of("_id", "id-1", "tags", List.of("a", "b"))), null);

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        List<Map<String, Object>> result = drv.find(DB, COLL, Doc.of("_id", "id-1"), null, null, 0, 0);

        assertEquals(1, result.size());
        assertEquals(indexHitsBefore + 1, drv.indexHits,
                "a multikey second index is not plannable, so the _id index must serve the lookup");
        assertEquals(fullScansBefore, drv.fullScans);
    }

    @Test
    void collationBypassesIdOnlyLookupAndKeepsScanResult() throws Exception {
        InMemoryDriver drv = newDriver();
        drv.insert(DB, COLL, docsWithIds("a", "A"), null);
        Map<String, Object> collation = Doc.of("locale", "en", "strength", 2);

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        List<Map<String, Object>> result = drv.find(DB, COLL, Doc.of("_id", "a"), null, null, collation, 0, 0);

        assertEquals(2, result.size(),
                "with a case-insensitive collation {_id: \"a\"} must also match stored \"A\"");
        assertEquals(fullScansBefore + 1, drv.fullScans,
                "a non-empty collation must bypass the _id-only lookup and scan");
        assertEquals(indexHitsBefore, drv.indexHits);
    }

    // ---- shapes that keep scanning (unchanged result, scan counters) ----------------------

    @Test
    void shapesThatKeepScanningKeepTheirResultsAndScan() throws Exception {
        InMemoryDriver drv = newDriver();
        Map<String, Object> embeddedId = Doc.of("sub", 1, "name", "nested");
        drv.insert(DB, COLL, List.of(
                Doc.of("_id", "a", "x", 1),
                Doc.of("_id", "b", "x", 1),
                Doc.of("_id", embeddedId, "x", 1)), null);

        assertScans(drv, Doc.of("_id", Doc.of("$eq", "a")), 1);
        assertScans(drv, Doc.of("_id", Doc.of("$in", List.of("a", "b"))), 2);
        assertScans(drv, Doc.of("_id", Doc.of("$gt", "a")), 1);
        assertScans(drv, Doc.of("$and", List.of(Doc.of("_id", "a"), Doc.of("x", 1))), 1);
        assertScans(drv, Doc.of("$or", List.of(Doc.of("_id", "a"), Doc.of("_id", "b"))), 2);
        assertScans(drv, Doc.of("_id", embeddedId), 1);
        assertScans(drv, Doc.of("_id", null), 0);
    }

    private void assertScans(InMemoryDriver drv, Map<String, Object> query, int expected) throws Exception {
        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        List<Map<String, Object>> result = drv.find(DB, COLL, query, null, null, 0, 0);

        assertEquals(expected, result.size(), "unexpected result size for query " + query);
        assertEquals(fullScansBefore + 1, drv.fullScans,
                "query " + query + " must keep scanning on an _id-only collection");
        assertEquals(indexHitsBefore, drv.indexHits, "query " + query + " must not count as an index hit");
    }

    // ---- no-scan assertions on 25000 documents -------------------------------------------

    @Test
    void findAndCountByIdDoNotScan() throws Exception {
        InMemoryDriver drv = idOnlyCollection(25_000);

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        List<Map<String, Object>> found = drv.find(DB, COLL, Doc.of("_id", "doc-123"), null, null, 0, 0);
        assertEquals(1, found.size());
        assertEquals(123, found.get(0).get("x"));
        assertEquals(indexHitsBefore + 1, drv.indexHits, "find by _id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "find by _id must not full-scan");

        long count = drv.count(DB, COLL, Doc.of("_id", "doc-123"), null, null);
        assertEquals(1, count);
        assertEquals(indexHitsBefore + 2, drv.indexHits, "count by _id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "count by _id must not full-scan");

        List<Map<String, Object>> missing = drv.find(DB, COLL, Doc.of("_id", "doc-missing"), null, null, 0, 0);
        assertTrue(missing.isEmpty());
        assertEquals(indexHitsBefore + 3, drv.indexHits, "a missing id is still an index lookup");
        assertEquals(fullScansBefore, drv.fullScans, "a missing id must give an empty result without a scan");
    }

    @Test
    void writeOperationsByIdDoNotScan() throws Exception {
        InMemoryDriver drv = idOnlyCollection(25_000);

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        drv.update(DB, COLL, Doc.of("_id", "doc-1"), null,
                Doc.of("$set", Doc.of("x", 100)), false, false, null, null);
        assertEquals(indexHitsBefore + 1, drv.indexHits, "update by _id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "update by _id must not full-scan");

        drv.update(DB, COLL, Doc.of("_id", "doc-2"), null,
                Doc.of("$set", Doc.of("x", 200)), false, true, null, null);
        assertEquals(indexHitsBefore + 2, drv.indexHits, "upsert of an existing id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "upsert of an existing id must not full-scan");

        drv.update(DB, COLL, Doc.of("_id", "doc-new"), null,
                Doc.of("$set", Doc.of("x", 300)), false, true, null, null);
        assertEquals(indexHitsBefore + 3, drv.indexHits, "upsert of a missing id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "upsert of a missing id must not full-scan");
        assertEquals(1, drv.find(DB, COLL, Doc.of("_id", "doc-new"), null, null, 0, 0).size(),
                "the upserted document must exist");

        long hitsBeforeDelete = drv.indexHits;
        drv.delete(DB, COLL, Doc.of("_id", "doc-3"), null, false, null, null);
        assertEquals(hitsBeforeDelete + 1, drv.indexHits, "delete by _id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "delete by _id must not full-scan");

        long hitsBeforeFindAndModify = drv.indexHits;
        Map<String, Object> fam = drv.findAndOneAndUpdate(DB, COLL, Doc.of("_id", "doc-4"),
                Doc.of("$set", Doc.of("x", 400)), null, null);
        assertNotNull(fam);
        assertTrue(drv.indexHits > hitsBeforeFindAndModify, "findAndModify by _id must use the _id index");
        assertEquals(fullScansBefore, drv.fullScans, "findAndModify by _id must not full-scan");
    }

    @Test
    void aggregationLeadingMatchByIdDoesNotScan() throws Exception {
        InMemoryDriver drv = idOnlyCollection(25_000);

        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;

        InMemoryDriver.AggregationInput input =
                drv.findAggregationInput(DB, COLL, Doc.of("_id", "doc-55"), null);

        assertEquals(1, input.documents().size());
        assertEquals(55, input.documents().get(0).get("x"));
        assertEquals("IXSCAN", input.stage(), "a leading $match on _id must report IXSCAN");
        assertEquals(indexHitsBefore + 1, drv.indexHits);
        assertEquals(fullScansBefore, drv.fullScans);
    }

    @Test
    void explainReportsIxscanForIdLookupAndCollscanForOtherShapes() throws Exception {
        InMemoryDriver drv = idOnlyCollection(25_000);

        Map<String, Object> plain = new FindCommand(drv).setDb(DB).setColl(COLL)
                .setFilter(Doc.of("_id", "doc-7"))
                .explain(ExplainVerbosity.queryPlanner);
        Map<String, Object> plainPlan = winningPlan(plain);
        assertEquals("IXSCAN", plainPlan.get("stage"),
                "explain of an _id equality on an _id-only collection must report IXSCAN");
        assertEquals("_id_", plainPlan.get("indexName"));
        assertTrue(((Map<?, ?>) plainPlan.get("keyPattern")).containsKey("_id"));

        Map<String, Object> countExplain = new CountMongoCommand(drv).setDb(DB).setColl(COLL)
                .setQuery(Doc.of("_id", "doc-7"))
                .explain(ExplainVerbosity.queryPlanner);
        assertEquals("IXSCAN", winningPlan(countExplain).get("stage"),
                "explain of an _id equality count must report IXSCAN");

        Map<String, Object> operator = new FindCommand(drv).setDb(DB).setColl(COLL)
                .setFilter(Doc.of("_id", Doc.of("$eq", "doc-7")))
                .explain(ExplainVerbosity.queryPlanner);
        assertEquals("COLLSCAN", winningPlan(operator).get("stage"),
                "operator shapes on an _id-only collection keep scanning");

        Map<String, Object> withCollation = new FindCommand(drv).setDb(DB).setColl(COLL)
                .setFilter(Doc.of("_id", "doc-7"))
                .setCollation(Doc.of("locale", "en", "strength", 2))
                .explain(ExplainVerbosity.queryPlanner);
        assertEquals("COLLSCAN", winningPlan(withCollation).get("stage"),
                "a non-empty collation must bypass the _id-only lookup in explain too");
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> winningPlan(Map<String, Object> explain) {
        Map<String, Object> queryPlanner = (Map<String, Object>) explain.get("queryPlanner");
        assertNotNull(queryPlanner);
        return (Map<String, Object>) queryPlanner.get("winningPlan");
    }
}
