package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * MOR-196: a query with a collation is answered by the scan. The index keys of the InMemoryDriver are compared
 * binary, so an index lookup left out documents the matcher would have accepted under the collation
 * ({@code {s: "a"}} with {@code {locale: "en", strength: 2}} over "A" and "a" returned 1 instead of 2).
 * <p>
 * One collection with a second plannable index on {@code s}, documents inserted in the order A, a, b (as {@code s} and
 * as String {@code _id}), so that before the fix every row took the {@code IndexPlanner.plan} path. The expected
 * counts are what mongod answers (see the Morphium level row in {@code CollationTest}).
 */
@Tag("inmemory")
public class InMemCollationIndexLookupTest {

    private static final String DB = "collationidxdb";
    private static final String COLL = "collationidxcoll";

    private final List<InMemoryDriver> drivers = new ArrayList<>();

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

    /** case-insensitive: "a" equals "A" */
    private static Map<String, Object> collation() {
        return Doc.of("locale", "en", "strength", 2);
    }

    /** index on s; documents A, a, b in this insertion order, x counts up */
    private InMemoryDriver indexedCollection() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();
        drivers.add(drv);
        new CreateIndexesCommand(drv).setDb(DB).setColl(COLL)
                .addIndex(new IndexDescription().setKey(Doc.of("s", 1)).setName("s_1"))
                .execute();
        drv.insert(DB, COLL, List.of(
                Doc.of("_id", "A", "s", "A", "x", 0),
                Doc.of("_id", "a", "s", "a", "x", 1),
                Doc.of("_id", "b", "s", "b", "x", 2)), null);
        return drv;
    }

    private static List<Object> ids(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> d.get("_id")).collect(Collectors.toList());
    }

    private List<Object> allIds(InMemoryDriver drv) throws Exception {
        return ids(drv.find(DB, COLL, Doc.of(), null, null, 0, 0));
    }

    /** find with the collation: the expected ids in insertion order, answered by a scan */
    private void assertFindWithCollation(InMemoryDriver drv, Map<String, Object> query, List<Object> expectedIds) throws Exception {
        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;
        List<Map<String, Object>> result = drv.find(DB, COLL, query, null, null, collation(), 0, 0);
        assertEquals(expectedIds, ids(result), "find " + query + " with the collation");
        assertEquals(fullScansBefore + 1, drv.fullScans, "find " + query + " with the collation scans");
        assertEquals(indexHitsBefore, drv.indexHits, "find " + query + " with the collation is no index hit");
    }

    /** find without a collation: binary comparison, answered by the index */
    private void assertFindWithoutCollation(InMemoryDriver drv, Map<String, Object> query, List<Object> expectedIds) throws Exception {
        long fullScansBefore = drv.fullScans;
        long indexHitsBefore = drv.indexHits;
        List<Map<String, Object>> result = drv.find(DB, COLL, query, null, null, 0, 0);
        assertEquals(expectedIds, ids(result), "find " + query + " without a collation");
        assertEquals(indexHitsBefore + 1, drv.indexHits, "find " + query + " without a collation uses the index");
        assertEquals(fullScansBefore, drv.fullScans, "find " + query + " without a collation does not scan");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> winningPlan(Map<String, Object> explain) {
        Map<String, Object> queryPlanner = (Map<String, Object>) explain.get("queryPlanner");
        assertNotNull(queryPlanner);
        return (Map<String, Object>) queryPlanner.get("winningPlan");
    }

    // ---- the three plannable shapes on the indexed field and on _id -------------------------

    @Test
    void equalityOnTheIndexedFieldWithCollation() throws Exception {
        assertFindWithCollation(indexedCollection(), Doc.of("s", "a"), List.of("A", "a"));
    }

    @Test
    void inOnTheIndexedFieldWithCollation() throws Exception {
        assertFindWithCollation(indexedCollection(), Doc.of("s", Doc.of("$in", List.of("a"))), List.of("A", "a"));
    }

    @Test
    void rangeOnTheIndexedFieldWithCollation() throws Exception {
        // binary only "A" is <= "A"; under the collation "a" equals "A"
        assertFindWithCollation(indexedCollection(), Doc.of("s", Doc.of("$lte", "A")), List.of("A", "a"));
    }

    @Test
    void equalityOnIdWithCollation() throws Exception {
        assertFindWithCollation(indexedCollection(), Doc.of("_id", "a"), List.of("A", "a"));
    }

    @Test
    void inOnIdWithCollation() throws Exception {
        assertFindWithCollation(indexedCollection(), Doc.of("_id", Doc.of("$in", List.of("a"))), List.of("A", "a"));
    }

    @Test
    void rangeOnIdWithCollation() throws Exception {
        assertFindWithCollation(indexedCollection(), Doc.of("_id", Doc.of("$lte", "A")), List.of("A", "a"));
    }

    // ---- guard: without a collation the index is still used and the comparison is binary ----

    @Test
    void withoutCollationTheIndexIsStillUsed() throws Exception {
        InMemoryDriver drv = indexedCollection();
        assertFindWithoutCollation(drv, Doc.of("s", "a"), List.of("a"));
        assertFindWithoutCollation(drv, Doc.of("s", Doc.of("$in", List.of("a"))), List.of("a"));
        assertFindWithoutCollation(drv, Doc.of("s", Doc.of("$lte", "A")), List.of("A"));
        assertFindWithoutCollation(drv, Doc.of("_id", "a"), List.of("a"));
        assertFindWithoutCollation(drv, Doc.of("_id", Doc.of("$lte", "A")), List.of("A"));

        for (Map<String, Object> query : List.<Map<String, Object>>of(Doc.of("s", "a"), Doc.of("s", Doc.of("$lte", "A")), Doc.of("_id", "a"))) {
            Map<String, Object> explain = new FindCommand(drv).setDb(DB).setColl(COLL).setFilter(query).explain(ExplainVerbosity.queryPlanner);
            assertEquals("IXSCAN", winningPlan(explain).get("stage"), "explain of " + query + " without a collation");
        }

        long indexHitsBefore = drv.indexHits;
        assertEquals(1, drv.count(DB, COLL, Doc.of("s", "a"), null, null), "count {s: a} without a collation");
        assertEquals(indexHitsBefore + 1, drv.indexHits, "count without a collation uses the index");
    }

    // ---- one row per command -----------------------------------------------------------------

    @Test
    void countWithCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        long indexHitsBefore = drv.indexHits;
        assertEquals(2, drv.countWithCollation(DB, COLL, Doc.of("s", "a"), collation(), null), "count {s: a} with the collation");
        assertEquals(2, drv.countWithCollation(DB, COLL, Doc.of("_id", "a"), collation(), null), "count {_id: a} with the collation");
        assertEquals(indexHitsBefore, drv.indexHits, "count with the collation is no index hit");
        assertEquals(2, new CountMongoCommand(drv).setDb(DB).setColl(COLL).setQuery(Doc.of("s", "a")).setCollation(collation()).getCount(),
                "count command {s: a} with the collation");
    }

    @Test
    void multiUpdateWithCollationModifiesBoth() throws Exception {
        InMemoryDriver drv = indexedCollection();
        drv.update(DB, COLL, Doc.of("s", "a"), null, Doc.of("$set", Doc.of("u", 1)), true, false, collation(), null);
        assertEquals(List.of("A", "a"), ids(drv.find(DB, COLL, Doc.of("u", 1), null, null, 0, 0)), "documents a multi update {s: a} with the collation modified");
    }

    @Test
    void multiDeleteWithCollationRemovesBoth() throws Exception {
        InMemoryDriver drv = indexedCollection();
        drv.delete(DB, COLL, Doc.of("s", "a"), null, true, collation(), null);
        assertEquals(List.of("b"), allIds(drv), "documents left after a multi delete {s: a} with the collation");
    }

    @Test
    void findAndModifyWithCollationTakesTheFirstInserted() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // both A and a match; without a sort mongod and the scan take the first one, the binary index lookup took "a"
        Map<String, Object> value = drv.findAndOneAndUpdate(DB, COLL, Doc.of("s", "a"), Doc.of("$set", Doc.of("u", 1)), null, collation());
        assertNotNull(value, "findAndModify {s: a} with the collation finds a document");
        assertEquals("A", value.get("_id"), "findAndModify {s: a} with the collation returns the document inserted first");
        assertEquals(List.of("A"), ids(drv.find(DB, COLL, Doc.of("u", 1), null, null, 0, 0)), "the document findAndModify updated");
    }

    @Test
    void findAndModifyWithCollationAndSortUpdatesTheDocumentItFound() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // guard: the sort picks "a"; the update is pinned to that _id and must not be matched under the collation
        // again, where {_id: "a"} also matches "A", which the scan reaches first
        Map<String, Object> value = drv.findAndOneAndUpdate(DB, COLL, Doc.of("s", "a"), Doc.of("$set", Doc.of("u", 1)), Doc.of("x", -1), collation());
        assertNotNull(value);
        assertEquals("a", value.get("_id"), "findAndModify with a sort returns the document the sort puts first");
        assertEquals(List.of("a"), ids(drv.find(DB, COLL, Doc.of("u", 1), null, null, 0, 0)), "the document findAndModify updated is the one it returned");
    }

    @Test
    void findAndModifyRemoveWithCollationRemovesTheFirstInserted() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // the remove branch did not pass the collation on at all: binary {s: "a"} found "a"
        Map<String, Object> value = new FindAndModifyMongoCommand(drv).setDb(DB).setColl(COLL).setQuery(Doc.of("s", "a"))
                .setRemove(true).setCollation(collation()).execute();
        assertNotNull(value, "findAndModify remove {s: a} with the collation finds a document");
        assertEquals("A", value.get("_id"), "findAndModify remove {s: a} with the collation returns the document inserted first");
        assertEquals(List.of("a", "b"), allIds(drv), "documents left after the remove");
    }

    @Test
    void findAndModifyRemoveWithCollationAndSortRemovesTheDocumentItFound() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // the sort picks "a": the delete is pinned to that _id, binary, or it would remove "A" under the collation
        Map<String, Object> value = new FindAndModifyMongoCommand(drv).setDb(DB).setColl(COLL).setQuery(Doc.of("s", "A"))
                .setSort(Doc.of("x", -1)).setRemove(true).setCollation(collation()).execute();
        assertNotNull(value, "findAndModify remove {s: A} with the collation and a sort finds a document");
        assertEquals("a", value.get("_id"), "findAndModify remove with a sort returns the document the sort puts first");
        assertEquals(List.of("A", "b"), allIds(drv), "the removed document is the one that was returned");
    }

    @Test
    void findAndModifyNewWithCollationAndSortReturnsTheUpdatedDocument() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // new: true reads the document back by its _id; that read is pinned as well and must not run under the collation,
        // where {_id: "a"} reaches "A" first
        Map<String, Object> value = drv.findAndOneAndUpdate(DB, COLL, Doc.of("s", "a"), Doc.of("$set", Doc.of("u", 1)), Doc.of("x", -1), collation(), false, true);
        assertNotNull(value);
        assertEquals("a", value.get("_id"), "findAndModify with new: true and a sort returns the document the sort puts first");
        assertEquals(1, value.get("u"), "findAndModify with new: true returns the updated document");
        assertEquals(List.of("a"), ids(drv.find(DB, COLL, Doc.of("u", 1), null, null, 0, 0)), "the document findAndModify updated is the one it returned");
    }

    @Test
    void findAndModifyUpsertWithCollationReturnsTheInsertedDocument() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // {_id: "B", s: "zzz"} matches nothing ("b" has another s), so the upsert inserts _id "B" next to "b". The
        // read of the inserted document is pinned to "B"; under the collation it would return "b"
        Map<String, Object> value = drv.findAndOneAndUpdate(DB, COLL, Doc.of("_id", "B", "s", "zzz"), Doc.of("$set", Doc.of("u", 1)), null, collation(), true, true);
        assertNotNull(value, "the upsert with new: true returns the inserted document");
        assertEquals("B", value.get("_id"), "the upsert returns the document it inserted, not the one with the case-equivalent _id");
        assertEquals("zzz", value.get("s"), "the inserted document is seeded from the query");
        assertEquals(1, value.get("u"), "the inserted document has the update applied");
        assertEquals(List.of("A", "a", "b", "B"), allIds(drv), "documents after the upsert");
    }

    @Test
    void findAndOneAndDeleteWithCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // the driver method did not pass the collation to its find and passed it to the pinned delete instead
        Map<String, Object> first = drv.findAndOneAndDelete(DB, COLL, Doc.of("s", "a"), null, collation());
        assertNotNull(first, "findAndOneAndDelete {s: a} with the collation finds a document");
        assertEquals("A", first.get("_id"), "findAndOneAndDelete {s: a} with the collation returns the document inserted first");
        assertEquals(List.of("a", "b"), allIds(drv), "the removed document is the one that was returned");

        InMemoryDriver sorted = indexedCollection();
        Map<String, Object> last = sorted.findAndOneAndDelete(DB, COLL, Doc.of("s", "A"), Doc.of("x", -1), collation());
        assertNotNull(last, "findAndOneAndDelete {s: A} with the collation and a sort finds a document");
        assertEquals("a", last.get("_id"), "findAndOneAndDelete with a sort returns the document the sort puts first");
        assertEquals(List.of("A", "b"), allIds(sorted), "with a sort the removed document is the one that was returned");
    }

    @Test
    void aggregateCommandSortsUnderItsCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // under the collation A and a are equal in s, so x decides between them; binary "A" is before "a"
        List<Map<String, Object>> collated = new AggregateMongoCommand(drv).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of("$sort", Doc.of("s", 1, "x", -1)))).setCollation(collation()).execute();
        assertEquals(List.of("a", "A", "b"), ids(collated), "aggregate $sort {s: 1, x: -1} with the collation");
        List<Map<String, Object>> binary = new AggregateMongoCommand(drv).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of("$sort", Doc.of("s", 1, "x", -1)))).execute();
        assertEquals(List.of("A", "a", "b"), ids(binary), "aggregate $sort {s: 1, x: -1} without a collation");
    }

    @Test
    void aggregationInputWithCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        InMemoryDriver.AggregationInput input = drv.findAggregationInput(DB, COLL, Doc.of("s", "a"), collation());
        assertEquals(List.of("A", "a"), ids(input.documents()), "leading $match {s: a} with the collation");
        assertEquals("COLLSCAN", input.stage(), "a leading $match with a collation reports the scan");
        assertEquals("IXSCAN", drv.findAggregationInput(DB, COLL, Doc.of("s", "a"), null).stage(), "a leading $match without a collation uses the index");
    }

    @Test
    void aggregateCommandForwardsItsCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // the aggregate command did not hand its collation to the aggregator
        List<Map<String, Object>> leading = new AggregateMongoCommand(drv).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of("$match", Doc.of("s", "a")))).setCollation(collation()).execute();
        assertEquals(List.of("A", "a"), ids(leading), "aggregate with a leading $match {s: a} and the collation");
        // a $match that is not the leading stage is answered by the aggregator itself
        List<Map<String, Object>> later = new AggregateMongoCommand(drv).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of("$sort", Doc.of("x", 1)), Doc.of("$match", Doc.of("s", "a")))).setCollation(collation()).execute();
        assertEquals(List.of("A", "a"), ids(later), "aggregate with a later $match {s: a} and the collation");
        List<Map<String, Object>> binary = new AggregateMongoCommand(drv).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of("$match", Doc.of("s", "a")))).execute();
        assertEquals(List.of("a"), ids(binary), "aggregate with a leading $match {s: a} without a collation");
    }

    @Test
    void distinctFiltersWithItsCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // the filtering find of distinct did not get the collation. The row asks for x, whose values are numbers:
        // mongod merges the distinct VALUES by the collation as well (distinct of _id for this query is ["A"] there),
        // the InMemoryDriver merges them binary - not part of MOR-196, so no String field here.
        assertEquals(List.of(0, 1), drv.distinct(DB, COLL, "x", Doc.of("s", "a"), collation()), "distinct x for {s: a} with the collation");
        assertEquals(List.of(0, 1), new DistinctMongoCommand(drv).setDb(DB).setColl(COLL).setKey("x").setQuery(Doc.of("s", "a"))
                .setCollation(collation()).execute(), "distinct command of x for {s: a} with the collation");
        assertEquals(List.of(1), drv.distinct(DB, COLL, "x", Doc.of("s", "a"), null), "distinct x for {s: a} without a collation");
    }

    // ---- explain -----------------------------------------------------------------------------

    @Test
    void explainWithCollationSaysCollscan() throws Exception {
        InMemoryDriver drv = indexedCollection();

        for (Map<String, Object> query : List.<Map<String, Object>>of(Doc.of("s", "a"), Doc.of("s", Doc.of("$lte", "A")), Doc.of("_id", "a"))) {
            Map<String, Object> explain = new FindCommand(drv).setDb(DB).setColl(COLL).setFilter(query).setCollation(collation())
                    .explain(ExplainVerbosity.queryPlanner);
            assertEquals("COLLSCAN", winningPlan(explain).get("stage"), "explain of find " + query + " with the collation");
        }

        Map<String, Object> countExplain = new CountMongoCommand(drv).setDb(DB).setColl(COLL).setQuery(Doc.of("s", "a")).setCollation(collation())
                .explain(ExplainVerbosity.queryPlanner);
        assertEquals("COLLSCAN", winningPlan(countExplain).get("stage"), "explain of count {s: a} with the collation");
    }

    @Test
    @SuppressWarnings("unchecked")
    void explainExecutionStatsRunTheQueryWithItsCollation() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // buildExecutionStats ran find and count without the collation
        Map<String, Object> findExplain = new FindCommand(drv).setDb(DB).setColl(COLL).setFilter(Doc.of("s", "a")).setCollation(collation())
                .explain(ExplainVerbosity.executionStats);
        Map<String, Object> findStats = (Map<String, Object>) findExplain.get("executionStats");
        assertNotNull(findStats);
        assertEquals(2L, ((Number) findStats.get("nReturned")).longValue(), "nReturned of explain find {s: a} with the collation");
        assertEquals(3L, ((Number) findStats.get("totalDocsExamined")).longValue(), "a scan examines every document");

        Map<String, Object> countExplain = new CountMongoCommand(drv).setDb(DB).setColl(COLL).setQuery(Doc.of("s", "a")).setCollation(collation())
                .explain(ExplainVerbosity.executionStats);
        Map<String, Object> countStats = (Map<String, Object>) countExplain.get("executionStats");
        assertNotNull(countStats);
        assertEquals(2L, ((Number) countStats.get("nReturned")).longValue(), "nReturned of explain count {s: a} with the collation");
    }

    // ---- what "has a collation" means --------------------------------------------------------

    @Test
    void anEmptyAndASimpleCollationCompareBinaryAndUseTheIndex() throws Exception {
        InMemoryDriver drv = indexedCollection();

        // MOR-197: an empty collation map and locale "simple" compare binary like no collation and may use the index.
        // Verified against mongod: {s: "a"} finds only "a" and the plan is an IXSCAN.
        for (Map<String, Object> collation : List.<Map<String, Object>>of(new HashMap<>(), Doc.of("locale", "simple"),
                Doc.of("locale", "simple", "strength", 2))) {
            long fullScansBefore = drv.fullScans;
            long indexHitsBefore = drv.indexHits;
            assertEquals(List.of("a"), ids(drv.find(DB, COLL, Doc.of("s", "a"), null, null, collation, 0, 0)), "find {s: a} with the collation " + collation);
            assertEquals(fullScansBefore, drv.fullScans, "find with the collation " + collation + " does not scan");
            assertEquals(indexHitsBefore + 1, drv.indexHits, "find with the collation " + collation + " uses the index");
            Map<String, Object> explain = new FindCommand(drv).setDb(DB).setColl(COLL).setFilter(Doc.of("s", "a")).setCollation(collation)
                    .explain(ExplainVerbosity.queryPlanner);
            assertEquals("IXSCAN", winningPlan(explain).get("stage"), "explain with the collation " + collation);
        }
    }

    @Test
    void sortWithCollationIsNotTakenFromTheIndex() throws Exception {
        InMemoryDriver drv = indexedCollection();
        // guard for the second place that asks "has a collation": the index order is binary (A, a, b by key: "A" < "a" < "b"),
        // under the collation A and a are equal and keep their insertion order, b follows
        assertEquals(List.of("b", "A", "a"), ids(drv.find(DB, COLL, Doc.of(), Doc.of("s", -1), null, collation(), 0, 0)), "sort {s: -1} with the collation");
        assertEquals(List.of("b", "a", "A"), ids(drv.find(DB, COLL, Doc.of(), Doc.of("s", -1), null, null, 0, 0)), "sort {s: -1} without a collation");
    }
}
