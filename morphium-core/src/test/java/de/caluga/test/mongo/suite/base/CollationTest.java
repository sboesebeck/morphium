package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.Utils;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
public class CollationTest extends MultiDriverTestBase {

    /** MOR-196: an entity of its own with an index on the queried String field */
    @Entity(collectionName = "mor196_collation_indexed")
    @NoCache
    public static class IndexedString {
        @Id
        public String id;
        @Index
        public String s;

        public IndexedString() {
        }

        public IndexedString(String v) {
            this.id = v;
            this.s = v;
        }
    }

    // MOR-196: the one method of this class that runs on the InMemoryDriver as well. A query with a collation on an
    // indexed field returns what mongod returns: the index of the InMemoryDriver compares binary and is not asked.
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void collationOnAnIndexedFieldTest(Morphium morphium) throws Exception {
        try (morphium) {
            log.info("==========================> Running with: " + morphium.getDriver().getName());
            morphium.dropCollection(IndexedString.class);
            TestUtils.waitForConditionToBecomeTrue(5000, "collection not deleted", () -> !morphium.exists(IndexedString.class));
            morphium.ensureIndicesFor(IndexedString.class);
            morphium.store(new IndexedString("A"));
            morphium.store(new IndexedString("a"));
            morphium.store(new IndexedString("b"));
            TestUtils.waitForConditionToBecomeTrue(5000, "objects not persisted", () -> morphium.createQueryFor(IndexedString.class).countAll() == 3);
            assertTrue(morphium.getIndexesFromMongo(IndexedString.class).stream().anyMatch(i -> i.getKey().containsKey("s")), "the index on s exists");
            // case-insensitive: "a" equals "A"
            Collation collation = new Collation().locale("en").strength(Collation.Strength.SECONDARY);

            assertEquals(List.of("A", "a"), sortedIds(morphium.createQueryFor(IndexedString.class).setCollation(collation).f("s").eq("a").asList()),
                "{s: a} with the collation");
            assertEquals(2, morphium.createQueryFor(IndexedString.class).setCollation(collation).f("s").eq("a").countAll(), "count {s: a} with the collation");
            assertEquals(List.of("A", "a"), sortedIds(morphium.createQueryFor(IndexedString.class).setCollation(collation).f("s").lte("A").asList()),
                "{s: {$lte: A}} with the collation");
            assertEquals(List.of("A", "a"), sortedIds(morphium.createQueryFor(IndexedString.class).setCollation(collation).f("_id").eq("a").asList()),
                "{_id: a} with the collation");
            assertEquals(List.of("A", "a"), sortedIds(morphium.createQueryFor(IndexedString.class).setCollation(collation).f("_id").lte("A").asList()),
                "{_id: {$lte: A}} with the collation");
            // without a collation the comparison is binary
            assertEquals(List.of("a"), sortedIds(morphium.createQueryFor(IndexedString.class).f("s").eq("a").asList()), "{s: a} without a collation");
            assertEquals(List.of("A"), sortedIds(morphium.createQueryFor(IndexedString.class).f("s").lte("A").asList()), "{s: {$lte: A}} without a collation");
        }
    }

    private static List<String> sortedIds(List<IndexedString> lst) {
        return lst.stream().map(o -> o.id).sorted().collect(Collectors.toList());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void queryTest(Morphium morphium) throws Exception {
        try (morphium) {
            if (morphium.getDriver().isInMemoryBackend()) {
                log.info("Collation does not work properly with InMemory backend - skipping");
                return;
            }

            log.info("==========================> Running with: " + morphium.getDriver().getName());
            morphium.dropCollection(UncachedObject.class);
            TestUtils.waitForConditionToBecomeTrue(1000, "collection not deleted", ()->!morphium.exists(UncachedObject.class));
            morphium.store(new UncachedObject("A", 1));
            morphium.store(new UncachedObject("B", 1));
            morphium.store(new UncachedObject("C", 1));
            morphium.store(new UncachedObject("a", 1));
            morphium.store(new UncachedObject("b", 1));
            morphium.store(new UncachedObject("c", 1));
            TestUtils.waitForConditionToBecomeTrue(2500, "store failed", ()->TestUtils.countUC(morphium) == 6);
            Collation col = new Collation("de", false, Collation.CaseFirst.LOWER, Collation.Strength.TERTIARY, false, Collation.Alternate.SHIFTED, Collation.MaxVariable.SPACE, false, false);
            assertTrue((col.getLocale().equals("de")));
            assertTrue((!col.getCaseLevel()));
            assertTrue((col.getCaseFirst().equals(Collation.CaseFirst.LOWER)));
            assertTrue((!col.getNumericOrdering()));
            assertTrue((!col.getBackwards()));
            assertTrue((!col.getNormalization()));
            assertTrue((col.getStrength().equals(Collation.Strength.TERTIARY)));
            assertTrue((col.getAlternate().equals(Collation.Alternate.SHIFTED)));
            assertTrue((col.getMaxVariable().equals(Collation.MaxVariable.SPACE)));
            List<UncachedObject> lst = morphium.createQueryFor(UncachedObject.class).setCollation(col).sort("strValue").asList();
            String result = "";

            for (UncachedObject u : lst) {
                log.info("value: " + u.getStrValue());
                result += u.getStrValue();
            }

            assertTrue((result.equals("aAbBcC")), String.valueOf("Wrong ordering: " + result));
            col.normalization(true)
               .numericOrdering(true)
               .backwards(true)
               .alternate(Collation.Alternate.NON_IGNORABLE)
               .strength(Collation.Strength.SECONDARY)
               .maxVariable(Collation.MaxVariable.PUNCT)
               .caseLevel(true)
               .caseFirst(Collation.CaseFirst.UPPER);
            assertTrue((col.getLocale().equals("de")));
            assertTrue((col.getCaseLevel()));
            assertTrue((col.getCaseFirst().equals(Collation.CaseFirst.UPPER)));
            assertTrue((col.getNumericOrdering()));
            assertTrue((col.getBackwards()));
            assertTrue((col.getNormalization()));
            assertTrue((col.getStrength().equals(Collation.Strength.SECONDARY)));
            assertTrue((col.getAlternate().equals(Collation.Alternate.NON_IGNORABLE)));
            assertTrue((col.getMaxVariable().equals(Collation.MaxVariable.PUNCT)));
            assertNotNull(col.getMaxVariable().getMongoText());
            ;
            assertNotNull(col.getAlternate().getMongoText());
            ;
            assertTrue((col.getStrength().getMongoValue() != 0));
            assertNotNull(col.getCaseFirst().getMongoText());
            ;
            log.info("Query: " + Utils.toJsonString(col.toQueryObject()));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void countTest(Morphium morphium) throws Exception {
        try (morphium) {
            if (morphium.getDriver().isInMemoryBackend()) {
                log.info("Collation does not work properly with InMemory backend - skipping");
                return;
            }

            log.info("==========================> Running with: " + morphium.getDriver().getName());
            morphium.dropCollection(UncachedObject.class);
            TestUtils.waitForWrites(morphium, log);
            morphium.store(new UncachedObject("A", 1));
            morphium.store(new UncachedObject("B", 1));
            morphium.store(new UncachedObject("C", 1));
            morphium.store(new UncachedObject("a", 1));
            morphium.store(new UncachedObject("b", 1));
            morphium.store(new UncachedObject("c", 1));
            TestUtils.waitForConditionToBecomeTrue(3000, "Objects not persisted",
                () -> morphium.createQueryFor(UncachedObject.class).countAll() == 6);
            // Wait specifically for both "A" and "a" to be queryable with collation
            TestUtils.waitForConditionToBecomeTrue(3000, "Collation query not returning expected count",
                () -> morphium.createQueryFor(UncachedObject.class).setCollation(new Collation().locale("de").strength(Collation.Strength.PRIMARY)).f("str_value").eq("a").countAll() == 2);
            long count = morphium.createQueryFor(UncachedObject.class).setCollation(new Collation().locale("de").strength(Collation.Strength.PRIMARY)).f("str_value").eq("a").countAll();
            assertEquals(2, count);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void updateTest(Morphium morphium) throws Exception {
        try (morphium) {
            if (morphium.getDriver().isInMemoryBackend()) {
                log.info("Collation does not work properly with InMemory backend - skipping");
                return;
            }

            log.info("==========================> Running with: " + morphium.getDriver().getName());
            morphium.dropCollection(UncachedObject.class);
            TestUtils.waitForWrites(morphium, log);
            morphium.store(new UncachedObject("A", 1));
            morphium.store(new UncachedObject("B", 1));
            morphium.store(new UncachedObject("C", 1));
            morphium.store(new UncachedObject("a", 1));
            morphium.store(new UncachedObject("b", 1));
            morphium.store(new UncachedObject("c", 1));
            TestUtils.waitForConditionToBecomeTrue(3000, "Objects not persisted",
                () -> morphium.createQueryFor(UncachedObject.class).countAll() == 6);
            Query<UncachedObject> q = morphium.createQueryFor(UncachedObject.class).setCollation(new Collation().locale("de").strength(Collation.Strength.PRIMARY)).f("str_value").eq("a");
            morphium.inc(q, UncachedObject.Fields.counter, 1, false, true);
            TestUtils.waitForConditionToBecomeTrue(3000, "Inc operation not persisted",
                () -> {
                    var obj = morphium.createQueryFor(UncachedObject.class).f("str_value").eq("a").f("counter").eq(2).get();
                    return obj != null;
                });

            for (UncachedObject u : q.asIterable()) {
                assertTrue((u.getCounter() == 2));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void delTest(Morphium morphium) throws Exception {
        try (morphium) {
            if (morphium.getDriver().isInMemoryBackend()) {
                log.info("Collation does not work properly with InMemory backend - skipping");
                return;
            }

            log.info("==========================> Running with: " + morphium.getDriver().getName());
            morphium.dropCollection(UncachedObject.class);
            TestUtils.waitForWrites(morphium, log);
            morphium.store(new UncachedObject("A", 1));
            morphium.store(new UncachedObject("B", 1));
            morphium.store(new UncachedObject("C", 1));
            morphium.store(new UncachedObject("a", 1));
            morphium.store(new UncachedObject("b", 1));
            morphium.store(new UncachedObject("c", 1));
            TestUtils.waitForConditionToBecomeTrue(5000, "Did not write all properly", ()->TestUtils.countUC(morphium) == 6);

            Query<UncachedObject> q = morphium.createQueryFor(UncachedObject.class).setCollation(new Collation().locale("de").strength(Collation.Strength.PRIMARY)).f("strValue").eq("a");
            morphium.delete(q);
            TestUtils.waitForConditionToBecomeTrue(5000, "Did not delete properly", ()->TestUtils.countUC(morphium) == 4);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aggregateTest(Morphium morphium) throws Exception {
        try (morphium) {
            if (morphium.getDriver().isInMemoryBackend()) {
                log.info("Collation does not work properly with InMemory backend - skipping");
                return;
            }

            log.info("==========================> Running with: " + morphium.getDriver().getName());
            morphium.dropCollection(UncachedObject.class);
            TestUtils.waitForWrites(morphium, log);
            morphium.store(new UncachedObject("A", 1));
            morphium.store(new UncachedObject("B", 1));
            morphium.store(new UncachedObject("C", 1));
            morphium.store(new UncachedObject("a", 1));
            morphium.store(new UncachedObject("b", 1));
            morphium.store(new UncachedObject("c", 1));
            TestUtils.waitForConditionToBecomeTrue(3000, "Objects not persisted",
                () -> morphium.createQueryFor(UncachedObject.class).countAll() == 6);
            // Wait specifically for aggregation with collation to return expected count
            TestUtils.waitForConditionToBecomeTrue(3000, "Collation aggregation not returning expected count",
                () -> {
                    Aggregator<UncachedObject, Map> aggCheck = morphium.createAggregator(UncachedObject.class, Map.class);
                    aggCheck.collation(new Collation().locale("de").strength(Collation.Strength.PRIMARY));
                    aggCheck.match(Expr.eq(Expr.field("str_value"), Expr.string("a")));
                    return aggCheck.aggregate().size() == 2;
                });
            Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
            agg.collation(new Collation().locale("de").strength(Collation.Strength.PRIMARY));
            agg.match(Expr.eq(Expr.field("str_value"), Expr.string("a")));
            List<Map> lst = agg.aggregate();
            assertTrue((lst.size() == 2), () -> String.valueOf("Count wrong " + lst.size()));
        }
    }

}
