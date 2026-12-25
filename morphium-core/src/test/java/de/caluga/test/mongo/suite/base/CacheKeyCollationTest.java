package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.cache.MorphiumCacheJCacheImpl;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
public class CacheKeyCollationTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class CollationItem {
        @Id
        public MorphiumId id;
        public String s;

        public CollationItem() {
        }

        public CollationItem(String s) {
            this.s = s;
        }
    }

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class CachedCollationItem {
        @Id
        public MorphiumId id;
        public String s;

        public CachedCollationItem() {
        }

        public CachedCollationItem(String s) {
            this.s = s;
        }
    }

    private static boolean isInMemory(Morphium m) {
        return InMemoryDriver.driverName.equals(m.getDriver().getName());
    }

    private static void resetCachedFixture(Morphium m) {
        m.clearCachefor(CachedCollationItem.class);
        m.clearCachefor(Map.class);
        m.dropCollection(CachedCollationItem.class);
        TestUtils.waitForConditionToBecomeTrue(10000, "collection not deleted", () -> !m.exists(CachedCollationItem.class));
        m.store(new CachedCollationItem("A"));
        m.store(new CachedCollationItem("a"));
        m.store(new CachedCollationItem("b"));
        TestUtils.waitForConditionToBecomeTrue(15000, "objects not persisted",
            () -> m.createQueryFor(CachedCollationItem.class).countAll() == 3);
        TestUtils.waitForWrites(m, log);
        m.clearCachefor(CachedCollationItem.class);
        m.clearCachefor(Map.class);
    }

    private static Collation tertiary() {
        return new Collation().locale("en").strength(Collation.Strength.TERTIARY);
    }

    private static List<String> strings(List<CachedCollationItem> list) {
        List<String> ret = new ArrayList<>();
        for (CachedCollationItem item : list) {
            ret.add(item.s);
        }
        return ret;
    }

    private static void skipInMemory(Morphium m, String testName) {
        if (isInMemory(m)) {
            log.info("Skipping test {} for InMemoryDriver (read cache is off)", testName);
            m.close();
            // reported as skipped, not as passed
            Assumptions.abort("the read cache is off on the InMemoryDriver");
        }
    }

    private static void resetFixture(Morphium m) {
        m.dropCollection(CollationItem.class);
        TestUtils.waitForConditionToBecomeTrue(10000, "collection not deleted", () -> !m.exists(CollationItem.class));
        m.store(new CollationItem("A"));
        m.store(new CollationItem("a"));
        m.store(new CollationItem("b"));
        TestUtils.waitForConditionToBecomeTrue(15000, "objects not persisted",
            () -> m.createQueryFor(CollationItem.class).countAll() == 3);
    }

    private static Collation secondary() {
        return new Collation().locale("en").strength(Collation.Strength.SECONDARY);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForGet(Morphium m) {
        resetFixture(m);
        CollationItem got = m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").get();
        assertNotNull(got, "a document matches");
        assertEquals("A", got.s, "get() with a strength 2 collation returns the first matching document A");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForIdList(Morphium m) {
        resetFixture(m);
        List<Object> ids = m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").idList();
        assertEquals(2, ids.size(), "idList() with a strength 2 collation returns the ids of A and a");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForAsMapList(Morphium m) {
        resetFixture(m);
        List<java.util.Map<String, Object>> rows = m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").asMapList();
        assertEquals(2, rows.size(), "asMapList() with a strength 2 collation returns A and a");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getFindCmdSendsCollationForIterator(Morphium m) {
        resetFixture(m);
        List<String> got = new ArrayList<>();
        for (CollationItem item : m.createQueryFor(CollationItem.class).setCollation(secondary()).f("s").eq("a").asIterable()) {
            got.add(item.s);
        }
        assertEquals(2, got.size(), "asIterable() with a strength 2 collation iterates over A and a");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cacheKeyWithoutCollationDoesNotAnswerQueryWithCollation(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cacheKeyWithoutCollationDoesNotAnswerQueryWithCollation");
            return;
        }
        resetCachedFixture(m);
        List<CachedCollationItem> without = m.createQueryFor(CachedCollationItem.class).f("s").eq("a").asList();
        assertEquals(1, without.size(), "without a collation only a matches");
        List<CachedCollationItem> with = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").asList();
        assertEquals(2, with.size(), "with a strength 2 collation A and a match, not the cached list of the query without collation");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cacheKeyWithCollationDoesNotAnswerQueryWithoutCollation(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cacheKeyWithCollationDoesNotAnswerQueryWithoutCollation");
            return;
        }
        resetCachedFixture(m);
        List<CachedCollationItem> with = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").asList();
        assertEquals(2, with.size(), "with a strength 2 collation A and a match");
        List<CachedCollationItem> without = m.createQueryFor(CachedCollationItem.class).f("s").eq("a").asList();
        assertEquals(1, without.size(), "without a collation only a matches, not the cached list of the collated query");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void twoDifferentCollationsDoNotShareACacheEntry(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "twoDifferentCollationsDoNotShareACacheEntry");
            return;
        }
        resetCachedFixture(m);
        List<CachedCollationItem> strength2 = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").asList();
        assertEquals(2, strength2.size(), "strength 2 matches A and a");
        List<CachedCollationItem> strength3 = m.createQueryFor(CachedCollationItem.class).setCollation(tertiary()).f("s").eq("a").asList();
        assertEquals(1, strength3.size(), "strength 3 matches only a and does not use the strength 2 cache entry");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void sameQueryWithSeparatelyBuiltEqualCollationIsAHit(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "sameQueryWithSeparatelyBuiltEqualCollationIsAHit");
            return;
        }
        resetCachedFixture(m);
        double chitsBefore = m.getStatistics().get("CHITS");
        List<CachedCollationItem> first = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").asList();
        assertEquals(2, first.size(), "first query fills the cache");
        List<CachedCollationItem> second = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").asList();
        assertEquals(2, second.size(), "second query returns the same two documents");
        assertEquals(chitsBefore + 1.0, m.getStatistics().get("CHITS"), 0.0001, "the second query with an equal but separately built collation is a cache hit");
        assertTrue(m.getCache().isCached(CachedCollationItem.class, m.getCache().getCacheKey(
            m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a"))), "the key of the second query is cached");
    }

    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cacheKeyIncludesCollationInBothImplementations(Morphium m) {
        MorphiumCache jcache = new MorphiumCacheJCacheImpl();
        QueryHolder base = new QueryHolder(m);
        for (MorphiumCache cache : List.of(m.getCache(), jcache)) {
            Map<String, Integer> sort = (Map<String, Integer>) (Map<?, ?>) base.query.getSort();
            String base7 = cache.getCacheKey(CachedCollationItem.class, base.query.toQueryObject(), sort,
                base.query.getFieldListForQuery(), base.query.getCollectionName(), base.query.getSkip(), base.query.getLimit());
            assertEquals(base7, cache.getCacheKey(base.query), "a query without a collation keeps the seven-argument key");
            assertEquals(base7, cache.getCacheKey(base.queryEmptyCollation), "a new Collation() adds nothing to the key");
            String withCollation = cache.getCacheKey(base.querySecondary);
            String equalCollation = cache.getCacheKey(base.querySecondaryEqual);
            String otherCollation = cache.getCacheKey(base.queryTertiary);
            assertNotEquals(base7, withCollation, "a collation changes the key");
            assertEquals(withCollation, equalCollation, "two separately built equal collations give the same key");
            assertNotEquals(withCollation, otherCollation, "two different collations give different keys");
            assertTrue(withCollation.endsWith(" collation:{locale=en,strength=2}"), "the collation part is sorted by key: " + withCollation);
        }
    }

    private static class QueryHolder {
        final de.caluga.morphium.query.Query<CachedCollationItem> query;
        final de.caluga.morphium.query.Query<CachedCollationItem> queryEmptyCollation;
        final de.caluga.morphium.query.Query<CachedCollationItem> querySecondary;
        final de.caluga.morphium.query.Query<CachedCollationItem> querySecondaryEqual;
        final de.caluga.morphium.query.Query<CachedCollationItem> queryTertiary;

        QueryHolder(Morphium m) {
            query = m.createQueryFor(CachedCollationItem.class).f("s").eq("a");
            queryEmptyCollation = m.createQueryFor(CachedCollationItem.class).setCollation(new Collation()).f("s").eq("a");
            querySecondary = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a");
            querySecondaryEqual = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a");
            queryTertiary = m.createQueryFor(CachedCollationItem.class).setCollation(tertiary()).f("s").eq("a");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedGetKeyIncludesCollation(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cachedGetKeyIncludesCollation");
            return;
        }
        resetCachedFixture(m);
        CachedCollationItem without = m.createQueryFor(CachedCollationItem.class).f("s").eq("a").get();
        assertNotNull(without, "without a collation a is found");
        assertEquals("a", without.s, "without a collation get() returns a");
        CachedCollationItem with = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").get();
        assertNotNull(with, "with a collation a document is found");
        assertEquals("A", with.s, "get() with a strength 2 collation does not return the cached entry of the query without collation");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedIdListKeyIncludesCollation(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cachedIdListKeyIncludesCollation");
            return;
        }
        resetCachedFixture(m);
        List<Object> without = m.createQueryFor(CachedCollationItem.class).f("s").eq("a").idList();
        assertEquals(1, without.size(), "without a collation idList() returns one id");
        List<Object> with = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").idList();
        assertEquals(2, with.size(), "idList() with a strength 2 collation does not return the cached id list without collation");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedAsMapListKeyIncludesCollation(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cachedAsMapListKeyIncludesCollation");
            return;
        }
        resetCachedFixture(m);
        List<Map<String, Object>> without = m.createQueryFor(CachedCollationItem.class).hideFieldInProjection("s").f("s").eq("a").asMapList();
        assertEquals(1, without.size(), "without a collation asMapList() returns one row");
        List<Map<String, Object>> with = m.createQueryFor(CachedCollationItem.class).hideFieldInProjection("s").setCollation(secondary()).f("s").eq("a").asMapList();
        assertEquals(2, with.size(), "asMapList() with a strength 2 collation does not return the cached map list without collation");
    }

    @SuppressWarnings("deprecation")
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedComplexQueryKeyIncludesCollation(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cachedComplexQueryKeyIncludesCollation");
            return;
        }
        resetCachedFixture(m);
        Map<String, Object> filter = new LinkedHashMap<>();
        filter.put("s", "a");
        Map<String, Integer> sort = new LinkedHashMap<>();
        List<CachedCollationItem> with = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).complexQuery(filter, sort, 0, 10);
        assertEquals(2, with.size(), "complexQuery() with a strength 2 collation returns A and a");
        List<CachedCollationItem> without = m.createQueryFor(CachedCollationItem.class).complexQuery(filter, sort, 0, 10);
        assertEquals(1, without.size(), "complexQuery() without a collation does not return the cached list of the collated query");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedFindOneAndDeleteWithoutCollationDoesNotDeleteFromCollatedEntry(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cachedFindOneAndDeleteWithoutCollationDoesNotDeleteFromCollatedEntry");
            return;
        }
        resetCachedFixture(m);
        List<CachedCollationItem> warmed = m.createQueryFor(CachedCollationItem.class).setCollation(secondary()).f("s").eq("a").asList();
        assertEquals(2, warmed.size(), "the collated query warmed the cache with A and a");
        CachedCollationItem deleted = m.createQueryFor(CachedCollationItem.class).f("s").eq("a").findOneAndDelete();
        assertNotNull(deleted, "a document was deleted");
        m.clearCachefor(CachedCollationItem.class);
        List<String> remaining = strings(m.createQueryFor(CachedCollationItem.class).asList());
        assertFalse(remaining.contains("a"), "a is gone after deleting {s: a} without a collation: " + remaining);
        assertTrue(remaining.contains("A"), "A still exists after deleting {s: a} without a collation: " + remaining);
    }
}
