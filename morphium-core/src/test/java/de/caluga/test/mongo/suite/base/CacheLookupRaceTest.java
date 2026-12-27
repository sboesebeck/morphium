package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.CollectionInfo;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.cache.CacheListener;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.cache.MorphiumCacheImpl;
import de.caluga.morphium.cache.MorphiumCacheJCacheImpl;
import de.caluga.morphium.cache.jcache.CacheEntry;
import de.caluga.morphium.cache.jcache.CacheManagerImpl;
import de.caluga.morphium.cache.jcache.CachingProviderImpl;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import javax.cache.CacheManager;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-207: the read cache was asked twice per query ({@code isCached} then {@code getFromCache}, or two
 * {@code getFromIDCache} calls). A clear between the two calls made the second call return null. The
 * decorator below reproduces that interleaving deterministically: it is armed after warming, clears the
 * type it is asked for and then delegates.
 */
@Tag("core")
public class CacheLookupRaceTest extends MultiDriverTestBase {

    private static final String GROUP = "g";
    private static final int MATCHING = 6;

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class CacheLookupItem {
        @Id
        public MorphiumId id;
        public String grp;
        public int counter;

        public CacheLookupItem() {
        }

        public CacheLookupItem(String grp, int counter) {
            this.grp = grp;
            this.counter = counter;
        }
    }

    /**
     * Wraps the real cache of the instance. Two one-shot hooks reproduce the race: clear on
     * {@code getFromCache} at its entry (the before-fix sequence {@code isCached} true, then
     * {@code getFromCache} null), and clear the id cache after the first {@code getFromIDCache}.
     */
    private static final class RaceCache implements MorphiumCache {
        private final MorphiumCache delegate;
        private final AtomicBoolean clearOnGetFromCache = new AtomicBoolean(false);
        private final AtomicBoolean clearAfterGetFromID = new AtomicBoolean(false);

        RaceCache(MorphiumCache delegate) {
            this.delegate = delegate;
        }

        void armClearOnGetFromCache() {
            clearOnGetFromCache.set(true);
        }

        void armClearAfterGetFromIDCache() {
            clearAfterGetFromID.set(true);
        }

        @Override
        public <T> List<T> getFromCache(Class<? extends T> type, String k) {
            if (clearOnGetFromCache.compareAndSet(true, false)) {
                delegate.clearCachefor(type);
            }
            return delegate.getFromCache(type, k);
        }

        @Override
        public <T> T getFromIDCache(Class<? extends T> type, Object id) {
            if (clearAfterGetFromID.compareAndSet(true, false)) {
                T ret = delegate.getFromIDCache(type, id);
                delegate.clearCachefor(type);
                return ret;
            }
            return delegate.getFromIDCache(type, id);
        }

        @Override
        public <T> void addToCache(String k, Class<? extends T> type, List<T> ret) {
            delegate.addToCache(k, type, ret);
        }

        @Override
        public String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort, Map<String, Object> project, String collection, int skip, int limit) {
            return delegate.getCacheKey(type, qo, sort, project, collection, skip, limit);
        }

        @Override
        public String getCacheKey(Class type, Map<String, Object> qo, Map<String, Integer> sort, Map<String, Object> project, String collection, int skip, int limit, Map<String, Object> collation) {
            return delegate.getCacheKey(type, qo, sort, project, collection, skip, limit, collation);
        }

        @Override
        public String getCacheKey(Query q) {
            return delegate.getCacheKey(q);
        }

        @Override
        public boolean isCached(Class<?> type, String k) {
            return delegate.isCached(type, k);
        }

        @Override
        public void clearCachefor(Class<?> cls) {
            delegate.clearCachefor(cls);
        }

        @Override
        public void resetCache() {
            delegate.resetCache();
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public void removeEntryFromIdCache(Class cls, Object id) {
            delegate.removeEntryFromIdCache(cls, id);
        }

        @Override
        public void removeEntryFromCache(Class cls, Object id) {
            delegate.removeEntryFromCache(cls, id);
        }

        @Override
        public Set<Class<?>> getCachedTypes() {
            return delegate.getCachedTypes();
        }

        @Override
        public void clearCacheIfNecessary(Class cls) {
            delegate.clearCacheIfNecessary(cls);
        }

        @Override
        public void addCacheListener(CacheListener cl) {
            delegate.addCacheListener(cl);
        }

        @Override
        public void removeCacheListener(CacheListener cl) {
            delegate.removeCacheListener(cl);
        }

        @Override
        public boolean isListenerRegistered(CacheListener cl) {
            return delegate.isListenerRegistered(cl);
        }

        @Override
        public void setGlobalCacheTimeout(int tm) {
            delegate.setGlobalCacheTimeout(tm);
        }

        @Override
        public void setAnnotationAndReflectionHelper(AnnotationAndReflectionHelper hlp) {
            delegate.setAnnotationAndReflectionHelper(hlp);
        }

        @Override
        public void setHouskeepingIntervalPause(int p) {
            delegate.setHouskeepingIntervalPause(p);
        }

        @Override
        public void setValidCacheTime(Class type, int time) {
            delegate.setValidCacheTime(type, time);
        }

        @Override
        public void setDefaultCacheTime(Class type) {
            delegate.setDefaultCacheTime(type);
        }

        @Override
        public Map<String, Integer> getSizes() {
            return delegate.getSizes();
        }

        @Override
        public void setCacheManager(CacheManager cacheManager) {
            delegate.setCacheManager(cacheManager);
        }

        @Override
        public CacheManager getCacheManager() {
            return delegate.getCacheManager();
        }
    }

    private static boolean isInMemory(Morphium m) {
        return InMemoryDriver.driverName.equals(m.getDriver().getName());
    }

    private static void skipInMemory(Morphium m, String testName) {
        if (isInMemory(m)) {
            log.info("Skipping test {} for InMemoryDriver (read cache is off)", testName);
            m.close();
            Assumptions.abort("the read cache is off on the InMemoryDriver");
        }
    }

    private static List<MorphiumId> resetFixture(Morphium m) {
        m.clearCachefor(CacheLookupItem.class);
        m.clearCachefor(Map.class);
        m.dropCollection(CacheLookupItem.class);
        TestUtils.waitForConditionToBecomeTrue(10000, "collection not deleted", () -> !m.exists(CacheLookupItem.class));
        List<MorphiumId> ids = new ArrayList<>();
        for (int i = MATCHING; i >= 1; i--) {
            CacheLookupItem item = new CacheLookupItem(GROUP, i);
            m.store(item);
            ids.add(0, item.id);
        }
        m.store(new CacheLookupItem("other", 0));
        m.store(new CacheLookupItem("other", 100));
        TestUtils.waitForConditionToBecomeTrue(15000, "objects not persisted",
            () -> m.createQueryFor(CacheLookupItem.class).countAll() == MATCHING + 2);
        TestUtils.waitForWrites(m, log);
        m.clearCachefor(CacheLookupItem.class);
        m.clearCachefor(Map.class);
        return ids;
    }

    private static Query<CacheLookupItem> groupQuery(Morphium m) {
        return m.createQueryFor(CacheLookupItem.class).f("grp").eq(GROUP).sort("counter");
    }

    private static List<MorphiumId> ids(List<CacheLookupItem> list) {
        List<MorphiumId> ret = new ArrayList<>();
        for (CacheLookupItem item : list) {
            ret.add(item.id);
        }
        return ret;
    }

    private static double chits(Morphium m) {
        Double v = m.getStatistics().get("CHITS");
        return v == null ? 0.0 : v;
    }

    private static double cmisses(Morphium m) {
        Double v = m.getStatistics().get("CMISS");
        return v == null ? 0.0 : v;
    }

    private static MorphiumCacheJCacheImpl installJCache(Morphium m) {
        MorphiumCacheJCacheImpl jc = new MorphiumCacheJCacheImpl();
        CacheManagerImpl cm = new CacheManagerImpl(new Properties());
        cm.setCachingProvider(new CachingProviderImpl());
        jc.setCacheManager(cm);
        jc.setAnnotationAndReflectionHelper(m.getARHelper());
        m.getConfig().cacheSettings().setCache(jc);
        return jc;
    }

    // R1: asList()
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void asListReturnsFullListWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "asListReturnsFullListWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        assertEquals(expected, ids(groupQuery(m).asList()), "asList() warms the cache");
        m.resetStatistics();

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            List<CacheLookupItem> raced = groupQuery(m).asList();
            assertNotNull(raced, "R1: asList() must not return null when the type is cleared between lookup steps");
            assertEquals(expected, ids(raced), "R1: asList() returns the full list after the race");
            assertEquals(0.0, chits(m), 0.0001, "R1: no hit is counted for the raced lookup");
            assertEquals(1.0, cmisses(m), 0.0001, "R1: one miss is counted for the raced lookup");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // R2: get()
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void getReturnsMatchingDocumentWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "getReturnsMatchingDocumentWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        assertNotNull(groupQuery(m).get(), "get() warms the cache");
        m.resetStatistics();

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            CacheLookupItem raced = groupQuery(m).get();
            assertNotNull(raced, "R2: get() must not return null when the type is cleared between lookup steps");
            assertEquals(expected.get(0), raced.id, "R2: get() returns the matching document after the race");
            assertEquals(0.0, chits(m), 0.0001, "R2: no hit is counted for the raced lookup");
            assertEquals(1.0, cmisses(m), 0.0001, "R2: one miss is counted for the raced lookup");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // R3: idList()
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void idListReturnsListWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "idListReturnsListWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        assertEquals(expected, groupQuery(m).idList(), "idList() warms the cache");
        m.resetStatistics();

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            List<MorphiumId> raced = groupQuery(m).idList();
            assertNotNull(raced, "R3: idList() must not return null when the type is cleared between lookup steps");
            assertEquals(expected, raced, "R3: idList() returns the ids after the race");
            assertEquals(0.0, chits(m), 0.0001, "R3: no hit is counted for the raced lookup");
            assertEquals(1.0, cmisses(m), 0.0001, "R3: one miss is counted for the raced lookup");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // R4: asMapList() with a projection does not use the read cache (#579), so there are no lookup steps a clear could get between
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void asMapListReturnsMapsWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "asMapListReturnsMapsWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        List<Map<String, Object>> warm = groupQuery(m).addProjection("grp").asMapList();
        assertNotNull(warm, "asMapList() returns a list");
        assertEquals(expected.size(), warm.size(), "asMapList() returns all matching maps");
        m.resetStatistics();

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            List<Map<String, Object>> raced = groupQuery(m).addProjection("grp").asMapList();
            assertNotNull(raced, "R4: asMapList() must not return null when Map.class is cleared between lookup steps");
            assertEquals(expected.size(), raced.size(), "R4: asMapList() returns all matching maps after the race");
            for (Map<String, Object> map : raced) {
                assertTrue(map.containsKey("grp"), "R4: the projection is present in every map");
            }
            assertEquals(0.0, chits(m), 0.0001, "R4: no hit is counted for the raced lookup");
            assertEquals(0.0, cmisses(m), 0.0001, "R4: asMapList() does not look up the cache");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // R5: complexQuery() (deprecated for removal, no statistics there)
    @SuppressWarnings("removal")
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void complexQueryReturnsListWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "complexQueryReturnsListWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        Map<String, Object> filter = new LinkedHashMap<>();
        filter.put("grp", GROUP);
        Map<String, Integer> sort = new LinkedHashMap<>();
        sort.put("counter", 1);
        List<CacheLookupItem> warm = groupQuery(m).complexQuery(filter, sort, 0, 10);
        assertNotNull(warm, "complexQuery() warms the cache");
        assertEquals(expected, ids(warm), "complexQuery() returns all matching documents");

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            List<CacheLookupItem> raced = groupQuery(m).complexQuery(filter, sort, 0, 10);
            assertNotNull(raced, "R5: complexQuery() must not return null when the type is cleared between lookup steps");
            assertEquals(expected, ids(raced), "R5: complexQuery() returns all matching documents after the race");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // R6: findOneAndDelete()
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void findOneAndDeleteDeletesAndReturnsWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "findOneAndDeleteDeletesAndReturnsWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        assertEquals(expected, ids(groupQuery(m).asList()), "asList() warms the entry findOneAndDelete() looks up");

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            CacheLookupItem deleted = groupQuery(m).findOneAndDelete();
            assertNotNull(deleted, "R6: findOneAndDelete() must not return null when the type is cleared between lookup steps");
            assertEquals(expected.get(0), deleted.id, "R6: findOneAndDelete() returns the first matching document");
            assertEquals(MATCHING - 1, m.createQueryFor(CacheLookupItem.class).f("grp").eq(GROUP).countAll(),
                "R6: the returned document is deleted");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // R7: Morphium.listCollections(String), runs on both drivers (no InMem gate in that path)
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void listCollectionsReturnsListWhenClearedBetweenLookupSteps(Morphium m) {
        m.listCollections("x");

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearOnGetFromCache();
            List<String> raced = m.listCollections("x");
            assertNotNull(raced, "R7: listCollections(pattern) must not return null or throw when CollectionInfo is cleared between lookup steps");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // C2: Morphium.findById
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void findByIdReturnsDocumentWhenIdCacheIsClearedAfterFirstRead(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "findByIdReturnsDocumentWhenIdCacheIsClearedAfterFirstRead");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        MorphiumId id = expected.get(0);
        CacheLookupItem warm = m.findById(CacheLookupItem.class, id);
        assertNotNull(warm, "findById() warms the id cache");
        assertEquals(id, warm.id, "findById() returns the stored document");

        MorphiumCache old = m.getCache();
        RaceCache race = new RaceCache(old);
        m.getConfig().cacheSettings().setCache(race);
        try {
            race.armClearAfterGetFromIDCache();
            CacheLookupItem raced = m.findById(CacheLookupItem.class, id);
            assertNotNull(raced, "C2: findById() must not return null when the id cache is cleared between its two reads");
            assertEquals(id, raced.id, "C2: findById() returns the document after the race");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
        }
    }

    // C7: a normal hit stays a hit
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void normalCacheHitStaysHit(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "normalCacheHitStaysHit");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        m.resetStatistics();
        assertEquals(expected, ids(groupQuery(m).asList()), "first asList() reads from the database");
        assertEquals(0.0, chits(m), 0.0001, "the first asList() is a miss");
        assertEquals(1.0, cmisses(m), 0.0001, "the first asList() counts one miss");

        assertEquals(expected, ids(groupQuery(m).asList()), "second asList() is answered from the cache");
        assertEquals(1.0, chits(m), 0.0001, "the second asList() counts one hit");
        assertEquals(1.0, cmisses(m), 0.0001, "the second asList() does not count a miss");
    }

    // C7: a cached empty list stays a hit for asList() and get()
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedEmptyListStaysHit(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "cachedEmptyListStaysHit");
            return;
        }
        resetFixture(m);
        m.resetStatistics();
        List<CacheLookupItem> empty = groupQuery(m).f("grp").eq("none").asList();
        assertNotNull(empty, "asList() without matches returns an empty list, not null");
        assertTrue(empty.isEmpty(), "asList() without matches returns an empty list");
        assertEquals(1.0, cmisses(m), 0.0001, "the first empty asList() counts one miss");
        List<CacheLookupItem> emptyAgain = groupQuery(m).f("grp").eq("none").asList();
        assertNotNull(emptyAgain, "the cached empty list is returned, not null");
        assertTrue(emptyAgain.isEmpty(), "the cached empty list stays empty");
        assertEquals(1.0, chits(m), 0.0001, "the cached empty list counts one hit for asList()");
        assertEquals(1.0, cmisses(m), 0.0001, "the cached empty list does not count a miss for asList()");

        assertNull(groupQuery(m).f("grp").eq("none2").get(), "get() without matches returns null");
        long hitsBefore = (long) chits(m);
        long missesBefore = (long) cmisses(m);
        assertNull(groupQuery(m).f("grp").eq("none2").get(), "get() without matches returns null from the cached empty list");
        assertEquals(hitsBefore + 1, (long) chits(m), "the cached empty list counts one hit for get()");
        assertEquals(missesBefore, (long) cmisses(m), "the cached empty list does not count a miss for get()");
    }

    // C5: R1 with the JCache implementation
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void jcacheAsListReturnsFullListWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "jcacheAsListReturnsFullListWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        MorphiumCache old = m.getCache();
        MorphiumCacheJCacheImpl jc = installJCache(m);
        try {
            assertEquals(expected, ids(groupQuery(m).asList()), "asList() warms the JCache");
            m.resetStatistics();
            RaceCache race = new RaceCache(jc);
            m.getConfig().cacheSettings().setCache(race);
            try {
                race.armClearOnGetFromCache();
                List<CacheLookupItem> raced = groupQuery(m).asList();
                assertNotNull(raced, "C5/R1: asList() with JCache must not return null when the type is cleared between lookup steps");
                assertEquals(expected, ids(raced), "C5/R1: asList() returns the full list after the race");
                assertEquals(0.0, chits(m), 0.0001, "C5/R1: no hit is counted for the raced lookup");
                assertEquals(1.0, cmisses(m), 0.0001, "C5/R1: one miss is counted for the raced lookup");
            } finally {
                m.getConfig().cacheSettings().setCache(jc);
            }
        } finally {
            m.getConfig().cacheSettings().setCache(old);
            jc.close();
        }
    }

    // C5: R2 with the JCache implementation
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void jcacheGetReturnsMatchingDocumentWhenClearedBetweenLookupSteps(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "jcacheGetReturnsMatchingDocumentWhenClearedBetweenLookupSteps");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        MorphiumCache old = m.getCache();
        MorphiumCacheJCacheImpl jc = installJCache(m);
        try {
            assertNotNull(groupQuery(m).get(), "get() warms the JCache");
            m.resetStatistics();
            RaceCache race = new RaceCache(jc);
            m.getConfig().cacheSettings().setCache(race);
            try {
                race.armClearOnGetFromCache();
                CacheLookupItem raced = groupQuery(m).get();
                assertNotNull(raced, "C5/R2: get() with JCache must not return null when the type is cleared between lookup steps");
                assertEquals(expected.get(0), raced.id, "C5/R2: get() returns the matching document after the race");
                assertEquals(0.0, chits(m), 0.0001, "C5/R2: no hit is counted for the raced lookup");
                assertEquals(1.0, cmisses(m), 0.0001, "C5/R2: one miss is counted for the raced lookup");
            } finally {
                m.getConfig().cacheSettings().setCache(jc);
            }
        } finally {
            m.getConfig().cacheSettings().setCache(old);
            jc.close();
        }
    }

    // C5/C2: findById with the JCache implementation
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void jcacheFindByIdReturnsDocumentWhenIdCacheIsClearedAfterFirstRead(Morphium m) {
        if (isInMemory(m)) {
            skipInMemory(m, "jcacheFindByIdReturnsDocumentWhenIdCacheIsClearedAfterFirstRead");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        MorphiumId id = expected.get(0);
        MorphiumCache old = m.getCache();
        MorphiumCacheJCacheImpl jc = installJCache(m);
        try {
            assertNotNull(m.findById(CacheLookupItem.class, id), "findById() warms the JCache id cache");
            RaceCache race = new RaceCache(jc);
            m.getConfig().cacheSettings().setCache(race);
            try {
                race.armClearAfterGetFromIDCache();
                CacheLookupItem raced = m.findById(CacheLookupItem.class, id);
                assertNotNull(raced, "C5/C2: findById() with JCache must not return null when the id cache is cleared between its two reads");
                assertEquals(id, raced.id, "C5/C2: findById() returns the document after the race");
            } finally {
                m.getConfig().cacheSettings().setCache(jc);
            }
        } finally {
            m.getConfig().cacheSettings().setCache(old);
            jc.close();
        }
    }

    // C1: listCollections() with a null pattern on the default cache, runs on both drivers
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void listCollectionsWithNullPatternDoesNotThrowOnDefaultCache(Morphium m) {
        m.listCollections("x");
        List<String> all = m.listCollections();
        assertNotNull(all, "C1: listCollections() with a null pattern returns a list on the default cache");
    }

    // C1: listCollections() with a null pattern on the JCache implementation, runs on both drivers
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void listCollectionsWithNullPatternDoesNotThrowOnJCache(Morphium m) {
        MorphiumCache old = m.getCache();
        MorphiumCacheJCacheImpl jc = installJCache(m);
        try {
            jc.addToCache("x", CollectionInfo.class, new ArrayList<>());
            List<String> all = m.listCollections();
            assertNotNull(all, "C1: listCollections() with a null pattern returns a list on the JCache implementation");
        } finally {
            m.getConfig().cacheSettings().setCache(old);
            jc.close();
        }
    }

    // C1: null keys in the default cache implementation, no database
    @Test
    public void defaultCacheAnswersNullKeys() {
        MorphiumCacheImpl cache = new MorphiumCacheImpl();
        try {
            CacheLookupItem item = new CacheLookupItem(GROUP, 1);
            item.id = new MorphiumId();
            cache.addToCache("k", CacheLookupItem.class, List.of(item));
            assertFalse(cache.isCached(CacheLookupItem.class, null), "C1: isCached with a null key is false in MorphiumCacheImpl");
            assertNull(cache.getFromCache(CacheLookupItem.class, null), "C1: getFromCache with a null key is null in MorphiumCacheImpl");
            assertNull(cache.getFromIDCache(CacheLookupItem.class, null), "C1: getFromIDCache with a null key is null in MorphiumCacheImpl");
        } finally {
            cache.close();
        }
    }

    // C1: null keys in the JCache implementation, no database
    @Test
    public void jcacheAnswersNullKeys() {
        MorphiumCacheJCacheImpl jc = new MorphiumCacheJCacheImpl();
        CacheManagerImpl cm = new CacheManagerImpl(new Properties());
        cm.setCachingProvider(new CachingProviderImpl());
        jc.setCacheManager(cm);
        try {
            assertFalse(jc.isCached(CacheLookupItem.class, null), "C1: isCached with a null key is false in MorphiumCacheJCacheImpl");
            assertNull(jc.getFromCache(CacheLookupItem.class, null), "C1: getFromCache with a null key is null in MorphiumCacheJCacheImpl");
            assertNull(jc.getFromIDCache(CacheLookupItem.class, null), "C1: getFromIDCache with a null key is null in MorphiumCacheJCacheImpl");
        } finally {
            jc.close();
        }
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == double.class) {
            return 0.0d;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }

    private static CacheManager stubCacheManager(String cacheName, javax.cache.Cache<Object, Object> cache) {
        Set<String> names = Collections.singleton(cacheName);
        return (CacheManager) Proxy.newProxyInstance(CacheManager.class.getClassLoader(), new Class<?>[]{CacheManager.class}, (proxy, method, args) -> {
            switch (method.getName()) {
                case "getCacheNames":
                    return names;
                case "getCache":
                case "createCache":
                    return cache;
                case "isClosed":
                    return false;
                case "unwrap":
                    return proxy;
                default:
                    return defaultValue(method.getReturnType());
            }
        });
    }

    // R8: JCache getFromCache reads the entry once into a local
    @Test
    @SuppressWarnings("unchecked")
    public void jcacheGetFromCacheReadsEntryOnce() {
        String cacheName = MorphiumCacheJCacheImpl.RESULT_CACHE_NAME + "|" + CacheLookupItem.class.getName();
        CacheEntry<List<String>> entry = new CacheEntry<>(List.of("a"), "k");
        Map<Thread, AtomicInteger> gets = new ConcurrentHashMap<>();
        javax.cache.Cache<Object, Object> cache = (javax.cache.Cache<Object, Object>) Proxy.newProxyInstance(
            javax.cache.Cache.class.getClassLoader(), new Class<?>[]{javax.cache.Cache.class}, (proxy, method, args) -> {
                switch (method.getName()) {
                    case "getName":
                        return cacheName;
                    case "get":
                        if (!"k".equals(args[0])) {
                            return null;
                        }
                        int call = gets.computeIfAbsent(Thread.currentThread(), t -> new AtomicInteger()).incrementAndGet();
                        return call == 1 ? entry : null;
                    case "iterator":
                        return Collections.emptyIterator();
                    case "containsKey":
                        return false;
                    case "remove":
                        return false;
                    case "isClosed":
                        return false;
                    case "unwrap":
                        return proxy;
                    default:
                        return defaultValue(method.getReturnType());
                }
            });
        MorphiumCacheJCacheImpl jc = new MorphiumCacheJCacheImpl();
        jc.setCacheManager(stubCacheManager(cacheName, cache));
        try {
            Object got = jc.getFromCache(CacheLookupItem.class, "k");
            assertEquals(List.of("a"), got, "R8: getFromCache returns the result of the entry it read");
            AtomicInteger calls = gets.get(Thread.currentThread());
            assertEquals(1, calls == null ? 0 : calls.get(), "R8: getFromCache reads the entry once");
        } finally {
            jc.close();
        }
    }

    // C2: JCache getFromIDCache must not do containsKey then get twice
    @Test
    @SuppressWarnings("unchecked")
    public void jcacheGetFromIDCacheReadsEntryOnce() {
        String cacheName = MorphiumCacheJCacheImpl.ID_CACHE_NAME + "|" + CacheLookupItem.class.getName();
        Map<Thread, AtomicInteger> gets = new ConcurrentHashMap<>();
        javax.cache.Cache<Object, Object> cache = (javax.cache.Cache<Object, Object>) Proxy.newProxyInstance(
            javax.cache.Cache.class.getClassLoader(), new Class<?>[]{javax.cache.Cache.class}, (proxy, method, args) -> {
                switch (method.getName()) {
                    case "getName":
                        return cacheName;
                    case "containsKey":
                        return true;
                    case "get":
                        gets.computeIfAbsent(Thread.currentThread(), t -> new AtomicInteger()).incrementAndGet();
                        return null;
                    case "iterator":
                        return Collections.emptyIterator();
                    case "remove":
                        return false;
                    case "isClosed":
                        return false;
                    case "unwrap":
                        return proxy;
                    default:
                        return defaultValue(method.getReturnType());
                }
            });
        MorphiumCacheJCacheImpl jc = new MorphiumCacheJCacheImpl();
        jc.setCacheManager(stubCacheManager(cacheName, cache));
        try {
            Object got = jc.getFromIDCache(CacheLookupItem.class, new MorphiumId());
            assertNull(got, "C2: getFromIDCache returns null when the entry disappeared before the get");
            AtomicInteger calls = gets.get(Thread.currentThread());
            assertEquals(1, calls == null ? 0 : calls.get(), "C2: getFromIDCache reads the entry once");
        } finally {
            jc.close();
        }
    }

    // C2: MorphiumCacheImpl isCached and getFromCache read the maps once
    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void defaultCacheLookupReadsEntriesOnce() {
        MorphiumCacheImpl cache = new MorphiumCacheImpl();
        try {
            AtomicInteger innerGets = new AtomicInteger();
            AtomicInteger outerGets = new AtomicInteger();
            Map<String, CacheEntry> inner = new ConcurrentHashMap<String, CacheEntry>() {
                @Override
                public CacheEntry get(Object key) {
                    innerGets.incrementAndGet();
                    return super.get(key);
                }
            };
            CacheEntry<List<String>> entry = new CacheEntry<>(List.of("a"), "k");
            inner.put("k", entry);
            Map<Class<?>, Map<String, CacheEntry>> outer = new ConcurrentHashMap<Class<?>, Map<String, CacheEntry>>() {
                @Override
                public Map<String, CacheEntry> get(Object key) {
                    outerGets.incrementAndGet();
                    return super.get(key);
                }
            };
            outer.put(CacheLookupItem.class, inner);
            cache.setCache(outer);

            assertTrue(cache.isCached(CacheLookupItem.class, "k"), "the entry is cached");
            assertEquals(1, outerGets.get(), "isCached reads the type map once");
            assertEquals(1, innerGets.get(), "isCached reads the entry map once");

            outerGets.set(0);
            innerGets.set(0);
            assertEquals(List.of("a"), cache.getFromCache(CacheLookupItem.class, "k"), "getFromCache returns the entry result");
            assertEquals(1, outerGets.get(), "getFromCache reads the type map once");
            assertEquals(1, innerGets.get(), "getFromCache reads the entry map once");
        } finally {
            cache.close();
        }
    }

    // R9: stress guard (default cache only, not the proof)
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void stressReadersDoNotSeeNullWhileClearing(Morphium m) throws Exception {
        if (isInMemory(m)) {
            skipInMemory(m, "stressReadersDoNotSeeNullWhileClearing");
            return;
        }
        List<MorphiumId> expected = resetFixture(m);
        assertEquals(expected, ids(groupQuery(m).asList()), "warming the cache");
        ConcurrentLinkedQueue<String> problems = new ConcurrentLinkedQueue<>();
        AtomicBoolean stop = new AtomicBoolean(false);
        ExecutorService pool = Executors.newFixedThreadPool(5);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                final int thread = t;
                tasks.add(() -> {
                    Query<CacheLookupItem> own = groupQuery(m);
                    int round = 0;
                    while (!stop.get()) {
                        try {
                            List<CacheLookupItem> listed = own.asList();
                            if (listed == null) {
                                problems.add("reader " + thread + " round " + round + ": asList() returned null");
                            } else if (!expected.equals(ids(listed))) {
                                problems.add("reader " + thread + " round " + round + ": asList() returned " + listed.size() + " documents");
                            }
                        } catch (Throwable e) {
                            problems.add("reader " + thread + " round " + round + ": " + e);
                        }
                        round++;
                    }
                    return null;
                });
            }
            tasks.add(() -> {
                while (!stop.get()) {
                    m.clearCachefor(CacheLookupItem.class);
                }
                return null;
            });
            List<Future<Void>> futures = new ArrayList<>();
            for (Callable<Void> task : tasks) {
                futures.add(pool.submit(task));
            }
            Thread.sleep(3000);
            stop.set(true);

            for (Future<Void> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            stop.set(true);
            pool.shutdownNow();
        }
        assertTrue(problems.isEmpty(), "R9: " + problems.size() + " reader problems in the stress guard, first: " + problems.peek());
    }
}
