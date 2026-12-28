package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.NameProvider;
import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.cache.MessagingCacheSynchronizer;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.cache.MorphiumCacheImpl;
import de.caluga.morphium.cache.MorphiumCacheJCacheImpl;
import de.caluga.morphium.cache.jcache.CacheManagerImpl;
import de.caluga.morphium.cache.jcache.CachingProviderImpl;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.objectmapping.MorphiumObjectMapper;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GH-588: the id cache is keyed by class and id only, so it may hold documents of the default collection of a class with the default
 * name provider only.
 */
@Tag("core")
@Tag("cache")
public class CacheIdCacheScopeTest extends MultiDriverTestBase {

    private static final String OTHER = "gh588_other_collection";

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class ScopedItem {
        @Id
        public String id;
        public String origin;

        public ScopedItem() {
        }

        public ScopedItem(String id, String origin) {
            this.id = id;
            this.origin = origin;
        }
    }

    public static class SwitchingNameProvider implements NameProvider {
        static volatile String tenant = "a";

        @Override
        public String getCollectionName(Class<?> type, MorphiumObjectMapper om, boolean translateCamelCase, boolean useFQN, String specifiedName, Morphium morphium) {
            return "gh588_tenant_" + tenant;
        }
    }

    @Entity(nameProvider = SwitchingNameProvider.class)
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000, syncCache = Cache.SyncCacheStrategy.REMOVE_ENTRY_FROM_TYPE_CACHE)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class TenantItem {
        @Id
        public String id;
        public String origin;

        public TenantItem() {
        }

        public TenantItem(String id, String origin) {
            this.id = id;
            this.origin = origin;
        }
    }

    @Entity
    @Cache(readCache = true, timeout = 200)
    public static class ShortLivedItem {
        @Id
        public String id;

        public ShortLivedItem() {
        }

        public ShortLivedItem(String id) {
            this.id = id;
        }
    }

    static MorphiumCache newCache(boolean jcache) {
        MorphiumCache c;
        if (jcache) {
            MorphiumCacheJCacheImpl jc = new MorphiumCacheJCacheImpl();
            CacheManagerImpl cm = new CacheManagerImpl(new Properties());
            cm.setCachingProvider(new CachingProviderImpl());
            jc.setCacheManager(cm);
            c = jc;
        } else {
            c = new MorphiumCacheImpl();
        }
        c.setAnnotationAndReflectionHelper(new AnnotationAndReflectionHelper(true));
        return c;
    }

    private static void install(Morphium m, boolean jcache) {
        if (jcache) {
            MorphiumCache c = newCache(true);
            c.setAnnotationAndReflectionHelper(m.getARHelper());
            m.getConfig().cacheSettings().setCache(c);
        }
    }

    private static void needsReadCache(Morphium m) {
        if (InMemoryDriver.driverName.equals(m.getDriver().getName())) {
            m.close();
            Assumptions.abort("the read cache is off on the InMemoryDriver");
        }
    }

    private void storeInBothCollections(Morphium m) {
        m.store(new ScopedItem("x", "default"));
        m.store(new ScopedItem("x", "other"), OTHER, null);
        TestUtils.waitForConditionToBecomeTrue(10000, "not stored",
            () -> m.createQueryFor(ScopedItem.class).countAll() == 1 && m.createQueryFor(ScopedItem.class).setCollectionName(OTHER).countAll() == 1);
        TestUtils.waitForWrites(m, log);
        m.clearCachefor(ScopedItem.class);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findByIdWithAnotherCollectionReturnsItsDocument(Morphium m) {
        needsReadCache(m);
        try (m) {
            for (boolean jcache : new boolean[] {false, true}) {
                install(m, jcache);
                storeInBothCollections(m);
                assertEquals("default", m.findById(ScopedItem.class, "x").origin, "jcache=" + jcache);
                assertEquals("other", m.findById(ScopedItem.class, "x", OTHER).origin, "jcache=" + jcache);
                assertEquals("default", m.findById(ScopedItem.class, "x").origin, "jcache=" + jcache);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void queryOnAnotherCollectionDoesNotAnswerFindById(Morphium m) {
        needsReadCache(m);
        try (m) {
            for (boolean jcache : new boolean[] {false, true}) {
                install(m, jcache);
                storeInBothCollections(m);
                assertEquals("other", m.createQueryFor(ScopedItem.class).setCollectionName(OTHER).asList().get(0).origin);
                assertEquals("default", m.findById(ScopedItem.class, "x").origin, "asList, jcache=" + jcache);
                m.clearCachefor(ScopedItem.class);
                assertEquals("other", m.createQueryFor(ScopedItem.class).setCollectionName(OTHER).f("origin").eq("other").get().origin);
                assertEquals("default", m.findById(ScopedItem.class, "x").origin, "get, jcache=" + jcache);
            }
        }
    }

    /** the default collection named explicitly still uses the id cache */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findByIdWithTheDefaultCollectionIsStillCached(Morphium m) {
        needsReadCache(m);
        try (m) {
            for (boolean jcache : new boolean[] {false, true}) {
                install(m, jcache);
                storeInBothCollections(m);
                String coll = m.getMapper().getCollectionName(ScopedItem.class);
                ScopedItem first = m.findById(ScopedItem.class, "x", coll);
                assertNotNull(m.getCache().getFromIDCache(ScopedItem.class, "x"), "jcache=" + jcache);
                m.resetStatistics();
                assertEquals(first.origin, m.findById(ScopedItem.class, "x", coll).origin);
                assertEquals(1.0, m.getStatistics().get("CHITS"), 0.001, "jcache=" + jcache);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findByIdFollowsADynamicNameProvider(Morphium m) {
        needsReadCache(m);
        try (m) {
            for (boolean jcache : new boolean[] {false, true}) {
                install(m, jcache);
                for (String tenant : List.of("a", "b")) {
                    SwitchingNameProvider.tenant = tenant;
                    m.store(new TenantItem("x", tenant));
                    TestUtils.waitForConditionToBecomeTrue(10000, "not stored", () -> m.createQueryFor(TenantItem.class).countAll() == 1);
                }
                TestUtils.waitForWrites(m, log);
                m.clearCachefor(TenantItem.class);
                for (String tenant : List.of("a", "b", "a")) {
                    SwitchingNameProvider.tenant = tenant;
                    assertEquals(tenant, m.findById(TenantItem.class, "x").origin, "jcache=" + jcache);
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstanceForOfflineTests")
    public void findByIdWithoutReadCacheIsCountedAsNotCached(Morphium m) {
        try (m) {
            m.resetStatistics();
            m.findById(ScopedItem.class, "missing");
            // findById and the query it sends count one each
            assertEquals(2.0, m.getStatistics().get("NO_CACHED_READS"), 0.001);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void markedResultsStayOutOfTheIdCacheButTheTypeIsKnown(boolean jcache) {
        MorphiumCache c = newCache(jcache);
        try {
            c.addToCache("q noidcache", ScopedItem.class, List.of(new ScopedItem("x", "other")));
            assertNull(c.getFromIDCache(ScopedItem.class, "x"));
            assertNotNull(c.getFromCache(ScopedItem.class, "q noidcache"));
            // the cache synchronizers find the classes to clear here
            assertTrue(c.getCachedTypes().contains(ScopedItem.class));
        } finally {
            c.close();
        }
    }

    /** C2: the housekeeper skipped the removal of an expired id list */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void expiredIdListsAndMarkedResultsAreRemoved(boolean jcache) {
        MorphiumCache c = newCache(jcache);
        try {
            c.setHouskeepingIntervalPause(50);
            c.addToCache("q idlist", ShortLivedItem.class, (List) List.of("x"));
            c.addToCache("q noidcache", ShortLivedItem.class, List.of(new ShortLivedItem("y")));
            TestUtils.waitForConditionToBecomeTrue(20000, "expired results still cached",
                () -> !c.isCached(ShortLivedItem.class, "q idlist") && !c.isCached(ShortLivedItem.class, "q noidcache"));
        } finally {
            c.close();
        }
    }

    /** without an id cache entry the record sync has to drop the cached results all the same */
    @ParameterizedTest
    @MethodSource("getMorphiumInstanceForOfflineTests")
    public void recordSyncRemovesResultsThatAreNotInTheIdCache(Morphium m) throws Exception {
        try (m; MorphiumMessaging messaging = m.createMessaging()) {
            MessagingCacheSynchronizer sync = new MessagingCacheSynchronizer(messaging, m);
            try {
                m.getCache().addToCache("q noidcache", TenantItem.class, List.of(new TenantItem("x", "a")));
                Msg msg = new Msg(MessagingCacheSynchronizer.CACHE_SYNC_RECORD, "test", TenantItem.class.getName(), 30000);
                msg.addAdditional("x");
                sync.onMessage(messaging, msg);
                assertNull(m.getCache().getFromCache(TenantItem.class, "q noidcache"));
            } finally {
                sync.detach();
            }
        }
    }
}
