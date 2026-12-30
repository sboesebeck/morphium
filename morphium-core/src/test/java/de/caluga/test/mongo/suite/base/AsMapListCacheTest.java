package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.cache.MorphiumCacheImpl;
import de.caluga.morphium.cache.jcache.CacheEntry;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * MOR-206: {@code asMapList()} of a cached entity must see a write. MOR-208: one cache entry the
 * housekeeper cannot process must not stop the expiry pass for the others.
 */
@Tag("core")
public class AsMapListCacheTest extends MultiDriverTestBase {

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 400)
    public static class CachedDoc {
        @Id
        public MorphiumId id;
        public String name;

        public CachedDoc() {
        }

        public CachedDoc(String name) {
            this.name = name;
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void asMapListSeesAWriteToACachedEntity(Morphium m) throws Exception {
        m.dropCollection(CachedDoc.class);
        m.clearCachefor(CachedDoc.class);
        m.store(new CachedDoc("one"));
        assertEquals(1, m.createQueryFor(CachedDoc.class).asMapList().size());
        m.store(new CachedDoc("two"));
        assertEquals(2, m.createQueryFor(CachedDoc.class).asMapList().size(), "asMapList is not served from a stale cache entry");
        m.createQueryFor(CachedDoc.class).f("name").eq("one").asList();
        assertEquals(2, m.createQueryFor(CachedDoc.class).asMapList().size());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void anUnprocessableEntryDoesNotStopTheExpiryPass(Morphium m) throws Exception {
        Assumptions.assumeTrue(m.getCache() instanceof MorphiumCacheImpl, "the housekeeper of the default cache");
        MorphiumCacheImpl cache = (MorphiumCacheImpl) m.getCache();
        m.dropCollection(CachedDoc.class);
        m.clearCachefor(CachedDoc.class);

        for (int i = 0; i < 5; i++) {
            m.store(new CachedDoc("d" + i));
        }

        for (int i = 0; i < 5; i++) {
            assertEquals(1, m.createQueryFor(CachedDoc.class).f("name").eq("d" + i).asList().size());
        }

        // an entry whose elements are no entities of the type: the id of an element cannot be read
        Map<String, Object> notAnEntity = new HashMap<>();
        notAnEntity.put("name", "x");
        CacheEntry poison = new CacheEntry(List.of(notAnEntity), "poison");
        poison.setKey("poison");
        poison.setType(CachedDoc.class);
        cache.getCache().computeIfAbsent(CachedDoc.class, k -> new java.util.concurrent.ConcurrentHashMap<>()).put("poison", poison);

        TestUtils.waitForConditionToBecomeTrue(10000, "expired entries are still cached after the housekeeping passes",
            () -> cache.getCache().get(CachedDoc.class) == null || cache.getCache().get(CachedDoc.class).isEmpty());
    }
}
