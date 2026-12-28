package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.cache.CacheListener;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.cache.jcache.CacheEntry;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.test.mongo.suite.base.CacheIdCacheScopeTest.ScopedItem;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/** GH-592: both cache implementations fill and clean the id cache under the same conditions */
@Tag("core")
@Tag("cache")
public class CacheImplParityTest extends MultiDriverTestBase {

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void addIdList(MorphiumCache c, String key, Object... ids) {
        c.addToCache(key, ScopedItem.class, (List) new ArrayList<>(List.of(ids)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void idListsAndProjectionsStayOutOfTheIdCache(boolean jcache) {
        MorphiumCache c = CacheIdCacheScopeTest.newCache(jcache);
        try {
            c.addToCache("q project:{origin: 1}", ScopedItem.class, List.of(new ScopedItem("x", null)));
            assertNull(c.getFromIDCache(ScopedItem.class, "x"));
            addIdList(c, "q idlist", "x");
            assertNull(c.getFromIDCache(ScopedItem.class, "x"));
            assertEquals(List.of("x"), c.getFromCache(ScopedItem.class, "q idlist"));
            assertNotNull(c.getFromCache(ScopedItem.class, "q project:{origin: 1}"));
        } finally {
            c.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void aNewerReadReplacesTheIdCacheEntry(boolean jcache) {
        MorphiumCache c = CacheIdCacheScopeTest.newCache(jcache);
        try {
            c.addToCache("q1", ScopedItem.class, List.of(new ScopedItem("x", "old")));
            c.addToCache("q2", ScopedItem.class, List.of(new ScopedItem("x", "new")));
            assertEquals("new", c.getFromIDCache(ScopedItem.class, "x").origin);
        } finally {
            c.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void aVetoOfAListenerStopsTheFill(boolean jcache) {
        MorphiumCache c = CacheIdCacheScopeTest.newCache(jcache);
        try {
            c.addCacheListener(new CacheListener() {
                @Override
                public <T> CacheEntry<T> wouldAddToCache(Object k, CacheEntry<T> toCache, boolean updated) {
                    return null;
                }

                @Override
                public <T> boolean wouldClearCache(Class<T> affectedEntityType) {
                    return true;
                }

                @Override
                public <T> boolean wouldRemoveEntryFromCache(Object key, CacheEntry<T> toRemove, boolean expired) {
                    return true;
                }
            });
            c.addToCache("q", ScopedItem.class, List.of(new ScopedItem("x", "a")));
            assertNull(c.getFromIDCache(ScopedItem.class, "x"));
            assertNull(c.getFromCache(ScopedItem.class, "q"));
        } finally {
            c.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void removeEntryFromCacheCopesWithCachedIdLists(boolean jcache) {
        MorphiumCache c = CacheIdCacheScopeTest.newCache(jcache);
        try {
            addIdList(c, "with idlist", "x", "y");
            addIdList(c, "without idlist", "y");
            c.addToCache("q", ScopedItem.class, List.of(new ScopedItem("x", "a")));
            c.removeEntryFromCache(ScopedItem.class, "x");
            assertNull(c.getFromIDCache(ScopedItem.class, "x"));
            assertNull(c.getFromCache(ScopedItem.class, "q"));
            assertNull(c.getFromCache(ScopedItem.class, "with idlist"));
            assertNotNull(c.getFromCache(ScopedItem.class, "without idlist"));
        } finally {
            c.close();
        }
    }

    /** the two symptoms of the issue, through the query API on a server */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void idListAndProjectedReadOnACachedEntity(Morphium m) {
        if (InMemoryDriver.driverName.equals(m.getDriver().getName())) {
            m.close();
            Assumptions.abort("the read cache is off on the InMemoryDriver");
        }
        try (m) {
            for (boolean jcache : new boolean[] {false, true}) {
                if (jcache) {
                    MorphiumCache c = CacheIdCacheScopeTest.newCache(true);
                    c.setAnnotationAndReflectionHelper(m.getARHelper());
                    m.getConfig().cacheSettings().setCache(c);
                }
                m.store(new ScopedItem("x", "a"));
                TestUtils.waitForConditionToBecomeTrue(10000, "not stored", () -> m.createQueryFor(ScopedItem.class).countAll() == 1);
                TestUtils.waitForWrites(m, log);
                m.clearCachefor(ScopedItem.class);
                assertEquals(List.of("x"), m.createQueryFor(ScopedItem.class).idList(), "jcache=" + jcache);
                assertEquals(List.of("x"), m.createQueryFor(ScopedItem.class).idList(), "jcache=" + jcache);
                m.createQueryFor(ScopedItem.class).setProjection("id").asList();
                assertEquals("a", m.findById(ScopedItem.class, "x").origin, "jcache=" + jcache);
            }
        }
    }
}
