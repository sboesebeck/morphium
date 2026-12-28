package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.CascadeAware;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.base.CacheIdCacheScopeTest.ScopedItem;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;

/** GH-605: a cached read must not answer a modifying operation, nor decide what it writes */
@Tag("core")
@Tag("cache")
public class FindOneAndDeleteCacheTest extends MultiDriverTestBase {

    private static final String OTHER = "gh605_other_collection";

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class CreatedItem {
        @Id
        public String id;
        public String note;
        @CreationTime(checkForNew = true)
        public Date created;

        public CreatedItem() {
        }

        public CreatedItem(String id, String note) {
            this.id = id;
            this.note = note;
        }
    }

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    @CascadeAware
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 10000)
    @DefaultReadPreference(ReadPreferenceLevel.PRIMARY)
    public static class Parent {
        @Id
        public String id;
        @Reference(orphanRemoval = true, automaticStore = false)
        public ScopedItem child;
    }

    private static void needsReadCache(Morphium m) {
        if (InMemoryDriver.driverName.equals(m.getDriver().getName())) {
            m.close();
            Assumptions.abort("the read cache is off on the InMemoryDriver");
        }
    }

    /** a second client of the same database with a cache of its own */
    private static Morphium secondClient(Morphium m) {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(m.getConfig().asProperties());
        cfg.driverSettings().setDefaultReadPreference(m.getConfig().driverSettings().getDefaultReadPreference());
        Morphium other = new Morphium(cfg);
        assertNotSame(m.getCache(), other.getCache());
        return other;
    }

    private static Query<ScopedItem> query(Morphium m, String collection) {
        Query<ScopedItem> q = m.createQueryFor(ScopedItem.class);
        if (collection != null) {
            q.setCollectionName(collection);
        }
        return q.f("origin").eq("x");
    }

    private void store(Morphium m, String id, String collection) {
        m.store(new ScopedItem(id, "x"), collection == null ? m.getMapper().getCollectionName(ScopedItem.class) : collection, null);
        TestUtils.waitForConditionToBecomeTrue(10000, "not stored", () -> query(m, collection).f("id").eq(id).countAll() == 1);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void deletesInTheQueriedCollection(Morphium m) {
        needsReadCache(m);
        try (m) {
            store(m, "1", null);
            store(m, "1", OTHER);
            assertEquals(1, query(m, OTHER).asList().size());
            assertEquals("1", query(m, OTHER).findOneAndDelete().id);
            assertEquals(1, query(m, null).countAll(), "default collection");
            assertEquals(0, query(m, OTHER).countAll(), "queried collection");
            assertEquals(0, query(m, OTHER).asList().size(), "the cache is cleared");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void onlyOneOfTwoClientsGetsTheDocument(Morphium m) {
        needsReadCache(m);
        try (m; Morphium m2 = secondClient(m)) {
            store(m, "1", null);
            assertEquals(1, query(m, null).asList().size());
            assertEquals(1, query(m2, null).asList().size());
            assertNotNull(query(m, null).findOneAndDelete());
            assertNull(query(m2, null).findOneAndDelete());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anEmptyResultIsNotCached(Morphium m) {
        needsReadCache(m);
        try (m; Morphium m2 = secondClient(m)) {
            // a read and a findOneAndDelete that find nothing
            assertEquals(0, query(m, null).asList().size());
            assertNull(query(m, null).findOneAndDelete());
            store(m2, "2", null);
            assertEquals("2", query(m, null).findOneAndDelete().id);
            m.resetStatistics();
            assertNull(query(m, null).findOneAndDelete());
            assertEquals(1.0, m.getStatistics().get("NO_CACHED_READS"), 0.001);
            assertEquals(0.0, m.getStatistics().get("CHITS"), 0.001);
            assertEquals(0.0, m.getStatistics().get("CMISS"), 0.001);
        }
    }

    /** {@code checkForNew}: a cached "not there" must not make an existing document look new */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void checkForNewAsksTheServer(Morphium m) {
        needsReadCache(m);
        try (m; Morphium m2 = secondClient(m)) {
            assertNull(m.findById(CreatedItem.class, "1"));
            CreatedItem first = new CreatedItem("1", "first");
            m2.store(first);
            TestUtils.waitForConditionToBecomeTrue(10000, "not stored", () -> m2.createQueryFor(CreatedItem.class).countAll() == 1);
            CreatedItem second = new CreatedItem("1", "second");
            m.store(second);
            assertEquals(first.created, second.created);
            assertEquals(true, m.isReadCacheEnabledForThread());
        }
    }

    /** orphan removal compares with the stored document, not with the cached instance, which may be the one being stored */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void orphanRemovalComparesWithTheStoredDocument(Morphium m) {
        needsReadCache(m);
        try (m) {
            store(m, "old", null);
            store(m, "new", null);
            Parent p = new Parent();
            p.id = "p";
            p.child = m.findById(ScopedItem.class, "old");
            m.store(p);
            TestUtils.waitForConditionToBecomeTrue(10000, "not stored", () -> m.createQueryFor(Parent.class).countAll() == 1);
            Parent cached = m.findById(Parent.class, "p");
            cached.child = m.findById(ScopedItem.class, "new");
            m.store(cached);
            TestUtils.waitForConditionToBecomeTrue(10000, "orphan not removed", () -> m.createQueryFor(ScopedItem.class).f("id").eq("old").countAll() == 0);
            assertEquals(1, m.createQueryFor(ScopedItem.class).f("id").eq("new").countAll());
        }
    }
}
