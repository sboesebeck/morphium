package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code Query.findOneAndUpdate(Map)} (one argument) and {@code Query.findOneAndDelete()} used to catch the failure of the command, log it and return {@code null}: the caller could not tell a
 * command that failed from a filter that matched nothing. The three-argument overload, the update builder and {@code get()} raise; these two raise now as well. A filter that matches nothing
 * still gives {@code null}.
 */
@Tag("core")
public class FindOneAndFailuresRaiseTest extends MultiDriverTestBase {

    @Entity
    public static class Item {
        @Id
        public MorphiumId id;
        public String name;
        public int counter;
    }

    @Entity
    @Cache(readCache = true, clearOnWrite = true, timeout = 60000)
    public static class CachedItem {
        @Id
        public MorphiumId id;
        public String name;
    }

    private static Item stored(Morphium m, String name) {
        m.dropCollection(Item.class);
        Item i = new Item();
        i.name = name;
        i.counter = 1;
        m.store(i);
        return i;
    }

    // ---- findOneAndUpdate(Map)

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void oneArgumentFindOneAndUpdateRaisesWhatTheThreeArgumentOverloadRaises(Morphium m) {
        Item i = stored(m, "text");
        Map<String, Object> update = Map.of("$inc", Map.of("name", 1)); // $inc on a String field: refused by the server

        assertThrows(MorphiumDriverException.class, () -> m.createQueryFor(Item.class).f("_id").eq(i.id).findOneAndUpdate(update, false, false), "the three-argument overload is the reference");
        assertThrows(MorphiumDriverException.class, () -> m.createQueryFor(Item.class).f("_id").eq(i.id).findOneAndUpdate(update));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aFailedOneArgumentFindOneAndUpdateFiresNoPostUpdateEventAndKeepsTheDocument(Morphium m) {
        Item i = stored(m, "text");
        AtomicInteger post = new AtomicInteger();
        MorphiumStorageAdapter<Item> listener = new MorphiumStorageAdapter<>() {
            @Override
            public void postUpdate(Morphium mo, Class<? extends Item> cls, Enum updateType) {
                post.incrementAndGet();
            }
        };
        m.addListener(listener);

        try {
            assertThrows(MorphiumDriverException.class, () -> m.createQueryFor(Item.class).f("_id").eq(i.id).findOneAndUpdate(Map.of("$inc", Map.of("name", 1))));
            assertEquals(0, post.get(), "a command that failed is no update");
            assertEquals("text", m.createQueryFor(Item.class).f("_id").eq(i.id).get().name);
        } finally {
            m.removeListener(listener);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void oneArgumentFindOneAndUpdateStillAnswersNullWhenNothingMatchesAndTheOldDocumentWhenItDoes(Morphium m) {
        Item i = stored(m, "text");

        assertNull(m.createQueryFor(Item.class).f("name").eq("nobody").findOneAndUpdate(Map.of("$inc", Map.of("counter", 1))), "no match is not a failure");

        Item before = m.createQueryFor(Item.class).f("_id").eq(i.id).findOneAndUpdate(Map.of("$inc", Map.of("counter", 1)));
        assertNotNull(before);
        assertEquals(1, before.counter, "the document as it was before");
        assertEquals(2, m.createQueryFor(Item.class).f("_id").eq(i.id).get().counter);
    }

    // ---- findOneAndDelete()

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findOneAndDeleteRaisesAFailedCommand(Morphium m) {
        stored(m, "text");
        // an operator that does not exist: the server refuses the command. The InMemoryDriver refuses it with its own IllegalArgumentException, which was never swallowed;
        // for the wire driver the exception is the MorphiumDriverException that used to be logged and dropped
        Map<String, Object> refused = Map.of("name", Map.of("$noSuchOperator", 1));
        Class<? extends Throwable> expected = isInMemoryBacked(m) ? RuntimeException.class : MorphiumDriverException.class;

        assertThrows(RuntimeException.class, () -> m.createQueryFor(Item.class).rawQuery(refused).get(), "get() is the reference");
        assertThrows(expected, () -> m.createQueryFor(Item.class).rawQuery(refused).findOneAndDelete());
        assertEquals(1, m.createQueryFor(Item.class).countAll(), "nothing was deleted");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void findOneAndDeleteStillAnswersNullWhenNothingMatchesAndTheDocumentWhenItDoes(Morphium m) {
        stored(m, "text");

        assertNull(m.createQueryFor(Item.class).f("name").eq("nobody").findOneAndDelete(), "no match is not a failure");
        assertEquals(1, m.createQueryFor(Item.class).countAll());

        Item gone = m.createQueryFor(Item.class).f("name").eq("text").findOneAndDelete();
        assertNotNull(gone);
        assertEquals("text", gone.name);
        assertEquals(0, m.createQueryFor(Item.class).countAll());
    }

    // ---- the connection and the read cache after a failure

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aFailedCommandReleasesItsConnection(Morphium m) {
        Item i = stored(m, "text");
        Map<String, Object> refused = Map.of("name", Map.of("$noSuchOperator", 1));
        // more failures than the pool has connections: a connection that is not released would block the next call until the wait time is over
        int calls = m.getConfig().connectionSettings().getMaxConnections() + 5;
        double inUseBefore = connectionsInUse(m);

        for (int n = 0; n < calls; n++) {
            assertThrows(RuntimeException.class, () -> m.createQueryFor(Item.class).f("_id").eq(i.id).findOneAndUpdate(Map.of("$inc", Map.of("name", 1))));
            assertThrows(RuntimeException.class, () -> m.createQueryFor(Item.class).rawQuery(refused).findOneAndDelete());
        }

        assertEquals("text", m.createQueryFor(Item.class).f("_id").eq(i.id).get().name, "the pool still serves a normal query");
        assertEquals(inUseBefore, connectionsInUse(m), "no connection is still borrowed after the failures");
    }

    private static double connectionsInUse(Morphium m) {
        return m.getDriver().getDriverStats().getOrDefault(de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey.CONNECTIONS_IN_USE, 0.0);
    }

    private static void storedCached(Morphium m, String name) {
        m.dropCollection(CachedItem.class);
        CachedItem c = new CachedItem();
        c.name = name;
        m.store(c);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aDeletedDocumentIsNotServedFromTheReadCache(Morphium m) {
        Assumptions.assumeFalse(isInMemoryBacked(m), "the InMemoryDriver does not use the read cache");
        storedCached(m, "text");
        var warm = m.createQueryFor(CachedItem.class);
        assertEquals(1, warm.asList().size());
        assertTrue(m.getCache().isCached(CachedItem.class, m.getCache().getCacheKey(warm)), "the read cache is in use");

        // the query of findOneAndDelete is not in the cache: the old code put the document that it had deleted there as the answer of the query
        assertNotNull(m.createQueryFor(CachedItem.class).f("name").eq("text").findOneAndDelete());

        assertEquals(0, m.createQueryFor(CachedItem.class).f("name").eq("text").asList().size(), "the deleted document is not the answer of the query");
        assertEquals(0, m.createQueryFor(CachedItem.class).asList().size(), "a read that was cached before does not serve the deleted document either");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aFailedUpdateDoesNotLeaveTheReadCacheTrusted(Morphium m) {
        Assumptions.assumeFalse(isInMemoryBacked(m), "the InMemoryDriver does not use the read cache");
        storedCached(m, "text");
        Map<String, Object> refused = Map.of("$inc", Map.of("name", 1));

        for (int overload = 0; overload < 2; overload++) {
            var warm = m.createQueryFor(CachedItem.class);
            warm.asList();
            String key = m.getCache().getCacheKey(warm);
            assertTrue(m.getCache().isCached(CachedItem.class, key), "the read cache is in use");

            // a command that fails may have been applied all the same (a write concern that was not met): what was read before is not trusted any more
            if (overload == 0) {
                assertThrows(MorphiumDriverException.class, () -> m.createQueryFor(CachedItem.class).findOneAndUpdate(refused));
            } else {
                assertThrows(MorphiumDriverException.class, () -> m.createQueryFor(CachedItem.class).findOneAndUpdate(refused, false, false));
            }

            assertFalse(m.getCache().isCached(CachedItem.class, key), "overload " + overload + ": the cache of the type was cleared");
        }
    }
}
