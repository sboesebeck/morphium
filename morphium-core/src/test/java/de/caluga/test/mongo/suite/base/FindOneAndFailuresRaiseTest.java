package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
        // an operator that does not exist: get() refuses the query, and so must findOneAndDelete()
        Map<String, Object> refused = Map.of("name", Map.of("$noSuchOperator", 1));
        assertThrows(RuntimeException.class, () -> m.createQueryFor(Item.class).rawQuery(refused).get(), "get() is the reference");
        assertThrows(RuntimeException.class, () -> m.createQueryFor(Item.class).rawQuery(refused).findOneAndDelete());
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
}
