package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.FileInputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.commands.WatchCommand;

/** #659: the events a capped collection emits and what a dump keeps of it */
@Tag("inmemory")
public class CappedEventsTest {
    private static final String DB = "cappedevdb";
    private static final String COLL = "capped";

    private InMemoryDriver drv;
    private final AtomicBoolean watching = new AtomicBoolean(true);
    private final List<Thread> watchers = new ArrayList<>();

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() throws Exception {
        watching.set(false);

        for (Thread t : watchers) {
            t.join(5000);
        }

        drv.close();
    }

    private List<Map<String, Object>> watch(boolean expanded) throws Exception {
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        int before = drv.subscriptionCount(DB, COLL);
        WatchCommand cmd = new WatchCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setMaxTimeMS(20)
        .setShowExpandedEvents(expanded)
        .setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);
            }

            @Override
            public boolean isContinued() {
                return watching.get();
            }
        });
        watchers.add(Thread.ofVirtual().start(() -> {
            try {
                cmd.watch();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }));
        long deadline = System.currentTimeMillis() + 5000;

        while (drv.subscriptionCount(DB, COLL) == before && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }

        return events;
    }

    private static void awaitSize(List<?> events, int size) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;

        while (events.size() < size && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
    }

    private static List<String> describe(List<Map<String, Object>> events) {
        return events.stream().map(e -> e.get("operationType") + ":" + ((Map<?, ?>) e.getOrDefault("documentKey", Map.of())).get("_id")).toList();
    }

    private void create(Integer size, Integer max) throws Exception {
        CreateCommand cmd = new CreateCommand(drv).setDb(DB).setColl(COLL).setCapped(true);
        cmd.setSize(size).setMax(max);
        cmd.execute();
    }

    private void insert(int... ids) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int id : ids) {
            docs.add(Doc.of("_id", id));
        }

        new InsertMongoCommand(drv).setDb(DB).setColl(COLL).setDocuments(docs).execute();
    }

    private List<Object> ids(InMemoryDriver d) throws Exception {
        return d.find(DB, COLL, Doc.of(), null, null, 0, 0).stream().map(doc -> (Object) String.valueOf(doc.get("_id"))).toList();
    }

    private static Map<?, ?> options(InMemoryDriver d) throws Exception {
        List<Map<String, Object>> found = new ListCollectionsCommand(d.getPrimaryConnection(null)).setDb(DB)
        .setFilter(Doc.of("name", COLL)).execute();
        return (Map<?, ?>) found.get(0).get("options");
    }

    @Test
    public void onlyANewCappedCollectionIsAnnouncedAsAnExpandedEvent() throws Exception {
        List<Map<String, Object>> expanded = watch(true);
        List<Map<String, Object>> plain = watch(false);
        create(100_000, 5);
        create(100_000, 5);
        insert(1);
        awaitSize(expanded, 2);
        awaitSize(plain, 1);

        assertEquals(List.of("create:null", "insert:1"), describe(expanded));
        assertEquals(List.of("insert:1"), describe(plain));
        Map<?, ?> description = (Map<?, ?>) expanded.get(0).get("operationDescription");
        assertEquals(true, description.get("capped"));
        assertEquals(100_000, description.get("size"));
        assertEquals(5, description.get("max"));
        assertThat(description.get("idIndex")).isNotNull();
    }

    @Test
    public void evictionsAreDeleteEventsAfterTheInserts() throws Exception {
        create(100_000, 2);
        List<Map<String, Object>> events = watch(false);
        insert(1);
        insert(2);
        insert(3);
        insert(4, 5, 6);
        awaitSize(events, 10);

        assertEquals(List.of("insert:1", "insert:2", "insert:3", "delete:1", "insert:4", "insert:5", "insert:6", "delete:2", "delete:3",
                             "delete:4"), describe(events));
        assertEquals(List.of("5", "6"), ids(drv));
    }

    /** entities with an id of their own are written as upserts */
    @Test
    public void anUpsertEvictsAsAnInsertDoes() throws Exception {
        create(100_000, 2);
        List<Map<String, Object>> events = watch(false);

        for (int i = 1; i <= 3; i++) {
            drv.update(DB, COLL, Doc.of("_id", i), null, Doc.of("$set", Doc.of("v", i)), false, true, null, null);
        }

        drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 4))), null);
        awaitSize(events, 6);
        assertEquals(List.of("insert:1", "insert:2", "insert:3", "delete:1", "insert:4", "delete:2"), describe(events));
        assertEquals(List.of("3", "4"), ids(drv));
    }

    @Test
    public void dataThatIsStoredAsReceivedIsNotEvicted() throws Exception {
        create(100_000, 2);

        try (var scope = drv.storeAsReceived()) {
            insert(1, 2, 3);
        }

        assertEquals(List.of("1", "2", "3"), ids(drv));
        insert(4);
        assertEquals(List.of("3", "4"), ids(drv), "evicts again afterwards");
    }

    @Test
    public void withoutASizeItIsRefusedAndWithoutAMaxItWorks() throws Exception {
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> create(null, 5));
        assertEquals(72, ((Number) ex.getMongoCode()).intValue());
        create(100_000, null);
        insert(1, 2);
        assertEquals(List.of("1", "2"), ids(drv));
    }

    @Test
    public void aDumpKeepsTheCap(@TempDir File tmp) throws Exception {
        create(100_000, 2);
        insert(1, 2);
        new CreateCommand(drv).setDb(DB).setColl("empty").setCapped(true).setSize(5000).execute();
        File dump = new File(tmp, "dump.gz");
        drv.dumpToFile(DB, dump);
        InMemoryDriver target = new InMemoryDriver();
        target.connect();

        try (FileInputStream in = new FileInputStream(dump)) {
            assertThat(target.restoreInternal(in)).isEmpty();
            assertEquals(List.of("1", "2"), ids(target));
            assertEquals(2, ((Number) options(target).get("max")).intValue());
            assertThat(target.isCapped(DB, "empty")).isTrue();
        } finally {
            target.close();
        }
    }
}
