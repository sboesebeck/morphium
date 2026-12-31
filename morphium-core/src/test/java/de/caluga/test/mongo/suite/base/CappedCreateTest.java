package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.wire.MongoConnection;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** #659: create of a capped collection and the change events of its evictions, as mongod */
@Tag("core")
public class CappedCreateTest extends MultiDriverTestBase {

    private static final String COLL = "capped_create";

    private static void create(Morphium m, String coll, Boolean capped, Integer size, Integer max) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        CreateCommand cmd = new CreateCommand(con).setDb(m.getDatabase()).setColl(coll);
        cmd.setCapped(capped).setSize(size).setMax(max);

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void insert(Morphium m, String coll, Object... ids) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (Object id : ids) {
            docs.add(Doc.of("_id", id));
        }

        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        InsertMongoCommand cmd = new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(docs);

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void refused(int code, org.junit.jupiter.api.function.Executable call) {
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, call);
        assertEquals(code, ((Number) ex.getMongoCode()).intValue(), ex.getMessage());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void createOfAnExistingCollection(Morphium morphium) throws Exception {
        try (morphium) {
            refused(72, () -> create(morphium, COLL, true, null, 5));
            create(morphium, COLL, true, 100_000, 5);
            create(morphium, COLL, true, 100_000, 5);
            refused(48, () -> create(morphium, COLL, true, 100_000, 6));
            refused(48, () -> create(morphium, COLL, true, 200_000, 5));
            refused(48, () -> create(morphium, COLL, null, null, null));
            insert(morphium, "plain_coll", 1);
            refused(48, () -> create(morphium, "plain_coll", true, 100_000, 5));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aWatchSeesTheEvictionsAsDeletesAfterTheirInsert(Morphium morphium) throws Exception {
        try (morphium) {
            create(morphium, COLL, true, 100_000, 3);
            List<String> events = new CopyOnWriteArrayList<>();
            AtomicBoolean watching = new AtomicBoolean(true);
            MongoConnection con = morphium.getDriver().getPrimaryConnection(null);
            Thread watcher = Thread.ofPlatform().daemon().start(() -> {
                try {
                    new WatchCommand(con).setDb(morphium.getDatabase()).setColl(COLL).setMaxTimeMS(100)
                    .setCb(new DriverTailableIterationCallback() {
                        @Override
                        public void incomingData(Map<String, Object> data, long dur) {
                            events.add(data.get("operationType") + ":" + ((Map<?, ?>) data.get("documentKey")).get("_id"));
                        }

                        @Override
                        public boolean isContinued() {
                            return watching.get();
                        }
                    }).watch();
                } catch (Exception e) {
                    if (watching.get()) {
                        log.error("watch failed", e);
                    }
                }
            });

            // the watch is ready when it reports a document of its own
            long deadline = System.currentTimeMillis() + 10_000;
            int probe = 1000;

            while (events.isEmpty() && System.currentTimeMillis() < deadline) {
                insert(morphium, COLL, probe++);
                Thread.sleep(50);
            }

            insert(morphium, COLL, 1);
            insert(morphium, COLL, 2);
            insert(morphium, COLL, 3, 4, 5);

            while (!events.contains("delete:2") && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }

            watching.set(false);
            watcher.join(10_000);
            morphium.getDriver().releaseConnection(con);

            for (int id = 1; id <= 2; id++) {
                int inserted = events.indexOf("insert:" + id);
                int deleted = events.indexOf("delete:" + id);
                assertTrue(inserted >= 0 && deleted > inserted, events.toString());
            }

            for (int id = 3; id <= 5; id++) {
                assertTrue(events.contains("insert:" + id), events.toString());
                assertTrue(!events.contains("delete:" + id), events.toString());
            }
        }
    }
}
