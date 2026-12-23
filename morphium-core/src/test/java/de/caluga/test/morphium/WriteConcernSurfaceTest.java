package de.caluga.test.morphium;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Driver;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/**
 * GitHub #408: every write path surfaces a {@code writeConcernError} as
 * {@link WriteConcernNotSatisfiedException} - the caller gets the exception, the write result
 * and the driver counter, and the document really is applied. Runs on the InMemoryDriver with
 * a reply hook that adds the {@code writeConcernError} a real replica set or PoppyDB sends
 * after a wait that timed out.
 */
@Tag("inmemory")
public class WriteConcernSurfaceTest {

    @Entity(collectionName = "wc_surface")
    public static class DocEntity {
        @Id
        public String id;
        public String value;
        public int counter;

        public DocEntity() {
        }

        public DocEntity(String id, String value) {
            this.id = id;
            this.value = value;
        }
    }

    @Driver(name = WriteConcernInjectingDriver.driverName, description = "adds a writeConcernError to every write reply")
    public static class WriteConcernInjectingDriver extends InMemoryDriver {
        public static final String driverName = "WriteConcernInjectingDriver";
        private static final Set<String> WRITES = Set.of("insert", "update", "delete", "findAndModify");
        private final Map<Integer, String> commandByName = new ConcurrentHashMap<>();
        final AtomicInteger injected = new AtomicInteger();
        volatile boolean inject = true;

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            int id = super.sendCommand(cmd);
            commandByName.put(id, String.valueOf(cmd.getCommandName()));
            return id;
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
            Map<String, Object> reply = super.readSingleAnswer(id);
            String name = commandByName.remove(id);

            if (inject && reply != null && WRITES.contains(name)) {
                Map<String, Object> copy = new LinkedHashMap<>(reply);
                copy.put("writeConcernError", Doc.of("code", 64, "codeName", "WriteConcernFailed",
                        "errmsg", "waiting for replication timed out"));
                injected.incrementAndGet();
                return copy;
            }

            return reply;
        }
    }

    private Morphium morphium;
    private WriteConcernInjectingDriver driver;

    @BeforeEach
    public void setUp() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("wc_surface_db");
        cfg.clusterSettings().setHostSeed(new ArrayList<>());
        cfg.driverSettings().setDriverName(WriteConcernInjectingDriver.driverName);
        cfg.cacheSettings().setBufferedWritesEnabled(false);
        morphium = new Morphium(cfg);
        driver = (WriteConcernInjectingDriver) morphium.getDriver();
    }

    @AfterEach
    public void tearDown() {
        if (morphium != null) {
            morphium.close();
        }
    }

    private long wcErrors() {
        Double d = driver.getDriverStats().get(DriverStatsKey.WRITE_CONCERN_ERRORS);
        return d == null ? 0 : d.longValue();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void storeOfANewEntityRaisesTheSubtypeAndTheDocumentExists() {
        assertThatThrownBy(() -> morphium.store(new DocEntity("a", "one")))
                .isInstanceOf(WriteConcernNotSatisfiedException.class)
                .hasMessageContaining("WAS APPLIED")
                .satisfies(e -> {
                    WriteConcernNotSatisfiedException wc = (WriteConcernNotSatisfiedException) e;
                    assertThat(wc.getMongoCode()).isEqualTo(64);
                    assertThat(wc.getWriteResult()).isNotNull();
                    assertThat(wc.getWriteResult().get("writeConcernError")).isNotNull();
                    Map<String, Object> wce = (Map<String, Object>) wc.getWriteResult().get("writeConcernError");
                    assertThat(wce.get("code")).isEqualTo(64);
                });

        assertThat(morphium.createQueryFor(DocEntity.class).f("id").eq("a").countAll()).isEqualTo(1);
        assertThat(wcErrors()).isEqualTo(1);
    }

    @Test
    public void insertRaisedAndAppliedToo() {
        // the store() path and the insert() path use different commands in the writer
        assertThatThrownBy(() -> morphium.insert(new DocEntity("ins", "one")))
                .isInstanceOf(WriteConcernNotSatisfiedException.class);

        assertThat(morphium.createQueryFor(DocEntity.class).f("id").eq("ins").countAll()).isEqualTo(1);
        assertThat(wcErrors()).isEqualTo(1);
    }

    @Test
    public void rawStoreMapRaisesAndAppliesTheDocument() {
        assertThatThrownBy(() -> morphium.storeMap("wc_surface", Doc.of("_id", "raw", "value", "x")))
                .isInstanceOf(WriteConcernNotSatisfiedException.class);

        assertThat(morphium.createQueryFor(DocEntity.class).f("id").eq("raw").countAll()).isEqualTo(1);
        assertThat(wcErrors()).isEqualTo(1);
    }

    @Test
    public void findOneAndUpdateRaisesAndApplies() {
        driver.inject = false;
        morphium.store(new DocEntity("fam", "before"));
        driver.inject = true;

        assertThatThrownBy(() -> morphium.createQueryFor(DocEntity.class).f("id").eq("fam")
                        .findOneAndUpdate(Doc.of("$set", Doc.of("value", "after"))))
                .isInstanceOf(WriteConcernNotSatisfiedException.class);

        assertThat(morphium.createQueryFor(DocEntity.class).f("id").eq("fam").get().value).isEqualTo("after");
        assertThat(wcErrors()).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void thePerQueryOverrideStillReturnsTheReply() {
        driver.inject = false;
        morphium.store(new DocEntity("q", "before"));
        driver.inject = true;

        Map<String, Object> reply = morphium.createQueryFor(DocEntity.class).f("id").eq("q")
                .setRaiseOnWriteErrors(false).set("value", "after");

        assertThat(reply.get("writeConcernError")).isNotNull();
        assertThat(morphium.createQueryFor(DocEntity.class).f("id").eq("q").get().value).isEqualTo("after");
        assertThat(wcErrors()).isEqualTo(1);
    }

    @Test
    public void directWriteCommandsRaiseAndCarryTheResult() throws Exception {
        InMemoryDriver con = new WriteConcernInjectingDriver();
        con.connect();
        try {
            InsertMongoCommand ins = new InsertMongoCommand(con).setDb("wc_surface_db").setColl("wc_direct")
                    .setDocuments(List.of(Doc.of("_id", "d1", "value", "x")));
            assertThatThrownBy(ins::execute).isInstanceOf(WriteConcernNotSatisfiedException.class);

            UpdateMongoCommand upd = new UpdateMongoCommand(con).setDb("wc_surface_db").setColl("wc_direct")
                    .addUpdate(Doc.of("_id", "d1"), Doc.of("$set", Doc.of("value", "y")), null, false, false, null, null, null);
            assertThatThrownBy(upd::execute).isInstanceOf(WriteConcernNotSatisfiedException.class);

            FindAndModifyMongoCommand fam = new FindAndModifyMongoCommand(con).setDb("wc_surface_db").setColl("wc_direct")
                    .setQuery(Doc.of("_id", "d1")).setUpdate(Doc.of("$set", Doc.of("value", "z"))).setNewFlag(true);
            assertThatThrownBy(fam::executeReply).isInstanceOf(WriteConcernNotSatisfiedException.class);

            DeleteMongoCommand del = new DeleteMongoCommand(con).setDb("wc_surface_db").setColl("wc_direct")
                    .addDelete(Doc.of("_id", "d1"), 1, null, null);
            assertThatThrownBy(del::execute).isInstanceOf(WriteConcernNotSatisfiedException.class);
        } finally {
            con.close();
        }
    }
}
