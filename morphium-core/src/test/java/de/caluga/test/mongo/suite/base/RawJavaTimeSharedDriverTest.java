package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Several Morphium instances can share one driver ({@code sharedConnectionPool}, {@code inMemorySharedDatabases}). A raw command is built from a connection of that driver and does not
 * know the instance that issues it, so the rule for java.time values ({@code useBsonDateForJavaTime}) belongs to the driver: the instances that share it must agree on it. The instance
 * that disagrees is refused at start with a message that names the setting; before, the one that was created last switched the rule for all of them and nobody noticed.
 * <p>
 * Every test writes through one way and asks through another: a raw insert, then the mapper-built query (which writes a BSON date for an Instant).
 */
@Tag("core")
public class RawJavaTimeSharedDriverTest extends MultiDriverTestBase {

    private static final AtomicInteger COUNTER = new AtomicInteger();
    private static final Instant T1 = Instant.parse("2026-03-01T10:00:00Z");

    @Entity
    public static class SharedTimeDoc {
        @Id
        public MorphiumId id;
        public String name;
        public Instant at;
    }

    private final List<Morphium> opened = new ArrayList<>();

    @AfterEach
    public void closeOpened() {
        for (Morphium m : opened) {
            try {
                m.close();
            } catch (Exception e) {
                // an instance that the test closed already
            }
        }

        opened.clear();
    }

    /** A new instance on a shared driver; same driver settings as the template, an own database so that nothing else shares the driver. */
    private Morphium instance(Morphium template, String db, boolean flag) {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(template.getConfig().asProperties());
        cfg.driverSettings().setDriverName(template.getConfig().driverSettings().getDriverName()).setDefaultReadPreference(template.getConfig().driverSettings().getDefaultReadPreference()).setSharedConnectionPool(true);
        cfg.connectionSettings().setDatabase(db);
        cfg.objectMappingSettings().setUseBsonDateForJavaTime(flag);
        Morphium m = new Morphium(cfg);
        opened.add(m);
        return m;
    }

    private static String freshDb(Morphium template) {
        return template.getConfig().connectionSettings().getDatabase() + "_shared_" + COUNTER.incrementAndGet();
    }

    private static void rawInsert(Morphium m, String name, Instant at) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(SharedTimeDoc.class)).setDocuments(List.of(Doc.of("name", name, "at", at)));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static Object storedAt(Morphium m, String name) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(SharedTimeDoc.class)).setFilter(Doc.of("name", name));

        try {
            List<Map<String, Object>> found = f.execute();
            assertEquals(1, found.size(), "document " + name);
            return found.get(0).get("at");
        } finally {
            f.releaseConnection();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void instancesWithTheSameSettingBothSendDates(Morphium template) throws Exception {
        String db = freshDb(template);
        Morphium a = instance(template, db, true);
        Morphium b = instance(template, db, true);
        assertTrue(a.getDriver() == b.getDriver(), "the test needs one driver for both instances");
        a.dropCollection(SharedTimeDoc.class);

        rawInsert(a, "from-a", T1);
        rawInsert(b, "from-b", T1);

        assertEquals(Date.from(T1), storedAt(a, "from-a"));
        assertEquals(Date.from(T1), storedAt(b, "from-b"));
        assertEquals(2, a.createQueryFor(SharedTimeDoc.class).f("at").eq(T1).countAll(), "the mapper asks with the date that the raw insert wrote");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void instancesWithTheSameSettingOffKeepTheOldWay(Morphium template) throws Exception {
        String db = freshDb(template);
        Morphium a = instance(template, db, false);
        Morphium b = instance(template, db, false);
        a.dropCollection(SharedTimeDoc.class);

        rawInsert(b, "x", T1);

        assertFalse(storedAt(a, "x") instanceof Date, "the setting is off: an Instant is not turned into a date");
        assertFalse(a.getDriver().isJavaTimeAsBsonDate());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anInstanceWithAnotherSettingIsRefusedAndTheFirstOneKeepsItsBehaviour(Morphium template) throws Exception {
        String db = freshDb(template);
        Morphium a = instance(template, db, true);
        a.dropCollection(SharedTimeDoc.class);

        IllegalStateException refused = assertThrows(IllegalStateException.class, () -> instance(template, db, false));
        assertTrue(refused.getMessage().contains("useBsonDateForJavaTime"), "the message names the setting: " + refused.getMessage());

        assertTrue(a.getDriver().isJavaTimeAsBsonDate(), "the refused instance did not change the rule of the first one");
        rawInsert(a, "still-a-date", T1);
        assertEquals(Date.from(T1), storedAt(a, "still-a-date"));
        assertEquals(1, a.createQueryFor(SharedTimeDoc.class).f("at").eq(T1).countAll());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void closingTheInstanceThatWasCreatedLastDoesNotChangeWhatTheOtherSends(Morphium template) throws Exception {
        String db = freshDb(template);
        Morphium a = instance(template, db, true);
        Morphium b = instance(template, db, true);
        a.dropCollection(SharedTimeDoc.class);

        b.close();
        rawInsert(a, "after-close", T1);

        assertEquals(Date.from(T1), storedAt(a, "after-close"));
        assertTrue(a.getDriver().isJavaTimeAsBsonDate());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void closingOneInstanceDoesNotChangeWhatTheOtherSends(Morphium template) throws Exception {
        String db = freshDb(template);
        Morphium a = instance(template, db, true);
        Morphium b = instance(template, db, true);
        a.dropCollection(SharedTimeDoc.class);

        a.close();
        rawInsert(b, "after-close", T1);

        assertEquals(Date.from(T1), storedAt(b, "after-close"));
        assertTrue(b.getDriver().isJavaTimeAsBsonDate());

        // the one that stayed may be closed too; a later instance on a new driver may choose freely
        b.close();
        Morphium c = instance(template, db, false);
        assertFalse(c.getDriver().isJavaTimeAsBsonDate());
    }
}
