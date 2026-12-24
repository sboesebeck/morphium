package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-127 (#336): the migration switch {@code driverSettings.inMemoryStoresEncodedForm}. On (the default) the InMemoryDriver stores what a wire driver reads back; off it
 * keeps the Java object of a raw command, as before 7.0. It is one rule per driver: instances that share a driver must agree, and the internal Morphium the driver creates
 * for an aggregate does not switch it back on. The setting is deprecated from the start (it is removed in 8.0), hence the suppressed warnings.
 */
@Tag("core")
@SuppressWarnings("removal")
public class StoredFormSwitchTest {
    private static final AtomicInteger COUNTER = new AtomicInteger();

    public enum Shape { ROUND, SQUARE }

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

    private Morphium instance(String db, boolean shared, Boolean storesEncodedForm) {
        MorphiumConfig cfg = new MorphiumConfig(db, 10, 5000, 5000);
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName).setInMemorySharedDatabases(shared);

        if (storesEncodedForm != null) {
            cfg.driverSettings().setInMemoryStoresEncodedForm(storesEncodedForm);
        }

        Morphium m = new Morphium(cfg);
        opened.add(m);
        return m;
    }

    private static String freshDb() {
        return "stored_form_switch_" + COUNTER.incrementAndGet() + "_" + System.nanoTime();
    }

    private static Map<String, Object> rawInsert(Morphium m, String coll, Object value) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        MorphiumId id = new MorphiumId();
        Map<String, Object> doc = new LinkedHashMap<>(Doc.of("_id", id, "v", value));

        try {
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(new ArrayList<>(List.of(doc))).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }

        for (Map<String, Object> stored : ((InMemoryDriver) m.getDriver()).getDatabase(m.getDatabase()).get(coll)) {
            if (id.equals(stored.get("_id"))) {
                return stored;
            }
        }

        throw new AssertionError("the inserted document is not in the store");
    }

    @Test
    public void theDefaultIsOnAndStoresTheEncodedForm() throws Exception {
        assertTrue(new MorphiumConfig().driverSettings().isInMemoryStoresEncodedForm(), "the default of the setting");
        Morphium m = instance(freshDb(), false, null);
        assertTrue(((InMemoryDriver) m.getDriver()).isStoresEncodedForm(), "the driver follows the default");
        assertEquals("ROUND", rawInsert(m, "sw", Shape.ROUND).get("v"), "an enum of a raw insert is stored as its String");
        assertEquals(65, rawInsert(m, "sw", 'A').get("v"), "a Character of a raw insert is stored as an Integer");
    }

    @Test
    public void offKeepsTheJavaObjectOfARawCommand() throws Exception {
        Morphium m = instance(freshDb(), false, false);
        assertFalse(((InMemoryDriver) m.getDriver()).isStoresEncodedForm(), "the driver follows the setting");
        assertSame(Shape.ROUND, rawInsert(m, "sw", Shape.ROUND).get("v"), "the enum object itself is stored, as before 7.0");
        Character ch = 'A';
        assertSame(ch, rawInsert(m, "sw", ch).get("v"), "the Character object itself is stored, as before 7.0");
        // the pre-check of MOR-029 is the one that refuses with the switch off
        Exception e = assertThrows(Exception.class, () -> rawInsert(m, "sw", new Object()));
        assertTrue(e.getMessage().startsWith("Error sending Request"), e.getMessage());
    }

    @Test
    public void theSettingSurvivesThePropertiesOfAConfig() {
        MorphiumConfig cfg = new MorphiumConfig("some_db", 10, 5000, 5000);
        cfg.driverSettings().setInMemoryStoresEncodedForm(false);
        assertFalse(MorphiumConfig.fromProperties(cfg.asProperties()).driverSettings().isInMemoryStoresEncodedForm());
    }

    @Test
    public void instancesThatShareADriverAndAgreeAreAccepted() throws Exception {
        String db = freshDb();
        Morphium a = instance(db, true, false);
        Morphium b = instance(db, true, false);
        assertSame(a.getDriver(), b.getDriver(), "the test needs one driver for both instances");
        assertSame(Shape.ROUND, rawInsert(b, "sw", Shape.ROUND).get("v"));
        // the rule stays when the instance that set it is closed
        a.close();
        assertFalse(((InMemoryDriver) b.getDriver()).isStoresEncodedForm(), "the rule of the instances that are left");
        assertSame(Shape.SQUARE, rawInsert(b, "sw", Shape.SQUARE).get("v"));
    }

    @Test
    public void anInstanceThatDisagreesOnASharedDriverIsRefused() throws Exception {
        String db = freshDb();
        Morphium a = instance(db, true, false);
        IllegalStateException refused = assertThrows(IllegalStateException.class, () -> instance(db, true, true));
        assertTrue(refused.getMessage().contains("inMemoryStoresEncodedForm"), refused.getMessage());
        assertTrue(refused.getMessage().contains(db), refused.getMessage());
        // the rule of the first instance is untouched
        assertFalse(((InMemoryDriver) a.getDriver()).isStoresEncodedForm());
        assertSame(Shape.ROUND, rawInsert(a, "sw", Shape.ROUND).get("v"));

        String otherDb = freshDb();
        Morphium on = instance(otherDb, true, true);
        IllegalStateException refusedOff = assertThrows(IllegalStateException.class, () -> instance(otherDb, true, false));
        assertTrue(refusedOff.getMessage().contains("inMemoryStoresEncodedForm"), refusedOff.getMessage());
        assertEquals("ROUND", rawInsert(on, "sw", Shape.ROUND).get("v"));
    }

    @Test
    public void anAggregateDoesNotSwitchItBackOn() throws Exception {
        Morphium m = instance(freshDb(), false, false);
        rawInsert(m, "sw", Shape.ROUND);
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            // the driver creates an internal Morphium with a default configuration for the first aggregate of a database
            List<Map<String, Object>> found = new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl("sw").setPipeline(new ArrayList<>(List.of(new LinkedHashMap<>(Doc.of("$match", Doc.of("v", Shape.ROUND)))))).execute();
            assertEquals(1, found.size(), "the raw enum of the pipeline finds the stored enum object");
        } finally {
            m.getDriver().releaseConnection(con);
        }

        assertFalse(((InMemoryDriver) m.getDriver()).isStoresEncodedForm(), "the switch is still off after the aggregate");
        assertSame(Shape.SQUARE, rawInsert(m, "sw", Shape.SQUARE).get("v"), "and the next insert keeps the object");
    }
}
