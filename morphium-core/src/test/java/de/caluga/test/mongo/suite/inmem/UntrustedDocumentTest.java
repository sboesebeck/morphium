package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.annotations.JavaSerialized;
import de.caluga.morphium.changestream.ChangeStreamEvent;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.objectmapping.JavaSerialization;
import de.caluga.test.mongo.suite.base.TestUtils;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What a document or a client script contains must not run code in this JVM. */
@Tag("inmemory")
public class UntrustedDocumentTest extends MorphiumInMemTestBase {
    static boolean deserialized;
    static boolean initialized;

    public static class Blob implements Serializable {
        private void readObject(ObjectInputStream in) throws Exception {
            in.defaultReadObject();
            deserialized = true;
        }
    }

    @JavaSerialized
    public static class Marked implements Serializable {
        Object content;

        Marked(Object content) {
            this.content = content;
        }
    }

    public static class Unmapped {
        static {
            initialized = true;
        }
    }

    private Msg read(Map<String, Object> value) {
        Map<String, Object> doc = new HashMap<>();
        doc.put("_id", new MorphiumId());
        String field = morphium.getARHelper().getMongoFieldName(Msg.class, "mapValue");
        doc.put(field, new HashMap<>(Map.of("p", new HashMap<>(value))));
        return morphium.getMapper().deserialize(Msg.class, doc);
    }

    private Map<String, Object> blob() throws Exception {
        return blob(new Blob());
    }

    private Map<String, Object> blob(Object o) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        new ObjectOutputStream(out).writeObject(o);
        return Map.of("_b64data", Base64.getEncoder().encodeToString(out.toByteArray()));
    }

    @Test
    public void serializationBlobIsRefusedByDefault() throws Exception {
        deserialized = false;
        Map<String, Object> named = new HashMap<>(blob());
        named.put("class_name", "de.caluga.morphium.BinarySerializedObject");

        assertThrows(RuntimeException.class, () -> read(blob()));
        assertThrows(RuntimeException.class, () -> read(named));
        assertThrows(RuntimeException.class, () -> morphium.getMapper().deserialize(Blob.class, blob()));
        assertFalse(deserialized);
    }

    @Test
    public void onlyMarkedClassesAreReadWhenSwitchedOn() throws Exception {
        deserialized = false;
        morphium.getConfig().objectMappingSettings().setObjectSerializationEnabled(true);

        assertThrows(RuntimeException.class, () -> read(blob()));
        assertThrows(RuntimeException.class, () -> read(blob(new Marked(new Blob()))));
        assertFalse(deserialized, "a refused class must not run code, not even inside an allowed object");

        Marked marked = (Marked) read(blob(new Marked(new ArrayList<>(List.of("a", 1, Instant.EPOCH, Set.of("b")))))).getMapValue().get("p");
        assertEquals(List.of("a", 1, Instant.EPOCH, Set.of("b")), marked.content);
    }

    @Test
    public void theUsualJdkTypesNeedNoMark() throws Exception {
        for (Object o : List.of("s", 1, 2L, 3.0, 'c', true, new java.math.BigDecimal("1.5"), java.math.BigInteger.TEN, new java.util.Date(), java.util.UUID.randomUUID(),
                new java.sql.Timestamp(1), java.util.Locale.GERMANY, java.util.Currency.getInstance("EUR"), Instant.EPOCH, java.time.LocalDate.EPOCH, java.time.LocalTime.NOON,
                java.time.LocalDateTime.MIN, java.time.ZonedDateTime.now(java.time.ZoneId.of("Europe/Berlin")), java.time.OffsetDateTime.now(java.time.ZoneOffset.UTC),
                java.time.Duration.ZERO, java.time.Period.ZERO, java.time.Year.of(1), java.time.YearMonth.of(1, 1), java.time.MonthDay.of(1, 1), java.time.DayOfWeek.MONDAY,
                List.of(), List.of(1), List.of(1, 2, 3), Set.of(1), Set.of(1, 2, 3), Map.of(), Map.of(1, 2), Map.of(1, 2, 3, 4), java.util.Arrays.asList(1, 2),
                new java.util.TreeMap<>(Map.of("a", 1)), new java.util.TreeSet<>(Set.of("a")), new java.util.LinkedHashMap<>(Map.of("a", 1)), new java.util.LinkedHashSet<>(Set.of(1)),
                new java.util.LinkedList<>(List.of(1)), new java.util.EnumMap<>(Map.of(java.time.DayOfWeek.MONDAY, 1)), java.util.EnumSet.of(java.time.DayOfWeek.MONDAY),
                java.util.Collections.emptyList(), java.util.Collections.emptySet(), java.util.Collections.emptyMap())) {
            assertEquals(o, JavaSerialization.read(JavaSerialization.write(o), Set.of()), o.getClass().getName());
        }
    }

    @Test
    public void onlyMarkedClassesAreWrittenWhenSwitchedOn() {
        morphium.getConfig().objectMappingSettings().setObjectSerializationEnabled(true);

        assertThrows(IllegalArgumentException.class, () -> morphium.getMapper().serialize(new Blob()));
        assertThrows(IllegalArgumentException.class, () -> morphium.getMapper().serialize(new Marked(new Blob())));
        assertTrue(morphium.getMapper().serialize(new Marked("x")).containsKey("_b64data"));
    }

    @Test
    public void classNameOfAnUnmappedClassIsRefused() {
        assertThrows(RuntimeException.class, () -> read(Map.of("class_name", UntrustedDocumentTest.class.getName() + "$Unmapped")));
        assertFalse(initialized);
    }

    @Test
    public void aBlobInAnUpdateDoesNotCostTheChangeStreamEvent() throws Exception {
        UncachedObject o = new UncachedObject("test", 1);
        morphium.store(o);
        AtomicReference<ChangeStreamEvent> update = new AtomicReference<>();
        ChangeStreamMonitor monitor = new ChangeStreamMonitor(morphium, UncachedObject.class);
        monitor.addListener(evt -> {
            if ("update".equals(evt.getOperationType())) {
                update.set(evt);
            }
            return true;
        });
        monitor.start();

        try {
            var con = morphium.getDriver().getPrimaryConnection(null);
            new UpdateMongoCommand(con).setDb(morphium.getDatabase()).setColl(morphium.getMapper().getCollectionName(UncachedObject.class))
                .addUpdate(Doc.of("_id", o.getMorphiumId()), Doc.of("$set", Doc.of("extra", new HashMap<>(blob()))), null, false, false, null, null, null)
                .execute();
            TestUtils.waitForConditionToBecomeTrue(5000, "no update event", () -> update.get() != null);
            assertTrue(update.get().getUpdateDescription().toString().contains("_b64data"));
        } finally {
            monitor.terminate();
        }
    }

    @Test
    public void mapReduceScriptHasNoAccessToJava() throws Exception {
        System.clearProperty("morphium.test.mapreduce");
        InMemoryDriver drv = (InMemoryDriver) morphium.getDriver();

        assertThrows(Exception.class, () -> drv.mapReduce(morphium.getDatabase(), "any",
            "function(){}; Java.type('java.lang.System').setProperty('morphium.test.mapreduce', 'x')", "function(k,v){return 1;}"));
        assertNull(System.getProperty("morphium.test.mapreduce"));
        assertEquals(0, drv.mapReduce(morphium.getDatabase(), "any", "function(){emit(1,1);}", "function(k,v){return 1;}").size());
    }
}
