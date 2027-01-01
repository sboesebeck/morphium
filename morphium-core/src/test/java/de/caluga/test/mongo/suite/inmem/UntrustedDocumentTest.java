package de.caluga.test.mongo.suite.inmem;

import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.JavaSerialized;
import de.caluga.morphium.cache.MessagingCacheSynchronizer;
import de.caluga.morphium.changestream.ChangeStreamEvent;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.objectmapping.JavaSerialization;
import de.caluga.morphium.objectmapping.ShortMapper;
import de.caluga.test.mongo.suite.base.TestUtils;
import de.caluga.test.mongo.suite.data.CachedObject;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.ObjectStreamConstants;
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

    static boolean initializedByClearType;
    static boolean initializedByClearRecord;

    public static class NamedByClearType {
        static {
            initializedByClearType = true;
        }
    }

    public static class NamedByClearRecord {
        static {
            initializedByClearRecord = true;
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

    @Entity(collectionName = "untrusted_short_owner")
    public static class ShortOwner {
        @Id
        public String id;
        public Short sh;
        public List<Short> shorts;
        public Map<String, Object> payload;
    }

    /** A serialization stream that is one array of the given class with the given length and no content: what the stream DECLARES is what a reader allocates. */
    private static String arrayBlob(Class<?> arrayClass, int declaredLength) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeShort(ObjectStreamConstants.STREAM_MAGIC);
        out.writeShort(ObjectStreamConstants.STREAM_VERSION);
        out.writeByte(ObjectStreamConstants.TC_ARRAY);
        out.writeByte(ObjectStreamConstants.TC_CLASSDESC);
        out.writeUTF(arrayClass.getName());
        out.writeLong(ObjectStreamClass.lookup(arrayClass).getSerialVersionUID());
        out.writeByte(ObjectStreamConstants.SC_SERIALIZABLE);
        out.writeShort(0);
        out.writeByte(ObjectStreamConstants.TC_ENDBLOCKDATA);
        out.writeByte(ObjectStreamConstants.TC_NULL);
        out.writeInt(declaredLength);
        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    private static boolean rejectedByTheFilter(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof InvalidClassException && String.valueOf(c.getMessage()).contains("REJECTED")) {
                return true;
            }

            // the cause of a failed read of an entity is a copy with the name of its class as message (MOR-186); a stream that ends too early is an EOFException
            if (InvalidClassException.class.getName().equals(c.getMessage())) {
                return true;
            }
        }

        return false;
    }

    /**
     * MOR-173: the mapper of {@code Short} reads the blob 6.x wrote, also while Java serialization is switched off and since MOR-173 in a container without a declared type.
     * Its filter names the classes it lets through, and a class filter leaves an array of a primitive type undecided: the stream would allocate what the blob declares. The
     * limits of the filter refuse the array before it is created.
     */
    @Test
    public void aBlobThatDeclaresAHugeArrayIsRefusedWithoutAllocatingIt() throws Exception {
        ShortMapper mapper = new ShortMapper();
        int huge = Integer.MAX_VALUE - 8;

        for (Class<?> arrayClass : List.of(int[].class, long[].class, byte[].class, Short[].class, Object[].class)) {
            String blob = arrayBlob(arrayClass, huge);
            // what the stream is, to be sure the test builds what it says
            assertEquals(arrayClass.getName(), JavaSerialization.classNameOf(blob));

            IllegalArgumentException direct = assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(Map.of("_b64data", blob)), arrayClass.getName());
            assertTrue(rejectedByTheFilter(direct), arrayClass.getName() + ": refused by the filter, not by running out of the stream or of memory: " + direct.getCause());

            // a Short field: the mapper is asked with whatever the document holds
            Map<String, Object> field = new HashMap<>(Map.of("_id", "f", "sh", new HashMap<>(Map.of("_b64data", blob))));
            RuntimeException fromField = assertThrows(RuntimeException.class, () -> morphium.getMapper().deserialize(ShortOwner.class, field), arrayClass.getName());
            assertTrue(rejectedByTheFilter(fromField), arrayClass.getName() + ": " + fromField);

            // a container: only the blob of a Short reaches the mapper of Short, this one is refused like every other blob
            for (String position : List.of("shorts", "payload")) {
                Object value = position.equals("shorts") ? new ArrayList<>(List.of(new HashMap<>(Map.of("_b64data", blob)))) : new HashMap<>(Map.of("k", new HashMap<>(Map.of("_b64data", blob))));
                Map<String, Object> container = new HashMap<>(Map.of("_id", "c", position, value));
                RuntimeException fromContainer = assertThrows(RuntimeException.class, () -> morphium.getMapper().deserialize(ShortOwner.class, container), arrayClass.getName() + " in " + position);
                assertTrue(String.valueOf(fromContainer.getMessage()).contains("reading it is switched off") || String.valueOf(fromContainer.getCause()).contains("reading it is switched off"),
                    arrayClass.getName() + " in " + position + ": " + fromContainer);
            }
        }

        // an array of length 0 allocates nothing, and nothing but a Short is an answer
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(Map.of("_b64data", arrayBlob(int[].class, 0))));
    }

    /**
     * MOR-180: with serialization switched on, the blob is read by {@link JavaSerialization#read}. Its allow list names classes, and a class filter leaves the length of an array
     * undecided: a blob of a few bytes that declares an {@code int[Integer.MAX_VALUE - 8]} was allocated (8 GB) before anything refused it.
     */
    @Test
    public void aBlobThatDeclaresAHugeArrayIsRefusedWithSerializationSwitchedOn() throws Exception {
        morphium.getConfig().objectMappingSettings().setObjectSerializationEnabled(true);
        int huge = Integer.MAX_VALUE - 8;

        for (Class<?> arrayClass : List.of(int[].class, long[].class, byte[].class, Short[].class, Object[].class)) {
            String blob = arrayBlob(arrayClass, huge);
            assertEquals(arrayClass.getName(), JavaSerialization.classNameOf(blob));

            IllegalArgumentException direct = assertThrows(IllegalArgumentException.class, () -> JavaSerialization.read(blob, Set.of()), arrayClass.getName());
            assertTrue(rejectedByTheFilter(direct), arrayClass.getName() + ": refused by the filter, not by running out of memory: " + direct);
            assertTrue(direct.getMessage().contains("setJavaSerializationMaxArrayLength"), direct.getMessage());

            // the way of a document: a field that holds the blob
            Map<String, Object> field = new HashMap<>(Map.of("_id", "f", "payload", new HashMap<>(Map.of("a", new HashMap<>(Map.of("_b64data", blob))))));
            RuntimeException fromDocument = assertThrows(RuntimeException.class, () -> morphium.getMapper().deserialize(ShortOwner.class, field), arrayClass.getName());
            assertTrue(rejectedByTheFilter(fromDocument), arrayClass.getName() + ": " + fromDocument);
        }
    }

    /** A blob of {@code levels} arrays of 10 million elements, each the first element of the one around it. The stream ends after the innermost length. */
    private static String nestedArrayBlob(int levels) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeShort(ObjectStreamConstants.STREAM_MAGIC);
        out.writeShort(ObjectStreamConstants.STREAM_VERSION);

        for (int i = 0; i < levels; i++) {
            out.writeByte(ObjectStreamConstants.TC_ARRAY);

            if (i == 0) {
                out.writeByte(ObjectStreamConstants.TC_CLASSDESC);
                out.writeUTF(Object[].class.getName());
                out.writeLong(ObjectStreamClass.lookup(Object[].class).getSerialVersionUID());
                out.writeByte(ObjectStreamConstants.SC_SERIALIZABLE);
                out.writeShort(0);
                out.writeByte(ObjectStreamConstants.TC_ENDBLOCKDATA);
                out.writeByte(ObjectStreamConstants.TC_NULL);
            } else {
                out.writeByte(ObjectStreamConstants.TC_REFERENCE);
                out.writeInt(ObjectStreamConstants.baseWireHandle);
            }

            out.writeInt(10_000_000);
        }

        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    /** MOR-180: the limit of the array length is the one of all arrays of a blob, or many arrays below it use any amount of memory. */
    @Test
    public void manyArraysBelowTheLimitAreRefusedWithoutAllocatingThem() throws Exception {
        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();

        for (int levels : new int[] {40, 190}) {
            String blob = nestedArrayBlob(levels);
            long before = threads.getCurrentThreadAllocatedBytes();
            Throwable thrown = assertThrows(Throwable.class, () -> JavaSerialization.read(blob, Set.of()), "levels " + levels);
            long allocated = threads.getCurrentThreadAllocatedBytes() - before;

            assertTrue(allocated < 100_000_000L, levels + " levels allocated " + allocated + " bytes, " + thrown);
            assertTrue(thrown instanceof IllegalArgumentException && thrown.getMessage().contains("setJavaSerializationMaxArrayLength"), thrown.toString());
        }
    }

    @Test
    public void theLengthsOfAllArraysOfABlobAreAddedUp() throws Exception {
        String blob = plainBlob(new Object[] {new long[400], new long[400], new long[400]});

        assertEquals(3, ((Object[]) JavaSerialization.read(blob, Set.of(), 1203)).length);
        assertThrows(IllegalArgumentException.class, () -> JavaSerialization.read(blob, Set.of(), 1202));
    }

    private static String plainBlob(Object o) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(o);
        }

        return Base64.getEncoder().encodeToString(bytes.toByteArray());
    }

    @JavaSerialized
    public static class Link implements Serializable {
        Link next;

        static Link chain(int length) {
            Link head = null;

            for (int i = 0; i < length; i++) {
                Link link = new Link();
                link.next = head;
                head = link;
            }

            return head;
        }
    }

    /** MOR-180: what is written can be read, so {@code write} refuses what {@code read} would refuse. */
    @Test
    public void writeRefusesWhatReadWouldRefuse() throws Exception {
        byte[] large = new byte[11_000_000];
        large[large.length - 1] = 7;
        assertEquals(7, ((byte[]) JavaSerialization.read(JavaSerialization.write(large), Set.of()))[large.length - 1]);
    }

    @Test
    public void writeRefusesAnArrayAboveTheLimit() {
        IllegalArgumentException tooLong = assertThrows(IllegalArgumentException.class, () -> JavaSerialization.write(new byte[16 * 1024 * 1024 + 1]));
        assertTrue(tooLong.getMessage().contains("setJavaSerializationMaxArrayLength") && tooLong.getMessage().contains("nothing was stored"), tooLong.getMessage());
    }

    @Test
    public void writeRefusesObjectsNestedTooDeep() {
        IllegalArgumentException tooDeep = assertThrows(IllegalArgumentException.class, () -> JavaSerialization.write(Link.chain(300)));
        assertTrue(tooDeep.getMessage().contains("setJavaSerializationMaxDepth") && tooDeep.getMessage().contains("nothing was stored"), tooDeep.getMessage());
    }

    @Test
    public void theDepthIsConfigurable() throws Exception {
        String blob = JavaSerialization.write(Link.chain(300), JavaSerialization.DEFAULT_MAX_ARRAY_LENGTH, 1000);

        assertThrows(IllegalArgumentException.class, () -> JavaSerialization.read(blob, Set.of()));
        assertTrue(JavaSerialization.read(blob, Set.of(), JavaSerialization.DEFAULT_MAX_ARRAY_LENGTH, 1000) instanceof Link);

        var settings = morphium.getConfig().objectMappingSettings();
        assertEquals(200, settings.getJavaSerializationMaxDepth());
        assertThrows(IllegalArgumentException.class, () -> settings.setJavaSerializationMaxDepth(-1));
        // the mapper writes and reads with both settings
        settings.setObjectSerializationEnabled(true);
        assertThrows(IllegalArgumentException.class, () -> morphium.getMapper().serialize(Link.chain(300)));
        settings.setJavaSerializationMaxDepth(1000);
        Map<String, Object> written = morphium.getMapper().serialize(Link.chain(300));
        Map<String, Object> doc = new HashMap<>(Map.of("_id", "f", "payload", new HashMap<>(Map.of("a", new HashMap<>(Map.of("_b64data", written.get("_b64data")))))));
        assertTrue(morphium.getMapper().deserialize(ShortOwner.class, doc).payload.get("a") instanceof Link);
    }

    @Test
    public void aStackOverflowIsReportedLikeALimit() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> JavaSerialization.write(Link.chain(1_000_000), JavaSerialization.DEFAULT_MAX_ARRAY_LENGTH, Integer.MAX_VALUE));
        assertTrue(e.getMessage().contains("setJavaSerializationMaxDepth") && e.getMessage().contains("nothing was stored"), e.getMessage());
    }

    @Test
    public void theUsualCollectionsRoundTrip() throws Exception {
        List<Object> list = new ArrayList<>();
        Map<Object, Object> map = new HashMap<>();

        for (int i = 0; i < 100_000; i++) {
            list.add("v" + i);
            map.put("k" + i, i);
        }

        assertEquals(list, JavaSerialization.read(JavaSerialization.write(list), Set.of()));
        assertEquals(map, JavaSerialization.read(JavaSerialization.write(map), Set.of()));
    }

    @Test
    public void theLongestArrayIsConfigurable() throws Exception {
        long[] atTheLimit = new long[1000];
        String blob = JavaSerialization.write(atTheLimit);

        assertEquals(1000, ((long[]) JavaSerialization.read(blob, Set.of(), 1000)).length);
        assertThrows(IllegalArgumentException.class, () -> JavaSerialization.read(blob, Set.of(), 999));
        // an array inside an object counts like any other: the elements of a list are an array of the list
        String list = JavaSerialization.write(new ArrayList<>(java.util.Collections.nCopies(500, "x")));
        assertEquals(500, ((List<?>) JavaSerialization.read(list, Set.of(), 1000)).size());
        // the setting is the default of the mapper, and it may not be negative
        assertEquals(JavaSerialization.DEFAULT_MAX_ARRAY_LENGTH, morphium.getConfig().objectMappingSettings().getJavaSerializationMaxArrayLength());
        assertThrows(IllegalArgumentException.class, () -> morphium.getConfig().objectMappingSettings().setJavaSerializationMaxArrayLength(-1));
        // the limit of the array reaches the migration and the mapper through the setting
        morphium.getConfig().objectMappingSettings().setObjectSerializationEnabled(true).setJavaSerializationMaxArrayLength(10);
        Map<String, Object> doc = new HashMap<>(Map.of("_id", "f", "payload", new HashMap<>(Map.of("a", new HashMap<>(Map.of("_b64data", JavaSerialization.write(new Marked(new long[11]))))))));
        assertTrue(rejectedByTheFilter(assertThrows(RuntimeException.class, () -> morphium.getMapper().deserialize(ShortOwner.class, doc))));
    }

    @Test
    public void objectsNestedTooDeepAndTooLongAStreamAreRefused() throws Exception {
        // a list in a list in a list ...: refused by the depth, before the stack of the reader is used up
        List<Object> nested = new ArrayList<>();
        List<Object> current = nested;

        for (int i = 0; i < JavaSerialization.MAX_DEPTH + 50; i++) {
            List<Object> next = new ArrayList<>();
            current.add(next);
            current = next;
        }

        String deep = plainBlob(nested);
        IllegalArgumentException tooDeep = assertThrows(IllegalArgumentException.class, () -> JavaSerialization.read(deep, Set.of()));
        assertTrue(tooDeep.getMessage().contains("nested deeper"), tooDeep.getMessage());
        // a structure of the same kind below the limit is read
        List<Object> shallow = new ArrayList<>(List.of(new ArrayList<>(List.of(new ArrayList<>(List.of(1))))));
        assertEquals(shallow, JavaSerialization.read(JavaSerialization.write(shallow), Set.of()));

        // many small objects: no array is long, the stream is
        List<Object> many = new ArrayList<>();

        for (int i = 0; i < 2_000_000; i++) {
            many.add(i);
        }

        String longStream = plainBlob(many);
        IllegalArgumentException tooLong = assertThrows(IllegalArgumentException.class, () -> JavaSerialization.read(longStream, Set.of(), Integer.MAX_VALUE));
        assertTrue(tooLong.getMessage().contains("bytes"), tooLong.getMessage());
    }

    @Test
    public void theBlobOfAShortPassesTheFilter() throws Exception {
        ShortMapper mapper = new ShortMapper();
        // what 6.3.17 wrote for Short 7, with the line break of the MIME encoder: 77 bytes
        String written = "rO0ABXNyAA9qYXZhLmxhbmcuU2hvcnRoTTcTNGDaUgIAAVMABXZhbHVleHIAEGphdmEubGFuZy5O" + "\r\n" + "dW1iZXKGrJUdC5TgiwIAAHhwAAc=";
        assertEquals(77, Base64.getMimeDecoder().decode(written).length);
        assertEquals((short) 7, mapper.unmarshall(Map.of("_b64data", written)));

        for (short value : new short[] {Short.MIN_VALUE, -1, 0, 1, Short.MAX_VALUE}) {
            assertEquals(value, mapper.unmarshall(Map.of("_b64data", JavaSerialization.write(value))));
            assertEquals(value, mapper.unmarshall(blob(value)));
        }

        // a blob of another class is no short, whatever it holds
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(blob(Integer.valueOf(7))));
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(blob(new ArrayList<>(List.of((short) 7)))));
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(blob(new Short[] {7})));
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

    /** The cache synchronizer looks up the class a message names; naming one must not run its static initializer. */
    @Test
    public void aCacheSyncMessageDoesNotInitializeTheClassItNames() throws Exception {
        MorphiumMessaging messaging = morphium.createMessaging();
        MessagingCacheSynchronizer sync = new MessagingCacheSynchronizer(messaging, morphium);
        sync.enableCommitMessages();

        try {
            Msg type = sync.onMessage(messaging, new Msg(MessagingCacheSynchronizer.CACHE_SYNC_TYPE, "clear", UntrustedDocumentTest.class.getName() + "$NamedByClearType"));
            sync.onMessage(messaging, new Msg(MessagingCacheSynchronizer.CACHE_SYNC_RECORD, "clear", UntrustedDocumentTest.class.getName() + "$NamedByClearRecord"));

            assertFalse(initializedByClearType);
            assertFalse(initializedByClearRecord);
            assertTrue(type.getMsg().startsWith("cannot clear cache"), type.getMsg());

            // a mapped class is still found by its name
            Msg cached = sync.onMessage(messaging, new Msg(MessagingCacheSynchronizer.CACHE_SYNC_TYPE, "clear", CachedObject.class.getName()));
            assertEquals("cache cleared for type: " + CachedObject.class.getName(), cached.getMsg());
        } finally {
            sync.detach();
            messaging.terminate();
        }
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
