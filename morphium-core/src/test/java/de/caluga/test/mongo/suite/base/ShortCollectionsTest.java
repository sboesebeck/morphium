package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.bulk.MorphiumBulkContext;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.migration.SerializedBlobs;
import de.caluga.morphium.objectmapping.JavaSerialization;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import de.caluga.morphium.objectmapping.ShortMapper;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-173: a {@code Short} as a member of a container (the element of a list, a set or an array, the value of a map, typed or not) is stored as an int32, by {@code store()} and by
 * every update path, and found by an element query. Read with a declared element type it is a {@code Short} again, also from the two forms older versions left behind: the Java
 * serialization blob of 6.x ({@code {_b64data: ...}}, read whatever {@code objectSerializationEnabled} says) and the wrapper {@code {value: 7}} of the 7.0 snapshots. Without a
 * declared type ({@code Map<String, Object>}, {@code List<Object>}) the int32 is read as an {@code Integer}: BSON has no short.
 * <p>
 * A {@code Short} FIELD was a number since MOR-084; this class is about the containers. Every other custom-mapped type keeps its wrapper (MOR-125).
 */
@Tag("core")
public class ShortCollectionsTest extends MultiDriverTestBase {
    /** what 6.3.17 wrote for {@code Short.valueOf(7)}, with the line break of the MIME encoder (taken from scripts/compat/accepted-differences.tsv) */
    private static final String BLOB_OF_7 = "rO0ABXNyAA9qYXZhLmxhbmcuU2hvcnRoTTcTNGDaUgIAAVMABXZhbHVleHIAEGphdmEubGFuZy5O" + "\r\n" + "dW1iZXKGrJUdC5TgiwIAAHhwAAc=";
    private static final String REFUSAL = "reading it is switched off";

    @Entity(collectionName = "short_in_containers")
    public static class Holder {
        @Id
        public String id;
        public List<Short> list;
        public Map<String, Short> map;
        public Set<Short> set;
        public short[] arr;
        public Short[] boxedArr;
        public List<List<Short>> nested;
        public Map<String, List<Short>> mapOfLists;
        public Map<String, Object> payload;
        public List<Object> objects;
        public List<Byte> bytes;
        public List<Integer> ints;
    }

    @Entity(collectionName = "short_in_containers_buffered")
    @WriteBuffer(size = 100, timeout = 200)
    public static class BufferedHolder {
        @Id
        public String id;
        public List<Short> list;
        public Map<String, Object> payload;
    }

    @Entity(collectionName = "short_in_containers_encrypted")
    public static class EncryptedHolder {
        @Id
        public String id;
        @Encrypted(provider = AESEncryptionProvider.class, keyName = "key")
        public Short field;
        @Encrypted(provider = AESEncryptionProvider.class, keyName = "key")
        public List<Short> list;
    }

    /** a mapper a user may register instead of the built-in one: it writes a document, so the element keeps the form with class_name */
    public static class DocumentShortMapper implements MorphiumTypeMapper<Short> {
        @Override
        public Object marshall(Short o) {
            return new LinkedHashMap<>(Map.of("s", o.intValue()));
        }

        @Override
        public Short unmarshall(Object d) {
            return d instanceof Map<?, ?> m ? Short.valueOf(((Number) m.get("s")).shortValue()) : Short.valueOf(((Number) d).shortValue());
        }
    }

    /** a mapper a user may register instead of the built-in one that writes a scalar of its own: what it writes only it can read, so the element keeps the wrapper */
    public static class TimesTenShortMapper implements MorphiumTypeMapper<Short> {
        @Override
        public Object marshall(Short o) {
            return o * 10;
        }

        @Override
        public Short unmarshall(Object d) {
            return d == null ? null : Short.valueOf((short) (((Number) d).intValue() / 10));
        }
    }

    // ---- helpers -------------------------------------------------------------------------------------------------------------------------------------------------------------

    private static Morphium prepare(Morphium m) {
        m.dropCollection(Holder.class);
        m.dropCollection(BufferedHolder.class);
        m.dropCollection(EncryptedHolder.class);
        return m;
    }

    private static void rawInsert(Morphium m, Class<?> type, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    /** the document as the driver returns it, without the mapper */
    private static Map<String, Object> raw(Morphium m, Class<?> type, Object id) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setFilter(Doc.of("_id", id));

        try {
            List<Map<String, Object>> found = f.execute();
            assertEquals(1, found.size(), "document " + id);
            return found.get(0);
        } finally {
            f.releaseConnection();
        }
    }

    private static Map<String, Object> doc(Object... keysAndValues) {
        Map<String, Object> d = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            d.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return d;
    }

    private static String stored(Morphium m, String javaField) {
        return m.getARHelper().getMongoFieldName(Holder.class, javaField);
    }

    private static Holder read(Morphium m, String id) {
        Holder h = m.createQueryFor(Holder.class).f("_id").eq(id).get();
        assertNotNull(h, "document " + id + " was not read");
        return h;
    }

    private static Query<Holder> byId(Morphium m, String id) {
        return m.createQueryFor(Holder.class).f("_id").eq(id);
    }

    private static Map<String, Object> blobOf7() {
        return Doc.of("_b64data", BLOB_OF_7);
    }

    private static Map<String, Object> wrapperOf7() {
        return Doc.of("value", 7);
    }

    /** every leaf of the stored value is an int32 */
    private static void assertInt32(Object stored, String where) {
        assertNotNull(stored, where + " is not stored");

        if (stored instanceof List<?> l) {
            assertTrue(!l.isEmpty(), where + " is empty");

            for (Object e : l) {
                assertInt32(e, where + "[]");
            }
        } else if (stored instanceof Map<?, ?> mp && !mp.containsKey("value") && !mp.containsKey("_b64data")) {
            assertTrue(!mp.isEmpty(), where + " is empty");

            for (Map.Entry<?, ?> e : mp.entrySet()) {
                assertInt32(e.getValue(), where + "." + e.getKey());
            }
        } else {
            assertEquals(Integer.class, stored.getClass(), where + " is stored as " + stored);
        }
    }

    private static Holder full(String id) {
        Holder h = new Holder();
        h.id = id;
        h.list = new ArrayList<>(List.of((short) 1, (short) 2));
        h.map = new LinkedHashMap<>(Map.of("a", (short) 3));
        h.set = Set.of((short) 4);
        h.arr = new short[] {5, 6};
        h.boxedArr = new Short[] {7, 8};
        h.nested = List.of(List.of((short) 9), List.of((short) 10, (short) 11));
        h.mapOfLists = Map.of("k", List.of((short) 12));
        h.payload = new LinkedHashMap<>();
        h.payload.put("sh", (short) 7);
        h.payload.put("list", new ArrayList<>(List.of((short) 13)));
        h.payload.put("map", new LinkedHashMap<>(Map.of("inner", (short) 14)));
        h.payload.put("array", new Short[] {15});
        h.objects = new ArrayList<>(List.of((short) 16));
        return h;
    }

    // ---- what is stored ------------------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void collections(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.store(full("h"));
            Holder back = read(m, "h");
            Short first = back.list.get(0);
            assertEquals((short) 1, first);
            Short viaMap = back.map.get("a");
            assertEquals((short) 3, viaMap);
            Short viaSet = back.set.iterator().next();
            assertEquals((short) 4, viaSet);
            assertEquals((short) 6, back.arr[1]);
            assertEquals((short) 8, back.boxedArr[1]);
            Short viaNested = back.nested.get(1).get(1);
            assertEquals((short) 11, viaNested);
            Short viaMapOfLists = back.mapOfLists.get("k").get(0);
            assertEquals((short) 12, viaMapOfLists);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storeWritesAnInt32InEveryPosition(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.store(full("h"));
            Map<String, Object> doc = raw(m, Holder.class, "h");

            for (String field : List.of("list", "map", "set", "arr", "boxedArr", "nested", "mapOfLists", "payload", "objects")) {
                assertInt32(doc.get(stored(m, field)), field);
            }

            assertEquals(List.of(1, 2), doc.get("list"));
            assertEquals(Map.of("a", 3), doc.get("map"));
            assertEquals(List.of(List.of(9), List.of(10, 11)), doc.get("nested"));
            assertEquals(7, ((Map<?, ?>) doc.get("payload")).get("sh"));
            assertEquals(List.of(16), doc.get("objects"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aByteInAContainerIsStoredAsBefore(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Holder h = new Holder();
            h.id = "b";
            h.bytes = new ArrayList<>(List.of((byte) 3));
            h.payload = new LinkedHashMap<>(Map.of("by", (byte) 3));
            m.store(h);
            Map<String, Object> doc = raw(m, Holder.class, "b");
            // a Byte is a type of the wire format in 6.x and in 7.0 and never asked the mapper: an int32, then and now
            assertEquals(List.of(3), doc.get("bytes"));
            assertEquals(Map.of("by", 3), doc.get("payload"));
            assertEquals(List.of((byte) 3), read(m, "b").bytes);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aReplacedMapperThatWritesADocumentKeepsItsForm(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.getMapper().registerCustomMapperFor(Short.class, new DocumentShortMapper());

            try {
                Holder h = new Holder();
                h.id = "r";
                h.list = new ArrayList<>(List.of((short) 7));
                h.payload = new LinkedHashMap<>(Map.of("sh", (short) 7));
                m.store(h);
                byId(m, "r").push("list", (short) 8);
                Map<String, Object> doc = raw(m, Holder.class, "r");
                Map<String, Object> element = Doc.of("s", 7, "class_name", "java.lang.Short");
                assertEquals(new LinkedHashMap<>(element), new LinkedHashMap<>((Map<?, ?>) ((List<?>) doc.get("list")).get(0)));
                assertEquals(Doc.of("s", 8, "class_name", "java.lang.Short"), new LinkedHashMap<>((Map<?, ?>) ((List<?>) doc.get("list")).get(1)));
                assertEquals(new LinkedHashMap<>(element), new LinkedHashMap<>((Map<?, ?>) ((Map<?, ?>) doc.get("payload")).get("sh")));
                assertEquals(List.of((short) 7, (short) 8), read(m, "r").list);
                assertEquals((short) 7, read(m, "r").payload.get("sh"));
            } finally {
                m.getMapper().registerCustomMapperFor(Short.class, new ShortMapper());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aReplacedMapperThatWritesAScalarKeepsTheWrapper(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.getMapper().registerCustomMapperFor(Short.class, new TimesTenShortMapper());

            try {
                Holder h = new Holder();
                h.id = "s";
                h.list = new ArrayList<>(List.of((short) 7));
                h.map = new LinkedHashMap<>(Map.of("a", (short) 7));
                h.boxedArr = new Short[] {7};
                h.payload = new LinkedHashMap<>(Map.of("sh", (short) 7));
                m.store(h);
                byId(m, "s").push("list", (short) 8);
                Map<String, Object> doc = raw(m, Holder.class, "s");
                // only the mapper that wrote the 70 knows that it is a 7: the number is not stored bare, the read goes through the mapper as it did
                assertEquals(List.of(Map.of("value", 70), Map.of("value", 80)), doc.get("list"));
                assertEquals(Map.of("a", Map.of("value", 70)), doc.get("map"));
                assertEquals(List.of(Map.of("value", 70)), doc.get(stored(m, "boxedArr")));
                assertEquals(Map.of("sh", Map.of("value", 70)), doc.get("payload"));
                ObjectMapperImpl mapper = (ObjectMapperImpl) m.getMapper();
                assertEquals(Map.of("value", 70), mapper.marshallIfNecessary((short) 7));
                assertEquals(Map.of("value", Map.of("$gte", 50)), mapper.marshallUpdatePullOperand(new LinkedHashMap<>(Map.of("$gte", (short) 5))));

                Holder back = read(m, "s");
                assertEquals(List.of((short) 7, (short) 8), back.list);
                assertEquals(Map.of("a", (short) 7), back.map);
                assertArrayEquals(new Short[] {7}, back.boxedArr);

                // pull with a condition removes the wrapped element, as for every wrapped type
                byId(m, "s").pull("list", new LinkedHashMap<>(Map.of("$gte", (short) 8)));
                assertEquals(List.of((short) 7), read(m, "s").list);
            } finally {
                m.getMapper().registerCustomMapperFor(Short.class, new ShortMapper());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theUpdateOperatorsWriteAnInt32(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Holder h = new Holder();
            h.id = "u";
            m.store(h);

            byId(m, "u").set("list", new ArrayList<>(List.of((short) 1, (short) 2)));
            byId(m, "u").push("list", (short) 3);
            byId(m, "u").pushAll("list", new ArrayList<>(List.of((short) 4, (short) 5)));
            m.addToSet(byId(m, "u"), "list", (short) 6);
            m.addAllToSet(byId(m, "u"), "list", new ArrayList<>(List.of((short) 6, (short) 7)), false);
            byId(m, "u").set("list.0", (short) 11);
            byId(m, "u").set("map", new LinkedHashMap<>(Map.of("a", (short) 8)));
            byId(m, "u").set("map.b", (short) 9);
            byId(m, "u").set("payload", new LinkedHashMap<>(Map.of("sh", (short) 7, "l", new ArrayList<>(List.of((short) 10)))));
            byId(m, "u").set("payload.other", (short) 12);
            byId(m, "u").set("boxedArr", new Short[] {13});
            byId(m, "u").set("nested", new ArrayList<>(List.of(new ArrayList<>(List.of((short) 14)))));
            byId(m, "u").set(Map.of("objects", new ArrayList<>(List.of((short) 15))));
            Map<String, Object> set = new LinkedHashMap<>();
            set.put("mapOfLists", new LinkedHashMap<>(Map.of("k", new ArrayList<>(List.of((short) 16)))));
            byId(m, "u").findOneAndUpdate(Map.of("$set", set, "$push", new LinkedHashMap<>(Map.of("objects", (short) 17))), false, true);

            Map<String, Object> doc = raw(m, Holder.class, "u");

            for (String field : List.of("list", "map", "payload", "boxedArr", "nested", "objects", "mapOfLists")) {
                assertInt32(doc.get(stored(m, field)), field);
            }

            assertEquals(List.of(11, 2, 3, 4, 5, 6, 7), doc.get("list"), "addToSet compares with the stored form: the 6 is in the list once");
            assertEquals(Map.of("a", 8, "b", 9), doc.get("map"));
            assertEquals(List.of(15, 17), doc.get("objects"));

            Holder back = read(m, "u");
            assertEquals(List.of((short) 11, (short) 2, (short) 3, (short) 4, (short) 5, (short) 6, (short) 7), back.list);
            assertEquals(Map.of("a", (short) 8, "b", (short) 9), back.map);
            assertArrayEquals(new Short[] {13}, back.boxedArr);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBulkRequestWritesAnInt32(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Holder h = new Holder();
            h.id = "bulk";
            m.store(h);

            MorphiumBulkContext<Holder> bulk = m.createBulkRequestContext(Holder.class, true);
            bulk.addSetRequest(byId(m, "bulk"), "list", new ArrayList<>(List.of((short) 1)), false, false);
            bulk.addPushRequest(byId(m, "bulk"), "list", (short) 2, false, false);
            bulk.addSetRequest(byId(m, "bulk"), "payload", new LinkedHashMap<>(Map.of("sh", (short) 7)), false, false);
            bulk.runBulk();

            Map<String, Object> doc = raw(m, Holder.class, "bulk");
            assertEquals(List.of(1, 2), doc.get("list"));
            assertEquals(Map.of("sh", 7), doc.get("payload"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBufferedWriterWritesAnInt32(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            BufferedHolder h = new BufferedHolder();
            h.id = "buf";
            h.list = new ArrayList<>(List.of((short) 1));
            h.payload = new LinkedHashMap<>(Map.of("sh", (short) 7));
            m.store(h);
            m.flush();
            TestUtils.waitForConditionToBecomeTrue(5000, "the buffered store did not arrive", () -> m.createQueryFor(BufferedHolder.class).f("_id").eq("buf").countAll() == 1);
            m.createQueryFor(BufferedHolder.class).f("_id").eq("buf").push("list", (short) 2);
            m.flush();
            TestUtils.waitForConditionToBecomeTrue(5000, "the buffered push did not arrive", () -> ((List<?>) raw(m, BufferedHolder.class, "buf").get("list")).size() == 2);

            Map<String, Object> doc = raw(m, BufferedHolder.class, "buf");
            assertEquals(List.of(1, 2), doc.get("list"));
            assertEquals(Map.of("sh", 7), doc.get("payload"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aValueOfAnAggregationStageIsANumber(Morphium m) {
        try (m) {
            // marshallIfNecessary serves the parameters of $geoNear (AggregatorImpl, InMemAggregator)
            ObjectMapperImpl mapper = (ObjectMapperImpl) m.getMapper();
            assertEquals(7, mapper.marshallIfNecessary((short) 7));
            assertEquals(List.of(7), mapper.marshallIfNecessary(new ArrayList<>(List.of((short) 7))));
            assertEquals(List.of(7), mapper.marshallIfNecessary(new Short[] {7}));
            assertEquals(Map.of("k", 7), mapper.marshallIfNecessary(new LinkedHashMap<>(Map.of("k", (short) 7))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEncryptedFieldKeepsItsContentAndAnEncryptedListHoldsNumbers(Morphium m) throws Exception {
        try (m) {
            byte[] key = "1234567890abcdef".getBytes();
            m.getEncryptionKeyProvider().setEncryptionKey("key", key);
            m.getEncryptionKeyProvider().setDecryptionKey("key", key);
            EncryptedHolder h = new EncryptedHolder();
            h.id = "e";
            h.field = 7;
            h.list = new ArrayList<>(List.of((short) 8, (short) 9));
            Map<String, Object> doc = m.getMapper().serialize(h);
            AESEncryptionProvider aes = new AESEncryptionProvider();
            aes.setDecryptionKey(key);
            // the content of a FIELD is what it was before MOR-173; only the members of a container changed
            assertEquals("{\"value\":7}", new String(aes.decrypt((byte[]) doc.get("field"))).replace(" ", ""));
            assertEquals("[8,9]", new String(aes.decrypt((byte[]) doc.get("list"))).replace(" ", ""));
        }
    }

    // ---- what is read --------------------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theNewFormIsReadTypedAsAShortAndUntypedAsAnInteger(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.store(full("h"));
            Holder back = read(m, "h");
            assertEquals(List.of((short) 1, (short) 2), back.list);
            assertEquals(Map.of("a", (short) 3), back.map);
            assertEquals(Set.of((short) 4), back.set);
            assertArrayEquals(new short[] {5, 6}, back.arr);
            assertArrayEquals(new Short[] {7, 8}, back.boxedArr);
            assertEquals(List.of(List.of((short) 9), List.of((short) 10, (short) 11)), back.nested);
            assertEquals(Map.of("k", List.of((short) 12)), back.mapOfLists);
            // no declared type: BSON has no short, the number comes back as what the database holds
            assertEquals(7, back.payload.get("sh"));
            assertEquals(List.of(13), back.payload.get("list"));
            assertEquals(Map.of("inner", 14), back.payload.get("map"));
            assertEquals(List.of(15), back.payload.get("array"));
            assertEquals(List.of(16), back.objects);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRawInt32IsReadAsAShort(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, doc("_id", "raw", "list", new ArrayList<>(List.of(7, -32768, 32767)), "map", Doc.of("a", 7), "arr", new ArrayList<>(List.of(7)), stored(m, "boxedArr"),
                new ArrayList<>(List.of(7)), "set", new ArrayList<>(List.of(7)), "nested", new ArrayList<>(List.of(new ArrayList<>(List.of(7))))));
            Holder back = read(m, "raw");
            assertEquals(List.of((short) 7, Short.MIN_VALUE, Short.MAX_VALUE), back.list);
            assertEquals(Map.of("a", (short) 7), back.map);
            assertArrayEquals(new short[] {7}, back.arr);
            assertArrayEquals(new Short[] {7}, back.boxedArr);
            assertEquals(Set.of((short) 7), back.set);
            assertEquals(List.of(List.of((short) 7)), back.nested);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNumberThatIsNoShortIsRefusedInAList(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "big", "list", new ArrayList<>(List.of(70000))));
            rawInsert(m, Holder.class, Doc.of("_id", "fraction", "list", new ArrayList<>(List.of(1.5d))));
            rawInsert(m, Holder.class, Doc.of("_id", "whole", "list", new ArrayList<>(List.of(7.0d, 7L))));

            Throwable big = assertThrows(RuntimeException.class, () -> byId(m, "big").get(), "70000 must not wrap around to 4464");
            assertTrue(messages(big).contains("is no short"), messages(big));
            Throwable fraction = assertThrows(RuntimeException.class, () -> byId(m, "fraction").get(), "1.5 must not be cut to 1");
            assertTrue(messages(fraction).contains("is no short"), messages(fraction));
            // as for a field: a whole number of another numeric type is a short
            assertEquals(List.of((short) 7, (short) 7), read(m, "whole").list);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNumberThatIsNoShortIsRefusedInAMapASetAndAnArray(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "map", "map", Doc.of("a", 70000)));
            rawInsert(m, Holder.class, Doc.of("_id", "set", "set", new ArrayList<>(List.of(70000))));
            rawInsert(m, Holder.class, Doc.of("_id", "arr", "arr", new ArrayList<>(List.of(70000))));
            rawInsert(m, Holder.class, Doc.of("_id", "boxedArr", stored(m, "boxedArr"), new ArrayList<>(List.of(1.5d))));
            rawInsert(m, Holder.class, Doc.of("_id", "nested", "nested", new ArrayList<>(List.of(new ArrayList<>(List.of(70000))))));

            for (String id : List.of("map", "set", "arr", "boxedArr", "nested")) {
                Throwable t = assertThrows(RuntimeException.class, () -> byId(m, id).get(), id + ": the number must be refused");
                assertTrue(messages(t).contains("is no short"), id + ": " + messages(t));
            }
        }
    }

    /** a Number that comes out of a document in the container (a blob of another numeric class, an element with class_name) is a Short in the end, or refused */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNumberOutOfADocumentInAContainerOfShortIsAShort(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Map<String, Object> integer = Doc.of("_b64data", JavaSerialization.write(Integer.valueOf(7)));
            Map<String, Object> atomic = Doc.of("class_name", "java.util.concurrent.atomic.AtomicInteger", "value", 7);
            Map<String, Object> tooBig = Doc.of("_b64data", JavaSerialization.write(Integer.valueOf(70000)));

            for (Map<String, Object> element : List.of(integer, atomic)) {
                String id = element == integer ? "integerBlob" : "className";
                rawInsert(m, Holder.class, doc("_id", id, "list", new ArrayList<>(List.of(new LinkedHashMap<>(element))), "map", Doc.of("a", new LinkedHashMap<>(element)),
                    "set", new ArrayList<>(List.of(new LinkedHashMap<>(element))), "arr", new ArrayList<>(List.of(new LinkedHashMap<>(element))),
                    stored(m, "boxedArr"), new ArrayList<>(List.of(new LinkedHashMap<>(element))), "nested", new ArrayList<>(List.of(new ArrayList<>(List.of(new LinkedHashMap<>(element)))))));
            }

            rawInsert(m, Holder.class, Doc.of("_id", "bigList", "list", new ArrayList<>(List.of(tooBig))));
            rawInsert(m, Holder.class, Doc.of("_id", "bigMap", "map", Doc.of("a", tooBig)));
            withSerialization(m, true, () -> {
                for (String id : List.of("integerBlob", "className")) {
                    Holder back = read(m, id);
                    Object first = back.list.get(0);
                    assertEquals(Short.class, first.getClass(), id + ": list");
                    assertEquals(List.of((short) 7), back.list, id);
                    Object value = back.map.get("a");
                    assertEquals(Short.class, value.getClass(), id + ": map");
                    assertEquals(Map.of("a", (short) 7), back.map, id);
                    Object inSet = back.set.iterator().next();
                    assertEquals(Short.class, inSet.getClass(), id + ": set");
                    assertArrayEquals(new short[] {7}, back.arr, id);
                    assertArrayEquals(new Short[] {7}, back.boxedArr, id);
                    Object inner = back.nested.get(0).get(0);
                    assertEquals(Short.class, inner.getClass(), id + ": nested");
                }

                Throwable list = assertThrows(RuntimeException.class, () -> byId(m, "bigList").get());
                assertTrue(messages(list).contains("is no short") && messages(list).contains("[0]"), messages(list));
                Throwable map = assertThrows(RuntimeException.class, () -> byId(m, "bigMap").get());
                assertTrue(messages(map).contains("is no short") && messages(map).contains("['a']"), messages(map));
            });
        }
    }

    /** accepted with MOR-173: the blob of a Short is decoded wherever it stands in a container, so in a container of another numeric type it is converted, not refused */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBlobOfAShortInAContainerOfAnotherNumberIsConverted(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "other", "bytes", new ArrayList<>(List.of(blobOf7())), "ints", new ArrayList<>(List.of(blobOf7()))));
            withSerialization(m, false, () -> {
                Holder back = read(m, "other");
                assertEquals(List.of((byte) 7), back.bytes);
                assertEquals(List.of(7), back.ints);
            });
        }
    }

    private static String messages(Throwable t) {
        StringBuilder b = new StringBuilder();

        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            b.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append(" | ");
        }

        return b.toString();
    }

    private static void insertOldForm(Morphium m, String id, Map<String, Object> element) throws Exception {
        rawInsert(m, Holder.class, doc("_id", id, "list", new ArrayList<>(List.of(new LinkedHashMap<>(element))), "map", Doc.of("a", new LinkedHashMap<>(element)),
            "set", new ArrayList<>(List.of(new LinkedHashMap<>(element))), "arr", new ArrayList<>(List.of(new LinkedHashMap<>(element))),
            stored(m, "boxedArr"), new ArrayList<>(List.of(new LinkedHashMap<>(element))), "nested", new ArrayList<>(List.of(new ArrayList<>(List.of(new LinkedHashMap<>(element))))),
            stored(m, "mapOfLists"), Doc.of("k", new ArrayList<>(List.of(new LinkedHashMap<>(element))))));
    }

    private static void assertAllSeven(Holder back) {
        assertEquals(List.of((short) 7), back.list);
        assertEquals(Map.of("a", (short) 7), back.map);
        assertEquals(Set.of((short) 7), back.set);
        assertArrayEquals(new short[] {7}, back.arr);
        assertArrayEquals(new Short[] {7}, back.boxedArr);
        assertEquals(List.of(List.of((short) 7)), back.nested);
        assertEquals(Map.of("k", List.of((short) 7)), back.mapOfLists);
    }

    private static void withSerialization(Morphium m, boolean enabled, ThrowingRunnable body) throws Exception {
        boolean original = m.getConfig().objectMappingSettings().isObjectSerializationEnabled();
        m.getConfig().objectMappingSettings().setObjectSerializationEnabled(enabled);

        try {
            body.run();
        } finally {
            m.getConfig().objectMappingSettings().setObjectSerializationEnabled(original);
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBlobOf6xIsReadInATypedContainerWithSerializationOff(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            insertOldForm(m, "blob", blobOf7());
            withSerialization(m, false, () -> assertAllSeven(read(m, "blob")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBlobOf6xIsReadInATypedContainerWithSerializationOn(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            insertOldForm(m, "blob", blobOf7());
            withSerialization(m, true, () -> assertAllSeven(read(m, "blob")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBlobOf6xIsReadInAnUntypedContainerWithSerializationOff(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "blob", "payload", Doc.of("sh", blobOf7(), "l", new ArrayList<>(List.of(blobOf7())), "m", Doc.of("inner", blobOf7())),
                "objects", new ArrayList<>(List.of(blobOf7()))));
            withSerialization(m, false, () -> {
                Holder back = read(m, "blob");
                // as 6.x read it: a Short
                assertEquals((short) 7, back.payload.get("sh"));
                assertEquals(List.of((short) 7), back.payload.get("l"));
                assertEquals(Map.of("inner", (short) 7), back.payload.get("m"));
                assertEquals(List.of((short) 7), back.objects);
            });
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBlobOf6xIsReadInAnUntypedContainerWithSerializationOn(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "blob", "payload", Doc.of("sh", blobOf7()), "objects", new ArrayList<>(List.of(blobOf7()))));
            withSerialization(m, true, () -> {
                Holder back = read(m, "blob");
                assertEquals((short) 7, back.payload.get("sh"));
                assertEquals(List.of((short) 7), back.objects);
            });
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theWrapperOfASnapshotIsReadInATypedContainer(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            insertOldForm(m, "wrapper", wrapperOf7());

            for (boolean enabled : new boolean[] {false, true}) {
                withSerialization(m, enabled, () -> assertAllSeven(read(m, "wrapper")));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theWrapperOfASnapshotStaysAMapWithoutADeclaredType(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "wrapper", "payload", Doc.of("sh", wrapperOf7()), "objects", new ArrayList<>(List.of(wrapperOf7()))));

            for (boolean enabled : new boolean[] {false, true}) {
                withSerialization(m, enabled, () -> {
                    Holder back = read(m, "wrapper");
                    // {value: 7} without class_name cannot be told from the data of the application
                    assertEquals(Map.of("value", 7), back.payload.get("sh"));
                    assertEquals(List.of(Map.of("value", 7)), back.objects);
                });
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBlobOfAnotherClassKeepsItsRefusal(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "integer", "payload", Doc.of("x", Doc.of("_b64data", JavaSerialization.write(Integer.valueOf(7))))));
            rawInsert(m, Holder.class, Doc.of("_id", "list", "payload", Doc.of("x", Doc.of("_b64data", JavaSerialization.write(new ArrayList<>(List.of((short) 7)))))));
            rawInsert(m, Holder.class, Doc.of("_id", "typed", "list", new ArrayList<>(List.of(Doc.of("_b64data", JavaSerialization.write(Integer.valueOf(7)))))));
            rawInsert(m, Holder.class, Doc.of("_id", "garbage", "payload", Doc.of("x", Doc.of("_b64data", "bm8gc3RyZWFt"))));
            withSerialization(m, false, () -> {
                for (String id : List.of("integer", "list", "typed", "garbage")) {
                    Throwable t = assertThrows(RuntimeException.class, () -> byId(m, id).get(), id + ": the blob must be refused");
                    assertTrue(messages(t).contains(REFUSAL), id + ": " + messages(t));
                }
            });
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void serializedBlobsTurnsTheBlobIntoAnInt32(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            insertOldForm(m, "blob", blobOf7());
            assertEquals(1, SerializedBlobs.in(m, Holder.class).apply());
            Map<String, Object> doc = raw(m, Holder.class, "blob");

            for (String field : List.of("list", "map", "set", "arr", "boxedArr", "nested", "mapOfLists")) {
                assertInt32(doc.get(stored(m, field)), field);
            }

            assertAllSeven(read(m, "blob"));
            assertEquals(1, m.createQueryFor(Holder.class).f("list").eq((short) 7).countAll());
        }
    }

    // ---- what is found and changed -------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anElementIsFoundByEqAndIn(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.store(full("h"));
            Holder other = new Holder();
            other.id = "other";
            other.list = new ArrayList<>(List.of((short) 99));
            m.store(other);

            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("list").eq((short) 2)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("list").in(List.of((short) 2, (short) 50))));
            assertEquals(List.of("other"), ids(m.createQueryFor(Holder.class).f("list").nin(List.of((short) 2))));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("list").gt((short) 1).f("list").lt((short) 3)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("set").eq((short) 4)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("arr").eq((short) 6)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("boxedArr").eq((short) 8)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("map.a").eq((short) 3)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("payload.sh").eq((short) 7)));
            assertEquals(List.of("h"), ids(m.createQueryFor(Holder.class).f("objects").eq((short) 16)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anElementIsFoundByAnAggregationMatch(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.store(full("h"));
            Holder other = new Holder();
            other.id = "other";
            other.list = new ArrayList<>(List.of((short) 99));
            m.store(other);

            List<Map<String, Object>> found = m.createAggregator(Holder.class, Map.class).match(m.createQueryFor(Holder.class).f("list").eq((short) 2)).aggregateMap();
            assertEquals(1, found.size());
            assertEquals("h", found.get(0).get("_id"));
            assertEquals(1, m.createAggregator(Holder.class, Map.class).match(m.createQueryFor(Holder.class).f("payload.sh").eq((short) 7)).aggregateMap().size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aPushedElementIsFoundAndReadBack(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Holder h = new Holder();
            h.id = "p";
            h.list = new ArrayList<>(List.of((short) 1));
            m.store(h);
            byId(m, "p").push("list", (short) 2);
            m.addToSet(byId(m, "p"), "list", (short) 3);

            assertEquals(List.of((short) 1, (short) 2, (short) 3), read(m, "p").list);
            assertEquals(1, m.createQueryFor(Holder.class).f("list").eq((short) 2).countAll(), "the pushed element");
            assertEquals(1, m.createQueryFor(Holder.class).f("list").eq((short) 3).countAll(), "the element of addToSet");
            assertEquals(1, m.createQueryFor(Holder.class).f("list").in(List.of((short) 1)).countAll(), "the stored element");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void addToSetDoesNotAddWhatIsThere(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Holder h = new Holder();
            h.id = "a";
            h.list = new ArrayList<>(List.of((short) 7));
            m.store(h);
            rawInsert(m, Holder.class, Doc.of("_id", "rawA", "list", new ArrayList<>(List.of(7))));

            m.addToSet(byId(m, "a"), "list", (short) 7);
            m.addToSet(byId(m, "rawA"), "list", (short) 7);

            assertEquals(List.of(7), raw(m, Holder.class, "a").get("list"));
            assertEquals(List.of(7), raw(m, Holder.class, "rawA").get("list"), "a number that another writer stored is the same element");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void pullOfAnElementRemovesTheNumberAndTheWrapperOfASnapshot(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            rawInsert(m, Holder.class, Doc.of("_id", "pull", "list", new ArrayList<>(Arrays.asList(7, wrapperOf7(), 8, Doc.of("value", 8)))));
            byId(m, "pull").pull("list", (short) 7);
            assertEquals(List.of(8, Map.of("value", 8)), raw(m, Holder.class, "pull").get("list"));

            Holder h = new Holder();
            h.id = "stored";
            h.list = new ArrayList<>(List.of((short) 7, (short) 8));
            m.store(h);
            byId(m, "stored").pull("list", (short) 7);
            assertEquals(List.of((short) 8), read(m, "stored").list);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void pullWithAConditionRemovesTheNumbers(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Holder h = new Holder();
            h.id = "stored";
            h.list = new ArrayList<>(List.of((short) 3, (short) 7, (short) 9));
            m.store(h);
            rawInsert(m, Holder.class, Doc.of("_id", "raw", "list", new ArrayList<>(List.of(3, 7, 9))));

            byId(m, "stored").pull("list", new LinkedHashMap<>(Map.of("$gte", (short) 5)));
            byId(m, "raw").pull("list", new LinkedHashMap<>(Map.of("$in", new ArrayList<>(List.of((short) 7, (short) 9)))));

            assertEquals(List.of(3), raw(m, Holder.class, "stored").get("list"));
            assertEquals(List.of(3), raw(m, Holder.class, "raw").get("list"));
        }
    }

    private static List<String> ids(Query<Holder> q) {
        return q.sort("_id").asList().stream().map(h -> h.id).toList();
    }
}
