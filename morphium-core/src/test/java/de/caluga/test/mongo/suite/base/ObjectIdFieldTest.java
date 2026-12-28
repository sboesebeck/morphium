package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** #581: entity fields of the type {@link ObjectId}. */
@Tag("core")
public class ObjectIdFieldTest extends MultiDriverTestBase {

    private static final byte[] KEY = "1234567890abcdef".getBytes();

    @Embedded
    public static class Emb {
        public ObjectId ref;
    }

    @Embedded
    public record Rec(ObjectId ref, List<ObjectId> refs) {
    }

    @Entity(collectionName = "gh581_places")
    @NoCache
    public static class Places {
        @Id
        public ObjectId id;
        public ObjectId oid;
        public List<ObjectId> list;
        public Set<ObjectId> set;
        public Map<String, ObjectId> map;
        public ObjectId[] array;
        public Emb emb;
        public Rec rec;
        public List<List<ObjectId>> nested;
        public Map<String, List<ObjectId>> mapOfLists;
        public List<Object> rawList;
        public Map<String, Object> rawMap;
        public Object any;
    }

    @Entity(collectionName = "gh581_simple")
    @NoCache
    public static class Simple {
        @Id
        public ObjectId id;
        public ObjectId oid;
        public String name;
        public int count;
    }

    @Entity(collectionName = "gh581_buffered")
    @NoCache
    @WriteBuffer(size = 100, timeout = 200)
    public static class Buffered {
        @Id
        public ObjectId id;
        public ObjectId oid;
    }

    @Entity(collectionName = "gh581_cached")
    @Cache
    public static class Cached {
        @Id
        public ObjectId id;
        public String name;
    }

    @Entity(collectionName = "gh581_owner")
    @NoCache
    public static class Owner {
        @Id
        public ObjectId id;
        @Reference
        public Simple eager;
        @Reference(lazyLoading = true)
        public Simple lazy;
        @Reference
        public List<Simple> many;
        @Reference(lazyLoading = true)
        public List<Simple> lazyMany;
    }

    @Entity(collectionName = "gh581_encrypted")
    @NoCache
    public static class Secret {
        @Id
        public String id;
        @Encrypted(provider = AESEncryptionProvider.class, keyName = "key")
        public ObjectId oid;
    }

    private static List<Map<String, Object>> rawFind(Morphium m, Class<?> type, Map<String, Object> filter) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setFilter(filter);

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    private static void rawInsert(Morphium m, Class<?> type, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type))
            .setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static void assertObjectIds(Morphium m, Class<?> type, String... fields) throws Exception {
        for (String field : fields) {
            assertEquals(1, rawFind(m, type, Doc.of(field, Doc.of("$type", "objectId"))).size(), field + " is not stored as an ObjectId");
        }
    }

    private static Places places(ObjectId a, ObjectId b) {
        Places p = new Places();
        p.oid = a;
        p.list = new ArrayList<>(List.of(a, b));
        p.set = new LinkedHashSet<>(List.of(a, b));
        p.map = new LinkedHashMap<>(Map.of("k", a));
        p.array = new ObjectId[] {a, b};
        p.emb = new Emb();
        p.emb.ref = a;
        p.rec = new Rec(a, List.of(b));
        p.nested = new ArrayList<>(List.of(new ArrayList<>(List.of(a, b))));
        p.mapOfLists = new LinkedHashMap<>(Map.of("k", new ArrayList<>(List.of(b))));
        p.rawList = new ArrayList<>(List.of(a));
        p.rawMap = new LinkedHashMap<>(Map.of("k", a));
        p.any = a;
        return p;
    }

    private static void assertPlaces(Places p, ObjectId a, ObjectId b) {
        assertEquals(a, p.oid);
        assertEquals(List.of(a, b), p.list);
        assertEquals(Set.of(a, b), p.set);
        assertEquals(Map.of("k", a), p.map);
        assertArrayEquals(new ObjectId[] {a, b}, p.array);
        assertEquals(a, p.emb.ref);
        assertEquals(new Rec(a, List.of(b)), p.rec);
        assertEquals(List.of(List.of(a, b)), p.nested);
        assertEquals(Map.of("k", List.of(b)), p.mapOfLists);
        // Object, List<Object> and Map<String,Object> are as before: a driver may hand out a MorphiumId
        assertEquals(a.toHexString(), p.rawList.get(0).toString());
        assertEquals(a.toHexString(), p.rawMap.get("k").toString());
        assertEquals(a.toHexString(), p.any.toString());
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyPlaceIsStoredAsObjectIdAndReadBack(Morphium m) throws Exception {
        try (m) {
            ObjectId a = new ObjectId();
            ObjectId b = new ObjectId();
            Places p = places(a, b);
            m.store(p);
            assertNotNull(p.id);

            assertObjectIds(m, Places.class, "_id", "oid", "list", "set", "map.k", "array", "emb.ref", "rec.ref", "rec.refs", "nested.0.0", "map_of_lists.k", "raw_list", "raw_map.k", "any");

            Places back = m.findById(Places.class, p.id);
            assertNotNull(back);
            assertEquals(p.id, back.id);
            assertPlaces(back, a, b);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aDocumentOfAnotherClientIsRead(Morphium m) throws Exception {
        try (m) {
            ObjectId id = new ObjectId();
            ObjectId a = new ObjectId();
            ObjectId b = new ObjectId();
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("_id", id);
            doc.put("oid", a);
            doc.put("list", List.of(a, b));
            doc.put("set", List.of(a, b));
            doc.put("map", Doc.of("k", a));
            doc.put("array", List.of(a, b));
            doc.put("emb", Doc.of("ref", a));
            doc.put("rec", Doc.of("ref", a, "refs", List.of(b)));
            doc.put("nested", List.of(List.of(a, b)));
            doc.put("map_of_lists", Doc.of("k", List.of(b)));
            doc.put("raw_list", List.of(a));
            doc.put("raw_map", Doc.of("k", a));
            doc.put("any", a);
            rawInsert(m, Places.class, doc);

            Places back = m.createQueryFor(Places.class).f("id").eq(id).get();
            assertNotNull(back);
            assertEquals(id, back.id);
            assertPlaces(back, a, b);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theIdIsGeneratedByStoreInsertAndStoreList(Morphium m) throws Exception {
        try (m) {
            Simple s = new Simple();
            s.name = "store";
            m.store(s);
            Simple i = new Simple();
            i.name = "insert";
            m.insert(i);
            Simple l1 = new Simple();
            Simple l2 = new Simple();
            m.storeList(List.of(l1, l2));

            for (Simple x : List.of(s, i, l1, l2)) {
                assertNotNull(x.id);
                Simple back = m.findById(Simple.class, x.id);
                assertNotNull(back);
                assertEquals(x.id, back.id);
            }

            assertEquals(4, rawFind(m, Simple.class, Doc.of("_id", Doc.of("$type", "objectId"))).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBufferedWriterStoresAnObjectId(Morphium m) throws Exception {
        try (m) {
            Buffered b = new Buffered();
            b.oid = new ObjectId();
            m.store(b);

            long deadline = System.currentTimeMillis() + 30_000;

            while (rawFind(m, Buffered.class, Doc.of()).isEmpty() && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }

            assertNotNull(b.id);
            assertObjectIds(m, Buffered.class, "_id", "oid");
            Buffered back = m.findById(Buffered.class, b.id);
            assertEquals(b.id, back.id);
            assertEquals(b.oid, back.oid);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void findUpdateUpsertAndDeleteById(Morphium m) throws Exception {
        try (m) {
            Simple s = new Simple();
            s.id = new ObjectId();
            s.name = "given";
            ObjectId given = s.id;
            m.store(s);
            assertEquals(given, s.id);

            assertEquals(given, m.findById(Simple.class, given).id);
            assertEquals(given, m.findById(Simple.class, new MorphiumId(given.toByteArray())).id);
            List<ObjectId> ids = m.createQueryFor(Simple.class).idList();
            assertEquals(List.of(given), ids);

            ObjectId other = new ObjectId();
            m.createQueryFor(Simple.class).f("id").eq(given).modify().set("oid", other).inc("count", 3).updateOne();
            Simple back = m.findById(Simple.class, given);
            assertEquals(other, back.oid);
            assertEquals(3, back.count);
            assertObjectIds(m, Simple.class, "_id", "oid");

            ObjectId upserted = new ObjectId();
            m.createQueryFor(Simple.class).f("oid").eq(upserted).set(Map.of("name", "upsert"), true, false);
            Simple created = m.createQueryFor(Simple.class).f("name").eq("upsert").get();
            assertNotNull(created.id);
            assertEquals(upserted, created.oid);

            m.delete(back);
            assertNull(m.findById(Simple.class, given));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void elementsCanBeUpdated(Morphium m) throws Exception {
        try (m) {
            ObjectId a = new ObjectId();
            ObjectId b = new ObjectId();
            ObjectId c = new ObjectId();
            Places p = places(a, b);
            m.store(p);

            m.createQueryFor(Places.class).f("id").eq(p.id).modify().push("list", c).addToSet("set", c).set("oid", c).updateOne();
            Places back = m.findById(Places.class, p.id);
            assertEquals(List.of(a, b, c), back.list);
            assertEquals(Set.of(a, b, c), back.set);
            assertEquals(c, back.oid);
            assertObjectIds(m, Places.class, "oid", "list", "set");

            m.createQueryFor(Places.class).f("id").eq(p.id).pull("list", a);
            assertEquals(List.of(b, c), m.findById(Places.class, p.id).list);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCacheFindsAnEntityWithAnObjectId(Morphium m) throws Exception {
        try (m) {
            Cached c = new Cached();
            c.name = "c";
            m.store(c);
            Cached first = m.findById(Cached.class, c.id);
            Cached second = m.findById(Cached.class, c.id);
            assertEquals(c.id, first.id);
            assertEquals(c.id, second.id);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void referencesToAnObjectIdEntity(Morphium m) throws Exception {
        try (m) {
            Simple t = new Simple();
            t.name = "target";
            m.store(t);

            Owner o = new Owner();
            o.eager = t;
            o.lazy = t;
            o.many = new ArrayList<>(List.of(t));
            o.lazyMany = new ArrayList<>(List.of(t));
            m.store(o);
            assertObjectIds(m, Owner.class, "_id", "eager", "lazy", "many.refid", "lazy_many.refid");

            Owner back = m.findById(Owner.class, o.id);
            assertEquals(t.id, back.eager.id);
            assertEquals("target", m.getARHelper().getRealObject(back.lazy).name);
            assertEquals(t.id, m.getARHelper().getId(m.getARHelper().getRealObject(back.lazy)));
            assertEquals(t.id, back.many.get(0).id);
            assertEquals("target", m.getARHelper().getRealObject(back.lazyMany.get(0)).name);

            assertEquals(1, m.createQueryFor(Owner.class).f("eager").eq(t).countAll());
            assertEquals(1, m.createQueryFor(Owner.class).f("eager").eq(t.id).countAll());
            assertEquals(1, m.createQueryFor(Owner.class).f("many").eq(t.id).countAll());
            assertEquals(1, m.createQueryFor(Owner.class).f("many").eq(t).countAll());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void queriesByObjectId(Morphium m) throws Exception {
        try (m) {
            ObjectId a = new ObjectId();
            ObjectId b = new ObjectId();
            m.store(places(a, b));

            assertEquals(1, m.createQueryFor(Places.class).f("oid").eq(a).countAll());
            assertEquals(1, m.createQueryFor(Places.class).f("oid").eq(new MorphiumId(a.toByteArray())).countAll());
            assertEquals(0, m.createQueryFor(Places.class).f("oid").eq(b).countAll());
            assertEquals(1, m.createQueryFor(Places.class).f("oid").in(List.of(a, b)).countAll());
            assertEquals(1, m.createQueryFor(Places.class).f("list").eq(b).countAll());
            assertEquals(1, m.createQueryFor(Places.class).f("list").in(List.of(b)).countAll());
            // distinct has no field type: it returns what the driver decodes (MorphiumId on the wire, the stored object in memory)
            List<?> distinct = m.createQueryFor(Places.class).distinct("oid");
            assertEquals(1, distinct.size());
            assertEquals(a.toHexString(), distinct.get(0).toString());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aHexStringIsNotConverted(Morphium m) throws Exception {
        try (m) {
            ObjectId a = new ObjectId();
            Simple s = new Simple();
            s.oid = a;
            m.store(s);
            // the InMemoryDriver compares ids by their hex form, also before #581: only a server tells the two apart
            if (!isInMemoryBacked(m)) {
                assertEquals(0, m.createQueryFor(Simple.class).f("oid").eq(a.toHexString()).countAll());
            }

            rawInsert(m, Simple.class, Doc.of("_id", new ObjectId(), "name", "stringField", "oid", a.toHexString()));
            Exception e = assertThrows(Exception.class, () -> m.createQueryFor(Simple.class).f("name").eq("stringField").get());
            assertMentions(e, "oid", "ObjectId");

            rawInsert(m, Simple.class, Doc.of("_id", new ObjectId().toHexString(), "name", "stringId"));
            e = assertThrows(Exception.class, () -> m.createQueryFor(Simple.class).f("name").eq("stringId").get());
            assertMentions(e, "_id", "ObjectId");
        }
    }

    private static void assertMentions(Throwable t, String... parts) {
        StringBuilder messages = new StringBuilder();

        for (Throwable c = t; c != null; c = c.getCause()) {
            messages.append(c.getMessage()).append('\n');
        }

        for (String part : parts) {
            assertTrue(messages.toString().contains(part), messages.toString());
        }
    }

    /** writes an ObjectId as the String "oid:hex" */
    private static class PrefixMapper implements MorphiumTypeMapper<ObjectId> {
        @Override
        public Object marshall(ObjectId o) {
            return "oid:" + o.toHexString();
        }

        @Override
        public ObjectId unmarshall(Object d) {
            return new ObjectId(d.toString().substring(4));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theMapperOfTheApplicationWins(Morphium m) throws Exception {
        try (m) {
            m.getMapper().registerCustomMapperFor(ObjectId.class, new PrefixMapper());

            try {
                ObjectId a = new ObjectId();
                ObjectId b = new ObjectId();
                Places p = new Places();
                p.id = new ObjectId();
                p.oid = a;
                p.list = new ArrayList<>(List.of(a));
                p.map = new LinkedHashMap<>(Map.of("k", a));
                p.emb = new Emb();
                p.emb.ref = a;
                m.store(p);

                Map<String, Object> raw = rawFind(m, Places.class, Doc.of()).get(0);
                assertEquals("oid:" + p.id, raw.get("_id"));
                assertEquals("oid:" + a, raw.get("oid"));
                assertEquals(List.of(Map.of("value", "oid:" + a)), raw.get("list"));
                assertEquals(Map.of("k", Map.of("value", "oid:" + a)), raw.get("map"));

                m.createQueryFor(Places.class).f("id").eq(p.id).modify().push("list", b).updateOne();

                Places back = m.findById(Places.class, p.id);
                assertEquals(p.id, back.id);
                assertEquals(a, back.oid);
                assertEquals(List.of(a, b), back.list);
                assertEquals(Map.of("k", a), back.map);
                assertEquals(a, back.emb.ref);
                assertEquals(1, m.createQueryFor(Places.class).f("oid").eq(a).countAll());
            } finally {
                m.getMapper().deregisterCustomMapperFor(ObjectId.class);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEncryptedObjectIdIsReadBack(Morphium m) throws Exception {
        try (m) {
            m.getEncryptionKeyProvider().setEncryptionKey("key", KEY);
            m.getEncryptionKeyProvider().setDecryptionKey("key", KEY);
            Secret s = new Secret();
            s.id = "s";
            s.oid = new ObjectId();
            m.store(s);
            assertEquals(s.oid, m.findById(Secret.class, "s").oid);
        }
    }

    /** what 6.x stored for an ObjectId: the plain Java serialization of the object */
    private static Map<String, Object> blob(Serializable o) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(o);
        }

        return Doc.of("_b64data", new String(Base64.getMimeEncoder().encode(bytes.toByteArray())));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theBlobsOfSixAreRead(Morphium m) throws Exception {
        try (m) {
            for (boolean serialization : new boolean[] {false, true}) {
                m.getConfig().objectMappingSettings().setObjectSerializationEnabled(serialization);
                ObjectId id = new ObjectId();
                ObjectId a = new ObjectId();
                Map<String, Object> doc = new LinkedHashMap<>();
                doc.put("_id", blob(id));
                doc.put("oid", blob(a));
                doc.put("list", List.of(blob(a)));
                doc.put("map", Doc.of("k", blob(a)));
                doc.put("array", List.of(blob(a)));
                doc.put("emb", Doc.of("ref", blob(a)));
                doc.put("rec", Doc.of("ref", blob(a), "refs", List.of(blob(a))));
                rawInsert(m, Places.class, doc);

                List<Places> all = m.createQueryFor(Places.class).asList();
                Places back = all.stream().filter(x -> id.equals(x.id)).findFirst().orElse(null);
                assertNotNull(back, "serialization " + serialization);
                assertEquals(a, back.oid);
                assertEquals(List.of(a), back.list);
                assertEquals(Map.of("k", a), back.map);
                assertArrayEquals(new ObjectId[] {a}, back.array);
                assertEquals(a, back.emb.ref);
                assertEquals(new Rec(a, List.of(a)), back.rec);
                // a blob does not match a query by ObjectId until the next store
                assertEquals(0, m.createQueryFor(Places.class).f("oid").eq(a).countAll());
                m.store(back);
                assertEquals(1, m.createQueryFor(Places.class).f("oid").eq(a).countAll());
                // a blob as _id is not migrated by store(): the _id is part of the filter, so a second document is written
                assertEquals(2, m.createQueryFor(Places.class).countAll());
                m.clearCollection(Places.class);
            }
        }
    }

    public static class NotAnObjectId implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBlobOfAnotherClassIsStillRefused(Morphium m) throws Exception {
        try (m) {
            int n = 0;

            for (Serializable other : new Serializable[] {new NotAnObjectId(), new byte[12], new ArrayList<>(Arrays.asList(new ObjectId())), new Object[] {new ObjectId()}}) {
                for (String field : List.of("oid", "list", "_id")) {
                    Map<String, Object> doc = new LinkedHashMap<>();
                    doc.put("_id", new ObjectId());
                    doc.put(field, field.equals("list") ? List.of(blob(other)) : blob(other));
                    m.clearCollection(Places.class);
                    rawInsert(m, Places.class, doc);
                    assertThrows(Exception.class, () -> m.createQueryFor(Places.class).asList(), other.getClass().getName() + " in " + field);
                    n++;
                }
            }

            assertEquals(12, n);
        }
    }
}
