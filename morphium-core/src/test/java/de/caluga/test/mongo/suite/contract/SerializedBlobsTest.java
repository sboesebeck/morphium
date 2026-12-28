package de.caluga.test.mongo.suite.contract;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.migration.SerializedBlobs;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import de.caluga.test.mongo.suite.base.MultiDriverTestBase;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Documents of Morphium 6 with serialization blobs become documents in the normal format, with the default settings. */
@Tag("core")
public class SerializedBlobsTest extends MultiDriverTestBase {

    /** unmapped in 6.x, {@code @Embedded} for the migration */
    @Embedded
    public static class Price implements Serializable {
        public String currency;
        public int cents;

        public Price() {
        }

        Price(String currency, int cents) {
            this.currency = currency;
            this.cents = cents;
        }
    }

    /** gets a type mapper instead */
    public record Code(String value) implements Serializable {
    }

    public static class Unmapped implements Serializable {
    }

    @Entity(collectionName = "serialized_blobs_owner")
    @NoCache
    public static class Owner {
        @Id
        public String id;
        public String name;
        public Price price;
        public List<Price> priceList;
        public Map<String, Price> priceMap;
        public Code code;
        public List<Code> codeList;
        public Map<String, Code> codeMap;
        public List<Set<String>> tagSets;
    }

    @Embedded
    public static class Link {
        public ObjectId target;
    }

    @Entity(collectionName = "serialized_blobs_ids")
    @NoCache
    public static class Ids {
        @Id
        public String id;
        public ObjectId oid;
        public List<ObjectId> list;
        public Map<String, ObjectId> map;
        public Link link;
        public Price price;
    }

    @Entity(collectionName = "serialized_blobs_by_object_id")
    @NoCache
    public static class ByObjectId {
        @Id
        public ObjectId id;
        public ObjectId ref;
    }

    private static void insertInto(Morphium m, Class<?> type, Map<String, Object> doc) throws Exception {
        var con = m.getDriver().getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setDocuments(List.of(doc)).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static List<Map<String, Object>> find(Morphium m, Class<?> type, Map<String, Object> filter) throws Exception {
        var con = m.getDriver().getPrimaryConnection(null);

        try {
            return new FindCommand(con).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setFilter(filter).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> oldIds(String id, ObjectId o) throws Exception {
        Map<String, Object> doc = new HashMap<>();
        doc.put("_id", id);
        doc.put("oid", blob(o));
        doc.put("list", List.of(blob(o)));
        doc.put("map", new HashMap<>(Map.of("k", blob(o))));
        doc.put("link", new HashMap<>(Map.of("target", blob(o))));
        return doc;
    }

    private static Map<String, Object> blob(Object o) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        new ObjectOutputStream(out).writeObject(o);
        return new HashMap<>(Map.of("_b64data", Base64.getMimeEncoder().encodeToString(out.toByteArray())));
    }

    @SafeVarargs
    private static void insert(Morphium m, Map<String, Object>... docs) throws Exception {
        var con = m.getDriver().getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(Owner.class)).setDocuments(List.of(docs)).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> oldOwner(String id) throws Exception {
        Map<String, Object> doc = new HashMap<>();
        doc.put("_id", id);
        doc.put("name", "n");
        doc.put("price", blob(new Price("EUR", 1)));
        doc.put("price_list", List.of(blob(new Price("EUR", 2)), blob(new Price("USD", 3))));
        doc.put("price_map", new HashMap<>(Map.of("a", blob(new Price("CHF", 4)))));
        doc.put("code", blob(new Code("c1")));
        doc.put("code_list", List.of(blob(new Code("c2"))));
        doc.put("code_map", new HashMap<>(Map.of("a", blob(new Code("c3")))));
        doc.put("tag_sets", List.of(blob(new HashSet<>(Set.of("x", "y")))));
        return doc;
    }

    private static void prepare(Morphium m) throws Exception {
        m.dropCollection(Owner.class);
        m.getMapper().registerCustomMapperFor(Code.class, new MorphiumTypeMapper<Code>() {
            @Override
            public Object marshall(Code o) {
                return o.value();
            }

            @Override
            public Code unmarshall(Object d) {
                return new Code((String) d);
            }
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void migratesFieldsListsAndMaps(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            insert(m, oldOwner("1"));

            assertEquals(Map.of(Price.class.getName(), 4L, Code.class.getName(), 3L, "java.util.HashSet", 1L), SerializedBlobs.in(m, Owner.class).report());
            assertThrows(RuntimeException.class, () -> m.createQueryFor(Owner.class).get(), "a blob of a class that is mapped now must not become an empty object");

            assertEquals(1, SerializedBlobs.in(m, Owner.class).allow(Price.class, Code.class).apply());

            assertFalse(m.createQueryFor(Owner.class).asMapList().toString().contains("_b64data"));
            Owner o = m.createQueryFor(Owner.class).get();
            assertEquals("n", o.name);
            assertEquals(1, o.price.cents);
            assertEquals("USD", o.priceList.get(1).currency);
            assertEquals(4, o.priceMap.get("a").cents);
            assertEquals(new Code("c1"), o.code);
            assertEquals(List.of(new Code("c2")), o.codeList);
            assertEquals(Map.of("a", new Code("c3")), o.codeMap);
            assertEquals(Set.of("x", "y"), new HashSet<>(o.tagSets.get(0)));

            assertEquals(0, SerializedBlobs.in(m, Owner.class).allow(Price.class, Code.class).apply());
            assertTrue(SerializedBlobs.in(m, Owner.class).report().isEmpty());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void convertsObjectIdBlobsWithoutAllow(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Ids.class);
            ObjectId o = new ObjectId();
            insertInto(m, Ids.class, oldIds("1", o));

            assertEquals(Map.of(ObjectId.class.getName(), 4L), SerializedBlobs.in(m, Ids.class).report());
            assertEquals(1, SerializedBlobs.in(m, Ids.class).apply());

            for (String field : List.of("oid", "list", "map.k", "link.target")) {
                assertEquals(1, find(m, Ids.class, Doc.of(field, Doc.of("$type", "objectId"))).size(), field);
            }

            Ids back = m.createQueryFor(Ids.class).f("oid").eq(o).get();
            assertEquals(List.of(o), back.list);
            assertEquals(Map.of("k", o), back.map);
            assertEquals(o, back.link.target);
            assertEquals(0, SerializedBlobs.in(m, Ids.class).apply());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void convertsObjectIdBlobsTogetherWithOtherBlobs(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Ids.class);
            ObjectId o = new ObjectId();
            Map<String, Object> doc = oldIds("1", o);
            doc.put("price", blob(new Price("EUR", 7)));
            insertInto(m, Ids.class, doc);

            assertEquals(1, SerializedBlobs.in(m, Ids.class).allow(Price.class).apply());

            Ids back = m.createQueryFor(Ids.class).get();
            assertEquals(o, back.oid);
            assertEquals(7, back.price.cents);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theObjectIdMapperOfTheApplicationWinsInTheMigration(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Ids.class);
            m.getMapper().registerCustomMapperFor(ObjectId.class, new MorphiumTypeMapper<ObjectId>() {
                @Override
                public Object marshall(ObjectId o) {
                    return "oid:" + o.toHexString();
                }

                @Override
                public ObjectId unmarshall(Object d) {
                    return new ObjectId(d.toString().substring(4));
                }
            });

            try {
                ObjectId o = new ObjectId();
                insertInto(m, Ids.class, oldIds("1", o));

                assertEquals(1, SerializedBlobs.in(m, Ids.class).apply());

                Map<String, Object> raw = find(m, Ids.class, Doc.of()).get(0);
                assertEquals("oid:" + o, raw.get("oid"));
                assertEquals(List.of(Map.of("value", "oid:" + o)), raw.get("list"));
                assertEquals(Map.of("k", Map.of("value", "oid:" + o)), raw.get("map"));
                assertEquals(Map.of("target", "oid:" + o), raw.get("link"));
                Ids back = m.createQueryFor(Ids.class).get();
                assertEquals(o, back.oid);
                assertEquals(List.of(o), back.list);
                assertEquals(Map.of("k", o), back.map);
                assertEquals(o, back.link.target);
            } finally {
                m.getMapper().deregisterCustomMapperFor(ObjectId.class);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anObjectIdBlobAsIdIsRefused(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(ByObjectId.class);
            Map<String, Object> doc = new HashMap<>();
            doc.put("_id", blob(new ObjectId()));
            doc.put("ref", blob(new ObjectId()));
            insertInto(m, ByObjectId.class, doc);

            IllegalStateException e = assertThrows(IllegalStateException.class, () -> SerializedBlobs.in(m, ByObjectId.class).apply());
            assertTrue(e.getMessage().contains("is a serialization blob and cannot be changed. Nothing was written."), e.getMessage());
            assertEquals(Map.of(ObjectId.class.getName(), 2L), SerializedBlobs.in(m, ByObjectId.class).report());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aBlobOfAnotherClassInAnObjectIdFieldIsRefused(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Ids.class);
            insertInto(m, Ids.class, oldIds("1", new ObjectId()));
            insertInto(m, Ids.class, new HashMap<>(Map.of("_id", "2", "oid", blob(new Unmapped()))));

            IllegalStateException e = assertThrows(IllegalStateException.class, () -> SerializedBlobs.in(m, Ids.class).allow(ObjectId.class).apply());
            assertTrue(e.getMessage().contains("document 2") && e.getMessage().contains(Unmapped.class.getName()), e.getMessage());
            assertEquals(5L, SerializedBlobs.in(m, Ids.class).report().values().stream().mapToLong(Long::longValue).sum());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void writesNothingIfOneBlobFails(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            insert(m, oldOwner("1"), new HashMap<>(Map.of("_id", "2", "price", blob(new Unmapped()))));

            IllegalStateException notAllowed = assertThrows(IllegalStateException.class, () -> SerializedBlobs.in(m, Owner.class).allow(Price.class, Code.class).apply());
            assertTrue(notAllowed.getMessage().contains("document 2") && notAllowed.getMessage().contains(Unmapped.class.getName()), notAllowed.getMessage());
            // allowed, but still without a mapping
            assertThrows(IllegalStateException.class, () -> SerializedBlobs.in(m, Owner.class).allow(Price.class, Code.class, Unmapped.class).apply());

            assertEquals(9L, SerializedBlobs.in(m, Owner.class).report().values().stream().mapToLong(Long::longValue).sum());
        }
    }
}
