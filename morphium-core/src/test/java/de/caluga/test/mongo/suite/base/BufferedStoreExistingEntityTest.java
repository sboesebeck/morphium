package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.IgnoreNullFromDB;
import de.caluga.morphium.annotations.ReadOnly;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.writer.MorphiumWriter;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-177: the buffered store of an entity that is not new sends what the direct writer sends, {@code {$set: mapper.serialize(o)}} with upsert, and no longer a {@code $set}
 * that is put together field by field.
 * <p>
 * Both writers are called directly and write into a collection of their own: with {@code morphium.store()} the InMemoryDriver would never reach the buffered writer
 * ({@code Morphium.getWriterForClass}) and the comparison would be the direct writer with itself. The write buffer of the entities here is flushed by the test only (the timeout
 * is far away), so nothing depends on the housekeeping thread.
 * <p>
 * Not covered here: {@code @Version} (such an entity is handed to the direct writer), the auto values ({@code @LastChange}, {@code @CreationTime}, {@code @AutoSequence})
 * and the cache clear. {@code BufferedVersionAndAutoValuesTest} has them (MOR-184). None of the entities here has such a field and all of them are {@code @NoCache}.
 */
@Tag("core")
public class BufferedStoreExistingEntityTest extends MultiDriverTestBase {
    private static final String BUFFERED = "mor177_buffered";
    private static final String DIRECT = "mor177_direct";
    private static final byte[] KEY = "1234567890abcdef".getBytes();

    public enum Kind {
        FIRST, SECOND, THIRD
    }

    @Embedded
    public static class Part {
        public String label;
        public int amount;

        public Part() {
        }

        public Part(String label, int amount) {
            this.label = label;
            this.amount = amount;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Part p && Objects.equals(label, p.label) && amount == p.amount;
        }

        @Override
        public int hashCode() {
            return Objects.hash(label, amount);
        }
    }

    @Entity(collectionName = "mor177_target")
    @NoCache
    public static class Target {
        @Id
        public String id;
        public String name;

        public Target() {
        }

        public Target(String id, String name) {
            this.id = id;
            this.name = name;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Target t && Objects.equals(id, t.id) && Objects.equals(name, t.name);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, name);
        }
    }

    @Entity(collectionName = "mor177_wide")
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class Wide {
        @Id
        public MorphiumId id;
        public String str;
        public int prim;
        public Integer boxed;
        public long lng;
        public boolean flag;
        public double dbl;
        public Date date;
        public MorphiumId mid;
        public Kind kind;
        public Map<String, Object> objMap;
        public Map<String, String> strMap;
        public List<String> strList;
        public List<Short> shortList;
        public List<MorphiumId> idList;
        public List<Kind> enumList;
        public Set<Integer> intSet;
        public String[] strArr;
        public int[] intArr;
        public Instant instant;
        public LocalDate localDate;
        public BigDecimal decimal;
        public Part part;
        public List<Part> partList;
        @Reference
        public Target ref;
        @Reference
        public List<Target> refList;
        @Encrypted(provider = AESEncryptionProvider.class, keyName = "key")
        public String secret;
        @ReadOnly
        public String readOnly;
        @IgnoreNullFromDB
        public String ignoreNull;
        public String nullField;
    }

    /** scalar fields only: the old code could write this one, so its tests show what it wrote and not only that it threw */
    @Entity(collectionName = "mor177_plain")
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class Plain {
        @Id
        public MorphiumId id;
        public String name;
        public Integer count;
        @ReadOnly
        public String readOnly;
        @IgnoreNullFromDB
        public String ignoreNull;
        @Encrypted(provider = AESEncryptionProvider.class, keyName = "key")
        public String secret;
    }

    /** a String id: the buffered writer decides "new or not" by the id alone, as for every id type (MOR-185) */
    @Entity(collectionName = "mor177_string_id")
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class StringId {
        @Id
        public String id;
        public String name;
        public Map<String, Object> payload;
        public List<Short> shorts;
    }

    @Entity(collectionName = "mor177_list_default")
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class Item {
        @Id
        public MorphiumId id;
        public String name;
        public int number;

        public Item() {
        }

        public Item(MorphiumId id, String name, int number) {
            this.id = id;
            this.name = name;
            this.number = number;
        }
    }

    @Entity(collectionName = "mor177_old_id_list")
    @NoCache
    public static class IdListHolder {
        @Id
        public String id;
        public List<MorphiumId> idList;
    }

    // ---- helpers -------------------------------------------------------------------------------------------------------------------------------------------------------------

    /** counts the outcome of one buffered write */
    private static class Outcome<T> implements AsyncOperationCallback<T> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        volatile Throwable error;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded.incrementAndGet();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            failed.incrementAndGet();
            this.error = t;
        }

        String failure() {
            StringBuilder b = new StringBuilder();

            for (Throwable c = error; c != null; c = c.getCause() == c ? null : c.getCause()) {
                b.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append(" | ");
            }

            return b.toString();
        }
    }

    private static Morphium prepare(Morphium m) throws Exception {
        m.getEncryptionKeyProvider().setEncryptionKey("key", KEY);
        m.getEncryptionKeyProvider().setDecryptionKey("key", KEY);

        for (String coll : List.of(BUFFERED, DIRECT, "mor177_target", "mor177_wide", "mor177_plain", "mor177_string_id", "mor177_string_id_direct", "mor177_list_default", "mor177_list_explicit",
                                   "mor177_old_id_list")) {
            DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

            try {
                drop.execute();
            } catch (Exception e) {
                // the collection is not there
            } finally {
                drop.releaseConnection();
            }
        }

        return m;
    }

    private static BufferedMorphiumWriterImpl buffered(Morphium m) {
        return (BufferedMorphiumWriterImpl) m.getConfig().writerSettings().getBufferedWriter();
    }

    private static MorphiumWriter direct(Morphium m) {
        return m.getConfig().writerSettings().getWriter();
    }

    /** stores through the buffered writer and flushes; the answer is null if the write arrived and what went wrong otherwise */
    private static <T> String storeBuffered(Morphium m, T entity, String collection) {
        Outcome<T> outcome = new Outcome<>();
        buffered(m).store(entity, collection, outcome);
        buffered(m).flush();
        buffered(m).getUnresolvedWrites().forEach(buffered(m)::discardUnresolvedWrite);

        if (outcome.failed.get() > 0) {
            return "the buffered write did not arrive: " + outcome.failure();
        }

        return outcome.succeeded.get() == 1 ? null : "the buffered write reported success " + outcome.succeeded.get() + " times";
    }

    /** without a callback the direct writer writes before it returns */
    private static <T> void storeDirect(Morphium m, T entity, String collection) {
        direct(m).store(entity, collection, null);
    }

    /**
     * The hex texts of a stored list of BSON ObjectIds. The drivers answer an ObjectId as a MorphiumId or as an ObjectId; anything else (the document
     * {@code {"morphium id": ...}} of the old code, a String) is no ObjectId and fails here.
     */
    private static List<String> objectIds(Object stored) {
        List<String> ret = new ArrayList<>();

        for (Object o : (List<?>) stored) {
            assertTrue(o instanceof MorphiumId || o instanceof ObjectId, "stored as " + describe(o) + ", not as an ObjectId");
            ret.add(o.toString());
        }

        return ret;
    }

    private static List<Map<String, Object>> rawAll(Morphium m, String collection, Map<String, Object> filter) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setFilter(filter);

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    private static Map<String, Object> raw(Morphium m, String collection, Object id) throws Exception {
        List<Map<String, Object>> found = rawAll(m, collection, Doc.of("_id", id instanceof MorphiumId mid ? new ObjectId(mid.toString()) : id));
        assertEquals(1, found.size(), "document " + id + " in " + collection);
        return found.get(0);
    }

    private static void rawInsert(Morphium m, String collection, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static void rawSet(Morphium m, String collection, Object id, Map<String, Object> values) throws Exception {
        UpdateMongoCommand up = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection);
        up.addUpdate(Doc.of("q", Doc.of("_id", id instanceof MorphiumId mid ? new ObjectId(mid.toString()) : id), "u", Doc.of("$set", values), "upsert", false, "multi", false));

        try {
            up.execute();
        } finally {
            up.releaseConnection();
        }
    }

    private static String key(Morphium m, Class<?> type, String field) {
        return m.getARHelper().getMongoFieldName(type, field);
    }

    /** a stored value in a form that can be compared and printed: binary as text, everything else as it is */
    private static Object comparable(Object v) {
        if (v instanceof byte[] b) {
            return "binary " + Arrays.toString(b);
        }

        if (v instanceof Map<?, ?> map) {
            Map<String, Object> ret = new LinkedHashMap<>();

            for (String k : new TreeSet<>(map.keySet().stream().map(String::valueOf).toList())) {
                ret.put(k, comparable(map.get(k)));
            }

            return ret;
        }

        if (v instanceof List<?> list) {
            return list.stream().map(BufferedStoreExistingEntityTest::comparable).toList();
        }

        return v;
    }

    private static String describe(Object v) {
        return v == null ? "null" : comparable(v) + " (" + v.getClass().getSimpleName() + ")";
    }

    /** null if the value is the encrypted form of the plaintext, what is wrong with it otherwise */
    private static String encryptedProblem(Object stored, String plaintext) {
        if (!(stored instanceof byte[] bytes)) {
            return "not binary but " + describe(stored);
        }

        AESEncryptionProvider aes = new AESEncryptionProvider();
        aes.setDecryptionKey(KEY);
        String decrypted = new String(aes.decrypt(bytes));
        return plaintext.equals(decrypted) ? null : "decrypts to '" + decrypted + "', not to '" + plaintext + "'";
    }

    /** the differences of two stored documents, key by key and without _id; the given keys hold encrypted values and are compared by what they decrypt to */
    private static List<String> differences(Map<String, Object> bufferedDoc, Map<String, Object> directDoc, Map<String, String> encrypted) {
        List<String> ret = new ArrayList<>();
        Set<String> keys = new TreeSet<>(bufferedDoc.keySet());
        keys.addAll(directDoc.keySet());
        keys.remove("_id");

        for (String k : keys) {
            if (bufferedDoc.containsKey(k) != directDoc.containsKey(k)) {
                ret.add(k + ": " + (bufferedDoc.containsKey(k) ? "only the buffered writer stored it: " + describe(bufferedDoc.get(k)) : "only the direct writer stored it: " + describe(directDoc.get(k))));
            } else if (encrypted.containsKey(k)) {
                String b = encryptedProblem(bufferedDoc.get(k), encrypted.get(k));
                String d = encryptedProblem(directDoc.get(k), encrypted.get(k));

                if (b != null || d != null) {
                    ret.add(k + ": buffered " + (b == null ? "encrypted" : b) + ", direct " + (d == null ? "encrypted" : d));
                }
            } else if (!Objects.equals(comparable(bufferedDoc.get(k)), comparable(directDoc.get(k))) || !sameType(bufferedDoc.get(k), directDoc.get(k))) {
                ret.add(k + ": buffered " + describe(bufferedDoc.get(k)) + ", direct " + describe(directDoc.get(k)));
            }
        }

        return ret;
    }

    private static boolean sameType(Object a, Object b) {
        if (a == null || b == null) {
            return a == b;
        }

        // the drivers answer a document and a list with classes of their own; what counts is that both are a document or both are a list
        if (a instanceof Map && b instanceof Map || a instanceof List && b instanceof List) {
            return true;
        }

        return a.getClass().equals(b.getClass());
    }

    private static Wide full(MorphiumId id) {
        Wide w = new Wide();
        w.id = id;
        w.str = "text";
        w.prim = 1;
        w.boxed = 2;
        w.lng = 3L;
        w.flag = true;
        w.dbl = 4.5;
        w.date = new Date(1700000000000L);
        w.mid = new MorphiumId("64b7f0f0a1b2c3d4e5f60001");
        w.kind = Kind.FIRST;
        w.objMap = new LinkedHashMap<>();
        w.objMap.put("s", "v");
        w.objMap.put("n", 7);
        w.objMap.put("sh", (short) 8);
        w.objMap.put("nested", new LinkedHashMap<>(Map.of("k", "v")));
        w.strMap = new LinkedHashMap<>(Map.of("a", "b"));
        w.strList = new ArrayList<>(List.of("x", "y"));
        w.shortList = new ArrayList<>(List.of((short) 1, (short) 2));
        w.idList = new ArrayList<>(List.of(new MorphiumId("64b7f0f0a1b2c3d4e5f60002"), new MorphiumId("64b7f0f0a1b2c3d4e5f60003")));
        w.enumList = new ArrayList<>(List.of(Kind.FIRST, Kind.SECOND));
        w.intSet = new LinkedHashSet<>(List.of(5, 6));
        w.strArr = new String[] {"p", "q"};
        w.intArr = new int[] {9, 10};
        w.instant = Instant.ofEpochMilli(1700000001000L);
        w.localDate = LocalDate.of(2026, 12, 24);
        w.decimal = new BigDecimal("12.50");
        w.part = new Part("one", 1);
        w.partList = new ArrayList<>(List.of(new Part("two", 2), new Part("three", 3)));
        w.ref = new Target("t1", "first target");
        w.refList = new ArrayList<>(List.of(new Target("t2", "second target"), new Target("t3", "third target")));
        w.secret = "top secret";
        w.readOnly = "set by the application";
        w.ignoreNull = "kept";
        w.nullField = null;
        return w;
    }

    /** every field gets another value; nullField stays null and ignoreNull becomes null */
    private static Wide changed(MorphiumId id) {
        Wide w = new Wide();
        w.id = id;
        w.str = "other text";
        w.prim = 11;
        w.boxed = 12;
        w.lng = 13L;
        w.flag = false;
        w.dbl = 14.5;
        w.date = new Date(1710000000000L);
        w.mid = new MorphiumId("64b7f0f0a1b2c3d4e5f60011");
        w.kind = Kind.THIRD;
        w.objMap = new LinkedHashMap<>();
        w.objMap.put("s", "w");
        w.objMap.put("sh", (short) 18);
        w.objMap.put("list", new ArrayList<>(List.of(1, "two")));
        w.strMap = new LinkedHashMap<>(Map.of("c", "d"));
        w.strList = new ArrayList<>(List.of("z"));
        w.shortList = new ArrayList<>(List.of((short) 3, (short) 4, (short) 5));
        w.idList = new ArrayList<>(List.of(new MorphiumId("64b7f0f0a1b2c3d4e5f60012")));
        w.enumList = new ArrayList<>(List.of(Kind.THIRD));
        w.intSet = new LinkedHashSet<>(List.of(15, 16, 17));
        w.strArr = new String[] {"r"};
        w.intArr = new int[] {19, 20, 21};
        w.instant = Instant.ofEpochMilli(1710000001000L);
        w.localDate = LocalDate.of(2027, 1, 2);
        w.decimal = new BigDecimal("99.25");
        w.part = new Part("eleven", 11);
        w.partList = new ArrayList<>(List.of(new Part("twelve", 12)));
        w.ref = new Target("t2", "second target");
        w.refList = new ArrayList<>(List.of(new Target("t1", "first target")));
        w.secret = "another secret";
        w.readOnly = "changed by the application";
        w.ignoreNull = null;
        w.nullField = null;
        return w;
    }

    private static void storeTargets(Morphium m) {
        for (Target t : List.of(new Target("t1", "first target"), new Target("t2", "second target"), new Target("t3", "third target"))) {
            storeDirect(m, t, null);
        }
    }

    private static List<Field> fieldsOf(Class<?> type) {
        return Arrays.stream(type.getDeclaredFields()).filter(f -> !Modifier.isStatic(f.getModifiers()) && !f.isSynthetic()).toList();
    }

    private static Map<String, String> encryptedKeys(Morphium m, Class<?> type, Object entity) throws Exception {
        Map<String, String> ret = new LinkedHashMap<>();

        for (Field f : fieldsOf(type)) {
            if (f.isAnnotationPresent(Encrypted.class) && f.get(entity) != null) {
                ret.put(key(m, type, f.getName()), (String) f.get(entity));
            }
        }

        return ret;
    }

    private static boolean sameValue(Object a, Object b) {
        if (a instanceof BigDecimal x && b instanceof BigDecimal y) {
            return x.compareTo(y) == 0;
        }

        return Objects.deepEquals(a, b);
    }

    // ---- 1. parity with the direct writer -------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anExistingEntityIsStoredAsTheDirectWriterStoresIt(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            storeTargets(m);
            MorphiumId id = new MorphiumId();
            assertNull(storeBuffered(m, full(id), BUFFERED), "first buffered store");
            storeDirect(m, full(id), DIRECT);
            Wide second = changed(id);
            assertNull(storeBuffered(m, second, BUFFERED), "second buffered store");
            storeDirect(m, changed(id), DIRECT);

            List<String> differences = differences(raw(m, BUFFERED, id), raw(m, DIRECT, id), encryptedKeys(m, Wide.class, second));
            assertTrue(differences.isEmpty(), "the buffered writer stored something else than the direct writer:\n" + String.join("\n", differences));
            // the comparison is worth something only if the direct side is what a store has always written
            Map<String, Object> doc = raw(m, BUFFERED, id);
            assertEquals(List.of("64b7f0f0a1b2c3d4e5f60012"), objectIds(doc.get(key(m, Wide.class, "idList"))));
            assertEquals(List.of(3, 4, 5), doc.get(key(m, Wide.class, "shortList")));
            assertEquals("w", ((Map<?, ?>) doc.get(key(m, Wide.class, "objMap"))).get("s"));
            assertEquals(new Date(1710000000000L), doc.get(key(m, Wide.class, "date")));
            assertEquals("t2", doc.get(key(m, Wide.class, "ref")));
        }
    }

    /**
     * The same comparison for one field at a time, so that a difference in one field is not hidden by a write that failed because of another one. Every entity has just the id and
     * the field under test; the other fields are compared in {@link #anExistingEntityIsStoredAsTheDirectWriterStoresIt}.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyFieldOnItsOwnIsStoredAsTheDirectWriterStoresIt(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            storeTargets(m);
            List<String> problems = new ArrayList<>();

            for (Field f : fieldsOf(Wide.class)) {
                if (f.isAnnotationPresent(Id.class)) {
                    continue;
                }

                MorphiumId id = new MorphiumId();
                String k = key(m, Wide.class, f.getName());
                String failure = null;
                Wide last = null;

                for (Wide template : List.of(full(id), changed(id))) {
                    Wide b = new Wide();
                    b.id = id;
                    f.set(b, f.get(template));
                    Wide d = new Wide();
                    d.id = id;
                    f.set(d, f.get(template));
                    last = b;
                    String outcome = storeBuffered(m, b, BUFFERED);
                    failure = failure == null ? outcome : failure;
                    storeDirect(m, d, DIRECT);
                }

                if (failure != null) {
                    problems.add(f.getName() + ": " + failure);
                    continue;
                }

                Map<String, Object> bufferedDoc = raw(m, BUFFERED, id);
                Map<String, Object> directDoc = raw(m, DIRECT, id);
                bufferedDoc.keySet().removeIf(other -> !other.equals(k));
                directDoc.keySet().removeIf(other -> !other.equals(k));
                differences(bufferedDoc, directDoc, encryptedKeys(m, Wide.class, last)).forEach(diff -> problems.add(f.getName() + " -> " + diff));
            }

            assertTrue(problems.isEmpty(), problems.size() + " fields are not stored as the direct writer stores them:\n" + String.join("\n", problems));
        }
    }

    // ---- 2. null, @ReadOnly, a key the class does not know --------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aFieldThatBecameNullIsStoredAsTheDirectWriterStoresIt(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            MorphiumId id = new MorphiumId();

            for (boolean bufferedSide : List.of(true, false)) {
                Plain p = new Plain();
                p.id = id;
                p.name = "name";
                p.count = 1;
                p.ignoreNull = "kept";

                if (bufferedSide) {
                    assertNull(storeBuffered(m, p, BUFFERED));
                } else {
                    storeDirect(m, p, DIRECT);
                }

                p.name = null;
                p.count = null;
                p.ignoreNull = null;

                if (bufferedSide) {
                    assertNull(storeBuffered(m, p, BUFFERED));
                } else {
                    storeDirect(m, p, DIRECT);
                }
            }

            Map<String, Object> bufferedDoc = raw(m, BUFFERED, id);
            Map<String, Object> directDoc = raw(m, DIRECT, id);
            List<String> differences = differences(bufferedDoc, directDoc, Map.of());
            assertTrue(differences.isEmpty(), "a field that became null:\n" + String.join("\n", differences));
            // what "the same as the direct writer" means: a BSON null, and the stored value of an @IgnoreNullFromDB field stays
            assertTrue(bufferedDoc.containsKey("name"));
            assertNull(bufferedDoc.get("name"));
            assertNull(bufferedDoc.get("count"));
            assertEquals("kept", bufferedDoc.get(key(m, Plain.class, "ignoreNull")));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aReadOnlyFieldAndAKeyTheClassDoesNotKnowKeepTheirStoredValue(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            MorphiumId id = new MorphiumId();
            String readOnlyKey = key(m, Plain.class, "readOnly");

            for (boolean bufferedSide : List.of(true, false)) {
                String coll = bufferedSide ? BUFFERED : DIRECT;
                Plain p = new Plain();
                p.id = id;
                p.name = "name";
                p.readOnly = "from the application";

                if (bufferedSide) {
                    assertNull(storeBuffered(m, p, coll));
                } else {
                    storeDirect(m, p, coll);
                }

                rawSet(m, coll, id, Doc.of(readOnlyKey, "from the database", "legacy_key", "kept"));
                p.name = "other name";

                if (bufferedSide) {
                    assertNull(storeBuffered(m, p, coll));
                } else {
                    storeDirect(m, p, coll);
                }
            }

            Map<String, Object> bufferedDoc = raw(m, BUFFERED, id);
            Map<String, Object> directDoc = raw(m, DIRECT, id);
            List<String> differences = differences(bufferedDoc, directDoc, Map.of());
            assertTrue(differences.isEmpty(), "the store is a $set of the mapped fields, no replacement:\n" + String.join("\n", differences));
            assertEquals("other name", bufferedDoc.get("name"));
            assertEquals("from the database", bufferedDoc.get(readOnlyKey));
            assertEquals("kept", bufferedDoc.get("legacy_key"));
        }
    }

    // ---- 3. an id that is no MorphiumId ---------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEntityWithAStringIdIsInsertedOnceAndUpdatedAfterwards(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            String bufferedColl = m.getMapper().getCollectionName(StringId.class);
            String directColl = "mor177_string_id_direct";

            for (boolean bufferedSide : List.of(true, false)) {
                StringId s = new StringId();
                s.id = "s1";
                s.name = "first";
                s.payload = new LinkedHashMap<>(Map.of("k", "v"));
                s.shorts = new ArrayList<>(List.of((short) 1));

                if (bufferedSide) {
                    assertNull(storeBuffered(m, s, bufferedColl), "the first store inserts");
                } else {
                    storeDirect(m, s, directColl);
                }

                s.name = "second";
                s.payload = new LinkedHashMap<>(Map.of("k", "w", "sh", (short) 7));
                s.shorts = new ArrayList<>(List.of((short) 2, (short) 3));

                if (bufferedSide) {
                    assertNull(storeBuffered(m, s, bufferedColl), "the second store updates");
                } else {
                    storeDirect(m, s, directColl);
                }
            }

            assertEquals(1, rawAll(m, bufferedColl, Doc.of()).size());
            assertEquals(1, rawAll(m, directColl, Doc.of()).size());
            Map<String, Object> bufferedDoc = raw(m, bufferedColl, "s1");
            List<String> differences = differences(bufferedDoc, raw(m, directColl, "s1"), Map.of());
            assertTrue(differences.isEmpty(), "an entity with a String id:\n" + String.join("\n", differences));
            assertEquals("second", bufferedDoc.get("name"));
            assertEquals(List.of(2, 3), bufferedDoc.get("shorts"));
            assertEquals(Map.of("k", "w", "sh", 7), bufferedDoc.get("payload"));
            // MOR-177, third criterion: a Map and a List<Short> of an existing @WriteBuffer entity are read back
            StringId back = m.createQueryFor(StringId.class).f("_id").eq("s1").get();
            assertEquals("second", back.name);
            assertEquals(Map.of("k", "w", "sh", 7), back.payload);
            assertEquals(List.of((short) 2, (short) 3), back.shorts);
            Short element = back.shorts.get(0);
            assertEquals((short) 2, element);
        }
    }

    // ---- 4. read back ---------------------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whatTheBufferedWriterStoredIsReadBackAsTheEntity(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            storeTargets(m);
            MorphiumId id = new MorphiumId();
            assertNull(storeBuffered(m, full(id), BUFFERED), "first buffered store");
            Wide stored = changed(id);
            assertNull(storeBuffered(m, stored, BUFFERED), "second buffered store");
            storeDirect(m, full(id), DIRECT);
            storeDirect(m, changed(id), DIRECT);

            Wide back = m.createQueryFor(Wide.class).setCollectionName(BUFFERED).f("_id").eq(id).get();
            Wide viaDirect = m.createQueryFor(Wide.class).setCollectionName(DIRECT).f("_id").eq(id).get();
            assertNotNull(back, "the entity the buffered writer stored");
            assertNotNull(viaDirect, "the entity the direct writer stored");
            List<String> problems = new ArrayList<>();

            for (Field f : fieldsOf(Wide.class)) {
                Object expected = f.get(stored);

                if (f.isAnnotationPresent(ReadOnly.class)) {
                    // never written by a store, so there is nothing to read
                    expected = null;
                } else if (f.getName().equals("ignoreNull")) {
                    // null is not written for @IgnoreNullFromDB: the value of the first store is still there
                    expected = "kept";
                } else if (f.getName().equals("objMap")) {
                    // BSON has no short: without a declared type the int32 is read as an Integer (MOR-173)
                    Map<String, Object> asRead = new LinkedHashMap<>(stored.objMap);
                    asRead.put("sh", 18);
                    expected = asRead;
                }

                if (!sameValue(f.get(back), f.get(viaDirect))) {
                    problems.add(f.getName() + ": read " + describe(f.get(back)) + " from the buffered side and " + describe(f.get(viaDirect)) + " from the direct side");
                } else if (!sameValue(expected, f.get(back))) {
                    problems.add(f.getName() + ": stored " + describe(expected) + ", read " + describe(f.get(back)));
                }
            }

            assertTrue(problems.isEmpty(), "read back through the mapper:\n" + String.join("\n", problems));
        }
    }

    // ---- 5. store(List) -------------------------------------------------------------------------------------------------------------------------------------------------------

    /** counts every pre and post store per entity, whichever form of the listener is called */
    private static class StoreCounter extends MorphiumStorageAdapter<Object> {
        final Map<Object, List<String>> calls = Collections.synchronizedMap(new IdentityHashMap<>());

        private void note(Object o, String what) {
            if (o instanceof Item || o instanceof Plain || o instanceof StringId) {
                calls.computeIfAbsent(o, k -> Collections.synchronizedList(new ArrayList<>())).add(what);
            }
        }

        @Override
        public void preStore(Morphium m, Object r, boolean isNew) {
            note(r, "pre isNew=" + isNew);
        }

        @Override
        public void preStore(Morphium m, Map<Object, Boolean> isNew) {
            isNew.forEach((o, n) -> note(o, "pre isNew=" + n));
        }

        @Override
        public void postStore(Morphium m, Object r, boolean isNew) {
            note(r, "post isNew=" + isNew);
        }

        @Override
        public void postStore(Morphium m, Map<Object, Boolean> isNew) {
            isNew.forEach((o, n) -> note(o, "post isNew=" + n));
        }

        List<String> of(Object o) {
            return calls.getOrDefault(o, List.of());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aListOfNewAndExistingEntitiesGoesToTheGivenCollectionWithOneListenerCallEach(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            String explicit = "mor177_list_explicit";
            String byDefault = m.getMapper().getCollectionName(Item.class);
            Item existing1 = new Item(null, "existing 1", 1);
            Item existing2 = new Item(null, "existing 2", 2);
            Outcome<Item> first = new Outcome<>();
            buffered(m).store(new ArrayList<>(List.of(existing1, existing2)), explicit, first);
            buffered(m).flush();
            assertEquals(0, first.failed.get(), first.failure());
            assertEquals(2, rawAll(m, explicit, Doc.of()).size(), "the two entities of the first store");

            existing1.name = "existing 1 changed";
            existing2.number = 22;
            Item new1 = new Item(null, "new 1", 3);
            Item new2 = new Item(null, "new 2", 4);
            StoreCounter counter = new StoreCounter();
            m.addListener(counter);
            Outcome<Item> outcome = new Outcome<>();
            buffered(m).store(new ArrayList<>(List.of(existing1, new1, existing2, new2)), explicit, outcome);
            buffered(m).flush();
            // whatever the first flush queued anew (the old code did that for the existing entities) is written by the second one
            buffered(m).flush();
            buffered(m).getUnresolvedWrites().forEach(buffered(m)::discardUnresolvedWrite);

            List<String> problems = new ArrayList<>();

            if (rawAll(m, explicit, Doc.of()).size() != 4) {
                problems.add("documents in " + explicit + ": " + rawAll(m, explicit, Doc.of()).size() + ", expected 4");
            }

            if (!rawAll(m, byDefault, Doc.of()).isEmpty()) {
                problems.add("documents in the default collection " + byDefault + ": " + rawAll(m, byDefault, Doc.of()).size() + ", expected none");
            }

            if (rawAll(m, explicit, Doc.of("name", "existing 1 changed")).size() != 1 || rawAll(m, explicit, Doc.of("number", 22)).size() != 1) {
                problems.add("the changes of the existing entities are not in " + explicit);
            }

            for (Map.Entry<String, Item> e : Map.of("existing1", existing1, "existing2", existing2).entrySet()) {
                if (!counter.of(e.getValue()).equals(List.of("pre isNew=false", "post isNew=false"))) {
                    problems.add("listener calls for " + e.getKey() + ": " + counter.of(e.getValue()));
                }
            }

            for (Map.Entry<String, Item> e : Map.of("new1", new1, "new2", new2).entrySet()) {
                if (!counter.of(e.getValue()).equals(List.of("pre isNew=true", "post isNew=true"))) {
                    problems.add("listener calls for " + e.getKey() + ": " + counter.of(e.getValue()));
                }
            }

            if (outcome.succeeded.get() != 1 || outcome.failed.get() != 0) {
                problems.add("callback: " + outcome.succeeded.get() + " times success, " + outcome.failed.get() + " times error " + outcome.failure());
            }

            assertTrue(problems.isEmpty(), "store(List) with new and existing entities:\n" + String.join("\n", problems));
            assertNotNull(new1.id);
            assertNotNull(new2.id);
        }
    }

    // ---- 6. the listeners of store(T) -----------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theListenersOfASingleStoreAreCalledOnceWithTheIsNewTheyGet(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            StoreCounter counter = new StoreCounter();
            m.addListener(counter);

            // no id: new
            Plain fresh = new Plain();
            fresh.name = "fresh";
            assertNull(storeBuffered(m, fresh, BUFFERED));
            assertEquals(List.of("pre isNew=true", "post isNew=true"), counter.of(fresh));

            // a MorphiumId that is set: not new, whether the document is there or not
            Plain withId = new Plain();
            withId.id = new MorphiumId();
            withId.name = "with id";
            assertNull(storeBuffered(m, withId, BUFFERED));
            assertEquals(List.of("pre isNew=false", "post isNew=false"), counter.of(withId));
            assertNull(storeBuffered(m, withId, BUFFERED));
            assertEquals(List.of("pre isNew=false", "post isNew=false", "pre isNew=false", "post isNew=false"), counter.of(withId));

            // another id type: a preset id is not new, whether the document is there or not (MOR-185)
            StringId s = new StringId();
            s.id = "listener";
            s.name = "string id";
            assertNull(storeBuffered(m, s, null));
            assertEquals(List.of("pre isNew=false", "post isNew=false"), counter.of(s));
            assertNull(storeBuffered(m, s, null));
            assertEquals(List.of("pre isNew=false", "post isNew=false", "pre isNew=false", "post isNew=false"), counter.of(s));
        }
    }

    // ---- 7. @Encrypted --------------------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEncryptedFieldOfAnExistingEntityIsNotStoredInPlaintext(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain p = new Plain();
            p.id = new MorphiumId();
            p.name = "name";
            p.secret = "first secret";
            assertNull(storeBuffered(m, p, BUFFERED));
            p.secret = "second secret";
            assertNull(storeBuffered(m, p, BUFFERED));

            Object stored = raw(m, BUFFERED, p.id).get("secret");
            assertFalse(stored instanceof String, "the @Encrypted field is stored as a String: " + stored);
            assertNull(encryptedProblem(stored, "second secret"), "the stored value of the @Encrypted field");
            Plain back = m.createQueryFor(Plain.class).setCollectionName(BUFFERED).f("_id").eq(p.id).get();
            assertEquals("second secret", back.secret);
        }
    }

    // ---- documents the old code left behind -----------------------------------------------------------------------------------------------------------------------------------

    /**
     * Before MOR-177 the buffered store of an existing entity wrote an element of a {@code List<MorphiumId>} as {@code {"morphium id": "<hex>"}}. Nothing reads that form: the
     * read does not fail, but the list holds the documents as Maps where the class declares MorphiumIds, and the first access to an element as a MorphiumId raises a
     * ClassCastException. Pinned here so that the migration guide says what is true.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    @SuppressWarnings({"rawtypes", "unchecked"})
    public void aListOfMorphiumIdsInTheFormOfTheOldCodeIsReadAsAListOfMaps(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            String coll = m.getMapper().getCollectionName(IdListHolder.class);
            assertEquals("id_list", key(m, IdListHolder.class, "idList"));
            rawInsert(m, coll, Doc.of("_id", "old", "id_list", new ArrayList<>(List.of(Doc.of("morphium id", "64b7f0f0a1b2c3d4e5f60002")))));
            IdListHolder back = m.createQueryFor(IdListHolder.class).f("_id").eq("old").get();
            assertNotNull(back);
            assertEquals(1, back.idList.size());
            Object element = ((List) back.idList).get(0);
            assertInstanceOf(Map.class, element, "the element of the old form");
            assertEquals("64b7f0f0a1b2c3d4e5f60002", ((Map) element).get("morphium id"));
            // the repair of the migration guide: put the ids back and store the entity again
            List<MorphiumId> repaired = new ArrayList<>();

            for (Object o : (List) back.idList) {
                repaired.add(o instanceof Map<?, ?> old ? new MorphiumId((String) old.get("morphium id")) : (MorphiumId) o);
            }

            back.idList = repaired;
            storeDirect(m, back, null);
            assertEquals(List.of("64b7f0f0a1b2c3d4e5f60002"), objectIds(raw(m, coll, "old").get("id_list")));
        }
    }

    /**
     * Before MOR-177 the buffered store of an existing entity wrote an {@code @Encrypted} String field as the plaintext String. Reading such a document fails: the mapper takes
     * a String in an encrypted field for Base64 of the encrypted bytes. Pinned here so that the migration guide says what is true. (A plaintext that happens to be valid Base64
     * gets as far as the cipher and fails or yields garbage there; not pinned.)
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEncryptedFieldThatWasStoredInPlaintextIsNotReadable(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            MorphiumId id = new MorphiumId();
            rawInsert(m, BUFFERED, Doc.of("_id", new ObjectId(id.toString()), "name", "name", "secret", "plain text secret"));
            Object result;

            try {
                Plain p = m.createQueryFor(Plain.class).setCollectionName(BUFFERED).f("_id").eq(id).get();
                result = p == null ? "nothing" : "secret=" + p.secret;
            } catch (Exception e) {
                result = e;
            }

            assertInstanceOf(Exception.class, result, "the read of a plaintext in an @Encrypted field: " + result);
            StringBuilder chain = new StringBuilder();

            for (Throwable c = (Throwable) result; c != null; c = c.getCause() == c ? null : c.getCause()) {
                chain.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append(" | ");
            }

            assertTrue(chain.toString().contains("Illegal base64 character"), chain.toString());
            // the documents are found with a type query: an encrypted value is binary, never a string
            List<Map<String, Object>> affected = rawAll(m, BUFFERED, Doc.of("secret", Doc.of("$type", "string")));
            assertEquals(1, affected.size());
            // the repair of the migration guide: take the plaintext out of the raw document, clear the field, store the entity with the value
            String plaintext = (String) affected.get(0).get("secret");
            rawSet(m, BUFFERED, id, Doc.of("secret", null));
            Plain repaired = m.createQueryFor(Plain.class).setCollectionName(BUFFERED).f("_id").eq(id).get();
            assertNull(repaired.secret);
            repaired.secret = plaintext;
            storeDirect(m, repaired, BUFFERED);
            assertNull(encryptedProblem(raw(m, BUFFERED, id).get("secret"), "plain text secret"));
            assertEquals("plain text secret", m.createQueryFor(Plain.class).setCollectionName(BUFFERED).f("_id").eq(id).get().secret);
        }
    }

    /** what a read of one old form has to do: the answer is null if it did, what was different otherwise */
    private interface ReadCheck {
        String problem(Wide read, Exception raised);
    }

    /** the exception by its simple name: AnnotationAndReflectionException is a private class of the helper (a MorphiumException) */
    private static ReadCheck fails(String type, String messagePart) {
        return (read, raised) -> {
            if (raised == null) {
                return "expected " + type + " with '" + messagePart + "', but the read succeeded";
            }

            return raised.getClass().getSimpleName().equals(type) && String.valueOf(raised.getMessage()).contains(messagePart) ? null
                   : "expected " + type + " with '" + messagePart + "', but got " + raised.getClass().getSimpleName() + ": " + raised.getMessage();
        };
    }

    private static ReadCheck reads(String field, Object expected) {
        return (read, raised) -> {
            if (raised != null) {
                return "expected " + describe(expected) + ", but got " + raised.getClass().getSimpleName() + ": " + raised.getMessage();
            }

            try {
                Object value = Wide.class.getDeclaredField(field).get(read);
                boolean sameElementTypes = !(value instanceof List<?> l) || !(expected instanceof List<?> x) || l.isEmpty() || l.get(0).getClass().equals(x.get(0).getClass());
                return Objects.equals(expected, value) && sameElementTypes ? null : "expected " + describe(expected) + ", but read " + describe(value);
            } catch (ReflectiveOperationException e) {
                return e.toString();
            }
        };
    }

    /**
     * The forms the old code left behind, one field per document, and what a read does with each today: the exception and the part of its message the migration guide (item 33)
     * names, or the value that comes back. The table of the guide is written from this list; a row that is not here is marked there as not pinned.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theOtherFormsOfTheOldCodeAreReadAsTheMigrationGuideSays(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            storeTargets(m);
            // field -> {what the old code stored, what the read does}
            Map<String, Object[]> forms = new LinkedHashMap<>();
            // a field that was null was stored as an empty sub-document
            forms.put("str", new Object[] {Doc.of(), fails("AnnotationAndReflectionException", "could not set field str")});
            forms.put("boxed", new Object[] {Doc.of(), fails("AnnotationAndReflectionException", "could not set field boxed")});
            forms.put("date", new Object[] {Doc.of(), fails("AnnotationAndReflectionException", "could not set field date")});
            forms.put("strList", new Object[] {Doc.of(), fails("AnnotationAndReflectionException", "could not set field str_list")});
            forms.put("ignoreNull", new Object[] {Doc.of(), fails("AnnotationAndReflectionException", "could not set field ignore_null")});
            forms.put("secret", new Object[] {Doc.of(), fails("AnnotationAndReflectionException", "Decryption not possible")});
            forms.put("objMap", new Object[] {Doc.of(), reads("objMap", new LinkedHashMap<>())});
            forms.put("part", new Object[] {Doc.of(), reads("part", new Part(null, 0))});
            // custom-mapped values with the wrapper of a container element
            forms.put("shortList", new Object[] {new ArrayList<>(List.of(Doc.of("value", 3))), reads("shortList", List.of((short) 3))});
            forms.put("localDate", new Object[] {Doc.of("value", 20820L), fails("RuntimeException", "custom mapper could not unmarshall value")});
            forms.put("decimal", new Object[] {Doc.of("value", 99.25), fails("RuntimeException", "custom mapper could not unmarshall value")});
            forms.put("instant", new Object[] {Doc.of("class_name", "java.time.Instant", "nanos", 0, "seconds", 1710000001L, "type", "instant"), reads("instant", Instant.ofEpochSecond(1710000001L))});
            forms.put("partList", new Object[] {new ArrayList<>(List.of(Doc.of("amount", 12, "label", "twelve"))), reads("partList", List.of(new Part("twelve", 12)))});
            // a reference was stored as the whole referenced document
            forms.put("ref", new Object[] {Doc.of("_id", "t2", "name", "second target"), reads("ref", null)});
            forms.put("refList", new Object[] {new ArrayList<>(List.of(Doc.of("_id", "t1", "name", "first target"))), fails("AnnotationAndReflectionException", "could not set field ref_list")});
            List<String> problems = new ArrayList<>();

            for (Map.Entry<String, Object[]> e : forms.entrySet()) {
                MorphiumId id = new MorphiumId();
                rawInsert(m, BUFFERED, Doc.of("_id", new ObjectId(id.toString()), key(m, Wide.class, e.getKey()), e.getValue()[0]));
                Wide read = null;
                Exception raised = null;

                try {
                    read = m.createQueryFor(Wide.class).setCollectionName(BUFFERED).f("_id").eq(id).get();
                } catch (Exception ex) {
                    raised = ex;
                }

                String problem = ((ReadCheck) e.getValue()[1]).problem(read, raised);

                if (problem != null) {
                    problems.add(e.getKey() + " stored as " + e.getValue()[0] + ": " + problem);
                }
            }

            assertTrue(problems.isEmpty(), "the migration guide says something else:\n" + String.join("\n", problems));
            // the wrapper in a List<Short> is read, but an element query asks with the number and does not see it
            assertEquals(1, rawAll(m, BUFFERED, Doc.of(key(m, Wide.class, "shortList") + ".value", 3)).size());
            assertEquals(0, m.createQueryFor(Wide.class).setCollectionName(BUFFERED).f("shortList").eq((short) 3).countAll());
        }
    }
}
