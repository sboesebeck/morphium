package de.caluga.test.mongo.suite.contract;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.LastChange;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.annotations.AutoSequence;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.base.MultiDriverTestBase;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-273: an {@code @Entity} record is read like a class. Writing is possible with a preset id; every write that would have to change the record is refused
 * before anything happens (GitHub #116).
 */
@Tag("core")
public class RecordEntityIdTest extends MultiDriverTestBase {

    @Embedded
    public record Key(String region, int number) {
    }

    @Entity(collectionName = "rec_mid")
    @NoCache
    public record ByMorphiumId(@Id MorphiumId id, String name) {
    }

    @Entity(collectionName = "rec_oid")
    @NoCache
    public record ByObjectId(@Id ObjectId id, String name) {
    }

    @Entity(collectionName = "rec_str")
    @NoCache
    public record ByString(@Id String id, String name) {
    }

    @Entity(collectionName = "rec_int")
    @NoCache
    public record ByInt(@Id int id, String name) {
    }

    @Entity(collectionName = "rec_long")
    @NoCache
    public record ByLong(@Id long id, String name) {
    }

    @Entity(collectionName = "rec_uuid")
    @NoCache
    public record ByUuid(@Id UUID id, String name) {
    }

    @Entity(collectionName = "rec_key")
    @NoCache
    public record ByKey(@Id Key id, String name) {
    }

    @Entity(collectionName = "rec_map")
    @NoCache
    public record ByMap(@Id Map<String, Object> id, String name) {
    }

    @Entity(collectionName = "rec_target")
    @NoCache
    public static class Plain {
        @Id
        public String id;
        public String name;
    }

    @Entity(collectionName = "rec_holder")
    @NoCache
    public static class Holder {
        @Id
        public String id;
        @Reference
        public ByString one;
        @Reference
        public List<ByString> many;
    }

    @Entity(collectionName = "rec_lazy_holder")
    @NoCache
    public static class LazyHolder {
        @Id
        public String id;
        @Reference(lazyLoading = true)
        public ByString one;
    }

    @Entity(collectionName = "rec_ref")
    @NoCache
    public record WithRef(@Id String id, @Reference Plain target) {
    }

    @Entity(collectionName = "rec_cached")
    @Cache(timeout = 60000)
    public record Cached(@Id String id, String name) {
    }

    @Entity(collectionName = "rec_version")
    @NoCache
    public record Versioned(@Id String id, @Version long version) {
    }

    @Entity(collectionName = "rec_change")
    @NoCache
    public record Changed(@Id String id, @LastChange long changed) {
    }

    @Entity(collectionName = "rec_seq")
    @NoCache
    public record Sequenced(@Id String id, @AutoSequence long number) {
    }

    @Entity(collectionName = "rec_created")
    @NoCache
    public record Created(@Id String id, @CreationTime long created) {
    }

    @Entity(collectionName = "rec_checked")
    @NoCache
    public record Checked(@Id String id, @CreationTime(checkForNew = true) long created) {
    }

    @Entity(collectionName = "rec_mutable")
    @NoCache
    public record Mutable(@Id String id, String name, int count, List<String> tags) {
    }

    @Entity(collectionName = "rec_buffered")
    @NoCache
    @WriteBuffer(size = 100, timeout = 200)
    public record Buffered(@Id MorphiumId id, String name) {
    }

    private static <T> List<T> all(Morphium m, Class<T> cls) {
        return m.createQueryFor(cls).asList();
    }

    private static <T> void readBack(Morphium m, Class<T> cls, T first, T second, Object firstId) throws Exception {
        m.dropCollection(cls);
        m.store(first);
        m.insert(second);
        Thread.sleep(50);
        Query<T> byId = m.createQueryFor(cls).f("id").eq(firstId);
        String at = cls.getSimpleName();
        assertThat(byId.get()).as(at + " get").isEqualTo(first);
        assertThat(all(m, cls)).as(at + " asList").containsExactlyInAnyOrder(first, second);
        List<T> iterated = new ArrayList<>();
        m.createQueryFor(cls).asIterable().forEach(iterated::add);
        assertThat(iterated).as(at + " asIterable").containsExactlyInAnyOrder(first, second);
        assertThat(m.findById(cls, firstId)).as(at + " findById").isEqualTo(first);
        assertThat(m.createAggregator(cls, cls).sort("name").aggregate()).as(at + " aggregate").containsExactlyInAnyOrder(first, second);
        assertThat(m.createQueryFor(cls).idList()).as(at + " idList").hasSize(2);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRecordEntityIsReadBackForEveryIdType(Morphium m) throws Exception {
        try (m) {
            MorphiumId mid = new MorphiumId();
            readBack(m, ByMorphiumId.class, new ByMorphiumId(mid, "a"), new ByMorphiumId(new MorphiumId(), "b"), mid);
            ObjectId oid = new ObjectId();
            readBack(m, ByObjectId.class, new ByObjectId(oid, "a"), new ByObjectId(new ObjectId(), "b"), oid);
            readBack(m, ByString.class, new ByString("x", "a"), new ByString("y", "b"), "x");
            readBack(m, ByInt.class, new ByInt(1, "a"), new ByInt(2, "b"), 1);
            readBack(m, ByLong.class, new ByLong(1L << 40, "a"), new ByLong(2L, "b"), 1L << 40);
            UUID uuid = UUID.randomUUID();
            readBack(m, ByUuid.class, new ByUuid(uuid, "a"), new ByUuid(UUID.randomUUID(), "b"), uuid);
            Key key = new Key("eu", 1);
            // an @Embedded value is no query value, for a class as little as for a record: the condition names the stored keys
            Map<String, Object> storedKey = new LinkedHashMap<>();
            storedKey.put("number", 1);
            storedKey.put("region", "eu");
            readBack(m, ByKey.class, new ByKey(key, "a"), new ByKey(new Key("us", 2), "b"), storedKey);
            Map<String, Object> mapId = new LinkedHashMap<>(Map.of("region", "eu"));
            readBack(m, ByMap.class, new ByMap(mapId, "a"), new ByMap(new LinkedHashMap<>(Map.of("region", "us")), "b"), mapId);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aProjectionWithoutTheIdLeavesItNull(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(ByString.class);
            m.dropCollection(ByInt.class);
            m.store(new ByString("x", "a"));
            m.store(new ByInt(7, "a"));
            Thread.sleep(50);
            assertThat(m.createQueryFor(ByString.class).hideFieldInProjection("id").asList()).containsExactly(new ByString(null, "a"));
            assertThat(m.createQueryFor(ByInt.class).hideFieldInProjection("id").asList()).containsExactly(new ByInt(0, "a"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void referencesToAndFromARecordAreRead(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Holder.class);
            m.dropCollection(ByString.class);
            m.dropCollection(WithRef.class);
            m.dropCollection(Plain.class);
            ByString a = new ByString("a", "A");
            ByString b = new ByString("b", "B");
            m.store(a);
            m.store(b);
            Holder h = new Holder();
            h.id = "h";
            h.one = a;
            h.many = new ArrayList<>(List.of(a, b));
            m.store(h);
            Plain p = new Plain();
            p.id = "p";
            p.name = "P";
            m.store(p);
            m.store(new WithRef("w", p));
            Thread.sleep(50);
            Holder read = m.findById(Holder.class, "h");
            assertThat(read.one).isEqualTo(a);
            assertThat(read.many).containsExactly(a, b);
            assertThat(m.findById(WithRef.class, "w").target().name).isEqualTo("P");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aCachedRecordIsReadTwice(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Cached.class);
            m.store(new Cached("c", "a"));
            Thread.sleep(100);

            for (int i = 0; i < 2; i++) {
                assertThat(all(m, Cached.class)).containsExactly(new Cached("c", "a"));
                assertThat(m.findById(Cached.class, "c")).isEqualTo(new Cached("c", "a"));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyWriteWithAPresetIdWorks(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(ByString.class);
            m.store(new ByString("1", "a"));
            m.storeList(List.of(new ByString("2", "a")));
            assertThat(m.storeList(List.of(new ByString("3", "a")), true)).isEmpty();
            m.insert(new ByString("4", "a"));
            m.insert(List.of(new ByString("5", "a")));
            m.store(new ByString("1", "b"));
            Thread.sleep(100);
            assertThat(all(m, ByString.class)).extracting(ByString::id).containsExactlyInAnyOrder("1", "2", "3", "4", "5");
            assertThat(m.findById(ByString.class, "1").name()).isEqualTo("b");
        }
    }

    private static <T> Map<String, Consumer<T>> writes(Morphium m) {
        Map<String, Consumer<T>> ret = new LinkedHashMap<>();
        ret.put("store", o -> m.store(o));
        ret.put("storeList", o -> m.storeList(new ArrayList<>(List.of(o))));
        ret.put("storeList continueOnError", o -> m.storeList(new ArrayList<>(List.of(o)), true));
        ret.put("insert", o -> m.insert(o));
        ret.put("insert list", o -> m.insert(new ArrayList<>(List.of(o))));
        ret.put("store callback", o -> m.store(o, callback()));
        ret.put("storeList callback", o -> m.storeList(new ArrayList<>(List.of(o)), callback()));
        ret.put("insert callback", o -> m.insert(o, callback()));
        return ret;
    }

    private static <T> AsyncOperationCallback<T> callback() {
        return new AsyncOperationCallback<>() {
            @Override
            public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            }

            @Override
            public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            }
        };
    }

    /** every write of {@code bad} is refused, alone and behind a good element, and nothing is written */
    private static <T> void refused(Morphium m, Class<T> cls, T good, T bad, String reason) throws Exception {
        m.dropCollection(cls);

        for (var write : RecordEntityIdTest.<T>writes(m).entrySet()) {
            assertThatThrownBy(() -> write.getValue().accept(bad)).as(cls.getSimpleName() + " " + write.getKey()).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(cls.getName()).hasMessageContaining(reason).hasMessageContaining("#116");
        }

        if (good != null) {
            List<T> mixed = List.of(good, bad);
            assertThatThrownBy(() -> m.storeList(new ArrayList<>(mixed))).hasMessageContaining(reason);
            assertThatThrownBy(() -> m.storeList(new ArrayList<>(mixed), true)).hasMessageContaining(reason);
            assertThatThrownBy(() -> m.insert(new ArrayList<>(mixed))).hasMessageContaining(reason);
        }

        Thread.sleep(100);
        assertThat(m.createQueryFor(cls).countAll()).as(cls.getSimpleName() + " written").isZero();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aWriteThatHasToAssignAnIdIsRefused(Morphium m) throws Exception {
        try (m) {
            refused(m, ByMorphiumId.class, new ByMorphiumId(new MorphiumId(), "g"), new ByMorphiumId(null, "a"), "id is null");
            refused(m, ByObjectId.class, new ByObjectId(new ObjectId(), "g"), new ByObjectId(null, "a"), "id is null");
            refused(m, ByString.class, new ByString("g", "g"), new ByString(null, "a"), "id is null");
            refused(m, ByUuid.class, new ByUuid(UUID.randomUUID(), "g"), new ByUuid(null, "a"), "id is null");
            refused(m, ByKey.class, new ByKey(new Key("eu", 1), "g"), new ByKey(null, "a"), "id is null");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aWriteThatHasToChangeTheRecordIsRefused(Morphium m) throws Exception {
        try (m) {
            refused(m, Versioned.class, null, new Versioned("v", 0), "@Version");
            refused(m, Versioned.class, null, new Versioned("v", 3), "@Version");
            refused(m, Changed.class, null, new Changed("c", 0), "@LastChange");
            refused(m, Sequenced.class, new Sequenced("g", 5), new Sequenced("s", 0), "@AutoSequence");
            assertThat(m.getConfig().objectMappingSettings().isCheckForNew()).isTrue();
            refused(m, Checked.class, null, new Checked("c", 0), "checkForNew");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whatNeedsNoChangeOfTheRecordIsWritten(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Sequenced.class);
            m.dropCollection(Created.class);
            m.dropCollection(Changed.class);
            m.store(new Sequenced("s", 9));
            m.insert(new Created("c", 0));
            m.disableAutoValuesForThread();

            try {
                m.store(new Changed("c", 4));
            } finally {
                m.enableAutoValuesForThread();
            }

            Thread.sleep(100);
            assertThat(all(m, Sequenced.class)).containsExactly(new Sequenced("s", 9));
            assertThat(all(m, Created.class)).containsExactly(new Created("c", 0));
            assertThat(all(m, Changed.class)).containsExactly(new Changed("c", 4));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aReferencedRecordWithoutIdIsNotStoredAutomatically(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Holder.class);
            m.dropCollection(ByString.class);
            Holder h = new Holder();
            h.id = "h";
            h.one = new ByString(null, "a");
            assertThatThrownBy(() -> m.store(h)).hasStackTraceContaining("id is null");
            Thread.sleep(100);
            assertThat(m.createQueryFor(Holder.class).countAll()).isZero();
            assertThat(m.createQueryFor(ByString.class).countAll()).isZero();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEntityLevelMutatorIsRefused(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Mutable.class);
            Mutable r = new Mutable("m", "a", 1, null);
            m.store(r);
            Thread.sleep(100);
            Map<String, Runnable> mutators = new LinkedHashMap<>();
            mutators.put("setInEntity", () -> m.setInEntity(r, "name", "b"));
            mutators.put("setInEntity map", () -> m.setInEntity(r, "rec_mutable", Map.of("name", (Object) "b")));
            mutators.put("setInEntity callback", () -> m.setInEntity(r, "name", "b", callback()));
            mutators.put("setInEntity null id", () -> m.setInEntity(new Mutable(null, "a", 1, null), "name", "b"));
            mutators.put("inc int", () -> m.inc(r, "count", 1));
            mutators.put("inc long", () -> m.inc(r, "count", 1L));
            mutators.put("inc double", () -> m.inc(r, "count", 1.0d));
            mutators.put("inc Number", () -> m.inc(r, "count", (Number) 1));
            mutators.put("inc callback", () -> m.inc(r, "count", 1, callback()));
            mutators.put("inc null id", () -> m.inc(new Mutable(null, "a", 1, null), "count", 1));
            mutators.put("dec", () -> m.dec(r, "count", 1));
            mutators.put("push", () -> m.push(r, "tags", "x", false));

            for (var mutator : mutators.entrySet()) {
                assertThatThrownBy(mutator.getValue()::run).as(mutator.getKey()).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(Mutable.class.getName()).hasMessageContaining("query based update").hasMessageContaining("#116");
            }

            assertThatThrownBy(() -> m.reread(r)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("findById");
            Thread.sleep(100);
            assertThat(all(m, Mutable.class)).containsExactly(r);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void updatesThatLeaveTheRecordAloneWork(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Mutable.class);
            m.store(new Mutable("m", "a", 1, null));
            Thread.sleep(100);
            m.updateUsingFields(new Mutable("m", "b", 2, null), "name");
            Thread.sleep(100);
            assertThat(m.findById(Mutable.class, "m")).isEqualTo(new Mutable("m", "b", 1, null));
            m.unsetInEntity(new Mutable("m", "b", 1, null), "name");
            Thread.sleep(100);
            assertThat(m.findById(Mutable.class, "m").name()).isNull();
            m.createQueryFor(Mutable.class).f("id").eq("m").inc("count", 1);
            Thread.sleep(100);
            assertThat(m.findById(Mutable.class, "m").count()).isEqualTo(2);
            m.delete(new Mutable("m", null, 2, null));
            Thread.sleep(100);
            assertThat(m.createQueryFor(Mutable.class).countAll()).isZero();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aLazyReferenceToARecordSaysWhy(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(LazyHolder.class);
            m.dropCollection(ByString.class);
            ByString a = new ByString("a", "A");
            m.store(a);
            LazyHolder h = new LazyHolder();
            h.id = "h";
            h.one = a;
            m.store(h);
            Thread.sleep(100);
            assertThatThrownBy(() -> m.findById(LazyHolder.class, "h")).hasStackTraceContaining("a record cannot be lazy loaded (it is final); use lazyLoading=false")
                .hasStackTraceContaining(ByString.class.getName());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBufferedRecordNeedsAPresetId(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Buffered.class);
            Buffered bad = new Buffered(null, "a");

            for (var write : RecordEntityIdTest.<Buffered>writes(m).entrySet()) {
                assertThatThrownBy(() -> write.getValue().accept(bad)).as(write.getKey()).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("id is null");
            }

            m.getConfig().writerSettings().getBufferedWriter().flush();
            Thread.sleep(600);
            assertThat(m.createQueryFor(Buffered.class).countAll()).isZero();

            Buffered good = new Buffered(new MorphiumId(), "a");
            m.store(good);
            m.insert(new Buffered(new MorphiumId(), "b"));
            m.storeList(List.of(new Buffered(new MorphiumId(), "c")));
            m.getConfig().writerSettings().getBufferedWriter().flush();
            long end = System.currentTimeMillis() + 10_000;

            while (m.createQueryFor(Buffered.class).countAll() < 3 && System.currentTimeMillis() < end) {
                Thread.sleep(100);
            }

            assertThat(all(m, Buffered.class)).hasSize(3).contains(good);
        }
    }
}
