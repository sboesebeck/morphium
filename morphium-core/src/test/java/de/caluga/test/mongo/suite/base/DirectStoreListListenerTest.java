package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.FailedStore;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.VersionMismatchException;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.lifecycle.Lifecycle;
import de.caluga.morphium.annotations.lifecycle.PostStore;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-188: the direct writer calls the post store listeners of {@code store(List)} (and of the single
 * {@code store(T)}, which is a list of one) once per entity, with the entity and with the isNew of the
 * pre store call, after the write of the entity succeeded.
 * <p>
 * The list rows call the direct writer itself, so that no entry point of {@code Morphium} decides
 * between {@code store} and {@code insert}; the rows that name a public method use that method.
 */
@Tag("core")
public class DirectStoreListListenerTest extends MultiDriverTestBase {
    private static final String PLAIN_COLL = "mor188_plain";
    private static final String VERSIONED_COLL = "mor188_versioned";
    private static final String HOOKED_COLL = "mor188_hooked";
    private static final String HOOKED_VERSIONED_COLL = "mor188_hooked_versioned";
    private static final String UNIQUE_COLL = "mor188_unique";
    private static final String UNIQUE_VERSIONED_COLL = "mor188_unique_versioned";
    private static final String EQUAL_COLL = "mor188_equal";

    @Entity(collectionName = PLAIN_COLL)
    @NoCache
    public static class Plain {
        @Id
        public MorphiumId id;
        public String name;

        public Plain() {
        }

        public Plain(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = VERSIONED_COLL)
    @NoCache
    public static class Versioned {
        @Id
        public MorphiumId id;
        public String name;
        @Version
        public long version;

        public Versioned() {
        }

        public Versioned(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = HOOKED_COLL)
    @NoCache
    @Lifecycle
    public static class Hooked {
        @Id
        public MorphiumId id;
        public String name;
        public transient int postStoreCalls;

        public Hooked() {
        }

        public Hooked(String name) {
            this.name = name;
        }

        @PostStore
        public void afterStore() {
            postStoreCalls++;
        }
    }

    @Entity(collectionName = HOOKED_VERSIONED_COLL)
    @NoCache
    @Lifecycle
    public static class HookedVersioned {
        @Id
        public MorphiumId id;
        public String name;
        @Version
        public long version;
        public transient int postStoreCalls;

        public HookedVersioned() {
        }

        public HookedVersioned(String name) {
            this.name = name;
        }

        @PostStore
        public void afterStore() {
            postStoreCalls++;
        }
    }

    @Entity(collectionName = UNIQUE_COLL)
    @NoCache
    public static class UniquePlain {
        @Id
        public String id;
        public String code;

        public UniquePlain() {
        }

        public UniquePlain(String id, String code) {
            this.id = id;
            this.code = code;
        }
    }

    @Entity(collectionName = UNIQUE_VERSIONED_COLL)
    @NoCache
    public static class UniqueVersioned {
        @Id
        public String id;
        public String code;
        @Version
        public long version;

        public UniqueVersioned() {
        }

        public UniqueVersioned(String id, String code) {
            this.id = id;
            this.code = code;
        }
    }

    @Entity(collectionName = EQUAL_COLL)
    @NoCache
    @Lifecycle
    public static class EqualEntity {
        @Id
        public String id;
        public String label;
        public String code;
        public transient int postStoreCalls;

        public EqualEntity() {
        }

        public EqualEntity(String id, String label, String code) {
            this.id = id;
            this.label = label;
            this.code = code;
        }

        @PostStore
        public void afterStore() {
            postStoreCalls++;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof EqualEntity e && Objects.equals(label, e.label);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(label);
        }
    }

    /** Records the listener calls per identity of the argument, the runtime classes of the arguments and the order of all events. */
    private static class Recorder extends MorphiumStorageAdapter<Object> {
        final Map<Object, List<String>> calls = Collections.synchronizedMap(new IdentityHashMap<>());
        final List<Class<?>> argumentClasses = Collections.synchronizedList(new ArrayList<>());
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        final List<Object> postMapOrder = Collections.synchronizedList(new ArrayList<>());

        private void note(Object o, String what) {
            calls.computeIfAbsent(o, k -> Collections.synchronizedList(new ArrayList<>())).add(what);
            argumentClasses.add(o.getClass());
            events.add(what.startsWith("post") ? "post" : "pre");
        }

        @Override
        public void preStore(Morphium m, Object r, boolean isNew) {
            note(r, "pre isNew=" + isNew);
        }

        @Override
        public void preStore(Morphium m, Map<Object, Boolean> isNew) {
            for (Map.Entry<Object, Boolean> e : isNew.entrySet()) {
                note(e.getKey(), "pre isNew=" + e.getValue());
            }
        }

        @Override
        public void postStore(Morphium m, Object r, boolean isNew) {
            note(r, "post isNew=" + isNew);
        }

        @Override
        public void postStore(Morphium m, Map<Object, Boolean> isNew) {
            for (Map.Entry<Object, Boolean> e : isNew.entrySet()) {
                note(e.getKey(), "post isNew=" + e.getValue());
                postMapOrder.add(e.getKey());
            }
        }

        List<String> of(Object o) {
            return List.copyOf(calls.getOrDefault(o, List.of()));
        }

        /** the arguments that are a Map: the serialized document instead of the entity */
        List<Class<?>> mapArguments() {
            List<Class<?>> ret = new ArrayList<>();

            synchronized (argumentClasses) {
                for (Class<?> c : argumentClasses) {
                    if (Map.class.isAssignableFrom(c)) {
                        ret.add(c);
                    }
                }
            }

            return ret;
        }
    }

    private static class Outcome<T> implements AsyncOperationCallback<T> {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        final CountDownLatch done = new CountDownLatch(1);
        final List<String> events;
        volatile Throwable error;

        Outcome(List<String> events) {
            this.events = events;
        }

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded.incrementAndGet();
            events.add("succeeded");
            done.countDown();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            failed.incrementAndGet();
            this.error = t;
            events.add("error");
            done.countDown();
        }

        /** waits for the first call and then long enough for a second one to show up */
        void await() throws InterruptedException {
            assertTrue(done.await(15, TimeUnit.SECONDS), "the callback was not called");
            Thread.sleep(500);
        }
    }

    private static final List<String> NEW = List.of("pre isNew=true", "post isNew=true");
    private static final List<String> EXISTING = List.of("pre isNew=false", "post isNew=false");

    private static void prepare(Morphium m) throws Exception {
        for (String coll : List.of(PLAIN_COLL, VERSIONED_COLL, HOOKED_COLL, HOOKED_VERSIONED_COLL, UNIQUE_COLL, UNIQUE_VERSIONED_COLL, EQUAL_COLL)) {
            DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);

            try {
                drop.execute();
            } catch (Exception e) {
                // the collection is not there
            } finally {
                drop.releaseConnection();
            }
        }

        for (String coll : List.of(UNIQUE_COLL, UNIQUE_VERSIONED_COLL, EQUAL_COLL)) {
            Class<?> type = coll.equals(UNIQUE_COLL) ? UniquePlain.class : coll.equals(UNIQUE_VERSIONED_COLL) ? UniqueVersioned.class : EqualEntity.class;
            m.ensureIndex(type, coll, Map.of("code", 1), Map.of("unique", true));
        }
    }

    private static MorphiumWriter direct(Morphium m) {
        return m.getConfig().writerSettings().getWriter();
    }

    /** store(List) of the direct writer; the typed callback tells it apart from store(T) */
    private static <T> void storeAll(Morphium m, List<T> lst, AsyncOperationCallback<T> callback) {
        direct(m).store(lst, (String) null, callback);
    }

    private static <T> void insertAll(Morphium m, List<T> lst) {
        direct(m).insert(lst, (String) null, (AsyncOperationCallback<T>) null);
    }

    private static List<Map<String, Object>> rawAll(Morphium m, String collection) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setFilter(Doc.of());

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    private static Map<String, Object> rawById(Morphium m, String collection, Object id) throws Exception {
        for (Map<String, Object> doc : rawAll(m, collection)) {
            if (Objects.equals(String.valueOf(doc.get("_id")), String.valueOf(id))) {
                return doc;
            }
        }

        return null;
    }

    // row 1: pins "the entity, never a Map, once" for new entities
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aListOfNewEntitiesGetsOnePostStorePerEntity(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                Plain a = new Plain("a");
                Plain b = new Plain("b");
                storeAll(m, new ArrayList<>(List.of(a, b)), null);

                assertEquals(NEW, rec.of(a), "listener calls of a");
                assertEquals(NEW, rec.of(b), "listener calls of b");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(2, rawAll(m, PLAIN_COLL).size(), "documents");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 2
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aListOfExistingEntitiesGetsOnePostStoreWithIsNewFalse(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain a = new Plain("a");
            Plain b = new Plain("b");
            storeAll(m, new ArrayList<>(List.of(a, b)), null);
            a.name = "a2";
            b.name = "b2";
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                storeAll(m, new ArrayList<>(List.of(a, b)), null);

                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(EXISTING, rec.of(a), "listener calls of a");
                assertEquals(EXISTING, rec.of(b), "listener calls of b");
                assertEquals("a2", rawById(m, PLAIN_COLL, a.id).get("name"), "the update was written");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 3
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aMixedListGivesEveryEntityItsOwnIsNew(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain existing = new Plain("existing");
            storeAll(m, new ArrayList<>(List.of(existing)), null);
            existing.name = "existing2";
            Plain fresh = new Plain("fresh");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                storeAll(m, new ArrayList<>(List.of(fresh, existing)), null);

                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(NEW, rec.of(fresh), "listener calls of the new entity");
                assertEquals(EXISTING, rec.of(existing), "listener calls of the existing entity");
                assertEquals(2, rawAll(m, PLAIN_COLL).size(), "documents");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 4
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_versionedEntitiesNewAndExistingGetOnePostStoreEach(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Versioned existing = new Versioned("existing");
            storeAll(m, new ArrayList<>(List.of(existing)), null);
            assertEquals(1L, existing.version, "version after the insert");
            existing.name = "existing2";
            Versioned fresh = new Versioned("fresh");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                storeAll(m, new ArrayList<>(List.of(fresh, existing)), null);

                assertEquals(NEW, rec.of(fresh), "listener calls of the new versioned entity");
                assertEquals(EXISTING, rec.of(existing), "listener calls of the updated versioned entity");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(2L, existing.version, "version after the update");
                assertEquals(1L, fresh.version, "version of the new one");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 5
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_noMapArgumentAndThePostStoreLifecycleMethodRunsOncePerEntity(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Hooked existing = new Hooked("existing");
            HookedVersioned existingVersioned = new HookedVersioned("existing versioned");
            storeAll(m, new ArrayList<>(List.of(existing)), null);
            storeAll(m, new ArrayList<>(List.of(existingVersioned)), null);
            existing.postStoreCalls = 0;
            existingVersioned.postStoreCalls = 0;
            existing.name = "existing2";
            existingVersioned.name = "existing versioned 2";
            Hooked fresh = new Hooked("fresh");
            HookedVersioned freshVersioned = new HookedVersioned("fresh versioned");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                storeAll(m, new ArrayList<Object>(List.of(existing, fresh, existingVersioned, freshVersioned)), null);

                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(1, existing.postStoreCalls, "@PostStore of the existing entity");
                assertEquals(1, fresh.postStoreCalls, "@PostStore of the new entity");
                assertEquals(1, existingVersioned.postStoreCalls, "@PostStore of the updated versioned entity");
                assertEquals(1, freshVersioned.postStoreCalls, "@PostStore of the new versioned entity");
                assertEquals(EXISTING, rec.of(existing), "listener calls of the existing entity");
                assertEquals(NEW, rec.of(fresh), "listener calls of the new entity");
                assertEquals(EXISTING, rec.of(existingVersioned), "listener calls of the updated versioned entity");
                assertEquals(NEW, rec.of(freshVersioned), "listener calls of the new versioned entity");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 6, versioned updates: one statement per entity, so the writer knows which ones were written
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aRejectedVersionedUpdateKeepsThePostStoreOfTheOnesWrittenBeforeIt(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            UniqueVersioned first = new UniqueVersioned("v0", "c0");
            UniqueVersioned second = new UniqueVersioned("v1", "c1");
            UniqueVersioned third = new UniqueVersioned("v2", "c2");
            storeAll(m, new ArrayList<>(List.of(first, second, third)), null);
            first.code = "c0b";
            second.code = "c2"; // the code of the third one
            third.code = "c2b";
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> storeAll(m, new ArrayList<>(List.of(first, second, third)), null));
                assertTrue(e.isDuplicateKey(), String.valueOf(e));

                assertEquals("c0b", rawById(m, UNIQUE_VERSIONED_COLL, "v0").get("code"), "the one before the failure was written");
                assertEquals("c1", rawById(m, UNIQUE_VERSIONED_COLL, "v1").get("code"), "the rejected one was not written");
                assertEquals("c2", rawById(m, UNIQUE_VERSIONED_COLL, "v2").get("code"), "the one after the failure was not written");
                assertEquals(EXISTING, rec.of(first), "the entity written before the failure has its one call");
                assertEquals(List.of("pre isNew=false"), rec.of(second), "the rejected entity has no post store call");
                assertEquals(List.of("pre isNew=false"), rec.of(third), "the entity after the failure has no post store call");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 6, a bulk: versioned updates run first, then the bulk update of a class, then the inserts
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aRejectedBulkUpdateFiresForNoEntityOfTheBulkAndForNoneAfterIt(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Versioned versioned = new Versioned("versioned");
            storeAll(m, new ArrayList<>(List.of(versioned)), null);
            UniquePlain ok = new UniquePlain("u0", "c0");
            UniquePlain dup = new UniquePlain("u1", "c1");
            UniquePlain other = new UniquePlain("u2", "c2");
            insertAll(m, new ArrayList<>(List.of(ok, dup, other)));
            versioned.name = "versioned2";
            ok.code = "c0b";
            dup.code = "c2"; // the code of u2
            Plain fresh = new Plain("fresh");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class,
                        () -> storeAll(m, new ArrayList<Object>(List.of(ok, dup, fresh, versioned)), null));
                assertTrue(e.isDuplicateKey(), String.valueOf(e));

                assertEquals(EXISTING, rec.of(versioned), "the versioned update ran before the bulk and has its one call");
                assertEquals("versioned2", rawById(m, VERSIONED_COLL, versioned.id).get("name"), "the versioned update was written");
                assertEquals(List.of("pre isNew=false"), rec.of(dup), "the rejected entity has no post store call");
                // the reply of a rejected bulk is not read per document: no entity of the bulk gets a call, also the one that was applied
                assertEquals(List.of("pre isNew=false"), rec.of(ok), "no entity of the rejected bulk has a post store call");
                assertEquals("c0b", rawById(m, UNIQUE_COLL, "u0").get("code"), "the document before the rejected one was applied (ordered bulk)");
                assertEquals("c1", rawById(m, UNIQUE_COLL, "u1").get("code"), "the rejected update changed nothing");
                assertEquals(List.of("pre isNew=true"), rec.of(fresh), "the insert was not reached: no post store call");
                assertEquals(0, rawAll(m, PLAIN_COLL).size(), "the insert was not reached");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // review of MOR-188: a class with more entities than cursorBatchSize is written in chunks; the entities of an accepted chunk keep their call
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aRejectedSecondChunkKeepsThePostStoreOfTheFirstChunk(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            List<UniquePlain> all = new ArrayList<>();

            for (int i = 0; i < 5; i++) {
                all.add(new UniquePlain("u" + i, "c" + i));
            }

            insertAll(m, new ArrayList<>(all));
            all.get(0).code = "c0b";
            all.get(1).code = "c1b";
            all.get(2).code = "c2b";
            all.get(3).code = "c4"; // the code of u4, which is not in the list
            Recorder rec = new Recorder();
            m.addListener(rec);
            int batchSize = m.getConfig().getCursorBatchSize();
            m.getConfig().setCursorBatchSize(2); // read by the writer for every store: chunks [u0, u1] and [u2, u3]

            try {
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> storeAll(m, new ArrayList<>(all.subList(0, 4)), null));
                assertTrue(e.isDuplicateKey(), String.valueOf(e));
                m.getConfig().setCursorBatchSize(batchSize);

                assertEquals("c0b", rawById(m, UNIQUE_COLL, "u0").get("code"), "first chunk written");
                assertEquals("c1b", rawById(m, UNIQUE_COLL, "u1").get("code"), "first chunk written");
                assertEquals("c3", rawById(m, UNIQUE_COLL, "u3").get("code"), "the rejected update changed nothing");
                assertEquals(EXISTING, rec.of(all.get(0)), "first entity of the accepted chunk");
                assertEquals(EXISTING, rec.of(all.get(1)), "second entity of the accepted chunk");
                assertEquals(List.of("pre isNew=false"), rec.of(all.get(2)), "no entity of the rejected chunk has a post store call");
                assertEquals(List.of("pre isNew=false"), rec.of(all.get(3)), "the rejected entity has no post store call");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
            } finally {
                m.getConfig().setCursorBatchSize(batchSize);
                m.removeListener(rec);
            }
        }
    }

    // row 7
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_withACallbackAllPostStoreCallsComeBeforeTheOneSuccess(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain existing = new Plain("existing");
            Versioned existingVersioned = new Versioned("existing versioned");
            storeAll(m, new ArrayList<Object>(List.of(existing, existingVersioned)), null);
            existing.name = "existing2";
            existingVersioned.name = "existing versioned 2";
            Plain fresh = new Plain("fresh");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                Outcome<Object> outcome = new Outcome<>(rec.events);
                storeAll(m, new ArrayList<Object>(List.of(fresh, existing, existingVersioned)), outcome);
                outcome.await();

                assertEquals(0, outcome.failed.get(), "onOperationError: " + outcome.error);
                assertEquals(1, outcome.succeeded.get(), "onOperationSucceeded");
                assertEquals(NEW, rec.of(fresh), "listener calls of the new entity");
                assertEquals(EXISTING, rec.of(existing), "listener calls of the existing entity");
                assertEquals(EXISTING, rec.of(existingVersioned), "listener calls of the updated versioned entity");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(List.of("pre", "pre", "pre", "post", "post", "post", "succeeded"), List.copyOf(rec.events), "all post store calls, then the success, once");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // the single store(T) of the direct writer is a list of one: its own red row
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_theSingleStoreOfAnExistingEntityGetsOnePostStoreWithIsNewFalse(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain plain = new Plain("plain");
            Versioned versioned = new Versioned("versioned");
            m.store(plain);
            m.store(versioned);
            plain.name = "plain2";
            versioned.name = "versioned2";
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                m.store(plain);
                m.store(versioned);

                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
                assertEquals(EXISTING, rec.of(plain), "listener calls of the existing entity");
                assertEquals(EXISTING, rec.of(versioned), "listener calls of the existing versioned entity");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // a listener that is typed to its entity class gets the entity; handed the serialized map it fails with a ClassCastException in its bridge method
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aListenerTypedToTheEntityClassIsCalledForAnExistingEntity(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain plain = new Plain("plain");
            m.store(plain);
            plain.name = "plain2";
            List<String> seen = Collections.synchronizedList(new ArrayList<>());
            MorphiumStorageAdapter<Plain> typed = new MorphiumStorageAdapter<>() {
                @Override
                public void postStore(Morphium mo, Plain r, boolean isNew) {
                    seen.add(r.name + " isNew=" + isNew);
                }
            };
            m.addListener(typed);

            try {
                m.store(plain);
                assertEquals(List.of("plain2 isNew=false"), List.copyOf(seen), "calls of the typed listener");
                assertEquals("plain2", rawById(m, PLAIN_COLL, plain.id).get("name"), "the update was written");
            } finally {
                m.removeListener(typed);
            }
        }
    }

    // row 8: consistency of the three ways to store, for new and existing, plain and versioned entities
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_singleStoreStoreListAndTheListStoreGiveTheSameCalls(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                // new entities
                Plain singlePlain = new Plain("single");
                Versioned singleVersioned = new Versioned("single");
                direct(m).store(singlePlain, null, null);
                direct(m).store(singleVersioned, null, null);
                Plain storeListPlain = new Plain("storeList");
                Versioned storeListVersioned = new Versioned("storeList");
                List<FailedStore<Object>> failed = direct(m).storeList(new ArrayList<Object>(List.of(storeListPlain, storeListVersioned)), null, false);
                assertEquals(0, failed.size(), "storeList failures");
                Plain listPlain = new Plain("list");
                Versioned listVersioned = new Versioned("list");
                storeAll(m, new ArrayList<Object>(List.of(listPlain, listVersioned)), null);

                assertEquals(NEW, rec.of(singlePlain), "single store, new");
                assertEquals(rec.of(singlePlain), rec.of(listPlain), "list store against the single store, new");
                assertEquals(rec.of(storeListPlain), rec.of(listPlain), "list store against storeList, new");
                assertEquals(rec.of(singleVersioned), rec.of(listVersioned), "list store against the single store, new versioned");
                assertEquals(rec.of(storeListVersioned), rec.of(listVersioned), "list store against storeList, new versioned");

                // the same entities again: updates
                rec.calls.clear();
                rec.argumentClasses.clear();
                List<Object> all = List.of(singlePlain, singleVersioned, storeListPlain, storeListVersioned, listPlain, listVersioned);

                for (Object o : all) {
                    if (o instanceof Plain p) {
                        p.name = p.name + "2";
                    } else {
                        ((Versioned) o).name = ((Versioned) o).name + "2";
                    }
                }

                direct(m).store(singlePlain, null, null);
                direct(m).store(singleVersioned, null, null);
                failed = direct(m).storeList(new ArrayList<Object>(List.of(storeListPlain, storeListVersioned)), null, false);
                assertEquals(0, failed.size(), "storeList failures");
                storeAll(m, new ArrayList<Object>(List.of(listPlain, listVersioned)), null);

                assertEquals(EXISTING, rec.of(storeListPlain), "storeList, existing");
                assertEquals(EXISTING, rec.of(storeListVersioned), "storeList, existing versioned");
                assertEquals(rec.of(storeListPlain), rec.of(listPlain), "list store against storeList, existing");
                assertEquals(rec.of(storeListPlain), rec.of(singlePlain), "single store against storeList, existing");
                assertEquals(rec.of(storeListVersioned), rec.of(listVersioned), "list store against storeList, existing versioned");
                assertEquals(rec.of(storeListVersioned), rec.of(singleVersioned), "single store against storeList, existing versioned");
                assertEquals(List.of(), rec.mapArguments(), "no listener argument is a Map");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // row 9
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_insertListCallsTheListenersForEqualButDifferentInstances(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            // no preset ids: insert(List) of the direct writer takes isNew from the auto values, and that is false for a preset id
            EqualEntity first = new EqualEntity(null, "same", "c0");
            EqualEntity second = new EqualEntity(null, "same", "c1");
            EqualEntity third = new EqualEntity(null, "other", "c2");
            assertEquals(first, second, "the two instances are equal");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                insertAll(m, new ArrayList<>(List.of(third, first, second)));

                assertEquals(3, rawAll(m, EQUAL_COLL).size(), "documents");
                assertEquals(NEW, rec.of(first), "listener calls of the first instance");
                assertEquals(NEW, rec.of(second), "listener calls of the second, equal instance");
                assertEquals(NEW, rec.of(third), "listener calls of the third instance");
                assertEquals(1, first.postStoreCalls, "@PostStore of the first instance");
                assertEquals(1, second.postStoreCalls, "@PostStore of the second, equal instance");
                assertEquals(3, rec.postMapOrder.size(), "entries of the post store map");
                assertTrue(rec.postMapOrder.get(0) == third && rec.postMapOrder.get(1) == first && rec.postMapOrder.get(2) == second, "the map iterates in list order");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // v2: a post store listener that throws, with a callback
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_aThrowingPostStoreListenerLeadsToOneErrorAndNoSuccess(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Plain existing = new Plain("existing");
            storeAll(m, new ArrayList<>(List.of(existing)), null);
            existing.name = "existing2";
            Plain fresh = new Plain("fresh");
            MorphiumStorageAdapter<Object> thrower = new MorphiumStorageAdapter<>() {
                @Override
                public void postStore(Morphium mo, Object r, boolean isNew) {
                    throw new IllegalStateException("listener failed for isNew=" + isNew);
                }
            };

            for (Plain p : List.of(fresh, existing)) {
                m.addListener(thrower);

                try {
                    Outcome<Plain> outcome = new Outcome<>(Collections.synchronizedList(new ArrayList<>()));
                    storeAll(m, new ArrayList<>(List.of(p)), outcome);
                    outcome.await();

                    assertEquals(List.of("error"), List.copyOf(outcome.events), "callback calls for " + p.name);
                    assertTrue(outcome.error instanceof IllegalStateException, "the error is the one of the listener: " + outcome.error);
                } finally {
                    m.removeListener(thrower);
                }
            }
        }
    }

    // v2 item 3: storeList tells failed entities apart by identity
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_storeListWithContinueOnErrorFiresForAnEntityThatEqualsARejectedOne(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            EqualEntity ok = new EqualEntity("e0", "same", "c0");
            EqualEntity rejected = new EqualEntity("e1", "same", "c1");
            EqualEntity other = new EqualEntity("e2", "other", "c2");
            insertAll(m, new ArrayList<>(List.of(ok, rejected, other)));
            ok.code = "c0b";
            rejected.code = "c2"; // the code of e2
            assertEquals(ok, rejected, "the two instances are equal");
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                List<FailedStore<EqualEntity>> failed = direct(m).storeList(new ArrayList<>(List.of(ok, rejected)), null, true);

                assertEquals(1, failed.size(), "failures");
                assertTrue(failed.get(0).getEntity() == rejected, "the rejected instance is reported");
                assertEquals("c0b", rawById(m, EQUAL_COLL, "e0").get("code"), "the other one was written");
                assertEquals(List.of("pre isNew=false"), rec.of(rejected), "no post store call for the rejected instance");
                assertEquals(EXISTING, rec.of(ok), "the written instance, equal to the rejected one, has its post store call");
            } finally {
                m.removeListener(rec);
            }
        }
    }

    // v2 item 3: pins what storeList(continueOnError = false) does today for the entities written before the failure; not changed by MOR-188
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void mor188_storeListWithoutContinueOnErrorFiresNoPostStoreWhenItThrows(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Versioned written = new Versioned("written");
            Versioned stale = new Versioned("stale");
            storeAll(m, new ArrayList<>(List.of(written, stale)), null);
            written.name = "written2";
            stale.name = "stale2";
            stale.version = 7; // not the stored version
            Recorder rec = new Recorder();
            m.addListener(rec);

            try {
                assertThrows(VersionMismatchException.class, () -> direct(m).storeList(new ArrayList<>(List.of(written, stale)), null, false));

                assertEquals("written2", rawById(m, VERSIONED_COLL, written.id).get("name"), "the entity before the failure was written");
                assertEquals(List.of("pre isNew=false"), rec.of(stale), "no post store call for the stale entity");
                assertEquals(List.of("pre isNew=false"), rec.of(written), "storeList fires after all writes: the written entity has no post store call when a later one throws");
            } finally {
                m.removeListener(rec);
            }
        }
    }
}
