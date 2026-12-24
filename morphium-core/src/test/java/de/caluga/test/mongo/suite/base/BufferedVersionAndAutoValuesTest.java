package de.caluga.test.mongo.suite.base;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageAdapter;
import de.caluga.morphium.StatisticKeys;
import de.caluga.morphium.VersionMismatchException;
import de.caluga.morphium.annotations.AutoSequence;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.annotations.LastAccess;
import de.caluga.morphium.annotations.LastChange;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-184: what the buffered writer does with {@code @Version}, with the auto values ({@code @CreationTime}, {@code @LastChange}, {@code @AutoSequence}) and with the
 * cache.
 * <p>
 * An entity of a class with {@code @Version} is not buffered: the buffered writer hands {@code insert(T)}, {@code store(T)}, {@code store(List)} and {@code insert(List)}
 * to the direct writer, so the version is initialised, checked and incremented as without {@code @WriteBuffer}. A single buffered store sets the auto values in the
 * calling thread, as the list methods always did.
 * <p>
 * The buffered writer is taken from the config and called directly: with {@code morphium.store()} the InMemoryDriver never reaches it
 * ({@code Morphium.getWriterForClass}). Where a row compares with the direct writer, the control is written into a collection of its own. Documents are read raw.
 * The write buffer of the entities is flushed by the test only (the timeout is far away); the waits poll {@code writeBufferCount()}.
 */
@Tag("core")
public class BufferedVersionAndAutoValuesTest extends MultiDriverTestBase {
    private static final String VERSIONED = "mor184_versioned";
    private static final String VERSIONED_CONTROL = "mor184_versioned_control";
    private static final String VERSIONED_STRING = "mor184_versioned_string";
    private static final String VERSIONED_STRING_CONTROL = "mor184_versioned_string_control";
    private static final String UNBUFFERED = "mor184_versioned_unbuffered";
    private static final String PLAIN = "mor184_plain";
    private static final String AUTO = "mor184_auto";
    private static final String AUTO_CONTROL = "mor184_auto_control";
    private static final String CACHED_BUFFERED = "mor184_cached_buffered";
    private static final String CACHED_DEFAULT = "mor184_cached_default";
    private static final String VERSIONED_LONG = "mor184_versioned_long";
    private static final String CACHED_UNIQUE = "mor184_cached_unique";
    private static final long SENTINEL = 1L;
    // null in $in matches a stored null and a missing field
    private static final Map<String, Object> REPAIR_FILTER = Doc.of("version", Doc.of("$in", java.util.Arrays.asList(0L, null)));

    @Entity(collectionName = VERSIONED)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class VersionedEntity {
        @Id
        public MorphiumId id;
        @Version
        public long version;
        public String name;
        @CreationTime
        public long created;
        @LastChange
        public long changed;

        public VersionedEntity() {
        }

        public VersionedEntity(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = VERSIONED_STRING)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class VersionedStringIdEntity {
        @Id
        public String id;
        @Version
        public long version;
        public String name;

        public VersionedStringIdEntity() {
        }

        public VersionedStringIdEntity(String id, String name) {
            this.id = id;
            this.name = name;
        }
    }

    /** what a 6.x application left in the collection of {@link VersionedEntity}: the version as a plain field that was never set */
    @Entity(collectionName = VERSIONED)
    @NoCache
    public static class DocumentOfTheOldWriter {
        @Id
        public MorphiumId id;
        public long version;
        public String name;

        public DocumentOfTheOldWriter() {
        }

        public DocumentOfTheOldWriter(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = UNBUFFERED)
    @NoCache
    public static class UnbufferedVersionedEntity {
        @Id
        public MorphiumId id;
        @Version
        public long version;
        public String name;

        public UnbufferedVersionedEntity() {
        }

        public UnbufferedVersionedEntity(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = PLAIN)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class PlainEntity {
        @Id
        public MorphiumId id;
        public String name;

        public PlainEntity() {
        }

        public PlainEntity(String name) {
            this.name = name;
        }
    }

    @Entity(collectionName = AUTO)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    @CreationTime
    @LastChange
    @LastAccess
    public static class AutoEntity {
        @Id
        public MorphiumId id;
        public String name;
        @CreationTime
        public long created;
        @LastChange
        public long changed;
        @LastAccess
        public long accessed;
        @AutoSequence(name = "mor184_auto_seq")
        public long seq;

        public AutoEntity() {
        }

        public AutoEntity(String name) {
            this.name = name;
        }
    }

    public abstract static class CachedBase {
        @Id
        public MorphiumId id;
        public String name;
    }

    @Entity(collectionName = CACHED_BUFFERED)
    @Cache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class CachedBufferedEntity extends CachedBase {
    }

    // size 0 is the default: the buffered writer executes every write of this class immediately
    @Entity(collectionName = CACHED_DEFAULT)
    @Cache
    @WriteBuffer
    public static class CachedDefaultEntity extends CachedBase {
    }

    @Entity(collectionName = CACHED_UNIQUE)
    @Cache
    @WriteBuffer
    public static class CachedUniqueEntity extends CachedBase {
        @Index(options = {"unique:1"})
        public String key;

        public CachedUniqueEntity() {
        }

        public CachedUniqueEntity(String name, String key) {
            this.name = name;
            this.key = key;
        }
    }

    @Entity(collectionName = VERSIONED_LONG)
    @NoCache
    @WriteBuffer(size = 1000, timeout = 600000)
    public static class VersionedLongEntity {
        @Id
        public MorphiumId id;
        @Version
        public Long version;
        public String name;
    }

    private static class Outcome<T> implements AsyncOperationCallback<T> {
        final CountDownLatch done = new CountDownLatch(1);
        volatile Throwable error;
        volatile boolean succeeded;

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
            succeeded = true;
            done.countDown();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
            this.error = t;
            done.countDown();
        }

        void await() throws InterruptedException {
            assertTrue(done.await(15, TimeUnit.SECONDS), "the callback was not called");
        }
    }

    private static class Recorder extends MorphiumStorageAdapter<Object> {
        final Map<Object, List<String>> calls = Collections.synchronizedMap(new IdentityHashMap<>());

        private void note(Object o, String what) {
            calls.computeIfAbsent(o, k -> Collections.synchronizedList(new ArrayList<>())).add(what);
        }

        @Override
        public void preStore(Morphium m, Object r, boolean isNew) {
            note(r, "pre isNew=" + isNew);
        }

        @Override
        public void preStore(Morphium m, Map<Object, Boolean> isNew) {
            isNew.forEach((k, v) -> note(k, "pre(map) isNew=" + v));
        }

        @Override
        public void postStore(Morphium m, Object r, boolean isNew) {
            note(r, "post isNew=" + isNew);
        }

        @Override
        public void postStore(Morphium m, Map<Object, Boolean> isNew) {
            isNew.forEach((k, v) -> note(k, "post(map) isNew=" + v));
        }

        List<String> of(Object o) {
            return List.copyOf(calls.getOrDefault(o, List.of()));
        }
    }

    private static Morphium prepare(Morphium m) {
        for (String coll : List.of(VERSIONED, VERSIONED_CONTROL, VERSIONED_STRING, VERSIONED_STRING_CONTROL, UNBUFFERED, PLAIN, AUTO, AUTO_CONTROL, CACHED_BUFFERED,
                CACHED_DEFAULT, VERSIONED_LONG, CACHED_UNIQUE)) {
            DropMongoCommand drop = null;

            try {
                drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll);
                drop.execute();
            } catch (Exception e) {
                // the collection is not there
            } finally {
                if (drop != null) {
                    drop.releaseConnection();
                }
            }
        }

        return m;
    }

    private static boolean isInMem(Morphium m) {
        return m.getDriver() instanceof InMemoryDriver;
    }

    private static BufferedMorphiumWriterImpl buffered(Morphium m) {
        return (BufferedMorphiumWriterImpl) m.getConfig().writerSettings().getBufferedWriter();
    }

    private static MorphiumWriter direct(Morphium m) {
        return m.getConfig().writerSettings().getWriter();
    }

    private static void flushAndWait(Morphium m) {
        BufferedMorphiumWriterImpl bw = buffered(m);
        bw.flush();
        TestUtils.waitForConditionToBecomeTrue(10000, "write buffer did not drain", () -> bw.writeBufferCount() == 0);
        assertTrue(bw.getUnresolvedWrites().isEmpty(), "unresolved buffered writes: " + bw.getUnresolvedWrites().stream().map(u -> String.valueOf(u.getFailure())).toList());
    }

    private static List<Map<String, Object>> rawAll(Morphium m, String collection) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setFilter(Doc.of());

        try {
            return f.execute();
        } finally {
            f.releaseConnection();
        }
    }

    private static Map<String, Object> rawOne(Morphium m, String collection) throws Exception {
        List<Map<String, Object>> docs = rawAll(m, collection);
        assertEquals(1, docs.size(), "documents in " + collection);
        return docs.get(0);
    }

    private static long num(Map<String, Object> doc, String key) {
        return doc.get(key) instanceof Number n ? n.longValue() : 0L;
    }

    /** name to version of every document of the collection */
    private static Map<String, Long> rawVersions(Morphium m, String collection) throws Exception {
        Map<String, Long> ret = new TreeMap<>();

        for (Map<String, Object> doc : rawAll(m, collection)) {
            ret.put(String.valueOf(doc.get("name")), num(doc, "version"));
        }

        return ret;
    }

    private static double stat(Morphium m, StatisticKeys key) {
        Double v = m.getStatistics().get(key.name());
        return v == null ? 0 : v;
    }

    private List<ILoggingEvent> versionWarningsOf(ThrowingRunnable body) throws Exception {
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(BufferedMorphiumWriterImpl.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.list = new CopyOnWriteArrayList<>();
        appender.start();
        logger.addAppender(appender);

        try {
            body.run();
            return appender.list.stream().filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("@Version")).toList();
        } finally {
            logger.detachAppender(appender);
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    // ------------------------------------------------------------------ row 1

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBufferedStoreInitialisesAndIncrementsTheVersion(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Recorder recorder = new Recorder();
            m.addListener(recorder);
            VersionedEntity e = new VersionedEntity("first");
            VersionedEntity control = new VersionedEntity("first");
            buffered(m).store(e, VERSIONED, null);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing is buffered for a class with @Version");
            direct(m).store(control, VERSIONED_CONTROL, null);
            assertEquals(1L, control.version, "control: version after the first store");
            assertEquals(1L, e.version, "version on the entity after the first store");
            assertEquals(1L, num(rawOne(m, VERSIONED), "version"), "version in the database after the first store");

            e.name = "second";
            control.name = "second";
            buffered(m).store(e, VERSIONED, null);
            direct(m).store(control, VERSIONED_CONTROL, null);
            assertEquals(2L, control.version, "control: version after the second store");
            assertEquals(2L, e.version, "version on the entity after the second store");
            Map<String, Object> doc = rawOne(m, VERSIONED);
            assertEquals("second", doc.get("name"));
            assertEquals(2L, num(doc, "version"), "version in the database after the second store");
            assertEquals(recorder.of(control), recorder.of(e), "listener calls as with the direct writer");
        }
    }

    // ------------------------------------------------------------------ row 2

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStaleCopyRaisesAVersionMismatchInTheCallingThread(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            buffered(m).store(new VersionedEntity("seed"), VERSIONED, null);
            flushAndWait(m);
            direct(m).store(new VersionedEntity("seed"), VERSIONED_CONTROL, null);

            VersionedEntity a = m.createQueryFor(VersionedEntity.class, VERSIONED).get();
            VersionedEntity b = m.createQueryFor(VersionedEntity.class, VERSIONED).get();
            VersionedEntity controlA = m.createQueryFor(VersionedEntity.class, VERSIONED_CONTROL).get();
            VersionedEntity controlB = m.createQueryFor(VersionedEntity.class, VERSIONED_CONTROL).get();
            assertNotNull(a, "seed of the buffered writer");
            assertNotNull(controlA, "seed of the direct writer");

            a.name = "value of A";
            controlA.name = "value of A";
            buffered(m).store(a, VERSIONED, null);
            flushAndWait(m);
            direct(m).store(controlA, VERSIONED_CONTROL, null);

            b.name = "value of B";
            controlB.name = "value of B";
            RuntimeException expected = assertThrows(RuntimeException.class, () -> direct(m).store(controlB, VERSIONED_CONTROL, null), "control: stale copy");
            assertInstanceOf(VersionMismatchException.class, expected, "control: stale copy");
            RuntimeException thrown = assertThrows(RuntimeException.class, () -> buffered(m).store(b, VERSIONED, null), "stale copy through the buffered writer");
            assertEquals(expected.getClass(), thrown.getClass(), "same exception as the direct writer");
            flushAndWait(m);

            assertEquals(rawVersions(m, VERSIONED_CONTROL), rawVersions(m, VERSIONED), "document as with the direct writer");
            assertEquals(Map.of("value of A", 2L), rawVersions(m, VERSIONED), "the document keeps the values of A");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStaleCopyReportsAVersionMismatchToTheCallback(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            buffered(m).store(new VersionedEntity("seed"), VERSIONED, null);
            flushAndWait(m);
            direct(m).store(new VersionedEntity("seed"), VERSIONED_CONTROL, null);

            VersionedEntity a = m.createQueryFor(VersionedEntity.class, VERSIONED).get();
            VersionedEntity b = m.createQueryFor(VersionedEntity.class, VERSIONED).get();
            VersionedEntity controlA = m.createQueryFor(VersionedEntity.class, VERSIONED_CONTROL).get();
            VersionedEntity controlB = m.createQueryFor(VersionedEntity.class, VERSIONED_CONTROL).get();

            a.name = "value of A";
            controlA.name = "value of A";
            Outcome<VersionedEntity> storedA = new Outcome<>();
            buffered(m).store(a, VERSIONED, storedA);
            flushAndWait(m);
            storedA.await();
            assertTrue(storedA.succeeded, "store of A: " + storedA.error);
            Outcome<VersionedEntity> storedControlA = new Outcome<>();
            direct(m).store(controlA, VERSIONED_CONTROL, storedControlA);
            storedControlA.await();
            assertTrue(storedControlA.succeeded, "control: store of A: " + storedControlA.error);

            b.name = "value of B";
            controlB.name = "value of B";
            Outcome<VersionedEntity> expected = new Outcome<>();
            direct(m).store(controlB, VERSIONED_CONTROL, expected);
            expected.await();
            assertInstanceOf(VersionMismatchException.class, expected.error, "control: stale copy");
            Outcome<VersionedEntity> outcome = new Outcome<>();
            buffered(m).store(b, VERSIONED, outcome);
            flushAndWait(m);
            outcome.await();
            assertNotNull(outcome.error, "stale copy through the buffered writer: the callback got no error");
            assertEquals(expected.error.getClass(), outcome.error.getClass(), "same error as the direct writer");

            assertEquals(rawVersions(m, VERSIONED_CONTROL), rawVersions(m, VERSIONED), "document as with the direct writer");
            assertEquals(Map.of("value of A", 2L), rawVersions(m, VERSIONED), "the document keeps the values of A");
        }
    }

    // ------------------------------------------------------------------ row 3

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aPresetIdWithVersionZeroIsInsertedWithVersionOne(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            VersionedStringIdEntity e = new VersionedStringIdEntity("preset-1", "preset");
            VersionedStringIdEntity control = new VersionedStringIdEntity("preset-1", "preset");
            buffered(m).store(e, VERSIONED_STRING, null);
            flushAndWait(m);
            direct(m).store(control, VERSIONED_STRING_CONTROL, null);

            assertEquals(1L, control.version, "control: version on the entity");
            assertEquals(control.version, e.version, "version on the entity");
            assertEquals(rawVersions(m, VERSIONED_STRING_CONTROL), rawVersions(m, VERSIONED_STRING), "version in the database");
            assertEquals("preset-1", rawOne(m, VERSIONED_STRING).get("_id"));
        }
    }

    // ------------------------------------------------------------------ the documents of 6.x (migration guide, item 21)

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStoredDocumentWithVersionZeroHasToBeSetToOneFirst(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            direct(m).store(new DocumentOfTheOldWriter("written by 6.x"), VERSIONED, null);
            assertEquals(Map.of("written by 6.x", 0L), rawVersions(m, VERSIONED), "the document as the buffered writer of 6.x left it");

            // id and version 0 mean "new" to the direct writer: an insert, and the document exists
            VersionedEntity e = m.createQueryFor(VersionedEntity.class, VERSIONED).get();
            e.name = "changed";
            RuntimeException rejected = assertThrows(RuntimeException.class, () -> buffered(m).store(e, VERSIONED, null), "store of a document with version 0");
            assertTrue(String.valueOf(rejected.getMessage()).toLowerCase().contains("duplicate"), "a duplicate key: " + rejected);
            assertEquals(Map.of("written by 6.x", 0L), rawVersions(m, VERSIONED), "the document is unchanged");

            repairVersions(m, VERSIONED);

            VersionedEntity repaired = m.createQueryFor(VersionedEntity.class, VERSIONED).get();
            assertEquals(1L, repaired.version, "version after the repair");
            repaired.name = "changed";
            buffered(m).store(repaired, VERSIONED, null);
            assertEquals(2L, repaired.version, "version on the entity");
            assertEquals(Map.of("changed", 2L), rawVersions(m, VERSIONED), "version in the database");
        }
    }

    /** the statement of the migration guide: db.coll.updateMany({version: {$in: [0, null]}}, {$set: {version: 1}}) */
    private static void repairVersions(Morphium m, String collection) throws Exception {
        UpdateMongoCommand repair = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection);

        try {
            repair.addUpdate(REPAIR_FILTER, Doc.of("$set", Doc.of("version", 1L)), null, false, true, null, null, null);
            repair.execute();
        } finally {
            repair.releaseConnection();
        }
    }

    private static void rawInsert(Morphium m, String collection, Map<String, Object> doc) throws Exception {
        InsertMongoCommand insert = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection);

        try {
            insert.setDocuments(List.of(doc));
            insert.execute();
        } finally {
            insert.releaseConnection();
        }
    }

    /**
     * A {@code @Version Long} field that 6.x wrote as null, and a document from before the class had the field: the direct writer reads both as version 0, so they are
     * "new" to it like a stored 0, and the repair has to reach all three.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStoredDocumentWithoutAVersionHasToBeSetToOneFirst(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Map<String, Object> withNull = new LinkedHashMap<>();
            withNull.put("_id", new MorphiumId());
            withNull.put("name", "version null");
            withNull.put("version", null);
            rawInsert(m, VERSIONED_LONG, withNull);
            Map<String, Object> withoutField = new LinkedHashMap<>();
            withoutField.put("_id", new MorphiumId());
            withoutField.put("name", "no version field");
            rawInsert(m, VERSIONED_LONG, withoutField);
            Map<String, Object> withZero = new LinkedHashMap<>();
            withZero.put("_id", new MorphiumId());
            withZero.put("name", "version zero");
            withZero.put("version", 0L);
            rawInsert(m, VERSIONED_LONG, withZero);
            List<String> names = List.of("no version field", "version null", "version zero");
            assertEquals(3, rawAll(m, VERSIONED_LONG).size(), "documents in " + VERSIONED_LONG);
            assertTrue(rawAll(m, VERSIONED_LONG).stream().anyMatch(d -> !d.containsKey("version")), "one document has no version field");

            for (String name : names) {
                VersionedLongEntity e = m.createQueryFor(VersionedLongEntity.class, VERSIONED_LONG).f("name").eq(name).get();
                assertNotNull(e, name);
                RuntimeException rejected = assertThrows(RuntimeException.class, () -> buffered(m).store(e, VERSIONED_LONG, null), "before the repair: " + name);
                assertTrue(String.valueOf(rejected.getMessage()).toLowerCase().contains("duplicate"), name + ", a duplicate key: " + rejected);
            }

            repairVersions(m, VERSIONED_LONG);
            assertEquals(Map.of("no version field", 1L, "version null", 1L, "version zero", 1L), rawVersions(m, VERSIONED_LONG), "versions after the repair");

            for (String name : names) {
                VersionedLongEntity e = m.createQueryFor(VersionedLongEntity.class, VERSIONED_LONG).f("name").eq(name).get();
                buffered(m).store(e, VERSIONED_LONG, null);
                assertEquals(2L, e.version, "after the repair, version on the entity: " + name);
            }

            assertEquals(Map.of("no version field", 2L, "version null", 2L, "version zero", 2L), rawVersions(m, VERSIONED_LONG), "versions after the stores");
        }
    }

    // ------------------------------------------------------------------ row 4

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storeListOfVersionedEntitiesGoesToTheDirectWriter(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            List<VersionedEntity> lst = List.of(new VersionedEntity("a"), new VersionedEntity("b"), new VersionedEntity("c"));
            List<VersionedEntity> control = List.of(new VersionedEntity("a"), new VersionedEntity("b"), new VersionedEntity("c"));
            buffered(m).store(lst, VERSIONED, (AsyncOperationCallback<VersionedEntity>) null);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing stays in the buffer");
            direct(m).store(control, VERSIONED_CONTROL, (AsyncOperationCallback<VersionedEntity>) null);
            assertEquals(Map.of("a", 1L, "b", 1L, "c", 1L), rawVersions(m, VERSIONED_CONTROL), "control: versions after the first store");
            assertEquals(rawVersions(m, VERSIONED_CONTROL), rawVersions(m, VERSIONED), "versions in the database after the first store");
            assertEquals(control.stream().map(c -> c.version).toList(), lst.stream().map(c -> c.version).toList(), "versions on the entities after the first store");

            buffered(m).store(lst, VERSIONED, (AsyncOperationCallback<VersionedEntity>) null);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing stays in the buffer");
            direct(m).store(control, VERSIONED_CONTROL, (AsyncOperationCallback<VersionedEntity>) null);
            assertEquals(Map.of("a", 2L, "b", 2L, "c", 2L), rawVersions(m, VERSIONED_CONTROL), "control: versions after the second store");
            assertEquals(rawVersions(m, VERSIONED_CONTROL), rawVersions(m, VERSIONED), "versions in the database after the second store");
            assertEquals(control.stream().map(c -> c.version).toList(), lst.stream().map(c -> c.version).toList(), "versions on the entities after the second store");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void insertListOfVersionedEntitiesGoesToTheDirectWriter(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            List<VersionedEntity> lst = List.of(new VersionedEntity("a"), new VersionedEntity("b"));
            List<VersionedEntity> control = List.of(new VersionedEntity("a"), new VersionedEntity("b"));
            buffered(m).insert(lst, VERSIONED, (AsyncOperationCallback<VersionedEntity>) null);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing stays in the buffer");
            direct(m).insert(control, VERSIONED_CONTROL, (AsyncOperationCallback<VersionedEntity>) null);
            assertEquals(Map.of("a", 1L, "b", 1L), rawVersions(m, VERSIONED_CONTROL), "control: versions");
            assertEquals(rawVersions(m, VERSIONED_CONTROL), rawVersions(m, VERSIONED), "versions in the database");
            assertEquals(control.stream().map(c -> c.version).toList(), lst.stream().map(c -> c.version).toList(), "versions on the entities");

            // insert(List, callback) without a collection name
            List<VersionedStringIdEntity> defaultCollection = List.of(new VersionedStringIdEntity("ins-1", "x"), new VersionedStringIdEntity("ins-2", "y"));
            buffered(m).insert(defaultCollection, null);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing stays in the buffer");
            assertEquals(Map.of("x", 1L, "y", 1L), rawVersions(m, VERSIONED_STRING), "versions of insert(List, callback)");
        }
    }

    // ------------------------------------------------------------------ row 5

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aClassWithoutVersionIsStillBuffered(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            buffered(m).store(new PlainEntity("buffered"), PLAIN, null);
            assertTrue(buffered(m).writeBufferCount() > 0, "the store is in the buffer");
            assertTrue(rawAll(m, PLAIN).isEmpty(), "nothing is written before the flush");
            flushAndWait(m);
            assertEquals("buffered", rawOne(m, PLAIN).get("name"));
        }
    }

    // ------------------------------------------------------------------ row 6

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theHandOverIsLoggedOncePerClass(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            List<ILoggingEvent> warnings = versionWarningsOf(() -> {
                VersionedEntity e = new VersionedEntity("first");
                buffered(m).store(e, VERSIONED, null);
                buffered(m).store(e, VERSIONED, null);
                buffered(m).insert(new VersionedEntity("second"), VERSIONED, null);
                buffered(m).store(List.of(new VersionedEntity("third")), VERSIONED, (AsyncOperationCallback<VersionedEntity>) null);
                buffered(m).store(new VersionedStringIdEntity("warn-1", "other class"), VERSIONED_STRING, null);
                buffered(m).store(new PlainEntity("no version"), PLAIN, null);
                flushAndWait(m);
            });
            List<String> messages = warnings.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertEquals(2, messages.size(), "one warning per class with @Version: " + messages);
            assertEquals(1, messages.stream().filter(s -> s.contains(VersionedEntity.class.getName())).count(), messages.toString());
            assertEquals(1, messages.stream().filter(s -> s.contains(VersionedStringIdEntity.class.getName())).count(), messages.toString());
        }
    }

    // ------------------------------------------------------------------ row 7

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBufferedSingleStoreSetsTheAutoValues(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            AutoEntity e = new AutoEntity("auto");
            AutoEntity control = new AutoEntity("auto");
            direct(m).store(control, AUTO_CONTROL, null);
            assertTrue(control.created != 0, "control: @CreationTime set");
            assertTrue(control.changed != 0, "control: @LastChange set");
            assertTrue(control.seq != 0, "control: @AutoSequence set");
            assertEquals(0L, control.accessed, "control: @LastAccess is not set by a store");

            buffered(m).store(e, AUTO, null);
            // set in the calling thread, before the flush
            assertTrue(e.created != 0, "@CreationTime set by the first buffered store");
            assertTrue(e.changed != 0, "@LastChange set by the first buffered store");
            assertTrue(e.seq != 0, "@AutoSequence set by the first buffered store");
            assertNotEquals(control.seq, e.seq, "a sequence value of its own");
            assertEquals(0L, e.accessed, "@LastAccess is not set by a store");
            flushAndWait(m);
            Map<String, Object> doc = rawOne(m, AUTO);
            assertEquals(e.created, num(doc, "created"), "@CreationTime in the database");
            assertEquals(e.changed, num(doc, "changed"), "@LastChange in the database");
            assertEquals(e.seq, num(doc, "seq"), "@AutoSequence in the database");
            assertEquals(0L, num(doc, "accessed"), "@LastAccess in the database");

            long created = e.created;
            long controlCreated = control.created;
            long seq = e.seq;
            e.changed = SENTINEL;
            control.changed = SENTINEL;
            e.name = "auto, second store";
            control.name = "auto, second store";
            direct(m).store(control, AUTO_CONTROL, null);
            assertNotEquals(SENTINEL, control.changed, "control: @LastChange moves on the second store");
            assertEquals(controlCreated, control.created, "control: @CreationTime stays");

            buffered(m).store(e, AUTO, null);
            assertNotEquals(SENTINEL, e.changed, "@LastChange moves on the second buffered store");
            assertEquals(created, e.created, "@CreationTime stays");
            assertEquals(seq, e.seq, "@AutoSequence stays");
            flushAndWait(m);
            doc = rawOne(m, AUTO);
            assertEquals("auto, second store", doc.get("name"));
            assertEquals(e.changed, num(doc, "changed"), "@LastChange in the database after the second store");
            assertEquals(created, num(doc, "created"), "@CreationTime in the database after the second store");
            assertEquals(seq, num(doc, "seq"), "@AutoSequence in the database after the second store");
            assertEquals(0L, num(doc, "accessed"), "@LastAccess in the database after the second store");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBufferedSingleInsertSetsTheAutoValues(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            AutoEntity e = new AutoEntity("auto");
            AutoEntity control = new AutoEntity("auto");
            direct(m).insert(control, AUTO_CONTROL, null);
            assertTrue(control.created != 0, "control: @CreationTime set");
            assertTrue(control.changed != 0, "control: @LastChange set");
            assertTrue(control.seq != 0, "control: @AutoSequence set");
            assertEquals(0L, control.accessed, "control: @LastAccess is not set by an insert");

            buffered(m).insert(e, AUTO, null);
            assertTrue(e.created != 0, "@CreationTime set by the buffered insert");
            assertTrue(e.changed != 0, "@LastChange set by the buffered insert");
            assertTrue(e.seq != 0, "@AutoSequence set by the buffered insert");
            assertEquals(0L, e.accessed, "@LastAccess is not set by an insert");
            flushAndWait(m);
            Map<String, Object> doc = rawOne(m, AUTO);
            assertEquals(e.created, num(doc, "created"), "@CreationTime in the database");
            assertEquals(e.changed, num(doc, "changed"), "@LastChange in the database");
            assertEquals(e.seq, num(doc, "seq"), "@AutoSequence in the database");
        }
    }

    // ------------------------------------------------------------------ row 8

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void noAutoValuesWhenTheyAreOffForTheThread(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            m.disableAutoValuesForThread();

            try {
                AutoEntity control = new AutoEntity("off");
                direct(m).store(control, AUTO_CONTROL, null);
                assertEquals(List.of(0L, 0L, 0L, 0L), List.of(control.created, control.changed, control.accessed, control.seq), "control: created, changed, accessed, seq");

                AutoEntity stored = new AutoEntity("off, store");
                buffered(m).store(stored, AUTO, null);
                AutoEntity inserted = new AutoEntity("off, insert");
                buffered(m).insert(inserted, AUTO, null);
                flushAndWait(m);
                assertEquals(List.of(0L, 0L, 0L, 0L), List.of(stored.created, stored.changed, stored.accessed, stored.seq), "store: created, changed, accessed, seq");
                assertEquals(List.of(0L, 0L, 0L, 0L), List.of(inserted.created, inserted.changed, inserted.accessed, inserted.seq), "insert: created, changed, accessed, seq");

                List<Map<String, Object>> docs = rawAll(m, AUTO);
                assertEquals(2, docs.size(), "documents in " + AUTO);

                for (Map<String, Object> doc : docs) {
                    assertEquals(List.of(0L, 0L, 0L, 0L), List.of(num(doc, "created"), num(doc, "changed"), num(doc, "accessed"), num(doc, "seq")),
                            "database, " + doc.get("name") + ": created, changed, accessed, seq");
                }
            } finally {
                m.enableAutoValuesForThread();
            }
        }
    }

    // ------------------------------------------------------------------ row 9

    /** all names of the collection, read through a query of the class, and so through the cache where the driver uses one */
    private static <T extends CachedBase> List<String> names(Morphium m, Class<T> type) {
        return m.createQueryFor(type).asList().stream().map(c -> c.name).toList();
    }

    /** stores a first value and reads it twice; the second read comes from the cache (the InMemoryDriver never reads from it) */
    private static <T extends CachedBase> void storeAndReadIntoTheCache(Morphium m, T o) {
        o.name = "old";
        buffered(m).store(o, null, null);
        flushAndWait(m);
        assertNotNull(o.id, "id after the first store");
        assertEquals(List.of("old"), names(m, o.getClass()), "first read");
        double hits = stat(m, StatisticKeys.CHITS);
        assertEquals(List.of("old"), names(m, o.getClass()), "second read");
        assertEquals(!isInMem(m), stat(m, StatisticKeys.CHITS) > hits, "the second read is served from the cache (never with the InMemoryDriver)");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCacheIsClearedByTheFlushOfABufferedStore(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            CachedBufferedEntity o = new CachedBufferedEntity();
            storeAndReadIntoTheCache(m, o);

            o.name = "new";
            buffered(m).store(o, null, null);
            assertTrue(buffered(m).writeBufferCount() > 0, "the store is in the buffer");
            // not in the database yet either
            assertEquals(List.of("old"), names(m, CachedBufferedEntity.class), "read before the flush");
            flushAndWait(m);
            assertEquals("new", rawOne(m, CACHED_BUFFERED).get("name"));
            assertEquals(List.of("new"), names(m, CachedBufferedEntity.class), "read after the flush");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCacheIsClearedByAStoreThatIsExecutedImmediately(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            CachedDefaultEntity o = new CachedDefaultEntity();
            storeAndReadIntoTheCache(m, o);

            o.name = "new";
            buffered(m).store(o, null, null);
            assertEquals(0, buffered(m).writeBufferCount(), "the default @WriteBuffer does not buffer");
            assertEquals("new", rawOne(m, CACHED_DEFAULT).get("name"));
            assertEquals(List.of("new"), names(m, CachedDefaultEntity.class), "read after the store");
        }
    }

    /**
     * The outcome of a write that failed is unknown (the connection may be lost after the request was sent), so the cache is cleared after the attempt as well, as the
     * flush does it. Here the store is rejected by a unique index; the read after it must not come from the cache.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theCacheIsClearedByAnImmediateStoreThatFails(Morphium m) throws Exception {
        try (m) {
            Assumptions.assumeFalse(isInMem(m), "the InMemoryDriver never reads from the cache, there is nothing to see");
            prepare(m);
            m.ensureIndicesFor(CachedUniqueEntity.class);
            CachedUniqueEntity a = new CachedUniqueEntity("a", "key 1");
            CachedUniqueEntity b = new CachedUniqueEntity("b", "key 2");
            buffered(m).store(a, null, null);
            buffered(m).store(b, null, null);
            flushAndWait(m);
            assertEquals(List.of("a", "b"), names(m, CachedUniqueEntity.class).stream().sorted().toList(), "first read");
            double hits = stat(m, StatisticKeys.CHITS);
            assertEquals(List.of("a", "b"), names(m, CachedUniqueEntity.class).stream().sorted().toList(), "second read");
            assertTrue(stat(m, StatisticKeys.CHITS) > hits, "the second read is served from the cache");

            b.key = "key 1";
            Outcome<CachedUniqueEntity> outcome = new Outcome<>();
            buffered(m).store(b, null, outcome);
            outcome.await();
            assertNotNull(outcome.error, "the store that violates the unique index fails");
            BufferedMorphiumWriterImpl bw = buffered(m);
            assertEquals(1, bw.getUnresolvedWrites().size(), "unresolved writes");
            bw.getUnresolvedWrites().forEach(bw::discardUnresolvedWrite);

            hits = stat(m, StatisticKeys.CHITS);
            assertEquals(List.of("a", "b"), names(m, CachedUniqueEntity.class).stream().sorted().toList(), "read after the failed store");
            assertEquals(hits, stat(m, StatisticKeys.CHITS), "the read after the failed store is not served from the cache");
        }
    }

    // ------------------------------------------------------------------ row 10

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void insertOfAVersionedEntityGoesToTheDirectWriter(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            Recorder recorder = new Recorder();
            m.addListener(recorder);
            VersionedEntity e = new VersionedEntity("inserted");
            VersionedEntity control = new VersionedEntity("inserted");
            buffered(m).insert(e, VERSIONED, null);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing stays in the buffer");
            direct(m).insert(control, VERSIONED_CONTROL, null);

            assertEquals(1L, control.version, "control: version");
            assertEquals(control.version, e.version, "version on the entity");
            assertTrue(control.created != 0 && control.changed != 0, "control: auto values set");
            assertTrue(e.created != 0, "@CreationTime set");
            assertTrue(e.changed != 0, "@LastChange set");
            Map<String, Object> doc = rawOne(m, VERSIONED);
            assertEquals(1L, num(doc, "version"), "version in the database");
            assertEquals(e.created, num(doc, "created"), "@CreationTime in the database");
            assertEquals(e.changed, num(doc, "changed"), "@LastChange in the database");
            assertEquals(recorder.of(control), recorder.of(e), "listener calls as with the direct writer");
        }
    }

    // ------------------------------------------------------------------ row 11

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storeThroughThePublicApiTwice(Morphium m) throws Exception {
        try (m) {
            // the InMemoryDriver never gets the buffered writer from Morphium.getWriterForClass
            Assumptions.assumeFalse(isInMem(m), "pooled driver only");
            prepare(m);
            VersionedEntity e = new VersionedEntity("first");
            m.store(e);
            e.name = "second";
            m.store(e);
            flushAndWait(m);

            assertEquals(2L, e.version, "version on the entity");
            assertEquals(Map.of("second", 2L), rawVersions(m, VERSIONED), "version in the database");
        }
    }

    // ------------------------------------------------------------------ row 12

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aMixedListGoesToTheDirectWriterAsAWhole(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            PlainEntity plain = new PlainEntity("mixed, plain");
            VersionedEntity versioned = new VersionedEntity("mixed, versioned");
            List<Object> lst = List.of(plain, versioned);
            storeList(buffered(m), lst);
            assertEquals(0, buffered(m).writeBufferCount(), "nothing stays in the buffer");

            assertEquals(1L, versioned.version, "version on the entity");
            assertEquals(Map.of("mixed, versioned", 1L), rawVersions(m, VERSIONED), "the versioned entity in its collection");
            assertEquals("mixed, plain", rawOne(m, PLAIN).get("name"), "the plain entity in its collection");
        }
    }

    /** store(List) without a collection name and without a callback; the type variable keeps the call from matching store(T) */
    private static <T> void storeList(MorphiumWriter writer, List<T> lst) {
        AsyncOperationCallback<T> none = null;
        writer.store(lst, null, none);
    }

    // ------------------------------------------------------------------ row 13

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storeBufferedOfAVersionedClassWithoutWriteBuffer(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            UnbufferedVersionedEntity e = new UnbufferedVersionedEntity("first");
            m.storeBuffered(e);
            flushAndWait(m);
            assertEquals(1L, e.version, "version on the entity after the first store");
            assertEquals(Map.of("first", 1L), rawVersions(m, UNBUFFERED), "version in the database after the first store");

            e.name = "second";
            m.storeBuffered(e);
            flushAndWait(m);
            assertEquals(2L, e.version, "version on the entity after the second store");
            assertEquals(Map.of("second", 2L), rawVersions(m, UNBUFFERED), "version in the database after the second store");
        }
    }

    // ------------------------------------------------------------------ row 14

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aHandOverDoesNotCountAsACachedWrite(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            double before = stat(m, StatisticKeys.WRITES_CACHED);
            VersionedEntity e = new VersionedEntity("stored");
            buffered(m).store(e, VERSIONED, null);
            buffered(m).store(e, VERSIONED, null);
            buffered(m).insert(new VersionedEntity("inserted"), VERSIONED, null);
            buffered(m).store(List.of(new VersionedEntity("stored list")), VERSIONED, (AsyncOperationCallback<VersionedEntity>) null);
            buffered(m).insert(List.of(new VersionedEntity("inserted list")), VERSIONED, (AsyncOperationCallback<VersionedEntity>) null);
            flushAndWait(m);
            assertEquals(before, stat(m, StatisticKeys.WRITES_CACHED), "WRITES_CACHED after five hand-overs");

            buffered(m).store(new PlainEntity("buffered"), PLAIN, null);
            flushAndWait(m);
            assertEquals(before + 1, stat(m, StatisticKeys.WRITES_CACHED), "WRITES_CACHED after one buffered store");
        }
    }
}
