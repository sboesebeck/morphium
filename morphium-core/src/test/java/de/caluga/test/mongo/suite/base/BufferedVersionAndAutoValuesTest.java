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
    private static final long SENTINEL = 1L;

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
                CACHED_DEFAULT)) {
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

    // ------------------------------------------------------------------ row 1

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aBufferedStoreWritesTheVersionAsAPlainFieldToday(Morphium m) throws Exception {
        try (m) {
            prepare(m);
            VersionedEntity e = new VersionedEntity("first");
            buffered(m).store(e, VERSIONED, null);
            flushAndWait(m);
            assertEquals(0L, e.version, "version on the entity after the first store");
            assertEquals(0L, num(rawOne(m, VERSIONED), "version"), "version in the database after the first store");

            e.name = "second";
            buffered(m).store(e, VERSIONED, null);
            flushAndWait(m);
            assertEquals(0L, e.version, "version on the entity after the second store");
            Map<String, Object> doc = rawOne(m, VERSIONED);
            assertEquals("second", doc.get("name"));
            assertEquals(0L, num(doc, "version"), "version in the database after the second store");
        }
    }
}
