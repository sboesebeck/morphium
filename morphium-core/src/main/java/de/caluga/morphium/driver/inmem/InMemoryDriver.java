package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.bson.BinaryData;
import org.bson.types.Binary;
import de.caluga.morphium.MorphiumException;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import java.security.NoSuchAlgorithmException;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Pattern;
import java.math.BigInteger;
import java.math.BigDecimal;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import javax.net.ssl.SSLContext;

import org.bson.types.ObjectId;
import de.caluga.morphium.json.JsonParseException;
import de.caluga.morphium.json.JsonParser;
import org.openjdk.jol.vm.VM;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.Collation;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.Utils;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.aggregation.ExprPaths;
import de.caluga.morphium.annotations.Driver;
import de.caluga.morphium.driver.CommandStatus;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.FunctionNotSupportedException;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.LogRedaction;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.MorphiumTransactionContext;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.SingleBatchCursor;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.bulk.BulkRequest;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.bulk.DeleteBulkRequest;
import de.caluga.morphium.driver.bulk.InsertBulkRequest;
import de.caluga.morphium.driver.bulk.UpdateBulkRequest;
import de.caluga.morphium.driver.commands.AbortTransactionCommand;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.ClearCollectionCommand;
import de.caluga.morphium.driver.commands.CollStatsCommand;
import de.caluga.morphium.driver.commands.CommitTransactionCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.CurrentOpCommand;
import de.caluga.morphium.driver.commands.DbStatsCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.DropIndexesCommand;
import de.caluga.morphium.driver.commands.ExplainCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.GetMoreMongoCommand;
import de.caluga.morphium.driver.commands.HelloCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.commands.ListDatabasesCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.commands.RenameCollectionCommand;
import de.caluga.morphium.driver.commands.ReplicastStatusCommand;
import de.caluga.morphium.driver.commands.ShutdownCommand;
import de.caluga.morphium.driver.commands.StepDownCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.WriteReplyErrors;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.commands.auth.CreateRoleAdminCommand;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.commands.auth.SaslAuthCommand;
import de.caluga.morphium.driver.commands.auth.X509AuthCommand;
import de.caluga.morphium.driver.wire.AtomicDecimal;
import de.caluga.morphium.driver.wire.HelloResult;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.ObjectMapperImpl;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ClassInfoList;
import io.github.classgraph.ScanResult;

/**
 * User: Stephan Bösebeck
 * Date: 28.11.15
 * Time: 23:25
 * <p>
 * InMemory implementation of the MorphiumDriver interface. can be used for
 * testing or caching. Does not cover all
 * functionality yet.
 * <p>
 * <b>The stored form (#336).</b> The driver stores and compares values in the form a wire driver reads back from MongoDB. Four entry points take values of any caller and
 * send them through {@code BsonEncoder} and {@code BsonDecoder} first: {@link #sendCommand(MongoCommand)} (every command object, and with it Morphium), the bulk context of
 * {@link #createBulkContext}, the typed aggregation ({@link InMemAggregator}) and {@link #watch(WatchCommand)}. Every other public method that takes documents
 * ({@code find}, {@code insert}, {@code store}, {@code update}, {@code delete}, {@code findAndOneAndUpdate}, {@code createIndex}, the {@code runCommand} handlers, ...)
 * does <b>not</b> normalise: <em>its caller supplies the encoded form</em>, that is values as the decoder returns them. PoppyDB calls them with what it read from the wire.
 * Application code and tests use the command objects. {@code StoredFormEntryGuardTest} lists every public method on one of the two sides.
 */
@SuppressWarnings({ "WeakerAccess", "EmptyMethod", "BusyWait" })
@Driver(name = "InMemDriver", description = "in memory driver for simple test")
public class InMemoryDriver implements MorphiumDriver, MongoConnection {
    private final AtomicBoolean unknownLocaleLogged = new AtomicBoolean();

    private final Logger log = LoggerFactory.getLogger(InMemoryDriver.class);
    public final static String driverName = "InMemDriver";

    @Override
    public int getLocalThreshold() {
        return 0;
    }

    @Override
    public void setLocalThreshold(int threshold) {
    }

    // DBName => Collection => List of documents
    // By default, every InMemoryDriver instance is isolated (does not share state).
    // If you want sharing between Morphium instances, enable it via
    // `cfg.driverSettings().setInMemorySharedDatabases(true)` which reuses the SAME driver instance.
    private final Map<String, Map<String, List<Map<String, Object>>>> database = new ConcurrentHashMap<>();
    /** databases that were dropped, with the dump directories that know it already (#700) */
    private final Map<String, Set<Path>> droppedDatabases = new ConcurrentHashMap<>();
    // Databases skipped or failed during the last dumpAllToDirectory pass (#551).
    private volatile List<String> lastDumpSkippedDatabases = List.of();
    // ReadWriteLocks per collection for fine-grained concurrency control
    private final Map<String, java.util.concurrent.locks.ReadWriteLock> collectionLocks = new ConcurrentHashMap<>();
    private int idleSleepTime = 20;
    /**
     * index definitions by db and collection name
     * DB -> Collection -> List of Map Index defintion (field -> 1/-1/hashed)
     */
    private final Map<String, Map<String, List<Map<String, Object>>>> indicesByDbCollection = new ConcurrentHashMap<>();

    /**
     * Read-path index usage counters (Phase B1, Task 3) - incremented once per {@code find}/
     * {@code count} call, based on whether the final candidate selection used a
     * {@link CollectionIndexStore}-backed {@link IndexPlanner} plan ({@code indexHits}) or fell
     * back to a full collection scan ({@code fullScans}). Package-private for tests; seed for a
     * later {@code explain()}. Not atomic - see {@link #getDataFromIndex} for why that's
     * acceptable for now.
     */
    long fullScans;
    long indexHits;

    /**
     * Read-path sort counter (Phase B1, Task 6) - incremented once per {@code find} call whose
     * {@code sort} was served directly from a {@link CollectionIndexStore} index in index order
     * ({@link #planIndexOrderedIterator}), instead of the in-memory {@code List.sort} fallback.
     * Independent of {@link #fullScans}/{@link #indexHits}, which continue to reflect whether the
     * FILTER itself used an index - a sort can use the index-order fast path even when the filter
     * fell back to a full scan (the index-order iterator then simply stands in for "every
     * document", visited in index order instead of collection order).
     */
    long indexSorts;

    /**
     * Slow-query log threshold in milliseconds (Phase C, Task 6 - "Slow-Query-Metriken"):
     * {@code find}/{@code count}/{@code aggregate} calls whose own execution takes at least this
     * long get a WARN log line (namespace, sanitized filter shape, plan stage, docs examined) and
     * bump {@link #slowQueries} (+ the matching per-stage counter below). Configurable via the
     * {@code morphium.inmem.slowQueryThresholdMs} system property (read once at class-load time as
     * the default for every new driver instance); {@link #setSlowQueryThresholdMillis} overrides it
     * per instance, primarily for tests that want every query to qualify.
     */
    private static final long DEFAULT_SLOW_QUERY_THRESHOLD_MS =
            Long.getLong("morphium.inmem.slowQueryThresholdMs", 100L);
    private volatile long slowQueryThresholdMillis = DEFAULT_SLOW_QUERY_THRESHOLD_MS;

    /**
     * Slow-query counters (Phase C, Task 6), exposed via {@link #getStats()}. {@link #slowQueries}
     * is the total count; {@link #slowQueriesCollScan}/{@link #slowQueriesIxscan} split that total
     * by the winning plan's stage at the time the slow call was recorded - same COLLSCAN/IXSCAN
     * vocabulary as {@code explain()}'s {@code winningPlan.stage}.
     */
    long slowQueries;
    long slowQueriesCollScan;
    long slowQueriesIxscan;

    public long getSlowQueryThresholdMillis() {
        return slowQueryThresholdMillis;
    }

    /** Test/ops hook: override the slow-query threshold for this driver instance. */
    public void setSlowQueryThresholdMillis(long slowQueryThresholdMillis) {
        this.slowQueryThresholdMillis = slowQueryThresholdMillis;
    }

    /**
     * Read-only snapshot of this driver's query-planning and slow-query counters (Phase C, Task 6).
     * Not atomic across keys - same caveat as the individual counters it reads (see
     * {@link #fullScans}'s Javadoc) - good enough for monitoring/diagnostics, not for billing.
     */
    public Map<String, Object> getStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("fullScans", fullScans);
        stats.put("indexHits", indexHits);
        stats.put("indexSorts", indexSorts);
        stats.put("slowQueries", slowQueries);
        stats.put("slowQueriesCollScan", slowQueriesCollScan);
        stats.put("slowQueriesIxscan", slowQueriesIxscan);
        stats.put("slowQueryThresholdMillis", slowQueryThresholdMillis);
        return stats;
    }

    /**
     * Sanitizes a query/filter down to its structural "shape" for safe logging: every {@link Map}
     * key (field name or {@code $}-operator alike) is preserved, every scalar leaf value is
     * replaced with {@code "?"}, and {@link List} elements are sanitized element-wise (so e.g. an
     * {@code $in} array's length is visible but its values are not). Used exclusively by the
     * slow-query WARN below - never logs an actual filter value.
     */
    private static Object sanitizeQueryShape(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> shape = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : map.entrySet()) {
                shape.put(String.valueOf(e.getKey()), sanitizeQueryShape(e.getValue()));
            }
            return shape;
        }
        if (value instanceof List<?> list) {
            List<Object> shape = new ArrayList<>(list.size());
            for (Object o : list) {
                shape.add(sanitizeQueryShape(o));
            }
            return shape;
        }
        return "?";
    }

    /**
     * Records a {@code find}/{@code count}/{@code aggregate} call's timing against
     * {@link #slowQueryThresholdMillis}; below the threshold this is a no-op. On a hit, increments
     * {@link #slowQueries} (+ the per-stage counter matching {@code stage}) and emits a single WARN
     * line carrying the namespace, the query's sanitized shape (see {@link #sanitizeQueryShape}, no
     * values), the winning plan's stage ({@code COLLSCAN}/{@code IXSCAN}), and {@code docsExamined}.
     */
    /** Shared by the find/count and the aggregate variant - both feed the same counters. */
    private void countSlowQuery(String stage) {
        slowQueries++;

        if ("IXSCAN".equals(stage)) {
            slowQueriesIxscan++;
        } else {
            slowQueriesCollScan++;
        }
    }

    private void recordSlowQueryIfNeeded(String db, String collection, Map<String, Object> query,
            String stage, long docsExamined, long elapsedMillis) {
        if (elapsedMillis < slowQueryThresholdMillis) {
            return;
        }

        countSlowQuery(stage);

        if (log.isWarnEnabled()) {
            log.warn("Slow query on {}.{}: tookMs={}, stage={}, docsExamined={}, filterShape={}",
                    db, collection, elapsedMillis, stage, docsExamined,
                    Utils.toJsonString(sanitizeQueryShape(query == null ? Doc.of() : query)));
        }
    }

    /**
     * {@code aggregate}'s slow-query variant of {@link #recordSlowQueryIfNeeded}. {@code stage} and
     * {@code docsExamined} are what {@link #findAggregationInput} actually did for the pipeline's
     * leading {@code $match} (or for the whole collection when there is none) - since #375 the
     * index plan IS the execution, so the line no longer has to flag them as a planner estimate.
     * Logged as "Slow aggregation" rather than "Slow query" so it cannot be mistaken for a slow
     * find/count; the counters are shared. Never lets a diagnostics failure fail the aggregate
     * itself - any exception while building the line is swallowed (logged at debug).
     */
    private void recordAggregateSlowQueryIfNeeded(String db, String collection, List<Map<String, Object>> pipeline,
            String stage, long docsExamined, long elapsedMillis) {
        if (elapsedMillis < slowQueryThresholdMillis) {
            return;
        }

        countSlowQuery(stage);

        if (!log.isWarnEnabled()) {
            return;
        }

        try {
            Map<String, Object> matchFilter = Doc.of();

            if (pipeline != null && !pipeline.isEmpty() && pipeline.get(0).get("$match") instanceof Map<?, ?> m) {
                @SuppressWarnings("unchecked")
                Map<String, Object> filter = (Map<String, Object>) m;
                matchFilter = filter;
            }

            log.warn("Slow aggregation on {}.{}: tookMs={}, stage={}, docsExamined={}, leadingMatch={}",
                    db, collection, elapsedMillis, stage, docsExamined,
                    Utils.toJsonString(sanitizeQueryShape(matchFilter)));
        } catch (Exception e) {
            log.debug("Failed to record slow-aggregate diagnostics for {}.{}", db, collection, e);
        }
    }

    /**
     * One persistent {@link CollectionIndexStore} per collection ({@code db + "." + collection}),
     * replacing Task 3's rebuild-on-miss {@code planIndexCache}/{@code collectionEpoch}. Every
     * mutation path now maintains its collection's store incrementally
     * ({@code onInsert}/{@code onUpdate}/{@code onRemove}) instead of invalidating a cache that
     * gets rebuilt from scratch on the next read - see {@link #getIndexStore} for the lifecycle
     * contract every write path must follow.
     */
    private final Map<String, OwnedIndexStore> indexStoreByCollection = new ConcurrentHashMap<>();

    /**
     * Monotonic per-collection invalidation counter ({@code db + "." + collection}, absent means
     * "never invalidated"), bumped by every {@link #invalidateIndexStore} BEFORE it removes the
     * store. {@link #getIndexStore} reads it before snapshotting the documents in
     * {@link #buildIndexStore} and refuses to publish the build if it changed in between - two
     * callers reach getIndexStore WITHOUT the collection lock (the ExplainCommand path in
     * runCommand and recordAggregateSlowQueryIfNeeded), so their build can race a concurrent
     * write+invalidate and would otherwise publish a pre-mutation snapshot AFTER the invalidate,
     * serving permanently stale data to every later reader (#290). Entries are deliberately never
     * removed (a dropped collection keeps its counter): removal would reopen an ABA window, and
     * the cost is one boxed long per namespace ever invalidated.
     */
    private final ConcurrentHashMap<String, Long> indexStoreEpochByCollection = new ConcurrentHashMap<>();

    /**
     * Companion to {@link #indexStoreEpochByCollection} for the store removals that do NOT go
     * through {@link #invalidateIndexStore}: whole-DB {@link #drop(String, WriteConcern)} and
     * {@link #resetData()} discard stores wholesale (bulk removal - a per-key bump cannot cover
     * collections whose store was not built yet), so they bump this global counter BEFORE the
     * removal instead, with the same publish-fencing contract (#290).
     */
    private final AtomicLong indexStoreDropEpoch = new AtomicLong();

    /**
     * A {@link CollectionIndexStore} together with the data provenance it was built from:
     * either a specific {@link InMemTransactionContext} (the store holds that transaction's
     * cloned documents) or {@link #NO_TRANSACTION} (built from the live database).
     *
     * <p>Store and owner live in ONE map value on purpose. Held in two parallel maps they could
     * not be published atomically, so a concurrent {@link #getIndexStore} on another thread
     * could observe a store whose owner entry was not written yet - or already overwritten by a
     * third thread - and reuse it for the wrong caller. That is exactly the confusion the owner
     * check exists to prevent, so it must not be re-introduced by the bookkeeping itself.
     *
     * <p><b>Reachability note.</b> A context owner is a strong reference to an
     * {@link InMemTransactionContext}, which in turn holds that transaction's whole
     * {@code deepCloneDatabase} snapshot. Commit and abort invalidate the entries they own (see
     * {@link #commitTransaction}/{@link #abortTransaction}), so in normal operation the clone
     * becomes collectable as soon as the transaction ends. An ABANDONED transaction is the
     * exception: if a thread dies or a pooled thread's {@code currentTransaction} ThreadLocal is
     * never cleared, the entry keeps that entire snapshot reachable until some later caller
     * touches the same collection's store and replaces the entry. Bounded (one entry per
     * collection) and unlikely, but larger in footprint than the pre-provenance version, which
     * pinned only the collection's own cloned documents.
     */
    private record OwnedIndexStore(CollectionIndexStore store, Object owner) {
    }

    /**
     * Sentinel {@link OwnedIndexStore#owner} value marking a store built with no transaction
     * active, i.e. one holding live documents. {@code null} is not usable here: it is exactly
     * what {@link #currentTransaction}{@code .get()} returns outside a transaction, so a null
     * owner could not be told apart from "unknown".
     */
    private static final Object NO_TRANSACTION = new Object();


    /**
     * Counts {@link #buildIndexStore} calls - i.e. full, from-scratch {@code addIndex} rebuilds of
     * a collection's persistent index store. Package-private test hook (Phase B1, Task 4): a
     * healthy write-heavy workload builds a collection's store once (or a handful of times, across
     * structural index changes / transaction commits / renames) and then only ever calls
     * incremental {@code onInsert}/{@code onUpdate}/{@code onRemove} - this counter is how a test
     * proves "no full rebuild per write" without reaching into {@link #indexStoreByCollection}
     * directly.
     */
    long indexStoreRebuilds;

    /**
     * Counts documents actually re-checked by {@link #sweepTtlQueue} - one increment per popped
     * queue entry evaluated against its live document, regardless of whether it turned out stale
     * or genuinely due for deletion. Package-private test hook (Phase B2, Task 4): a queue-driven
     * sweep over a large collection with only a handful of due documents must touch O(#due)
     * documents, never scan the whole collection - this counter is how a test proves that without
     * reaching into {@link #ttlQueueByCollection} directly.
     */
    long ttlEntriesChecked;

    /**
     * How many TTL sweep tasks are currently scheduled. {@code ttlExec} carries nothing else, and
     * cancelled tasks leave its queue immediately (setRemoveOnCancelPolicy), so this is exactly
     * the number of live sweeps. Package-private test hook in the same spirit as
     * {@link #ttlEntriesChecked} - scheduleExpire() is reached from two places and a test needs to
     * prove the second one replaces the first instead of adding to it.
     */
    /* package-private */ int scheduledTtlTasks() {
        return ttlExec.getQueue().size();
    }

    /**
     * Counts JOL {@code sizeOf} measurements taken for capped-collection byte-counter bookkeeping
     * (see {@link #cappedOnInsert} and the incoming-batch measurement in {@link #insert}).
     * Package-private test hook (Phase B2, Task 4): the counter-based eviction loop must measure
     * each existing document's size exactly once, at its own insertion, and the incoming batch
     * exactly once per {@code insert} call - never again while evicting older documents to make
     * room. A test can insert a batch that triggers many evictions and assert this counter grew by
     * only the batch size (+1), not by the eviction count.
     */
    long cappedSizeOfCalls;

    /**
     * Counts full, unconditional {@code deepClone(obj)} before-image snapshots taken by
     * {@link #updateInternal} for a single matched document. Package-private test hook (Phase B2,
     * Task 7): a matched document only needs this expensive whole-document snapshot when its
     * before-image can escape the write lock - i.e. when a change-stream subscriber exists for the
     * namespace ({@link #hasSubscribers}) or a transaction is active on the thread (both consumers
     * read the snapshot asynchronously/after rollback, so it must be fully independent of the live
     * document - see {@link #buildPartialBeforeImage} for why a cheaper partial snapshot is unsafe
     * there). Every other matched document takes the cheap {@link #buildPartialBeforeImage} path
     * instead, which never increments this counter - this is how a test proves "no full clone per
     * document" for a plain update with no watchers and no transaction.
     */
    long fullBeforeImageCloneCount;

    /** Public accessor for {@link #fullBeforeImageCloneCount}, for tests outside this package. */
    public long getFullBeforeImageCloneCount() {
        return fullBeforeImageCloneCount;
    }

    private final ThreadLocal<InMemTransactionContext> currentTransaction = new ThreadLocal<>();

    /**
     * Read side: {@link #startTransaction} while it copies the data. Write side: {@link #commitTransaction}. A transaction so never starts on half a commit.
     * Taken before any collection lock, no writer outside a transaction takes it.
     */
    private final java.util.concurrent.locks.ReadWriteLock commitLock = new CollectionLock();

    /**
     * The event field that names the commit an event belongs to, {@code {id, index, count}} (#599). Only a replication watch gets it
     * ({@code poppyReplicationWatch}): a secondary applies the events of a commit as a whole.
     */
    public static final String COMMIT_MARKER = "poppyTxn";

    /** set on the committing thread while its events are built: they are published as one block, see {@link #publishCommit} */
    private final ThreadLocal<CommitScope> committing = new ThreadLocal<>();
    private final AtomicLong commitNumber = new AtomicLong();

    private static final class CommitScope {
        final MorphiumId transactionId;
        final long txnNumber;
        final List<ChangeStreamEventInfo> events = new ArrayList<>();

        CommitScope(MorphiumId transactionId, long txnNumber) {
            this.transactionId = transactionId;
            this.txnNumber = txnNumber;
        }
    }

    /**
     * What a commit did: the change stream sequence of its last event (0 if it emitted none), the number of events and the id they carry as
     * {@code lsid.id}.
     */
    public record CommitResult(long lastSequence, int eventCount, MorphiumId transactionId) {
    }
    private final AtomicLong txn = new AtomicLong();
    private final AtomicLong changeStreamSequence = new AtomicLong();
    /*
     * Locks of the write paths and the order in which they are taken (#607, this is the one place that says it):
     *
     *   roleWriteLock -> commitLock -> dropDatabaseLock -> collection locks (several ones in the order of "db.collection") -> sequenceLock
     *
     * Every write lock of a collection holds the read side of dropDatabaseLock, dropDatabase holds its write side: it takes no
     * collection lock and no write runs beside it, not even one of a collection that is just being created.
     * commitLock is a CollectionLock too, its write side takes the read side of dropDatabaseLock before itself. No thread may write
     * while it holds a read lock (startTransaction only copies under commitLock): it could close a cycle with a waiting dropDatabase.
     *
     * A change stream event gets its sequence and its history entry under the write lock of its collection, so the
     * sequence is the order of the writes. sequenceLock is a leaf, nothing is locked under it.
     *
     * deliveryLock (server mode) is only waited for by a thread that holds none of the locks above, read locks included:
     * DeliveringLock counts them and delivers when the last one is released. A subscriber callback runs under deliveryLock
     * and may take any of them, it may write. It must not wait for another thread to write: that one waits for deliveryLock.
     * Nor should it wait for anything else, every writer of the server waits with it.
     */
    private final java.util.concurrent.locks.Lock roleWriteLock = new DeliveringLock(new ReentrantLock());
    private final ReentrantLock sequenceLock = new ReentrantLock();
    private final java.util.concurrent.locks.ReentrantReadWriteLock dropDatabaseLock = new java.util.concurrent.locks.ReentrantReadWriteLock();
    private final ReentrantLock deliveryLock = new ReentrantLock();
    /** server mode: events that have a sequence and wait for their delivery, in the order of the sequence */
    private final java.util.concurrent.ConcurrentLinkedQueue<ChangeStreamEventInfo> deliveryQueue = new java.util.concurrent.ConcurrentLinkedQueue<>();
    private volatile long deliveredSequence;
    /** the sequence of the last event put into deliveryQueue, written under sequenceLock */
    private volatile long lastQueuedSequence;
    private final ThreadLocal<Publication> publication = ThreadLocal.withInitial(Publication::new);

    /** what one thread holds and has published */
    private static final class Publication {
        int locksHeld;
        /** the sequence of the last event this thread has to see delivered before its write returns, 0 if none */
        long queued;
        boolean delivering;
    }

    /** a lock of a write path: releasing the last one a thread holds delivers the events published under them */
    private final class DeliveringLock implements java.util.concurrent.locks.Lock {
        private final java.util.concurrent.locks.Lock lock;

        private DeliveringLock(java.util.concurrent.locks.Lock lock) {
            this.lock = lock;
        }

        @Override
        public void lock() {
            lock.lock();
            publication.get().locksHeld++;
        }

        @Override
        public void lockInterruptibly() throws InterruptedException {
            lock.lockInterruptibly();
            publication.get().locksHeld++;
        }

        @Override
        public boolean tryLock() {
            boolean locked = lock.tryLock();

            if (locked) {
                publication.get().locksHeld++;
            }

            return locked;
        }

        @Override
        public boolean tryLock(long time, java.util.concurrent.TimeUnit unit) throws InterruptedException {
            boolean locked = lock.tryLock(time, unit);

            if (locked) {
                publication.get().locksHeld++;
            }

            return locked;
        }

        @Override
        public void unlock() {
            lock.unlock();
            publication.get().locksHeld--;
            deliverPending();
        }

        @Override
        public java.util.concurrent.locks.Condition newCondition() {
            return lock.newCondition();
        }
    }

    /** a collection's write lock together with the read side of dropDatabaseLock */
    private final class GatedLock implements java.util.concurrent.locks.Lock {
        private final java.util.concurrent.locks.Lock lock;

        private GatedLock(java.util.concurrent.locks.Lock lock) {
            this.lock = lock;
        }

        @Override
        public void lock() {
            dropDatabaseLock.readLock().lock();
            lock.lock();
        }

        @Override
        public void lockInterruptibly() throws InterruptedException {
            dropDatabaseLock.readLock().lockInterruptibly();

            try {
                lock.lockInterruptibly();
            } catch (InterruptedException e) {
                dropDatabaseLock.readLock().unlock();
                throw e;
            }
        }

        @Override
        public boolean tryLock() {
            if (!dropDatabaseLock.readLock().tryLock()) {
                return false;
            }

            if (lock.tryLock()) {
                return true;
            }

            dropDatabaseLock.readLock().unlock();
            return false;
        }

        @Override
        public boolean tryLock(long time, java.util.concurrent.TimeUnit unit) throws InterruptedException {
            long deadline = System.nanoTime() + unit.toNanos(time);

            if (!dropDatabaseLock.readLock().tryLock(time, unit)) {
                return false;
            }

            if (lock.tryLock(deadline - System.nanoTime(), java.util.concurrent.TimeUnit.NANOSECONDS)) {
                return true;
            }

            dropDatabaseLock.readLock().unlock();
            return false;
        }

        @Override
        public void unlock() {
            lock.unlock();
            dropDatabaseLock.readLock().unlock();
        }

        @Override
        public java.util.concurrent.locks.Condition newCondition() {
            return lock.newCondition();
        }
    }

    private final class CollectionLock implements java.util.concurrent.locks.ReadWriteLock {
        private final java.util.concurrent.locks.ReentrantReadWriteLock lock = new java.util.concurrent.locks.ReentrantReadWriteLock();
        private final java.util.concurrent.locks.Lock read = new DeliveringLock(lock.readLock());
        private final java.util.concurrent.locks.Lock write = new DeliveringLock(new GatedLock(lock.writeLock()));

        @Override
        public java.util.concurrent.locks.Lock readLock() {
            return read;
        }

        @Override
        public java.util.concurrent.locks.Lock writeLock() {
            return write;
        }
    }
    private final List<String> hostSeed = new CopyOnWriteArrayList<>();

    // Change stream infrastructure (per driver instance)
    private final Map<String, CopyOnWriteArrayList<ChangeStreamSubscription>> changeStreamSubscribers = new ConcurrentHashMap<>();
    private final ConcurrentLinkedDeque<ChangeStreamEventInfo> changeStreamHistory = new ConcurrentLinkedDeque<>();
    // Bounded in-memory replay buffer for change events, keyed by (monotonic, per-driver) sequence
    // token. Acts as a ring buffer: on overflow the oldest event is evicted (pollFirst). It backs
    // resume-after-disconnect: a change stream that reconnects with resumeAfter replays the still
    // buffered events after its token (see replayHistory / canResumeChangeStream). The default keeps
    // the historical core behaviour; PoppyDB raises it on its primary driver so the replay window is
    // large enough to resume a secondary after a realistic outage instead of forcing a full re-sync.
    private static final int CHANGE_STREAM_HISTORY_LIMIT = 1024;
    private volatile int changeStreamHistoryLimit = CHANGE_STREAM_HISTORY_LIMIT;
    // Tracks changeStreamHistory.size() so the ring-buffer bound check on the hot write path does not
    // pay ConcurrentLinkedDeque.size()'s O(n) traversal (at the 100_000 PoppyDB bound that was ~200k
    // node walks per write). Maintained alongside every add/poll/removeIf/clear on the deque.
    // Best-effort under concurrent mutation: the counter and the deque are not updated atomically, so
    // a concurrent add/poll can transiently drift this from the deque's true size. On the PoppyDB
    // primary all buffer mutations come from a single writer thread, and any drift is transient and
    // self-correcting — it only loosens the eviction bound slightly and never corrupts the deque.
    private final AtomicInteger changeStreamHistorySize = new AtomicInteger();
    // Byte budget for the replay buffer (spec: 2026-08-14-replay-buffer-byte-budget.md). The
    // count limit alone does not bound memory: every buffered event retains its full document,
    // so bulk writes of large documents can pin GBs (ACC incident 2026-08-14: 100k events held
    // ~4GB live while the visible collections stayed under 1MB). Once the estimated buffered
    // bytes exceed the budget, oldest events are evicted - identical window-lost semantics as
    // count overflow, a disconnected consumer simply has to re-sync. 0 = no byte bound (core
    // default, unchanged behaviour; PoppyDB opts in - planned to become the default in 7.0).
    private volatile long changeStreamHistoryByteBudget = 0;
    // Estimated bytes currently buffered; same best-effort consistency contract as
    // changeStreamHistorySize above (single writer on the PoppyDB primary, transient drift
    // only loosens the bound). Every deque mutation site maintains it via the event's
    // estimatedBytes field.
    private final AtomicLong changeStreamHistoryBytes = new AtomicLong();

    /**
     * Namespaces on which a pre-image subscription has ever been registered (#313 follow-up).
     * Buffering the pre-image only while such a subscriber is CONNECTED loses data across a
     * reconnect: the subscriber drops, updates are then buffered without a pre-image, and the
     * resuming stream - which requires one - finds the events but cannot use them. Sticky per
     * namespace, mirroring mongod, where pre-images are a collection setting that stays on
     * until it is turned off, not a property of who happens to be listening right now. Never
     * cleared: expiring it would recreate the same race in a subtler form, and the cost stays
     * confined to namespaces somebody actually watches with pre-images.
     */
    private final java.util.Set<String> preImageNamespaces = ConcurrentHashMap.newKeySet();
    // Monotonic count of events evicted because of the byte budget (not the count limit) -
    // diagnostic only, exposed in serverStatus like mongod's oplogTruncation counters.
    private final AtomicLong changeStreamHistoryEvictedForBudget = new AtomicLong();
    // Rate limit for the budget-eviction WARN log (at most one per minute).
    private volatile long lastBudgetEvictWarnAt = 0;
    // Track the sequence number at the time of the last drop per namespace (db.collection or db).
    // replayHistory skips events older than this to prevent stale events from being replayed.
    private final ConcurrentHashMap<String, Long> lastDropSequence = new ConcurrentHashMap<>();
    // Sequence of the most recent purge-causing drop across ALL namespaces. A drop removes the
    // dropped namespace's events from the replay buffer INCLUDING the drop notification itself, so
    // a consumer resuming from a token before the drop would replay a gap-free window that hides the
    // drop entirely (it would keep serving a dropped collection forever). canResumeChangeStream
    // consults this so any resume whose token predates a drop becomes an explicit window-lost →
    // re-sync. Cluster-wide (global) because PoppyDB's replication watch is cluster-level; a global
    // check is at worst conservative for a single-namespace change stream.
    private final AtomicLong lastGlobalDropSequence = new AtomicLong(0);
    // Sequence of the last write whose event could not be built (see eventLost): no resume from before it is complete.
    private final AtomicLong lastLostSequence = new AtomicLong(0);
    private final Map<String, Map<String, Map<String, Integer>>> cappedCollections = new ConcurrentHashMap<>();
    /** validation rules per database and collection (#630), kept wherever cappedCollections is */
    private final Map<String, Map<String, CollectionValidator>> validators = new ConcurrentHashMap<>();
    // size/max
    // Phase B2 Task 4: running byte counter per capped collection, fed by cappedOnInsert/
    // cappedOnRemove so eviction compares against a counter instead of re-measuring the whole
    // collection with JOL on every eviction iteration. The per-document size is measured exactly
    // once (at insertion) and cached here, keyed by document IDENTITY rather than equals/hashCode
    // - documents are mutated in place elsewhere in this driver (see CollectionIndexStore's class
    // Javadoc), so an equals-based cache key would silently go stale the moment any field changed
    // after insertion. An IdentityHashMap keyed on the live Map reference is immune to that and is
    // simpler than reserving a magic field inside the stored document itself (which would leak
    // into serialization/change-stream events). Not internally synchronized - like
    // CollectionIndexStore, every mutating call is made under the owning collection's write lock.
    private final Map<String, IdentityHashMap<Map<String, Object>, Long>> cappedDocSizesByCollection = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> cappedCurrentBytesByCollection = new ConcurrentHashMap<>();
    private final List<WatchMonitor> monitors = new CopyOnWriteArrayList<>();
    private final BlockingQueue<Runnable> eventQueue = new LinkedBlockingDeque<>();
    private final java.util.concurrent.ConcurrentHashMap<Integer, Map<String, Object>> commandResultsById = new java.util.concurrent.ConcurrentHashMap<>();
    // Method cache for lock-free command dispatch
    private final java.util.concurrent.ConcurrentHashMap < Class<?>, Method> commandMethodCache = new java.util.concurrent.ConcurrentHashMap<>();

    // Defense-in-depth against callers that run commands but never fetch the answer (the bug
    // class behind the PoppyDB-secondary heap leak: the replication apply path discarded every
    // message id, growing commandResultsById by ~800 bytes per replicated event, forever).
    // Command ids are handed out by commandNumber strictly monotonically and a legitimate
    // caller fetches its answer synchronously in the same call stack - so an entry whose id
    // lies more than a full window of ids in the past is abandoned with certainty, never
    // "about to be read". Eviction therefore cannot break a real fetch. The window doubles as
    // the size trigger: no eviction work at all while the store stays small. Comparisons use
    // int subtraction (sequence-number style) so commandNumber wrapping around
    // Integer.MAX_VALUE keeps working.
    private static final int MAX_PENDING_COMMAND_RESULTS = Integer.getInteger("inmemory.maxPendingCommandResults", 10_000);
    // Sweeping is O(store size); rate-limit it to at most once per this many issued ids.
    private static final int RESULT_SWEEP_MIN_ID_DISTANCE = 1_000;
    private final AtomicInteger lastResultSweepId = new AtomicInteger(-RESULT_SWEEP_MIN_ID_DISTANCE - 1);
    // diagnostic only - every eviction is a caller bug (a leaked, never-fetched reply)
    private final AtomicLong commandResultsEvicted = new AtomicLong();
    // Rate limit for the eviction WARN log (at most one per minute).
    private volatile long lastResultEvictWarnAt = 0;

    private void addResult(int id, Map<String, Object> res) {
        Map<String, Object> toStore = res == null ? prepareResult(Doc.of("ok", 0.0, "errmsg", "null result")) : res;
        commandResultsById.put(id, toStore);
        evictAbandonedResults(id);
    }

    private void evictAbandonedResults(int currentId) {
        if (commandResultsById.size() <= MAX_PENDING_COMMAND_RESULTS) {
            return;
        }

        int last = lastResultSweepId.get();

        if (currentId - last < RESULT_SWEEP_MIN_ID_DISTANCE || !lastResultSweepId.compareAndSet(last, currentId)) {
            return; // swept recently, or another thread is taking this sweep
        }

        int evicted = 0;

        for (Integer key : commandResultsById.keySet()) {
            if (currentId - key > MAX_PENDING_COMMAND_RESULTS && commandResultsById.remove(key) != null) {
                evicted++;
            }
        }

        if (evicted > 0) {
            long total = commandResultsEvicted.addAndGet(evicted);
            long now = System.currentTimeMillis();

            if (now - lastResultEvictWarnAt > 60_000) {
                lastResultEvictWarnAt = now;
                log.warn("Evicted {} abandoned command results (total {}): some caller runs commands "
                    + "without ever fetching the answers - that is a leak in the caller", evicted, total);
            }
        }
    }

    private final Map < String, Class <? extends MongoCommand>> commandsCache = new HashMap<>();
    // Cache reflected Method and Constructor lookups to avoid per-call reflection overhead
    private final Map < Class<?>, java.lang.reflect.Method> runCommandMethodCache = new ConcurrentHashMap<>();
    private final Map < Class<?>, java.lang.reflect.Constructor<?>> constructorCache = new ConcurrentHashMap<>();
    private final AtomicInteger commandNumber = new AtomicInteger(0);
    private final AtomicInteger connectionId = new AtomicInteger(0);
    private final Map<DriverStatsKey, AtomicDecimal> stats = new ConcurrentHashMap<>();
    /** the tailable cursors of client mode, in server mode the driver keeps no state for them (#675) */
    private final Map<Long, TailCursor> tailCursors = new ConcurrentHashMap<>();
    private volatile int tailCursorLimit = 100_000;
    /** what the next readNextMessage answers with, for a caller that uses the driver itself as the connection */
    private final ThreadLocal<TailReply> directTailReply = new ThreadLocal<>();
    // state for MorphiumCursor-based iterations
    private final Map<Long, InMemoryCursor> iterationCursors = new ConcurrentHashMap<>();
    // command-level cursor buffers (simulate MongoDB batches)
    private final Map<Long, CursorResultBuffer> activeQueryCursors = new ConcurrentHashMap<>();
    private final AtomicLong cursorIdSequence = new AtomicLong(1);
    // Configurable thread pool for scheduled tasks (TTL cleanup, etc.)
    // Default: max(20, 2 * CPU cores) for better parallel operation handling
    private static final int DEFAULT_EXEC_THREADS = Math.max(20, Runtime.getRuntime().availableProcessors() * 2);
    private ScheduledThreadPoolExecutor exec = new ScheduledThreadPoolExecutor(
                    Integer.getInteger("inmemory.scheduledThreads", DEFAULT_EXEC_THREADS));
    // Watch loops get their OWN executor and must never run on exec (#325). A watch loop parks in
    // monitor.await() for the whole lifetime of its change stream, and a ScheduledThreadPoolExecutor
    // never grows past its core size — so on the shared pool the Nth+1 stream simply never starts:
    // no replayHistory, no heartbeat, no unregister/releaseConnection in its finally, while the TTL
    // sweep and the event processor sharing that pool stop node-wide. Live delivery kept working
    // (writer/dispatcher threads), which made the ceiling silent.
    // Cached pool on purpose: it grows with the number of streams instead of capping them, and idle
    // threads are reaped after the keepalive. The cost is one platform thread per open change
    // stream — that trade, and the thread-per-stream shape itself, is #328.
    // Platform threads for now, NOT because virtual threads could not do this - a parked loop is
    // what they are for, and they are final since JDK 21. Two things hold the swap up, neither
    // fixed by JEP 491; see #328.
    // 1. replayHistory: replaying a full buffer is seconds of uninterrupted CPU, and JDK 21
    //    virtual threads are not preempted, so enough simultaneous resumes occupy every carrier of
    //    the common scheduler - which Morphium's asyncOp pool already shares.
    // 2. Logging is the one place on this path that can block inside a monitor, and which one
    //    decides is the DEPLOYMENT's logback config, not ours: console/file/async all descend from
    //    UnsynchronizedAppenderBase (ReentrantLock, unmounts), but AppenderBase.doAppend is
    //    `synchronized`. The one subclass that also PARKS in that window is AbstractSocketAppender
    //    (timed offer onto a bounded deque), so log shipping over TCP to a stalled collector pins a
    //    carrier for up to eventDelayLimit - 100ms by default - per event.
    private java.util.concurrent.ExecutorService watchExec = newWatchExecutor();
    // Own single thread for the TTL sweep so that expiry can never again be held hostage by
    // whatever else is queued on exec — the one effect of #325 with node-wide, silent data impact.
    private ScheduledThreadPoolExecutor ttlExec = newTtlExecutor();
    // Executor for dispatching change stream events asynchronously
    // This prevents insert/update/delete operations from blocking on event delivery
    // SINGLE thread on purpose: mongod guarantees per-cursor event ordering, and a pool
    // does not preserve submission order — with the former cached pool two back-to-back
    // events could reach a subscriber swapped (or even concurrently) under CPU load,
    // see ChangeStreamEventOrderingTest. The queue is unbounded, so writers still never
    // block; serverMode doesn't use this executor at all (synchronous delivery for
    // replication ordering and backpressure, see dispatchEvent).
    // Platform thread on purpose: virtual threads can deadlock the whole JVM here
    // under JDK 21 — dispatchers pinned on the logback appender lock occupy all
    // carriers while the unmounted lock holder never gets scheduled again (#234).
    // Not final: like exec/watchExec/ttlExec it has to be re-creatable, because shutdown() stops it
    // and connect() is allowed to bring the same driver instance back up.
    private java.util.concurrent.ExecutorService eventDispatcher = newEventDispatcher();
    private boolean running = true;
    private int expireCheck = 10000;
    private ScheduledFuture<?> expire;
    // Track collections with TTL indexes to avoid scanning all collections during expiration check
    // Derived from the stored index definitions by refreshTtlRegistration (#666): all TTL indexes of a collection
    private final Map<InMemTransactionContext.Namespace, List<TtlIndexInfo>> collectionsWithTtlIndex = new ConcurrentHashMap<>();

    /**
     * The one place that decides how watch loops get their threads - see the {@code watchExec}
     * field for why they must not share {@code exec}. Daemon threads: a parked watch loop must
     * never be the reason a JVM refuses to exit.
     */
    private static java.util.concurrent.ExecutorService newWatchExecutor() {
        return java.util.concurrent.Executors.newCachedThreadPool(
                        Thread.ofPlatform().name("inmem-watch-", 0).daemon(true).factory());
    }

    private static java.util.concurrent.ExecutorService newEventDispatcher() {
        return java.util.concurrent.Executors.newSingleThreadExecutor(
                        Thread.ofPlatform().name("event-dispatcher-", 0).daemon(true).factory());
    }

    private static ScheduledThreadPoolExecutor newTtlExecutor() {
        ScheduledThreadPoolExecutor e = new ScheduledThreadPoolExecutor(1,
                        Thread.ofPlatform().name("inmem-ttl-", 0).daemon(true).factory());
        e.setRemoveOnCancelPolicy(true);
        return e;
    }

    private static class TtlIndexInfo {
        final String fieldName;
        final int expireAfterSeconds;
        // mongod's TTL monitor deletes only documents the index actually covers - a TTL index
        // with a partialFilterExpression must leave uncovered documents alone (review 2026-08-13)
        final Map<String, Object> partialFilterExpression;

        TtlIndexInfo(String fieldName, int expireAfterSeconds, Map<String, Object> partialFilterExpression) {
            this.fieldName = fieldName;
            this.expireAfterSeconds = expireAfterSeconds;
            this.partialFilterExpression = partialFilterExpression;
        }
    }

    // Phase B2 Task 4: per-collection expiry queue, ordered by absolute expiry instant, so the
    // periodic sweep (see sweepTtlQueue) only ever touches documents that are actually due instead
    // of scanning the whole collection. Fed by ttlEnqueue at every insert/update of a TTL-indexed
    // collection's document, bootstrapped from a range scan of the TTL field's own secondary index
    // by ttlBootstrapQueue (called from createIndex). Not internally synchronized (same discipline
    // as CollectionIndexStore and the capped byte maps above): every mutating access - add, poll,
    // peek, or the map's own put - happens under the owning collection's lock (read lock is enough
    // for a peek, since it still excludes a concurrent writer's write lock).
    private final Map<String, PriorityQueue<TtlQueueEntry>> ttlQueueByCollection = new ConcurrentHashMap<>();

    /**
     * One pending expiry: the absolute instant (epoch millis) a document was due to expire at,
     * computed from its TTL field's value at the time this entry was queued, plus the raw
     * {@code _id} it refers to. A popped entry is only a *candidate* - {@link #sweepTtlQueue}
     * re-checks it against the live document before deleting anything, since the field may have
     * been updated (and a fresh entry enqueued) after this one was queued.
     */
    private static final class TtlQueueEntry implements Comparable<TtlQueueEntry> {
        final long expiryEpochMs;
        final Object docId;

        TtlQueueEntry(long expiryEpochMs, Object docId) {
            this.expiryEpochMs = expiryEpochMs;
            this.docId = docId;
        }

        @Override
        public int compareTo(TtlQueueEntry o) {
            return Long.compare(expiryEpochMs, o.expiryEpochMs);
        }
    }

    private String replicaSetName;
    private boolean replicaSetEnabled = false;
    private final AtomicInteger activeConnections = new AtomicInteger(0);
    // "server start" reference for serverStatus.uptime* - reset on every (re)connect because
    // that is the closest in-memory equivalent to a mongod process start
    private volatile long serverStartedAt = System.currentTimeMillis();
    private final Deque<Map<String, Object>> oplog = new ConcurrentLinkedDeque<>();
    private static final int OPLOG_MAX = 5000;
    private final AtomicLong oplogInc = new AtomicLong();
    private final AtomicBoolean initialized = new AtomicBoolean(false);
    // Used to support the "aggregate" wire command (e.g. when running against PoppyDB).
    // NOTE: These Morphium instances must NOT be closed, as they would close this driver as well.
    private final ConcurrentHashMap<String, Morphium> aggregationMorphiumByDb = new ConcurrentHashMap<>();
    // When true, close() is a no-op. Used when InMemoryDriver is managed by PoppyDB
    // to prevent internal Morphium instances from shutting down the driver via their shutdown hooks.
    private volatile boolean serverMode = false;
    private volatile boolean namespaceChecks = true;

    private Morphium getAggregationMorphium(String db) {
        return aggregationMorphiumByDb.computeIfAbsent(db, dbName -> {
            MorphiumConfig cfg = new MorphiumConfig(dbName, 100, 5000, 5000);
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
            // Ensure this internal Morphium uses the already running InMemoryDriver instance.
            // This avoids ClassGraph-based driver discovery, which may not work in some packaged runtimes.
            Morphium m = new Morphium();
            m.setDriver(this);
            // setConfig tells the driver to follow the config of THIS Morphium, whose java.time setting is the default: it would switch the setting of the Morphium that owns the driver off
            // the same holds for the stored form (#336): the internal Morphium must not switch it back on for an owner that switched it off
            java.util.function.BooleanSupplier owner = javaTimeAsBsonDate;
            java.util.function.BooleanSupplier ownerStoredForm = storesEncodedForm;
            m.setConfig(cfg);
            javaTimeAsBsonDate = owner;
            storesEncodedForm = ownerStoredForm;
            return m;
        });
    }

    public Map<String, List<Map<String, Object>>> getDatabase(String dbn) {
        return existingDB(dbn);
    }

    @SuppressWarnings("unchecked")
    private Map<String, List<Map<String, Object>>> existingDB(String db) {
        InMemTransactionContext ctx = currentTransaction.get();
        if (ctx != null) {
            Object m = ctx.getDatabase().get(db);
            return m instanceof Map<?, ?> ? (Map<String, List<Map<String, Object>>>) m : null;
        }
        return database.get(db);
    }

    private List<Map<String, Object>> existingCollection(String db, String coll) {
        Map<String, List<Map<String, Object>>> dbMap = existingDB(db);
        return dbMap == null ? null : dbMap.get(coll);
    }

    private List<Map<String, Object>> existingIndexes(String db, String coll) {
        Map<String, List<Map<String, Object>>> byDb = indicesByDbCollection.get(db);
        return byDb == null ? null : byDb.get(coll);
    }

    List<Map<String, Object>> indexesForRead(String db, String coll) {
        List<Map<String, Object>> idx = existingIndexes(db, coll);
        if (idx != null) {
            return idx;
        }
        return List.of(Doc.of("_id", 1, "$options", Doc.of("name", CollectionIndexStore.ID_INDEX_NAME)));
    }

    private List<String> existingDatabaseNames() {
        InMemTransactionContext ctx = currentTransaction.get();
        if (ctx != null) {
            return new ArrayList<>(((Map<?, ?>) ctx.getDatabase()).keySet().stream()
                    .map(String::valueOf).toList());
        }
        return new ArrayList<>(database.keySet());
    }

    public InMemoryDriver() {
    }

    /**
     * Enable server mode. When enabled, close() becomes a no-op to prevent
     * internal Morphium instances from shutting down the driver via their shutdown hooks.
     * Use forceShutdown() to actually shutdown the driver in server mode.
     */
    public void setServerMode(boolean serverMode) {
        this.serverMode = serverMode;
    }

    /** Namespace validation (#551 part B), on by default; PoppyDB switches it off behind its wire check. */
    public void setNamespaceChecks(boolean namespaceChecks) {
        this.namespaceChecks = namespaceChecks;
    }

    public boolean isNamespaceChecksEnabled() {
        return namespaceChecks;
    }

    NamespaceRules.Lookup namespaceLookup() {
        return new NamespaceRules.Lookup() {
            @Override
            public boolean databaseExists(String db) {
                return databaseExistsRaw(db);
            }

            @Override
            public boolean collectionExists(String db, String coll) {
                return collectionExistsRaw(db, coll);
            }
        };
    }

    private boolean databaseExistsRaw(String db) {
        InMemTransactionContext ctx = currentTransaction.get();
        if (ctx != null) {
            return ctx.getDatabase().containsKey(db);
        }
        return database.containsKey(db);
    }

    @SuppressWarnings("unchecked")
    private boolean collectionExistsRaw(String db, String coll) {
        Map<String, List<Map<String, Object>>> dbMap = existingDB(db);
        return dbMap != null && dbMap.containsKey(coll);
    }

    MorphiumDriverException namespaceException(NamespaceRules.Refusal refusal) {
        MorphiumDriverException ex = new MorphiumDriverException(refusal.message());
        ex.setMongoCode(refusal.code());
        ex.setMongoReason(refusal.codeName());
        return ex;
    }

    public boolean isServerMode() {
        return serverMode;
    }

    @Override
    public <T, R> Aggregator<T, R> createAggregator(Morphium morphium, Class <? extends T > type,
            Class <? extends R > resultType) {
        return new InMemAggregator<>(morphium, type, resultType);
    }

    /**
     * Replaces one database's collection map wholesale and discards every derived
     * per-namespace structure that described the replaced contents (#341): index definitions,
     * built index stores, TTL registration and expiry queues, capped config, the
     * identity-keyed capped size cache (which would otherwise retain nothing but dead
     * references to the old document instances) and the capped byte counters. Without this, a
     * restore into a driver that already holds data - the one case where these maps are
     * non-empty - kept serving index results for documents that no longer exist and kept
     * claiming TTL indexes it would never enforce.
     *
     * <p>Same wholesale-invalidation contract as {@code drop(String, WriteConcern)} and
     * {@code resetData()}: the global {@code indexStoreDropEpoch} is bumped BEFORE the stores
     * are removed (a per-key bump could not cover collections whose store is only being built
     * right now, #290), and the TTL queues are REMOVED rather than emptied - the sweep and the
     * insert path only re-bootstrap a queue that is {@code null}, never one that merely came
     * up empty (#269).
     *
     * <p>Index definitions are NOT carried over: setDatabase cannot know whether they hold for
     * the new contents. {@code restore()} recreates the ones its dump carries right after this
     * call (#340); direct callers get a database with only the lazily seeded {@code _id}
     * index, exactly as if the data had been loaded into a fresh driver.
     */
    public void setDatabase(String dbn, Map<String, List<Map<String, Object>>> db) {
        if (db == null) {
            return;
        }

        // The map of a database is shared by the threads working on its collections, the collection
        // locks do not cover it: whatever map the caller built, a concurrent one is stored.
        database.put(dbn, db instanceof ConcurrentMap ? db : new ConcurrentHashMap<>(db));
        indicesByDbCollection.remove(dbn);
        cappedCollections.remove(dbn);
        validators.remove(dbn);
        String dbPrefix = dbn + ".";
        collectionsWithTtlIndex.keySet().removeIf(key -> key.db().equals(dbn));
        ttlQueueByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
        cappedDocSizesByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
        cappedCurrentBytesByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
        // Bump BEFORE the removal - same publish-fencing contract as drop()/resetData() (#290).
        indexStoreDropEpoch.incrementAndGet();
        indexStoreByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
    }

    public void restore(InputStream in) throws IOException, JsonParseException {
        restoreInternal(in);
    }

    /**
     * How many characters the restore pulls from the dump per read (#366). Only the granularity of
     * the streaming reader - the parse is incremental either way, so this changes nothing about
     * what can be restored. Package-private and non-final so a test can shrink it and prove the
     * parse really does span many refills, instead of needing a dump big enough to matter.
     */
    /* package-private */ volatile int dumpRestoreChunkChars = 8192;

    /**
     * Parses one dump off its stream with the given decoder. The caller owns the retry policy:
     * a {@link CharacterCodingException} from here means the bytes are not in that charset, and
     * the stream has been partly consumed - it cannot be decoded again without reopening.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> parseDump(InputStream in, CharsetDecoder dec) throws IOException, JsonParseException {
        try (GZIPInputStream gzin = new GZIPInputStream(in);
            ChunkingReader rd = new ChunkingReader(new InputStreamReader(gzin, dec), dumpRestoreChunkChars)) {
            try {
                return (Map<String, Object>) JsonParser.parseDump(rd);
            } catch (JsonParseException e) {
                // position only: a dump holds the documents of the users
                throw new RuntimeException("Dump restore failed: invalid JSON: " + e.getMessage(), e);
            }
        }
    }

    /**
     * Hands the parser at most {@code chunk} characters per read: that makes the streaming provable in a test.
     */
    private static final class ChunkingReader extends Reader {
        private final Reader delegate;
        private final int chunk;

        ChunkingReader(Reader delegate, int chunk) {
            this.delegate = delegate;
            this.chunk = Math.max(1, chunk);
        }

        @Override
        public int read(char[] cbuf, int off, int len) throws IOException {
            return delegate.read(cbuf, off, Math.min(len, chunk));
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    /**
     * The actual restore. Package private so {@link #restoreAllFromDirectoryResult(File)} can
     * surface index-recreation failures (#340) without changing the public {@link #restore}
     * signature.
     *
     * @return the index recreations that failed, as {@code db.collection/indexName: cause} -
     *         empty when every index (or a pre-#340 dump without any index section) restored
     *         cleanly. Data restore is NOT affected by entries here: a broken index spec never
     *         aborts the restore of the documents or of the remaining indexes.
     */
    List<String> restoreInternal(InputStream in) throws IOException, JsonParseException {
        return restoreInternal(in, null);
    }

    /**
     * The actual restore, streaming (#366).
     *
     * <p>The dump is parsed straight off the gzip stream. It used to be read with
     * {@code readAllBytes()} and decoded into one {@code String} first, which put two hard
     * ceilings on a database: {@code byte[]} tops out near 2GB, and a {@code String} at 2^30
     * characters - past that the restore died with {@code OutOfMemoryError: UTF16 String size is
     * ...} no matter how much heap was available, on a dump the write side had produced without
     * complaint. Reading through a {@link Reader} removes both; what remains is the ordinary
     * requirement that the data fit in the heap.
     *
     * @param reopen reopens the same dump from the start, or {@code null} when the caller cannot.
     *               Only needed for the legacy-charset retry below: a stream cannot be rewound
     *               once the failed UTF-8 decode has consumed part of it.
     */
    private List<String> restoreInternal(InputStream in, Callable<InputStream> reopen)
        throws IOException, JsonParseException {
        return restoreRoot(parseDumpRoot(in, reopen));
    }

    /**
     * Parses one dump into its root map. The caller owns the retry policy for the legacy
     * ISO-8859-1 fallback (see {@link #restoreInternal(InputStream, Callable)}).
     */
    private Map<String, Object> parseDumpRoot(InputStream in, Callable<InputStream> reopen)
        throws IOException, JsonParseException {
        // The dump is parsed as PLAIN JSON and converted back at the dump boundary
        // (restoreDumpValue) - deliberately NOT through the entity-aware ObjectMapperImpl.
        // The store holds plain document maps; the previous restore resolved every document
        // that carried a class_name (i.e. everything the ORM ever wrote) into an entity
        // instance, which corrupted the store and NPE'd inside the restore type mappers for
        // any entity field of a marked type (Date/UUID/byte[]/id) that was absent from the
        // document ("Parsing failed ... 'd' is null", #306 follow-up).
        Map<String, Object> root;

        // Dumps are written as UTF-8 (see dump()/dumpToFile()). Legacy dumps were written with
        // the platform default charset (#306), so a dump that is not valid UTF-8 gets a
        // tolerant second chance as ISO-8859-1 - that decodes every byte sequence and maps the
        // typical legacy defaults (latin-1/latin-9/windows-1252) closely enough for umlauts.
        // Decoding must REPORT malformed input instead of silently replacing characters with
        // U+FFFD, or a legacy dump would be mojibake'd without anyone noticing.
        try {
            root = parseDump(in, StandardCharsets.UTF_8.newDecoder()
                             .onMalformedInput(CodingErrorAction.REPORT)
                             .onUnmappableCharacter(CodingErrorAction.REPORT));
        } catch (CharacterCodingException e) {
            if (reopen == null) {
                throw new RuntimeException("Dump restore failed: not valid UTF-8, and this restore was "
                    + "handed a plain stream that cannot be read a second time for the legacy "
                    + "ISO-8859-1 retry (#306). Restore a legacy dump via restoreFromFile() or "
                    + "restoreAllFromDirectory().", e);
            }

            log.warn("Dump is not valid UTF-8 - assuming a legacy dump written with a platform "
                     + "default charset, falling back to ISO-8859-1");

            try {
                root = parseDump(reopen.call(), StandardCharsets.ISO_8859_1.newDecoder());
            } catch (IOException | RuntimeException retry) {
                throw retry;
            } catch (Exception retry) {
                throw new RuntimeException("Dump restore failed: could not reopen the dump for the "
                    + "legacy ISO-8859-1 retry", retry);
            }
        }

        return root;
    }

    /**
     * Restores an already parsed dump root into the store.
     */
    @SuppressWarnings("unchecked")
    private List<String> restoreRoot(Map<String, Object> root) {
        String db = root.get("db") == null ? null : root.get("db").toString();
        Object dataObj = root.get("data");

        if (db == null || !(dataObj instanceof Map)) {
            throw new RuntimeException("Dump restore failed: dump container is missing "
                + (db == null ? "the 'db' name" : "the 'data' map") + " - not a morphium dump?");
        }

        long format = root.get("format") instanceof Number n ? n.longValue() : 1;

        if (format > DUMP_FORMAT) {
            throw new RuntimeException("Dump restore failed: the dump of '" + db + "' has format " + format + ", this version reads up to format "
                + DUMP_FORMAT + " - written by a newer version?");
        }

        boolean typed = format >= DUMP_FORMAT;
        Map<String, List<Map<String, Object>>> data = new HashMap<>();

        for (Map.Entry<String, Object> coll : ((Map<String, Object>) dataObj).entrySet()) {
            if (!(coll.getValue() instanceof List)) {
                throw new RuntimeException("Dump restore failed: collection '" + coll.getKey() + "' is not a list but "
                    + (coll.getValue() == null ? "null" : coll.getValue().getClass().getName()));
            }

            // The parsed list IS the collection (#366): restoreDumpValue converts the documents in
            // place, so there is one copy of the database in memory, not two.
            List<Map<String, Object>> docs = (List<Map<String, Object>>) coll.getValue();
            int i = 0;

            for (ListIterator<Map<String, Object>> it = docs.listIterator(); it.hasNext(); i++) {
                Object doc = restoreDumpValue(it.next(), coll.getKey() + "[" + i + "]", typed);

                if (!(doc instanceof Map)) {
                    throw new RuntimeException("Dump restore failed: document " + coll.getKey() + "[" + i
                        + "] is not a document but " + (doc == null ? "null" : doc.getClass().getName()));
                }

                it.set((Map<String, Object>) doc);
            }

            data.put(coll.getKey(), docs);
        }

        setDatabase(db, data);

        // Capped options (#659) and validation rules (#630), absent in older dumps. setDatabase stores the documents as they are, nothing is evicted or checked.
        Map<String, Map<String, Object>> collectionOptions = new LinkedHashMap<>();

        for (String section : new String[] {"capped", "options"}) {
            if (root.get(section) instanceof Map<?, ?> byCollection) {
                for (Map.Entry<?, ?> entry : byCollection.entrySet()) {
                    collectionOptions.computeIfAbsent(entry.getKey().toString(), k -> new LinkedHashMap<>()).putAll((Map<String, Object>) entry.getValue());
                }
            }
        }

        for (Map.Entry<String, Map<String, Object>> entry : collectionOptions.entrySet()) {
            try {
                // the values of a validator are converted like those of documents. A rule that cannot be compiled here is kept and refuses writes, as a
                // replicated one: the data has to come back.
                applyCollectionOptions(db, entry.getKey(), (Map<String, Object>) restoreDumpValue(entry.getValue(), entry.getKey() + "/options", typed));
            } catch (Exception e) {
                throw new RuntimeException("Dump restore failed: could not restore the options of " + db + "." + entry.getKey() + ": "
                                           + LogRedaction.describe(e), e);
            }
        }

        // Indexes AFTER the data, deliberately (#340): createIndex() seeds a TTL index's expiry
        // queue from the documents present at that moment (ttlBootstrapQueue), and the sweep only
        // re-bootstraps a queue that is null - never one that merely came up empty. Creating the
        // indexes first would leave every restored document permanently un-expirable.
        return recreateIndexesFromDump(db, root.get("indexes"), typed);
    }

    /**
     * Recreates the secondary indexes carried in a dump's optional {@code indexes} section
     * (#340). A dump without the section - every pre-#340 dump - restores exactly as before:
     * this is a silent no-op then. Each index goes through the same {@link #createIndex} call
     * the {@code createIndexes} command handler uses, so name generation, TTL registration
     * (including the expiry-queue bootstrap over the just-restored documents) and index-store
     * invalidation all take the one existing code path.
     *
     * <p>Failures are collected per index, never thrown: a broken spec must not cost the
     * restore of intact data or of the remaining indexes. Callers surface them - see
     * {@link DirectoryRestoreResult#getFailedIndexes()}.
     */
    @SuppressWarnings("unchecked")
    private List<String> recreateIndexesFromDump(String db, Object indexesObj, boolean typed) {
        if (!(indexesObj instanceof Map)) {
            if (indexesObj != null) {
                log.error("Dump restore: 'indexes' section of db '{}' is not a document but {} - no indexes restored",
                          db, indexesObj.getClass().getName());
                return List.of(db + ": indexes section is not a document");
            }

            return List.of();
        }

        List<String> failed = new ArrayList<>();

        for (Map.Entry<String, Object> coll : ((Map<String, Object>) indexesObj).entrySet()) {
            String collection = coll.getKey();

            if (!(coll.getValue() instanceof List)) {
                failed.add(db + "." + collection + ": indexes entry is not a list");
                log.error("Dump restore: indexes of {}.{} are not a list but {} - skipping this collection's indexes",
                          db, collection, coll.getValue() == null ? "null" : coll.getValue().getClass().getName());
                continue;
            }

            for (Object o : (List<?>) coll.getValue()) {
                String name = (o instanceof Map) ? String.valueOf(((Map<String, Object>) o).get("name")) : "?";

                try {
                    if (!(o instanceof Map)) {
                        throw new IllegalArgumentException("index spec is not a document but "
                            + (o == null ? "null" : o.getClass().getName()));
                    }

                    // the markers of a partial filter are converted like those of documents (#611)
                    Map<String, Object> idx = (Map<String, Object>) restoreDumpValue(o, collection + "/" + name, typed);
                    Object keyObj = idx.get("key");

                    if (!(keyObj instanceof Map)) {
                        throw new IllegalArgumentException("index key spec is not a document but "
                            + (keyObj == null ? "null" : keyObj.getClass().getName()));
                    }

                    Map<String, Object> key = normalizeIndexKey((Map<String, Object>) keyObj);

                    if (key.size() == 1 && key.containsKey("_id")) {
                        continue; // seeded lazily by getIndexes() on every node - never recreated
                    }

                    Map<String, Object> spec = new LinkedHashMap<>(idx);
                    spec.put("key", key);
                    normalizeIndexSpecNumericOptions(spec);
                    // Same call shape as the createIndexes command handler: the whole spec map
                    // doubles as the options.
                    try (var scope = storeAsReceived()) {
                        createIndex(db, collection, key, spec);
                    }
                } catch (Exception e) {
                    // a duplicate key quotes the values of the documents
                    failed.add(db + "." + collection + "/" + name + ": " + LogRedaction.describe(e));
                    log.error("Dump restore: could not recreate index '{}' on {}.{} - continuing with the "
                              + "remaining indexes; queries fall back to collection scans and a TTL index "
                              + "will NOT expire documents until the index is created again: {}", name, db, collection,
                              LogRedaction.describe(e), LogRedaction.forLog(e));
                }
            }
        }

        return failed;
    }

    /**
     * The index option fields whose canonical wire type is Int32 - the {@code Integer} fields
     * of {@code de.caluga.morphium.IndexDescription} plus the alternate spelling the wire uses
     * for the 2dsphere version. Kept in sync with that class; see
     * {@link #normalizeIndexSpecNumericOptions}.
     */
    private static final java.util.Set<String> INT32_INDEX_OPTIONS = java.util.Set.of(
            "expireAfterSeconds", "textIndexVersion", "2dsphereIndexVersion", "_2dsphereIndexVersion",
            "bits", "min", "max");

    /**
     * Normalizes a dump-parsed index spec's numeric OPTION values to {@code Integer} (#340
     * follow-up, the ACC full-restart outage): the JSON parser delivers every number as
     * {@code Long}, and {@link #createIndex} registers the spec verbatim as the descriptor's
     * {@code $options} - which listIndexes then serves, and the wire encodes as Int64. A peer
     * running the initial sync feeds that into {@code IndexDescription.fromMap}, whose
     * reflective set threw {@code IllegalArgumentException} for the {@code Integer} field
     * {@code expireAfterSeconds} - failing the sync in an endless retry loop: after a FULL
     * cluster restart (every node restored from its dump, no healthy peer left) two of three
     * nodes never left recovery. {@code fromMap} is hardened against the mismatch now, but
     * normalizing here keeps the WIRE representation Int32 so peers still running versions
     * WITHOUT that hardening survive a mixed-version replica set.
     *
     * <p>Only the known Int32 option fields are touched (never {@code partialFilterExpression}
     * or other nested query material), and only integral wrappers are converted - the values
     * are small config numbers, {@code intValue()} is lossless for every legal spec.
     */
    private static void normalizeIndexSpecNumericOptions(Map<String, Object> spec) {
        for (String opt : INT32_INDEX_OPTIONS) {
            Object v = spec.get(opt);

            // the bounds of a 2d index may have a fraction
            if (v instanceof Number n && !(v instanceof Integer) && n.doubleValue() == n.intValue()) {
                spec.put(opt, n.intValue());
            }
        }
    }

    /**
     * Normalizes a dump-parsed index key spec for {@link #createIndex}: the JSON parser delivers
     * every number as {@code Long}, but the driver registers directions as {@code Integer} - and
     * createIndex's "already present?" comparison uses {@code equals}, where
     * {@code Long(1).equals(Integer(1))} is false. Without this, restoring a dump into a driver
     * that already holds the same index (a second restore, or an in-process restore) would
     * register a duplicate descriptor. Non-numeric values ({@code "text"}, {@code "2dsphere"})
     * pass through unchanged; field order is preserved (compound indexes are order-sensitive).
     */
    private static Map<String, Object> normalizeIndexKey(Map<String, Object> key) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (Map.Entry<String, Object> e : key.entrySet()) {
            Object v = e.getValue();

            if (v instanceof Number && !(v instanceof Double) && !(v instanceof Float)) {
                ret.put(e.getKey(), ((Number) v).intValue());
            } else {
                ret.put(e.getKey(), v);
            }
        }

        return ret;
    }

    /**
     * Converts a parsed dump-JSON value back into the driver's storage types. The
     * {@code {class_name, value}} marker maps written by {@link #writeDumpJson(Object, Writer)}
     * (and by the ObjectId type mapper that {@code dump(Morphium, ...)} of older versions used) become
     * Date/UUID/byte[]/MorphiumId again. Ids are read tolerantly: BOTH marker forms are
     * accepted - {@code org.bson.types.ObjectId} (the form every existing dump contains) and
     * {@code de.caluga.morphium.driver.MorphiumId} - and both restore as {@link MorphiumId},
     * which is what the wire path (BsonDecoder) delivers and what queries compare against.
     * Anything else stays a plain map/list - in particular a document-level {@code class_name}
     * written by the ORM is kept as an ordinary field and must NOT trigger entity resolution:
     * the store contains documents, not entity objects.
     */
    @SuppressWarnings("unchecked")
    private Object restoreDumpValue(Object val, String path, boolean typed) {
        if (val instanceof Map) {
            Map<String, Object> m = (Map<String, Object>) val;
            Object cn = m.get("class_name");

            boolean marker = cn instanceof String && m.containsKey("value")
                             && (m.size() == 2 || (m.size() == 3 && (m.containsKey("flags") || m.containsKey("subtype"))));

            // only a dump that writes them (#714), and only if the value can be read: any other map is a document of the user and stays one
            if (marker && typed && m.size() == 2 && m.get("value") instanceof String s) {
                Object decimal = parseDecimalMarker((String) cn, s);

                if (decimal != null) {
                    return decimal;
                }
            }

            if (marker) {
                Object v = m.get("value");

                try {
                    switch ((String) cn) {
                        case "java.util.regex.Pattern": {
                            Object fl = m.get("flags");
                            int flags = fl instanceof Number ? ((Number) fl).intValue() : 0;
                            return Pattern.compile(v.toString(), de.caluga.morphium.driver.bson.RegexOptions.restoredFlags(flags));
                        }

                        case "de.caluga.morphium.driver.bson.MongoTimestamp":
                            return new MongoTimestamp(v instanceof Number ? ((Number) v).longValue() : Long.parseLong(v.toString()));

                        case "org.bson.types.ObjectId":
                        case "de.caluga.morphium.driver.MorphiumId":
                            return new MorphiumId(v.toString());

                        case "java.util.Date":
                            return new Date(v instanceof Number ? ((Number) v).longValue() : Long.parseLong(v.toString()));

                        case "java.util.UUID":
                            return UUID.fromString(v.toString());

                        case "java.lang.Double":
                            return Double.valueOf(v.toString());

                        case "[B":
                            return Base64.getDecoder().decode(v.toString());

                        case "org.bson.types.Binary":
                            if (m.get("subtype") instanceof Number subtype) {
                                return new Binary(subtype.byteValue(), Base64.getDecoder().decode(v.toString()));
                            }

                            break;

                        default:
                            break; // no marker type - a document that happens to have these two fields
                    }
                } catch (RuntimeException e) {
                    throw new RuntimeException("Dump restore failed at '" + path + "': cannot restore a value of type "
                        + cn + " from " + v, e);
                }
            }

            // Converted IN PLACE (#366): the parser already built this map, and rebuilding it into
            // a fresh one meant holding the parsed copy of the database and the converted copy at
            // the same time. On a 1.07M document dump that drove heap occupancy to 11.99GB of 12
            // for 7.21GB of actual data - it survived on one lucky Full GC. setValue() on an entry
            // is not a structural modification, so iterating while replacing is safe, and the
            // parser builds LinkedHashMap/ArrayList for a dump (JsonParser.parseDump) so the types the store
            // ends up holding are the same ones it held before.
            for (Map.Entry<String, Object> e : m.entrySet()) {
                e.setValue(restoreDumpValue(e.getValue(), path + "." + e.getKey(), typed));
            }

            return m;
        }

        if (val instanceof List) {
            ListIterator<Object> it = ((List<Object>) val).listIterator();
            int i = 0;

            while (it.hasNext()) {
                it.set(restoreDumpValue(it.next(), path + "[" + i++ + "]", typed));
            }

            return val;
        }

        return val;
    }

    /** the decimal of a {@code {class_name, value}} marker map, or {@code null} if it is none */
    private static Object parseDecimalMarker(String className, String value) {
        try {
            return switch (className) {
                case "java.math.BigDecimal" -> new BigDecimal(value);
                case "org.bson.types.Decimal128" -> org.bson.types.Decimal128.parse(value);
                default -> null;
            };
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public void restoreFromFile(File f) throws IOException, JsonParseException {
        // Pass the reopen alongside the stream: a legacy dump (#306) is only recognisable after a
        // failed UTF-8 decode has already consumed part of it, and the retry needs the file again.
        restoreInternal(new FileInputStream(f), () -> new FileInputStream(f));
    }

    public void dumpToFile(Morphium m, String db, File f) throws IOException {
        // Crash-safe like the no-Morphium variant below (#317): never truncate the previous
        // good dump before the new one is completely written.
        writeDumpAtomically(f, out -> dump(m, db, out));
    }

    public void dump(Morphium m, String db, OutputStream out) throws IOException {
        // #581: the same container as dumpToFile(db, file), written without the mapper of m. The store holds plain documents, and a mapper that the
        // application registered (for ObjectId, say) must neither change what is in the dump nor be replaced by the dump.
        writeDump(db, snapshotDatabase(db), out);
    }

    /**
     * Dump a single database to file without requiring a Morphium instance.
     * Useful for PoppyDB persistence.
     *
     * This method creates a shallow snapshot of each collection under its read lock to minimize
     * blocking time, then serializes the copies so iteration stays safe even while other threads
     * mutate the live collection lists.
     *
     * <p>The file is written crash-safely: see {@link #writeDumpAtomically(File, DumpBody)}.
     */
    public void dumpToFile(String db, File f) throws IOException {
        // Snapshot each collection's document list under its read lock. Collection storage is a
        // plain ArrayList now (was CopyOnWriteArrayList), so the serializer below must walk stable
        // copies rather than the live lists to avoid ConcurrentModificationException.
        Map<String, List<Map<String, Object>>> snapshot = snapshotDatabase(db);
        if (snapshot == null) {
            log.debug("Database '{}' not found, skipping dump", db);
            return;
        }

        writeDumpAtomically(f, out -> writeDump(db, snapshot, out));
    }

    private void writeDump(String db, Map<String, List<Map<String, Object>>> snapshot, OutputStream out) throws IOException {
        try (GZIPOutputStream gzip = new GZIPOutputStream(out);
            OutputStreamWriter wr = new OutputStreamWriter(gzip, StandardCharsets.UTF_8)) {

            // The container is written by hand, in the exact shape the entity mapper produced
            // (_id = created, db, data, indexes), but WITHOUT the mapper: the store holds
            // plain documents of wire types, and the mapper rejected any value it had no
            // mapping for ("Cannot write object to db that is neither entity, embedded nor
            // serializable" for a timestamp or MinKey) - no dump at all for that database,
            // every interval, until the document was gone. writeDumpJson knows every wire
            // type and has a fallback for the rest; the restore (restoreDumpValue) is its
            // counterpart and never used the mapper either.
            Map<String, Object> ser = new LinkedHashMap<>();
            ser.put("_id", System.currentTimeMillis());
            ser.put("db", db);
            // right after "db": the parser has to know it before it reads the numbers, and DUMP_HEAD expects "db" right after "_id"
            ser.put("format", DUMP_FORMAT);
            ser.put("data", snapshot);
            // Secondary-index definitions (#340) - absent when the db has none, so a dump
            // without indexes keeps exactly the legacy shape.
            Map<String, List<Map<String, Object>>> indexes = snapshotIndexes(db);

            if (indexes != null) {
                ser.put("indexes", indexes);
            }

            Map<String, Map<String, Object>> capped = new LinkedHashMap<>();
            cappedCollections.getOrDefault(db, Map.of()).forEach((coll, options) -> {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("capped", true);
                entry.putAll(options);
                capped.put(coll, entry);
            });

            if (!capped.isEmpty()) {
                ser.put("capped", capped);
            }

            Map<String, Map<String, Object>> rules = new LinkedHashMap<>();
            validators.getOrDefault(db, Map.of()).forEach((coll, rule) -> rules.put(coll, rule.options()));

            if (!rules.isEmpty()) {
                ser.put("options", rules);
            }

            writeDumpMeasured(db, ser, wr);
            wr.flush();
            gzip.finish();
        }
    }

    /** The actual serialization of one dump, written into the stream handed to it by
     * {@link #writeDumpAtomically(File, DumpBody)}. */
    @FunctionalInterface
    private interface DumpBody {
        void writeTo(OutputStream out) throws IOException;
    }

    /**
     * Writes one dump file crash-safely (#317): the body goes to a sibling {@code <name>.tmp},
     * that file's bytes are forced to storage, and only then is it moved over the final name -
     * atomically where the filesystem supports it. Until that move, the previous good dump is
     * untouched, so a process or machine death mid-write can no longer leave behind a truncated
     * dump with the last good one already gone. The rename is directory metadata, hence the
     * best-effort fsync of the parent directory afterwards (not supported on every platform,
     * therefore never fatal). Same sequence as
     * {@code ElectionManager.persistElectionState()} in poppydb.
     *
     * <p>On failure the half-written temp file is removed and the original exception is
     * rethrown; the pre-existing dump stays in place.
     */
    private void writeDumpAtomically(File f, DumpBody body) throws IOException {
        Path target = f.toPath();
        Path parent = target.getParent();
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");

        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }

            try (OutputStream out = Files.newOutputStream(tmp)) {
                body.writeTo(out);
            }

            // Durability has to hold across power/kernel failures, not just JVM crashes: force
            // the temp file's bytes to storage BEFORE the rename makes them the authoritative
            // dump.
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                ch.force(true);
            }

            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }

            if (parent != null) {
                try (FileChannel dir = FileChannel.open(parent, StandardOpenOption.READ)) {
                    dir.force(true);
                } catch (Exception e) {
                    log.debug("Could not fsync dump directory {} ({}) - rename durability depends on "
                              + "the platform's rename semantics", parent, e.toString());
                }
            }
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (Exception cleanup) {
                log.debug("Could not remove incomplete dump temp file {}: {}", tmp, cleanup.toString());
            }

            throw e;
        }
    }

    /**
     * Databases skipped or failed during the last {@link #dumpAllToDirectory(File)} pass (#551):
     * unsafe names (path separators, traversal, over-long) and databases whose write failed.
     * Empty before the first dump or after a clean one.
     */
    public List<String> getLastDumpSkippedDatabases() {
        return lastDumpSkippedDatabases;
    }

    private static final String DUMP_SUFFIX = ".morphium.gz";

    private static final Set<String> RESERVED_DEVICE_NAMES = Set.of("con", "prn", "aux", "nul", "com1", "com2", "com3", "com4", "com5", "com6", "com7",
            "com8", "com9", "lpt1", "lpt2", "lpt3", "lpt4", "lpt5", "lpt6", "lpt7", "lpt8", "lpt9");

    /**
     * The file name of the dump of a database. File systems fold names (upper and lower case, Unicode
     * normalization), so only printable lower case ASCII names are used as they are. Every other name is
     * written as {@code ~} and the hex of its UTF-8 bytes, or {@code ~h} and their SHA-256 when that
     * would be too long. {@code null} for a name that UTF-8 cannot encode. The name of the database is
     * always taken from the content of the file, never from the file name.
     */
    static String dumpFileName(String dbName) {
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(dbName)) {
            return null;
        }

        if (isPlainDumpName(dbName)) {
            return dbName + DUMP_SUFFIX;
        }

        byte[] utf8 = dbName.getBytes(StandardCharsets.UTF_8);

        // "~" + 2 * 119 + ".morphium.gz.tmp" is 255 bytes
        if (utf8.length <= 119) {
            return "~" + HexFormat.of().formatHex(utf8) + DUMP_SUFFIX;
        }

        try {
            return "~h" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(utf8)) + DUMP_SUFFIX;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static boolean isPlainDumpName(String dbName) {
        for (int i = 0; i < dbName.length(); i++) {
            char c = dbName.charAt(i);

            if (c < 0x20 || c > 0x7e || (c >= 'A' && c <= 'Z') || "/\\:*?\"<>|~".indexOf(c) >= 0) {
                return false;
            }
        }

        int dot = dbName.indexOf('.');
        return !RESERVED_DEVICE_NAMES.contains(dot < 0 ? dbName : dbName.substring(0, dot));
    }

    /** What the head of a dump file says: the database and the time it was written. */
    private record DumpHeader(String db, long created) {
    }

    private static final java.util.regex.Pattern DUMP_HEAD = java.util.regex.Pattern.compile(
            "^\\s*\\{\\s*\"_id\"\\s*:\\s*(\\d{1,18})\\s*,\\s*\"db\"\\s*:\\s*\"([^\"\\\\]*)\"");

    /** Reads the head only; a dump in another shape is parsed completely. {@code null}: not a readable dump. */
    private DumpHeader readDumpHeader(File f) {
        try (Reader in = new InputStreamReader(new GZIPInputStream(new FileInputStream(f)), StandardCharsets.UTF_8.newDecoder())) {
            char[] head = new char[4096];
            int length = 0;

            for (int n = 0; length < head.length && n >= 0; length += Math.max(n, 0)) {
                n = in.read(head, length, head.length - length);
            }

            java.util.regex.Matcher m = DUMP_HEAD.matcher(new String(head, 0, length));

            if (m.find()) {
                return new DumpHeader(m.group(2), Long.parseLong(m.group(1)));
            }
        } catch (IOException | RuntimeException e) {
            log.debug("Could not read the head of dump file {}: {}", f.getName(), e.getClass().getSimpleName());
        }

        Map<String, Object> root = readDumpCompletely(f);

        if (root == null || !(root.get("db") instanceof String db)) {
            return null;
        }

        return new DumpHeader(db, root.get("_id") instanceof Number n ? n.longValue() : -1);
    }

    private Map<String, Object> readDumpCompletely(File f) {
        try (InputStream in = new FileInputStream(f)) {
            return parseDumpRoot(in, () -> new FileInputStream(f));
        } catch (Exception | StackOverflowError e) {
            log.debug("Not a readable dump: {} ({})", f.getName(), e.getClass().getSimpleName());
            return null;
        }
    }

    /** True when both names exist and the file system resolves them to one file. */
    private static boolean isSameDumpFile(File a, File b) {
        try {
            return a.exists() && b.exists() && Files.isSameFile(a.toPath(), b.toPath());
        } catch (IOException | java.nio.file.InvalidPathException e) {
            return false;
        }
    }

    /** Overridden by tests to make a rename fail. Atomic, so that a change of upper and lower case only happens too. */
    void moveDumpFile(Path from, Path to) throws IOException {
        Files.move(from, to, StandardCopyOption.ATOMIC_MOVE);
    }

    /** Takes a file out of the way of a restore without deleting it. */
    private void setDumpAside(File f) throws IOException {
        File aside = new File(f.getParentFile(), f.getName() + ".superseded");

        for (int i = 1; aside.exists(); i++) {
            aside = new File(f.getParentFile(), f.getName() + ".superseded." + i);
        }

        moveDumpFile(f.toPath(), aside.toPath());
        log.warn("Dump file '{}' is not restored any more, it was renamed to '{}'", f.getName(), aside.getName());
    }

    /**
     * The dump files of databases that were dropped would bring them back at the next restore (#700). They are renamed to {@code <name>.dropped}, once per
     * directory, so that a file somebody renames back later stays. Nothing is deleted but the file set aside by an earlier drop of the same database: a database
     * that is created and dropped all the time leaves one file.
     *
     * @return the databases whose file could not be renamed
     */
    private List<String> setDroppedDumpsAside(File dir) {
        List<String> failed = new ArrayList<>();
        Path directory = dir.toPath().toAbsolutePath().normalize();

        for (var dropped : droppedDatabases.entrySet()) {
            String db = dropped.getKey();

            if (database.containsKey(db)) {
                droppedDatabases.remove(db, dropped.getValue());
                continue;
            }

            if (!isSafeDumpDatabaseName(dir, db, false) || dumpFileName(db) == null || !dropped.getValue().add(directory)) {
                continue;
            }

            // shorter than the dump file, so it fits where that one did
            String name = dumpFileName(db);
            Path aside = directory.resolve(name.substring(0, name.length() - DUMP_SUFFIX.length()) + ".dropped");
            Map<File, Long> files = new LinkedHashMap<>();

            for (File f : new File[] {new File(dir, name), new File(dir, db + DUMP_SUFFIX)}) {
                DumpHeader header = f.isFile() ? readDumpHeader(f) : null;

                // the content says whose file it is: a file system may resolve the name to the file of another database
                if (header != null && header.db().equals(db)) {
                    files.put(f, header.created());
                }
            }

            try {
                // the newest last, it is the one that stays
                for (File f : files.entrySet().stream().sorted(Map.Entry.comparingByValue()).map(Map.Entry::getKey).toList()) {
                    if (f.isFile()) {
                        moveDumpFile(f.toPath(), aside);
                        log.warn("Database '{}' was dropped: its dump file '{}' is not restored any more, it was renamed to '{}'", db, f.getName(), aside.getFileName());
                    }
                }
            } catch (IOException | RuntimeException e) {
                log.error("Could not set the dump file of the dropped database '{}' aside - it would be restored", db, e);
                dropped.getValue().remove(directory);
                failed.add(db);
            }
        }

        return failed;
    }

    /**
     * Before a dump into {@code dir}: a file that an older version named after the database (or that the
     * file system resolves to a file of this dump) is renamed to the name that belongs to the database in
     * its content, so that no database has two files that would be restored and no file is overwritten
     * with another database. Nothing is deleted. Copies under any other name stay as they are.
     *
     * @return the databases of {@code toWrite} that must not be written, because a rename failed
     */
    private Set<String> renameDumpFiles(File dir, List<String> toWrite) {
        Set<String> blocked = new HashSet<>();
        File[] files = dir.listFiles((d, name) -> name.endsWith(DUMP_SUFFIX));

        if (files == null) {
            return blocked;
        }

        Arrays.sort(files, Comparator.comparing(File::getName));
        Set<String> visited = new HashSet<>();

        for (File f : files) {
            renameDumpFile(dir, f, toWrite, blocked, visited);
        }

        return blocked;
    }

    private void renameDumpFile(File dir, File f, List<String> toWrite, Set<String> blocked, Set<String> visited) {
        if (!visited.add(f.getName()) || !f.isFile()) {
            return;
        }

        DumpHeader header = readDumpHeader(f);
        String name = header == null || !isSafeDumpDatabaseName(dir, header.db(), true) ? null : dumpFileName(header.db());

        if (f.getName().equals(name)) {
            return;
        }

        boolean legacy = name != null && isSameDumpFile(f, new File(dir, header.db() + DUMP_SUFFIX));
        List<String> overwriting = toWrite.stream().filter(db -> isSameDumpFile(f, new File(dir, dumpFileName(db)))).toList();

        if (!legacy && overwriting.isEmpty()) {
            return;
        }

        try {
            if (name == null || readDumpCompletely(f) == null) {
                if (!overwriting.isEmpty()) {
                    log.error("Dump file '{}' cannot be read, but the dump of {} would overwrite it", f.getName(), overwriting);
                    setDumpAside(f);
                }

                return;
            }

            File target = new File(dir, name);

            if (target.exists() && !isSameDumpFile(target, f)) {
                // the target may itself belong somewhere else
                renameDumpFile(dir, target, toWrite, blocked, visited);
            }

            if (target.exists() && !isSameDumpFile(target, f)) {
                DumpHeader other = readDumpHeader(target);

                if (other != null && other.db().equals(header.db()) && other.created() >= header.created()) {
                    setDumpAside(f);
                    return;
                }

                setDumpAside(target);
            }

            moveDumpFile(f.toPath(), target.toPath());
            log.info("Renamed dump file '{}' of database '{}' to '{}'", f.getName(), header.db(), name);
        } catch (IOException | RuntimeException e) {
            log.error("Could not rename dump file '{}' - the databases that would collide with it are not dumped", f.getName(), e);
            blocked.addAll(overwriting);

            if (header != null && toWrite.contains(header.db())) {
                blocked.add(header.db());
            }
        }
    }

    /**
     * Whether {@code dbName} can be used safely as the base of a dump file name inside {@code dir}.
     * This is a path-safety rule, not mongod namespace validation (#551): it refuses nothing that
     * is a plain file name inside the directory, so names such as {@code a.b}, {@code a b}, names
     * over 63 bytes and non-ASCII names stay dumpable and restorable.
     */
    private static boolean isSafeDumpDatabaseName(File dir, String dbName, boolean forDump) {
        if (dbName == null || dbName.isEmpty() || ".".equals(dbName) || "..".equals(dbName)) {
            return false;
        }
        for (int i = 0; i < dbName.length(); i++) {
            char c = dbName.charAt(i);
            if (c == '/' || c == '\\' || c == '\0') {
                return false;
            }
            if (File.separatorChar == '\\' && ":*?\"<>|".indexOf(c) >= 0) {
                return false;
            }
        }
        String fileName = forDump ? dumpFileName(dbName) : dbName + DUMP_SUFFIX;

        if (fileName == null) {
            return false;
        }

        // Only when writing: the dump goes to <db>.morphium.gz.tmp first, and that name has to fit
        // into one path component (255 bytes on the common file systems). A name that is too long
        // is skipped like an unsafe one instead of failing every dump pass. A restore does not
        // apply the limit: a dump file that exists has a name the file system accepted.
        if (forDump && (fileName + ".tmp").getBytes(StandardCharsets.UTF_8).length > 255) {
            return false;
        }
        // toAbsolutePath() is required: normalize() of a relative ".", "./" or "x/.." is the
        // empty path, whose resolve(name).getParent() is null and would make every database
        // look unsafe (#551 review F1).
        Path base = dir.toPath().toAbsolutePath().normalize();
        try {
            Path resolved = base.resolve(fileName).normalize();
            return resolved.getParent() != null && resolved.getParent().equals(base);
        } catch (java.nio.file.InvalidPathException e) {
            return false;
        }
    }

    /**
     * Dump all databases to a directory. Each database is saved as a separate file.
     * A database whose name is not a safe file name is skipped with an ERROR; a write failure is
     * logged, the remaining databases are still dumped, and after the loop an IOException names
     * every failed database with the first cause attached. The skipped and failed names are
     * available from {@link #getLastDumpSkippedDatabases()}.
     * @param dir Directory to dump to
     * @return Number of databases really written
     * @throws IOException if the target is not a directory or at least one database write failed
     */
    public int dumpAllToDirectory(File dir) throws IOException {
        if (!dir.exists()) {
            dir.mkdirs();
        }
        if (!dir.isDirectory()) {
            throw new IOException("Path is not a directory: " + dir.getAbsolutePath());
        }

        List<String> dbs = new ArrayList<>(listDatabases());
        Collections.sort(dbs);
        List<String> skipped = new ArrayList<>();
        List<String> failedWrites = new ArrayList<>();
        List<String> toWrite = new ArrayList<>();
        Throwable firstCause = null;
        int count = 0;
        for (String dbName : dbs) {
            boolean safe;
            try {
                safe = isSafeDumpDatabaseName(dir, dbName, true);
            } catch (java.nio.file.InvalidPathException e) {
                safe = false;
            }
            if (!safe) {
                log.error("Refusing to dump database '{}': its name is not a safe dump file name "
                          + "(path separator, traversal, empty, over-long, forbidden character or not "
                          + "directly inside {}) - skipping it", dbName, dir.getAbsolutePath());
                skipped.add(dbName);
                continue;
            }
            toWrite.add(dbName);
        }

        Set<String> blocked = renameDumpFiles(dir, toWrite);
        List<String> notSetAside = setDroppedDumpsAside(dir);
        skipped.addAll(notSetAside);
        failedWrites.addAll(notSetAside);

        for (String dbName : toWrite) {
            if (blocked.contains(dbName)) {
                skipped.add(dbName);
                failedWrites.add(dbName);
                continue;
            }
            File dbFile = new File(dir, dumpFileName(dbName));
            log.info("Dumping database '{}' to {}", dbName, dbFile.getAbsolutePath());
            try {
                dumpToFile(dbName, dbFile);
                count++;
            } catch (IOException | RuntimeException e) {
                log.error("Failed to dump database '{}' to {} - continuing with the remaining "
                          + "databases", dbName, dbFile.getAbsolutePath(), e);
                skipped.add(dbName);
                failedWrites.add(dbName);
                if (firstCause == null) {
                    firstCause = e;
                }
            }
        }
        Collections.sort(skipped);
        lastDumpSkippedDatabases = List.copyOf(skipped);
        if (!failedWrites.isEmpty()) {
            throw new IOException("Failed to dump database(s) " + failedWrites + " to "
                    + dir.getAbsolutePath(), firstCause);
        }
        return count;
    }

    /**
     * Outcome of {@link #restoreAllFromDirectoryResult(File)}: how many dump files were found,
     * how many were actually restored, and which files failed. Callers must treat
     * {@code !isComplete()} as a partial restore, never as success (#306).
     */
    public static final class DirectoryRestoreResult {
        private final int total;
        private final int restored;
        private final List<String> failedFiles;
        private final List<String> failedIndexes;

        public DirectoryRestoreResult(int total, int restored, List<String> failedFiles) {
            this(total, restored, failedFiles, List.of());
        }

        public DirectoryRestoreResult(int total, int restored, List<String> failedFiles, List<String> failedIndexes) {
            this.total = total;
            this.restored = restored;
            this.failedFiles = List.copyOf(failedFiles);
            this.failedIndexes = List.copyOf(failedIndexes);
        }

        /** Number of dump files considered: restored plus failed; ignored duplicate copies are not counted. */
        public int getTotal() {
            return total;
        }

        /** Number of databases successfully restored. */
        public int getRestored() {
            return restored;
        }

        /** File names (not paths) of the dump files that failed to restore. */
        public List<String> getFailedFiles() {
            return failedFiles;
        }

        /** True when every dump file found was restored (also true for an empty directory). */
        public boolean isComplete() {
            return restored == total;
        }

        /**
         * Index recreations that failed (#340), as {@code db.collection/indexName: cause}. The
         * DATA of the affected databases is fully restored regardless - but a missing index means
         * collection scans, and a missing TTL index means the collection silently grows again, so
         * callers should surface these loudly. Empty for pre-#340 dumps and clean restores;
         * deliberately NOT part of {@link #isComplete()}, which keeps meaning "every dump file's
         * data made it back".
         */
        public List<String> getFailedIndexes() {
            return failedIndexes;
        }

        /** True when at least one index recreation failed - see {@link #getFailedIndexes()}. */
        public boolean hasIndexFailures() {
            return !failedIndexes.isEmpty();
        }
    }

    /** The database name inside a dump, refused when it is not a String or not a safe dump file name (#551). */
    private static String checkedContentDb(File dir, File dumpFile, Map<String, Object> root) {
        Object dbValue = root.get("db");

        if (!(dbValue instanceof String)) {
            throw new RuntimeException("Refusing to restore dump file '" + dumpFile.getName()
                + "': database name in its content is not a string but "
                + (dbValue == null ? "null" : dbValue.getClass().getSimpleName()));
        }

        String contentDb = (String) dbValue;

        if (!isSafeDumpDatabaseName(dir, contentDb, false)) {
            throw new RuntimeException("Refusing to restore dump file '" + dumpFile.getName()
                + "': database name '" + contentDb + "' is not a safe dump file name");
        }

        return contentDb;
    }

    /**
     * The file that a restore takes for a database when several hold it: the one with the name that
     * {@link #dumpFileName(String)} gives, or the one named after the database (as versions before 7.0
     * wrote it). With both present the later dump wins: an older version that restored the new file
     * dumps under the old name.
     */
    private String preferredDumpName(File dir, String db, Set<String> fileNames) {
        String current = dumpFileName(db);
        String legacy = db + DUMP_SUFFIX;

        if (current == null || !fileNames.contains(current)) {
            return legacy;
        }

        if (current.equals(legacy) || !fileNames.contains(legacy)) {
            return current;
        }

        DumpHeader a = readDumpHeader(new File(dir, current));
        DumpHeader b = readDumpHeader(new File(dir, legacy));
        boolean legacyIsLater = b != null && b.db().equals(db) && (a == null || !a.db().equals(db) || b.created() > a.created());
        String winner = legacyIsLater ? legacy : current;
        log.warn("Two dump files for database '{}': '{}' and '{}' - restoring from the later one, '{}'", db, current, legacy, winner);
        return winner;
    }

    /**
     * Restore all databases from a directory.
     * <p>
     * A broken dump file must never abort the whole restore (#306: a mid-loop exception silently
     * left 6 of 8 production databases unrestored). Each file is restored under its own
     * try/catch: failures are logged on ERROR with the file name and full stack trace, the
     * remaining dumps are still attempted, and a summary line is ALWAYS emitted - INFO when
     * complete, an unmissable WARN with restored/total counts when partial. Two files carrying
     * the same content database restore the one named like the dump of that database (see
     * {@link #dumpFileName(String)}) or {@code <db>.morphium.gz}, the later one if both exist (or, if
     * none has such a name, the last in sorted order); losing copies are logged at WARN and not
     * counted as failed (#551).
     *
     * @param dir Directory containing .morphium.gz dump files
     * @return result with total/restored counts and the list of failed files
     */
    public DirectoryRestoreResult restoreAllFromDirectoryResult(File dir) throws IOException {
        if (!dir.exists() || !dir.isDirectory()) {
            log.warn("Dump directory does not exist or is not a directory: {}", dir.getAbsolutePath());
            return new DirectoryRestoreResult(0, 0, List.of());
        }

        // A crash mid-dump can leave <db>.morphium.gz.tmp behind (#317). It is never restored -
        // the filter below only takes .morphium.gz - but it would linger forever for a database
        // that no longer exists, so startup is where it gets cleaned up.
        File[] staleTmp = dir.listFiles((d, name) -> name.endsWith(".morphium.gz.tmp"));

        if (staleTmp != null) {
            for (File tmp : staleTmp) {
                log.warn("Removing incomplete dump file {} - left behind by a dump that did not "
                         + "finish; the dump it would have replaced is intact", tmp.getAbsolutePath());

                if (!tmp.delete()) {
                    log.warn("Could not remove incomplete dump file {}", tmp.getAbsolutePath());
                }
            }
        }

        File[] dumpFiles = dir.listFiles((d, name) -> name.endsWith(".morphium.gz"));
        if (dumpFiles == null || dumpFiles.length == 0) {
            log.info("No dump files found in {}", dir.getAbsolutePath());
            return new DirectoryRestoreResult(0, 0, List.of());
        }

        Arrays.sort(dumpFiles, Comparator.comparing(File::getName));
        List<String> failed = new ArrayList<>();
        List<String> failedIndexes = new ArrayList<>();
        Set<String> fileNames = new HashSet<>();

        for (File f : dumpFiles) {
            fileNames.add(f.getName());
        }

        // Which file a database was restored from. Among files with the same content db, the one
        // named exactly <db>.morphium.gz wins regardless of order; without one, the last in sorted
        // order wins, as before (#551 review F3). A losing copy is logged at WARN and is not a
        // failed file - a stray copy must not make the restore look partial.
        // Every file is parsed once: a file that is not the exact one is only set aside (as a File,
        // not as parsed content) when the exact file exists, and is read again only if that exact
        // file turned out to be unusable.
        Map<String, File> restoredFrom = new LinkedHashMap<>();
        Map<String, String> preferredNames = new HashMap<>();
        Map<String, List<File>> deferredByDb = new LinkedHashMap<>();

        for (File dumpFile : dumpFiles) {
            try {
                Map<String, Object> root = parseDumpRoot(new FileInputStream(dumpFile),
                                                    () -> new FileInputStream(dumpFile));
                String contentDb = checkedContentDb(dir, dumpFile, root);
                String exactName = preferredNames.computeIfAbsent(contentDb, db -> preferredDumpName(dir, db, fileNames));

                if (!dumpFile.getName().equals(exactName)) {
                    log.warn("Dump file name '{}' does not match the database name '{}' in its "
                              + "content - restoring as '{}'", dumpFile.getName(), contentDb, contentDb);

                    if (fileNames.contains(exactName)) {
                        deferredByDb.computeIfAbsent(contentDb, k -> new ArrayList<>()).add(dumpFile);
                        continue;
                    }
                }

                log.info("Restoring from {}", dumpFile.getAbsolutePath());
                failedIndexes.addAll(restoreRoot(root));
                File before = restoredFrom.put(contentDb, dumpFile);

                if (before != null) {
                    log.warn("Ignoring duplicate dump file '{}' for database '{}': restoring from '{}' instead",
                            before.getName(), contentDb, dumpFile.getName());
                }
            } catch (Exception | StackOverflowError e) {
                failed.add(dumpFile.getName());
                log.error("Failed to restore dump file {} - skipping it and continuing with the remaining dumps",
                        dumpFile.getAbsolutePath(), e);
            }
        }

        for (Map.Entry<String, List<File>> entry : deferredByDb.entrySet()) {
            String contentDb = entry.getKey();
            // the other one of the two names of this database goes last: it wins over mere copies
            entry.getValue().sort(Comparator.comparing((File f) -> f.getName().equals(dumpFileName(contentDb))
                                                        || f.getName().equals(contentDb + DUMP_SUFFIX)));

            for (File dumpFile : entry.getValue()) {
                File winner = restoredFrom.get(contentDb);

                if (winner != null && winner.getName().equals(preferredNames.get(contentDb))) {
                    log.warn("Ignoring duplicate dump file '{}' for database '{}': restoring from '{}' instead",
                            dumpFile.getName(), contentDb, winner.getName());
                    continue;
                }

                // the exact file exists but could not be used (it is in the failed list, or it holds
                // another database): fall back to the copies, the last one in sorted order wins
                try {
                    log.info("Restoring from {}", dumpFile.getAbsolutePath());
                    Map<String, Object> root = parseDumpRoot(new FileInputStream(dumpFile),
                                                        () -> new FileInputStream(dumpFile));
                    checkedContentDb(dir, dumpFile, root);
                    failedIndexes.addAll(restoreRoot(root));
                    File before = restoredFrom.put(contentDb, dumpFile);

                    if (before != null) {
                        log.warn("Ignoring duplicate dump file '{}' for database '{}': restoring from '{}' instead",
                                before.getName(), contentDb, dumpFile.getName());
                    }
                } catch (Exception | StackOverflowError e) {
                    failed.add(dumpFile.getName());
                    log.error("Failed to restore dump file {} - skipping it and continuing with the remaining dumps",
                            dumpFile.getAbsolutePath(), e);
                }
            }
        }

        Collections.sort(failed);
        int restored = restoredFrom.size();
        int total = restored + failed.size();

        if (failed.isEmpty()) {
            log.info("Restored {} of {} databases from {}", restored, total, dir.getAbsolutePath());
        } else {
            log.warn("PARTIAL RESTORE: only {} of {} databases restored from {} - failed dump files: {}",
                    restored, total, dir.getAbsolutePath(), failed);
        }

        if (!failedIndexes.isEmpty()) {
            // Not folded into the PARTIAL RESTORE warning above: the data of these databases DID
            // restore, but an index set that looks complete and is not would be worse than none
            // (#340) - so this must be unmissable on its own.
            log.warn("INDEX RESTORE INCOMPLETE: {} index(es) could not be recreated from the dumps in {} - "
                    + "affected: {}. The documents are restored, but queries on these collections fall back "
                    + "to collection scans and TTL indexes among them will NOT expire documents.",
                    failedIndexes.size(), dir.getAbsolutePath(), failedIndexes);
        }
        return new DirectoryRestoreResult(total, restored, failed, failedIndexes);
    }

    /**
     * Restore all databases from a directory.
     * @param dir Directory containing .morphium.gz dump files
     * @return Number of databases restored - callers that need to detect a PARTIAL restore
     *         should use {@link #restoreAllFromDirectoryResult(File)} instead
     */
    public int restoreAllFromDirectory(File dir) throws IOException, JsonParseException {
        return restoreAllFromDirectoryResult(dir).getRestored();
    }

    /**
     * The "format" entry of a dump (#714). From 2 on the class of a number is kept: a bare whole number that fits an int is an Integer, a Long in that range
     * is written as digits followed by {@code e0}, and decimals are marker maps. A dump without the entry is read as before: every whole number is a Long.
     */
    private static final int DUMP_FORMAT = 2;

    /**
     * The ceiling a pre-streaming restore had, in characters (#366). Until the restore read dumps
     * incrementally it decoded the whole file into one {@code String}, so anything past the JVM's
     * UTF16 String limit died with {@code OutOfMemoryError: UTF16 String size is ...} regardless of
     * heap. This version reads such a dump fine - but an older jar does not, and rolling a node
     * back to one is a normal recovery step, so a dump that has grown past it is worth saying out
     * loud.
     *
     * <p>Conservative on purpose: a String of Latin-1-only content held roughly twice as many
     * characters, but a single character outside Latin-1 anywhere in the dump dropped the ceiling
     * to this value.
     *
     * <p>Package-private and non-final so a test can lower it instead of serializing an actual
     * gigabyte - same threshold seam as {@link #setSlowQueryThresholdMillis(long)}.
     */
    /* package-private */ volatile long dumpRollbackLimitChars = Integer.MAX_VALUE >> 1;

    /**
     * Writes one dump's JSON and measures it on the way out, so a dump that has outgrown older
     * readers reports itself (#366). Both dump paths go through here - counting while writing costs
     * nothing and avoids serializing the database a second time just to learn its size.
     */
    private void writeDumpMeasured(String db, Map<String, Object> ser, Writer wr) throws IOException {
        CountingWriter counting = new CountingWriter(wr);
        writeDumpJson(ser, counting);
        warnIfDumpExceedsRestoreLimit(db, counting.chars());
    }

    /**
     * Warns when a dump has outgrown what older readers can restore (#366). The dump itself is
     * fine for this version; what is gone is the option to roll the process back to a jar from
     * before the streaming restore and still load it.
     */
    private void warnIfDumpExceedsRestoreLimit(String db, long chars) {
        if (chars <= dumpRollbackLimitChars) {
            return;
        }

        log.warn("Dump of database '{}' is {} characters. This version restores it, but any morphium "
                 + "or PoppyDB from before the streaming restore (#366) cannot - their limit is {}, "
                 + "so rolling this process back to an older jar would leave the dump unreadable.",
                 db, chars, dumpRollbackLimitChars);
    }

    /**
     * Counts the characters handed to the underlying writer, so a dump can be measured against
     * {@link #dumpRollbackLimitChars} while it is written rather than serialized twice. All other
     * {@code Writer} methods funnel into these three.
     */
    private static final class CountingWriter extends Writer {
        private final Writer delegate;
        private long chars;

        CountingWriter(Writer delegate) {
            this.delegate = delegate;
        }

        long chars() {
            return chars;
        }

        @Override
        public void write(int c) throws IOException {
            delegate.write(c);
            chars++;
        }

        @Override
        public void write(char[] cbuf, int off, int len) throws IOException {
            delegate.write(cbuf, off, len);
            chars += len;
        }

        @Override
        public void write(String str, int off, int len) throws IOException {
            delegate.write(str, off, len);
            chars += len;
        }

        @Override
        public void flush() throws IOException {
            delegate.flush();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    /**
     * JSON writer for dump files. Unlike the generic {@link Utils#writeJson}, this one must
     * produce JSON that can be parsed back into the exact same storage types the driver holds:
     * strings are escaped, and the non-JSON BSON value types a collection can contain (Date,
     * UUID, ObjectId/MorphiumId, byte[]) are written as class_name-marked maps that
     * {@link #restoreDumpValue} converts back on restore.
     * Before #306 the dump used {@link Utils#writeJson}, which wrote strings unescaped and
     * Date/UUID as bare unquoted toString() tokens - every dump of a database with real data
     * (timestamps, text with quotes) was unparseable, and byte[]/ids silently changed type.
     */
    private static void writeDumpJson(Object o, Writer out) throws IOException {
        if (o == null) {
            out.write("null");
        } else if (o instanceof String) {
            Utils.writeEscapedJsonString((String) o, out);
        } else if (o instanceof Date) {
            out.write("{ \"class_name\" : \"java.util.Date\", \"value\" : " + ((Date) o).getTime() + " } ");
        } else if (o instanceof UUID) {
            out.write("{ \"class_name\" : \"java.util.UUID\", \"value\" : \"" + o + "\" } ");
        } else if (o instanceof ObjectId || o instanceof MorphiumId) {
            // keep the marker format the (pre-existing) ObjectId type mapper produces
            out.write("{ \"value\" : \"" + o + "\", \"class_name\" : \"org.bson.types.ObjectId\" } ");
        } else if (o instanceof Binary binary) {
            out.write("{ \"class_name\" : \"" + Binary.class.getName() + "\", \"value\" : \""
                      + Base64.getEncoder().encodeToString(binary.getData()) + "\", \"subtype\" : " + (binary.getType() & 0xff) + " } ");
        } else if (o instanceof byte[]) {
            out.write("{ \"class_name\" : \"[B\", \"value\" : \""
                      + Base64.getEncoder().encodeToString((byte[]) o) + "\" } ");
        } else if (o instanceof Pattern) {
            // A BSON regex is decoded into a Pattern (BsonDecoder), so the store holds them. Written
            // bare it came out as `"field" : a*` - not JSON - and one such document failed the
            // restore of its whole database on every node of a replica set, whose partial-restore
            // guard (#306) then kept all of them from standing for election.
            Pattern p = (Pattern) o;
            out.write("{ \"class_name\" : \"java.util.regex.Pattern\", \"value\" : ");
            Utils.writeEscapedJsonString(p.pattern(), out);
            out.write(", \"flags\" : " + p.flags() + " } ");
        } else if (o instanceof MongoTimestamp) {
            out.write("{ \"class_name\" : \"" + MongoTimestamp.class.getName() + "\", \"value\" : "
                      + ((MongoTimestamp) o).getValue() + " } ");
        } else if (o instanceof Map) {
            out.write("{ ");
            boolean comma = false;

            for (Map.Entry <?, ? > e : ((Map <?, ? >) o).entrySet()) {
                if (comma) {
                    out.write(", ");
                }

                comma = true;
                Utils.writeEscapedJsonString(String.valueOf(e.getKey()), out);
                out.write(" : ");
                writeDumpJson(e.getValue(), out);
            }

            out.write(" } ");
        } else if (o instanceof Collection) {
            out.write(" [ ");
            boolean comma = false;

            for (Object obj : (Collection <?>) o) {
                if (comma) {
                    out.write(", ");
                }

                comma = true;
                writeDumpJson(obj, out);
            }

            out.write("]");
        } else if (o.getClass().isArray()) {
            out.write(" [ ");
            int length = Array.getLength(o);

            for (int i = 0; i < length; i++) {
                if (i > 0) {
                    out.write(", ");
                }

                writeDumpJson(Array.get(o, i), out);
            }

            out.write("]");
        } else if (o instanceof Enum) {
            Utils.writeEscapedJsonString(((Enum <?>) o).name(), out);
        } else if (o instanceof Boolean || o instanceof Integer || o instanceof Short || o instanceof Byte || o instanceof AtomicInteger) {
            out.write(o.toString());
        } else if (o instanceof Long || o instanceof AtomicLong || o instanceof BigInteger) {
            out.write(o.toString());

            // a bare whole number that fits an int is restored as an Integer; "e0" keeps it a Long (#714). A marker map would cost far more heap on restore
            if (o instanceof BigInteger big ? big.bitLength() < 32 : ((Number) o).longValue() == ((Number) o).intValue()) {
                out.write("e0");
            }
        } else if (o instanceof BigDecimal || o instanceof org.bson.types.Decimal128) {
            // a bare number would come back as Long or Double; the class name is the one the store held
            out.write("{ \"class_name\" : \"" + (o instanceof BigDecimal ? BigDecimal.class : o.getClass()).getName() + "\", \"value\" : \"" + o + "\" } ");
        } else if (o instanceof Double || o instanceof Float) {
            double d = ((Number) o).doubleValue();

            if (Double.isNaN(d) || Double.isInfinite(d)) {
                // JSON has no NaN/Infinity token: a marker like the other types JSON does not know. A plain string restored as a string (#611)
                out.write("{ \"class_name\" : \"java.lang.Double\", \"value\" : \"" + d + "\" }");
            } else {
                out.write(o.toString());
            }
        } else {
            // Whatever else reaches the store (MinKey/MaxKey, JS code, a Character from an
            // embedded caller, ...): the value may lose its type, the database must not lose its
            // dump. A bare toString() token here is what made a regex unrestorable.
            String cls = o.getClass().getName();

            if (dumpFallbackTypesWarned.add(cls)) {
                LoggerFactory.getLogger(InMemoryDriver.class).warn("Dump: no JSON form for values of type {} - written as their string form, "
                         + "they will restore as strings", cls);
            }

            Utils.writeEscapedJsonString(o.toString(), out);
        }
    }

    /** Value types the dump writer has already warned about (once per type per process). */
    private static final Set<String> dumpFallbackTypesWarned = ConcurrentHashMap.newKeySet();

    @Override
    public List<String> listDatabases() {
        return new ArrayList<>(database.keySet());
    }

    public List<String> listCollections(String db, String pattern) {
        Set<String> collections = new HashSet<>();

        if (db.equals("1")) {
            for (String k : database.keySet()) {
                collections.addAll(database.get(k).keySet());
            }
        } else if (database.containsKey(db)) {
            collections.addAll(database.get(db).keySet());
        } else {
            return new ArrayList<>();
        }

        List<String> ret = new ArrayList<>();

        if (pattern == null) {
            ret.addAll(collections);
        } else {
            // anywhere in the name, as a server does it (#684)
            Pattern regex = Pattern.compile(pattern);

            for (String col : collections) {
                if (regex.matcher(col).find()) {
                    ret.add(col);
                }
            }
        }

        return ret;
    }

    @Override
    public String getReplicaSetName() {
        return replicaSetName;
    }

    @Override
    public void setReplicaSetName(String replicaSetName) {
        this.replicaSetName = replicaSetName;
    }

    public void resetData() {
        log.info("resetData() called - clearing all data. Database had {} databases", database.size());
        retryableWriteLedger.invalidate();
        database.clear();
        droppedDatabases.clear();
        indicesByDbCollection.clear();
        cappedCollections.clear();
        validators.clear();
        cappedDocSizesByCollection.clear();
        cappedCurrentBytesByCollection.clear();
        collectionsWithTtlIndex.clear();
        ttlQueueByCollection.clear();
        // Bump BEFORE the clear - see drop(): fences a build racing this reset out of
        // re-publishing a pre-reset snapshot (#290).
        indexStoreDropEpoch.incrementAndGet();
        indexStoreByCollection.clear();

        for (var m : monitors) {
            m.signalAll();
        }

        monitors.clear();
        endAllTailCursors();
        changeStreamSubscribers.clear();
        changeStreamHistory.clear();
        changeStreamHistorySize.set(0);
        changeStreamHistoryBytes.set(0);
        changeStreamHistoryEvictedForBudget.set(0);
        changeStreamSequence.set(0);
        deliveryQueue.clear();
        deliveredSequence = 0;
        lastQueuedSequence = 0;
        changeStreamHighestCapacityEvictedToken.set(0);
        lastDropSequence.clear();
        lastGlobalDropSequence.set(0);
        lastLostSequence.set(0);
        eventQueue.clear();
        // The by-id result store holds replies for commands issued BEFORE the reset - after a
        // reset nobody can meaningfully consume them anymore, and leaving them in place made
        // resetData() the one cleanup path that missed this map entirely.
        commandResultsById.clear();
        currentTransaction.remove();
        log.info("resetData() completed");
    }

    public void setCredentials(String db, String login, char[] pwd) {
        // ignored for now
    }

    // public Map<String, Object> getAnswer(int queryId) {
    // stats.get(DriverStatsKey.REPLY_PROCESSED).incrementAndGet();
    // var data = commandResults.remove(queryId);
    // return data;

    @Override
    public void watch(WatchCommand settings) throws MorphiumDriverException {
        // #336: the pipeline of the subscription is compared with the events in the form a wire driver sends it
        if (settings != null && storesEncodedForm() && !Boolean.TRUE.equals(ENCODED_FORM_ENTRY.get())) {
            encodedFormOf(settings);
        }

        watchInternal(settings);
    }

    private long watchInternal(WatchCommand settings) throws MorphiumDriverException {
        if (settings == null) {
            return 0L;
        }
        if (namespaceChecks && settings.getDb() != null && !settings.getDb().isBlank()) {
            NamespaceRules.Refusal refusal = NamespaceRules.checkWatch(settings.getDb(), settings.getColl(), namespaceLookup());
            if (refusal != null) {
                throw namespaceException(refusal);
            }
        }
        PathLimit.checkExpression(settings.getPipeline(), PathLimit.OTHER);

        if (settings.getCb() == null) {
            return 0L;
        }

        String db = settings.getDb();

        if (db == null || db.isBlank()) {
            db = "admin";
        }

        String collection = settings.getColl();
        // Namespace key: "db" for db-only watch, "db.collection" for collection watch
        // This must match the keys used in dispatchEvent for proper event delivery
        String namespaceKey = collection == null || collection.isBlank() ? db : db + "." + collection;
        WatchMonitor monitor = new WatchMonitor();
        monitors.add(monitor);

        // Reuse existing active subscription for the same namespace to avoid piling up watchers
        ChangeStreamSubscription existing = findActiveSubscription(namespaceKey, settings.getCb());

        if (existing != null) {
            return existing.getCursorId();
        }

        ChangeStreamSubscription subscription = new ChangeStreamSubscription(
                        db,
                        collection,
                        settings.getCb(),
                        settings.getPipeline(),
                        settings.getFullDocument() == null ? WatchCommand.FullDocumentEnum.defaultValue
                        : settings.getFullDocument(),
                        settings.getFullDocumentBeforeChange() == null ? WatchCommand.FullDocumentBeforeChangeEnum.off
                        : settings.getFullDocumentBeforeChange(),
                        Boolean.TRUE.equals(settings.getShowExpandedEvents()),
                        monitor,
                        cursorIdSequence.incrementAndGet(),
                        settings.getResumeAfter() != null || settings.getStartAfter() != null);
        subscription.commitMarkers = Boolean.TRUE.equals(settings.getPoppyReplicationWatch());

        Long resumeAfterToken = extractResumeToken(settings.getResumeAfter());
        Long startAfterToken = resumeAfterToken == null ? extractResumeToken(settings.getStartAfter()) : null;
        Long startingToken = resumeAfterToken != null ? resumeAfterToken : startAfterToken;

        if (startingToken != null) {
            // #319: arm the ordering barrier BEFORE the subscription becomes visible to live
            // dispatch - from registration to the end of the replay, live events are staged and
            // flushed in token order so they cannot overtake the replayed history.
            subscription.beginReplayStaging();
        }

        registerSubscription(subscription, startingToken);

        // Call the registration callback if set (used by ChangeStreamMonitor to signal watch started)
        if (settings.getRegistrationCallback() != null) {
            // log.info("Calling registration callback for {}.{}", db, collection);
            try {
                settings.getRegistrationCallback().run();
            } catch (Exception e) {
                log.warn("Registration callback failed: {}", e.getMessage());
            }
        }

        try {
            if (startingToken != null) {
                replayHistory(subscription, startingToken);
            }

            if (!subscription.isActive()) {
                if (subscription.getTerminalError() != null) {
                    throw new MorphiumDriverException(subscription.getTerminalError());
                }

                return subscription.getCursorId();
            }

            // liveness heartbeat, mirroring the wire driver: a fresh stamp means the watch
            // is registered and its loop is alive (consumed by ChangeStreamMonitor.isStreamLive)
            settings.setLastReplyAt(System.currentTimeMillis());

            // Use WatchMonitor with ReentrantLock/Condition to avoid pinning virtual threads
            // synchronized blocks pin carrier threads, limiting scalability to ~256 concurrent watches
            while (subscription.isActive()) {
                Integer maxTime = settings.getMaxTimeMS();
                // Use maxTimeMS if set, otherwise use a 5-second fallback timeout
                // to periodically check if the callback wants to continue
                long waitTime = (maxTime != null && maxTime > 0) ? maxTime : 5000;
                monitor.await(waitTime);
                settings.setLastReplyAt(System.currentTimeMillis());

                // Check if the callback wants to continue after each wait.
                // However, we must give pending async events a chance to be delivered first,
                // because event dispatch is asynchronous via eventDispatcher.execute().
                // Without this delay, we could deactivate the subscription BEFORE pending
                // events are delivered, causing events to be lost.
                if (!settings.getCb().isContinued()) {
                    // Give async event dispatcher time to deliver any pending events
                    // The deliver() method will call deactivate() after delivering if isContinued() is false
                    Thread.sleep(100);
                    // If still active after the delay, the deliver() method hasn't deactivated us yet
                    // which means there might be more events coming, or we should exit
                    if (subscription.isActive() && !settings.getCb().isContinued()) {
                        subscription.deactivate();
                        break;
                    }
                }
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } finally {
            unregisterSubscription(subscription);
            monitors.remove(monitor);
        }

        // The live path, mirroring the replay path above: a stream that ENDED because it could
        // not be served must not look like one the consumer closed. Checked after the finally
        // so the subscription is unregistered either way.
        if (subscription.getTerminalError() != null) {
            throw new MorphiumDriverException(subscription.getTerminalError());
        }

        return subscription.getCursorId();
    }

    private ChangeStreamSubscription findActiveSubscription(String namespaceKey, DriverTailableIterationCallback cb) {
        var subs = changeStreamSubscribers.get(namespaceKey);

        if (subs == null) {
            return null;
        }

        for (ChangeStreamSubscription sub : subs) {
            if (sub.isActive() && sub.callback == cb) {
                return sub;
            }
        }

        return null;
    }

    /** the reply of an aggregation that failed: a caller that reads documents gets the error instead of an empty result (GH-401) */
    private static final class FailedAggregation extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    private static void raiseFailedAggregation(Map<String, Object> reply) throws MorphiumDriverException {
        if (reply instanceof FailedAggregation) {
            MorphiumDriverException ex = new MorphiumDriverException(String.valueOf(reply.get("errmsg")));
            ex.setMongoCode(reply.get("code"));
            throw ex;
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> readAnswerFor(int queryId) throws MorphiumDriverException {
        // log.info("Reading answer for id " + queryId);
        stats.get(DriverStatsKey.REPLY_PROCESSED).incrementAndGet();
        Map<String, Object> data = commandResultsById.remove(queryId);
        if (data == null) {
            return List.of();
        }

        raiseFailedAggregation(data);

        if (data.containsKey("results")) {
            return ((List<Map<String, Object>>) data.get("results"));
        } else if (data.containsKey("cursor")) {
            var cursor = (Map<String, Object>) data.get("cursor");

            if (cursor.containsKey("firstBatch")) {
                return (List<Map<String, Object>>) cursor.get("firstBatch");
            }

            else if (cursor.containsKey("nextBatch")) {
                return (List<Map<String, Object>>) cursor.get("nextBatch");
            }
        }

        return null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public MorphiumCursor getAnswerFor(int queryId, int batchsize) throws MorphiumDriverException {
        stats.get(DriverStatsKey.REPLY_PROCESSED).incrementAndGet();
        Map<String, Object> data = commandResultsById.remove(queryId);
        if (data == null) {
            return new SingleBatchCursor(List.of());
        }

        raiseFailedAggregation(data);

        if (data.containsKey("cursor")) {
            Map<String, Object> cursorDoc = (Map<String, Object>) data.get("cursor");

            if (cursorDoc.containsKey("firstBatch")) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> firstBatch = cursorDoc.get("firstBatch") != null
                    ? new ArrayList<>((List<Map<String, Object>>) cursorDoc.get("firstBatch"))
                    : new ArrayList<>();
                long cursorId = cursorDoc.get("id") instanceof Number ? ((Number) cursorDoc.get("id")).longValue() : 0L;
                String namespace = cursorDoc.get("ns") instanceof String ? (String) cursorDoc.get("ns") : "";

                int effectiveBatchSize = batchsize > 0 ? batchsize : firstBatch.size();

                if (cursorId != 0) {
                    CursorResultBuffer buffer = activeQueryCursors.get(cursorId);

                    if ((effectiveBatchSize <= 0) && buffer != null && buffer.defaultBatchSize > 0) {
                        effectiveBatchSize = buffer.defaultBatchSize;
                    }
                }

                if (effectiveBatchSize <= 0) {
                    effectiveBatchSize = firstBatch.size() > 0 ? firstBatch.size() : 101;
                }

                return new InMemoryFindCursor(cursorId, namespace, firstBatch, effectiveBatchSize);
            }

            if (cursorDoc.containsKey("nextBatch")) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> nextBatch = cursorDoc.get("nextBatch") != null
                                                      ? (List<Map<String, Object>>) cursorDoc.get("nextBatch")
                                                      : List.of();
                return new SingleBatchCursor(nextBatch);
            }
        }

        List<Map<String, Object>> batch = new ArrayList<>();

        if (data.containsKey("results")) {
            batch = (List<Map<String, Object>>) data.get("results");
        }

        return new SingleBatchCursor(batch);
    }

    @Override
    public List<Map<String, Object>> readAnswerFor(MorphiumCursor crs) throws MorphiumDriverException {
        return crs.getBatch();
    }

    private volatile java.util.function.BooleanSupplier javaTimeAsBsonDate = () -> false;

    @Override
    public boolean isJavaTimeAsBsonDate() {
        return javaTimeAsBsonDate.getAsBoolean();
    }

    @Override
    public void setJavaTimeAsBsonDate(java.util.function.BooleanSupplier supplier) {
        this.javaTimeAsBsonDate = supplier == null ? () -> false : supplier;
    }

    // ---- #336 (MOR-127): the stored form -------------------------------------------------------
    // A wire driver sends a command through BsonEncoder, and what it reads back went through BsonDecoder. This driver has no wire: the entry points that take a command of a
    // caller (sendCommand, the bulk context, the typed aggregation, watch) send the values through both before the command runs, see EncodedForm. The direct public methods
    // (find, insert, store, update, delete, ..., runCommand) do not: their caller supplies the encoded form (PoppyDB calls them with values decoded from the wire).

    /** true by default; false keeps what a caller supplies as the Java object it is, as before 7.0 */
    private volatile java.util.function.BooleanSupplier storesEncodedForm = () -> true;

    /**
     * Set on the thread that runs a command that came through a normalising entry point: its values went through the encoder already, so the handlers do not check them a
     * second time (requireEncodableCommand), and the entry points below it do not encode them again.
     */
    private static final ThreadLocal<Boolean> ENCODED_FORM_ENTRY = new ThreadLocal<>();

    /** the switch as the driver reads it; not deprecated, for the code of this package */
    boolean storesEncodedForm() {
        return storesEncodedForm.getAsBoolean();
    }

    /**
     * Whether a command that is sent to this driver ({@code sendCommand}, the bulk context, the typed aggregation, {@code watch}) goes through the BSON encoder and decoder
     * before it runs, so that the driver stores and compares what a wire driver would read back from MongoDB (#336). On by default.
     *
     * @return true if the values of a command are stored in their encoded form
     * @deprecated since 7.0. The switch is a migration aid for tests that rely on the InMemoryDriver keeping the Java object a raw command supplied; it exists for the 7.x
     *             line and is removed in 8.0, where the encoded form is the only one. No replacement: correct the test (see docs/howtos/migration-v6-to-v7.md).
     */
    @Deprecated(since = "7.0", forRemoval = true)
    public boolean isStoresEncodedForm() {
        return storesEncodedForm();
    }

    /**
     * Switches the encoded form of this driver, see {@link #isStoresEncodedForm()}. A Morphium sets it from {@code driverSettings().inMemoryStoresEncodedForm}; call it
     * yourself only for a driver that is used without a Morphium.
     *
     * @param supplier read for every command; {@code null} restores the default (on)
     * @deprecated since 7.0. The switch is a migration aid for tests that rely on the InMemoryDriver keeping the Java object a raw command supplied; it exists for the 7.x
     *             line and is removed in 8.0, where the encoded form is the only one. No replacement: correct the test (see docs/howtos/migration-v6-to-v7.md).
     */
    @Deprecated(since = "7.0", forRemoval = true)
    public void setStoresEncodedForm(java.util.function.BooleanSupplier supplier) {
        this.storesEncodedForm = supplier == null ? () -> true : supplier;
    }

    /**
     * The normalisation of a command of a caller: the java.time rule as the wire driver applies it in MongoCommand.asMap(), then every value through the encoder and the
     * decoder. What the encoder refuses is refused as a wire driver refuses it, before anything ran.
     */
    private void encodedFormOf(MongoCommand<?> cmd) throws MorphiumDriverException {
        if (isJavaTimeAsBsonDate()) {
            cmd.applyJavaTimeAsBsonDate();
        }

        try {
            cmd.transformValues(EncodedForm::of);
        } catch (RuntimeException e) {
            throw EncodedForm.refused(e);
        }
    }

    @Override
    public  int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
        stats.get(DriverStatsKey.MSG_SENT).incrementAndGet();
        boolean encodedForm = storesEncodedForm();

        if (encodedForm) {
            encodedFormOf(cmd);
        } else if (isJavaTimeAsBsonDate()) {
            // the wire driver does this in MongoCommand.asMap(); this driver dispatches on the fields of the command and never calls it
            cmd.applyJavaTimeAsBsonDate();
        }

        Map<String, Object> cmdMap = cmd.asMap();
        if (namespaceChecks) {
            NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(cmdMap, namespaceLookup());
            if (refusal != null) {
                throw namespaceException(refusal);
            }
        }

        if (cmdMap.get("$db") == null) {
            throw new IllegalArgumentException("DB cannot be null");
        }

        Boolean outerEntry = ENCODED_FORM_ENTRY.get();
        ENCODED_FORM_ENTRY.set(encodedForm);

        try {
            // Use cached method lookup for lock-free command dispatch
            Class<?> cmdClass = cmd.getClass();
            Method method = commandMethodCache.computeIfAbsent(cmdClass, cls -> {
                try {
                    // anchored to InMemoryDriver.class - getClass() would miss the (inherited)
                    // handlers for subclassed drivers, getDeclaredMethod ignores inheritance
                    return InMemoryDriver.class.getDeclaredMethod("runCommand", cls);
                } catch (NoSuchMethodException e) {
                    throw new MorphiumException(e);
                }
            });

            var o = method.invoke(this, cmd);
            stats.get(DriverStatsKey.REPLY_RECEIVED);

            if (o instanceof Integer) {
                TailReply reply = TailReply.of(cmd, (Integer) o, tailCursors);

                if (reply == null) {
                    directTailReply.remove();
                } else {
                    directTailReply.set(reply);
                }

                return (Integer) o;
            }
        } catch (IllegalAccessException e) {
            throw new MorphiumException(e);
        } catch (InvocationTargetException e) {
            Throwable t = e.getTargetException();
            if (t instanceof MorphiumDriverException) {
                throw (MorphiumDriverException) t;
            }
            if (t instanceof RuntimeException) {
                throw (RuntimeException) t;
            }
            throw new MorphiumException(t);
        } finally {
            if (outerEntry == null) {
                ENCODED_FORM_ENTRY.remove();
            } else {
                ENCODED_FORM_ENTRY.set(outerEntry);
            }
        }

        return 0;
    }

    // ---- server-side auth surface (#245) -------------------------------------------------
    // Real SCRAM-SHA-1/SCRAM-SHA-256 verification against users stored in admin.system.users
    // (mongod-shaped documents, created by a working createUser). The wire conversation
    // (saslStart/saslContinue) is handled as special cases in runCommand(GenericCommand) -
    // the reflective dispatch cannot carry the raw payload. NOTE: authentication is verified
    // but NOT ENFORCED - unauthenticated commands still execute (enforcement is a separate
    // step with an explicit opt-in switch). X.509 and createRole remain honestly unimplemented.

    /**
     * Version reported by serverStatus here and by PoppyDB's buildInfo and hello msg.
     * PoppyDB releases in lockstep with morphium, so this is the real product version from
     * the Maven build - deliberately the PoppyDB version, not a MongoDB compatibility
     * version: protocol capabilities are negotiated via maxWireVersion, not this string.
     */
    public static final String REPORTED_SERVER_VERSION =
        de.caluga.morphium.MorphiumVersion.UNKNOWN_VERSION.equals(de.caluga.morphium.MorphiumVersion.getVersion())
        ? "0.0.0-dev" : de.caluga.morphium.MorphiumVersion.getVersion();

    private static final String USERS_DB = "admin";
    private static final String USERS_COLLECTION = "system.users";
    private static final String ROLES_DB = "admin";
    private static final String ROLES_COLLECTION = "system.roles";
    private static final long SCRAM_CONVERSATION_TTL_MS = 60_000;

    private record ScramConversationState(de.caluga.morphium.driver.inmem.auth.ScramServerConversation conversation,
                                          boolean skipEmptyExchange, long createdAt) {}

    private final Map<Integer, ScramConversationState> scramConversations = new ConcurrentHashMap<>();

    /**
     * dbHash: MD5 per collection over the BSON-encoded documents, plus a combined hash -
     * the one-command consistency check for comparing replica-set members after
     * failover/replication tests. Documents are hashed in a canonical order (sorted by
     * their encoded bytes), so two nodes holding the same data produce the same hash even
     * when initial sync and live replication materialized the lists in different order.
     * Optional {@code collections: [...]} restricts the hash to a subset.
     *
     * <p>Field order WITHIN each document is canonicalized too (keys sorted recursively, see
     * {@link #canonicalizeForHash}): this engine stores documents in hash-ordered maps and its
     * different apply paths materialize the same logical document with different key orders
     * (plain insert vs. the replace-style upsert that replication's idempotent replay and
     * update/replace events use). Real mongod's dbHash is byte-faithful instead - but real
     * mongod also preserves field order end-to-end, which this engine never promises. Hashing
     * the bytes verbatim made two replica-set nodes holding identical data report different
     * hashes after a benign duplicate-_id sync race, which made the replication consistency
     * check trigger a destructive full re-sync (drop + snapshot) of a healthy data-bearing
     * follower (EmptyNodeRestartWipeTest failure, 2026-08-30). Array element order remains
     * significant - it is part of BSON document equality.
     */
    private int handleDbHash(Map<String, Object> cmdMap) {
        long start = System.currentTimeMillis();
        String db = (String) cmdMap.get("$db");
        Map<String, List<Map<String, Object>>> dbMap = existingDB(db);
        List<String> requested = null;

        if (cmdMap.get("collections") instanceof List<?> l) {
            requested = new ArrayList<>();

            for (Object o : l) {
                requested.add(String.valueOf(o));
            }
        }

        try {
            java.security.MessageDigest combined = java.security.MessageDigest.getInstance("MD5");
            Map<String, Object> collHashes = new LinkedHashMap<>();

            if (dbMap != null) {
                for (String coll : new java.util.TreeSet<>(dbMap.keySet())) {
                    if (requested != null && !requested.contains(coll)) {
                        continue;
                    }

                    String hex = md5HexOfCollection(db, coll);
                    collHashes.put(coll, hex);
                    combined.update(hex.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
                }
            }

            int ret = commandNumber.incrementAndGet();
            var m = prepareResult();
            m.put("db", db);
            m.put("collections", collHashes);
            m.put("md5", java.util.HexFormat.of().formatHex(combined.digest()));
            m.put("timeMillis", System.currentTimeMillis() - start);
            addResult(ret, m);
            return ret;
        } catch (java.security.NoSuchAlgorithmException e) {
            return errorResult(1, "InternalError", "MD5 not available: " + e.getMessage());
        }
    }

    private String md5HexOfCollection(String db, String coll) throws java.security.NoSuchAlgorithmException {
        var lock = getCollectionLock(db, coll);
        lock.readLock().lock();

        try {
            List<Map<String, Object>> data = existingCollection(db, coll);
            java.security.MessageDigest md = java.security.MessageDigest.getInstance("MD5");

            if (data != null) {
                List<byte[]> encoded = new ArrayList<>(data.size());

                for (Map<String, Object> doc : data) {
                    try {
                        encoded.add(BsonEncoder.encodeDocument((Map<String, Object>) canonicalizeForHash(doc)));
                    } catch (Exception e) {
                        // a value the BSON encoder cannot handle must not break the hash command
                    }
                }

                encoded.sort(java.util.Arrays::compare);

                for (byte[] b : encoded) {
                    md.update(b);
                }
            }

            return java.util.HexFormat.of().formatHex(md.digest());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Key-sorted deep copy of a document for {@link #handleDbHash}: map keys are ordered by
     * their string form on every nesting level, list element order is preserved (BSON array
     * order is semantically significant, key order is not - this engine's apply paths do not
     * keep it stable, see the dbHash javadoc). Values that are neither maps nor lists are
     * shared, not copied - the copy exists only to feed the BSON encoder a canonical key
     * order, never to be mutated.
     */
    @SuppressWarnings("unchecked")
    private Object canonicalizeForHash(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> sorted = new TreeMap<>(Comparator.comparing(String::valueOf));
            sorted.putAll((Map<Object, Object>) map);
            Map<String, Object> result = new LinkedHashMap<>(sorted.size());

            for (Map.Entry<Object, Object> e : sorted.entrySet()) {
                result.put(String.valueOf(e.getKey()), canonicalizeForHash(e.getValue()));
            }

            return result;
        }

        if (value instanceof List<?> list) {
            List<Object> result = new ArrayList<>(list.size());

            for (Object o : list) {
                result.add(canonicalizeForHash(o));
            }

            return result;
        }

        return value;
    }

    /**
     * validate: a REAL consistency check between the collection data and its
     * CollectionIndexStore - every index entry must reference a live document, and every
     * document must be present in every index (the store indexes all documents, sparse or
     * not). Reports mongod's validate shape; detail lists are capped at 20 entries, the
     * error strings carry the full counts.
     */
    private int handleValidate(Map<String, Object> cmdMap) {
        String db = (String) cmdMap.get("$db");
        Object collObj = cmdMap.get("validate");

        if (!(collObj instanceof String coll)) {
            return errorResult(2, "BadValue", "validate requires a collection name");
        }

        List<Map<String, Object>> data = existingCollection(db, coll);

        if (data == null) {
            return errorResult(26, "NamespaceNotFound",
                    "Collection '" + db + "." + coll + "' does not exist to validate.");
        }

        var lock = getCollectionLock(db, coll);
        lock.readLock().lock();

        try {
            Set<Map<String, Object>> live = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            live.addAll(data);
            CollectionIndexStore store = getIndexStore(db, coll);
            Map<String, IndexDefinition> defs = store.definitionsByName();
            Doc keysPerIndex = Doc.of();
            List<String> errors = new ArrayList<>();
            List<Map<String, Object>> extraIndexEntries = new ArrayList<>();
            List<Map<String, Object>> missingIndexEntries = new ArrayList<>();
            long extraCount = 0;
            long missingCount = 0;

            for (String idxName : defs.keySet()) {
                long keys = 0;
                Set<Map<String, Object>> seen = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
                var it = store.orderedScan(idxName, false);

                while (it.hasNext()) {
                    Map<String, Object> d = it.next();
                    keys++;

                    if (live.contains(d)) {
                        seen.add(d);
                    } else {
                        extraCount++;

                        if (extraIndexEntries.size() < 20) {
                            extraIndexEntries.add(Doc.of("indexName", idxName, "_id", d.get("_id")));
                        }
                    }
                }

                for (Map<String, Object> d : data) {
                    if (!seen.contains(d)) {
                        missingCount++;

                        if (missingIndexEntries.size() < 20) {
                            missingIndexEntries.add(Doc.of("indexName", idxName, "_id", d.get("_id")));
                        }
                    }
                }

                keysPerIndex.put(idxName, keys);
            }

            if (extraCount > 0) {
                errors.add(extraCount + " index entr" + (extraCount == 1 ? "y" : "ies")
                        + " referencing documents that are not in the collection (stale index state)");
            }

            if (missingCount > 0) {
                errors.add(missingCount + " document" + (missingCount == 1 ? "" : "s")
                        + " missing from one or more indexes");
            }

            int ret = commandNumber.incrementAndGet();
            var m = prepareResult();
            m.put("ns", db + "." + coll);
            m.put("nrecords", (long) data.size());
            m.put("nIndexes", defs.size());
            m.put("keysPerIndex", keysPerIndex);
            m.put("nInvalidDocuments", 0L);
            m.put("valid", errors.isEmpty());
            m.put("repaired", false);
            m.put("warnings", new ArrayList<>());
            m.put("errors", errors);
            m.put("extraIndexEntries", extraIndexEntries);
            m.put("missingIndexEntries", missingIndexEntries);
            addResult(ret, m);
            return ret;
        } finally {
            lock.readLock().unlock();
        }
    }

    // ---- memory watermark ---------------------------------------------------------------
    // An in-memory store dies of OOM when producers outrun consumers - and a replica set
    // dies COMPLETELY, because replication copies the data volume to every node. Above the
    // reject watermark, document-creating writes (insert/store) are refused with
    // ExceededMemoryLimit (146) while updates, deletes and TTL sweeps stay allowed - the
    // drain paths (messaging processed-marks, lock deletes, expiry) must keep working or
    // the system could never get back under the watermark. A write is refused only when
    // TWO numbers are over the line: the raw used/max gauge, and the heap occupancy at the
    // end of the most recent collection (heapUsedAfterGcPercent). Each is an upper bound
    // on the live set at its own instant - the raw gauge counts every byte of collectable
    // garbage and routinely reads >90% under allocation-heavy load with -Xms==-Xmx; the
    // after-GC reading counts only the garbage the last collection did not look at (#368).
    // Neither can be BELOW the live set, which is why the decision may err toward refusing
    // and cannot err toward an OOM by more than what was allocated since the last young
    // pause. The raw gauge is checked first: three native calls, and being the larger of
    // the two it lets the common case skip the rest.

    private volatile int memoryWarnPercent = 75;
    private volatile int memoryRejectPercent = 90;
    private final AtomicBoolean memoryWarnActive = new AtomicBoolean(false);
    private final ThreadLocal<Boolean> nestingLimitBypass = ThreadLocal.withInitial(() -> Boolean.FALSE);
    private static final ThreadLocal<Boolean> memoryGuardBypass = ThreadLocal.withInitial(() -> Boolean.FALSE);
    // See suppressChangeStreamEvents(): thread-local because the replication initial sync runs on
    // its own dedicated thread, and only THAT thread's writes must go unobserved.
    private static final ThreadLocal<Boolean> changeStreamSuppressed = ThreadLocal.withInitial(() -> Boolean.FALSE);

    /** Warn/reject thresholds in percent of max heap; 100 disables the respective stage. */
    public void setMemoryWatermarks(int warnPercent, int rejectPercent) {
        if (warnPercent < 1 || warnPercent > 100 || rejectPercent < 1 || rejectPercent > 100) {
            throw new IllegalArgumentException("memory watermarks must be in 1..100 (100 = disabled)");
        }

        this.memoryWarnPercent = warnPercent;
        this.memoryRejectPercent = rejectPercent;
    }

    public int getMemoryWarnPercent() {
        return memoryWarnPercent;
    }

    public int getMemoryRejectPercent() {
        return memoryRejectPercent;
    }

    /** True while heap occupancy is above the warn watermark (hysteresis: re-arms 5% below). */
    public boolean isMemoryWarnActive() {
        return memoryWarnActive.get();
    }

    /** Current JVM heap occupancy in percent of the maximum heap - includes collectable garbage. */
    public double heapUsedPercent() {
        Runtime rt = Runtime.getRuntime();
        return 100.0 * (rt.totalMemory() - rt.freeMemory()) / rt.maxMemory();
    }

    /**
     * Heap occupancy at the end of the most recent garbage collection, in percent of the maximum
     * heap. An upper bound on the live set as of that collection: what a collection leaves behind
     * is the live data plus the garbage it did not look at - after a young collection the whole
     * old generation, after a full collection nothing. It is never below the live set, and it is
     * the tightest bound there is without a marking cycle; see {@link HeapAfterGc} for why neither
     * the last "major" collection nor the lowest recent reading is a better one.
     *
     * <p>The raw gauge ({@link #heapUsedPercent()}) is the other bound: with -Xms==-Xmx the JVM
     * only collects when the heap is nearly full, so raw occupancy sits above 90% under
     * allocation-heavy load even when the next GC would free most of it. Falls back to the raw
     * gauge while no collection has been observed (fresh JVM, or a JVM without GC notifications) -
     * conservative, and on HotSpot short-lived: a heap anywhere near the watermark collects on its
     * own.
     */
    public double heapUsedAfterGcPercent() {
        HeapAfterGc.install();
        HeapAfterGc.Reading r = HeapAfterGc.latest();
        return r == null ? heapUsedPercent() : 100.0 * r.usedBytes / Runtime.getRuntime().maxMemory();
    }

    /**
     * How old the reading behind {@link #heapUsedAfterGcPercent()} is, in milliseconds, or -1 when
     * it is the raw gauge because no collection has been observed yet (#368). Exposed through
     * {@code serverStatus.memoryWatermark} so an operator can tell a number taken a moment ago from
     * one taken before the last bulk delete. It does not soften the decision: an old reading is
     * still the newest bound there is, and the raw gauge covers what happened since.
     */
    public long heapUsedAfterGcAgeMs() {
        HeapAfterGc.install();
        HeapAfterGc.Reading r = HeapAfterGc.latest();
        return r == null ? -1 : r.ageMs(System.currentTimeMillis());
    }

    /**
     * try-with-resources scope during which the memory guard is bypassed on this thread.
     * Replication applies and the initial sync MUST NOT be rejected: the primary is the
     * gate, and a secondary refusing to apply what the primary accepted would silently
     * diverge.
     */
    public MemoryGuardBypassScope bypassMemoryGuard() {
        memoryGuardBypass.set(Boolean.TRUE);
        return new MemoryGuardBypassScope();
    }

    public static final class MemoryGuardBypassScope implements AutoCloseable {
        @Override
        public void close() {
            memoryGuardBypass.set(Boolean.FALSE);
        }
    }

    /** Deepest element a stored document may have, a top level field has depth 1. The limit of mongod. */
    public static final int MAX_STORED_NESTING_DEPTH = 180;

    private static final int MAX_AGGREGATION_RESULT_DEPTH = 200;

    /**
     * try-with-resources scope for replication applies on this thread: the primary is the gate, data it has already accepted is stored here whatever its
     * nesting depth is.
     */
    public NestingLimitBypassScope bypassNestingLimit() {
        boolean previous = nestingLimitBypass.get();
        nestingLimitBypass.set(Boolean.TRUE);
        return new NestingLimitBypassScope(previous);
    }

    public final class NestingLimitBypassScope implements AutoCloseable {
        private final boolean previous;

        private NestingLimitBypassScope(boolean previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            nestingLimitBypass.set(previous);
        }
    }

    private final ThreadLocal<Boolean> bypassValidation = ThreadLocal.withInitial(() -> Boolean.FALSE);

    /**
     * try-with-resources scope for the writes of one command that carries {@code bypassDocumentValidation}. With {@code false} it changes nothing, so that a
     * nested command cannot take the flag of the outer one away. Whoever opens it has checked that the caller may.
     */
    public BypassValidationScope bypassDocumentValidation(boolean bypass) {
        boolean previous = bypassValidation.get();
        bypassValidation.set(previous || bypass);
        return new BypassValidationScope(previous);
    }

    public final class BypassValidationScope implements AutoCloseable {
        private final boolean previous;

        private BypassValidationScope(boolean previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            bypassValidation.set(previous);
        }
    }

    CollectionValidator validator(String db, String collection) {
        Map<String, CollectionValidator> ofDb = validators.get(db);
        return ofDb == null ? null : ofDb.get(collection);
    }

    public boolean hasValidator(String db, String collection) {
        return validator(db, collection) != null;
    }

    private void removeValidator(String db, String collection) {
        Map<String, CollectionValidator> ofDb = validators.get(db);

        if (ofDb != null) {
            ofDb.remove(collection);
        }
    }

    /** an update that fails the whole command, also an unordered one; the statements before it have run */
    public static final class UpdateCommandRefusal extends MorphiumDriverException {
        UpdateCommandRefusal(int code, String message) {
            super(message);
            setMongoCode(code);
        }
    }

    /**
     * The checks mongod makes while it parses an update command, for all statements before the first one runs: the shape of {@code q}, {@code u} and
     * {@code c}. PoppyDB uses them for the updates of the wire.
     */
    public static void checkUpdateStatements(List<?> statements) throws MorphiumDriverException {
        if (statements == null) {
            return;
        }

        for (Object o : statements) {
            if (!(o instanceof Map<?, ?> statement)) {
                continue;
            }

            requireObject(statement, "q");
            Object u = statement.get("u");

            if (!statement.containsKey("u")) {
                throw commandError(40414, "IDLFailedToParse", "BSON field 'update.updates.u' is missing but a required field");
            }

            if (u instanceof List<?> stages) {
                for (Object stage : stages) {
                    if (!(stage instanceof Map)) {
                        throw commandError(14, "TypeMismatch", "Each element of the 'pipeline' array must be an object");
                    }
                }
            } else if (!(u instanceof Map)) {
                throw commandError(9, "FailedToParse", "Update argument must be either an object or an array");
            }

            if (statement.get("c") != null) {
                requireObject(statement, "c");
            }
        }
    }

    private static void requireObject(Map<?, ?> statement, String field) throws MorphiumDriverException {
        Object value = statement.get(field);

        if (value == null) {
            throw commandError(40414, "IDLFailedToParse", "BSON field 'update.updates." + field + "' is missing but a required field");
        }

        if (!(value instanceof Map)) {
            throw commandError(14, "TypeMismatch", "BSON field 'update.updates." + field + "' is the wrong type '" + bsonTypeName(value)
                               + "', expected type 'object'");
        }
    }

    /**
     * The variables of a pipeline-style update: the {@code let} of the command, whose values are expressions, and the constants {@code c} of the
     * statement. The names are without "$$".
     */
    public static Map<String, Object> updateVariables(Map<String, Object> let, Map<String, Object> constants) {
        Map<String, Object> variables = new LinkedHashMap<>();

        if (let != null) {
            for (Map.Entry<String, Object> e : let.entrySet()) {
                Object value = e.getValue();

                if (value instanceof Map || value instanceof String s && s.startsWith("$")) {
                    value = Expr.parse(value).evaluate(new HashMap<>());
                }

                variables.put(e.getKey(), value);
            }
        }

        if (constants != null) {
            variables.putAll(constants);
        }

        return variables;
    }

    /** a write that is refused per statement: it goes into writeErrors also for an ordered command */
    private static final class ValidationRefusal extends MorphiumDriverException {
        ValidationRefusal(String message, int code, String codeName) {
            super(message);
            setMongoCode(code);
            setMongoReason(codeName);
        }
    }

    /**
     * The one check of the validation rule of a collection, for every path that writes a document (#630). It runs on the document as it would be stored, before
     * anything is changed. Data that is stored as received is not checked: the node it comes from has done that.
     *
     * @param rule   of the collection, null if it has none
     * @param before the stored document that is changed, null for a new one
     * @return the error to report, null if the document may be written
     */
    MorphiumDriverException validationError(CollectionValidator rule, String db, String collection, Map<String, Object> before, Map<String, Object> after) {
        if (rule == null || asReceived.get()) {
            return null;
        }

        String level = rule.level();

        if (bypassValidation.get()) {
            return !"constraint".equals(level) && !rule.preparedForConstraint() ? null
                   : new ValidationRefusal("bypassDocumentValidation is not permitted with 'constraint' validation level or "
                                           + "while prepareConstraintValidationLevel is set", 2, "BadValue");
        }

        if (rule.broken() != null) {
            return new ValidationRefusal("Document failed validation: the validator of " + db + "." + collection + " cannot be enforced on this node: "
                                         + rule.broken(), 121, "DocumentValidationFailure");
        }

        if (!rule.hasValidator() || "off".equals(level) || rule.matches(after)) {
            return null;
        }

        // moderate: a document that was invalid already may be changed
        if ("moderate".equals(level) && before != null && !rule.matches(before)) {
            return null;
        }

        if (!"error".equals(rule.action())) {
            // no contents and no _id in a log line
            log.warn("Document failed validation in {}.{} (validationAction {})", db, collection, rule.action());

            if ("warn".equals(rule.action())) {
                return null;
            }
        }

        MorphiumDriverException ex = new ValidationRefusal("Document failed validation", 121, "DocumentValidationFailure");
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("failingDocumentId", after.get("_id"));
        info.put("details", rule.details(after));
        ex.setErrInfo(info);
        return ex;
    }

    /** the write error of a refused document, with the errInfo of mongod */
    private static Map<String, Object> writeErrorOf(int index, MorphiumDriverException e) {
        Map<String, Object> ret = Doc.of("index", index, "code", e.getMongoCode(), "errmsg", e.getMessage());

        if (e.getErrInfo() != null) {
            ret.put("errInfo", e.getErrInfo());
        }

        return ret;
    }

    private final ThreadLocal<Boolean> asReceived = ThreadLocal.withInitial(() -> Boolean.FALSE);

    /**
     * try-with-resources scope for data that another node or a dump has already accepted, on this thread: it is stored here as it is. A compound index with
     * {@code expireAfterSeconds}, which an older version allowed, is created without TTL instead of being refused.
     */
    public AsReceivedScope storeAsReceived() {
        boolean previous = asReceived.get();
        asReceived.set(Boolean.TRUE);
        return new AsReceivedScope(previous);
    }

    public final class AsReceivedScope implements AutoCloseable {
        private final boolean previous;

        private AsReceivedScope(boolean previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            asReceived.set(previous);
        }
    }

    /**
     * try-with-resources scope during which writes performed by this thread emit NO change-stream
     * events: nothing is recorded into the change-stream history and nothing is dispatched to
     * subscribers.
     *
     * <p>Used by PoppyDB's replication initial sync (wipe + snapshot copy), mirroring MongoDB's
     * semantics that initial-sync writes are never oplogged. Without this, a re-syncing secondary
     * broadcasts its own {@code clearLocalDatabases()} wipe as live {@code drop} events - and
     * during a leadership transition the OTHER nodes' still-running old ReplicationManagers
     * (watching the demoted ex-primary) faithfully apply those drops to their own data,
     * destroying {@code admin.system.users} cluster-wide (observed as the
     * StepdownReplicationTest flake: the freshly-promoted primary itself applied the demoted
     * node's wipe-drop right before/while being promoted).
     */
    public ChangeStreamSuppressionScope suppressChangeStreamEvents() {
        changeStreamSuppressed.set(Boolean.TRUE);
        return new ChangeStreamSuppressionScope();
    }

    public static final class ChangeStreamSuppressionScope implements AutoCloseable {
        @Override
        public void close() {
            changeStreamSuppressed.set(Boolean.FALSE);
        }
    }

    private void checkMemoryWatermark() throws MorphiumDriverException {
        if (memoryWarnPercent >= 100 && memoryRejectPercent >= 100) {
            return;
        }

        if (Boolean.TRUE.equals(memoryGuardBypass.get())) {
            return;
        }

        // Two volatile reads once installed. Done here rather than on first use of the reading so
        // the listener is in place before the first collection that matters - otherwise the first
        // write over the line on a fresh JVM would be decided on the raw gauge.
        HeapAfterGc.install();
        double used = heapUsedPercent();

        // fast path: the live set can never exceed the raw gauge, so below the thresholds
        // the after-GC reading is not consulted at all on the hot write path
        double live = -1;

        if (used >= memoryWarnPercent && memoryWarnPercent < 100) {
            live = heapUsedAfterGcPercent();

            if (live >= memoryWarnPercent && memoryWarnActive.compareAndSet(false, true)) {
                log.warn("Heap occupancy after the last collection {}% crossed the warn watermark ({}%) - "
                         + "document-creating writes will be rejected at {}%", Math.round(live),
                         memoryWarnPercent, memoryRejectPercent);
            }
        } else if (used < memoryWarnPercent - 5 && memoryWarnActive.compareAndSet(true, false)) {
            log.info("Heap occupancy {}% dropped below the warn watermark ({}%)", Math.round(used), memoryWarnPercent);
        }

        if (used >= memoryRejectPercent && memoryRejectPercent < 100) {
            if (live < 0) {
                live = heapUsedAfterGcPercent();
            }

            // Both bounds are over the line. The after-GC reading may still be counting garbage the
            // last collection did not look at (#368), so refusing here can be wrong - in the
            // direction the caller can recover from: a retryable error now, and the collector's next
            // cycle corrects the reading. The reading cannot be wrong in the other direction, and an
            // OOM is not recoverable. So this errs toward refusing, and does not ask the JVM for a
            // full collection to settle the question - see HeapAfterGc for why that cure was worse
            // than the disease.
            if (live >= memoryRejectPercent) {
                MorphiumDriverException ex = new MorphiumDriverException(
                    "heap occupancy after the last collection " + Math.round(live) + "% is above the memory "
                    + "watermark (" + memoryRejectPercent + "%) - refusing to create new documents; delete "
                    + "data, wait for TTL expiry or raise the heap");
                ex.setMongoCode(146); // ExceededMemoryLimit
                throw ex;
            }
        }
    }

    /**
     * Names of every command this driver can execute - the typed command classes plus the
     * raw-map specials handled directly in runCommand. PoppyDB's listCommands builds on this.
     */
    public Set<String> getSupportedCommandNames() {
        var names = new java.util.TreeSet<String>();

        for (String name : commandsCache.keySet()) {
            // abstract command bases register with a null name - not a wire command
            if (name != null) {
                names.add(name);
            }
        }

        names.addAll(Set.of("serverStatus", "bulkWrite", "saslStart", "saslContinue", "createUser", "updateUser",
                "dropUser", "usersInfo", "createRole", "updateRole", "dropRole", "rolesInfo",
                "grantRolesToUser", "revokeRolesFromUser", "registerMessagingCollection",
                "unregisterMessagingSubscriber", "dbHash", "validate", "collMod"));
        return names;
    }

    private int errorResult(int code, String codeName, String errmsg) {
        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of(
            "ok", 0.0,
            "code", code,
            "codeName", codeName,
            "errmsg", errmsg)));
        return requestId;
    }

    private int authNotImplemented(String commandName, int code, String codeName, String detail) {
        return errorResult(code, codeName, commandName + " is not supported by InMemoryDriver/PoppyDB: " + detail);
    }

    /**
     * {@code usersInfo} - what {@code db.getUsers()} and {@code db.getUser(name)} send. Reads the
     * documents {@code createUser} stored in {@code admin.system.users} and projects them into the
     * shape mongod answers with.
     *
     * <p>Accepts the argument forms mongod does: {@code 1} (all users of the database the command
     * was issued against), a plain name, a {@code {user, db}} document, or a list of either; plus
     * {@code forAllDBs} to cross database boundaries. An unknown user is not an error - the users
     * array simply comes back empty.
     *
     * <p>{@code credentials} (the SCRAM salts and stored keys) are omitted unless
     * {@code showCredentials} is requested, exactly as mongod does - listing users must not hand
     * out password material by default. The mechanisms themselves are reported either way, since
     * a client needs to know what a user can authenticate with.
     */
    @SuppressWarnings("unchecked")
    private int usersInfoInternal(Map<String, Object> cmdMap) {
        String requestDb = (String) cmdMap.get("$db");
        Object argument = cmdMap.get("usersInfo");
        boolean showCredentials = Boolean.TRUE.equals(cmdMap.get("showCredentials"));
        boolean forAllDBs = Boolean.TRUE.equals(cmdMap.get("forAllDBs"));

        // Selectors are the (db, user) pairs asked for; empty means "every user in scope".
        List<String> wantedIds = new ArrayList<>();
        boolean allInScope = false;

        for (Object entry : argument instanceof List ? (List<Object>) argument : List.of(argument == null ? 1 : argument)) {
            if (entry instanceof Map) {
                Map<String, Object> spec = (Map<String, Object>) entry;
                Object user = spec.get("user");
                Object db = spec.get("db");

                if (user == null) {
                    return errorResult(2, "BadValue", "UserName must contain a field named: user");
                }

                wantedIds.add(de.caluga.morphium.driver.inmem.auth.UserDocuments
                        .userId(db == null ? requestDb : db.toString(), user.toString()));
            } else if (entry instanceof String) {
                wantedIds.add(de.caluga.morphium.driver.inmem.auth.UserDocuments
                        .userId(requestDb, (String) entry));
            } else {
                // Numeric 1 (or anything else mongod treats as "all")
                allInScope = true;
            }
        }

        List<Map<String, Object>> result = new ArrayList<>();

        try {
            List<Map<String, Object>> users = existingCollection(USERS_DB, USERS_COLLECTION);
            if (users == null) {
                users = List.of();
            }
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(USERS_DB, USERS_COLLECTION);
            lock.readLock().lock();

            try {
                for (Map<String, Object> doc : users) {
                    if (allInScope) {
                        if (!forAllDBs && !requestDb.equals(doc.get("db"))) {
                            continue;
                        }
                    } else if (!wantedIds.contains(String.valueOf(doc.get("_id")))) {
                        continue;
                    }

                    result.add(projectUserDocument(doc, showCredentials));
                }
            } finally {
                lock.readLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not read users: " + e.getMessage());
        }

        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("users", result, "ok", 1.0)));
        return requestId;
    }

    /** Copies a stored user document into the mongod-shaped answer of {@code usersInfo}. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> projectUserDocument(Map<String, Object> doc, boolean showCredentials) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("_id", doc.get("_id"));
        out.put("user", doc.get("user"));
        out.put("db", doc.get("db"));

        if (doc.get("customData") != null) {
            out.put("customData", doc.get("customData"));
        }

        out.put("roles", doc.get("roles") == null ? new ArrayList<>() : doc.get("roles"));

        Object credentials = doc.get("credentials");

        if (credentials instanceof Map) {
            out.put("mechanisms", new ArrayList<>(((Map<String, Object>) credentials).keySet()));
        } else {
            out.put("mechanisms", new ArrayList<>());
        }

        if (showCredentials && credentials != null) {
            out.put("credentials", credentials);
        }

        return out;
    }

    private Map<String, Object> findUserDocument(String authDb, String user) {
        try {
            List<Map<String, Object>> users = existingCollection(USERS_DB, USERS_COLLECTION);
            if (users == null) {
                return null;
            }
            String id = de.caluga.morphium.driver.inmem.auth.UserDocuments.userId(authDb, user);

            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(USERS_DB, USERS_COLLECTION);
            lock.readLock().lock();
            try {
                for (Map<String, Object> doc : users) {
                    if (id.equals(doc.get("_id"))) {
                        return doc;
                    }
                }
            } finally {
                lock.readLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            log.warn("could not access {}.{}", USERS_DB, USERS_COLLECTION, e);
        }

        return null;
    }

    private int createUserInternal(String db, String user, String pwd, List<Object> roles, List<String> mechanisms,
                                   Map<String, Object> customData) {
        requireNoTransaction("createUser");
        // Fast pre-lock check only for the common "already exists" answer - the authoritative
        // check happens under the write lock below, because two concurrent createUsers must not
        // both act on the same pre-lock snapshot (that was the TOCTOU: both passed this check
        // and both inserted, leaving duplicate _id documents in admin.system.users).
        if (findUserDocument(db, user) != null) {
            return errorResult(51003, "Location51003", "User \"" + user + "@" + db + "\" already exists");
        }
        String unknownRole = findUnknownRole(roles, db);
        if (unknownRole != null) {
            return errorResult(31, "RoleNotFound", "Could not find role: " + unknownRole);
        }

        String id = de.caluga.morphium.driver.inmem.auth.UserDocuments.userId(db, user);

        try {
            // built speculatively outside the locks - the SCRAM key derivation is expensive
            // (~ms range) and a losing racer simply discards the document
            Map<String, Object> doc = de.caluga.morphium.driver.inmem.auth.UserDocuments
                .buildUserDocument(db, user, pwd, roles, mechanisms);
            if (customData != null) {
                doc.put("customData", customData);
            }
            // the stored document must not alias the maps of the caller (MOR-163)
            doc = copyOrdered(doc);
            // Resolved INSIDE the lock on purpose: getCollection() CREATES the collection when
            // it does not exist yet. Fetched before locking, two concurrent user writes each
            // created their own list, then checked that (empty) list and acted on it - the
            // last put() won the map, so exactly one document survived while both callers were
            // told they had succeeded. This is the residual half of the createUser TOCTOU: the
            // earlier fix closed the "both see no user" window but left the "both create the
            // collection" one, which opens only on the very first user write of a fresh
            // instance - exactly what a concurrency test does.
            List<Map<String, Object>> users = getCollection(USERS_DB, USERS_COLLECTION);
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(USERS_DB, USERS_COLLECTION);
            lock.writeLock().lock();
            try {
                for (Map<String, Object> existing : users) {
                    if (id.equals(existing.get("_id"))) {
                        // lost the race against a concurrent create since the pre-lock check
                        return errorResult(51003, "Location51003",
                            "User \"" + user + "@" + db + "\" already exists");
                    }
                }

                users.add(doc);
                // The user-write paths mutate this list directly, bypassing the generic
                // write path that maintains CollectionIndexStore. Without this the store
                // for admin.system.users goes permanently stale once anything has built
                // it (any generic find/count/insert on that namespace does), so a generic
                // insert's duplicate-_id check would not see users created by command,
                // and index-backed finds would miss them. Invalidate rather than patch -
                // same contract createIndex uses; the next read rebuilds it.
                invalidateIndexStore(USERS_DB, USERS_COLLECTION);
                notifyWatchers(USERS_DB, USERS_COLLECTION, "insert", doc);
            } finally {
                lock.writeLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not store user: " + e.getMessage());
        }

        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    /**
     * mongod-compatible {@code updateUser}: rebuilds the SCRAM credentials when a new {@code pwd}
     * is given (each mechanism gets a freshly generated salt - reusing the old one would tie the
     * new credentials cryptographically to the old password) and/or replaces {@code roles}.
     * {@code buildUserDocument}'s {@code _id} is derived from db+user alone, so the replacement
     * document keeps the same {@code _id} as the document it replaces without any extra bookkeeping.
     *
     * <p>Mechanism semantics follow mongod: a pwd change WITHOUT {@code mechanisms} preserves the
     * user's existing mechanism set (it does not reset to the both-mechanisms default), and
     * {@code mechanisms} without {@code pwd} is a subset-only update that keeps the stored
     * credentials of the named mechanisms and drops the rest. {@code customData} follows mongod
     * too: replaced wholesale when given (also as the only field), preserved when omitted.
     * Not modeled: {@code authenticationRestrictions}.
     */
    private int updateUserInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("updateUser");
        String db = (String) cmdMap.get("$db");
        String user = (String) cmdMap.get("updateUser");

        if (user == null || user.isBlank()) {
            return errorResult(2, "BadValue", "updateUser requires a user name");
        }

        // Shape-check every optional field BEFORE casting: a client sending e.g. roles as a
        // string must get a mongod-style BadValue command error, not an uncaught
        // ClassCastException out of the command handler.
        Object pwdRaw = cmdMap.get("pwd");
        if (pwdRaw != null && (!(pwdRaw instanceof String) || ((String) pwdRaw).isBlank())) {
            return errorResult(2, "BadValue", "pwd must be a non-empty string");
        }
        String pwd = (String) pwdRaw;

        Object rolesRaw = cmdMap.get("roles");
        if (rolesRaw != null && !(rolesRaw instanceof List)) {
            return errorResult(2, "BadValue", "roles must be an array");
        }
        @SuppressWarnings("unchecked")
        List<Object> roles = (List<Object>) rolesRaw;

        Object mechanismsRaw = cmdMap.get("mechanisms");
        if (mechanismsRaw != null && !(mechanismsRaw instanceof List)) {
            return errorResult(2, "BadValue", "mechanisms must be an array");
        }
        @SuppressWarnings("unchecked")
        List<String> mechanisms = (List<String>) mechanismsRaw;
        if (mechanisms != null) {
            if (mechanisms.isEmpty()) {
                return errorResult(2, "BadValue", "mechanisms field must not be empty");
            }
            for (Object m : (List<?>) mechanisms) {
                if (!(m instanceof String)) {
                    return errorResult(2, "BadValue", "mechanisms must be an array of strings");
                }
            }
        }

        Object customDataRaw = cmdMap.get("customData");
        if (customDataRaw != null && !(customDataRaw instanceof Map)) {
            return errorResult(2, "BadValue", "customData must be a document");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> customData = (Map<String, Object>) customDataRaw;

        if (pwd == null && roles == null && mechanisms == null && customData == null) {
            return errorResult(2, "BadValue",
                "updateUser requires at least one of pwd, roles, mechanisms or customData");
        }

        // Fast pre-lock check only for the common "no such user" answer. The authoritative
        // resolve happens under the write lock below - two concurrent updateUsers must not
        // both act on the same pre-lock snapshot (that was the TOCTOU: the loser's
        // users.remove(existing) missed and its add(replacement) produced a duplicate _id).
        if (findUserDocument(db, user) == null) {
            return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
        }
        if (roles != null) {
            String unknownRole = findUnknownRole(roles, db);
            if (unknownRole != null) {
                return errorResult(31, "RoleNotFound", "Could not find role: " + unknownRole);
            }
        }

        String id = de.caluga.morphium.driver.inmem.auth.UserDocuments.userId(db, user);

        try {
            Map<String, Object> replacement;
            // Resolved INSIDE the lock on purpose: getCollection() CREATES the collection when
            // it does not exist yet. Fetched before locking, two concurrent user writes each
            // created their own list, then checked that (empty) list and acted on it - the
            // last put() won the map, so exactly one document survived while both callers were
            // told they had succeeded. This is the residual half of the createUser TOCTOU: the
            // earlier fix closed the "both see no user" window but left the "both create the
            // collection" one, which opens only on the very first user write of a fresh
            // instance - exactly what a concurrency test does.
            List<Map<String, Object>> users = getCollection(USERS_DB, USERS_COLLECTION);
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(USERS_DB, USERS_COLLECTION);
            lock.writeLock().lock();
            try {
                Map<String, Object> current = null;
                for (Map<String, Object> doc : users) {
                    if (id.equals(doc.get("_id"))) {
                        current = doc;
                        break;
                    }
                }

                if (current == null) {
                    // lost the race against a concurrent removal since the pre-lock check
                    return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
                }

                if (pwd != null) {
                    @SuppressWarnings("unchecked")
                    List<Object> effectiveRoles = roles != null ? roles : (List<Object>) current.get("roles");
                    // mongod preserves the user's existing mechanism set when the command
                    // omits "mechanisms" - passing null through to buildUserDocument would
                    // instead reset to BOTH defaults, silently re-arming SCRAM-SHA-1
                    // credentials for a user deliberately created SHA-256-only
                    // (2026-08-06 review finding).
                    List<String> effectiveMechanisms = mechanisms;
                    if (effectiveMechanisms == null && current.get("credentials") instanceof Map) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> currentCreds = (Map<String, Object>) current.get("credentials");
                        effectiveMechanisms = new ArrayList<>(currentCreds.keySet());
                    }
                    replacement = de.caluga.morphium.driver.inmem.auth.UserDocuments
                        .buildUserDocument(db, user, pwd, effectiveRoles, effectiveMechanisms);
                    // buildUserDocument creates a fresh document - customData would silently
                    // vanish on every pwd change without this carry-over (mongod preserves it
                    // when omitted, replaces it wholesale when given)
                    Object effectiveCustomData = customData != null ? customData : current.get("customData");
                    if (effectiveCustomData != null) {
                        replacement.put("customData", effectiveCustomData);
                    }
                } else {
                    replacement = new LinkedHashMap<>(current);
                    if (roles != null) {
                        replacement.put("roles", roles);
                    }
                    if (customData != null) {
                        replacement.put("customData", customData);
                    }
                    if (mechanisms != null) {
                        // mongod: mechanisms without pwd is legal only as a SUBSET of the
                        // user's existing mechanisms - the stored credentials for the named
                        // mechanisms are kept verbatim (they can't be re-derived without the
                        // password), all others are dropped.
                        @SuppressWarnings("unchecked")
                        Map<String, Object> currentCreds = current.get("credentials") instanceof Map
                            ? (Map<String, Object>) current.get("credentials")
                            : java.util.Map.of();
                        Map<String, Object> keptCreds = new LinkedHashMap<>();
                        for (Object m : (List<?>) mechanisms) {
                            Object cred = currentCreds.get(m);
                            if (cred == null) {
                                return errorResult(2, "BadValue",
                                    "mechanisms field must be a subset of previously set mechanisms");
                            }
                            keptCreds.put((String) m, cred);
                        }
                        replacement.put("credentials", keptCreds);
                    }
                }

                // the stored document must not alias the maps of the caller (MOR-163)
                replacement = copyOrdered(replacement);
                users.removeIf(doc -> id.equals(doc.get("_id")));
                users.add(replacement);
                // The user-write paths mutate this list directly, bypassing the generic
                // write path that maintains CollectionIndexStore. Without this the store
                // for admin.system.users goes permanently stale once anything has built
                // it (any generic find/count/insert on that namespace does), so a generic
                // insert's duplicate-_id check would not see users created by command,
                // and index-backed finds would miss them. Invalidate rather than patch -
                // same contract createIndex uses; the next read rebuilds it.
                //
                // AFTER the add, not between remove and add: getIndexStore() is reachable
                // with no collection lock held (the explain path and the slow-query
                // recorder - see its javadoc), so a rebuild landing in that gap would
                // publish a store built from a list the user is momentarily missing from,
                // and nothing would invalidate it again.
                invalidateIndexStore(USERS_DB, USERS_COLLECTION);
                notifyWatchers(USERS_DB, USERS_COLLECTION, "replace", replacement);
            } finally {
                lock.writeLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not update user: " + e.getMessage());
        } catch (IllegalArgumentException e) {
            // buildUserDocument's resolveMechanisms throws this for an unknown mechanism name -
            // mongod-style callers expect a BadValue command error, not an uncaught exception.
            return errorResult(2, "BadValue", e.getMessage());
        }

        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    /**
     * mongod-compatible {@code dropUser}: removes the user document and emits a delete event on
     * admin.system.users (documentKey-keyed, same shape as the generic delete path - PoppyDB
     * secondaries replicate the drop by applying exactly that delete).
     */
    private int dropUserInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("dropUser");
        String db = (String) cmdMap.get("$db");
        Object nameRaw = cmdMap.get("dropUser");

        if (!(nameRaw instanceof String) || ((String) nameRaw).isBlank()) {
            return errorResult(2, "BadValue", "dropUser requires a user name");
        }
        String user = (String) nameRaw;

        // Fast pre-lock check for the common "no such user" answer; authoritative resolve
        // happens under the write lock below (same discipline as create/update).
        if (findUserDocument(db, user) == null) {
            return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
        }

        String id = de.caluga.morphium.driver.inmem.auth.UserDocuments.userId(db, user);

        try {
            Map<String, Object> removed = null;
            // Resolved INSIDE the lock on purpose: getCollection() CREATES the collection when
            // it does not exist yet. Fetched before locking, two concurrent user writes each
            // created their own list, then checked that (empty) list and acted on it - the
            // last put() won the map, so exactly one document survived while both callers were
            // told they had succeeded. This is the residual half of the createUser TOCTOU: the
            // earlier fix closed the "both see no user" window but left the "both create the
            // collection" one, which opens only on the very first user write of a fresh
            // instance - exactly what a concurrency test does.
            List<Map<String, Object>> users = getCollection(USERS_DB, USERS_COLLECTION);
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(USERS_DB, USERS_COLLECTION);
            lock.writeLock().lock();
            try {
                for (java.util.Iterator<Map<String, Object>> it = users.iterator(); it.hasNext(); ) {
                    Map<String, Object> doc = it.next();
                    if (id.equals(doc.get("_id"))) {
                        removed = doc;
                        it.remove();
                        // see createUserInternal: this path bypasses the generic write path
                        // that maintains CollectionIndexStore, so the store must be dropped
                        // or an index-backed find would keep returning the dropped user.
                        invalidateIndexStore(USERS_DB, USERS_COLLECTION);
                        break;
                    }
                }

                if (removed == null) {
                    // lost the race against a concurrent drop since the pre-lock check
                    return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
                }
                // same event shape as the generic delete path: op "delete", beforeDocument set
                notifyWatchers(USERS_DB, USERS_COLLECTION, "delete", removed, null, null, removed);
            } finally {
                lock.writeLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not drop user: " + e.getMessage());
        }

        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    // ---- custom roles (#506 package D) ----------------------------------------------------

    private Map<String, Object> findRoleDocument(String roleDb, String role) {
        try {
            List<Map<String, Object>> roles = existingCollection(ROLES_DB, ROLES_COLLECTION);
            if (roles == null) {
                return null;
            }
            String id = de.caluga.morphium.driver.inmem.auth.RoleDocuments.roleId(roleDb, role);
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(ROLES_DB, ROLES_COLLECTION);
            lock.readLock().lock();
            try {
                for (Map<String, Object> doc : roles) {
                    if (id.equals(doc.get("_id"))) {
                        return doc;
                    }
                }
            } finally {
                lock.readLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            log.warn("could not access {}.{}", ROLES_DB, ROLES_COLLECTION, e);
        }
        return null;
    }

    private boolean isKnownRole(String roleDb, String role) {
        return de.caluga.morphium.driver.inmem.auth.RoleActions.isBuiltInRole(role)
                || findRoleDocument(roleDb, role) != null;
    }

    /** Returns the first role grant that names no built-in or stored custom role, or null. */
    private String findUnknownRole(List<Object> roles, String defaultDb) {
        if (roles == null) {
            return null;
        }
        for (Object entry : roles) {
            String role = null;
            String roleDb = defaultDb;
            if (entry instanceof String s) {
                role = s;
            } else if (entry instanceof Map<?, ?> map) {
                if (map.get("role") instanceof String s) {
                    role = s;
                }
                if (map.get("db") instanceof String ds && !ds.isEmpty()) {
                    roleDb = ds;
                }
            }
            if (role != null && !role.isEmpty() && !isKnownRole(roleDb, role)) {
                return role + "@" + roleDb;
            }
        }
        return null;
    }

    private List<Object> copyList(Object raw) {
        if (raw instanceof List<?> list) {
            return new ArrayList<>(list);
        }
        return new ArrayList<>();
    }

    private int createRoleInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("createRole");
        String db = cmdMap.get("$db") instanceof String s ? s : "admin";
        Object rawName = cmdMap.get("createRole");
        if (!(rawName instanceof String role) || role.isEmpty()) {
            return errorResult(2, "BadValue", "createRole requires a non-empty role name");
        }
        if (de.caluga.morphium.driver.inmem.auth.RoleActions.isBuiltInRole(role)) {
            return errorResult(51002, "Location51002", "Role \"" + role + "@" + db + "\" already exists");
        }
        String validation = de.caluga.morphium.driver.inmem.auth.RoleDocuments
                .validateRoleDefinition(db, role, cmdMap, true);
        if (validation != null) {
            return errorResult(2, "BadValue", validation);
        }
        if (findRoleDocument(db, role) != null) {
            return errorResult(51002, "Location51002", "Role \"" + role + "@" + db + "\" already exists");
        }
        String id = de.caluga.morphium.driver.inmem.auth.RoleDocuments.roleId(db, role);
        try {
            roleWriteLock.lock();
            try {
                List<Map<String, Object>> roles = getCollection(ROLES_DB, ROLES_COLLECTION);
                java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(ROLES_DB, ROLES_COLLECTION);
                Map<String, Object> doc;
                lock.writeLock().lock();
                try {
                    for (Map<String, Object> existing : roles) {
                        if (id.equals(existing.get("_id"))) {
                            return errorResult(51002, "Location51002",
                                    "Role \"" + role + "@" + db + "\" already exists");
                        }
                    }
                    String missing = findMissingInheritedRole(roles, cmdMap.get("roles"), db);
                    if (missing != null) {
                        return errorResult(31, "RoleNotFound", "Could not find role: " + missing);
                    }
                    if (wouldCreateCycle(roles, db, role, cmdMap.get("roles"))) {
                        return errorResult(2, "BadValue", "Role inheritance cycle detected");
                    }
                    doc = de.caluga.morphium.driver.inmem.auth.RoleDocuments
                            .buildRoleDocument(db, role, cmdMap.get("privileges"), cmdMap.get("roles"));
                    roles.add(doc);
                    invalidateIndexStore(ROLES_DB, ROLES_COLLECTION);
                    notifyWatchers(ROLES_DB, ROLES_COLLECTION, "insert", doc);
                } finally {
                    lock.writeLock().unlock();
                }
            } finally {
                roleWriteLock.unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not store role: " + e.getMessage());
        }
        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    private int updateRoleInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("updateRole");
        String db = cmdMap.get("$db") instanceof String s ? s : "admin";
        Object rawName = cmdMap.get("updateRole");
        if (!(rawName instanceof String role) || role.isEmpty()) {
            return errorResult(2, "BadValue", "updateRole requires a non-empty role name");
        }
        String validation = de.caluga.morphium.driver.inmem.auth.RoleDocuments
                .validateRoleDefinition(db, role, cmdMap, false);
        if (validation != null) {
            return errorResult(2, "BadValue", validation);
        }
        String id = de.caluga.morphium.driver.inmem.auth.RoleDocuments.roleId(db, role);
        if (findRoleDocument(db, role) == null) {
            return errorResult(31, "RoleNotFound", "Role \"" + role + "@" + db + "\" not found");
        }
        try {
            roleWriteLock.lock();
            try {
                List<Map<String, Object>> roles = getCollection(ROLES_DB, ROLES_COLLECTION);
                java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(ROLES_DB, ROLES_COLLECTION);
                Map<String, Object> replacement;
                lock.writeLock().lock();
                try {
                    int idx = -1;
                    for (int i = 0; i < roles.size(); i++) {
                        if (id.equals(roles.get(i).get("_id"))) {
                            idx = i;
                            break;
                        }
                    }
                    if (idx < 0) {
                        return errorResult(31, "RoleNotFound", "Role \"" + role + "@" + db + "\" not found");
                    }
                    Map<String, Object> current = roles.get(idx);
                    Object privileges = cmdMap.containsKey("privileges") ? cmdMap.get("privileges")
                            : current.get("privileges");
                    Object inherited = cmdMap.containsKey("roles") ? cmdMap.get("roles") : current.get("roles");
                    String missing = findMissingInheritedRole(roles, inherited, db);
                    if (missing != null) {
                        return errorResult(31, "RoleNotFound", "Could not find role: " + missing);
                    }
                    if (wouldCreateCycle(roles, db, role, inherited)) {
                        return errorResult(2, "BadValue", "Role inheritance cycle detected");
                    }
                    replacement = de.caluga.morphium.driver.inmem.auth.RoleDocuments
                            .buildRoleDocument(db, role, privileges, inherited);
                    roles.set(idx, replacement);
                    invalidateIndexStore(ROLES_DB, ROLES_COLLECTION);
                    notifyWatchers(ROLES_DB, ROLES_COLLECTION, "replace", replacement);
                } finally {
                    lock.writeLock().unlock();
                }
            } finally {
                roleWriteLock.unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not update role: " + e.getMessage());
        }
        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    private int dropRoleInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("dropRole");
        String db = cmdMap.get("$db") instanceof String s ? s : "admin";
        Object rawName = cmdMap.get("dropRole");
        if (!(rawName instanceof String role) || role.isEmpty()) {
            return errorResult(2, "BadValue", "dropRole requires a non-empty role name");
        }
        if (!de.caluga.morphium.driver.inmem.auth.RoleDocuments.isValidName(db)
                || !de.caluga.morphium.driver.inmem.auth.RoleDocuments.isValidName(role)) {
            return errorResult(2, "BadValue", "Invalid database or role name");
        }
        if (de.caluga.morphium.driver.inmem.auth.RoleActions.isBuiltInRole(role)) {
            return errorResult(2, "BadValue", "Role name '" + role + "' is reserved for a built-in role");
        }
        String id = de.caluga.morphium.driver.inmem.auth.RoleDocuments.roleId(db, role);
        if (findRoleDocument(db, role) == null) {
            return errorResult(31, "RoleNotFound", "Role \"" + role + "@" + db + "\" not found");
        }
        try {
            roleWriteLock.lock();
            try {
                Map<String, Object> removed;
                List<Map<String, Object>> roles = getCollection(ROLES_DB, ROLES_COLLECTION);
                java.util.concurrent.locks.ReadWriteLock roleLock = getCollectionLock(ROLES_DB, ROLES_COLLECTION);
                roleLock.writeLock().lock();
                try {
                    removed = null;
                    for (java.util.Iterator<Map<String, Object>> it = roles.iterator(); it.hasNext(); ) {
                        Map<String, Object> doc = it.next();
                        if (id.equals(doc.get("_id"))) {
                            removed = doc;
                            it.remove();
                            invalidateIndexStore(ROLES_DB, ROLES_COLLECTION);
                            break;
                        }
                    }
                    if (removed == null) {
                        return errorResult(31, "RoleNotFound", "Role \"" + role + "@" + db + "\" not found");
                    }
                    notifyWatchers(ROLES_DB, ROLES_COLLECTION, "delete", removed, null, null, removed);
                } finally {
                    roleLock.writeLock().unlock();
                }

                // remove the role from every user (rights are only taken away, even if the caller
                // could not otherwise modify that user)
                Map<String, Object> targetGrant = new LinkedHashMap<>();
                targetGrant.put("role", role);
                targetGrant.put("db", db);
                List<Map<String, Object>> users = getCollection(USERS_DB, USERS_COLLECTION);
                java.util.concurrent.locks.ReadWriteLock userLock = getCollectionLock(USERS_DB, USERS_COLLECTION);
                List<Map<String, Object>> changedUsers = new ArrayList<>();
                userLock.writeLock().lock();
                try {
                    for (int i = 0; i < users.size(); i++) {
                        Map<String, Object> u = users.get(i);
                        String userDb = u.get("db") instanceof String s ? s : "admin";
                        Object storedRoles = u.get("roles");
                        if (!(storedRoles instanceof List<?> list)) {
                            continue;
                        }
                        List<Object> kept = new ArrayList<>();
                        boolean changed = false;
                        for (Object entry : list) {
                            String er = null;
                            String edb = userDb;
                            if (entry instanceof String s) {
                                er = s;
                            } else if (entry instanceof Map<?, ?> map) {
                                if (map.get("role") instanceof String s) {
                                    er = s;
                                }
                                if (map.get("db") instanceof String s) {
                                    edb = s;
                                }
                            }
                            if (role.equals(er) && db.equals(edb)) {
                                changed = true;
                            } else {
                                kept.add(entry);
                            }
                        }
                        if (changed) {
                            Map<String, Object> replacement = new LinkedHashMap<>(u);
                            replacement.put("roles", kept);
                            users.set(i, replacement);
                            changedUsers.add(replacement);
                        }
                    }
                    if (!changedUsers.isEmpty()) {
                        invalidateIndexStore(USERS_DB, USERS_COLLECTION);
                    }
                    for (Map<String, Object> changed : changedUsers) {
                        notifyWatchers(USERS_DB, USERS_COLLECTION, "replace", changed);
                    }
                } finally {
                    userLock.writeLock().unlock();
                }

                // remove the role from every other role's inherited roles
                List<Map<String, Object>> changedRoles = new ArrayList<>();
                roleLock.writeLock().lock();
                try {
                    for (int i = 0; i < roles.size(); i++) {
                        Map<String, Object> r = roles.get(i);
                        String rdb = r.get("db") instanceof String s ? s : "admin";
                        Object inheritedRaw = r.get("roles");
                        if (!(inheritedRaw instanceof List<?> list)) {
                            continue;
                        }
                        List<Object> kept = new ArrayList<>();
                        boolean changed = false;
                        for (Object entry : list) {
                            String er = null;
                            String edb = rdb;
                            if (entry instanceof String s) {
                                er = s;
                            } else if (entry instanceof Map<?, ?> map) {
                                if (map.get("role") instanceof String s) {
                                    er = s;
                                }
                                if (map.get("db") instanceof String s) {
                                    edb = s;
                                }
                            }
                            if (role.equals(er) && db.equals(edb)) {
                                changed = true;
                            } else {
                                kept.add(entry);
                            }
                        }
                        if (changed) {
                            Map<String, Object> replacement = new LinkedHashMap<>(r);
                            replacement.put("roles", kept);
                            roles.set(i, replacement);
                            changedRoles.add(replacement);
                        }
                    }
                    if (!changedRoles.isEmpty()) {
                        invalidateIndexStore(ROLES_DB, ROLES_COLLECTION);
                    }
                    for (Map<String, Object> changed : changedRoles) {
                        notifyWatchers(ROLES_DB, ROLES_COLLECTION, "replace", changed);
                    }
                } finally {
                    roleLock.writeLock().unlock();
                }
            } finally {
                roleWriteLock.unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not drop role: " + e.getMessage());
        }
        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    private int grantRolesToUserInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("grantRolesToUser");
        String db = cmdMap.get("$db") instanceof String s ? s : "admin";
        Object rawUser = cmdMap.get("grantRolesToUser");
        if (!(rawUser instanceof String user) || user.isEmpty()) {
            return errorResult(2, "BadValue", "grantRolesToUser requires a non-empty user name");
        }
        if (!(cmdMap.get("roles") instanceof List<?> rolesList) || rolesList.isEmpty()) {
            return errorResult(2, "BadValue", "roles must be a non-empty array");
        }
        List<Object> roles = new ArrayList<>(rolesList);
        if (findUserDocument(db, user) == null) {
            return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
        }
        String unknown = findUnknownRole(roles, db);
        if (unknown != null) {
            return errorResult(31, "RoleNotFound", "Could not find role: " + unknown);
        }
        return modifyUserRoles(user, db, roles, true);
    }

    private int revokeRolesFromUserInternal(Map<String, Object> cmdMap) {
        requireNoTransaction("revokeRolesFromUser");
        String db = cmdMap.get("$db") instanceof String s ? s : "admin";
        Object rawUser = cmdMap.get("revokeRolesFromUser");
        if (!(rawUser instanceof String user) || user.isEmpty()) {
            return errorResult(2, "BadValue", "revokeRolesFromUser requires a non-empty user name");
        }
        if (!(cmdMap.get("roles") instanceof List<?> rolesList)) {
            return errorResult(2, "BadValue", "roles must be an array");
        }
        List<Object> roles = new ArrayList<>(rolesList);
        if (findUserDocument(db, user) == null) {
            return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
        }
        return modifyUserRoles(user, db, roles, false);
    }

    private int modifyUserRoles(String user, String db, List<Object> requested, boolean grant) {
        String id = de.caluga.morphium.driver.inmem.auth.UserDocuments.userId(db, user);
        try {
            List<Map<String, Object>> users = getCollection(USERS_DB, USERS_COLLECTION);
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(USERS_DB, USERS_COLLECTION);
            Map<String, Object> replacement = null;
            lock.writeLock().lock();
            try {
                int idx = -1;
                for (int i = 0; i < users.size(); i++) {
                    if (id.equals(users.get(i).get("_id"))) {
                        idx = i;
                        break;
                    }
                }
                if (idx < 0) {
                    return errorResult(11, "UserNotFound", "User \"" + user + "@" + db + "\" not found");
                }
                Map<String, Object> current = users.get(idx);
                List<Object> updated = copyList(current.get("roles"));
                for (Object entry : requested) {
                    String role = null;
                    String roleDb = db;
                    if (entry instanceof String s) {
                        role = s;
                    } else if (entry instanceof Map<?, ?> map) {
                        if (map.get("role") instanceof String s) {
                            role = s;
                        }
                        if (map.get("db") instanceof String s && !s.isEmpty()) {
                            roleDb = s;
                        }
                    }
                    if (role == null || role.isEmpty()) {
                        return errorResult(2, "BadValue", "roles must contain role documents");
                    }
                    if (grant) {
                        boolean present = false;
                        for (Object existing : updated) {
                            String er = null;
                            String edb = db;
                            if (existing instanceof String s) {
                                er = s;
                            } else if (existing instanceof Map<?, ?> em) {
                                if (em.get("role") instanceof String s) {
                                    er = s;
                                }
                                if (em.get("db") instanceof String s && !s.isEmpty()) {
                                    edb = s;
                                }
                            }
                            if (role.equals(er) && roleDb.equals(edb)) {
                                present = true;
                                break;
                            }
                        }
                        if (!present) {
                            Map<String, Object> grantDoc = new LinkedHashMap<>();
                            grantDoc.put("role", role);
                            grantDoc.put("db", roleDb);
                            updated.add(grantDoc);
                        }
                    } else {
                        List<Object> kept = new ArrayList<>();
                        for (Object existing : updated) {
                            String er = null;
                            String edb = db;
                            if (existing instanceof String s) {
                                er = s;
                            } else if (existing instanceof Map<?, ?> em) {
                                if (em.get("role") instanceof String s) {
                                    er = s;
                                }
                                if (em.get("db") instanceof String s && !s.isEmpty()) {
                                    edb = s;
                                }
                            }
                            if (!(role.equals(er) && roleDb.equals(edb))) {
                                kept.add(existing);
                            }
                        }
                        updated = kept;
                    }
                }
                replacement = new LinkedHashMap<>(current);
                replacement.put("roles", updated);
                users.set(idx, replacement);
                invalidateIndexStore(USERS_DB, USERS_COLLECTION);
                notifyWatchers(USERS_DB, USERS_COLLECTION, "replace", replacement);
            } finally {
                lock.writeLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not modify user roles: " + e.getMessage());
        }
        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("ok", 1.0)));
        return requestId;
    }

    private String findMissingInheritedRole(List<Map<String, Object>> roleDocs, Object inheritedRaw, String defaultDb) {
        if (!(inheritedRaw instanceof List<?> list)) {
            return null;
        }
        for (Object entry : list) {
            String role = null;
            String roleDb = defaultDb;
            if (entry instanceof String s) {
                role = s;
            } else if (entry instanceof Map<?, ?> map) {
                if (map.get("role") instanceof String s) {
                    role = s;
                }
                if (map.get("db") instanceof String s && !s.isEmpty()) {
                    roleDb = s;
                }
            }
            if (role == null || role.isEmpty()) {
                continue;
            }
            if (de.caluga.morphium.driver.inmem.auth.RoleActions.isBuiltInRole(role)) {
                continue;
            }
            String id = de.caluga.morphium.driver.inmem.auth.RoleDocuments.roleId(roleDb, role);
            boolean found = false;
            for (Map<String, Object> doc : roleDocs) {
                if (id.equals(doc.get("_id"))) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return role + "@" + roleDb;
            }
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private boolean wouldCreateCycle(List<Map<String, Object>> roleDocs, String db, String role,
                                     Object newInheritedRaw) {
        Map<String, List<String>> graph = new HashMap<>();
        for (Map<String, Object> doc : roleDocs) {
            String rdb = doc.get("db") instanceof String s ? s : "admin";
            String rname = doc.get("role") instanceof String s ? s : null;
            if (rname == null) {
                continue;
            }
            graph.put(rdb + "\u0000" + rname, inheritedKeys(doc.get("roles"), rdb));
        }
        String start = db + "\u0000" + role;
        graph.put(start, inheritedKeys(newInheritedRaw, db));
        Set<String> visiting = new HashSet<>();
        return reachesStart(start, start, graph, visiting, 0);
    }

    private List<String> inheritedKeys(Object raw, String defaultDb) {
        List<String> out = new ArrayList<>();
        if (!(raw instanceof List<?> list)) {
            return out;
        }
        for (Object entry : list) {
            String r = null;
            String d = defaultDb;
            if (entry instanceof String s) {
                r = s;
            } else if (entry instanceof Map<?, ?> map) {
                if (map.get("role") instanceof String s) {
                    r = s;
                }
                if (map.get("db") instanceof String s && !s.isEmpty()) {
                    d = s;
                }
            }
            if (r != null) {
                out.add(d + "\u0000" + r);
            }
        }
        return out;
    }

    private boolean reachesStart(String start, String current, Map<String, List<String>> graph,
                                Set<String> visiting, int depth) {
        if (depth > 32) {
            return true;
        }
        List<String> next = graph.get(current);
        if (next == null) {
            return false;
        }
        if (!visiting.add(current)) {
            return false;
        }
        for (String target : next) {
            if (start.equals(target)) {
                return true;
            }
            if (reachesStart(start, target, graph, visiting, depth + 1)) {
                return true;
            }
        }
        // stays marked: from here the start is not reachable, and shared parents have 2^n paths
        return false;
    }

    @SuppressWarnings("unchecked")
    private int rolesInfoInternal(Map<String, Object> cmdMap) {
        String requestDb = cmdMap.get("$db") instanceof String s ? s : "admin";
        Object argument = cmdMap.get("rolesInfo");
        boolean showPrivileges = Boolean.TRUE.equals(cmdMap.get("showPrivileges"));
        boolean showBuiltinRoles = Boolean.TRUE.equals(cmdMap.get("showBuiltinRoles"));
        boolean all = false;
        List<String[]> wanted = new ArrayList<>();
        List<Object> entries;
        if (argument instanceof List<?> list) {
            entries = new ArrayList<>(list);
        } else {
            entries = List.of(argument == null ? 1 : argument);
        }
        for (Object entry : entries) {
            if (entry instanceof String s) {
                if (s.isEmpty()) {
                    return errorResult(2, "BadValue", "role name must not be empty");
                }
                wanted.add(new String[]{requestDb, s});
            } else if (entry instanceof Map<?, ?> map) {
                if (hasCaseVariantKey(map, "role") || hasCaseVariantKey(map, "db")) {
                    return errorResult(2, "BadValue", "ambiguous role selector field");
                }
                if (!(map.get("role") instanceof String s) || s.isEmpty()) {
                    return errorResult(2, "BadValue", "role selector needs a role");
                }
                String d = requestDb;
                if (map.containsKey("db")) {
                    if (!(map.get("db") instanceof String ds) || ds.isEmpty()) {
                        return errorResult(2, "BadValue", "role selector db must be a non-empty string");
                    }
                    d = ds;
                }
                wanted.add(new String[]{d, s});
            } else if (entry instanceof Number n && n.intValue() == 1) {
                all = true;
            } else if (entry instanceof Boolean b && b) {
                all = true;
            } else {
                return errorResult(2, "BadValue", "unsupported rolesInfo argument");
            }
        }
        List<Map<String, Object>> storedRoles;
        try {
            storedRoles = new ArrayList<>();
            List<Map<String, Object>> roleDocs = existingCollection(ROLES_DB, ROLES_COLLECTION);
            if (roleDocs == null) {
                roleDocs = List.of();
            }
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(ROLES_DB, ROLES_COLLECTION);
            lock.readLock().lock();
            try {
                for (Map<String, Object> doc : roleDocs) {
                    storedRoles.add(new LinkedHashMap<>(doc));
                }
            } finally {
                lock.readLock().unlock();
            }
        } catch (MorphiumDriverException e) {
            return errorResult(1, "InternalError", "could not read roles: " + e.getMessage());
        }
        List<Map<String, Object>> result = new ArrayList<>();
        if (all) {
            for (Map<String, Object> doc : storedRoles) {
                if (requestDb.equals(doc.get("db"))) {
                    result.add(roleInfoEntry(doc, storedRoles, showPrivileges));
                }
            }
            if (showBuiltinRoles) {
                for (String roleName : BUILTIN_ROLE_NAMES) {
                    if ("admin".equals(requestDb) || !BUILTIN_ADMIN_ONLY.contains(roleName)) {
                        result.add(builtinRoleInfo(roleName, requestDb, showPrivileges));
                    }
                }
            }
        } else {
            for (String[] want : wanted) {
                String role = want[1];
                String roleDb = want[0];
                Map<String, Object> found = null;
                for (Map<String, Object> doc : storedRoles) {
                    if (role.equals(doc.get("role")) && roleDb.equals(doc.get("db"))) {
                        found = doc;
                        break;
                    }
                }
                if (found != null) {
                    result.add(roleInfoEntry(found, storedRoles, showPrivileges));
                } else if (de.caluga.morphium.driver.inmem.auth.RoleActions.isBuiltInRole(role)) {
                    result.add(builtinRoleInfo(role, roleDb, showPrivileges));
                }
            }
        }
        int requestId = commandNumber.incrementAndGet();
        addResult(requestId, prepareResult(Doc.of("roles", result, "ok", 1.0)));
        return requestId;
    }

    private Map<String, Object> roleInfoEntry(Map<String, Object> doc, List<Map<String, Object>> allRoles,
                                              boolean showPrivileges) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("role", doc.get("role"));
        out.put("db", doc.get("db"));
        out.put("isBuiltin", false);
        out.put("roles", doc.get("roles") == null ? new ArrayList<>() : doc.get("roles"));
        out.put("inheritedRoles", inheritedRoleList(doc, allRoles));
        out.put("inheritedPrivileges", new ArrayList<>());
        if (showPrivileges) {
            out.put("privileges", doc.get("privileges") == null ? new ArrayList<>() : doc.get("privileges"));
        }
        return out;
    }

    private List<Map<String, Object>> inheritedRoleList(Map<String, Object> doc,
                                                       List<Map<String, Object>> allRoles) {
        List<Map<String, Object>> result = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        collectInherited(doc, allRoles, result, seen, 0);
        return result;
    }

    private void collectInherited(Map<String, Object> doc, List<Map<String, Object>> allRoles,
                                  List<Map<String, Object>> result, Set<String> seen, int depth) {
        if (depth > 32 || !(doc.get("roles") instanceof List<?> list)) {
            return;
        }
        String defaultDb = doc.get("db") instanceof String s ? s : "admin";
        for (Object entry : list) {
            String role = null;
            String roleDb = defaultDb;
            if (entry instanceof String s) {
                role = s;
            } else if (entry instanceof Map<?, ?> map) {
                if (map.get("role") instanceof String s) {
                    role = s;
                }
                if (map.get("db") instanceof String s && !s.isEmpty()) {
                    roleDb = s;
                }
            }
            if (role == null || !seen.add(roleDb + "." + role)) {
                continue;
            }
            Map<String, Object> grant = new LinkedHashMap<>();
            grant.put("role", role);
            grant.put("db", roleDb);
            result.add(grant);
            Map<String, Object> named = null;
            for (Map<String, Object> candidate : allRoles) {
                if (role.equals(candidate.get("role")) && roleDb.equals(candidate.get("db"))) {
                    named = candidate;
                    break;
                }
            }
            if (named != null) {
                collectInherited(named, allRoles, result, seen, depth + 1);
            }
        }
    }

    private static final List<String> BUILTIN_ROLE_NAMES = List.of(
            "read", "readWrite", "dbAdmin", "userAdmin", "dbOwner",
            "readAnyDatabase", "readWriteAnyDatabase", "dbAdminAnyDatabase",
            "userAdminAnyDatabase", "clusterMonitor", "clusterAdmin", "root");
    private static final Set<String> BUILTIN_ADMIN_ONLY = Set.of(
            "readAnyDatabase", "readWriteAnyDatabase", "dbAdminAnyDatabase",
            "userAdminAnyDatabase", "clusterMonitor", "clusterAdmin", "root");

    private Map<String, Object> builtinRoleInfo(String role, String db, boolean showPrivileges) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("role", role);
        out.put("db", db);
        out.put("isBuiltin", true);
        out.put("roles", new ArrayList<>());
        out.put("inheritedRoles", new ArrayList<>());
        out.put("inheritedPrivileges", new ArrayList<>());
        if (showPrivileges) {
            out.put("privileges", builtinPrivileges(role, db));
        }
        return out;
    }

    private List<Map<String, Object>> builtinPrivileges(String role, String db) {
        List<String> read = List.of("find", "listCollections", "listIndexes", "collStats", "dbStats", "dbHash", "changeStream");
        List<String> write = List.of("insert", "update", "remove", "createCollection", "dropCollection", "createIndex", "dropIndex");
        List<String> dbAdmin = List.of("dbStats", "collStats", "listCollections", "listIndexes", "createIndex", "dropIndex", "dropCollection", "dropDatabase", "validate");
        List<String> userAdmin = List.of("createUser", "dropUser", "viewUser", "changePassword", "changeCustomData", "createRole", "dropRole", "viewRole", "grantRole", "revokeRole");
        List<String> clusterMon = List.of("serverStatus", "hostInfo", "listDatabases", "replSetGetStatus", "replSetGetConfig", "inprog", "getLog", "getParameter");
        List<String> clusterAdm = new ArrayList<>(clusterMon);
        clusterAdm.addAll(List.of("shutdown", "killop", "setParameter", "replSetStateChange"));
        List<Map<String, Object>> out = new ArrayList<>();
        switch (role) {
            case "read":
                out.add(Doc.of("resource", Doc.of("db", db, "collection", ""), "actions", read));
                break;
            case "readWrite": {
                List<String> all = new ArrayList<>(read);
                all.addAll(write);
                out.add(Doc.of("resource", Doc.of("db", db, "collection", ""), "actions", all));
                break;
            }
            case "dbAdmin":
                out.add(Doc.of("resource", Doc.of("db", db, "collection", ""), "actions", dbAdmin));
                break;
            case "userAdmin":
                out.add(Doc.of("resource", Doc.of("db", db, "collection", ""), "actions", userAdmin));
                break;
            case "dbOwner": {
                List<String> all = new ArrayList<>(read);
                all.addAll(write);
                all.addAll(dbAdmin);
                all.addAll(userAdmin);
                out.add(Doc.of("resource", Doc.of("db", db, "collection", ""), "actions", all));
                break;
            }
            case "readAnyDatabase":
                out.add(Doc.of("resource", Doc.of("anyResource", true), "actions", read));
                break;
            case "readWriteAnyDatabase": {
                List<String> all = new ArrayList<>(read);
                all.addAll(write);
                out.add(Doc.of("resource", Doc.of("anyResource", true), "actions", all));
                break;
            }
            case "dbAdminAnyDatabase":
                out.add(Doc.of("resource", Doc.of("anyResource", true), "actions", dbAdmin));
                break;
            case "userAdminAnyDatabase":
                out.add(Doc.of("resource", Doc.of("anyResource", true), "actions", userAdmin));
                break;
            case "clusterMonitor":
                out.add(Doc.of("resource", Doc.of("cluster", true), "actions", clusterMon));
                break;
            case "clusterAdmin":
                out.add(Doc.of("resource", Doc.of("cluster", true), "actions", clusterAdm));
                break;
            case "root":
                out.add(Doc.of("resource", Doc.of("anyResource", true),
                        "actions", new ArrayList<>(de.caluga.morphium.driver.inmem.auth.RoleActions.ALL_ACTIONS)));
                break;
            default:
                break;
        }
        return out;
    }

    private static boolean hasCaseVariantKey(Map<?, ?> map, String name) {
        for (Object key : map.keySet()) {
            if (key instanceof String s && !s.equals(name) && s.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    /** Payload arrives as byte[] from morphium's client, defensively also accept a Binary of any subtype and a String. */
    private static String payloadAsString(Object payload) {
        byte[] b = BinaryData.bytesOf(payload);

        if (b != null) {
            return new String(b, java.nio.charset.StandardCharsets.UTF_8);
        }
        return payload == null ? null : payload.toString();
    }

    int handleSaslStart(Map<String, Object> cmdMap) {
        // opportunistic purge of abandoned conversations
        long now = System.currentTimeMillis();
        scramConversations.entrySet().removeIf(e -> now - e.getValue().createdAt() > SCRAM_CONVERSATION_TTL_MS);

        String mechanism = (String) cmdMap.get("mechanism");

        if (!"SCRAM-SHA-1".equals(mechanism) && !"SCRAM-SHA-256".equals(mechanism)) {
            return errorResult(2, "BadValue", "Unsupported SASL mechanism " + mechanism
                + " - InMemoryDriver/PoppyDB supports SCRAM-SHA-1 and SCRAM-SHA-256");
        }

        String clientFirst = payloadAsString(cmdMap.get("payload"));
        String authDb = (String) cmdMap.get("$db");
        boolean skipEmptyExchange = false;

        if (cmdMap.get("options") instanceof Map<?, ?> options) {
            skipEmptyExchange = Boolean.TRUE.equals(options.get("skipEmptyExchange"));
        }

        try {
            String user = de.caluga.morphium.driver.inmem.auth.ScramServerConversation.extractUser(clientFirst);
            Map<String, Object> userDoc = findUserDocument(authDb, user);
            var credentials = userDoc == null ? null
                : de.caluga.morphium.driver.inmem.auth.UserDocuments.extractCredentials(userDoc, mechanism);

            if (credentials == null) {
                // same answer for unknown user and missing mechanism - no user enumeration
                log.debug("saslStart for unknown user/mechanism {}@{} ({})", user, authDb, mechanism);
                return errorResult(18, "AuthenticationFailed", "Authentication failed.");
            }

            var conversation = new de.caluga.morphium.driver.inmem.auth.ScramServerConversation(credentials);
            String serverFirst = conversation.handleClientFirst(clientFirst);
            int conversationId = commandNumber.incrementAndGet();
            scramConversations.put(conversationId, new ScramConversationState(conversation, skipEmptyExchange, now));

            int requestId = commandNumber.incrementAndGet();
            addResult(requestId, prepareResult(Doc.of(
                "conversationId", conversationId,
                "done", false,
                "payload", serverFirst.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "ok", 1.0)));
            return requestId;
        } catch (de.caluga.morphium.driver.inmem.auth.ScramServerConversation.AuthenticationFailedException e) {
            log.debug("saslStart rejected: {}", e.getMessage());
            return errorResult(18, "AuthenticationFailed", "Authentication failed.");
        }
    }

    int handleSaslContinue(Map<String, Object> cmdMap) {
        Object convIdObj = cmdMap.get("conversationId");
        Integer conversationId = convIdObj instanceof Number n ? n.intValue() : null;
        ScramConversationState state = conversationId == null ? null : scramConversations.get(conversationId);

        if (state == null) {
            return errorResult(17, "ProtocolError", "No SASL session state found");
        }

        String payload = payloadAsString(cmdMap.get("payload"));

        if (state.conversation().isComplete()) {
            // third, empty round trip of a client that did not request skipEmptyExchange
            scramConversations.remove(conversationId);
            int requestId = commandNumber.incrementAndGet();
            addResult(requestId, prepareResult(Doc.of(
                "conversationId", conversationId,
                "done", true,
                "payload", new byte[0],
                "ok", 1.0)));
            return requestId;
        }

        try {
            String serverFinal = state.conversation().handleClientFinal(payload);
            boolean done = state.skipEmptyExchange();

            if (done) {
                scramConversations.remove(conversationId);
            }

            int requestId = commandNumber.incrementAndGet();
            addResult(requestId, prepareResult(Doc.of(
                "conversationId", conversationId,
                "done", done,
                "payload", serverFinal.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "ok", 1.0)));
            return requestId;
        } catch (de.caluga.morphium.driver.inmem.auth.ScramServerConversation.AuthenticationFailedException e) {
            scramConversations.remove(conversationId);
            log.debug("saslContinue rejected: {}", e.getMessage());
            return errorResult(18, "AuthenticationFailed", "Authentication failed.");
        }
    }

    @SuppressWarnings("unchecked")
    public int runCommand(CreateUserAdminCommand cmd) {
        if (cmd.getUserName() == null || cmd.getUserName().isBlank()) {
            return errorResult(2, "BadValue", "createUser requires a user name");
        }

        if (cmd.getPwd() == null || cmd.getPwd().isBlank()) {
            return errorResult(2, "BadValue", "createUser requires a pwd");
        }

        List<Object> roles = cmd.getRoles() == null ? new ArrayList<>() : new ArrayList<Object>(cmd.getRoles());
        return createUserInternal(cmd.getDb(), cmd.getUserName(), cmd.getPwd(), roles, cmd.getMechanisms(),
            cmd.getCustomData());
    }

    public int runCommand(CreateRoleAdminCommand cmd) {
        String db = cmd.getDb() == null || cmd.getDb().isEmpty() ? "admin" : cmd.getDb();
        Map<String, Object> cmdMap = new LinkedHashMap<>();
        String role = cmd.getRoleName() != null ? cmd.getRoleName() : cmd.getColl();
        cmdMap.put("createRole", role);
        cmdMap.put("$db", db);
        if (cmd.getPrivileges() != null) {
            List<Object> privileges = new ArrayList<>();
            for (CreateRoleAdminCommand.Privilege p : cmd.getPrivileges()) {
                Map<String, Object> pm = new LinkedHashMap<>();
                pm.put("actions", p.getActions());
                if (p.getResource() != null) {
                    Map<String, Object> rm = new LinkedHashMap<>();
                    CreateRoleAdminCommand.Resource res = p.getResource();
                    if (res.getDb() != null) {
                        rm.put("db", res.getDb());
                    }
                    if (res.getCollection() != null) {
                        rm.put("collection", res.getCollection());
                    }
                    if (res.getCluster() != null) {
                        rm.put("cluster", res.getCluster());
                    }
                    if (res.getAnyResource() != null) {
                        rm.put("anyResource", res.getAnyResource());
                    }
                    pm.put("resource", rm);
                }
                privileges.add(pm);
            }
            cmdMap.put("privileges", privileges);
        }
        if (cmd.getRoles() != null) {
            cmdMap.put("roles", cmd.getRoles());
        }
        return createRoleInternal(cmdMap);
    }

    /**
     * Only reachable via a direct typed call - the wire path (saslStart as a generic command)
     * is special-cased in runCommand(GenericCommand), because the reflective dispatch cannot
     * carry the raw SASL payload. Keep the honest failure for direct callers.
     */
    public int runCommand(SaslAuthCommand cmd) {
        return errorResult(18, "AuthenticationFailed",
            "saslStart must be sent as a generic wire command - use SaslAuthCommand.execute() (client side) "
            + "or send saslStart/saslContinue via GenericCommand");
    }

    public int runCommand(X509AuthCommand cmd) {
        return authNotImplemented("authenticate", 18, "AuthenticationFailed",
            "no certificate verification is performed - do not use X.509 auth against this server");
    }

    /**
     * MongoDB-shaped {@code explain} for the two inner command shapes it wraps here, {@code find}
     * and {@code count} (Phase C, Task 6). {@code cmd.getCommand()} is the wrapped command's own
     * {@code asMap()} - e.g. {@code {find: "coll", filter: {...}, sort: {...}, ...}} or
     * {@code {count: "coll", query: {...}}}, see {@link FindCommand#explain} /
     * {@link CountMongoCommand#explain} - so the inner command's own key (its
     * {@code getCommandName()}) doubles as the shape discriminator.
     *
     * <p>{@code queryPlanner.winningPlan.stage} is derived straight from B1's {@link IndexPlanner}:
     * {@link IndexPlanner.FullScan} maps to {@code COLLSCAN}; every other plan type maps to
     * {@code IXSCAN} plus the winning index's {@code indexName}/{@code keyPattern} -
     * {@link IndexPlanner.InUnion} included (a bounded union of point lookups on a single index is
     * still one index scan, not a multi-plan shape - see the class Javadoc's InUnion decision).
     *
     * <p>{@code verbosity: executionStats} actually runs the query ({@link #find}/{@link #count})
     * to get a real {@code nReturned}, and separately consults the same plan (via
     * {@link #executeIndexPlan}, or the raw collection size for a {@link IndexPlanner.FullScan}) to
     * report {@code totalDocsExamined}/{@code totalKeysExamined} - see {@code buildExecutionStats}.
     */
    @SuppressWarnings("unchecked")
    public int runCommand(ExplainCommand cmd) throws MorphiumDriverException {
        int ret = commandNumber.incrementAndGet();

        String db = cmd.getDb();
        String coll = cmd.getColl();
        Map<String, Object> innerCmd = cmd.getCommand();
        ExplainCommand.ExplainVerbosity verbosity = cmd.getVerbosity();
        // MOR-139: the explained command is encoded as a part of the explain command
        requireEncodableCommand(innerCmd);

        if (innerCmd != null && innerCmd.containsKey("aggregate") && innerCmd.get("pipeline") instanceof List<?> stages) {
            NamespaceRules.Refusal refusal = NamespaceRules.checkStagePlacement(stages);
            if (refusal != null) {
                throw namespaceException(refusal);
            }
        }

        String innerName = null;
        Map<String, Object> query = Doc.of();
        Map<String, Object> sort = null;
        Integer skip = null;
        Integer limit = null;
        Map<String, Object> collation = null;

        if (innerCmd != null) {
            if (innerCmd.containsKey("find")) {
                innerName = "find";
                Object filter = innerCmd.get("filter");
                if (filter instanceof Map) {
                    query = (Map<String, Object>) filter;
                }
                Object s = innerCmd.get("sort");
                if (s instanceof Map) {
                    sort = (Map<String, Object>) s;
                }
                Object c = innerCmd.get("collation");
                if (c instanceof Map) {
                    collation = (Map<String, Object>) c;
                }
                skip = toNullableInt(innerCmd.get("skip"));
                limit = toNullableInt(innerCmd.get("limit"));

                if (innerCmd.get("projection") instanceof Map<?, ?> projection) {
                    ProjectionSpec.find((Map<String, Object>) projection, query, sort, collation, java.util.function.Function.identity());
                }
            } else if (innerCmd.containsKey("count")) {
                innerName = "count";
                Object q = innerCmd.get("query");
                if (q instanceof Map) {
                    query = (Map<String, Object>) q;
                }
                Object c = innerCmd.get("collation");
                if (c instanceof Map) {
                    collation = (Map<String, Object>) c;
                }
            } else if (!innerCmd.containsKey("findAndModify") && !innerCmd.containsKey("findandmodify")
                    && (innerCmd.containsKey("delete") || innerCmd.containsKey("update"))) {
                // #584: the plan of a write is the plan of the filter of its first statement, as on mongod
                boolean delete = innerCmd.containsKey("delete");
                innerName = delete ? "delete" : "update";
                Object statements = innerCmd.get(delete ? "deletes" : "updates");
                if (statements instanceof List<?> batch && batch.size() != 1) {
                    throw commandError(16, "InvalidLength", "explained write batches must be of size 1");
                }
                if (statements instanceof List<?> list && !list.isEmpty() && list.get(0) instanceof Map<?, ?> first) {
                    Map<String, Object> statement = (Map<String, Object>) first;
                    if (statement.get("q") instanceof Map) {
                        query = (Map<String, Object>) statement.get("q");
                    }
                    if (statement.get("collation") instanceof Map) {
                        collation = (Map<String, Object>) statement.get("collation");
                    }
                    boolean one = delete ? Integer.valueOf(1).equals(toNullableInt(statement.get("limit")))
                            : !Boolean.TRUE.equals(statement.get("multi"));
                    limit = one ? 1 : null;
                }
            } else if (innerCmd.containsKey("findAndModify") || innerCmd.containsKey("findandmodify")) {
                innerName = "findAndModify";
                if (innerCmd.get("query") instanceof Map) {
                    query = (Map<String, Object>) innerCmd.get("query");
                }
                if (innerCmd.get("sort") instanceof Map) {
                    sort = (Map<String, Object>) innerCmd.get("sort");
                }
                if (innerCmd.get("collation") instanceof Map) {
                    collation = (Map<String, Object>) innerCmd.get("collation");
                }
                limit = 1;
            } else if (innerCmd.containsKey("distinct") || innerCmd.containsKey("mapReduce")) {
                innerName = innerCmd.containsKey("distinct") ? "distinct" : "mapReduce";
                if (innerCmd.get("query") instanceof Map) {
                    query = (Map<String, Object>) innerCmd.get("query");
                }
                if (innerCmd.get("collation") instanceof Map) {
                    collation = (Map<String, Object>) innerCmd.get("collation");
                }
            } else if (innerCmd.containsKey("aggregate")) {
                // a leading $match is planned like a find filter (mongod pushes it down)
                innerName = "aggregate";
                if (innerCmd.get("pipeline") instanceof List<?> stages && !stages.isEmpty()
                        && stages.get(0) instanceof Map<?, ?> first && first.get("$match") instanceof Map<?, ?> match) {
                    query = (Map<String, Object>) match;
                }
                if (innerCmd.get("collation") instanceof Map) {
                    collation = (Map<String, Object>) innerCmd.get("collation");
                }
            }
        }

        // the explained collation and filter are refused like the ones of the command
        if (innerCmd != null) {
            CollationRules.check(innerCmd.get("collation"));
        }

        if (innerName != null) {
            FilterSyntax.check(query);
        }

        if (innerCmd != null) {
            checkExplainedHints(db, coll, innerCmd);
        }

        Map<String, Object> explainResult = new HashMap<>();
        // planning and execution statistics read the indexes and the documents, under the lock find takes (#658). The
        // lock is not fair, so find() and count() below may take it again while a writer waits.
        java.util.concurrent.locks.Lock readLock = getCollectionLock(db, coll).readLock();
        readLock.lock();

        try {
            CollectionIndexStore store = collectionExistsRaw(db, coll)
                    ? getIndexStore(db, coll) : new CollectionIndexStore();
            // planningDefinitions(), not definitions(): a multikey index cannot answer a lookup and
            // would silently report zero candidates (#289).
            Collection<IndexDefinition> defs = store.planningDefinitions();
            IndexPlanner.IndexPlan plan = planQuery(defs, query, collation, true);

            Map<String, Object> winningPlan = buildWinningPlan(plan);

            Map<String, Object> queryPlanner = new HashMap<>();
            queryPlanner.put("namespace", db + "." + coll);
            queryPlanner.put("indexFilterSet", false);
            queryPlanner.put("parsedQuery", query);
            queryPlanner.put("queryHash", "InMemoryDriver");
            queryPlanner.put("planCacheKey", "InMemoryDriver");
            queryPlanner.put("maxIndexedOrSolutionsReached", false);
            queryPlanner.put("maxIndexedAndSolutionsReached", false);
            queryPlanner.put("maxScansToExplodeReached", false);
            queryPlanner.put("winningPlan", winningPlan);
            queryPlanner.put("rejectedPlans", new ArrayList<>());

            explainResult.put("explainVersion", "1");
            explainResult.put("queryPlanner", queryPlanner);

            if (verbosity == ExplainCommand.ExplainVerbosity.executionStats
                    || verbosity == ExplainCommand.ExplainVerbosity.allPlansExecution) {
                explainResult.put("executionStats",
                        buildExecutionStats(db, coll, innerName, query, sort, collation, skip, limit, plan, store, winningPlan));
            }
        } finally {
            readLock.unlock();
        }

        explainResult.put("ok", 1.0);

        addResult(ret, prepareResult(explainResult));
        return ret;
    }

    private static Integer toNullableInt(Object o) {
        return o instanceof Number ? ((Number) o).intValue() : null;
    }

    /** {@code queryPlanner.winningPlan} for {@link #runCommand(ExplainCommand)} - see its Javadoc. */
    private Map<String, Object> buildWinningPlan(IndexPlanner.IndexPlan plan) {
        if (plan instanceof IndexPlanner.EqualityLookup eq) {
            return ixscanStage(eq.def(), "forward");
        }
        if (plan instanceof IndexPlanner.RangeScan rs) {
            return ixscanStage(rs.def(), rs.descending() ? "backward" : "forward");
        }
        if (plan instanceof IndexPlanner.InUnion in) {
            return ixscanStage(in.def(), "forward");
        }
        return Doc.of("stage", "COLLSCAN", "direction", "forward");
    }

    private Map<String, Object> ixscanStage(IndexDefinition def, String direction) {
        Map<String, Object> keyPattern = new LinkedHashMap<>();
        for (String field : def.fields()) {
            keyPattern.put(field, def.direction(field));
        }
        Map<String, Object> stage = new HashMap<>();
        stage.put("stage", "IXSCAN");
        stage.put("indexName", def.name());
        stage.put("keyPattern", keyPattern);
        stage.put("direction", direction);
        stage.put("isMultiKey", false);
        stage.put("isUnique", def.unique());
        return stage;
    }

    /**
     * {@code executionStats} for {@link #runCommand(ExplainCommand)}: {@code nReturned} comes from
     * actually running the wrapped query ({@link #find}/{@link #count}); {@code totalDocsExamined}/
     * {@code totalKeysExamined} come from re-consulting {@code plan} directly ({@link #executeIndexPlan}
     * for an index plan, or the collection's own size for a {@link IndexPlanner.FullScan} - a real
     * COLLSCAN visits every document) rather than from the driver's cumulative
     * {@code fullScans}/{@code indexHits} counters, which track call counts, not per-call cardinality.
     */
    private Map<String, Object> buildExecutionStats(String db, String coll, String innerName,
            Map<String, Object> query, Map<String, Object> sort, Map<String, Object> collation, Integer skip, Integer limit,
            IndexPlanner.IndexPlan plan, CollectionIndexStore store, Map<String, Object> winningPlan)
    throws MorphiumDriverException {
        long startNanos = System.nanoTime();
        long nReturned;
        // MOR-196: the explained command runs with its collation, as the plan above was made with it
        if ("delete".equals(innerName) || "update".equals(innerName)) {
            // a write returns no documents, as on mongod
            nReturned = 0;
        } else if ("count".equals(innerName)) {
            nReturned = countInternal(db, coll, query, collation, null);
        } else {
            List<Map<String, Object>> result = find(db, coll, query, sort, null, collation,
                    skip != null ? skip : 0, limit != null ? limit : 0);
            nReturned = result.size();
        }
        long executionTimeMillis = Math.max(0, (System.nanoTime() - startNanos) / 1_000_000);

        long docsExamined;
        long keysExamined;
        if (plan instanceof IndexPlanner.FullScan) {
            List<Map<String, Object>> existing = existingCollection(db, coll);
            docsExamined = existing == null ? 0 : existing.size();
            keysExamined = 0;
        } else {
            List<Map<String, Object>> candidates = executeIndexPlan(store, plan);
            docsExamined = candidates != null ? candidates.size() : 0;
            keysExamined = plan instanceof IndexPlanner.InUnion in ? in.keys().size() : docsExamined;
        }

        Map<String, Object> stats = new HashMap<>();
        stats.put("executionSuccess", true);
        stats.put("nReturned", nReturned);
        stats.put("executionTimeMillis", executionTimeMillis);
        stats.put("totalKeysExamined", keysExamined);
        stats.put("totalDocsExamined", docsExamined);
        stats.put("executionStages", winningPlan);
        return stats;
    }

    @SuppressWarnings("unchecked")
    public int runCommand(GenericCommand cmd) {
        Map<String, Object> cmdMap = cmd.asMap();
        var commandName = cmdMap.keySet().stream().findFirst().get();
        log.debug("InMemoryDriver.runCommand(GenericCommand): commandName={}", commandName);

        if (cmdMap.get("maxTimeMS") instanceof Number mt) {
            long v = mt.longValue();
            if (v < 0) {
                return errorResult(2, "BadValue", "BSON field 'maxTimeMS' value must be >= 0, got " + v);
            }
            if (v > Integer.MAX_VALUE) {
                return errorResult(2, "BadValue", "BSON field 'maxTimeMS' value must be <= 2147483647, got " + v);
            }
        }

        // Handle PoppyDB-specific messaging commands
        if (commandName.equals("registerMessagingCollection")) {
            String collection = (String) cmdMap.get("registerMessagingCollection");
            String db = (String) cmdMap.get("$db");
            log.debug("Handling registerMessagingCollection for {}.{}", db, collection);
            // For InMemoryDriver, just acknowledge registration - no special handling needed
            int requestId = commandNumber.incrementAndGet();
            Map<String, Object> result = Doc.of(
                    "ok", 1.0,
                    "registered", true,
                    "collection", db + "." + collection,
                    "optimizations", List.of()
                                         );
            addResult(requestId, prepareResult(result));
            return requestId;
        }

        if (commandName.equals("unregisterMessagingSubscriber")) {
            String collection = (String) cmdMap.get("unregisterMessagingSubscriber");
            String db = (String) cmdMap.get("$db");
            log.debug("Handling unregisterMessagingSubscriber for {}.{}", db, collection);
            // For InMemoryDriver, just acknowledge unregistration - no special handling needed
            int requestId = commandNumber.incrementAndGet();
            Map<String, Object> result = Doc.of(
                    "ok", 1.0,
                    "unregistered", true,
                    "collection", db + "." + collection
                                         );
            addResult(requestId, prepareResult(result));
            return requestId;
        }

        // SASL conversation and createUser arrive in mongod wire shape ({saslStart:1, payload:...},
        // {createUser:"name", pwd:...}). The reflective dispatch below would lose the raw payload /
        // the user name (it lives under the command key), so handle them here with the raw map.
        if (commandName.equals("saslStart")) {
            return handleSaslStart(cmdMap);
        }

        if (commandName.equals("saslContinue")) {
            return handleSaslContinue(cmdMap);
        }

        if (commandName.equals("createUser")) {
            String validationError = de.caluga.morphium.driver.inmem.auth.UserDocuments.validateCreateUser(cmdMap);

            if (validationError != null) {
                return errorResult(2, "BadValue", validationError);
            }

            @SuppressWarnings("unchecked")
            List<Object> roles = (List<Object>) cmdMap.get("roles");
            @SuppressWarnings("unchecked")
            List<String> mechanisms = (List<String>) cmdMap.get("mechanisms");
            @SuppressWarnings("unchecked")
            Map<String, Object> customData = (Map<String, Object>) cmdMap.get("customData");
            return createUserInternal((String) cmdMap.get("$db"), (String) cmdMap.get("createUser"),
                (String) cmdMap.get("pwd"), roles, mechanisms, customData);
        }

        if (commandName.equals("updateUser")) {
            return updateUserInternal(cmdMap);
        }

        if (commandName.equals("dropUser")) {
            return dropUserInternal(cmdMap);
        }

        if (commandName.equals("usersInfo")) {
            return usersInfoInternal(cmdMap);
        }

        if (commandName.equals("createRole")) {
            return createRoleInternal(cmdMap);
        }

        if (commandName.equals("updateRole")) {
            return updateRoleInternal(cmdMap);
        }

        if (commandName.equals("dropRole")) {
            return dropRoleInternal(cmdMap);
        }

        if (commandName.equals("rolesInfo")) {
            return rolesInfoInternal(cmdMap);
        }

        if (commandName.equals("grantRolesToUser")) {
            return grantRolesToUserInternal(cmdMap);
        }

        if (commandName.equals("revokeRolesFromUser")) {
            return revokeRolesFromUserInternal(cmdMap);
        }

        // serverStatus and the top-level bulkWrite (MongoDB 8.0 shape) have no typed command
        // class, so the reflective dispatch below cannot resolve them - answer them from the
        // raw map here (#257)
        if (commandName.equals("serverStatus")) {
            return handleServerStatus();
        }

        if (commandName.equals("bulkWrite")) {
            return handleBulkWrite(cmdMap);
        }

        // the typed command cannot hold a validator that is no document, mongod answers TypeMismatch
        if (commandName.equals("create")) {
            // on the raw command: the typed one drops what it has no field for
            for (String key : cmdMap.keySet()) {
                if ("clusteredIndex".equals(key) || "encryptedFields".equals(key)) {
                    return errorResult(115, "CommandNotSupported", "create: '" + key + "' is not supported by InMemoryDriver/PoppyDB");
                }

                if (!CREATE_FIELDS.contains(key)) {
                    return errorResult(40415, "Location40415", "BSON field 'create." + key + "' is an unknown field.");
                }
            }

            Object validator = cmdMap.get("validator");

            if (validator != null && !(validator instanceof Map)) {
                return errorResult(14, "TypeMismatch", "BSON field 'create.validator' is the wrong type, expected type 'object'");
            }

            for (String key : new String[] {"validationLevel", "validationAction"}) {
                if (cmdMap.get(key) != null && !(cmdMap.get(key) instanceof String)) {
                    return errorResult(14, "TypeMismatch", "BSON field 'create." + key + "' is the wrong type, expected type 'string'");
                }
            }
        }

        if (commandName.equals("collMod")) {
            return handleCollMod(cmdMap);
        }

        if (commandName.equals("dbHash")) {
            return handleDbHash(cmdMap);
        }

        if (commandName.equals("validate")) {
            return handleValidate(cmdMap);
        }

        if (commandName.equals("top")) {
            // real mongod has top, so a generic CommandNotFound would mislead - per-collection
            // operation counters are simply not tracked here, say so explicitly
            return errorResult(115, "CommandNotSupported",
                    "top is not supported by InMemoryDriver/PoppyDB - per-collection operation counters are not tracked");
        }

        Class <? extends MongoCommand > commandClass = commandsCache.get(commandName);

        if (commandName.equals("aggreagate") && cmdMap.containsKey("pipeline")
                && ((Map) ((List) cmdMap.get("pipeline")).get(0)).containsKey("$changeStream")) {
            commandClass = WatchCommand.class;
        } else if (commandName.equals("aggregate")) {
            commandClass = AggregateMongoCommand.class;
        }

        if (commandClass == null) {
            // answer like mongod instead of throwing: clients probe with commands we don't
            // implement (mongosh sends atlasVersion on every connect to detect Atlas) and
            // expect the CommandNotFound error shape to handle the reply gracefully
            return errorResult(59, "CommandNotFound", "no such command: '" + commandName + "'");
        }

        if (commandName.equalsIgnoreCase("findAndModify") && cmdMap.containsKey("update")
                && !(cmdMap.get("update") instanceof Map) && !(cmdMap.get("update") instanceof List)) {
            return errorResult(9, "FailedToParse", "Update argument must be either an object or an array");
        }

        try {
            // Use cached constructor and method lookups to avoid per-call reflection overhead
            java.lang.reflect.Constructor<?> ctor = constructorCache.computeIfAbsent(commandClass, cls -> {
                try {
                    var c = cls.getDeclaredConstructor(MongoConnection.class);
                    c.setAccessible(true);
                    return c;
                } catch (NoSuchMethodException e) {
                    throw new RuntimeException("No constructor(MongoConnection) for " + cls.getSimpleName(), e);
                }
            });
            var mongoCommand = (MongoCommand<MongoCommand>) ctor.newInstance(this);
            try {
                mongoCommand.fromMap(cmdMap);
            } catch (Exception e) {
                log.error("Error in fromMap for {}: {}", commandClass.getSimpleName(), LogRedaction.describe(e));
                throw new RuntimeException("Error parsing command " + commandClass.getSimpleName() + ": " + e.getMessage(), e);
            }

            try {
                java.lang.reflect.Method method = runCommandMethodCache.computeIfAbsent(commandClass, cls -> {
                    try {
                        // the handlers are declared on InMemoryDriver itself - getClass() would miss
                        // them (getDeclaredMethod ignores inherited methods) for subclassed drivers
                        return InMemoryDriver.class.getDeclaredMethod("runCommand", cls);
                    } catch (NoSuchMethodException e) {
                        throw new RuntimeException("No runCommand method for " + cls.getSimpleName(), e);
                    }
                });
                var o = method.invoke(this, mongoCommand);

                if (o instanceof Integer) {
                    return (int) o;
                } else {
                    log.error("THIS CANNOT HAPPEN!");
                    return 0;
                }
            } catch (java.lang.reflect.InvocationTargetException e) {
                // Unwrap InvocationTargetException to get the actual cause
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException) {
                    throw (RuntimeException) cause;
                } else if (cause != null) {
                    throw new RuntimeException("Error executing command " + commandClass.getSimpleName() + ": " + cause.getMessage(), cause);
                } else {
                    throw new RuntimeException("Error executing command " + commandClass.getSimpleName(), e);
                }
            }
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new MorphiumException(e);
        }
    }

    /**
     * Minimal mongod-shaped serverStatus (#257): the fields monitoring tools commonly read.
     * Byte/gauge values the in-memory driver has no real data for are 0, following the dbStats
     * precedent; the JVM heap is the only honest memory figure available.
     */
    private int handleServerStatus() {
        int ret = commandNumber.incrementAndGet();
        String host;

        try {
            host = java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "localhost";
        }

        long uptimeMillis = Math.max(0, System.currentTimeMillis() - serverStartedAt);
        Runtime rt = Runtime.getRuntime();
        var m = prepareResult();
        m.put("host", host);
        // same version string PoppyDB's buildInfo reports - clients comparing the two must agree
        m.put("version", REPORTED_SERVER_VERSION);
        // "mongod", not an own process name: tooling uses this field to distinguish mongod vs
        // mongos routing semantics, and the in-memory server behaves like a single mongod
        m.put("process", "mongod");
        m.put("pid", ProcessHandle.current().pid());
        m.put("uptime", uptimeMillis / 1000.0);
        m.put("uptimeMillis", uptimeMillis);
        m.put("uptimeEstimate", uptimeMillis / 1000L);
        m.put("localTime", new Date());
        int current = activeConnections.get();
        long totalCreated = stats.containsKey(DriverStatsKey.CONNECTIONS_BORROWED)
            ? stats.get(DriverStatsKey.CONNECTIONS_BORROWED).longValue() : 0L;
        // there is no real connection limit in memory - report a mongod-typical headroom so
        // "available" stays a plausible positive gauge for dashboards
        m.put("connections", Doc.of("current", current, "available", Math.max(0, 1000000 - current),
                                    "totalCreated", totalCreated));
        m.put("mem", Doc.of("bits", 64, "resident", (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024),
                            "virtual", rt.totalMemory() / (1024 * 1024), "supported", true));
        Doc watermark = Doc.of("heapUsedPercent", Math.round(heapUsedPercent() * 10) / 10.0,
                               "heapUsedAfterGcPercent", Math.round(heapUsedAfterGcPercent() * 10) / 10.0,
                               "warnPercent", memoryWarnPercent, "rejectPercent", memoryRejectPercent,
                               "warnActive", memoryWarnActive.get());
        // #368: the reading's age - a number that may be 20 points high is worth more when you can
        // tell whether it was taken before or after the last bulk delete.
        watermark.put("heapUsedAfterGcAgeMs", heapUsedAfterGcAgeMs());
        m.put("memoryWatermark", watermark);
        // Replay-buffer state. Primary operational metric is the retained resume window in
        // seconds - the analogue of mongod's oplog "log length start to end"
        // (rs.printReplicationInfo()): how much consumer/secondary downtime is still resumable
        // without a re-sync. peekFirst/peekLast are O(1); under concurrent eviction the two
        // reads are not atomic, which at worst skews a diagnostic value transiently.
        ChangeStreamEventInfo histFirst = changeStreamHistory.peekFirst();
        ChangeStreamEventInfo histLast = changeStreamHistory.peekLast();
        Doc replayBuffer = Doc.of("events", changeStreamHistorySize.get(),
                                  "bytes", changeStreamHistoryBytes.get(),
                                  "budgetBytes", changeStreamHistoryByteBudget,
                                  "limitEvents", changeStreamHistoryLimit,
                                  "evictedForBudget", changeStreamHistoryEvictedForBudget.get());

        if (histFirst != null && histLast != null) {
            replayBuffer.put("firstEventTime", new Date(histFirst.createdAt));
            replayBuffer.put("lastEventTime", new Date(histLast.createdAt));
            replayBuffer.put("windowSeconds", Math.max(0, (histLast.createdAt - histFirst.createdAt) / 1000));
        } else {
            replayBuffer.put("windowSeconds", 0L);
        }

        m.put("changeStreamReplayBuffer", replayBuffer);
        addResult(ret, m);
        return ret;
    }

    /**
     * Top-level bulkWrite in the MongoDB 8.0 wire shape (#257): {bulkWrite:1, ops:[...],
     * nsInfo:[{ns:"db.coll"}], ordered, errorsOnly}. Fans out to the existing single-op
     * insert/update/delete paths; per-op results (incl. write errors with their op index) are
     * returned in cursor.firstBatch like mongod. Structural problems (missing arrays, bad
     * nsInfo reference, unknown op type) fail the whole command; write errors do not.
     */
    @SuppressWarnings("unchecked")
    private int handleBulkWrite(Map<String, Object> cmdMap) {
        if (!(cmdMap.get("ops") instanceof List) || !(cmdMap.get("nsInfo") instanceof List)) {
            return errorResult(9, "FailedToParse", "bulkWrite requires 'ops' and 'nsInfo' arrays");
        }

        List<Map<String, Object>> ops = (List<Map<String, Object>>) cmdMap.get("ops");
        List<Object> nsInfo = (List<Object>) cmdMap.get("nsInfo");
        boolean ordered = !Boolean.FALSE.equals(cmdMap.get("ordered"));
        boolean errorsOnly = Boolean.TRUE.equals(cmdMap.get("errorsOnly"));
        boolean bypass = Boolean.TRUE.equals(cmdMap.get("bypassDocumentValidation"));
        // parse all namespaces up front - a broken nsInfo entry fails the command before any
        // op runs, like mongod
        List<String[]> namespaces = new ArrayList<>();

        for (Object e : nsInfo) {
            String ns = e instanceof Map ? (String) ((Map<String, Object>) e).get("ns") : null;
            int dot = ns == null ? -1 : ns.indexOf('.');

            if (dot <= 0 || dot == ns.length() - 1) {
                return errorResult(73, "InvalidNamespace", "Invalid namespace in nsInfo: " + ns);
            }

            namespaces.add(new String[] {ns.substring(0, dot), ns.substring(dot + 1)});
        }

        try {
            checkBulkUpdates(ops);
        } catch (MorphiumDriverException e) {
            return errorResult(((Number) e.getMongoCode()).intValue(), String.valueOf(e.getMongoReason()), e.getMessage());
        }

        int nInserted = 0, nMatched = 0, nModified = 0, nUpserted = 0, nDeleted = 0, nErrors = 0;
        List<Map<String, Object>> opResults = new ArrayList<>();

        for (int idx = 0; idx < ops.size(); idx++) {
            Map<String, Object> op = ops.get(idx);
            String opType = op.containsKey("insert") ? "insert"
                            : op.containsKey("update") ? "update"
                            : op.containsKey("delete") ? "delete" : null;

            if (opType == null) {
                return errorResult(9, "FailedToParse",
                    "bulkWrite op at index " + idx + " must be one of insert/update/delete");
            }

            Object nsIdx = op.get(opType);

            if (!(nsIdx instanceof Number) || ((Number) nsIdx).intValue() < 0
                    || ((Number) nsIdx).intValue() >= namespaces.size()) {
                return errorResult(2, "BadValue",
                    "bulkWrite op at index " + idx + " references invalid nsInfo index " + nsIdx);
            }

            String opDb = namespaces.get(((Number) nsIdx).intValue())[0];
            String opColl = namespaces.get(((Number) nsIdx).intValue())[1];
            Map<String, Object> collation = op.get("collation") instanceof Map
                ? (Map<String, Object>) op.get("collation") : null;
            Map<String, Object> opResult;

            try (var scope = bypassDocumentValidation(bypass)) {
                switch (opType) {
                    case "insert": {
                        if (!(op.get("document") instanceof Map)) {
                            return errorResult(9, "FailedToParse",
                                "bulkWrite insert op at index " + idx + " requires a 'document'");
                        }

                        // ordered=false: each bulkWrite op inserts exactly one document, so the
                        // batch-internal ordered semantics don't apply - unordered makes insert()
                        // report duplicates as writeErrors (code 11000) instead of throwing
                        List<Map<String, Object>> we = insert(opDb, opColl,
                            List.of((Map<String, Object>) op.get("document")), null, false);

                        if (we.isEmpty()) {
                            nInserted++;
                            opResult = Doc.of("ok", 1.0, "idx", idx, "n", 1);
                        } else {
                            opResult = bulkWriteErrorOp(idx, we.get(0));
                        }

                        break;
                    }

                    case "update": {
                        List<Map<String, Object>> stages = op.get("updateMods") instanceof List ? (List<Map<String, Object>>) op.get("updateMods") : null;
                        boolean multi = Boolean.TRUE.equals(op.get("multi"));

                        if (multi && op.get("sort") != null) {
                            throw commandError(9, "FailedToParse", SORT_WITH_MULTI);
                        }

                        if (stages == null && op.get("constants") != null) {
                            throw commandError(51198, "Location51198", "Constant values may only be specified for pipeline updates");
                        }

                        var res = update(opDb, opColl, (Map<String, Object>) op.get("filter"), (Map<String, Object>) op.get("sort"),
                                stages == null ? (Map<String, Object>) op.get("updateMods") : null, stages, multi,
                                Boolean.TRUE.equals(op.get("upsert")), collation, null, (List<Map<String, Object>>) op.get("arrayFilters"),
                                stages == null ? null : updateVariables((Map<String, Object>) cmdMap.get("let"), (Map<String, Object>) op.get("constants")));

                        if (res.get("writeErrors") instanceof List && !((List<?>) res.get("writeErrors")).isEmpty()) {
                            opResult = bulkWriteErrorOp(idx,
                                ((List<Map<String, Object>>) res.get("writeErrors")).get(0));
                        } else {
                            int matched = res.get("n") instanceof Number n ? n.intValue() : 0;
                            int modified = res.get("nModified") instanceof Number n ? n.intValue() : 0;
                            List<Object> upsertedIds = res.get("upsertedIds") instanceof List
                                ? (List<Object>) res.get("upsertedIds") : List.of();
                            nMatched += matched;
                            nModified += modified;
                            nUpserted += upsertedIds.size();
                            // per-op n includes the upserted document, like mongod
                            opResult = Doc.of("ok", 1.0, "idx", idx, "n", matched + upsertedIds.size(),
                                    "nModified", modified);

                            if (!upsertedIds.isEmpty()) {
                                opResult.put("upserted", Doc.of("_id", upsertedIds.get(0)));
                            }
                        }

                        break;
                    }

                    default: { // delete
                        if (!(op.get("filter") instanceof Map)) {
                            return errorResult(9, "FailedToParse",
                                "bulkWrite delete op at index " + idx + " requires a 'filter'");
                        }

                        var res = delete (opDb, opColl, (Map<String, Object>) op.get("filter"), null,
                                Boolean.TRUE.equals(op.get("multi")), collation, null);
                        int n = res.get("n") instanceof Number num ? num.intValue() : 0;
                        nDeleted += n;
                        opResult = Doc.of("ok", 1.0, "idx", idx, "n", n);
                        break;
                    }
                }
            } catch (RuntimeException e) { // MorphiumDriverException is a RuntimeException
                // a failing single op is a per-op write error, not a command failure
                Object code = e instanceof MorphiumDriverException mde && mde.getMongoCode() instanceof Number mc
                    ? mc.intValue() : 8; // 8 = UnknownError
                opResult = Doc.of("ok", 0.0, "idx", idx, "n", 0, "code", code,
                        "errmsg", e.getMessage() == null ? e.toString() : e.getMessage());

                if (e instanceof MorphiumDriverException mde && mde.getErrInfo() != null) {
                    opResult.put("errInfo", mde.getErrInfo());
                }
            }

            // CommandStatus, not a literal equals(0.0): the same helper the wire paths use, so the
            // op results of this bulk write and a real server's replies are judged alike
            boolean isError = CommandStatus.of(opResult).isFailure();

            if (isError) {
                nErrors++;

                if (opType.equals("update")) {
                    opResult.putIfAbsent("nModified", 0);
                }
            }

            if (!errorsOnly || isError) {
                opResults.add(opResult);
            }

            if (isError && ordered) {
                break;
            }
        }

        int ret = commandNumber.incrementAndGet();
        var m = prepareResult();
        m.put("cursor", Doc.of("id", 0L, "firstBatch", opResults, "ns", "admin.$cmd.bulkWrite"));
        m.put("nErrors", nErrors);
        m.put("nInserted", nInserted);
        m.put("nMatched", nMatched);
        m.put("nModified", nModified);
        m.put("nUpserted", nUpserted);
        m.put("nDeleted", nDeleted);
        addResult(ret, m);
        return ret;
    }

    /** the types of the fields of the update operations (#711): mongod checks them for the whole command before the first operation runs */
    private static void checkBulkUpdates(List<Map<String, Object>> ops) throws MorphiumDriverException {
        for (int i = 0; i < ops.size(); i++) {
            Map<String, Object> op = ops.get(i);

            if (op.containsKey("insert") || !op.containsKey("update")) {
                continue;
            }

            Object mods = op.get("updateMods");

            if (!(op.get("filter") instanceof Map) || !(mods instanceof Map || mods instanceof List)) {
                throw commandError(9, "FailedToParse", "bulkWrite update op at index " + i + " requires 'filter' and 'updateMods'");
            }

            requireTypes(mods instanceof List<?> stages ? stages : List.of(), i, "updateMods");

            for (String field : List.of("sort", "constants")) {
                requireTypes(op.get(field) == null ? List.of() : List.of(op.get(field)), i, field);
            }

            Object filters = op.get("arrayFilters");

            if (filters != null && !(filters instanceof List)) {
                throw commandError(14, "TypeMismatch", "bulkWrite update op at index " + i + ": 'arrayFilters' must be an array");
            }

            requireTypes(filters == null ? List.of() : (List<?>) filters, i, "arrayFilters");
        }
    }

    private static void requireTypes(List<?> documents, int opIndex, String field) throws MorphiumDriverException {
        for (Object document : documents) {
            if (!(document instanceof Map)) {
                throw commandError(14, "TypeMismatch", "bulkWrite update op at index " + opIndex + ": '" + field + "' must hold objects");
            }
        }
    }

    /** what create takes; an option outside of it would be dropped silently */
    private static final Set<String> CREATE_FIELDS = Set.of("create", "capped", "size", "max", "validator", "validationLevel", "validationAction",
            "collation", "timeseries", "expireAfterSeconds", "viewOn", "pipeline", "storageEngine", "indexOptionDefaults", "idIndex", "autoIndexId",
            "changeStreamPreAndPostImages", "writeConcern", "comment", "maxTimeMS", "$db", "lsid", "txnNumber", "autocommit", "startTransaction",
            "$clusterTime", "$readPreference", "readConcern", "apiVersion", "apiStrict", "apiDeprecationErrors");

    /** what collMod changes here: the validation rule of a collection (#630). Everything else is refused, not ignored. */
    private static final Set<String> COLL_MOD_FIELDS = Set.of("collMod", "validator", "validationLevel", "validationAction",
            "prepareConstraintValidationLevel", "changeStreamPreAndPostImages", "writeConcern", "comment", "maxTimeMS", "$db", "lsid", "txnNumber",
            "autocommit", "startTransaction", "$clusterTime", "$readPreference", "readConcern", "apiVersion", "apiStrict", "apiDeprecationErrors");

    /** options of mongod's collMod that this engine does not change */
    private static final Set<String> COLL_MOD_UNSUPPORTED = Set.of("index", "cappedSize", "cappedMax", "viewOn", "pipeline", "expireAfterSeconds",
            "timeseries", "dryRun", "recordPreImages");

    private int handleCollMod(Map<String, Object> cmdMap) {
        for (String key : cmdMap.keySet()) {
            if (COLL_MOD_UNSUPPORTED.contains(key)) {
                return errorResult(115, "CommandNotSupported", "collMod: '" + key + "' is not supported by InMemoryDriver/PoppyDB");
            }

            if (!COLL_MOD_FIELDS.contains(key)) {
                return errorResult(40415, "Location40415", "BSON field 'collMod." + key + "' is an unknown field.");
            }
        }

        Object validator = cmdMap.get("validator");
        Object level = cmdMap.get("validationLevel");
        Object action = cmdMap.get("validationAction");
        Object prepare = cmdMap.get("prepareConstraintValidationLevel");

        if (validator != null && !(validator instanceof Map)) {
            return errorResult(14, "TypeMismatch", "BSON field 'collMod.validator' is the wrong type, expected type 'object'");
        }

        if (level != null && !(level instanceof String) || action != null && !(action instanceof String)) {
            return errorResult(14, "TypeMismatch", "BSON field 'collMod.validationLevel/validationAction' is the wrong type, expected type 'string'");
        }

        requireNoTransaction("collMod");
        String db = (String) cmdMap.get("$db");
        String collection = String.valueOf(cmdMap.get("collMod"));
        boolean changes = validator != null || level != null || action != null || prepare != null;
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.writeLock().lock();

        try {
            if (existingCollection(db, collection) == null) {
                return errorResult(26, "NamespaceNotFound", "namespace does not exist: " + db + "." + collection);
            }

            if (changes) {
                if (isInternalDatabase(db) || collection.startsWith("system.")) {
                    return errorResult(72, "InvalidOptions", "Document validators are not allowed on system collection " + db + "." + collection);
                }

                Map<String, Object> options = changedRule(db, collection, validator, (String) level, (String) action, prepare);
                validators.computeIfAbsent(db, k -> new ConcurrentHashMap<>()).put(collection, CollectionValidator.createStrict(options));
                Map<String, Object> description = new LinkedHashMap<>();

                if (isCapped(db, collection)) {
                    description.put("capped", true);
                    description.putAll(cappedCollections.get(db).get(collection));
                }

                description.putAll(options);
                notifyWatchers(db, collection, "modify", description);
            }
        } catch (MorphiumDriverException e) {
            return errorResult((Integer) e.getMongoCode(), String.valueOf(e.getMongoReason()), e.getMessage());
        } finally {
            lock.writeLock().unlock();
        }

        int ret = commandNumber.incrementAndGet();
        addResult(ret, prepareResult());
        return ret;
    }

    /** the options of the rule after a collMod, with the checks of mongod. The caller holds the write lock. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> changedRule(String db, String collection, Object validator, String level, String action, Object prepare)
    throws MorphiumDriverException {
        CollectionValidator present = validator(db, collection);
        Map<String, Object> before = present == null ? Map.of() : present.options();
        String levelBefore = (String) before.get("validationLevel");

        if (validator != null && "constraint".equals(levelBefore)) {
            throw CollectionValidator.refusal(2, "BadValue", "Validator cannot be changed when Validation level is 'constraint'");
        }

        boolean prepared = prepare == null ? present != null && present.preparedForConstraint() : Boolean.TRUE.equals(prepare);
        Map<String, Object> options = CollectionValidator.optionsOf(validator != null ? validator : before.get("validator"),
                level != null ? level : before.getOrDefault("validationLevel", "strict"),
                action != null ? action : before.getOrDefault("validationAction", "error"), before.get("collation"),
                // the upgrade to constraint uses the preparation up
                "constraint".equals(level) ? null : prepared ? true : null);

        if (!"constraint".equals(level)) {
            return options;
        }

        if (validator != null) {
            throw CollectionValidator.refusal(2, "BadValue", "Cannot change the validator in the same collMod that upgrades validationLevel to 'constraint'");
        }

        if (options.get("validator") != null) {
            CompiledQuery rule = CompiledQuery.compileValidator((Map<String, Object>) options.get("validator"), (Map<String, Object>) options.get("collation"));

            if (getCollection(db, collection).stream().anyMatch(doc -> !rule.matches(doc))) {
                throw CollectionValidator.refusal(12370902, "Location12370902",
                        "Cannot upgrade validationLevel to 'constraint': the collection contains documents that do not satisfy the validator");
            }
        }

        if ("warn".equals(options.get("validationAction"))) {
            throw CollectionValidator.refusal(2, "BadValue", "Validation action of 'warn' is not allowed when Validation level is 'constraint'");
        }

        if (!"strict".equals(levelBefore)) {
            throw CollectionValidator.refusal(2, "BadValue", "validationLevel can only be changed to 'constraint' from 'strict'");
        }

        if (present == null || !present.preparedForConstraint()) {
            throw CollectionValidator.refusal(2, "BadValue",
                    "Cannot upgrade validationLevel to 'constraint' without first setting prepareConstraintValidationLevel to true");
        }

        return options;
    }

    private Map<String, Object> bulkWriteErrorOp(int idx, Map<String, Object> writeError) {
        Map<String, Object> ret = Doc.of("ok", 0.0, "idx", idx, "n", 0,
                "code", writeError.getOrDefault("code", 8),
                "errmsg", writeError.getOrDefault("errmsg", "write error"));

        if (writeError.get("errInfo") != null) {
            ret.put("errInfo", writeError.get("errInfo"));
        }

        return ret;
    }

    private int runCommand(StepDownCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        if (!replicaSetEnabled) {
            addResult(ret, prepareResult(Doc.of("ok", 0, "errmsg", "no replicaset - in Memory!")));
        } else {
            addResult(ret, prepareResult(Doc.of("ok", 1.0, "msg", "stepping down not supported in memory")));
        }
        return ret;
    }

    private int runCommand(AbortTransactionCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        abortTransaction();
        int ret = commandNumber.incrementAndGet();
        addResult(ret, prepareResult(Doc.of("ok", 1.0, "msg", "aborted")));
        return ret;
    }

    private int runCommand(CommitTransactionCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        commitTransaction();
        int ret = commandNumber.incrementAndGet();
        addResult(ret, prepareResult(Doc.of("ok", 1.0, "msg", "committed")));
        return ret;
    }

    private static final String SORT_WITH_MULTI = "Cannot specify sort with multi=true";

    @SuppressWarnings("unchecked")
    private int runCommand(UpdateMongoCommand cmd) throws MorphiumDriverException {
        log.debug("runCommand(UpdateMongoCommand) called - updates count: {}",
                  cmd.getUpdates() != null ? cmd.getUpdates().size() : "null");
        if (cmd.getUpdates() != null && !cmd.getUpdates().isEmpty()) {
            log.debug("First update element type: {}", cmd.getUpdates().get(0).getClass());
        }
        int ret = commandNumber.incrementAndGet();
        try (var bypass = bypassDocumentValidation(Boolean.TRUE.equals(cmd.getBypassDocumentValidation()));
             JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {

        if (cmd.getUpdates() != null) {
            for (var statement : cmd.getUpdates()) {
                requireEncodableCommand(statement.get("q"), statement.get("u"), statement.get("arrayFilters"), statement.get("sort"));
            }
        }

        checkUpdateStatements(cmd.getUpdates());
        Map<String, Object> stats = new HashMap<>();
        int totalMatched = 0;
        int totalModified = 0;
        int updateIndex = 0;
        List<Map<String, Object>> upserted = new ArrayList<>();
        List<Map<String, Object>> allWriteErrors = new ArrayList<>();

        for (var update : cmd.getUpdates()) {
            // Doc.of("q", query, "u", update, "upsert", upsert, "multi", multi);
            boolean multi = false;

            if (update.containsKey("multi")) {
                multi = Boolean.TRUE.equals(update.get("multi"));
            }

            boolean upsert = false;

            if (update.containsKey("upsert")) {
                upsert = Boolean.TRUE.equals(update.get("upsert"));
            }

            Map<String, Object> collation = null;
            if (update.containsKey("collation") && update.get("collation") instanceof Map) {
                collation = (Map<String, Object>) update.get("collation");
            }

            // arrayFilters arrive per update-statement on the wire; thread them through to the
            // update loop so $[<identifier>] paths can be resolved (issue #256)
            List<Map<String, Object>> arrayFilters = null;
            if (update.get("arrayFilters") instanceof List) {
                arrayFilters = (List<Map<String, Object>>) update.get("arrayFilters");
            }

            Object queryObj = update.get("q");
            Object updateObj = update.get("u");
            // #399: u is an update document, a replacement, or an array of stages (a pipeline-style update)
            List<Map<String, Object>> updatePipeline = updateObj instanceof List<?> stages ? (List<Map<String, Object>>) stages : null;

            // as mongod: the whole command fails at this statement, also an unordered one; the statements before it have run
            if (multi && update.get("sort") != null) {
                throw updateError(9, SORT_WITH_MULTI);
            }

            Map<String, Object> res;

            try {
                // as mongod: a refused collation or hint is a write error of its statement
                CollationRules.check(update.get("collation"));

                if (update.containsKey("hint")) {
                    checkHint(cmd.getDb(), cmd.getColl(), update.get("hint"), null, update.get("q"), Boolean.TRUE.equals(update.get("upsert")));
                }
            } catch (MorphiumDriverException e) {
                allWriteErrors.add(Doc.of("index", updateIndex, "code", e.getMongoCode(), "errmsg", e.getMessage()));

                if (cmd.getOrdered() == null || cmd.getOrdered()) {
                    break;
                }

                updateIndex++;
                continue;
            }

            try {
                res = update(cmd.getDb(), cmd.getColl(), (Map<String, Object>) queryObj, (Map<String, Object>) update.get("sort"),
                             updatePipeline == null ? (Map<String, Object>) updateObj : null, updatePipeline, multi, upsert, collation,
                             cmd.getWriteConcern(), arrayFilters,
                             updatePipeline == null ? null : updateVariables(cmd.getLet(), (Map<String, Object>) update.get("c")));
            } catch (MorphiumDriverException e) {
                if (e instanceof UpdateCommandRefusal) {
                    throw e;
                } else if (e instanceof ValidationRefusal) {
                    res = Doc.of("n", 0, "nModified", 0, "writeErrors", List.of(writeErrorOf(0, e)));
                } else if (e.getMongoCode() instanceof Number n && (n.intValue() == 139 || PathLimit.isPathError(n))) {
                    res = Doc.of("n", 0, "nModified", 0, "writeErrors", List.of(Doc.of("code", n, "errmsg", e.getMessage())));
                } else {
                    if (cmd.getOrdered() == null || cmd.getOrdered() || e.getMongoCode() == null) {
                        throw e;
                    }

                    // an unordered update goes on after a rejected statement, like mongod: the error is reported in the reply with the index of the statement
                    res = Doc.of("n", 0, "nModified", 0, "writeErrors", List.of(Doc.of("code", e.getMongoCode(), "errmsg", e.getMessage())));
                }
            }

            // accumulate matched and modified
            Object m = res.get("n");
            if (m instanceof Number)
                totalMatched += ((Number) m).intValue();
            Object nm = res.get("nModified");
            if (nm instanceof Number)
                totalModified += ((Number) nm).intValue();

            // convert upsertedIds to wire-format upserted entries with index
            if (res.containsKey("upsertedIds") && res.get("upsertedIds") instanceof List) {
                @SuppressWarnings("unchecked")
                List<Object> ids = (List<Object>) res.get("upsertedIds");
                for (Object id : ids) {
                    upserted.add(Doc.of("index", updateIndex, "_id", id));
                }
            }

            // accumulate writeErrors with correct index
            boolean statementFailed = false;

            if (res.containsKey("writeErrors") && res.get("writeErrors") instanceof List) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> errors = (List<Map<String, Object>>) res.get("writeErrors");
                for (Map<String, Object> err : errors) {
                    Map<String, Object> errorWithIndex = new HashMap<>(err);
                    errorWithIndex.put("index", updateIndex);
                    allWriteErrors.add(errorWithIndex);
                    statementFailed = true;
                }
            }

            // like mongod: an ordered update (the default) stops at the first statement with an error, the statements before it stay applied
            if (statementFailed && (cmd.getOrdered() == null || cmd.getOrdered())) {
                break;
            }

            updateIndex++;
        }

        // MongoDB compatibility: For upserts, "n" should include both matched and
        // upserted documents
        int n = totalMatched;
        if (!upserted.isEmpty()) {
            n += upserted.size();
        }

        stats.put("n", n);
        stats.put("nModified", totalModified);
        if (!upserted.isEmpty()) {
            stats.put("upserted", upserted);
        }
        if (!allWriteErrors.isEmpty()) {
            stats.put("writeErrors", allWriteErrors);
        }

        Map<String, Object> preparedResult = prepareResult(stats);
        addResult(ret, preparedResult);
        return ret;
        }
    }

    public int runCommand(WatchCommand cmd) throws MorphiumDriverException {
        // log.info("InMemoryDriver.runCommand(WatchCommand) called: db={}, coll={}", cmd.getDb(), cmd.getColl());
        int ret = commandNumber.incrementAndGet();
        if (cmd.getPipeline() != null) {
            QueryHelper.rejectWhereInContext(cmd.getPipeline());
            PathLimit.checkExpression(cmd.getPipeline(), PathLimit.OTHER);

            for (Object stage : cmd.getPipeline()) {
                if (stage instanceof Map<?, ?> m && m.get("$match") instanceof Map<?, ?> match) {
                    FilterSyntax.check(match, FilterSyntax.Context.CHANGE_STREAM);
                }
            }
        }

        // For server use: register subscription synchronously, run watch loop asynchronously
        // This ensures the cursor ID is available immediately
        if (cmd == null || cmd.getCb() == null) {
            log.warn("WatchCommand has no callback, returning empty cursor");
            Map<String, Object> cursor = Doc.of("firstBatch", List.of(), "ns", cmd.getDb() + "." + cmd.getColl(), "id", 0L);
            addResult(ret, prepareResult(Doc.of("ok", 1.0, "cursor", cursor)));
            return ret;
        }

        String db = cmd.getDb();
        if (db == null || db.isBlank()) {
            db = "admin";
        }
        String collection = cmd.getColl();
        String namespaceKey = collection == null || collection.isBlank() ? db : db + "." + collection;

        // Generate cursor ID upfront
        long cursorId = cursorIdSequence.incrementAndGet();

        // Create monitor for this watch
        WatchMonitor monitor = new WatchMonitor();
        monitors.add(monitor);

        // Create subscription with known cursor ID
        ChangeStreamSubscription subscription = new ChangeStreamSubscription(
                        db, collection, cmd.getCb(), cmd.getPipeline(),
                        cmd.getFullDocument() == null ? WatchCommand.FullDocumentEnum.defaultValue : cmd.getFullDocument(),
                        cmd.getFullDocumentBeforeChange() == null ? WatchCommand.FullDocumentBeforeChangeEnum.off : cmd.getFullDocumentBeforeChange(),
                        Boolean.TRUE.equals(cmd.getShowExpandedEvents()),
                        monitor, cursorId,
                        cmd.getResumeAfter() != null || cmd.getStartAfter() != null);
        subscription.commitMarkers = Boolean.TRUE.equals(cmd.getPoppyReplicationWatch());

        // Handle resume tokens if present - parsed BEFORE registration so the #319 ordering
        // barrier can be armed while the subscription is not yet visible to live dispatch.
        Long resumeAfterToken = extractResumeToken(cmd.getResumeAfter());
        Long startAfterToken = resumeAfterToken == null ? extractResumeToken(cmd.getStartAfter()) : null;
        Long startingToken = resumeAfterToken != null ? resumeAfterToken : startAfterToken;

        if (startingToken != null) {
            subscription.beginReplayStaging();
        }

        // Register subscription synchronously
        registerSubscription(subscription, startingToken);
        // log.info("Watch registered with cursorId={}", cursorId);

        // Start watch loop asynchronously - on the dedicated watch executor, never on exec (#325)
        final String finalDb = db;
        watchExec.execute(() -> {
            try {
                if (startingToken != null) {
                    replayHistory(subscription, startingToken);
                }

                // Wait for events until subscription is deactivated
                while (subscription.isActive()) {
                    Integer maxTime = cmd.getMaxTimeMS();
                    long waitTime = (maxTime != null && maxTime > 0) ? maxTime : 5000;
                    monitor.await(waitTime);

                    if (!cmd.getCb().isContinued()) {
                        subscription.deactivate();
                        break;
                    }
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } finally {
                // The server path cannot throw at anybody - it runs detached - so the reason is
                // handed to the command, where the cursor layer picks it up on the next
                // getMore. Without this a stream that CANNOT be served looks exactly like an
                // idle one.
                if (subscription.getTerminalError() != null) {
                    cmd.setTerminalError(subscription.getTerminalError());
                }

                unregisterSubscription(subscription);
                monitors.remove(monitor);
            }
        });

        Map<String, Object> cursor = Doc.of("firstBatch", List.of(), "ns", cmd.getDb() + "." + cmd.getColl(), "id", cursorId);
        addResult(ret, prepareResult(Doc.of("ok", 1.0, "cursor", cursor)));
        return ret;
    }

    public int runCommand(StoreMongoCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        requireEncodableCommand(cmd.getDocs());
        Map<String, Integer> stats;

        try (var bypass = bypassDocumentValidation(Boolean.TRUE.equals(cmd.getBypassDocumentValidation()))) {
            stats = store(cmd.getDb(), cmd.getColl(), cmd.getDocs(), null);
        }

        Map<String, Object> result = new HashMap<>();
        result.put("ok", 1.0);
        result.putAll(stats);

        // Ensure n is set correctly for compatibility with MongoDB
        if (!result.containsKey("n") && result.containsKey("inserted")) {
            int inserted = result.containsKey("inserted") ? (Integer) result.get("inserted") : 0;
            result.put("n", inserted);
        }

        Map<String, Object> preparedResult = prepareResult(result);
        addResult(ret, preparedResult);
        return ret;
    }

    public int runCommand(ShutdownCommand cmd) {
        int ret = commandNumber.incrementAndGet();
        addResult(ret, prepareResult(Doc.of("ok", 0.0, "errmsg", "shutdown in memory not supported")));
        return ret;
    }

    public int runCommand(ReplicastStatusCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        if (!replicaSetEnabled) {
            addResult(ret, prepareResult(Doc.of("ok", 0.0, "errmsg", "no replicaset")));
        } else {
            String name = getHostSeed().isEmpty() ? "inmem:0000" : getHostSeed().get(0);
            Map<String, Object> member = Doc.of("name", name, "state", "PRIMARY", "health", 1, "stateStr",
                                                "PRIMARY", "optime", new MongoTimestamp(System.currentTimeMillis()));
            addResult(ret, prepareResult(Doc.of("ok", 1.0, "set", replicaSetName, "members", List.of(member))));
        }
        return ret;
    }

    public int runCommand(RenameCollectionCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        // renameCollection mutates the `database` map directly (origin removed, target's
        // list replaced wholesale), invisible to a transaction's snapshot. Full
        // tx-awareness for this whole-collection-map mutation is out of scope - reject
        // it outright while a transaction is active on this thread, before touching any
        // state, so the transaction remains fully usable afterwards (commit/abort still
        // work, matching MongoDB's own ban on DDL inside multi-document transactions).
        if (isTransactionInProgress()) {
            throw notInTransaction("renameCollection");
        }
        String db = cmd.getDb();
        String origin = cmd.getColl();
        String targetDb = cmd.getToDb();
        String target = cmd.getTo();

        if (isNullOrEmpty(db) || isNullOrEmpty(origin) || isNullOrEmpty(targetDb) || isNullOrEmpty(target)) {
            return errorResult(73, "InvalidNamespace", "Invalid namespace specified: " + db + "." + origin
                    + " to " + targetDb + "." + target);
        }
        String originNs = db + "." + origin;
        String targetNs = targetDb + "." + target;
        if (originNs.equals(targetNs)) {
            return errorResult(20, "IllegalOperation", "Can't rename a collection to itself");
        }
        if (isInternalDatabase(db) != isInternalDatabase(targetDb)) {
            // PoppyDB replicates one side only, the members of a replica set would diverge
            return errorResult(20, "IllegalOperation",
                    "Cannot rename collections between a replicated and an unreplicated database");
        }
        // Both collections change: take both write locks like every other mutation path, in a
        // deterministic order so two concurrent renames of the same pair cannot deadlock, and
        // invalidate both persistent index stores before releasing, so a subsequent read rebuilds
        // rather than serving one built over the pre-rename documents.
        boolean originFirst = originNs.compareTo(targetNs) < 0;
        java.util.concurrent.locks.ReadWriteLock firstLock = originFirst ? getCollectionLock(db, origin) : getCollectionLock(targetDb, target);
        java.util.concurrent.locks.ReadWriteLock secondLock = originFirst ? getCollectionLock(targetDb, target) : getCollectionLock(db, origin);
        boolean dropTarget = Boolean.TRUE.equals(cmd.getDropTarget());
        firstLock.writeLock().lock();
        try {
            secondLock.writeLock().lock();
            try {
                if (!exists(db, origin)) {
                    return errorResult(26, "NamespaceNotFound", "Source collection " + originNs + " does not exist");
                }
                if (!dropTarget && hasContent(targetDb, target)) {
                    return errorResult(48, "NamespaceExists", "target namespace exists");
                }
                getDB(targetDb).put(target, getDB(db).remove(origin));
                moveCollectionBookkeepingOnRename(db, origin, targetDb, target);
                Map<String, Object> description = Doc.of("to", Doc.of("db", targetDb, "coll", target));

                if (dropTarget) {
                    description.put("dropTarget", true);
                }

                notifyWatchers(db, origin, "rename", description);
            } finally {
                invalidateIndexStore(db, origin);
                invalidateTtlQueue(db, origin);
                invalidateIndexStore(targetDb, target);
                invalidateTtlQueue(targetDb, target);
                secondLock.writeLock().unlock();
            }
        } finally {
            firstLock.writeLock().unlock();
        }
        int ret = commandNumber.incrementAndGet();
        addResult(ret, prepareResult(Doc.of("ok", 1.0, "msg", "renamed " + originNs + " to " + targetNs)));
        return ret;
    }

    private static boolean isNullOrEmpty(String s) {
        return s == null || s.isEmpty();
    }

    private static boolean isInternalDatabase(String db) {
        return "admin".equals(db) || "local".equals(db) || "config".equals(db);
    }

    /**
     * Whether replacing the collection would lose something: documents, an index or a cap. An empty
     * collection alone does not count - a read creates one here (see getCollection), on mongod it does not.
     */
    private boolean hasContent(String db, String collection) {
        List<Map<String, Object>> docs = existingCollection(db, collection);
        List<Map<String, Object>> indexes = existingIndexes(db, collection);
        Map<String, Map<String, Integer>> capped = cappedCollections.get(db);
        return docs != null && !docs.isEmpty()
                || indexes != null && indexes.size() > 1
                || capped != null && capped.containsKey(collection)
                || validator(db, collection) != null;
    }

    public int runCommand(MapReduceCommand cmd) throws MorphiumDriverException {
        log.info("MapReduce command received: db={}, collection={}", cmd.getDb(), cmd.getColl());
        int ret = commandNumber.incrementAndGet();
        try (JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {

        // MOR-201: as mongod, the limit is on the input documents; a fraction is cut off, and it has to be positive
        int limit = 0;
        Object limitValue = cmd.getLimitValue();

        if (limitValue != null) {
            if (!(limitValue instanceof Number n)) {
                MorphiumDriverException ex = new MorphiumDriverException("BSON field 'mapReduce.limit' is the wrong type, expected a number");
                ex.setMongoCode(14);
                throw ex;
            }

            if (n.longValue() <= 0) {
                MorphiumDriverException ex = new MorphiumDriverException("The limit specified to mapReduce must be positive");
                ex.setMongoCode(15958);
                throw ex;
            }

            limit = (int) Math.min(n.longValue(), Integer.MAX_VALUE);
        }

        try {
            List<Map<String, Object>> results = mapReduceInternal(
                    cmd.getDb(),
                    cmd.getColl(),
                    cmd.getMap(),
                    cmd.getReduce(),
                    cmd.getQuery(),
                    cmd.getSort(),
                    cmd.getCollation(),
                    cmd.getFinalize(),
                    limit);

            log.info("MapReduce completed with {} results", results.size());
            Map<String, Object> response = new HashMap<>();
            response.put("results", results);
            response.put("timeMillis", 0);
            response.put("counts", Map.of(
                                         "input", results.size(),
                                         "emit", results.size(),
                                         "reduce", 0,
                                         "output", results.size()));
            response.put("ok", 1.0);
            addResult(ret, prepareResult(response));
        } catch (MorphiumDriverException e) {
            if (e.getMongoCode() != null) {
                throw e;
            }
            log.error("MapReduce error: {}", LogRedaction.describe(e), LogRedaction.forLog(e));
            addResult(ret, prepareResult(Doc.of("ok", 0.0, "errmsg", "MapReduce error: " + e.getMessage())));
        } catch (Exception e) {
            log.error("MapReduce error: {}", LogRedaction.describe(e), LogRedaction.forLog(e));
            addResult(ret, prepareResult(Doc.of("ok", 0.0, "errmsg", "MapReduce error: " + e.getMessage())));
        }

        return ret;
        }
    }

    public int runCommand(ListIndexesCommand cmd) {
        int ret = commandNumber.incrementAndGet();
        Map<String, List<Map<String, Object>>> indexesForDB = indicesByDbCollection.get(cmd.getDb());
        if (indexesForDB == null) {
            addResult(ret, prepareResult(
                                      Doc.of("cursor", Doc.of("firstBatch", List.of(), "id", 0L, "ns", cmd.getDb() + "." + cmd.getColl()),
                                             "ok", 1.0, "ns", cmd.getDb() + "." + cmd.getColl(), "id", 0)));
            return ret;
        }
        var indices = describeIndexes(indexesForDB.get(cmd.getColl()));
        addResult(ret, prepareResult(
                                  Doc.of("cursor", Doc.of("firstBatch", indices, "id", 0L, "ns", cmd.getDb() + "." + cmd.getColl()), "ok",
                                         1.0, "ns", cmd.getDb() + "." + cmd.getColl(), "id", 1)));
        return ret;
    }

    /**
     * Converts a collection's internal index descriptors (field-&gt;direction entries plus the
     * reserved {@code $options} map) into the MongoDB wire shape that {@code listIndexes}
     * returns and {@code createIndexes} accepts ({@code v}, {@code key}, {@code name},
     * {@code unique}, {@code sparse}, {@code expireAfterSeconds}, {@code partialFilterExpression},
     * {@code background}, {@code hidden} and every other option the index has, for a text index also
     * what MongoDB fills in). Extracted from the {@link ListIndexesCommand} handler so the dump path (#340)
     * writes EXACTLY the shape the wire round trip already proved lossless (PoppyDB index
     * replication, #258) - the two must never drift apart.
     *
     * @param idx the raw descriptor list from {@code indicesByDbCollection}, may be null
     * @return freshly built wire-shape maps, never null
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private ArrayList<Map<String, Object>> describeIndexes(List<Map<String, Object>> idx) {
        var indices = new ArrayList<Map<String, Object>>();
        if (idx != null)
            for (var i : idx) {
                Map<String, Object> index = new LinkedHashMap<>();
                index.put("v", 2.0);

                for (var e : i.entrySet()) {
                    // not every field with a $: a wildcard index has the key $**
                    if (e.getKey().equals("$options")) {
                        continue;
                    }

                    index.putIfAbsent("key", Doc.of());
                    ((Doc) index.get("key")).add(e.getKey(), e.getValue());
                }

                Map opt = (Map) i.get("$options");

                if (opt != null && opt.get("name") != null) {
                    index.put("name", opt.get("name"));
                } else {
                    index.put("name", "unknown");
                }

                if (opt != null && opt.get("unique") != null) {
                    index.put("unique", opt.get("unique"));
                }

                if (opt != null && opt.get("sparse") != null) {
                    index.put("sparse", opt.get("sparse"));
                }

                if (opt != null && opt.get("expireAfterSeconds") != null) {
                    index.put("expireAfterSeconds", opt.get("expireAfterSeconds"));
                }

                // partialFilterExpression used to be swallowed here, breaking every
                // listIndexes/createIndexes round trip (PoppyDB index replication, #258)
                if (opt != null && opt.get("partialFilterExpression") != null) {
                    index.put("partialFilterExpression", opt.get("partialFilterExpression"));
                }

                // same for collation: without it the index check reports every index with a
                // locale as missing, and PoppyDB secondaries recreate it without collation
                if (opt != null && opt.get("collation") != null) {
                    index.put("collation", opt.get("collation"));
                }

                if (opt != null && opt.get("bachground") != null) {
                    index.put("background", opt.get("background"));
                }

                if (opt != null && opt.get("background") != null) {
                    index.put("background", opt.get("background"));
                }

                if (opt != null && opt.get("hidden") != null) {
                    index.put("hidden", opt.get("hidden"));
                }

                // every other option the index has: without it a secondary and a restore build a different index. A false one is left out.
                Map<String, Object> options = IndexRules.withTextDefaults((Doc) index.get("key"), (Map<String, Object>) opt);

                if (options != null) {
                    for (var e : options.entrySet()) {
                        if (IndexRules.isListedAsGiven(e.getKey()) && e.getValue() != null && !Boolean.FALSE.equals(e.getValue())) {
                            index.putIfAbsent(e.getKey(), e.getValue());
                        }
                    }
                }

                indices.add(index);
            }
        return indices;
    }

    public int runCommand(ListDatabasesCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        Map<String, Object> data = new HashMap<>();
        List<Map<String, Object>> dbList = new ArrayList<>();
        data.put("databases", dbList);
        int sum = 0;

        for (String k : existingDatabaseNames()) {
            Map<String, List<Map<String, Object>>> dbMap = existingDB(k);
            int size = dbMap == null ? 0 : dbMap.size();
            sum += size;
            Map<String, Object> db = Doc.of("name", k, "sizeOnDisk", 0, "entries", size, "empty",
                                            size == 0);
            dbList.add(db);
        }
        data.put("ok", 1.0);
        data.put("totalSize", 0);
        data.put("totalSizeMb", 0);
        data.put("totalEntries", sum);
        // log.info("Storing listDb Result for id: " + ret);
        addResult(ret, prepareResult(data));
        return ret;
    }

    public int runCommand(ListCollectionsCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        var m = prepareResult();
        var cursorData = new ArrayList<Map<String, Object>>();
        Map<String, List<Map<String, Object>>> collectionsOfDb = existingDB(cmd.getDb());

        boolean nameOnly = Boolean.TRUE.equals(cmd.getNameOnly());

        List<String> collectionKeys = collectionsOfDb == null ? List.of()
                : new ArrayList<>(collectionsOfDb.keySet());
        for (String coll : collectionKeys) {
            // Build options map - include capped status if applicable
            Doc options = new Doc();
            if (cappedCollections.containsKey(cmd.getDb()) && cappedCollections.get(cmd.getDb()).containsKey(coll)) {
                options.put("capped", true);
                Map<String, Integer> cappedInfo = cappedCollections.get(cmd.getDb()).get(coll);
                if (cappedInfo.containsKey("size")) {
                    options.put("size", cappedInfo.get("size"));
                }
                if (cappedInfo.containsKey("max")) {
                    options.put("max", cappedInfo.get("max"));
                }
            }
            CollectionValidator rule = validator(cmd.getDb(), coll);

            if (rule != null) {
                options.putAll(rule.options());
            }

            Doc description = Doc.of("name", coll, "type", "collection");

            if (!nameOnly) {
                description.add("options", options)
                           .add("info", Doc.of("readOnly", false, "UUID", UUID.randomUUID()))
                           .add("idIndex", Doc.of("v", 2, "key", Doc.of("_id", 1), "name", "_id_"));
            }

            // the filter is a query on what is returned (#686)
            if (QueryHelper.matchesQuery(cmd.getFilter(), description, null)) {
                cursorData.add(description);
            }
        }
        addCursor(cmd.getDb(), "$cmd.listCollections", m, cursorData);
        addResult(ret, m);
        return ret;
    }

    public int runCommand(KillCursorsCommand cmd) {
        // log.error("Should not happen: " + cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        // log.info("Killing cursors");
        int ret = commandNumber.incrementAndGet();

        for (Long id : cmd.getCursors()) {
            endTailCursor(id);
        }

        addResult(ret, prepareResult());
        return ret;
    }

    public int runCommand(InsertMongoCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        boolean ordered = cmd.getOrdered() == null || cmd.getOrdered();
        requireEncodableCommand(cmd.getDocuments());
        List<Map<String, Object>> writeErrors;

        try (var bypass = bypassDocumentValidation(Boolean.TRUE.equals(cmd.getBypassDocumentValidation()))) {
            writeErrors = insert(cmd.getDb(), cmd.getColl(), cmd.getDocuments(), cmd.getWriteConcern(), ordered);
        }

        var m = prepareResult();
        m.put("n", insertedCountFromWriteErrors(cmd.getDocuments().size(), ordered, writeErrors));
        if (writeErrors.size() != 0) {
            m.put("writeErrors", writeErrors);
        }
        // ensure write result is always queued and mapped to this command id
        addResult(ret, m);
        return ret;
    }

    /** as mongod, also for the server, which keeps its tailable cursors itself */
    private static void refuseTailableSingleBatch(FindCommand cmd) throws MorphiumDriverException {
        if (Boolean.TRUE.equals(cmd.isTailable()) && Boolean.TRUE.equals(cmd.isSingleBatch())) {
            MorphiumDriverException ex = new MorphiumDriverException("cannot use tailable option with the 'singleBatch' option");
            ex.setMongoCode(2);
            ex.setMongoReason("BadValue");
            throw ex;
        }
    }

    @SuppressWarnings("unchecked")
    public int runCommand(FindCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        refuseTailableSingleBatch(cmd);
        int ret = commandNumber.incrementAndGet();
        // MOR-139: a filter the wire encoder refuses is not a filter that matches nothing
        requireEncodableCommand(cmd.getFilter(), cmd.getSort(), cmd.getProjection());
        List<Map<String, Object>> result = null;

        if (serverMode || cmd.isTailable() == null || !cmd.isTailable()) {
            result = runFindInScope(cmd);
        }

        if (cmd.isTailable() != null && cmd.isTailable()) {
            long cursorId = ret;

            // server mode: whoever serves the getMores owns the cursor (PoppyDB), nothing is kept here
            if (!serverMode) {
                result = openTailCursor(cursorId, cmd);
            }

            Map<String, Object> response = prepareResult();
            addCursor(cmd.getDb(), cmd.getColl(), response, result);
            ((Map) response.get("cursor")).put("id", cursorId);
            addResult(ret, response);
            return ret;
        }

        int requestedBatchSize = cmd.getBatchSize() != null ? cmd.getBatchSize() : 0;

        if (requestedBatchSize <= 0) {
            requestedBatchSize = getDefaultBatchSize() > 0 ? getDefaultBatchSize() : Math.min(result.size(), 101);
        }

        if (cmd.isSingleBatch() != null && cmd.isSingleBatch()) {
            requestedBatchSize = result.size();
        }

        List<Map<String, Object>> firstBatch = new ArrayList<>();
        int consumed = 0;

        if (!result.isEmpty()) {
            consumed = byteCappedCount(result, Math.min(requestedBatchSize, result.size()));
            firstBatch.addAll(result.subList(0, consumed));
        }

        String namespace = cmd.getDb() + "." + cmd.getColl();
        long cursorId = registerCursorBuffer(namespace, result, consumed, requestedBatchSize);

        Map<String, Object> cursorDoc = new HashMap<>();
        cursorDoc.put("firstBatch", firstBatch);
        cursorDoc.put("ns", namespace);
        cursorDoc.put("id", cursorId);

        Map<String, Object> response = prepareResult();
        response.put("cursor", cursorDoc);
        addResult(ret, response);
        return ret;
    }

    private List<Map<String, Object>> runFindInScope(FindCommand cmd) throws MorphiumDriverException {
        List<Map<String, Object>> result;

        try (JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            result = runFind(cmd);
        }

        return result == null ? new ArrayList<>() : result;
    }

    /**
     * Runs the first find of a tailable cursor and subscribes to the inserts that follow it, both under the read lock of the collection: writers
     * assign the sequence of an event under the write lock, so no insert falls between the two. The subscription takes the current sequence as its
     * floor: an event up to it, which the dispatcher may hand over only later, is in the first batch already and is dropped.
     */
    private List<Map<String, Object>> openTailCursor(long cursorId, FindCommand cmd) throws MorphiumDriverException {
        java.util.concurrent.locks.Lock lock = getCollectionLock(cmd.getDb(), cmd.getColl()).readLock();
        lock.lock();

        try {
            List<Map<String, Object>> result = runFindInScope(cmd);
            TailCursor cursor = new TailCursor(cursorId, cmd);
            cursor.subscription = tailSubscription(cmd, cursor);
            tailCursors.put(cursorId, cursor);
            registerSubscription(cursor.subscription, null);
            return result;
        } finally {
            lock.unlock();
        }
    }

    private List<Map<String, Object>> runFind(FindCommand cmd) throws MorphiumDriverException {
        int limit = 0;

        if (cmd.getLimit() != null) {
            limit = cmd.getLimit();
        }

        int skip = normalizeSkip(cmd.getSkip());

        var filter = cmd.getFilter();
        log.debug("InMemoryDriver.runFind: db={}, coll={}", cmd.getDb(), cmd.getColl());

        if (filter == null) {
            filter = Doc.of();
        }

        if (cmd.getHint() != null) {
            checkHint(cmd.getDb(), cmd.getColl(), cmd.getHint(), cmd.getCollation(), filter, false);
        }

        List<Map<String, Object>> result;

        if (isReverseNatural(cmd.getHint()) && (cmd.getSort() == null || cmd.getSort().isEmpty())) {
            // {$natural: -1}: all matches the other way round, then the window
            List<Map<String, Object>> all = new ArrayList<>(find(cmd.getDb(), cmd.getColl(), filter, null, cmd.getProjection(), cmd.getCollation(), 0, 0, false));
            Collections.reverse(all);
            int from = Math.min(skip, all.size());
            int to = limit == 0 ? all.size() : (int) Math.min(all.size(), from + Math.abs((long) limit));
            result = new ArrayList<>(all.subList(from, to));
        } else {
            result = find(cmd.getDb(), cmd.getColl(), filter, cmd.getSort(), cmd.getProjection(), cmd.getCollation(), skip, limit, false);
        }

        log.debug("InMemoryDriver.runFind: returned {} results", result.size());
        return result;
    }

    private int normalizeSkip(Integer skip) {
        if (skip == null || skip <= 0) {
            return 0;
        }
        return skip;
    }

    private int normalizeSkip(int skip) {
        if (skip <= 0) {
            return 0;
        }
        return skip;
    }

    @SuppressWarnings("unchecked")
    private int runCommand(GetMoreMongoCommand cmd) throws MorphiumDriverException {
        // log.error(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ") - should not be used inMem!");
        int ret = commandNumber.incrementAndGet();

        if (tailCursors.containsKey(cmd.getCursorId())) {
            // no answer is stored: readNextMessage takes the documents from the cursor, when there are some
            return ret;
        }

        long cursorId = cmd.getCursorId();
        int requestedBatchSize = cmd.getBatchSize() != null ? cmd.getBatchSize() : 0;
        List<Map<String, Object>> nextBatch = drainNextBatch(cursorId, requestedBatchSize);
        String namespace = namespaceForCursor(cursorId);

        if (namespace == null) {
            namespace = cmd.getDb() + "." + cmd.getColl();
        }

        long nextId = activeQueryCursors.containsKey(cursorId) ? cursorId : 0L;

        Map<String, Object> cursorDoc = new HashMap<>();
        cursorDoc.put("nextBatch", nextBatch);
        cursorDoc.put("ns", namespace);
        cursorDoc.put("id", nextId);

        Map<String, Object> response = prepareResult();
        response.put("cursor", cursorDoc);
        addResult(ret, response);
        return ret;
    }

    private int runCommand(FindAndModifyMongoCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        boolean hasUpdate = cmd.getUpdate() != null || cmd.getPipeline() != null;

        if (cmd.isRemove() && hasUpdate) {
            throw commandError(9, "FailedToParse", "Cannot specify both an 'update' and 'remove'=true");
        }

        if (!cmd.isRemove() && !hasUpdate) {
            throw commandError(9, "FailedToParse", "Either an update or remove=true must be specified");
        }

        requireEncodableCommand(cmd.getQuery(), cmd.getUpdate(), cmd.getPipeline(), cmd.getSort(), cmd.getArrayFilters());
        // the projection is applied after the write, so it is checked before
        PathLimit.checkExpression(cmd.getFields(), PathLimit.OTHER);
        ProjectionSpec fields = ProjectionSpec.find(cmd.getFields(), cmd.getQuery(), cmd.getSort(), cmd.getCollation(), InMemoryDriver::deepCopyValue);

        if (fields != null && fields.isPositional() && cmd.isNewFlag() && !cmd.isRemove()) {
            MorphiumDriverException ex = new MorphiumDriverException("cannot use a positional projection and return the new document");
            ex.setMongoCode(2);
            throw ex;
        }

        try (var bypass = bypassDocumentValidation(cmd.isBypassDocumentValidation());
             JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
        if (cmd.getHint() != null) {
            checkHint(cmd.getDb(), cmd.getColl(), cmd.getHint(), cmd.getCollation(), cmd.getQuery(), !cmd.isRemove() && cmd.isUpsert());
        }

        if (cmd.isRemove()) {
            // MOR-196: the query is matched under the collation of the command
            var deleted = findAndOneAndDelete(cmd.getDb(), cmd.getColl(), cmd.getQuery(), cmd.getSort(), cmd.getCollation());

            if (deleted == null) {
                // mongod answers {value: null, ok: 1} when a remove findAndModify matches nothing (#398)
                addResult(ret, prepareResult(Doc.of("value", null)));
                return ret;
            }

            addResult(ret, prepareResult(Doc.of("value", fields == null ? deleted : projected(fields, deleted), "lastErrorObject", Doc.of("n", 1))));
        } else {
            var res = findAndModifyUpdate(cmd.getDb(), cmd.getColl(), cmd.getQuery(), cmd.getUpdate(), cmd.getPipeline(), cmd.getSort(),
                                          cmd.getCollation(), cmd.isUpsert(), cmd.isNewFlag(), cmd.getArrayFilters(),
                                          cmd.getPipeline() == null ? null : updateVariables(cmd.getLet(), null));
            // like mongod: updatedExisting tells an update of a document from an insert or no match, upserted carries the _id of an insert
            Map<String, Object> lastErrorObject = Doc.of("updatedExisting", res.updatedExisting(), "n", res.updatedExisting() || res.upsertedId() != null ? 1 : 0);

            if (res.upsertedId() != null) {
                lastErrorObject.put("upserted", res.upsertedId());
            }

            addResult(ret, prepareResult(Doc.of("value", fields == null || res.value() == null ? res.value() : projected(fields, res.value()), "lastErrorObject", lastErrorObject)));
        }
        }

        return ret;
    }

    private int runCommand(DropMongoCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        drop(cmd.getDb(), cmd.getColl(), null);
        addResult(ret, prepareResult(Doc.of("ok", 1.0, "msg", "dropped collection " + cmd.getColl())));

        try {
            Thread.sleep(200);
        } catch (InterruptedException e) {
        }

        return ret;
    }

    private int runCommand(DropDatabaseMongoCommand cmd) {
        // dropDatabase mutates the `database` map directly, invisible to a transaction's
        // snapshot. Full tx-awareness for this whole-DB mutation is out of scope - reject
        // it outright while a transaction is active on this thread, before touching any
        // state, so the transaction remains fully usable afterwards (commit/abort still
        // work, matching MongoDB's own ban on DDL inside multi-document transactions).
        if (isTransactionInProgress()) {
            throw notInTransaction("dropDatabase");
        }
        log.info("InMemoryDriver: dropDatabase command for db='{}' (databases before: {})",
                 cmd.getDb(), database.keySet());
        int ret = commandNumber.incrementAndGet();
        drop(cmd.getDb(), null);
        log.info("InMemoryDriver: dropped database '{}' (databases after: {})", cmd.getDb(), database.keySet());
        addResult(ret, prepareResult(Doc.of("ok", 1.0, "msg", "dropped database " + cmd.getDb())));
        return ret;
    }

    /** The name older versions gave the index on _id (#699): dumps, members and callers of that age still use it. */
    private static final String OLD_ID_INDEX_NAME = "_id_1";

    private int runCommand(DropIndexesCommand cmd) throws MorphiumDriverException {
        requireNoTransaction("dropIndexes");
        int ret = commandNumber.incrementAndGet();
        String db = cmd.getDb();
        String coll = cmd.getColl();
        Object index = cmd.getIndex();
        checkDropIndexArgument(index);
        int before;

        // mutation and events under the write lock, so that creating and dropping an index reach a secondary in their order (#607)
        java.util.concurrent.locks.Lock ddlLock = getCollectionLock(db, coll).writeLock();
        ddlLock.lock();

        try {
            if (existingCollection(db, coll) == null) {
                throw commandError(26, "NamespaceNotFound", "ns not found " + db + "." + coll);
            }

            List<Map<String, Object>> indexes = getIndexes(db, coll);
            before = indexes.size();
            // all of them are looked up first: a list that names the _id index drops nothing
            List<Map<String, Object>> toRemove = indexesToDrop(indexes, index);

            if (!toRemove.isEmpty()) {
                indexes.removeAll(toRemove);
                // a full invalidate and lazy rebuild, as createIndex() does
                invalidateIndexStore(db, coll);
                refreshTtlRegistration(db, coll);

                // Replicated like the build (#386): a secondary drops the same indexes in order with the data. One event per index, as mongod has
                // one oplog entry for each, naming the index that was dropped, however it was asked for.
                for (Map<String, Object> idx : toRemove) {
                    log.info("Dropped index {} from {}.{}", indexName(idx), db, coll);
                    notifyIndexDdl(db, coll, "dropIndexes", List.of(indexEventSpec(idx)));
                }
            }
        } finally {
            ddlLock.unlock();
        }

        addResult(ret, prepareResult(Doc.of("ok", 1.0, "nIndexesWas", before)));
        return ret;
    }

    private static MorphiumDriverException commandError(int code, String codeName, String message) {
        MorphiumDriverException e = new MorphiumDriverException(message);
        e.setMongoCode(code);
        e.setMongoReason(codeName);
        return e;
    }

    /** a name, {@code *}, a key or a list of names */
    private static void checkDropIndexArgument(Object index) throws MorphiumDriverException {
        if (index == null) {
            throw commandError(40414, "IDLFailedToParse", "BSON field 'dropIndexes.index' is missing but a required field");
        }

        boolean valid = index instanceof String || index instanceof Map
                        || index instanceof List<?> list && list.stream().allMatch(name -> name instanceof String);

        if (!valid) {
            throw commandError(14, "TypeMismatch", "BSON field 'dropIndexes.index' is the wrong type, expected a name, a list of names or a key document");
        }
    }

    /**
     * The stored indexes a {@code dropIndexes} argument means, as mongod reads it: a name or a key that no index has means none, the index on _id is
     * never dropped.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> indexesToDrop(List<Map<String, Object>> indexes, Object index) throws MorphiumDriverException {
        List<Map<String, Object>> ret = new ArrayList<>();

        if (index instanceof Map<?, ?> key) {
            Map<String, Object> wanted = (Map<String, Object>) key;

            if (isIdKey(wanted) && sameIndexKeys(wanted, Doc.of("_id", 1))) {
                throw commandError(72, "InvalidOptions", "cannot drop _id index");
            }

            // mongod stores other keys for a text index, its fields do not find it
            if (!wanted.containsValue("text")) {
                indexes.stream().filter(idx -> sameIndexKeys(idx, wanted)).forEach(ret::add);
            }

            if (ret.size() > 1) {
                throw commandError(181, "AmbiguousIndexKeyPattern", ret.size() + " indexes found for the key, identify by name instead: "
                                   + ret.stream().map(InMemoryDriver::indexName).toList());
            }

            return ret;
        }

        List<?> names = index instanceof List<?> list ? list : List.of(index);

        if (names.contains(CollectionIndexStore.ID_INDEX_NAME) || names.contains(OLD_ID_INDEX_NAME)) {
            throw commandError(72, "InvalidOptions", "cannot drop _id index");
        }

        boolean all = names.contains("*");

        for (Map<String, Object> idx : indexes) {
            String name = indexName(idx);

            if (all ? !CollectionIndexStore.ID_INDEX_NAME.equals(name) : names.contains(name)) {
                ret.add(idx);
            }
        }

        return ret;
    }

    @SuppressWarnings("unchecked")
    private static String indexName(Map<String, Object> stored) {
        Map<String, Object> options = (Map<String, Object>) stored.get("$options");
        return (String) (options != null && options.get("name") != null ? options.get("name") : stored.get("name"));
    }

    private int runCommand(DistinctMongoCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        try (JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
        requireEncodableCommand(cmd.getQuery());

        if (cmd.getHint() != null) {
            checkHint(cmd.getDb(), cmd.getColl(), cmd.getHint(), cmd.getCollation(), cmd.getQuery(), false);
        }

        var distinctResult = distinct(cmd.getDb(), cmd.getColl(), cmd.getKey(), cmd.getQuery(), cmd.getCollation());
        var m = prepareResult();
        m.put("values", distinctResult);
        addResult(ret, m);
        }
        return ret;
    }

    @SuppressWarnings("unchecked")
    private int runCommand(DeleteMongoCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        try (JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {

        // MOR-139: the wire driver encodes the whole command before it sends it, so one statement that cannot be encoded means that no statement is executed
        if (cmd.getDeletes() != null) {
            for (var del : cmd.getDeletes()) {
                requireEncodableCommand(del.get("q"));
            }
        }

        // del.addDelete(Doc.of("q", new HashMap<>(), "limit", 0));
        int totalDeleted = 0;
        List<Map<String, Object>> writeErrors = new ArrayList<>();
        int index = 0;

        for (var del : cmd.getDeletes()) {
            boolean multi = true;
            if (del.get("limit") != null) {
                multi = ((int) del.get("limit")) == 0;
            }
            Map<String, Object> collation = null;
            if (del.get("collation") instanceof Map) {
                collation = (Map<String, Object>) del.get("collation");
            }
            Map<String, Object> deleteStats = null;

            try {
                CollationRules.check(del.get("collation"));
                FilterSyntax.check((Map<?, ?>) del.get("q"));

                if (del.containsKey("hint")) {
                    checkHint(cmd.getDb(), cmd.getColl(), del.get("hint"), null, del.get("q"), false);
                }
            } catch (MorphiumDriverException e) {
                writeErrors.add(Doc.of("index", index, "code", e.getMongoCode(), "errmsg", String.valueOf(e.getMessage())));

                if (cmd.isOrdered() == null || cmd.isOrdered()) {
                    break;
                }

                index++;
                continue;
            }

            try {
                deleteStats = delete (cmd.getDb(), cmd.getColl(), (Map) del.get("q"), null, multi,
                                      collation, null);
            } catch (IllegalArgumentException e) {
                // a statement that mongod refuses at parse time (an unknown operator, ...) is reported in the reply as BadValue, and an ordered delete stops there
                writeErrors.add(Doc.of("index", index, "code", 2, "errmsg", String.valueOf(e.getMessage())));
                if (cmd.isOrdered() == null || cmd.isOrdered()) {
                    break;
                }
            } catch (MorphiumDriverException e) {
                if (e.getMongoCode() instanceof Number n && (n.intValue() == 139 || PathLimit.isPathError(n))) {
                    writeErrors.add(Doc.of("index", index, "code", n, "errmsg", String.valueOf(e.getMessage())));
                    if (cmd.isOrdered() == null || cmd.isOrdered()) {
                        break;
                    }
                } else {
                    throw e;
                }
            }
            if (deleteStats != null && deleteStats.get("n") instanceof Number n) {
                totalDeleted += n.intValue();
            }

            index++;
        }

        Map<String, Object> result = prepareResult();
        result.put("ok", 1.0);
        result.put("n", totalDeleted);

        if (!writeErrors.isEmpty()) {
            result.put("writeErrors", writeErrors);
        }

        addResult(ret, result);
        return ret;
        }
    }

    /**
     * Rough per-entry cost of an in-memory index entry (tree node, IndexKey, boxed key value).
     * Index structures are heap object graphs - an exact number would need a deep object walk;
     * this keeps the estimate proportional to the real cost, which is what dashboards need.
     */
    static final long INDEX_ENTRY_ESTIMATE_BYTES = 64;

    /**
     * Real BSON size of every document in db.coll - mongod's dataSize definition. Encodes each
     * document under the collection's read lock: O(data), acceptable for diagnostic commands.
     * Package-private: also used by the $collStats aggregation stage.
     */
    long collectionDataSize(String db, String coll) {
        List<Map<String, Object>> data = existingCollection(db, coll);

        if (data == null) {
            return 0;
        }

        var lock = getCollectionLock(db, coll);
        lock.readLock().lock();

        try {
            long sum = 0;

            for (Map<String, Object> doc : data) {
                try {
                    sum += BsonEncoder.encodeDocument(doc).length;
                } catch (Exception e) {
                    // a value the BSON encoder cannot handle must not break a stats command
                }
            }

            return sum;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Estimated index memory for all indexes of db.coll: one entry per document per index at
     * the rough per-entry cost. Package-private: also used by the $collStats aggregation stage.
     */
    long estimatedIndexSize(String db, String coll, long docCount) {
        return (long) indexesForRead(db, coll).size() * docCount * INDEX_ENTRY_ESTIMATE_BYTES;
    }

    private int runCommand(DbStatsCommand cmd) {
        // #247 scoped this to the requested database; the byte-size fields used to be 0.
        // dataSize now is the real BSON size of every document (computed on demand - a
        // diagnostic command may cost O(data)), storageSize equals dataSize (no padding or
        // compression in memory), indexSize is an estimate (see estimatedIndexSize), and
        // fsUsedSize/fsTotalSize report the JVM heap - the "filesystem" an in-memory
        // database actually lives on. Index counts come from getIndexes, which includes
        // the implicit _id index like mongod does.
        int ret = commandNumber.incrementAndGet();
        String db = cmd.getDb();
        Map<String, List<Map<String, Object>>> dbMap = existingDB(db);

        long collections = 0;
        long objects = 0;
        long dataSize = 0;
        long indexes = 0;
        long indexSize = 0;

        if (dbMap != null) {
            collections = dbMap.size();

            for (String collName : new ArrayList<>(dbMap.keySet())) {
                List<Map<String, Object>> coll = dbMap.get(collName);

                if (coll == null) {
                    continue;
                }

                long cnt = coll.size();
                objects += cnt;
                dataSize += collectionDataSize(db, collName);
                indexes += indexesForRead(db, collName).size();
                indexSize += estimatedIndexSize(db, collName, cnt);
            }
        }

        var m = prepareResult();
        m.put("db", db);
        m.put("collections", collections);
        m.put("objects", objects);
        m.put("avgObjSize", objects > 0 ? (double) dataSize / objects : 0.0);
        m.put("dataSize", dataSize);
        m.put("storageSize", dataSize);
        m.put("indexes", indexes);
        m.put("indexSize", indexSize);
        m.put("totalSize", dataSize + indexSize);
        Runtime rt = Runtime.getRuntime();
        m.put("fsUsedSize", rt.totalMemory() - rt.freeMemory());
        m.put("fsTotalSize", rt.maxMemory());
        m.put("scaleFactor", 1);
        addResult(ret, m);
        return ret;
    }

    private int runCommand(CurrentOpCommand cmd) {
        int ret = commandNumber.incrementAndGet();
        // mongod answers {inprog:[...], ok:1} - an idle server is NOT a command failure. The
        // in-memory driver executes commands synchronously on the caller's thread, so there is
        // never a sampled in-flight operation to report: an empty inprog is the honest answer.
        // The former {ok:0.0, errmsg:...} made monitoring tooling read "idle" as "failing" (#257).
        var m = prepareResult();
        m.put("inprog", new ArrayList<>());
        addResult(ret, m);
        return ret;
    }

    private static void checkIndexPaths(Map<String, Object> key, Map<String, Object> options) {
        for (String field : key.keySet()) {
            PathLimit.check(field, PathLimit.KEY);
        }

        if (options != null && options.get("partialFilterExpression") instanceof Map<?, ?> filter) {
            PathLimit.checkFilter(filter);
        }
    }

    @SuppressWarnings("unchecked")
    private int runCommand(CreateIndexesCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();

        List<IndexRequest> requests = new ArrayList<>();

        checkIndexSpecifications(cmd.getIndexes());

        for (var idx : cmd.getIndexes()) {
            requests.add(new IndexRequest((Map<String, Object>) idx.get("key"), idx));
        }

        createIndexes(cmd.getDb(), cmd.getColl(), requests);

        addResult(ret, prepareResult());
        return ret;
    }

    private int runCommand(CreateCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        CollationRules.check(cmd.getCollation());
        Map<String, Object> ruleOptions = CollectionValidator.optionsOf(cmd.getValidator(), cmd.getValidationLevel(), cmd.getValidationAction(), cmd.getCollation(), null);
        CollectionValidator rule;

        try {
            rule = CollectionValidator.createStrict(ruleOptions);
        } catch (MorphiumDriverException e) {
            return errorResult((Integer) e.getMongoCode(), String.valueOf(e.getMongoReason()), e.getMessage());
        }

        if (rule != null) {
            if ("admin".equals(cmd.getDb()) || "local".equals(cmd.getDb()) || "config".equals(cmd.getDb())) {
                return errorResult(72, "InvalidOptions", "Document validators are not allowed on collections of the " + cmd.getDb() + " database");
            }

            if (cmd.getColl().startsWith("system.")) {
                return errorResult(73, "InvalidNamespace", "Document validators are not allowed on system collections");
            }
        }

        if (cmd.getTimeseries() != null) {
            // Interim for #262: refusing loudly beats warning and creating a PLAIN collection
            // that pretends to be a time-series one (no timeField enforcement, no retention,
            // listCollections reporting the wrong type). Surfaces as a command error over the
            // wire (PoppyDB) and as a MorphiumDriverException for embedded users.
            return errorResult(115, "CommandNotSupported",
                               "time-series collections are not supported by the in-memory driver (see issue #262)");
        }

        if (cmd.getViewOn() != null || cmd.getPipeline() != null) {
            return errorResult(115, "CommandNotSupported", "views are not supported by InMemoryDriver/PoppyDB");
        }

        if (cmd.getExpireAfterSeconds() != null) {
            return errorResult(72, "InvalidOptions", "'expireAfterSeconds' is only supported on time-series collections");
        }

        if (cmd.getCollation() != null && !"simple".equals(cmd.getCollation().get("locale"))) {
            log.warn("The collation of {}.{} is not the default of its queries and indexes here, only its validator uses it", cmd.getDb(), cmd.getColl());
        }

        boolean capped = cmd.getCapped() != null && cmd.getCapped();

        if (capped || rule != null || isCapped(cmd.getDb(), cmd.getColl()) || hasValidator(cmd.getDb(), cmd.getColl())) {
            return createWithOptions(ret, cmd, capped, rule);
        }

        // concurrent like in getDB(), and one atomic step: a plain put could replace the list that
        // another thread has just created and written to
        InMemTransactionContext ctx = currentTransaction.get();

        if (ctx != null) {
            // exists from the commit on
            getDB(cmd.getDb()).putIfAbsent(cmd.getColl(), new ArrayList<>());
            ctx.createdCollections().add(new InMemTransactionContext.Namespace(cmd.getDb(), cmd.getColl()));
        } else if (database.computeIfAbsent(cmd.getDb(), k -> new ConcurrentHashMap<>())
                .putIfAbsent(cmd.getColl(), new ArrayList<>()) != null) {
            log.warn("Collection already exists...");
        }

        var m = prepareResult();
        addCursor(cmd.getDb(), cmd.getColl(), m, Arrays.asList(Doc.of()));
        addResult(ret, m);
        return ret;
    }

    /** create with a cap or a validation rule, or of a collection that has one already: codes as mongod (#659, #630) */
    private int createWithOptions(int ret, CreateCommand cmd, boolean capped, CollectionValidator rule) {
        Map<String, Integer> requested = new LinkedHashMap<>();

        if (capped) {
            requireNoTransaction("create of a capped collection");

            if (cmd.getSize() == null) {
                return errorResult(72, "InvalidOptions", "the 'size' field is required when 'capped' is true");
            }

            if (cmd.getSize() < 1) {
                return errorResult(2, "BadValue", "BSON field 'size' value must be >= 1, actual value '" + cmd.getSize() + "'");
            }

            requested.put("size", cmd.getSize());

            if (cmd.getMax() != null) {
                requested.put("max", cmd.getMax() > 0 ? cmd.getMax() : Integer.MAX_VALUE);
            }
        }

        if (rule != null) {
            requireNoTransaction("create of a collection with a validator");
        }

        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(cmd.getDb(), cmd.getColl());
        lock.writeLock().lock();

        try {
            Map<String, Integer> cap = isCapped(cmd.getDb(), cmd.getColl()) ? cappedCollections.get(cmd.getDb()).get(cmd.getColl()) : null;
            CollectionValidator present = validator(cmd.getDb(), cmd.getColl());
            boolean same = Objects.equals(cap, capped ? requested : null)
                           && (present == null ? rule == null : rule != null && present.sameAs(rule.options()));
            boolean exists = cap != null || present != null;

            if (exists ? !same : hasContent(cmd.getDb(), cmd.getColl())) {
                return errorResult(48, "NamespaceExists", "namespace '" + cmd.getDb() + "." + cmd.getColl() + "' already exists, but with different options");
            }

            if (!exists) {
                database.computeIfAbsent(cmd.getDb(), k -> new ConcurrentHashMap<>()).putIfAbsent(cmd.getColl(), new ArrayList<>());
                Map<String, Object> description = new LinkedHashMap<>();

                if (capped) {
                    cappedCollections.computeIfAbsent(cmd.getDb(), k -> new ConcurrentHashMap<>()).put(cmd.getColl(), requested);
                    description.put("capped", true);
                    description.putAll(requested);
                }

                if (rule != null) {
                    validators.computeIfAbsent(cmd.getDb(), k -> new ConcurrentHashMap<>()).put(cmd.getColl(), rule);
                    description.putAll(rule.options());
                }

                description.put("idIndex", Doc.of("v", 2, "key", Doc.of("_id", 1), "name", "_id_"));
                notifyWatchers(cmd.getDb(), cmd.getColl(), "create", description);
            }
        } finally {
            lock.writeLock().unlock();
        }

        var m = prepareResult();
        addCursor(cmd.getDb(), cmd.getColl(), m, Arrays.asList(Doc.of()));
        addResult(ret, m);
        return ret;
    }

    /**
     * Gives a collection the capped options and the validation rule that another node or a dump reports, or takes them away. The collection is created if it is not
     * there, no document is evicted or checked and no event is emitted. A rule that cannot be compiled here is kept and refuses writes (#630).
     *
     * @param options {@code {capped: true, size: n, max: n, validator: ..., validationLevel: ..., validationAction: ...}} as listCollections reports it;
     *                what is not there is taken away
     */
    public void applyCollectionOptions(String db, String collection, Map<String, Object> options) throws MorphiumDriverException {
        Map<String, Object> source = options == null ? Map.of() : options;
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.writeLock().lock();

        try {
            List<Map<String, Object>> docs = getCollection(db, collection);
            applyRule(db, collection, CollectionValidator.optionsOf(source.get("validator"), source.get("validationLevel"),
                      source.get("validationAction"), source.get("collation"), source.get("prepareConstraintValidationLevel")));
            Map<String, Integer> capped = null;

            if (Boolean.TRUE.equals(source.get("capped"))) {
                capped = new LinkedHashMap<>();

                for (String key : new String[] {"size", "max"}) {
                    if (source.get(key) instanceof Number n) {
                        capped.put(key, (int) Math.min(n.longValue(), Integer.MAX_VALUE));
                    }
                }
            }

            if (Objects.equals(capped, cappedCollections.getOrDefault(db, Map.of()).get(collection))) {
                return; // the periodic sync calls this again and again
            }

            cappedDrop(db, collection);

            if (capped == null) {
                cappedCollections.get(db).remove(collection);
                return;
            }

            cappedCollections.computeIfAbsent(db, k -> new ConcurrentHashMap<>()).put(collection, capped);
            docs.forEach(doc -> cappedOnInsert(db, collection, doc));
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void applyRule(String db, String collection, Map<String, Object> options) {
        CollectionValidator present = validator(db, collection);

        if (options.isEmpty()) {
            removeValidator(db, collection);
            return;
        }

        if (present != null && present.sameAs(options)) {
            return;
        }

        CollectionValidator rule = CollectionValidator.createOrBroken(options);

        if (rule.broken() != null) {
            log.error("The validator of {}.{} cannot be enforced on this node, writes to it are refused: {}", db, collection, rule.broken());
        }

        validators.computeIfAbsent(db, k -> new ConcurrentHashMap<>()).put(collection, rule);
    }

    private int runCommand(CountMongoCommand cmd) throws MorphiumDriverException {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        int ret = commandNumber.incrementAndGet();
        try (JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
        requireEncodableCommand(cmd.getQuery());
        if (cmd.getSkip() != null) {
            checkCountSkip(cmd.getSkip());
        }
        var m = prepareResult();
        if (cmd.getHint() != null) {
            checkHint(cmd.getDb(), cmd.getColl(), cmd.getHint(), cmd.getCollation(), cmd.getQuery(), false);
        }

        int cnt;

        if (!collectionExistsRaw(cmd.getDb(), cmd.getColl()) && FilterSyntax.containsText(cmd.getQuery())) {
            // mongod counts 0 here, it asks for the text index only where there is a collection
            FilterSyntax.check(cmd.getQuery());
            cnt = 0;
        } else {
            // #355: a count asks for the size, never for a document: the matches stay the stored ones (internal = no copy), under the read lock
            java.util.concurrent.locks.ReadWriteLock countLock = getCollectionLock(cmd.getDb(), cmd.getColl());
            countLock.readLock().lock();

            try {
                cnt = find(cmd.getDb(), cmd.getColl(), cmd.getQuery(), null, null, cmd.getCollation(), 0, 0, true).size();
            } finally {
                countLock.readLock().unlock();
            }
        }

        cnt = applySkipAndLimit(cnt, cmd.getSkip(), cmd.getLimit());
        m.put("n", cnt);
        m.put("count", cnt);
        addResult(ret, m);
        }
        return ret;
    }


    private static void checkCountSkip(long skip) throws MorphiumDriverException {
        if (skip < 0) {
            throw commandError(2, "BadValue", "BSON field 'skip' value must be >= 0, actual value '" + skip + "'");
        }
    }

    /** the {@code count} of a count command with {@code skip} and {@code limit}; a negative limit is its absolute value, 0 is none */
    private static int applySkipAndLimit(int matches, Number skip, Number limit) {
        long count = Math.max(0, matches - (skip == null ? 0 : skip.longValue()));
        long max = limit == null ? 0 : Math.abs(limit.longValue());
        return (int) (max == 0 ? count : Math.min(count, max));
    }

    /** the count of a count command as it arrives on the wire (PoppyDB): the number of matches with the {@code skip} and {@code limit} of the command */
    public static int countOf(long matches, Map<String, Object> command) throws MorphiumDriverException {
        Object skip = command.get("skip");
        Object limit = command.get("limit");

        if (skip != null && !(skip instanceof Number)) {
            throw commandError(14, "TypeMismatch", "BSON field 'count.skip' is the wrong type '" + bsonTypeName(skip)
                               + "', expected types '[int, long, decimal, double]'");
        }

        if (limit != null && !(limit instanceof Number)) {
            throw commandError(2, "BadValue", "limit value is not a valid number");
        }

        if (skip != null) {
            checkCountSkip(((Number) skip).longValue());
        }

        return applySkipAndLimit((int) matches, (Number) skip, (Number) limit);
    }

    /**
     * Orders two values the way mongod does: by the BSON type first (MOR-151: a number before a string before a
     * sub-document ...), and numbers BY VALUE ACROSS TYPES: mongod has a single numeric class, so 1, 1L and 1.0 order
     * by magnitude, not by Java representation. The order itself lives in {@link BsonOrder}, for every part of the
     * InMemoryDriver that compares.
     *
     * <p>A raw {@code Comparable.compareTo()} cannot do that - {@code Long.compareTo(Integer)}, or a String against
     * an Integer, throws {@link ClassCastException}, which fails the whole query rather than merely ordering it
     * oddly. Mixed types arise without anyone writing them deliberately: a dumped and restored document can come back
     * with a different numeric type than one written live (that is how it surfaced - on the ACC message bus on
     * 2026-08-18, killing the client connection that ran the query), and a field that 6.x wrote as a sub-document
     * stands next to the number 7.x writes.
     *
     * <p>Numbers are compared exactly ({@link QueryHelper#compareNumbers}), never via {@code doubleValue()}: past
     * 2^53 a double comparison reports two distinct values as equal, which breaks the comparator contract, and this
     * comparator feeds a PriorityQueue, so a "tie" that is not a tie can drop the wrong document from a top-N result.
     */
    static int compareSortValues(Object v1, Object v2) {
        return BsonOrder.compare(v1, v2);
    }

    /**
     * The sum of two numbers with the result type of mongod: int and int stay an int and widen to a long on overflow, a long that overflows becomes a double, anything with a
     * double is a double (a float stays a float if the other side is no double: the InMemoryDriver keeps what was stored). MOR-055.
     */
    static Number addNumbers(Number a, Number b) {
        if (a instanceof Double || b instanceof Double) {
            return a.doubleValue() + b.doubleValue();
        }

        if (a instanceof Float || b instanceof Float) {
            return a.floatValue() + b.floatValue();
        }

        if (isIntegralNumber(a) && isIntegralNumber(b)) {
            boolean bothInt = a instanceof Integer && b instanceof Integer;

            try {
                long sum = Math.addExact(a.longValue(), b.longValue());

                if (bothInt && sum >= Integer.MIN_VALUE && sum <= Integer.MAX_VALUE) {
                    return (int) sum;
                }

                return sum;
            } catch (ArithmeticException e) {
                return a.doubleValue() + b.doubleValue();
            }
        }

        return a.doubleValue() + b.doubleValue();
    }

    /** as {@link #addNumbers(Number, Number)} for {@code $mul}. */
    static Number multiplyNumbers(Number a, Number b) {
        if (a instanceof Double || b instanceof Double) {
            return a.doubleValue() * b.doubleValue();
        }

        if (a instanceof Float || b instanceof Float) {
            return a.floatValue() * b.floatValue();
        }

        if (isIntegralNumber(a) && isIntegralNumber(b)) {
            boolean bothInt = a instanceof Integer && b instanceof Integer;

            try {
                long product = Math.multiplyExact(a.longValue(), b.longValue());

                if (bothInt && product >= Integer.MIN_VALUE && product <= Integer.MAX_VALUE) {
                    return (int) product;
                }

                return product;
            } catch (ArithmeticException e) {
                return a.doubleValue() * b.doubleValue();
            }
        }

        return a.doubleValue() * b.doubleValue();
    }

    /** the zero a {@code $mul} creates for a missing field: of the type of the factor */
    private static Number zeroOfTypeOf(Object factor) {
        if (factor instanceof Double) {
            return 0.0d;
        }

        if (factor instanceof Float) {
            return 0.0f;
        }

        if (factor instanceof Long) {
            return 0L;
        }

        return 0;
    }

    /**
     * Compares two values the way mongod does for {@code $min} and {@code $max}: first by the BSON type order, numbers by value across number types, documents field by field
     * in order, arrays element by element. MOR-055; the order is the one of {@link BsonOrder}.
     */
    static int compareBson(Object a, Object b) {
        return BsonOrder.compare(a, b);
    }

    /** the keys of the values under a collation (GH-709): two values the collation holds for equal have one key */
    static Set<Object> collationKeys(Collection<?> values, StringCollator coll) {
        Set<Object> keys = new HashSet<>();

        for (Object value : values) {
            keys.add(QueryHelper.collationKey(value, coll));
        }

        return keys;
    }

    /** BSON equality for {@code $addToSet}: numbers by value across number types, documents with the same fields in the same order, arrays element by element */
    @SuppressWarnings({"unchecked", "rawtypes"})
    static boolean bsonEquals(Object a, Object b) {
        if (a == b) {
            return true;
        }

        if (a == null || b == null) {
            return false;
        }

        if (a instanceof Number && b instanceof Number) {
            return compareSortValues(a, b) == 0;
        }

        byte[] x = BinaryData.genericBytesOf(a);
        byte[] y = BinaryData.genericBytesOf(b);

        if (x != null && y != null) {
            // MOR-137: a binary is its content
            return Arrays.equals(x, y);
        }

        if (a instanceof Map && b instanceof Map) {
            Map ma = (Map) a;
            Map mb = (Map) b;

            if (ma.size() != mb.size()) {
                return false;
            }

            Iterator<Map.Entry> ia = ma.entrySet().iterator();
            Iterator<Map.Entry> ib = mb.entrySet().iterator();

            while (ia.hasNext()) {
                Map.Entry ea = ia.next();
                Map.Entry eb = ib.next();

                if (!Objects.equals(ea.getKey(), eb.getKey()) || !bsonEquals(ea.getValue(), eb.getValue())) {
                    return false;
                }
            }

            return true;
        }

        if (a instanceof List && b instanceof List) {
            List la = (List) a;
            List lb = (List) b;

            if (la.size() != lb.size()) {
                return false;
            }

            for (int i = 0; i < la.size(); i++) {
                if (!bsonEquals(la.get(i), lb.get(i))) {
                    return false;
                }
            }

            return true;
        }

        return a.equals(b);
    }

    private static boolean isIntegralNumber(Number n) {
        return n instanceof Byte || n instanceof Short || n instanceof Integer || n instanceof Long
                || n instanceof java.util.concurrent.atomic.AtomicInteger
                || n instanceof java.util.concurrent.atomic.AtomicLong;
    }

    private int runCommand(CollStatsCommand cmd) {
        // Real values now (this used to report jol's *shallow* sizeOf - the ArrayList header,
        // not the data): size is the BSON size of all documents, storageSize equals it (no
        // padding/compression in memory), index sizes are estimates (INDEX_ENTRY_ESTIMATE_BYTES
        // per entry). A missing db/collection answers zeros instead of NPEing - callers probe
        // stats on collections that may not exist yet.
        int ret = commandNumber.incrementAndGet();
        String db = cmd.getDb();
        String coll = cmd.getColl();
        List<Map<String, Object>> data = existingCollection(db, coll);
        long count = data == null ? 0 : data.size();
        long size = data == null ? 0 : collectionDataSize(db, coll);

        var m = prepareResult();
        m.put("ns", db + "." + coll);
        m.put("size", size);
        m.put("count", count);
        m.put("avgObjSize", count > 0 ? (double) size / count : 0.0);
        m.put("numOrphanDocs", 0);
        m.put("storageSize", size);
        var indexDetails = Doc.of();
        var indexSizes = Doc.of();
        long totalIndexSize = 0;
        int nindexes = 0;

        if (data != null) {
            List<Map<String, Object>> indexes = indexesForRead(db, coll);
            nindexes = indexes.size();
            long perIndex = count * INDEX_ENTRY_ESTIMATE_BYTES;

            for (var idx : indexes) {
                String idxName = (String) ((Map) idx.get("$options")).get("name");
                indexDetails.put(idxName, idx);
                indexSizes.put(idxName, perIndex);
                totalIndexSize += perIndex;
            }
        }

        m.put("nindexes", nindexes);
        m.put("indexDetails", indexDetails);
        m.put("indexSizes", indexSizes);
        m.put("totalIndexSize", totalIndexSize);
        m.put("totalSize", size + totalIndexSize);
        addResult(ret, m);
        return ret;
    }

    private int runCommand(ClearCollectionCommand cmd) {
        // log.info(cmd.getCommandName() + " - incoming (" +
        // cmd.getClass().getSimpleName() + ")");
        // This structurally clears the collection's document list directly, invisible to a
        // transaction's snapshot. Full tx-awareness for this whole-collection mutation is
        // out of scope - reject it outright while a transaction is active on this thread,
        // before touching any state, so the transaction remains fully usable afterwards
        // (commit/abort still work, matching MongoDB's own ban on DDL inside
        // multi-document transactions).
        if (isTransactionInProgress()) {
            throw notInTransaction("clear");
        }
        // Take the collection WRITE lock around the structural clear, like every other mutation
        // path. Storage is a plain ArrayList now (was CopyOnWriteArrayList): an unlocked clear()
        // structurally modifies the live list and would race a concurrent snapshot() copy under
        // only the read lock (read lock does not exclude an unlocked writer), throwing
        // ConcurrentModificationException / ArrayIndexOutOfBoundsException inside the copy.
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(cmd.getDb(), cmd.getColl());
        lock.writeLock().lock();
        try {
            database.get(cmd.getDb()).get(cmd.getColl()).clear();
            // Must still invalidate the persistent index store, or it would keep serving
            // references to documents that were just physically removed - a persistent store never
            // self-heals the way Task 3's rebuild-on-miss cache eventually would have.
            invalidateIndexStore(cmd.getDb(), cmd.getColl());
            // Same reasoning applies to the TTL expiry queue and the capped byte counter: every
            // document they reference/count was just wiped out from under them.
            invalidateTtlQueue(cmd.getDb(), cmd.getColl());
            cappedDrop(cmd.getDb(), cmd.getColl());
        } finally {
            lock.writeLock().unlock();
        }
        int ret = commandNumber.incrementAndGet();
        addResult(ret, prepareResult(Doc.of("ok", 1.0)));
        return ret;
    }

    /** like mongod, an aggregation does not answer with documents deeper than 200 */
    private static void requireReplyableResults(List<Map<String, Object>> results, String namespace) throws MorphiumDriverException {
        for (Map<String, Object> result : results) {
            if (DocumentNesting.deeperThan(result, MAX_AGGREGATION_RESULT_DEPTH)) {
                throw nestingError("Executor error during aggregate command on namespace: " + namespace
                        + " :: caused by :: cannot convert document to BSON because it exceeds the limit of " + MAX_AGGREGATION_RESULT_DEPTH
                        + " levels of nesting");
            }
        }
    }

    private int runCommand(AggregateMongoCommand cmd) {
        // nothing runs, $out and $merge write nothing (#690)
        if (Boolean.TRUE.equals(cmd.getExplain())) {
            ExplainCommand explain = new ExplainCommand(cmd.getConnection()).setDb(cmd.getDb()).setColl(cmd.getColl());
            explain.setVerbosity(ExplainCommand.ExplainVerbosity.queryPlanner);
            explain.setCommand(Doc.of("aggregate", cmd.getColl(), "pipeline", cmd.getPipeline() == null ? List.of() : cmd.getPipeline()));
            return runCommand(explain);
        }

        int ret = commandNumber.incrementAndGet();
        try (JsCommandScope __jsScope = JsCommandScope.open(cmd.getMaxTimeMS() == null ? 0 : cmd.getMaxTimeMS(), serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {

        // Keep compatibility with older tooling probing for atlascli in admin
        if ("admin".equals(cmd.getDb()) && "atlascli".equals(cmd.getColl())) {
            addResult(ret, prepareResult(Doc.of("ok", 0.0, "msg", "not found")));
            return ret;
        }

        try (var bypass = bypassDocumentValidation(Boolean.TRUE.equals(cmd.getBypassDocumentValidation()))) {
            CollationRules.check(cmd.getCollation());

            if (cmd.getHint() != null) {
                FilterSyntax.checkPipeline(cmd.getPipeline());
                checkHint(cmd.getDb(), cmd.getColl(), cmd.getHint(), null, leadingMatchOf(cmd.getPipeline()), false);
            }

            Morphium m = getAggregationMorphium(cmd.getDb());
            @SuppressWarnings({ "rawtypes", "unchecked" })
            InMemAggregator<Map<String, Object>, Map<String, Object>> agg = new InMemAggregator(m, (Class) Map.class, (Class) Map.class);
            agg.setCollectionName(cmd.getColl());
            // #336: the pipeline of the command went through the encoder in sendCommand, or the caller of this method supplies the encoded form (PoppyDB: decoded from the wire)
            agg.pipelineIsInEncodedForm();
            // MOR-196: the collation of the command reaches the leading $match, the later $match stages and $sort
            agg.setWireCollation(cmd.getCollation());

            if (cmd.getPipeline() != null) {
                agg.getPipeline().addAll(cmd.getPipeline());
            }

            long __slowQueryStartNanos = System.nanoTime();
            List<Map<String, Object>> allResults = agg.aggregateMap();
            // before the size of the reply is measured, which recurses over the results
            requireReplyableResults(allResults, cmd.getDb() + "." + cmd.getColl());
            recordAggregateSlowQueryIfNeeded(cmd.getDb(), cmd.getColl(), cmd.getPipeline(),
                    agg.getLastInputStage(), agg.getLastInputDocsExamined(),
                    (System.nanoTime() - __slowQueryStartNanos) / 1_000_000);

            int batchSize = 0;
            if (cmd.getBatchSize() != null && cmd.getBatchSize() > 0) {
                batchSize = cmd.getBatchSize();
            } else if (cmd.getCursor() != null && cmd.getCursor().get("batchSize") instanceof Number n && n.intValue() > 0) {
                batchSize = n.intValue();
            } else if (getDefaultBatchSize() > 0) {
                batchSize = getDefaultBatchSize();
            } else {
                batchSize = Math.min(allResults.size(), 101);
            }

            String namespace = cmd.getDb() + "." + cmd.getColl();
            int consumed = byteCappedCount(allResults, Math.min(batchSize, allResults.size()));
            long cursorId = registerCursorBuffer(namespace, allResults, consumed, batchSize);

            List<Map<String, Object>> firstBatch;
            if (cursorId != 0L) {
                firstBatch = new ArrayList<>(allResults.subList(0, consumed));
            } else {
                firstBatch = allResults;
            }

            Map<String, Object> cursor = Doc.of("firstBatch", firstBatch, "ns", namespace, "id", cursorId);
            addResult(ret, prepareResult(Doc.of("cursor", cursor)));
            return ret;
        } catch (Exception e) {
            // Surface stage/expression failures as a MongoDB-shaped command error (ok:0 +
            // errmsg, plus the real mongo error code when the aggregator identified one, e.g.
            // 40324 unrecognized pipeline stage, 15952 unknown group operator) instead of an
            // empty cursor - callers (including PoppyDB clients over the wire) must be able to
            // tell an aggregate() that failed apart from one that legitimately found no data.
            Throwable cause = e;
            while (cause != null && !(cause instanceof MorphiumDriverException)
                    && (cause instanceof java.lang.reflect.InvocationTargetException || cause.getCause() != null)) {
                cause = cause.getCause();
            }
            Throwable display = cause instanceof MorphiumDriverException ? cause : e;
            Map<String, Object> errDoc = new FailedAggregation();
            errDoc.put("ok", 0.0);
            errDoc.put("errmsg", "aggregate failed: " + display.getMessage());

            if (display instanceof MorphiumDriverException mde && mde.getMongoCode() != null) {
                errDoc.put("code", mde.getMongoCode());

                if (Integer.valueOf(15).equals(mde.getMongoCode())) {
                    errDoc.put("codeName", "Overflow");
                }

                if (mde.getErrInfo() != null) {
                    errDoc.put("codeName", "DocumentValidationFailure");
                    errDoc.put("errInfo", mde.getErrInfo());
                }
            }

            addResult(ret, prepareResult(errDoc));
            return ret;
        }
        }
    }

    private int runCommand(MongoCommand cmd) {
        throw new IllegalArgumentException(
                        "Unhandled command " + cmd.getCommandName() + " class: " + cmd.getClass().getSimpleName());
    }

    private int runCommand(HelloCommand cmd) {
        // log.info("Hello Command incoming");
        int ret = commandNumber.incrementAndGet();
        // { "ok" : 1.0, "$clusterTime" : { "clusterTime" : 7129872915129958401,
        // "signature" : { "hash" : [ 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        // 0, 0, 0], "keyId" : 0 } } , "operationTime" : 7129872915129958401 }
        Map<String, Object> helloResponse = new HashMap<>();
        helloResponse.put("helloOk", true);
        helloResponse.put("isWritablePrimary", true);
        helloResponse.put("ismaster", true); // Critical for driver compatibility
        helloResponse.put("secondary", false);
        // advertise the enforced limit so well-behaved drivers block oversized documents
        // client-side, exactly like against mongod; disabled limit → historical 128MB
        helloResponse.put("maxBsonObjectSize", maxBsonObjectSize > 0 ? maxBsonObjectSize : 128 * 1024 * 1024);
        helloResponse.put("maxWriteBatchSize", 100000);
        helloResponse.put("maxWireVersion", 29); // MongoDB 9.0 (DRIVERS-3435)
        helloResponse.put("minWireVersion", 0);
        helloResponse.put("localTime", new Date());
        helloResponse.put("connectionId", connectionId.incrementAndGet());
        helloResponse.put("msg", driverName + " - ok");

        var m = addCursor(cmd.getDb(), cmd.getColl(), prepareResult(),
                          Arrays.asList(helloResponse));
        addResult(ret, m);
        return ret;
    }

    private Map<String, Object> addCursor(String db, String coll, Map<String, Object> result,
                                          List<Map<String, Object>> data) {
        result.put("cursor", Doc.of("firstBatch", data, "ns", db + "." + coll, "id", 0L));
        return result;
    }

    /**
     * Byte cap for reply batches in server mode: mongod limits cursor batches to ~16MB so
     * a reply message never exceeds the wire bound - a find over large documents with a
     * big batchSize would otherwise build a reply that real drivers answer by dropping
     * the connection. Follows maxBsonObjectSize (mongod parity at the 16MB default).
     */
    private long replyBatchByteLimit() {
        int limit = maxBsonObjectSize;
        return limit > 0 ? limit : 16 * 1024 * 1024;
    }

    /**
     * Number of leading documents (at most {@code maxCount}) whose summed BSON size stays
     * within the reply byte cap - always at least one, an oversized single document is
     * the document size limit's business. Embedded mode returns {@code maxCount}
     * untouched: replies never become wire messages there, so no byte walk is spent.
     * Public because PoppyDB caps the batches of its tailable cursors with it.
     */
    public int byteCappedCount(List<Map<String, Object>> docs, int maxCount) {
        if (!serverMode) {
            return maxCount;
        }

        long budget = replyBatchByteLimit();
        long sum = 0;
        int count = 0;

        for (int i = 0; i < maxCount && i < docs.size(); i++) {
            sum += de.caluga.morphium.driver.bson.BsonEncoder.documentSizeOrZero(docs.get(i));

            if (count > 0 && sum > budget) {
                break;
            }

            count++;
        }

        return count;
    }

    private long registerCursorBuffer(String namespace, List<Map<String, Object>> allResults,
            int consumedCount, int defaultBatchSize) {
        if (allResults == null || allResults.isEmpty()) {
            return 0L;
        }

        if (defaultBatchSize <= 0) {
            defaultBatchSize = Math.min(allResults.size(), 101);
        }

        if (allResults.size() <= consumedCount) {
            return 0L;
        }

        // Use ConcurrentLinkedDeque for lock-free cursor operations
        Deque<Map<String, Object>> remaining = new java.util.concurrent.ConcurrentLinkedDeque<>(allResults.subList(consumedCount, allResults.size()));
        long cursorId = cursorIdSequence.getAndIncrement();
        activeQueryCursors.put(cursorId, new CursorResultBuffer(remaining, namespace, defaultBatchSize));
        return cursorId;
    }

    private List<Map<String, Object>> drainNextBatch(long cursorId, int requestedBatchSize) {
        List<Map<String, Object>> result = new ArrayList<>();

        // Lock-free drain using ConcurrentLinkedDeque - no synchronized block needed
        activeQueryCursors.computeIfPresent(cursorId, (id, buffer) -> {
            int size = requestedBatchSize > 0 ? requestedBatchSize : buffer.defaultBatchSize;

            if (size <= 0) {
                size = buffer.defaultBatchSize > 0 ? buffer.defaultBatchSize : 101;
            }

            long budget = serverMode ? replyBatchByteLimit() : Long.MAX_VALUE;
            long sum = 0;

            for (int i = 0; i < size; i++) {
                Map<String, Object> doc = buffer.remaining.pollFirst();
                if (doc == null) break;

                if (serverMode) {
                    sum += de.caluga.morphium.driver.bson.BsonEncoder.documentSizeOrZero(doc);

                    if (!result.isEmpty() && sum > budget) {
                        // over the byte cap - back onto the buffer for the next getMore
                        buffer.remaining.addFirst(doc);
                        break;
                    }
                }

                result.add(doc);
            }

            // Return null to remove the cursor if empty, otherwise keep it
            return buffer.remaining.isEmpty() ? null : buffer;
        });

        return result;
    }

    private String namespaceForCursor(long cursorId) {
        CursorResultBuffer buffer = activeQueryCursors.get(cursorId);
        return buffer == null ? null : buffer.namespace;
    }

    private void closeCursor(long cursorId) {
        activeQueryCursors.remove(cursorId);
    }

    /** True if a server-side cursor with this id still exists (query cursor or open iteration). */
    public boolean hasActiveCursor(long cursorId) {
        return activeQueryCursors.containsKey(cursorId) || iterationCursors.containsKey(cursorId);
    }

    private final AtomicLong lastTimestamp = new AtomicLong();

    private Map<String, Object> prepareResult() {
        return prepareResult(Doc.of());
    }

    private Map<String, Object> prepareResult(Map<String, Object> result) {
        if (!result.containsKey("ok")) {
            result.put("ok", 1.0);
        }

        // BSON timestamps, as a server answers; the change events of this driver keep epoch millis (ChangeStreamEvent.getClusterTime)
        MongoTimestamp now = nextTimestamp();
        result.put("$clusterTime", Doc.of("clusterTime", now, "signature",
                                          Doc.of("hash", new byte[20], "keyId", 0)));
        result.put("operationTime", now);
        return result;
    }

    @Override
    public MongoConnection getReadConnection(ReadPreference rp) {
        activeConnections.incrementAndGet();
        stats.get(DriverStatsKey.CONNECTIONS_BORROWED).incrementAndGet();
        InMemConnectionWrapper con = new InMemConnectionWrapper(this);
        // there is no configured default on this driver (getDefaultReadPreference() is null),
        // and everything is the primary here anyway
        con.setEffectiveReadPreference(rp == null ? ReadPreference.primary() : rp);
        return con;
    }

    @Override
    public MongoConnection getPrimaryConnection(WriteConcern wc) {
        activeConnections.incrementAndGet();
        stats.get(DriverStatsKey.CONNECTIONS_BORROWED).incrementAndGet();
        InMemConnectionWrapper con = new InMemConnectionWrapper(this);
        con.setEffectiveReadPreference(ReadPreference.primary());
        return con;
    }

    @Override
    public void releaseConnection(MongoConnection con) {
        activeConnections.decrementAndGet();
        endTailCursorsOf(con);
    }

    @Override
    public void closeConnection(MongoConnection con) {
        activeConnections.decrementAndGet();
        endTailCursorsOf(con);
    }

    /** a cursor nobody has killed must not go on collecting once its connection is given back */
    private void endTailCursorsOf(MongoConnection con) {
        if (con instanceof InMemConnectionWrapper wrapper) {
            wrapper.endTailCursors();
        }
    }

    @Override
    public String getName() {
        return driverName;
    }

    @Override
    public boolean isInMemoryBackend() {
        return true;
    }

    @Override
    public boolean isPoppyDB() {
        // InMemoryDriver is always a PoppyDB-compatible backend
        return true;
    }

    @Override
    public int getMaxBsonObjectSize() {
        return maxBsonObjectSize;
    }

    /** Document size limit in bytes, mongod-compatible (default 16MB); 0 disables the check. */
    @Override
    public void setMaxBsonObjectSize(int maxBsonObjectSize) {
        if (maxBsonObjectSize < 0) {
            throw new IllegalArgumentException("maxBsonObjectSize must be >= 0 (0 = unlimited)");
        }

        this.maxBsonObjectSize = maxBsonObjectSize;
    }

    /**
     * MOR-029: a wire driver encodes the command before it sends it and fails on a value the encoder cannot encode (a POJO, in a List, a Set, an array, a Map, or alone) with a
     * MorphiumDriverException "Error sending Request: " caused by {@code RuntimeException "Unhandled Data type: ..."}; nothing has reached the server then. The InMemoryDriver does the
     * same check on the parts of a command, before it changes anything, instead of storing live Java objects (or failing with a ClassCastException after a partial write).
     * Each part is a document, a list of documents, or null.
     *
     * <p>MOR-139: the filter of a find, a count, a distinct and a delete is such a part too. Without the check a filter value the encoder refuses (an {@code Optional}, a
     * {@code BigInteger}) simply matched nothing here, and the read answered empty where a wire driver raises.
     */
    private static void requireEncodableCommand(Object... parts) throws MorphiumDriverException {
        if (Boolean.TRUE.equals(ENCODED_FORM_ENTRY.get())) {
            // #336: the command came through an entry point that sent it through the encoder itself
            return;
        }

        try {
            for (Object part : parts) {
                if (part instanceof Map<?, ?> doc) {
                    @SuppressWarnings("unchecked") Map<String, Object> typed = (Map<String, Object>) doc;
                    de.caluga.morphium.driver.bson.BsonEncoder.requireEncodable(typed);
                } else if (part instanceof Collection<?> docs) {
                    for (Object d : docs) {
                        if (d instanceof Map<?, ?> doc) {
                            @SuppressWarnings("unchecked") Map<String, Object> typed = (Map<String, Object>) doc;
                            de.caluga.morphium.driver.bson.BsonEncoder.requireEncodable(typed);
                        }
                    }
                }
            }
        } catch (RuntimeException e) {
            throw new MorphiumDriverException("Error sending Request: ", e);
        }
    }

    // mongod's BSONObjMaxUserSize; update RESULTS get mongod's additional 16KB internal
    // margin (BSONObjMaxInternalSize) - see documentTooLarge
    private volatile int maxBsonObjectSize = 16 * 1024 * 1024;
    private volatile boolean serverSideJavascriptEnabled = true;
    private volatile long javascriptTimeoutMs = JsCommandScope.DEFAULT_TIMEOUT_MS;
    private volatile long serverSideJavascriptMaxEmitBytes = JsCommandScope.DEFAULT_MAX_EMIT_BYTES;

    /** Enables or disables server-side JavaScript ($where, $function, mapReduce). Default true. */
    public void setServerSideJavascriptEnabled(boolean enabled) {
        this.serverSideJavascriptEnabled = enabled;
    }

    public boolean isServerSideJavascriptEnabled() {
        return serverSideJavascriptEnabled;
    }

    /** Per-command JavaScript time limit in ms; 0 = no limit. Default 60000. */
    public void setJavascriptTimeoutMs(long timeoutMs) {
        if (timeoutMs < 0) {
            throw new IllegalArgumentException("javascript-timeout-ms must be >= 0");
        }
        this.javascriptTimeoutMs = timeoutMs;
    }

    public long getJavascriptTimeoutMs() {
        return javascriptTimeoutMs;
    }

    /**
     * Total byte budget for data collected by emit() across one mapReduce run. Default 256 MB;
     * 0 = unlimited. Raise --javascript-max-emit-bytes on PoppyDB or call this when a legitimate
     * job needs more, but keep it bounded relative to the heap.
     */
    public void setServerSideJavascriptMaxEmitBytes(long maxEmitBytes) {
        if (maxEmitBytes < 0) {
            throw new IllegalArgumentException("javascript-max-emit-bytes must be >= 0");
        }
        this.serverSideJavascriptMaxEmitBytes = maxEmitBytes;
    }

    public long getServerSideJavascriptMaxEmitBytes() {
        return serverSideJavascriptMaxEmitBytes;
    }

    /**
     * mongod-compatible BSON size gate: measured against a real 8.0.26, a write whose
     * document exceeds the limit fails with BSONObjectTooLarge (10334) and the message
     * {@code BSONObj size: N (0x..) is invalid. Size must be between 0 and 16793600(16MB)
     * First element: _id: 1} - where 16793600 is the user limit plus a 16KB internal
     * margin that update results are checked against ({@code afterUpdate}), while inserts
     * are held to the plain limit. Returns null when the document fits (or the limit is
     * disabled), the ready-to-throw exception otherwise - callers on the update path must
     * roll back their in-place mutation before throwing.
     */
    MorphiumDriverException documentTooLarge(Map<String, Object> doc, boolean afterUpdate) {
        int limit = maxBsonObjectSize;

        if (limit <= 0) {
            return null;
        }

        int internalMax = limit + 16 * 1024;
        int bound = afterUpdate ? internalMax : limit;
        // OrZero: embedded documents may contain arbitrary Java objects the encoder cannot
        // measure - those never reach a wire, so the size gate skips them (size 0)
        int size = de.caluga.morphium.driver.bson.BsonEncoder.documentSizeOrZero(doc);

        if (size <= bound) {
            return null;
        }

        String first = "";

        if (!doc.isEmpty()) {
            var e = doc.entrySet().iterator().next();
            String v = String.valueOf(e.getValue());

            if (v.length() > 40) {
                v = v.substring(0, 40) + "...";
            }

            first = " First element: " + e.getKey() + ": " + v;
        }

        MorphiumDriverException ex = new MorphiumDriverException(
            "BSONObj size: " + size + " (0x" + Integer.toHexString(size).toUpperCase() + ") is invalid. "
            + "Size must be between 0 and " + internalMax + "(" + (limit / (1024 * 1024)) + "MB)" + first);
        ex.setMongoCode(10334); // BSONObjectTooLarge
        return ex;
    }

    static final String INSERT_TOO_DEEP = "cannot insert document :: caused by :: object exceeds "
            + MAX_STORED_NESTING_DEPTH + " levels of nesting";

    private static String updateTooDeep(String operation) {
        return "Plan executor error during " + operation + " :: caused by :: Document exceeds maximum nesting depth of " + MAX_STORED_NESTING_DEPTH;
    }

    /**
     * Whether a document must not be stored because of its nesting depth. previous is the stored document it replaces, or null: one that is already
     * too deep (written by an older version) may be changed as long as it does not get deeper, otherwise it could not be repaired. The walk is
     * iterative, so this must run before anything that recurses over the new document.
     */
    boolean nestedTooDeep(Map<String, Object> doc, Map<String, Object> previous) {
        if (nestingLimitBypass.get() || !DocumentNesting.deeperThan(doc, MAX_STORED_NESTING_DEPTH)) {
            return false;
        }

        return previous == null || DocumentNesting.deeperThan(doc, Math.max(MAX_STORED_NESTING_DEPTH, DocumentNesting.depth(previous)));
    }

    static MorphiumDriverException nestingError(String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(15); // Overflow
        return ex;
    }

    /**
     * The nesting depth check for a document that replaces the one with the same _id, or is inserted if there is none. Changes nothing.
     */
    void checkNestingForReplace(String db, String collection, Map<String, Object> doc) throws MorphiumDriverException {
        if (!nestedTooDeep(doc, null)) {
            return;
        }

        Map<String, Object> previous = null;
        Object id = doc.get("_id");

        // a too deep _id cannot be looked up, the lookup recurses over it
        if (id != null && !DocumentNesting.deeperThan(id, MAX_STORED_NESTING_DEPTH)) {
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
            // store() holds the write lock already, which allows taking the read lock
            lock.readLock().lock();

            try {
                List<Map<String, Object>> found = getIndexStore(db, collection).equalityLookup(CollectionIndexStore.ID_INDEX_NAME,
                        IndexKey.of(java.util.Collections.singletonList(id)));
                previous = found.isEmpty() ? null : found.get(0);
            } finally {
                lock.readLock().unlock();
            }
        }

        if (nestedTooDeep(doc, previous)) {
            throw nestingError(previous == null ? INSERT_TOO_DEEP : updateTooDeep("update"));
        }
    }

    @Override
    public int getMaxMessageSize() {
        return Integer.MAX_VALUE;
    }

    @Override
    public void setMaxMessageSize(int maxMessageSize) {
    }

    @Override
    public int getMaxWriteBatchSize() {
        return Integer.MAX_VALUE;
    }

    @Override
    public void setMaxWriteBatchSize(int maxWriteBatchSize) {
    }

    @Override
    public boolean isReplicaSet() {
        return replicaSetEnabled;
    }

    @Override
    public void setReplicaSet(boolean replicaSet) {
        replicaSetEnabled = replicaSet;
    }

    @Override
    public boolean getDefaultJ() {
        return false;
    }

    @Override
    public int getDefaultWriteTimeout() {
        return 0;
    }

    @Override
    public void setDefaultWriteTimeout(int wt) {
    }

    @Override
    public void setHostSeed(String... host) {
        hostSeed.clear();

        if (host != null) {
            hostSeed.addAll(Arrays.asList(host));
        }
    }

    @Override
    public void setConnectionUrl(String connectionUrl) {
    }

    @SuppressWarnings("unchecked")
    public void connect() {
        if (initialized.get() && running && exec != null && !exec.isShutdown()) {
            return;
        }

        synchronized (this) {
            if (initialized.get() && running && exec != null && !exec.isShutdown()) {
                return;
            }
            initialized.set(true);
            running = true;
            // Installed here, not lazily on the first guarded write (#368). A node restoring a
            // dump runs dozens of collections before any client write arrives, and that path does
            // not go through the memory guard - so a lazy install would miss every one of them and
            // leave the first client write deciding on the raw gauge alone, which with -Xms==-Xmx
            // and the parse garbage still uncollected reads near the reject line.
            HeapAfterGc.install();
            serverStartedAt = System.currentTimeMillis();
        }

        {
            List<String> commandNames = de.caluga.morphium.ClassGraphCache.getSubclassesOf(MongoCommand.class.getName());

            for (String n : commandNames) {
                try {
                    Class cls = AnnotationAndReflectionHelper.classForName(n);

                    if (Modifier.isAbstract(cls.getModifiers())) {
                        continue;
                    }

                    if (cls.isInterface()) {
                        continue;
                    }

                    // Skip GenericCommand - it's for dynamic/unknown commands and would cause
                    // infinite recursion if registered with its default "not_set" command name
                    if (cls.equals(GenericCommand.class)) {
                        continue;
                    }

                    Constructor declaredConstructor = cls.getDeclaredConstructor(MongoConnection.class);
                    declaredConstructor.setAccessible(true);
                    var mongoCommand = (MongoCommand<MongoCommand>) declaredConstructor.newInstance(this);
                    commandsCache.put(mongoCommand.getCommandName(), cls);

                    // checking method
                    try {
                        Method m = InMemoryDriver.class.getDeclaredMethod("runCommand", mongoCommand.getClass());
                    } catch (NoSuchMethodException e) {
                        log.error("No runcommand-Method for Command " + mongoCommand.getCommandName() + " / "
                                  + mongoCommand.getClass().getSimpleName());
                    } catch (SecurityException e) {
                        log.error("runcommand-Method for Command " + mongoCommand.getCommandName() + " / "
                                  + mongoCommand.getClass().getSimpleName() + " not accessible!");
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }

        for (DriverStatsKey k : DriverStatsKey.values()) {
            stats.put(k, new AtomicDecimal(0));
        }

        database.put("local", new ConcurrentHashMap<>());
        database.put("admin", new ConcurrentHashMap<>());
        database.put("test", new ConcurrentHashMap<>());

        if (exec.isShutdown()) {
            exec = new ScheduledThreadPoolExecutor(
                            Integer.getInteger("inmemory.scheduledThreads", DEFAULT_EXEC_THREADS));
        }

        if (watchExec.isShutdown()) {
            watchExec = newWatchExecutor();
        }

        if (ttlExec.isShutdown()) {
            ttlExec = newTtlExecutor();
        }

        if (eventDispatcher.isShutdown()) {
            eventDispatcher = newEventDispatcher();
        }

        // Start per-instance event processor for change streams
        Runnable eventProcessor = () -> {
            // Notification of watchers.
            try {
                // Process all available events in this execution
                while (true) {
                    Runnable r1 = eventQueue.poll();

                    if (r1 == null)
                        break; // Exit when queue is empty

                    try {
                        r1.run();
                    } catch (Exception e) {
                        // swallow
                    }
                }
            } catch (Throwable e) {
                log.error("Error", e);
            }
        };

        // Start event processor for this instance
        exec.scheduleWithFixedDelay(eventProcessor, 100, 1, TimeUnit.MILLISECONDS);

        scheduleExpire();
    }

    private void scheduleExpire() {
        // Cancel here, not only in setExpireCheck: connect() also schedules, so configuring the
        // interval BEFORE connecting - which is the only way to change it, the period is fixed
        // when the task is scheduled - used to leave the first task running with nothing left
        // referencing it, i.e. sweeping forever with no way to cancel it.
        if (expire != null) {
            expire.cancel(true);
        }

        expire = ttlExec.scheduleWithFixedDelay(this::runTtlSweepPass, 100, expireCheck, TimeUnit.MILLISECONDS);
    }

    /**
     * One full pass of the background TTL expiration check: {@link #sweepTtlQueue} for every
     * registered TTL collection that still exists, deregistering the ones that don't. This is the
     * body of the scheduled task in {@link #scheduleExpire} - package-private rather than an inline
     * lambda so same-package tests can drive a sweep deterministically instead of racing the
     * scheduler (same motivation as the package-private {@code ttlEntriesChecked} counter). Never
     * throws: a failure on one collection must not kill the recurring task.
     */
    /* package-private */ void runTtlSweepPass() {
        // Only check collections that have TTL indexes - skip all others
        if (collectionsWithTtlIndex.isEmpty()) {
            return;
        }

        try {
            for (InMemTransactionContext.Namespace ns : collectionsWithTtlIndex.keySet()) {
                String db = ns.db();
                String coll = ns.collection();

                // Check if collection still exists
                if (!database.containsKey(db) || !database.get(db).containsKey(coll)) {
                    invalidateTtlQueue(db, coll);
                    continue;
                }

                try {
                    sweepTtlQueue(db, coll);
                } catch (Exception e) {
                    log.error("Error processing TTL for {}.{}", db, coll, e);
                }
            }
        } catch (Exception e) {
            log.error("Error in TTL expiration check", e);
        }
    }

    /**
     * Queue-driven TTL sweep (Phase B2, Task 4): pops only DUE entries off {@code coll}'s expiry
     * queue instead of scanning every live document - the queue is a min-heap ordered by absolute
     * expiry instant (see {@link TtlQueueEntry}), so the moment the head is not yet due, nothing
     * else in the queue can be either. Net effect: this sweep touches O(#due documents), never the
     * whole collection, however large it grows.
     *
     * <p>Every popped entry is only a <em>candidate</em> - it is re-checked against the live
     * document's <em>current</em> TTL field value before anything is deleted. The field may have
     * changed since the entry was queued (the update path always pushes a fresh entry rather than
     * trying to find and remove the old one - see {@link #ttlEnqueue}), so a popped entry whose
     * recomputed expiry no longer matches what it was queued with is simply stale and is discarded
     * without deleting the document. A popped entry whose {@code _id} no longer resolves to any
     * live document (deleted through some other path) is discarded the same way.
     *
     * <p>Deletion itself reuses the exact incremental-maintenance mechanics every other write path
     * uses (remove from the live list, {@code indexStore.onRemove}, capped byte-counter upkeep) -
     * not a rebuild of anything. A cheap read-lock peek first (mirroring every other lock-light
     * check in this class) avoids taking the write lock at all on ticks where nothing is due yet.
     */
    private void sweepTtlQueue(String db, String coll)
    throws MorphiumDriverException {
        String key = db + "." + coll;
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, coll);
        long now = System.currentTimeMillis();

        lock.readLock().lock();
        boolean dueWork;
        try {
            PriorityQueue<TtlQueueEntry> queue = ttlQueueByCollection.get(key);
            dueWork = queue == null || (!queue.isEmpty() && queue.peek().expiryEpochMs <= now);
        } finally {
            lock.readLock().unlock();
        }
        if (!dueWork) {
            return;
        }

        lock.writeLock().lock();
        try {
            // under the lock: the indexes may have changed since the sweep began
            List<TtlIndexInfo> ttlInfos = collectionsWithTtlIndex.get(new InMemTransactionContext.Namespace(db, coll));
            if (ttlInfos == null) {
                return;
            }

            PriorityQueue<TtlQueueEntry> queue = ttlQueueByCollection.get(key);
            if (queue == null) {
                // No queue yet - a structural change (drop/rename/transaction commit) discarded it
                // since it was last built, or this collection's TTL index predates this driver
                // instance. Bootstrap lazily, same rebuild-on-miss contract as getIndexStore.
                ttlBootstrapQueue(db, coll);
                queue = ttlQueueByCollection.get(key);
            }

            if (queue.isEmpty()) {
                return;
            }

            CollectionIndexStore indexStore = getIndexStore(db, coll);
            List<Map<String, Object>> collectionData = getCollection(db, coll);

            while (!queue.isEmpty() && queue.peek().expiryEpochMs <= now) {
                TtlQueueEntry due = queue.poll();
                ttlEntriesChecked++;
                List<Map<String, Object>> live = indexStore.equalityLookup(CollectionIndexStore.ID_INDEX_NAME,
                                                  IndexKey.of(List.of(due.docId)));
                if (live.isEmpty()) {
                    continue; // already gone through some other path - stale, discard
                }
                Map<String, Object> doc = live.get(0);
                // Checked against the LIVE document: a changed field, or one that left the partial filters, makes this
                // entry stale; the update path has queued a fresh one.
                Long currentExpiryEpochMs = ttlExpiryEpochMs(ttlInfos, doc);
                if (currentExpiryEpochMs == null || currentExpiryEpochMs != due.expiryEpochMs) {
                    continue;
                }

                collectionData.remove(doc);
                indexStore.onRemove(doc);
                cappedOnRemove(db, coll, doc);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Converts a TTL field's raw stored value into an absolute epoch-millis instant, or
     * {@code null} if the value is absent or not a recognised temporal/numeric type (nothing to
     * schedule/compare). Mirrors the exact semantics the old full-scan sweep used for {@code Date}
     * and {@code Number} fields (a raw {@code Number} is treated as already being epoch millis,
     * not seconds - matching this driver's historical TTL behaviour), and additionally recognises
     * serialised {@code LocalDateTime}/{@code Instant} forms via
     * {@link QueryHelper#toTemporalNumber} for the exotic-type fallback the old sweep's
     * {@code matchesQuery}-based fallback could never actually match anyway (it compared against a
     * {@code java.util.Date} threshold, which {@code toTemporalNumber} does not recognise either -
     * that comparison always silently returned {@code false}).
     */
    private static Long ttlComputeFieldEpochMs(Object fieldValue) {
        if (fieldValue == null) {
            return null;
        }
        if (fieldValue instanceof Date d) {
            return d.getTime();
        }
        if (fieldValue instanceof Number n) {
            return n.longValue();
        }
        Long nanos = QueryHelper.toTemporalNumber(fieldValue);
        return nanos == null ? null : nanos / 1_000_000L;
    }

    /**
     * When {@code doc} expires: the earliest time over all TTL indexes that cover it, null if none does. As mongod's TTL
     * monitor, an index with a {@code partialFilterExpression} leaves documents outside of it alone.
     */
    private static Long ttlExpiryEpochMs(List<TtlIndexInfo> ttlInfos, Map<String, Object> doc) {
        Long earliest = null;

        for (TtlIndexInfo ttlInfo : ttlInfos) {
            Long fieldEpochMs = ttlComputeFieldEpochMs(doc.get(ttlInfo.fieldName));

            if (fieldEpochMs == null || (ttlInfo.partialFilterExpression != null
                    && !QueryHelper.matchesQuery(ttlInfo.partialFilterExpression, doc, null))) {
                continue;
            }

            long expiry = fieldEpochMs + ttlInfo.expireAfterSeconds * 1000L;

            if (earliest == null || expiry < earliest) {
                earliest = expiry;
            }
        }

        return earliest;
    }

    /**
     * Enqueues {@code doc}'s current TTL-field value onto its collection's expiry queue, if that
     * collection has a TTL index and the field currently resolves to a computable instant. Called
     * under the collection's write lock at every point that can create a document or change an
     * existing one's fields (insert, replace, {@code $set}/etc. update) - see the call sites in
     * {@code storeInternal}, {@code insert}, and {@code updateInternal}. Never tries to find and
     * remove a document's OLD queue entry: {@link #sweepTtlQueue} re-checks a popped entry against
     * the live document and silently discards it if stale, which is cheaper than a queue-wide
     * search here and keeps this a pure O(1) push.
     *
     * <p><b>Bootstrap on miss (#269).</b> A missing entry means the queue was discarded by a
     * structural change ({@link #invalidateTtlQueue}) and no sweep tick has rebuilt it yet. This
     * must then do exactly what {@link #sweepTtlQueue}'s own miss branch does - a full
     * {@link #ttlBootstrapQueue} - and NOT simply start a fresh queue holding only {@code doc}:
     * that fresh queue is no longer {@code null}, so the sweep's bootstrap-on-miss never fires
     * again and every OLDER document silently loses its expiry tracking for good. In practice that
     * meant an unbounded messaging collection: {@code Msg.deleteAt} is TTL-indexed, so a single
     * insert landing in the window between an invalidation and the next sweep tick stopped every
     * already-stored message from ever expiring.
     */
    private void ttlEnqueue(String db, String collection, Map<String, Object> doc)
    throws MorphiumDriverException {
        if (currentTransaction.get() != null) {
            return; // the documents are private copies, the commit keeps the books for the live ones
        }

        String key = db + "." + collection;
        List<TtlIndexInfo> ttlInfos = collectionsWithTtlIndex.get(new InMemTransactionContext.Namespace(db, collection));
        if (ttlInfos == null) {
            return;
        }
        Long expiry = ttlExpiryEpochMs(ttlInfos, doc);
        if (expiry == null) {
            return;
        }
        long expiryEpochMs = expiry;
        PriorityQueue<TtlQueueEntry> queue = ttlQueueByCollection.get(key);
        if (queue == null) {
            // Rebuild from the collection's current contents rather than starting empty. Safe under
            // the write lock every caller of this method already holds (insert/storeInternal/
            // updateInternal) - which is also what ttlBootstrapQueue requires.
            ttlBootstrapQueue(db, collection);
            queue = ttlQueueByCollection.get(key);
            // Every call site runs AFTER "doc" is physically in the collection and in the index
            // store (see getIndexStore's lifecycle contract), so the scan just performed has
            // normally already queued it - adding it again here would double-enqueue it. Check
            // rather than assume. A linear scan is fine: it only ever runs on the rare
            // once-per-invalidation rebuild, which is itself O(collection size).
            if (ttlQueueContains(queue, expiryEpochMs, doc.get("_id"))) {
                return;
            }
        }
        queue.add(new TtlQueueEntry(expiryEpochMs, doc.get("_id")));
    }

    /**
     * True if {@code queue} already holds an entry for exactly this {@code docId}/expiry pair -
     * the double-add guard for {@link #ttlEnqueue}'s bootstrap-on-miss branch. Compares by value
     * rather than by {@link TtlQueueEntry} identity on purpose: the bootstrap builds brand-new
     * entry objects, so identity would never match.
     */
    private static boolean ttlQueueContains(PriorityQueue<TtlQueueEntry> queue, long expiryEpochMs, Object docId) {
        for (TtlQueueEntry e : queue) {
            if (e.expiryEpochMs == expiryEpochMs && Objects.equals(e.docId, docId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Seeds {@code db.collection}'s expiry queue from one scan over its documents, the bootstrap half of the queue: called
     * after a TTL index is created and, lazily, after a queue was discarded. Must be called under the collection's write
     * lock, same as every other queue mutation.
     */
    private void ttlBootstrapQueue(String db, String collection) throws MorphiumDriverException {
        List<TtlIndexInfo> ttlInfos = collectionsWithTtlIndex.get(new InMemTransactionContext.Namespace(db, collection));
        List<Map<String, Object>> docs = existingCollection(db, collection);
        PriorityQueue<TtlQueueEntry> queue = new PriorityQueue<>();

        if (ttlInfos != null && docs != null) {
            for (Map<String, Object> doc : docs) {
                Long expiry = ttlExpiryEpochMs(ttlInfos, doc);

                if (expiry != null) {
                    queue.add(new TtlQueueEntry(expiry, doc.get("_id")));
                }
            }
        }

        ttlQueueByCollection.put(db + "." + collection, queue);
    }

    /**
     * Discards {@code db.collection}'s expiry queue, mirroring {@link #invalidateIndexStore}'s
     * discard-and-rebuild-on-next-access pattern: called at every structural change (drop, clear,
     * rename, transaction commit replacing a collection's document list) where queued entries
     * could otherwise point at stale expiry times. Whichever comes first - the next TTL sweep tick
     * or the next insert/update of a TTL-bearing document - rebuilds the queue lazily via
     * {@link #ttlBootstrapQueue} (see {@link #sweepTtlQueue}'s and {@link #ttlEnqueue}'s miss
     * branches; BOTH must bootstrap, or the one that doesn't leaves a queue behind that stops the
     * other from ever rebuilding - see #269). Same lazy-rebuild contract as the index store, so
     * callers here don't need the write lock (a freshly discarded queue is always a safe state to
     * leave behind).
     */
    private void invalidateTtlQueue(String db, String collection) {
        ttlQueueByCollection.remove(db + "." + collection);
    }

    /**
     * Current cached byte total for a capped collection's live documents, or 0 if untracked.
     * Package-private (rather than private) so same-package tests can calibrate a size cap
     * against this driver's own JOL measurements instead of guessing document sizes.
     */
    long cappedCurrentBytes(String db, String collection) {
        AtomicLong counter = cappedCurrentBytesByCollection.get(db + "." + collection);
        return counter == null ? 0L : counter.get();
    }

    /**
     * Measures {@code doc} with JOL exactly once and adds it to the running byte counter for
     * {@code db.collection}, caching the measured size (keyed by identity - see
     * {@link #cappedDocSizesByCollection}) so a later {@link #cappedOnRemove} can subtract it
     * without re-measuring. A no-op for a non-capped collection. Must be called under the
     * collection's write lock, at the point {@code doc} is physically added to its live document
     * list.
     */
    private void cappedOnInsert(String db, String collection, Map<String, Object> doc) {
        if (currentTransaction.get() != null) {
            return; // the documents are private copies, the commit keeps the books for the live ones
        }

        if (!isCapped(db, collection)) {
            return;
        }
        String key = db + "." + collection;
        cappedSizeOfCalls++;
        long sz = VM.current().sizeOf(doc);
        cappedDocSizesByCollection.computeIfAbsent(key, k -> new IdentityHashMap<>()).put(doc, sz);
        cappedCurrentBytesByCollection.computeIfAbsent(key, k -> new AtomicLong()).addAndGet(sz);
    }

    /**
     * Subtracts {@code doc}'s previously-cached size (if any) from {@code db.collection}'s running
     * byte counter and drops the cache entry. A no-op if {@code doc} was never measured (not a
     * capped collection, or measured under a since-cleared cache - see {@link #cappedDrop}). Must
     * be called under the collection's write lock, at every point {@code doc} is physically removed
     * from its live document list (eviction, ordinary delete, TTL expiry).
     */
    private void cappedOnRemove(String db, String collection, Map<String, Object> doc) {
        if (currentTransaction.get() != null) {
            return; // the documents are private copies, the commit keeps the books for the live ones
        }

        IdentityHashMap<Map<String, Object>, Long> sizes = cappedDocSizesByCollection.get(db + "." + collection);
        if (sizes == null) {
            return;
        }
        Long sz = sizes.remove(doc);
        if (sz != null) {
            AtomicLong counter = cappedCurrentBytesByCollection.get(db + "." + collection);
            if (counter != null) {
                counter.addAndGet(-sz);
            }
        }
    }

    /**
     * Drops {@code db.collection}'s entire capped byte-counter state (cached per-doc sizes and the
     * running total). Used wherever a collection's whole document list is discarded at once (drop,
     * clear) rather than document-by-document - cheaper than, and equivalent to, calling
     * {@link #cappedOnRemove} for every document.
     */
    private void cappedDrop(String db, String collection) {
        String key = db + "." + collection;
        cappedDocSizesByCollection.remove(key);
        cappedCurrentBytesByCollection.remove(key);
    }

    /**
     * Moves what is registered for a collection - indexes (#248), cap and TTL (#239) - to its new
     * name, which may be in another database (#569). What a replaced target had registered goes with
     * it: its indexes do not belong to the documents that move in. Callers hold both collections'
     * write locks. The document list keeps its object references, so the identity-keyed capped size
     * cache stays valid under the new key. The TTL queue is not moved, the next sweep rebuilds it
     * from the registration.
     */
    private void moveCollectionBookkeepingOnRename(String db, String origin, String targetDb, String target) {
        moveBetweenDatabases(indicesByDbCollection, db, origin, targetDb, target);
        moveBetweenDatabases(cappedCollections, db, origin, targetDb, target);
        moveBetweenDatabases(validators, db, origin, targetDb, target);
        String originKey = db + "." + origin;
        String targetKey = targetDb + "." + target;
        moveKey(cappedDocSizesByCollection, originKey, targetKey);
        moveKey(cappedCurrentBytesByCollection, originKey, targetKey);
        refreshTtlRegistration(db, origin);
        refreshTtlRegistration(targetDb, target);
    }

    private static <V> void moveBetweenDatabases(Map<String, Map<String, V>> byDb, String db, String origin,
                                                 String targetDb, String target) {
        Map<String, V> from = byDb.get(db);
        V value = from == null ? null : from.remove(origin);
        if (value != null) {
            byDb.computeIfAbsent(targetDb, k -> new ConcurrentHashMap<>()).put(target, value);
        } else if (byDb.get(targetDb) != null) {
            byDb.get(targetDb).remove(target);
        }
    }

    private static <V> void moveKey(Map<String, V> map, String origin, String target) {
        V value = map.remove(origin);
        if (value != null) {
            map.put(target, value);
        } else {
            map.remove(target);
        }
    }

    public int getExpireCheck() {
        return expireCheck;
    }

    public InMemoryDriver setExpireCheck(int expireCheck) {
        this.expireCheck = expireCheck;
        scheduleExpire();
        return this;
    }

    public void connect(String replicasetName) {
        connect();
    }

    public boolean isConnected() {
        return true;
    }

    /**
     * Get the current change stream sequence number.
     * Used by PoppyDB for write concern coordination.
     */
    public long getChangeStreamSequence() {
        return changeStreamSequence.get();
    }

    /**
     * Advances the change-stream sequence to at least {@code floor}; never moves it backwards.
     * PoppyDB restores its persisted sequence through this on startup: without it a restarted
     * server issues tokens from 0 again, so every resume token from the previous incarnation is
     * "beyond newest" (foreign/reset sequence space, #329) and sequence comparisons between
     * replica-set peers (destructive-resync guard) cannot tell a healthy restarted primary from
     * a stale one.
     */
    public void advanceChangeStreamSequenceTo(long floor) {
        changeStreamSequence.updateAndGet(cur -> Math.max(cur, floor));
    }

    @Override
    public String getConnectedTo() {
        return "inMem:0000";
    }

    @Override
    public String getConnectedToHost() {
        return "inMem";
    }

    @Override
    public int getConnectedToPort() {
        return 6666;
    }

    // #394: the in-memory driver answers locally, so the setting exists only to keep the
    // MorphiumDriver contract (and Morphium's construction-time wiring) - it changes nothing
    // here. Before, the setters were no-ops and the getter returned a fixed 1, which made
    // cfg.connectionSettings().setRetriesOnNetworkError(10) look broken on this driver.
    private int retriesOnNetworkError = 1;
    private int sleepBetweenErrorRetries = 100;

    public int getRetriesOnNetworkError() {
        return retriesOnNetworkError;
    }

    public MorphiumDriver setRetriesOnNetworkError(int r) {
        retriesOnNetworkError = r;
        return this;
    }

    public int getSleepBetweenErrorRetries() {
        return sleepBetweenErrorRetries;
    }

    public MorphiumDriver setSleepBetweenErrorRetries(int s) {
        sleepBetweenErrorRetries = s;
        return this;
    }

    @Override
    public int getMaxConnections() {
        return 1;
    }

    @Override
    public MorphiumDriver setMaxConnections(int maxConnections) {
        return this;
    }

    @Override
    public int getMinConnections() {
        return 1;
    }

    @Override
    public MorphiumDriver setMinConnections(int minConnections) {
        return this;
    }

    // #293: the flags are real now (they gate the retry executor); defaults match the config
    // (true/true) like every other driver. The in-memory engine itself never fails with a
    // transport error, so these only matter when a test flips them.
    private boolean retryReads = true;
    private boolean retryWrites = true;

    @Override
    public boolean isRetryReads() {
        return retryReads;
    }

    @Override
    public MorphiumDriver setRetryReads(boolean retryReads) {
        this.retryReads = retryReads;
        return this;
    }

    @Override
    public boolean isRetryWrites() {
        return retryWrites;
    }

    @Override
    public MorphiumDriver setRetryWrites(boolean retryWrites) {
        this.retryWrites = retryWrites;
        return this;
    }

    @Override
    public int getReadTimeout() {
        return 0;
    }

    @Override
    public void setReadTimeout(int readTimeout) {
    }

    @Override
    public int getMinConnectionsPerHost() {
        return 0;
    }

    @Override
    public void setMinConnectionsPerHost(int minConnectionsPerHost) {
    }

    @Override
    public int getMaxConnectionsPerHost() {
        return 0;
    }

    @Override
    public void setMaxConnectionsPerHost(int maxConnectionsPerHost) {
    }

    @Override
    public void setCredentials(String db, String login, String pwd) {
    }

    /**
     * Optimized structural deep clone for the database.
     * Much faster than serialization-based cloning (10-100x).
     */
    private Map<String, Map<String, List<Map<String, Object>>>> deepCloneDatabase(
                    Map<String, Map<String, List<Map<String, Object>>>> source) {
        Map<String, Map<String, List<Map<String, Object>>>> clone = new ConcurrentHashMap<>();
        for (Map.Entry<String, Map<String, List<Map<String, Object>>>> dbEntry : source.entrySet()) {
            String dbName = dbEntry.getKey();
            Map<String, List<Map<String, Object>>> dbClone = new ConcurrentHashMap<>();
            for (Map.Entry<String, List<Map<String, Object>>> collEntry : dbEntry.getValue().entrySet()) {
                String collName = collEntry.getKey();
                // Only startTransaction() calls this, always with the live `database`, so the entry keys are real db/collection names.
                List<Map<String, Object>> collClone;
                {
                    java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(dbName, collName);
                    lock.readLock().lock();

                    try {
                        // the documents are changed in place under the write lock: they are copied under this lock, not after it
                        collClone = new ArrayList<>(collEntry.getValue().size());

                        for (Map<String, Object> doc : collEntry.getValue()) {
                            collClone.add(copyOrdered(doc));
                        }
                    } finally {
                        lock.readLock().unlock();
                    }
                }
                dbClone.put(collName, collClone);
            }
            clone.put(dbName, dbClone);
        }
        return clone;
    }

    /**
     * Fallback serialization-based deep clone for arbitrary objects.
     * Only used where structural cloning is not available.
     */
    @SuppressWarnings("unchecked")
    private <T> T deepClone(T object) {
        // For Maps, use structural cloning which is much faster
        if (object instanceof Map) {
            return (T) deepCopyDoc((Map<String, Object>) object);
        }
        // Fallback to serialization for other types
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(baos);
            oos.writeObject(object);
            ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
            ObjectInputStream ois = new ObjectInputStream(bais);
            return (T) ois.readObject();
        } catch (Exception e) {
            log.error("Error", e);
            return null;
        }
    }

    private static final int SNAPSHOT_SAMPLE = 32;
    /** the copies admitted since the reading {@link #snapshotReading}, which therefore does not contain them */
    private long snapshotBytes;
    private final Object snapshotAdmissionLock = new Object();
    private HeapAfterGc.Reading snapshotReading;

    /** refuses a transaction whose copy of the data would cross the reject watermark, like the writes are refused above it */
    private void checkMemoryForSnapshot() throws MorphiumDriverException {
        if (memoryRejectPercent >= 100 || Boolean.TRUE.equals(memoryGuardBypass.get())) {
            return;
        }

        long max = Runtime.getRuntime().maxMemory();
        long limit = max / 100 * memoryRejectPercent;
        long bytes = estimateSnapshotBytes();

        synchronized (snapshotAdmissionLock) {
            HeapAfterGc.Reading reading = HeapAfterGc.latest();

            if (reading != snapshotReading) {
                snapshotReading = reading;
                snapshotBytes = 0;
            }

            long raw = (long) (heapUsedPercent() / 100.0 * max);
            long live = reading == null ? raw : reading.usedBytes + snapshotBytes;

            // both bounds, as for writes: the live set is at most either of them
            if (raw + bytes >= limit && live + bytes >= limit) {
                MorphiumDriverException e = new MorphiumDriverException("a transaction needs a copy of the data (about "
                        + (bytes >> 20) + " MB), which does not fit below the memory watermark (" + memoryRejectPercent
                        + "%) - commit or abort open transactions, delete data or raise the heap");
                e.setMongoCode(146); // ExceededMemoryLimit
                throw e;
            }

            snapshotBytes += bytes;
        }
    }

    /**
     * About the heap a copy of the data takes: the maps and lists, the values are shared. A sample of every collection is measured, so
     * it costs far less than the copy.
     */
    private long estimateSnapshotBytes() {
        long bytes = 0;

        for (var db : database.entrySet()) {
            for (var coll : db.getValue().entrySet()) {
                java.util.concurrent.locks.Lock lock = getCollectionLock(db.getKey(), coll.getKey()).readLock();
                lock.lock();

                try {
                    List<Map<String, Object>> docs = coll.getValue();
                    int step = Math.max(1, docs.size() / SNAPSHOT_SAMPLE);
                    long sampled = 0;
                    int samples = 0;

                    for (int i = 0; i < docs.size(); i += step) {
                        sampled += copiedBytes(docs.get(i));
                        samples++;
                    }

                    if (samples > 0) {
                        bytes += sampled / samples * docs.size();
                    }
                } finally {
                    lock.unlock();
                }
            }
        }

        return bytes;
    }

    /** a LinkedHashMap takes about 80 bytes and 48 for each entry, an ArrayList 40 and 4 */
    private static long copiedBytes(Object value) {
        long bytes = 0;

        if (value instanceof Map<?, ?> map) {
            bytes = 80 + 48L * map.size();

            for (Object v : map.values()) {
                bytes += copiedBytes(v);
            }
        } else if (value instanceof List<?> list) {
            bytes = 40 + 4L * list.size();

            for (Object v : list) {
                bytes += copiedBytes(v);
            }
        }

        return bytes;
    }

    @Override
    public MorphiumTransactionContext startTransaction(boolean autoCommit) {
        if (currentTransaction.get() != null) {
            throw new IllegalArgumentException("transaction in progress");
        }

        // every transaction is a copy of the data: refuse before making it, not after
        try {
            checkMemoryWatermark();
            checkMemoryForSnapshot();
        } catch (MorphiumDriverException e) {
            e.setErrorLabels(List.of("TransientTransactionError"));
            throw e;
        }

        InMemTransactionContext ctx = new InMemTransactionContext();
        commitLock.readLock().lock();

        try {
            Map<String, Map<String, List<Map<String, Object>>>> snapshot = deepCloneDatabase(database);
            snapshot.forEach((db, colls) -> colls.keySet().forEach(coll -> ctx.collectionsAtStart().add(db + "." + coll)));
            ctx.setDatabase(snapshot);
        } finally {
            commitLock.readLock().unlock();
        }

        currentTransaction.set(ctx);
        return currentTransaction.get();
    }

    @Override
    public boolean isTransactionInProgress() {
        return currentTransaction.get() != null;
    }

    @Override
    public MorphiumTransactionContext getTransactionContext() {
        return currentTransaction.get();
    }

    @Override
    public HelloResult connect(MorphiumDriver drv, String host, int port) throws IOException, MorphiumDriverException {
        return new HelloResult().setHosts(Arrays.asList("inMem")).setHelloOk(true).setLocalTime(new Date())
        .setMaxBsonObjectSize(maxBsonObjectSize > 0 ? maxBsonObjectSize : Integer.MAX_VALUE)
        .setMe("inMem").setWritablePrimary(true);
    }

    @Override
    public MorphiumDriver getDriver() {
        return this;
    }

    @Override
    public int getSourcePort() {
        return 0;
    }

    /**
     * Close method for when InMemoryDriver itself is used as a connection.
     * This happens in some legacy code paths.
     *
     * NOTE: In server mode (when used by PoppyDB), this is a no-op to prevent
     * internal Morphium instances from shutting down the driver via their shutdown hooks.
     * Use forceShutdown() to actually shutdown the driver in server mode.
     */
    public void close() {
        log.info("InMemoryDriver.close() called - instance {}, serverMode={}", System.identityHashCode(this), serverMode);
        if (serverMode) {
            log.info("InMemoryDriver in server mode, ignoring close() call");
            return;
        }
        // When Morphium.close() is called, shutdown the driver completely
        shutdown(true);
        log.info("InMemoryDriver.close() completed - instance {}", System.identityHashCode(this));
    }

    /**
     * Force shutdown of the InMemoryDriver, even in server mode.
     * Called by PoppyDB.shutdown() to properly shut down the driver.
     */
    public void forceShutdown() {
        log.info("InMemoryDriver.forceShutdown() called - instance {}", System.identityHashCode(this));
        boolean wasServerMode = serverMode;
        serverMode = false; // Temporarily disable server mode to allow shutdown
        shutdown(true);
        log.info("InMemoryDriver.forceShutdown() completed - instance {}, wasServerMode={}", System.identityHashCode(this), wasServerMode);
    }

    /**
     * Shutdown the InMemoryDriver completely.
     * This stops the scheduler and optionally clears all data.
     *
     * Use this for cleanup after tests, NOT close()!
     * close() is for individual connections and should not affect the driver.
     *
     * @param clearData if true, clears all database data (calls resetData())
     */
    /** shutdownNow + bounded wait, logging instead of throwing - the shutdown path cannot fail. */
    private void stopExecutor(java.util.concurrent.ExecutorService e, String what) {
        if (e == null || e.isShutdown()) {
            return;
        }

        e.shutdownNow(); // Interrupt running tasks

        try {
            // Wait for tasks to terminate (max 5 seconds)
            if (!e.awaitTermination(5, TimeUnit.SECONDS)) {
                log.warn("InMemoryDriver {} did not terminate in time", what);
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for {} termination", what);
        }
    }

    public void shutdown(boolean clearData) {
        log.info("Shutting down InMemoryDriver (clearData={})", clearData);

        // Make shutdown idempotent per instance; Morphium/legacy paths may call it multiple times.
        if (!running) {
            return;
        }
        running = false;
        initialized.set(false);
        // before the check for active subscriptions below
        endAllTailCursors();

        // Shutdown the schedulers - this is driver-level, not connection-level. Interrupting the
        // watch executor is what ends the parked watch loops: monitor.await() throws
        // InterruptedException and each loop runs its finally (unregister + releaseConnection),
        // which is why this has to happen before the active-subscription check below.
        stopExecutor(exec, "executor");
        stopExecutor(watchExec, "watch executor");
        stopExecutor(ttlExec, "ttl executor");

        // Shutdown the event dispatcher only if no active subscriptions remain.
        // When multiple Morphium instances share this driver, one closing should not
        // kill event delivery for the others.
        boolean hasActiveSubscriptions = changeStreamSubscribers.values().stream()
                .anyMatch(subs -> subs.stream().anyMatch(ChangeStreamSubscription::isActive));
        if (eventDispatcher != null && !eventDispatcher.isShutdown() && !hasActiveSubscriptions) {
            eventDispatcher.shutdownNow();
            try {
                if (!eventDispatcher.awaitTermination(5, TimeUnit.SECONDS)) {
                    log.warn("InMemoryDriver eventDispatcher did not terminate in time");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while waiting for eventDispatcher termination");
            }
        } else if (hasActiveSubscriptions) {
            log.info("Keeping eventDispatcher alive — {} active subscription(s) remain",
                     changeStreamSubscribers.values().stream()
                         .flatMap(java.util.Collection::stream)
                         .filter(ChangeStreamSubscription::isActive).count());
        }

        // Notify any waiting threads
        for (WatchMonitor m : monitors) {
            m.signalAll();
        }

        if (clearData) {
            resetData();
        }

        // Reset connection counter
        activeConnections.set(0);
    }

    @Override
    public boolean isReplicaset() {
        return false;
    }

    //

    public Map<String, Object> getReplsetStatus() {
        return prepareResult(Doc.of("ok", 0.0, "errmsg", "no replicaset"));
    }

    @Override
    public Map<String, Object> getDBStats(String db) {
        Map<String, Object> ret = new ConcurrentHashMap<>();
        Map<String, List<Map<String, Object>>> dbMap = existingDB(db);
        ret.put("collections", dbMap == null ? 0 : dbMap.size());
        return ret;
    }

    //
    // public Map<String,Object> getDBStats(String db) {
    // Map<String,Object> ret = new ConcurrentHashMap<>();
    // ret.put("collections", getDB(db).size());
    // return ret;
    // }
    //
    // @SuppressWarnings("RedundantThrows")
    //
    // public Map<String,Object> getCollStats(String db, String coll) throws
    // MorphiumDriverException {
    // Map<String,Object> ret = new ConcurrentHashMap<>();
    // ret.put("entries", getDB(db).get(coll).size());
    // return null;
    // }

    @SuppressWarnings("RedundantThrows")
    @Override
    public Map<String, Object> getCollStats(String db, String coll) throws MorphiumDriverException {
        Map<String, Object> ret = new ConcurrentHashMap<>();
        List<Map<String, Object>> data = existingCollection(db, coll);
        ret.put("entries", data == null ? 0 : data.size());
        return ret;
    }

    public MorphiumCursor initIteration(String db, String collection, Map<String, Object> query,
                                        Map<String, Object> sort, Map<String, Object> projection, int skip, int limit, int batchSize,
                                        ReadPreference readPreference, Collation coll, Map<String, Object> findMetaData)
    throws MorphiumDriverException {
        final InMemoryCursor inCrs = new InMemoryCursor();
        inCrs.skip = normalizeSkip(skip);
        inCrs.limit = Math.max(0, limit);
        inCrs.batchSize = (batchSize == 0 ? 1000 : batchSize);
        inCrs.setCollection(collection);
        inCrs.setDb(db);
        inCrs.setProjection(projection);
        inCrs.setQuery(query == null ? Doc.of() : query);
        inCrs.setFindMetaData(findMetaData);
        inCrs.setReadPreference(readPreference);
        inCrs.setSort(sort);
        inCrs.setCollation(coll);

        int l = inCrs.batchSize;
        if (inCrs.limit != 0) {
            l = Math.min(l, inCrs.limit);
        }
        List<Map<String, Object>> res = find(db, collection, inCrs.getQuery(), sort, projection,
                                             coll == null ? null : coll.toQueryObject(), inCrs.skip, l, false);
        inCrs.dataRead = res.size();

        final List<Map<String, Object>> batch = new CopyOnWriteArrayList<>(res);
        final long cursorId = System.currentTimeMillis();
        iterationCursors.put(cursorId, inCrs);

        MorphiumCursor crs = new MorphiumCursor() {
            private int idx = 0;

            @Override
            public Iterator<Map<String, Object>> iterator() {
                return this;
            }

            @Override
            public boolean hasNext() {
                return idx < batch.size();
            }

            @Override
            public Map<String, Object> next() {
                return batch.get(idx++);
            }

            @Override
            public void close() {
                iterationCursors.remove(getCursorId());
            }

            @Override
            public int available() {
                return Math.max(0, batch.size() - idx);
            }

            @Override
            public List<Map<String, Object>> getAll() {
                return new ArrayList<>(batch.subList(idx, batch.size()));
            }

            @Override
            public void ahead(int skip) {
                idx = Math.min(batch.size(), Math.max(0, idx + skip));
            }

            @Override
            public void back(int jump) {
                idx = Math.max(0, idx - Math.max(0, jump));
            }

            @Override
            public int getCursor() {
                return idx;
            }

            @Override
            public MongoConnection getConnection() {
                return new InMemConnectionWrapper(InMemoryDriver.this);
            }
        };
        crs.setBatchSize(inCrs.batchSize);
        crs.setCursorId(cursorId);
        crs.setDb(db);
        crs.setCollection(collection);
        crs.setBatch(batch);
        return crs;
    }

    public MorphiumCursor nextIteration(MorphiumCursor crs) throws MorphiumDriverException {
        InMemoryCursor st = iterationCursors.get(crs.getCursorId());
        if (st == null)
            return null;
        int remainingLimit = (st.limit == 0) ? Integer.MAX_VALUE : (st.limit - st.dataRead);
        if (remainingLimit <= 0) {
            iterationCursors.remove(crs.getCursorId());
            return null;
        }
        int l = Math.min(st.batchSize, remainingLimit);
        int nextSkip = st.skip + st.dataRead;
        List<Map<String, Object>> res = find(st.getDb(), st.getCollection(), st.getQuery(), st.getSort(),
                                             st.getProjection(), st.getCollation() == null ? null : st.getCollation().toQueryObject(), nextSkip, l,
                                             false);
        if (res == null || res.isEmpty()) {
            iterationCursors.remove(crs.getCursorId());
            return null;
        }
        st.dataRead += res.size();
        final List<Map<String, Object>> batch = new CopyOnWriteArrayList<>(res);
        MorphiumCursor next = new MorphiumCursor() {
            private int idx = 0;

            @Override
            public Iterator<Map<String, Object>> iterator() {
                return this;
            }

            @Override
            public boolean hasNext() {
                return idx < batch.size();
            }

            @Override
            public Map<String, Object> next() {
                return batch.get(idx++);
            }

            @Override
            public void close() {
                iterationCursors.remove(getCursorId());
            }

            @Override
            public int available() {
                return Math.max(0, batch.size() - idx);
            }

            @Override
            public List<Map<String, Object>> getAll() {
                return new ArrayList<>(batch.subList(idx, batch.size()));
            }

            @Override
            public void ahead(int skip) {
                idx = Math.min(batch.size(), Math.max(0, idx + skip));
            }

            @Override
            public void back(int jump) {
                idx = Math.max(0, idx - Math.max(0, jump));
            }

            @Override
            public int getCursor() {
                return idx;
            }

            @Override
            public MongoConnection getConnection() {
                return new InMemConnectionWrapper(InMemoryDriver.this);
            }
        };
        next.setCursorId(crs.getCursorId());
        next.setBatchSize(st.batchSize);
        next.setDb(st.getDb());
        next.setCollection(st.getCollection());
        next.setBatch(batch);
        return next;
    }

    /** A direct method: the caller supplies the query in the encoded form (see the class comment, #336). */
    public List<Map<String, Object>> find(String db, String collection, Map<String, Object> query,
                                          Map<String, Object> sort, Map<String, Object> projection, int skip, int limit)
    throws MorphiumDriverException {
        return find(db, collection, query, sort, projection, null, skip, limit, false);
    }

    public List<Map<String, Object>> find(String db, String collection, Map<String, Object> query,
                                          Map<String, Object> sort, Map<String, Object> projection,
                                          Map<String, Object> collation, int skip, int limit)
    throws MorphiumDriverException {
        return find(db, collection, query, sort, projection, collation, skip, limit, false);
    }

    /** the write lock of a collection, for a caller outside this class that reads and then writes ($merge) */
    java.util.concurrent.locks.Lock writeLockOf(String db, String collection) {
        return getCollectionLock(db, collection).writeLock();
    }

    private java.util.concurrent.locks.ReadWriteLock getCollectionLock(String db, String collection) {
        String key = db + "." + collection;
        return collectionLocks.computeIfAbsent(key, k -> new CollectionLock());
    }

    /**
     * Optimized existence check - returns true if any document matches the query.
     * Much faster than find().size() > 0 because:
     * - Stops at first match
     * - Doesn't create deep copies
     * - Doesn't sort or project
     * Only for internal use when write lock is already held.
     */
    @SuppressWarnings("unchecked")
    private boolean existsMatchingDocument(String db, String collection, Map<String, Object> query) throws MorphiumDriverException {
        List<Map<String, Object>> data = existingCollection(db, collection);
        if (data == null) {
            return false;
        }
        if (query == null || query.isEmpty()) {
            return !data.isEmpty();
        }
        CompiledQuery compiled = CompiledQuery.compile(query);
        for (Map<String, Object> doc : data) {
            if (compiled.matches(doc)) {
                return true;  // Stop at first match
            }
        }
        return false;
    }

    /**
     * Builds the in-memory (non-index-backed) multi-field sort comparator used by find()'s full
     * sort fallback and its bounded top-N heap. Ascending per field unless the field's sort spec
     * is a negative number. The order of two values is the one of mongod ({@link BsonOrder},
     * MOR-151): a missing field or null first, values of different types by the BSON type, an
     * array by its smallest element (its largest when descending), two strings by the collation
     * if there is one. A dotted path is resolved through sub-documents.
     */
    private static Comparator<Map<String, Object>> buildSortComparator(Map<String, Object> sort, StringCollator coll) {
        int n = sort.size();
        String[] fields = new String[n];
        boolean[] dotted = new boolean[n];
        boolean[] descending = new boolean[n];
        int idx = 0;

        for (Map.Entry<String, Object> e : sort.entrySet()) {
            fields[idx] = e.getKey();
            dotted[idx] = e.getKey().indexOf('.') >= 0;
            descending[idx] = e.getValue() instanceof Number dir && dir.intValue() < 0;
            idx++;
        }

        return (o1, o2) -> {
            for (int i = 0; i < n; i++) {
                Object v1 = dotted[i] ? getByPath(o1, fields[i]) : o1.get(fields[i]);
                Object v2 = dotted[i] ? getByPath(o2, fields[i]) : o2.get(fields[i]);
                int r = BsonOrder.compareForSort(v1, v2, descending[i], coll);

                if (r != 0) {
                    return r;
                }
            }

            return 0;
        };
    }

    @SuppressWarnings({ "RedundantThrows", "UnusedParameters", "unchecked" })
    private List<Map<String, Object>> find(String db, String collection, Map<String, Object> query,
                                           Map<String, Object> sort, Map<String, Object> projection, Map<String, Object> collation, int skip,
                                           int limit, boolean internal) throws MorphiumDriverException {
        // Only acquire read lock if not called internally (internal calls already hold
        // write lock)
        java.util.concurrent.locks.ReadWriteLock lock = internal ? null : getCollectionLock(db, collection);
        if (lock != null) {
            lock.readLock().lock();
        }
        long __slowQueryStartNanos = System.nanoTime();
        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            // null = no index consulted / not indexable -> caller must full-scan.
            // non-null (possibly empty) = an index was consulted and this IS the final candidate
            // set - see getDataFromIndex's Javadoc for why an empty result here is NOT a signal
            // to fall back to a full scan.
            List<Map<String, Object>> partialHitData = null;

            if (query == null) {
                query = Doc.of();
            }

            PathLimit.checkExpression(sort, PathLimit.OTHER);
            PathLimit.checkExpression(projection, PathLimit.OTHER);

            // Validate collation and query operators upfront to catch them even on empty collections
            CollationRules.check(collation);
            QueryHelper.validateQuery(query);
            if (projection != null) {
                QueryHelper.rejectWhereInContext(projection);
            }

            // parsed once for the command, and refused whether there is a document or not
            ProjectionSpec projectionSpec = ProjectionSpec.find(projection, query, sort, collation, InMemoryDriver::deepCopyValue);

            // GH-401: $near is no predicate, it filters and orders the candidates below
            Map<String, Object> wholeQuery = query;
            GeoMatching.Near near = GeoMatching.extractNear(query);

            if (near != null) {
                query = near.rest();
            }

            // A read of a missing collection must not create it (mongod semantics, also C4 of #551B),
            // but its filter is still checked in full: compiling refuses what validateQuery lets pass.
            if (!collectionExistsRaw(db, collection)) {
                CompiledQuery.compile(rewriteTextSearch(db, collection, query), collation);
                return new ArrayList<>();
            }

            query = rewriteTextSearch(db, collection, query);
            // Index-backed sort (Phase B1, Task 6): when `sort` is a prefix of some index (in
            // matching or exactly-reversed direction) AND the filter's own plan is either a
            // FullScan or targets that SAME index, the whole filter+sort+skip+limit dance below
            // can be driven straight off that index's ordered/range iterator instead of copying
            // the collection and Collections.sort-ing it - see planIndexOrderedIterator's
            // Javadoc for the exact eligibility rule. Deliberately recomputed from `query` here
            // (rather than reusing partialHitData) because $and/$or's elaborate per-subquery
            // handling above has no single IndexPlan to report; IndexPlanner.plan conservatively
            // collapses any top-level $-operator query to FullScan, which is always a safe (if
            // occasionally less selective) choice for this eligibility check - matchesQuery below
            // still re-validates every candidate regardless of how it was reached.
            Iterator<Map<String, Object>> indexSortIterator = null;
            // MOR-161: the filter's own plan is a lookup or a range on the very index that serves the sort. The iterator reads that range lazily, so the candidates are not
            // collected into a list first (that read a one-sided range to its end for a limit of ten).
            boolean planServedBySortIndex = false;
            if (near == null && sort != null && !sort.isEmpty() && !hasCollation(collation)) {
                CollectionIndexStore indexStore = getIndexStore(db, collection);
                // planningDefinitions(), not definitions() - see getDataFromIndex (#289).
                Collection<IndexDefinition> defs = indexStore.planningDefinitions();
                if (defs.size() > 1) {
                    IndexPlanner.IndexPlan filterPlan = IndexPlanner.plan(query, defs);
                    indexSortIterator = planIndexOrderedIterator(indexStore, defs, filterPlan, sort);
                    planServedBySortIndex = indexSortIterator != null && !(filterPlan instanceof IndexPlanner.FullScan);
                }
            }

            if (!planServedBySortIndex) {
                partialHitData = selectIndexCandidates(db, collection, query, collation);
            }

            // The single place the null/empty distinction is encoded (see getDataFromIndex's
            // Javadoc): null means no index was usable at all, so scan everything; a non-null
            // (possibly empty) list means an index plan already ran and IS the final candidate
            // set - an empty list here is a genuine "no matches", not "try again with a scan".
            // fullScans/indexHits always reflect the FILTER's own plan (partialHitData), even when
            // indexSortIterator below replaces WHERE the driver actually reads documents from.
            if (partialHitData == null && !planServedBySortIndex) {
                fullScans++;
            } else {
                indexHits++;
            }

            if (near != null) {
                // nearest first; an explicit sort below wins, skip and limit count in this order
                partialHitData = near.order(partialHitData != null ? partialHitData : getCollection(db, collection),
                                            indexesForRead(db, collection), wholeQuery);
            }

            List<Map<String, Object>> ret = new ArrayList<>();
            int matched = 0;

            // Compile once per operation (query is fully finalized above - $text rewrite etc. is
            // done) instead of re-interpreting it for every candidate document below - shared by
            // every path (index-ordered iterator, heap top-N, full sort, plain streaming).
            CompiledQuery compiledQuery = CompiledQuery.compile(query, collation);

            Iterator<Map<String, Object>> sourceIterator;
            // true when sourceIterator only yields documents that already matched the filter
            boolean preFiltered = false;

            if (indexSortIterator != null) {
                indexSorts++;
                sourceIterator = indexSortIterator;
            } else if (sort != null && limit > 0) {
                // Top-N heap (Phase B2, Task 3): sort is set, limit > 0, and no index services the
                // sort (the index-ordered branch above already returned otherwise). Running a full
                // Collections.sort over every candidate (O(n log n)) just to keep skip+limit of
                // them is wasteful for large collections - instead stream the candidates ONCE
                // through the compiled predicate and keep only the best `skip + limit` in a bounded
                // heap (capacity = skip + limit), giving O(n log(skip+limit)) instead of O(n log n).
                //
                // The heap's OWN comparator is the sort comparator INVERTED, so the heap's head
                // (peek/poll) is always the WORST of the currently-kept documents - a candidate
                // that beats the head evicts it, and a candidate that doesn't beat the head can be
                // discarded in O(1) without touching the heap at all. Draining the heap via
                // repeated poll() therefore yields worst-first order, so the drain below fills an
                // array back-to-front to land on the normal ascending (best-first) order.
                //
                // Not stable: like MongoDB itself, this sort gives no ordering guarantee among
                // documents that compare equal under `sort` (MongoDB documents no stability
                // guarantee for non-$natural sorts either), and heap-based selection can reorder
                // such ties differently than a full sort would.
                StringCollator coll = QueryHelper.getCollator(collation);
                Comparator<Map<String, Object>> sortComparator = buildSortComparator(sort, coll);
                int capacity = skip + limit;
                PriorityQueue<Map<String, Object>> heap = new PriorityQueue<>(capacity, sortComparator.reversed());
                Iterable<Map<String, Object>> candidates = partialHitData != null ? partialHitData : getCollection(db, collection);

                for (Map<String, Object> o : candidates) {
                    if (!compiledQuery.matches(o)) {
                        continue;
                    }

                    if (heap.size() < capacity) {
                        heap.offer(o);
                    } else if (sortComparator.compare(o, heap.peek()) < 0) {
                        heap.poll();
                        heap.offer(o);
                    }
                }

                @SuppressWarnings("unchecked")
                Map<String, Object>[] ordered = new Map[heap.size()];

                for (int i = ordered.length - 1; i >= 0; i--) {
                    ordered[i] = heap.poll();
                }

                sourceIterator = Arrays.asList(ordered).iterator();
                preFiltered = true;
            } else if (sort != null) {
                // Unbounded sort (limit <= 0, so there is no window to bound a heap to) - a full
                // sort. Of the documents that MATCH only (MOR-151): until then the whole candidate
                // set was sorted and filtered afterwards, which gave the same answer and compared
                // (and paid for) every document the filter was about to drop.
                StringCollator coll = QueryHelper.getCollator(collation);
                List<Map<String, Object>> data = new ArrayList<>();

                for (Map<String, Object> o : partialHitData != null ? partialHitData : getCollection(db, collection)) {
                    if (compiledQuery.matches(o)) {
                        data.add(o);
                    }
                }

                data.sort(buildSortComparator(sort, coll));
                sourceIterator = data.iterator();
                preFiltered = true;
            } else {
                // No sort at all: stream candidates directly through the compiled predicate below,
                // without an up-front full-collection copy. The read lock is already held for the
                // remainder of this method (or the write lock, for internal=true calls - see
                // getCollection's Javadoc), so iterating the live list here is exactly as safe as
                // snapshot()'s own momentary read-lock reentry, just without paying for the copy.
                sourceIterator = (partialHitData != null ? partialHitData : getCollection(db, collection)).iterator();
            }

            long examined = 0;

            while (sourceIterator.hasNext()) {
                Map<String, Object> o = sourceIterator.next();
                examined++;

                // Check match FIRST on original document - no copy needed for non-matches
                if (!preFiltered && !compiledQuery.matches(o)) {
                    continue;
                }

                // MongoDB applies skip after filter + sort, and skip counts matching documents.
                if (skip > 0 && matched < skip) {
                    matched++;
                    continue;
                }
                matched++;

                // Only copy/project documents that matched
                if (!internal) {
                    // a full copy for external callers, or what the projection makes of the document
                    o = projectionSpec == null ? deepCopyDocWithRetry(o) : projected(projectionSpec, o);

                    // Convert ObjectId after copy
                    if (o.get("_id") instanceof ObjectId) {
                        o.put("_id", new MorphiumId((ObjectId) o.get("_id")));
                    }
                }

                ret.add(o);

                if (limit > 0 && ret.size() >= limit) {
                    break;
                }
            }

            long __elapsedMillis = (System.nanoTime() - __slowQueryStartNanos) / 1_000_000;
            String __stage = partialHitData != null || planServedBySortIndex ? "IXSCAN" : "COLLSCAN";
            long __docsExamined = planServedBySortIndex ? examined : partialHitData != null ? partialHitData.size() : getCollection(db, collection).size();
            recordSlowQueryIfNeeded(db, collection, query, __stage, __docsExamined, __elapsedMillis);

            return new ArrayList<>(ret);
        } finally {
            if (lock != null) {
                lock.readLock().unlock();
            }
        }
    }

    // ---------- Projection of find and findAndModify, and dot-path helpers
    // ----------
    private Map<String, Object> projected(ProjectionSpec spec, Map<String, Object> document) throws MorphiumDriverException {
        return spec.project(document, InMemoryDriver::projectionValue);
    }

    /** the value of an expression of a projection for the stored document */
    private static Object projectionValue(Object value, Map<String, Object> document) {
        if (value instanceof String s && s.startsWith("$")) {
            return s.startsWith("$$") ? Expr.field(s).evaluateOrMissing(new HashMap<>(document)) : ExprPaths.get(document, s.substring(1));
        }

        if (value instanceof Expr e) {
            return e.evaluateOrMissing(new HashMap<>(document));
        }

        if (value instanceof List<?> l) {
            List<Object> ret = new ArrayList<>(l.size());

            for (Object element : l) {
                Object item = projectionValue(element instanceof Map ? Expr.parse(element) : element, document);
                ret.add(item == ExprPaths.MISSING ? null : item);
            }

            return ret;
        }

        return value;
    }
    private static Object getByPath(Map<String, Object> doc, String path) {
        if (doc == null || path == null)
            return null;
        String[] parts = path.split("\\.");
        Object cur = doc;
        for (String p : parts) {
            if (!(cur instanceof Map)) {
                return null;
            }
            cur = ((Map) cur).get(p);
            if (cur == null)
                return null;
        }
        return cur;
    }

    @SuppressWarnings("unchecked")
    private static boolean containsByPath(Map<String, Object> doc, String path) {
        if (doc == null || path == null)
            return false;
        String[] parts = path.split("\\.");
        Map<String, Object> cur = doc;
        for (int i = 0; i < parts.length - 1; i++) {
            String p = parts[i];
            if (!cur.containsKey(p) || !(cur.get(p) instanceof Map)) {
                return false;
            }
            cur = (Map<String, Object>) cur.get(p);
        }
        // Check if the final field exists (even if it's null)
        return cur.containsKey(parts[parts.length - 1]);
    }

    @SuppressWarnings("unchecked")
    private static void setByPath(Map<String, Object> target, String path, Object value) {
        String[] parts = path.split("\\.");
        Map cur = target;
        for (int i = 0; i < parts.length - 1; i++) {
            Object n = cur.get(parts[i]);
            if (!(n instanceof Map)) {
                n = new LinkedHashMap<>();
                cur.put(parts[i], n);
            }
            cur = (Map) n;
        }
        cur.put(parts[parts.length - 1], value);
    }

    private static void removeByPath(Map<String, Object> target, String path) {
        String[] parts = path.split("\\.");
        Map cur = target;
        for (int i = 0; i < parts.length - 1; i++) {
            Object n = cur.get(parts[i]);
            if (!(n instanceof Map)) {
                return;
            }
            cur = (Map) n;
        }
        cur.remove(parts[parts.length - 1]);
    }

    /** a deep copy of a document that keeps the order of its fields (the stored copy of an insert, MOR-057) */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> copyOrdered(Map<String, Object> src) {
        Map<String, Object> out = new LinkedHashMap<>((int) (src.size() / 0.75) + 1);

        for (var e : src.entrySet()) {
            out.put(e.getKey(), copyOrderedValue(e.getValue()));
        }

        return out;
    }

    @SuppressWarnings("unchecked")
    private static Object copyOrderedValue(Object v) {
        if (v instanceof Map) {
            return copyOrdered((Map<String, Object>) v);
        }

        if (v instanceof List) {
            List<Object> out = new ArrayList<>(((List<?>) v).size());

            for (Object item : (List<?>) v) {
                out.add(copyOrderedValue(item));
            }

            return out;
        }

        // numbers, strings, dates, ids and the like are immutable
        return v;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> deepCopyDoc(Map<String, Object> src) {
        // Pre-size HashMap to avoid rehashing
        Map<String, Object> out = new LinkedHashMap<>((int) (src.size() / 0.75) + 1);
        for (var e : src.entrySet()) {
            Object v = e.getValue();
            if (v instanceof Map) {
                v = deepCopyDoc((Map<String, Object>) v);
            } else if (v instanceof List) {
                v = deepCopyList((List) v);
            }
            // Primitive types, Strings, Numbers, Dates, ObjectIds etc. are immutable - safe to share
            out.put(e.getKey(), v);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static List deepCopyList(List src) {
        // Pre-size ArrayList to avoid resizing
        List<Object> out = new ArrayList<>(src.size());
        for (Object item : src) {
            if (item instanceof Map) {
                out.add(deepCopyDoc((Map<String, Object>) item));
            } else if (item instanceof List) {
                out.add(deepCopyList((List) item));
            } else {
                // Primitive types, Strings, Numbers, etc. are immutable and safe to share
                out.add(item);
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Object deepCopyValue(Object v) {
        if (v instanceof Map) {
            return deepCopyDoc((Map<String, Object>) v);
        } else if (v instanceof List) {
            return deepCopyList((List) v);
        }
        // Primitive types, Strings, Numbers, etc. are immutable and safe to share
        return v;
    }

    /**
     * Cheap alternative to {@link #deepClone} for {@code updateInternal}'s before-image, used
     * whenever that before-image never needs to escape the current write-lock-held loop iteration
     * (Phase B2, Task 7 - see the {@code needsFullBeforeImage} comment at the call site).
     *
     * <p>Every top-level key of {@code obj} is present in the result - {@code touchedTopLevelKeys}
     * (the top-level keys the pending update operators are about to write) get an independent
     * {@link #deepCopyValue} copy of their current value; every other key is shared by reference
     * with {@code obj}. This is safe and sufficient for both of this before-image's synchronous
     * consumers:
     * <ul>
     *   <li>{@code CollectionIndexStore.onUpdate(before, after)} extracts values via
     *       {@code IndexKey.extract}, field by field. A field the update does not touch resolves to
     *       exactly the same (unchanged) value whether read from the shared reference or a fresh
     *       copy - the field genuinely has not changed. A field the update does touch resolves to
     *       its true pre-mutation value because that key was independently copied before any
     *       operator ran.</li>
     *   <li>The unique-violation revert ({@code obj.clear(); obj.putAll(original)}) restores
     *       {@code obj} to its exact pre-mutation shape: touched keys get their independently-copied
     *       original values back, untouched keys were never modified in the first place, and any
     *       brand-new key an operator added (not present in {@code obj} before mutation, so not
     *       copied into the result here either) is dropped by the {@code clear()}.</li>
     * </ul>
     *
     * <p><b>Not safe for the asynchronous change-stream notification path</b> (the reason
     * {@code needsFullBeforeImage} also gates on {@link #hasSubscribers}): {@code notifyWatchers}
     * runs after the collection's write lock has been released (to avoid deadlocks - see
     * {@code update()}), so an untouched key's shared reference could be mutated in place by a
     * different, concurrently-arriving write to the very same document before the notification is
     * built. A real independent {@link #deepClone} is required whenever the before-image might be
     * read outside this synchronous window.
     */
    private static Map<String, Object> buildPartialBeforeImage(Map<String, Object> obj,
            Set<String> touchedTopLevelKeys) {
        Map<String, Object> before = new LinkedHashMap<>(obj);
        for (String key : touchedTopLevelKeys) {
            if (before.containsKey(key)) {
                before.put(key, deepCopyValue(before.get(key)));
            }
            // Absent: an operator is about to introduce this key for the first time - there is
            // nothing to snapshot, and its absence here is itself the correct pre-mutation state
            // (the clear()+putAll() revert path drops it, matching "never existed before").
        }
        return before;
    }

    /**
     * Collects the top-level field names {@code op}'s update operators are about to write, so
     * {@link #buildPartialBeforeImage} knows which of {@code obj}'s top-level entries need an
     * independent copy before mutation (Phase B2, Task 7). A dotted path (e.g. {@code "a.b.c"})
     * contributes only its first segment ({@code "a"}): every operator that walks a dotted path
     * mutates the existing nested Map in place (see {@code applySetFields}/{@code unsetPath}), so
     * protecting the whole top-level subtree the path starts under is what actually isolates the
     * before-image from that in-place mutation - a copy scoped to just the leaf would still share
     * the mutated intermediate Map. {@code $rename}'s value is itself a (possibly dotted) target
     * field path, not a literal value, so it contributes its own top-level segment too.
     */
    private static Set<String> collectTouchedTopLevelKeys(Map<String, Object> op) {
        Set<String> touched = new HashSet<>();
        for (Map.Entry<String, Object> opEntry : op.entrySet()) {
            Object cmdObj = opEntry.getValue();
            if (!(cmdObj instanceof Map)) {
                continue;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> cmd = (Map<String, Object>) cmdObj;
            for (String field : cmd.keySet()) {
                touched.add(topLevelSegment(field));
            }
            if ("$rename".equals(opEntry.getKey())) {
                for (Object target : cmd.values()) {
                    if (target instanceof String targetPath) {
                        touched.add(topLevelSegment(targetPath));
                    }
                }
            }
        }
        return touched;
    }

    private static String topLevelSegment(String path) {
        int dot = path.indexOf('.');
        return dot < 0 ? path : path.substring(0, dot);
    }

    /** #568: the replies of retryable writes, shared by everything that talks to this driver (PoppyDB connections); the session timeout advertised in hello is 30 minutes */
    private final RetryableWriteLedger retryableWriteLedger = new RetryableWriteLedger(30L * 60_000, 10_000);

    /** #568: set by every change of a document on this thread while a caller records it */
    private final ThreadLocal<boolean[]> changeMark = new ThreadLocal<>();

    /** starts to record whether the writes of this thread change data */
    public void startChangeRecording() {
        changeMark.set(new boolean[1]);
    }

    /** ends the recording; true if a document was, or may have been, changed since {@link #startChangeRecording} */
    public boolean stopChangeRecording() {
        boolean[] mark = changeMark.get();
        changeMark.remove();
        return mark != null && mark[0];
    }

    private void markChanged() {
        boolean[] mark = changeMark.get();

        if (mark != null) {
            mark[0] = true;
        }
    }

    public RetryableWriteLedger retryableWriteLedger() {
        return retryableWriteLedger;
    }

    /** How many stored documents were handed out as deep copies: a read that only counts must not add to it (#355). A test hook. */
    private static final java.util.concurrent.atomic.LongAdder DOCUMENT_COPIES = new java.util.concurrent.atomic.LongAdder();

    static long documentCopies() {
        return DOCUMENT_COPIES.sum();
    }

    /**
     * Deep copy with retry logic for handling concurrent modifications.
     * Uses exponential backoff with a maximum number of retries.
     */
    private static Map<String, Object> deepCopyDocWithRetry(Map<String, Object> src) {
        DOCUMENT_COPIES.increment();
        final int maxRetries = 10;
        for (int attempt = 0; attempt < maxRetries; attempt++) {
            try {
                return deepCopyDoc(src);
            } catch (ConcurrentModificationException e) {
                if (attempt == maxRetries - 1) {
                    throw new RuntimeException("Failed to deep copy document after " + maxRetries + " attempts", e);
                }
                // Exponential backoff: yield, then short sleep
                Thread.yield();
                if (attempt > 2) {
                    try {
                        Thread.sleep(1L << (attempt - 2)); // 1, 2, 4, 8, 16, 32, 64 ms
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("Interrupted during deep copy retry", ie);
                    }
                }
            }
        }
        // Should not reach here, but compiler needs this
        throw new RuntimeException("Failed to deep copy document");
    }

    /**
     * Returns the persistent {@link CollectionIndexStore} for {@code db.collection}, building it
     * on first access from every currently defined non-{@code _id} index
     * ({@link #isDefaultIdDefinition}) and the collection's current documents
     * ({@link CollectionIndexStore#addIndex}). Once built, a store lives until an invalidating
     * structural change (see {@link #invalidateIndexStore}) and is kept in sync by every write
     * path calling {@code onInsert}/{@code onUpdate}/{@code onRemove} on it directly, so - unlike
     * Task 3's rebuild-on-miss cache - there is no epoch/version check on its CONTENT. There is,
     * however, a check on its PROVENANCE: a store is only handed to the caller whose data it was
     * built from, since the same map has to serve both live documents and per-transaction clones.
     * See the reuse conditions inline below.
     *
     * <p><b>Lifecycle contract for write paths.</b> A mutation entry point MUST call this method
     * (or otherwise be sure the store already exists) BEFORE mutating the collection's document
     * list, THEN mutate the list, THEN apply the matching incremental operation. Fetching the
     * store AFTER the mutation would, on the (one-time) first-touch build, scan the
     * already-mutated documents - so the subsequent incremental call would double-apply an insert,
     * or hand {@code onUpdate} a "before" image it never actually saw. See the write-path call
     * sites ({@code insert}, {@code storeInternal}, {@code updateInternal}, {@code delete}, the TTL
     * sweep) for the pattern in practice.
     *
     * <p>Not internally synchronized - a caller needs only the collection's READ lock to call this
     * method for the lazy build (two racing builds under a read lock are equally valid snapshots of
     * an unchanging, lock-protected document list, so a benign duplicate build is possible but never
     * incorrect), but MUST hold the WRITE lock before calling any mutating
     * {@link CollectionIndexStore} method on the object this returns.
     */
    /* package-private */ CollectionIndexStore getIndexStore(String db, String collection) throws MorphiumDriverException {
        String key = db + "." + collection;
        InMemTransactionContext ctx = currentTransaction.get();
        // The provenance this caller requires: its own transaction, or "live" outside one.
        Object requiredOwner = ctx == null ? NO_TRANSACTION : ctx;
        OwnedIndexStore existing = indexStoreByCollection.get(key);
        if (existing != null) {
            // A store built before the currently open transaction started is stale: it was
            // built by reading through getCollection()/getDB(), which resolves against the LIVE
            // database outside a transaction (see buildIndexStore/getDB) - so it holds live
            // document instances. startTransaction() then clones the database for this
            // transaction's writes to mutate in place, but never told this pre-existing store,
            // which keeps serving those now-superseded live instances for the rest of the
            // transaction. Index-backed reads inside the transaction see stale data (diverging
            // from a full scan, which does resolve against the transaction's snapshot), and any
            // update whose candidate came from an index-backed lookup mutates a live object the
            // commit never merges back - the write is lost.
            //
            // Reuse is only safe when the store was built from the same data this caller reads
            // through. There are three provenances and, outside a transaction, only one of them
            // qualifies:
            //
            //  - NO_TRANSACTION: built from the live database. Valid for a non-transactional
            //    caller, stale for a transaction (that transaction's writes go to its clones,
            //    which this store never learns about - the bug this fix exists for).
            //  - the CALLER's own context: built from exactly the snapshot this caller writes to
            //    and reads through. Valid for that transaction, and unreachable here for a
            //    non-transactional caller.
            //  - SOME OTHER transaction's context: built from a different, possibly still-open
            //    snapshot holding that transaction's uncommitted clones. Never valid for anyone
            //    else - a non-transactional reader would observe uncommitted data, and another
            //    transaction's index-backed update would land in the wrong snapshot, lost on its
            //    own commit and corrupting the other's on the way.
            //
            // currentTransaction is thread-local, so transactions genuinely overlap across
            // threads (see InMemTransactionIsolationTest) and all three provenances really do
            // occur. Build ORDER cannot separate them - a later build may well belong to someone
            // else - which is why this is keyed by context identity.
            if (existing.owner() == requiredOwner) {
                return existing.store();
            }
            // Stale (predates this transaction) or foreign (belongs to a different, still-open
            // transaction on another thread): fall through to a rebuild, exactly like a cache
            // miss. The mismatching entry is deliberately NOT removed here - it instead changes
            // owner atomically once the rebuild below finishes, via a compare-and-swap keyed on
            // the exact entry we just saw. Removing it looks tidier but buys nothing and costs a
            // lot: any other caller applies this same provenance check and would reject the
            // entry anyway, and the CAS below already copes with someone else's entry occupying
            // the key. What removal did buy was a rebuild ping-pong - each side throwing the
            // other's store away on every single access, so a collection with an open
            // transaction and interleaved transactional / non-transactional lookups rebuilt on
            // every lookup instead of only on the mismatching side. Measured on a 5000-document
            // collection with 20 operations inside a transaction that runs against a
            // pre-existing store: 20 buildIndexStore passes with the removal, 1 without; a purely
            // non-transactional caller (no transaction open at all) sees 0 either way. Same
            // numbers for one secondary index and for two. Since buildIndexStore is
            // O(documents x indexes), keeping the entry reachable for a same-owner swap is both
            // cheaper and closer to the "cost proportional to what a transaction actually
            // touches" property this cache is supposed to have. A swap also never creates a
            // "no entry present" window, unlike a remove-then-publish would, which matters
            // because two callers reach this method without holding the collection lock (the
            // ExplainCommand path in runCommand and recordAggregateSlowQueryIfNeeded) and could
            // otherwise publish a store built from a document list another thread is
            // concurrently mutating.
        }
        // Read BEFORE the documents snapshot inside buildIndexStore: if an invalidate or a
        // DB-wide drop lands between here and the publish below, the snapshot may predate that
        // mutation and must not be published (see indexStoreEpochByCollection, #290).
        Long epochBefore = indexStoreEpochByCollection.get(key);
        long dropEpochBefore = indexStoreDropEpoch.get();
        OwnedIndexStore built = new OwnedIndexStore(buildIndexStore(db, collection), requiredOwner);
        if (indexStoreEpochMovedSince(key, epochBefore, dropEpochBefore)) {
            // Concurrent invalidate during the build - the snapshot is possibly stale. Use it
            // privately (same semantics as losing the publish race below: valid for this caller's
            // one-shot read, invisible to everyone else) and let the next caller rebuild fresh.
            // No transaction recording either: that tracks PUBLISHED stores a commit must purge.
            return built.store();
        }
        // Store and owner are published in a single map operation, so no other thread can ever
        // see one without the other. If existing was null, this is a plain first-touch publish
        // (putIfAbsent). If existing was non-null (the mismatch case above), the entry changes
        // owner atomically via replace(key, existing, built) - a CAS keyed on the exact snapshot
        // we read - rather than being removed and re-inserted, so there is never a moment with
        // no entry for this key. Either way, if another thread won the race (replace failed, or
        // putIfAbsent found someone already there), its entry only counts for us when its
        // provenance matches ours - otherwise we must NOT return it (that was the whole point of
        // the check above) and use our own build instead. Ours is not published in that case: the
        // winner's entry stays, and the next caller re-evaluates provenance normally. Building
        // twice is wasteful but never incorrect (see this method's contract), whereas handing
        // back a foreign snapshot's store is exactly the cross-transaction leak this guards
        // against.
        OwnedIndexStore prev;
        if (existing != null) {
            prev = indexStoreByCollection.replace(key, existing, built) ? null : indexStoreByCollection.get(key);
        } else {
            prev = indexStoreByCollection.putIfAbsent(key, built);
        }
        if (prev != null) {
            return prev.owner() == requiredOwner ? prev.store() : built.store();
        }
        // Post-publish re-validation: the pre-build check above is check-then-act, so a full
        // invalidate (bump + remove) can land entirely between it and the publish - the publish
        // then resurrects the possibly-stale snapshot right after the invalidate's remove. If the
        // epoch moved, undo exactly our own entry (conditional remove - OwnedIndexStore compares
        // by store identity, so someone else's newer publish is never touched) and fall back to
        // private use. Combined with invalidateIndexStore's bump-before-remove ordering this
        // closes the race completely: a publish that slips past this check happened before the
        // bump, and therefore before the remove that discards it (#290).
        if (indexStoreEpochMovedSince(key, epochBefore, dropEpochBefore)) {
            indexStoreByCollection.remove(key, built);
            return built.store();
        }
        // Record that this collection's persistent index store was actually BUILT (not merely
        // reused) while a transaction is open - see
        // InMemTransactionContext#getIndexStoreAccessedCollections. Only a build reads via
        // getCollection(), which resolves against this transaction's private (cloned) snapshot
        // while one is active - i.e. against structurally-cloned document instances, not the
        // live ones - so only a build can seed the store with clones that must not outlive the
        // transaction. A plain reuse of an already-built store can never introduce clones: the
        // identity check above only reuses a store this very transaction built, i.e. one whose
        // clones are the ones this transaction is already working on. Write paths are covered
        // separately and unconditionally by markCollectionTouched before their first store
        // mutation, so they need no recording here even though they also call this method.
        if (ctx != null) {
            ctx.getIndexStoreAccessedCollections().add(db + "/" + collection);
        }
        return built.store();
    }

    /* package-private: same-package tests override this to interleave a concurrent write with the
     * publish in getIndexStore (#290) */
    CollectionIndexStore buildIndexStore(String db, String collection) throws MorphiumDriverException {
        indexStoreRebuilds++;
        CollectionIndexStore store = new CollectionIndexStore();
        List<Map<String, Object>> indexDescriptors = getIndexes(db, collection);
        List<Map<String, Object>> docs = getCollection(db, collection);

        if (indexDescriptors != null) {
            for (Map<String, Object> descriptor : indexDescriptors) {
                IndexDefinition def = IndexDefinition.fromIndexMap(descriptor);
                if (isDefaultIdDefinition(def)) {
                    continue; // the store already carries its own unique _id_ index
                }
                store.addIndex(def, docs);
            }
        }

        // addIndex() above seeds only the SECONDARY indexes; the store's built-in unique _id_ index
        // (the isDefaultIdDefinition skip) is created empty and, from here on, maintained only
        // incrementally by onInsert/onUpdate/onRemove. A rebuild over an already-populated
        // collection (createIndex/dropIndexes/rename/commit/drop all force one via
        // invalidateIndexStore) must therefore seed the _id_ index from the current documents too -
        // otherwise every _id equality lookup (findById, messaging's lock-then-refetch) would
        // silently return nothing for documents that existed before the rebuild.
        store.seedIdIndex(docs);

        return store;
    }

    /**
     * True for the default, driver-generated {@code {_id: 1}} descriptor every collection carries
     * in {@link #getIndexes} (name {@code "_id_"}, not unique - see {@link #getIndexes}). The
     * {@link CollectionIndexStore} already has its own unique {@code _id_} index built in, so this
     * redundant descriptor must be skipped when seeding a store from {@link #getIndexes}, or
     * {@code _id} lookups would plan against two competing definitions for the same field.
     */
    private static boolean isDefaultIdDefinition(IndexDefinition def) {
        return def.fields().size() == 1 && "_id".equals(def.fields().get(0));
    }

    /**
     * Drops the persistent index store for {@code db.collection}, if any. The next
     * {@link #getIndexStore} call rebuilds it from whatever indexes/documents exist at that point.
     * Used for structural changes a store cannot patch incrementally: an index being added/removed,
     * a collection/database drop, a collection rename, or a transaction commit replacing a
     * collection's document list wholesale (see each call site's own comment for why a full rebuild
     * is the right, and cheap-enough, answer there).
     */
    /**
     * True when {@code db.collection}'s store was invalidated (per-key epoch) or ANY store was
     * dropped wholesale (drop epoch) since the caller sampled both values before its
     * {@link #buildIndexStore} snapshot - i.e. when that snapshot may predate a concurrent
     * mutation and must not be published (#290).
     */
    private boolean indexStoreEpochMovedSince(String key, Long epochBefore, long dropEpochBefore) {
        return !java.util.Objects.equals(epochBefore, indexStoreEpochByCollection.get(key))
                || dropEpochBefore != indexStoreDropEpoch.get();
    }

    private void invalidateIndexStore(String db, String collection) {
        String key = db + "." + collection;
        // Bump BEFORE the remove: a lock-free builder (see getIndexStore, #290) re-reads this
        // epoch at publish time, so with this ordering its publish either happens after the bump
        // (epoch check refuses it) or before it (this remove discards it) - a pre-mutation
        // snapshot can never outlive this invalidate either way.
        indexStoreEpochByCollection.merge(key, 1L, Long::sum);
        indexStoreByCollection.remove(key);
    }

    /**
     * Executes a non-{@link IndexPlanner.FullScan} plan against {@code store}, returning the
     * candidate documents (never {@code null} - see {@link #getDataFromIndex} for the null/empty
     * distinction). {@link IndexPlanner.InUnion} results are deduplicated by reference identity,
     * since a repeated {@code $in} value produces the same key twice.
     */
    private List<Map<String, Object>> executeIndexPlan(CollectionIndexStore store, IndexPlanner.IndexPlan plan) {
        if (plan instanceof IndexPlanner.EqualityLookup eq) {
            return store.equalityLookup(eq.def().name(), eq.key());
        }
        if (plan instanceof IndexPlanner.RangeScan rs) {
            List<Map<String, Object>> result = new ArrayList<>();
            Iterator<Map<String, Object>> it = store.rangeScan(rs.def().name(), rs.from(), rs.fromInclusive(),
                    rs.to(), rs.toInclusive(), rs.descending());
            while (it.hasNext()) {
                result.add(it.next());
            }
            return result;
        }
        if (plan instanceof IndexPlanner.InUnion in) {
            List<Map<String, Object>> result = new ArrayList<>();
            Set<Map<String, Object>> seen = Collections.newSetFromMap(new IdentityHashMap<>());
            for (IndexKey key : in.keys()) {
                for (Map<String, Object> doc : store.equalityLookup(in.def().name(), key)) {
                    if (seen.add(doc)) {
                        result.add(doc);
                    }
                }
            }
            return result;
        }
        // FullScan - the caller (getDataFromIndex) never invokes this method for that case, but
        // stay defensive rather than throw.
        return null;
    }

    /**
     * Index-backed sort eligibility + iterator construction (Phase B1, Task 6). Tries every index
     * definition and returns an iterator over the first one whose fields, in declaration order,
     * cover {@code sort} as a prefix (see {@link #sortScanDirection}) AND for which {@code
     * filterPlan} is either {@link IndexPlanner.FullScan} (no index narrowed the filter, so this
     * index's full ordered range stands in for "every document", just visited in index order) or
     * itself targets that very index (an {@link IndexPlanner.EqualityLookup} or
     * {@link IndexPlanner.RangeScan} whose {@code def()} is the same object as the candidate -
     * both are derived from the very same {@code defs} collection, so reference equality is exact,
     * not approximate). Returns {@code null} when no index qualifies - the caller must fall back
     * to the existing {@code List.sort} path unchanged.
     *
     * <p>{@link IndexPlanner.InUnion} is deliberately never fused with a sort here: a union of
     * point lookups on possibly-scattered keys is not a single contiguous index-order range, so a
     * candidate index only reachable via an {@code InUnion} filter plan is skipped in favor of the
     * next candidate (or the fallback, if none qualifies) rather than mixing orders.
     *
     * <p>The returned iterator yields every document in the chosen index (or index range) in the
     * exact order {@code find} must apply {@code matchesQuery} against - callers still run the
     * full predicate per document; this method only ever narrows WHERE/WHAT ORDER documents are
     * read from, matching the {@link IndexPlanner} candidate-prefilter invariant.
     */
    private Iterator<Map<String, Object>> planIndexOrderedIterator(CollectionIndexStore store,
            Collection<IndexDefinition> defs, IndexPlanner.IndexPlan filterPlan, Map<String, Object> sort) {
        for (IndexDefinition def : defs) {
            Boolean descending = sortScanDirection(def, sort);
            if (descending == null) {
                continue;
            }

            if (filterPlan instanceof IndexPlanner.FullScan) {
                return store.orderedScan(def.name(), descending);
            }
            if (filterPlan instanceof IndexPlanner.EqualityLookup eq && eq.def() == def) {
                return store.equalityLookup(def.name(), eq.key()).iterator();
            }
            if (filterPlan instanceof IndexPlanner.RangeScan rs && rs.def() == def) {
                return store.rangeScan(def.name(), rs.from(), rs.fromInclusive(), rs.to(), rs.toInclusive(), descending);
            }
        }
        return null;
    }

    /**
     * Whether {@code sort}'s fields, in iteration order, are a prefix of {@code def}'s fields -
     * and if so, whether the index must be walked forward ({@code false}) or in reverse
     * ({@code true}) to realize {@code sort}'s requested directions.
     *
     * <p>Every sort field must line up positionally with {@code def.fields()} starting at index 0
     * (a genuine prefix, not an arbitrary subset), and every field's direction relationship to the
     * index's own direction must agree across the whole prefix - either every sort field matches
     * its index field's direction exactly (forward scan), or every one is the exact opposite
     * (reverse scan). A mixed prefix (e.g. field 1 matches but field 2 is reversed) cannot be
     * realized by a single directional scan of one index and returns {@code null}, same as any
     * other disqualifying shape (sort longer than the index, a field name mismatch, or a
     * non-1/-1 direction value).
     *
     * @return {@code Boolean.FALSE} for a forward (ascending index-order) scan, {@code
     *         Boolean.TRUE} for a reverse scan, or {@code null} if {@code def} cannot serve
     *         {@code sort} at all
     */
    private static Boolean sortScanDirection(IndexDefinition def, Map<String, Object> sort) {
        List<String> indexFields = def.fields();
        if (sort.size() > indexFields.size()) {
            return null;
        }

        Integer relation = null; // +1: sort direction matches the index's own direction; -1: exact reverse
        int i = 0;
        for (Map.Entry<String, Object> e : sort.entrySet()) {
            if (!indexFields.get(i).equals(e.getKey())) {
                return null;
            }
            if (!(e.getValue() instanceof Number)) {
                return null;
            }
            int sortDir = ((Number) e.getValue()).intValue();
            if (sortDir != 1 && sortDir != -1) {
                return null;
            }

            int indexDir = def.direction(indexFields.get(i));
            int rel = (sortDir == indexDir) ? 1 : -1;
            if (relation == null) {
                relation = rel;
            } else if (!relation.equals(rel)) {
                return null;
            }
            i++;
        }
        return relation != null && relation == -1;
    }

    /**
     * The collations of the indexes of one command, refused as mongod does: an empty one is refused, {@code {locale: "simple"}} is not stored. An index of a dump or of
     * the primary is built with the collation it has; an unknown locale in it is logged and behaves as before.
     */
    private List<IndexRequest> checkIndexCollations(String db, String collection, List<IndexRequest> requests) throws MorphiumDriverException {
        List<IndexRequest> checked = new ArrayList<>(requests.size());

        for (IndexRequest request : requests) {
            Object collation = request.options() == null ? null : request.options().get("collation");

            if (collation != null && asReceived.get()) {
                if (collation instanceof Map<?, ?> map && !CollationRules.knownLocale(map.get("locale")) && unknownLocaleLogged.compareAndSet(false, true)) {
                    log.warn("The index of {}.{} has a collation locale that MongoDB does not know, it is taken as it is", db, collection);
                }
            } else if (collation != null) {
                if (collation instanceof Map<?, ?> map && map.isEmpty()) {
                    MorphiumDriverException ex = new MorphiumDriverException("An index collation must not be empty");
                    ex.setMongoCode(2);
                    throw ex;
                }

                CollationRules.check(collation);

                if (collation instanceof Map<?, ?> map && "simple".equals(map.get("locale"))) {
                    Map<String, Object> options = new LinkedHashMap<>(request.options());
                    options.remove("collation");
                    request = new IndexRequest(request.key(), options);
                }
            }

            checked.add(request);
        }

        return checked;
    }

    /**
     * The hint of a command or of a statement, refused as mongod does (MOR-110). The engine chooses its index itself, a hint changes no plan. Checked in the order of
     * mongod: collation, filter, hint.
     *
     * @param hint   as given; null stands for an explicit null, a caller without a hint does not call this
     * @param upsert an upsert creates the collection, so its hint has to name an index also when there is no collection yet
     * @throws MorphiumDriverException 2 for a hint that names no index, 9 for one that is no index name and no key
     */
    @SuppressWarnings("unchecked")
    public void checkHint(String db, String collection, Object hint, Object collation, Object filter, boolean upsert) throws MorphiumDriverException {
        CollationRules.check(collation);

        if (filter instanceof Map<?, ?> map) {
            FilterSyntax.check(map);
        }

        if (!(hint instanceof String || hint instanceof Map)) {
            throw hintError(9, "Hint must be a string or an object");
        }

        if (FilterSyntax.containsText(filter)) {
            throw hintError(2, "$text queries cannot be hinted");
        }

        if (hint instanceof Map<?, ?> key) {
            if (key.isEmpty()) {
                return;
            }

            if (key.containsKey("$natural")) {
                if (key.size() != 1 || !(key.get("$natural") instanceof Number n) || Math.abs(n.doubleValue()) != 1) {
                    throw hintError(2, "bad $natural hint");
                }

                return;
            }
        }

        if (!collectionExistsRaw(db, collection)) {
            if (!upsert) {
                return;
            }
        } else if (hintNamesIndex(indexesForRead(db, collection), hint)) {
            return;
        }

        throw hintError(2, "error processing query: planner returned error :: caused by :: hint provided does not correspond to an existing index");
    }

    /** the hints of an explained command or of its statements */
    private void checkExplainedHints(String db, String collection, Map<String, Object> command) throws MorphiumDriverException {
        if (command.containsKey("hint")) {
            Object filter = command.containsKey("find") ? command.get("filter")
                            : command.containsKey("aggregate") ? leadingMatchOf((List<?>) command.get("pipeline")) : command.get("query");
            checkHint(db, collection, command.get("hint"), null, filter, Boolean.TRUE.equals(command.get("upsert")));
        }

        for (String statements : List.of("updates", "deletes")) {
            if (command.get(statements) instanceof List<?> list) {
                for (Object o : list) {
                    if (o instanceof Map<?, ?> statement && statement.containsKey("hint")) {
                        checkHint(db, collection, statement.get("hint"), null, statement.get("q"), Boolean.TRUE.equals(statement.get("upsert")));
                    }
                }
            }
        }
    }

    /** the filter of a first {@code $match}, or null */
    private static Object leadingMatchOf(List<?> pipeline) {
        return pipeline != null && !pipeline.isEmpty() && pipeline.get(0) instanceof Map<?, ?> stage ? stage.get("$match") : null;
    }

    /** whether a command asks for the reverse natural order */
    public static boolean isReverseNatural(Object hint) {
        return hint instanceof Map<?, ?> key && key.get("$natural") instanceof Number n && n.doubleValue() == -1;
    }

    private static MorphiumDriverException hintError(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    /** by name, or by the key with the same fields in the same order and direction; a hidden index is not there, a text index only by name */
    private static boolean hintNamesIndex(List<Map<String, Object>> indexes, Object hint) {
        // the _id index is always there, mongod calls it _id_
        if ("_id_".equals(hint) || hint instanceof Map<?, ?> id && id.size() == 1 && id.get("_id") instanceof Number n && n.doubleValue() == 1) {
            return true;
        }

        for (Map<String, Object> index : indexes) {
            Map<?, ?> options = index.get("$options") instanceof Map<?, ?> o ? o : Map.of();

            if (Boolean.TRUE.equals(options.get("hidden"))) {
                continue;
            }

            if (hint instanceof String name) {
                if (name.equals(options.get("name"))) {
                    return true;
                }
            } else if (sameIndexKey((Map<?, ?>) hint, index)) {
                return true;
            }
        }

        return false;
    }

    private static boolean sameIndexKey(Map<?, ?> hint, Map<String, Object> index) {
        var fields = hint.entrySet().iterator();

        for (var entry : index.entrySet()) {
            if (entry.getKey().startsWith("$")) {
                continue;
            }

            if ("text".equals(entry.getValue()) || !fields.hasNext()) {
                return false;
            }

            var field = fields.next();
            boolean sameDirection = entry.getValue() instanceof Number a && field.getValue() instanceof Number b
                                    ? a.doubleValue() == b.doubleValue() : java.util.Objects.equals(entry.getValue(), field.getValue());

            if (!entry.getKey().equals(field.getKey()) || !sameDirection) {
                return false;
            }
        }

        return !fields.hasNext();
    }

    /**
     * {@code $text} rewrite shared by {@link #find}, {@link #findAggregationInput} and count: {@code {$text: {$search: "...", ...}}}, at the top or inside {@code $and} and
     * {@code $or}, becomes the internal {@code $textSearch} form {@link QueryHelper} evaluates (with the collection's text-index fields resolved). Any other query is
     * returned as is. The shape of {@code $text} is checked by {@link FilterSyntax}.
     *
     * @throws MorphiumDriverException 27 without a text index
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> rewriteTextSearch(String db, String collection, Map<String, Object> query) throws MorphiumDriverException {
        if (!FilterSyntax.containsText(query)) {
            return query;
        }

        Map<String, Object> newQuery = new LinkedHashMap<>(query);

        for (String key : new String[] {"$and", "$or"}) {
            if (newQuery.get(key) instanceof List<?> list) {
                List<Object> rewritten = new ArrayList<>(list.size());

                for (Object sub : list) {
                    rewritten.add(sub instanceof Map ? rewriteTextSearch(db, collection, (Map<String, Object>) sub) : sub);
                }

                newQuery.put(key, rewritten);
            }
        }

        if (newQuery.remove("$text") instanceof Map<?, ?> text) {
            List<String> textFields = getTextIndexFields(db, collection);

            if (textFields.isEmpty()) {
                MorphiumDriverException ex = new MorphiumDriverException("text index required for $text query");
                ex.setMongoCode(27);
                ex.setMongoReason("IndexNotFound");
                throw ex;
            }

            Map<String, Object> options = (Map<String, Object>) text;
            String search = String.valueOf(options.get("$search"));

            if (search.isEmpty()) {
                // no word, no document
                newQuery.put("$alwaysFalse", 1);
            } else {
                newQuery.put("$textSearch", Doc.of("search", search, "fields", textFields,
                             "caseSensitive", options.getOrDefault("$caseSensitive", false),
                             "diacriticSensitive", options.getOrDefault("$diacriticSensitive", false)));
            }
        }

        return newQuery;
    }

    /**
     * Index-backed candidate selection for a whole filter, shared by {@link #find} and
     * {@link #findAggregationInput}: a plain filter goes straight to {@link #getDataFromIndex};
     * {@code $and} takes the first sub-query an index can answer (one indexable conjunct is enough
     * to narrow the candidates); {@code $or} unions the per-branch lookups, but only if EVERY
     * branch is indexable - otherwise a non-indexable branch's matches would be missed. Same
     * null/empty contract as {@link #getDataFromIndex}: {@code null} means "no index consulted,
     * scan the collection", a non-null (possibly empty) list is the complete candidate set.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> selectIndexCandidates(String db, String collection, Map<String, Object> query,
            Map<String, Object> collation)
    throws MorphiumDriverException {
        // NOTE: dotted query keys (e.g. "meta.source" or "stringMap.key1") are matched as-is
        // against the stored documents. Query and stored field names are both produced by the
        // Morphium mapper, so they already share the same casing. A previous camelCase->snake_case
        // rewrite of the first path segment broke any field whose stored name is not snake_case
        // (e.g. upper-case field names), turning the query key into a non-existent path.

        // an _id equality next to $and/$or is a condition of its own that every match meets: its index lookup is enough
        if (query.containsKey("_id") && (query.containsKey("$and") || query.containsKey("$or"))) {
            List<Map<String, Object>> byId = getDataFromIndex(db, collection, Doc.of("_id", query.get("_id")), collation, true);

            if (byId != null) {
                return byId;
            }
        }

        if (query.containsKey("$and")) {
            // and complex query handling ?!?!?
            List<Map<String, Object>> m = (List<Map<String, Object>>) query.get("$and");

            if (m != null && !m.isEmpty()) {
                for (Map<String, Object> subquery : m) {
                    List<Map<String, Object>> dataFromIndex = getDataFromIndex(db, collection, subquery, collation, false);

                    // one and-query result is enough to find candidates!
                    if (dataFromIndex != null) {
                        return dataFromIndex;
                    }
                }
            }

            return null;
        }

        if (query.containsKey("$or")) {
            List<Map<String, Object>> m = (List<Map<String, Object>>) query.get("$or");
            if (m == null) {
                return null;
            }

            // For $or queries, using index candidates is only safe if ALL branches can be served
            // by an index, otherwise we would miss matches from non-indexable branches.
            List<Map<String, Object>> collected = new ArrayList<>();
            // A document satisfying more than one $or branch is returned - as the same live
            // doc reference - by each branch's index lookup; dedup by identity so it ends up
            // in the result exactly once, same as IndexPlanner.InUnion does for repeated $in
            // values (see executeIndexPlan).
            Set<Map<String, Object>> seen = Collections.newSetFromMap(new IdentityHashMap<>());

            for (Map<String, Object> subquery : m) {
                List<Map<String, Object>> dataFromIndex = getDataFromIndex(db, collection, subquery, collation, false);

                if (dataFromIndex == null) {
                    return null; // fall back to full scan for correctness
                }

                for (Map<String, Object> doc : dataFromIndex) {
                    if (seen.add(doc)) {
                        collected.add(doc);
                    }
                }
            }

            return collected;
        }

        return getDataFromIndex(db, collection, query, collation, true);
    }

    /**
     * The input of an aggregation pipeline (#375): the documents its leading {@code $match} selects
     * - or the whole collection when there is none - as deep copies the pipeline may mutate freely,
     * plus how they were found. {@code stage} is {@code IXSCAN} when {@link #selectIndexCandidates}
     * narrowed the candidates through an index and {@code COLLSCAN} otherwise; {@code docsExamined}
     * is the number of stored documents the filter was evaluated against.
     */
    public record AggregationInput(List<Map<String, Object>> documents, String stage, long docsExamined) {}

    /**
     * Pipeline input for {@link InMemAggregator} (#375). {@code aggregate()} used to materialize
     * the whole collection through a filterless {@code find()} and then run every stage, including
     * a leading {@code $match}, over the copies - so an aggregation with an indexed {@code $match}
     * cost the same as one without any, ~60x the equivalent {@code find}. A leading {@code $match}
     * is the one stage that still sees the stored documents, so it is answered here the way
     * {@code find}/{@code count} answer their filter: {@link #selectIndexCandidates} picks the
     * candidates (index-planned, {@code null} = scan), {@link CompiledQuery} - the same matcher the
     * aggregator's {@code $match} stage uses - filters them, and only the matches are deep-copied.
     * Counts against {@code fullScans}/{@code indexHits} like a find does, but does not log its own
     * slow-query line: the aggregate-level log
     * ({@link #recordAggregateSlowQueryIfNeeded}) reports the returned stage/docsExamined instead.
     *
     * @param leadingMatch the leading {@code $match}'s filter, or {@code null}/empty for "everything"
     * @param collation    the aggregation's collation in wire form, or {@code null}
     */
    public AggregationInput findAggregationInput(String db, String collection, Map<String, Object> leadingMatch,
            Map<String, Object> collation) throws MorphiumDriverException {
        return findAggregationInput(db, collection, leadingMatch, collation, false);
    }

    /** The stand-in of a document for a stage that only counts its input (#355): it has no content and is never changed. */
    private static final Map<String, Object> EMPTY_DOCUMENT = Collections.emptyMap();

    /**
     * @param countOnly the stages after the leading {@code $match} only count their input (see {@code InMemAggregator#countsOnly}): the documents are not copied, the
     *                  input is one empty stand-in for each match, which is all that such a stage reads
     */
    public AggregationInput findAggregationInput(String db, String collection, Map<String, Object> leadingMatch,
            Map<String, Object> collation, boolean countOnly) throws MorphiumDriverException {
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.readLock().lock();
        try {
            Map<String, Object> query = leadingMatch == null ? Doc.of() : leadingMatch;
            CollationRules.check(collation);
            FilterSyntax.check(query, FilterSyntax.Context.AGGREGATION);

            if (GeoMatching.containsNear(query)) {
                throw GeoMatching.nearInAggregation();
            }

            query = rewriteTextSearch(db, collection, query);

            if (!collectionExistsRaw(db, collection)) {
                CompiledQuery.compile(query, collation); // checks the filter, see find()
                return new AggregationInput(new ArrayList<>(), "COLLSCAN", 0);
            }
            List<Map<String, Object>> candidates = query.isEmpty() ? null : selectIndexCandidates(db, collection, query, collation);
            List<Map<String, Object>> source;
            String stage;

            if (candidates == null) {
                source = existingCollection(db, collection);
                if (source == null) {
                    source = new ArrayList<>();
                }
                fullScans++;
                stage = "COLLSCAN";
            } else {
                source = candidates;
                indexHits++;
                stage = "IXSCAN";
            }

            CompiledQuery compiledQuery = CompiledQuery.compile(query, collation);

            if (countOnly) {
                int matches = 0;

                for (Map<String, Object> o : source) {
                    if (compiledQuery.matches(o)) {
                        matches++;
                    }
                }

                return new AggregationInput(Collections.nCopies(matches, EMPTY_DOCUMENT), stage, source.size());
            }

            List<Map<String, Object>> documents = new ArrayList<>();

            for (Map<String, Object> o : source) {
                if (!compiledQuery.matches(o)) {
                    continue;
                }

                // Same hand-over as find() without a projection: the pipeline must never touch the
                // stored documents, and _id is surfaced as MorphiumId.
                Map<String, Object> copy = deepCopyDocWithRetry(o);

                if (copy.get("_id") instanceof ObjectId) {
                    copy.put("_id", new MorphiumId((ObjectId) copy.get("_id")));
                }

                documents.add(copy);
            }

            return new AggregationInput(documents, stage, source.size());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * #355: the first stage of a pipeline is a {@code $group}: it only READS the stored documents and returns new ones, so it runs over the stored documents
     * themselves under the read lock, with no deep copy of the collection first. What it returns is copied before the lock is given back, because an accumulator
     * ({@code $push}, {@code $first}, {@code $$ROOT}) may hold on to a value of a stored document.
     *
     * <p>Each document is what the copying path hands to the stage, for the one difference the copy has: {@code _id} is a {@code MorphiumId} where it is stored as an
     * {@code ObjectId}. Only such a document is copied (its top level), every other one is passed as it is stored.
     *
     * @param stage the stage, applied to the matching documents (it must not change them)
     */
    public AggregationInput aggregateOverStoredDocuments(String db, String collection, Map<String, Object> leadingMatch, Map<String, Object> collation,
            java.util.function.UnaryOperator<List<Map<String, Object>>> stage) throws MorphiumDriverException {
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.readLock().lock();

        try {
            Map<String, Object> query = leadingMatch == null ? Doc.of() : leadingMatch;
            CollationRules.check(collation);
            FilterSyntax.check(query, FilterSyntax.Context.AGGREGATION);

            if (GeoMatching.containsNear(query)) {
                throw GeoMatching.nearInAggregation();
            }

            query = rewriteTextSearch(db, collection, query);

            if (!collectionExistsRaw(db, collection)) {
                CompiledQuery.compile(query, collation); // checks the filter, see find()
                return new AggregationInput(stage.apply(new ArrayList<>()), "COLLSCAN", 0);
            }

            List<Map<String, Object>> candidates = query.isEmpty() ? null : selectIndexCandidates(db, collection, query, collation);
            List<Map<String, Object>> source;
            String stageName;

            if (candidates == null) {
                source = existingCollection(db, collection);

                if (source == null) {
                    source = new ArrayList<>();
                }

                fullScans++;
                stageName = "COLLSCAN";
            } else {
                source = candidates;
                indexHits++;
                stageName = "IXSCAN";
            }

            CompiledQuery compiledQuery = CompiledQuery.compile(query, collation);
            // the matches of the stored documents themselves, the stage sees them as the copies would be
            List<Map<String, Object>> matching = new ArrayList<>();

            for (Map<String, Object> o : source) {
                if (compiledQuery.matches(o)) {
                    matching.add(o.get("_id") instanceof ObjectId ? withMorphiumId(o) : o);
                }
            }

            List<Map<String, Object>> result = stage.apply(matching);
            List<Map<String, Object>> copies = new ArrayList<>(result.size());

            for (Map<String, Object> r : result) {
                copies.add(deepCopyDocWithRetry(r));
            }

            return new AggregationInput(copies, stageName, source.size());
        } finally {
            lock.readLock().unlock();
        }
    }

    /** the top level of a stored document with its ObjectId as the MorphiumId the pipelines work with; nested values are shared, the stage only reads */
    private static Map<String, Object> withMorphiumId(Map<String, Object> stored) {
        Map<String, Object> view = new LinkedHashMap<>(stored);
        view.put("_id", new MorphiumId((ObjectId) stored.get("_id")));
        return view;
    }

    /**
     * The {@code $geoNear} stage (GH-401): the documents that match its query and are in its distance range, nearest
     * first, as copies with the distance in them. Always the first stage, so it reads the stored documents.
     */
    AggregationInput geoNear(String db, String collection, Map<String, Object> params, Map<String, Object> collation)
    throws MorphiumDriverException {
        GeoMatching.Stage stage = new GeoMatching.Stage(params);
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.readLock().lock();

        try {
            if (!collectionExistsRaw(db, collection)) {
                throw updateError(26, "$geoNear needs a collection to run, but " + db + "." + collection + " does not exist");
            }

            CollationRules.check(collation);
            FilterSyntax.check(stage.query, FilterSyntax.Context.AGGREGATION);
            CompiledQuery compiledQuery = CompiledQuery.compile(stage.query, collation);
            List<Map<String, Object>> matching = new ArrayList<>();
            List<Map<String, Object>> stored = getCollection(db, collection);

            for (Map<String, Object> o : stored) {
                if (compiledQuery.matches(o)) {
                    matching.add(o);
                }
            }

            List<Map<String, Object>> documents = stage.run(matching, indexesForRead(db, collection), db + "." + collection, o -> {
                Map<String, Object> copy = deepCopyDocWithRetry(o);

                if (copy.get("_id") instanceof ObjectId id) {
                    copy.put("_id", new MorphiumId(id));
                }

                return copy;
            });
            fullScans++;
            return new AggregationInput(documents, "GEO_NEAR", stored.size());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Candidate selection for {@code find}/{@code count}: consults the collection's persistent
     * {@link CollectionIndexStore} (see {@link #getIndexStore} - built once, then maintained
     * incrementally by every write path, never rebuilt here) and plans {@code query} via
     * {@link IndexPlanner} against its definitions. Only for a non-{@link IndexPlanner.FullScan}
     * plan does this actually execute against the store's data.
     *
     * <p><b>The single place the null/empty distinction is encoded</b> (per the invariant
     * documented on {@link IndexPlanner}): this method returns {@code null} to mean "no index
     * available - the caller must scan the whole collection", and a possibly-<em>empty</em>
     * non-null {@link List} to mean "an index was consulted and this is the full, correct
     * candidate set" - including the empty list, which callers must treat as the final (empty)
     * result and must NOT reinterpret as "index couldn't help, fall back to a full scan". That
     * reinterpretation was the driver's original bug: a plan result is a conservative prefilter
     * (see {@link IndexPlanner}'s class Javadoc), so an empty prefilter can only mean the true
     * result is also empty - scanning the rest of the collection could never find more.
     */
    private List<Map<String, Object>> getDataFromIndex(String db, String collection, Map<String, Object> query,
            Map<String, Object> collation, boolean allowIdOnlyLookup) throws MorphiumDriverException {
        CollectionIndexStore store = getIndexStore(db, collection);
        // planningDefinitions(), not definitions(): a multikey index holds each array as ONE key,
        // so a scalar lookup key never matches and the prefilter would come back empty - which
        // the contract above then takes as the authoritative (empty) result (#289).
        Collection<IndexDefinition> defs = store.planningDefinitions();
        IndexPlanner.IndexPlan plan = planQuery(defs, query, collation, allowIdOnlyLookup);
        if (plan instanceof IndexPlanner.FullScan) {
            return null;
        }

        return executeIndexPlan(store, plan);
    }

    /**
     * The plan for a query against the plannable index definitions.
     * <p>
     * <b>A query with a real collation is never answered by an index (MOR-196):</b> the plan is a {@link IndexPlanner.FullScan}
     * whenever {@link #hasCollation} says so, on an indexed field and on {@code _id} alike. An empty collation map and
     * {@code {locale: "simple"}} compare binary like no collation and are not a collation here (MOR-197). The index keys of this driver
     * are compared binary; the matcher applies the collation afterwards and cannot bring back the documents a binary
     * prefilter left out ({@code {s: "a"}} with {@code {locale: "en", strength: 2}} over "a" and "A" returned one
     * document). That also holds for an index that was created with the very collation of the query: its keys are
     * not collation keys either, so no index can answer such a query today. The price is a collection scan for every
     * query with a collation, on PoppyDB as well, which runs this code. {@code @Collation} on an entity and the locale
     * of an {@code @Index} do not put a collation into a query; only {@code Query.setCollation} and the collation of a
     * command do.
     * <p>
     * Without a collation and with more than one plannable index this is {@link IndexPlanner#plan} unchanged. When only
     * the built-in _id index is plannable, a plain top-level {@code _id} equality ({@code {_id: v}} or
     * {@code {_id: v, other: ...}}) is still worth using the index for, and so are {@code $eq}, {@code $in} and ranges on
     * {@code _id} (MOR-229): the documents then come in the order of the _id, as mongod answers them. $ne/$nin, $and/$or
     * subqueries, document or list values and null keep scanning.
     */
    private static IndexPlanner.IndexPlan planQuery(Collection<IndexDefinition> defs, Map<String, Object> query,
            Map<String, Object> collation, boolean allowIdOnlyLookup) {
        if (query == null || query.isEmpty() || defs == null || defs.isEmpty()) {
            return IndexPlanner.FullScan.INSTANCE;
        }
        if (hasCollation(collation)) {
            return IndexPlanner.FullScan.INSTANCE;
        }
        if (defs.size() <= 1 && !idOnlyLookupAllowed(defs, query, allowIdOnlyLookup)) {
            return IndexPlanner.FullScan.INSTANCE;
        }
        return IndexPlanner.plan(query, defs);
    }

    /**
     * Whether a query runs under a collation, for every place that decides between an index and the scan
     * ({@link #planQuery} and the sort taken from an index in {@code find}). It is
     * {@code QueryHelper.getCollator(collation) != null}: null, an empty map and {@code {locale: "simple"}}
     * compare binary like mongod and may use an index (MOR-197).
     */
    private static boolean hasCollation(Map<String, Object> collation) {
        return QueryHelper.getCollator(collation) != null;
    }

    private static boolean idOnlyLookupAllowed(Collection<IndexDefinition> defs, Map<String, Object> query,
            boolean allowIdOnlyLookup) {
        if (!allowIdOnlyLookup || defs.size() != 1) {
            return false;
        }
        IndexDefinition def = defs.iterator().next();
        if (def.fields().size() != 1 || !"_id".equals(def.fields().get(0))) {
            return false;
        }
        Object idValue = query.get("_id");
        if (idValue instanceof Map<?, ?> condition) {
            return indexedIdCondition(condition);
        }
        return idValue != null && !(idValue instanceof List);
    }

    /** MOR-229: whether an operator map on {@code _id} is one the index answers: {@code $eq}, {@code $in} or one or two range bounds, of plain values */
    private static boolean indexedIdCondition(Map<?, ?> condition) {
        if (condition.isEmpty() || condition.size() > 2) {
            return false;
        }

        for (Map.Entry<?, ?> e : condition.entrySet()) {
            Object operand = e.getValue();

            if ("$in".equals(e.getKey()) && condition.size() == 1 && operand instanceof List<?> list) {
                return list.stream().noneMatch(v -> v instanceof Map || v instanceof List || v instanceof java.util.regex.Pattern);
            }

            boolean plain = operand != null && !(operand instanceof Map || operand instanceof List || operand instanceof java.util.regex.Pattern);

            if ("$eq".equals(e.getKey()) && condition.size() == 1) {
                return plain;
            }

            if (!plain || !("$gt".equals(e.getKey()) || "$gte".equals(e.getKey()) || "$lt".equals(e.getKey()) || "$lte".equals(e.getKey()))) {
                return false;
            }
        }

        // two bounds of the same side are not one range
        return condition.size() == 1 || (condition.containsKey("$gt") || condition.containsKey("$gte"))
               && (condition.containsKey("$lt") || condition.containsKey("$lte"));
    }

    /**
     * Overload taking the collation in its raw wire-document form, which is what
     * {@link QueryHelper#getCollator} consumes (locale as String, strength as number,
     * caseFirst as its mongo text). Callers holding a parsed request document - notably PoppyDB's
     * command fast path (#252) - can pass it straight through. Since MOR-197
     * {@link Collation#toQueryObject()} emits that wire form as well.
     */
    public long countWithCollation(String db, String collection, Map<String, Object> query, Map<String, Object> collationMap, ReadPreference rp)
    throws MorphiumDriverException {
        return countInternal(db, collection, query, collationMap, rp);
    }

    public long count(String db, String collection, Map<String, Object> query, Collation collation, ReadPreference rp)
    throws MorphiumDriverException {
        return countInternal(db, collection, query, collation == null ? null : collation.toQueryObject(), rp);
    }

    private long countInternal(String db, String collection, Map<String, Object> query, Map<String, Object> collation, ReadPreference rp)
    throws MorphiumDriverException {
        // Acquire read lock for thread-safe iteration
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.readLock().lock();
        long __slowQueryStartNanos = System.nanoTime();
        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            CollationRules.check(collation);

            if (query != null) {
                FilterSyntax.check(query);
            }

            List<Map<String, Object>> existing = existingCollection(db, collection);
            if (existing == null) {
                // mongod counts 0 here, with a $text as well
                if (!FilterSyntax.containsText(query)) {
                    CompiledQuery.compile(query, collation); // checks the filter, see find()
                }
                fullScans++;
                recordSlowQueryIfNeeded(db, collection, query, "COLLSCAN", 0,
                        (System.nanoTime() - __slowQueryStartNanos) / 1_000_000);
                return 0;
            }
            if (query == null || query.isEmpty()) {
                // Consistent with find(): an empty query counts as a full scan (even though
                // size() is O(1) here, the counter tracks "no index consulted", not cost).
                fullScans++;
                long __size = existing.size();
                recordSlowQueryIfNeeded(db, collection, query, "COLLSCAN", __size,
                        (System.nanoTime() - __slowQueryStartNanos) / 1_000_000);
                return __size;
            }

            // find() handles what a matcher alone cannot: the order of $near, and $text with its index
            if (GeoMatching.hasNear(query) || FilterSyntax.containsText(query)) {
                return find(db, collection, query, null, null, collation, 0, 0, true).size();
            }

            // Same null/empty candidate-selection reasoning as find() - see getDataFromIndex's
            // Javadoc: null means scan everything, a non-null (possibly empty) list is already
            // the final candidate set.
            List<Map<String, Object>> candidates = getDataFromIndex(db, collection, query, collation, true);
            List<Map<String, Object>> data;
            String __stage;
            if (candidates == null) {
                data = existing;
                fullScans++;
                __stage = "COLLSCAN";
            } else {
                data = candidates;
                indexHits++;
                __stage = "IXSCAN";
            }

            long cnt = 0;
            CompiledQuery compiledQuery = CompiledQuery.compile(query, collation);

            for (Map<String, Object> o : data) {
                if (compiledQuery.matches(o)) {
                    cnt++;
                }
            }

            recordSlowQueryIfNeeded(db, collection, query, __stage, data.size(),
                    (System.nanoTime() - __slowQueryStartNanos) / 1_000_000);
            return cnt;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long estimatedDocumentCount(String db, String collection, ReadPreference rp) throws MorphiumDriverException {
        List<Map<String, Object>> data = existingCollection(db, collection);
        return data == null ? 0 : data.size();
    }

    public List<Map<String, Object>> findByFieldValue(String db, String coll, String field, Object value)
    throws MorphiumDriverException {
        // Acquire read lock for thread-safe iteration
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, coll);
        lock.readLock().lock();
        try {
            List<Map<String, Object>> ret = new ArrayList<>();
            List<Map<String, Object>> data = existingCollection(db, coll);
            if (data == null) {
                return ret;
            }

            for (Map<String, Object> obj : data) {
                // MongoDB behavior: when searching for null, only match documents where field
                // exists and is null
                // Missing fields should not match null queries
                if (value == null) {
                    // For null value queries, field must exist and be null
                    if (obj.containsKey(field) && obj.get(field) == null) {
                        Map<String, Object> add = new HashMap<>(obj);

                        if (add.get("_id") instanceof ObjectId) {
                            add.put("_id", new MorphiumId((ObjectId) add.get("_id")));
                        }

                        ret.add(add);
                    }
                } else {
                    // For non-null value queries, field must exist and equal the value
                    if (obj.containsKey(field) && Objects.equals(obj.get(field), value)) {
                        Map<String, Object> add = new HashMap<>(obj);

                        if (add.get("_id") instanceof ObjectId) {
                            add.put("_id", new MorphiumId((ObjectId) add.get("_id")));
                        }

                        ret.add(add);
                    }
                }
            }

            return ret;
        } finally {
            lock.readLock().unlock();
        }
    }

    /** A direct method: the caller supplies the documents in the encoded form, they are stored as they are (see the class comment, #336). */
    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objs,
                                            Map<String, Object> wc) throws MorphiumDriverException {
        return insert(db, collection, objs, wc, true);
    }

    /**
     * Removes the working-list entries at the given (ascending) positions from both parallel
     * lists, keeping objs and their original-batch-index list aligned. Position-based on purpose:
     * removal by equality (the old removeAll) would also drop an equal-but-different document
     * elsewhere in the batch.
     */
    private static void removeWorkingListPositions(List<Map<String, Object>> objs, List<Integer> origIdx,
            List<Integer> positions) {
        for (int i = positions.size() - 1; i >= 0; i--) {
            int p = positions.get(i);
            objs.remove(p);
            origIdx.remove(p);
        }
    }

    /**
     * Number of documents an insert actually committed, derived from its writeErrors.
     * batchSize - writeErrors.size() is only right for unordered inserts; an ordered insert
     * stops at the first error, so everything after it was never attempted - the first error's
     * (original-batch) index IS the number of documents inserted before it.
     */
    public static int insertedCountFromWriteErrors(int batchSize, boolean ordered, List<Map<String, Object>> writeErrors) {
        if (writeErrors == null || writeErrors.isEmpty()) {
            return batchSize;
        }

        if (ordered) {
            return ((Number) writeErrors.get(0).get("index")).intValue();
        }

        return batchSize - writeErrors.size();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objs,
                                            Map<String, Object> wc, boolean ordered) throws MorphiumDriverException {
        checkMemoryWatermark();
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.writeLock().lock();
        List<Map<String, Object>> writeErrors;
        try {
            if (isTransactionInProgress() && isCapped(db, collection)) {
                throw notInTransaction("insert into a capped collection");
            }

            int errors = 0;
            // MOR-057: the collection keeps its own copy. A wire driver serialises the document, so a later update (or a change of the caller's map) cannot reach the other side;
            // the stored map used to be the caller's. The field order is kept, $addToSet compares documents with it.
            // Nesting depth first: the copy below and everything after it recurses over the document.
            List<Map<String, Object>> ownCopies = new ArrayList<>(objs.size());
            List<Integer> positions = new ArrayList<>(objs.size());
            List<Map<String, Object>> tooDeep = new ArrayList<>();

            for (int i = 0; i < objs.size(); i++) {
                if (nestedTooDeep(objs.get(i), null)) {
                    tooDeep.add(Doc.of("index", i, "code", 15, "errmsg", INSERT_TOO_DEEP));

                    if (ordered) {
                        break;
                    }
                } else {
                    ownCopies.add(copyOrdered(objs.get(i)));
                    positions.add(i);
                }
            }

            objs = ownCopies;
            writeErrors = new ArrayList<>();
            // Original batch position of each working-list entry, kept aligned with objs across
            // every removal below. writeErrors.index must refer to the CLIENT's batch - indexing
            // into the shrunken working list silently shifted every error reported after an
            // earlier loop had already removed a document.
            List<Integer> origIdx = positions;

            // BSON size gate (mongod parity, code 10334) - like the duplicate checks below:
            // ordered inserts throw, unordered ones report a per-document writeError
            List<Integer> oversizedPos = new ArrayList<>();

            for (int objIdx = 0; objIdx < objs.size(); objIdx++) {
                MorphiumDriverException tooBig = documentTooLarge(objs.get(objIdx), false);

                if (tooBig != null) {
                    if (ordered) {
                        throw tooBig;
                    }

                    writeErrors.add(Doc.of("index", origIdx.get(objIdx), "code", 10334, "errmsg", tooBig.getMessage()));
                    oversizedPos.add(objIdx);
                    errors++;
                }
            }

            removeWorkingListPositions(objs, origIdx, oversizedPos);

            // mongod creates no collection for an insert it refuses as a whole (MOR-223)
            if (objs.isEmpty() && (!tooDeep.isEmpty() || !writeErrors.isEmpty()) && existingCollection(db, collection) == null) {
                writeErrors.addAll(tooDeep);
                writeErrors.sort(Comparator.comparingInt(e -> (Integer) e.get("index")));
                return writeErrors;
            }

            // NO unique-index pre-check here anymore: CollectionIndexStore.onInsert (the loop
            // further down) is the single authority for uniqueness - committed-document conflicts
            // and intra-batch conflicts alike surface there as per-doc writeErrors, with mongod's
            // actual ordered semantics (stop at the first error) instead of the removed legacy
            // O(collection)-scan's skip-and-continue. The scan also re-implemented the index
            // membership rules (sparse/partialFilterExpression) separately from the store and got
            // the partial-filter half wrong: it exempted only the INCOMING document, so an
            // uncovered stored document still counted as a collision partner - a false E11000
            // mongod does not raise (review 2026-08-13).

            // Get collection once - used for capped eviction and the physical adds below
            var collectionData = getCollection(db, collection);
            // Fetch/build the persistent index store BEFORE any mutation of collectionData below -
            // see getIndexStore's lifecycle contract: a first-touch build must see the pre-insert
            // document list, or the later onInsert calls would double-count the new docs.
            CollectionIndexStore indexStore = getIndexStore(db, collection);

            // Check new objects for duplicate _ids against the committed documents via the
            // store's always-present unique _id_ index - an O(1) point lookup per document
            // instead of building a HashSet over the WHOLE collection on every insert call
            // (O(N) under the write lock, the dominant cost for single-document inserts into
            // large collections, e.g. messaging). At this point the index reflects exactly the
            // pre-insert document list (first-touch builds seed it via seedIdIndex, every write
            // path maintains it incrementally), and this loop never adds to it - so duplicates
            // BETWEEN documents of this same batch still only surface at onInsert below,
            // exactly as with the old snapshot-based check.
            List<Integer> idDuplicatePos = new ArrayList<>();
            CollectionValidator rule = validator(db, collection);

            for (int objIdx = 0; objIdx < objs.size(); objIdx++) {
                Map<String, Object> o = objs.get(objIdx);

                if (rule != null) {
                    // before the duplicate check: mongod reports an invalid duplicate as invalid
                    o.putIfAbsent("_id", new MorphiumId());
                    MorphiumDriverException invalid = validationError(rule, db, collection, null, o);

                    if (invalid != null) {
                        Map<String, Object> error = writeErrorOf(origIdx.get(objIdx), invalid);

                        if (ordered) {
                            // nothing from here on is inserted; reported like the too deep one, after an error of an earlier document
                            tooDeep.clear();
                            tooDeep.add(error);
                            objs.subList(objIdx, objs.size()).clear();
                            origIdx.subList(objIdx, origIdx.size()).clear();
                            break;
                        }

                        writeErrors.add(error);
                        idDuplicatePos.add(objIdx);
                        continue;
                    }
                }

                if (o.get("_id") != null && indexStore.containsId(o.get("_id"))) {
                    if (ordered) {
                        MorphiumDriverException duplicate = new MorphiumDriverException("Duplicate _id! " + o.get("_id"), null);
                        duplicate.setMongoCode(11000);
                        throw duplicate;
                    }
                    // mongod's shape: keyPattern/keyValue name the violated index and key, the
                    // message names the index - the write retry's own-_id reconciliation
                    // (InsertMongoCommand) reads exactly these fields
                    writeErrors.add(Doc.of(
                        "index", origIdx.get(objIdx),
                        "code", 11000,
                        "keyPattern", Doc.of("_id", 1),
                        "keyValue", Doc.of("_id", o.get("_id")),
                        "errmsg", "E11000 duplicate key error collection: " + db + "." + collection
                                  + " index: _id_ dup key: { _id: " + o.get("_id") + " }"
                    ));
                    idDuplicatePos.add(objIdx);
                    continue;
                }
                // #336: the type the decoder returns for an ObjectId, and the one store() generates
                o.putIfAbsent("_id", new MorphiumId());
            }
            removeWorkingListPositions(objs, origIdx, idDuplicatePos);
            // collectionData already retrieved above
            List<Map<String, Object>> insertedDocs = new ArrayList<>(objs.size());
            for (int objIdx = 0; objIdx < objs.size(); objIdx++) {
                Map<String, Object> o = objs.get(objIdx);
                try {
                    indexStore.onInsert(o);
                    markChanged();
                } catch (MorphiumDriverException ex) {
                    writeErrors.add(Doc.of(
                        "index", origIdx.get(objIdx),
                        "code", ex.getMongoCode() == null ? 11000 : ex.getMongoCode(),
                        "errmsg", ex.getMessage()
                    ));
                    if (ordered) {
                        break;
                    }
                    continue;
                }
                collectionData.add(o);
                insertedDocs.add(o);
                cappedOnInsert(db, collection, o);
                ttlEnqueue(db, collection, o);

                if (currentTransaction.get() != null) {
                    logChange(currentTransaction.get(), new PendingNotification(db, collection, "insert", o));
                }
            }
            objs = insertedDocs;
            List<Map<String, Object>> evicted = evictCapped(db, collection, collectionData, indexStore);

            // under the lock: the sequence of the events is the order of the writes (#607)
            if (!isTransactionInProgress()) {
                List<PendingNotification> events = new ArrayList<>(objs.size() + evicted.size());
                objs.forEach(o -> events.add(new PendingNotification(db, collection, "insert", o)));
                // all inserts first: a delete ahead of its insert would bring the document back on a secondary (#659)
                evicted.forEach(o -> events.add(new PendingNotification(db, collection, "delete", o, null, null, o)));
                publish(events);
            }

            // an ordered insert reports its first error only, one of an earlier document comes before the too deep or invalid one
            if (!tooDeep.isEmpty() && (!ordered || writeErrors.isEmpty())) {
                writeErrors.addAll(tooDeep);
            }

            writeErrors.sort(Comparator.comparingInt(e -> (Integer) e.get("index")));

        } finally {
            lock.writeLock().unlock();
        }

        return writeErrors;
    }

    /**
     * Takes the oldest documents out of a capped collection until it is within its limits again, the newest one stays in any case. Like mongod it runs after
     * the insert. Data that is stored as received is left alone: the node it comes from reports its evictions itself (#659). The caller holds the write lock.
     */
    private List<Map<String, Object>> evictCapped(String db, String collection, List<Map<String, Object>> docs, CollectionIndexStore indexStore) {
        List<Map<String, Object>> evicted = new ArrayList<>();

        if (asReceived.get() || !isCapped(db, collection)) {
            return evicted;
        }

        Map<String, Integer> options = cappedCollections.get(db).get(collection);
        int max = options.getOrDefault("max", Integer.MAX_VALUE);
        long sizeCap = options.getOrDefault("size", Integer.MAX_VALUE);

        while (docs.size() > 1 && (docs.size() > max || cappedCurrentBytes(db, collection) > sizeCap)) {
            Map<String, Object> oldest = docs.remove(0);
            cappedOnRemove(db, collection, oldest);
            indexStore.onRemove(oldest);
            evicted.add(oldest);
        }

        return evicted;
    }

    // Helper class to defer change stream notifications until after locks are
    // released
    private static class PendingNotification {
        final String db;
        final String collection;
        final String op;
        final Map<String, Object> doc;
        final Map<String, Object> updatedFields;
        final List<String> removedFields;
        final Map<String, Object> beforeDocument;
        /** See {@link #notifyWatchers(String, String, String, Map, Map, List, Map, boolean)}. */
        final boolean beforeDocumentIsExclusiveCopy;
        /** of an "update", null for none */
        List<Map<String, Object>> truncatedArrays;

        PendingNotification truncated(List<Map<String, Object>> arrays) {
            truncatedArrays = arrays;
            return this;
        }

        PendingNotification(String db, String collection, String op, Map<String, Object> doc) {
            this(db, collection, op, doc, null, null, null);
        }

        PendingNotification(String db, String collection, String op, Map<String, Object> doc,
                            Map<String, Object> updatedFields, List<String> removedFields, Map<String, Object> beforeDocument) {
            this(db, collection, op, doc, updatedFields, removedFields, beforeDocument, false);
        }

        PendingNotification(String db, String collection, String op, Map<String, Object> doc,
                            Map<String, Object> updatedFields, List<String> removedFields, Map<String, Object> beforeDocument,
                            boolean beforeDocumentIsExclusiveCopy) {
            this.db = db;
            this.collection = collection;
            this.op = op;
            this.doc = doc;
            this.updatedFields = updatedFields;
            this.removedFields = removedFields;
            this.beforeDocument = beforeDocument;
            this.beforeDocumentIsExclusiveCopy = beforeDocumentIsExclusiveCopy;
        }
    }

    /** hands the collected changes to the watchers; the caller still holds the write lock under which it made them */
    private void publish(List<PendingNotification> pending) {
        RuntimeException failure = null;

        for (PendingNotification notification : pending) {
            try {
                notifyWatchers(notification);
            } catch (RuntimeException e) {
                // the other documents are written as well, their events must not get lost
                log.error("Could not build the change stream event for {} on {}.{}", notification.op, notification.db, notification.collection, e);

                if (failure == null) {
                    failure = e;
                }
            }
        }

        if (failure != null) {
            throw failure;
        }
    }

    /** every write path reports a changed document here: in a transaction it goes to the log of the commit, else to the watchers */
    private void queueChange(List<PendingNotification> pending, PendingNotification change) {
        InMemTransactionContext ctx = currentTransaction.get();

        if (ctx == null) {
            pending.add(change);
        } else {
            logChange(ctx, change);
        }
    }

    @SuppressWarnings("unchecked")
    private void logChange(InMemTransactionContext ctx, PendingNotification change) {
        boolean delete = "delete".equals(change.op);
        Map<String, Object> before = delete ? change.doc : change.beforeDocument;
        Map<String, Object> after = delete ? null : change.doc;

        // a write that changes nothing writes nothing, as on mongod: no conflict at the commit and no event
        if (before != null && after != null && QueryHelper.contentEquals(before, after)) {
            return;
        }

        ctx.log().add(new InMemTransactionContext.Change(change.op, change.db, change.collection,
                      before == null ? null : copyOrdered(before), after == null ? null : copyOrdered(after),
                      change.updatedFields == null ? null : copyOrdered(change.updatedFields),
                      change.removedFields == null ? null : new ArrayList<>(change.removedFields), change.truncatedArrays));
    }

    /** the position in the log of the current transaction, for {@link #rollbackStatement} */
    private int statementStart() {
        InMemTransactionContext ctx = currentTransaction.get();
        return ctx == null ? 0 : ctx.log().size();
    }

    /**
     * A failed statement of a transaction leaves nothing behind: what it changed before it failed is taken back from the transaction's data and from the
     * log. Does nothing outside a transaction. The caller holds the write lock of the collection.
     */
    private void rollbackStatement(String db, String collection, int start) throws MorphiumDriverException {
        InMemTransactionContext ctx = currentTransaction.get();

        if (ctx == null || ctx.log().size() == start) {
            return;
        }

        List<Map<String, Object>> docs = getCollection(db, collection);

        for (int i = ctx.log().size() - 1; i >= start; i--) {
            InMemTransactionContext.Change change = ctx.log().remove(i);

            if (change.before() == null) {
                docs.removeIf(d -> QueryHelper.contentEquals(d.get("_id"), change.id()));
            } else if (change.after() == null) {
                docs.add(copyOrdered(change.before()));
            } else {
                for (Map<String, Object> d : docs) {
                    if (QueryHelper.contentEquals(d.get("_id"), change.id())) {
                        d.clear();
                        d.putAll(copyOrdered(change.before()));
                        break;
                    }
                }
            }
        }

        invalidateIndexStore(db, collection);
    }

    private MorphiumDriverException notInTransaction(String what) {
        MorphiumDriverException ex = new MorphiumDriverException(what + " not supported inside a transaction");
        ex.setMongoCode(263);
        ex.setMongoReason("OperationNotSupportedInTransaction");
        return ex;
    }

    /** refuses {@code what} with 263 if this thread has a transaction, which stays usable */
    void requireNoTransaction(String what) throws MorphiumDriverException {
        if (isTransactionInProgress()) {
            throw notInTransaction(what);
        }
    }

    /** A direct method: the caller supplies the documents in the encoded form, they are stored as they are (see the class comment, #336). */
    public Map<String, Integer> store(String db, String collection, List<Map<String, Object>> objs,
                                      Map<String, Object> wc) throws MorphiumDriverException {
        checkMemoryWatermark();
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.writeLock().lock();
        List<PendingNotification> pendingNotifications = new ArrayList<>();
        Map<String, Integer> result;
        int statement = statementStart();

        try {
            result = storeInternal(db, collection, objs, wc, pendingNotifications);
        } catch (RuntimeException e) {
            rollbackStatement(db, collection, statement);
            throw e;
        } finally {
            // also after a failure of a later document: what was stored before stays stored
            try {
                publish(pendingNotifications);
            } finally {
                lock.writeLock().unlock();
            }
        }
        return result;
    }

    private Map<String, Integer> storeInternal(String db, String collection, List<Map<String, Object>> objs,
            Map<String, Object> wc, List<PendingNotification> pendingNotifications) throws MorphiumDriverException {
        // This method is called with the write lock already held

        // BSON size gate (mongod parity, code 10334) - covers store() and updateInternal's
        // upsert branch; checked before any mutation, so a throw leaves nothing behind
        for (Map<String, Object> o : objs) {
            checkNestingForReplace(db, collection, o);
            MorphiumDriverException tooBig = documentTooLarge(o, false);

            if (tooBig != null) {
                throw tooBig;
            }
        }

        Map<String, Integer> ret = new HashMap<>();
        int upd = 0;
        int inserted = 0;
        int total = objs.size();
        // Ensure the store exists before any of the mutations below - see getIndexStore's
        // lifecycle contract (a first-touch build must see the pre-mutation document list).
        CollectionIndexStore indexStore = getIndexStore(db, collection);

        if (isTransactionInProgress() && isCapped(db, collection)
                && objs.stream().anyMatch(o -> o.get("_id") == null || !indexStore.containsId(o.get("_id")))) {
            throw notInTransaction("insert into a capped collection");
        }

        CollectionValidator rule = validator(db, collection);

        for (Map<String, Object> o : objs) {
            if (o.get("_id") == null) {
                o.put("_id", new MorphiumId());
                MorphiumDriverException invalid = validationError(rule, db, collection, null, o);

                if (invalid != null) {
                    throw invalid;
                }

                // Unique enforcement (Phase B1, Task 5): CollectionIndexStore.onInsert is the
                // single source of truth for uniqueness now - it already throws a MongoDB-shaped
                // duplicate-key exception, so the old separate enforceUniqueOrThrow() scan-based
                // pre-check (removed) was pure redundant work.
                indexStore.onInsert(o);
                markChanged();
                getCollection(db, collection).add(o);
                cappedOnInsert(db, collection, o);
                ttlEnqueue(db, collection, o);
                queueChange(pendingNotifications, new PendingNotification(db, collection, "insert", o));
                inserted++;
                continue;
            }

            // Must be the LIVE document reference: CollectionIndexStore removes entries by IDENTITY
            // (IndexEntry.remove compares with ==), while findByFieldValue - used here before -
            // returns COPIES. The copy never matched, so onRemove left a stale _id entry behind and
            // the onInsert below then failed with a duplicate-key error: the ordinary
            // "find it, change it, store it back" round-trip was broken for every existing document.
            List<Map<String, Object>> srch = indexStore.equalityLookup(CollectionIndexStore.ID_INDEX_NAME,
                                             IndexKey.of(java.util.Collections.singletonList(o.get("_id"))));
            MorphiumDriverException invalid = validationError(rule, db, collection, srch.isEmpty() ? null : srch.get(0), o);

            // a store that changes nothing is an update that changes nothing, mongod does not validate it
            if (invalid != null && (srch.isEmpty() || !QueryHelper.contentEquals(srch.get(0), o))) {
                throw invalid;
            }

            if (!srch.isEmpty()) {
                // Capture reference before removing; the object itself is not mutated,
                // and deepCopyAndNormalizeDocument in notifyWatchers will copy it
                Map<String, Object> previous = srch.get(0);
                // "o" is a brand new Map instance, not the same live reference as "previous" -
                // this is a replace-by-_id, not an in-place mutation, so the store must see it
                // as a remove-then-insert (CollectionIndexStore.onUpdate assumes "after" is the
                // very same object already referenced by its buckets, which does not hold here).
                markChanged();
                indexStore.onRemove(previous);

                try {
                    indexStore.onInsert(o);
                } catch (MorphiumDriverException e) {
                    indexStore.onInsert(previous); // the document stays as it was
                    throw e;
                }

                getCollection(db, collection).remove(previous);
                cappedOnRemove(db, collection, previous);
                upd++;
                // "update", not "replace": the ORM's store() of an existing document goes out on
                // the wire as {$set: doc} (StoreMongoCommand), which mongod reports as an
                // operator update WITH updateDescription. Passing null updatedFields makes
                // buildChangeStreamEvent compute the per-field delta from previous/new (#288).
                queueChange(pendingNotifications, new PendingNotification(db, collection, "update", o, null, null, previous));
            } else {
                indexStore.onInsert(o);
                markChanged();
                queueChange(pendingNotifications, new PendingNotification(db, collection, "insert", o));
                inserted++;
            }
            getCollection(db, collection).add(o);
            cappedOnInsert(db, collection, o);
            ttlEnqueue(db, collection, o);
        }

        // as mongod: an inserted document evicts, one that grows by an update does not
        if (inserted > 0) {
            for (Map<String, Object> ev : evictCapped(db, collection, getCollection(db, collection), indexStore)) {
                queueChange(pendingNotifications, new PendingNotification(db, collection, "delete", ev, null, null, ev));
            }
        }

        ret.put("matched", upd);
        ret.put("updated", upd);
        ret.put("inserted", inserted);
        ret.put("n", upd + inserted);
        return ret;
    }

    @SuppressWarnings("unchecked")
    private Map<String, List<Map<String, Object>>> getDB(String db) {
        if (currentTransaction.get() == null) {
            database.putIfAbsent(db, new ConcurrentHashMap<>());
            return database.get(db);
        } else {
            // noinspection unchecked
            currentTransaction.get().getDatabase().putIfAbsent(db, new ConcurrentHashMap<>());
            // noinspection unchecked
            return (Map<String, List<Map<String, Object>>>) currentTransaction.get().getDatabase().get(db);
        }
    }

    public void closeIteration(MorphiumCursor crs) {
    }

    private ChangeStreamSubscription tailSubscription(FindCommand cmd, DriverTailableIterationCallback callback) {
        return new ChangeStreamSubscription(cmd.getDb(), cmd.getColl(), callback, null, WatchCommand.FullDocumentEnum.defaultValue,
                        WatchCommand.FullDocumentBeforeChangeEnum.off, false, new WatchMonitor(), cursorIdSequence.incrementAndGet(), false);
    }

    /**
     * What a server is told about its tailable cursor. Both methods run on a writer or dispatcher thread, partly with locks of this driver
     * held: they must not block.
     */
    public interface TailListener {

        /** a matching document was inserted; the calls come in the order of the writes */
        void inserted(Map<String, Object> document);

        /** no further document will be delivered, the subscription is gone already; called once */
        void failed(Throwable cause);
    }

    /** the tail of a server: the result of its find and the subscription to the later inserts, which lives until close() */
    public record ServerTail(List<Map<String, Object>> firstBatch, Runnable unsubscribe) implements AutoCloseable {

        /** may be called more than once, and from inside the listener */
        @Override
        public void close() {
            unsubscribe.run();
        }
    }

    /**
     * For a server that serves the getMores of a tailable cursor itself: runs the find and subscribes to the inserts that follow it, without
     * a gap and without a duplicate (see openTailCursor). Nothing else is kept in this driver.
     *
     * @param findCommand the find command as it arrived
     */
    public ServerTail openServerTail(Map<String, Object> findCommand, TailListener listener) throws MorphiumDriverException {
        if (findCommand.get("maxTimeMS") instanceof Number max && (max.longValue() < 0 || max.longValue() > Integer.MAX_VALUE)) {
            MorphiumDriverException ex = new MorphiumDriverException("BSON field 'maxTimeMS' value must be between 0 and 2147483647, got " + max);
            ex.setMongoCode(2);
            ex.setMongoReason("BadValue");
            throw ex;
        }

        FindCommand cmd = new FindCommand(this);
        cmd.fromMap(findCommand);
        refuseTailableSingleBatch(cmd);
        requireEncodableCommand(cmd.getFilter(), cmd.getSort(), cmd.getProjection());
        java.util.concurrent.locks.Lock lock = getCollectionLock(cmd.getDb(), cmd.getColl()).readLock();
        lock.lock();

        try {
            List<Map<String, Object>> result = runFindInScope(cmd);
            ServerTailCallback callback = new ServerTailCallback(new TailMatcher(cmd), listener);
            ChangeStreamSubscription subscription = tailSubscription(cmd, callback);
            callback.subscription = subscription;
            registerSubscription(subscription, null);
            return new ServerTail(result, () -> unregisterSubscription(subscription));
        } finally {
            lock.unlock();
        }
    }

    /** the filter of a tailable find as it applies to the documents inserted after it; the same steps find() takes */
    private final class TailMatcher {
        private final CompiledQuery filter;
        private final GeoMatching.Near near;
        private final Map<String, Object> wholeQuery;
        private final List<Map<String, Object>> nearIndexes;
        private final ProjectionSpec projection;

        private TailMatcher(FindCommand find) throws MorphiumDriverException {
            wholeQuery = find.getFilter() == null ? Doc.of() : find.getFilter();
            near = GeoMatching.extractNear(wholeQuery);
            filter = CompiledQuery.compile(rewriteTextSearch(find.getDb(), find.getColl(), near == null ? wholeQuery : near.rest()), find.getCollation());
            nearIndexes = near == null ? null : new ArrayList<>(indexesForRead(find.getDb(), find.getColl()));
            projection = ProjectionSpec.find(find.getProjection(), wholeQuery, find.getSort(), find.getCollation(), InMemoryDriver::deepCopyValue);
        }

        /** the document of an insert event that the filter matches, null for every other event */
        @SuppressWarnings("unchecked")
        private Map<String, Object> match(Map<String, Object> event) throws MorphiumDriverException {
            if (!"insert".equals(event.get("operationType")) || !(event.get("fullDocument") instanceof Map)) {
                return null;
            }

            Map<String, Object> document = (Map<String, Object>) event.get("fullDocument");

            try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
                if (!filter.matches(document) || near != null && near.order(List.of(document), nearIndexes, wholeQuery).isEmpty()) {
                    return null;
                }
            }

            return projection == null ? document : projected(projection, document);
        }
    }

    /**
     * The callback of a server's tail. No exception leaves it: in server mode the subscription would take that for a subscriber that lost an
     * event, end as ChangeStreamHistoryLost and leave the cursor of the server waiting for ever.
     */
    private final class ServerTailCallback implements DriverTailableIterationCallback {
        private final TailMatcher matcher;
        private final TailListener listener;
        private final java.util.concurrent.atomic.AtomicBoolean failed = new java.util.concurrent.atomic.AtomicBoolean();
        private ChangeStreamSubscription subscription;

        private ServerTailCallback(TailMatcher matcher, TailListener listener) {
            this.matcher = matcher;
            this.listener = listener;
        }

        @Override
        public void incomingData(Map<String, Object> event, long dur) {
            try {
                Map<String, Object> document = matcher.match(event);

                if (document != null) {
                    listener.inserted(document);
                }
            } catch (Exception | StackOverflowError e) {
                fail(e);
            }
        }

        private void fail(Throwable cause) {
            if (failed.compareAndSet(false, true)) {
                unregisterSubscription(subscription);

                try {
                    listener.failed(cause);
                } catch (RuntimeException e) {
                    // no message, it can hold values
                    log.warn("The listener of a tailable cursor on {}.{} failed with {}", subscription.db, subscription.collection, e.getClass().getSimpleName());
                }
            }
        }

        @Override
        public boolean isContinued() {
            return true;
        }
    }

    /** the end of a tailable cursor: the subscription goes, what waits is discarded and a waiting reader is woken */
    private void endTailCursor(long cursorId) {
        TailCursor cursor = tailCursors.remove(cursorId);

        if (cursor != null) {
            cursor.end();
            unregisterSubscription(cursor.subscription);
        }
    }

    private void endAllTailCursors() {
        for (Long id : tailCursors.keySet()) {
            endTailCursor(id);
        }
    }

    /**
     * How many documents may wait in one tailable cursor until a getMore takes them. A cursor with more ends, its reader gets the error code 136
     * (CappedPositionLost).
     */
    public void setTailCursorLimit(int tailCursorLimit) {
        this.tailCursorLimit = tailCursorLimit;
    }

    public int getTailCursorLimit() {
        return tailCursorLimit;
    }

    /** for the tests: the number of subscriptions of a collection */
    int subscriptionCount(String db, String collection) {
        List<ChangeStreamSubscription> subs = changeStreamSubscribers.get(db + "." + collection);
        return subs == null ? 0 : subs.size();
    }

    /** for the tests */
    int tailCursorCount() {
        return tailCursors.size();
    }

    /**
     * A tailable cursor of client mode. It is the callback of its own change stream subscription, which lives as long as the cursor; the documents of
     * the inserts wait here until a getMore takes them. Its lock is a leaf: nothing else is locked while it is held.
     */
    private final class TailCursor implements DriverTailableIterationCallback {
        private final long id;
        private final FindCommand find;
        private final TailMatcher matcher;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private final ArrayDeque<Map<String, Object>> waiting = new ArrayDeque<>();
        private ChangeStreamSubscription subscription;
        private boolean ended;
        private boolean overflowed;

        private TailCursor(long id, FindCommand find) throws MorphiumDriverException {
            this.id = id;
            this.find = find;
            matcher = new TailMatcher(find);
        }

        private String namespace() {
            return find.getDb() + "." + find.getColl();
        }

        /** runs on the event dispatcher thread: it must never wait */
        @Override
        public void incomingData(Map<String, Object> event, long dur) {
            Map<String, Object> document;

            try {
                document = matcher.match(event);
            } catch (MorphiumDriverException e) {
                throw new MorphiumException(e);
            }

            if (document == null) {
                return;
            }

            int overflow = 0;
            lock.lock();

            try {
                if (ended) {
                    return;
                }

                waiting.add(document);

                if (waiting.size() > tailCursorLimit) {
                    overflow = waiting.size();
                    overflowed = true;
                    ended = true;
                    waiting.clear();
                }

                changed.signalAll();
            } finally {
                lock.unlock();
            }

            if (overflow > 0) {
                // the cursor stays known until a getMore has been told
                log.warn("Tailable cursor on {} ended: {} documents were waiting to be read", namespace(), overflow);
                unregisterSubscription(subscription);
            }
        }

        @Override
        public boolean isContinued() {
            return true;
        }

        private void end() {
            lock.lock();

            try {
                ended = true;
                waiting.clear();
                changed.signalAll();
            } finally {
                lock.unlock();
            }
        }

        /** waits for documents and takes up to batchSize of them; an empty batch after the timeout, with id 0 once the cursor is gone */
        private Map<String, Object> nextBatch(int batchSize, int timeout) throws MorphiumDriverException {
            List<Map<String, Object>> batch = new ArrayList<>();
            long cursorId;
            boolean lost = false;
            lock.lock();

            try {
                long nanos = TimeUnit.MILLISECONDS.toNanos(timeout > 0 ? timeout : 500);

                while (waiting.isEmpty() && !ended && nanos > 0) {
                    nanos = changed.awaitNanos(nanos);
                }

                lost = overflowed;
                int count = batchSize <= 0 ? waiting.size() : Math.min(batchSize, waiting.size());

                for (Iterator<Map<String, Object>> it = waiting.iterator(); batch.size() < count;) {
                    batch.add(it.next());
                }

                count = byteCappedCount(batch, batch.size());
                batch.subList(count, batch.size()).clear();

                for (int i = 0; i < count; i++) {
                    waiting.poll();
                }

                cursorId = ended ? 0L : id;
            } catch (InterruptedException e) {
                // an interrupted read ends the tailing
                cursorId = 0L;
            } finally {
                lock.unlock();
            }

            if (lost) {
                // also unregisters: the dispatcher thread may not have got there yet
                endTailCursor(id);
                MorphiumDriverException ex = new MorphiumDriverException("CappedPositionLost: more than " + tailCursorLimit
                    + " documents were waiting in the tailable cursor on " + namespace());
                ex.setMongoCode(136);
                throw ex;
            }

            Map<String, Object> response = prepareResult();
            response.put("cursor", Doc.of("nextBatch", batch, "ns", namespace(), "id", cursorId));
            return response;
        }
    }

    /** the tailable command last sent over one connection: the id of the find, or cursor, batch size and maxTimeMS of the getMore */
    private record TailReply(int findId, long cursorId, int batchSize, int maxTimeMs) {

        static TailReply of(MongoCommand<?> cmd, int commandId, Map<Long, TailCursor> tailCursors) {
            if (cmd instanceof FindCommand find && Boolean.TRUE.equals(find.isTailable())) {
                return new TailReply(commandId, 0, 0, 0);
            }

            if (cmd instanceof GetMoreMongoCommand more && tailCursors.containsKey(more.getCursorId())) {
                return new TailReply(0, more.getCursorId(), more.getBatchSize() == null ? 0 : more.getBatchSize(), more.getMaxTimeMs() == null ? 0 : more.getMaxTimeMs());
            }

            return null;
        }
    }

    @Override
    public Map<String, Object> killCursors(String db, String coll, long... ids) throws MorphiumDriverException {
        for (long i : ids) {
            endTailCursor(i);
        }

        return prepareResult();
    }

    public OpMsg readNextMessage(int timeout) throws MorphiumDriverException {
        TailReply reply = directTailReply.get();

        if (reply != null && reply.findId() != 0) {
            // the answer of a find is read once
            directTailReply.remove();
        }

        return readReply(reply, timeout);
    }

    /**
     * The answer of a tailable find or getMore. A reply is pushed by the server only for these, after any other command there is nothing to read and
     * the answer is an empty one when the timeout is over.
     */
    private OpMsg readReply(TailReply reply, int timeout) throws MorphiumDriverException {
        OpMsg msg = new OpMsg();
        msg.setMessageId(0);
        Map<String, Object> result = null;

        if (reply != null && reply.findId() != 0) {
            result = commandResultsById.remove(reply.findId());
        } else if (reply != null) {
            TailCursor cursor = tailCursors.get(reply.cursorId());

            if (cursor != null) {
                // as a server: the maxTimeMS of the getMore, within the read timeout (none for 0)
                int wait = reply.maxTimeMs() <= 0 ? timeout : timeout <= 0 ? reply.maxTimeMs() : Math.min(reply.maxTimeMs(), timeout);
                result = cursor.nextBatch(reply.batchSize(), wait);
            }
        } else {
            try {
                Thread.sleep(timeout > 0 ? timeout : 500);
            } catch (InterruptedException e) {
                // as for a tail: the interrupted read answers at once
                log.debug("readNextMessage interrupted");
            }
        }

        if (result == null) {
            result = prepareResult();
            result.put("cursor", Doc.of("nextBatch", new ArrayList<>(), "ns", "", "id", 0L));
        }

        msg.setFirstDoc(new HashMap<>(result));
        return msg;
    }

    @SuppressWarnings("unchecked")
    @Override
    public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
        // Lock-free lookup from ConcurrentHashMap - results are always stored by ID
        Map<String, Object> direct = commandResultsById.remove(id);
        if (direct != null) {
            return direct;
        }

        // Brief wait with backoff - should rarely happen as commands store results immediately
        int attempts = 0;
        while (attempts < 20) {
            // Use LockSupport.parkNanos for virtual thread compatibility
            java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L); // 1ms
            if (Thread.interrupted()) {
                break;
            }

            attempts++;
            direct = commandResultsById.remove(id);
            if (direct != null) {
                return direct;
            }
        }

        return null;
    }

    @SuppressWarnings("ConstantConditions")

    /** A direct method: the caller supplies the query and the update in the encoded form (see the class comment, #336). */
    public Map<String, Object> update(String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                                      Map<String, Object> op, boolean multiple, boolean upsert,
                                      Map<String, Object> collation, Map<String, Object> wc) throws MorphiumDriverException {
        return update(db, collection, query, sort, op, multiple, upsert, collation, wc, null);
    }

    public Map<String, Object> update(String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                                      Map<String, Object> op, boolean multiple, boolean upsert,
                                      Map<String, Object> collation, Map<String, Object> wc,
                                      List<Map<String, Object>> arrayFilters) throws MorphiumDriverException {
        return update(db, collection, query, sort, op, null, multiple, upsert, collation, wc, arrayFilters);
    }

    /** #399: {@code pipeline} is the update of a pipeline-style statement ({@code u} is an array of stages), {@code op} is then ignored */
    public Map<String, Object> update(String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                                      Map<String, Object> op, List<Map<String, Object>> pipeline, boolean multiple, boolean upsert,
                                      Map<String, Object> collation, Map<String, Object> wc,
                                      List<Map<String, Object>> arrayFilters) throws MorphiumDriverException {
        return update(db, collection, query, sort, op, pipeline, multiple, upsert, collation, wc, arrayFilters, null);
    }

    /** {@code variables} are the ones of a pipeline-style update, see {@link #updateVariables} */
    public Map<String, Object> update(String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                                      Map<String, Object> op, List<Map<String, Object>> pipeline, boolean multiple, boolean upsert,
                                      Map<String, Object> collation, Map<String, Object> wc,
                                      List<Map<String, Object>> arrayFilters, Map<String, Object> variables) throws MorphiumDriverException {
        if (multiple && sort != null && !sort.isEmpty()) {
            throw updateError(9, SORT_WITH_MULTI);
        }

        // Acquire write lock for this collection to block all reads and other writes
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.writeLock().lock();
        List<PendingNotification> pendingNotifications = new ArrayList<>();
        Map<String, Object> result;
        int statement = statementStart();
        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            try {
                result = updateInternal(db, collection, query, sort, op, pipeline, multiple, upsert, collation, collation, wc,
                                        arrayFilters, variables, query, pendingNotifications);
            } catch (RuntimeException e) {
                rollbackStatement(db, collection, statement);
                throw e;
            }

            if (isTransactionInProgress() && result.get("writeErrors") != null) {
                rollbackStatement(db, collection, statement);
                result.put("nModified", 0);
                result.put("modified", 0);
            }
        } finally {
            // Also if a later document of a multi update failed: the documents that were changed before stay changed, and their change stream
            // events must not get lost.
            try {
                publish(pendingNotifications);
            } finally {
                lock.writeLock().unlock();
            }
        }
        return result;
    }

    /**
     * Seeds an upserted document with the equality predicates of a query filter, mirroring
     * MongoDB's upsert behaviour.
     *
     * <p>Only equality predicates contribute to the new document: a plain scalar
     * ({@code {field: value}}) or an explicit {@code {field: {$eq: value}}}. Operator
     * predicates such as {@code $lte}, {@code $gt} or {@code $in} are ignored, exactly as the
     * real server does. Equality fields nested inside an {@code $and} array are collected
     * recursively, so a filter like {@code {$and:[{_id:"x"},{expires_at:{$lte:now}}]}} still
     * seeds {@code _id:"x"} into the upserted document.
     *
     * <p><strong>Known divergences from the real server</strong> (acceptable for an in-memory
     * test driver, documented so the parity claim above is not overstated):
     * <ul>
     *   <li>A single-branch {@code $or} (e.g. {@code {$or:[{f:9}]}} → {@code f:9}) is seeded like
     *       the server does, because its optimizer collapses it to the child (MOR-056);
     *       multi-branch {@code $or} and any {@code $nor} are never seeded, here as there.</li>
     *   <li>Null equality ({@code {f:null}} / {@code {f:{$eq:null}}}) is dropped here, whereas
     *       the real server seeds a literal {@code null} — see {@link #seedField}.</li>
     * </ul>
     *
     * @param filter the query filter
     * @param target the document being built for the upsert; mutated in place
     */
    private void collectUpsertEqualityFields(Map<String, Object> filter, Map<String, Object> target) {
        if (filter == null) {
            return;
        }

        for (Map.Entry<String, Object> entry : filter.entrySet()) {
            String field = entry.getKey();
            Object predicate = entry.getValue();

            if (isAndOperator(field)) {
                collectFromAndBranches(predicate, target);
            } else if ("$or".equals(field) && predicate instanceof List<?> orBranches && orBranches.size() == 1) {
                // MOR-056: the server collapses a $or with ONE branch to that branch, so its equalities seed the document like those of an $and
                collectFromAndBranches(predicate, target);
            } else if (isOperatorKey(field)) {
                // Other logical/operator keys ($or with several branches, $nor, $expr, ...) are not seeded
                continue;
            } else {
                seedField(field, predicate, target);
            }
        }
    }

    /** Recurse into every sub-filter of an {@code $and} array. */
    private void collectFromAndBranches(Object andValue, Map<String, Object> target) {
        if (!(andValue instanceof List<?> branches)) {
            return;
        }

        for (Object branch : branches) {
            if (branch instanceof Map<?, ?> subFilter) {
                collectUpsertEqualityFields(asStringKeyedMap(subFilter), target);
            }
        }
    }

    /**
     * Seeds a single field into the upsert document. A scalar or {@code {$eq: value}} is an
     * equality predicate and is copied; an operator predicate ({@code $lte}, {@code $gt},
     * {@code $in}, ...) is ignored.
     *
     * <p><strong>Null equality deliberately diverges from the real server.</strong> MongoDB
     * <em>does</em> seed null equality predicates ({@code {f:null}} → {@code f:null}, and even
     * {@code {_id:{$eq:null}}} → literal {@code _id:null}). We drop the field instead, so for
     * {@code _id} the driver generates a fresh id. Aligning would require special handling around
     * fresh-id generation in {@code storeInternal}; null-equality upserts are rare and this
     * matches the driver's prior behaviour, so the divergence is intentional.
     *
     * <p>Dotted field names (e.g. {@code "a.b"}) are seeded as nested documents
     * ({@code {a:{b:value}}}), matching MongoDB and the rest of the driver's path handling, so a
     * later query on {@code a.b} matches the upserted document.
     */
    private void seedField(String field, Object predicate, Map<String, Object> target) {
        if (predicate == null) {
            // {field: null} — diverges from MongoDB (which seeds null); we leave the field unset.
            removeSeed(target, field);
            return;
        }

        if (isOperatorPredicate(predicate)) {
            Map<String, Object> ops = asStringKeyedMap(predicate);
            if (ops.containsKey("$eq")) {
                Object eqValue = ops.get("$eq");
                // {field: {$eq: null}} — same divergence as {field: null}: MongoDB would seed a
                // literal null, we drop the field so an upserted _id still gets a fresh id.
                if (eqValue == null) {
                    removeSeed(target, field);
                } else {
                    putSeed(target, field, eqValue);
                }
            }
            // any other operator ($lte, $gt, $in, ...) implies no single value -> do not seed
            return;
        }

        putSeed(target, field, predicate);
    }

    /** Writes a seeded value, expanding dotted field names into nested documents. */
    private void putSeed(Map<String, Object> target, String field, Object value) {
        if (field.indexOf('.') >= 0) {
            setByPath(target, field, value);
        } else {
            target.put(field, value);
        }
    }

    /** Removes a seeded field, honouring dotted field names. */
    private void removeSeed(Map<String, Object> target, String field) {
        if (field.indexOf('.') >= 0) {
            removeByPath(target, field);
        } else {
            target.remove(field);
        }
    }

    private boolean isAndOperator(String field) {
        return "$and".equals(field);
    }

    private boolean isOperatorKey(String field) {
        return field.startsWith("$");
    }

    /**
     * A predicate is an operator predicate when it is a map with at least one operator key
     * ({@code $eq}, {@code $lte}, ...). A plain value or an empty map ({@code {}}) is treated as
     * a scalar equality value, not an operator predicate.
     */
    private boolean isOperatorPredicate(Object predicate) {
        if (!(predicate instanceof Map<?, ?> map) || map.isEmpty()) {
            return false;
        }

        for (Object key : map.keySet()) {
            if (key instanceof String s && s.startsWith("$")) {
                return true;
            }
        }

        return false;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> asStringKeyedMap(Object map) {
        return (Map<String, Object>) map;
    }

    /**
     * Applies the field assignments of a {@code $set}-style update operator to {@code obj}.
     * Shared by {@code $set} and {@code $setOnInsert} so both behave identically with respect
     * to value evaluation and dotted-path navigation. Path-creation errors are appended to
     * {@code writeErrors}.
     */
    @SuppressWarnings("unchecked")
    private void applySetFields(Map<String, Object> obj, Map<String, Object> cmd,
                                List<Map<String, Object>> writeErrors) {
        // Process all entries, including null values (unlike $unset which removes fields)
        for (Map.Entry<String, Object> entry : cmd.entrySet()) {
            var v = entry.getValue();

            if (entry.getKey().startsWith("$")) {
                // MongoDB: "The dollar ($) prefixed field '$x' in '$x' is not valid for storage." (code 52). An operator nested under $set
                // ({$set: {$currentDate: ...}}) used to be stored as a field of that name, reporting success.
                writeErrors.add(Doc.of("index", 0, "code", 52, "errmsg",
                                       "The dollar ($) prefixed field '" + entry.getKey() + "' in '" + entry.getKey() + "' is not valid for storage."));
                continue;
            }

            // stored as it is, like mongod. A copy, so that documents do not share it with each other or with the caller; a too deep one is
            // refused by the nesting check, and the copy would recurse over it
            if (v instanceof Map && !DocumentNesting.deeperThan(v, MAX_STORED_NESTING_DEPTH)) {
                v = copyOrderedValue(v);
            }

            if (entry.getKey().contains(".")) {
                String[] path = entry.getKey().split("\\.");
                Object current = obj;
                boolean pathError = false;

                // Navigate to parent, creating intermediate documents as needed. Containers may
                // be documents or arrays: numeric segments index into arrays (needed for the
                // concrete paths produced by positional-operator resolution, e.g. "items.2.qty").
                for (int i = 0; i < path.length - 1; i++) {
                    String p = path[i];
                    Object existing;

                    if (current instanceof Map) {
                        existing = ((Map) current).get(p);

                        if (existing == null) {
                            existing = Doc.of();
                            ((Map) current).put(p, existing);
                        }
                    } else if (current instanceof List && isArrayIndex(p)) {
                        List l = (List) current;
                        int idx = Integer.parseInt(p);

                        // MongoDB pads arrays with nulls when setting beyond the current end
                        while (l.size() <= idx) {
                            l.add(null);
                        }

                        existing = l.get(idx);

                        if (existing == null) {
                            existing = Doc.of();
                            l.set(idx, existing);
                        }
                    } else {
                        existing = null;
                    }

                    if (existing instanceof Map || existing instanceof List) {
                        current = existing;
                    } else {
                        // Type mismatch - cannot create field in non-document
                        String errorMsg = String.format(
                                                          "Cannot create field '%s' in element {%s: %s}",
                                                          path[i + 1], p, existing);
                        log.error(errorMsg);
                        writeErrors.add(Doc.of(
                                                        "index", 0,
                                                        "code", 28,
                                                        "errmsg", errorMsg
                                        ));
                        pathError = true;
                        break;
                    }
                }

                if (!pathError) {
                    // Set the final field
                    String leaf = path[path.length - 1];

                    if (current instanceof Map) {
                        ((Map) current).put(leaf, v);
                    } else if (current instanceof List && isArrayIndex(leaf)) {
                        List l = (List) current;
                        int idx = Integer.parseInt(leaf);

                        while (l.size() <= idx) {
                            l.add(null);
                        }

                        l.set(idx, v);
                    } else {
                        String errorMsg = String.format("Cannot set field '%s' in element of type %s", leaf,
                                                        current == null ? "null" : current.getClass().getSimpleName());
                        writeErrors.add(Doc.of("index", 0, "code", 28, "errmsg", errorMsg));
                    }
                }
            } else {
                obj.put(entry.getKey(), v);
            }
        }
    }

    /**
     * Removes a field for a $unset operation. Supports dotted paths into nested
     * documents and indexed array elements (e.g. "a.0.b"). If any intermediate
     * segment is missing or cannot be traversed, this is a no-op.
     */
    private void unsetField(Map<String, Object> obj, String key) {
        if (!key.contains(".")) {
            obj.remove(key);
            return;
        }

        unsetPath(obj, key.split("\\."), 0);
    }

    /**
     * Sorts an array in place for a {@code $push} {@code $sort} modifier (#249). The spec is either a
     * number (+/-1, for arrays of scalars) or a document of field/direction pairs (for arrays of
     * sub-documents), matching MongoDB. Elements of different types are ordered by the BSON type (MOR-151).
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    private void sortPushedArray(List v, Object sortSpec, StringCollator coll) {
        Comparator<Object> comparator;

        if (sortSpec instanceof Number) {
            int dir = ((Number) sortSpec).intValue() < 0 ? -1 : 1;
            comparator = (a, b) -> dir * compareForSort(a, b, coll);
        } else if (sortSpec instanceof Map) {
            Map<String, Object> spec = (Map<String, Object>) sortSpec;
            comparator = (a, b) -> {
                for (Map.Entry<String, Object> e : spec.entrySet()) {
                    int dir = (e.getValue() instanceof Number && ((Number) e.getValue()).intValue() < 0) ? -1 : 1;
                    Object av = a instanceof Map ? getByPath((Map<String, Object>) a, e.getKey()) : null;
                    Object bv = b instanceof Map ? getByPath((Map<String, Object>) b, e.getKey()) : null;
                    int c = dir * compareForSort(av, bv, coll);

                    if (c != 0) {
                        return c;
                    }
                }

                return 0;
            };
        } else {
            return;
        }

        v.sort(comparator);
    }

    /** the elements of an array as mongod orders them: by the BSON type, then by the value; an array is an array here, not its smallest element (MOR-151) */
    private int compareForSort(Object a, Object b, StringCollator coll) {
        return BsonOrder.compare(a, b, coll);
    }

    @SuppressWarnings("unchecked")
    private void unsetPath(Object current, String[] path, int offset) {
        String segment = path[offset];
        boolean leaf = offset == path.length - 1;

        if (current instanceof Map) {
            Map<String, Object> document = (Map<String, Object>) current;
            if (leaf) {
                document.remove(segment);
            } else {
                Object next = mutablePathContainer(document.get(segment));
                if (next != document.get(segment)) {
                    document.put(segment, next);
                }
                unsetPath(next, path, offset + 1);
            }
            return;
        }

        if (!(current instanceof List) || !isArrayIndex(segment)) {
            return;
        }

        List<Object> array = (List<Object>) current;
        int index;

        try {
            index = Integer.parseInt(segment);
        } catch (NumberFormatException ignored) {
            return;
        }

        if (index >= array.size()) {
            return;
        }

        if (leaf) {
            array.set(index, null);
        } else {
            Object next = mutablePathContainer(array.get(index));
            if (next != array.get(index)) {
                array.set(index, next);
            }
            unsetPath(next, path, offset + 1);
        }
    }

    @SuppressWarnings("unchecked")
    private Object mutablePathContainer(Object value) {
        if (value instanceof Map) {
            return new LinkedHashMap<>((Map<String, Object>) value);
        }
        if (value instanceof List) {
            return new ArrayList<>((List<Object>) value);
        }
        return value;
    }

    private static boolean isArrayIndex(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }

        for (int i = 0; i < value.length(); i++) {
            if (!Character.isDigit(value.charAt(i))) {
                return false;
            }
        }

        return true;
    }

    // ------------------------------------------------------------------------------------------
    // Positional update-path support ($, $[], $[<identifier>] + arrayFilters) — issue #256
    // ------------------------------------------------------------------------------------------

    private static boolean isPositionalSegment(String s) {
        return "$".equals(s) || (s.startsWith("$[") && s.endsWith("]"));
    }

    private static boolean hasPositionalSegment(String key) {
        if (key.indexOf('$') < 0) {
            return false;
        }

        for (String s : key.split("\\.")) {
            if (isPositionalSegment(s)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Path lookup that, unlike {@link #getByPath}, descends into arrays via numeric segments.
     * Used only by the update path: the query/projection paths have their own (deliberately
     * unchanged) traversal semantics.
     */
    @SuppressWarnings("rawtypes")
    private Object getByPathArrayAware(Map<String, Object> doc, String path) {
        Object cur = doc;

        for (String p : path.split("\\.")) {
            if (cur instanceof Map) {
                cur = ((Map) cur).get(p);
            } else if (cur instanceof List && isArrayIndex(p)) {
                List l = (List) cur;
                int idx = Integer.parseInt(p);
                cur = idx < l.size() ? l.get(idx) : null;
            } else {
                return null;
            }

            if (cur == null) {
                return null;
            }
        }

        return cur;
    }

    /**
     * True when {@code path} resolves to a key/index that EXISTS but holds an explicit
     * {@code null} - as opposed to not existing at all, which is what a plain
     * {@link #getByPathArrayAware} {@code == null} cannot distinguish. The array-mutation
     * operators need the distinction for mongod parity (#291): a missing field gets the array
     * created, an explicitly-null field is a non-array value and must be rejected.
     */
    @SuppressWarnings("rawtypes")
    private boolean isExplicitNullAtPath(Map<String, Object> doc, String path) {
        String[] parts = path.split("\\.");
        Object cur = doc;

        for (int i = 0; i < parts.length - 1; i++) {
            String p = parts[i];

            if (cur instanceof Map) {
                cur = ((Map) cur).get(p);
            } else if (cur instanceof List && isArrayIndex(p)) {
                List l = (List) cur;
                int idx = Integer.parseInt(p);
                cur = idx < l.size() ? l.get(idx) : null;
            } else {
                return false;
            }

            if (cur == null) {
                return false;
            }
        }

        String last = parts[parts.length - 1];

        if (cur instanceof Map) {
            return ((Map) cur).containsKey(last) && ((Map) cur).get(last) == null;
        }

        if (cur instanceof List && isArrayIndex(last)) {
            List l = (List) cur;
            int idx = Integer.parseInt(last);
            return idx < l.size() && l.get(idx) == null;
        }

        return false;
    }

    /**
     * Path write that descends into arrays via numeric segments (padding with nulls like
     * MongoDB) and creates intermediate documents where the path does not exist yet.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private void setByPathArrayAware(Map<String, Object> target, String path, Object value) {
        String[] parts = path.split("\\.");
        Object cur = target;

        for (int i = 0; i < parts.length - 1; i++) {
            String p = parts[i];

            if (cur instanceof Map) {
                Map m = (Map) cur;
                Object n = m.get(p);

                if (!(n instanceof Map) && !(n instanceof List)) {
                    n = new LinkedHashMap<>();
                    m.put(p, n);
                }

                cur = n;
            } else if (cur instanceof List && isArrayIndex(p)) {
                List l = (List) cur;
                int idx = Integer.parseInt(p);

                while (l.size() <= idx) {
                    l.add(null);
                }

                Object n = l.get(idx);

                if (!(n instanceof Map) && !(n instanceof List)) {
                    n = new LinkedHashMap<>();
                    l.set(idx, n);
                }

                cur = n;
            } else {
                // cannot navigate — resolved positional paths are always valid, so this only
                // happens for malformed literal paths; mirror setByPath's silent tolerance
                return;
            }
        }

        String leaf = parts[parts.length - 1];

        if (cur instanceof Map) {
            ((Map) cur).put(leaf, value);
        } else if (cur instanceof List && isArrayIndex(leaf)) {
            List l = (List) cur;
            int idx = Integer.parseInt(leaf);

            while (l.size() <= idx) {
                l.add(null);
            }

            l.set(idx, value);
        }
    }

    /**
     * Field access for update operators: plain keys stay plain map lookups; a literal dotted
     * key that exists in the document keeps its legacy meaning; otherwise the key is treated
     * as a (possibly array-indexed) path, matching MongoDB.
     */
    private Object readPathValue(Map<String, Object> obj, String key) {
        if (key.indexOf('.') < 0 || obj.containsKey(key)) {
            return obj.get(key);
        }

        return getByPathArrayAware(obj, key);
    }

    private void writePathValue(Map<String, Object> obj, String key, Object value) {
        if (key.indexOf('.') < 0 || obj.containsKey(key)) {
            obj.put(key, value);
            return;
        }

        setByPathArrayAware(obj, key, value);
    }

    /**
     * Indexes arrayFilters by their identifier (the top-level field-name prefix). Validates
     * MongoDB's parse-time constraints: every filter needs exactly one identifier, and no two
     * filters may share one.
     */
    private Map<String, Map<String, Object>> parseArrayFilters(List<Map<String, Object>> arrayFilters)
    throws MorphiumDriverException {
        if (arrayFilters == null || arrayFilters.isEmpty()) {
            return Map.of();
        }

        Map<String, Map<String, Object>> byId = new LinkedHashMap<>();

        for (Map<String, Object> filter : arrayFilters) {
            QueryHelper.rejectWhereInContext(filter);
            PathLimit.checkArrayFilter(filter);

            try {
                FilterSyntax.check(filter, FilterSyntax.Context.ARRAY_FILTER);
            } catch (MorphiumDriverException e) {
                MorphiumDriverException ex = new MorphiumDriverException("Error parsing array filter :: caused by :: " + e.getMessage());
                ex.setMongoCode(e.getMongoCode());
                throw ex;
            }
            Set<String> ids = new LinkedHashSet<>();
            collectFilterIdentifiers(filter, ids);

            if (ids.isEmpty()) {
                throw new MorphiumDriverException(
                                "Cannot use an expression without a top-level field name in arrayFilters");
            }

            if (ids.size() > 1) {
                throw new MorphiumDriverException(
                                "Error parsing array filter: Expected a single top-level field name, found " + ids);
            }

            String id = ids.iterator().next();

            if (byId.put(id, filter) != null) {
                throw new MorphiumDriverException(
                                "Found multiple array filters with the same top-level field name '" + id + "'");
            }
        }

        return byId;
    }

    @SuppressWarnings("unchecked")
    private void collectFilterIdentifiers(Map<String, Object> filter, Set<String> ids) {
        for (Map.Entry<String, Object> e : filter.entrySet()) {
            String k = e.getKey();

            if (k.startsWith("$")) {
                // logical operators ($and/$or/$nor) wrap sub-filters that carry the identifier
                if (e.getValue() instanceof List) {
                    for (Object branch : (List<Object>) e.getValue()) {
                        if (branch instanceof Map) {
                            collectFilterIdentifiers((Map<String, Object>) branch, ids);
                        }
                    }
                }
            } else {
                int dot = k.indexOf('.');
                ids.add(dot < 0 ? k : k.substring(0, dot));
            }
        }
    }

    /** Evaluates one arrayFilters filter document against a single array element. */
    @SuppressWarnings("unchecked")
    private boolean matchesArrayFilter(Map<String, Object> filter, String id, Object elem, Map<String, Object> collation)
    throws MorphiumDriverException {
        for (Map.Entry<String, Object> e : filter.entrySet()) {
            String k = e.getKey();

            if ("$and".equals(k)) {
                for (Object branch : (List<Object>) e.getValue()) {
                    if (!matchesArrayFilter((Map<String, Object>) branch, id, elem, collation)) {
                        return false;
                    }
                }
            } else if ("$or".equals(k)) {
                boolean any = false;

                for (Object branch : (List<Object>) e.getValue()) {
                    if (matchesArrayFilter((Map<String, Object>) branch, id, elem, collation)) {
                        any = true;
                        break;
                    }
                }

                if (!any) {
                    return false;
                }
            } else if ("$nor".equals(k)) {
                for (Object branch : (List<Object>) e.getValue()) {
                    if (matchesArrayFilter((Map<String, Object>) branch, id, elem, collation)) {
                        return false;
                    }
                }
            } else if (k.equals(id)) {
                // condition on the array element itself
                if (!QueryHelper.matchesQuery(Doc.of("v", e.getValue()), Doc.of("v", elem), collation)) {
                    return false;
                }
            } else if (k.startsWith(id + ".")) {
                // condition on a sub-field of the (document-valued) array element
                String sub = k.substring(id.length() + 1);

                if (!(elem instanceof Map)
                        || !QueryHelper.matchesQuery(Doc.of(sub, e.getValue()), (Map<String, Object>) elem, collation)) {
                    return false;
                }
            } else {
                throw new MorphiumDriverException(
                                "Unexpected field '" + k + "' in array filter for identifier '" + id + "'");
            }
        }

        return true;
    }

    /**
     * Determines the array index the positional operator {@code $} refers to: the first element
     * matching the query's predicate(s) on the array field. MongoDB derives this from the query
     * match; we re-evaluate the array-related predicates per element, which is equivalent for
     * top-level and $and-nested predicates.
     */
    @SuppressWarnings("rawtypes")
    private int findPositionalMatchIndex(Map<String, Object> query, String arrayPath, List arr, Map<String, Object> collation)
    throws MorphiumDriverException {
        List<Map.Entry<String, Object>> predicates = new ArrayList<>();
        collectArrayPredicates(query, arrayPath, predicates);

        if (predicates.isEmpty()) {
            throw new MorphiumDriverException(
                            "The positional operator did not find the match needed from the query (no predicate on '"
                            + arrayPath + "')");
        }

        for (int i = 0; i < arr.size(); i++) {
            boolean all = true;

            for (Map.Entry<String, Object> pred : predicates) {
                if (!predicateMatchesElement(pred.getKey(), pred.getValue(), arrayPath, arr.get(i), collation)) {
                    all = false;
                    break;
                }
            }

            if (all) {
                return i;
            }
        }

        throw new MorphiumDriverException("The positional operator did not find the match needed from the query");
    }

    @SuppressWarnings("unchecked")
    private void collectArrayPredicates(Map<String, Object> query, String arrayPath,
                                        List<Map.Entry<String, Object>> out) {
        if (query == null) {
            return;
        }

        for (Map.Entry<String, Object> e : query.entrySet()) {
            String k = e.getKey();

            if ("$and".equals(k) && e.getValue() instanceof List) {
                for (Object branch : (List<Object>) e.getValue()) {
                    if (branch instanceof Map) {
                        collectArrayPredicates((Map<String, Object>) branch, arrayPath, out);
                    }
                }
            } else if (k.equals(arrayPath) || k.startsWith(arrayPath + ".")) {
                out.add(e);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private boolean predicateMatchesElement(String qKey, Object qVal, String arrayPath, Object elem, Map<String, Object> collation) {
        if (qKey.equals(arrayPath)) {
            if (qVal instanceof Map && ((Map) qVal).containsKey("$elemMatch")) {
                Map<String, Object> em = (Map<String, Object>) ((Map) qVal).get("$elemMatch");
                boolean allOperators = em.keySet().stream().allMatch(k -> k.startsWith("$"));

                if (allOperators) {
                    // {arr: {$elemMatch: {$gt: 5}}} — conditions on the element value itself
                    return QueryHelper.matchesQuery(Doc.of("v", em), Doc.of("v", elem), collation);
                }

                return elem instanceof Map && QueryHelper.matchesQuery(em, (Map<String, Object>) elem, collation);
            }

            return QueryHelper.matchesQuery(Doc.of("v", qVal), Doc.of("v", elem), collation);
        }

        // predicate on a sub-field of the (document-valued) element, e.g. {"items.name": "b"}
        String sub = qKey.substring(arrayPath.length() + 1);
        return elem instanceof Map && QueryHelper.matchesQuery(Doc.of(sub, qVal), (Map<String, Object>) elem, collation);
    }

    /**
     * Rewrites all positional field paths of an update-operator document into concrete numeric
     * paths for one specific document (e.g. {@code items.$[it].qty} → {@code items.0.qty},
     * {@code items.2.qty}). Non-positional keys are passed through untouched. A filtered
     * positional segment matching no element simply expands to nothing (MongoDB no-op).
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> resolvePositionalPaths(Map<String, Object> op, Map<String, Object> doc,
            Map<String, Object> query, Map<String, Map<String, Object>> filtersById, Map<String, Object> collation)
    throws MorphiumDriverException {
        Map<String, Object> resolved = new LinkedHashMap<>();

        for (Map.Entry<String, Object> opEntry : op.entrySet()) {
            if (!(opEntry.getValue() instanceof Map)) {
                resolved.put(opEntry.getKey(), opEntry.getValue());
                continue;
            }

            Map<String, Object> cmd = (Map<String, Object>) opEntry.getValue();
            Map<String, Object> newCmd = new LinkedHashMap<>();

            for (Map.Entry<String, Object> e : cmd.entrySet()) {
                String key = e.getKey();
                boolean keyPositional = hasPositionalSegment(key);
                // $rename values are field names too and MongoDB forbids dynamic ones
                boolean valuePositional = "$rename".equals(opEntry.getKey())
                                          && e.getValue() instanceof String
                                          && hasPositionalSegment((String) e.getValue());

                if (!keyPositional && !valuePositional) {
                    newCmd.put(key, e.getValue());
                    continue;
                }

                if ("$rename".equals(opEntry.getKey())) {
                    throw new MorphiumDriverException(
                                    "The source and target field for $rename must not be dynamic: " + key);
                }

                for (String concrete : expandPositionalKey(doc, key, query, filtersById, collation)) {
                    newCmd.put(concrete, e.getValue());
                }
            }

            resolved.put(opEntry.getKey(), newCmd);
        }

        return resolved;
    }

    /**
     * Expands one positional field path against a concrete document. {@code $} resolves to the
     * first query-matched element, {@code $[]} to all elements, {@code $[id]} to the elements
     * matching the corresponding array filter. Positional segments require the array to exist —
     * like MongoDB, a missing or non-array value is an error, never a silent no-op.
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private List<String> expandPositionalKey(Map<String, Object> doc, String key, Map<String, Object> query,
            Map<String, Map<String, Object>> filtersById, Map<String, Object> collation) throws MorphiumDriverException {
        String[] parts = key.split("\\.");
        List<String> paths = new ArrayList<>();
        List<Object> values = new ArrayList<>();
        paths.add("");
        values.add(doc);

        for (String p : parts) {
            List<String> nextPaths = new ArrayList<>();
            List<Object> nextValues = new ArrayList<>();

            for (int c = 0; c < paths.size(); c++) {
                String pathSoFar = paths.get(c);
                Object cur = values.get(c);
                String prefix = pathSoFar.isEmpty() ? "" : pathSoFar + ".";

                if ("$".equals(p)) {
                    if (!(cur instanceof List)) {
                        throw pathMustExist(pathSoFar.isEmpty() ? key : pathSoFar);
                    }

                    List l = (List) cur;
                    int idx = findPositionalMatchIndex(query, pathSoFar, l, collation);
                    nextPaths.add(prefix + idx);
                    nextValues.add(l.get(idx));
                } else if ("$[]".equals(p)) {
                    if (!(cur instanceof List)) {
                        throw pathMustExist(pathSoFar.isEmpty() ? key : pathSoFar);
                    }

                    List l = (List) cur;

                    for (int i = 0; i < l.size(); i++) {
                        nextPaths.add(prefix + i);
                        nextValues.add(l.get(i));
                    }
                } else if (p.startsWith("$[") && p.endsWith("]")) {
                    String id = p.substring(2, p.length() - 1);
                    Map<String, Object> filter = filtersById.get(id);

                    if (filter == null) {
                        // normally caught by the up-front validation; kept as a safety net
                        throw updateError(2, // BadValue
                                          "No array filter found for identifier '" + id + "' in path '" + key + "'");
                    }

                    if (!(cur instanceof List)) {
                        throw pathMustExist(pathSoFar.isEmpty() ? key : pathSoFar);
                    }

                    List l = (List) cur;

                    for (int i = 0; i < l.size(); i++) {
                        if (matchesArrayFilter(filter, id, l.get(i), collation)) {
                            nextPaths.add(prefix + i);
                            nextValues.add(l.get(i));
                        }
                    }
                } else {
                    Object next = null;

                    if (cur instanceof Map) {
                        next = ((Map) cur).get(p);
                    } else if (cur instanceof List && isArrayIndex(p)) {
                        List l = (List) cur;
                        int idx = Integer.parseInt(p);
                        next = idx < l.size() ? l.get(idx) : null;
                    }

                    nextPaths.add(prefix + p);
                    nextValues.add(next);
                }
            }

            paths = nextPaths;
            values = nextValues;
        }

        return paths;
    }

    private MorphiumDriverException pathMustExist(String path) {
        return updateError(2, // BadValue
                           "The path '" + path + "' must exist in the document in order to apply array updates");
    }

    /** the update operators of mongod, plus {@code $pushAll}, which was removed from mongod but is still accepted here */
    private static final Set<String> UPDATE_OPERATORS = Set.of("$set", "$setOnInsert", "$unset", "$inc", "$currentDate", "$mul", "$rename",
            "$min", "$max", "$pull", "$pullAll", "$pop", "$addToSet", "$push", "$pushAll", "$bit");

    /** a rejected update statement, carrying the error code of mongod */
    private static MorphiumDriverException updateError(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    /** the stages mongod allows in a pipeline-style update: they change a document, they do not select, group or join */
    private static final Set<String> UPDATE_PIPELINE_STAGES = Set.of("$addFields", "$set", "$project", "$unset", "$replaceRoot", "$replaceWith");

    /** the other stages of an aggregation, which mongod knows and refuses in an update */
    private static final Set<String> OTHER_STAGES = Set.of("$bucket", "$bucketAuto", "$changeStream", "$changeStreamSplitLargeEvent", "$collStats",
            "$count", "$currentOp", "$densify", "$documents", "$facet", "$fill", "$geoNear", "$graphLookup", "$group", "$indexStats", "$limit",
            "$listLocalSessions", "$listSampledQueries", "$listSearchIndexes", "$listSessions", "$lookup", "$match", "$merge", "$out",
            "$planCacheStats", "$querySettings", "$queryStats", "$rankFusion", "$redact", "$sample", "$scoreFusion", "$search", "$searchMeta",
            "$setWindowFields", "$shardedDataDistribution", "$skip", "$sort", "$sortByCount", "$unionWith", "$unwind", "$vectorSearch");

    /** the variables every expression of an update has */
    private static final Set<String> SYSTEM_VARIABLES = Set.of("ROOT", "CURRENT", "REMOVE", "NOW", "CLUSTER_TIME", "DESCEND", "PRUNE", "KEEP",
            "SEARCH_META", "USER_ROLES");

    /** #399: what mongod refuses in a pipeline-style update before it touches a document, also when none matches */
    private static void validatePipelineUpdate(List<Map<String, Object>> pipeline, List<Map<String, Object>> arrayFilters,
            Map<String, Object> variables) throws MorphiumDriverException {
        for (Object stage : pipeline) {
            if (!(stage instanceof Map<?, ?> spec)) {
                throw new UpdateCommandRefusal(14, "Each element of the 'pipeline' array must be an object");
            }

            if (spec.size() != 1) {
                throw new UpdateCommandRefusal(40323, "A pipeline stage specification object must contain exactly one field.");
            }

            String name = String.valueOf(spec.keySet().iterator().next());

            if (!UPDATE_PIPELINE_STAGES.contains(name) && !OTHER_STAGES.contains(name)) {
                throw new UpdateCommandRefusal(40324, "Unrecognized pipeline stage name: '" + name + "'");
            }
        }

        if (arrayFilters != null && !arrayFilters.isEmpty()) {
            throw updateError(9, "arrayFilters may not be specified for pipeline-style updates");
        }

        Set<String> bound = new HashSet<>(SYSTEM_VARIABLES);

        if (variables != null) {
            bound.addAll(variables.keySet());
        }

        for (Map<String, Object> stage : pipeline) {
            String name = stage.keySet().iterator().next();

            if (!UPDATE_PIPELINE_STAGES.contains(name)) {
                throw updateError(72, name + " is not allowed to be used within an update");
            }

            validateUpdateStage(name, stage.get(name), bound);
        }
    }

    @SuppressWarnings("unchecked")
    private static void validateUpdateStage(String name, Object body, Set<String> bound) throws MorphiumDriverException {
        try {
            ValidatorSyntax.variables(body, bound);
        } catch (MorphiumDriverException e) {
            throw updateError(17276, e.getMessage());
        }

        try {
            switch (name) {
                case "$unset" -> ProjectionSpec.unset(body, f -> f);
                case "$replaceWith" -> Expr.parse(body);
                case "$replaceRoot" -> {
                    if (!(body instanceof Map<?, ?> spec)) {
                        throw updateError(40229, "expected an object as specification for $replaceRoot stage, got " + bsonTypeName(body));
                    }

                    if (!spec.containsKey("newRoot")) {
                        throw updateError(40414, "BSON field '$replaceRoot.newRoot' is missing but a required field");
                    }

                    Expr.parse(spec.get("newRoot"));
                }
                default -> {
                    if (!(body instanceof Map)) {
                        throw updateError(40272, name + " specification stage must be an object, got " + bsonTypeName(body));
                    }

                    if (name.equals("$project")) {
                        ProjectionSpec.project((Map<String, Object>) body);
                    } else {
                        ProjectionSpec.addFields((Map<String, Object>) body);
                    }
                }
            }
        } catch (RuntimeException e) {
            if (e instanceof MorphiumDriverException coded && coded.getMongoCode() != null) {
                throw coded;
            }

            throw updateError(168, "Invalid " + name + ": unrecognized expression");
        }
    }

    private InMemAggregator<Map<String, Object>, Map<String, Object>> pipelineExecutor(String db) {
        @SuppressWarnings({"rawtypes", "unchecked"})
        InMemAggregator<Map<String, Object>, Map<String, Object>> agg = new InMemAggregator(getAggregationMorphium(db), (Class) Map.class, (Class) Map.class);
        agg.pipelineIsInEncodedForm();
        return agg;
    }

    /**
     * #399: the document a pipeline-style update makes of {@code doc}. {@code doc} is not changed and the result shares nothing with it, with the
     * pipeline or with itself: a literal or a field value that the stages put into two places is two values.
     */
    private Map<String, Object> applyUpdatePipeline(InMemAggregator<Map<String, Object>, Map<String, Object>> executor, List<Map<String, Object>> pipeline,
                                                     Map<String, Object> doc, Map<String, Object> variables) {
        return deepCopyDoc(executor.applyUpdatePipeline(pipeline, deepClone(doc), variables));
    }

    /** the name of the BSON type of a value, for error messages */
    private static String bsonTypeName(Object value) {
        if (value == null) {
            return "null";
        } else if (value instanceof String) {
            return "string";
        } else if (value instanceof Boolean) {
            return "bool";
        } else if (value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return "int";
        } else if (value instanceof Long) {
            return "long";
        } else if (value instanceof Number) {
            return "double";
        } else if (value instanceof List || value instanceof Object[]) {
            return "array";
        } else if (value instanceof Map) {
            return "object";
        } else if (value instanceof Date) {
            return "date";
        } else if (value instanceof MorphiumId || value instanceof ObjectId) {
            return "objectId";
        }

        return value.getClass().getSimpleName();
    }

    /** GH-401: {@code true}, {@code false}, {@code {$type: "date"}} or {@code {$type: "timestamp"}}, codes and messages as mongod */
    private static void validateCurrentDate(Object value) {
        if (value instanceof Boolean) {
            return;
        }

        if (!(value instanceof Map<?, ?> spec)) {
            throw updateError(2, bsonTypeName(value) + " is not valid type for $currentDate. Please use a boolean ('true') or a $type expression ({$type: 'timestamp/date'}).");
        }

        for (Object key : spec.keySet()) {
            if (!"$type".equals(key)) {
                throw updateError(2, "Unrecognized $currentDate option: " + key);
            }
        }

        if (!"date".equals(spec.get("$type")) && !"timestamp".equals(spec.get("$type"))) {
            throw updateError(2, "The '$type' string field is required to be 'date' or 'timestamp': {$currentDate: {field : {$type: 'date'}}}");
        }
    }

    /** the seconds of now and an increment, each one larger than the one before */
    private MongoTimestamp nextTimestamp() {
        long now = (System.currentTimeMillis() / 1000L) << 32 | 1L;
        return new MongoTimestamp(lastTimestamp.accumulateAndGet(now, (last, candidate) -> Math.max(last + 1, candidate)));
    }

    /**
     * The checks that mongod makes while it parses an update document, before it reads or changes a document - so also when nothing matches:
     * unknown operators and operators mixed with fields (9, a field in front of an operator is a replacement with an operator in it, 52), a
     * modifier that is no document (9), empty field names (56), {@code $inc} and {@code $mul} with a non-numeric operand (14), {@code $pop} with an
     * operand other than 1 or -1 (9), {@code $rename} onto itself, onto a path of its own or with a target that is no string (2), and paths of the
     * statement that conflict (40, see {@link UpdatePaths}).
     * A replacement document (no operator at all) is not checked here.
     */
    private static void validateUpdate(Map<String, Object> op) {
        if (op.keySet().stream().noneMatch(k -> k.startsWith("$"))) {
            return;
        }

        String first = op.keySet().iterator().next();

        if (!first.startsWith("$")) {
            String operator = op.keySet().stream().filter(k -> k.startsWith("$")).findFirst().orElseThrow();
            throw updateError(52, "The dollar ($) prefixed field '" + operator + "' in '" + operator
                              + "' is not allowed in the context of an update's replacement document.");
        }

        UpdatePaths paths = new UpdatePaths();

        for (Map.Entry<String, Object> modifier : op.entrySet()) {
            String operator = modifier.getKey();

            if (!operator.startsWith("$") || !UPDATE_OPERATORS.contains(operator)) {
                throw updateError(9, "Unknown modifier: " + operator + ". Expected a valid update modifier or pipeline-style update specified as an array");
            }

            if (!(modifier.getValue() instanceof Map<?, ?> fields)) {
                throw updateError(9, "Modifiers operate on fields but we found type " + bsonTypeName(modifier.getValue())
                                  + " instead. For example: {$mod: {<field>: ...}} not {" + operator + ": " + modifier.getValue() + "}");
            }

            for (Map.Entry<?, ?> field : fields.entrySet()) {
                String path = String.valueOf(field.getKey());
                Object value = field.getValue();
                PathLimit.check(path, PathLimit.KEY);

                if (operator.equals("$rename") && value instanceof String target) {
                    PathLimit.check(target, PathLimit.KEY);
                }

                paths.add(path);

                if (operator.equals("$pull") && value instanceof Map<?, ?> condition) {
                    QueryHelper.rejectWhereInContext(condition);
                    PathLimit.checkFilter(condition);
                    FilterSyntax.checkPull(condition);
                }

                if (operator.equals("$currentDate")) {
                    validateCurrentDate(value);
                }

                if (operator.equals("$pop") && !(value instanceof Number n && n.doubleValue() == Math.rint(n.doubleValue()) && Math.abs(n.doubleValue()) == 1)) {
                    throw updateError(9, "$pop expects 1 or -1, found: " + value);
                }

                if (operator.equals("$inc") && !(value instanceof Number)) {
                    throw updateError(14, "Cannot increment with non-numeric argument: {" + path + ": " + value + "}");
                }

                if (operator.equals("$mul") && !(value instanceof Number)) {
                    throw updateError(14, "Cannot multiply with non-numeric argument: {" + path + ": " + value + "}");
                }

                if (operator.equals("$rename")) {
                    if (!(value instanceof String target)) {
                        throw updateError(2, "The 'to' field for $rename must be a string: " + path + ": " + value);
                    }

                    if (target.equals(path)) {
                        throw updateError(2, "The source and target field for $rename must differ: " + path + ": \"" + target + "\"");
                    }

                    if (target.startsWith(path + ".") || path.startsWith(target + ".")) {
                        throw updateError(2, "The source and target field for $rename must not be on the same path: " + path + ": \"" + target + "\"");
                    }

                    paths.add(target);
                }
            }
        }
    }

    /**
     * The paths that an update statement changes, to find the conflicts that mongod rejects with code 40: a path that is registered already, has a
     * registered path as its parent or is the parent of one, and an index of an array ({@code a.0}) next to a positional {@code $[]} / {@code $[id]}
     * of the same array ({@code a.$[]}). Two positional paths of one array do not conflict, nor does {@code $} against an index.
     */
    private static final class UpdatePaths {
        private final Set<String> paths = new HashSet<>();
        private final Set<String> parents = new HashSet<>();
        private final Set<String> wildcardArrays = new HashSet<>(); // arrays with a $[...] segment below them
        private final Set<String> indexedArrays = new HashSet<>(); // arrays with a numeric segment below them

        void add(String path) {
            if (path.isEmpty() || path.startsWith(".") || path.endsWith(".") || path.contains("..")) {
                throw updateError(56, "The update path '" + path + "' contains an empty field name, which is not allowed.");
            }

            String[] segments = path.split("\\.");
            String[] upTo = new String[segments.length]; // upTo[i]: the path up to and including segment i
            upTo[0] = segments[0];

            for (int i = 1; i < segments.length; i++) {
                upTo[i] = upTo[i - 1] + "." + segments[i];
            }

            for (int i = 0; i < segments.length - 1; i++) {
                if (paths.contains(upTo[i])) {
                    throw conflict(path, upTo[i]);
                }
            }

            for (int i = 1; i < segments.length; i++) {
                if (segments[i].startsWith("$[") && indexedArrays.contains(upTo[i - 1]) || isArrayIndex(segments[i]) && wildcardArrays.contains(upTo[i - 1])) {
                    throw conflict(path, upTo[i - 1]);
                }
            }

            if (paths.contains(path) || parents.contains(path)) {
                throw conflict(path, path);
            }

            paths.add(path);

            for (int i = 0; i < segments.length - 1; i++) {
                parents.add(upTo[i]);
            }

            for (int i = 1; i < segments.length; i++) {
                if (segments[i].startsWith("$[")) {
                    wildcardArrays.add(upTo[i - 1]);
                } else if (isArrayIndex(segments[i])) {
                    indexedArrays.add(upTo[i - 1]);
                }
            }
        }

        private static MorphiumDriverException conflict(String path, String at) {
            return updateError(40, "Updating the path '" + path + "' would create a conflict at '" + at + "'");
        }
    }

    /** true if the path exists in the document, also with the value null - which {@link #readPathValue} cannot tell from a missing path */
    private boolean pathPresent(Map<String, Object> obj, String key) {
        if (key.indexOf('.') < 0 || obj.containsKey(key)) {
            return obj.containsKey(key);
        }

        return getByPathArrayAware(obj, key) != null || isExplicitNullAtPath(obj, key);
    }

    /** the error of mongod for $push and $addToSet on a field that is not an array */
    private MorphiumDriverException notAnArray(String operator, Map<String, Object> obj, String field, Object value) {
        return updateError(2, // BadValue
                           "Cannot apply " + operator + " to non-array field '" + field + "' - field has non-array type " + bsonTypeName(value)
                           + " in document {_id: " + obj.get("_id") + "}");
    }

    /**
     * mongod rejects an update below a value that is no document and no array (PathNotViable, 28: "Cannot create field 'sub' in element {a: 7}"), where
     * {@link #applySetFields} does the same for $set. A missing field on the way is created by the write, so it is fine; an explicit null is a value.
     */
    @SuppressWarnings("unchecked")
    private static void requireViablePath(Map<String, Object> obj, String key) {
        if (key.indexOf('.') < 0 || obj.containsKey(key)) {
            return;
        }

        String[] path = key.split("\\.");
        Object current = obj;

        for (int i = 0; i < path.length - 1; i++) {
            String p = path[i];
            Object next;
            boolean present;

            if (current instanceof Map) {
                present = ((Map<String, Object>) current).containsKey(p);
                next = ((Map<String, Object>) current).get(p);
            } else if (current instanceof List && isArrayIndex(p)) {
                List<Object> l = (List<Object>) current;
                int idx = Integer.parseInt(p);
                present = idx < l.size();
                next = present ? l.get(idx) : null;
            } else {
                return;
            }

            if (!present) {
                return;
            }

            if (!(next instanceof Map) && !(next instanceof List)) {
                throw updateError(28, "Cannot create field '" + path[i + 1] + "' in element {" + p + ": " + next + "}");
            }

            current = next;
        }
    }

    /** the error of mongod for $inc and $mul on a field that is not a number */
    private MorphiumDriverException nonNumericField(String operator, Map<String, Object> obj, String field, Object value) {
        return updateError(14, "Cannot apply " + operator + " to a value of non-numeric type. {_id: " + obj.get("_id") + "} has the field '" + field
                           + "' of non-numeric type " + bsonTypeName(value));
    }

    @SuppressWarnings({"ConstantConditions", "unchecked"})
    private Map<String, Object> updateInternal(String db, String collection, Map<String, Object> query,
            Map<String, Object> sort, Map<String, Object> op, boolean multiple, boolean upsert,
            Map<String, Object> collation, Map<String, Object> wc, List<PendingNotification> pendingNotifications)
    throws MorphiumDriverException {
        return updateInternal(db, collection, query, sort, op, multiple, upsert, collation, wc, null, query,
                              pendingNotifications);
    }

    /**
     * @param arrayFilters    the update statement's arrayFilters (may be null) — needed to resolve
     *                        {@code $[<identifier>]} path segments
     * @param positionalQuery the query used to resolve the positional operator {@code $}. Usually
     *                        identical to {@code query}, but findAndOneAndUpdate pins {@code query}
     *                        to the matched _id and must pass the caller's original filter here,
     *                        because {@code $} is defined by the array predicate of the original query.
     */
    @SuppressWarnings({"ConstantConditions", "unchecked"})
    private Map<String, Object> updateInternal(String db, String collection, Map<String, Object> query,
            Map<String, Object> sort, Map<String, Object> op, boolean multiple, boolean upsert,
            Map<String, Object> collation, Map<String, Object> wc, List<Map<String, Object>> arrayFilters,
            Map<String, Object> positionalQuery, List<PendingNotification> pendingNotifications)
    throws MorphiumDriverException {
        return updateInternal(db, collection, query, sort, op, null, multiple, upsert, collation, collation, wc, arrayFilters, null,
                              positionalQuery, pendingNotifications);
    }

    /**
     * @param pipeline the stages of a pipeline-style update (#399), or null. It replaces {@code op}: every matched document (or the document an upsert
     *                 seeds) is run through the stages and then replaced by the result, as mongod does.
     * @param collation the collation the documents are matched under
     * @param operatorCollation the collation of the command for the update operators, arrayFilters and the positional {@code $} (GH-709). It is the
     *                 same as {@code collation} but for findAndModify, which matches the {@code _id} it pinned binary.
     */
    @SuppressWarnings({"ConstantConditions", "unchecked"})
    private Map<String, Object> updateInternal(String db, String collection, Map<String, Object> query,
            Map<String, Object> sort, Map<String, Object> op, List<Map<String, Object>> pipeline, boolean multiple, boolean upsert,
            Map<String, Object> collation, Map<String, Object> operatorCollation, Map<String, Object> wc, List<Map<String, Object>> arrayFilters,
            Map<String, Object> variables, Map<String, Object> positionalQuery, List<PendingNotification> pendingNotifications)
    throws MorphiumDriverException {
        // This method is called with the write lock already held (either by update() or
        // findAndOneAndUpdate())
        {
            InMemAggregator<Map<String, Object>, Map<String, Object>> pipelineExecutor = null;

            if (pipeline != null) {
                validatePipelineUpdate(pipeline, arrayFilters, variables);
                pipelineExecutor = pipelineExecutor(db);
            } else {
                validateUpdate(op);
            }

            // null without a collation, or with the locale simple: the operators compare binary then
            StringCollator operatorColl = QueryHelper.getCollator(operatorCollation);
            Map<String, Object> matchCollation = operatorColl == null ? null : operatorCollation;

            List<Map<String, Object>> writeErrors = new ArrayList<>();
            List<Map<String, Object>> lst = find(db, collection, query, sort, null, collation, 0, multiple ? 0 : 1,
                                                 true);
            int matchedCount = (lst == null) ? 0 : lst.size();
            boolean insert = false;
            int count = 0;
            if (lst == null) {
                lst = new ArrayList<>();
            }

            if (upsert && lst.isEmpty()) {
                Map<String, Object> upsertDoc = new LinkedHashMap<>();
                // MongoDB seeds an upserted document with the equality predicates from the
                // query filter. Collect them — including those nested inside $and — so that
                // e.g. {$and:[{_id:"x"},{expires_at:{$lte:now}}]} still seeds _id:"x".
                // Operator predicates ($lte, $gt, $in, ...) are NOT applied, matching MongoDB.
                collectUpsertEqualityFields(query, upsertDoc);
                lst.add(upsertDoc);
                insert = true;
            }
            // Track modifications per object and collect upsert ids
            Set<Object> modified = new HashSet<>();
            List<Object> upsertedIds = new ArrayList<>();
            int modifiedCount = 0;

            // Check if this is a replacement document (no $ operators) vs an update document (has $ operators)
            boolean isReplacement = pipeline != null || op.keySet().stream().noneMatch(k -> k.startsWith("$"));
            // Fetch/build the store BEFORE any obj below gets mutated in place - see
            // getIndexStore's lifecycle contract. The upsert-insert path does not need this: its
            // physical insert happens later via storeInternal(), which fetches/maintains the same
            // (keyed by db+"."+collection) store itself.
            // As on mongod an update without a match creates no collection (MOR-223), getIndexStore() would. An upsert does,
            // also a refused one, as on mongod.
            CollectionIndexStore indexStore = lst.isEmpty() && existingCollection(db, collection) == null
                    ? new CollectionIndexStore() : getIndexStore(db, collection);
            // an upsert that inserts is checked by storeInternal
            CollectionValidator rule = validator(db, collection);

            // Phase B2, Task 7: the before-image only needs to be an unconditional, fully
            // independent deepClone(obj) when it can be observed OUTSIDE this write-lock-held,
            // single-threaded loop iteration - i.e. handed to a change-stream subscriber (dispatched
            // asynchronously, after the write lock is released - see update()/findAndOneAndUpdate())
            // or kept around for a transaction. Everywhere else (the common case: no watchers, no
            // transaction) a much cheaper buildPartialBeforeImage suffices - see its Javadoc for why
            // it is still exactly as correct for onUpdate and for the synchronous unique-violation
            // revert below. Computed once per update() call, not per matched document: hasSubscribers
            // and isTransactionInProgress are both call-invariant for the duration of this loop.
            boolean needsFullBeforeImage = hasSubscribers(db, collection) || isTransactionInProgress();
            // Precompute once (not per document, not per isReplacement branch): the top-level keys
            // the update operators are actually going to touch. A full-document replacement touches
            // everything, so that branch uses the document's own (pre-mutation) key set instead - see
            // the per-document isReplacement check below.
            Set<String> touchedTopLevelKeys = (needsFullBeforeImage || isReplacement) ? null
                                              : collectTouchedTopLevelKeys(op);

            // Validate positional-path usage and arrayFilters up front, before any document is
            // touched — MongoDB rejects these at parse time, even when no document matches.
            boolean updateHasPositional = false;
            Map<String, Map<String, Object>> filtersById = Map.of();
            if (isReplacement) {
                if (arrayFilters != null && !arrayFilters.isEmpty()) {
                    throw new MorphiumDriverException("arrayFilters may not be specified for replacement-style updates");
                }
            } else {
                Set<String> usedFilterIds = new LinkedHashSet<>();
                for (Object opCmd : op.values()) {
                    if (!(opCmd instanceof Map)) {
                        continue;
                    }
                    for (Object k : ((Map<String, Object>) opCmd).keySet()) {
                        for (String seg : ((String) k).split("\\.")) {
                            if ("$".equals(seg) || "$[]".equals(seg)) {
                                updateHasPositional = true;
                            } else if (seg.startsWith("$[") && seg.endsWith("]")) {
                                updateHasPositional = true;
                                usedFilterIds.add(seg.substring(2, seg.length() - 1));
                            }
                        }
                    }
                }
                filtersById = parseArrayFilters(arrayFilters);
                for (String id : usedFilterIds) {
                    if (!filtersById.containsKey(id)) {
                        throw updateError(2, // BadValue
                                          "No array filter found for identifier '" + id + "' in the update");
                    }
                }
                for (String id : filtersById.keySet()) {
                    if (!usedFilterIds.contains(id)) {
                        throw updateError(9, // FailedToParse
                                          "The array filter for identifier '" + id + "' was not used in the update");
                    }
                }
            }

            for (Map<String, Object> obj : lst) {
                // keep a before-image to detect if the object actually changed, to hand to
                // CollectionIndexStore.onUpdate, and to revert an in-place mutation if onUpdate
                // rejects it (unique violation) - see the needsFullBeforeImage comment above for why
                // the strategy differs.
                Map<String, Object> original;
                // True only for the deepClone branch below, and only there: that clone shares no
                // structure at all with the live document, and after the notification is queued
                // nothing in this method reads or mutates it again - so the change-stream path can
                // adopt it as the event's before-image instead of deep-copying it a second time
                // (issue #274). Deliberately false for both buildPartialBeforeImage branches (they
                // share untouched nested containers with the live document, see that method's
                // javadoc) and for the shallow-copy fallback.
                boolean originalIsExclusiveDeepCopy = false;
                if (needsFullBeforeImage) {
                    original = deepClone(obj);
                    if (original == null) {
                        original = new LinkedHashMap<>(obj); // fallback
                    } else {
                        originalIsExclusiveDeepCopy = true;
                    }
                    fullBeforeImageCloneCount++;
                } else if (isReplacement) {
                    // The whole document is about to be replaced (obj.clear() below) - every
                    // top-level key is "touched", so build the partial image against the document's
                    // own current key set (captured now, before any mutation).
                    original = buildPartialBeforeImage(obj, obj.keySet());
                } else {
                    original = buildPartialBeforeImage(obj, touchedTopLevelKeys);
                }

                // before the document is touched: a failure half way through must not look like nothing happened (#568)
                if (!insert) {
                    markChanged();
                }

                // Handle replacement document: replace entire document except _id
                if (isReplacement) {
                    Object idValue = obj.get("_id");
                    // a pipeline-style update: the stages turn the document into its replacement
                    Map<String, Object> replacement = pipelineExecutor == null ? op : applyUpdatePipeline(pipelineExecutor, pipeline, obj, variables);

                    // an upsert that inserts has an _id only if the filter named it
                    if ((!insert || idValue != null) && replacement.containsKey("_id") && !Objects.equals(replacement.get("_id"), idValue)) {
                        throw updateError(66, // ImmutableField
                                          "After applying the update, the (immutable) field '_id' was found to have been altered to _id: " + replacement.get("_id"));
                    }

                    obj.clear();
                    if (idValue != null) {
                        obj.put("_id", idValue);
                    } else if (pipeline != null && replacement.containsKey("_id")) {
                        // the _id a pipeline-style upsert sets is the first field, as on mongod
                        obj.put("_id", replacement.get("_id"));
                    }
                    obj.putAll(replacement);  // Copy all fields from replacement document

                    if (nestedTooDeep(obj, insert ? null : original)) {
                        obj.clear();
                        obj.putAll(original);
                        writeErrors.add(Doc.of("index", 0, "code", 15, "errmsg", updateTooDeep("update")));
                        break;
                    }

                    // Track modifications for watchers. A pipeline-style update compares like mongod and logs what changed.
                    // mongod logs and compares what the stages made, before the _id is put back in its place: a dropped or moved _id counts. An
                    // empty result changes nothing.
                    UpdateDelta delta = pipeline == null || insert || replacement.isEmpty() ? null : UpdateDelta.of(original, replacement);

                    // an insert modifies nothing
                    if (!insert && (pipeline == null ? !obj.equals(original) : delta != null)) {
                        modified.add(obj.get("_id"));
                        modifiedCount++;
                    }

                    if (!insert) {
                        // mongod refuses an update whose RESULT exceeds the BSON size limit -
                        // atomically, so the in-place replacement is rolled back before throwing
                        MorphiumDriverException refused = documentTooLarge(obj, true);

                        // a replacement that changes nothing is not validated, as mongod
                        if (refused == null && modified.contains(obj.get("_id"))) {
                            refused = validationError(rule, db, collection, original, obj);
                        }

                        if (refused != null) {
                            obj.clear();
                            obj.putAll(original);
                            throw refused;
                        }

                        // Keep the index store in sync with the in-place replacement. NOTE: this
                        // branch previously ran NO uniqueness validation at all on a full-document
                        // replace - a pre-existing gap. CollectionIndexStore.onUpdate enforces
                        // uniqueness as an inherent part of its contract, so wiring it in here
                        // (required to keep indexes correct - skipping it would leave the store
                        // permanently stale for every replaced document) also newly rejects a
                        // replace that violates a unique index, where it previously silently
                        // succeeded. This is a deliberate, flagged behavior change - see the Task 4
                        // report - not a silent Task 5 unique-semantics redesign. (The sibling
                        // $-operator branch below used to run a separate, now-removed
                        // enforceUniqueOrThrow() pre-check; both branches now rely solely on the
                        // store, which is the single source of truth for uniqueness - Task 5.)
                        try {
                            indexStore.onUpdate(original, obj);
                        } catch (MorphiumDriverException ex) {
                            obj.clear();
                            obj.putAll(original);
                            throw ex;
                        }
                        // The TTL field's value may have changed with the rest of the document -
                        // always push a fresh queue entry rather than trying to find/remove the
                        // old one (see ttlEnqueue's own Javadoc for why that's cheaper).
                        ttlEnqueue(db, collection, obj);
                    }

                    // A full-document replacement is a change like any other and must reach the
                    // watchers (#288). This branch used to fall straight through to the continue
                    // below, so the document was replaced, the index store updated and the TTL
                    // re-queued - but no change-stream event was ever emitted: a silent write.
                    // mongod reports such an update as operationType "replace", carrying the new
                    // fullDocument and deliberately NO updateDescription (a replacement has no
                    // meaningful per-field delta), which is exactly the shape built here.
                    // Only notify when the document actually changed - mongod writes no oplog
                    // entry for a replacement that leaves the document identical, so no event
                    // follows there either. "modified" was filled with exactly that condition above.
                    if (!insert && modified.contains(obj.get("_id"))) {
                        if (delta != null && !delta.replacement) {
                            // a copy: the delta refers to values that are in the store now, and a later write changes them in place
                            queueChange(pendingNotifications, new PendingNotification(db, collection, "update", obj, copyOrdered(delta.updatedFields),
                                                     delta.removedFields, original, originalIsExclusiveDeepCopy).truncated(delta.truncatedArrays));
                        } else {
                            queueChange(pendingNotifications, new PendingNotification(db, collection, "replace", obj,
                                                     null, null, original, originalIsExclusiveDeepCopy));
                        }
                    }
                    continue;  // Skip to next document, no need to process as update operators
                }

                // Positional segments ($, $[], $[id]) depend on the individual document's array
                // contents, so they are rewritten to concrete numeric paths per document before
                // the operator dispatch runs.
                Map<String, Object> docOp = updateHasPositional
                                            ? resolvePositionalPaths(op, obj, positionalQuery, filtersById, matchCollation)
                                            : op;

                // A statement is atomic per document: whatever fails below - an exception or a write error - restores the document, so that it
                // is changed completely or not at all. The documents of a multi update that were done before stay changed, like on a real MongoDB.
                int writeErrorsBefore = writeErrors.size();
                try {
                    for (String operand : docOp.keySet()) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> cmd = (Map<String, Object>) docOp.get(operand);

                        // A filtered positional path matching no array element expands to nothing —
                        // MongoDB treats that as a successful no-op, not an error.
                        if (cmd != null && cmd.isEmpty()) {
                            continue;
                        }

                        switch (operand) {
                            case "$set":

                                // $set:{"field":"value", "other_field": 123}
                                applySetFields(obj, cmd, writeErrors);

                                break;

                            case "$setOnInsert":

                                // $setOnInsert applies its fields ONLY when the upsert results in an
                                // insert. On a pure update (the document already existed) it is a no-op,
                                // matching MongoDB semantics. This lets callers seed insert-only fields
                                // such as a String _id, an initial @Version value or a creationSource
                                // without overwriting them on subsequent updates.
                                if (insert) {
                                    applySetFields(obj, cmd, writeErrors);
                                }

                                break;

                            case "$unset":

                                // $unset: { <field1>: "", ... } - supports dotted paths into nested documents
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    unsetField(obj, entry.getKey());
                                }

                                break;

                            case "$inc":

                                // $inc: { <field1>: <amount1>, <field2>: <amount2>, ... }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    requireViablePath(obj, entry.getKey());
                                    Object value = readPathValue(obj, entry.getKey());

                                    if (value == null) {
                                        // a missing field is created, an explicit null is no number (mongod 14)
                                        if (pathPresent(obj, entry.getKey())) {
                                            throw nonNumericField("$inc", obj, entry.getKey(), null);
                                        }

                                        value = 0;
                                    } else if (!(value instanceof Number)) {
                                        throw nonNumericField("$inc", obj, entry.getKey(), value);
                                    }

                                    value = addNumbers((Number) value, (Number) entry.getValue());

                                    Object currentValue = readPathValue(obj, entry.getKey());
                                    if (!Objects.equals(currentValue, value)) {
                                        modified.add(obj.get("_id"));
                                    }

                                    if (value != null) {
                                        writePathValue(obj, entry.getKey(), value);
                                    } else {
                                        unsetField(obj, entry.getKey());
                                    }
                                }

                                break;

                            case "$currentDate":

                                // $currentDate: { <field1>: <typeSpecification1>, ... }, checked by validateUpdate
                                // writePathValue (not setByPath) so concrete numeric paths from positional resolution descend into arrays.
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    requireViablePath(obj, entry.getKey());
                                    boolean timestamp = entry.getValue() instanceof Map<?, ?> spec && "timestamp".equals(spec.get("$type"));
                                    writePathValue(obj, entry.getKey(), timestamp ? nextTimestamp() : new Date());
                                    modified.add(obj.get("_id"));
                                }

                                break;

                            case "$mul":

                                // $mul: { <field1>: <number1>, ... }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    requireViablePath(obj, entry.getKey());
                                    Object value = readPathValue(obj, entry.getKey());

                                    if (value == null) {
                                        // an explicit null is no number (mongod 14)
                                        if (pathPresent(obj, entry.getKey())) {
                                            throw nonNumericField("$mul", obj, entry.getKey(), null);
                                        }

                                        // MongoDB creates a missing $mul target as 0 rather than treating
                                        // the whole operation as a no-op (#249). Written directly (not via
                                        // the multiply branches below) so a non-Integer multiplier cannot
                                        // provoke a cast mismatch.
                                        writePathValue(obj, entry.getKey(), zeroOfTypeOf(entry.getValue()));
                                        modified.add(obj.get("_id"));
                                        continue;
                                    }

                                    if (!(value instanceof Number)) {
                                        throw nonNumericField("$mul", obj, entry.getKey(), value);
                                    }

                                    value = multiplyNumbers((Number) value, (Number) entry.getValue());

                                    Object currentValue = readPathValue(obj, entry.getKey());
                                    if (!Objects.equals(currentValue, value)) {
                                        modified.add(obj.get("_id"));
                                    }

                                    if (value != null) {
                                        writePathValue(obj, entry.getKey(), value);
                                    } else {
                                        unsetField(obj, entry.getKey());
                                    }
                                }

                                break;

                            case "$rename":

                                // $rename: { <field1>: <newName1>, <field2>: <newName2>, ... }
                                // Previously this used flat Map.get/put/remove against the literal key, so a
                                // dotted source ("a.b") never resolved and the code destructively removed the
                                // TARGET field instead (#249). Source and target are now both resolved as
                                // paths, and a $rename whose source does not exist is a no-op, as in MongoDB.
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    String source = entry.getKey();
                                    String targetName = String.valueOf(entry.getValue());

                                    if (!containsByPath(obj, source)) {
                                        continue;
                                    }

                                    Object renamedValue = getByPath(obj, source);
                                    unsetField(obj, source);
                                    setByPath(obj, targetName, renamedValue);
                                    modified.add(obj.get("_id"));
                                }

                                break;

                            case "$min":

                                // $min: { <field1>: <value1>, ... }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    if (entry.getValue() == null) {
                                        continue;
                                    }

                                    Object value = readPathValue(obj, entry.getKey());

                                    // An absent field is seeded with the incoming value (MongoDB semantics);
                                    // the old code called compareTo on null and threw an NPE (#249).
                                    if (value == null) {
                                        writePathValue(obj, entry.getKey(), entry.getValue());
                                        modified.add(obj.get("_id"));
                                        continue;
                                    }

                                    // BSON comparison order across types, numbers by value (MOR-055)
                                    if (BsonOrder.compare(value, entry.getValue(), operatorColl) > 0) {
                                        modified.add(obj.get("_id"));
                                        writePathValue(obj, entry.getKey(), entry.getValue());
                                    }
                                }

                                break;

                            case "$max":

                                // $max: { <field1>: <value1>, ... }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    if (entry.getValue() == null) {
                                        continue;
                                    }

                                    Object value = readPathValue(obj, entry.getKey());

                                    // Absent field: seed with the incoming value instead of NPE'ing (#249).
                                    if (value == null) {
                                        writePathValue(obj, entry.getKey(), entry.getValue());
                                        modified.add(obj.get("_id"));
                                        continue;
                                    }

                                    // BSON comparison order across types, numbers by value (MOR-055)
                                    if (BsonOrder.compare(value, entry.getValue(), operatorColl) < 0) {
                                        writePathValue(obj, entry.getKey(), entry.getValue());
                                        modified.add(obj.get("_id"));
                                    }
                                }

                                break;

                            case "$pull":

                                // $pull: { <field1>: <value|condition>, <field2>: <value|condition>, ... }
                                // Examples:
                                // $pull: { fruits: { $in: [ "apples", "oranges" ] }, vegetables: "carrots" }
                                // $pull: { votes: { $gte: 6 } }
                                // $pull: { results: {$elemMatch: { score: 8 , item: "B" } }}
                                // $pull: { results: { answers: { $elemMatch: { q: 2, a: { $gte: 8 } } } } }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    Object rawArray = readPathValue(obj, entry.getKey());

                                    if (!(rawArray instanceof List)) {
                                        // a missing field is nothing to pull from, any other value is no array (mongod 2)
                                        if (pathPresent(obj, entry.getKey())) {
                                            throw updateError(2, // BadValue
                                                              "Cannot apply $pull to a non-array value");
                                        }

                                        continue;
                                    }

                                    List values = new ArrayList((List) rawArray);
                                    Object condition = entry.getValue();
                                    // MOR-179, MOR-183: a condition that is a document, also one of $and, $or or $nor, is a query on the element itself. A condition
                                    // of operators, $elemMatch among them, is applied to the element as to the value of a field.
                                    boolean conditionIsDocumentQuery = condition instanceof Map<?, ?> m && FilterSyntax.isElementQuery(m);

                                    // dotted keys (e.g. positional-resolved "items.0.tags") cannot serve as
                                    // the synthetic field name — QueryHelper would interpret the dots as a
                                    // path into the synthetic doc
                                    String matchField = entry.getKey().indexOf('.') < 0 ? entry.getKey() : "v";
                                    Map<String, Object> subquery = Doc.of(matchField, condition);
                                    List filteredValues = new ArrayList();
                                    // under a collation matchesQuery compiles anew on every call: once for the whole array
                                    CompiledQuery collated = matchCollation == null ? null
                                                             : CompiledQuery.compile(conditionIsDocumentQuery ? (Map<String, Object>) condition : subquery,
                                                                     matchCollation);

                                    for (Object value : values) {
                                        boolean matches;

                                        if (conditionIsDocumentQuery) {
                                            matches = value instanceof Map && (collated != null ? collated.matches((Map<String, Object>) value)
                                                      : QueryHelper.matchesQuery((Map<String, Object>) condition, (Map<String, Object>) value, null));
                                        } else {
                                            matches = collated != null ? collated.matches(Doc.of(matchField, value))
                                                      : QueryHelper.matchesQuery(subquery, Doc.of(matchField, value), null);
                                        }

                                        if (!matches) {
                                            filteredValues.add(value);
                                        }
                                    }

                                    boolean valueIsChanged = !filteredValues.containsAll(values)
                                                             || !values.containsAll(filteredValues);

                                    if (valueIsChanged) {
                                        modified.add(obj.get("_id"));
                                    }

                                    writePathValue(obj, entry.getKey(), filteredValues);
                                }

                                break;

                            case "$pullAll":

                                // $pullAll: { <field1>: [ <value1>, <value2> ... ], ... }
                                // Examples:
                                // $pullAll: { scores: [ 0, 5 ] }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    Object rawList = readPathValue(obj, entry.getKey());

                                    if (rawList == null) {
                                        // missing field: $pullAll is a no-op in MongoDB
                                        continue;
                                    }

                                    List v = new ArrayList((List) rawList);
                                    List objectsToBeDeleted = (List) entry.getValue();
                                    // BSON equality, as $addToSet (MOR-055, MOR-137): List.contains/removeAll
                                    // compare a byte[] by identity and would never pull an equal array
                                    boolean valueIsChanged;

                                    if (operatorColl == null) {
                                        valueIsChanged = v.removeIf(existing -> objectsToBeDeleted.stream().anyMatch(toDelete -> bsonEquals(existing, toDelete)));
                                    } else {
                                        Set<Object> keys = collationKeys(objectsToBeDeleted, operatorColl);
                                        valueIsChanged = v.removeIf(existing -> keys.contains(QueryHelper.collationKey(existing, operatorColl)));
                                    }

                                    if (valueIsChanged) {
                                        modified.add(obj.get("_id"));
                                    }

                                    writePathValue(obj, entry.getKey(), v);
                                }

                                break;

                            case "$pop":

                                // $pop: { <field1>: <-1 | 1>, <field2>: <-1 | 1>, ... }
                                // -1 removes first element, 1 removes last element
                                // Examples:
                                // $pop: { scores: 1 } // removes last element
                                // $pop: { scores: -1 } // removes first element
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    String field = entry.getKey();
                                    Object existing;

                                    if (field.contains(".")) {
                                        existing = getByPathArrayAware(obj, field);
                                    } else {
                                        existing = obj.get(field);
                                    }

                                    if (existing instanceof List) {
                                        List originalList = (List) existing;
                                        if (!originalList.isEmpty()) {
                                            // Create a mutable copy in case the list is immutable
                                            List v = new ArrayList(originalList);
                                            int position = ((Number) entry.getValue()).intValue();
                                            if (position < 0) {
                                                // Remove first element
                                                v.remove(0);
                                            } else {
                                                // Remove last element
                                                v.remove(v.size() - 1);
                                            }
                                            // Update the document with the modified list
                                            if (field.contains(".")) {
                                                setByPathArrayAware(obj, field, v);
                                            } else {
                                                obj.put(field, v);
                                            }
                                            modified.add(obj.get("_id"));
                                        }
                                    } else if (pathPresent(obj, field)) {
                                        throw updateError(14, // TypeMismatch
                                                          "Path '" + field + "' contains an element of non-array type '" + bsonTypeName(existing) + "'");
                                    }
                                }

                                break;

                            case "$addToSet":
                            case "$push":
                            case "$pushAll":

                                // $addToSet: { <field1>: <value1>, ... }
                                // $push:{"field":"value"}
                                // $pushAll:{"field":["value","value",...]}
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    String field = entry.getKey();
                                    List v;
                                    boolean created = false;

                                    // mongod parity (#291): a MISSING field gets the array created, but a
                                    // field explicitly stored as null is a non-array value and must fail
                                    // ("Cannot apply $addToSet to non-array field ... has non-array type
                                    // null"). Legacy/foreign writers produce such documents; treating them
                                    // like missing hid exactly the failure mode messaging trips over.
                                    if (field.contains(".")) {
                                        Object existing = getByPathArrayAware(obj, field);

                                        if (existing == null) {
                                            if (isExplicitNullAtPath(obj, field)) {
                                                throw notAnArray(operand, obj, field, null);
                                            }
                                            v = new ArrayList<>();
                                            setByPathArrayAware(obj, field, v);
                                            created = true;
                                        } else if (existing instanceof List) {
                                            v = (List) existing;
                                        } else {
                                            throw notAnArray(operand, obj, field, existing);
                                        }
                                    } else {
                                        Object existing = obj.get(field);

                                        if (existing == null) {
                                            if (obj.containsKey(field)) {
                                                throw notAnArray(operand, obj, field, null);
                                            }
                                            v = new ArrayList<>();
                                            obj.put(field, v);
                                            created = true;
                                        } else if (existing instanceof List) {
                                            v = (List) existing;
                                        } else {
                                            throw notAnArray(operand, obj, field, existing);
                                        }
                                    }

                                    boolean changed = created;
                                    Object rawValue = entry.getValue();

                                    List<Object> valuesToAdd = new ArrayList<>();
                                    Integer position = null;
                                    Integer slice = null;
                                    Object sortSpec = null;

                                    if (rawValue instanceof Map valueMap && valueMap.containsKey("$each")) {
                                        Object eachVal = valueMap.get("$each");

                                        if (!(eachVal instanceof List)) {
                                            throw updateError(2, // BadValue
                                                              "The argument to $each in " + operand + " must be an array but it was of type: " + bsonTypeName(eachVal));
                                        }

                                        valuesToAdd.addAll((List<Object>) eachVal);

                                        if (valueMap.containsKey("$position")
                                                && valueMap.get("$position") instanceof Number) {
                                            position = ((Number) valueMap.get("$position")).intValue();
                                        }

                                        if (valueMap.containsKey("$slice") && valueMap.get("$slice") instanceof Number) {
                                            slice = ((Number) valueMap.get("$slice")).intValue();
                                        }

                                        // $sort was previously not referenced at all - any $sort modifier was
                                        // silently ignored and the array kept insertion order (#249).
                                        if (valueMap.containsKey("$sort")) {
                                            sortSpec = valueMap.get("$sort");
                                        }
                                    } else if (operand.equals("$pushAll") && rawValue instanceof List) {
                                        valuesToAdd.addAll((List<Object>) rawValue);
                                    } else {
                                        valuesToAdd.add(rawValue);
                                    }

                                    if (operand.equals("$addToSet") && operatorColl != null) {
                                        Set<Object> present = collationKeys(v, operatorColl);

                                        for (Object elem : valuesToAdd) {
                                            if (present.add(QueryHelper.collationKey(elem, operatorColl))) {
                                                v.add(elem);
                                                changed = true;
                                            }
                                        }
                                    } else if (operand.equals("$addToSet")) {
                                        for (Object elem : valuesToAdd) {
                                            // BSON equality (MOR-055): 1 and 1.0 are the same value, a document is the same only with the same field order
                                            if (v.stream().noneMatch(existingElem -> bsonEquals(existingElem, elem))) {
                                                v.add(elem);
                                                changed = true;
                                            }
                                        }
                                    } else {
                                        if (position != null) {
                                            int insertAt = Math.min(Math.max(position, 0), v.size());
                                            for (Object elem : valuesToAdd) {
                                                v.add(insertAt++, elem);
                                            }
                                        } else {
                                            v.addAll(valuesToAdd);
                                        }

                                        if (!valuesToAdd.isEmpty()) {
                                            changed = true;
                                        }

                                        // MongoDB applies the modifiers in the order $each -> $sort -> $slice.
                                        if (sortSpec != null) {
                                            sortPushedArray(v, sortSpec, operatorColl);
                                            changed = true;
                                        }

                                        if (slice != null) {
                                            if (slice >= 0) {
                                                while (v.size() > slice) {
                                                    v.remove(v.size() - 1);
                                                }
                                            } else {
                                                while (v.size() > Math.abs(slice)) {
                                                    v.remove(0);
                                                }
                                            }
                                        }
                                    }

                                    if (changed) {
                                        modified.add(obj.get("_id"));
                                    }
                                }

                                break;

                            case "$bit":

                                // $bit: { <field>: { <and|or|xor>: <int|long> } }
                                for (Map.Entry<String, Object> entry : cmd.entrySet()) {
                                    String field = entry.getKey();

                                    if (!(entry.getValue() instanceof Map)) {
                                        throw new MorphiumDriverException(
                                                        "The $bit modifier requires an embedded document: {$bit: {field: {and/or/xor: #}}}");
                                    }

                                    Map<String, Object> spec = (Map<String, Object>) entry.getValue();

                                    if (spec.isEmpty()) {
                                        throw new MorphiumDriverException(
                                                        "You must pass in at least one bit operation to $bit");
                                    }

                                    Object current = readPathValue(obj, field);

                                    // MongoDB treats a missing field as int 0 and creates it
                                    if (current == null) {
                                        current = 0;
                                    }

                                    if (!(current instanceof Integer) && !(current instanceof Long)) {
                                        throw new MorphiumDriverException(
                                                        "Cannot apply $bit to a value of non-integral type: field '" + field + "'");
                                    }

                                    for (Map.Entry<String, Object> bitOp : spec.entrySet()) {
                                        Object operandVal = bitOp.getValue();

                                        if (!(operandVal instanceof Integer) && !(operandVal instanceof Long)) {
                                            throw new MorphiumDriverException(
                                                            "The $bit modifier field must be an Integer(32/64 bit integer)");
                                        }

                                        // any long involved (field or operand) promotes the result to long
                                        boolean asLong = current instanceof Long || operandVal instanceof Long;
                                        long cur = ((Number) current).longValue();
                                        long arg = ((Number) operandVal).longValue();
                                        long result;

                                        switch (bitOp.getKey()) {
                                            case "and":
                                                result = cur & arg;
                                                break;

                                            case "or":
                                                result = cur | arg;
                                                break;

                                            case "xor":
                                                result = cur ^ arg;
                                                break;

                                            default:
                                                throw new MorphiumDriverException(
                                                                "The $bit modifier only supports 'and', 'or', and 'xor', not: '"
                                                                + bitOp.getKey() + "'");
                                        }

                                        current = asLong ? (Object) result : (Object) (int) result;
                                    }

                                    Object before = readPathValue(obj, field);
                                    if (!Objects.equals(before, current)) {
                                        modified.add(obj.get("_id"));
                                    }
                                    writePathValue(obj, field, current);
                                }

                                break;

                            default:
                                throw updateError(9, "Unknown modifier: " + operand);
                        }
                    }

                    // the _id is immutable: any operator that changes or removes it fails, after the fact (mongod 66). An upsert that inserts
                    // is bound to the _id that the filter named, if it did.
                    if ((!insert || original.containsKey("_id")) && !Objects.equals(original.get("_id"), obj.get("_id"))) {
                        throw updateError(66, // ImmutableField
                                          "After applying the update, the (immutable) field '_id' was found to have been altered to _id: " + obj.get("_id"));
                    }
                } catch (RuntimeException ex) {
                    obj.clear();
                    obj.putAll(original);
                    throw ex;
                }

                // before anything below recurses over the changed document
                if (writeErrors.size() == writeErrorsBefore && nestedTooDeep(obj, insert ? null : original)) {
                    writeErrors.add(Doc.of("index", 0, "code", 15, "errmsg", updateTooDeep("update")));
                }

                if (writeErrors.size() > writeErrorsBefore) {
                    // a write error (path below a scalar, dollar-prefixed name) fails the whole statement; a multi update stops here
                    obj.clear();
                    obj.putAll(original);
                    break;
                }

                // determine if this document has actually changed
                boolean objChanged;
                try {
                    // by content (MOR-137): a $set of an equal byte[] puts another array object into the document and changes nothing
                    objChanged = !QueryHelper.contentEquals(original, obj) || modified.contains(obj.get("_id"));
                } catch (Exception ignored) {
                    objChanged = !modified.isEmpty();
                }

                if (!insert && objChanged) {
                    modifiedCount++;
                }

                if (!insert) {
                    // mongod refuses an update whose RESULT exceeds the BSON size limit (10334,
                    // checked against limit + 16KB internal margin) - atomically, so the in-place
                    // mutation is rolled back exactly like the unique-violation path below
                    MorphiumDriverException refused = documentTooLarge(obj, true);

                    // an update that changes nothing is not validated, also on a document that is invalid already
                    if (refused == null && objChanged) {
                        refused = validationError(rule, db, collection, original, obj);
                    }

                    if (refused != null) {
                        obj.clear();
                        obj.putAll(original);
                        throw refused;
                    }

                    // Enforce uniqueness after modification; rollback if violation. "obj" was
                    // mutated in place above (same live reference the store's buckets already
                    // hold), so this is exactly the onUpdate(before, after) shape the store
                    // expects - onUpdate is the sole uniqueness check here (Phase B1, Task 5;
                    // the old separate enforceUniqueOrThrow() scan-based pre-check was removed
                    // as redundant). onUpdate's own CALLER OBLIGATION ON FAILURE (see
                    // CollectionIndexStore.onUpdate's Javadoc) requires reverting the in-place
                    // mutation if it throws, which the catch below does.
                    try {
                        indexStore.onUpdate(original, obj);
                    } catch (MorphiumDriverException ex) {
                        // rollback
                        obj.clear();
                        obj.putAll(original);
                        throw ex;
                    }
                    // The TTL field's value may have changed with the rest of the document -
                    // always push a fresh queue entry rather than trying to find/remove the old
                    // one (see ttlEnqueue's own Javadoc for why that's cheaper).
                    ttlEnqueue(db, collection, obj);
                    // These two only read "original"; queuing the notification below is its last
                    // use here, which is what lets the change-stream path take it over verbatim
                    // when it is a full deepClone (originalIsExclusiveDeepCopy - issue #274).
                    Map<String, Object> updatedMap = computeUpdatedFields(original, obj);
                    List<String> removedList = computeRemovedFields(original, obj);
                    queueChange(pendingNotifications, new PendingNotification(db, collection, "update", obj, updatedMap,
                                             removedList, original, originalIsExclusiveDeepCopy));
                }
            }
            if (insert && writeErrors.isEmpty()) {
                // The document of an upsert that matched nothing is INSERTED. storeInternal() has save() semantics - it replaces a document with the same
                // _id - which silently overwrote a document that the filter did not match (a held lease taken over by a second contender, MOR-030). A real MongoDB
                // answers with E11000, so do we; nothing has been written at this point.
                for (Map<String, Object> d : lst) {
                    Object newId = d.get("_id");

                    if (newId != null && !indexStore.equalityLookup(CollectionIndexStore.ID_INDEX_NAME, IndexKey.of(java.util.Collections.singletonList(newId))).isEmpty()) {
                        MorphiumDriverException dup = new MorphiumDriverException("E11000 duplicate key error collection: " + db + "." + collection
                                + " index: _id_ dup key: { _id: " + newId + " }");
                        dup.setMongoCode(11000);
                        throw dup;
                    }
                }

                storeInternal(db, collection, lst, wc, pendingNotifications);
                // collect upserted ids (single upsert typical)
                for (Map<String, Object> d : lst) {
                    if (d.get("_id") != null) {
                        upsertedIds.add(d.get("_id"));
                    }
                }
            }
            Doc res = Doc.of("n", (Object) matchedCount, "nModified", modifiedCount, "modified", modifiedCount);
            if (!upsertedIds.isEmpty()) {
                res.put("upsertedIds", upsertedIds);
            }
            if (!writeErrors.isEmpty()) {
                res.put("writeErrors", writeErrors);
            }
            return res;
        }
    }

    private void notifyWatchers(String db, String collection, String op, Map doc) {
        notifyWatchers(db, collection, op, doc, null, null, null);
    }

    private void notifyWatchers(String db, String collection, String op, Map doc, Map<String, Object> updatedFields,
                                List<String> removedFields) {
        notifyWatchers(db, collection, op, doc, updatedFields, removedFields, null);
    }

    /** Drains one deferred notification - see {@link PendingNotification}. */
    private void notifyWatchers(PendingNotification notification) {
        notifyWatchers(notification.db, notification.collection, notification.op, notification.doc,
                       notification.updatedFields, notification.removedFields, notification.beforeDocument,
                       notification.beforeDocumentIsExclusiveCopy, notification.truncatedArrays);
    }

    /**
     * {
     * _id : { <BSON Object> },
     * "operationType" : "<operation>",
     * "fullDocument" : { <document> },
     * "ns" : {
     * "db" : "<database>",
     * "coll" : "<collection"
     * },
     * "to" : {
     * "db" : "<database>",
     * "coll" : "<collection"
     * },
     * "documentKey" : { "_id" : <ObjectId> },
     * "updateDescription" : {
     * "updatedFields" : { <document> },
     * "removedFields" : [ "<field>", ... ]
     * }
     * "clusterTime" : <Timestamp>,
     * "txnNumber" : <NumberLong>,
     * "lsid" : {
     * "id" : <UUID>,
     * "uid" : <BinData>
     * }
     * }
     */
    private void notifyWatchers(String db, String collection, String op, Map doc, Map<String, Object> updatedFields,
                                List<String> removedFields, Map<String, Object> beforeDocument) {
        notifyWatchers(db, collection, op, doc, updatedFields, removedFields, beforeDocument, false);
    }

    /**
     * @param beforeDocumentIsExclusiveCopy {@code true} promises that {@code beforeDocument} is
     *        already a fully independent deep copy (no structure shared with any live stored
     *        document) whose ownership the caller hands over here for good - it neither reads nor
     *        mutates it afterwards. Only then may {@link #buildChangeStreamEvent} adopt the map as
     *        the event's before-image instead of deep-copying it a second time (issue #274). Pass
     *        {@code false} - the default of every other overload - whenever {@code beforeDocument}
     *        is a live reference, aliases {@code doc}, or is a
     *        {@link #buildPartialBeforeImage} result that still shares nested containers with the
     *        stored document. This says nothing about {@code doc}: the after-image is a live,
     *        in-place-mutated document on every path and is always deep-copied.
     */
    private void notifyWatchers(String db, String collection, String op, Map doc, Map<String, Object> updatedFields,
                                List<String> removedFields, Map<String, Object> beforeDocument,
                                boolean beforeDocumentIsExclusiveCopy) {
        notifyWatchers(db, collection, op, doc, updatedFields, removedFields, beforeDocument, beforeDocumentIsExclusiveCopy, null);
    }

    private void notifyWatchers(String db, String collection, String op, Map doc, Map<String, Object> updatedFields,
                                List<String> removedFields, Map<String, Object> beforeDocument,
                                boolean beforeDocumentIsExclusiveCopy, List<Map<String, Object>> truncatedArrays) {
        // Writes inside a suppressChangeStreamEvents() scope (replication initial sync: wipe +
        // snapshot copy) are never observable via the change stream - neither recorded into the
        // history nor dispatched to live subscribers. See the scope's javadoc for why.
        if (Boolean.TRUE.equals(changeStreamSuppressed.get())) {
            return;
        }
        // The caller holds the write lock of the collection: the sequence assigned below is the order of the writes (#607). The event
        // is built (documents copied) first, so that sequenceLock, which all writers share, is only held for the sequence and the history.
        ChangeStreamEventInfo eventInfo;

        try {
            eventInfo = buildChangeStreamEvent(db, collection, op, doc, updatedFields, removedFields,
                                               beforeDocument, beforeDocumentIsExclusiveCopy, truncatedArrays);
        } catch (RuntimeException | Error e) {
            eventLost(db, collection, op, e);
            throw e;
        }

        if (eventInfo == null) {
            return;
        }

        CommitScope pending = committing.get();

        if (pending != null) {
            pending.events.add(eventInfo);
            return;
        }

        sequenceLock.lock();

        try {
            eventInfo.assignSequence(changeStreamSequence.incrementAndGet());

            // an event of a database that was dropped meanwhile is stale
            if (!"drop".equals(op) && collection != null) {
                Long dropSeq = lastDropSequence.get(db + "." + collection);
                Long dbDropSeq = lastDropSequence.get(db);

                if ((dropSeq != null && eventInfo.token <= dropSeq) || (dbDropSeq != null && eventInfo.token <= dbDropSeq)) {
                    return;
                }
            }

            changeStreamHistory.addLast(eventInfo);
            changeStreamHistorySize.incrementAndGet();
            changeStreamHistoryBytes.addAndGet(eventInfo.estimatedBytes);

            if (hasSubscribers(db, collection)) {
                if (serverMode) {
                    deliveryQueue.add(eventInfo);
                    lastQueuedSequence = eventInfo.token;
                    publication.get().queued = eventInfo.token;
                } else {
                    // only queues the event, in the order of the sequence
                    dispatchEvent(eventInfo);
                }
            }
        } finally {
            sequenceLock.unlock();
        }

        evictChangeStreamHistory();
        deliverPending();
    }

    /**
     * Publishes the events of one commit, under the collection locks: they get consecutive sequences in one step, so no other event is
     * between them and {@code getChangeStreamSequence} is never inside the block, and each carries the {@link #COMMIT_MARKER}.
     */
    private void publishCommit(CommitScope commit) {
        int count = commit.events.size();

        if (count == 0) {
            return;
        }

        sequenceLock.lock();

        try {
            long sequence = changeStreamSequence.getAndAdd(count);
            // decided once for the block: a stream does not start to be served in the middle of it
            boolean subscribed = commit.events.stream().anyMatch(e -> hasSubscribers(e.db, e.collection));

            for (int i = 0; i < count; i++) {
                ChangeStreamEventInfo eventInfo = commit.events.get(i);
                eventInfo.commitMarker = Doc.of("id", commit.transactionId, "index", i, "count", count);
                eventInfo.assignSequence(++sequence);
                changeStreamHistory.addLast(eventInfo);
                changeStreamHistorySize.incrementAndGet();
                changeStreamHistoryBytes.addAndGet(eventInfo.estimatedBytes);

                if (subscribed) {
                    if (serverMode) {
                        deliveryQueue.add(eventInfo);
                        lastQueuedSequence = eventInfo.token;
                        publication.get().queued = eventInfo.token;
                    } else {
                        dispatchEvent(eventInfo);
                    }
                }
            }
        } finally {
            sequenceLock.unlock();
        }

        evictChangeStreamHistory();
        deliverPending();
    }

    /**
     * The event of an applied write could not be built. Nobody may continue past the gap: the write takes its sequence, every
     * stream that would have received the event ends there with ChangeStreamHistoryLost, and no resume from before it is
     * admitted. A replication secondary resyncs.
     */
    private void eventLost(String db, String collection, String op, Throwable cause) {
        sequenceLock.lock();

        try {
            ChangeStreamEventInfo marker = new ChangeStreamEventInfo(db, collection, Doc.of("operationType", op), System.currentTimeMillis());
            marker.assignSequence(changeStreamSequence.incrementAndGet());
            marker.lost = cause;
            lastLostSequence.set(marker.token);

            // the marker is delivered in its place: the streams get everything before it, then they end
            if (hasSubscribers(db, collection)) {
                if (serverMode) {
                    deliveryQueue.add(marker);
                    lastQueuedSequence = marker.token;
                    publication.get().queued = marker.token;
                } else {
                    dispatchEvent(marker);
                }
            }
        } finally {
            sequenceLock.unlock();
        }

        deliverPending();
    }

    private void evictChangeStreamHistory() {
        long budget = changeStreamHistoryByteBudget;

        // Evict oldest while either bound is exceeded. The newest event is never evicted (size > 1
        // guard on the byte branch), so an event larger than the whole budget stays buffered as the
        // only entry instead of looping forever.
        while (true) {
            boolean overCount = changeStreamHistorySize.get() > changeStreamHistoryLimit;
            boolean overBytes = budget > 0 && changeStreamHistoryBytes.get() > budget
                && changeStreamHistorySize.get() > 1;

            if (!overCount && !overBytes) {
                break;
            }

            ChangeStreamEventInfo evicted = changeStreamHistory.pollFirst();

            if (evicted == null) {
                break; // deque already empty
            }

            accountCapacityEviction(evicted);

            if (!overCount) {
                changeStreamHistoryEvictedForBudget.incrementAndGet();
                long now = System.currentTimeMillis();

                if (now - lastBudgetEvictWarnAt > 60_000) {
                    lastBudgetEvictWarnAt = now;
                    log.warn("Replay buffer byte budget ({} bytes) exceeded - evicting oldest change "
                        + "events; the resume window is shrinking (bulk writes of large documents?)", budget);
                }
            }
        }
    }

    /**
     * Server mode: returns when the events this thread published are delivered, in the order of the sequence. One thread
     * delivers at a time, and it delivers what has queued up meanwhile as well, for the others, which only wait for it. Does
     * nothing while the thread holds a lock of a write path, the release of the last one calls this again. A write made by a
     * subscriber callback is delivered after the current event, by the loop that runs the callback.
     */
    private void deliverPending() {
        Publication p = publication.get();

        if (p.locksHeld > 0 || p.delivering || p.queued == 0) {
            return;
        }

        p.delivering = true;

        try {
            int waited = 0;

            while (deliveredSequence < p.queued) {
                if (deliveryLock.tryLock()) {
                    try {
                        deliverQueued(p);
                    } finally {
                        deliveryLock.unlock();
                    }

                    break;
                }

                // no queueing for the lock: with the lock handed from writer to writer each one would deliver only its own event
                if (++waited < 64) {
                    Thread.onSpinWait();
                } else {
                    java.util.concurrent.locks.LockSupport.parkNanos(20_000);
                }
            }
        } finally {
            p.delivering = false;
            p.queued = 0;
        }
    }

    private void deliverQueued(Publication p) {
        long queuedByNow = lastQueuedSequence;
        ChangeStreamEventInfo next;

        // p.queued grows while this runs if a callback writes
        while ((next = deliveryQueue.peek()) != null && next.token <= Math.max(queuedByNow, p.queued)) {
            deliveryQueue.poll();
            deliver(next);
            deliveredSequence = next.token;
        }
    }

    /**
     * MongoDB's "expanded" change stream events (6.0+): index DDL, which a watch only sees when
     * it asked for it with {@code showExpandedEvents: true}. Everything else - messaging, cache
     * synchronisation, application change streams - keeps seeing data events only, exactly as
     * against mongod. PoppyDB's replication asks for them (#386): index builds and drops
     * replicate in order with the data, instead of only through the periodic index diff.
     */
    static boolean isExpandedEvent(String op) {
        return "create".equals(op) || "modify".equals(op) || "createIndexes".equals(op) || "dropIndexes".equals(op);
    }

    /**
     * Emits an index DDL event. Routed through {@link #notifyWatchers} like a write so it gets
     * a sequence token, lands in the replay buffer (a reconnecting secondary resumes into it)
     * and is dispatched in order with the surrounding data events - an index build that is
     * only replicated by a periodic diff is lost when the leader changes inside the diff
     * interval (#386). {@code indexes} is the {@code operationDescription.indexes} list of
     * MongoDB's event shape: one full index spec ({@code key} plus every option) per index.
     */
    private void notifyIndexDdl(String db, String collection, String op, List<Map<String, Object>> indexes) {
        notifyWatchers(db, collection, op, Doc.of("indexes", indexes));
    }

    /** {@code {key: {...}, name: ...}} of a stored index map ({@code {field: dir, ..., $options: {...}}}). */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> indexEventSpec(Map<String, Object> stored) {
        Map<String, Object> key = new LinkedHashMap<>();
        for (var e : stored.entrySet()) {
            if (!e.getKey().equals("$options")) {
                key.put(e.getKey(), e.getValue());
            }
        }
        Map<String, Object> spec = new LinkedHashMap<>();
        spec.put("key", key);
        Map<String, Object> opts = (Map<String, Object>) stored.get("$options");
        Object name = opts != null && opts.get("name") != null ? opts.get("name") : stored.get("name");
        if (name != null) {
            spec.put("name", name);
        }
        return spec;
    }

    /**
     * The expanded-event shape: no document, no documentKey - the DDL travels in
     * {@code operationDescription} (deep-copied: the caller's spec maps stay its own).
     */
    private ChangeStreamEventInfo buildExpandedEvent(String db, String collection, String op,
            Map<String, Object> operationDescription) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("_id", createResumeToken(0)); // placeholder, see assignSequence
        event.put("operationType", op);
        Map<String, String> ns = new HashMap<>();
        ns.put("db", db);
        ns.put("coll", collection);
        event.put("ns", ns);
        long clusterTime = System.currentTimeMillis();
        event.put("clusterTime", clusterTime);
        putSessionFields(event);
        Map<String, Object> description = deepCopyAndNormalizeDocument(operationDescription);
        event.put("operationDescription", description);
        if ("rename".equals(op)) {
            event.put("to", description.get("to")); // mongod reports the target here as well
        }
        return new ChangeStreamEventInfo(db, collection, event, clusterTime);
    }

    /** the events of one commit share lsid and txnNumber, as on mongod */
    private void putSessionFields(Map<String, Object> event) {
        CommitScope commit = committing.get();
        event.put("txnNumber", commit == null ? txn.incrementAndGet() : commit.txnNumber);
        event.put("lsid", Doc.of("id", commit == null ? new MorphiumId() : commit.transactionId));
    }

    @SuppressWarnings("unchecked")
    private ChangeStreamEventInfo buildChangeStreamEvent(String db, String collection, String op, Map doc,
            Map<String, Object> updatedFields, List<String> removedFields, Map<String, Object> beforeDocument,
            boolean beforeDocumentIsExclusiveCopy, List<Map<String, Object>> truncatedArrays) {
        if (isExpandedEvent(op) || "rename".equals(op)) {
            // DDL: `doc` is the operationDescription, not a document (see notifyIndexDdl)
            return buildExpandedEvent(db, collection, op, (Map<String, Object>) doc);
        }

        // The after-image is ALWAYS the live, in-place-mutated stored document - it must be
        // deep-copied, no exceptions (see deepCopyAndNormalizeDocument's javadoc and cf3e9cace).
        // A delete has no after-image: the removed document is only read for its identity -
        // extractDocumentKey falls through to previousDocument below - so the deep copy on the
        // write hot path is dead weight for deletes (the event no longer carries fullDocument).
        // Skipping it halves the allocation of every delete on delete-heavy workloads.
        Map<String, Object> newDocument = "delete".equals(op)
                ? null
                : deepCopyAndNormalizeDocument((Map<String, Object>) doc);
        // The pre-image is a SECOND complete copy of the document inside the same event, and it is
        // only ever delivered to a subscription that explicitly asked for it - every other one
        // strips it again before the callback (applyFullDocumentBeforeChange). Buffering and
        // copying it regardless doubles the replay-buffer cost of every update for a payload
        // nobody reads, which on an update-heavy large-document workload collapses the resume
        // window (#313). So when no live subscription on this namespace wants it, the raw
        // before-document is used as-is: it stays local to this method (the delta below takes its
        // values from the after-image and skips _id, computeRemovedFields returns names only, and
        // extractDocumentKey normalizes the id itself), so neither the copy nor the normalization
        // is needed and nothing of it escapes into the event.
        boolean preImageWanted = beforeDocument != null && anySubscriberWantsPreImage(db, collection);
        Map<String, Object> previousDocument;

        if (!preImageWanted) {
            previousDocument = (Map<String, Object>) beforeDocument;
        } else if (beforeDocumentIsExclusiveCopy) {
            // Already an exclusively-owned deep copy the caller hands over - the second recursive
            // copy would be pure waste and only the _id normalization is still needed. See the
            // parameter's contract on notifyWatchers.
            previousDocument = normalizeDocumentIdInPlace((Map<String, Object>) beforeDocument);
        } else {
            previousDocument = deepCopyAndNormalizeDocument((Map<String, Object>) beforeDocument);
        }

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("_id", createResumeToken(0)); // placeholder, see assignSequence
        event.put("operationType", op);
        Map<String, String> ns = new HashMap<>();
        ns.put("db", db);
        if (collection != null) {
            ns.put("coll", collection);
        }
        event.put("ns", ns);
        long clusterTime = System.currentTimeMillis();
        event.put("clusterTime", clusterTime);
        putSessionFields(event);

        if (newDocument != null && !"delete".equals(op)) {
            // fullDocument is the after-image; MongoDB only carries it on insert/replace/update and
            // even then only when the consumer asked for it in the pipeline. A delete has no after-
            // image. Previously the payload was always attached (the live document was handed in as
            // the removed doc), so every delete carried a full copy of the deleted document - on a
            // delete-heavy workload (messaging's delete-after-processing) that is a full duplicate
            // of the bytes already buffered for the insert, inflating both the replay buffer and
            // every watch cursor's queued bytes. Dropping it here matches the spec, halves the size
            // of delete events, and is safe: documentKey (below) already carries the identity, and
            // a precondition/fullDocumentBeforeChange is a separate field the consumer has to ask
            // for (preImageWanted).
            event.put("fullDocument", newDocument);
        }

        if (preImageWanted) {
            event.put("fullDocumentBeforeChange", previousDocument);
        }

        Object documentKey = extractDocumentKey(newDocument, previousDocument);

        if (documentKey != null) {
            event.put("documentKey", Doc.of("_id", documentKey));
        }

        if ("update".equals(op)) {
            Map<String, Object> updated = updatedFields != null ? updatedFields
                                          : computeUpdatedFields(previousDocument, newDocument);
            List<String> removed = removedFields != null ? removedFields
                                   : computeRemovedFields(previousDocument, newDocument);
            Map<String, Object> description = new LinkedHashMap<>();
            description.put("updatedFields", updated == null ? Map.of() : updated);
            description.put("removedFields", removed == null ? List.of() : removed);
            description.put("truncatedArrays", truncatedArrays == null ? List.of() : truncatedArrays);
            event.put("updateDescription", description);
        }

        return new ChangeStreamEventInfo(db, collection, event, clusterTime);
    }

    /** client mode: hands the event to the dispatcher thread */
    private void dispatchEvent(ChangeStreamEventInfo eventInfo) {
        // Check if executor is shutdown before submitting tasks
        if (eventDispatcher.isShutdown()) {
            log.warn("InMemoryDriver eventDispatcher is shut down, DROPPING change stream event for {}.{} op={}",
                     eventInfo.db, eventInfo.collection, eventInfo.event.get("operationType"));
            return;
        }

        // Synchronous delivery causes deadlocks in messaging: the callback processes messages which trigger further writes,
        // blocking the original writer thread indefinitely. The single dispatcher thread with its unbounded queue keeps the
        // writer free AND preserves submission order - mongod guarantees per-cursor ordering, and a pool would reorder under
        // load (see the eventDispatcher field's javadoc / ChangeStreamEventOrderingTest).
        try {
            eventDispatcher.execute(() -> deliver(eventInfo));
        } catch (java.util.concurrent.RejectedExecutionException e) {
            log.warn("InMemoryDriver executor REJECTED event dispatch for {}.{} op={} - events will be lost!",
                     eventInfo.db, eventInfo.collection, eventInfo.event.get("operationType"));
        }
    }

    private void deliver(ChangeStreamEventInfo eventInfo) {
        log.trace("Dispatching event: db={}, coll={}, op={}", eventInfo.db, eventInfo.collection, eventInfo.event.get("operationType"));

        // Deliver to database-level subscribers
        var dbSubs = changeStreamSubscribers.get(eventInfo.db);
        deliverToSubscribers(dbSubs, eventInfo);

        // Deliver to database-level watches registered via PoppyDB (with collection="1")
        // When aggregate with $changeStream comes through wire protocol, collection is set to "1" for db-level watches
        var dbAllSubs = changeStreamSubscribers.get(eventInfo.db + ".1");
        deliverToSubscribers(dbAllSubs, eventInfo);

        // Deliver to collection-level subscribers
        if (eventInfo.collection != null) {
            var collSubs = changeStreamSubscribers.get(eventInfo.db + "." + eventInfo.collection);
            deliverToSubscribers(collSubs, eventInfo);
        }

        // Deliver to cluster-wide subscribers
        // These can be registered as "admin" (db only) or "admin.1" (when collection is "1" for all-db watch)
        if (!"admin".equals(eventInfo.db)) {
            var adminSubs = changeStreamSubscribers.get("admin");
            deliverToSubscribers(adminSubs, eventInfo);

            // Also check for "admin.1" which is used when watching all databases
            var adminAllSubs = changeStreamSubscribers.get("admin.1");
            deliverToSubscribers(adminAllSubs, eventInfo);
        }
    }

    private void deliverToSubscribers(List<ChangeStreamSubscription> subscriptions, ChangeStreamEventInfo eventInfo) {
        if (subscriptions == null || subscriptions.isEmpty()) {
            return;
        }

        for (ChangeStreamSubscription subscription : subscriptions) {
            if (!subscription.isActive()) {
                continue;
            }

            if (!subscription.matches(eventInfo)) {
                continue;
            }

            try {
                subscription.deliver(eventInfo);
            } catch (RuntimeException | Error e) {
                log.error("Error delivering a change stream event", e);
                subscription.deliveryFailed(eventInfo, e);

                if (e instanceof Error error) {
                    throw error;
                }
            }

            if (!subscription.isActive()) {
                unregisterSubscription(subscription);
            }
        }
    }

    private void registerSubscription(ChangeStreamSubscription subscription, Long resumeAfter) {
        // Namespace key: "db" for db-only watch, "db.collection" for collection watch
        // Must match keys used in dispatchEvent for proper event delivery
        String namespaceKey = (subscription.collection == null || subscription.collection.isBlank())
                              ? subscription.db
                              : subscription.db + "." + subscription.collection;
        subscription.namespaceKey = namespaceKey;

        if (subscription.beforeChangeMode != null
                && subscription.beforeChangeMode != WatchCommand.FullDocumentBeforeChangeEnum.off) {
            // Sticky from here on - see preImageNamespaces. Recorded at REGISTRATION, so a
            // stream that reconnects keeps finding pre-images on everything written while it
            // was away.
            preImageNamespaces.add(namespaceKey);
        }

        log.debug("registerSubscription: namespaceKey={}", namespaceKey);
        sequenceLock.lock();

        try {
            subscription.resumedAfter = resumeAfter == null ? 0 : resumeAfter;
            subscription.liveFloor = resumeAfter == null ? changeStreamSequence.get() : resumeAfter;
            // added inside compute: unregisterSubscription removes an empty list, a subscription added to it afterwards would never get an event
            changeStreamSubscribers.compute(namespaceKey, (k, subs) -> {
                CopyOnWriteArrayList<ChangeStreamSubscription> list = subs == null ? new CopyOnWriteArrayList<>() : subs;
                list.add(subscription);
                return list;
            });
        } finally {
            sequenceLock.unlock();
        }
    }

    private void unregisterSubscription(ChangeStreamSubscription subscription) {
        if (subscription.namespaceKey == null) {
            return;
        }

        changeStreamSubscribers.computeIfPresent(subscription.namespaceKey, (k, subs) -> {
            subs.remove(subscription);
            return subs.isEmpty() ? null : subs;
        });

        subscription.deactivate();
    }

    /**
     * Maximum number of change events retained in the replay buffer (ring buffer). Once this many
     * events have accumulated the oldest is evicted, so a resume token older than the oldest retained
     * event can no longer be replayed.
     */
    public int getChangeStreamHistoryLimit() {
        return changeStreamHistoryLimit;
    }

    /**
     * Set the replay-buffer bound. PoppyDB uses this to size its primary's replay window. Shrinking
     * the limit immediately trims the oldest buffered events down to the new bound.
     */
    public void setChangeStreamHistoryLimit(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("changeStreamHistoryLimit must be >= 1");
        }
        this.changeStreamHistoryLimit = limit;
        while (changeStreamHistorySize.get() > limit) {
            ChangeStreamEventInfo evicted = changeStreamHistory.pollFirst();
            if (evicted != null) {
                accountCapacityEviction(evicted);
            } else {
                break; // deque already empty
            }
        }
    }

    /**
     * Set the replay-buffer byte budget (estimated bytes, see {@link #estimateBsonSize}). 0
     * disables the byte bound (default - only the count limit applies). Shrinking the budget
     * immediately trims the oldest buffered events down to the new bound; the newest event is
     * always retained. Eviction semantics are identical to count overflow: a consumer whose
     * resume token falls into the evicted range gets window-lost and must re-sync.
     */
    public void setChangeStreamHistoryByteBudget(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("changeStreamHistoryByteBudget must be >= 0 (0 = disabled)");
        }

        this.changeStreamHistoryByteBudget = bytes;

        while (bytes > 0 && changeStreamHistoryBytes.get() > bytes && changeStreamHistorySize.get() > 1) {
            ChangeStreamEventInfo evicted = changeStreamHistory.pollFirst();

            if (evicted == null) {
                break; // deque already empty
            }

            accountCapacityEviction(evicted);
            changeStreamHistoryEvictedForBudget.incrementAndGet();
        }
    }

    /** Current replay-buffer byte budget; 0 = byte bound disabled. */
    public long getChangeStreamHistoryByteBudget() {
        return changeStreamHistoryByteBudget;
    }

    /** Estimated bytes currently held by the replay buffer (diagnostic). */
    public long getChangeStreamHistoryBytes() {
        return changeStreamHistoryBytes.get();
    }

    /** Number of events currently held by the replay buffer (diagnostic). */
    /**
     * The number of events ACTUALLY buffered, counted by walking the deque - O(n), for
     * diagnostics and tests. {@link #getChangeStreamHistorySize()} is the O(1) counter the
     * eviction logic runs on; the two must always agree. They can only disagree if a removal was
     * booked out more or less than once, and a counter that has drifted BELOW the real weight
     * silently disables the byte budget (it stops seeing the buffer as over-budget).
     */
    public int getChangeStreamHistoryActualCount() {
        int n = 0;

        for (@SuppressWarnings("unused") ChangeStreamEventInfo e : changeStreamHistory) {
            n++;
        }

        return n;
    }

    /**
     * The summed estimated weight of the events ACTUALLY buffered - O(n), the ground truth for
     * {@link #getChangeStreamHistoryBytes()}. See {@link #getChangeStreamHistoryActualCount()}.
     */
    public long getChangeStreamHistoryActualBytes() {
        long sum = 0;

        for (ChangeStreamEventInfo e : changeStreamHistory) {
            sum += e.estimatedBytes;
        }

        return sum;
    }

    public int getChangeStreamHistorySize() {
        return changeStreamHistorySize.get();
    }

    /**
     * Decide whether a change stream that has consumed up to {@code resumeToken} can be resumed
     * losslessly from the current replay buffer, i.e. whether every event after {@code resumeToken}
     * is still buffered (or there is nothing after it).
     *
     * <p>This is the conservative miss-detection behind resume-after-disconnect. It returns
     * {@code false} — signalling the caller to fall back to a full re-sync — whenever the buffer
     * cannot prove a clean, gap-free resume:
     * <ul>
     *   <li>{@code resumeToken > newest}: the token is beyond anything this driver ever emitted.
     *       This happens when the primary process restarted (its per-driver sequence counter reset
     *       to 0) or the token comes from a different primary's sequence space — never resumable.</li>
     *   <li>buffer empty while {@code resumeToken < newest}: the events after the token were already
     *       evicted (or purged by a drop) — the window is lost.</li>
     *   <li>oldest retained token {@code > resumeToken + 1}: there is a gap between the token and the
     *       oldest event still buffered — the window is lost.</li>
     * </ul>
     * Returns {@code true} when {@code resumeToken == newest} (the consumer is fully caught up,
     * nothing to replay) or the oldest retained event is contiguous with {@code resumeToken + 1}.
     *
     * <p>Sequence tokens are globally monotonic per driver across all namespaces, so this global
     * check matches the cluster-wide replication watch used by PoppyDB secondaries.
     */
    public boolean canResumeChangeStream(long resumeToken) {
        long newest = changeStreamSequence.get();
        if (resumeToken > newest) {
            return false; // token from a reset/foreign sequence space — cannot resume
        }
        if (lastGlobalDropSequence.get() > resumeToken) {
            // A drop happened after this token; its notification (and the dropped namespace's
            // events) were purged from the buffer, so the window is not losslessly replayable —
            // force a re-sync so the consumer actually learns about the drop.
            return false;
        }
        if (lastLostSequence.get() > resumeToken) {
            return false; // an event after this token could not be built
        }
        if (resumeToken == newest) {
            return true;  // fully caught up, nothing to replay
        }
        ChangeStreamEventInfo oldest = changeStreamHistory.peekFirst();
        if (oldest == null) {
            return false; // nothing buffered but events exist after the token — window lost
        }
        return oldest.token <= resumeToken + 1;
    }

    /**
     * Estimated BSON bytes of the replay backlog after {@code resumeToken} - the sum of every
     * still-buffered event strictly after the token up to the newest. This is what a restart-resume
     * would push into the consumer's cursor queue before the live stream takes over.
     *
     * <p>{@link #canResumeChangeStream} only checks that the window is <em>contiguously</em>
     * replayable (oldest retained token {@code <= resumeToken+1}); it deliberately does not bound the
     * <em>size</em> of the backlog. PoppyDB's watch-cursor byte budget is per-cursor, so a resume deep
     * inside the window whose backlog exceeds that budget is doomed: the replay fills the cursor
     * queue past its budget, the cursor is killed mid-replay, and the consumer retries the same token
     * - a livelock that costs a minutes-long sand-hour per attempt while a full re-sync is a seconds-
     * long snapshot. The wire gate (MongoCommandHandler's {@code poppyResumeSequence} handling) uses
     * this size so it can answer HistoryLost up front instead of admitting the doomed replay.
     *
     * <p>Iterates the replay deque summing each entry's cached {@link ChangeStreamEventInfo#estimatedBytes},
     * returning early once the running total crosses {@code stopAfter} (0 = no early stop) so an
     * oversized backlog is cheaper to detect than to replay. Namespace-blind, like the replication
     * watch that this gate serves.
     *
     * @return estimated bytes; {@code Long.MAX_VALUE} on counter overflow (caller treats as oversized).
     */
    public long estimateReplayBacklogBytes(long resumeToken, long stopAfter) {
        long newest = changeStreamSequence.get();
        if (resumeToken >= newest) {
            return 0;
        }
        long sum = 0L;
        for (ChangeStreamEventInfo info : changeStreamHistory) {
            if (info.token <= resumeToken) {
                continue;
            }
            sum += info.estimatedBytes;
            if (sum < 0) {
                return Long.MAX_VALUE; // overflow - caller treats as oversized, safe direction
            }
            if (stopAfter > 0 && sum > stopAfter) {
                return sum; // early stop: already over the bound the caller cares about
            }
        }
        return sum;
    }

    /** The replay a resume would push into one cursor's queue: how many events, how many estimated bytes. */
    public record ReplayBacklog(long events, long bytes) {}

    /**
     * Estimated replay backlog after {@code resumeToken} for ONE change stream's namespace - the
     * events (and their estimated bytes) that {@code replayHistory} would deliver to a subscription
     * on {@code db}.{@code collection} resuming at that token. Namespace matching follows
     * {@code ChangeStreamSubscription.matches}: {@code db == null} or the cluster-wide
     * {@code admin.1} covers every event, {@code collection == null} or {@code "1"} covers the whole
     * database, otherwise the exact collection.
     *
     * <p>Why per namespace, unlike {@link #estimateReplayBacklogBytes}: that method serves the
     * replication watch, which receives every event. A client change stream on one collection
     * only ever receives that collection's events, so judging its resume by the namespace-blind
     * total would answer HistoryLost to a consumer of a quiet collection just because the bus
     * next door is busy - and silently drop the handful of events it could have replayed.
     *
     * <p>Counts and sums until both bounds are exceeded ({@code 0} = that bound is not checked):
     * the caller only needs to know <em>that</em> the backlog does not fit, not how badly, so an
     * oversized backlog is cheaper to detect than to replay. A byte overflow is reported as
     * {@code Long.MAX_VALUE} bytes.
     */
    public ReplayBacklog estimateReplayBacklog(long resumeToken, String db, String collection,
                                               long stopAfterEvents, long stopAfterBytes) {
        long newest = changeStreamSequence.get();
        if (resumeToken >= newest) {
            return new ReplayBacklog(0, 0);
        }
        boolean allNamespaces = db == null || ("admin".equals(db) && "1".equals(collection));
        boolean wholeDb = collection == null || "1".equals(collection);
        long events = 0L;
        long bytes = 0L;
        for (ChangeStreamEventInfo info : changeStreamHistory) {
            if (info.token <= resumeToken) {
                continue;
            }
            if (!allNamespaces) {
                if (!Objects.equals(db, info.db)) {
                    continue;
                }
                if (!wholeDb && !Objects.equals(collection, info.collection)) {
                    continue;
                }
            }
            events++;
            bytes += info.estimatedBytes;
            if (bytes < 0) {
                bytes = Long.MAX_VALUE; // overflow - caller treats as oversized, safe direction
            }
            boolean eventsOver = stopAfterEvents > 0 && events > stopAfterEvents;
            boolean bytesOver = stopAfterBytes > 0 && bytes > stopAfterBytes;
            if (eventsOver || bytesOver) {
                return new ReplayBacklog(events, bytes); // early stop: already does not fit
            }
        }
        return new ReplayBacklog(events, bytes);
    }

    /**
     * Book one removed history entry out of the size/byte counters - at most once per entry, no
     * matter how many removal paths touch it (see {@link ChangeStreamEventInfo#removalAccounted}).
     * Double-counting here is not cosmetic: it drives {@code changeStreamHistoryBytes} below the
     * deque's real weight, and once it has drifted, the byte budget stops evicting and no longer
     * bounds memory at all.
     */
    private void accountHistoryRemoval(ChangeStreamEventInfo e) {
        if (e != null && e.removalAccounted.compareAndSet(false, true)) {
            changeStreamHistorySize.decrementAndGet();
            changeStreamHistoryBytes.addAndGet(-e.estimatedBytes);
        }
    }

    /**
     * Highest token ever removed by CAPACITY eviction (count limit or byte budget - both
     * namespace-blind). Deliberately NOT advanced by drop purges: a drop removes exactly one
     * namespace's events, which is harmless for every subscription not covering that namespace
     * (drops are checked separately, see {@link #coveringNamespaceDroppedAfter}). {@link
     * #verifyReplayWindow} uses this as the upper bound of its completeness check: a missing
     * window token above this watermark was never evicted - it is an in-flight write whose event
     * will still arrive live - while a missing token at or below it is genuinely lost (#320).
     */
    private final AtomicLong changeStreamHighestCapacityEvictedToken = new AtomicLong(0);

    /** Capacity-eviction bookkeeping: the shared removal accounting plus the #320 watermark. */
    private void accountCapacityEviction(ChangeStreamEventInfo e) {
        if (e != null) {
            changeStreamHighestCapacityEvictedToken.accumulateAndGet(e.token, Math::max);
        }

        accountHistoryRemoval(e);
    }

    // Test-only seam (#320): armed via armReplayPauseForTest(), null (no-op) in production.
    // Blocks replayHistory at its entry - after the subscription is registered, exactly where
    // the exec-queue delay sits in production between the resume-gate check and the actual
    // replay - so a test can deterministically evict the resume window inside that gap
    // instead of depending on scheduler timing.
    private volatile CountDownLatch testReplayPauseReached;
    private volatile CountDownLatch testReplayPauseRelease;

    void armReplayPauseForTest(CountDownLatch reached, CountDownLatch release) {
        this.testReplayPauseReached = reached;
        this.testReplayPauseRelease = release;
    }

    private void awaitReplayPauseIfArmed() {
        CountDownLatch reached = testReplayPauseReached;
        CountDownLatch release = testReplayPauseRelease;

        if (reached != null && release != null) {
            reached.countDown();

            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void replayHistory(ChangeStreamSubscription subscription, long startingToken) {
        awaitReplayPauseIfArmed();
        long newestAtStart = changeStreamSequence.get();

        // Determine the effective minimum token: the resume token or the last drop
        // sequence for this namespace, whichever is higher. This prevents replaying
        // stale events that were inserted by async dispatch after a drop.
        long effectiveMinToken = startingToken;
        String collKey = subscription.db + "." + subscription.collection;
        Long dropSeq = lastDropSequence.get(collKey);
        if (dropSeq != null && dropSeq > effectiveMinToken) {
            effectiveMinToken = dropSeq;
        }
        Long dbDropSeq = lastDropSequence.get(subscription.db);
        if (dbDropSeq != null && dbDropSeq > effectiveMinToken) {
            effectiveMinToken = dbDropSeq;
        }

        // Track every window token observed in the buffer - matching or not, delivered or
        // skipped. The completeness check below is over the raw token sequence, because a
        // missing token's event is gone and its namespace unknowable (#320). NOT a running
        // prev+1 check: a drop leaves a gap in the sequence, a set plus a post-loop sweep
        // tolerates that, an in-order check would not.
        Set<Long> seenWindowTokens = new HashSet<>();
        long maxSeen = effectiveMinToken;

        try {
            // A token beyond this driver's own sequence is from a foreign or reset sequence
            // space (primary restart, failover to a different node) - never resumable. Without
            // this check the stream would silently start "from now", reporting the resume as
            // successful (#320).
            if (startingToken > newestAtStart) {
                subscription.failHistoryLost("resume token " + startingToken
                        + " is beyond this driver's newest token " + newestAtStart
                        + " (foreign or reset sequence space)");
                return;
            }

            if (lastLostSequence.get() > startingToken) {
                subscription.failHistoryLost("an event after resume token " + startingToken + " could not be built");
                return;
            }

            for (ChangeStreamEventInfo info : changeStreamHistory) {
                if (info.token <= effectiveMinToken) {
                    continue;
                }

                seenWindowTokens.add(info.token);

                if (info.token > maxSeen) {
                    maxSeen = info.token;
                }

                if (!subscription.matches(info)) {
                    continue;
                }

                subscription.deliverDirect(info);

                if (!subscription.isActive()) {
                    break;
                }
            }
        } finally {
            subscription.liveFloor = Math.max(startingToken, maxSeen);
            // #319: release the ordering barrier on EVERY exit path - the staged live events
            // are flushed in token order (or discarded if the stream already died). Live
            // dispatch delivers directly again from here on.
            subscription.finishReplayStaging();
        }

        if (!subscription.isActive()) {
            // Consumer-initiated stop or an earlier terminal error - the stream is over either
            // way, so window verification would only produce a misleading second error.
            return;
        }

        // Runs AFTER the staging flush so that live events which reached the consumer while
        // the replay was running count as delivered in the completeness check below.
        verifyReplayWindow(subscription, startingToken, effectiveMinToken, newestAtStart,
                seenWindowTokens, maxSeen);
    }

    /**
     * Post-replay window verification (#320). The registration-time gate
     * ({@link #canResumeChangeStream}) is check-then-act: eviction runs concurrently on every
     * write, so a window validated as clean can lose events between the check and the replay
     * iterator reaching them - and the consumer receives the surviving suffix plus the live
     * stream with an invisible hole in the middle. This re-checks AFTER the replay, when the
     * delivered set is known:
     *
     * <ul>
     *   <li><b>Drops:</b> a drop of a namespace this subscription covers, after its resume
     *       point, means the consumer missed the drop - resume must fail so it learns of it
     *       (same rule the registration gate applies via {@code lastGlobalDropSequence}, but
     *       namespace-fair: an unrelated collection's drop does not kill this stream).</li>
     *   <li><b>Evictions:</b> every token of the resume window must either still have been
     *       buffered (seen by the replay iterator) or already delivered live to this
     *       subscription. The check is bounded above by the capacity-eviction watermark: a
     *       missing token above it was never evicted - it is an in-flight write racing the
     *       iterator whose event is guaranteed to arrive live (the subscription registers
     *       before the replay) - while a missing token at or below it is gone for good.</li>
     * </ul>
     *
     * Failing here, after the suffix was delivered, is still correct: the terminal error
     * reaches the consumer before the stream continues, and both known consumers react with a
     * full resync/restart that supersedes the suffix. Silently keeping the stream open is the
     * data-loss mode this exists to prevent.
     */
    private void verifyReplayWindow(ChangeStreamSubscription subscription, long startingToken,
            long effectiveMinToken, long newestAtStart, Set<Long> seenWindowTokens, long maxSeen) {
        if (coveringNamespaceDroppedAfter(subscription, startingToken)) {
            subscription.failHistoryLost("a namespace covered by this stream was dropped after "
                    + "resume token " + startingToken + " - the drop cannot be replayed");
            return;
        }

        long horizon = Math.max(maxSeen, newestAtStart);
        long upper = Math.min(horizon, changeStreamHighestCapacityEvictedToken.get());

        for (long token = effectiveMinToken + 1; token <= upper; token++) {
            if (!seenWindowTokens.contains(token) && !subscription.wasDelivered(token)) {
                subscription.failHistoryLost("token " + token + " of the resume window ("
                        + effectiveMinToken + ", " + horizon + "] was evicted before the replay "
                        + "reached it");
                return;
            }
        }
    }

    /**
     * True if a namespace this subscription covers was dropped after the given token - i.e. the
     * subscription would resume across a drop it never saw. Collection watches only care about
     * their own collection (and their db being dropped), database watches about any collection
     * in their db, the cluster-wide admin watch about every drop (#320).
     */
    private boolean coveringNamespaceDroppedAfter(ChangeStreamSubscription subscription, long token) {
        if ("admin".equals(subscription.db) && "1".equals(subscription.collection)) {
            return lastGlobalDropSequence.get() > token;
        }

        Long dbDrop = lastDropSequence.get(subscription.db);

        if (dbDrop != null && dbDrop > token) {
            return true;
        }

        if (subscription.collection == null || "1".equals(subscription.collection)) {
            String prefix = subscription.db + ".";

            for (Map.Entry<String, Long> e : lastDropSequence.entrySet()) {
                if (e.getKey().startsWith(prefix) && e.getValue() > token) {
                    return true;
                }
            }

            return false;
        }

        Long collDrop = lastDropSequence.get(subscription.db + "." + subscription.collection);
        return collDrop != null && collDrop > token;
    }

    private static Long extractResumeToken(Map<String, Object> tokenDocument) {
        if (tokenDocument == null) {
            return null;
        }

        Object data = tokenDocument.get("_data");

        if (data instanceof String str) {
            try {
                return Long.parseUnsignedLong(str, 16);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }

        if (data instanceof Number num) {
            return num.longValue();
        }

        return null;
    }

    private static Map<String, Object> createResumeToken(long token) {
        return Doc.of("_data", String.format(Locale.ROOT, "%016x", token));
    }

    /**
     * True if any live subscription that would receive events for this namespace actually asked for
     * the pre-image ({@code fullDocumentBeforeChange}). Walks the same namespace keys as
     * {@link #hasSubscribers(String, String)} - collection-level, database-level (including
     * PoppyDB's {@code db.1} database watches) and the cluster-wide admin watches.
     * <p>
     * Deliberately evaluated at write time: a subscription registered later - including one that
     * resumes from an older token - will not find the pre-image on already-buffered events. That
     * matches mongod, where pre-images have to be enabled on the collection BEFORE the write
     * (changeStreamPreAndPostImages), and is what keeps the replay buffer from paying for a payload
     * no live consumer reads (#313).
     */
    private boolean anySubscriberWantsPreImage(String db, String collection) {
        // Sticky first, and deliberately NOT guarded by "are there any subscribers at all":
        // the whole point is to keep buffering while nobody is connected.
        if (!preImageNamespaces.isEmpty() && namespaceEverWantedPreImage(db, collection)) {
            return true;
        }

        if (changeStreamSubscribers.isEmpty()) {
            return false;
        }

        if (wantsPreImage(changeStreamSubscribers.get(db))
                || wantsPreImage(changeStreamSubscribers.get(db + ".1"))) {
            return true;
        }

        if (collection != null && wantsPreImage(changeStreamSubscribers.get(db + "." + collection))) {
            return true;
        }

        return wantsPreImage(changeStreamSubscribers.get("admin"))
               || wantsPreImage(changeStreamSubscribers.get("admin.1"));
    }

    /** Same namespace keys {@link #anySubscriberWantsPreImage} walks, against the sticky set. */
    /**
     * Whether this event kind can carry a pre-image at all. Only update, replace and delete
     * have a before-state; insert (and the invalidate/drop family) never do, so a missing
     * pre-image there is normal and must not be treated as a broken resume window.
     */
    private static boolean canCarryPreImage(Map<String, Object> event) {
        Object op = event.get("operationType");
        return "update".equals(op) || "replace".equals(op) || "delete".equals(op);
    }

    private boolean namespaceEverWantedPreImage(String db, String collection) {
        return preImageNamespaces.contains(db)
               || preImageNamespaces.contains(db + ".1")
               || (collection != null && preImageNamespaces.contains(db + "." + collection))
               || preImageNamespaces.contains("admin")
               || preImageNamespaces.contains("admin.1");
    }

    private boolean wantsPreImage(List<ChangeStreamSubscription> subs) {
        if (subs == null) {
            return false;
        }

        for (ChangeStreamSubscription sub : subs) {
            if (sub.active && sub.beforeChangeMode != WatchCommand.FullDocumentBeforeChangeEnum.off) {
                return true;
            }
        }

        return false;
    }

    private boolean hasSubscribers(String db, String collection) {
        if (changeStreamSubscribers.isEmpty()) {
            return false;
        }

        List<ChangeStreamSubscription> dbSubs = changeStreamSubscribers.get(db);

        if (dbSubs != null && !dbSubs.isEmpty()) {
            return true;
        }

        // Check for database-level watches registered via PoppyDB (with collection="1")
        List<ChangeStreamSubscription> dbAllSubs = changeStreamSubscribers.get(db + ".1");

        if (dbAllSubs != null && !dbAllSubs.isEmpty()) {
            return true;
        }

        if (collection != null) {
            List<ChangeStreamSubscription> collSubs = changeStreamSubscribers.get(db + "." + collection);

            if (collSubs != null && !collSubs.isEmpty()) {
                return true;
            }
        }

        List<ChangeStreamSubscription> adminSubs = changeStreamSubscribers.get("admin");

        if (adminSubs != null && !adminSubs.isEmpty()) {
            return true;
        }

        List<ChangeStreamSubscription> adminAllSubs = changeStreamSubscribers.get("admin.1");
        return adminAllSubs != null && !adminAllSubs.isEmpty();
    }

    /**
     * Creates a deep copy of the document and normalizes the _id field.
     * <p>
     * The copy MUST be deep - a shallow copy would share the stored document's nested
     * Maps/Lists with the event, and those are NOT stable:
     * 1. Update operators mutate live documents in place, including nested containers
     *    ($set on dotted paths writes into the existing nested Map/List, $push/$addToSet
     *    mutate the stored ArrayList itself, replacement updates clear()+putAll() the same
     *    Map instance) - see CollectionIndexStore's identity contract, which relies on
     *    exactly this.
     * 2. Events outlive the write: they are appended to changeStreamHistory unconditionally
     *    (resume/replication replay) and dispatched asynchronously after the collection
     *    write lock is released, so a later update to the same document would retroactively
     *    corrupt archived events or race a concurrent serialization.
     * <p>
     * Collections.unmodifiableMap() on the event and the subscribers' own working copies
     * only protect the event's top level, not shared nested structures. A shallow-copy
     * variant of this method was tried once and reverted the same day (cf3e9cace) - do not
     * reintroduce it while the update paths mutate in place.
     */
    private Map<String, Object> deepCopyAndNormalizeDocument(Map<String, Object> source) {
        if (source == null) {
            return null;
        }

        // Deep copy to prevent shared mutable state between the live document, the event
        // history, and subscribers
        Map<String, Object> copy = deepCopyDoc(source);

        if (copy.containsKey("_id")) {
            copy.put("_id", normalizeId(copy.get("_id")));
        }

        return copy;
    }

    /**
     * The copy-free half of {@link #deepCopyAndNormalizeDocument}: applies only the {@code _id}
     * normalization and returns {@code source} itself. Reserved for a document whose ownership has
     * been handed over to the change-stream path and which is already a fully independent deep copy
     * - i.e. exactly the {@code beforeDocumentIsExclusiveCopy} contract on
     * {@link #notifyWatchers(String, String, String, Map, Map, List, Map, boolean)}. Everything the
     * deep copy protects against (in-place update operators, events outliving the write) is already
     * ruled out for such a map, so copying it again would only duplicate work. Never call this for a
     * live stored document.
     */
    private Map<String, Object> normalizeDocumentIdInPlace(Map<String, Object> source) {
        if (source == null) {
            return null;
        }

        if (source.containsKey("_id")) {
            source.put("_id", normalizeId(source.get("_id")));
        }

        return source;
    }

    private Object extractDocumentKey(Map<String, Object> newDocument, Map<String, Object> previousDocument) {
        Object id = newDocument != null ? newDocument.get("_id") : null;

        if (id == null && previousDocument != null) {
            id = previousDocument.get("_id");
        }

        return normalizeId(id);
    }

    private Object normalizeId(Object value) {
        if (value instanceof MorphiumId || value == null) {
            return value;
        }

        if (value instanceof ObjectId objectId) {
            return new MorphiumId(objectId);
        }

        return value;
    }

    private Map<String, Object> computeUpdatedFields(Map<String, Object> previousDocument,
            Map<String, Object> newDocument) {
        if (newDocument == null) {
            return Map.of();
        }

        Map<String, Object> beforeFlat = flattenDocument(previousDocument);
        Map<String, Object> afterFlat = flattenDocument(newDocument);
        Map<String, Object> updated = new LinkedHashMap<>();

        for (Map.Entry<String, Object> entry : afterFlat.entrySet()) {
            if ("_id".equals(entry.getKey())) {
                continue;
            }

            Object previous = beforeFlat.get(entry.getKey());

            // by content (MOR-137): an equal byte[] in another array object is no updated field
            if (!QueryHelper.contentEquals(previous, entry.getValue())) {
                updated.put(entry.getKey(), entry.getValue());
            }
        }

        return updated;
    }

    private List<String> computeRemovedFields(Map<String, Object> previousDocument, Map<String, Object> newDocument) {
        if (previousDocument == null) {
            return List.of();
        }

        Map<String, Object> beforeFlat = flattenDocument(previousDocument);
        Map<String, Object> afterFlat = flattenDocument(newDocument);
        List<String> removed = new ArrayList<>();

        for (String key : beforeFlat.keySet()) {
            if ("_id".equals(key)) {
                continue;
            }

            if (!afterFlat.containsKey(key)) {
                removed.add(key);
            }
        }

        return removed;
    }

    private Map<String, Object> flattenDocument(Map<String, Object> document) {
        Map<String, Object> flattened = new LinkedHashMap<>();

        if (document == null) {
            return flattened;
        }

        for (Map.Entry<String, Object> entry : document.entrySet()) {
            flattenValue(flattened, entry.getKey(), entry.getValue());
        }

        return flattened;
    }

    private void flattenValue(Map<String, Object> target, String prefix, Object value) {
        if (value instanceof Map) {
            Map <?, ? > map = (Map <?, ? >) value;

            if (map.isEmpty()) {
                target.put(prefix, Map.of());
            }

            for (Map.Entry <?, ? > entry : map.entrySet()) {
                if (entry.getKey() == null) {
                    continue;
                }
                String newPrefix = prefix == null || prefix.isEmpty() ? entry.getKey().toString()
                                   : prefix + "." + entry.getKey();
                flattenValue(target, newPrefix, entry.getValue());
            }
            return;
        }

        if (value instanceof List) {
            List<?> list = (List<?>) value;

            if (list.isEmpty()) {
                target.put(prefix, List.of());
                return;
            }

            for (int i = 0; i < list.size(); i++) {
                String newPrefix = prefix + "." + i;
                flattenValue(target, newPrefix, list.get(i));
            }
            return;
        }

        target.put(prefix, value);
    }

    private static final class ChangeStreamEventInfo {
        private volatile long token;
        private final String db;
        private final String collection;
        private final Map<String, Object> event;
        private final Map<String, Object> rawEvent;
        private final long createdAt;
        // Estimated BSON-ish size of the full event map (including fullDocument), measured
        // exactly once at construction - the byte-budget bookkeeping adds/subtracts this at
        // every deque mutation site, so no separate size cache is needed.
        private final long estimatedBytes;
        // Exactly-once guard for the size/byte bookkeeping. An entry can be removed from the
        // deque by two independent parties at the same time - the eviction loop (pollFirst) and
        // a drop's purge (removeIf) - and neither learns whether it actually won the underlying
        // CAS: ConcurrentLinkedDeque.removeIf evaluates the predicate BEFORE the CAS, so a
        // predicate that decrements has already done so when it loses. Both sides therefore
        // account through this flag instead, and the counters follow the deque exactly.
        private final AtomicBoolean removalAccounted = new AtomicBoolean(false);

        // set on the marker of an event that could not be built, see eventLost
        private Throwable lost;
        /** see COMMIT_MARKER, null outside a commit; set under sequenceLock before anybody else can see the event */
        private Map<String, Object> commitMarker;

        private ChangeStreamEventInfo(String db, String collection, Map<String, Object> event, long createdAt) {
            this.db = db;
            this.collection = collection;
            this.rawEvent = event;
            this.event = Collections.unmodifiableMap(event);
            this.createdAt = createdAt;
            this.estimatedBytes = estimateBsonSize(event);
        }

        /** once, under sequenceLock and before anybody else can see the event */
        private void assignSequence(long sequence) {
            token = sequence;
            rawEvent.put("_id", createResumeToken(sequence));
        }
    }

    /**
     * Cheap, allocation-free estimate of a value's BSON size, used to enforce the replay-buffer
     * byte budget on the write hot path. Deliberately NOT exact: strings are estimated at 1.5
     * bytes/char (between ASCII's 1 and the UTF-8 worst case), scalars at a flat 16 bytes. Stays
     * within roughly a factor of 2 of {@code BsonEncoder.encodeDocument().length} for realistic
     * documents - good enough for a budget bound without re-encoding the document (allocates) or
     * JOL (shallow {@code sizeOf} is useless here, deep {@code GraphLayout} far too expensive).
     */
    public static long estimateBsonSize(Object v) {
        if (v == null) {
            return 4;
        }
        if (v instanceof String s) {
            return (long) (s.length() * 1.5) + 8;
        }
        byte[] binary = BinaryData.bytesOf(v);
        if (binary != null) {
            return binary.length + 16L;
        }
        if (v instanceof Map<?, ?> m) {
            long sum = 8;
            for (Map.Entry<?, ?> e : m.entrySet()) {
                sum += (e.getKey() instanceof String k ? k.length() + 2 : 8) + estimateBsonSize(e.getValue());
            }
            return sum;
        }
        if (v instanceof Collection<?> c) {
            long sum = 8;
            for (Object o : c) {
                sum += 4 + estimateBsonSize(o);
            }
            return sum;
        }
        return 16; // numbers, booleans, dates, ObjectIds, other scalars
    }

    // A history-lost answer never comes alone: a change of primary invalidates every client's
    // resume token at once (#361), and a node that emptied its store for a full sync answers
    // every resume behind the drop with it - 186,465 identical lines in five seconds on one
    // node during a rolling restart (#380). Logging each of them is unreadable at any level, so
    // the burst is throttled to its powers of two: 1, 2, 4, 8, ... keeps the beginning, the
    // growth and the final order of magnitude, and the rest goes to DEBUG. A quiet period starts
    // a fresh count, so the next burst is reported from 1 again. Same pattern, same reset, as
    // PoppyDB's WatchCursorManager one layer up - which emitted 18 lines for the same burst.
    // Driver-wide, not per subscription, because the burst is.
    private static final long HISTORY_LOST_QUIET_RESET_MS = 60_000;
    private final AtomicLong historyLostCount = new AtomicLong();
    private final AtomicLong historyLostLastSeen = new AtomicLong();

    /** Count one history-lost stream end and return its running number within the burst. */
    private long recordHistoryLost() {
        long now = System.currentTimeMillis();
        long last = historyLostLastSeen.getAndSet(now);

        if (last != 0 && now - last > HISTORY_LOST_QUIET_RESET_MS) {
            historyLostCount.set(0);
        }

        return historyLostCount.incrementAndGet();
    }

    /** Is this occurrence one of the ones worth a line of its own? (1, 2, 4, 8, ...) */
    private static boolean shouldReportHistoryLost(long occurrence) {
        return occurrence > 0 && (occurrence & (occurrence - 1)) == 0;
    }

    private class ChangeStreamSubscription {
        private final String db;
        private final String collection;
        private final DriverTailableIterationCallback callback;
        private final List<Map<String, Object>> pipeline;
        private final WatchCommand.FullDocumentEnum fullDocumentMode;
        private final WatchCommand.FullDocumentBeforeChangeEnum beforeChangeMode;
        private final boolean showExpandedEvents;
        private final WatchMonitor monitor;
        private volatile boolean active = true;
        /** One ERROR per subscription, not per lost event - see reportMissingRequiredPreImage. */
        private volatile boolean preImageLossReported = false;
        /**
         * Set when the stream ends because it cannot be served, not because the consumer asked
         * to stop. watch() turns this into a MorphiumDriverException, so "required" actually
         * means what it says instead of the call returning as if all was well.
         */
        private volatile String terminalError = null;
        private final InMemAggregator aggregator; // reused per subscription
        private final boolean insertOnlyMatchPipeline;
        private String namespaceKey;
        private final long cursorId;
        // Deliver inline to keep latency low for messaging-heavy workloads
        private final java.util.concurrent.ExecutorService subscriptionExecutor = null;
        // Duplicate suppression for RESUMED watches only: the subscription is registered before
        // replayHistory runs (the reverse order would lose the gap between history snapshot and
        // live stream), so an event written in that window arrives twice - once live, once from
        // the replay - and, because live dispatch is asynchronous, in arbitrary order relative to
        // the replayed events. Exact-duplicate suppression by token is therefore the only correct
        // guard (a monotonic "drop <= last delivered" would turn the reordering into losses).
        // Fresh watches have no replay and skip this entirely (field stays null - no overhead on
        // the latency-sensitive messaging path). Bounded: the duplicate can only trail its twin
        // by the async dispatch backlog, so a small recent-token window is sufficient.
        private static final int DELIVERED_TOKEN_CAPACITY = 8192;
        private final LinkedHashSet<Long> deliveredTokens;
        // #319: while a resumed watch replays its history, live dispatch does not go to the
        // callback - it is staged here and flushed in token order once the replay completes.
        // Without this barrier a live event overtakes the replay (registration precedes the
        // replay by design, and live dispatch is concurrent), delivering out of order - which
        // lets a replayed older fullDocument overwrite a newer one on a PoppyDB secondary, or
        // a replayed insert resurrect a document a live delete already removed. Guarded by
        // itself; null for fresh (non-resumed) watches - zero overhead on the hot path.
        private final ArrayDeque<ChangeStreamEventInfo> replayStaging;
        private volatile boolean stagingLive = false;
        // the last sequence a live event must not have: the one at registration or the resume token (an event before it may still be
        // on its way), after a replay the last one the replay has seen
        private volatile long liveFloor;
        private volatile long resumedAfter;
        // Capacity HAS to stay <= DELIVERED_TOKEN_CAPACITY / 2 for the dedup window to remain
        // provably sufficient: a staged event X is also in the history deque (append precedes
        // dispatch), so the replay iterator may deliver it too. Between the replay's delivery
        // of X (near the iterator's end - X was appended during the replay, i.e. at the tail)
        // and the flush's second encounter of X lie at most the matching events appended after
        // X (a subset of the staged set) plus the staged events with tokens below X - together
        // at most 2 x this capacity deliveries, which must not push X out of the
        // first-delivery window, or the flush would re-deliver it as a duplicate.
        private static final int REPLAY_STAGING_CAPACITY = DELIVERED_TOKEN_CAPACITY / 2;

        /** this stream is told which events belong to one commit, see COMMIT_MARKER */
        private volatile boolean commitMarkers;

        private Map<String, Object> withCommitMarker(ChangeStreamEventInfo info, Map<String, Object> event) {
            if (commitMarkers && info.commitMarker != null) {
                event.put(COMMIT_MARKER, info.commitMarker);
            }

            return event;
        }

        @SuppressWarnings("unchecked")
        private ChangeStreamSubscription(String db, String collection, DriverTailableIterationCallback callback,
                                         List<Map<String, Object>> pipeline,
                                         WatchCommand.FullDocumentEnum fullDocumentMode,
                                         WatchCommand.FullDocumentBeforeChangeEnum beforeChangeMode,
                                         boolean showExpandedEvents, WatchMonitor monitor, long cursorId,
                                         boolean resumed) {
            this.db = db;
            this.collection = collection;
            this.callback = callback;
            this.pipeline = pipeline;
            this.fullDocumentMode = fullDocumentMode;
            this.beforeChangeMode = beforeChangeMode;
            this.showExpandedEvents = showExpandedEvents;
            this.monitor = monitor;
            this.cursorId = cursorId;
            // reuse aggregator to avoid per-event allocations; safe because we create fresh input docs
            this.aggregator = pipeline == null || pipeline.isEmpty() ? null : new InMemAggregator(null, Map.class, Map.class);
            this.insertOnlyMatchPipeline = isInsertOnlyPipeline(pipeline);
            this.deliveredTokens = resumed ? new LinkedHashSet<>() : null;
            this.replayStaging = resumed ? new ArrayDeque<>() : null;
        }

        /**
         * Arms the #319 ordering barrier. MUST be called BEFORE the subscription is registered
         * (and is only called when a history replay will actually run): from registration on,
         * live dispatch is staged instead of delivered, so nothing can overtake the replay.
         * {@link #finishReplayStaging()} releases the barrier - replayHistory guarantees that
         * in a finally.
         */
        private void beginReplayStaging() {
            if (replayStaging != null) {
                stagingLive = true;
            }
        }

        /**
         * Live-dispatch side of the #319 barrier: true if the event was staged (or dropped
         * because the stream just died) and must NOT be delivered now. The writer never
         * blocks - on overflow the stream is ended fail-loud instead: silently delivering
         * past the barrier would reintroduce the reordering exactly under load, and silently
         * dropping staged events would be invisible data loss.
         */
        private boolean stageDuringReplay(ChangeStreamEventInfo info) {
            if (!stagingLive) {
                return false;
            }

            synchronized (replayStaging) {
                if (!stagingLive) {
                    return false;
                }

                if (!active) {
                    return true; // stream died while staging - nothing to deliver anymore
                }

                if (replayStaging.size() >= REPLAY_STAGING_CAPACITY) {
                    failHistoryLost("live events outran the history replay (more than "
                            + REPLAY_STAGING_CAPACITY + " writes while the replay was still "
                            + "running) - ordered lossless delivery is no longer possible");
                    return true;
                }

                replayStaging.add(info);
                return true;
            }
        }

        /**
         * Releases the #319 barrier: flushes everything staged during the replay in token
         * order (tokens are globally monotonic; staging order can be inverted by racing
         * writers), looping until a drain finds the staging empty so the barrier only drops
         * once no event can slip between flush and release. Runs on the replay thread -
         * duplicates with the replay itself are suppressed by the first-delivery window (see
         * REPLAY_STAGING_CAPACITY for why that window provably suffices).
         */
        private void finishReplayStaging() {
            if (replayStaging == null || !stagingLive) {
                return;
            }

            while (true) {
                List<ChangeStreamEventInfo> batch;

                synchronized (replayStaging) {
                    if (!active || replayStaging.isEmpty()) {
                        replayStaging.clear();
                        stagingLive = false;
                        return;
                    }

                    batch = new ArrayList<>(replayStaging);
                    replayStaging.clear();
                }

                batch.sort(Comparator.comparingLong(i -> i.token));

                for (ChangeStreamEventInfo info : batch) {
                    if (info.token > resumedAfter) {
                        deliverDirect(info);
                    }

                    if (!active) {
                        break;
                    }
                }
            }
        }

        /**
         * True if this token was already delivered to this (resumed) subscription. Used by the
         * post-replay window verification to exonerate tokens that reached the consumer live
         * while the replay iterator missed them (#320).
         */
        private boolean wasDelivered(long token) {
            if (deliveredTokens == null) {
                return false;
            }

            synchronized (deliveredTokens) {
                return deliveredTokens.contains(token);
            }
        }

        /**
         * Ends the stream because its resume window cannot be served losslessly (#320). Same
         * fail-loud contract as {@link #reportMissingRequiredPreImage}: the callback interface
         * has no error channel, so the stream is ENDED with a terminal error - watch() turns it
         * into a MorphiumDriverException on the client path, the wire path hands it to the
         * cursor layer which answers the next getMore with code 286. The message carries the
         * "ChangeStreamHistoryLost" marker both ChangeStreamMonitor (discard token, restart
         * fresh) and PoppyDB's ReplicationManager (full re-sync) key their recovery on.
         *
         * <p>Not an ERROR (#380): the stream is ended with a protocol-defined answer that both
         * consumers handle by restarting - an expected condition, the same reasoning as #331 for
         * the IOException family and #361 for the wire-level 286. And throttled, because it
         * arrives in bursts (see {@link #recordHistoryLost}): the reported occurrences say where
         * in the burst they are, the rest is still there at DEBUG.
         */
        private void failHistoryLost(String reason) {
            terminalError = "ChangeStreamHistoryLost: resume window lost for change stream on "
                    + db + "." + collection + ": " + reason
                    + " - resuming from this point would silently lose events; resync or restart the stream.";
            long occurrence = recordHistoryLost();

            if (shouldReportHistoryLost(occurrence)) {
                log.info("Change stream on {}.{}: resume window lost - {}. Ending the stream instead "
                        + "of delivering a gapped suffix: the hole would be undetectable data loss "
                        + "(occurrence {} of the current burst)",
                        db, collection, reason, occurrence);
            } else {
                log.debug("Change stream on {}.{}: resume window lost - {}. Ending the stream instead "
                        + "of delivering a gapped suffix: the hole would be undetectable data loss.",
                        db, collection, reason);
            }

            deactivate();

            if (callback instanceof ServerTailCallback tail) {
                tail.fail(new MorphiumDriverException(terminalError));
            }
        }

        /** true if this token has not been delivered before (and marks it delivered) */
        private boolean firstDelivery(long token) {
            synchronized (deliveredTokens) {
                if (!deliveredTokens.add(token)) {
                    return false;
                }

                if (deliveredTokens.size() > DELIVERED_TOKEN_CAPACITY) {
                    var it = deliveredTokens.iterator();
                    it.next();
                    it.remove();
                }

                return true;
            }
        }

        private boolean matches(ChangeStreamEventInfo info) {
            // Cluster-wide watch: db="admin" and collection="1" matches ALL events
            if ("admin".equals(db) && "1".equals(collection)) {
                return true;
            }

            if (!Objects.equals(db, info.db)) {
                return false;
            }

            // Database-level watch: collection="1" means watch all collections in this db
            if ("1".equals(collection)) {
                return true;
            }

            if (collection == null) {
                return true;
            }

            return Objects.equals(collection, info.collection);
        }

        private String getTerminalError() {
            return terminalError;
        }

        private boolean isActive() {
            return active;
        }

        private long getCursorId() {
            return cursorId;
        }

        private void deactivate() {
            if (!active) {
                return;
            }

            active = false;

            // Shutdown this subscription's executor
            if (subscriptionExecutor != null && !subscriptionExecutor.isShutdown()) {
                subscriptionExecutor.shutdown();
            }

            monitor.signalAll();
        }

        /** Live-dispatch entry: holds the #319 ordering barrier while a replay is running. */
        private void deliver(ChangeStreamEventInfo info) {
            if (!active) {
                return;
            }

            if (stageDuringReplay(info)) {
                return;
            }

            if (info.token > liveFloor) {
                deliverDirect(info);
            }
        }

        /**
         * Server mode: a subscriber that did not take an event must not be given the next one - a secondary would move its
         * position past what it has applied. The stream ends instead.
         */
        private void deliveryFailed(ChangeStreamEventInfo info, Throwable cause) {
            if (serverMode && active) {
                failHistoryLost("the event at resume token " + info.token + " could not be delivered: " + cause);
            }
        }

        /** Actual delivery - called live (past the barrier), from the replay, and by the flush. */
        private void deliverDirect(ChangeStreamEventInfo info) {
            if (!active) {
                return;
            }

            if (info.lost != null) {
                failHistoryLost("the event at resume token " + info.token + " could not be built: " + info.lost);
                return;
            }

            // Index DDL only reaches a watch that asked for expanded events (mongod semantics,
            // see isExpandedEvent). Checked here, ahead of the dedup window and the pipeline,
            // because every delivery path - live, replay, and the post-replay flush - ends here.
            if (!showExpandedEvents && isExpandedEvent((String) info.event.get("operationType"))) {
                return;
            }

            // resumed watch: live dispatch and history replay can both carry this event
            if (deliveredTokens != null && !firstDelivery(info.token)) {
                return;
            }

            // Fast-path: insert-only pipeline matching inserts
            if (insertOnlyMatchPipeline && "insert".equals(info.event.get("operationType"))) {
                try {
                    // The event is already an immutable snapshot from buildChangeStreamEvent().
                    // No pipeline processing needed on this fast-path, so a shallow copy suffices
                    // (callback only reads, and wire serialization creates its own copy).
                    // the watch thread is not woken per event: it only waits for the end, which deactivate() signals
                    callback.incomingData(withCommitMarker(info, new HashMap<>(info.event)), System.currentTimeMillis() - info.createdAt);
                } catch (Exception e) {
                    log.error("Error calling change-stream callback", e);
                    deliveryFailed(info, e);
                }
                if (!callback.isContinued()) {
                    deactivate();
                }
                return;
            }

            // required + no pre-image is NOT a filter result, it is history this stream cannot
            // be served from - see reportMissingRequiredPreImage. Only for operations that HAVE
            // a before-state: an insert never carries a pre-image and mongod lists none for it,
            // so demanding one there would kill every required stream on its next insert.
            if (beforeChangeMode == WatchCommand.FullDocumentBeforeChangeEnum.required
                    && canCarryPreImage(info.event)
                    && info.event.get("fullDocumentBeforeChange") == null) {
                reportMissingRequiredPreImage(info);
                return;
            }

            // Shallow copy: pipeline operations (adjustFullDocument, applyFullDocumentBeforeChange)
            // only remove/add top-level keys. $match-only pipelines don't modify at all.
            // The aggregator (for non-match stages) creates new maps internally.
            // This avoids the expensive recursive deep copy of nested fullDocument/updateDescription.
            Map<String, Object> working = new HashMap<>(info.event);
            adjustFullDocument(working);

            if (!applyFullDocumentBeforeChange(working)) {
                if (canCarryPreImage(info.event)) {
                    reportMissingRequiredPreImage(info);
                }

                return;
            }

            Map<String, Object> processed = applyPipeline(working);
            if (processed == null) {
                return;
            }

            try {
                callback.incomingData(withCommitMarker(info, processed), System.currentTimeMillis() - info.createdAt);
            } catch (Exception e) {
                log.error("Error calling change-stream callback", e);
                deliveryFailed(info, e);
            }

            if (!callback.isContinued()) {
                deactivate();
            }
        }

        private void adjustFullDocument(Map<String, Object> working) {
            if (fullDocumentMode != WatchCommand.FullDocumentEnum.updateLookup
                    && "update".equals(working.get("operationType"))) {
                working.remove("fullDocument");
            }
        }

        /**
         * A subscription that requires the pre-image has hit an event that carries none. Both
         * call sites used to just {@code return}, so the consumer silently never saw the event
         * and its resume looked successful - data loss with no signal anywhere.
         *
         * <p>The callback interface has no error channel ({@code incomingData}/{@code
         * isContinued} only), so the stream is ENDED instead: the consumer's watch call
         * returns, which is a visible event it can react to with a full resync. Logged at
         * ERROR once per subscription - repeating it for every event of a lost window would
         * bury the first, most useful line.
         *
         * <p>With pre-image buffering sticky per namespace this should only be reachable for
         * events written before the namespace was ever watched with pre-images.
         */
        private void reportMissingRequiredPreImage(ChangeStreamEventInfo info) {
            terminalError = "change stream on " + db + "." + collection
                    + " requires fullDocumentBeforeChange, but the event at resume token " + info.token
                    + " has none - it predates pre-images being watched on this namespace, or its "
                    + "pre-image was evicted. Resume from an earlier point is not possible; resync.";

            if (!preImageLossReported) {
                preImageLossReported = true;
                log.error("Change stream on {}.{} requires fullDocumentBeforeChange, but the event at "
                        + "resume token {} carries none - it was written before this namespace was watched "
                        + "with pre-images, or its pre-image has been evicted. Ending the stream instead of "
                        + "skipping events: the consumer has to resync, silently dropping them would be "
                        + "undetectable data loss.", db, collection, info.token);
            }

            deactivate();
        }

        @SuppressWarnings("unchecked")
        private boolean applyFullDocumentBeforeChange(Map<String, Object> working) {
            Map<String, Object> before = (Map<String, Object>) working.get("fullDocumentBeforeChange");

            switch (beforeChangeMode) {
                case off:
                    working.remove("fullDocumentBeforeChange");
                    return true;

                case whenAvailable:
                    if (before == null) {
                        working.remove("fullDocumentBeforeChange");
                    }

                    return true;

                case required:
                    if (before == null) {
                        // An insert has no before-state, so "required" cannot mean "drop it":
                        // mongod lists no pre-image field for inserts either.
                        return !canCarryPreImage(working);
                    }

                    return true;

                default:
                    return true;
            }
        }

        @SuppressWarnings("unchecked")
        private Map<String, Object> applyPipeline(Map<String, Object> working) {
            if (pipeline == null || pipeline.isEmpty()) {
                return working;
            }

            // Fast-path: only $match stages (any count)
            if (isMatchOnlyPipeline()) {
                for (Map<String, Object> stage : pipeline) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> match = (Map<String, Object>) stage.get("$match");

                    if (!QueryHelper.matchesQuery(match, working, null)) {
                        return null;
                    }
                }

                return working;
            }

            List<Map<String, Object>> current = new ArrayList<>();
            current.add(working);

            for (Map<String, Object> stage : pipeline) {
                current = aggregator.execStep(stage, current);

                if (current == null || current.isEmpty()) {
                    return null;
                }
            }

            Map<String, Object> result = current.get(0);

            if (result == working) {
                return working;
            }

            return deepCopyDoc(result);
        }

        private boolean isMatchOnlyPipeline() {
            for (Map<String, Object> stage : pipeline) {
                if (stage.size() != 1 || !stage.containsKey("$match") || !(stage.get("$match") instanceof Map)) {
                    return false;
                }
            }

            return true;
        }

        private boolean isInsertOnlyPipeline(List<Map<String, Object>> pl) {
            if (pl == null || pl.isEmpty()) {
                return false;
            }

            for (Map<String, Object> stage : pl) {
                if (stage.size() != 1 || !stage.containsKey("$match") || !(stage.get("$match") instanceof Map)) {
                    return false;
                }

                @SuppressWarnings("unchecked")
                Map<String, Object> match = (Map<String, Object>) stage.get("$match");
                Object opType = match.get("operationType");

                if (opType instanceof Map <?, ? > opMap) {
                    if (opMap.size() != 1 || (!opMap.containsKey("$eq") && !opMap.containsKey("$in"))) {
                        return false;
                    }

                    Object v = opMap.get(opMap.containsKey("$eq") ? "$eq" : "$in");

                    if (opMap.containsKey("$eq")) {
                        if (!"insert".equals(v)) {
                            return false;
                        }
                    } else if (opMap.containsKey("$in")) {
                        if (!(v instanceof List<?> l) || !l.contains("insert")) {
                            return false;
                        }
                    }
                } else if (!"insert".equals(opType)) {
                    return false;
                }
            }

            return true;
        }
    }

    /** removes exactly these instances; removeAll() would compare them with every document field by field */
    private static void removeByIdentity(List<Map<String, Object>> data, List<Map<String, Object>> docs) {
        if (docs.size() == 1) {
            Map<String, Object> doc = docs.get(0);

            for (int i = 0; i < data.size(); i++) {
                if (data.get(i) == doc) {
                    data.remove(i);
                    return;
                }
            }

            return;
        }

        Set<Map<String, Object>> gone = Collections.newSetFromMap(new IdentityHashMap<>());
        gone.addAll(docs);
        data.removeIf(gone::contains);
    }

    /**
     * The key under which a delete finds a matched document again: an ObjectId and a MorphiumId are one value, a String of
     * the same digits is another one (GH-604), a byte[] is equal by content (MOR-137).
     */
    private static Object deleteKey(Object id) {
        return id instanceof ObjectId o ? new MorphiumId(o) : QueryHelper.valueKey(id);
    }

    public Map<String, Object> delete (String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                                       boolean multiple, Map<String, Object> collation, WriteConcern wc)
    throws MorphiumDriverException {
        // Acquire write lock for this collection to block all reads and other writes
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.writeLock().lock();
        List<PendingNotification> pendingNotifications = new ArrayList<>();
        Map<String, Object> result;
        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            List<Map<String, Object>> toDel = new ArrayList<>(
                            find(db, collection, query, null, UtilsMap.of("_id", 1), collation, 0, multiple ? 0 : 1, true));

            if (toDel.isEmpty()) {
                return Doc.of("n", 0, "ok", 1.0);
            }

            // Optimization: Build HashSet of IDs to delete for O(1) lookup
            Set<Object> idsToDelete = new HashSet<>(toDel.size());
            for (Map<String, Object> doc : toDel) {
                Object id = doc.get("_id");
                idsToDelete.add(deleteKey(id));
            }

            List<Map<String, Object>> collectionData = getCollection(db, collection);
            // Ensure the store exists BEFORE the removal below - see getIndexStore's lifecycle
            // contract.
            CollectionIndexStore indexStore = getIndexStore(db, collection);
            List<Map<String, Object>> deletedDocs = new ArrayList<>(toDel.size());

            // Find documents to delete (CopyOnWriteArrayList doesn't support Iterator.remove)
            for (Map<String, Object> dat : collectionData) {
                Object datId = dat.get("_id");
                Object lookupId = deleteKey(datId);

                if (idsToDelete.contains(lookupId)) {
                    deletedDocs.add(dat);
                    idsToDelete.remove(lookupId);
                    if (idsToDelete.isEmpty()) {
                        break;
                    }
                }
            }

            // Remove all found documents in one operation
            int deleted = deletedDocs.size();
            if (deleted > 0) {
                markChanged();
                removeByIdentity(collectionData, deletedDocs);
                // Incremental index maintenance (Phase B1, Task 4) - replaces the old
                // indexDataByDBCollection bucket cleanup.
                for (Map<String, Object> doc : deletedDocs) {
                    indexStore.onRemove(doc);
                    cappedOnRemove(db, collection, doc);
                }
            }

            // Collect notifications for each deleted document; dispatch after the write lock is
            // released (see below) to avoid blocking concurrent readers/writers for the duration
            // of synchronous change-stream dispatch.
            for (Map<String, Object> doc : deletedDocs) {
                queueChange(pendingNotifications, new PendingNotification(db, collection, "delete", doc, null, null, doc));
            }

            result = Doc.of("n", deleted, "ok", 1.0);
        } finally {
            try {
                publish(pendingNotifications);
            } finally {
                lock.writeLock().unlock();
            }
        }
        return result;
    }

    private List<Map<String, Object>> getCollection(String db, String collection) throws MorphiumDriverException {
        Map<String, List<Map<String, Object>>> dbMap = getDB(db);
        // Plain ArrayList storage: every mutation of this list happens under the collection's
        // WRITE lock and every whole-list iteration happens under its READ lock (or over an
        // explicit snapshot() taken under that read lock). This replaced CopyOnWriteArrayList,
        // whose per-add array copy made single-doc inserts O(n) (O(n^2) to fill a collection);
        // ArrayList.add is amortised O(1). Lock-free full-list iteration is therefore no longer
        // safe - readers that used to rely on COW copy-on-iterate now go through snapshot().
        //
        // putIfAbsent, not containsKey-then-put: the old check-then-act let two threads racing on
        // a not-yet-existing collection each install their OWN list, the later put orphaning a
        // list another thread was already writing into under the collection lock. That is how two
        // concurrent createUsers could both be told they had won (UserWriteEventsTest
        // #createUserConcurrentlyExactlyOneWins). Locking at the call sites cannot fix it: several
        // callers resolve a collection with no lock held at all, so the create must be atomic here.
        //
        // NOT computeIfAbsent: createIndex() below calls getCollection() again for the same key
        // (deliberately - creating an index materializes the collection, like mongod), and
        // ConcurrentHashMap forbids that recursive update, throwing IllegalStateException.
        List<Map<String, Object>> existing = dbMap.putIfAbsent(collection, new ArrayList<>());

        if (existing == null) {
            try {
                createIndex(db, collection, Doc.of("_id", 1), Doc.of("name", CollectionIndexStore.ID_INDEX_NAME));
            } catch (MorphiumDriverException e) {
                // already exists
            }
        }

        return dbMap.get(collection);
    }

    /**
     * Returns a shallow, point-in-time copy of a collection's document list, taken under the
     * collection's READ lock. Every reader that iterates a whole collection WITHOUT already holding
     * that collection's lock MUST iterate this snapshot rather than the live list from
     * {@link #getCollection}: the live list is a plain {@link ArrayList} now (was
     * {@link CopyOnWriteArrayList}), so lock-free iteration over it races with concurrent appends
     * and throws {@link java.util.ConcurrentModificationException}.
     *
     * <p>The copy holds the same live document references (shallow) - callers needing isolated
     * documents must clone them. Safe to call while already holding the read or write lock for the
     * same collection: the underlying {@link java.util.concurrent.locks.ReentrantReadWriteLock}
     * permits read reentry and write-to-read downgrade.
     */
    private List<Map<String, Object>> snapshot(String db, String collection) throws MorphiumDriverException {
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        lock.readLock().lock();
        try {
            List<Map<String, Object>> existing = existingCollection(db, collection);
            return existing == null ? new ArrayList<>() : new ArrayList<>(existing);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Builds a map of {collection -> shallow snapshot list} for a whole database, each collection
     * copied under its own READ lock. Used by the lock-free dump/backup paths so the serializer
     * iterates stable copies instead of the live {@link ArrayList}s.
     */
    /**
     * Snapshot of one database's secondary-index definitions for the dump (#340) - per
     * collection, in the MongoDB wire shape produced by {@link #describeIndexes(List)}, i.e.
     * exactly what {@code listIndexes} returns and {@code createIndexes} accepts. That is the
     * same round trip PoppyDB's initial sync already uses to replicate indexes (#258), so
     * everything the driver can express (unique/TTL/partial/sparse/text/compound) survives.
     *
     * <p>The {@code _id} index is left out (it is seeded lazily by {@link #getIndexes} on every
     * node anyway), and so are collections without any other index. Returns {@code null} when
     * nothing remains - the dump then omits the {@code indexes} key entirely and stays
     * byte-shape identical to a pre-#340 dump.
     */
    @SuppressWarnings("unchecked")
    private Map<String, List<Map<String, Object>>> snapshotIndexes(String db) {
        Map<String, List<Map<String, Object>>> byColl = indicesByDbCollection.get(db);

        if (byColl == null) {
            return null;
        }

        Map<String, List<Map<String, Object>>> snap = new LinkedHashMap<>();

        for (String coll : new ArrayList<>(byColl.keySet())) {
            List<Map<String, Object>> wire = new ArrayList<>();

            for (Map<String, Object> idx : describeIndexes(byColl.get(coll))) {
                Map<String, Object> key = (Map<String, Object>) idx.get("key");

                if (key == null || (key.size() == 1 && key.containsKey("_id"))) {
                    continue;
                }

                // describeIndexes builds fresh top-level maps and a fresh key Doc; the partial
                // filter is the one nested structure still aliasing live driver state - copy it
                // so the serializer never walks a map another thread could touch.
                Object pfe = idx.get("partialFilterExpression");

                if (pfe instanceof Map) {
                    idx.put("partialFilterExpression", new LinkedHashMap<>((Map<String, Object>) pfe));
                }

                wire.add(idx);
            }

            if (!wire.isEmpty()) {
                snap.put(coll, wire);
            }
        }

        return snap.isEmpty() ? null : snap;
    }

    private Map<String, List<Map<String, Object>>> snapshotDatabase(String db) {
        Map<String, List<Map<String, Object>>> live = getDatabase(db);
        if (live == null) {
            return null;
        }
        Map<String, List<Map<String, Object>>> snap = new ConcurrentHashMap<>();
        for (String coll : new ArrayList<>(live.keySet())) {
            List<Map<String, Object>> collList = live.get(coll);
            if (collList == null) {
                continue;
            }
            java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, coll);
            lock.readLock().lock();
            try {
                snap.put(coll, new ArrayList<>(collList));
            } finally {
                lock.readLock().unlock();
            }
        }
        return snap;
    }

    public void drop(String db, String collection, WriteConcern wc) {
        // Acquire write lock for this collection to block all reads and other writes
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, collection);
        requireNoTransaction("drop");
        lock.writeLock().lock();
        try {
            // existingDB, not getDB: dropping a missing collection must not create its database
            Map<String, List<Map<String, Object>>> dbMap = existingDB(db);
            if (dbMap != null) {
                dbMap.remove(collection);
            }

            if (indicesByDbCollection.containsKey(db)) {
                indicesByDbCollection.get(db).remove(collection);
            }

            // Remove from TTL tracking
            refreshTtlRegistration(db, collection);
            cappedDrop(db, collection);
            removeValidator(db, collection);

            // still under the lock: a write after the drop must get a later sequence than the drop (#607)
            // Purge history for this collection BEFORE advancing the sequence counter.
            // This removes all old events first, preventing any stale entries from
            // surviving the sequence boundary if removeIf misses concurrent additions.
            changeStreamHistory.removeIf(e -> {
                if (db.equals(e.db) && collection.equals(e.collection)) {
                    accountHistoryRemoval(e);
                    return true;
                }
                return false;
            });
            // Advance the sequence counter and record it as the drop boundary.
            // Any events with tokens <= this value are from before the drop.
            long dropBoundary = changeStreamSequence.addAndGet(100);
            lastDropSequence.put(db + "." + collection, dropBoundary);
            lastGlobalDropSequence.accumulateAndGet(dropBoundary, Math::max);
            notifyWatchers(db, collection, "drop", null);
            // Second purge: removes the drop notification event itself and any
            // events added by async dispatchers between the first purge and now.
            changeStreamHistory.removeIf(e -> {
                if (db.equals(e.db) && collection.equals(e.collection)) {
                    accountHistoryRemoval(e);
                    return true;
                }
                return false;
            });
        } finally {
            // The collection is gone: drop its persistent index store outright rather than
            // leaving a dead entry around forever. The next getIndexStore() call for this
            // collection (re-created or not) rebuilds from scratch.
            invalidateIndexStore(db, collection);
            lock.writeLock().unlock();
        }
    }

    public void drop(String db, WriteConcern wc) {
        // This is a second, independently-reachable public entry point for whole-DB drop -
        // callable directly (not only via DropDatabaseMongoCommand's runCommand dispatch), e.g.
        // CanResumeChangeStreamDropTest calls drv.drop(db, null) directly, and InMemAggregator
        // casts to InMemoryDriver and calls it too. It mutates `database` directly, invisible to
        // a transaction's snapshot, exactly like the wire-command path guarded above - so it
        // needs the identical guard, checked first, before any mutation.
        if (isTransactionInProgress()) {
            throw notInTransaction("dropDatabase");
        }

        java.util.concurrent.locks.Lock lock = new DeliveringLock(dropDatabaseLock.writeLock());
        lock.lock();

        try {
            dropDatabaseUnderLocks(db);
        } finally {
            lock.unlock();
        }
    }

    private void dropDatabaseUnderLocks(String db) {
        // only a database that was here: the file of one that was never loaded is not touched by a dump (#700)
        if (database.remove(db) != null) {
            droppedDatabases.put(db, ConcurrentHashMap.newKeySet());
        }

        if (indicesByDbCollection.containsKey(db)) {
            indicesByDbCollection.remove(db);
        }

        String dbPrefix = db + ".";
        // The per-collection registries that hang off the dropped database go with it (#369).
        // Without this, a collection recreated under the same name inherits rules that
        // getIndexes() no longer reports: the TTL sweep iterates collectionsWithTtlIndex and
        // would expire the new documents by the index that was dropped, and the capped
        // bookkeeping would evict inserts against a cap nobody re-declared. Same cleanup that
        // drop(db, collection, wc) does for a single collection and setDatabase() does for a
        // replaced one - whole-DB drop was the only path that forgot.
        collectionsWithTtlIndex.keySet().removeIf(key -> key.db().equals(db));
        ttlQueueByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
        cappedCollections.remove(db);
        validators.remove(db);
        cappedDocSizesByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
        cappedCurrentBytesByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));
        // Bump BEFORE the removal - same publish-fencing contract as invalidateIndexStore's
        // bump-before-remove, but via the global drop epoch: a per-key bump could not cover
        // collections whose store is only being built right now (#290).
        indexStoreDropEpoch.incrementAndGet();
        indexStoreByCollection.keySet().removeIf(key -> key.startsWith(dbPrefix));

        long dropBoundary = changeStreamSequence.addAndGet(100);
        lastDropSequence.put(db, dropBoundary);
        lastGlobalDropSequence.accumulateAndGet(dropBoundary, Math::max);
        changeStreamHistory.removeIf(e -> {
            if (db.equals(e.db)) {
                accountHistoryRemoval(e);
                return true;
            }
            return false;
        });
        notifyWatchers(db, null, "drop", null);
    }

    public boolean exists(String db) {
        return databaseExistsRaw(db);
    }

    @Override
    public int getMaxConnectionLifetime() {
        return 0;
    }

    @Override
    public void setMaxConnectionLifetime(int timeout) {
    }

    @Override
    public int getMaxConnectionIdleTime() {
        return 0;
    }

    @Override
    public void setMaxConnectionIdleTime(int time) {
    }

    @Override
    public int getConnectionTimeout() {
        return 0;
    }

    @Override
    public void setConnectionTimeout(int timeout) {
    }

    @Override
    public int getDefaultW() {
        return 0;
    }

    @Override
    public void setDefaultW(int w) {
    }

    @Override
    public int getHeartbeatFrequency() {
        return 0;
    }

    @Override
    public void setHeartbeatFrequency(int heartbeatFrequency) {
    }

    @Override
    public ReadPreference getDefaultReadPreference() {
        return null;
    }

    @Override
    public void setDefaultReadPreference(ReadPreference rp) {
    }

    @Override
    public int getDefaultBatchSize() {
        return 0;
    }

    @Override
    public void setDefaultBatchSize(int defaultBatchSize) {
    }

    @Override
    public boolean isUseSSL() {
        return false;
    }

    @Override
    public void setUseSSL(boolean useSSL) {
    }

    @Override
    public boolean isDefaultJ() {
        return false;
    }

    @Override
    public void setDefaultJ(boolean j) {
    }

    /**
     * The values of a field for {@code distinct}: a list at the end of the path is unwound, a list on the way is walked, a stored null is a value, a missing field is none
     * (MOR-155).
     */
    @SuppressWarnings("unchecked")
    private static void collectDistinct(Object current, String[] parts, int index, List<Object> into) {
        if (index == parts.length) {
            if (current instanceof List) {
                into.addAll((List<Object>) current);
            } else {
                into.add(current);
            }

            return;
        }

        if (current instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) current;

            if (map.containsKey(parts[index])) {
                collectDistinct(map.get(parts[index]), parts, index + 1, into);
            }
        } else if (current instanceof List) {
            for (Object element : (List<Object>) current) {
                if (element instanceof Map || element instanceof List) {
                    collectDistinct(element, parts, index, into);
                }
            }
        }
    }

    public List<Object> distinct(String db, String collection, String field, Map<String, Object> filter,
                                 Map<String, Object> collation) throws MorphiumDriverException {
        List<Map<String, Object>> list = find(db, collection, filter, null, null, collation, 0, 0);
        // keyed by contentKey (MOR-137) or, under a collation, by the collation key (MOR-197):
        // Strings the collator calls equal are one value, the first in scan order is kept.
        StringCollator collator = QueryHelper.getCollator(collation);
        Map<Object, Object> distinctValues = new LinkedHashMap<>();

        if (list != null && !list.isEmpty()) {
            for (Map<String, Object> doc : list) {
                if (doc == null || doc.isEmpty()) {
                    continue;
                }
                // Resolve dotted paths (e.g. "meta.source") into the nested document instead of
                // doing a flat map lookup that would never find the value. Arrays are unwound like MongoDB.
                // MOR-155: a null that is stored is a value of its own, only a missing field is no value.
                List<Object> found = new ArrayList<>();
                collectDistinct(doc, field == null ? new String[]{null} : field.split("\\."), 0, found);

                for (Object value : found) {
                    distinctValues.putIfAbsent(QueryHelper.collationKey(value, collator), value);
                }
            }
        }
        return Collections.synchronizedList(new ArrayList<>(distinctValues.values()));
    }

    public boolean exists(String db, String collection) {
        return collectionExistsRaw(db, collection);
    }

    private Map<String, List<Map<String, Object>>> getIndexesForDB(String db) {
        indicesByDbCollection.putIfAbsent(db, new ConcurrentHashMap<>());
        return indicesByDbCollection.get(db);
    }

    public List<Map<String, Object>> getIndexes(String db, String collection) {
        // Same atomicity requirement as getCollection(): with a containsKey-then-put, two
        // first-touches each installed their own list and the later put orphaned the other -
        // an index descriptor added to the orphaned list is lost for good, so the index is
        // never built and a unique constraint silently disappears.
        //
        // The default _id descriptor is seeded BEFORE publishing, not after. Publishing an
        // empty list first is what the old code did, and it is not merely untidy: createIndex's
        // "already present?" loop leaves found == true over an empty list, so a concurrent
        // createIndex that observed the list in that state would silently drop the index it was
        // asked to create.
        // Use CopyOnWriteArrayList for thread-safe concurrent iteration and modification.
        Map<String, List<Map<String, Object>>> byCollection = getIndexesForDB(db);
        List<Map<String, Object>> existing = byCollection.get(collection);

        if (existing == null) {
            CopyOnWriteArrayList<Map<String, Object>> value = new CopyOnWriteArrayList<>();
            value.add(Doc.of("_id", 1, "$options", Doc.of("name", CollectionIndexStore.ID_INDEX_NAME)));
            existing = byCollection.putIfAbsent(collection, value);

            if (existing == null) {
                existing = value;
            }
        }

        return existing;
    }

    /**
     * Get the list of fields that have a text index for the given collection.
     * Returns empty list if no text index exists.
     */
    private List<String> getTextIndexFields(String db, String collection) {
        List<String> textFields = new ArrayList<>();
        List<Map<String, Object>> indexes = indexesForRead(db, collection);
        if (indexes == null) {
            return textFields;
        }
        for (Map<String, Object> idx : indexes) {
            // Check each key in the index - text indexes have "text" as the value
            for (Map.Entry<String, Object> entry : idx.entrySet()) {
                if (!"$options".equals(entry.getKey()) && "text".equals(entry.getValue())) {
                    textFields.add(entry.getKey());
                }
            }
        }
        return textFields;
    }

    public List<String> getCollectionNames(String db) {
        try {
            Map<String, List<Map<String, Object>>> dbMap = existingDB(db);
            return dbMap == null ? new ArrayList<>() : new ArrayList<>(dbMap.keySet());
        } catch (Exception e) {
            return new ArrayList<>();
        }
    }

    public Map<String, Object> findAndOneAndDelete(String db, String col, Map<String, Object> query,
            Map<String, Object> sort, Map<String, Object> collation) throws MorphiumDriverException {
        // find and delete under one write lock: every document is handed to one caller only (#608)
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, col);
        lock.writeLock().lock();

        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            // MOR-196: the query is matched under the collation; the delete is pinned to the _id of the document found and
            // matched binary, under the collation that _id could match another document as well
            List<Map<String, Object>> r = find(db, col, query, sort, null, collation, 0, 1, true);

            if (r.isEmpty()) {
                return null;
            }

            Map<String, Object> found = deepClone(r.get(0));
            delete (db, col, Doc.of("_id", found.get("_id")), null, false, null, null);
            return found;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Map<String, Object> findAndOneAndUpdate(String db, String col, Map<String, Object> query,
            Map<String, Object> update, Map<String, Object> sort, Map<String, Object> collation)
    throws MorphiumDriverException {
        return findAndOneAndUpdate(db, col, query, update, sort, collation, false, false);
    }

    /**
     * In-memory implementation of {@code findAndModify} for the update case, honouring
     * {@code upsert} and {@code newFlag} (MongoDB's {@code new}):
     * <ul>
     *   <li>If no document matches and {@code upsert} is false, returns {@code null} and writes nothing.</li>
     *   <li>If no document matches and {@code upsert} is true, inserts a document (seeded from the
     *       query equality predicates plus {@code $set}/{@code $setOnInsert}). An insert has no
     *       pre-image, so {@code newFlag} selects between the inserted document ({@code true}) and
     *       {@code null} ({@code false}) — matching MongoDB.</li>
     *   <li>If a document matches, it is updated; {@code newFlag} selects whether the returned
     *       document is the post-update ({@code true}) or pre-update ({@code false}) state.</li>
     * </ul>
     *
     * <p>The returned document is always a {@link #deepClone(Map) deepClone}; callers may mutate it
     * without corrupting the in-memory store.
     */
    public Map<String, Object> findAndOneAndUpdate(String db, String col, Map<String, Object> query,
            Map<String, Object> update, Map<String, Object> sort, Map<String, Object> collation,
            boolean upsert, boolean newFlag)
    throws MorphiumDriverException {
        return findAndOneAndUpdate(db, col, query, update, sort, collation, upsert, newFlag, null);
    }

    /** as above, with the {@code arrayFilters} of the update statement for {@code $[<identifier>]} paths */
    public Map<String, Object> findAndOneAndUpdate(String db, String col, Map<String, Object> query,
            Map<String, Object> update, Map<String, Object> sort, Map<String, Object> collation,
            boolean upsert, boolean newFlag, List<Map<String, Object>> arrayFilters)
    throws MorphiumDriverException {
        return findAndModifyUpdate(db, col, query, update, null, sort, collation, upsert, newFlag, arrayFilters, null).value();
    }

    /**
     * What a findAndModify update did: the {@code value} of the reply and the facts of the {@code lastErrorObject}. {@code upsertedId} is non-null only if
     * the upsert inserted a document.
     */
    private record FindAndModifyUpdateResult(Map<String, Object> value, boolean updatedExisting, Object upsertedId) {
    }

    /** the implementation of {@link #findAndOneAndUpdate(String, String, Map, Map, Map, Map, boolean, boolean, List)}, which also tells what happened */
    private FindAndModifyUpdateResult findAndModifyUpdate(String db, String col, Map<String, Object> query,
            Map<String, Object> update, List<Map<String, Object>> pipeline, Map<String, Object> sort, Map<String, Object> collation,
            boolean upsert, boolean newFlag, List<Map<String, Object>> arrayFilters, Map<String, Object> variables)
    throws MorphiumDriverException {
        // NOTE: In MongoDB, findAndModify is atomic. We implement this by holding the
        // write lock for both find and update.
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, col);
        lock.writeLock().lock();
        List<PendingNotification> pendingNotifications = new ArrayList<>();
        Map<String, Object> result;
        Object insertedId = null;
        boolean updatedExisting = false;
        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            // Use internal flag to skip lock acquisition in find() and update()
            List<Map<String, Object>> ret = find(db, col, query, sort, null, collation, 0, 1, true);
            if (ret.isEmpty() && !upsert) {
                // like mongod, reject a statement that cannot be applied even if it would not change anything
                if (pipeline != null) {
                    validatePipelineUpdate(pipeline, arrayFilters, variables);
                } else {
                    validateUpdate(update);
                }
                return new FindAndModifyUpdateResult(null, false, null);
            }
            // Pre-update snapshot for an existing document (used when newFlag == false)
            Map<String, Object> before = ret.isEmpty() ? null : deepClone(ret.get(0));
            Object matchedId = ret.isEmpty() ? null : ret.get(0).get("_id");

            // IMPORTANT: once `sort` has picked a specific document above, the update itself must
            // be pinned to that document's _id. Re-running the original (unsorted, unlimited)
            // `query` here would let updateInternal's own find(..., limit=1) pick an arbitrary
            // match, silently ignoring the caller's sort() when several documents match. On the
            // upsert-insert path (matchedId == null) the original query is still needed so
            // collectUpsertEqualityFields() can seed the new document from its equality predicates.
            Map<String, Object> updateQuery = matchedId != null ? Doc.of("_id", matchedId) : query;

            // Pass the caller's original query as positionalQuery: the pinned _id query carries no
            // array predicate, so positional-$ updates would otherwise fail to find their match.
            // MOR-196: the pinned _id is matched binary. Under the collation it could match another document as well
            // ("a" and "A"), and the scan a collation query runs would update the first of them, not the one found above.
            // GH-709: the operators, arrayFilters and the positional $ still run under the collation of the command
            var updateResult = updateInternal(db, col, updateQuery, null, update, pipeline, false, upsert, matchedId != null ? null : collation,
                                              collation, null, arrayFilters, variables, query, pendingNotifications);

            // updateInternal reports a write error in its result, like the update command. findAndModify has no such reply: it fails, and the document
            // is left as it was (updateInternal restored it, and did not insert)
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> writeErrors = (List<Map<String, Object>>) updateResult.get("writeErrors");

            if (writeErrors != null && !writeErrors.isEmpty()) {
                Object code = writeErrors.get(0).get("code");
                MorphiumDriverException ex = new MorphiumDriverException(Integer.valueOf(15).equals(code)
                        ? updateTooDeep("findAndModify") : String.valueOf(writeErrors.get(0).get("errmsg")));
                ex.setMongoCode(code);
                ex.setWriteErrors(writeErrors);
                throw ex;
            }

            // Determine which document to return. Every branch returns a deepClone (or null) so a
            // caller mutating the result cannot corrupt the stored map.
            if (matchedId == null) {
                // Insert case: no pre-image exists. newFlag=false returns null (MongoDB semantics);
                // newFlag=true returns the freshly inserted document.
                if (updateResult.get("upsertedIds") instanceof List<?> ids && !ids.isEmpty()) {
                    insertedId = ids.get(0);
                }
                result = (newFlag && insertedId != null) ? findByIdClone(db, col, insertedId) : null;
            } else if (newFlag) {
                updatedExisting = true;
                // Return the post-update state.
                result = findByIdClone(db, col, matchedId);
            } else {
                updatedExisting = true;
                // Return the pre-update snapshot (already a deepClone).
                result = before;
            }
        } finally {
            try {
                publish(pendingNotifications);
            } finally {
                lock.writeLock().unlock();
            }
        }
        return new FindAndModifyUpdateResult(result, updatedExisting, insertedId);
    }

    /**
     * Looks up a document by {@code _id} and returns a {@link #deepClone(Map) deepClone} of it, or
     * {@code null} if absent. Used by {@link #findAndOneAndUpdate} so the returned document is never
     * a live reference into the store. Must be called while holding the collection write lock.
     * The lookup is pinned to this {@code _id} and has no collation (MOR-196): under the collation of the command the
     * {@code _id} could match another document as well ("a" and "A"), and the scan would return the first of them.
     */
    private Map<String, Object> findByIdClone(String db, String col, Object id)
    throws MorphiumDriverException {
        return find(db, col, Doc.of("_id", id), null, null, null, 0, 1, true)
            .stream().findFirst().map(this::deepClone).orElse(null);
    }

    public Map<String, Object> findAndOneAndReplace(String db, String col, Map<String, Object> query,
            Map<String, Object> replacement, Map<String, Object> sort,
            Map<String, Object> collation) throws MorphiumDriverException {
        // NOTE: In MongoDB, findAndModify is atomic. We implement this by holding the
        // write lock for both find and store.
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(db, col);
        lock.writeLock().lock();
        List<PendingNotification> pendingNotifications = new ArrayList<>();
        Map<String, Object> result;
        try (JsCommandScope __jsScope = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            List<Map<String, Object>> ret = find(db, col, query, sort, null, collation, 0, 1, true);
            if (ret.isEmpty()) {
                return null;
            }
            if (ret.get(0).get("_id") != null) {
                replacement.put("_id", ret.get(0).get("_id"));
            } else {
                replacement.remove("_id");
            }
            storeInternal(db, col, Collections.singletonList(replacement), null, pendingNotifications);
            result = replacement;
        } finally {
            try {
                publish(pendingNotifications);
            } finally {
                lock.writeLock().unlock();
            }
        }
        return result;
    }

    public void tailableIteration(String db, String collection, Map<String, Object> query, Map<String, Object> sort,
                                  Map<String, Object> projection, int skip, int limit, int batchSize,
                                  ReadPreference readPreference, int timeout, DriverTailableIterationCallback cb)
    throws MorphiumDriverException {
        //initial query
        List<Map<String, Object>> initialResult = find(db, collection, query, sort, projection, skip, limit);
        for (Map<String, Object> doc : initialResult) {
            cb.incomingData(doc, 0);
        }


        WatchCommand watch = new WatchCommand(new InMemConnectionWrapper(this));
        watch.setDb(db);
        watch.setColl(collection);
        // Transform the query to match against fullDocument fields in change stream events
        Map<String, Object> watchQuery = prefixQueryWithFullDocument(query);
        watch.setPipeline(Arrays.asList(Doc.of("$match", watchQuery)));
        watch.setCb(cb);

        watch(watch);
    }

    /**
     * Transforms a query to match against fullDocument fields in change stream events.
     * For tailable cursors, the query fields need to be prefixed with "fullDocument."
     * since change stream events have the document nested under that field.
     */
    private Map<String, Object> prefixQueryWithFullDocument(Map<String, Object> query) {
        if (query == null || query.isEmpty()) {
            return query;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : query.entrySet()) {
            String key = entry.getKey();
            // Skip operators that apply to the event itself, not the document
            if (key.startsWith("$")) {
                // Handle logical operators like $and, $or, $nor
                if ("$and".equals(key) || "$or".equals(key) || "$nor".equals(key)) {
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> conditions = (List<Map<String, Object>>) entry.getValue();
                    List<Map<String, Object>> prefixedConditions = new ArrayList<>();
                    for (Map<String, Object> condition : conditions) {
                        prefixedConditions.add(prefixQueryWithFullDocument(condition));
                    }
                    result.put(key, prefixedConditions);
                } else {
                    result.put(key, entry.getValue());
                }
            } else {
                result.put("fullDocument." + key, entry.getValue());
            }
        }
        return result;
    }

    public int getMaxWaitTime() {
        return 0;
    }

    public void setMaxWaitTime(int maxWaitTime) {
    }

    @Override
    public String[] getCredentials(String db) {
        return new String[0];
    }

    @Override
    public List<String> getHostSeed() {
        return new ArrayList<>(hostSeed);
    }

    @Override
    public void setHostSeed(List<String> hosts) {
        hostSeed.clear();

        if (hosts != null) {
            hostSeed.addAll(hosts);
        }
    }

    public int getServerSelectionTimeout() {
        return 0;
    }

    public void setServerSelectionTimeout(int serverSelectionTimeout) {
    }

    public boolean isCapped(String db, String coll) {
        return cappedCollections.containsKey(db) && cappedCollections.get(db).containsKey(coll);
    }

    /**
     * Register a collection as capped. Used for replication to sync capped collection metadata.
     */
    public void registerCappedCollection(String db, String coll, int size, int max) {
        cappedCollections.putIfAbsent(db, new ConcurrentHashMap<>());
        cappedCollections.get(db).putIfAbsent(coll, new HashMap<>());
        cappedCollections.get(db).get(coll).put("size", size);
        cappedCollections.get(db).get(coll).put("max", max);
    }

    @Override
    public Map<String, Integer> getNumConnectionsByHost() {
        return Map.of("inMem", 1);
    }

    /** the java.time rule for a document of a bulk request, as sendCommand applies it to a command; the document of the caller is not changed */
    @SuppressWarnings("unchecked")
    private <T> T bulkJavaTime(T documents) {
        return isJavaTimeAsBsonDate() ? (T) de.caluga.morphium.driver.JavaTimeBsonDates.normalize(documents) : documents;
    }

    public BulkRequestContext createBulkContext(Morphium m, String db, String collection, boolean ordered,
            WriteConcern wc) {
        return new BulkRequestContext(m) {
            private final List<BulkRequest> requests = new ArrayList<>();

            @Override
            public Map<String, Object> execute() throws MorphiumDriverException {
                if (namespaceChecks) {
                    NamespaceRules.Refusal refusal = NamespaceRules.checkWriteTarget(db,
                            collection == null ? "" : collection);
                    if (refusal != null) {
                        throw namespaceException(refusal);
                    }
                }
                int delCount = 0;
                int matchedCount = 0;
                int insertCount = 0;
                int modifiedCount = 0;
                List<Object> upsertedIds = new ArrayList<>();
                List<MorphiumDriverException> failures = new ArrayList<>();

                try {
                    for (BulkRequest r : requests) {
                        try {
                        // #336: the documents of the request in the form a wire driver sends them (the java.time rule, then the encoder); the request of the caller is
                        // not changed. What the encoder refuses is the failure of this request (MOR-029), earlier requests have run. With the switch off: the
                        // pre-check of MOR-029, as before.
                        boolean encodedForm = storesEncodedForm();
                        List<Map<String, Object>> toInsert = null;
                        Map<String, Object> bulkQuery = null;
                        Map<String, Object> bulkUpdate = null;
                        Map<String, Object> bulkCollation = null;
                        Map<String, Object> bulkSort = null;
                        List<Map<String, Object>> bulkArrayFilters = null;

                        if (r instanceof InsertBulkRequest ibrCheck) {
                            toInsert = ibrCheck.getToInsert();

                            if (encodedForm) {
                                toInsert = EncodedForm.ofDocuments(bulkJavaTime(toInsert));
                            } else {
                                requireEncodableCommand(toInsert);
                            }
                        } else if (r instanceof UpdateBulkRequest upCheck) {
                            bulkQuery = upCheck.getQuery();
                            bulkUpdate = upCheck.getCmd();
                            bulkCollation = upCheck.getCollation();
                            bulkSort = upCheck.getSort();
                            bulkArrayFilters = upCheck.getArrayFilters();

                            if (encodedForm) {
                                bulkQuery = EncodedForm.ofDocument(bulkJavaTime(bulkQuery));
                                bulkUpdate = EncodedForm.ofDocument(bulkJavaTime(bulkUpdate));
                                bulkCollation = EncodedForm.ofDocument(bulkJavaTime(bulkCollation));
                                bulkSort = EncodedForm.ofDocument(bulkJavaTime(bulkSort));
                                bulkArrayFilters = EncodedForm.ofDocuments(bulkJavaTime(bulkArrayFilters));
                            } else {
                                requireEncodableCommand(bulkQuery, bulkUpdate, bulkCollation, bulkSort, bulkArrayFilters);
                            }
                        } else if (r instanceof DeleteBulkRequest delCheck) {
                            bulkQuery = delCheck.getQuery();
                            bulkCollation = delCheck.getCollation();

                            if (encodedForm) {
                                bulkQuery = EncodedForm.ofDocument(bulkJavaTime(bulkQuery));
                                bulkCollation = EncodedForm.ofDocument(bulkJavaTime(bulkCollation));
                            } else {
                                requireEncodableCommand(bulkQuery, bulkCollation);
                            }
                        }

                        if (r instanceof InsertBulkRequest) {
                            InsertBulkRequest ibr = (InsertBulkRequest) r;
                            // the list holds the write errors of the rejected documents (empty if all were inserted)
                            List<Map<String, Object>> insertErrors = insert(db, collection, toInsert, null);
                            MorphiumDriverException insertRejected = WriteReplyErrors.rejectionOf(db, collection, Doc.of("n", 0, "writeErrors", insertErrors));

                            if (insertRejected != null) {
                                throw insertRejected;
                            }

                            insertCount += ibr.getToInsert().size();
                        } else if (r instanceof UpdateBulkRequest) {
                            UpdateBulkRequest up = (UpdateBulkRequest) r;
                            Map<String, Object> updateResult = update(db, collection, bulkQuery, bulkSort, bulkUpdate,
                                                               up.isMultiple(), up.isUpsert(), bulkCollation, null, bulkArrayFilters);
                            if (updateResult.containsKey("n")) {
                                matchedCount += ((Number) updateResult.get("n")).intValue();
                            }
                            if (updateResult.containsKey("modified") || updateResult.containsKey("nModified")) {
                                Object modified = updateResult.getOrDefault("modified", updateResult.get("nModified"));
                                if (modified != null) {
                                    modifiedCount += ((Number) modified).intValue();
                                }
                            }
                            if (updateResult.containsKey("upsertedIds")) {
                                @SuppressWarnings("unchecked")
                                List<Object> ids = (List<Object>) updateResult.get("upsertedIds");
                                upsertedIds.addAll(ids);
                            }

                            MorphiumDriverException updateRejected = WriteReplyErrors.rejectionOf(db, collection, updateResult);

                            if (updateRejected != null) {
                                throw updateRejected;
                            }
                        } else if (r instanceof DeleteBulkRequest) {
                            Map<String, Object> delResult = delete (db, collection, bulkQuery,
                                                                    null, ((DeleteBulkRequest) r).isMultiple(), bulkCollation, null);
                            if (delResult.containsKey("n")) {
                                delCount += ((Number) delResult.get("n")).intValue();
                            }

                            MorphiumDriverException deleteRejected = WriteReplyErrors.rejectionOf(db, collection, delResult);

                            if (deleteRejected != null) {
                                throw deleteRejected;
                            }
                        } else {
                            throw new RuntimeException("Unknown operation " + r.getClass().getName());
                        }
                        } catch (MorphiumDriverException e) {
                            failures.add(e);
                            if (ordered) {
                                break;
                            }
                        }
                    }
                } catch (MorphiumDriverException e) {
                    log.error("Got exception: ", e);
                    throw e;
                }

                // Build result document
                Doc res = Doc.of(
                                          "num_deleted", delCount,
                                          "num_matched", matchedCount,
                                          "num_inserted", insertCount,
                                          "num_modified", modifiedCount,
                                          "num_upserts", upsertedIds.size());

                if (!upsertedIds.isEmpty()) {
                    res.put("upsertedIds", upsertedIds);
                }

                raiseRejected(db, collection, ordered, requests.size(), res, failures);
                return res;
            }

            @Override
            public UpdateBulkRequest addUpdateBulkRequest() {
                UpdateBulkRequest up = new UpdateBulkRequest();
                requests.add(up);
                return up;
            }

            public InsertBulkRequest addInsertBulkRequest(List<Map<String, Object>> toInsert) {
                InsertBulkRequest in = new InsertBulkRequest(toInsert);
                requests.add(in);
                return in;
            }

            @Override
            public DeleteBulkRequest addDeleteBulkRequest() {
                DeleteBulkRequest del = new DeleteBulkRequest();
                requests.add(del);
                return del;
            }
        };
    }

    @Override
    public void incrementDriverStat(DriverStatsKey key) {
        stats.get(key).incrementAndGet();
    }

    @Override
    public Map<DriverStatsKey, Double> getDriverStats() {
        Map<DriverStatsKey, Double> ret = new HashMap<>();

        for (var e : stats.entrySet()) {
            ret.put(e.getKey(), e.getValue().doubleValue());
        }

        // Unfetched replies: callers discarding their command id leak their reply into this map (see PoppyDB secondary leak).
        ret.put(DriverStatsKey.REPLY_IN_MEM, (double) commandResultsById.size());
        return ret;
    }

    /** one index of a createIndexes command: the key and its options, the name among them */
    public record IndexRequest(Map<String, Object> key, Map<String, Object> options) {
    }

    public void createIndex(String db, String collection, Map<String, Object> indexDef, Map<String, Object> options)
    throws MorphiumDriverException {
        createIndexes(db, collection, List.of(new IndexRequest(indexDef, options)));
    }

    /**
     * Creates the indexes of one command. As on mongod they are all refused if one is: a unique index that the documents of the collection violate raises 11000
     * before anything is registered (#616).
     */
    public void createIndexes(String db, String collection, List<IndexRequest> requests) throws MorphiumDriverException {
        // an index that was accepted once (dump, replication) is not looked at again
        if (!asReceived.get()) {
            List<IndexRequest> checked = new ArrayList<>(requests.size());

            for (IndexRequest request : requests) {
                checked.add(new IndexRequest(request.key(), IndexRules.check(request.key(), request.options(), false)));
            }

            requests = checked;
        }

        requests = checkIndexCollations(db, collection, requests);

        for (IndexRequest request : requests) {
            if (request.options() != null && request.options().get("partialFilterExpression") != null) {
                QueryHelper.rejectWhereInContext(request.options().get("partialFilterExpression"));

                // an index of a dump or of the primary is built as it is, also with a filter that is refused today
                if (!asReceived.get() && request.options().get("partialFilterExpression") instanceof Map<?, ?> partial) {
                    FilterSyntax.check(partial);
                }
            }

            checkIndexPaths(request.key(), request.options());

            if (isCompoundTtl(request.key(), request.options())) {
                if (!asReceived.get()) {
                    MorphiumDriverException ex = new MorphiumDriverException(
                        "TTL indexes are single-field indexes, compound indexes do not support TTL. Index spec: { key: "
                        + request.key().keySet() + ", name: " + request.options().get("name") + " }");
                    ex.setMongoCode(67);
                    ex.setMongoReason("CannotCreateIndex");
                    throw ex;
                }

                log.warn("Index {} on {}.{} is a compound index with expireAfterSeconds: it is created, but no documents expire by it",
                         request.options().get("name"), db, collection);
            }
        }

        if (isTransactionInProgress()) {
            if (!asReceived.get()) {
                List<Map<String, Object>> known = new ArrayList<>(indexesForRead(db, collection));

                for (InMemTransactionContext.PendingIndex pending : currentTransaction.get().pendingIndexes()) {
                    if (pending.db().equals(db) && pending.collection().equals(collection)) {
                        known.add(describeIndex(pending.keys(), pending.options()));
                    }
                }

                checkIndexConflicts(known, requests);
            }

            for (IndexRequest request : requests) {
                createIndexInTransaction(db, collection, request.key(), request.options());
            }

            return;
        }

        List<Map<String, Object>> indexes = new ArrayList<>(requests.size());

        for (IndexRequest request : requests) {
            indexes.add(describeIndex(request.key(), request.options()));
        }

        // registration and event under the lock, so that creating and dropping an index reach a secondary in their order (#607). Not for _id:
        // getCollection() creates it for a new collection, with whatever lock its caller holds, and it has no event
        java.util.concurrent.locks.Lock ddlLock = requests.stream().allMatch(r -> isIdKey(r.key())) ? null
                : getCollectionLock(db, collection).writeLock();

        if (ddlLock != null) {
            ddlLock.lock();
        }

        try {
            if (!asReceived.get()) {
                checkIndexConflicts(new ArrayList<>(indexesForRead(db, collection)), requests);
            }

            checkUniqueIndexes(db, collection, requests, indexes);

            for (int i = 0; i < requests.size(); i++) {
                registerIndex(db, collection, requests.get(i).key(), requests.get(i).options(), indexes.get(i));
            }
        } finally {
            if (ddlLock != null) {
                ddlLock.unlock();
            }
        }
    }

    private static boolean isIdKey(Map<String, Object> key) {
        return key.size() == 1 && key.containsKey("_id");
    }

    /** the stored form of an index; puts the generated name into the options if they have none */
    @SuppressWarnings("unchecked")
    private Map<String, Object> describeIndex(Map<String, Object> indexDef, Map<String, Object> options) {
        // the order of the fields of a compound index is part of it
        Map<String, Object> index = new LinkedHashMap<>(indexDef);
        index.put("$options", options);

        if (!options.containsKey("name")) {
            StringBuilder name = new StringBuilder();

            for (String k : index.keySet()) {
                if (k.equals("$options")) {
                    continue;
                }

                name.append(k + "_" + index.get(k).toString());
                name.append("_");
            }

            name.setLength(name.length() - 1);
            ((Map) index.get("$options")).put("name", name.toString());
        }

        return index;
    }

    /**
     * The stored index that creating this one would change nothing about: on the same key with the same signature, see {@link IndexRules}. One with the same key
     * and name also, which only a dump or the primary can bring with another signature.
     */
    private static Map<String, Object> findSameIndex(List<Map<String, Object>> indexes, Map<String, Object> indexDef, Map<String, Object> options) {
        for (var i : indexes) {
            if (sameIndexKeys(i, indexDef) && (isIdKey(indexDef) || IndexRules.sameSignature(optionsOf(i), options)
                                               || options != null && Objects.equals(options.get("name"), indexName(i)))) {
                return i;
            }
        }

        return null;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> optionsOf(Map<String, Object> stored) {
        return (Map<String, Object>) stored.get("$options");
    }

    /**
     * Refuses as MongoDB does what clashes with an existing index or with an earlier one of the same command, then a value of expireAfterSeconds.
     *
     * @param known the indexes of the collection; the new ones are added to it
     */
    private void checkIndexConflicts(List<Map<String, Object>> known, List<IndexRequest> requests) throws MorphiumDriverException {
        int existing = known.size();

        for (IndexRequest request : requests) {
            if (!isIdKey(request.key())) {
                checkIndexConflict(known, existing, request.key(), describeIndex(request.key(), request.options()));
            }
        }

        for (IndexRequest request : requests) {
            IndexRules.checkTtl(request.options());
        }
    }

    private static void checkIndexConflict(List<Map<String, Object>> known, int existing, Map<String, Object> key, Map<String, Object> index)
    throws MorphiumDriverException {
        Map<String, Object> options = optionsOf(index);
        String name = indexName(index);

        for (int i = 0; i < known.size(); i++) {
            Map<String, Object> other = known.get(i);

            if (!isIdKey(keysOf(other)) && name.equals(indexName(other))) {
                if (!sameIndexKeys(other, key) || !IndexRules.sameSignature(optionsOf(other), options)) {
                    throw IndexRules.sameNameOtherIndex(name);
                }

                if (!IndexRules.sameOptions(key, optionsOf(other), options)) {
                    throw IndexRules.sameNameOtherOptions(name);
                }

                if (i >= existing) {
                    throw IndexRules.twiceInOneCommand(name);
                }

                return;
            }
        }

        for (Map<String, Object> other : known) {
            if (sameIndexKeys(other, key) && IndexRules.sameSignature(optionsOf(other), options)) {
                throw IndexRules.otherName(indexName(other), name, !IndexRules.sameOptions(key, optionsOf(other), options));
            }
        }

        known.add(index);
    }

    private static Map<String, Object> keysOf(Map<String, Object> stored) {
        Map<String, Object> keys = new LinkedHashMap<>(stored);
        keys.remove("$options");
        return keys;
    }

    /**
     * Refuses the indexes of a createIndexes command that MongoDB refuses for what they say themselves. Nothing of a dump or of the primary is refused.
     */
    public void checkIndexSpecifications(List<Map<String, Object>> specifications) throws MorphiumDriverException {
        if (asReceived.get()) {
            return;
        }

        if (specifications == null || specifications.isEmpty()) {
            throw IndexRules.error(2, "BadValue", "Must specify at least one index to create");
        }

        for (Map<String, Object> specification : specifications) {
            IndexRules.check(specification.get("key"), specification, true);
        }
    }

    /** the same fields with the same values in the same order: {a: 1, b: 1} and {b: 1, a: 1} are two indexes, {a: 1} and {a: 1.0} are one, as on mongod */
    private static boolean sameIndexKeys(Map<String, Object> first, Map<String, Object> second) {
        return keyEntries(first).equals(keyEntries(second));
    }

    private static List<Map.Entry<String, Object>> keyEntries(Map<String, Object> index) {
        return index.entrySet().stream().filter(e -> !e.getKey().equals("$options"))
               .map(e -> Map.entry(e.getKey(), e.getValue() instanceof Number n ? (Object) n.doubleValue() : e.getValue())).toList();
    }

    /**
     * Builds every new unique index over the documents in a store of its own, which is thrown away. Reads with existingCollection/indexesForRead: a refused
     * command must not leave a collection behind.
     */
    private void checkUniqueIndexes(String db, String collection, List<IndexRequest> requests, List<Map<String, Object>> indexes)
    throws MorphiumDriverException {
        List<Map<String, Object>> docs = existingCollection(db, collection);

        if (docs == null || docs.isEmpty()) {
            return;
        }

        List<Map<String, Object>> known = new ArrayList<>(indexesForRead(db, collection));

        for (int i = 0; i < requests.size(); i++) {
            Map<String, Object> key = requests.get(i).key();

            if (findSameIndex(known, key, requests.get(i).options()) != null) {
                continue;
            }

            if (!isIdKey(key)) {
                checkDocuments(key, requests.get(i).options(), docs);
            }

            known.add(indexes.get(i));
        }
    }

    private static void checkDocuments(Map<String, Object> key, Map<String, Object> options, List<Map<String, Object>> docs) {
        Map<String, Object> descriptor = new LinkedHashMap<>(key);
        descriptor.put("$options", options);
        IndexDefinition definition = IndexDefinition.fromIndexMap(descriptor);

        if (definition.unique()) {
            new CollectionIndexStore().addIndex(definition, docs);
        }
    }

    private void registerIndex(String db, String collection, Map<String, Object> indexDef, Map<String, Object> options,
                               Map<String, Object> index) throws MorphiumDriverException {
        List<Map<String, Object>> indexes = getIndexes(db, collection);
        Map<String, Object> stored = findSameIndex(indexes, indexDef, options);

        if (stored != null) {
            keepExistingIndex(db, collection, stored, options);
            return;
        }

        indexes.add(index);

        // Track TTL index for efficient expiration checking
        TtlIndexInfo ttlInfo = ttlInfoOf(indexDef, options);

        if (ttlInfo != null) {
            refreshTtlRegistration(db, collection);
        }

        // The legacy indexDataByDBCollection bucket structure (and updateIndexData/
        // getIndexDataForCollection/iterateBucketId, which only ever maintained or read it) used to
        // be rebuilt here. Removed in Phase B1 Task 7: nothing read it anymore after Task 3's
        // read-path switch to CollectionIndexStore (CollStatsCommand's cosmetic sizeOf() reporting
        // was the last reader, migrated off it in Task 4).
        // getCollection() is still called - not for its (unused) return value, but for its side
        // effect of materializing the collection's (possibly still-empty) document list, matching
        // MongoDB's "creating an index also creates the collection" behavior.
        getCollection(db, collection);
        // A structural index change invalidates the persistent index store outright (rather than
        // trying to patch it in place) - see getIndexStore's Javadoc. The next read/write rebuilds
        // it from the now-current index definitions and the collection's current documents.
        invalidateIndexStore(db, collection);

        if (ttlInfo != null) {
            bootstrapTtlUnderLock(db, collection);
        }

        // A NEW index is a replicated event (#386) - like mongod's oplog entry for an index
        // build. Re-creating an existing index is a no-op there too and emits nothing. The spec is
        // the wire shape a createIndexes command carries: key plus every option (name, unique,
        // expireAfterSeconds, partialFilterExpression, ...), so a secondary applying the event
        // builds the identical index.
        Map<String, Object> spec = new LinkedHashMap<>();
        spec.put("key", new LinkedHashMap<>(indexDef));
        for (var e : options.entrySet()) {
            if (!"key".equals(e.getKey())) {
                spec.put(e.getKey(), e.getValue());
            }
        }
        notifyIndexDdl(db, collection, "createIndexes", List.of(spec));
    }

    /** An index with these keys exists: the request changes nothing about it (#656). */
    @SuppressWarnings("unchecked")
    private void keepExistingIndex(String db, String collection, Map<String, Object> stored, Map<String, Object> options)
    throws MorphiumDriverException {
        // creating an index also creates the collection, as on mongod
        getCollection(db, collection);
        Map<String, Object> storedOptions = (Map<String, Object>) stored.get("$options");
        Map<String, Object> keys = new LinkedHashMap<>(stored);
        keys.remove("$options");

        // mongod ignores the options of the _id index
        if (!isIdKey(keys) && !IndexRules.sameOptions(keys, storedOptions, options)) {
            log.warn("Index {} on {}.{} exists already with other options - the request changes nothing, drop the index first",
                     storedOptions == null ? null : storedOptions.get("name"), db, collection);
        }
    }

    /**
     * Sets the TTL registration of a collection to what its stored index definitions say (#666) and discards its expiry queue.
     * Called after every change of the definitions, under the lock the change is made under.
     */
    @SuppressWarnings("unchecked")
    private void refreshTtlRegistration(String db, String collection) {
        List<TtlIndexInfo> ttlInfos = new ArrayList<>();
        List<Map<String, Object>> indexes = existingIndexes(db, collection);

        if (indexes != null) {
            for (Map<String, Object> index : indexes) {
                Map<String, Object> keys = new LinkedHashMap<>(index);
                TtlIndexInfo ttlInfo = ttlInfoOf(keys, (Map<String, Object>) keys.remove("$options"));

                if (ttlInfo != null) {
                    ttlInfos.add(ttlInfo);
                }
            }
        }

        InMemTransactionContext.Namespace ns = new InMemTransactionContext.Namespace(db, collection);

        if (ttlInfos.isEmpty()) {
            collectionsWithTtlIndex.remove(ns);
        } else {
            collectionsWithTtlIndex.put(ns, List.copyOf(ttlInfos));
        }

        invalidateTtlQueue(db, collection);
    }

    /** a TTL index is a single-field index, as on mongod */
    private static boolean isCompoundTtl(Map<String, Object> key, Map<String, Object> options) {
        return options != null && options.containsKey("expireAfterSeconds")
               && key.keySet().stream().filter(k -> !k.equals("$options")).count() > 1;
    }

    /** what the TTL sweep needs to know about an index, null if it is none */
    @SuppressWarnings("unchecked")
    private static TtlIndexInfo ttlInfoOf(Map<String, Object> indexDef, Map<String, Object> options) {
        if (options == null || !options.containsKey("expireAfterSeconds") || isCompoundTtl(indexDef, options)) {
            return null;
        }
        for (String k : indexDef.keySet()) {
            if (!k.equals("$options")) {
                Object expireVal = options.get("expireAfterSeconds");
                int expireSeconds = (expireVal instanceof Number) ? ((Number) expireVal).intValue() : 0;
                Map<String, Object> ttlPartialFilter =
                        (options.get("partialFilterExpression") instanceof Map
                                && !((Map<String, Object>) options.get("partialFilterExpression")).isEmpty())
                        ? (Map<String, Object>) options.get("partialFilterExpression") : null;
                return new TtlIndexInfo(k, expireSeconds, ttlPartialFilter);
            }
        }

        return null;
    }

    /**
     * Seeds the expiry queue, see ttlBootstrapQueue. Under the collection's write lock so no concurrent
     * insert/update (ttlEnqueue, same lock discipline) races the seed.
     */
    private void bootstrapTtlUnderLock(String db, String collection) throws MorphiumDriverException {
        java.util.concurrent.locks.ReadWriteLock ttlBootstrapLock = getCollectionLock(db, collection);
        ttlBootstrapLock.writeLock().lock();
        try {
            ttlBootstrapQueue(db, collection);
        } finally {
            ttlBootstrapLock.writeLock().unlock();
        }
    }

    /**
     * As mongod: an index that exists is a no-op, a new one is only possible on a collection without documents. It is built at the commit, the transaction
     * itself does not see it yet.
     */
    private void createIndexInTransaction(String db, String collection, Map<String, Object> indexDef, Map<String, Object> options)
    throws MorphiumDriverException {
        if (findSameIndex(indexesForRead(db, collection), indexDef, options) != null) {
            return;
        }

        List<Map<String, Object>> docs = existingCollection(db, collection);

        if (docs != null && !docs.isEmpty()) {
            throw notInTransaction("createIndexes on an existing collection with documents");
        }

        InMemTransactionContext ctx = currentTransaction.get();
        getDB(db).putIfAbsent(collection, new ArrayList<>());
        ctx.createdCollections().add(new InMemTransactionContext.Namespace(db, collection));
        ctx.pendingIndexes().add(new InMemTransactionContext.PendingIndex(db, collection, new LinkedHashMap<>(indexDef),
                                 options == null ? new HashMap<>() : new HashMap<>(options)));
    }

    public List<Map<String, Object>> mapReduce(String db, String collection, String mapping, String reducing)
    throws MorphiumDriverException {
        return mapReduceInternal(db, collection, mapping, reducing, null, null, null, null, 0);
    }

    public List<Map<String, Object>> mapReduce(String db, String collection, String mapping, String reducing,
            Map<String, Object> query) throws MorphiumDriverException {
        return mapReduceInternal(db, collection, mapping, reducing, query, null, null, null, 0);
    }

    public List<Map<String, Object>> mapReduce(String db, String collection, String mapping, String reducing,
            Map<String, Object> query, Map<String, Object> sorting, Collation collation)
    throws MorphiumDriverException {
        return mapReduceInternal(db, collection, mapping, reducing, query, sorting,
                collation == null ? null : collation.toQueryObject(), null, 0);
    }

    /**
     * Internal MapReduce implementation using JavaScript engine
     *
     * @param db               Database name
     * @param collection       Collection name
     * @param mapFunction      JavaScript map function as string
     * @param reduceFunction   JavaScript reduce function as string
     * @param query            Optional query to filter documents
     * @param sort             Optional sort specification
     * @param collation        Optional collation
     * @param finalizeFunction Optional finalize function
     * @return List of result documents
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> mapReduceInternal(String db, String collection, String mapFunction,
            String reduceFunction,
            Object query, Object sort, Map<String, Object> collation, String finalizeFunction, int limit) throws MorphiumDriverException {
        try (JsCommandScope __js = JsCommandScope.open(0, serverSideJavascriptEnabled, javascriptTimeoutMs, serverSideJavascriptMaxEmitBytes)) {
            Map<String, Object> queryMap = query instanceof Map ? (Map<String, Object>) query : null;
            Map<String, Object> sortMap = sort instanceof Map ? (Map<String, Object>) sort : null;
            List<Map<String, Object>> documents = find(db, collection, queryMap, sortMap, null, collation, 0, limit, false);
            return __js.mapReduce(mapFunction, reduceFunction, finalizeFunction, documents);
        }
    }

    /**
     * Applies what the transaction changed, document by document, and announces it: completely or not at all. Writes of others to other documents
     * survive. If somebody else wrote a document that the transaction wrote, or took a unique key it needs, nothing is applied and this fails with 112
     * (WriteConflict) and the label TransientTransactionError. The transaction of this thread is over afterwards, however this ends.
     */
    @Override
    public void commitTransaction() {
        commitTransaction(null);
    }

    /**
     * {@link #commitTransaction()} for a server.
     *
     * @param precondition runs under the commit lock before anything is checked or applied, or null; if it throws, nothing is applied (PoppyDB: "still
     *                     primary")
     */
    public CommitResult commitTransaction(Runnable precondition) {
        InMemTransactionContext ctx = currentTransaction.get();

        if (ctx == null) {
            throw new IllegalArgumentException("No transaction in progress");
        }

        // from here on every helper works on the live data
        currentTransaction.remove();
        CommitScope scope = new CommitScope(ctx.id(), commitNumber.incrementAndGet());

        try {
            commitLock.writeLock().lock();

            try {
                if (precondition != null) {
                    precondition.run();
                }

                applyUnderCollectionLocks(ctx, scope);
            } finally {
                commitLock.writeLock().unlock();
            }
        } finally {
            invalidateTransactionIndexStores(ctx);
        }

        long last = scope.events.isEmpty() ? 0 : scope.events.get(scope.events.size() - 1).token;
        return new CommitResult(last, scope.events.size(), ctx.id());
    }

    /** the state of one document before and after a transaction, null where it does not exist */
    private static final class DocumentChange {
        final Map<String, Object> base;
        Map<String, Object> result;
        /** the stored document, looked up under the lock */
        Map<String, Object> live;

        DocumentChange(Map<String, Object> base) {
            this.base = base;
        }
    }

    private MorphiumDriverException writeConflict(String detail) {
        MorphiumDriverException ex = new MorphiumDriverException("WriteConflict: " + detail + ". Please retry your operation or multi-document transaction.");
        ex.setMongoCode(112);
        ex.setMongoReason("WriteConflict");
        ex.setErrorLabels(List.of("TransientTransactionError"));
        return ex;
    }

    private void applyUnderCollectionLocks(InMemTransactionContext ctx, CommitScope scope) throws MorphiumDriverException {
        // sorted by "db.collection", the order in which renameCollection takes its two locks
        java.util.SortedMap<String, InMemTransactionContext.Namespace> namespaces = new java.util.TreeMap<>();
        Map<String, Map<IndexKey, DocumentChange>> changes = new HashMap<>();

        for (InMemTransactionContext.Change change : ctx.log()) {
            String ns = change.db() + "." + change.collection();
            namespaces.put(ns, new InMemTransactionContext.Namespace(change.db(), change.collection()));
            changes.computeIfAbsent(ns, k -> new LinkedHashMap<>())
            .computeIfAbsent(IndexKey.of(Collections.singletonList(change.id())), k -> new DocumentChange(change.before())).result = change.after();
        }

        for (InMemTransactionContext.Namespace created : ctx.createdCollections()) {
            namespaces.put(created.db() + "." + created.collection(), created);
        }

        List<java.util.concurrent.locks.Lock> locked = new ArrayList<>();

        try {
            for (InMemTransactionContext.Namespace ns : namespaces.values()) {
                java.util.concurrent.locks.Lock lock = getCollectionLock(ns.db(), ns.collection()).writeLock();
                lock.lock();
                locked.add(lock);
            }

            // first check everything ...
            for (var e : namespaces.entrySet()) {
                checkConflicts(ctx, e.getKey(), e.getValue(), changes.getOrDefault(e.getKey(), Map.of()));
            }

            // ... then apply it: the indexes first, which can still refuse, then the documents, which cannot
            updateIndexes(namespaces, changes);

            for (var e : changes.entrySet()) {
                InMemTransactionContext.Namespace ns = namespaces.get(e.getKey());
                applyDocuments(ns.db(), ns.collection(), e.getValue());
            }

            committing.set(scope);
            boolean published = false;

            try {
                for (InMemTransactionContext.Namespace created : ctx.createdCollections()) {
                    getCollection(created.db(), created.collection());
                }

                for (InMemTransactionContext.PendingIndex index : ctx.pendingIndexes()) {
                    createIndex(index.db(), index.collection(), index.keys(), index.options());
                }

                // built (sequence and history) under the locks: a later writer of the same document gets a later sequence
                for (InMemTransactionContext.Change change : ctx.log()) {
                    boolean delete = "delete".equals(change.op());
                    notifyWatchers(change.db(), change.collection(), change.op(), delete ? change.before() : change.after(), change.updatedFields(),
                                   change.removedFields(), change.before(), false, change.truncatedArrays());
                }

                publishCommit(scope);
                published = true;
            } finally {
                committing.remove();

                if (!published) {
                    // applied but not announced: no stream may continue past it
                    InMemTransactionContext.Namespace ns = namespaces.values().iterator().next();
                    eventLost(ns.db(), ns.collection(), "commit", new IllegalStateException("the events of a commit could not be published"));
                }
            }
        } finally {
            for (int i = locked.size() - 1; i >= 0; i--) {
                locked.get(i).unlock();
            }
        }
    }

    /**
     * Applies a commit of another node, given as its change events (#599): all documents under the write locks of their collections,
     * taken in the order of {@link #commitTransaction}, without copying the data set, conflict checks or memory watermark. A reader of a
     * collection sees all of the commit or nothing of it, and it is announced as one commit again. Only the events of documents
     * (insert, update, replace, delete) count; index DDL has to be applied before.
     *
     * @throws MorphiumDriverException a unique index refuses the result (this node differs from the one that committed); nothing is
     *                                 applied
     */
    @SuppressWarnings("unchecked")
    public void applyReplicatedCommit(List<Map<String, Object>> events) throws MorphiumDriverException {
        java.util.SortedMap<String, InMemTransactionContext.Namespace> namespaces = new java.util.TreeMap<>();
        Map<String, Map<IndexKey, DocumentChange>> changes = new HashMap<>();
        List<Map.Entry<String, IndexKey>> keys = new ArrayList<>(events.size());
        List<Map<String, Object>> applied = new ArrayList<>(events.size());

        for (Map<String, Object> event : events) {
            Object op = event.get("operationType");
            boolean delete = "delete".equals(op);

            if (!delete && !"insert".equals(op) && !"update".equals(op) && !"replace".equals(op)) {
                continue;
            }

            Map<String, Object> ns = (Map<String, Object>) event.get("ns");
            Map<String, Object> documentKey = (Map<String, Object>) event.get("documentKey");
            Map<String, Object> document = (Map<String, Object>) event.get("fullDocument");

            if (documentKey == null || (!delete && document == null)) {
                continue;
            }

            String db = (String) ns.get("db");
            String collection = (String) ns.get("coll");
            String name = db + "." + collection;
            IndexKey key = IndexKey.of(Collections.singletonList(documentKey.get("_id")));
            namespaces.put(name, new InMemTransactionContext.Namespace(db, collection));
            changes.computeIfAbsent(name, k -> new LinkedHashMap<>())
            .computeIfAbsent(key, k -> new DocumentChange(null)).result = delete ? null : document;
            keys.add(Map.entry(name, key));
            applied.add(event);
        }

        if (applied.isEmpty()) {
            return;
        }

        Map<?, ?> session = applied.get(0).get("lsid") instanceof Map<?, ?> m ? m : Map.of();
        CommitScope scope = new CommitScope(session.get("id") instanceof MorphiumId id ? id : new MorphiumId(),
                                            commitNumber.incrementAndGet());
        commitLock.writeLock().lock();

        try {
            List<java.util.concurrent.locks.Lock> locked = new ArrayList<>();

            try {
                for (InMemTransactionContext.Namespace ns : namespaces.values()) {
                    java.util.concurrent.locks.Lock lock = getCollectionLock(ns.db(), ns.collection()).writeLock();
                    lock.lock();
                    locked.add(lock);
                }

                // the documents as they are now, for the events
                Map<String, Map<IndexKey, Map<String, Object>>> before = new HashMap<>();

                for (var e : changes.entrySet()) {
                    InMemTransactionContext.Namespace ns = namespaces.get(e.getKey());
                    CollectionIndexStore store = existingCollection(ns.db(), ns.collection()) == null ? null
                                                 : getIndexStore(ns.db(), ns.collection());

                    for (var c : e.getValue().entrySet()) {
                        List<Map<String, Object>> found = store == null ? List.of()
                                                          : store.equalityLookup(CollectionIndexStore.ID_INDEX_NAME, c.getKey());
                        c.getValue().live = found.isEmpty() ? null : found.get(0);
                        before.computeIfAbsent(e.getKey(), k -> new HashMap<>()).put(c.getKey(), c.getValue().live);
                    }
                }

                updateIndexes(namespaces, changes);

                for (var e : changes.entrySet()) {
                    InMemTransactionContext.Namespace ns = namespaces.get(e.getKey());
                    applyDocuments(ns.db(), ns.collection(), e.getValue());
                }

                committing.set(scope);
                boolean published = false;

                try {
                    for (int i = 0; i < applied.size(); i++) {
                        announceReplicated(applied.get(i), before.get(keys.get(i).getKey()), keys.get(i).getValue());
                    }

                    publishCommit(scope);
                    published = true;
                } finally {
                    committing.remove();

                    if (!published) {
                        InMemTransactionContext.Namespace ns = namespaces.values().iterator().next();
                        eventLost(ns.db(), ns.collection(), "commit", new IllegalStateException("the events of a commit could not be published"));
                    }
                }
            } finally {
                for (int i = locked.size() - 1; i >= 0; i--) {
                    locked.get(i).unlock();
                }
            }
        } finally {
            commitLock.writeLock().unlock();
        }
    }

    /** one event of a replicated commit; {@code current} follows the documents through the commit */
    @SuppressWarnings("unchecked")
    private void announceReplicated(Map<String, Object> event, Map<IndexKey, Map<String, Object>> current, IndexKey key) {
        Map<String, Object> ns = (Map<String, Object>) event.get("ns");
        String op = (String) event.get("operationType");
        Map<String, Object> before = current.get(key);
        Map<String, Object> after = "delete".equals(op) ? null : (Map<String, Object>) event.get("fullDocument");
        current.put(key, after);

        if (after == null) {
            if (before != null) {
                notifyWatchers((String) ns.get("db"), (String) ns.get("coll"), op, before, null, null, before);
            }

            return;
        }

        // applied twice (initial sync, resume): what happened here is what the stream says
        String local = before == null ? "insert" : "insert".equals(op) ? "replace" : op;
        Map<String, Object> description = "update".equals(local) && event.get("updateDescription") instanceof Map<?, ?> m
                ? (Map<String, Object>) m : Map.of();
        notifyWatchers((String) ns.get("db"), (String) ns.get("coll"), local, after,
                       (Map<String, Object>) description.get("updatedFields"), (List<String>) description.get("removedFields"), before);
    }

    /** every written document is still as the transaction found it; changes nothing */
    private void checkConflicts(InMemTransactionContext ctx, String name, InMemTransactionContext.Namespace ns, Map<IndexKey, DocumentChange> changes)
    throws MorphiumDriverException {
        boolean exists = existingCollection(ns.db(), ns.collection()) != null;

        if (!exists && ctx.collectionsAtStart().contains(name)) {
            throw writeConflict("collection " + name + " was dropped");
        }

        CollectionIndexStore store = exists ? getIndexStore(ns.db(), ns.collection()) : null;

        for (var e : changes.entrySet()) {
            DocumentChange change = e.getValue();
            List<Map<String, Object>> found = store == null ? List.of() : store.equalityLookup(CollectionIndexStore.ID_INDEX_NAME, e.getKey());
            change.live = found.isEmpty() ? null : found.get(0);

            if (change.base == null ? change.live != null : change.live == null || !QueryHelper.contentEquals(change.live, change.base)) {
                Object id = (change.base != null ? change.base : change.live).get("_id");
                throw writeConflict("document " + id + " in " + name + " was written by someone else");
            }

            if (change.base == null && change.result != null && isCapped(ns.db(), ns.collection())) {
                throw writeConflict("collection " + name + " is capped now");
            }
        }

        List<Map<String, Object>> known = new ArrayList<>(indexesForRead(ns.db(), ns.collection()));

        for (InMemTransactionContext.PendingIndex index : ctx.pendingIndexes()) {
            if (!name.equals(index.db() + "." + index.collection()) || isIdKey(index.keys())) {
                continue;
            }

            int size = known.size();

            try {
                checkIndexConflict(known, size, index.keys(), describeIndex(index.keys(), index.options()));
            } catch (MorphiumDriverException e) {
                throw writeConflict("an index of " + name + " was created by someone else: " + e.getMessage());
            }

            if (known.size() == size) {
                // the index is there by now, or an earlier one of this commit brings it: a no-op
                continue;
            }

            List<Map<String, Object>> docs = existingCollection(ns.db(), ns.collection());

            if (docs != null && !docs.isEmpty()) {
                throw writeConflict("collection " + name + " has documents now, the index cannot be created");
            }

            // 11000 as it is: retrying the transaction cannot succeed, so no TransientTransactionError
            checkDocuments(index.keys(), index.options(), changes.values().stream().map(c -> c.result).filter(Objects::nonNull).toList());
        }
    }

    /**
     * Takes all old states out of the unique indexes before any new one goes in, so a key can move from one document to another. A key somebody else holds
     * throws; the stores are then dropped and rebuilt from the documents, which have not been touched.
     */
    private void updateIndexes(java.util.SortedMap<String, InMemTransactionContext.Namespace> namespaces,
                               Map<String, Map<IndexKey, DocumentChange>> changes) throws MorphiumDriverException {
        boolean done = false;

        try {
            for (var e : changes.entrySet()) {
                InMemTransactionContext.Namespace ns = namespaces.get(e.getKey());

                // a collection that does not exist yet has no unique index but _id, which the conflict check covered
                if (existingCollection(ns.db(), ns.collection()) == null) {
                    continue;
                }

                CollectionIndexStore store = getIndexStore(ns.db(), ns.collection());

                for (DocumentChange change : e.getValue().values()) {
                    if (change.live != null) {
                        store.onRemove(change.live);
                    }
                }

                for (DocumentChange change : e.getValue().values()) {
                    if (change.result != null) {
                        // the stored document is a copy of its own: the log's one goes into the event
                        change.result = copyOrdered(change.result);
                        store.onInsert(change.result);
                    }
                }
            }

            done = true;
        } catch (MorphiumDriverException e) {
            throw writeConflict(e.getMessage());
        } finally {
            if (!done) {
                namespaces.values().forEach(ns -> invalidateIndexStore(ns.db(), ns.collection()));
            }
        }
    }

    private void applyDocuments(String db, String collection, Map<IndexKey, DocumentChange> changes) throws MorphiumDriverException {
        boolean created = existingCollection(db, collection) == null;

        if (created && changes.values().stream().allMatch(c -> c.result == null)) {
            return;
        }

        List<Map<String, Object>> docs = getCollection(db, collection);
        IdentityHashMap<Map<String, Object>, Map<String, Object>> replaced = new IdentityHashMap<>();
        List<Map<String, Object>> added = new ArrayList<>();

        for (DocumentChange change : changes.values()) {
            if (change.live != null) {
                replaced.put(change.live, change.result);
            } else if (change.result != null) {
                // for a new collection updateIndexes did nothing: the document is copied here
                added.add(created ? copyOrdered(change.result) : change.result);
            }
        }

        if (!replaced.isEmpty()) {
            List<Map<String, Object>> next = new ArrayList<>(docs.size() + added.size());

            for (Map<String, Object> doc : docs) {
                if (!replaced.containsKey(doc)) {
                    next.add(doc);
                    continue;
                }

                Map<String, Object> now = replaced.get(doc);
                cappedOnRemove(db, collection, doc);

                if (now != null) {
                    next.add(now);
                    cappedOnInsert(db, collection, now);
                }
            }

            docs.clear();
            docs.addAll(next);
        }

        docs.addAll(added);

        if (created) {
            invalidateIndexStore(db, collection);
        }

        // the queued expiry times are those of the old states, the next sweep or write rebuilds the queue
        invalidateTtlQueue(db, collection);
    }

    /**
     * A query or write of a transaction may have built the persistent index store of a collection from the transaction's private copies, which must not
     * outlive it.
     */
    private void invalidateTransactionIndexStores(InMemTransactionContext ctx) {
        for (String key : ctx.getIndexStoreAccessedCollections()) {
            invalidateIndexStoreForKey(key);
        }
    }

    /**
     * Splits a {@code "db/collection"} key (as recorded in
     * {@link InMemTransactionContext#getIndexStoreAccessedCollections}), takes that collection's
     * write lock, and invalidates its persistent {@link CollectionIndexStore} and TTL expiry
     * queue. Shared by {@link #commitTransaction} and {@link #abortTransaction}.
     */
    private void invalidateIndexStoreForKey(String key) {
        int sep = key.indexOf('/');
        String dbName = key.substring(0, sep);
        String collName = key.substring(sep + 1);
        java.util.concurrent.locks.ReadWriteLock lock = getCollectionLock(dbName, collName);
        lock.writeLock().lock();
        try {
            invalidateIndexStore(dbName, collName);
            invalidateTtlQueue(dbName, collName);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Aborts the currently active in-memory transaction, discarding its private data and its log: nothing is applied and nothing is announced. Every
     * collection whose persistent {@link CollectionIndexStore} was actually built (not merely reused) while this transaction was open - not merely the ones
     * it wrote to - must have that store invalidated here, mirroring {@link #commitTransaction}.
     *
     * <p>A store built (lazily, on first {@link #getIndexStore} access) WHILE the transaction was
     * open is built from {@link #getCollection}, which resolves against the transaction's
     * snapshot while one is active (see {@link #getDB}) - i.e. against structurally-cloned
     * document instances ({@link #deepCloneDatabase} deep-copies every document). Those clone
     * instances get registered into the store's unique-index buckets via
     * {@link CollectionIndexStore#addIndex}/{@code onInsert}. This happens for a WRITE (insert,
     * update, delete - all of which call {@link #markCollectionTouched}) but just as easily for a
     * purely READ-ONLY indexed query ({@code getDataFromIndex}), which never touches
     * {@code markCollectionTouched} at all - see
     * {@link InMemTransactionContext#getIndexStoreAccessedCollections} for why that set, not
     * {@link InMemTransactionContext#getTouchedCollections}, is the correct one to invalidate
     * against here.
     *
     * <p>On abort, the snapshot itself is simply dropped - but the *store* is a single object
     * shared across the live database and every transaction (keyed only by "db.collection", see
     * {@link #indexStoreByCollection}), so without an explicit invalidation here it keeps
     * referencing those now-orphaned clone instances. The real live documents that were never
     * part of this aborted transaction (or that a subsequent commit/clear removed) then can never
     * be found by {@link CollectionIndexStore.IndexEntry#remove}, which matches by reference
     * identity - the clone is a different object from the live document, so removal silently
     * no-ops and the bucket keeps "existing" forever. Every later duplicate-key check against
     * that key then fails, even after the real live collection has been cleared to zero
     * documents - see the bug this fixes: a unique-index key rejected a totally fresh insert,
     * because onInsert() found a bucket seeded from a clone that outlived its aborted
     * transaction.
     *
     * <p>This bounds the damage rather than eliminating every related race: it guarantees a
     * clone can no longer outlive the transaction that created it. A narrower, pre-existing race
     * remains out of scope - while a transaction is still OPEN (before commit or abort), a
     * concurrent non-transactional thread that deletes and then re-inserts a live document under
     * the same unique key can still collide with the transaction's clone and see a false
     * duplicate. That race is not introduced by this fix and is not addressed here.
     *
     * <p>A separate, single-threaded variant of the general "identity-based staleness" problem
     * class - a store built BEFORE the transaction even started, rather than one built during
     * it and outliving it - is addressed by {@link #getIndexStore}'s provenance check, not here:
     * such a store holds live document instances that this method's touchedCollections/
     * indexStoreAccessedCollections invalidation never sees, because it was never recorded as
     * accessed by this (or any) transaction in the first place.
     */
    public void abortTransaction() {
        InMemTransactionContext ctx = currentTransaction.get();
        currentTransaction.remove();
        if (ctx != null) {
            invalidateTransactionIndexStores(ctx);
        }
    }

    public void setTransactionContext(MorphiumTransactionContext ctx) {
        if (ctx == null) {
            currentTransaction.remove();
        } else {
            currentTransaction.set((InMemTransactionContext) ctx);
        }
    }

    // creates a zipped json stream containing all data.
    public void writeDump(File f) {
    }

    private static class CursorResultBuffer {
        private final Deque<Map<String, Object>> remaining;
        private final String namespace;
        private final int defaultBatchSize;

        CursorResultBuffer(Deque<Map<String, Object>> remaining, String namespace, int defaultBatchSize) {
            this.remaining = remaining;
            this.namespace = namespace;
            this.defaultBatchSize = defaultBatchSize;
        }
    }

    /**
     * WatchMonitor uses ReentrantLock and Condition instead of synchronized/wait/notify.
     * This allows virtual threads to properly yield their carrier thread when waiting,
     * preventing carrier thread pinning which limits scalability to ~256 concurrent watches.
     */
    private static class WatchMonitor {
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition condition = lock.newCondition();

        void await(long timeoutMs) throws InterruptedException {
            lock.lock();
            try {
                condition.await(timeoutMs, TimeUnit.MILLISECONDS);
            } finally {
                lock.unlock();
            }
        }

        void signalAll() {
            lock.lock();
            try {
                condition.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    private class InMemoryFindCursor extends MorphiumCursor {
        private int internalIndex = 0;
        private int index = 0;
        // Use ReentrantLock instead of synchronized to avoid carrier thread pinning with virtual threads
        private final java.util.concurrent.locks.ReentrantLock cursorLock = new java.util.concurrent.locks.ReentrantLock();

        InMemoryFindCursor(long cursorId, String namespace, List<Map<String, Object>> firstBatch, int batchSize) {
            setCursorId(cursorId);
            setBatchSize(batchSize > 0 ? batchSize : (firstBatch.size() > 0 ? firstBatch.size() : 101));
            setBatch(firstBatch != null ? new ArrayList<>(firstBatch) : new ArrayList<>());
            applyNamespace(namespace);
        }

        private void applyNamespace(String namespace) {
            if (namespace == null || namespace.isEmpty()) {
                setDb("");
                setCollection("");
                return;
            }

            int dotIdx = namespace.indexOf('.');

            if (dotIdx < 0) {
                setDb(namespace);
                setCollection("$cmd");
            } else {
                setDb(namespace.substring(0, dotIdx));
                setCollection(namespace.substring(dotIdx + 1));
            }
        }

        @Override
        public boolean hasNext() {
            cursorLock.lock();
            try {
                if (getBatch() != null && internalIndex < getBatch().size()) {
                    return true;
                }

                if (getCursorId() == 0) {
                    return false;
                }

                loadNextBatch();
                return getBatch() != null && internalIndex < getBatch().size();
            } finally {
                cursorLock.unlock();
            }
        }

        @Override
        public Map<String, Object> next() {
            cursorLock.lock();
            try {
                if (!hasNextInternal()) {
                    return null;
                }

                Map<String, Object> doc = getBatch().get(internalIndex++);
                index++;
                return doc;
            } finally {
                cursorLock.unlock();
            }
        }

        // Internal hasNext without locking (called when lock is already held)
        private boolean hasNextInternal() {
            if (getBatch() != null && internalIndex < getBatch().size()) {
                return true;
            }

            if (getCursorId() == 0) {
                return false;
            }

            loadNextBatch();
            return getBatch() != null && internalIndex < getBatch().size();
        }

        @Override
        public void close() {
            cursorLock.lock();
            try {
                if (getCursorId() != 0) {
                    closeCursor(getCursorId());
                    setCursorId(0);
                }

                setBatch(Collections.emptyList());
                internalIndex = 0;
            } finally {
                cursorLock.unlock();
            }
        }

        @Override
        public int available() {
            cursorLock.lock();
            try {
                if (getBatch() == null) {
                    return 0;
                }
                return Math.max(0, getBatch().size() - internalIndex);
            } finally {
                cursorLock.unlock();
            }
        }

        @Override
        public List<Map<String, Object>> getAll() throws MorphiumDriverException {
            cursorLock.lock();
            try {
                List<Map<String, Object>> res = new ArrayList<>();

                while (hasNextInternal()) {
                    Map<String, Object> doc = getBatch().get(internalIndex++);
                    index++;
                    res.add(doc);
                }

                return res;
            } finally {
                cursorLock.unlock();
            }
        }

        @Override
        public void ahead(int jump) throws MorphiumDriverException {
            if (jump < 0) {
                throw new IllegalArgumentException("jump must be >= 0");
            }

            cursorLock.lock();
            try {
                internalIndex += jump;
                index += jump;

                while (getBatch() != null && internalIndex >= getBatch().size()) {
                    int diff = internalIndex - getBatch().size();

                    if (getCursorId() == 0) {
                        internalIndex = getBatch() != null ? getBatch().size() : 0;
                        break;
                    }

                    loadNextBatch();

                    if (getBatch() == null || getBatch().isEmpty()) {
                        internalIndex = 0;
                        break;
                    }

                    internalIndex = diff;
                }
            } finally {
                cursorLock.unlock();
            }
        }

        @Override
        public void back(int jump) throws MorphiumDriverException {
            if (jump < 0) {
                throw new IllegalArgumentException("jump must be >= 0");
            }

            cursorLock.lock();
            try {
                internalIndex -= jump;
                index -= jump;

                if (internalIndex < 0) {
                    throw new IllegalArgumentException("cannot jump back over batch boundaries!");
                }
            } finally {
                cursorLock.unlock();
            }
        }

        @Override
        public int getCursor() {
            return index;
        }

        @Override
        public MongoConnection getConnection() {
            return new InMemConnectionWrapper(InMemoryDriver.this);
        }

        @Override
        public Iterator<Map<String, Object>> iterator() {
            return this;
        }

        private void loadNextBatch() {
            if (getCursorId() == 0) {
                setBatch(Collections.emptyList());
                internalIndex = 0;
                return;
            }

            List<Map<String, Object>> next = drainNextBatch(getCursorId(), getBatchSize());

            if (next.isEmpty()) {
                setCursorId(0);
                setBatch(Collections.emptyList());
            } else {
                setBatch(new ArrayList<>(next));
            }

            internalIndex = 0;
        }
    }

    private static class InMemoryCursor {
        private int skip;
        private int limit;
        private int batchSize;
        private int dataRead = 0;

        private String db;
        private String collection;
        private Map<String, Object> query;
        private Map<String, Object> sort;
        private Map<String, Object> projection;
        private ReadPreference readPreference;
        private Map<String, Object> findMetaData;
        private Collation collation;

        public String getDb() {
            return db;
        }

        public void setDb(String db) {
            this.db = db;
        }

        public String getCollection() {
            return collection;
        }

        public void setCollection(String collection) {
            this.collection = collection;
        }

        public Map<String, Object> getQuery() {
            return query;
        }

        public void setQuery(Map<String, Object> query) {
            this.query = query;
        }

        public Map<String, Object> getSort() {
            return sort;
        }

        public void setSort(Map<String, Object> sort) {
            this.sort = sort;
        }

        public Map<String, Object> getProjection() {
            return projection;
        }

        public void setProjection(Map<String, Object> projection) {
            this.projection = projection;
        }

        public ReadPreference getReadPreference() {
            return readPreference;
        }

        public void setReadPreference(ReadPreference readPreference) {
            this.readPreference = readPreference;
        }

        public Map<String, Object> getFindMetaData() {
            return findMetaData;
        }

        public void setFindMetaData(Map<String, Object> findMetaData) {
            this.findMetaData = findMetaData;
        }

        public int getDataRead() {
            return dataRead;
        }

        public void setDataRead(int dataRead) {
            this.dataRead = dataRead;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getSkip() {
            return skip;
        }

        @SuppressWarnings("unused")
        public void setSkip(int skip) {
            this.skip = skip;
        }

        public int getLimit() {
            return limit;
        }

        public void setLimit(int limit) {
            this.limit = limit;
        }

        public Collation getCollation() {
            return collation;
        }

        public void setCollation(Collation collation) {
            this.collation = collation;
        }
    }

    /**
     * Wrapper for individual connections to the InMemoryDriver.
     * This separates connection lifecycle from driver lifecycle:
     * - Closing a connection just decrements the connection counter
     * - The driver's scheduler and global database remain active
     * - Only driver.shutdown() actually stops the driver
     */
    private class InMemConnectionWrapper implements MongoConnection {
        private ReadPreference effectiveReadPreference;

        @Override
        public ReadPreference getEffectiveReadPreference() {
            return effectiveReadPreference;
        }

        @Override
        public void setEffectiveReadPreference(ReadPreference readPreference) {
            this.effectiveReadPreference = readPreference;
        }

        private final InMemoryDriver driver;
        private boolean closed = false;

        /** the tailable command of the last send over this connection, null if it was another one */
        private volatile TailReply tailReply;
        /** the tailable cursors opened over this connection */
        private final Set<Long> openedTails = ConcurrentHashMap.newKeySet();

        private void endTailCursors() {
            openedTails.forEach(driver::endTailCursor);
            openedTails.clear();
        }

        InMemConnectionWrapper(InMemoryDriver driver) {
            this.driver = driver;
        }

        @Override
        public void close() {
            if (closed)
                return;
            closed = true;
            endTailCursors();

            int remaining = driver.activeConnections.decrementAndGet();
            // log.debug("Connection closed, remaining connections: {}", remaining);

            // Just decrement counter - don't touch scheduler or database!
            // The scheduler is driver-level and runs for the lifetime of the driver.
            // The database is global/static and shared across all driver instances.
        }

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            if (closed)
                throw new IllegalStateException("Connection closed");
            tailReply = null;
            int id = driver.sendCommand(cmd);
            tailReply = TailReply.of(cmd, id, driver.tailCursors);

            if (tailReply != null && tailReply.findId() != 0 && driver.tailCursors.containsKey((long) id)) {
                openedTails.removeIf(cursor -> !driver.tailCursors.containsKey(cursor));
                openedTails.add((long) id);
            }

            return id;
        }

        @Override
        public int getSourcePort() {
            return driver.getSourcePort();
        }

        // Additional InMemoryDriver-specific methods (not part of MongoConnection
        // interface)
        public void setTransactionContext(MorphiumTransactionContext ctx) {
            driver.setTransactionContext(ctx);
        }

        public MorphiumTransactionContext getTransactionContext() {
            return driver.getTransactionContext();
        }

        // Delegate all other MongoConnection methods to driver

        @Override
        public void setCredentials(String authDb, String userName, String password) {
            driver.setCredentials(authDb, userName, password);
        }

        @Override
        public HelloResult connect(MorphiumDriver drv, String host, int port)
        throws IOException, MorphiumDriverException {
            return driver.connect(drv, host, port);
        }

        @Override
        public MorphiumDriver getDriver() {
            return driver.getDriver();
        }

        @Override
        public boolean isConnected() {
            return driver.isConnected();
        }

        @Override
        public String getConnectedTo() {
            return driver.getConnectedTo();
        }

        @Override
        public String getConnectedToHost() {
            return driver.getConnectedToHost();
        }

        @Override
        public int getConnectedToPort() {
            return driver.getConnectedToPort();
        }

        @Override
        public void closeIteration(MorphiumCursor crs) throws MorphiumDriverException {
            driver.closeIteration(crs);
        }

        @Override
        public Map<String, Object> killCursors(String db, String coll, long... ids) throws MorphiumDriverException {
            return driver.killCursors(db, coll, ids);
        }

        @Override
        public OpMsg readNextMessage(int timeout) throws MorphiumDriverException {
            TailReply reply = tailReply;

            if (reply != null && reply.findId() != 0) {
                tailReply = null;
            }

            return driver.readReply(reply, timeout);
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
            return driver.readSingleAnswer(id);
        }

        @Override
        public void watch(WatchCommand settings) throws MorphiumDriverException {
            driver.watch(settings);
        }

        @Override
        public List<Map<String, Object>> readAnswerFor(int queryId) throws MorphiumDriverException {
            return driver.readAnswerFor(queryId);
        }

        @Override
        public MorphiumCursor getAnswerFor(int queryId, int batchsize) throws MorphiumDriverException {
            return driver.getAnswerFor(queryId, batchsize);
        }

        @Override
        public List<Map<String, Object>> readAnswerFor(MorphiumCursor crs) throws MorphiumDriverException {
            return driver.readAnswerFor(crs);
        }
    }

    public SSLContext getSslContext() {
        return null;
    }

    public void setSslContext(SSLContext sslContext) {
    }

    public boolean isSslInvalidHostNameAllowed() {
        return false;
    }

    public void setSslInvalidHostNameAllowed(boolean sslInvalidHostNameAllowed) {
    }

    @Override
    public String getAuthMechanism() {
        return null; // no-op for in-memory driver
    }

    @Override
    public void setAuthMechanism(String mechanism) {
        // there is no login to choose it for, but a wrong value fails here as with the other drivers (#505)
        de.caluga.morphium.driver.AuthMechanisms.normalize(mechanism);
    }

    @Override
    public int getIdleSleepTime() {
        return 0;
    }

    @Override
    public void setIdleSleepTime(int sl) {
        // TODO Auto-generated method stub
    }

    @Override
    public int getCompression() {
        return 0;
    }

    @Override
    public MorphiumDriver setCompression(int type) {
        log.warn("Cannot set compression on inMemDriver");
        return this;
    }

    /**
     * Helper class to handle emit() calls from JavaScript MapReduce functions
     */
    public static class MapReduceEmitter {
        private final List<Map<String, Object>> results;

        public MapReduceEmitter(List<Map<String, Object>> results) {
            this.results = results;
        }

        public void emit(Object key, Object value) {
            Map<String, Object> result = new HashMap<>();
            result.put("_id", key);
            result.put("value", value);
            results.add(result);
        }
    }

}
