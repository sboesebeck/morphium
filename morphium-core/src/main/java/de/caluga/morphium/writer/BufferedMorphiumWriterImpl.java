package de.caluga.morphium.writer;

import de.caluga.morphium.RecordEntityGuard;
import static de.caluga.morphium.annotations.caching.WriteBuffer.STRATEGY.JUST_WARN;

import de.caluga.morphium.query.StoredForms;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.*;
import de.caluga.morphium.annotations.Capped;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.bulk.DeleteBulkRequest;
import de.caluga.morphium.driver.bulk.InsertBulkRequest;
import de.caluga.morphium.driver.bulk.UpdateBulkRequest;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.UpdateFieldGuards;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.bson.types.ObjectId;

import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * User: Stephan Bösebeck Date: 11.03.13 Time: 11:41
 *
 * <p>
 * Buffered Writer buffers all write requests (store, update, remove...) to mongo for a certain
 * time. After that time the requests are issued en block to mongo. Attention: this is not using
 * BULK-Requests yet!
 */
@SuppressWarnings({"EmptyCatchBlock", "SynchronizeOnNonFinalField", "WeakerAccess", "BusyWait"})
public class BufferedMorphiumWriterImpl implements MorphiumWriter, ShutdownListener {

    private static final Logger logger = LoggerFactory.getLogger(BufferedMorphiumWriterImpl.class);
    // needs to be securely stored
    private final Map < Class<?>, List<WriteBufferEntry>> opLog = new ConcurrentHashMap<>(); // synced
    private final List<UnresolvedWrite> unresolvedWrites = Collections.synchronizedList(new ArrayList<>());
    private final Map < Class<?>, Long> lastRun = new ConcurrentHashMap<>();
    // Entries that were taken out of opLog and are being flushed right now: the bulk is on its way,
    // callbacks are running or the cache clear after the bulk is still pending. Counted in
    // writeBufferCount() so that "count == 0" means "nothing buffered and no flush in progress".
    private final AtomicInteger inFlight = new AtomicInteger();
    // Names of the classes with a @Version field whose writes were handed to the direct writer; one WARN per class.
    private final Set<String> versionedClassesWrittenDirectly = ConcurrentHashMap.newKeySet();
    private Morphium morphium;
    private MorphiumWriter directWriter;
    private Thread housekeeping;
    private volatile boolean running = true;
    // ends the pause of the housekeeping thread; an interrupt would also abort a flush that runs (#685)
    private final CountDownLatch stopped = new CountDownLatch(1);
    private boolean orderedExecution = false;

    public BufferedMorphiumWriterImpl() {
    }

    public void close() {
        running = false;

        // Wait for the housekeeping thread to finish current operations
        // This prevents "Driver is shutting down" errors when the thread
        // tries to flush pending writes after the driver has been closed
        if (housekeeping != null && housekeeping.isAlive()) {
            stopped.countDown(); // wake up if pausing
            try {
                // Wait up to 5 seconds for the thread to finish
                housekeeping.join(5000);
                if (housekeeping.isAlive()) {
                    logger.warn("Housekeeping thread did not stop in time, proceeding with shutdown");
                    housekeeping.interrupt();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @SuppressWarnings("unused")
    public boolean isOrderedExecution() {
        return orderedExecution;
    }

    @SuppressWarnings("unused")
    public void setOrderedExecution(boolean orderedExecution) {
        this.orderedExecution = orderedExecution;
    }


    private void createCappedColl(Class c, String n) {
        if (logger.isDebugEnabled()) {
            logger.debug("Collection does not exist - ensuring indices / capped status");
        }

        Capped capped = morphium.getARHelper().getAnnotationFromHierarchy(c, Capped.class);

        if (capped == null) {
            return;
        }

        CreateCommand cmd = null;
        MongoConnection primaryConnection = null;

        try {
            primaryConnection = morphium.getDriver().getPrimaryConnection(null);
            cmd = new CreateCommand(primaryConnection);
            cmd.setCapped(true);
            cmd.setSize(capped.maxSize()).setMax(capped.maxEntries());
            cmd.setDb(morphium.getConfig().connectionSettings().getDatabase());
            cmd.setColl(n);
            //primaryConnection.sendCommand(cmd);
            cmd.execute();
            cmd.releaseConnection();
            cmd = null;
            primaryConnection = null;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (primaryConnection != null) {
                morphium.getDriver().releaseConnection(primaryConnection);
            }
        }
    }

    @SuppressWarnings({"CommentedOutCode", "unchecked"})
    private void flushQueueToMongo(List<WriteBufferEntry> q) {
        if (q == null) {
            return;
        }

        List<WriteBufferEntry> localQueue;
        synchronized (q) {
            localQueue = new ArrayList<>(q);
        }
        Map<Namespace, BulkRequestContext> bulkByNamespace = new HashMap<>();
        Map<BulkRequestContext, List<WriteBufferEntry>> entriesByContext = new IdentityHashMap<>();
        Set<BulkRequestContext> failedContexts = Collections.newSetFromMap(new IdentityHashMap<>());

        for (WriteBufferEntry entry : localQueue) {
            if (entry.isFailed()) {
                continue;
            }

            if (entry.isDrop()) {
                // #674: what was queued before for this namespace is written first; what follows gets a new bulk
                BulkRequestContext open = bulkByNamespace.remove(entry.getNamespace());

                if (open != null) {
                    executeBulk(open, entriesByContext.remove(open), failedContexts);
                }

                executeDrop(entry);
                continue;
            }

            try {
                // index and capped creation work on the configured database only
                if (morphium.getConfig().isAutoIndexAndCappedCreationOnWrite()
                        && entry.getDatabase().equals(morphium.getConfig().connectionSettings().getDatabase())
                        && !morphium.exists(entry.getDatabase(), entry.getCollectionName())) {
                    createCappedColl(entry.getEntityType(), entry.getCollectionName());
                    // no callback: an index error fails this write as it fails a direct one, and the callback of the write is called once (#674)
                    morphium.ensureIndicesFor(entry.getEntityType(), entry.getCollectionName(), null, directWriter);
                }

                BulkRequestContext context = bulkByNamespace.get(entry.getNamespace());
                if (context == null) {
                    WriteBuffer w = morphium.getARHelper().getAnnotationFromHierarchy(entry.getEntityType(), WriteBuffer.class);
                    boolean ordered = w != null && w.ordered();
                    context = morphium.getDriver().createBulkContext(
                            morphium,
                            entry.getDatabase(),
                            entry.getCollectionName(),
                            ordered,
                            morphium.getWriteConcernForClass(entry.getEntityType()));
                    bulkByNamespace.put(entry.getNamespace(), context);
                }

                if (failedContexts.contains(context)) {
                    failEntry(entry, new IllegalStateException("Bulk context was not executed after an earlier enqueue failure"));
                    continue;
                }

                entry.getToRun().queue(context);
                entriesByContext.computeIfAbsent(context, ignored -> new ArrayList<>()).add(entry);
            } catch (Exception e) {
                logger.error("Could not enqueue buffered write; retaining it as unresolved", e);
                failEntry(entry, e);
                BulkRequestContext context = bulkByNamespace.get(entry.getNamespace());
                if (context != null) {
                    failedContexts.add(context);
                    for (WriteBufferEntry queued : entriesByContext.getOrDefault(context, Collections.emptyList())) {
                        failEntry(queued, e);
                    }
                }
            }
        }

        for (Map.Entry<BulkRequestContext, List<WriteBufferEntry>> bulk : entriesByContext.entrySet()) {
            executeBulk(bulk.getKey(), bulk.getValue(), failedContexts);
        }

        for (WriteBufferEntry entry : localQueue) {
            try {
                if (morphium.getCache() != null) {
                    morphium.clearCacheforClassIfNecessary(entry.getEntityType());
                }
            } catch (RuntimeException e) {
                logger.warn("Could not clear cache after buffered write processing", e);
            }

            q.remove(entry);
        }
    }

    /** @param entries what was queued into the context, null if nothing was */
    private void executeBulk(BulkRequestContext context, List<WriteBufferEntry> entries, Set<BulkRequestContext> failedContexts) {
        if (entries == null || failedContexts.contains(context)) {
            return;
        }

        Map<String, Object> result = null;

        try {
            result = context.execute();
            checkBulkResult(result);
            // Clear before the callbacks run, so that a success callback means "written and
            // cache cleared". The flush clears again at its end; that also covers the failed entries.
            clearCacheAfterBulk(entries);

            for (WriteBufferEntry entry : entries) {
                reportSuccess(entry);
            }
        } catch (Exception e) {
            logger.error("Bulk execution outcome is unknown; retaining entries without automatic retry: {}", describe(e, result));

            for (WriteBufferEntry entry : entries) {
                failEntry(entry, e);
            }
        }
    }

    /** a drop is not part of a bulk: it runs here, on this thread, and is reported once, after it is done (#674) */
    private void executeDrop(WriteBufferEntry entry) {
        try {
            try {
                entry.getToRun().queue(null);

                // the direct writer skips an operation without an error once Morphium is closed
                if (morphium.getConfig() == null || morphium.getDriver() == null) {
                    throw new IllegalStateException("Morphium is closed, the collection may not have been dropped");
                }
            } finally {
                clearCacheAfterBulk(List.of(entry));
            }

            reportSuccess(entry);
        } catch (Exception e) {
            logger.error("Buffered drop of {}.{} failed: {}", entry.getDatabase(), entry.getCollectionName(), describe(e, null));
            failEntry(entry, e);
        }
    }

    /** for the log: the text of an error and of a reply can hold values of documents, so only type, code and number of write errors */
    private static String describe(Exception e, Map<String, Object> reply) {
        Object code = e instanceof MorphiumDriverException driverError ? driverError.getMongoCode() : null;
        int writeErrors = 0;

        if (reply != null && reply.get("writeErrors") instanceof List<?> errors && !errors.isEmpty()) {
            writeErrors = errors.size();

            if (errors.get(0) instanceof Map<?, ?> first) {
                code = first.get("code");
            }
        }

        return e.getClass().getSimpleName() + ", code " + code + ", write errors " + writeErrors;
    }

    private void clearCacheAfterBulk(List<WriteBufferEntry> entries) {
        if (morphium.getCache() == null) {
            return;
        }

        Set<Class<?>> cleared = new HashSet<>();

        for (WriteBufferEntry entry : entries) {
            if (cleared.add(entry.getEntityType())) {
                try {
                    morphium.clearCacheforClassIfNecessary(entry.getEntityType());
                } catch (RuntimeException e) {
                    logger.warn("Could not clear cache after buffered bulk execution", e);
                }
            }
        }
    }

    /**
     * Takes the queue of the given type out of opLog and flushes it. The entries are added to the
     * in-flight counter before they leave opLog and stay there until the flush has finished,
     * including callbacks and cache clear, and also when the flush throws.
     */
    private void detachAndFlush(Class<?> type) {
        List<WriteBufferEntry> queue;
        int detached;
        synchronized (opLog) {
            queue = opLog.get(type);

            if (queue == null) {
                return;
            }

            detached = queue.size();
            // order matters: writeBufferCount() reads opLog first and the counter second, without
            // the lock. Counting before the remove means it can see the entries twice for a moment,
            // but never not at all.
            inFlight.addAndGet(detached);
            opLog.remove(type);
        }

        try {
            flushQueueToMongo(queue);
        } finally {
            inFlight.addAndGet(-detached);
        }
    }

    private void failEntry(WriteBufferEntry entry, Throwable error) {
        if (!entry.isFailed()) {
            entry.markFailed(error);
            unresolvedWrites.add(new UnresolvedWrite(entry));
            reportFailure(entry, error);
        }
    }

    /**
     * Snapshot of unresolved writes, held in memory only. Reconcile each outcome with the
     * database/application before discarding it or submitting a new operation. Neither flush
     * nor close retries these entries; retain the writer reference to inspect them after close.
     * Entries and captured operation state occupy memory until explicitly discarded. The public
     * view deliberately does not expose captured query/document state: it may be mutable or
     * contain sensitive values. To correlate a quarantined write with application intent, pass a
     * unique callback instance per logical operation and match it by object identity using
     * {@link UnresolvedWrite#getCallback()}; callers that do not supply a unique callback cannot
     * reliably distinguish otherwise identical writes from this view.
     */
    public List<UnresolvedWrite> getUnresolvedWrites() {
        synchronized (unresolvedWrites) {
            return List.copyOf(unresolvedWrites);
        }
    }

    /** Forget an inspected entry after external reconciliation; this does not execute it. */
    public boolean discardUnresolvedWrite(UnresolvedWrite write) {
        return unresolvedWrites.remove(write);
    }

    public static final class UnresolvedWrite {
        private final WriteBufferEntry entry;

        private UnresolvedWrite(WriteBufferEntry entry) {
            this.entry = entry;
        }

        public Class<?> getEntityType() { return entry.getEntityType(); }
        public String getDatabase() { return entry.getDatabase(); }
        public String getCollectionName() { return entry.getCollectionName(); }
        public AsyncOperationType getType() { return entry.getType(); }
        public long getTimestamp() { return entry.getTimestamp(); }
        public Throwable getFailure() { return entry.failure; }
        /**
         * Returns the exact callback instance supplied with this operation. Use a unique callback
         * instance for each logical write and compare by identity as the caller correlation handle.
         * Query/document payload is intentionally not exposed; reconcile from caller-owned state
         * rather than from mutable captured writer internals.
         */
        public AsyncOperationCallback<?> getCallback() { return entry.getCb(); }
    }

    private void reportFailure(WriteBufferEntry entry, Throwable error) {
        try {
            entry.getCb().onOperationError(entry.getType(), null, 0,
                    "Buffered write failed; outcome may be unknown and will not be retried automatically",
                    error, null);
        } catch (RuntimeException callbackError) {
            logger.warn("Buffered write failure callback threw an exception", callbackError);
        }
    }

    private void reportSuccess(WriteBufferEntry entry) {
        try {
            entry.getCb().onOperationSucceeded(entry.getType(), null, 0, null, null);
        } catch (RuntimeException callbackError) {
            logger.warn("Buffered write success callback threw an exception", callbackError);
        }
    }

    private void checkBulkResult(Map<String, Object> result) {
        if (result == null || (result.get("ok") instanceof Number ok && ok.doubleValue() != 1.0)
                || (result.get("writeErrors") instanceof List<?> errors && !errors.isEmpty())
                || result.get("writeConcernError") != null
                || (result.get("writeConcernErrors") instanceof List<?> errors && !errors.isEmpty())) {
            throw new MorphiumDriverException("Bulk write was not confirmed: " + result);
        }
    }

    private void executeImmediately(WriteBufferEntry entry, boolean ordered) {
        if (entry.isDrop()) {
            executeDrop(entry);
            return;
        }

        try {
            BulkRequestContext context = morphium.getDriver().createBulkContext(morphium,
                    entry.getDatabase(), entry.getCollectionName(),
                    ordered, morphium.getWriteConcernForClass(entry.getEntityType()));
            entry.getToRun().queue(context);

            try {
                checkBulkResult(context.execute());
            } finally {
                // After the attempt and before the callback, whatever the result, as the flush does it: the outcome of a write that failed is unknown (the
                // connection may be lost after the request was sent, a writeConcernError reports a write that was applied).
                clearCacheAfterBulk(List.of(entry));
            }

            reportSuccess(entry);
        } catch (Exception e) {
            failEntry(entry, e);
        }
    }

    public void addToWriteQueue(Class<?> type, String collectionName, BufferedBulkOp r, AsyncOperationCallback c, AsyncOperationType t) {
        addToWriteQueue(type, morphium.getConfig().connectionSettings().getDatabase(), collectionName, r, c, t);
    }

    /** as the method without a database, for a write into another database than the configured one */
    public void addToWriteQueue(Class<?> type, String database, String collectionName, BufferedBulkOp r, AsyncOperationCallback c, AsyncOperationType t) {
        if (collectionName == null) {
            collectionName = morphium.getMapper().getCollectionName(type);
        }

        WriteBufferEntry wb = new WriteBufferEntry(type, database, collectionName, r, System.currentTimeMillis(), c, t);
        WriteBuffer w = morphium.getARHelper().getAnnotationFromHierarchy(type, WriteBuffer.class);
        int size = 0;
        //        int timeout = morphium.getConfig().getWriteBufferTime();
        WriteBuffer.STRATEGY strategy = JUST_WARN;
        boolean ordered = false;

        if (w != null) {
            ordered = w.ordered();
            size = w.size();
            strategy = w.strategy();
        }

        if (size == 0) {
            // No @WriteBuffer on this class → execute immediately, do not buffer.
            executeImmediately(wb, ordered);
            return;
        }

        List<WriteBufferEntry> buffer;
        synchronized (opLog) {
            buffer = opLog.computeIfAbsent(type, k -> Collections.synchronizedList(new ArrayList<>()));
            if (size < 0 || buffer.size() < size) {
                buffer.add(wb);
                return;
            }
        }

        if (size > 0) {
            logger.warn("WARNING: Write buffer for type " + type.getName() + " maximum exceeded: " + buffer.size() + " entries now, max is " + size);

            switch (strategy) {
                case WAIT:
                    long start = System.currentTimeMillis();

                    while (true) {
                        int timeout = w.timeout();

                        if (morphium.getConfig().connectionSettings().getMaxWaitTime() > 0 && morphium.getConfig().connectionSettings().getMaxWaitTime() > timeout) {
                            timeout = morphium.getConfig().connectionSettings().getMaxWaitTime();
                        }

                        if (timeout > 0 && System.currentTimeMillis() - start > timeout) {
                            logger.error("Could not write - maxWaitTime/timeout exceeded!");
                            throw new RuntimeException("could now write - maxWaitTimeExceded " + morphium.getConfig().connectionSettings().getMaxWaitTime() + "ms");
                        }

                        synchronized (opLog) {
                            List<WriteBufferEntry> current = opLog.computeIfAbsent(type,
                                    k -> Collections.synchronizedList(new ArrayList<>()));
                            if (current.size() < size) {
                                current.add(wb);
                                break;
                            }
                        }

                        try {
                            Thread.sleep(morphium.getConfig().driverSettings().getIdleSleepTime());
                        } catch (InterruptedException e1) {
                        }
                    }
                    break;

                case JUST_WARN:
                    synchronized (opLog) {
                        opLog.computeIfAbsent(type, k -> Collections.synchronizedList(new ArrayList<>())).add(wb);
                    }
                    break;

                case IGNORE_NEW:
                    logger.warn("ignoring new incoming...");
                    return;

                case WRITE_NEW:
                    logger.warn("directly writing data... due to strategy setting");
                    executeImmediately(wb, ordered);
                    return;

                case WRITE_OLD:
                    // could have been written in the meantime
                    WriteBufferEntry old = null;
                    synchronized (opLog) {
                        List<WriteBufferEntry> current = opLog.computeIfAbsent(type, k -> Collections.synchronizedList(new ArrayList<>()));
                        current.sort(Comparator.comparingLong(WriteBufferEntry::getTimestamp));

                        if (!current.isEmpty()) {
                            old = current.remove(0);
                        }

                        current.add(wb);
                    }

                    if (old != null) {
                        executeImmediately(old, ordered);
                    }
                    return;

                case DEL_OLD:
                    if (logger.isDebugEnabled()) {
                        logger.debug("Deleting oldest entry");
                    }

                    synchronized (opLog) {
                        List<WriteBufferEntry> current = opLog.computeIfAbsent(type, k -> Collections.synchronizedList(new ArrayList<>()));
                        current.sort(Comparator.comparingLong(WriteBufferEntry::getTimestamp));

                        if (!current.isEmpty()) {
                            current.remove(0);
                        }

                        current.add(wb);
                    }

                    return;
            }
        }

        //        }
    }

    /**
     * An entity of a class with a {@code @Version} field is not buffered. The bulk of a flush has one result for all its requests and runs later on another thread, so it
     * cannot tell the caller which entity lost against a newer version. {@code insert(T)}, {@code store(T)}, {@code store(List)} and {@code insert(List)} therefore hand
     * such an entity to the direct writer, which initialises, checks and increments the version and raises {@link VersionMismatchException} exactly as without
     * {@code @WriteBuffer}.
     * <p>
     * Nothing is flushed first: an operation that was queued earlier for the class ({@code set}, {@code inc}, {@code remove}) may run after this direct write.
     *
     * @return true if the class of the entity has a {@code @Version} field; the first time per class this is logged as a warning
     */
    private boolean isWrittenDirectly(Object o) {
        if (o == null) {
            return false;
        }

        Class<?> type = morphium.getARHelper().getRealClass(o.getClass());

        if (morphium.getARHelper().getFields(type, Version.class).isEmpty()) {
            return false;
        }

        if (versionedClassesWrittenDirectly.add(type.getName())) {
            logger.warn("Entities of " + type.getName() + " have a @Version field: they are written directly, not buffered. An operation that is still in the write"
                    + " buffer for this class may run after such a write.");
        }

        return true;
    }

    /** The decision is made per call: one entity of a class with {@code @Version} sends the whole list to the direct writer, so that the order of the writes is kept. */
    private boolean isWrittenDirectly(List<?> lst) {
        if (lst == null) {
            return false;
        }

        boolean ret = false;

        for (Object o : lst) {
            // no short cut: every class of the list gets its warning
            ret |= isWrittenDirectly(o);
        }

        return ret;
    }

    /**
     * Sets {@code @CreationTime}, {@code @LastChange} and {@code @AutoSequence} of an entity in the calling thread, before the write is queued, as the list methods do.
     * What {@code setAutoValues} returns ("is new", for {@code @CreationTime(checkForNew = true)} the answer of a {@code findById}) is not used: the buffered writer
     * decides isNew from the id alone (MOR-185).
     */
    private void setAutoValuesBeforeQueueing(Object o) {
        if (!morphium.isAutoValuesEnabledForThread()) {
            return;
        }

        try {
            morphium.setAutoValues(o);
        } catch (IllegalAccessException e) {
            logger.error("Could not set auto variables", e);
        }
    }

    @Override
    public <T> void insert(T o, String collection, AsyncOperationCallback<T> c) {
        RecordEntityGuard.checkWrite(morphium, o);

        if (isWrittenDirectly(o)) {
            directWriter.insert(o, collection, c);
            return;
        }

        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        morphium.inc(StatisticKeys.WRITES_CACHED);
        setAutoValuesBeforeQueueing(o);
        addToWriteQueue(o.getClass(), collection, ctx -> {
            // do nothing
            morphium.firePreStore(o, true);
            ArrayList<Map<String, Object>> objToInsert = new ArrayList<>();

            try {
                setIdIfNull(o);
            } catch (IllegalAccessException e) {
                // the document must not be written with an id the caller never learns of
                throw new MorphiumException(e);
            }
            objToInsert.add(Doc.of(morphium.getMapper().serialize(o)));
            InsertBulkRequest ins = ctx.addInsertBulkRequest(objToInsert);

            morphium.clearCacheforClassIfNecessary(o.getClass());
            morphium.firePostStore(o, true);
        }, c, AsyncOperationType.WRITE);
    }

    private <T> void setIdIfNull(T o) throws IllegalAccessException {
        Field idf = morphium.getARHelper().getIdField(o);

        if (idf.get(o) != null) {
            return;
        }

        if (idf.getType().equals(MorphiumId.class)) {
            idf.set(o, new MorphiumId());
        } else if (idf.getType().equals(String.class)) {
            idf.set(o, new MorphiumId().toString());
        } else if (idf.getType().equals(UUID.class)) {
            idf.set(o, UUID.randomUUID());
        } else if (idf.getType().equals(ObjectId.class)) {
            idf.set(o, new ObjectId());
        } else {
            throw new RuntimeException("Cannot auto-generate ID for type "
                    + idf.getType().getSimpleName());
        }
    }

    @Override
    public <T> void insert(List<T> o, AsyncOperationCallback<T> callback) {
        if (isWrittenDirectly(o)) {
            directWriter.insert(o, callback);
            return;
        }

        // MOR-193: an insert is an insert, not a store (store decides new/changed by the id)
        insert(o, null, callback);
    }

    @Override
    public <T> void insert(List<T> lst, String collectionName, AsyncOperationCallback<T> c) {
        RecordEntityGuard.checkWrite(morphium, lst);

        if (isWrittenDirectly(lst)) {
            directWriter.insert(lst, collectionName, c);
            return;
        }

        if (lst == null || lst.isEmpty()) {
            if (c != null) {
                c.onOperationSucceeded(AsyncOperationType.WRITE, null, 0, lst, null);
            }

            return;
        }

        // MOR-193: the bulk request goes to one collection, so a list of several classes is split by class;
        // the caller's callback still fires once, when the last part is queued and done
        Map<Class<?>, List<T>> byType = new LinkedHashMap<>();
        for (T o : lst) {
            byType.computeIfAbsent(o.getClass(), k -> new ArrayList<>()).add(o);
        }

        if (byType.size() > 1) {
            final AsyncOperationCallback<T> caller = c;
            final AtomicInteger open = new AtomicInteger(byType.size());
            final java.util.concurrent.atomic.AtomicBoolean failed = new java.util.concurrent.atomic.AtomicBoolean();
            AsyncOperationCallback<T> part = new AsyncOperationCallback<>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
                    if (open.decrementAndGet() == 0 && !failed.get() && caller != null) {
                        caller.onOperationSucceeded(type, q, duration, null, null, lst);
                    }
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
                    open.decrementAndGet();
                    if (!failed.getAndSet(true) && caller != null) {
                        caller.onOperationError(type, q, duration, error, t, entity, param);
                    }
                }
            };

            for (List<T> group : byType.values()) {
                insert(group, collectionName, part);
            }

            return;
        }

        final List<T> lstSnapshot = new ArrayList<>(lst);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        morphium.inc(StatisticKeys.WRITES_CACHED);

        if (morphium.isAutoValuesEnabledForThread()) {
            try {
                morphium.setAutoValuesBatch(lstSnapshot);
            } catch (IllegalAccessException e) {
                logger.error("Could not set @AutoSequence batch values", e);
            }
            for (T obj : lstSnapshot) {
                try {
                    morphium.setAutoValues(obj);
                } catch (IllegalAccessException e) {
                    logger.error("Could not set auto variables", e);
                }
            }
        }

        final AsyncOperationCallback<T> finalC = c;
        addToWriteQueue(lstSnapshot.get(0).getClass(), collectionName, ctx -> {
            Map<Object, Boolean> map = new IdentityOrderMap<>();
            List<Map<String, Object>> marshalled = new ArrayList<>();

            for (T o : lstSnapshot) {
                map.put(o, true);

                try {
                    setIdIfNull(o);
                } catch (IllegalAccessException e) {
                    throw new MorphiumException(e);
                }

                marshalled.add(Doc.of(morphium.getMapper().serialize(o)));
            }
            morphium.firePreStore(map);

            if (!marshalled.isEmpty()) {
                ctx.addInsertBulkRequest(marshalled);
            }
            morphium.clearCachefor(lstSnapshot.get(0).getClass());
            morphium.firePostStore(map);
        }, c, AsyncOperationType.WRITE);
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> void store(final T o, final String collection, AsyncOperationCallback<T> c) {
        RecordEntityGuard.checkWrite(morphium, o);

        if (isWrittenDirectly(o)) {
            directWriter.store(o, collection, c);
            return;
        }

        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        morphium.inc(StatisticKeys.WRITES_CACHED);
        setAutoValuesBeforeQueueing(o);
        addToWriteQueue(o.getClass(), collection, ctx -> {
            boolean isNew = morphium.getARHelper().getId(o) == null;
            morphium.firePreStore(o, isNew);

            if (isNew) {
                ArrayList<Map<String, Object>> objToInsert = new ArrayList<>();

                try {
                    setIdIfNull(o);
                } catch (IllegalAccessException e) {
                    throw new MorphiumException(e);
                }

                objToInsert.add(Doc.of(morphium.getMapper().serialize(o)));
                InsertBulkRequest ins = ctx.addInsertBulkRequest(objToInsert);
            } else {
                addUpdateOfExistingEntity(ctx, o);
            }
            // the cache is cleared after the bulk was sent, also when it failed: clearCacheAfterBulk and the loop at the end of flushQueueToMongo, executeImmediately
            morphium.firePostStore(o, isNew);
        }, c, AsyncOperationType.WRITE);
    }

    /**
     * Queues the store of an entity that is not new: the update the direct writer sends for it ({@code StoreMongoCommand}), {@code {$set: <the serialized entity>}} on its
     * {@code _id}, with upsert. The object mapper decides what every field looks like; a field it leaves out ({@code @ReadOnly}, a null in an {@code @IgnoreNullFromDB}
     * field) and a key the class does not know keep their stored value, because nothing is replaced or unset.
     * <p>
     * An entity of a class with {@code @Version} never gets here: it is handed to the direct writer before anything is queued ({@code isWrittenDirectly}). The auto values
     * are set by the calling method in the calling thread, before the write is queued.
     */
    private void addUpdateOfExistingEntity(BulkRequestContext ctx, Object o) {
        Map<String, Object> serialized = morphium.getMapper().serialize(o);
        UpdateBulkRequest up = ctx.addUpdateBulkRequest();
        up.setMultiple(false);
        up.setUpsert(true); // an id that was set by the application may not be stored yet
        up.setQuery(Doc.of("_id", serialized.get("_id")));
        up.setCmd(Doc.of("$set", Doc.of(serialized)));
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> void store(final List<T> lst, final String collectionName, AsyncOperationCallback<T> c) {
        RecordEntityGuard.checkWrite(morphium, lst);

        if (isWrittenDirectly(lst)) {
            directWriter.store(lst, collectionName, c);
            return;
        }

        if (lst == null || lst.isEmpty()) {
            if (c != null) {
                c.onOperationSucceeded(AsyncOperationType.WRITE, null, 0, lst, null);
            }

            return;
        }

        final List<T> lstSnapshot = new ArrayList<>(lst);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        morphium.inc(StatisticKeys.WRITES_CACHED);

        if (morphium.isAutoValuesEnabledForThread()) {
            try {
                morphium.setAutoValuesBatch(lstSnapshot);
            } catch (IllegalAccessException e) {
                logger.error("Could not set @AutoSequence batch values", e);
            }
            for (T obj : lstSnapshot) {
                try {
                    morphium.setAutoValues(obj);
                } catch (IllegalAccessException e) {
                    logger.error("Could not set auto variables", e);
                }
            }
        }

        addToWriteQueue(lstSnapshot.get(0).getClass(), collectionName, ctx -> {
            Map<Object, Boolean> map = new IdentityOrderMap<>();

            for (T o : lstSnapshot) {
                map.put(o, morphium.getARHelper().getId(o) == null);
            }
            morphium.firePreStore(map);
            List<Map<String, Object>> toInsert = new ArrayList<>();

            for (Map.Entry<Object, Boolean> entry : map.entrySet()) {
                if (entry.getValue()) {
                    try {
                        setIdIfNull(entry.getKey());
                    } catch (IllegalAccessException e) {
                        throw new MorphiumException(e);
                    }

                    toInsert.add(Doc.of(morphium.getMapper().serialize(entry.getKey())));
                } else {
                    if (!toInsert.isEmpty()) {
                        ctx.addInsertBulkRequest(toInsert);
                        toInsert = new ArrayList<>();
                    }
                    // into the bulk of this entry: same collection, same callback, and the listeners above and below are the only ones
                    addUpdateOfExistingEntity(ctx, entry.getKey());
                }
            }
            if (!toInsert.isEmpty()) {
                ctx.addInsertBulkRequest(toInsert);
            }
            morphium.firePostStore(map);
        }, c, AsyncOperationType.WRITE);
    }

    @Override
    public <T> void updateUsingFields(final T ent, final String collection, AsyncOperationCallback<T> c, final String... fields) {
        try {
            bufferUpdate(ent, collection, c == null ? new AsyncOpAdapter<>() : c, fields);
        } catch (RuntimeException e) {
            if (c == null) {
                throw e;
            }

            MorphiumWriterImpl.reportError(c, AsyncOperationType.UPDATE, System.currentTimeMillis(), e, ent, fields);
        }
    }

    private <T> void bufferUpdate(final T ent, final String collection, AsyncOperationCallback<T> c, final String... fields) {
        final LastChangeValues lastChange = LastChangeValues.of(morphium, morphium.getARHelper().getRealClass(ent.getClass()));

        if (morphium.getARHelper().getId(ent) != null) {
            lastChange.setOn(ent);
        }

        // marshalled on the calling thread: what is refused or cannot be encrypted reaches the caller, not the flush of the buffer
        final Map<String, Object> values = valuesOf(ent, fields);
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(ent.getClass(), collection, ctx -> {
            //                directWriter.updateUsingFields(ent, collection, callback,
            // fields);
            morphium.firePreUpdateEvent(ent.getClass(), MorphiumStorageListener.UpdateTypes.SET);
            @SuppressWarnings("unchecked")
            Query<Object> query = (Query<Object>) morphium.createQueryFor(ent.getClass()).f(morphium.getARHelper().getIdFieldName(ent)).eq(morphium.getARHelper().getId(ent));

            if (collection != null) {
                query.setCollectionName(collection);
            }
            //                BulkRequestWrapper r = ctx.addFind(query);
            UpdateBulkRequest r = ctx.addUpdateBulkRequest();
            r.setMultiple(false);
            r.setUpsert(false);
            r.setQuery(Doc.of(query.toQueryObject()));
            Doc set = new Doc();
            r.setCmd(Doc.of("$set", set));
            set.putAll(values);
            lastChange.putInto(set);
            morphium.getCache().clearCacheIfNecessary(ent.getClass());
            morphium.firePostUpdateEvent(ent.getClass(), MorphiumStorageListener.UpdateTypes.SET);
        }, c, AsyncOperationType.UPDATE);
    }

    /** stored name -> value of the fields that {@code updateUsingFields} writes, all fields if none are named */
    private Map<String, Object> valuesOf(Object ent, String... fields) {
        String[] flds = fields.length > 0 ? fields : morphium.getARHelper().getAllFields(ent.getClass()).stream().map(Field::getName).toArray(String[]::new);
        Class<?> cls = morphium.getARHelper().getRealClass(ent.getClass());
        Map<String, Object> ret = new LinkedHashMap<>();

        for (String f : flds) {
            String stored = morphium.getARHelper().getMongoFieldName(cls, f);
            Field field = morphium.getARHelper().getFieldOrNull(cls, f);
            Object value = morphium.getARHelper().getValue(ent, f);

            if (value != null && MorphiumWriterImpl.isEncrypted(field)) {
                ret.put(stored, morphium.getMapper().encryptField(cls, stored, field, value));
                continue;
            }

            if (field != null && field.isAnnotationPresent(Reference.class)) {
                ret.put(stored, morphium.getMapper().marshallReference(field, value));
                continue;
            }

            Object mapped = value == null ? null : MorphiumWriterImpl.embeddedValue(morphium, cls, field, f, value);
            ret.put(stored, mapped != null ? mapped : morphium.getMapper().marshallEnumsIn(value, field));
        }

        return ret;
    }

    /** an upsert writes the values of its filter into the new document */
    private void guardUpsert(Query<?> query, boolean upsert) {
        if (upsert) {
            UpdateFieldGuards.rejectEncryptedUpsertFilter(morphium.getARHelper(), query.getType(), query.toQueryObject());
        }
    }

    private void guardInc(Class<?> type, String field, Number amount) {
        UpdateFieldGuards.rejectEncrypted(morphium.getARHelper(), type, field, "$inc", amount);
    }

    /** the stored name of a field for an update; a dotted path is resolved segment by segment, see {@code MorphiumWriterImpl} */
    private String storedName(Class<?> cls, String field) {
        return field.indexOf('.') >= 0 ? morphium.getARHelper().resolveFieldPath(cls, field) : morphium.getARHelper().getMongoFieldName(cls, field);
    }

    /**
     * What a write by query takes from the query, on the calling thread: a query that is changed after the call does not change the write, as with the values (MOR-046).
     * The maps and lists are copies.
     */
    private record Target(Map<String, Object> filter, Map<String, Object> collation, List<Map<String, Object>> arrayFilters, Map<String, Object> sort, boolean multiple,
                          boolean upsert) {

        UpdateBulkRequest addUpdate(BulkRequestContext ctx) {
            UpdateBulkRequest r = ctx.addUpdateBulkRequest();
            r.setQuery(Doc.of(filter));
            r.setUpsert(upsert);
            r.setMultiple(multiple);
            r.setCollation(collation);
            r.setArrayFilters(arrayFilters);
            r.setSort(sort);
            return r;
        }

        /** what the filter of an upsert asks for gets into the new document ({@link StoredForms#seedUpsert}); called when the update is complete */
        void seed(UpdateBulkRequest r) {
            if (upsert) {
                r.setCmd(Doc.of(StoredForms.seedUpsert(filter, r.getCmd())));
            }
        }
    }

    /**
     * A bulk request cannot limit the number of documents, so {@code multiple} with limit 1 is the single write, and a higher limit is refused before anything is
     * queued. Without {@code multiple} a limit means nothing. A negative limit is refused in every case, as the direct writer does (GH-653).
     */
    private boolean multipleWithinLimit(Query<?> query, boolean multiple, String method) {
        MorphiumWriterImpl.checkLimit(query);

        if (!multiple || query.getLimit() <= 0) {
            return multiple;
        }

        if (query.getLimit() > 1) {
            throw new IllegalArgumentException(method + ": a buffered write cannot limit the number of documents, the query has the limit " + query.getLimit()
                                               + " and multiple is set");
        }

        return false;
    }

    /**
     * @param simplify the filter of an upsert, simplified as the direct writer does for this method
     * @param sorted   whether the direct writer sends the sort of the query for this method (it does so for a single document only)
     */
    @SuppressWarnings("unchecked")
    private Target target(Query<?> query, boolean multiple, boolean upsert, boolean simplify, boolean sorted) {
        Map<String, Object> filter = query.toQueryObject();

        if (upsert && simplify) {
            filter = morphium.simplifyQueryObject(filter);
        }

        Map<String, Object> sort = sorted && !multiple && query.getSort() != null && !query.getSort().isEmpty() ? (Map<String, Object>) copy(query.getSort()) : null;
        return new Target((Map<String, Object>) copy(filter), query.getCollation() == null ? null : (Map<String, Object>) copy(query.getCollation().toQueryObject()),
                          (List<Map<String, Object>>) copy(query.getArrayFilters()), sort, multiple, upsert);
    }

    /** a copy of the maps and lists (and sets) of a value; everything else is taken as it is */
    private static Object copy(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> ret = new LinkedHashMap<>();
            map.forEach((k, v) -> ret.put(k, copy(v)));
            return ret;
        }

        if (value instanceof StoredForms forms) {
            return forms.copyOf(forms.stream().map(BufferedMorphiumWriterImpl::copy).toList());
        }

        if (value instanceof Collection<?> collection) {
            List<Object> ret = new ArrayList<>(collection.size());
            collection.forEach(v -> ret.add(copy(v)));
            return ret;
        }

        return value;
    }

    /**
     * The values the {@code @CreationTime} fields get if the update inserts a document, as {@code $setOnInsert}: the direct writer counts first and sets them only for an
     * insert, this needs no round trip and has no race. Stored name -> value, types as in {@code MorphiumWriterImpl}.
     */
    private Map<String, Object> creationTimes(Class<?> cls, boolean upsert, boolean autoValues) {
        Map<String, Object> ret = new LinkedHashMap<>();

        if (!upsert || !autoValues || !morphium.getARHelper().isAnnotationPresentInHierarchy(cls, CreationTime.class)) {
            return ret;
        }

        for (String name : morphium.getARHelper().getFields(cls, CreationTime.class)) {
            Field field = morphium.getARHelper().getField(cls, name);
            Class<?> type = field.getType();

            if (type.equals(Date.class)) {
                ret.put(name, new Date());
            } else if (type.equals(Long.class) || type.equals(long.class)) {
                ret.put(name, System.currentTimeMillis());
            } else if (type.equals(String.class)) {
                ret.put(name, new Date().toString());
            } else {
                logger.error("Could not set CreationTime.... wrong type " + type.getName());
            }
        }

        return ret;
    }

    /** adds the creation times; a field an operator of the update touches (the path, a parent or a child of it) is left alone, two operators on it are a conflict */
    private void setOnInsert(Map<String, Object> update, Map<String, Object> creationTimes) {
        List<String> touched = new ArrayList<>();
        update.forEach((operator, fields) -> {
            if (fields instanceof Map<?, ?> map) {
                map.forEach((k, v) -> {
                    touched.add(String.valueOf(k));

                    // $rename names a second field in its value
                    if (operator.equals("$rename")) {
                        touched.add(String.valueOf(v));
                    }
                });
            }
        });
        Map<String, Object> missing = new LinkedHashMap<>();
        creationTimes.forEach((field, value) -> {
            if (touched.stream().noneMatch(p -> p.equals(field) || p.startsWith(field + ".") || field.startsWith(p + "."))) {
                missing.put(field, value);
            }
        });

        if (!missing.isEmpty()) {
            update.put("$setOnInsert", Doc.of(missing));
        }
    }

    @Override
    public <T> Map<String, Object> set(final Query<T> query, final Map<String, Object> values, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> c) {
        guardUpsert(query, upsert);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final boolean multi = multipleWithinLimit(query, multiple, "set");
        // MOR-046: marshalled on the calling thread with the update-value walk of the synchronous writer, see MorphiumWriterImpl.set
        final Map<String, Object> marshalled = new LinkedHashMap<>();

        for (Map.Entry<String, Object> kv : values.entrySet()) {
            final java.lang.reflect.Field target = morphium.getARHelper().getFieldOrNull(query.getType(), kv.getKey());

            // the condition of setUpdate: such an entry is an operator of its own, its members are checked for that operator (GH-652)
            if (kv.getKey().startsWith("$") && kv.getValue() instanceof Map<?, ?> fields) {
                UpdateFieldGuards.guardOperatorMap(morphium.getARHelper(), query.getType(), kv.getKey(), fields);
                marshalled.put(kv.getKey(), MorphiumWriterImpl.marshallOperatorMap(morphium, query.getType(), fields));
                continue;
            }

            UpdateFieldGuards.guardWriterUpdate(morphium.getARHelper(), query.getType(), target, kv.getKey(), MorphiumStorageListener.UpdateTypes.SET, kv.getValue());
            final java.lang.reflect.Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), query.getType(), kv.getKey());
            marshalled.put(kv.getKey(), morphium.getMapper().marshallUpdateValue(kv.getValue(), enumField));
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        final Target t = target(query, multi, upsert, false, false);
        final Map<String, Object> creationTimes = creationTimes(query.getType(), upsert, lastChange.autoValuesEnabled());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(query.getType(), query.getDB(), query.getCollectionName(), ctx -> {
            morphium.firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.SET);

            UpdateBulkRequest wr = t.addUpdate(ctx);
            morphium.getCache().clearCacheIfNecessary(query.getType());
            wr.setCmd(Doc.of(MorphiumWriterImpl.setUpdate(marshalled, f -> storedName(query.getType(), f))));
            lastChange.applyTo(wr.getCmd());
            setOnInsert(wr.getCmd(), creationTimes);
            t.seed(wr);
            morphium.firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.SET);
        }, c, AsyncOperationType.SET);
        return null;
    }

    @Override
    public <T> Map<String, Object> inc(final Query<T> query, final Map<String, Number> fieldsToInc, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> c) {
        guardUpsert(query, upsert);
        fieldsToInc.forEach((k, v) -> guardInc(query.getType(), k, v));
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final Target t = target(query, multipleWithinLimit(query, multiple, "inc"), upsert, true, true);
        final Map<String, Number> incs = new LinkedHashMap<>(fieldsToInc);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(query.getType(), query.getDB(), query.getCollectionName(), ctx -> {
            morphium.firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.INC);
            UpdateBulkRequest wr = t.addUpdate(ctx);
            Doc inc = new Doc();
            wr.setCmd(Doc.of("$inc", inc));
            morphium.getCache().clearCacheIfNecessary(query.getType());

            for (Map.Entry<String, Number> kv : incs.entrySet()) {
                inc.put(storedName(query.getType(), kv.getKey()), kv.getValue());
            }
            lastChange.applyTo(wr.getCmd());
            t.seed(wr);
            morphium.firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.INC);
        }, c, AsyncOperationType.INC);
        return null;
    }

    @SuppressWarnings("CommentedOutCode")
    @Override
    public <T> Map<String, Object> inc(final Query<T> query, final String field, final Number amount, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> c) {
        guardUpsert(query, upsert);
        guardInc(query.getType(), field, amount);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final Target t = target(query, multipleWithinLimit(query, multiple, "inc"), upsert, true, true);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(query.getType(), query.getDB(), query.getCollectionName(), ctx -> {
            //                directWriter.set(toSet, collection, field, value, upsert,
            // multiple, callback);
            UpdateBulkRequest wr = t.addUpdate(ctx);
            wr.setCmd(Doc.of("$inc", Doc.of(storedName(query.getType(), field), amount)));
            lastChange.applyTo(wr.getCmd());
            t.seed(wr);
            morphium.firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.INC);
            morphium.getCache().clearCacheIfNecessary(query.getType());
            //                wr.inc(fieldName, amount, multiple);
            //                ctx.addRequest(wr);
            morphium.firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.INC);
        }, c, AsyncOperationType.INC);
        return null;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> void inc(final T obj, final String collection, final String field, final Number amount, AsyncOperationCallback<T> c) {
        guardInc(obj.getClass(), field, amount);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, obj.getClass());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(obj.getClass(), collection, ctx -> {
            //                directWriter.set(toSet, collection, field, value, upsert,
            // multiple, callback);
            morphium.firePreUpdateEvent(obj.getClass(), MorphiumStorageListener.UpdateTypes.INC);
            Query q = morphium.createQueryFor(obj.getClass()).f(morphium.getARHelper().getIdFieldName(obj)).eq(morphium.getARHelper().getId(obj));
            q.setCollectionName(collection);
            UpdateBulkRequest wr = ctx.addUpdateBulkRequest();
            String fieldName = storedName(obj.getClass(), field);
            wr.setCmd(Doc.of("$inc", UtilsMap.of(fieldName, amount)));
            lastChange.applyTo(wr.getCmd());
            wr.setUpsert(false);
            wr.setMultiple(false);
            //noinspection unchecked
            wr.setQuery(Doc.of(q.toQueryObject()));
            morphium.getCache().clearCacheIfNecessary(obj.getClass());
            //                ctx.addRequest(wr);
            morphium.firePostUpdateEvent(obj.getClass(), MorphiumStorageListener.UpdateTypes.INC);
        }, c, AsyncOperationType.INC);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> void pop(final T obj, final String collection, final String field, final boolean first, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, obj.getClass());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(obj.getClass(), collection, ctx -> {
            //                directWriter.set(toSet, collection, field, value, upsert,
            // multiple, callback);
            morphium.firePreUpdateEvent(obj.getClass(), MorphiumStorageListener.UpdateTypes.POP);
            Query q = morphium.createQueryFor(obj.getClass()).f(morphium.getARHelper().getIdFieldName(obj)).eq(morphium.getARHelper().getId(obj));
            UpdateBulkRequest wr = ctx.addUpdateBulkRequest();
            //noinspection unchecked
            wr.setQuery(Doc.of(q.toQueryObject()));
            wr.setUpsert(false);
            wr.setMultiple(false);
            morphium.getCache().clearCacheIfNecessary(obj.getClass());
            String fld = storedName(obj.getClass(), field);
            wr.setCmd(Doc.of("$pop", UtilsMap.of(fld, first ? -1 : 1)));
            lastChange.applyTo(wr.getCmd());
            morphium.firePostUpdateEvent(obj.getClass(), MorphiumStorageListener.UpdateTypes.POP);
        }, c, AsyncOperationType.WRITE);
    }

    @Override
    public void setMorphium(Morphium m) {
        morphium = m;
        directWriter = m.getConfig().writerSettings().getWriter();

        if (housekeeping == null) {
            housekeeping = new Thread() {
                @SuppressWarnings("SynchronizeOnNonFinalField")
                @Override
                public void run() {
                    setName("BufferedWriter_thread");

                    while (running) {
                        try {
                            // processing and clearing write cache...
                            //                        synchronized (opLog) {
                            List < Class<?>> localBuffer = new ArrayList<>(opLog.keySet());

                            for (Class<?> clz : localBuffer) {
                                // single snapshot - a concurrent flush can remove the entry
                                // between two get() calls (same race as in addToWriteQueue)
                                List<WriteBufferEntry> queued = opLog.get(clz);

                                if (queued == null || queued.isEmpty()) {
                                    continue;
                                }

                                WriteBuffer w = morphium.getARHelper().getAnnotationFromHierarchy(clz, WriteBuffer.class);
                                int size = 0;
                                int timeout = morphium.getConfig().writerSettings().getWriteBufferTime();
                                //                                WriteBuffer.STRATEGY
                                // strategy = WriteBuffer.STRATEGY.JUST_WARN;

                                if (w != null) {
                                    size = w.size();
                                    timeout = w.timeout();
                                    //                                    strategy =
                                    // w.strategy();
                                }

                                if (lastRun.get(clz) != null && System.currentTimeMillis() - lastRun.get(clz) > timeout) {
                                    // timeout reached....
                                    runIt(clz);
                                    continue;
                                }

                                if (size > 0 && queued.size() >= size) {
                                    // size reached!
                                    runIt(clz);
                                    continue;
                                }

                                lastRun.putIfAbsent(clz, System.currentTimeMillis());
                            }

                            //                        }
                        } catch (Exception e) {
                            logger.info("Got exception during write buffer handling!", e);
                        }

                        try {
                            if (morphium != null) {
                                if (morphium.getConfig() == null) {
                                    running = false;
                                    break;
                                }

                                stopped.await(morphium.getConfig().writerSettings().getWriteBufferTimeGranularity(), TimeUnit.MILLISECONDS);
                            } else {
                                logger.warn("Morphium not set - assuming timeout of 1sec");
                                stopped.await(1, TimeUnit.SECONDS);
                            }
                        } catch (InterruptedException e) {
                            // Interrupted - check running flag and exit if needed
                        }
                    }

                    // Flush any remaining data on shutdown
                    try {
                        List<Class<?>> remainingClasses = new ArrayList<>(opLog.keySet());
                        for (Class<?> clz : remainingClasses) {
                            List<WriteBufferEntry> remaining = opLog.get(clz);

                            if (remaining != null && !remaining.isEmpty()) {
                                logger.debug("Flushing remaining {} entries for {} on shutdown",
                                    remaining.size(), clz.getSimpleName());
                                runIt(clz);
                            }
                        }
                    } catch (Exception e) {
                        // Driver may already be closed, log and continue
                        logger.debug("Could not flush remaining entries on shutdown: {}", e.getMessage());
                    }
                }

                private void runIt(Class<?> clz) {
                    lastRun.put(clz, System.currentTimeMillis());
                    detachAndFlush(clz);
                }
            };
            housekeeping.setDaemon(true);
            housekeeping.start();
        }

        m.addShutdownListener(m1 -> close());
    }

    @Override
    public <T> void remove(final List<T> lst, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        //        final AsyncOperationCallback<T> callback = c;
        morphium.inc(StatisticKeys.WRITES_CACHED);

        for (final T obj : lst) {
            remove(obj, null, c);
        }
    }

    @Override
    public <T> Map<String, Object> remove(final Query<T> q, boolean multiple, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        // on the calling thread and before the filter is taken: a listener may narrow the query, or veto
        morphium.firePreRemoveEvent(q);
        final Target t = target(q, multipleWithinLimit(q, multiple, "remove"), false, false, false);
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(q.getType(), q.getDB(), q.getCollectionName(), ctx -> {
            DeleteBulkRequest r = ctx.addDeleteBulkRequest();
            r.setQuery(Doc.of(t.filter()));
            r.setMultiple(t.multiple());
            r.setCollation(t.collation());
            morphium.firePostRemoveEvent(q);
        }, c, AsyncOperationType.REMOVE);
        return null;
    }

    @Override
    public <T> void remove(final T o, final String collection, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(o.getClass(), collection, ctx -> {
            Query<?> q = morphium.createQueryFor(o.getClass()).f(morphium.getARHelper().getIdFieldName(o)).eq(morphium.getARHelper().getId(o));

            if (collection != null) {
                q.setCollectionName(collection);
            }
            morphium.firePreRemoveEvent(q);
            DeleteBulkRequest r = ctx.addDeleteBulkRequest();
            //noinspection unchecked
            r.setQuery(Doc.of(q.toQueryObject()));
            //                ctx.addRequest(r);
            morphium.firePostRemoveEvent(q);
        }, c, AsyncOperationType.REMOVE);
    }

    @Override
    public <T> Map<String, Object> remove(final Query<T> q, AsyncOperationCallback<T> c) {
        remove(q, true, c);
        return null;
    }

    @Override
    public <T> Map<String, Object> pushPull(final MorphiumStorageListener.UpdateTypes type, final Query<T> q, final String field, final Object value, final boolean upsert, final boolean multiple,
                                            AsyncOperationCallback<T> c) {
        guardUpsert(q, upsert);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final boolean multi = multipleWithinLimit(q, multiple, "pushPull");
        // MOR-046: marshalled on the calling thread, like MorphiumWriterImpl.pushPull
        final java.lang.reflect.Field target = morphium.getARHelper().getFieldOrNull(q.getType(), field);
        UpdateFieldGuards.guardWriterUpdate(morphium.getARHelper(), q.getType(), target, field, type, value);
        final java.lang.reflect.Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), q.getType(), field);
        final Object marshalledValue = type == MorphiumStorageListener.UpdateTypes.PULL ? morphium.getMapper().marshallUpdatePullOperand(value, enumField) : morphium.getMapper().marshallUpdateElement(value, enumField);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, q.getType());
        final Target t = target(q, multi, upsert, true, false);
        final Map<String, Object> creationTimes = creationTimes(q.getType(), upsert, lastChange.autoValuesEnabled());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(q.getType(), q.getDB(), q.getCollectionName(), ctx -> {
            UpdateBulkRequest r = t.addUpdate(ctx);

            morphium.getCache().clearCacheIfNecessary(q.getType());
            String fld = storedName(q.getType(), field);
            switch (type) {
                case PUSH:
                    morphium.firePreUpdateEvent(q.getType(), MorphiumStorageListener.UpdateTypes.PUSH);
                    r.setCmd(Doc.of("$push", Doc.of(fld, marshalledValue)));
                    morphium.firePostUpdateEvent(q.getType(), MorphiumStorageListener.UpdateTypes.PUSH);
                    break;

                case PULL:
                    morphium.firePreUpdateEvent(q.getType(), MorphiumStorageListener.UpdateTypes.PULL);
                    r.setCmd(Doc.of("$pull", Doc.of(fld, marshalledValue)));
                    morphium.firePostUpdateEvent(q.getType(), MorphiumStorageListener.UpdateTypes.PULL);
                    break;

                case ADD_TO_SET:
                    morphium.firePreUpdateEvent(q.getType(), MorphiumStorageListener.UpdateTypes.ADD_TO_SET);
                    r.setCmd(Doc.of("$addToSet", Doc.of(fld, marshalledValue)));
                    morphium.firePostUpdateEvent(q.getType(), MorphiumStorageListener.UpdateTypes.ADD_TO_SET);
                    break;

                default:
                    throw new IllegalArgumentException("Unsupported push type " + type.name());
            }
            lastChange.applyTo(r.getCmd());
            setOnInsert(r.getCmd(), creationTimes);
            t.seed(r);

        }, c, type.equals(MorphiumStorageListener.UpdateTypes.PUSH) ? AsyncOperationType.PUSH : AsyncOperationType.PULL);
        return null;
    }

    @Override
    public <T> Map<String, Object> pushPullAll(final MorphiumStorageListener.UpdateTypes type, final Query<T> q, final String field, final List<?> value, final boolean upsert, final boolean multiple,
            AsyncOperationCallback<T> c) {
        guardUpsert(q, upsert);
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        if (value == null) {
            throw new IllegalArgumentException("The list of values to " + type.name().toLowerCase() + " must not be null");
        }

        final boolean multi = multipleWithinLimit(q, multiple, "pushPullAll");
        // MOR-046: marshalled on the calling thread, like MorphiumWriterImpl.pushPullAll
        final List<Object> marshalledValues = new ArrayList<>(value.size());

        final java.lang.reflect.Field target = morphium.getARHelper().getFieldOrNull(q.getType(), field);
        UpdateFieldGuards.guardWriterUpdate(morphium.getARHelper(), q.getType(), target, field, type, value);
        final java.lang.reflect.Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), q.getType(), field);

        for (Object o : value) {
            marshalledValues.add(morphium.getMapper().marshallUpdateElement(o, enumField));
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, q.getType());
        final Target t = target(q, multi, upsert, true, false);
        final Map<String, Object> creationTimes = creationTimes(q.getType(), upsert, lastChange.autoValuesEnabled());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(q.getType(), q.getDB(), q.getCollectionName(), ctx -> {
            morphium.getCache().clearCacheIfNecessary(q.getType());
            String fld = storedName(q.getType(), field);
            morphium.firePreUpdateEvent(q.getType(), type);
            // one request with all elements, as the direct writer sends it, also for an empty list
            Doc cmd = switch (type) {
                case PULL -> Doc.of("$pullAll", Doc.of(fld, marshalledValues));
                case PUSH -> Doc.of("$push", Doc.of(fld, Doc.of("$each", marshalledValues)));
                case ADD_TO_SET -> Doc.of("$addToSet", Doc.of(fld, Doc.of("$each", marshalledValues)));
                default -> throw new IllegalArgumentException("Unsupported operation " + type.name());
            };
            UpdateBulkRequest r = t.addUpdate(ctx);
            r.setCmd(cmd);
            lastChange.applyTo(r.getCmd());
            setOnInsert(r.getCmd(), creationTimes);
            t.seed(r);
            morphium.firePostUpdateEvent(q.getType(), type);
        }, c, type.equals(MorphiumStorageListener.UpdateTypes.PULL) ? AsyncOperationType.PULL : AsyncOperationType.PUSH);
        return null;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> void unset(final T obj, final String collection, final String field, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, obj.getClass());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(obj.getClass(), collection, ctx -> {
            //                directWriter.set(toSet, collection, field, value, upsert,
            // multiple, callback);
            Query q = morphium.createQueryFor(obj.getClass()).f(morphium.getARHelper().getIdFieldName(obj)).eq(morphium.getARHelper().getId(obj));

            if (collection != null) {
                q.setCollectionName(collection);
            }
            UpdateBulkRequest wr = ctx.addUpdateBulkRequest();
            //noinspection unchecked
            wr.setQuery(Doc.of(q.toQueryObject()));
            wr.setMultiple(false);
            wr.setUpsert(false);
            String fld = storedName(obj.getClass(), field);
            wr.setCmd(Doc.of("$unset", Doc.of(fld, "")));
            lastChange.applyTo(wr.getCmd());
            morphium.getCache().clearCacheIfNecessary(obj.getClass());
            //                ctx.addRequest(wr);
        }, c, AsyncOperationType.UNSET);
    }

    @Override
    public <T> Map<String, Object> unset(final Query<T> query, final String field, final boolean multiple, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final Target t = target(query, multipleWithinLimit(query, multiple, "unset"), false, false, false);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(query.getType(), query.getDB(), query.getCollectionName(), ctx -> {
            //                directWriter.set(toSet, collection, field, value, upsert,
            // multiple, callback);
            morphium.firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.UNSET);
            UpdateBulkRequest wr = t.addUpdate(ctx);
            String fld = storedName(query.getType(), field);
            wr.setCmd(Doc.of("$unset", Doc.of(fld, "")));
            lastChange.applyTo(wr.getCmd());
            //                ctx.addRequest(wr);
            morphium.getCache().clearCacheIfNecessary(query.getType());
            morphium.firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.UNSET);
        }, c, AsyncOperationType.UNSET);
        return null;
    }

    @SuppressWarnings("CommentedOutCode")
    @Override
    public <T> Map<String, Object> unset(final Query<T> query, AsyncOperationCallback<T> c, final boolean multiple, final String... fields) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        final Target t = target(query, multipleWithinLimit(query, multiple, "unset"), false, false, false);
        final String[] names = fields.clone();
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        morphium.inc(StatisticKeys.WRITES_CACHED);
        addToWriteQueue(query.getType(), query.getDB(), query.getCollectionName(), ctx -> {
            //                directWriter.set(toSet, collection, field, value, upsert,
            // multiple, callback);
            morphium.firePreUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.UNSET);
            UpdateBulkRequest wr = t.addUpdate(ctx);
            Doc unset = new Doc();
            wr.setCmd(Doc.of("$unset", unset));
            //                ctx.addRequest(wr);

            //                BulkRequestWrapper wr = ctx.addFind(query);
            for (String f : names) {
                String fld = storedName(query.getType(), f);
                unset.put(fld, "");
            }
            lastChange.applyTo(wr.getCmd());
            morphium.getCache().clearCacheIfNecessary(query.getType());
            morphium.firePostUpdateEvent(query.getType(), MorphiumStorageListener.UpdateTypes.UNSET);
        }, c, AsyncOperationType.UNSET);
        return null;
    }

    @Override
    public <T> Map<String, Object> unset(final Query<T> query, AsyncOperationCallback<T> c, final boolean multiple, final Enum... fields) {
        String[] flds = new String[fields.length];
        int i = 0;

        for (Enum e : fields) {
            flds[i++] = e.name();
        }

        unset(query, c, multiple, flds);
        return null;
    }

    /**
     * The drop is buffered with the writes of its class: in the flush, the writes queued before it for the same collection run first, then the drop, then the later
     * ones. It runs on the flushing thread, also if earlier writes failed, and the callback is called once, after it.
     * <p>
     * The order does not cover writes of another class into the same collection, entities with {@code @Version} (they are not buffered) or a flush that runs on another
     * thread at the same time. A full buffer with the strategy {@code WRITE_NEW}, {@code IGNORE_NEW} or {@code DEL_OLD} can overtake or discard operations, the drop
     * included.
     */
    @Override
    public <T> void dropCollection(final Class<T> cls, final String collection, AsyncOperationCallback<T> c) {
        if (c == null) {
            c = new AsyncOpAdapter<>();
        }

        morphium.inc(StatisticKeys.WRITES_CACHED);
        // without a callback the direct writer runs on the calling thread and throws
        DropOp drop = ctx -> directWriter.dropCollection(cls, collection, null);
        addToWriteQueue(cls, collection, drop, c, AsyncOperationType.REMOVE);
    }

    @SuppressWarnings("unused")
    public <T> void ensureIndex(final Class<T> cls, final String collection, final Map<String, Object> index, AsyncOperationCallback<T> c) {
        createIndex(cls, collection, IndexDescription.fromMaps(index, null), c);
    }

    @Override
    public <T> void createIndex(final Class<T> cls, final String collection, final IndexDescription index, AsyncOperationCallback<T> c) {
        // Index creation is a schema operation; buffering it can deadlock under load (it may enqueue work
        // that in turn needs writer threads to progress, while tests wait for the buffer to drain).
        // Run it directly through the underlying writer.
        directWriter.createIndex(cls, collection, index, c);
    }

    @Override
    public int writeBufferCount() {
        int cnt = 0;

        //        synchronized (opLog) {
        for (List<WriteBufferEntry> lst : opLog.values()) {
            cnt += lst.size();
        }

        //        }
        // opLog first, the in-flight counter second - see detachAndFlush
        return cnt + inFlight.get();
    }

    @Override
    public <T> void store(final List<T> lst, AsyncOperationCallback<T> c) {
        store(lst, null, c);
    }

    @Override
    public void flush() {
        List<Class<?>> localBuffer = new ArrayList<>(opLog.keySet());

        for (Class<?> clz : localBuffer) {
            // Atomically take ownership of the queue for this class.
            // ConcurrentHashMap.remove() is atomic: if two threads call flush()
            // concurrently (e.g. explicit saveList flush + background housekeeping thread),
            // only one will receive the list — the other gets null and skips.
            // This prevents both threads from processing the same entries and causing
            // duplicate-key errors on insert.
            detachAndFlush(clz);
        }
    }

    @Override
    public void flush(Class type) {
        detachAndFlush(type);
    }

    @Override
    public void onShutdown(Morphium m) {
        logger.debug("Stopping housekeeping thread");
        running = false;
        flush();
    }

    @Override
    public void setMaximumQueingTries(int n) {
        directWriter.setMaximumQueingTries(n);
    }

    @Override
    public void setPauseBetweenTries(int p) {
        directWriter.setPauseBetweenTries(p);
    }

    private interface BufferedBulkOp {
        void queue(BulkRequestContext ctx);
    }

    /** marks the entry of a drop; it gets no bulk context */
    private interface DropOp extends BufferedBulkOp {
    }

    private record Namespace(String database, String collection) {
    }

    private static class WriteBufferEntry {
        private final String database;
        private final String collection;
        private BufferedBulkOp toRun;
        private AsyncOperationCallback cb;
        private AsyncOperationType type;
        private long timestamp;
        private Class entityType;
        private volatile Throwable failure;

        private WriteBufferEntry(Class entitiyType, String database, String collectionName, BufferedBulkOp toRun, long timestamp, AsyncOperationCallback c, AsyncOperationType t) {
            this.toRun = toRun;
            this.timestamp = timestamp;
            this.cb = c;
            this.type = t;
            this.entityType = entitiyType;
            this.collection = collectionName;
            this.database = database;
        }

        public String getDatabase() {
            return database;
        }

        private boolean isDrop() {
            return toRun instanceof DropOp;
        }

        private Namespace getNamespace() {
            return new Namespace(database, collection);
        }

        public String getCollectionName() {
            return collection;
        }

        public Class getEntityType() {
            return entityType;
        }

        @SuppressWarnings("unused")
        public void setEntityType(Class entityType) {
            this.entityType = entityType;
        }

        public AsyncOperationType getType() {
            return type;
        }

        @SuppressWarnings("unused")
        public void setType(AsyncOperationType type) {
            this.type = type;
        }

        public AsyncOperationCallback getCb() {
            return cb;
        }

        @SuppressWarnings("unused")
        public void setCb(AsyncOperationCallback cb) {
            this.cb = cb;
        }

        public BufferedBulkOp getToRun() {
            return toRun;
        }

        private boolean isFailed() {
            return failure != null;
        }

        private void markFailed(Throwable failure) {
            this.failure = failure;
        }

        @SuppressWarnings("unused")
        public void setToRun(BufferedBulkOp toRun) {
            this.toRun = toRun;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @SuppressWarnings("unused")
        public void setTimestamp(long timestamp) {
            this.timestamp = timestamp;
        }
    }

    @Override
    public <T> void set(T toSet, String collection, Map<String, Object> values, boolean upsert, AsyncOperationCallback<T> callback) {
        @SuppressWarnings("unchecked")
        Query<T> id = morphium.createQueryFor((Class<T>) toSet.getClass()).f("_id").eq(morphium.getId(toSet));

        if (collection != null) {
            id.setCollectionName(collection);
        }

        set(id, values, upsert, false, callback);
    }

    private static class AsyncOpAdapter<T> implements AsyncOperationCallback<T> {

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<T> q, long duration, List<T> result, T entity, Object... param) {
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<T> q, long duration, String error, Throwable t, T entity, Object... param) {
        }
    }

    @Override
    public <T> List<FailedStore<T>> storeList(List<T> lst, String collectionName, boolean continueOnError) {
        return directWriter.storeList(lst, collectionName, continueOnError);
    }

    @Override
    public <T> Map<String, Object> explainRemove(ExplainVerbosity verbosity, T o, String Collection) {
        return directWriter.explainRemove(verbosity, o, Collection);
    }

    @Override
    public <T> Map<String, Object> explainRemove(ExplainVerbosity verbosity, Query<T> q) {
        return directWriter.explainRemove(verbosity, q);
    }
}
