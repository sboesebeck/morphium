package de.caluga.morphium.writer;

import de.caluga.morphium.RecordEntityGuard;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.MorphiumException;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import org.bson.types.ObjectId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.json.JsonParser;

import de.caluga.morphium.Collation;
import de.caluga.morphium.FailedStore;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageListener;
import de.caluga.morphium.ShutdownListener;
import de.caluga.morphium.StatisticKeys;
import de.caluga.morphium.Utils;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.VersionMismatchException;
import de.caluga.morphium.annotations.AdditionalData;
import de.caluga.morphium.annotations.Capped;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.CommandStatus;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.WriteReplyErrors;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.StoredForms;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.UpdateFieldGuards;

/**
 * User: Stephan Bösebeck Date: 30.08.12 Time: 14:38
 *
 * <p>
 * default writer implementation - uses a ThreadPoolExecutor for execution of
 * asynchornous calls
 * maximum Threads are limited to 0.9* MaxConnections configured in
 * MorphiumConfig
 *
 * @see MorphiumWriter
 */
@SuppressWarnings({"ConstantConditions", "unchecked", "ConfusingArgumentToVarargsMethod", "WeakerAccess"})
public class MorphiumWriterImpl implements MorphiumWriter, ShutdownListener {
    private static final Logger logger = LoggerFactory.getLogger(MorphiumWriterImpl.class);
    private Morphium morphium;
    /** how often a write with a limit reads further ids, if documents stopped matching between the read and the write */
    private static final int MAX_ID_ROUNDS = 10;
    /** no further ids are read beyond this: the $nin of the tried ones would grow towards the BSON limit and fail a write that was done */
    private static final int MAX_TRIED_IDS = 10_000;
    private int maximumRetries = 10;
    private int pause = 250;

    /**
     * Result of classifying a single entity for store operations.
     * Determines whether the entity should be inserted (new) or updated (existing),
     * and whether it requires versioned (optimistic locking) update handling.
     *
     * @param entity         the resolved (unwrapped) entity reference
     * @param type           the real entity class
     * @param isNew          true if the entity should be inserted, false for update
     * @param isVersioned    true if the entity has a @Version field and is not new
     * @param originalIndex  the entity's position in the original input list
     */
    private record ClassifiedEntity(Object entity, Class<?> type, boolean isNew,
                                     boolean isVersioned, int originalIndex) {
    }
    private ThreadPoolExecutor executor = null;

    @Override
    public void setMaximumQueingTries(int n) {
        maximumRetries = n;
    }

    @Override
    public void setPauseBetweenTries(int p) {
        pause = p;
    }

    @SuppressWarnings("CommentedOutCode")
    @Override
    public void setMorphium(Morphium m) {
        morphium = m;

        if (m != null) {
            // BlockingQueue<Runnable> queue = new LinkedBlockingQueue<Runnable>() {
            //     @Override
            //     public boolean offer(Runnable e) {
            //         /*
            //          * Offer it to the queue if there is 0 items already queued, else
            //          * return false so the TPE will add another thread. If we return false
            //          * and max threads have been reached then the RejectedExecutionHandler
            //          * will be called which will do the put into the queue.
            //          */
            //         int poolSize = executor.getPoolSize();
            //         int maximumPoolSize = executor.getMaximumPoolSize();
            //
            //         if (poolSize >= maximumPoolSize || poolSize > executor.getActiveCount()) {
            //             return super.offer(e);
            //         } else {
            //             return false;
            //         }
            //     }
            // };
            int core = m.getConfig().connectionSettings().getMaxConnections() / 2;

            if (core <= 1) {
                core = 1;
            }

            int max = m.getConfig().connectionSettings().getMaxConnections() * m.getConfig().writerSettings().getThreadConnectionMultiplier();

            if (max <= core) {
                max = 2 * core;
            }

            executor = new ThreadPoolExecutor(
                            core,
                            max,
                            60L,
                            TimeUnit.SECONDS,
                            new LinkedBlockingQueue<>(),
                            Thread.ofPlatform().name("writer-", 0).factory()
            );
            // new ThreadPoolExecutor(core, max, 60L, TimeUnit.SECONDS, queue);
            // executor.setRejectedExecutionHandler((r, executor)-> {
            //     try {
            //         /*
            //          * This does the actual put into the queue. Once the max threads
            //          * have been reached, the tasks will then queue up.
            //          */
            //         executor.getQueue().put(r);
            //     } catch (InterruptedException e) {
            //         Thread.currentThread().interrupt();
            //     }
            // });
            // executor.setRejectedExecutionHandler(new RejectedExecutionHandler() {
            // @Override
            // public void rejectedExecution(Runnable r, ThreadPoolExecutor executor)
            // {
            // logger.warn("Could not schedule...");
            // }
            // });
            // executor.setThreadFactory(new ThreadFactory() {
            //     private final AtomicInteger num = new AtomicInteger(1);
            //     @Override
            //     public Thread newThread(Runnable r) {
            //         Thread ret = new Thread(r, "writer " + num);
            //         num.set(num.get() + 1);
            //         ret.setDaemon(true);
            //         return ret;
            //     }
            // });
            m.addShutdownListener(this);
        }
    }

    public void close() {
        if (executor != null) {
            // Use graceful shutdown to allow pending writes to complete
            // instead of shutdownNow() which interrupts in-flight I/O operations
            executor.shutdown();
            try {
                // Wait for pending writes to complete
                if (!executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)) {
                    logger.warn("Writer executor did not terminate in 10 seconds, forcing shutdown");
                    executor.shutdownNow();
                    if (!executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                        logger.warn("Writer executor did not terminate after forced shutdown");
                    }
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public <T> void insert(List<T> lst, AsyncOperationCallback<T> callback) {
        insert(lst, null, callback);
    }

    /**
     * Initialise the @Version field to 1L for new entities.
     * Validates that the annotated field is of type long/Long.
     */
    private void initVersionFieldForInsert(Object entity) {
        Class<?> type = morphium.getARHelper().getRealClass(entity.getClass());
        List<String> vFields = morphium.getARHelper().getFields(type, Version.class);
        if (vFields.isEmpty()) {
            return;
        }
        String vField = vFields.get(0);
        Field f = morphium.getARHelper().getField(type, vField);
        if (f != null && f.getType() != long.class && f.getType() != Long.class) {
            throw new IllegalArgumentException("@Version field '" + vField + "' on " + type.getName()
                    + " must be of type long or Long, but is " + f.getType().getName());
        }
        morphium.getARHelper().setValue(entity, 1L, vField);
    }


    private void setIdIfNull(Object record) throws IllegalAccessException {
        Field idf = morphium.getARHelper().getIdField(record);

        if (idf.get(record) != null) {
            return;
        }

        if (idf.get(record) == null && idf.getType().equals(MorphiumId.class)) {
            idf.set(record, new MorphiumId());
        } else if (idf.get(record) == null && idf.getType().equals(ObjectId.class)) {
            idf.set(record, new ObjectId());
        } else if (idf.get(record) == null && idf.getType().equals(String.class)) {
            idf.set(record, new MorphiumId().toString());
        } else if (idf.getType().isAssignableFrom(MorphiumId.class)) {
            idf.set(record, new MorphiumId());
        } else {
            throw new IllegalArgumentException("Cannot set ID of non-ID-Type");
        }
    }

    @Override
    public <T> void insert(List<T> lst, String cn, AsyncOperationCallback<T> callback) {
        RecordEntityGuard.checkWrite(morphium, lst);

        if (!lst.isEmpty()) {
            WriterTask r = new WriterTask() {
                private AsyncOperationCallback<T> callback;
                @Override
                public void setCallback(AsyncOperationCallback cb) {
                    callback = cb;
                }
                @SuppressWarnings("CommentedOutCode")
                @Override
                public void run() {
                    // Skip if morphium is closed
                    if (morphium.getConfig() == null || morphium.getDriver() == null) {
                        logger.debug("Skipping async insert - morphium is closed");
                        return;
                    }
                    var allStart = System.currentTimeMillis();

                    try {

                        Map<Class, List<T>> elementsByType = new HashMap<>();
                        for (var o : lst) {
                            elementsByType.putIfAbsent(o.getClass(), new ArrayList<T>());
                            elementsByType.get(o.getClass()).add(o);
                        }

                        for (var entry : elementsByType.entrySet()) {

                            String collectionName = cn != null ? cn : morphium.getMapper().getCollectionName(entry.getKey());

                            if (entry.getValue() == null || entry.getValue().isEmpty()) {
                                continue;
                            }

                            if (collectionName == null) {
                                collectionName = morphium.getMapper().getCollectionName(entry.getValue().get(0).getClass());
                            }

                            List<Map<String, Object>> dbLst = new ArrayList<>();
                            WriteConcern wc = morphium.getWriteConcernForClass(entry.getValue().get(0).getClass());
                            // MOR-188: one entry per instance, in list order; equal instances are not one entry
                            Map<Object, Boolean> isNew = new IdentityOrderMap<>();

                            if (morphium.isAutoValuesEnabledForThread()) {
                                try {
                                    morphium.setAutoValuesBatch(entry.getValue());
                                } catch (IllegalAccessException e) {
                                    throw new RuntimeException("could not set @AutoSequence values!", e);
                                }
                            }

                            for (Object o : entry.getValue()) {
                                // MOR-193: an insert always creates, also when the caller preset the id;
                                // setAutoValues only runs for its side effects, its "new" answer is about the id
                                if (morphium.isAutoValuesEnabledForThread()) {
                                    try {
                                        morphium.setAutoValues(o);
                                    } catch (IllegalAccessException e) {
                                        throw new RuntimeException("could not set auto variable!", e);
                                    }
                                }

                                isNew.put(o, true);

                                // INSERT: initialise @Version field to 1L before serialisation
                                initVersionFieldForInsert(o);

                                try {
                                    setIdIfNull(o);
                                } catch (IllegalAccessException e) {
                                    throw new MorphiumException(e);
                                }

                                morphium.inc(StatisticKeys.WRITES);
                            }
                            checkIndexAndCaps(entry.getKey(), collectionName, callback);
                            long start = System.currentTimeMillis();
                            // int cnt = 0;
                            morphium.firePreStore(isNew);

                            for (Object o : entry.getValue()) {
                                dbLst.add(morphium.getMapper().serialize(o));
                            }
                            // long dur = System.currentTimeMillis() - start;
                            // WriteAccessType.BULK_UPDATE);
                            // start = System.currentTimeMillis();
                            InsertMongoCommand settings = null;
                            MongoConnection con = null;

                            try {
                                while (dbLst.size() != 0) {
                                    con = morphium.getDriver().getPrimaryConnection(wc);
                                    settings = new InsertMongoCommand(con).setDb(morphium.getDatabase()).setColl(collectionName).setOrdered(false)
                                    // .setBypassDocumentValidation(true)
                                    ;

                                    if (dbLst.size() > morphium.getConfig().getCursorBatchSize()) {
                                        settings.setDocuments(dbLst.subList(0, morphium.getConfig().getCursorBatchSize()));
                                        dbLst = dbLst.subList(morphium.getConfig().getCursorBatchSize(), dbLst.size());
                                    } else {
                                        settings.setDocuments(dbLst);
                                        dbLst = new ArrayList<>();
                                    }

                                    if (wc != null) {
                                        settings.setWriteConcern(wc.asMap());
                                    }

                                    var writeResult = settings.execute();
                                    settings.releaseConnection();
                                    settings = null;
                                    con = null;
                                }
                            } finally {
                                if (settings != null) {
                                    settings.releaseConnection();
                                } else if (con != null) {
                                    morphium.getDriver().releaseConnection(con);
                                }
                            }
                            // dur = System.currentTimeMillis() - start;
                            List<Class> cleared = new ArrayList<>();

                            for (Object o : entry.getValue()) {
                                if (cleared.contains(o.getClass())) {
                                    continue;
                                }

                                cleared.add(o.getClass());
                                var cache = morphium.getCache();
                                if (cache != null) {
                                    cache.clearCacheIfNecessary(o.getClass());
                                }
                            }
                            if (morphium.getConfig() != null) {
                                morphium.firePostStore(isNew);
                            }

                        }

                        // MOR-193: once per call, with the whole list, not once per entity class
                        if (callback != null) {
                            callback.onOperationSucceeded(AsyncOperationType.WRITE, null, System.currentTimeMillis() - allStart, null, null, lst);
                        }
                    } catch (Exception e) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                }
            };
            submitAndBlockIfNecessary(callback, r);
        }
    }

    @Override
    public <T> void insert(final T obj, final String collection, AsyncOperationCallback<T> callback) {
        if (obj instanceof List) {
            insert((List) obj, collection, callback);
            return;
        }

        insert(Arrays.asList(obj), collection, callback);
    }

    /**
     * whether the database of a query is another one than the configured one. Index and capped creation work on the configured database only, so a write of
     * such a query does without them.
     */
    private boolean isForeignDatabase(String db) {
        return !db.equals(getDbName());
    }

    private <T> void checkIndexAndCaps(Class type, String coll, AsyncOperationCallback<T> callback) throws MorphiumDriverException {
        if (coll == null) {
            coll = morphium.getMapper().getCollectionName(type);
        }

        if (morphium == null || morphium.getConfig() == null) {
            return;    //happens during shutdonw
        }

        if (morphium.getConfig().collectionCheckSettings().getCappedCheck().equals(CappedCheck.CREATE_ON_WRITE_NEW_COL) && !morphium.getDriver().isTransactionInProgress() && !morphium.getDriver().exists(getDbName(), coll)) {
            createCollectionWithEntityOptions(morphium, type, coll);

            if (morphium.getConfig().collectionCheckSettings().getIndexCheck().equals(IndexCheck.CREATE_ON_WRITE_NEW_COL)) {
                morphium.ensureIndicesFor(type, coll, callback);
            }
        }

        if (morphium.getConfig().collectionCheckSettings().getIndexCheck().equals(IndexCheck.CREATE_ON_WRITE_NEW_COL) && !morphium.getDriver().isTransactionInProgress() && !morphium.getDriver().exists(getDbName(), coll)) {
            morphium.ensureIndicesFor(type, coll, callback);
        }
    }

    /**
     * @param obj - object to store
     */
    @Override
    public <T> void store(final T obj, final String collection, AsyncOperationCallback<T> callback) {
        if (obj instanceof List) {
            store((List) obj, collection, callback);
            return;
        }

        store(Arrays.asList(obj), collection, callback);
    }

    private void checkViolations(Exception e) {
        if (e instanceof RuntimeException) {
            if (e.getClass().getName().equals("javax.validation.ConstraintViolationException")) {
                // using reflection to get fields etc... in order to remove strong dependency
                try {
                    Method m = e.getClass().getMethod("getConstraintViolations");
                    Set violations = (Set) m.invoke(e);

                    for (Object v : violations) {
                        m = v.getClass().getMethod("getMessage");
                        String msg = (String) m.invoke(v);
                        m = v.getClass().getMethod("getRootBean");
                        Object bean = m.invoke(v);
                        String s = Utils.toJsonString(bean);
                        String type = bean.getClass().getName();
                        m = v.getClass().getMethod("getInvalidValue");
                        Object invalidValue = m.invoke(v);
                        m = v.getClass().getMethod("getPropertyPath");
                        Iterable<?> pth = (Iterable<?>) m.invoke(v);
                        StringBuilder stringBuilder = new StringBuilder();

                        for (Object p : pth) {
                            m = p.getClass().getMethod("getName");
                            String name = (String) m.invoke(p);
                            stringBuilder.append(".");
                            stringBuilder.append(name);
                        }

                        logger.error("Validation of " + type + " failed: " + msg + " - Invalid Value: " + invalidValue + " for path: " + stringBuilder + "\n Tried to store: " + s);
                    }
                } catch (Exception e1) {
                    logger.error("Could not get more information about validation error ", e1);
                }
            }
        }
    }

    /**
     * Stores all entities in the given list. New entities (no ID or version == 0) are inserted;
     * existing entities are updated. For entities annotated with {@code @Version}, optimistic
     * locking is enforced: each update is conditioned on the current version matching the
     * database value, and the version is incremented on success.
     *
     * <p><strong>Partial-commit behaviour for versioned entities:</strong> Updates are executed
     * sequentially. If a {@link VersionMismatchException} is thrown for entity {@code N},
     * entities {@code 0..N-1} have <em>already been committed</em> to the database and their
     * in-memory version fields have already been incremented. The caller is responsible for
     * handling this partial-commit state (e.g., by re-reading stale entities and retrying).</p>
     *
     * <p><strong>Post store calls (MOR-188):</strong> an entity gets one post store call (listeners and
     * {@code @PostStore}) when its write is known to have succeeded, with the entity and with the isNew of
     * its pre store call: a versioned update right after its update, the existing entities of a class after
     * each update command that was not rejected (a class with more entities than the cursor batch size is
     * written in several commands, one reply each), the new entities of a class after their insert, which
     * is one command, returned without a rejection. An entity whose write failed or was not reached gets
     * none. The reply of a rejected command is not read per document, so no entity of that command gets a
     * call, although the documents before the rejected one may be applied.
     * {@code callback.onOperationSucceeded} is called once, after all writes and all post store calls.</p>
     *
     * @param lst      the entities to store
     * @param cln      optional collection name override (may be {@code null})
     * @param callback optional async callback (may be {@code null} for synchronous execution)
     * @param <T>      entity type
     * @throws VersionMismatchException if a versioned entity's current version does not match
     *                                  the database value (concurrent modification detected)
     */
    @Override
    public <T> void store(final List<T> lst, String cln, AsyncOperationCallback<T> callback) {
        RecordEntityGuard.checkWrite(morphium, lst);

        if (!lst.isEmpty()) {
            WriterTask r = new WriterTask() {
                private AsyncOperationCallback<T> callback;
                @Override
                public void setCallback(AsyncOperationCallback cb) {
                    callback = cb;
                }
                @SuppressWarnings("CommentedOutCode")
                @Override
                public void run() {
                    long allStart = System.currentTimeMillis();

                    try {
                        //
                        Map<Class, List<Map<String, Object>>> toUpdate = new HashMap<>();
                        Map<Class, List<Map<String, Object>>> newElementsToInsert = new HashMap<>();
                        Map<Class, List<Object>> toVersionedUpdate = new HashMap<>();
                        // MOR-188: the entities of toUpdate and newElementsToInsert, for the post store calls
                        Map<Class, List<Object>> toUpdateEntities = new HashMap<>();
                        Map<Class, List<Object>> newEntities = new HashMap<>();

                        if (morphium.isAutoValuesEnabledForThread()) {
                            try {
                                morphium.setAutoValuesBatch(lst);
                            } catch (IllegalAccessException e) {
                                throw new RuntimeException("could not set @AutoSequence values!", e);
                            }
                        }

                        List<ClassifiedEntity> classified = classifyEntities(lst);
                        for (ClassifiedEntity ce : classified) {
                            if (ce.isNew()) {
                                newElementsToInsert.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>())
                                    .add(morphium.getMapper().serialize(ce.entity()));
                                newEntities.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>()).add(ce.entity());
                            } else if (ce.isVersioned()) {
                                toVersionedUpdate.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>())
                                    .add(ce.entity());
                            } else {
                                toUpdate.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>())
                                    .add(morphium.getMapper().serialize(ce.entity()));
                                toUpdateEntities.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>()).add(ce.entity());
                            }
                        }
                        // Process versioned updates with optimistic locking — BATCHED
                        for (Map.Entry<Class, List<Object>> es : toVersionedUpdate.entrySet()) {
                            Class c = es.getKey();
                            List<String> vFields = morphium.getARHelper().getFields(c, Version.class);
                            if (vFields.isEmpty()) {
                                continue; // defensive: should not happen — class was added because vFields was non-empty
                            }
                            String javaVersionField = vFields.get(0);
                            Field versionField = morphium.getARHelper().getField(c, javaVersionField);
                            if (versionField != null && versionField.getType() != long.class && versionField.getType() != Long.class) {
                                throw new IllegalArgumentException("@Version field '" + javaVersionField + "' on " + c.getName()
                                        + " must be of type long or Long, but is " + versionField.getType().getName());
                            }
                            String mongoVersionField = morphium.getARHelper().getMongoFieldName(c, javaVersionField);
                            WriteConcern wc = morphium.getWriteConcernForClass(c);
                            String coll = cln != null ? cln : morphium.getMapper().getCollectionName(c);
                            checkIndexAndCaps(c, coll, callback);

                            List<Object> entities = es.getValue();

                            // Execute in chunks of cursorBatchSize.
                            // Each entity's conditional update is issued individually but all
                            // share a single connection per chunk to reduce pool overhead.
                            // True batching (N updates in one wire message) is not possible because
                            // MongoDB only returns aggregate matched counts — per-entity conflict
                            // detection would be impossible (a conditional update that matches zero
                            // documents is not an error from MongoDB's perspective, so writeErrors
                            // does not report it, and the aggregate 'n' cannot identify which
                            // specific entity had a version conflict).
                            int batchSize = Math.max(1, morphium.getConfig().getCursorBatchSize());
                            for (int offset = 0; offset < entities.size(); ) {
                                int end = Math.min(offset + batchSize, entities.size());

                                MongoConnection con = null;
                                try {
                                    con = morphium.getDriver().getPrimaryConnection(wc);
                                    for (int i = offset; i < end; i++) {
                                        Object entity = entities.get(i);
                                        Object entityId = morphium.getId(entity);
                                        Object rawVersion = morphium.getARHelper().getValue(entity, javaVersionField);
                                        long currentVersion = rawVersion instanceof Number n ? n.longValue() : 0L;

                                        Map<String, Object> serialized = new LinkedHashMap<>(morphium.getMapper().serialize(entity));
                                        serialized.remove("_id");
                                        serialized.remove(mongoVersionField);

                                        // IMPORTANT: Use $and so that InMemoryDriver checks both conditions.
                                        // A flat multi-field map would only check _id in InMemoryDriver.
                                        Map<String, Object> filter = Doc.of("$and", List.of(
                                            Doc.of("_id", entityId),
                                            Doc.of(mongoVersionField, currentVersion)));
                                        Map<String, Object> updateDoc = Doc.of(
                                            "$set", serialized,
                                            "$inc", Doc.of(mongoVersionField, 1L));

                                        UpdateMongoCommand upd = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false)
                                            .setDb(morphium.getConfig().connectionSettings().getDatabase())
                                            .setColl(coll);
                                        if (wc != null) {
                                            upd.setWriteConcern(wc.asMap());
                                        }
                                        upd.addUpdate(filter, updateDoc, null, false, false, null, null, null);

                                        Map<String, Object> result;

                                        try {
                                            result = upd.execute();
                                        } finally {
                                            // WriteMongoCommand.execute() may swap the connection on retries
                                            // (e.g. "not primary" errors), also when it throws in the end: the
                                            // finally block and the next loop iteration need the current one
                                            con = upd.getConnection();
                                        }

                                        MorphiumDriverException rejected = entityRejectionOf(coll, result);

                                        if (rejected != null) {
                                            // a unique index violation is not a version mismatch (n is 0 in the reply of a rejected statement)
                                            throw rejected;
                                        }

                                        int matched = result.get("n") instanceof Number n ? n.intValue() : 0;

                                        if (matched == 0) {
                                            throw new VersionMismatchException(entityId, currentVersion);
                                        }
                                        morphium.getARHelper().setValue(entity, currentVersion + 1L, javaVersionField);
                                        morphium.firePostStore(entity, false);
                                    }
                                } finally {
                                    if (con != null) {
                                        morphium.getDriver().releaseConnection(con);
                                    }
                                }
                                offset = end;
                            }

                            var cache = morphium.getCache();
                            if (cache != null) {
                                cache.clearCacheIfNecessary(c);
                            }
                        }
                        for (Map.Entry<Class, List<Map<String, Object>>> es : toUpdate.entrySet()) {
                            Class c = es.getKey();
                            // bulk insert... check if something already exists
                            WriteConcern wc = morphium.getWriteConcernForClass(c);
                            String coll = cln != null ? cln : morphium.getMapper().getCollectionName(c);
                            checkIndexAndCaps(c, coll, callback);
                            long start = System.currentTimeMillis();
                            List<Map<String, Object>> lst = new ArrayList<>();
                            lst.addAll(es.getValue());
                            MongoConnection con = null;
                            StoreMongoCommand settings = null;
                            List<Object> chunkEntities = toUpdateEntities.getOrDefault(c, List.of()); // same order as the documents
                            int offset = 0; // position of the first document of the current chunk in chunkEntities

                            try {
                                con = morphium.getDriver().getPrimaryConnection(wc);
                                while (!lst.isEmpty()) {
                                    settings = new StoreMongoCommand(con).setRaiseOnWriteErrors(false).setDb(morphium.getConfig().connectionSettings().getDatabase()).setColl(coll);
                                    int remaining = lst.size();

                                    if (lst.size() > morphium.getConfig().getCursorBatchSize()) {
                                        settings.setDocuments(lst.subList(0, morphium.getConfig().getCursorBatchSize()));
                                        lst = lst.subList(morphium.getConfig().getCursorBatchSize(), lst.size());
                                    } else {
                                        settings.setDocuments(lst);
                                        lst = new ArrayList<>();
                                    }

                                    if (wc != null) {
                                        settings.setWriteConcern(wc.asMap());
                                    }

                                    Map<String, Object> ret = settings.execute();
                                    // Track potential connection swap from retry logic
                                    con = settings.getConnection();
                                    MorphiumDriverException rejected = entityRejectionOf(coll, ret);

                                    if (rejected != null) {
                                        // MOR-064: the update of an existing entity was rejected (unique index, ...); the documents before it may be applied
                                        var rejectedCache = morphium.getCache();

                                        if (rejectedCache != null) {
                                            rejectedCache.clearCacheIfNecessary(c);
                                        }

                                        throw rejected;
                                    }

                                    var cache = morphium.getCache();
                                    if (cache != null) {
                                        cache.clearCacheIfNecessary(c);
                                    }

                                    // MOR-188: this chunk was not rejected, its entities are written and keep their call when a later chunk fails;
                                    // the entity, not the serialized map, and not as new
                                    int chunkSize = remaining - lst.size();

                                    for (int i = offset; i < offset + chunkSize && i < chunkEntities.size(); i++) {
                                        morphium.firePostStore(chunkEntities.get(i), false);
                                    }

                                    offset += chunkSize;
                                }

                                long dur = System.currentTimeMillis() - start;
                                // bulk insert
                                // morphium.fireProfilingWriteEvent(
                                // c,
                                // toUpdate,
                                // dur,
                                // true,
                                // WriteAccessType.BULK_INSERT);
                                // null because key changed => mongo _id
                            } finally {
                                if (settings != null) {
                                    settings.releaseConnection();
                                } else if (con != null) {
                                    morphium.getDriver().releaseConnection(con);
                                }
                            }
                        }
                        for (Map.Entry<Class, List<Map<String, Object>>> es : newElementsToInsert.entrySet()) {
                            Class c = es.getKey();
                            // bulk insert... check if something already exists
                            WriteConcern wc = morphium.getWriteConcernForClass(c);
                            String coll = cln != null ? cln : morphium.getMapper().getCollectionName(c);
                            // if
                            // (morphium.getConfig().isAutoIndexAndCappedCreationOnWrite()
                            // &&
                            // !morphium.getDriver().getConnection().exists(morphium.getConfig().connectionSettings().getDatabase(),
                            // coll)) {
                            // createCappedCollationColl(c,
                            // coll);
                            // morphium.ensureIndicesFor(c,
                            // coll, callback);
                            // }
                            checkIndexAndCaps(c, coll, null);
                            long start = System.currentTimeMillis();
                            InsertMongoCommand insert = null;
                            MongoConnection con = null;
                            try {
                                con = morphium.getDriver().getPrimaryConnection(wc);
                                insert = new InsertMongoCommand(con);
                                insert.setDb(morphium.getDatabase());
                                insert.setColl(coll);
                                insert.setDocuments(es.getValue());
                                insert.setOrdered(false);

                                if (wc != null) {
                                    insert.setWriteConcern(wc.asMap());
                                }

                                var result = insert.execute();
                                insert.releaseConnection();
                                insert = null;
                                con = null;
                            } finally {
                                if (insert != null) {
                                    insert.releaseConnection();
                                } else if (con != null) {
                                    morphium.getDriver().releaseConnection(con);
                                }
                            }
                            // morphium.getDriver().getConnection().insert(morphium.getConfig().connectionSettings().getDatabase(),
                            // coll, es.getValue(), wc);
                            var cache = morphium.getCache();
                            if (cache != null) {
                                cache.clearCacheIfNecessary(c);
                            }
                            long dur = System.currentTimeMillis() - start;
                            // bulk insert
                            // morphium.fireProfilingWriteEvent(
                            // c, toUpdate, dur, true, WriteAccessType.BULK_INSERT);
                            // null because key changed => mongo _id
                            // MOR-188: the insert of this class returned without a rejection
                            newEntities.getOrDefault(c, List.of()).forEach(entity -> morphium.firePostStore(entity, true));
                        }
                        // MOR-188: after all writes and all post store calls, so that a listener that throws is an error alone
                        if (callback != null) {
                            callback.onOperationSucceeded(AsyncOperationType.WRITE, null, System.currentTimeMillis() - allStart, null, null, lst);
                        }
                    }

                    catch (Exception e) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }
                        if (callback == null) {
                            if (e instanceof RuntimeException) {
                                throw (RuntimeException) e;
                            }
                            throw new MorphiumException(e);
                        }
                        callback.onOperationError(AsyncOperationType.WRITE, null, System.currentTimeMillis() - allStart, e.getMessage(), e, null, lst);
                    }
                }
            };
            submitAndBlockIfNecessary(callback, r);
        }
    }

    /**
     * Classifies each entity in the list as new (insert) or existing (update/versioned-update).
     * Handles entity resolution (unwrapping proxies), auto-value assignment, version-0 detection,
     * and {@code firePreStore} invocation.
     *
     * <p>For new entities, the @Version field is initialised to 1 and an ID is assigned if null.</p>
     *
     * @param entities the entities to classify
     * @return list of classified entities (may be shorter than input if entities are skipped)
     */
    private List<ClassifiedEntity> classifyEntities(List<?> entities) {
        List<ClassifiedEntity> result = new ArrayList<>(entities.size());

        for (int i = 0; i < entities.size(); i++) {
            Object o = entities.get(i);
            Class type = morphium.getARHelper().getRealClass(o.getClass());

            if (!morphium.getARHelper().isAnnotationPresentInHierarchy(type, Entity.class)) {
                logger.error("Not an entity! Storing not possible! Even not in list!");
                continue;
            }

            morphium.inc(StatisticKeys.WRITES);
            o = morphium.getARHelper().getRealObject(o);

            if (o == null) {
                logger.warn("Illegal Reference? - cannot store Lazy-Loaded / Partial Update Proxy without delegate!");
                continue;
            }

            boolean isn = morphium.getId(o) == null;
            if (morphium.isAutoValuesEnabledForThread()) {
                try {
                    isn = morphium.setAutoValues(o);
                } catch (IllegalAccessException e) {
                    throw new RuntimeException("could not set auto variable!", e);
                }
            }

            // For versioned entities with pre-set IDs but version == 0,
            // treat as new (INSERT) rather than existing (UPDATE).
            // Version 0 means the entity has never been persisted.
            boolean isVersioned = false;
            if (!isn) {
                List<String> vf = morphium.getARHelper().getFields(type, Version.class);
                if (!vf.isEmpty()) {
                    Object rawV = morphium.getARHelper().getValue(o, vf.get(0));
                    long cv = rawV instanceof Number ? ((Number) rawV).longValue() : 0L;
                    if (cv == 0L) {
                        isn = true;
                    } else {
                        isVersioned = true;
                    }
                }
            }

            if (isn) {
                initVersionFieldForInsert(o);
                try {
                    setIdIfNull(o);
                } catch (IllegalAccessException e) {
                    throw new MorphiumException(e);
                }
            }
            morphium.firePreStore(o, isn);

            result.add(new ClassifiedEntity(o, type, isn, isVersioned, i));
        }
        return result;
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public <T> List<FailedStore<T>> storeList(List<T> lst, String cln, boolean continueOnError) {
        RecordEntityGuard.checkWrite(morphium, lst);
        List<FailedStore<T>> failures = new ArrayList<>();
        if (lst.isEmpty()) {
            return failures;
        }

        Map<Class, List<Map<String, Object>>> newElementsToInsert = new HashMap<>();
        Map<Class, List<Map<String, Object>>> toUpdate = new HashMap<>();
        Map<Class, List<ClassifiedEntity>> toVersionedUpdate = new HashMap<>();
        Map<Class, List<ClassifiedEntity>> toUpdateEntities = new HashMap<>(); // the entities of toUpdate, in the same order (MOR-064)
        // Track failed entity identities (identity-based) for excluding from firePostStore
        Set<Object> failedEntities = Collections.newSetFromMap(new IdentityHashMap<>());

        if (morphium.isAutoValuesEnabledForThread()) {
            try {
                morphium.setAutoValuesBatch(lst);
            } catch (IllegalAccessException e) {
                throw new RuntimeException("could not set @AutoSequence values!", e);
            }
        }

        List<ClassifiedEntity> classified = classifyEntities(lst);
        for (ClassifiedEntity ce : classified) {
            if (ce.isNew()) {
                newElementsToInsert.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>())
                    .add(morphium.getMapper().serialize(ce.entity()));
            } else if (ce.isVersioned()) {
                toVersionedUpdate.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>())
                    .add(ce);
            } else {
                toUpdate.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>())
                    .add(morphium.getMapper().serialize(ce.entity()));
                toUpdateEntities.computeIfAbsent(ce.entity().getClass(), k -> new ArrayList<>()).add(ce);
            }
        }

        // Process versioned updates with optimistic locking
        for (Map.Entry<Class, List<ClassifiedEntity>> es : toVersionedUpdate.entrySet()) {
            Class c = es.getKey();
            List<String> vFields = morphium.getARHelper().getFields(c, Version.class);
            if (vFields.isEmpty()) {
                continue;
            }
            String javaVersionField = vFields.get(0);
            Field versionField = morphium.getARHelper().getField(c, javaVersionField);
            if (versionField != null && versionField.getType() != long.class && versionField.getType() != Long.class) {
                throw new IllegalArgumentException("@Version field '" + javaVersionField + "' on " + c.getName()
                        + " must be of type long or Long, but is " + versionField.getType().getName());
            }
            String mongoVersionField = morphium.getARHelper().getMongoFieldName(c, javaVersionField);
            WriteConcern wc = morphium.getWriteConcernForClass(c);
            String coll = cln != null ? cln : morphium.getMapper().getCollectionName(c);
            checkIndexAndCaps(c, coll, null);

            for (ClassifiedEntity ce : es.getValue()) {
                Object entity = ce.entity();
                int listIndex = ce.originalIndex();

                Object entityId = morphium.getId(entity);
                Object rawVersion = morphium.getARHelper().getValue(entity, javaVersionField);
                long currentVersion = rawVersion instanceof Number ? ((Number) rawVersion).longValue() : 0L;

                Map<String, Object> serialized = new LinkedHashMap<>(morphium.getMapper().serialize(entity));
                serialized.remove("_id");
                serialized.remove(mongoVersionField);

                Map<String, Object> filter = Doc.of("$and", List.of(
                    Doc.of("_id", entityId),
                    Doc.of(mongoVersionField, currentVersion)));
                Map<String, Object> update = Doc.of(
                    "$set", serialized,
                    "$inc", Doc.of(mongoVersionField, 1L));

                MongoConnection con = null;
                UpdateMongoCommand upd = null;
                try {
                    con = morphium.getDriver().getPrimaryConnection(wc);
                    upd = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false)
                        .setDb(morphium.getConfig().connectionSettings().getDatabase())
                        .setColl(coll);
                    upd.addUpdate(filter, update, null, false, false, null, null, null);
                    Map<String, Object> result = upd.execute();
                    // WriteMongoCommand.execute() may swap the connection on retries
                    // (e.g. "not primary" errors). Capture the potentially new reference
                    // so the finally block releases the correct connection.
                    con = upd.getConnection();

                    MorphiumDriverException rejected = entityRejectionOf(coll, result);

                    if (rejected != null) {
                        throw rejected; // a unique index violation is not a version mismatch; with continueOnError the catch below records it
                    }

                    int matched = result.get("n") instanceof Number n ? n.intValue() : 0;
                    if (matched == 0) {
                        var ex = new VersionMismatchException(entityId, currentVersion, listIndex);
                        if (!continueOnError) {
                            throw ex;
                        }
                        failures.add(new FailedStore<>(listIndex, (T) entity, ex));
                        failedEntities.add(entity);
                        continue;
                    }
                    morphium.getARHelper().setValue(entity, currentVersion + 1L, javaVersionField);

                    var cache = morphium.getCache();
                    if (cache != null) {
                        cache.clearCacheIfNecessary(c);
                    }
                } catch (Exception e) {
                    if (!continueOnError) {
                        if (e instanceof RuntimeException re) throw re;
                        throw new MorphiumException(e);
                    }
                    failures.add(new FailedStore<>(listIndex, (T) entity, e));
                    failedEntities.add(entity);
                } finally {
                    if (upd != null) {
                        upd.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        }

        // Process non-versioned updates (bulk store)
        for (Map.Entry<Class, List<Map<String, Object>>> es : toUpdate.entrySet()) {
            Class c = es.getKey();
            WriteConcern wc = morphium.getWriteConcernForClass(c);
            String coll = cln != null ? cln : morphium.getMapper().getCollectionName(c);
            checkIndexAndCaps(c, coll, null);
            MongoConnection con = null;
            StoreMongoCommand settings = null;
            List<Map<String, Object>> batch = new ArrayList<>(es.getValue());
            List<ClassifiedEntity> batchEntities = toUpdateEntities.getOrDefault(c, List.of());
            int offset = 0; // position of the first document of the current batch in batchEntities
            try {
                con = morphium.getDriver().getPrimaryConnection(wc);
                while (!batch.isEmpty()) {
                    settings = new StoreMongoCommand(con).setRaiseOnWriteErrors(false).setDb(morphium.getConfig().connectionSettings().getDatabase()).setColl(coll);
                    int batchSize = Math.min(batch.size(), morphium.getConfig().getCursorBatchSize());
                    settings.setDocuments(batch.subList(0, batchSize));
                    batch = batchSize == batch.size() ? new ArrayList<>() : batch.subList(batchSize, batch.size());
                    if (wc != null) {
                        settings.setWriteConcern(wc.asMap());
                    }
                    if (continueOnError) {
                        settings.setOrdered(false); // MOR-064: the entities after a rejected one are stored, too
                    }
                    Map<String, Object> reply = settings.execute();
                    MorphiumDriverException rejected = entityRejectionOf(coll, reply);

                    if (rejected != null) {
                        var rejectedCache = morphium.getCache();

                        if (rejectedCache != null) {
                            rejectedCache.clearCacheIfNecessary(c);
                        }

                        if (!continueOnError || rejected instanceof WriteConcernNotSatisfiedException || rejected.getWriteErrors() == null) {
                            throw rejected;
                        }

                        // one FailedStore per rejected entity; the index of a write error is the position in this batch
                        for (Map<String, Object> err : rejected.getWriteErrors()) {
                            int position = offset + (err.get("index") instanceof Number idx ? idx.intValue() : 0);
                            ClassifiedEntity ce = batchEntities.get(position);
                            MorphiumDriverException perEntity = WriteReplyErrors.rejectionOf(morphium.getConfig().connectionSettings().getDatabase(), coll, Doc.of("n", 0, "writeErrors", List.of(err)));
                            failures.add(new FailedStore<>(ce.originalIndex(), (T) ce.entity(), perEntity));
                            failedEntities.add(ce.entity());
                        }
                    }

                    offset += batchSize;
                }
                var cache = morphium.getCache();
                if (cache != null) {
                    cache.clearCacheIfNecessary(c);
                }
            } finally {
                if (settings != null) {
                    settings.releaseConnection();
                } else if (con != null) {
                    morphium.getDriver().releaseConnection(con);
                }
            }
        }

        // Process new inserts (bulk insert)
        for (Map.Entry<Class, List<Map<String, Object>>> es : newElementsToInsert.entrySet()) {
            Class c = es.getKey();
            WriteConcern wc = morphium.getWriteConcernForClass(c);
            String coll = cln != null ? cln : morphium.getMapper().getCollectionName(c);
            checkIndexAndCaps(c, coll, null);
            InsertMongoCommand insert = null;
            MongoConnection con = null;
            try {
                con = morphium.getDriver().getPrimaryConnection(wc);
                insert = new InsertMongoCommand(con);
                insert.setDb(morphium.getDatabase());
                insert.setColl(coll);
                insert.setDocuments(es.getValue());
                insert.setOrdered(false);
                if (wc != null) {
                    insert.setWriteConcern(wc.asMap());
                }
                insert.execute();
                insert.releaseConnection();
                insert = null;
                con = null;
            } finally {
                if (insert != null) {
                    insert.releaseConnection();
                } else if (con != null) {
                    morphium.getDriver().releaseConnection(con);
                }
            }
            var cache = morphium.getCache();
            if (cache != null) {
                cache.clearCacheIfNecessary(c);
            }
        }

        // Fire postStore only for successfully stored entities, with correct isNew flag.
        for (ClassifiedEntity ce : classified) {
            if (!failedEntities.contains(ce.entity())) {
                morphium.firePostStore(ce.entity(), ce.isNew());
            }
        }
        return failures;
    }

    @Override
    public void flush() {
        // nothing to do
    }

    @Override
    public void flush(Class type) {
        // nothing to do here
    }

    @Override
    public <T> void store(final List<T> lst, AsyncOperationCallback<T> callback) {
        store(lst, null, callback);
    }

    /**
     * Creates the collection of an entity with what only its creation can set: capped, validator, comment and collation. Does nothing if it exists.
     * <p>
     * Internal: shared between the first write of this writer and the start of Morphium (#615), which needs it whatever writer is configured.
     *
     * @param collectionName the collection to look for, not null
     */
    public static void createCollectionWithEntityOptions(Morphium morphium, Class<?> c, String collectionName) throws MorphiumDriverException {
        if (logger.isDebugEnabled()) {
            logger.debug("Collection does not exist - ensuring indices / capped status / Schema" + " validation");
        }

        // checking if collection exists
        CreateCommand cmd = null;
        MongoConnection con = null;

        try {
            con = morphium.getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(c));
            ListCollectionsCommand lcmd = new ListCollectionsCommand(con).setDb(morphium.getConfig().connectionSettings().getDatabase()).setFilter(Doc.of("name", collectionName));
            var result = lcmd.execute();
            lcmd.releaseConnection();
            con = null;

            if (result.size() > 0) {
                logger.info("collection already exists");
                return;
            }

            Entity e = morphium.getARHelper().getAnnotationFromHierarchy(c, Entity.class);
            con = morphium.getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(c));
            cmd = new CreateCommand(con);
            cmd.setDb(morphium.getDatabase());
            cmd.setColl(morphium.getMapper().getCollectionName(c));
            Capped capped = morphium.getARHelper().getAnnotationFromHierarchy(c, Capped.class);

            if (capped != null) {
                cmd.setCapped(true);
                cmd.setSize(capped.maxSize());
                cmd.setMax(capped.maxEntries());
            }

            // cmd.put("autoIndexId",
            // (morphium.getARHelper().getIdField(c).getType().equals(MorphiumId.class)));

            if (!e.schemaDef().equals("")) {
                try {
                    Map<String, Object> def = (Map<String, Object>) JsonParser.parse(e.schemaDef());
                    cmd.setValidator(def);
                    cmd.setValidationLevel(e.validationLevel().name());
                    cmd.setValidationAction(e.validationAction().name());
                } catch (Exception parseException) {
                    throw new RuntimeException("Error parsing", parseException);
                }
            }

            if (!e.comment().equals("")) {
                cmd.setComment(e.comment());
            }

            de.caluga.morphium.annotations.Collation collation = morphium.getARHelper().getAnnotationFromHierarchy(c, de.caluga.morphium.annotations.Collation.class);

            if (collation != null) {
                Collation collation1 = new Collation();
                collation1.locale(collation.locale());

                if (!collation.alternate().equals("")) {
                    collation1.alternate(collation.alternate());
                }

                if (!collation.caseFirst().equals("")) {
                    collation1.caseFirst(collation.caseFirst());
                }

                collation1.backwards(collation.backwards());
                collation1.caseLevel(collation.caseLevel());
                collation1.numericOrdering(collation.numericOrdering());
                collation1.strength(collation.strength());
                cmd.setCollation(collation1.toQueryObject());
            }

            cmd.execute();
        } catch (MorphiumDriverException ex) {
            if (ex.getMessage().contains("already exists")) {
                LoggerFactory.getLogger(MorphiumWriterImpl.class).error("Collection already exists...cannot create");
            } else {
                throw ex;
            }
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    /**
     * automatically convert the collection for the given type to a capped
     * collection only works
     * if @Capped annotation is given for type
     *
     */
    // @SuppressWarnings("unused")
    // public <T> void convertToCapped(final Class<T> c) {
    // convertToCapped(c, null);
    // }
    //
    // public <T> void convertToCapped(final Class<T> c, final
    // AsyncOperationCallback<T> callback) {
    // convertToCapped(c, null, callback);
    // }
    //
    // public <T> void convertToCapped(
    // final Class<T> c, String collectionName, final AsyncOperationCallback<T>
    // callback) {
    // Runnable r =
    // () -> {
    // WriteConcern wc = morphium.getWriteConcernForClass(c);
    // String coll =
    // collectionName == null
    // ? morphium.getMapper().getCollectionName(c)
    // : collectionName;
    //
    // try {
    // if (!morphium.exists(morphium.getConfig().connectionSettings().getDatabase(), coll)) {
    // if (logger.isDebugEnabled()) {
    // logger.debug(
    // "Collection does not exist - creating collection with"
    // + " capped status");
    // }
    //
    // Map<String, Object> cmd = new LinkedHashMap<>();
    // cmd.put("create", coll);
    // Capped capped =
    // morphium.getARHelper()
    // .getAnnotationFromHierarchy(c, Capped.class);
    //
    // if (capped != null) {
    // cmd.put("capped", true);
    // cmd.put("size", capped.maxSize());
    // cmd.put("max", capped.maxEntries());
    // }
    //
    // // cmd.put("autoIndexId",
    // //
    // (morphium.getARHelper().getIdField(c).getType().equals(MorphiumId.class)));
    // // morphium.getDriver().runCommand(getDbName(),
    // // Doc.of(cmd));
    // throw new RuntimeException("not implemented yet");
    // } else {
    // Capped capped =
    // morphium.getARHelper()
    // .getAnnotationFromHierarchy(c, Capped.class);
    //
    // if (capped != null) {
    // Map<String, Object> cmd = new HashMap<>();
    // cmd.put("convertToCapped", coll);
    // cmd.put("size", capped.maxSize());
    // cmd.put("max", capped.maxEntries());
    // //
    // // morphium.getDriver().runCommand(getDbName(), Doc.of(cmd));
    // throw new RuntimeException("not implemented yet");
    // // Indexes are not available after converting - recreate them
    // // morphium.ensureIndicesFor(c, callback);
    // }
    // }
    // } catch (MorphiumDriverException e) {
    // throw new RuntimeException(e);
    // }
    // };
    //
    // if (callback == null) {
    // r.run();
    // } else {
    // morphium.getAsyncOperationsThreadPool().execute(r);
    // // new Thread(r).start();
    // }
    // }
    //
    private String getDbName() {
        return morphium.getConfig().connectionSettings().getDatabase();
    }

    @SuppressWarnings({"unused", "UnusedParameters"})
    private void executeWriteBatch(List<Object> es, Class c, WriteConcern wc, BulkRequestContext bulkCtx, long start) {
        bulkCtx.execute();

        long dur = System.currentTimeMillis() - start;
        // morphium.fireProfilingWriteEvent(c, es, dur, false,
        // WriteAccessType.BULK_UPDATE);
        morphium.getCache().clearCacheIfNecessary(c);
        morphium.firePostStore(es, false);
    }

    @Override
    public <T> void set(final T toSet, final String col, final Map<String, Object> values, final boolean upsert, AsyncOperationCallback<T> callback) {
        Query<T> q = (Query<T>) morphium.createQueryFor(toSet.getClass()).f("_id").eq(morphium.getId(toSet));
        q.setCollectionName(col);
        set(q, values, upsert, false, callback);

        for (Map.Entry<String, Object> entry : values.entrySet()) {
            if (entry.getKey().contains(".")) {
                //it's a path
                //read from mongo
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                } //wait to be sure

                morphium.reread(toSet);
            } else {
                Field fld = morphium.getARHelper().getField(toSet.getClass(), entry.getKey());

                try {
                    fld.set(toSet, entry.getValue());
                } catch (IllegalAccessException e) {
                    throw new RuntimeException("could not set value to field: " + entry.getKey());
                }
            }
        }
    }

    static boolean isEncrypted(Field field) {
        return field != null && field.isAnnotationPresent(Encrypted.class);
    }

    /**
     * For an update of single fields: the value of a field that holds embedded documents (alone, in lists or in maps) is mapped like every update value, so that their
     * {@code @Encrypted} fields are encrypted. A raw Map that sets such a field is refused. Null for every other value, which is written as before.
     */
    static Object embeddedValue(Morphium morphium, Class<?> cls, Field field, String name, Object value) {
        if (field == null || field.isAnnotationPresent(Reference.class)) {
            return null;
        }

        UpdateFieldGuards.rejectEncrypted(morphium.getARHelper(), cls, name, "$set", value);
        return holdsEmbedded(morphium, value) ? morphium.getMapper().marshallUpdateValue(value, field) : null;
    }

    private static boolean holdsEmbedded(Morphium morphium, Object value) {
        if (value instanceof Map<?, ?> map) {
            return map.values().stream().anyMatch(v -> holdsEmbedded(morphium, v));
        }

        if (value instanceof java.util.Collection<?> c) {
            return c.stream().anyMatch(v -> holdsEmbedded(morphium, v));
        }

        if (value instanceof Object[] array) {
            return Arrays.stream(array).anyMatch(v -> holdsEmbedded(morphium, v));
        }

        return value != null && morphium.getARHelper().isAnnotationPresentInHierarchy(value.getClass(), Embedded.class);
    }

    /** an upsert writes the values of its filter into the new document */
    private void guardUpsert(Query<?> query, boolean upsert) {
        if (upsert) {
            UpdateFieldGuards.rejectEncryptedUpsertFilter(morphium.getARHelper(), query.getType(), query.toQueryObject());
        }
    }

    @SuppressWarnings("CatchMayIgnoreException")
    public <T> Map<String, Object> submitAndBlockIfNecessary(AsyncOperationCallback<T> callback, WriterTask<T> r) {
        // Early termination if morphium is closed
        if (morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
            logger.debug("Skipping operation - morphium is closed");
            return null;
        }
        if (callback == null) {
            if (morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
                logger.debug("Aborting operation - morphium is closed");
                return null;
            }
            // No retry here: network errors are retried by the driver, everything
            // else (duplicate key, optimistic lock conflict, mapping errors) is a
            // real outcome and repeating it only multiplies writes and callbacks.
            // #210: whatever the task raises reaches the caller as it is (a WriterTask cannot raise a checked exception)
            r.run();

            return r.getReturnObject();
        } else {
            r.setCallback(callback);
            Runnable retryRunnable = ()-> {
                if (morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
                    logger.debug("Aborting async operation - morphium is closed");
                    return;
                }
                try {
                    r.run();
                } catch (Exception e) {
                    callback.onOperationError(AsyncOperationType.WRITE, null, 0, e.getMessage(), e, null);
                }
            };
            int tries = 0;
            boolean retry = true;

            while (retry) {
                // Check if morphium is closed during executor retry loop
                if (morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
                    logger.debug("Aborting executor submit - morphium is closed");
                    return null;
                }
                try {
                    tries++;
                    executor.execute(retryRunnable);
                    retry = false;
                } catch (OutOfMemoryError ignored) {
                    logger.error(tries + " - Got OutOfMemory Error, retrying...", ignored);
                } catch (java.util.concurrent.RejectedExecutionException e) {
                    if (tries > maximumRetries) {
                        throw new RuntimeException("Could not write - not even after " + maximumRetries + " retries and pause of " + pause + "ms", e);
                    }

                    if (logger.isDebugEnabled()) {
                        logger.warn("thread pool exceeded - waiting " + pause + " ms for the " + tries + ". time");
                    }

                    try {
                        Thread.sleep(pause);
                    } catch (InterruptedException ignored) {
                        // swallow
                    }
                }
            }

            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
            }
        }

        return null;
    }

    /** calls the callback; what it throws is logged, so that it is not taken for a failure of the write */
    static <T> void reportSuccess(AsyncOperationCallback<T> callback, AsyncOperationType type, long start, T ent, String[] fields) {
        try {
            callback.onOperationSucceeded(type, null, System.currentTimeMillis() - start, null, ent, (Object) fields);
        } catch (RuntimeException e) {
            LoggerFactory.getLogger(MorphiumWriterImpl.class).error("Success callback threw an exception", e);
        }
    }

    static <T> void reportError(AsyncOperationCallback<T> callback, AsyncOperationType type, long start, Exception error, T ent, String[] fields) {
        try {
            callback.onOperationError(type, null, System.currentTimeMillis() - start, error.getMessage(), error, ent, (Object) fields);
        } catch (RuntimeException e) {
            LoggerFactory.getLogger(MorphiumWriterImpl.class).error("Error callback threw an exception", e);
        }
    }

    @Override
    public <T> void updateUsingFields(final T ent, final String collection, AsyncOperationCallback<T> callback, final String... fields) {
        if (ent == null) {
            return;
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, morphium.getARHelper().getRealClass(ent.getClass()));

        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public void run() {
                long start = System.currentTimeMillis();

                try {
                    Object id = morphium.getARHelper().getId(ent);

                    if (id == null) {
                        // new object - update not working; store() calls the callback itself
                        logger.warn("trying to partially update new object - storing it in full!");
                        store(ent, collection, callback);
                        return;
                    }

                    write(id);
                } catch (RuntimeException e) {
                    if (callback == null) {
                        throw e;
                    }

                    reportError(callback, AsyncOperationType.UPDATE, start, e, ent, fields);
                    return;
                }

                // outside of the try: a callback that throws is not called a second time
                if (callback != null) {
                    reportSuccess(callback, AsyncOperationType.UPDATE, start, ent, fields);
                }
            }

            private void write(Object id) {
                morphium.firePreStore(ent, false);
                morphium.inc(StatisticKeys.WRITES);
                Entity entityDefinition = morphium.getARHelper().getAnnotationFromHierarchy(ent.getClass(), Entity.class);
                // boolean convertCamelCase = entityDefinition != null &&
                // entityDefinition.translateCamelCase() || entityDefinition == null &&
                // morphium.getConfig().isCamelCaseConversionEnabled();
                Map<String, Object> find = new HashMap<>();
                find.put("_id", id);
                Map<String, Object> update = new HashMap<>();

                for (String f : fields) {
                    try {
                        Object value = morphium.getARHelper().getValue(ent, f);
                        Field field = morphium.getARHelper().getFieldOrNull(ent.getClass(), f);

                        if (isEncrypted(field) && value != null) {
                            String stored = morphium.getARHelper().getMongoFieldName(ent.getClass(), f);
                            update.put(stored, morphium.getMapper().encryptField(morphium.getARHelper().getRealClass(ent.getClass()), stored, field, value));
                            continue;
                        }

                        if (field != null && field.isAnnotationPresent(Reference.class)) {
                            update.put(f, morphium.getMapper().marshallReference(field, value));
                            continue;
                        }

                        Object mapped = value == null ? null : embeddedValue(morphium, ent.getClass(), field, f, value);

                        if (mapped != null) {
                            update.put(f, mapped);
                            continue;
                        }

                        if (value != null && morphium.getARHelper().isAnnotationPresentInHierarchy(value.getClass(), Entity.class)) {
                            value = morphium.getMapper().serialize(value);
                        }

                        update.put(f, morphium.getMapper().marshallEnumsIn(value, field));
                    } catch (Exception e) {
                        throw MorphiumException.unchecked(e);
                    }
                }

                Class<?> type = morphium.getARHelper().getRealClass(ent.getClass());
                lastChange.putInto(update);
                lastChange.setOn(ent);

                update = UtilsMap.of("$set", update);
                WriteConcern wc = morphium.getWriteConcernForClass(type);
                try {
                    String collectionName = collection;

                    if (collectionName == null) {
                        collectionName = morphium.getMapper().getCollectionName(ent.getClass());
                    }

                    checkIndexAndCaps(ent.getClass(), collectionName, callback);
                    // Entity en = morphium.getARHelper().getAnnotationFromHierarchy(ent.getClass(), Entity.class);
                    UpdateMongoCommand up = null;
                    MongoConnection con = null;

                    try {
                        con = morphium.getDriver().getPrimaryConnection(wc);
                        up = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setDb(getDbName()).setColl(collectionName)
                        .setUpdates(Arrays.asList(Doc.of("q", Doc.of(find), "u", Doc.of(update), "multi", false, "upsert", false)));

                        if (wc != null) {
                            up.setWriteConcern(wc.asMap());
                        }

                        var ret = up.execute();
                        up.releaseConnection();
                        up = null;
                        con = null;

                        if (ret != null) {
                            if (CommandStatus.of(ret).isFailure()) {
                                throw new MorphiumDriverException("Error: " + ret.get("code") + " - " + ret.get("errmsg"));
                            }

                            MorphiumDriverException rejection = entityRejectionOf(collectionName, ret);

                            if (rejection != null) {
                                throw rejection;
                            }

                            if (!Integer.valueOf(1).equals(ret.get("nModified"))) {
                                throw new MorphiumDriverException("Error - not updated");
                            }
                        } else {
                            logger.warn("update call did not return any value");
                        }
                    } finally {
                        if (up != null) {
                            up.releaseConnection();
                        } else if (con != null) {
                            morphium.getDriver().releaseConnection(con);
                        }
                    }

                    morphium.getCache().clearCacheIfNecessary(morphium.getARHelper().getRealClass(ent.getClass()));
                    morphium.firePostStore(ent, false);
                } catch (MorphiumDriverException e) {
                    throw e;
                } catch (Exception e) {
                    throw MorphiumException.unchecked(e);
                }
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    @SuppressWarnings("SuspiciousMethodCalls")
    @Override
    public <T> void remove(final List<T> lst, AsyncOperationCallback<T> callback) {
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public void run() {
                HashMap<Class<T>, List<Query<T>>> sortedMap = new HashMap<>();
                for (T o : lst) {
                    if (sortedMap.get(o.getClass()) == null) {
                        @SuppressWarnings("MismatchedQueryAndUpdateOfCollection")
                        List<Query<T>> queries = new ArrayList<>();
                        sortedMap.put((Class<T>) o.getClass(), queries);
                    }
                    Query<T> q = (Query<T>) morphium.createQueryFor(o.getClass());
                    q.f(morphium.getARHelper().getIdFieldName(o)).eq(morphium.getARHelper().getId(o));
                    sortedMap.get(o.getClass()).add(q);
                }
                morphium.firePreRemove(lst);
                long start = System.currentTimeMillis();

                try {
                    for (Class<T> cls : sortedMap.keySet()) {
                        Query<T> orQuery = morphium.createQueryFor(cls);
                        orQuery = orQuery.or(sortedMap.get(cls));
                        remove(orQuery, null); // sync call
                    }

                    morphium.inc(StatisticKeys.WRITES);
                    morphium.firePostRemove(lst);

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.REMOVE, null, System.currentTimeMillis() - start, null, null, lst);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        throw MorphiumException.unchecked(e);
                    }

                    callback.onOperationError(AsyncOperationType.REMOVE, null, System.currentTimeMillis() - start, e.getMessage(), e, null, lst);
                }
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    @Override
    public <T> Map<String, Object> explainRemove(ExplainVerbosity verbosity, Query<T> q) {
        DeleteMongoCommand settings = null;
        MongoConnection con = null;

        try {
            WriteConcern wc = morphium.getWriteConcernForClass(q.getType());
            con = morphium.getDriver().getPrimaryConnection(wc);
            String collectionName = q.getCollectionName();
            checkLimit(q);
            var limit = q.getLimit() == 1 ? 1 : 0;
            settings = new DeleteMongoCommand(con).setRaiseOnWriteErrors(false).setColl(collectionName).setDb(q.getDB())
            .setDeletes(Arrays.asList(Doc.of("q", q.toQueryObject(), "limit", limit).addIfNotNull("collation", q.getCollation() == null ? null : q.getCollation().toQueryObject())));
            return settings.explain(verbosity);
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    /**
     * deletes all objects matching the given query
     *
     * @param q - query
     */
    @Override
    public <T> Map<String, Object> remove(final Query<T> q, AsyncOperationCallback<T> callback) {
        return remove(q, true, callback);
    }

    @Override
    public <T> Map<String, Object> remove(final Query<T> q, boolean multiple, AsyncOperationCallback<T> callback) {
        checkLimit(q);
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public void run() {
                morphium.firePreRemoveEvent(q);
                WriteConcern wc = morphium.getWriteConcernForClass(q.getType());
                long start = System.currentTimeMillis();
                MongoConnection con = null;
                DeleteMongoCommand settings = null;

                try {
                    String collectionName = q.getCollectionName();
                    MorphiumDriverException rejection; // MOR-065

                    if (writesByIds(q, multiple)) {
                        rejection = writeByIds(q, collectionName, q.toQueryObject(), null, wc, ret, (c, filters, upsert) -> {
                            DeleteMongoCommand cmd = new DeleteMongoCommand(c).setRaiseOnWriteErrors(false).setColl(collectionName).setDb(q.getDB())
                            .setDeletes(filters.stream().map(f -> deleteStatement(q, f, 1)).collect(Collectors.toList()));

                            if (wc != null) {
                                cmd.setWriteConcern(wc.asMap());
                            }

                            try {
                                return cmd.execute();
                            } finally {
                                cmd.releaseConnection();
                            }
                        });
                    } else {
                        con = morphium.getDriver().getPrimaryConnection(wc);
                        var limit = multiple && q.getLimit() == 0 ? 0 : 1;
                        settings = new DeleteMongoCommand(con).setRaiseOnWriteErrors(false).setColl(collectionName).setDb(q.getDB())
                        .setDeletes(Arrays.asList(deleteStatement(q, q.toQueryObject(), limit)));

                        if (wc != null) {
                            settings.setWriteConcern(wc.asMap());
                        }

                        ret = settings.execute();
                        settings.releaseConnection();
                        rejection = rejectionOf(q, collectionName, ret);
                    }

                    long dur = System.currentTimeMillis() - start;
                    // morphium.fireProfilingWriteEvent(
                    // q.getType(),
                    // q.toQueryObject(),
                    // dur,
                    // false,
                    // WriteAccessType.BULK_DELETE);
                    morphium.inc(StatisticKeys.WRITES);
                    morphium.getCache().clearCacheIfNecessary(q.getType());
                    morphium.firePostRemoveEvent(q);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.REMOVE, q, System.currentTimeMillis() - start, null, null);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.REMOVE, q, System.currentTimeMillis() - start, e.getMessage(), e, null);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        };
        return submitAndBlockIfNecessary(callback, r);
    }

    private static Doc deleteStatement(Query<?> query, Map<String, Object> filter, int limit) {
        return Doc.of("q", filter, "limit", limit).addIfNotNull("collation", query.getCollation() == null ? null : query.getCollation().toQueryObject());
    }

    @Override
    public <T> Map<String, Object> explainRemove(ExplainVerbosity verbosity, T o, String collection) {
        Object id = morphium.getARHelper().getId(o);
        morphium.firePreRemove(o);
        Map<String, Object> db = new HashMap<>();
        db.put("_id", id);
        WriteConcern wc = morphium.getWriteConcernForClass(o.getClass());
        MongoConnection con = null;
        DeleteMongoCommand settings = null;

        try {
            if (collection == null) {
                morphium.getMapper().getCollectionName(o.getClass());
            }

            con = morphium.getDriver().getPrimaryConnection(wc);
            settings = new DeleteMongoCommand(con).setRaiseOnWriteErrors(false).setDb(getDbName()).setColl(collection).setDeletes(Arrays.asList(Doc.of("q", db, "limit", 1)));

            if (wc != null) {
                settings.setWriteConcern(wc.asMap());
            }

            return settings.explain(verbosity);
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    @Override
    public <T> void remove(final T o, String collection, AsyncOperationCallback<T> callback) {
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public void run() {
                Object id = morphium.getARHelper().getId(o);
                morphium.firePreRemove(o);
                Map<String, Object> db = new HashMap<>();
                db.put("_id", id);
                WriteConcern wc = morphium.getWriteConcernForClass(o.getClass());
                long start = System.currentTimeMillis();
                DeleteMongoCommand settings = null;
                MongoConnection con = null;

                try {
                    con = morphium.getDriver().getPrimaryConnection(wc);
                    settings = new DeleteMongoCommand(con).setRaiseOnWriteErrors(false).setDb(getDbName()).setDeletes(Arrays.asList(Doc.of("q", db, "limit", 1)));

                    if (collection == null) {
                        settings.setColl(morphium.getMapper().getCollectionName(o.getClass()));
                    } else {
                        settings.setColl(collection);
                    }

                    if (wc != null) {
                        settings.setWriteConcern(wc.asMap());
                    }

                    var res = settings.execute();
                    MorphiumDriverException rejection = entityRejectionOf(settings.getColl(), res); // MOR-065
                    settings.releaseConnection();
                    settings = null;
                    con = null;
                    // long dur = System.currentTimeMillis() - start;
                    morphium.clearCachefor(o.getClass());
                    morphium.inc(StatisticKeys.WRITES);
                    morphium.firePostRemoveEvent(o);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.REMOVE, null, System.currentTimeMillis() - start, null, o);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.REMOVE, null, System.currentTimeMillis() - start, e.getMessage(), e, o);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    /**
     * Increases a value in an existing mongo collection entry - no reading
     * necessary. Object is
     * altered in place db.collection.update({"_id":toInc.id},{$inc:{field:amount}}
     * <b>attention</b>: this alteres the given object toSet in a similar way
     *
     * @param toInc: object to set the value in (or better - the corresponding
     *        entry in mongo)
     * @param field: the field to change
     * @param amount: the value to set
     */
    @Override
    public <T> void inc(final T toInc, final String collection, final String field, final Number amount, AsyncOperationCallback<T> callback) {
        UpdateFieldGuards.rejectEncrypted(morphium.getARHelper(), toInc.getClass(), field, "$inc", amount);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, toInc.getClass());
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @SuppressWarnings("CommentedOutCode")
            @Override
            public void run() {
                Class cls = toInc.getClass();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.INC);
                String coll = collection;

                if (coll == null) {
                    coll = morphium.getMapper().getCollectionName(cls);
                }

                Map<String, Object> query = new HashMap<>();
                query.put("_id", morphium.getId(toInc));
                Field f = morphium.getARHelper().getField(cls, field);

                if (f == null) {
                    throw new RuntimeException("Cannot inc unknown field: " + field);
                }

                String fieldName = morphium.getARHelper().getMongoFieldName(cls, field);
                Map<String, Object> update = UtilsMap.of("$inc", UtilsMap.of(fieldName, amount));
                WriteConcern wc = morphium.getWriteConcernForClass(toInc.getClass());
                long start = System.currentTimeMillis();
                UpdateMongoCommand settings = null;
                MongoConnection con = null;

                try {
                    checkIndexAndCaps(cls, coll, callback);
                    // if
                    // (morphium.getConfig().isAutoIndexAndCappedCreationOnWrite() &&
                    // !morphium.getDriver().getConnection().exists(getDbName(), coll)) {
                    // createCappedCollationColl(cls, coll);
                    // morphium.ensureIndicesFor(cls, coll,
                    // callback);
                    // }
                    // Entity en = morphium.getARHelper().getAnnotationFromHierarchy(cls,
                    // Entity.class);
                    con = morphium.getDriver().getPrimaryConnection(wc);
                    lastChange.applyTo(update);
                    settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setColl(coll).setDb(getDbName()).addUpdate(Doc.of(query), Doc.of(update), null, false, false, null, null, null);

                    if (wc != null) {
                        settings.setWriteConcern(wc.asMap());
                    }

                    Map<String, Object> ret = settings.execute();
                    settings.releaseConnection();

                    if (CommandStatus.of(ret).isFailure()) {
                        throw new MorphiumDriverException("Error: " + ret.get("code") + " - " + ret.get("errmsg"));
                    }

                    MorphiumDriverException rejection = entityRejectionOf(coll, ret);

                    if (rejection != null) {
                        morphium.getCache().clearCacheIfNecessary(cls);
                        throw rejection;
                    }

                    if (!Integer.valueOf(1).equals(ret.get("nModified"))) {
                        throw new MorphiumDriverException("Update failed");
                    }

                    morphium.getCache().clearCacheIfNecessary(cls);

                    if (f.getType().equals(Integer.class) || f.getType().equals(int.class)) {
                        try {
                            f.set(toInc, ((Integer) f.get(toInc)) + amount.intValue());
                        } catch (IllegalAccessException e) {
                            throw new MorphiumException(e);
                        }
                    } else if (f.getType().equals(Double.class) || f.getType().equals(double.class)) {
                        try {
                            f.set(toInc, ((Double) f.get(toInc)) + amount.doubleValue());
                        } catch (IllegalAccessException e) {
                            throw new MorphiumException(e);
                        }
                    } else if (f.getType().equals(Float.class) || f.getType().equals(float.class)) {
                        try {
                            f.set(toInc, ((Float) f.get(toInc)) + amount.floatValue());
                        } catch (IllegalAccessException e) {
                            throw new MorphiumException(e);
                        }
                    } else if (f.getType().equals(Long.class) || f.getType().equals(long.class)) {
                        try {
                            f.set(toInc, ((Long) f.get(toInc)) + amount.longValue());
                        } catch (IllegalAccessException e) {
                            throw new MorphiumException(e);
                        }
                    } else {
                        logger.error("Could not set increased value - unsupported type " + cls.getName());
                    }

                    morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.INC);
                    // morphium.fireProfilingWriteEvent(
                    // toInc.getClass(),
                    // toInc,
                    // System.currentTimeMillis() - start,
                    // false,
                    // WriteAccessType.SINGLE_UPDATE);

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.INC, null, System.currentTimeMillis() - start, null, toInc, field, amount);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.INC, null, System.currentTimeMillis() - start, e.getMessage(), e, toInc, field, amount);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    private void sumUp(Map<String, Object> toAdd, Map<String, Object> target) {
        if (toAdd == null) {
            return;
        }
        for (var e : toAdd.entrySet()) {
            try {
                if (e.getValue() instanceof Integer) {
                    target.putIfAbsent(e.getKey(), 0);
                    target.put(e.getKey(), ((Integer) e.getValue()) + ((Integer) target.get(e.getKey())));
                } else if (e.getValue() instanceof Long) {
                    target.putIfAbsent(e.getKey(), 0L);
                    target.put(e.getKey(), ((Long) e.getValue()) + ((Long) target.get(e.getKey())));
                } else if (e.getValue() instanceof Double) {
                    target.putIfAbsent(e.getKey(), 0.0d);
                    target.put(e.getKey(), ((Double) e.getValue()) + ((Double) target.get(e.getKey())));
                } else if (e.getValue() instanceof String) {
                    target.putIfAbsent(e.getKey(), "");
                    target.put(e.getKey(), ((String) target.get(e.getKey())) + ((String) e.getValue()));
                } else {
                    target.put(e.getKey(), e.getValue());
                }
            } catch (ClassCastException ex) {
                LoggerFactory.getLogger(MorphiumWriterImpl.class).error("Could not set value for " + e.getKey());
            }
        }
    }

    /**
     * MOR-059: the exception for a rejected write (the {@code writeErrors} / {@code writeConcernError} of an update reply), or null if there is none or raising is
     * switched off for the query ({@code Query.setRaiseOnWriteErrors(false)}). It is returned, not thrown: the caller clears the
     * caches and fires the events for what was applied before it throws.
     */
    private MorphiumDriverException rejectionOf(Query<?> query, String coll, Map<String, Object> reply) {
        return query.isRaiseOnWriteErrors() ? WriteReplyErrors.rejectionOf(query.getDB(), coll, reply) : null;
    }

    /** as {@link #rejectionOf(Query, String, Map)} for the writes that start from an entity and have no query to carry an override: they always raise */
    private MorphiumDriverException entityRejectionOf(String coll, Map<String, Object> reply) {
        return WriteReplyErrors.rejectionOf(getDbName(), coll, reply);
    }

    static void checkLimit(Query<?> query) {
        if (query.getLimit() < 0) {
            throw new IllegalArgumentException("The limit of an update or delete must not be negative, got " + query.getLimit());
        }
    }

    /**
     * Whether a write with a limit has to read the ids first: a single statement can change one document or all of them, so a limit above 1, and a limit of 1
     * where sort or skip choose the document, need one statement per id.
     */
    private static boolean writesByIds(Query<?> query, boolean multiple) {
        if (!multiple || query.getLimit() <= 0) {
            return false;
        }

        return query.getLimit() > 1 || query.getSkip() > 0 || (query.getSort() != null && !query.getSort().isEmpty());
    }

    /** sends one statement per filter, each of them changing at most one document, on the given connection, and releases the connection */
    @FunctionalInterface
    private interface SingleWrites {
        Map<String, Object> send(MongoConnection con, List<Map<String, Object>> filters, boolean upsert) throws MorphiumDriverException;
    }

    /**
     * Writes at most {@code query.getLimit()} documents: reads their ids on the primary and sends one statement per id. The statement keeps the filter, so a
     * document that stopped matching in the meantime is left alone; then further ids are read until the limit is reached or a read finds fewer than asked for.
     *
     * @param upsertFilter the filter of the upsert that is sent if the first read finds nothing, null without upsert
     * @param ret          receives the sum of the replies
     * @return the rejection to throw, or null
     */
    private MorphiumDriverException writeByIds(Query<?> query, String coll, Map<String, Object> filter, Map<String, Object> upsertFilter, WriteConcern wc,
            Map<String, Object> ret, SingleWrites writes) throws MorphiumDriverException {
        int missing = query.getLimit();
        int batchSize = morphium.getConfig().getCursorBatchSize();
        List<Object> tried = new ArrayList<>();

        for (int round = 0; round < MAX_ID_ROUNDS && missing > 0; round++) {
            int asked = missing;
            List<Object> ids = readIds(query, coll, filter, tried, asked, wc);

            if (ids.isEmpty()) {
                if (round == 0 && upsertFilter != null) {
                    return sendSingleWrites(query, coll, List.of(upsertFilter), true, wc, ret, writes);
                }

                break;
            }

            tried.addAll(ids);

            for (int i = 0; i < ids.size(); i += batchSize) {
                List<Map<String, Object>> filters = new ArrayList<>();

                for (Object id : ids.subList(i, Math.min(ids.size(), i + batchSize))) {
                    filters.add(narrowedToId(filter, id));
                }

                Map<String, Object> reply = new HashMap<>();
                MorphiumDriverException rejection = sendSingleWrites(query, coll, filters, false, wc, reply, writes);
                sumUp(reply, ret);
                ret.put("ok", 1.0); // a failed batch throws, so the replies are not to be added up here

                // the rest of an ordered batch was not sent after a write error, rejected or not
                if (rejection != null || reply.containsKey("writeErrors")) {
                    return rejection;
                }

                missing -= reply.get("n") instanceof Number n ? n.intValue() : 0;
            }

            // fewer than asked for: there is nothing more. With a skip, the next read would not start where this one ended
            if (ids.size() < asked || query.getSkip() > 0 || tried.size() > MAX_TRIED_IDS) {
                break;
            }
        }

        if (ret.isEmpty()) {
            ret.put("n", 0);
            ret.put("ok", 1.0);
        }

        return null;
    }

    private MorphiumDriverException sendSingleWrites(Query<?> query, String coll, List<Map<String, Object>> filters, boolean upsert, WriteConcern wc,
            Map<String, Object> ret, SingleWrites writes) throws MorphiumDriverException {
        Map<String, Object> reply = writes.send(morphium.getDriver().getPrimaryConnection(wc), filters, upsert);
        sumUp(reply, ret);

        if (CommandStatus.of(reply).isFailure()) {
            throw new MorphiumDriverException("Error: " + reply.get("code") + " - " + reply.get("errmsg"));
        }

        return rejectionOf(query, coll, reply);
    }

    private SingleWrites singleUpdates(Query<?> query, String coll, Map<String, Object> update, WriteConcern wc) {
        return (con, filters, upsert) -> {
            UpdateMongoCommand cmd = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setDb(query.getDB()).setColl(coll)
            .setWriteConcern(wc != null ? wc.asMap() : null);

            for (Map<String, Object> filter : filters) {
                cmd.addUpdate(Doc.of(filter), Doc.of(update), null, upsert, false, query.getCollation(), query.getArrayFilters(), null);
            }

            try {
                return cmd.execute();
            } finally {
                cmd.releaseConnection();
            }
        };
    }

    private List<Object> readIds(Query<?> query, String coll, Map<String, Object> filter, List<Object> tried, int limit, WriteConcern wc) throws MorphiumDriverException {
        Map<String, Object> search = tried.isEmpty() ? filter : withCondition(filter, Doc.of("$nin", tried));
        MongoConnection con = morphium.getDriver().getPrimaryConnection(wc);
        FindCommand find = null;

        try {
            find = new FindCommand(con).setDb(query.getDB()).setColl(coll).setFilter(search).setSort(query.getSort()).setHint(query.getHint())
            .setProjection(Doc.of("_id", 1)).setSkip(query.getSkip()).setLimit(limit);

            if (query.getCollation() != null) {
                find.setCollation(Doc.of(query.getCollation().toQueryObject()));
            }

            return find.execute().stream().map(d -> d.get("_id")).collect(Collectors.toList());
        } finally {
            if (find != null) {
                find.releaseConnection();
            } else {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    /**
     * The filter narrowed to one document. The {@code _id} goes to the top level, where the InMemoryDriver answers it from its index; a filter with an {@code _id}
     * of its own is kept as a whole next to it.
     */
    private static Map<String, Object> narrowedToId(Map<String, Object> filter, Object id) {
        Map<String, Object> narrowed = Doc.of("_id", id);

        if (filter.containsKey("_id")) {
            narrowed.put("$and", List.of(filter));
        } else {
            narrowed.putAll(filter);
        }

        return narrowed;
    }

    /** the filter and a condition on {@code _id} */
    private static Map<String, Object> withCondition(Map<String, Object> filter, Object idCondition) {
        return Doc.of("$and", List.of(filter, Doc.of("_id", idCondition)));
    }

    /**
     * The stored name of a field for an update: a single name is resolved as before, a dotted path is resolved segment by segment through the embedded documents
     * ({@link de.caluga.morphium.AnnotationAndReflectionHelper#resolveFieldPath(Class, String)}; stored names, positional and unknown segments stay as they are).
     */
    private String storedName(Class<?> cls, String field) {
        return field.indexOf('.') >= 0 ? morphium.getARHelper().resolveFieldPath(cls, field) : morphium.getARHelper().getMongoFieldName(cls, field);
    }

    @Override
    public <T> Map<String, Object> inc(final Query<T> query, final Map<String, Number> fieldsToInc, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> callback) {
        checkLimit(query);
        guardUpsert(query, upsert);
        fieldsToInc.forEach((k, v) -> UpdateFieldGuards.rejectEncrypted(morphium.getARHelper(), query.getType(), k, "$inc", v));
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @SuppressWarnings("CommentedOutCode")
            @Override
            public void run() {
                Class <? extends T > cls = query.getType();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.INC);
                String coll = query.getCollectionName();
                Map<String, Object> update = new HashMap<>();
                Map<String, Object> incs = new LinkedHashMap<>();
                fieldsToInc.forEach((k, v) -> incs.put(storedName(cls, k), v));
                update.put("$inc", incs);
                lastChange.applyTo(update);
                Map<String, Object> qobj = query.toQueryObject();

                if (upsert) {
                    qobj = morphium.simplifyQueryObject(qobj);
                }

                if (upsert) {
                    update = StoredForms.seedUpsert(qobj, update);
                }

                long start = System.currentTimeMillis();
                MongoConnection con = null;
                UpdateMongoCommand settings = null;

                try {
                    if (upsert && !isForeignDatabase(query.getDB())) {
                        checkIndexAndCaps(cls, coll, callback);
                    }

                    // if (upsert &&
                    // morphium.getConfig().isAutoIndexAndCappedCreationOnWrite() &&
                    // !morphium.getDriver().getConnection().exists(getDbName(), coll)) {
                    // createCappedCollationColl(cls, coll);
                    // morphium.ensureIndicesFor((Class<T>) cls,
                    // coll, callback);
                    // }
                    WriteConcern wc = morphium.getWriteConcernForClass(cls);
                    MorphiumDriverException rejection;

                    if (writesByIds(query, multiple)) {
                        rejection = writeByIds(query, coll, query.toQueryObject(), upsert ? qobj : null, wc, ret, singleUpdates(query, coll, update, wc));
                    } else {
                        con = morphium.getDriver().getPrimaryConnection(wc);
                        settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false)
                        .setDb(query.getDB())
                        .setColl(coll)
                        .setWriteConcern(wc != null ? wc.asMap() : null);
                        settings.addUpdate(
                                        Doc.of(qobj),
                                        Doc.of(update),
                                        null,
                                        upsert,
                                        multiple && query.getLimit() == 0,
                                        query.getCollation(),
                                        query.getArrayFilters(),
                                        null,
                                        (!multiple && query.getSort() != null) ? Doc.of(query.getSort()) : null
                        );
                        ret = settings.execute();
                        settings.releaseConnection();
                        rejection = rejectionOf(query, coll, ret);
                    }

                    long dur = System.currentTimeMillis() - start;
                    // morphium.fireProfilingWriteEvent(
                    // cls,
                    // update,
                    // dur,
                    // upsert,
                    // multiple
                    // ? WriteAccessType.BULK_UPDATE
                    // : WriteAccessType.SINGLE_UPDATE);
                    morphium.getCache().clearCacheIfNecessary(cls);
                    morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.INC);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.INC, query, System.currentTimeMillis() - start, null, null, fieldsToInc, ret);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.INC, query, System.currentTimeMillis() - start, e.getMessage(), e, null, fieldsToInc);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        };
        return submitAndBlockIfNecessary(callback, r);
    }

    @Override
    public <T> Map<String, Object> inc(final Query<T> query, final String field, final Number amount, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> callback) {
        checkLimit(query);
        guardUpsert(query, upsert);
        UpdateFieldGuards.rejectEncrypted(morphium.getARHelper(), query.getType(), field, "$inc", amount);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @SuppressWarnings("CommentedOutCode")
            @Override
            public void run() {
                Class cls = query.getType();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.INC);
                String coll = query.getCollectionName();
                String fieldName = storedName(cls, field);
                Map<String, Object> update = UtilsMap.of("$inc", UtilsMap.of(fieldName, amount));
                Map<String, Object> qobj = query.toQueryObject();

                if (upsert) {
                    qobj = morphium.simplifyQueryObject(qobj);
                }

                long start = System.currentTimeMillis();
                MongoConnection con = null;
                UpdateMongoCommand settings = null;

                try {
                    if (upsert && !isForeignDatabase(query.getDB())) {
                        checkIndexAndCaps(cls, coll, callback);
                    }

                    if (query.getSort() != null && multiple && query.getLimit() == 0) {
                        logger.warn("Sorting is only supported for single-document updates; ignoring sort");
                    }

                    // if (upsert &&
                    // morphium.getConfig().isAutoIndexAndCappedCreationOnWrite() &&
                    // !morphium.getDriver().getConnection().exists(getDbName(), coll)) {
                    // createCappedCollationColl(cls, coll);
                    // morphium.ensureIndicesFor(cls, coll,
                    // callback);
                    //
                    // }
                    lastChange.applyTo(update);

                    if (upsert) {
                        update = StoredForms.seedUpsert(qobj, update);
                    }

                    WriteConcern wc = morphium.getWriteConcernForClass(cls);
                    MorphiumDriverException rejection;

                    if (writesByIds(query, multiple)) {
                        rejection = writeByIds(query, coll, query.toQueryObject(), upsert ? qobj : null, wc, ret, singleUpdates(query, coll, update, wc));
                    } else {
                        con = morphium.getDriver().getPrimaryConnection(wc);
                        settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false)
                        .setDb(query.getDB())
                        .setColl(coll)
                        .setWriteConcern(wc != null ? wc.asMap() : null);
                        settings.addUpdate(
                                        Doc.of(qobj),
                                        Doc.of(update),
                                        null,
                                        upsert,
                                        multiple && query.getLimit() == 0,
                                        query.getCollation(),
                                        query.getArrayFilters(),
                                        null,
                                        (!multiple && query.getSort() != null) ? Doc.of(query.getSort()) : null
                        );
                        var result = settings.execute();
                        sumUp(result, ret);
                        rejection = rejectionOf(query, coll, result);
                        settings.releaseConnection();
                    }

                    if (CommandStatus.of(ret).isFailure()) {
                        throw new MorphiumDriverException("Error: " + ret.get("code") + " - " + ret.get("errmsg"));
                    }

                    // long dur = System.currentTimeMillis() - start;
                    // morphium.fireProfilingWriteEvent(
                    // cls,
                    // update,
                    // dur,
                    // upsert,
                    // multiple
                    // ? WriteAccessType.BULK_UPDATE
                    // : WriteAccessType.SINGLE_UPDATE);
                    morphium.getCache().clearCacheIfNecessary(cls);
                    morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.INC);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.INC, query, System.currentTimeMillis() - start, null, null, field, amount, ret);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.INC, query, System.currentTimeMillis() - start, e.getMessage(), e, null, field, amount);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        };
        return submitAndBlockIfNecessary(callback, r);
    }

    /**
     * @param cls
     * @param coll
     * @param query
     * @param update: the update commmand - will be changed!
     * @param upsert
     */
    private void handleCreationTimeOnUpsert(String db, Class cls, String coll, Map<String, Object> query, Map<String, Object> update, boolean upsert, boolean autoValues) {
        if (upsert && morphium.getARHelper().isAnnotationPresentInHierarchy(cls, CreationTime.class) && autoValues) {
            Map<String, Object> qobj = morphium.simplifyQueryObject(query);

            if (coll == null) {
                coll = morphium.getMapper().getCollectionName(cls);
            }

            long cnt = 1;
            MongoConnection con = null;
            CountMongoCommand settings = null;

            try {
                con = morphium.getDriver().getReadConnection(null);
                settings = new CountMongoCommand(con).setQuery(Doc.of(qobj)).setDb(db).setColl(coll);
                cnt = settings.getCount();
            } catch (MorphiumDriverException e) {
                logger.error("Error counting", e);
            } finally {
                if (settings != null) {
                    settings.releaseConnection();
                } else if (con != null) {
                    morphium.getDriver().releaseConnection(con);
                }
            }

            if (cnt == 0) {
                List<String> flds = morphium.getARHelper().getFields(cls, CreationTime.class);

                for (String creationTimeField : flds) {
                    Class<?> type = morphium.getARHelper().getField(cls, creationTimeField).getType();

                    if (type.equals(Date.class)) {
                        qobj.put(creationTimeField, new Date());
                    } else if (type.equals(Long.class) || type.equals(long.class)) {
                        qobj.put(creationTimeField, System.currentTimeMillis());
                    } else if (type.equals(String.class)) {
                        qobj.put(creationTimeField, new Date().toString());
                    } else {
                        logger.error("Could not set CreationTime.... wrong type " + type.getName());
                    }
                }
            }

            update.putIfAbsent("$set", new HashMap<>());

            // Remove values, that are part of the query, but also in the update part
            // keep only the updates
            for (Map.Entry e : update.entrySet()) {
                for (Map.Entry<String, Object> f : ((Map<String, Object>) e.getValue()).entrySet()) {
                    qobj.remove(f.getKey());
                }
            }

            ((Map) update.get("$set")).putAll(qobj);
        }
    }

    /**
     * The members of an operator map given to {@code set()}: each is marshalled as before (as a member of a map), an enum in the form of the field its key names (GH-654).
     */
    static Map<String, Object> marshallOperatorMap(Morphium morphium, Class<?> type, Map<?, ?> fields) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (Map.Entry<?, ?> f : fields.entrySet()) {
            Object key = f.getKey() instanceof Enum<?> e ? e.name() : f.getKey();

            if (!(key instanceof String path)) {
                throw new IllegalArgumentException("Can't use maps with a key that is not of type String in an update document: " + key);
            }

            Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), type, path);
            Object value = morphium.getMapper().marshallEnumsIn(f.getValue(), enumField);
            ret.put(path, morphium.getMapper().marshallUpdateElement(value, enumField));
        }

        return ret;
    }

    /**
     * The update document of {@code set()}, shared with the buffered writer: an entry whose key starts with $ and whose value is a map is an update operator of its own
     * ($currentDate, ...), not a field of $set (MOR-004: currentDate used to send {$set: {$currentDate: ...}}, which the server rejects); an explicit $set is merged.
     *
     * @param values     field name or operator -> marshalled value
     * @param storedName the stored name of a field
     */
    @SuppressWarnings("unchecked")
    static Map<String, Object> setUpdate(Map<String, Object> values, UnaryOperator<String> storedName) {
        Map<String, Object> toSet = new HashMap<>();
        Map<String, Object> operators = new LinkedHashMap<>();

        for (Map.Entry<String, Object> ef : values.entrySet()) {
            if (ef.getKey().startsWith("$") && ef.getValue() instanceof Map) {
                Map<String, Object> fields = new LinkedHashMap<>();

                for (Map.Entry<?, ?> f : ((Map<?, ?>) ef.getValue()).entrySet()) {
                    fields.put(storedName.apply(String.valueOf(f.getKey())), (Object) f.getValue());
                }

                operators.put(ef.getKey(), fields);
            } else {
                toSet.put(storedName.apply(ef.getKey()), ef.getValue());
            }
        }

        Object explicitSet = operators.remove("$set");

        if (explicitSet instanceof Map) {
            toSet.putAll((Map<String, Object>) explicitSet);
        }

        Map<String, Object> update = new LinkedHashMap<>();

        if (!toSet.isEmpty() || operators.isEmpty()) {
            update.put("$set", toSet);
        }

        update.putAll(operators);
        return update;
    }

    /**
     * will change an entry in mongodb-collection corresponding to given class
     * object if query is
     * too complex, upsert might not work! Upsert should consist of single
     * and-queries, which will
     * be used to generate the object to create, unless it already exists. look at
     * Mongodb-query
     * documentation as well
     *
     * @param query - query to specify which objects should be set
     * @param values - map fieldName->Value, which values are to be set!
     * @param upsert - insert, if it does not exist (query needs to be simple!)
     * @param multiple - update several documents, if false, only first hit will be
     *        updated
     */
    @Override
    public <T> Map<String, Object> set(final Query<T> query, final Map<String, Object> values, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> callback) {
        checkLimit(query);
        guardUpsert(query, upsert);
        // the values are marshalled on the calling thread: an invalid value is thrown to the caller, and a collection the caller changes after
        // the call is not seen by the (possibly asynchronous) write
        final Map<String, Object> marshalled = new LinkedHashMap<>();

        for (Map.Entry<String, Object> ef : values.entrySet()) {
            final java.lang.reflect.Field target = morphium.getARHelper().getFieldOrNull(query.getType(), ef.getKey());

            // the condition of setUpdate: such an entry is an operator of its own, its members are checked for that operator (GH-652)
            if (ef.getKey().startsWith("$") && ef.getValue() instanceof Map<?, ?> fields) {
                UpdateFieldGuards.guardOperatorMap(morphium.getARHelper(), query.getType(), ef.getKey(), fields);
                marshalled.put(ef.getKey(), MorphiumWriterImpl.marshallOperatorMap(morphium, query.getType(), fields));
                continue;
            }

            UpdateFieldGuards.guardWriterUpdate(morphium.getARHelper(), query.getType(), target, ef.getKey(), MorphiumStorageListener.UpdateTypes.SET, ef.getValue());
            final java.lang.reflect.Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), query.getType(), ef.getKey());
            marshalled.put(ef.getKey(), morphium.getMapper().marshallUpdateValue(ef.getValue(), enumField));
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());

        return submitAndBlockIfNecessary(callback, new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @SuppressWarnings("CommentedOutCode")
            @Override
            public void run() {
                Class<?> cls = query.getType();
                String coll = query.getCollectionName();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.SET);
                Map<String, Object> update = setUpdate(marshalled, f -> storedName(cls, f));

                Map<String, Object> qobj = query.toQueryObject();
                // Entity en = morphium.getARHelper() .getAnnotationFromHierarchy(cls,
                // Entity.class);
                lastChange.applyTo(update);
                handleCreationTimeOnUpsert(query.getDB(), cls, coll, query.toQueryObject(), update, upsert, lastChange.autoValuesEnabled());

                if (upsert) {
                    update = StoredForms.seedUpsert(qobj, update);
                }

                WriteConcern wc = morphium.getWriteConcernForClass(cls);
                long start = System.currentTimeMillis();
                MongoConnection con = null;
                UpdateMongoCommand settings = null;

                try {
                    if (upsert && !isForeignDatabase(query.getDB())) {
                        checkIndexAndCaps(cls, coll, callback);
                    }

                    // if (upsert &&
                    // morphium.getConfig().isAutoIndexAndCappedCreationOnWrite() &&
                    // !morphium.getDriver().getConnection().exists(getDbName(), coll)) {
                    // createCappedCollationColl(cls, coll);
                    // morphium.ensureIndicesFor((Class<T>) cls,
                    // coll, callback);
                    // }
                    MorphiumDriverException rejection;

                    if (writesByIds(query, multiple)) {
                        rejection = writeByIds(query, coll, qobj, upsert ? qobj : null, wc, ret, singleUpdates(query, coll, update, wc));
                    } else {
                        con = morphium.getDriver().getPrimaryConnection(wc);
                        settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setDb(query.getDB()).setColl(coll).setWriteConcern(wc != null ? wc.asMap() : null);
                        settings.addUpdate(Doc.of(qobj), Doc.of(update), null, upsert, multiple && query.getLimit() == 0, query.getCollation(), query.getArrayFilters(), null);
                        Map<String, Object> daa = settings.execute();
                        sumUp(daa, ret);
                        rejection = rejectionOf(query, coll, daa);
                        settings.releaseConnection();
                    }

                    morphium.inc(StatisticKeys.WRITES);
                    morphium.getCache().clearCacheIfNecessary(cls);
                    morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.SET);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.SET, query, System.currentTimeMillis() - start, null, null, values, upsert, multiple, ret);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.SET, query, System.currentTimeMillis() - start, e.getMessage(), e, null, values, upsert, multiple);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        });
    }

    @Override
    public <T> Map<String, Object> unset(final Query<T> query, AsyncOperationCallback<T> callback, final boolean multiple, final Enum ... fields) {
        ArrayList<String> flds = new ArrayList<>();

        for (Enum e : fields) {
            flds.add(morphium.getARHelper().getMongoFieldName(query.getType(), e.name()));
        }

        return unset(query, callback, multiple, flds.toArray(new String[fields.length]));
    }

    @Override
    public <T> Map<String, Object> unset(final Query<T> query, AsyncOperationCallback<T> callback, final boolean multiple, final String ... fields) {
        checkLimit(query);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public void run() {
                Class<?> cls = query.getType();
                String coll = query.getCollectionName();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.SET);
                Map<String, Object> qobj = query.toQueryObject();
                Map<String, String> toSet = new HashMap<>();

                for (String f : fields) {
                    toSet.put(storedName(cls, f), "");    // value is ignored
                }

                Map<String, Object> update = UtilsMap.of("$unset", toSet);
                lastChange.applyTo(update);
                WriteConcern wc = morphium.getWriteConcernForClass(cls);
                long start = System.currentTimeMillis();
                MongoConnection con = null;

                if (query.getSort() != null && !writesByIds(query, multiple)) {
                    logger.warn("Sort not supported when updating");
                }

                UpdateMongoCommand settings = null;

                try {
                    MorphiumDriverException rejection;

                    if (writesByIds(query, multiple)) {
                        rejection = writeByIds(query, coll, qobj, null, wc, ret, singleUpdates(query, coll, update, wc));
                    } else {
                        con = morphium.getDriver().getPrimaryConnection(wc);
                        settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setDb(query.getDB()).setColl(coll);

                        if (wc != null) {
                            settings.setWriteConcern(wc.asMap());
                        }

                        settings.addUpdate(Doc.of(qobj), Doc.of(update), null, false, multiple && query.getLimit() == 0, query.getCollation(), query.getArrayFilters(), null);
                        var r = settings.execute();
                        sumUp(r, ret);
                        rejection = rejectionOf(query, coll, r);
                    }

                    // long dur = System.currentTimeMillis() - start;
                    morphium.getCache().clearCacheIfNecessary(cls);
                    morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.SET);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.SET, query, System.currentTimeMillis() - start, null, null, fields, false, multiple);
                    }
                } catch (Exception e) {
                    if (callback == null) {
                        if (e instanceof RuntimeException) {
                            throw (RuntimeException) e;
                        }

                        throw new MorphiumException(e);
                    }

                    callback.onOperationError(AsyncOperationType.SET, query, System.currentTimeMillis() - start, e.getMessage(), e, null, fields, false, multiple);
                } finally {
                    if (settings != null) {
                        settings.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }
            }
        };
        return submitAndBlockIfNecessary(callback, r);
    }

    /**
     * Un-setting a value in an existing mongo collection entry - no reading
     * necessary. Object is
     * altered in place db.collection.update({"_id":toSet.id},{$unset:{field:1}}
     * <b>attention</b>:
     * this alteres the given object toSet in a similar way
     *
     * @param toSet: object to set the value in (or better - the corresponding entry
     *        in mongo)
     * @param field: field to remove from document
     */
    @Override
    public <T> void unset(final T toSet, final String collection, final String field, AsyncOperationCallback<T> callback) {
        if (toSet == null) {
            throw new RuntimeException("Cannot update null!");
        }

        if (morphium.getARHelper().getId(toSet) == null) {
            logger.info("just storing object as it is new...");
            store(toSet, collection, callback);
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, toSet.getClass());

        WriterTask r = new WT() {
            @Override
            public void run() {
                Class cls = toSet.getClass();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.UNSET);
                String coll = collection;

                if (coll == null) {
                    coll = morphium.getMapper().getCollectionName(cls);
                }

                Map<String, Object> query = new HashMap<>();
                query.put("_id", morphium.getId(toSet));
                Field f = morphium.getARHelper().getField(cls, field);

                if (f == null && !morphium.getARHelper().isAnnotationPresentInHierarchy(cls, AdditionalData.class)) {
                    throw new RuntimeException("Unknown field: " + field);
                }

                String fieldName = morphium.getARHelper().getMongoFieldName(cls, field);
                Map<String, Object> update = UtilsMap.of("$unset", UtilsMap.of(fieldName, 1));
                lastChange.applyTo(update);
                WriteConcern wc = morphium.getWriteConcernForClass(toSet.getClass());
                doUpdate(cls, toSet, coll, field, query, f, update, wc);
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    @Override
    public <T> void pop(final T obj, final String collection, final String field, final boolean first, AsyncOperationCallback<T> callback) {
        if (obj == null) {
            throw new RuntimeException("Cannot update null!");
        }

        if (morphium.getARHelper().getId(obj) == null) {
            logger.info("just storing object as it is new...");
            store(obj, collection, callback);
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, obj.getClass());

        WriterTask r = new WT() {
            @Override
            public void run() {
                Class cls = obj.getClass();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.UNSET);
                String coll = collection;

                if (coll == null) {
                    coll = morphium.getMapper().getCollectionName(cls);
                }

                Map<String, Object> query = new HashMap<>();
                query.put("_id", morphium.getId(obj));
                Field f = morphium.getARHelper().getField(cls, field);

                if (f == null) {
                    throw new RuntimeException("Unknown field: " + field);
                }

                String fieldName = morphium.getARHelper().getMongoFieldName(cls, field);
                Map<String, Object> update = UtilsMap.of("$pop", UtilsMap.of(fieldName, first ? -1 : 1));
                lastChange.applyTo(update);
                WriteConcern wc = morphium.getWriteConcernForClass(obj.getClass());
                doUpdate(cls, obj, coll, field, query, f, update, wc);
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    @Override
    public <T> Map<String, Object> unset(Query<T> query, String field, boolean multiple, AsyncOperationCallback<T> callback) {
        return unset(query, callback, multiple, field);
    }

    @Override
    public <T> Map<String, Object> pushPull(final MorphiumStorageListener.UpdateTypes type, final Query<T> query, final String field, final Object value, final boolean upsert, final boolean multiple,
                                            AsyncOperationCallback<T> callback) {
        checkLimit(query);
        guardUpsert(query, upsert);
        // marshalled on the calling thread, see set()
        final java.lang.reflect.Field target = morphium.getARHelper().getFieldOrNull(query.getType(), field);
        UpdateFieldGuards.guardWriterUpdate(morphium.getARHelper(), query.getType(), target, field, type, value);
        final java.lang.reflect.Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), query.getType(), field);
        final Object marshalledValue = type == MorphiumStorageListener.UpdateTypes.PULL ? morphium.getMapper().marshallUpdatePullOperand(value, enumField) : morphium.getMapper().marshallUpdateElement(value, enumField);
        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());
        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @Override
            public void run() {
                Class<?> cls = query.getType();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), type);
                String coll = query.getCollectionName();
                Map<String, Object> qobj = query.toQueryObject();

                if (upsert) {
                    qobj = morphium.simplifyQueryObject(qobj);
                }

                String fieldName = storedName(cls, field);
                Map<String, Object> set = Doc.of(fieldName, marshalledValue);
                Map<String, Object> update = null;

                switch (type) {
                    case PUSH:
                        update = Doc.of("$push", set);
                        break;

                    case PULL:
                        update = Doc.of("$pull", set);
                        break;

                    case ADD_TO_SET:
                        update = Doc.of("$addToSet", set);
                        break;

                    default:
                        throw new IllegalArgumentException("Unsupported type " + type.name());
                }

                // Doc.of(push ? "$push" : "$pull", set);
                long start = System.currentTimeMillis();

                try {
                    ret = pushIt(query, type, upsert, multiple, cls, coll, qobj, update, lastChange);

                    if (CommandStatus.of(ret).isFailure()) {
                        throw new RuntimeException("Error: " + ret.get("code") + " - " + ret.get("errmsg"));
                    }

                    // the post event is fired by pushIt, with the type of the call

                    if (callback != null) {
                        callback.onOperationSucceeded(AsyncOperationType.PUSH, query, System.currentTimeMillis() - start, null, null, field, value, upsert, multiple);
                    }
                } catch (RuntimeException e) {
                    if (callback == null) {
                        throw e;
                    }

                    callback.onOperationError(AsyncOperationType.PUSH, query, System.currentTimeMillis() - start, e.getMessage(), e, null, field, value, upsert, multiple);
                }
            }
        };
        return submitAndBlockIfNecessary(callback, r);
    }

    /**
     * Marshals the value of a WHOLE FIELD for the update APIs ({@code set()}, and the operators {@code $set}, {@code $setOnInsert}, {@code $inc}, {@code $min}, ...)
     * with the update-value walk of the mapper: the result has the shape {@code store()} writes for a field of that value. An entity or embedded value is a document
     * with {@code class_name} (an entity keeps its {@code _id}), a custom-mapped scalar the bare mapper output, enums are written by name, Lists, Sets, arrays and
     * Maps are copied and marshalled recursively (their members in the element form, see {@link #marshallElement}), a {@code MorphiumId} inside a container becomes
     * an {@code ObjectId}. Called on the calling thread before the write is submitted; a Map with a key that is not a String or an enum is rejected with an
     * {@link IllegalArgumentException}. Overridable.
     */
    public Object marshallIfNecessary(Object value) {
        return morphium.getMapper().marshallUpdateValue(value);
    }

    /**
     * Marshals a CONTAINER ELEMENT for the update APIs ({@code push()}, {@code addToSet()}, {@code pull()}, {@code pullAll()} and the {@code $each} members): the
     * element form of the update-value walk, i.e. the shape {@code store()} gives elements of an array. A custom-mapped scalar is wrapped as {@code {"value": scalar}},
     * a map-returning mapper gets {@code class_name}, entities and embedded values carry {@code class_name}. Called on the calling thread. Overridable.
     */
    protected Object marshallElement(Object o) {
        return morphium.getMapper().marshallUpdateElement(o);
    }

    /** the operand of {@code pull()}: an element, or a condition on the elements or on the fields of embedded documents, see {@code MorphiumObjectMapper#marshallUpdatePullOperand} */
    protected Object marshallPullOperand(Object o) {
        return morphium.getMapper().marshallUpdatePullOperand(o);
    }

    @SuppressWarnings("CommentedOutCode")
    private Map<String, Object> pushIt(Query<?> query, MorphiumStorageListener.UpdateTypes type, boolean upsert, boolean multiple, Class<?> cls, String coll, Map<String, Object> qobj,
                                       Map<String, Object> update, LastChangeValues lastChange) {
        String db = query.getDB();
        // the pre event is fired by pushPull, once
        Entity en = morphium.getARHelper().getAnnotationFromHierarchy(cls, Entity.class);

        if (coll == null) {
            coll = morphium.getMapper().getCollectionName(cls);
        }

        lastChange.applyTo(update);
        handleCreationTimeOnUpsert(db, cls, coll, qobj, update, upsert, lastChange.autoValuesEnabled());

        if (upsert) {
            update = StoredForms.seedUpsert(qobj, update);
        }

        WriteConcern wc = morphium.getWriteConcernForClass(cls);
        long start = System.currentTimeMillis();
        MongoConnection con = null;
        Map<String, Object> result = new HashMap<>();
        UpdateMongoCommand settings = null;
        MorphiumDriverException rejection = null;

        try {
            if (!isForeignDatabase(db)) {
                checkIndexAndCaps(cls, coll, null);
            }

            if (writesByIds(query, multiple)) {
                rejection = writeByIds(query, coll, query.toQueryObject(), upsert ? qobj : null, wc, result, singleUpdates(query, coll, update, wc));
            } else {
                con = morphium.getDriver().getPrimaryConnection(wc);
                settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setColl(coll).setDb(db).setWriteConcern(wc != null ? wc.asMap() : null);
                settings.addUpdate(Doc.of(qobj), Doc.of(update), null, upsert, multiple && query.getLimit() == 0, query.getCollation(), query.getArrayFilters(), null);
                var r = settings.execute();
                settings.releaseConnection();
                sumUp(r, result);
                rejection = rejectionOf(query, coll, r);
            }

            if (CommandStatus.of(result).isFailure()) {
                throw new MorphiumDriverException("Error: " + result.get("code") + " - " + result.get("errmsg"));
            }

            morphium.inc(StatisticKeys.WRITES);
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        long dur = System.currentTimeMillis() - start;
        // morphium.fireProfilingWriteEvent(
        // cls,
        // update,
        // dur,
        // upsert,
        // multiple ? WriteAccessType.BULK_UPDATE : WriteAccessType.SINGLE_UPDATE);
        morphium.getCache().clearCacheIfNecessary(cls);
        morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), type);

        if (rejection != null) {
            throw rejection;
        }

        return result;
    }

    @Override
    public <T> Map<String, Object> pushPullAll(final MorphiumStorageListener.UpdateTypes type, final Query<T> query, final String f, final List<?> v, final boolean upsert, final boolean multiple,
            AsyncOperationCallback<T> callback) {
        checkLimit(query);
        guardUpsert(query, upsert);
        if (v == null) {
            throw new IllegalArgumentException("The list of values to " + type.name().toLowerCase() + " must not be null");
        }

        // marshalled on the calling thread, see set()
        final List<Object> marshalledValues = new ArrayList<>(v.size());

        final java.lang.reflect.Field target = morphium.getARHelper().getFieldOrNull(query.getType(), f);
        UpdateFieldGuards.guardWriterUpdate(morphium.getARHelper(), query.getType(), target, f, type, v);
        final java.lang.reflect.Field enumField = UpdateFieldGuards.enumFieldAt(morphium.getARHelper(), query.getType(), f);

        for (Object o : v) {
            marshalledValues.add(morphium.getMapper().marshallUpdateElement(o, enumField));
        }

        final LastChangeValues lastChange = LastChangeValues.of(morphium, query.getType());

        WriterTask r = new WriterTask() {
            private AsyncOperationCallback<T> callback;
            private Map<String, Object> ret = new HashMap<>();
            @Override
            public Map getReturnObject() {
                return ret;
            }
            @Override
            public void setCallback(AsyncOperationCallback cb) {
                callback = cb;
            }
            @SuppressWarnings("CommentedOutCode")
            @Override
            public void run() {
                List<?> value = marshalledValues;
                String field = f;
                Class<?> cls = query.getType();
                String coll = query.getCollectionName();
                morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(cls), type);
                long start = System.currentTimeMillis();

                try {
                    Map<String, Object> qobj = query.toQueryObject();

                    if (upsert) {
                        qobj = morphium.simplifyQueryObject(qobj);
                    }

                    if (query.getSort() != null && !writesByIds(query, multiple)) {
                        logger.warn("Sort is not supported for updates!!!");
                    }

                    field = storedName(cls, field);
                    Map<String, Object> update;

                    switch (type) {
                        case PULL:
                            update = UtilsMap.of("$pullAll", UtilsMap.of(field, value));
                            break;

                        case ADD_TO_SET:
                            Map<String, Object> set = UtilsMap.of(field, UtilsMap.of("$each", value));
                            update = UtilsMap.of("$addToSet", set);
                            break;

                        case PUSH:
                            set = UtilsMap.of(field, UtilsMap.of("$each", value));
                            update = UtilsMap.of("$push", set);
                            break;

                        default:
                            throw new IllegalArgumentException("Unsupported update type " + type.name());
                    }

                    lastChange.applyTo(update);
                    handleCreationTimeOnUpsert(query.getDB(), cls, coll, query.toQueryObject(), update, upsert, lastChange.autoValuesEnabled());

                    if (upsert) {
                        update = StoredForms.seedUpsert(query.toQueryObject(), update);
                    }

                    WriteConcern wc = morphium.getWriteConcernForClass(cls);
                    MongoConnection con = null;
                    UpdateMongoCommand settings = null;
                    MorphiumDriverException rejection = null;

                    try {
                        if (upsert) {
                            checkIndexAndCaps(cls, coll, callback);
                        }

                        if (writesByIds(query, multiple)) {
                            rejection = writeByIds(query, coll, query.toQueryObject(), upsert ? qobj : null, wc, ret, singleUpdates(query, coll, update, wc));
                        } else {
                            con = morphium.getDriver().getPrimaryConnection(wc);
                            settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setColl(coll).setDb(query.getDB());

                            if (wc != null) {
                                settings.setWriteConcern(wc.asMap());
                            }

                            settings.addUpdate(Doc.of(qobj), Doc.of(update), null, upsert, multiple && query.getLimit() == 0, query.getCollation(), query.getArrayFilters(), null);
                            var r = settings.execute();
                            sumUp(r, ret);
                            rejection = rejectionOf(query, coll, r);
                            settings.releaseConnection();
                        }

                        if (CommandStatus.of(ret).isFailure()) {
                            throw new MorphiumDriverException("Error: " + ret.get("code") + " - " + ret.get("errmsg"));
                        }

                        morphium.inc(StatisticKeys.WRITES);
                    } finally {
                        if (settings != null) {
                            settings.releaseConnection();
                        } else if (con != null) {
                            morphium.getDriver().releaseConnection(con);
                        }
                    }

                    long dur = System.currentTimeMillis() - start;
                    // morphium.fireProfilingWriteEvent(
                    // cls,
                    // update,
                    // dur,
                    // upsert,
                    // multiple
                    // ? WriteAccessType.BULK_UPDATE
                    // : WriteAccessType.SINGLE_UPDATE);
                    morphium.getCache().clearCacheIfNecessary(cls);
                    morphium.firePostUpdateEvent(query.getType(), type);

                    if (rejection != null) {
                        throw rejection;
                    }

                    if (callback != null) {
                        callback.onOperationSucceeded(type.equals(MorphiumStorageListener.UpdateTypes.PULL) ? AsyncOperationType.PULL : AsyncOperationType.PUSH, query,
                                                      System.currentTimeMillis() - start, null, null, field, value, upsert, multiple);
                    }
                } catch (RuntimeException e) {
                    if (callback == null) {
                        throw e;
                    }

                    callback.onOperationError(type.equals(MorphiumStorageListener.UpdateTypes.PULL) ? AsyncOperationType.PULL : AsyncOperationType.PUSH, query, System.currentTimeMillis() - start,
                                              e.getMessage(), e, null, field, value, upsert, multiple);
                }
            }
        };
        return submitAndBlockIfNecessary(callback, r);
    }

    @Override
    public <T> void dropCollection(final Class<T> cls, final String collection, AsyncOperationCallback<T> callback) {
        // the name of the collection is all a drop needs, an entity class only to derive it
        if (collection != null || morphium.getARHelper().isAnnotationPresentInHierarchy(cls, Entity.class)) {
            WriterTask r = new WriterTask() {
                @Override
                public void setCallback(AsyncOperationCallback cb) {
                }
                public void run() {
                    morphium.firePreDrop(cls);
                    long start = System.currentTimeMillis();
                    String co = collection;

                    if (co == null) {
                        co = morphium.getMapper().getCollectionName(cls);
                    }

                    MongoConnection con = null;
                    DropMongoCommand settings = null;
                    boolean dropped = false;

                    try {
                        con = morphium.getDriver().getPrimaryConnection(null);
                        settings = new DropMongoCommand(con).setColl(co).setDb(getDbName());
                        settings.execute();
                        dropped = true;
                    } catch (MorphiumDriverException e) {
                        if (e.getMessage() != null && e.getMessage().endsWith("error: 26 - ns not found")) {
                            LoggerFactory.getLogger(MorphiumWriterImpl.class).warn("NS not found: " + co);
                        } else {
                            throw e;
                        }
                    } finally {
                        // MUST release before the exists() poll below: exists() borrows its own
                        // connection - with the SingleMongoConnectDriver (one connection total)
                        // polling while still holding the drop connection self-deadlocks (#215)
                        if (settings != null) {
                            settings.releaseConnection();
                        } else if (con != null) {
                            morphium.getDriver().releaseConnection(con);
                        }
                    }

                    if (dropped) {
                        // On real MongoDB, drop may return before the namespace is fully gone.
                        // Tests (and callers) commonly expect a subsequent write to not be "eaten" by an in-flight drop.
                        long waitStart = System.currentTimeMillis();
                        while (morphium.exists(getDbName(), co)) {
                            if (System.currentTimeMillis() - waitStart > 10_000) {
                                LoggerFactory.getLogger(MorphiumWriterImpl.class)
                                             .warn("Collection {}.{} still exists 10s after drop - continuing anyway", getDbName(), co);
                                break;
                            }
                            try {
                                Thread.sleep(50);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                break;
                            }
                        }
                    }

                    long dur = System.currentTimeMillis() - start;
                    // morphium.fireProfilingWriteEvent(
                    // cls, null, dur, false, WriteAccessType.DROP);
                    morphium.firePostDropEvent(cls);
                }
            };
            submitAndBlockIfNecessary(callback, r);
        } else {
            throw new RuntimeException("No entity class: " + cls.getName());
        }
    }

    @Override
    public <T> void createIndex(final Class<T> cls, final String collection, final IndexDescription idesc, AsyncOperationCallback<T> callback) {
        WriterTask r = new WriterTask() {
            @Override
            public void setCallback(AsyncOperationCallback cb) {
            }
            @Override
            public void run() {
                List<String> fields = morphium.getARHelper().getFields(cls);
                // replace keys with matching fieldnames
                Map<String, Object> idx = new LinkedHashMap<>();

                for (Map.Entry<String, Object> es : idesc.getKey().entrySet()) {
                    String k = es.getKey();

                    if (!k.contains(".") && !fields.contains(k) && !fields.contains(morphium.getARHelper().convertCamelCase(k))) {
                        throw new IllegalArgumentException("Field unknown for type " + cls.getSimpleName() + ": " + k);
                    }

                    String fn = morphium.getARHelper().getMongoFieldName(cls, k);
                    idx.put(fn, es.getValue());
                }

                long start = System.currentTimeMillis();
                Map<String, Object> keys = new LinkedHashMap<>(idx);
                String coll = collection;

                if (coll == null) {
                    coll = morphium.getMapper().getCollectionName(cls);
                }

                MongoConnection con = null;
                CreateIndexesCommand cmd = null;

                try {
                    con = morphium.getDriver().getPrimaryConnection(null);
                    cmd = new CreateIndexesCommand(con);
                    cmd.setDb(getDbName()).setColl(coll);
                    idesc.setKey(keys);
                    cmd.addIndex(idesc);
                    var res = cmd.execute();
                    cmd.releaseConnection();
                    cmd = null;
                    // con = null is NOT optional: without it the finally below releases the
                    // connection a SECOND time. By then the pool may have handed it to the next
                    // borrower (the same connection object, registered as borrowed again), so
                    // the second release steals that borrower's
                    // connection mid-request - its un-read reply then poisoned the pool for the
                    // next user: THE source of the "out of sync"/"Illegal opcode" wire-desync
                    // family. Every sibling call site in this class already nulls con; this one
                    // (createIndex - hence "abandoned by command 'createIndexes'" all over the
                    // CI logs) was the one left behind.
                    con = null;

                    if (CommandStatus.of(res).isFailure()) {
                        if (((String) res.get("errmsg")).contains("already exists")) {
                            logger.warn("could not create index - already exists");
                        } else {
                            throw new MorphiumDriverException((String) res.get("errmsg"));
                        }
                    }
                } finally {
                    if (cmd != null) {
                        cmd.releaseConnection();
                    } else if (con != null) {
                        morphium.getDriver().releaseConnection(con);
                    }
                }

                long dur = System.currentTimeMillis() - start;
                // morphium.fireProfilingWriteEvent(
                // cls, keys, dur, false, WriteAccessType.ENSURE_INDEX);
            }
        };
        submitAndBlockIfNecessary(callback, r);
    }

    @Override
    public int writeBufferCount() {
        return executor.getActiveCount();
    }

    @Override
    public void onShutdown(Morphium m) {
        if (executor != null) {
            try {
                // Use graceful shutdown to allow pending writes to complete
                executor.shutdown();
                if (!executor.awaitTermination(10, java.util.concurrent.TimeUnit.SECONDS)) {
                    logger.warn("Writer executor did not terminate in 10 seconds during Morphium shutdown, forcing shutdown");
                    executor.shutdownNow();
                    if (!executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                        logger.warn("Writer executor did not terminate after forced shutdown");
                    }
                }
            } catch (InterruptedException e) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                // swallow other exceptions
            }
        }
    }

    public abstract class WT<T> implements WriterTask<T> {
        private AsyncOperationCallback<T> callback;

        @Override
        public void setCallback(AsyncOperationCallback cb) {
            callback = cb;
        }

        @SuppressWarnings("CommentedOutCode")
        public void doUpdate(Class cls, T toSet, String coll, String field, Map<String, Object> query, Field f, Map<String, Object> update, WriteConcern wc) {
            long start = System.currentTimeMillis();

            if (coll == null) {
                coll = morphium.getMapper().getCollectionName(cls);
            }

            MongoConnection con = null;
            UpdateMongoCommand settings = null;

            try {
                checkIndexAndCaps(cls, coll, callback);
                con = morphium.getDriver().getPrimaryConnection(null);
                settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setColl(coll).setDb(getDbName()).addUpdate(Doc.of(query), Doc.of(update), null, false, false, null, null, null);

                if (wc != null) {
                    settings.setWriteConcern(wc.asMap());
                }

                var reply = settings.execute();
                settings.releaseConnection();
                MorphiumDriverException rejection = entityRejectionOf(coll, reply);
                morphium.inc(StatisticKeys.WRITES);
                long dur = System.currentTimeMillis() - start;
                // morphium.fireProfilingWriteEvent(toSet.getClass(), update, dur, false,
                // WriteAccessType.SINGLE_UPDATE);
                morphium.getCache().clearCacheIfNecessary(cls);

                // Don't set field to null in Java object after unset operation
                // Let the object mapper handle default values when object is loaded from DB
                // This preserves the MongoDB behavior where unset removes field completely

                morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(cls), MorphiumStorageListener.UpdateTypes.UNSET);

                if (rejection != null) {
                    throw rejection;
                }

                if (callback != null) {
                    callback.onOperationSucceeded(AsyncOperationType.UNSET, null, System.currentTimeMillis() - start, null, toSet, field);
                }
            } catch (Exception e) {
                if (callback == null) {
                    if (e instanceof RuntimeException) {
                        throw (RuntimeException) e;
                    }

                    throw new MorphiumException(e);
                }

                callback.onOperationError(AsyncOperationType.UNSET, null, System.currentTimeMillis() - start, e.getMessage(), e, toSet, field);
            } finally {
                if (settings != null) {
                    settings.releaseConnection();
                } else if (con != null) {
                    morphium.getDriver().releaseConnection(con);
                }
            }
        }
    }
}
