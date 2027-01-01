package de.caluga.morphium.query;

import de.caluga.morphium.MorphiumException;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.json.JsonParser;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Collation;
import de.caluga.morphium.FilterExpression;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageListener;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.StatisticKeys;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.AdditionalData;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.DefaultReadPreference;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.LastAccess;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.CommandStatus;
import de.caluga.morphium.driver.retry.FailurePhase;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.commands.WriteReplyErrors;
import de.caluga.morphium.driver.MorphiumId;
import org.bson.types.ObjectId;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.GetMoreMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;

/**
 * User: Stpehan Bösebeck
 * Date: 26.03.12
 * Time: 22:14
 * <p>
 * represents a query to mongodb
 * </p>
 *
 * @param <T> the type of the entity
 */
@SuppressWarnings("WeakerAccess")
public class Query<T> implements Cloneable {
    private static final Logger log = LoggerFactory.getLogger(Query.class);
    private String where;
    private Map<String, Object> rawQuery;
    private Class <? extends T > type;
    private List<FilterExpression> andExpr;
    private List<Query<T>> orQueries;
    private List<Query<T>> norQueries;
    private ReadPreferenceLevel readPreferenceLevel;
    private boolean additionalDataPresent = false;
    private int limit = 0, skip = 0;
    private Map<String, Object> sort;
    private Morphium morphium;
    private ThreadPoolExecutor executor;
    private String collectionName;
    private String srv = null;

    private Object hint;

    private Map<String, Object> fieldList;

    private boolean autoValuesEnabled = true;

    private String tags;
    private AnnotationAndReflectionHelper arHelper;

    private String overrideDB;
    private Collation collation;
    private List<Map<String, Object>> arrayFilters;
    private int batchSize = 0;
    private UtilsMap<String, UtilsMap<String, String>> additionalFields;
    private Integer maxTimeMS = null;

    public Query(Morphium m, Class <? extends T> type, ThreadPoolExecutor executor) {
        this(m);
        setType(type);
        this.executor = executor;
    }

    public Query(Morphium m) {
        setMorphium(m);
    }

    public Object getHint() {
        return hint;
    }

    public Query<T> setHintString(String h) {
        hint = h;
        return this;
    }

    public Query<T> setHintMap(Map<String, Object> h) {
        hint = h;
        return this;
    }

    public int getBatchSize() {
        if (batchSize == 0) {
            return morphium.getDriver().getDefaultBatchSize();
        }

        return batchSize;
    }

    public Query<T> setBatchSize(int batchSize) {
        this.batchSize = batchSize;
        return this;
    }

    public Collation getCollation() {
        return collation;
    }

    public Query<T> setCollation(Collation collation) {
        this.collation = collation;
        return this;
    }

    public List<Map<String, Object>> getArrayFilters() {
        return arrayFilters;
    }

    /**
     * Sets the arrayFilters for subsequent update operations on this query (set/inc/unset/push/...).
     * Each filter document defines one {@code $[<identifier>]} placeholder used in the update's
     * field paths, e.g. {@code Doc.of("elem", Doc.of("$gte", 90))} for a path like
     * {@code "values.$[elem]"}.
     */
    public Query<T> setArrayFilters(List<Map<String, Object>> arrayFilters) {
        this.arrayFilters = arrayFilters;
        return this;
    }

    /** Varargs convenience for {@link #setArrayFilters(List)}. */
    @SafeVarargs
    public final Query<T> setArrayFilters(Map<String, Object>... filters) {
        this.arrayFilters = Arrays.asList(filters);
        return this;
    }

    public String getDB() {
        if (overrideDB == null) {
            return morphium.getConfig().connectionSettings().getDatabase();
        }

        return overrideDB;
    }

    /** whether {@code overrideDB} points to another database than the configured one */
    private boolean isForeignDatabase() {
        return !getDB().equals(morphium.getConfig().connectionSettings().getDatabase());
    }

    /**
     * The read cache is keyed without the database and its id cache answers {@code findById}, which knows no query: a query for another database does not use it.
     */
    private boolean useReadCache(Cache c) {
        return c != null && c.readCache() && morphium.isReadCacheEnabledForThread() && !InMemoryDriver.driverName.equals(morphium.getDriver().getName())
               && !isForeignDatabase();
    }

    /** marks the key of a result whose objects must not go into the id cache, see {@link Morphium#usesIdCache} */
    private String forIdCache(String key) {
        return morphium.usesIdCache(type, getCollectionName()) ? key : key + MorphiumCache.NO_ID_CACHE_SUFFIX;
    }

    public void overrideDB(String overrideDB) {
        this.overrideDB = overrideDB;
    }

    public String[] getTags() {
        if (tags == null) {
            return new String[0];
        }

        return tags.split(",");
    }

    public Query<T> addTag(String name, String value) {
        if (tags != null) {
            tags += ",";
        } else {
            tags = "";
        }

        tags += name + ":" + value;
        return this;
    }

    public Query<T> disableAutoValues() {
        autoValuesEnabled = false;
        return this;
    }

    public Query<T> enableAutoValues() {
        autoValuesEnabled = true;
        return this;
    }

    public boolean isAutoValuesEnabled() {
        return autoValuesEnabled;
    }

    public Query<T> setAutoValuesEnabled(boolean autoValuesEnabled) {
        this.autoValuesEnabled = autoValuesEnabled;
        return this;
    }

    public String getServer() {
        return srv;
    }

    public ThreadPoolExecutor getExecutor() {
        return executor;
    }

    public Query<T> setExecutor(ThreadPoolExecutor executor) {
        this.executor = executor;
        return this;
    }

    public String getWhere() {
        return where;
    }

    public Morphium getMorphium() {
        return morphium;
    }

    public Query<T> setMorphium(Morphium m) {
        morphium = m;
        andExpr = new ArrayList<>();
        orQueries = new ArrayList<>();
        norQueries = new ArrayList<>();

        if (m == null) {
            return this;
        }

        setARHelper(m.getARHelper());
        return this;
    }

    public ReadPreferenceLevel getReadPreferenceLevel() {
        return readPreferenceLevel;
    }

    public Query<T> setReadPreferenceLevel(ReadPreferenceLevel readPreferenceLevel) {
        this.readPreferenceLevel = readPreferenceLevel;
        return this;
    }

    public Query<T> q() {
        Query<T> q = new Query<>(morphium, type, executor);
        q.setCollectionName(getCollectionName());
        q.overrideDB = overrideDB;
        return q;
    }

    /**
     * runs a raw query map against the collection.
     *
     * @param query
     * @return
     * @deprecated use {@link #rawQuery(Map)} to set the query and the standard API
     *             (e.g. {@code rawQuery(query).asList()}) instead; will be removed in 7.0
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public List<T> complexQuery(Map<String, Object> query) {
        return complexQuery(query, (String) null, 0, 0);
    }

    /**
     * use rawQuery() instead
     *
     * @param query
     * @param sort
     * @param skip
     * @param limit
     * @return
     */

    public List<T> complexQuery(Map<String, Object> query, String sort, int skip, int limit) {
        Map<String, Integer> srt = new LinkedHashMap<>();

        if (sort != null) {
            String[] tok = sort.split(",");

            for (String t : tok) {
                if (t.startsWith("-")) {
                    srt.put(t.substring(1), -1);
                } else if (t.startsWith("+")) {
                    srt.put(t.substring(1), 1);
                } else {
                    srt.put(t, 1);
                }
            }
        }

        return complexQuery(query, srt, skip, limit);
    }

    public Map<String, Object> explain() throws MorphiumDriverException {
        return explain(null);
    }

    public Map<String, Object> explain(ExplainCommand.ExplainVerbosity verbosity) throws MorphiumDriverException {
        FindCommand cmd = null;

        try {
            cmd = getFindCmd();
            return cmd.explain(verbosity);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    /**
     * Atomically deletes the first document that matches and returns it; {@code null} when none matches. A command that fails raises the
     * {@link de.caluga.morphium.driver.MorphiumDriverException} (MOR-129).
     * <p>
     * The command always goes to the server: the read cache is neither asked nor filled, and it is cleared after a delete. The returned entity gets
     * {@code postLoad}; {@code preRemove}, {@code postRemove} and cascade deletes are not applied, as this is not {@code Morphium.delete(Object)}.
     */
    @SuppressWarnings("ConstantConditions")
    public T findOneAndDelete() {
        // a modifying operation is never answered from the read cache (#605, like findOneAndUpdate, #214)
        morphium.inc(StatisticKeys.NO_CACHED_READS);

        Map<String, Object> ret = null;
        MongoConnection con = null;
        FindAndModifyMongoCommand settings = null;

        try {
            var wc = getMorphium().getWriteConcernForClass(getType());
            con = morphium.getDriver().getPrimaryConnection(wc);
            settings = new FindAndModifyMongoCommand(con).setQuery(toQueryObject()).setRemove(true).setSort(new Doc(getSort())).setColl(getCollectionName()).setDb(getDB());
            if (wc != null) {
                settings.setWriteConcern(wc.asMap());
            }

            if (collation != null) {
                settings.setCollation(Doc.of(collation.toQueryObject()));
            }

            ret = settings.execute();
            settings.releaseConnection();
            settings = null;
            con = null;
        } finally {
            // a failed command is not "nothing matched" (MOR-129): the exception goes to the caller, the connection is released here
            if (settings != null) {
                // the command failed: the server may have applied it all the same (a write concern that was not met), so cached reads cannot be trusted
                morphium.getCache().clearCacheIfNecessary(type);
                settings.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        if (ret == null) {
            return null;
        }

        // a document was deleted: no cached read may serve it any more, and the deleted document is not the answer of this query
        morphium.getCache().clearCacheIfNecessary(type);
        T unmarshall = morphium.getMapper().deserialize(type, ret);

        if (unmarshall != null) {
            morphium.firePostLoadEvent(unmarshall);
            updateLastAccess(unmarshall);
        }

        return unmarshall;
    }

    @SuppressWarnings("ConstantConditions")

    /**
     * Starts an atomic, mapper-aware update of the document this query selects: {@code query.modify().set("ownerName", me).inc("hits", 1).upsert()
     * .findOneAndUpdate(ReturnDocument.AFTER)}. <b>Nothing is written until the terminal is called.</b> The query is captured now: changing it afterwards does not
     * change the update. See {@link UpdateBuilder} for what is translated, merged, versioned and rejected.
     *
     * @apiNote incubating in 7.0, may change in a later 7.x release
     */
    public UpdateBuilder<T> modify() {
        return new UpdateBuilder<>(morphium, clone());
    }

    /** true if a projection (field list) is set; the update builder rejects it */
    boolean hasProjection() {
        return fieldList != null && !fieldList.isEmpty();
    }

    private Boolean raiseOnWriteErrors;

    /**
     * A rejected write of this query (set, unset, inc, dec, push, pull, ...) raises a {@code MorphiumDriverException} (MOR-059). {@code false} returns the reply of a
     * rejected write instead and nobody looks at it, for example for a best-effort upsert that races on a unique index; {@code true} and {@code null} raise.
     */
    public Query<T> setRaiseOnWriteErrors(Boolean raise) {
        this.raiseOnWriteErrors = raise;
        return this;
    }

    /** the override set with {@link #setRaiseOnWriteErrors(Boolean)}, or null */
    public Boolean getRaiseOnWriteErrors() {
        return raiseOnWriteErrors;
    }

    /** whether a rejected write of this query raises: it does, unless {@link #setRaiseOnWriteErrors(Boolean)} was called with {@code false} */
    public boolean isRaiseOnWriteErrors() {
        return raiseOnWriteErrors == null || raiseOnWriteErrors;
    }

    private Boolean translateUpdateFieldNames;

    /**
     * Overrides {@code ObjectMappingSettings.translateUpdateFieldNames} for the update documents of this query:
     * {@code true} translates the keys of the operator maps to the stored field names, {@code false} writes them as given (for example to
     * remove a stray field that an earlier version created), {@code null} (default) follows the configuration. The update builder ({@link #modify()}) ignores this
     * setting and always translates.
     */
    public Query<T> setTranslateUpdateFieldNames(Boolean translate) {
        this.translateUpdateFieldNames = translate;
        return this;
    }

    public Boolean getTranslateUpdateFieldNames() {
        return translateUpdateFieldNames;
    }

    private UpdateDocumentMapper newUpdateMapper() {
        boolean translate = translateUpdateFieldNames != null ? translateUpdateFieldNames : morphium.getConfig().objectMappingSettings().isTranslateUpdateFieldNames();
        return new UpdateDocumentMapper(morphium, type, translate);
    }

    /**
     * Atomic find-and-update (no upsert), returns the document as it was BEFORE the update.
     * <p>
     * The values of the operator maps in {@code update} are marshalled, see
     * {@link #findOneAndUpdate(Map, boolean, boolean)}. A map without operators ({@code {"status": "done"}}) is an update of the fields it names ({@code $set}, MOR-013),
     * not a replacement document: the fields that it does not name are kept.
     * <p>
     * A command that fails (the server refuses the update, for example {@code $inc} on a text field) raises the {@link de.caluga.morphium.driver.MorphiumDriverException}, as
     * {@link #findOneAndUpdate(Map, boolean, boolean)} does; {@code null} means that no document matched (MOR-129).
     */
    public T findOneAndUpdate(Map<String, Object> update) {
        // find-and-update always has a write side-effect - it must never be served
        // from the read cache (see #214)
        morphium.inc(StatisticKeys.NO_CACHED_READS);
        // mapped before a connection is acquired: an invalid update must not leak one
        update = newUpdateMapper().map(update);
        MorphiumStorageListener.UpdateTypes eventType = updateTypeOf(update);
        morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(type), eventType);
        boolean sent = false;
        Map<String, Object> ret = null;
        MongoConnection con = null;
        FindAndModifyMongoCommand settings = null;

        try {
            var wc = getMorphium().getWriteConcernForClass(getType());
            con = morphium.getDriver().getPrimaryConnection(wc);
            settings = new FindAndModifyMongoCommand(con).setDb(getDB()).setColl(getCollectionName()).setQuery(Doc.of(toQueryObject())).setUpdate(Doc.of(update));
            if (arrayFilters != null && !arrayFilters.isEmpty()) {
                settings.setArrayFilters(arrayFilters);
            }

            if (wc != null) {
                settings.setWriteConcern(wc.asMap());
            }

            if (collation != null) {
                settings.setCollation(Doc.of(collation.toQueryObject()));
            }

            ret = settings.execute();
            sent = true;
            settings.releaseConnection();
            settings = null;
            con = null;
        } finally {
            // a failed command is not "nothing matched" (MOR-129): the exception goes to the caller, the connection is released here
            if (settings != null) {
                // the command failed: the server may have applied it all the same (a write concern that was not met), so cached reads cannot be trusted
                morphium.getCache().clearCacheIfNecessary(type);
                settings.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        if (sent) {
            morphium.getCache().clearCacheIfNecessary(type);
            morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(type), eventType);
        }

        if (ret == null) {
            return null;
        }

        // a document was modified - invalidate cached reads so they cannot serve
        // the pre-update state
        morphium.getCache().clearCacheIfNecessary(type);
        T unmarshall = morphium.getMapper().deserialize(type, ret);

        if (unmarshall != null) {
            morphium.firePostLoadEvent(unmarshall);
            updateLastAccess(unmarshall);
        }

        return unmarshall;
    }

    /**
     * Atomic find-and-update with optional upsert semantics.
     *
     * <p>
     * The values of the operator maps ({@code $set}, {@code $setOnInsert}, {@code $push}, {@code $addToSet}, ...) are
     * marshalled: entities and embedded objects become documents with {@code class_name} (an update does not know the declared type
     * of the field; a single entity keeps its {@code _id}), enums become their constant name,
     * {@code AtomicLong}/{@code BigInteger} and the java.time types are written by their type mapper, everything else is passed
     * through. Documents which are already serialised are not changed again.
     * <p>
     * The keys of the operator maps are translated to the names the fields are stored under (Java name {@code expiresAt} to
     * {@code expires_at}, {@code id} to {@code _id}, {@code @Property}/{@code @Reference} names, dotted keys through single embedded
     * fields), for every operator including the key of {@code $unset} and key and target of {@code $rename}; stored names, {@code @Aliases},
     * unknown, positional and {@code $}-prefixed keys stay as they are, see
     * {@link de.caluga.morphium.AnnotationAndReflectionHelper#resolveFieldPath(Class, String)}. The configuration
     * {@code ObjectMappingSettings.translateUpdateFieldNames} (default true) is the kill switch, {@link #setTranslateUpdateFieldNames(Boolean)}
     * overrides it for this query. Two keys that denote the same field are merged if their values are equal and rejected otherwise.
     * An update document without any {@code $}-operator is a {@code $set} of the fields it names (MOR-013), not a replacement document.
     * An entity for a {@code @Reference} field and a write to an {@code @Encrypted} field are rejected with an {@link IllegalArgumentException}. The caller's map is
     * not modified. {@code @LastChange}, {@code @CreationTime}, {@code @Version} and the store events are NOT applied.
     *
     * @param update    the update document (may contain $set, $setOnInsert, $inc, ...)
     * @param upsert    if true, a new document is inserted when no document matches the query
     * @param returnNew if true, the document AFTER applying the update is returned; if false,
     *                  the document as it was BEFORE the update is returned (matches the
     *                  behaviour of {@link #findOneAndUpdate(Map)}); with {@code upsert} and no match this is {@code null}
     */
    public T findOneAndUpdate(Map<String, Object> update, boolean upsert, boolean returnNew) {
        // mapped before a connection is acquired: an invalid update must not leak one
        return findOneAndUpdateMapped(newUpdateMapper().map(update), upsert, returnNew);
    }

    /**
     * {@link #findOneAndUpdate(Map, boolean, boolean)} with the {@link FindAndModifyOptions}: upsert, which document to return (required), sort, projection, hint,
     * collation, array filters and a maximum time. The update document is mapped as described there. An upsert that inserts returns {@code null} for
     * {@link ReturnDocument#BEFORE} (an insert has no pre-image).
     *
     * @throws IllegalArgumentException if the options are null or have no {@code returnDocument}; nothing is sent then
     */
    public T findOneAndUpdate(Map<String, Object> update, FindAndModifyOptions options) {
        requireReturnDocument(options);
        return findOneAndUpdateMapped(newUpdateMapper().map(update), options.isUpsert(), options.getReturnDocument() == ReturnDocument.AFTER, options);
    }

    private static void requireReturnDocument(FindAndModifyOptions options) {
        if (options == null || options.getReturnDocument() == null) {
            throw new IllegalArgumentException("FindAndModifyOptions with a ReturnDocument are required (there is no default)");
        }
    }

    /**
     * The part of {@link #findOneAndUpdate(Map, boolean, boolean)} after the update document has been mapped. Package-private
     * so that the update builder planned in MOR-006 can call it with an already mapped document.
     */
    T findOneAndUpdateMapped(Map<String, Object> update, boolean upsert, boolean returnNew) {
        return findOneAndUpdateMapped(update, upsert, returnNew, null);
    }

    /** as above, with the options (sort, projection, hint, collation, array filters, max time) that are set; null means none */
    T findOneAndUpdateMapped(Map<String, Object> update, boolean upsert, boolean returnNew, FindAndModifyOptions options) {
        return unmarshallFindAndModifyValue(findAndModifyReply(update, upsert, returnNew, options).get("value"));
    }

    /**
     * The type of the storage-listener update events for an update document: the type of the operator if it has exactly one, {@code CUSTOM} otherwise
     * (several operators, {@code $setOnInsert}, {@code $bit}, ...).
     */
    private static MorphiumStorageListener.UpdateTypes updateTypeOf(Map<String, Object> update) {
        if (update == null || update.size() != 1) {
            return MorphiumStorageListener.UpdateTypes.CUSTOM;
        }

        return switch (update.keySet().iterator().next()) {
            case "$set" -> MorphiumStorageListener.UpdateTypes.SET;
            case "$unset" -> MorphiumStorageListener.UpdateTypes.UNSET;
            case "$inc" -> MorphiumStorageListener.UpdateTypes.INC;
            case "$mul" -> MorphiumStorageListener.UpdateTypes.MUL;
            case "$min" -> MorphiumStorageListener.UpdateTypes.MIN;
            case "$max" -> MorphiumStorageListener.UpdateTypes.MAX;
            case "$rename" -> MorphiumStorageListener.UpdateTypes.RENAME;
            case "$currentDate" -> MorphiumStorageListener.UpdateTypes.CURRENTDATE;
            case "$push" -> MorphiumStorageListener.UpdateTypes.PUSH;
            case "$pull", "$pullAll" -> MorphiumStorageListener.UpdateTypes.PULL;
            case "$addToSet" -> MorphiumStorageListener.UpdateTypes.ADD_TO_SET;
            case "$pop" -> MorphiumStorageListener.UpdateTypes.POP;
            default -> MorphiumStorageListener.UpdateTypes.CUSTOM;
        };
    }

    /**
     * Like {@link #findOneAndUpdateMapped(Map, boolean, boolean)}, but the result says what the update did (inserted, updated, not matched) and a lost upsert
     * ({@link MorphiumDriverException#isDuplicateKey()}) is returned as {@link UpdateOutcome.Kind#DUPLICATE_KEY}. Only an upsert can lose the insert of this call, so
     * a duplicate key of an update without upsert (a unique index on a modified field) is thrown. Any other failure is thrown, too.
     */
    UpdateOutcome<T> findOneAndUpdateOutcome(Map<String, Object> update, boolean upsert, boolean returnNew) {
        return findOneAndUpdateOutcome(update, upsert, returnNew, null);
    }

    /** as above, with the options that are set; null means none */
    UpdateOutcome<T> findOneAndUpdateOutcome(Map<String, Object> update, boolean upsert, boolean returnNew, FindAndModifyOptions options) {
        Map<String, Object> reply;

        try {
            reply = findAndModifyReply(update, upsert, returnNew, options);
        } catch (MorphiumDriverException e) {
            if (upsert && e.isDuplicateKey()) {
                return UpdateOutcome.duplicateKey();
            }

            throw e;
        }

        T document = unmarshallFindAndModifyValue(reply.get("value"));
        Object lastErrorObject = reply.get("lastErrorObject");
        Object upserted = lastErrorObject instanceof Map<?, ?> m ? m.get("upserted") : null;

        if (upserted != null) {
            return new UpdateOutcome<>(UpdateOutcome.Kind.INSERTED, document, toIdType(upserted));
        }

        boolean updatedExisting = lastErrorObject instanceof Map<?, ?> m ? Boolean.TRUE.equals(m.get("updatedExisting")) : document != null;
        return updatedExisting ? new UpdateOutcome<>(UpdateOutcome.Kind.UPDATED, document, null) : new UpdateOutcome<>(UpdateOutcome.Kind.NOT_MATCHED, null, null);
    }

    /** sends the findAndModify and returns the whole reply ({@code value}, {@code lastErrorObject}); clears the cache */
    @SuppressWarnings("ConstantConditions")
    private Map<String, Object> findAndModifyReply(Map<String, Object> update, boolean upsert, boolean returnNew, FindAndModifyOptions options) {
        // NOTE: unlike the legacy findOneAndUpdate(Map), this method NEVER serves from / writes to
        // the read cache. findOneAndUpdate always has a write side-effect (and, with upsert=true,
        // can insert a new document), so satisfying it from a stale read cache is never correct -
        // the analogous cache-hit branch in the legacy findOneAndUpdate(Map) calls morphium.delete(...)
        // on a cache hit, which for an upsert would DELETE the matched document instead of upserting
        // it (silent data loss) - hence it is intentionally not replicated here.
        morphium.inc(StatisticKeys.NO_CACHED_READS);
        // like the writer path: a listener can veto the update before anything is sent (MOR-072)
        MorphiumStorageListener.UpdateTypes eventType = updateTypeOf(update);
        morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(type), eventType);

        Map<String, Object> queryObject = toQueryObject();
        Map<String, Object> effectiveUpdate = update;

        if (upsert) {
            // GH-593: the values of the filter get into the new document
            UpdateFieldGuards.rejectEncryptedUpsertFilter(morphium.getARHelper(), type, queryObject);
            effectiveUpdate = StoredForms.seedUpsert(queryObject, addGeneratedIdOnInsertIfNeeded(queryObject, update));
        }

        Map<String, Object> reply = null;
        MongoConnection con = null;
        FindAndModifyMongoCommand settings = null;

        try {
            var wc = getMorphium().getWriteConcernForClass(getType());
            con = morphium.getDriver().getPrimaryConnection(wc);
            settings = new FindAndModifyMongoCommand(con).setDb(getDB()).setColl(getCollectionName()).setQuery(Doc.of(queryObject)).setUpdate(Doc.of(effectiveUpdate)).setUpsert(upsert).setNewFlag(returnNew);
            if (options != null && options.getSort() != null) {
                settings.setSort(translateKeys(options.getSort()));
            } else if (getSort() != null && !getSort().isEmpty()) {
                settings.setSort(new Doc(getSort()));
            }

            List<Map<String, Object>> effectiveArrayFilters = options != null && options.getArrayFilters() != null ? options.getArrayFilters() : arrayFilters;

            if (effectiveArrayFilters != null && !effectiveArrayFilters.isEmpty()) {
                settings.setArrayFilters(effectiveArrayFilters);
            }
            if (wc != null) {
                settings.setWriteConcern(wc.asMap());
            }

            Collation effectiveCollation = options != null && options.getCollation() != null ? options.getCollation() : collation;

            if (effectiveCollation != null) {
                settings.setCollation(Doc.of(effectiveCollation.toQueryObject()));
            }

            if (options != null) {
                if (options.getProjection() != null) {
                    settings.setFields(projectionForUpdate(options.getProjection()));
                }

                if (options.getHint() != null) {
                    settings.setHint(options.getHint());
                }

                if (options.getMaxTimeMS() != null) {
                    settings.setMaxTimeMS(options.getMaxTimeMS());
                }
            }

            reply = settings.executeReply();
            settings.releaseConnection();
            settings = null;
            con = null;
        } catch (MorphiumDriverException e) {
            // MorphiumDriverException is already an unchecked exception (see
            // MorphiumDriverExceptionTest) — let it propagate as-is so callers can catch it
            // specifically, instead of masking it behind a generic RuntimeException. For an
            // atomic write, the caller must be able to distinguish "no match" (null return,
            // upsert=false) from "the write failed". The write may have been applied all the same (a write
            // concern that was not met), so cached reads cannot be trusted.
            morphium.getCache().clearCacheIfNecessary(type);
            throw e;
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        if (morphium.getCache() != null) {
            morphium.getCache().clearCacheIfNecessary(type);
        }

        morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(type), eventType);
        return reply;
    }

    /** the keys of a sort or projection document as the stored names (Java names, aliases and dotted paths through embedded documents are translated) */
    private Map<String, Object> translateKeys(Map<String, Object> source) {
        Map<String, Object> ret = new Doc();
        source.forEach((k, v) -> ret.put(getARHelper().resolveFieldPath(type, k), v));
        return ret;
    }

    /** a projection for the findAndModify command: translated keys; an inclusion also keeps class_name, which a polymorphic entity needs to be read */
    private Map<String, Object> projectionForUpdate(Map<String, Object> projection) {
        Map<String, Object> ret = translateKeys(projection);
        boolean inclusion = ret.entrySet().stream().anyMatch(e -> !"_id".equals(e.getKey()) && (e.getValue() instanceof Number n ? n.intValue() != 0 : !Boolean.FALSE.equals(e.getValue())));

        if (inclusion) {
            ret.putIfAbsent("class_name", 1);
        }

        return ret;
    }

    private T unmarshallFindAndModifyValue(Object value) {
        if (value == null) {
            return null;
        }

        @SuppressWarnings("unchecked")
        T unmarshall = morphium.getMapper().deserialize(type, (Map<String, Object>) value);

        if (unmarshall != null) {
            morphium.firePostLoadEvent(unmarshall);
            updateLastAccess(unmarshall);
        }

        return unmarshall;
    }

    /**
     * The count form of an update, for {@link UpdateBuilder#updateOne()} / {@link UpdateBuilder#updateMany()}: sends the already mapped update document as one
     * {@code update} command (the only command with {@code multi}). Like {@link #findOneAndUpdateMapped(Map, boolean, boolean)} it adds a generated {@code _id}
     * for an upsert, never uses the read cache and clears it after the write.
     * <p>
     * The update command REPORTS errors in its reply instead of throwing; this method turns them into exceptions, so a lost conditional upsert looks the same on a real
     * MongoDB and on the InMemoryDriver: a {@code writeErrors} entry becomes a {@link MorphiumDriverException} whose {@code mongoCode} is the code of the first error
     * (so {@code isDuplicateKey()} works) and which carries the write errors; the message names the counts of the reply, because documents may have been updated before
     * the error (ordered multi updates stop at the first error and do not roll back). A {@code writeConcernError} (the write is applied, but not acknowledged as
     * requested) is thrown, too, and the message says that the write was applied.
     */
    UpdateResult updateMapped(Map<String, Object> update, boolean upsert, boolean multiple) {
        morphium.inc(StatisticKeys.NO_CACHED_READS);
        MorphiumStorageListener.UpdateTypes eventType = updateTypeOf(update);
        morphium.firePreUpdateEvent(morphium.getARHelper().getRealClass(type), eventType);
        Map<String, Object> queryObject = toQueryObject();

        if (upsert) {
            UpdateFieldGuards.rejectEncryptedUpsertFilter(morphium.getARHelper(), type, queryObject);
        }

        Map<String, Object> effectiveUpdate = upsert ? StoredForms.seedUpsert(queryObject, addGeneratedIdOnInsertIfNeeded(queryObject, update)) : update;
        Map<String, Object> reply;
        MongoConnection con = null;
        UpdateMongoCommand cmd = null;

        try {
            var wc = getMorphium().getWriteConcernForClass(getType());
            con = morphium.getDriver().getPrimaryConnection(wc);
            cmd = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setDb(getDB()).setColl(getCollectionName());

            if (wc != null) {
                cmd.setWriteConcern(wc.asMap());
            }

            cmd.addUpdate(Doc.of(queryObject), Doc.of(effectiveUpdate), null, upsert, multiple, collation, arrayFilters, null);
            reply = cmd.execute();
            cmd.releaseConnection();
            cmd = null;
            con = null;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        morphium.inc(StatisticKeys.WRITES);

        if (morphium.getCache() != null) {
            morphium.getCache().clearCacheIfNecessary(type);
        }

        // fired before the reply is turned into an exception, like the writer path does for a rejected write
        morphium.firePostUpdateEvent(morphium.getARHelper().getRealClass(type), eventType);
        return toUpdateResult(reply);
    }

    @SuppressWarnings("unchecked")
    private UpdateResult toUpdateResult(Map<String, Object> reply) {
        if (reply == null) {
            return UpdateResult.unacknowledged();
        }

        long n = reply.get("n") instanceof Number ? ((Number) reply.get("n")).longValue() : -1;
        long modified = reply.get("nModified") instanceof Number ? ((Number) reply.get("nModified")).longValue() : 0;
        List<Map<String, Object>> upserted = reply.get("upserted") instanceof List ? (List<Map<String, Object>>) reply.get("upserted") : List.of();

        MorphiumDriverException rejection = WriteReplyErrors.rejectionOf(getDB(), getCollectionName(), reply);

        if (rejection != null) {
            throw rejection;
        }

        if (n < 0) {
            return UpdateResult.unacknowledged();
        }

        Object upsertedId = upserted.isEmpty() ? null : toIdType(upserted.get(0).get("_id"));
        return new UpdateResult(Math.max(0, n - upserted.size()), modified, upsertedId, true);
    }

    /** the id as the entity's {@code @Id} field holds it (the driver may hand out a MorphiumId for an ObjectId) */
    private Object toIdType(Object id) {
        if (id == null) {
            return null;
        }

        try {
            Class<?> idType = getARHelper().getIdField(type).getType();

            if (idType.equals(String.class) && !(id instanceof String)) {
                return id.toString();
            }

            if (idType.equals(ObjectId.class) && id instanceof MorphiumId) {
                return new ObjectId(((MorphiumId) id).getBytes());
            }
        } catch (RuntimeException e) {
            // an entity without a usable @Id field: return the id as it is
        }

        return id;
    }

    /**
     * When performing an upsert-style findOneAndUpdate, MongoDB would otherwise assign a
     * server-generated ObjectId to newly inserted documents. Morphium's store()-path always
     * assigns a client-side id first (see MorphiumWriterImpl#setIdIfNull) so that String @Id
     * fields end up with a MorphiumId-based UUID string rather than an ObjectId. This helper
     * mirrors that behaviour for the upsert-insert case by adding a generated id via
     * $setOnInsert - but ONLY if the caller has not already pinned down the id explicitly
     * (via the query filter or via $set/$setOnInsert in the update document). The filter pins the id if it has an
     * {@code _id} key at top level or if the server seeds the id from it, see {@link UpsertFilterInspector}.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> addGeneratedIdOnInsertIfNeeded(Map<String, Object> queryObject, Map<String, Object> update) {
        if (UpsertFilterInspector.pinsId(queryObject)) {
            return update;
        }

        Object setOnInsert = update.get("$setOnInsert");
        if (setOnInsert instanceof Map && ((Map<String, Object>) setOnInsert).containsKey("_id")) {
            return update;
        }

        Object set = update.get("$set");
        if (set instanceof Map && ((Map<String, Object>) set).containsKey("_id")) {
            return update;
        }

        Field idField = getARHelper().getIdField(type);
        Object generatedId;

        if (idField.getType().equals(MorphiumId.class)) {
            generatedId = new MorphiumId();
        } else if (idField.getType().equals(ObjectId.class)) {
            generatedId = new ObjectId();
        } else if (idField.getType().equals(String.class)) {
            generatedId = new MorphiumId().toString();
        } else if (idField.getType().isAssignableFrom(MorphiumId.class)) {
            generatedId = new MorphiumId();
        } else {
            throw new IllegalArgumentException("Cannot generate ID of non-ID-Type");
        }

        Map<String, Object> newUpdate = new LinkedHashMap<>(update);
        Map<String, Object> newSetOnInsert = setOnInsert instanceof Map ? new LinkedHashMap<>((Map<String, Object>) setOnInsert) : new LinkedHashMap<>();
        newSetOnInsert.put("_id", generatedId);
        newUpdate.put("$setOnInsert", newSetOnInsert);
        return newUpdate;
    }

    public T findOneAndUpdateEnums(Map<Enum, Object> update) {
        Map<String, Object> updates = new HashMap<>();

        for (Map.Entry<Enum, Object> e : update.entrySet()) {
            updates.put(e.getKey().name(), e.getValue());
        }

        return findOneAndUpdate(updates);
    }

    public AnnotationAndReflectionHelper getARHelper() {
        if (arHelper == null) {
            arHelper = morphium.getARHelper();
        }

        return arHelper;
    }

    public Query<T> setARHelper(AnnotationAndReflectionHelper ar) {
        arHelper = ar;
        return this;
    }

    public long complexQueryCount(Map<String, Object> query) {
        long ret = 0;
        MongoConnection con = null;
        CountMongoCommand cmd = null;
        try {
            con = morphium.getDriver().getReadConnection(getRP());
            cmd = new CountMongoCommand(con).setColl(collectionName).setDb(getDB()).setQuery(Doc.of(query));
            Entity et = getARHelper().getAnnotationFromClass(getType(), Entity.class);

            if (et != null) {
                cmd.setReadConcern(Doc.of("level", et.readConcernLevel().name()));
            }

            ret = cmd.getCount();
            cmd.releaseConnection();
            cmd = null;
            con = null;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        return ret;
    }

    public Query<T> rawQuery(Map<String, Object> query) {
        if ((orQueries != null && !orQueries.isEmpty()) || (norQueries != null && !norQueries.isEmpty()) || (andExpr != null && !andExpr.isEmpty()) || where != null) {
            throw new IllegalArgumentException("Cannot add raw query, when standard query already set!");
        }

        rawQuery = query;
        return this;
    }

    /**
     * runs a raw query map against the collection with sort, skip and limit.
     *
     * @param query - query to be sent
     * @param sort
     * @param skip - amount to skip
     * @param limit - maximium number of results
     * @return
     * @deprecated use {@link #rawQuery(Map)} to set the query and the standard API
     *             ({@code sort()}, {@code skip()}, {@code limit()}, {@code asList()}) instead;
     *             will be removed in 7.0
     */
    @SuppressWarnings("DeprecatedIsStillUsed")

    @Deprecated(since = "6.3", forRemoval = true)
    public List<T> complexQuery(Map<String, Object> query, Map<String, Integer> sort, int skip, int limit) {
        Cache ca = getARHelper().getAnnotationFromHierarchy(type, Cache.class); // type.getAnnotation(Cache.class);
        boolean useCache = useReadCache(ca);
        Map<String, Object> lst = getFieldListForQuery();
        String ck = null;
        if (useCache) {
            ck = forIdCache(morphium.getCache().getCacheKey(type, query, sort, lst, getCollectionName(), skip, limit, getCollation() == null ? null : getCollation().toQueryObject()));

            List<T> cached = morphium.getCache().getFromCache(type, ck);
            if (cached != null) {
                return cached;
            }
        }
        long start = System.currentTimeMillis();
        List<T> ret = new ArrayList<>();
        List<Map<String, Object>> obj = null;
        Map<String, Object> findMetaData = new HashMap<>();
        FindCommand settings = getFindCmd();

        try {
            // complexQueryOne(Map) has no sort: nothing to sort by is an empty sort, not a NullPointerException (MOR-157)
            settings.setFilter(query).setSkip(skip).setSort(sort == null ? new LinkedHashMap<>() : new LinkedHashMap<>(sort)).setLimit(limit);

            if (collation != null) {
                settings.setCollation(getCollation().toQueryObject());
            }

            obj = settings.execute();
        } finally {
            morphium.getDriver().releaseConnection(settings.getConnection());
        }
        for (Map<String, Object> in : obj) {
            T unmarshall = morphium.getMapper().deserialize(type, in);

            if (unmarshall != null) {
                ret.add(unmarshall);
            }
        }
        srv = (String) findMetaData.get("server");

        // morphium.fireProfilingReadEvent(this, System.currentTimeMillis() - start,
        // ReadAccessType.AS_LIST);
        if (useCache) {
            morphium.getCache().addToCache(ck, type, ret);
        }
        return ret;
    }

    public Map<String, Object> getFieldListForQuery() {
        List<Field> fldlst = null;

        if (type != null) {
            fldlst = getARHelper().getAllFields(type);
        }

        Map<String, Object> lst = new HashMap<>();

        if (type != null) {
            Entity e = getARHelper().getAnnotationFromHierarchy(type, Entity.class);

            if (e.polymorph()) {
                // lst.put("class_name", 1);
                return new HashMap<>();
            }
        }

        lst.put("_id", 1);

        if (fieldList != null) {
            lst.putAll(fieldList);
            boolean negative = true;

            for (Object v : fieldList.values()) {
                if (!v.equals(0)) {
                    negative = false;
                    break;
                }
            }

            boolean positive = true;

            for (Object v : fieldList.values()) {
                if (v.equals(0)) {
                    positive = false;
                    break;
                }
            }

            if (negative && positive) {
                throw new RuntimeException("Projection cannot add _and_ remove fields!");
            }

            // the _id added above, not one the caller hid
            if (negative && !fieldList.containsKey("_id")) {
                lst.remove("_id");
            }
        } else {
            if (fldlst != null) {
                for (Field f : fldlst) {
                    if (f.isAnnotationPresent(AdditionalData.class)) {
                        // to enable additional data
                        lst = new HashMap<>();
                        break;
                    }

                    if (f.isAnnotationPresent(Aliases.class)) {
                        for (String n : f.getAnnotation(Aliases.class).value()) {
                            lst.put(n, 1);
                        }
                    }

                    String n = getARHelper().getMongoFieldName(type, f.getName());

                    // prevent Query failed with error code 16410 and error message 'FieldPath field
                    // names may not start with '$'.'
                    if (!n.startsWith("$jacoco")) {
                        lst.put(n, 1);
                    }
                }
            } else {
                lst = new HashMap<>();
            }
        }

        return lst;
    }

    public Map<String, Object> explainDistinct(String field, ExplainVerbosity verbosity) {
        MongoConnection con = null;
        DistinctMongoCommand cmd = null;
        String mongoField = getARHelper().getMongoFieldName(type, field);

        try {
            con = morphium.getDriver().getPrimaryConnection(null);
            cmd = new DistinctMongoCommand(con).setDb(getDB()).setColl(getCollectionName()).setKey(mongoField).setQuery(Doc.of(toQueryObject()));

            if (getCollation() != null) {
                cmd.setCollation(getCollation().toQueryObject());
            }

            cmd.setHint(getHint());

            if (getMaxTimeMS() > 0) {
                cmd.setMaxTimeMS(getMaxTimeMS());
            }

            DistinctMongoCommand explained = cmd;
            var result = morphium.runDistinctWithHint(explained, () -> explained.explain(verbosity));
            cmd.releaseConnection();
            cmd = null;
            con = null;
            return result;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    public List<?> distinct(String field) {
        MongoConnection con = null;
        DistinctMongoCommand cmd = null;
        String mongoField = getARHelper().getMongoFieldName(type, field);

        try {
            con = morphium.getDriver().getPrimaryConnection(null);
            cmd = new DistinctMongoCommand(con).setDb(getDB()).setColl(getCollectionName()).setKey(mongoField).setQuery(Doc.of(toQueryObject()));

            if (getCollation() != null) {
                cmd.setCollation(getCollation().toQueryObject());
            }

            cmd.setHint(getHint());

            if (getMaxTimeMS() > 0) {
                cmd.setMaxTimeMS(getMaxTimeMS());
            }

            DistinctMongoCommand executed = cmd;
            var result = morphium.runDistinctWithHint(executed, () -> executed.execute());
            cmd.releaseConnection();
            cmd = null;
            con = null;
            return getARHelper().binariesAsDeclared(type, field, result);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    public T complexQueryOne(Map<String, Object> query) {
        return complexQueryOne(query, null, 0);
    }

    public T complexQueryOne(Map<String, Object> query, Map<String, Integer> sort, int skip) {
        List<T> ret = complexQuery(query, sort, skip, 1);

        if (ret != null && !ret.isEmpty()) {
            return ret.get(0);
        }

        return null;
    }

    public T complexQueryOne(Map<String, Object> query, Map<String, Integer> sort) {
        return complexQueryOne(query, sort, 0);
    }

    public int getLimit() {
        return limit;
    }

    public int getSkip() {
        return skip;
    }

    public Map<String, Object> getSort() {
        return sort;
    }

    public Query<T> addChild(FilterExpression ex) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add child expression when raw query is defined!");
        }

        andExpr.add(ex);
        return this;
    }

    public Query<T> where(String wh) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add where when raw query is defined!");
        }

        FilterExpression w = new FilterExpression();
        w.setField("$where");
        w.setValue(wh);
        andExpr.add(w);
        where = wh;
        return this;
    }

    public MongoField<T> f(Enum f) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add field query when raw query is defined!");
        }

        return f(f.name());
    }

    public MongoField<T> f(String ... f) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add field query when raw query is defined!");
        }

        StringBuilder b = new StringBuilder();

        for (String e : f) {
            b.append(e);
            b.append(".");
        }

        b.deleteCharAt(b.length() - 1);
        return f(b.toString());
    }

    public MongoField<T> f(Enum ... f) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add field query when raw query is defined!");
        }

        StringBuilder b = new StringBuilder();

        for (Enum e : f) {
            b.append(e.name());
            b.append(".");
        }

        b.deleteCharAt(b.length() - 1);
        return f(b.toString());
    }

    @SuppressWarnings({"ConstantConditions", "CommentedOutCode"})
    public MongoField<T> f(String f) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add field query when raw query is defined!");
        }

        StringBuilder fieldPath = new StringBuilder();
        String cf;
        Class<?> clz = type;

        if (additionalDataPresent && !f.contains(".")) {
            MongoField<T> fld = new MongoFieldImpl<>();
            fld.setFieldString(f);
            fld.setMapper(morphium.getMapper());
            fld.setQuery(this);
            log.debug("Not checking field name, additionalData is present");
            return fld;
        }

        if (additionalDataPresent) {
            // MOR-043: the entity takes free-form keys, so an unknown segment cannot be rejected; a known path is translated like an update does
            MongoField<T> fld = new MongoFieldImpl<>();
            fld.setFieldString(getARHelper().resolveFieldPath(type, f));
            fld.setMapper(morphium.getMapper());
            fld.setQuery(this);
            return fld;
        }

        if (f.contains(".")) {
            String[] fieldNames = f.split("\\.");
            int consumed = 0;

            for (String fieldName : fieldNames) {
                consumed++;
                String fieldNameInstance = getARHelper().getMongoFieldName(clz, fieldName);
                Field field = getARHelper().getField(clz, fieldNameInstance);

                if (field == null) {
                    log.warn("Field " + fieldNameInstance + " not found!");
                } else {
                    // if (field.isAnnotationPresent(Reference.class)) {
                    // //cannot join
                    // throw new IllegalArgumentException("cannot subquery references: " +
                    // fieldNameInstance + " of type " + clz.getName() + " has @Reference");
                    // }
                    fieldPath.append(fieldNameInstance);
                    fieldPath.append('.');
                    clz = field.getType();

                    if (List.class.isAssignableFrom(clz) || Collection.class.isAssignableFrom(clz) || Array.class.isAssignableFrom(clz) || Set.class.isAssignableFrom(clz)
                            || Map.class.isAssignableFrom(clz)) {
                        if (log.isDebugEnabled()) {
                            log.debug("Cannot check fields in generic lists or maps");
                        }

                        clz = Object.class;
                    }

                    if (clz.equals(Object.class)) {
                        break;
                    }
                }
            }

            if (clz.equals(Object.class)) {
                // MOR-043: behind a List, a Map or an Object field the names are not known; the segments up to and including that field are translated (as
                // resolveFieldPath does for an update), the rest is taken as written. It used to be the whole path as written, the leading segments included.
                StringBuilder rest = new StringBuilder();

                for (int i = consumed; i < fieldNames.length; i++) {
                    rest.append('.').append(fieldNames[i]);
                }

                cf = fieldPath.length() == 0 ? f : fieldPath.substring(0, fieldPath.length() - 1) + rest;
            } else {
                cf = fieldPath.substring(0, fieldPath.length() - 1);
            }
        } else {
            cf = getARHelper().getMongoFieldName(clz, f);
        }

        MongoField<T> fld = new MongoFieldImpl<>();
        fld.setFieldString(cf);
        fld.setMapper(morphium.getMapper());
        fld.setQuery(this);
        return fld;
    }

    @SafeVarargs

    public final Query<T> or (Query<T>... qs) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add or queries when raw query is defined!");
        }

        orQueries.addAll(Arrays.asList(qs));
        return this;
    }

    public Query<T> or (List<Query<T >> qs) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add or queries when raw query is defined!");
        }
        orQueries.addAll(qs);
        return this;
    }

    @SuppressWarnings("unused")
    private Query<T> getClone() {
        return clone();
    }

    @SafeVarargs

    public final Query<T> nor(Query<T>... qs) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add nor queries when raw query is defined!");
        }

        norQueries.addAll(Arrays.asList(qs));
        return this;
    }

    /**
     * The number of documents a query returns, updates or deletes at most; 0 means no limit.
     * <p>
     * For updates and deletes of the direct writer with {@code multiple} set: a limit of 1 without sort and skip is the single write. Otherwise the ids of the
     * documents are read first, with filter, sort, skip, collation and hint, and each of them is written by its own statement, which keeps the filter. If a
     * document stopped matching in between, further ids are read, but no more after 10,000 were tried: then fewer than the limit can be written. The call is not
     * atomic as a whole. Without {@code multiple} one document is written whatever the limit is, and a negative limit is refused. With a collation under which
     * two String ids are equal, a statement can hit the other one of them; still no more than the limit is written. Writes of {@code @WriteBuffer} classes refuse a
     * limit above 1.
     */
    public Query<T> limit(int i) {
        limit = i;
        return this;
    }

    public Query<T> skip(int i) {
        skip = i;
        return this;
    }

    /**
     * this does not check for existence of the Field! Key in the map can be any
     * text
     *
     * @param n
     * @return
     */

    public Query<T> sort(Map<String, Integer> n) {
        sort = new LinkedHashMap<>();

        for (var e : n.entrySet()) {
            sort.put(e.getKey(), e.getValue());
        }

        return this;
    }

    public Query<T> sortEnum(Map<Enum, Integer> n) {
        sort = new HashMap<>();

        for (Map.Entry<Enum, Integer> e : n.entrySet()) {
            sort.put(morphium.getARHelper().getMongoFieldName(getType(), e.getKey().name()), e.getValue());
        }

        return this;
    }

    public Query<T> sort(String ... prefixedString) {
        Map<String, Integer> m = new LinkedHashMap<>();

        for (String i : prefixedString) {
            String fld = i;
            int val = 1;

            if (i.startsWith("-")) {
                fld = i.substring(1);
                val = -1;
            } else if (i.startsWith("+")) {
                fld = i.substring(1);
                val = 1;
            }

            if (!fld.contains(".") && !fld.startsWith("$")) {
                fld = getARHelper().getMongoFieldName(type, fld);
            }

            m.put(fld, val);
        }

        return sort(m);
    }

    public Query<T> sort(Enum ... naturalOrder) {
        Map<String, Integer> m = new LinkedHashMap<>();

        for (Enum i : naturalOrder) {
            String fld = getARHelper().getMongoFieldName(type, i.name());
            m.put(fld, 1);
        }

        return sort(m);
    }

    public void countAll(final AsyncOperationCallback<T> c) {
        if (c == null) {
            throw new IllegalArgumentException("Not really useful to read from db and not use the result");
        }

        Runnable r = ()-> {
            long start = System.currentTimeMillis();

            try {
                long ret = countAll();
                c.onOperationSucceeded(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, null, null, ret);
            } catch (Exception e) {
                c.onOperationError(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, e.getMessage(), e, null);
            }
        };
        getExecutor().submit(r);
    }

    public Map<String, Object> explainCount(ExplainVerbosity verbosity) throws MorphiumDriverException {
        MongoConnection con = null;
        CountMongoCommand cmd = null;

        try {
            con = getMorphium().getDriver().getReadConnection(getRP());
            cmd = getCountCommand(con);
            var result = cmd.explain(verbosity);
            cmd.releaseConnection();
            cmd = null;
            con = null;
            return result;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }

    /**
     * Counts the documents this query matches; 0 when none matches. A count that could not be executed raises the
     * {@link de.caluga.morphium.driver.MorphiumDriverException}, as {@link #get()} does for the same query (MOR-139, #211); before 7.0 it was logged and answered with 0.
     */
    public long countAll() {
        morphium.inc(StatisticKeys.READS);
        long start = System.currentTimeMillis();
        long ret = 0;;

        if (where != null) {
            log.warn("efficient counting with $where is not possible... need to iterate!");
            int lim = limit;
            int sk = skip;
            skip = 0;
            limit = 0;
            Map<String, Object> fld = fieldList;
            fieldList = null;
            addProjection("_id"); // only read ids
            int count = 0;

            for (T elem : asIterable()) {
                count++;
            }

            limit = lim;
            skip = sk;
            fieldList = fld;
            return count;
        }

        MongoConnection con = null;
        CountMongoCommand cmd = null;

        try {
            con = getMorphium().getDriver().getReadConnection(getRP());
            cmd = getCountCommand(con);
            ret = cmd.getCount();
            cmd.releaseConnection();
            cmd = null;
            con = null;
        } finally {
            // a count that failed is not a count of 0 (MOR-139, #211): the exception goes to the caller, the connection is released here
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        // morphium.fireProfilingReadEvent(Query.this, System.currentTimeMillis() -
        // start, ReadAccessType.COUNT);
        return ret;
    }

    private CountMongoCommand getCountCommand(MongoConnection con) {
        if (andExpr.isEmpty() && orQueries.isEmpty() && norQueries.isEmpty() && rawQuery == null) {
            CountMongoCommand settings = new CountMongoCommand(con).setDb(getDB()).setColl(getCollectionName());
            // .setQuery(Doc.of(this.toQueryObject()))

            if (getCollation() != null) {
                settings.setCollation(getCollation().toQueryObject());
            }

            if (morphium.getReadConcernForClass(getType()) != null) {
                settings.setReadConcern(Map.of("level", morphium.getReadConcernForClass(getType()).name()));
            }

            return settings;
            // .setReadConcern(getRP().);
        } else {
            var cmd = new CountMongoCommand(con).setDb(getDB()).setColl(getCollectionName()).setQuery(Doc.of(toQueryObject()));

            if (getCollation() != null) {
                cmd.setCollation(getCollation().toQueryObject());
            }

            if (morphium.getReadConcernForClass(getType()) != null) {
                cmd.setReadConcern(Map.of("level", morphium.getReadConcernForClass(getType()).name()));
            }

            return cmd;
        }
    }

    private de.caluga.morphium.driver.ReadPreference getRP() {
        if (readPreferenceLevel == null) {
            var t = morphium.getReadPreferenceForClass(getType());
            return t;
        }

        switch (readPreferenceLevel) {
            case PRIMARY:
                return de.caluga.morphium.driver.ReadPreference.primary();

            case PRIMARY_PREFERRED:
                return de.caluga.morphium.driver.ReadPreference.primaryPreferred();

            case SECONDARY:
                return de.caluga.morphium.driver.ReadPreference.secondary();

            case SECONDARY_PREFERRED:
                return de.caluga.morphium.driver.ReadPreference.secondaryPreferred();

            case NEAREST:
                return de.caluga.morphium.driver.ReadPreference.nearest();

            default:
                return null;
        }
    }

    public Map<String, Object> toQueryObject() {
        if (this.rawQuery != null) {
            return this.rawQuery;
        }

        Map<String, Object> o = new LinkedHashMap<>();
        List<Map<String, Object>> lst = new ArrayList<>();
        boolean onlyAnd = orQueries.isEmpty() && norQueries.isEmpty();

        if (andExpr.size() == 1 && onlyAnd) {
            return andExpr.get(0).dbObject();
        }
        if (andExpr.isEmpty() && onlyAnd) {
            return o;
        }
        if (!andExpr.isEmpty()) {
            for (FilterExpression ex : andExpr) {
                lst.add(ex.dbObject());
            }

            o.put("$and", lst);
            lst = new ArrayList<>();
        }
        if (!orQueries.isEmpty()) {
            for (Query<T> ex : orQueries) {
                lst.add(ex.toQueryObject());
            }

            if (o.get("$and") != null) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> andList = (List<Map<String, Object>>) o.get("$and");
                andList.add(UtilsMap.of("$or", lst));
            }

            else {
                o.put("$or", lst);
            }
        }
        if (!norQueries.isEmpty()) {
            // MOR-067: the list of the or queries is already part of the result, the nor queries get their own
            lst = new ArrayList<>();

            for (Query<T> ex : norQueries) {
                lst.add(ex.toQueryObject());
            }

            if (o.get("$and") != null) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> andList = (List<Map<String, Object>>) o.get("$and");
                andList.add(UtilsMap.of("$nor", lst));
            }

            else {
                o.put("$nor", lst);
            }
        }
        return o;
    }

    public Query<T> expr(Expr exp) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add filter expression when raw query is defined!");
        }

        FilterExpression fe = new FilterExpression();
        fe.setField("$expr");
        fe.setValue(exp.toQueryObject());
        andExpr.add(fe);
        return this;
    }

    public Query<T> matchesJsonSchema(Map<String, Object> schemaDef) {
        if (rawQuery != null) {
            throw new IllegalArgumentException("Cannot add jason schema match when raw query is defined!");
        }

        FilterExpression fe = new FilterExpression();
        fe.setField("$jsonSchema");
        fe.setValue(schemaDef);
        andExpr.add(fe);
        return this;
    }

    @SuppressWarnings("unchecked")

    public Query<T> matchesJsonSchema(String schemaDef) throws RuntimeException {
        try {
            @SuppressWarnings("unchecked")
            Map<String, Object> map = (Map<String, Object>) JsonParser.parse(schemaDef);
            return matchesJsonSchema(map);
        } catch (Exception e) {
            throw MorphiumException.unchecked(e);
        }
    }

    public Class <? extends T > getType() {
        return type;
    }

    public Query<T> setType(Class <? extends T > type) {
        this.type = type;

        if (morphium == null) {
            return this;
        }

        DefaultReadPreference pr = getARHelper().getAnnotationFromHierarchy(type, DefaultReadPreference.class);

        if (pr != null) {
            setReadPreferenceLevel(pr.value());
        }

        @SuppressWarnings("unchecked")
        List<String> fields = getARHelper().getFields(type, AdditionalData.class);
        additionalDataPresent = fields != null && !fields.isEmpty();
        return this;
    }

    public void asList(final AsyncOperationCallback<T> callback) {
        if (callback == null) {
            throw new IllegalArgumentException("callback is null");
        }

        Runnable r = ()-> {
            long start = System.currentTimeMillis();

            try {
                List<T> lst = asList();
                callback.onOperationSucceeded(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, lst, null);
            } catch (Exception e) {
                callback.onOperationError(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, e.getMessage(), e, null);
            }
        };
        getExecutor().submit(r);
    }

    @SuppressWarnings("unchecked")

    public List<Map<String, Object>> asMapList() {
        morphium.inc(StatisticKeys.READS);
        // the read cache is not used: it is kept per class and Map.class is cleared by no write
        morphium.inc(StatisticKeys.NO_CACHED_READS);
        List<Map<String, Object>> ret = new ArrayList<>();
        FindCommand settings = getFindCmd();

        try {
            ret = settings.execute();
            srv = (String) settings.getMetaData().get("server");
        } finally {
            settings.releaseConnection();
        }
        // morphium.fireProfilingReadEvent(this, System.currentTimeMillis() - start,
        // ReadAccessType.AS_LIST);

        if (type == null) {
            return new ArrayList<>(ret);
        }

        morphium.firePostLoad(ret);
        List<Map<String, Object>> result = new ArrayList<>();

        for (var o : ret) {
            result.add(new HashMap<>(o));
        }

        return result;
    }

    @SuppressWarnings("unchecked")
    public QueryIterator<Map<String, Object>> asMapIterable() {
        QueryIterator<Map<String, Object>> it = new QueryIterator<>();
        it.setQuery((Query<Map<String, Object>>) (Query<?>) this);
        return it;
    }

    @SuppressWarnings("unchecked")
    public List<T> asList() {
        if (type == null) {
            return (List<T>)asMapList();
        }

        morphium.inc(StatisticKeys.READS);
        Cache c = getARHelper().getAnnotationFromHierarchy(type, Cache.class); // type.getAnnotation(Cache.class);
        boolean useCache = useReadCache(c);

        String ck = null;
        if (useCache) {
            ck = forIdCache(morphium.getCache().getCacheKey(this));
            List<T> cached = morphium.getCache().getFromCache(type, ck);
            if (cached != null) {
                morphium.inc(StatisticKeys.CHITS);
                return cached;
            }

            morphium.inc(StatisticKeys.CMISS);
        } else {
            morphium.inc(StatisticKeys.NO_CACHED_READS);
        }

        long start = System.currentTimeMillis();
        Map<String, Object> lst = getFieldListForQuery();
        List<T> ret = new ArrayList<>();
        ret.clear();
        FindCommand cmd = getFindCmd();

        try {
            Map<String, Object> queryObject = toQueryObject();

            if (queryObject != null) {
                cmd.setFilter(Doc.of(queryObject));
            }

            if (collation != null) {
                cmd.setCollation(Doc.of(collation.toQueryObject()));
            }

            if (sort != null) {
                cmd.setSort(new Doc(sort));
            }

            var query = cmd.execute();
            srv = (String) cmd.getMetaData().get("server");
            cmd.releaseConnection();
            cmd = null;

            for (Map<String, Object> o : query) {
                T unmarshall = morphium.getMapper().deserialize(type, o);

                if (unmarshall != null) {
                    ret.add(unmarshall);
                    updateLastAccess(unmarshall);
                    morphium.firePostLoadEvent(unmarshall);
                }
            }
        } finally {
            if (cmd != null && cmd.getConnection() != null) {
                cmd.releaseConnection();
            }
        }

        // morphium.fireProfilingReadEvent(this, System.currentTimeMillis() - start,
        // ReadAccessType.AS_LIST);

        if (useCache) {
            morphium.getCache().addToCache(ck, type, ret);
        }

        morphium.firePostLoad(ret);
        return ret;
    }

    public QueryIterator<T> asIterable() {
        QueryIterator<T> it = new QueryIterator<>();
        it.setQuery(this);
        return it;
    }

    public QueryIterator<T> asIterable(int windowSize) {
        QueryIterator<T> it = new QueryIterator<>();
        it.setWindowSize(windowSize);
        it.setQuery(this);
        return it;
    }

    /**
     * Returns a {@link Stream} backed by a MongoDB cursor. The stream is lazy —
     * elements are fetched on demand, not loaded into memory all at once.
     *
     * <p><b>Warning — resource leak!</b> The returned stream holds an open MongoDB
     * cursor and driver connection. Java streams do <em>not</em> auto-close after
     * terminal operations. You <b>must</b> use try-with-resources:</p>
     * <pre>{@code
     * try (Stream<T> s = query.stream()) {
     *     s.filter(u -> u.getAge() > 18).forEach(System.out::println);
     * }
     * }</pre>
     * <p>Without try-with-resources the cursor stays open until the server-side
     * timeout (default 10 minutes), consuming a connection slot.</p>
     *
     * @return a closeable Stream backed by the query cursor
     */
    public Stream<T> stream() {
        QueryIterator<T> it = asIterable();
        Spliterator<T> spliterator = Spliterators.spliteratorUnknownSize(
            it, Spliterator.ORDERED);
        return StreamSupport.stream(spliterator, false).onClose(it::close);
    }

    /**
     * Returns a {@link Stream} backed by a MongoDB cursor with the given batch size.
     *
     * <p><b>Warning:</b> Must be used with try-with-resources — see {@link #stream()}.</p>
     *
     * @param batchSize number of documents fetched per cursor round-trip
     * @return a closeable Stream backed by the query cursor
     * @see #stream()
     */
    public Stream<T> stream(int batchSize) {
        QueryIterator<T> it = asIterable(batchSize);
        Spliterator<T> spliterator = Spliterators.spliteratorUnknownSize(
            it, Spliterator.ORDERED);
        return StreamSupport.stream(spliterator, false).onClose(it::close);
    }

    // public QueryIterator<T> asIterable(QueryIterator<T> ret) {
    //     try {
    //         ret.setQuery(this);
    //         return ret;
    //     } catch (Exception e) {
    //         throw new RuntimeException(e);
    //     }
    // }

    public MorphiumCursor getCursor() throws MorphiumDriverException {
        var fnd = getFindCmd();
        return fnd.executeIterable(getBatchSize());
    }

    // public QueryIterator<T> asIterable(int windowSize, Class<? extends QueryIterator<T>> it) {
    //     try {
    //         QueryIterator<T> ret = it.getDeclaredConstructor().newInstance();
    //         // ret.setWindowSize(windowSize);
    //         return asIterable(ret);
    //     } catch (Exception e) {
    //         throw new RuntimeException(e);
    //     }
    // }

    @SuppressWarnings("CommentedOutCode")
    private void updateLastAccess(T unmarshall) {
        if (!autoValuesEnabled) {
            return;
        }

        if (!morphium.isAutoValuesEnabledForThread()) {
            return;
        }

        if (getARHelper().isAnnotationPresentInHierarchy(type, LastAccess.class)) {
            @SuppressWarnings("unchecked")
            List<String> lst = getARHelper().getFields(type, LastAccess.class);

            for (String ctf : lst) {
                Field f = getARHelper().getField(type, ctf);

                if (f != null) {
                    MongoConnection con = null;
                    UpdateMongoCommand settings = null;

                    try {
                        con = getMorphium().getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(getType()));
                        long currentTime = System.currentTimeMillis();
                        // MOR-052: what is written to the document is what is set on the entity: a Date, the formatted text or the milliseconds, not always the milliseconds
                        Object stored;

                        if (f.getType().equals(Date.class)) {
                            stored = new Date(currentTime);
                            f.set(unmarshall, stored);
                        } else if (f.getType().equals(String.class)) {
                            LastAccess ctField = f.getAnnotation(LastAccess.class);
                            SimpleDateFormat df = new SimpleDateFormat(ctField.dateFormat());
                            stored = df.format(currentTime);
                            f.set(unmarshall, stored);
                        } else {
                            stored = currentTime;
                            f.set(unmarshall, currentTime);
                        }

                        Object id = getARHelper().getId(unmarshall);
                        // Cannot use store, as this would trigger an update of last changed...
                        settings = new UpdateMongoCommand(con).setRaiseOnWriteErrors(false).setDb(getDB()).setColl(getCollectionName()).setUpdates(Arrays.asList(Doc.of("q", Doc.of("_id", id), "u",
                            Doc.of("$set", Doc.of(ctf, stored)), "multi", false).addIfNotNull("collation", collation != null ? Doc.of(collation.toQueryObject()) : null)));
                        settings.execute();
                        settings.releaseConnection();
                        settings = null;
                        con = null;
                    } catch (Exception e) {
                        log.error("Could not set modification time");
                        throw MorphiumException.unchecked(e);
                    } finally {
                        if (settings != null) {
                            settings.releaseConnection();
                        } else if (con != null) {
                            morphium.getDriver().releaseConnection(con);
                        }
                    }
                }
            }

            // Storing access timestamps
            // List<T> l=new ArrayList<T>();
            // l.add(deserialize);
            // morphium.getWriterForClass(deserialize.getClass()).store(l,null);
            // morphium.store(deserialize);
        }
    }

    /**
     * asynchronously gets an entity by its id.
     *
     * @deprecated use a standard query on the id field instead, e.g.
     *             {@code q().f("_id").eq(id).get(callback)}; will be removed in 7.0
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public void getById(final Object id, final AsyncOperationCallback<T> callback) {
        if (callback == null) {
            throw new IllegalArgumentException("Callback is null");
        }

        Runnable c = ()-> {
            long start = System.currentTimeMillis();

            try {
                T res = getById(id);
                List<T> result = new ArrayList<>();
                result.add(res);
                callback.onOperationSucceeded(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, result, res);
            } catch (Exception e) {
                callback.onOperationError(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, e.getMessage(), e, null);
            }
        };
        getExecutor().submit(c);
    }

    /**
     * gets an entity by its id.
     *
     * @deprecated use a standard query on the id field instead, e.g.
     *             {@code q().f("_id").eq(id).get()}; will be removed in 7.0
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public T getById(Object id) {
        @SuppressWarnings("unchecked")
        List<String> flds = getARHelper().getFields(type, Id.class);

        if (flds == null || flds.isEmpty()) {
            throw new RuntimeException("Type does not have an ID-Field? " + type.getSimpleName());
        }

        // should only be one
        String f = flds.get(0);
        Query<T> q = q().f(f).eq(id); // prepare
        return q.get();
    }

    public void get(final AsyncOperationCallback<T> callback) {
        if (callback == null) {
            throw new IllegalArgumentException("Callback is null");
        }

        Runnable r = ()-> {
            long start = System.currentTimeMillis();

            try {
                List<T> ret = new ArrayList<>();
                T ent = get();
                ret.add(ent);
                callback.onOperationSucceeded(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, ret, ent);
            } catch (Exception e) {
                callback.onOperationError(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, e.getMessage(), e, null);
            }
        };
        getExecutor().submit(r);
    }

    /**
     * Returns the first document that matches, {@code null} when none does. The query is executed with limit 1 whatever limit is set, and the
     * query object is not changed. With a read cache the answer is read from and stored in the entry of this query with limit 1, the entry
     * {@code limit(1).asList()} of the same query uses, and not in the entry of the limit that is set (MOR-203).
     */
    @SuppressWarnings("unchecked")
    public T get() {
        Cache c = getARHelper().getAnnotationFromHierarchy(type, Cache.class); // type.getAnnotation(Cache.class);
        boolean useCache = useReadCache(c);

        String ck = null;
        if (useCache) {
            // the key of this query with limit 1, the same fields as MorphiumCache.getCacheKey(Query): a list with one element must not answer
            // asList() of the same query (MOR-203). The limit of the query object stays as it is, another thread may be using the object.
            ck = morphium.getCache().getCacheKey(type, toQueryObject(), (Map<String, Integer>) (Map<?, ?>) getSort(), getFieldListForQuery(), getCollectionName(), getSkip(), 1,
                    collation == null ? null : collation.toQueryObject());
            ck = forIdCache(ck);
            morphium.inc(StatisticKeys.READS);
            List<T> lst = morphium.getCache().getFromCache(type, ck);
            if (lst != null) {
                morphium.inc(StatisticKeys.CHITS);

                if (lst.isEmpty()) {
                    return null;
                } else {
                    return lst.get(0);
                }
            }

            morphium.inc(StatisticKeys.CMISS);
        } else {
            morphium.inc(StatisticKeys.NO_CACHED_READS);
        }

        // long start = System.currentTimeMillis();
        // Map<String, Object> fl = getFieldListForQuery();
        Map<String, Object> findMetaData = new HashMap<>();
        List<Map<String, Object>> srch = null;
        FindCommand settings = null;
        try {
            settings = getFindCmd();
            // only the command gets the limit 1, not the query object
            settings.setLimit(1);
            srch = settings.execute();
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            }
        }
        if (srch.isEmpty()) {
            List<T> lst = new ArrayList<>(0);

            if (useCache) {
                morphium.getCache().addToCache(ck, type, lst);
            }

            return null;
        }
        Map<String, Object> ret;
        ret = srch.get(0);
        srv = (String) findMetaData.get("server");
        List<T> lst = new ArrayList<>(1);
        // long dur = System.currentTimeMillis() - start;
        // morphium.fireProfilingReadEvent(this, dur, ReadAccessType.GET);

        if (ret != null) {
            T unmarshall = morphium.getMapper().deserialize(type, ret);

            if (unmarshall != null) {
                morphium.firePostLoadEvent(unmarshall);
                updateLastAccess(unmarshall);
                lst.add(unmarshall);

                if (useCache) {
                    morphium.getCache().addToCache(ck, type, lst);
                }
            }

            return unmarshall;
        }
        if (useCache) {
            morphium.getCache().addToCache(ck, type, lst);
        }
        return null;
    }

    public void idList(final AsyncOperationCallback<T> callback) {
        if (callback == null) {
            throw new IllegalArgumentException("Callable is null?");
        }

        Runnable r = ()-> {
            long start = System.currentTimeMillis();

            try {
                List<Object> ret = idList();
                callback.onOperationSucceeded(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, null, null, ret);
            } catch (Exception e) {
                callback.onOperationError(AsyncOperationType.READ, Query.this, System.currentTimeMillis() - start, e.getMessage(), e, null);
            }
        };
        getExecutor().submit(r);
    }

    @SuppressWarnings({"CommentedOutCode", "unchecked"})
    public <R> List<R> idList() {
        Cache c = getARHelper().getAnnotationFromHierarchy(type, Cache.class);// type.getAnnotation(Cache.class);
        boolean useCache = useReadCache(c);

        String ck = null;
        if (useCache) {
            ck = morphium.getCache().getCacheKey(this);
            ck += " idlist";
            morphium.inc(StatisticKeys.READS);

            List<R> cached = (List<R>) morphium.getCache().getFromCache(type, ck);
            if (cached != null) {
                morphium.inc(StatisticKeys.CHITS);
                return cached;
            }

            morphium.inc(StatisticKeys.CMISS);
        } else {
            morphium.inc(StatisticKeys.NO_CACHED_READS);
        }

        long start = System.currentTimeMillis();
        List<Map<String, Object>> query;
        FindCommand settings = null;
        try {
            settings = getFindCmd();
            settings.setProjection(Doc.of("_id", 1));
            query = settings.execute();
            srv = (String) settings.getMetaData().get("server");
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            }
        }
        List<R> ret = query.stream().map(o->(R) toIdType(o.get("_id"))).collect(Collectors.toList());
        long dur = System.currentTimeMillis() - start;

        if (useCache) {
            morphium.getCache().addToCache(ck, (Class <? extends R > ) type, ret);
        }
        return ret;
    }

    public Query<T> clone() {
        try {
            @SuppressWarnings("unchecked")
            Query<T> ret = (Query<T>) super.clone();

            if (andExpr != null) {
                ret.andExpr = new ArrayList<>();
                ret.andExpr.addAll(andExpr);
            }

            if (norQueries != null) {
                ret.norQueries = new ArrayList<>();
                ret.norQueries.addAll(norQueries);
            }

            if (sort != null) {
                ret.sort = new LinkedHashMap<>();
                ret.sort.putAll(sort);
            }

            if (orQueries != null) {
                ret.orQueries = new ArrayList<>();
                ret.orQueries.addAll(orQueries);
            }

            if (readPreferenceLevel != null) {
                ret.readPreferenceLevel = readPreferenceLevel;
            }

            if (where != null) {
                ret.where = where;
            }

            return ret;
        } catch (CloneNotSupportedException e) {
            throw new MorphiumException(e);
        }
    }

    public Map<String, Object> remove() {
        return morphium.remove(this);
    }

    public Map<String, Object> delete () {
        return morphium.delete(this);
    }

    public Map<String, Object> set(String field, Object value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of(field, value), upsert, multiple, cb);
    }

    public Map<String, Object> set(Enum field, Object value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of(field.name(), value), upsert, multiple, cb);
    }

    public Map<String, Object> setEnum(Map<Enum, Object> map, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        Map<String, Object> m = new HashMap<>();

        for (Map.Entry<Enum, Object> e : map.entrySet()) {
            m.put(e.getKey().name(), e.getValue());
        }

        return set(m, upsert, multiple, cb);
    }

    public Map<String, Object> set(Map<String, Object> map, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.getWriterForClass(getType()).set(this, map, upsert, multiple, cb);
    }

    public Map<String, Object> set(String field, Object value, AsyncOperationCallback<T> cb) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of(field, value), false, false, cb);
    }

    public Map<String, Object> set(Enum field, Object value, AsyncOperationCallback<T> cb) {
        return morphium.getWriterForClass(getType()).set( this, Doc.of(field.name(), value), false, false, cb);
    }

    public Map<String, Object> setEnum(Map<Enum, Object> map, AsyncOperationCallback<T> cb) {
        Map<String, Object> m = new HashMap<>();

        for (Map.Entry<Enum, Object> e : map.entrySet()) {
            m.put(e.getKey().name(), e.getValue());
        }

        return set(m, false, false, cb);
    }

    public Map<String, Object> set(Map<String, Object> map, AsyncOperationCallback<T> cb) {
        return morphium.getWriterForClass(getType()).set(this, map, false, false, cb);
    }

    public Map<String, Object> set(String field, Object value, boolean upsert, boolean multiple) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of(field, value), upsert, multiple, null);
    }

    public Map<String, Object> set(Enum field, Object value, boolean upsert, boolean multiple) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of(field.name(), value), upsert, multiple, null);
    }

    public Map<String, Object> setEnum(Map<Enum, Object> map, boolean upsert, boolean multiple) {
        Map<String, Object> m = new HashMap<>();

        for (Map.Entry<Enum, Object> e : map.entrySet()) {
            m.put(e.getKey().name(), e.getValue());
        }

        return set(m, upsert, multiple, null);
    }

    public Map<String, Object> set(Map<String, Object> map, boolean upsert, boolean multiple) {
        return morphium.getWriterForClass(getType()).set(this, map, upsert, multiple, null);
    }

    public Map<String, Object> set(String field, Object value) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of( field, value), false, false, null);
    }

    public Map<String, Object> set(Enum field, Object value) {
        return morphium.getWriterForClass(getType()).set(this, Doc.of(field.name(), value), false, false, null);
    }

    public Map<String, Object> setEnum(Map<Enum, Object> map) {
        Map<String, Object> m = new HashMap<>();

        for (Map.Entry<Enum, Object> e : map.entrySet()) {
            m.put(e.getKey().name(), e.getValue());
        }

        return morphium.getWriterForClass(getType()).set(this, m, false, false, null);
    }

    public Map<String, Object> set(Map<String, Object> map) {
        return morphium.getWriterForClass(getType()).set(this, map, false, false, null);
    }

    public Map<String, Object> unset(boolean multiple, Enum ... field) {
        return morphium.getWriterForClass(getType()).unset(this, null, multiple, field);
    }

    public Map<String, Object> unset(boolean multiple, String ... field) {
        return morphium.getWriterForClass(getType()).unset(this, null, multiple, field);
    }

    public Map<String, Object> unset(Enum ... fields) {
        return morphium.getWriterForClass(getType()).unset(this, null, false, fields);
    }

    public Map<String, Object> unset(String ... fields) {
        return morphium.getWriterForClass(getType()).unset(this, null, false, fields);
    }

    public Map<String, Object> push(String field, Object value) {
        return morphium.push(this, field, value);
    }

    public Map<String, Object> push(Enum field, Object value) {
        return morphium.push(this, field, value);
    }

    public Map<String, Object> push(String field, Object value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.push(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> push(Enum field, Object value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.push(this, field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> pushAll(String field, List value) {
        return morphium.pushAll(this, field, value, false, false);
    }

    public Map<String, Object> pushAll(Enum field, List value) {
        return morphium.pushAll(this, field.name(), value, false, false);
    }

    public Map<String, Object> pushAll(String field, List value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pushAll(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> pushAll(Enum field, List value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pushAll(this, field.name(), value, upsert, multiple, cb);
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> pullAll(String field, List<?> value) {
        return morphium.pullAll(this, field, (List<Object>) value, false, false);
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> pullAll(Enum<?> field, List<?> value) {
        return morphium.pullAll(this, field.name(), (List<Object>) value, false, false);
    }

    public Map<String, Object> pullAll(String field, List value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pullAll(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> pullAll(Enum field, List value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pullAll(this, field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> pull(String field, Object value) {
        return morphium.pull(this, field, value);
    }

    public Map<String, Object> pull(Enum field, Object value) {
        return morphium.pull(this, field, value);
    }

    public Map<String, Object> pull(String field, Object value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pull(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> pull(Enum field, Object value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pull(this, field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> pull(Enum field, Expr value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.pull(this, field.name(), value.toQueryObject(), upsert, multiple, cb);
    }

    public Map<String, Object> pull(Enum field, Expr value, boolean upsert, boolean multiple) {
        return pull(field, value, upsert, multiple, null);
    }

    public Map<String, Object> pull(Enum field, Expr value) {
        return pull(field, value, false, false, null);
    }

    public Map<String, Object> inc(String field, Integer value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.inc(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(String field, Integer value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(Enum field, Integer value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(String field, Integer value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(Enum field, Integer value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(String field, Double value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.inc(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(String field, Double value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(Enum field, Double value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(String field, Double value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(Enum field, Double value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(Enum field, Number value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return inc(field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(Enum field, Integer value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return inc(field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(Enum field, Double value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return inc(field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(Enum field, Long value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return inc(field.name(), value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(String field, Long value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.inc(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(String field, Long value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(Enum field, Long value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(String field, Long value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(Enum field, Long value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(String field, Number value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.inc(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> inc(String field, Number value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(Enum field, Number value, boolean upsert, boolean multiple) {
        return morphium.inc(this, field, value, upsert, multiple);
    }

    public Map<String, Object> inc(String field, Number value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> inc(Enum field, Number value) {
        return morphium.inc(this, field, value);
    }

    public Map<String, Object> dec(String field, Integer value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(Enum field, Integer value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(String field, Integer value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(Enum field, Integer value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(Enum field, Integer value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(String field, Integer value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(Enum field, Double value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(String field, Double value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(Enum field, Long value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(String field, Long value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(Enum field, Number value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(String field, Number value, boolean upsert, boolean multiple, AsyncOperationCallback<T> cb) {
        return morphium.dec(this, field, value, upsert, multiple, cb);
    }

    public Map<String, Object> dec(String field, Double value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(Enum field, Double value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(String field, Double value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(Enum field, Double value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(String field, Long value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(Enum field, Long value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(String field, Long value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(Enum field, Long value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(String field, Number value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(Enum field, Number value, boolean upsert, boolean multiple) {
        return morphium.dec(this, field, value, upsert, multiple);
    }

    public Map<String, Object> dec(String field, Number value) {
        return morphium.dec(this, field, value);
    }

    public Map<String, Object> dec(Enum field, Number value) {
        return morphium.dec(this, field, value);
    }

    public int getNumberOfPendingRequests() {
        return getExecutor().getActiveCount();
    }

    public String getCollectionName() {
        if (collectionName == null) {
            collectionName = morphium.getMapper().getCollectionName(type);
        }

        return collectionName;
    }

    public Query<T> setCollectionName(String n) {
        collectionName = n;
        return this;
    }

    public Query<T> text(String ... text) {
        return text(null, null, text);
    }

    public Query<T> text(TextSearchLanguages lang, String ... text) {
        return text(null, lang, text);
    }

    public Query<T> text(TextSearchLanguages lang, boolean caseSensitive, boolean diacriticSensitive, String ... text) {
        return text(null, lang, caseSensitive, diacriticSensitive, text);
    }

    public Query<T> text(String metaScoreField, TextSearchLanguages lang, boolean caseSensitive, boolean diacriticSensitive, String ... text) {
        FilterExpression f = new FilterExpression();
        f.setField("$text");
        StringBuilder b = new StringBuilder();

        for (String t : text) {
            b.append(t);
            b.append(" ");
        }

        Map<String, Object> srch = UtilsMap.of("$search", b.toString());
        srch.put("$caseSensitive", caseSensitive);
        srch.put("$diacriticSensitive", diacriticSensitive);
        f.setValue(srch);

        if (lang != null) {
            @SuppressWarnings("unchecked")
            Map<String, Object> searchMap = (Map<String, Object>) f.getValue();
            searchMap.put("$language", lang.toString());
        }

        addChild(f);

        if (metaScoreField != null) {
            additionalFields = UtilsMap.of(metaScoreField, UtilsMap.of("$meta", "textScore"));
        }

        return this;
    }

    public Query<T> text(String metaScoreField, TextSearchLanguages lang, String ... text) {
        return text(metaScoreField, lang, true, true, text);
    }

    /**
     * runs a text search using the legacy {@code text} command.
     *
     * @deprecated use the {@code $text} query operator via {@link #text(String...)} and the
     *             standard API (e.g. {@code text(texts).asList()}) instead; will be removed in 7.0
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public List<T> textSearch(String ... texts) {
        // noinspection deprecation
        return textSearch(TextSearchLanguages.mongo_default, texts);
    }

    /**
     * runs a text search using the legacy {@code text} command.
     *
     * @deprecated use the {@code $text} query operator via
     *             {@link #text(TextSearchLanguages, String...)} and the standard API
     *             (e.g. {@code text(lang, texts).asList()}) instead; will be removed in 7.0
     */
    @SuppressWarnings("CastCanBeRemovedNarrowingVariableType")

    @Deprecated(since = "6.3", forRemoval = true)
    public List<T> textSearch(TextSearchLanguages lang, String ... texts) {
        if (texts.length == 0) {
            return new ArrayList<>();
        }

        Map<String, Object> txt = new HashMap<>();
        txt.put("text", getCollectionName());
        StringBuilder b = new StringBuilder();

        for (String t : texts) {
            // b.append("\"");
            b.append(t);
            b.append(" ");
            // b.append("\" ");
        }

        txt.put("search", b.toString());
        txt.put("filter", toQueryObject());

        if (getLimit() > 0) {
            txt.put("limit", limit);
        }

        if (!lang.equals(TextSearchLanguages.mongo_default)) {
            txt.put("language", lang.name());
        }

        Map<String, Object> result = null;
        MongoConnection con = null;
        GenericCommand cmd = null;

        try {
            con = morphium.getDriver().getPrimaryConnection(null);
            cmd = new GenericCommand(con);
            cmd.setDb(getDB());
            cmd.setCmdData(Doc.of(txt));
            result = cmd.getConnection().readSingleAnswer(cmd.executeAsync());
            cmd.releaseConnection();
            cmd = null;
            con = null;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
        }

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> lst = (List<Map<String, Object >> ) result.get("results");
        List<T> ret = new ArrayList<>();

        for (Object o : lst) {
            @SuppressWarnings("unchecked")
            Map<String, Object> obj = (Map<String, Object>) o;
            T unmarshall = morphium.getMapper().deserialize(getType(), obj);

            if (unmarshall != null) {
                ret.add(unmarshall);
            }
        }
        return ret;
    }

    public Query<T> setProjection(Enum ... fl) {
        for (Enum f : fl) {
            addProjection(f);
        }

        return this;
    }

    public Query<T> setProjection(String ... fl) {
        fieldList = new LinkedHashMap<>();

        for (String f : fl) {
            addProjection(f);
        }

        return this;
    }

    public Query<T> addProjection(Enum f, String projectOperator) {
        addProjection(f.name(), projectOperator);
        return this;
    }

    public Query<T> addProjection(Enum f) {
        addProjection(f.name());
        return this;
    }

    public Query<T> addProjection(String f) {
        if (fieldList == null) {
            fieldList = new LinkedHashMap<>();
        }

        int v = 1;

        if (f.startsWith("-")) {
            f = f.substring(1);
            v = 0;
        }

        String n = getARHelper().getMongoFieldName(type, f);
        fieldList.put(n, v);
        return this;
    }

    public Query<T> addProjection(String f, String projectOperator) {
        if (fieldList == null) {
            fieldList = new LinkedHashMap<>();
        }

        String n = getARHelper().getMongoFieldName(type, f);
        fieldList.put(n, projectOperator);
        return this;
    }

    @SuppressWarnings("CommentedOutCode")

    public Query<T> hideFieldInProjection(String f) {
        if (fieldList == null || fieldList.isEmpty()) {
            fieldList = new LinkedHashMap<>();
        }

        fieldList.put(getARHelper().getMongoFieldName(type, f), 0);
        return this;
    }

    /** the longest one getMore of a tail lets the server wait, so a dead peer is noticed */
    private static final int MAX_TAIL_SERVER_WAIT_MS = 10000;

    /**
     * Delivers the matching documents of a capped collection and then every matching document that is inserted, on the calling thread.
     * The call blocks, also while the collection is quiet. It ends
     * <ul>
     * <li>when the callback throws a {@link MorphiumAccessVetoException};</li>
     * <li>when the server closes the cursor (cursor id 0). mongod does that at once for an <em>empty</em> capped collection;</li>
     * <li>when this Morphium instance is closed, at the latest with the next answer of the server;</li>
     * <li>with an exception: the one the callback threw, a {@link de.caluga.morphium.driver.MorphiumDriverException} for an error the server
     * answered (not a capped collection, cursor killed, ...), or a {@link MorphiumDriverNoReplyException} when no answer came.</li>
     * </ul>
     *
     * @param batchSize - determines how much data is read in one step
     * @param maxWait - how long the server waits for data in one step, in ms, at most 10000. It does not end the tail. 0 or less: no limit of
     *        its own, the server waits 10000
     * @param cb - the callback being called for _every single document_ -
     *        the entity field is filled, lists will be null
     */

    @SuppressWarnings("unchecked")
    public void tail(int batchSize, int maxWait, AsyncOperationCallback<T> cb) {
        var con = morphium.getDriver().getReadConnection(morphium.getReadPreferenceForClass(type));

        try {
            // no maxTimeMS: mongod would add up its working time over all getMores and end the cursor with an error
            FindCommand cmd = new FindCommand(con).setTailable(true).setAwaitData(true).setFilter(toQueryObject()).setSort(getSort()).setHint(hint).setLimit(getLimit())
            .setBatchSize(batchSize).setDb(getDB()).setColl(getCollectionName());

            if (collation != null) {
                cmd.setCollation(collation.toQueryObject());
            }

            // the client has to wait longer than the server does, 0 is no limit
            int driverMax = con.getDriver().getMaxWaitTime();
            int serverWait = maxWait <= 0 ? MAX_TAIL_SERVER_WAIT_MS : Math.min(maxWait, MAX_TAIL_SERVER_WAIT_MS);
            int getMoreTimeout = driverMax <= 0 ? 0 : (int) Math.min(Integer.MAX_VALUE, (long) serverWait + driverMax);
            int readTimeout = maxWait <= 0 || driverMax <= 0 ? 0 : Math.max(maxWait, driverMax);
            MongoCommand<?> next = cmd;
            long start = System.currentTimeMillis();
            long cursorId = 0;
            // while a reply is outstanding the connection is busy: nothing can be sent over it, and a read that failed has closed it
            boolean replyPending = true;

            try {
                while (true) {
                    OpMsg answer;

                    try {
                        // not executeAsync(): it retries and may move the command to another connection, the reply is read from this one
                        con.sendCommand(next);
                        replyPending = true;
                        answer = con.readNextMessage(readTimeout);

                        if (answer == null) {
                            throw (MorphiumDriverException) new MorphiumDriverNoReplyException("Tail: no reply - connection closed by peer or reply timed out")
                            .setFailurePhase(FailurePhase.AWAITING_REPLY);
                        }
                    } catch (RuntimeException e) {
                        if (morphium.isClosed()) {
                            log.debug("Tail: ended by the close of Morphium", e);
                            break;
                        }

                        // e.g. the heartbeat of the driver closed the connection: that is no reply, too
                        if (!(e instanceof MorphiumDriverNetworkException) && !con.isConnected()) {
                            throw (MorphiumDriverException) new MorphiumDriverNoReplyException("Tail: connection closed", e).setFailurePhase(FailurePhase.AWAITING_REPLY);
                        }

                        throw e;
                    }

                    replyPending = false;
                    Map<String, Object> reply = answer.getFirstDoc();

                    if (reply != null && CommandStatus.of(reply) == CommandStatus.FAILURE) {
                        if (morphium.isClosed()) {
                            break;
                        }

                        throw MorphiumDriverException.ofErrorReply(reply);
                    }

                    Map<String, Object> cursor = reply == null ? null : (Map<String, Object>) reply.get("cursor");

                    if (cursor == null) {
                        throw new MorphiumDriverException("Tail: no cursor in the reply").setFailurePhase(FailurePhase.POST_REPLY);
                    }

                    List<Map<String, Object>> batch = (List<Map<String, Object>>) cursor.getOrDefault("firstBatch", cursor.getOrDefault("nextBatch", List.of()));
                    // before the callbacks run: the cursor has to be killed if one of them throws
                    cursorId = ((Number) cursor.get("id")).longValue();
                    boolean vetoed = false;

                    for (Map<String, Object> doc : batch) {
                        // a closed instance has no configuration any more, nothing can be mapped
                        if (morphium.isClosed()) {
                            break;
                        }

                        try {
                            cb.onOperationSucceeded(AsyncOperationType.READ, this, System.currentTimeMillis() - start, null, morphium.getMapper().deserialize(type, doc));
                        } catch (MorphiumAccessVetoException ex) {
                            vetoed = true;
                            break;
                        }
                    }

                    // id 0: the server has closed the cursor
                    if (vetoed || cursorId == 0 || morphium.isClosed()) {
                        break;
                    }

                    next = new GetMoreMongoCommand(con).setBatchSize(batchSize).setMaxTimeMs(serverWait).setColl(cmd.getColl()).setDb(cmd.getDb()).setCursorId(cursorId);
                    readTimeout = getMoreTimeout;
                }
            } finally {
                // on a closed connection the command would fetch another one
                if (cursorId != 0 && !replyPending && con.isConnected()) {
                    try {
                        new KillCursorsCommand(con).setCursorIds(cursorId).setColl(cmd.getColl()).setDb(cmd.getDb()).execute();
                    } catch (Exception e) {
                        // must not hide what ended the tailing
                        log.debug("Tail: could not kill cursor {}", cursorId, e);
                    }
                }
            }

            log.debug("Tail ended!");
        } finally {
            con.getDriver().releaseConnection(con);
        }
    }

    public Query<T> hideFieldInProjection(Enum f) {
        return hideFieldInProjection(f.name());
    }

    public String toString() {
        StringBuilder and = new StringBuilder();

        if (andExpr != null && !andExpr.isEmpty()) {
            and .append("[");

            for (FilterExpression fe : andExpr) {
                and .append(fe.toString());
                and .append(", ");
            }

            and .deleteCharAt( and .length() - 1);
            and .deleteCharAt( and .length() - 1);
            and .append(" ]");
        }

        StringBuilder ors = new StringBuilder();

        if (orQueries != null && !orQueries.isEmpty()) {
            ors.append("[ ");

            for (Query<T> o : orQueries) {
                ors.append(o.toString());
                ors.append(", ");
            }

            ors.deleteCharAt(ors.length() - 1);
            ors.deleteCharAt(ors.length() - 1);
            ors.append(" ]");
        }

        StringBuilder nors = new StringBuilder();

        if (norQueries != null && !norQueries.isEmpty()) {
            nors.append("[ ");

            for (Query<T> o : norQueries) {
                nors.append(o.toString());
                nors.append(", ");
            }

            nors.deleteCharAt(nors.length() - 1);
            nors.deleteCharAt(nors.length() - 1);
            nors.append(" ]");
        }

        String ret = "Query{ " + "collectionName='" + collectionName + '\'' + ", type=" + type.getName() + ", skip=" + skip + ", limit=" + limit + ", andExpr=" + and + ", orQueries=" + ors
                     + ", norQueries=" + nors + ", sort=" + sort + ", readPreferenceLevel=" + readPreferenceLevel + ", additionalDataPresent=" + additionalDataPresent + ", where='" + where + '\'' + '}';

        if (fieldList != null) {
            ret += " Fields " + fieldList;
        }

        return ret;
    }

    public FindCommand getFindCmd() {
        MongoConnection con = null;
        FindCommand settings = null;
        try {
            con = getMorphium().getDriver().getReadConnection(getRP());
            settings = new FindCommand(con).setDb(getDB()).setColl(getCollectionName()).setFilter(toQueryObject()).setSort(getSort())
            .setProjection(getFieldListForQuery()).setSkip(getSkip()).setLimit(getLimit()).setHint(hint);
            settings.setBatchSize(getBatchSize());

            if (collation != null) {
                settings.setCollation(Doc.of(collation.toQueryObject()));
            }

            int ms = getMaxTimeMS();

            if (ms <= 0) {
                settings.setNoCursorTimeout(true);
            } else {
                settings.setMaxTimeMS(ms);
            }

            return settings;
        } catch (Exception e) {
            // Release connection on failure since caller won't get the FindCommand
            if (con != null) {
                morphium.getDriver().releaseConnection(con);
            }
            throw e;
        }
    }

    public void setMaxTimeMS(Integer max) {
        maxTimeMS = max;
    }

    public int getMaxTimeMS() {
        if (maxTimeMS == null) {
            return morphium.getConfig().connectionSettings().getDefaultQueryTimeoutMS();
        } else {
            return maxTimeMS;
        }
    }

    public enum TextSearchLanguages {
        danish, dutch, english, finnish, french, german, hungarian, italian, norwegian, portuguese, romanian, russian, spanish, swedish, turkish, mongo_default, none,
    }



    public static Logger getLog() {
        return log;
    }

    public Query<T> setWhere(String where) {
        this.where = where;
        return this;
    }

    public Map<String, Object> getRawQuery() {
        return rawQuery;
    }

    public Query<T> setRawQuery(Map<String, Object> rawQuery) {
        this.rawQuery = rawQuery;
        return this;
    }

    public List<FilterExpression> getAndExpr() {
        return andExpr;
    }

    public Query<T> setAndExpr(List<FilterExpression> andExpr) {
        this.andExpr = andExpr;
        return this;
    }

    public List<Query<T>> getOrQueries() {
        return orQueries;
    }

    public Query<T> setOrQueries(List<Query<T >> orQueries) {
        this.orQueries = orQueries;
        return this;
    }

    public List<Query<T>> getNorQueries() {
        return norQueries;
    }

    public Query<T> setNorQueries(List<Query<T >> norQueries) {
        this.norQueries = norQueries;
        return this;
    }

    public boolean isAdditionalDataPresent() {
        return additionalDataPresent;
    }

    public Query<T> setAdditionalDataPresent(boolean additionalDataPresent) {
        this.additionalDataPresent = additionalDataPresent;
        return this;
    }

    public Query<T> setLimit(int limit) {
        this.limit = limit;
        return this;
    }

    public Query<T> setSkip(int skip) {
        this.skip = skip;
        return this;
    }

    public Query<T> setSort(Map<String, Object> sort) {
        this.sort = sort;
        return this;
    }

    public String getSrv() {
        return srv;
    }

    public Query<T> setSrv(String srv) {
        this.srv = srv;
        return this;
    }

    public Map<String, Object> getFieldList() {
        return fieldList;
    }

    public Query<T> setFieldList(Map<String, Object> fieldList) {
        this.fieldList = fieldList;
        return this;
    }

    public Query<T> setTags(String tags) {
        this.tags = tags;
        return this;
    }

    public AnnotationAndReflectionHelper getArHelper() {
        return arHelper;
    }

    public Query<T> setArHelper(AnnotationAndReflectionHelper arHelper) {
        this.arHelper = arHelper;
        return this;
    }

    public String getOverrideDB() {
        return overrideDB;
    }

    public Query<T> setOverrideDB(String overrideDB) {
        this.overrideDB = overrideDB;
        return this;
    }

    public UtilsMap<String, UtilsMap<String, String>> getAdditionalFields() {
        return additionalFields;
    }

    public Query<T> setAdditionalFields(UtilsMap<String, UtilsMap<String, String >> additionalFields) {
        this.additionalFields = additionalFields;
        return this;
    }
}
