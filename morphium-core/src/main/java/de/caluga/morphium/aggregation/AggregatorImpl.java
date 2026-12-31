package de.caluga.morphium.aggregation;

import de.caluga.morphium.Collation;
import de.caluga.morphium.aggregation.internal.FieldNameTranslation;
import de.caluga.morphium.aggregation.internal.UntranslatedRefWarner;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.Utils;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.stream.Collectors;

/**
 * User: Stephan Bösebeck
 * Date: 30.08.12
 * Time: 16:24
 *
 * @param <T> the search type
 * @param <R> the result type
 */
@SuppressWarnings({"rawtypes", "CommentedOutCode"})
public class AggregatorImpl<T, R> implements Aggregator<T, R> {
    private final List<Map<String, Object>> params = new ArrayList<>();
    private final List<Group<T, R>> groups = new ArrayList<>();
    private Class<? extends T> type;
    private Morphium morphium;
    private Class<? extends R> rType;
    private String collectionName;
    private boolean useDisk = false;
    private boolean explain = false;
    private Collation collation;
    /** the class given to out(Class) or merge(Class): its name alone need not lead back to it */
    private Class<?> targetClass;
    private final Logger log = LoggerFactory.getLogger(AggregatorImpl.class);
    private final UntranslatedRefWarner refWarner = new UntranslatedRefWarner();
    private final FieldNameTranslation fieldNames;

    public AggregatorImpl(Morphium morphium, Class<? extends T> type, Class<? extends R> resultType) {
        this.morphium = morphium;
        setSearchType(type);
        setResultType(resultType);
        fieldNames = new FieldNameTranslation(morphium, type);
    }

    private String tf(String field) {
        return fieldNames.tf(field);
    }

    @Override
    public Aggregator<T, R> setTranslateAggregationFieldNames(Boolean translate) {
        fieldNames.setOverride(translate);
        return this;
    }

    @Override
    public boolean isTranslateAggregationFieldNames() {
        return fieldNames.isEnabled();
    }

    @Override
    public Collation getCollation() {
        return collation;
    }

    @Override
    public boolean isUseDisk() {
        return useDisk;
    }

    @Override
    public void setUseDisk(boolean useDisk) {
        this.useDisk = useDisk;
    }

    @Override
    public boolean isExplain() {
        return explain;
    }

    @Override
    public void setExplain(boolean explain) {
        this.explain = explain;
    }

    @Override
    public Morphium getMorphium() {
        return morphium;
    }

    @Override
    public void setMorphium(Morphium m) {
        morphium = m;
    }

    @Override
    public Class<? extends T> getSearchType() {
        return type;
    }

    @Override
    public void setSearchType(Class<? extends T> type) {
        this.type = type;
    }

    @Override
    public Class<? extends R> getResultType() {
        return rType;
    }

    @Override
    public void setResultType(Class<? extends R> type) {
        rType = type;
    }

    @Override
    public Aggregator<T, R> project(Map<String, Object> m) {
        Map<String, Object> p = new LinkedHashMap<>();
        boolean translate = isTranslateAggregationFieldNames();

        for (Map.Entry<String, Object> e : m.entrySet()) {
            String key = tf(e.getKey());
            if (!key.equals(e.getKey())) {
                refWarner.recordProjectKeyTranslation(e.getKey(), key);
            }
            Object value = e.getValue() instanceof Expr ? ((Expr) e.getValue()).toQueryObject() : e.getValue();
            p.put(key, translate ? fieldNames.translateRefs(value) : value);
        }

        Map<String, Object> map = UtilsMap.of("$project", p);
        addOperator(map);
        return this;
    }

    @Override
    public Aggregator<T, R> project(String fld, Expr e) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put(fld, e.toQueryObject());
        return project(map);
    }

    @Override
    public Aggregator<T, R> project(String... m) {
        Map<String, Object> map = new LinkedHashMap<>();

        for (String sm : m) {
            map.put(sm, 1);
        }

        return project(map);
    }

    //
    //    @Override
    //    public Aggregator<T, R> project(Map<String, Object> m) {
    //        Map<String, Object> o = UtilsMap.of("$project", m);
    //        params.add(o);
    //        return this;
    //    }

    @Override
    public Aggregator<T, R> addFields(Map<String, Object> m) {
        Map<String, Object> ret = new LinkedHashMap<>();
        boolean translate = isTranslateAggregationFieldNames();

        for (Map.Entry<String, Object> e : m.entrySet()) {
            String key = translate ? tf(e.getKey()) : e.getKey();
            Object value = e.getValue() instanceof Expr ? ((Expr) e.getValue()).toQueryObject() : e.getValue();
            ret.put(key, translate ? fieldNames.translateRefs(value) : value);
        }

        Map<String, Object> o = UtilsMap.of("$addFields", ret);
        addOperator(o);
        return this;
    }

    public Map<String, Object> explain() throws MorphiumDriverException {
        return explain(null);
    }

    @Override
    public Map<String, Object> explain(ExplainVerbosity verbosity) throws MorphiumDriverException {
        var cmd = getAggregateCmd();

        try {
            return cmd.explain(verbosity);
        } finally {
            cmd.releaseConnection();
        }
    }

    /** the pipeline runs on the configured database, a query for another one would silently filter the wrong data */
    private void requireConfiguredDatabase(Query<?> q) {
        String configured = morphium.getConfig().connectionSettings().getDatabase();

        if (!q.getDB().equals(configured)) {
            throw new IllegalArgumentException("The query is for the database " + q.getDB() + ", the aggregation runs on " + configured);
        }
    }

    @Override
    public Aggregator<T, R> match(Query<T> q) {
        requireConfiguredDatabase(q);
        Map<String, Object> o = UtilsMap.of("$match", q.toQueryObject());

        if (collectionName == null)
            collectionName = q.getCollectionName();

        addOperator(o);
        return this;
    }

    @Override
    public Aggregator<T, R> matchSubQuery(Query<?> q) {
        requireConfiguredDatabase(q);
        Map<String, Object> o = UtilsMap.of("$match", q.toQueryObject());
        addOperator(o);
        return this;
    }

    @Override
    public Aggregator<T, R> match(Expr q) {
        addOperator(UtilsMap.of("$match", UtilsMap.of("$expr", q.toQueryObject())));
        return this;
    }

    @Override
    public Aggregator<T, R> limit(int num) {
        Map<String, Object> o = UtilsMap.of("$limit", num);
        addOperator(o);
        return this;
    }

    @Override
    public Aggregator<T, R> skip(int num) {
        Map<String, Object> o = UtilsMap.of("$skip", num);
        addOperator(o);
        return this;
    }


    @Override
    public Aggregator<T, R> unwind(Expr listField) {
        Map<String, Object> o = UtilsMap.of("$unwind", listField);
        addOperator(o);
        return this;
    }

    @Override
    public Aggregator<T, R> unwind(String listField) {
        Map<String, Object> o = UtilsMap.of("$unwind", tf(listField));
        addOperator(o);
        return this;
    }

    @Override
    public Aggregator<T, R> sort(String... prefixed) {
        Map<String, Integer> m = new LinkedHashMap<>();

        for (String i : prefixed) {
            String fld = i;
            int val = 1;

            if (i.startsWith("-")) {
                fld = i.substring(1);
                val = -1;
            } else if (i.startsWith("+")) {
                fld = i.substring(1);
                val = 1;
            }

            if (i.startsWith("$")) {
                fld = fld.substring(1);

                if (!fld.contains(".")) {
                    fld = morphium.getARHelper().getMongoFieldName(type, fld);
                }
            }

            m.put(fld, val);
        }

        sort(m);
        return this;
    }

    @Override
    public Aggregator<T, R> sort(Map<String, Integer> sort) {
        Map<String, Integer> s = isTranslateAggregationFieldNames() ? fieldNames.translateKeys(sort) : sort;
        Map<String, Object> o = UtilsMap.of("$sort", s);
        addOperator(o);
        return this;
    }

    @Override
    public String getCollectionName() {
        if (collectionName == null) {
            collectionName = morphium.getMapper().getCollectionName(type);
        }

        return collectionName;
    }

    @Override
    public Aggregator<T, R> setCollectionName(String cn) {
        collectionName = cn;
        return this;
    }

    @Override
    public Group<T, R> group(Map<String, Object> id) {
        return new Group<>(this, id);
    }

    @Override
    public Group<T, R> group(Expr id) {
        return new Group<>(this, id);
    }

    @Override
    public Group<T, R> group(String id) {
        if (id != null && id.startsWith("$")) {
            id = "$" + tf(id.substring(1));
        }
        Group<T, R> gr = new Group<>(this, id);
        groups.add(gr);
        return gr;
    }

    /** single entry point for pipeline stages: every stage helper routes through here.
     * Invariant: any flag-based translation must happen BEFORE this call, so the
     * untranslated-reference check only sees the stage as it will be sent to MongoDB. */
    @Override
    public void addOperator(Map<String, Object> o) {
        refWarner.warnUntranslatedRefs(o, log);
        params.add(o);
    }

    @Override
    public List<R> aggregate() {
        return deserializeList();
    }

    @Override
    public long getCount() {
        // a copy: getPipeline() is the list the aggregator keeps (#665)
        List<Map<String, Object>> pipeline = new ArrayList<>(getPipeline());
        pipeline.add(Doc.of("$count", "num"));
        List<Map<String, Object>> res = null;
        AggregateMongoCommand cmd = getAggregateCmd();

        try {
            cmd.setPipeline(pipeline);
            res = cmd.execute();
        } finally {
            cmd.releaseConnection();
        }

        if (res.size() == 0) return 0;

        if (res.get(0).get("num") instanceof Integer) {
            return ((Integer) res.get(0).get("num")).longValue();
        }

        return (Long) res.get(0).get("num");
    }

    @Override
    public MorphiumAggregationIterator<T, R> aggregateIterable() {
        AggregationIterator<T, R> agg = new AggregationIterator<>();
        agg.setAggregator(this);
        return agg;
    }

    @Override
    public void aggregate(final AsyncOperationCallback<R> callback) {
        if (callback == null) {
            AggregateMongoCommand cmd = getAggregateCmd();

            try {
                log.warn("Async operation but callback is null!");

                // the answer of a writing pipeline can report a missed write concern (#687)
                if (getPipeline().stream().anyMatch(s -> s.containsKey("$out") || s.containsKey("$merge"))) {
                    cmd.execute();
                } else {
                    cmd.executeAsync();
                }
            } finally {
                cmd.releaseConnection();
            }
        } else {
            morphium.queueTask(() -> {
                long start = System.currentTimeMillis();
                List<R> result;

                try {
                    result = deserializeList();
                } catch (RuntimeException e) {
                    // a failed command (MorphiumDriverException) or a document that cannot be mapped: the callback is told, it waits for one of the two answers (MOR-157)
                    log.error("error in queued task", e);
                    callback.onOperationError(AsyncOperationType.READ, null, System.currentTimeMillis() - start, e.getMessage(), e, null, AggregatorImpl.this);
                    return;
                }

                callback.onOperationSucceeded(AsyncOperationType.READ, null, System.currentTimeMillis() - start, result, null, AggregatorImpl.this);
            });
        }
    }

    private List<R> deserializeList() throws MorphiumDriverException {
        AggregateMongoCommand cmd = getAggregateCmd();

        try {
            List<Map<String, Object>> r = cmd.execute();
            cmd.releaseConnection();
            List<R> result = new ArrayList<>();

            if (getResultType().equals(Map.class)) {
                @SuppressWarnings("unchecked")
                List<R> castResult = (List<R>) (List<?>) r;
                result = castResult;
            } else {
                for (Map<String, Object> dbObj : r) {
                    result.add(morphium.getMapper().deserialize(getResultType(), dbObj));
                }
            }

            return result;
        } finally {
            cmd.releaseConnection();
        }
    }

    @Override
    public List<Map<String, Object>> aggregateMap() {
        AggregateMongoCommand cmd = getAggregateCmd();

        try {
            if (collation != null) cmd.setCollation(Doc.of(getCollation().toQueryObject()));
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    @Override
    public void aggregateMap(AsyncOperationCallback<Map<String, Object>> callback) {
        if (callback == null) {
            AggregateMongoCommand cmd = getAggregateCmd();

            try {
                cmd.execute();
            } finally {
                cmd.releaseConnection();
            }
        } else {
            morphium.queueTask(() -> {
                long start = System.currentTimeMillis();
                AggregateMongoCommand cmd = null;
                List<Map<String, Object>> ret;

                try {
                    cmd = getAggregateCmd();
                    ret = cmd.execute();
                } catch (RuntimeException e) {
                    // the callback waits for an answer (MOR-157)
                    LoggerFactory.getLogger(AggregatorImpl.class).error("error", e);
                    callback.onOperationError(AsyncOperationType.READ, null, System.currentTimeMillis() - start, e.getMessage(), e, null, AggregatorImpl.this);
                    return;
                } finally {
                    if (cmd != null) {
                        cmd.releaseConnection();
                    }
                }

                callback.onOperationSucceeded(AsyncOperationType.READ, null, System.currentTimeMillis() - start, ret, null, AggregatorImpl.this);
            });
        }
    }

    public AggregateMongoCommand getAggregateCmd() {
        MongoConnection readConnection = null;
        AggregateMongoCommand cmd = null;
        try {
            // $out and $merge write data: only the primary runs them, whatever read preference is configured
            boolean writes = getPipeline().stream().anyMatch(s -> s.containsKey("$out") || s.containsKey("$merge"));
            readConnection = writes ? morphium.getDriver().getPrimaryConnection(null)
                             : morphium.getDriver().getReadConnection(morphium.getReadPreferenceForClass(getSearchType()));
            cmd = new AggregateMongoCommand(readConnection);

            if (writes) {
                cmd.setReadPreference(ReadPreference.primary());
            }

            cmd.setDb(morphium.getDatabase())
            .setColl(getCollectionName())
            .setPipeline(getPipeline())
            .setAllowDiskUse(isUseDisk());

            // #689: explain:false is refused inside an explain command, which explain() builds from this command
            if (isExplain()) {
                cmd.setExplain(true);
            }

            int timeout = morphium.getConfig().connectionSettings().getDefaultQueryTimeoutMS();
            if (timeout > 0) {
                cmd.setMaxTimeMS(timeout);
            }

            // #687: as store(), explain writes nothing and mongod refuses a write concern there
            if (writes && !isExplain()) {
                setWriteConcernOfTarget(cmd);
            }

            if (collation != null) cmd.setCollation(Doc.of(getCollation().toQueryObject()));
            if (morphium.getReadConcernForClass(getSearchType())!=null){
                cmd.setReadConcern(Map.of("level",morphium.getReadConcernForClass(getSearchType()).name()));
            }

            return cmd;
        } catch (Exception e) {
            // Release connection on failure since caller won't get the command
            if (readConnection != null) {
                morphium.getDriver().releaseConnection(readConnection);
            }
            throw e;
        }
    }

    /** The write concern of the class the last stage writes into: the one given, else the entity of that collection. */
    private void setWriteConcernOfTarget(AggregateMongoCommand cmd) {
        AggregateMongoCommand.WriteTarget target = AggregateMongoCommand.writeTargetOf(getPipeline());

        if (target == null) {
            return;
        }

        Class<?> entity = null;

        if (targetClass != null && morphium.getMapper().getCollectionName(targetClass).equals(target.coll())) {
            entity = targetClass;
        } else if (target.db() == null || target.db().equals(morphium.getDatabase())) {
            entity = morphium.getMapper().getClassForCollectionName(target.coll());
        }

        if (entity != null && morphium.getWriteConcernForClass(entity) != null) {
            cmd.setWriteConern(morphium.getWriteConcernForClass(entity).asMap());
        }
    }

    @Override
    public List<Map<String, Object>> getPipeline() {
        for (Group<T, R> g : groups) {
            g.end();
        }

        groups.clear();
        return params;
    }

    @Override
    public Aggregator<T, R> count(String fld) {
        addOperator(UtilsMap.of("$count", fld));
        return this;
    }

    @Override
    public Aggregator<T, R> count(Enum fld) {
        return count(fld.name());
    }

    @Override
    public Aggregator<T, R> out(Class<?> type) {
        targetClass = type;
        return out(morphium.getMapper().getCollectionName(type));
    }

    /**
     * Categorizes incoming documents into groups, called buckets, based on a specified expression and
     * bucket boundaries and outputs a document per each bucket. Each output document contains an _id field
     * whose value specifies the inclusive lower bound of the bucket. The output option specifies
     * the fields included in each output document.
     * <p>
     * $bucket only produces output documents for buckets that contain at least one input document.
     *
     * @param groupBy:    Expression to group by, usually a field name
     * @param boundaries: Boundaries for the  buckets
     * @param preset:     the default, needs to be a literal
     * @param output:     definition of output documents and accumulator
     * @return
     */
    @Override
    public Aggregator<T, R> bucket(Expr groupBy, List<Expr> boundaries, Expr preset, Map<String, Expr> output) {
        Map<String, Object> out = new LinkedHashMap<>();

        for (Map.Entry<String, Expr> e : output.entrySet()) {
            out.put(e.getKey(), e.getValue().toQueryObject());
        }

        List<Object> bn = new ArrayList<>();
        boundaries.forEach(x -> bn.add(x.toQueryObject()));
        Map<String, Object> m = UtilsMap.of("$bucket", (Object) UtilsMap.of("groupBy", groupBy.toQueryObject(),
            "boundaries", bn,
            "default", preset.toQueryObject(),
            "output", Utils.getQueryObjectMap(output))
            );
        addOperator(m);
        return this;
    }

    @Override
    public Aggregator<T, R> bucketAuto(Expr groupBy, int numBuckets, Map<String, Expr> output, BucketGranularity granularity) {
        Map<String, Object> out = null;

        if (output != null) {
            out = new LinkedHashMap<>();

            for (Map.Entry<String, Expr> e : output.entrySet()) {
                out.put(e.getKey(), e.getValue().toQueryObject());
            }
        }

        var bucketAuto = UtilsMap.of("groupBy", groupBy.toQueryObject(), "buckets", numBuckets);
        var map = UtilsMap.of("$bucketAuto", (Object) bucketAuto);

        if (out != null)
            bucketAuto.put("output", out);

        if (granularity != null)
            bucketAuto.put("granularity", granularity.getValue());

        addOperator(map);
        return this;
    }

    //$collStats:
    //    {
    //      latencyStats: { histograms: <boolean> },
    //      storageStats: { scale: <number> },
    //      count: {},
    //      queryExecStats: {}
    //    }
    @Override
    public Aggregator<T, R> collStats(Boolean latencyHistograms, Double scale, boolean count, boolean queryExecStats) {
        @SuppressWarnings({"unchecked", "rawtypes"}) Map<String, Object> m = new LinkedHashMap();

        if (latencyHistograms != null) {
            m.put("latencyStats", UtilsMap.of("histograms", latencyHistograms));
        }

        if (scale != null) {
            m.put("storageStats", UtilsMap.of("scale", scale));
        }

        if (count) {
            m.put("count", new HashMap<>());
        }

        if (queryExecStats) {
            m.put("queryExecStats", new HashMap<>());
        }

        addOperator(UtilsMap.of("$collStats", m));
        return this;
    }


    //{ $currentOp: { allUsers: <boolean>, idleConnections: <boolean>, idleCursors: <boolean>, idleSessions: <boolean>, localOps: <boolean> } }
    @Override
    public Aggregator<T, R> currentOp(boolean allUsers, boolean idleConnections, boolean idleCursors, boolean idleSessions, boolean localOps) {
        addOperator(UtilsMap.of("$currentOp", UtilsMap.of("allUsers", allUsers, "idleConnections", idleConnections, "idleCursors", idleCursors,
            "idleSessions", idleSessions,
            "localOps", localOps)
            ));
        return this;
    }

    @Override
    public Aggregator<T, R> facetExpr(Map<String, Expr> facets) {
        Map<String, Object> map = Utils.getQueryObjectMap(facets);
        addOperator(UtilsMap.of("$facet", map));
        return this;
    }

    @Override
    public Aggregator<T, R> facet(Map<String, Aggregator> facets) {
        Map<String, Object> map = new HashMap<>();

        for (Map.Entry<String, Aggregator> e : facets.entrySet()) {
            map.put(e.getKey(), e.getValue().getPipeline());
        }

        addOperator(UtilsMap.of("$facet", map));
        return this;
    }

    @Override
    public Aggregator<T, R> geoNear(Map<GeoNearFields, Object> param) {
        Map<String, Object> map = new LinkedHashMap<>();

        for (Map.Entry<GeoNearFields, Object> e : param.entrySet()) {
            map.put(e.getKey().name(), ((ObjectMapperImpl) morphium.getMapper()).marshallIfNecessary(e.getValue()));
        }

        addOperator(UtilsMap.of("$geoNear", map));
        return this;
    }

    @Override
    public Aggregator<T, R> graphLookup(Class<?> fromType, Expr startWith, Enum connectFromField, Enum connectToField, String as, Integer maxDepth, String depthField, Query restrictSearchWithMatch) {
        return graphLookup(morphium.getMapper().getCollectionName(fromType),
            startWith,
            fieldNames.tf(fromType, connectFromField.name()),
            fieldNames.tf(fromType, connectToField.name()),
            as,
            maxDepth, depthField, restrictSearchWithMatch);
    }

    @Override
    public Aggregator<T, R> graphLookup(Class<?> fromType, Expr startWith, String connectFromField, String connectToField, String as, Integer maxDepth, String depthField, Query restrictSearchWithMatch) {
        boolean translate = isTranslateAggregationFieldNames();
        return graphLookup(morphium.getMapper().getCollectionName(fromType),
            startWith,
            translate ? fieldNames.tf(fromType, connectFromField) : connectFromField,
            translate ? fieldNames.tf(fromType, connectToField) : connectToField,
            as,
            maxDepth, depthField, restrictSearchWithMatch);
    }

    @Override
    public Aggregator<T, R> graphLookup(String fromCollection, Expr startWith, String connectFromField, String connectToField, String as, Integer maxDepth, String depthField,
        Query restrictSearchWithMatch) {
        Object startWithQo = isTranslateAggregationFieldNames()
            ? fieldNames.translateRefs(startWith.toQueryObject()) : startWith.toQueryObject();
        Map<String, Object> add = UtilsMap.of("from", (Object) fromCollection,
            "startWith", startWithQo,
            "connectFromField", connectFromField,
            "connectToField", connectToField,
            "as", as);

        if (maxDepth != null)
            add.put("maxDepth", maxDepth);

        if (depthField != null)
            add.put("depthField", depthField);

        if (restrictSearchWithMatch != null)
            add.put("restrictSearchWithMatch", restrictSearchWithMatch.toQueryObject());

        addOperator(UtilsMap.of("$graphLookup", add));
        return this;
    }

    @Override
    public Aggregator<T, R> indexStats() {
        addOperator(UtilsMap.of("$indexStats", new HashMap<>()));
        return this;
    }

    @Override
    public Aggregator<T, R> listLocalSessionsAllUsers() {
        addOperator(UtilsMap.of("$listLocalSessions", UtilsMap.of("allUsers", true)));
        return this;
    }

    @Override
    public Aggregator<T, R> listLocalSessions() {
        addOperator(UtilsMap.of("$listLocalSessions", new HashMap<>()));
        return this;
    }

    @Override
    public Aggregator<T, R> listLocalSessions(List<String> users, List<String> dbs) {
        List<Map<String, Object>> usersList = new ArrayList<>();

        for (int i = 0; i < users.size(); i++) {
            int j = i;

            if (j > dbs.size()) {
                j = dbs.size() - 1;
            }

            usersList.add(UtilsMap.of(users.get(i), dbs.get(j)));
        }

        addOperator(UtilsMap.of("$listLocalSessions", UtilsMap.of("users", usersList)));
        return this;
    }

    @Override
    public Aggregator<T, R> listSessionsAllUsers() {
        addOperator(UtilsMap.of("$listSessions", UtilsMap.of("allUsers", true)));
        return this;
    }

    @Override
    public Aggregator<T, R> listSessions() {
        addOperator(UtilsMap.of("$listSessions", new HashMap<>()));
        return this;
    }

    @Override
    public Aggregator<T, R> listSessions(List<String> users, List<String> dbs) {
        List<Map<String, Object>> usersList = new ArrayList<>();

        for (int i = 0; i < users.size(); i++) {
            int j = i;

            if (j > dbs.size()) {
                j = dbs.size() - 1;
            }

            usersList.add(UtilsMap.of(users.get(i), dbs.get(j)));
        }

        addOperator(UtilsMap.of("$listSessions", UtilsMap.of("users", usersList)));
        return this;
    }


    /**
     * $lookup:
     * {
     * from: &lt;collection to join&gt;,
     * localField: &lt;field from the input documents&gt;,
     * foreignField: &lt;field from the documents of the "from" collection&gt;,
     * as: &lt;output array field&gt;
     * }
     *
     * @return
     */


    public Aggregator<T, R> lookup(Class fromType, Enum localField, Enum foreignField, String outputArray, List<Expr> pipeline, Map<String, Expr> let) {
        // foreignField belongs to fromType - the String overload can only translate fields of the search type
        return lookup(getMorphium().getMapper().getCollectionName(fromType),
            localField.name(), getMorphium().getARHelper().getMongoFieldName(fromType, foreignField.name()), outputArray, pipeline, let
            );
    }

    @Override
    public Aggregator<T, R> lookup(String fromCollection, String localField, String foreignField, String outputArray, List<Expr> pipeline, Map<String, Expr> let) {
        Map<String, Object> m = UtilsMap.of("from", fromCollection);

        if (localField != null)
            m.put("localField", tf(localField));

        if (foreignField != null)
            m.put("foreignField", foreignField);

        if (outputArray != null)
            m.put("as", outputArray);

        if (pipeline != null && pipeline.size() > 0) {
            List<Object> lst = new ArrayList<>();

            for (Expr e : pipeline) {
                lst.add(e.toQueryObject());
            }

            m.put("pipeline", lst);
        }

        if (let != null) {
            Map<String, Object> map = new HashMap<>();

            for (Map.Entry<String, Expr> e : let.entrySet()) {
                map.put(e.getKey(), e.getValue().toQueryObject());
            }

            m.put("let", map);
        }

        addOperator(UtilsMap.of("$lookup", m));
        return this;
    }

    @Override
    public Aggregator<T, R> merge(String intoDb, String intoCollection, MergeActionWhenMatched matchAction, MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        return merge(intoDb, intoCollection, null, null, matchAction, notMatchedAction, onFields);
    }

    @Override
    public Aggregator<T, R> merge(String intoCollection, Map<String, Expr> let, List<Map<String, Expr>> machedPipeline, MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), intoCollection, let, machedPipeline, MergeActionWhenMatched.merge, notMatchedAction, onFields);
    }

    @Override
    public Aggregator<T, R> merge(Class<?> intoCollection, Map<String, Expr> let, List<Map<String, Expr>> machedPipeline, MergeActionWhenMatched matchAction, MergeActionWhenNotMatched notMatchedAction,
        String... onFields) {
        targetClass = intoCollection;
        return merge(morphium.getConfig().connectionSettings().getDatabase(), morphium.getMapper().getCollectionName(intoCollection), let, machedPipeline, MergeActionWhenMatched.merge, notMatchedAction, onFields);
    }

    @Override
    public Aggregator<T, R> merge(String intoDb, String intoCollection) {
        return merge(intoDb, intoCollection, null, null, MergeActionWhenMatched.merge, MergeActionWhenNotMatched.insert);
    }

    @Override
    public Aggregator<T, R> merge(Class<?> intoCollection) {
        targetClass = intoCollection;
        return merge(morphium.getConfig().connectionSettings().getDatabase(), morphium.getMapper().getCollectionName(intoCollection), null, null, MergeActionWhenMatched.merge, MergeActionWhenNotMatched.insert);
    }

    @Override
    public Aggregator<T, R> merge(String intoCollection) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), intoCollection, null, null, MergeActionWhenMatched.merge, MergeActionWhenNotMatched.insert);
    }

    @Override
    public Aggregator<T, R> merge(String intoCollection, MergeActionWhenMatched matchAction, MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), intoCollection, null, null, matchAction, notMatchedAction, onFields);
    }

    @SuppressWarnings("ConstantConditions")
    private Aggregator<T, R> merge(String intoDb, String intoCollection, Map<String, Expr> let, List<Map<String, Expr>> pipeline, MergeActionWhenMatched matchAction,
        MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        Class<?> entity = morphium.getMapper().getClassForCollectionName(intoCollection);
        List<String> flds = new ArrayList<>();

        if (entity != null) {
            for (String f : onFields) {
                flds.add(morphium.getARHelper().getMongoFieldName(entity, f));
            }
        } else {
            log.warn("no entity know for collection " + intoCollection);
            log.warn("cannot check field names / properties");
            flds.addAll(Arrays.asList(onFields));
        }

        Map<String, Object> doc = UtilsMap.of("into", UtilsMap.of("db", intoDb, "coll", intoCollection));

        if (let != null) {
            @SuppressWarnings("unchecked")
            Map<Object, Object> letMap = (Map<Object, Object>) (Map<?, ?>) let;
            doc.put("let", Utils.getNoExprMap(letMap));
        }

        if (matchAction != null) {
            doc.put("whenMatched", matchAction.name());
        }

        if (notMatchedAction != null) {
            doc.put("whenNotMatched", notMatchedAction.name());
        }

        if (onFields != null && onFields.length != 0) {
            doc.put("on", flds);
        }

        if (pipeline != null) {
            doc.put("whenMatched", pipeline);
        }

        addOperator(UtilsMap.of("$merge", doc));
        return this;
    }

    @Override
    public Aggregator<T, R> out(String collectionName) {
        addOperator(UtilsMap.of("$out", collectionName)); // the document form needs a db (#681)
        return this;
    }

    @Override
    public Aggregator<T, R> out(String db, String collectionName) {
        addOperator(UtilsMap.of("$out", UtilsMap.of("coll", collectionName, "db", db)
            ));
        return this;
    }

    @Override
    public Aggregator<T, R> planCacheStats(Map<String, Object> param) {
        addOperator(UtilsMap.of("$planCacheStats", new HashMap<>()));
        return this;
    }


    /**
     * redact needs to resolve to $$DESCEND, $$PRUNE, or $$KEEP
     * <p>
     * System Variable  Description
     * $$DESCEND    $redact returns the fields at the current document level, excluding embedded documents. To include embedded documents and embedded documents within arrays, apply the $cond expression to the embedded documents to determine access for these embedded documents.
     * $$PRUNE  $redact excludes all fields at this current document/embedded document level, without further inspection of any of the excluded fields. This applies even if the excluded field contains embedded documents that may have different access levels.
     * $$KEEP   $redact returns or keeps all fields at this current document/embedded document level, without further inspection of the fields at this level. This applies even if the included field contains embedded documents that may have different access levels.
     */
    @Override
    public Aggregator<T, R> redact(Expr redact) {
        addOperator(UtilsMap.of("$redact", redact.toQueryObject()));
        return this;
    }

    @Override
    public Aggregator<T, R> replaceRoot(Expr newRoot) {
        addOperator(UtilsMap.of("$replaceRoot", UtilsMap.of("newRoot", newRoot.toQueryObject())));
        return this;
    }

    @Override
    public Aggregator<T, R> replaceWith(Expr newDoc) {
        addOperator(UtilsMap.of("$replaceWith", newDoc.toQueryObject()));
        return this;
    }

    @Override
    public Aggregator<T, R> sample(int sampleSize) {
        addOperator(UtilsMap.of("$sample", UtilsMap.of("size", sampleSize)));
        return this;
    }


    /**
     * Adds new fields to documents. $set outputs documents that contain all existing fields from the input documents and newly added fields.
     * <p>
     * The $set stage is an alias for $addFields.
     *
     * @param param
     * @return
     */
    @Override
    public Aggregator<T, R> set(Map<String, Expr> param) {
        Map<String, Object> qo = Utils.getQueryObjectMap(param);
        if (isTranslateAggregationFieldNames()) {
            qo = fieldNames.translateKeys(qo);
            qo.replaceAll((k, v) -> fieldNames.translateRefs(v));
        }
        Map<String, Object> o = UtilsMap.of("$set", qo);
        addOperator(o);
        return this;
    }

    /**
     * The $sortByCount stage is equivalent to the following $group + $sort sequence:
     * <p>
     * <p>
     * { $group: { _id: &lt;expression&gt;, count: { $sum: 1 } } },
     * { $sort: { count: -1 } }
     *
     * @param sortby
     * @return
     */
    @Override
    public Aggregator<T, R> densify(String field, Number step) {
        return densify(field, step, "full");
    }

    @Override
    public Aggregator<T, R> densify(String field, Number step, Object bounds) {
        return densify(field, step, bounds, null, null);
    }

    @Override
    public Aggregator<T, R> densify(String field, Number step, Object bounds, String unit, List<String> partitionByFields) {
        Map<String, Object> range = new LinkedHashMap<>();
        range.put("step", step);

        if (unit != null) {
            range.put("unit", unit);
        }

        range.put("bounds", bounds);
        Map<String, Object> spec = new LinkedHashMap<>();
        spec.put("field", tf(field));
        spec.put("range", range);

        if (partitionByFields != null) {
            spec.put("partitionByFields", partitionByFields.stream().map(this::tf).collect(Collectors.toList()));
        }

        addOperator(UtilsMap.of("$densify", spec));
        return this;
    }

    @Override
    public Aggregator<T, R> documents(List<Map<String, Object>> documents) {
        addOperator(UtilsMap.of("$documents", documents));
        return this;
    }

    @Override
    public Aggregator<T, R> fill(Map<String, Object> output) {
        return fill(null, output);
    }

    @Override
    public Aggregator<T, R> fill(Map<String, Object> sortBy, Map<String, Object> output) {
        Map<String, Object> spec = new LinkedHashMap<>();

        if (sortBy != null) {
            spec.put("sortBy", fieldNames.translateKeys(sortBy));
        }

        spec.put("output", fieldNames.translateKeys(output));
        addOperator(UtilsMap.of("$fill", spec));
        return this;
    }

    @Override
    public Aggregator<T, R> setWindowFields(Object partitionBy, Map<String, Object> sortBy, Map<String, Object> output) {
        boolean translate = isTranslateAggregationFieldNames();
        Map<String, Object> spec = new LinkedHashMap<>();

        if (partitionBy != null) {
            Object pb = partitionBy instanceof Expr ? ((Expr) partitionBy).toQueryObject() : partitionBy;
            spec.put("partitionBy", translate ? fieldNames.translateRefs(pb) : pb);
        }

        if (sortBy != null) {
            spec.put("sortBy", fieldNames.translateKeys(sortBy));
        }

        Map<String, Object> out = fieldNames.translateKeys(output);
        spec.put("output", translate ? fieldNames.translateRefs(out) : out);
        addOperator(UtilsMap.of("$setWindowFields", spec));
        return this;
    }

    @Override
    public Aggregator<T, R> sortByCount(Expr sortby) {
        addOperator(UtilsMap.of("$sortByCount", sortby.toQueryObject()));
        return this;
    }

    @Override
    public Aggregator<T, R> unionWith(String collection) {
        addOperator(UtilsMap.of("$unionWith", collection));
        return this;
    }

    @Override
    public Aggregator<T, R> unionWith(Aggregator agg) {
        addOperator(UtilsMap.of("$unionWith", UtilsMap.of("coll", (Object) collectionName,
            "pipeline", agg.getPipeline())
            ));
        return this;
    }

    @Override
    public Aggregator<T, R> unset(List<String> field) {
        addOperator(UtilsMap.of("$unset", field.stream().map(this::tf).collect(Collectors.toList())));
        return this;
    }

    @Override
    public Aggregator<T, R> unset(String... param) {
        addOperator(UtilsMap.of("$unset", Arrays.stream(param).map(this::tf).collect(Collectors.toList())));
        return this;
    }

    @Override
    public Aggregator<T, R> unset(@SuppressWarnings("rawtypes") Enum... field) {
        List<String> lst = Arrays.stream(field).map(e -> tf(e.name())).collect(Collectors.toList());
        addOperator(UtilsMap.of("$unset", lst));
        return this;
    }

    @Override
    public Aggregator<T, R> genericStage(String stageName, Object param) {
        if (param instanceof Expr) {
            param = ((Expr) param).toQueryObject();
        }

        if (!stageName.startsWith("$")) {
            stageName = "$" + stageName;
        }

        addOperator(UtilsMap.of(stageName, param));
        return this;
    }

    @Override
    public Aggregator<T, R> collation(Collation collation) {
        this.collation = collation;
        return this;
    }
}
