package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.*;
import de.caluga.morphium.aggregation.*;
import de.caluga.morphium.aggregation.internal.FieldNameTranslation;
import de.caluga.morphium.aggregation.internal.UntranslatedRefWarner;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.SingleBatchCursor;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.ObjectMapperImpl;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.query.Query;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.BiFunction;
import java.util.*;
import java.util.stream.Collectors;

@SuppressWarnings("CommentedOutCode")
public class InMemAggregator<T, R> implements Aggregator<T, R> {
    private final Logger log = LoggerFactory.getLogger(InMemAggregator.class);
    private final List<Map<String, Object>> params = new ArrayList<>();
    private final List<Group<T, R>> groups = new ArrayList<>();
    private Class <? extends T > type;
    private Morphium morphium;
    private Class <? extends R > rType;
    private String collectionName;
    private boolean useDisk = false;
    private boolean explain = false;
    private Collation collation;
    // MOR-196: the collation of an aggregate command as the command carries it (wire form: strength as a number,
    // caseFirst as its mongo text), which is what QueryHelper.getCollator reads. Set by InMemoryDriver.runCommand.
    private Map<String, Object> wireCollation;
    private volatile String lastInputStage = "COLLSCAN";
    private volatile long lastInputDocsExamined;
    private final UntranslatedRefWarner refWarner = new UntranslatedRefWarner();
    // #336: set by the driver for the aggregate command, whose pipeline went through the encoder in sendCommand (or came decoded from the wire): it is not encoded twice
    private boolean pipelineInEncodedForm = false;
    private final FieldNameTranslation fieldNames;

    public InMemAggregator(Morphium morphium, Class <? extends T > type, Class <? extends R > resultType) {
        this.morphium = morphium;
        setSearchType(type);
        setResultType(resultType);
        fieldNames = new FieldNameTranslation(morphium, type);
    }

    /**
     * #336: tells this aggregator that the stages it is given are in the encoded form already, so that {@link #aggregateMap()} and the other aggregate methods do not send
     * them through the encoder again. For the driver, which runs the aggregate command with a pipeline that was normalised in sendCommand or decoded from the wire.
     */
    void pipelineIsInEncodedForm() {
        pipelineInEncodedForm = true;
    }

    /**
     * #336: the pipeline as a wire driver would send it. The typed aggregation is an entry point for values of the caller (a raw map in addOperator, the query of match()):
     * the java.time rule first, as the aggregate command of a wire driver applies it, then every value through the encoder and the decoder. An Expr of the builder methods
     * stays the object it is. The stages of the caller are not changed. What the encoder refuses is refused as a wire driver refuses it.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> encodedFormOf(List<Map<String, Object>> pipeline, InMemoryDriver drv) {
        Object stages = drv.isJavaTimeAsBsonDate() ? de.caluga.morphium.driver.JavaTimeBsonDates.normalize(pipeline) : pipeline;

        try {
            return (List<Map<String, Object>>) EncodedForm.ofTypedPipeline(stages);
        } catch (RuntimeException e) {
            throw EncodedForm.refused(e);
        }
    }

    /** #336: documents a stage writes ($out, $merge) are computed by the driver; they are stored in the form the server would store them */
    private List<Map<String, Object>> storedFormOf(InMemoryDriver drv, List<Map<String, Object>> documents) throws MorphiumDriverException {
        return drv.storesEncodedForm() ? EncodedForm.ofDocuments(documents) : documents;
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

    /**
     * The collation set through {@link #collation(Collation)}, the typed path only. A collation the InMemoryDriver set
     * in wire form for an aggregate command ({@link #setWireCollation}) is not returned here.
     */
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
    public AggregateMongoCommand getAggregateCmd() {
        return new AggregateMongoCommand(null) {
            @Override
            public List<Map<String, Object>> execute() throws MorphiumDriverException {
                return aggregateMap();
            }
            @Override
            public MorphiumCursor executeIterable(int batchsize) throws MorphiumDriverException {
                return new SingleBatchCursor(aggregateMap());
            }
        };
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
    public Class <? extends T> getSearchType() {
        return type;
    }

    @Override
    public void setSearchType(Class <? extends T > type) {
        this.type = type;
    }

    @Override
    public Class <? extends R > getResultType() {
        return rType;
    }

    @Override
    public void setResultType(Class <? extends R > type) {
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
            Object value = e.getValue();
            if (translate) {
                if (value instanceof Expr) {
                    value = Expr.parse(fieldNames.translateRefs(((Expr) value).toQueryObject()));
                } else {
                    value = fieldNames.translateRefs(value);
                }
            }
            p.put(key, value);
        }

        Map<String, Object> map = UtilsMap.of("$project", p);
        addOperator(map);
        return this;
    }

    @Override
    public Aggregator<T, R> project(String fld, Expr e) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put(fld, e);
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
    //        addOperator(o);
    //        return this;
    //    }

    @Override
    public Aggregator<T, R> addFields(Map<String, Object> m) {
        Map<String, Object> ret = new LinkedHashMap<>();
        boolean translate = isTranslateAggregationFieldNames();

        for (Map.Entry<String, Object> e : m.entrySet()) {
            Object value = e.getValue();
            if (value instanceof Expr) {
                if (translate) {
                    value = Expr.parse(fieldNames.translateRefs(((Expr) value).toQueryObject()));
                }
            } else {
                if (translate) {
                    value = fieldNames.translateRefs(value);
                }
                // Convert raw aggregation expressions to Expr objects
                value = Expr.parse(value);
            }

            ret.put(translate ? tf(e.getKey()) : e.getKey(), value);
        }

        Map<String, Object> o = UtilsMap.of("$addFields", ret);
        addOperator(o);
        return this;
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

        if (collectionName == null) {
            collectionName = q.getCollectionName();
        }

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
        addOperator(UtilsMap.of("$match", UtilsMap.of("$expr", q)));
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
    public Aggregator<T, R> unwind(String listField) {
        Map<String, Object> o = UtilsMap.of("$unwind", tf(listField));
        addOperator(o);
        return this;
    }

    public Aggregator<T, R> unwind(Expr field) {
        Map<String, Object> o = UtilsMap.of("$unwind", field);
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
     * untranslated-reference check only sees the stage as it will be executed. */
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
        // a copy: the pipeline of the aggregator stays as it is, also if the run fails (#665)
        List<Map<String, Object>> stages = new ArrayList<>(getPipeline());
        stages.add(UtilsMap.of("$count", "num"));
        List<Map<String, Object>> res = doAggregation(stages);

        if (res.isEmpty()) {
            return 0;
        }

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
            morphium.queueTask(this::doAggregation);
        } else {
            morphium.queueTask(() -> {
                long start = System.currentTimeMillis();

                try {
                    List<R> result = deserializeList();
                    callback.onOperationSucceeded(AsyncOperationType.READ, null, System.currentTimeMillis() - start, result, null, InMemAggregator.this);
                } catch (Exception e) {
                    // Previously this logged and returned without ever calling the callback, so
                    // a caller waiting on onOperationSucceeded/onOperationError would hang forever
                    // on failure. Always call back - with the error - so the caller can react.
                    log.error("Aggregation failed", e);
                    callback.onOperationError(AsyncOperationType.READ, null, System.currentTimeMillis() - start, e.getMessage(), e, null, InMemAggregator.this);
                }
            });
        }
    }

    @SuppressWarnings({"RedundantThrows", "unchecked"})
    private List<R> deserializeList() throws MorphiumDriverException {
        List<Map<String, Object>> r = doAggregation();
        List<R> result = new ArrayList<>();

        if (getResultType().equals(Map.class)) {
            //noinspection unchecked
            result = (List<R>) r;
        } else {
            for (Map<String, Object> dbObj : r) {
                result.add(morphium.getMapper().deserialize(getResultType(), dbObj));
            }
        }

        return result;
    }

    @Override
    public void aggregateMap(AsyncOperationCallback<Map<String, Object>> callback) {
        if (callback == null) {
            // Fire-and-forget: still run off the caller's thread via the driver's executor.
            morphium.queueTask(this::aggregateMap);
            return;
        }

        morphium.queueTask(() -> {
            long start = System.currentTimeMillis();

            try {
                List<Map<String, Object>> result = aggregateMap();
                callback.onOperationSucceeded(AsyncOperationType.READ, null, System.currentTimeMillis() - start, result, null, InMemAggregator.this);
            } catch (Exception e) {
                // Must always call back - success or failure - never complete silently: a caller
                // blocking on the callback (e.g. via a CountDownLatch) must not hang forever
                // because a stage/expression error was swallowed here.
                log.error("Aggregation failed", e);
                callback.onOperationError(AsyncOperationType.READ, null, System.currentTimeMillis() - start, e.getMessage(), e, null, InMemAggregator.this);
            }
        });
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

    /**
     * Categorizes incoming documents into groups, called buckets, based on a
     * specified expression and
     * bucket boundaries and outputs a document per each bucket. Each output
     * document contains an _id field
     * whose value specifies the inclusive lower bound of the bucket. The output
     * option specifies
     * the fields included in each output document.
     * <p>
     * $bucket only produces output documents for buckets that contain at least one
     * input document.
     * wear)
     *
     * @param groupBy: Expression to group by, usually a field name
     * @param boundaries: Boundaries for the buckets
     * @param preset: the default, needs to be a literal
     * @param output: definition of output documents and accumulator
     * @return
     */
    @Override
    public Aggregator<T, R> bucket(Expr groupBy, List<Expr> boundaries, Expr preset, Map<String, Expr> output) {
        Map<String, Object> out = new LinkedHashMap<>();

        for (Map.Entry<String, Expr> e : output.entrySet()) {
            out.put(e.getKey(), e.getValue());
        }

        List<Object> bn = new ArrayList<>(boundaries);
        Map<String, Object> m = UtilsMap.of("$bucket", UtilsMap.of("groupBy", (Object) groupBy, "boundaries", bn, "default", preset, "output", Utils.getQueryObjectMap(output)));
        addOperator(m);
        return this;
    }

    @Override
    public Aggregator<T, R> bucketAuto(Expr groupBy, int numBuckets, Map<String, Expr> output, BucketGranularity granularity) {
        Map<String, Object> out = null;

        if (output != null) {
            out = new LinkedHashMap<>();

            for (Map.Entry<String, Expr> e : output.entrySet()) {
                out.put(e.getKey(), e.getValue());
            }
        }

        Map<String, Object> bucketAuto = UtilsMap.of("groupBy", groupBy);
        bucketAuto.put("buckets", numBuckets);
        Map<String, Object> map = UtilsMap.of("$bucketAuto", bucketAuto);

        if (out != null) {
            bucketAuto.put("output", out);
        }

        if (granularity != null) {
            bucketAuto.put("granularity", granularity.getValue());
        }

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
        @SuppressWarnings("unchecked")
        Map<String, Object> m = new LinkedHashMap();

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
        addOperator(UtilsMap.of("$currentOp", UtilsMap.of("allUsers", allUsers, "idleConnections", idleConnections, "idleCursors", idleCursors, "idleSessions", idleSessions, "localOps", localOps)));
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
        return graphLookup(morphium.getMapper().getCollectionName(fromType), startWith, fieldNames.tf(fromType, connectFromField.name()), fieldNames.tf(fromType, connectToField.name()), as, maxDepth, depthField, restrictSearchWithMatch);
    }

    @Override
    public Aggregator<T, R> graphLookup(Class<?> fromType, Expr startWith, String connectFromField, String connectToField, String as, Integer maxDepth, String depthField, Query restrictSearchWithMatch) {
        boolean translate = isTranslateAggregationFieldNames();
        return graphLookup(morphium.getMapper().getCollectionName(fromType), startWith,
            translate ? fieldNames.tf(fromType, connectFromField) : connectFromField,
            translate ? fieldNames.tf(fromType, connectToField) : connectToField,
            as, maxDepth, depthField, restrictSearchWithMatch);
    }

    @Override
    public Aggregator<T, R> graphLookup(String fromCollection, Expr startWith, String connectFromField, String connectToField, String as, Integer maxDepth, String depthField,
                                        Query restrictSearchWithMatch) {
        Expr startWithExpr = isTranslateAggregationFieldNames()
            ? Expr.parse(fieldNames.translateRefs(startWith.toQueryObject())) : startWith;
        Map<String, Object> add = UtilsMap.of("from", (Object) fromCollection, "startWith", startWithExpr, "connectFromField", connectFromField, "connectToField", connectToField, "as", as);

        if (maxDepth != null) {
            add.put("maxDepth", maxDepth);
        }

        if (depthField != null) {
            add.put("depthField", depthField);
        }

        if (restrictSearchWithMatch != null) {
            add.put("restrictSearchWithMatch", restrictSearchWithMatch);
        }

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
        return lookup(getMorphium().getMapper().getCollectionName(fromType), getMorphium().getARHelper().getMongoFieldName(getSearchType(), localField.name()),
                      getMorphium().getARHelper().getMongoFieldName(fromType, foreignField.name()), outputArray, pipeline, let);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Aggregator<T, R> lookup(String fromCollection, String localField, String foreignField, String outputArray, List<Expr> pipeline, Map<String, Expr> let) {
        Map<String, Object> m = new HashMap<>(UtilsMap.of("from", fromCollection));

        if (localField != null) {
            m.put("localField", tf(localField));
        }

        if (foreignField != null) {
            m.put("foreignField", foreignField);
        }

        if (outputArray != null) {
            m.put("as", outputArray);
        }

        if (pipeline != null && pipeline.size() > 0) {
            //noinspection unchecked
            List lst = new ArrayList(pipeline);
            m.put("pipeline", lst);
        }

        if (let != null) {
            Map<String, Object> map = new HashMap<>();

            for (Map.Entry<String, Expr> e : let.entrySet()) {
                map.put(e.getKey(), e.getValue());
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
    @SuppressWarnings("unchecked")
    public Aggregator<T, R> merge(String intoCollection, Map<String, Expr> let, List<Map<String, Expr >> machedPipeline, MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), intoCollection, let, machedPipeline, MergeActionWhenMatched.merge, notMatchedAction, onFields);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Aggregator<T, R> merge(Class<?> intoCollection, Map<String, Expr> let, List<Map<String, Expr >> machedPipeline, MergeActionWhenMatched matchAction,
                                  MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), morphium.getMapper().getCollectionName(intoCollection), let, machedPipeline, matchAction, notMatchedAction, onFields);
    }

    @Override
    public Aggregator<T, R> merge(String intoDb, String intoCollection) {
        return merge(intoDb, intoCollection, null, null, MergeActionWhenMatched.merge, MergeActionWhenNotMatched.insert);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Aggregator<T, R> merge(Class<?> intoCollection) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), morphium.getMapper().getCollectionName(intoCollection), null, null, MergeActionWhenMatched.merge, MergeActionWhenNotMatched.insert);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Aggregator<T, R> merge(String intoCollection) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), intoCollection, null, null, MergeActionWhenMatched.merge, MergeActionWhenNotMatched.insert);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Aggregator<T, R> merge(String intoCollection, MergeActionWhenMatched matchAction, MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        return merge(morphium.getConfig().connectionSettings().getDatabase(), intoCollection, null, null, matchAction, notMatchedAction, onFields);
    }

    @SuppressWarnings({"ConstantConditions", "unchecked"})
    private Aggregator<T, R> merge(String intoDb, String intoCollection, Map<String, Expr> let, List<Map<String, Expr >> pipeline, MergeActionWhenMatched matchAction,
                                   MergeActionWhenNotMatched notMatchedAction, String... onFields) {
        Class entity = morphium.getMapper().getClassForCollectionName(intoCollection);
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

        //morphium.getARHelper().getClassForTypeId(intoCollection);
        Map doc = new HashMap(UtilsMap.of("into", UtilsMap.of("db", intoDb, "coll", intoCollection)));

        if (let != null) {
            //noinspection unchecked
            doc.put("let", Utils.getNoExprMap((Map) let));
        }

        if (matchAction != null) {
            //noinspection unchecked
            doc.put("whenMatched", matchAction.name());
        }

        if (notMatchedAction != null) {
            //noinspection unchecked
            doc.put("whenNotMatched", notMatchedAction.name());
        }

        if (onFields != null && onFields.length != 0) {
            //noinspection unchecked
            doc.put("on", flds);
        }

        if (pipeline != null) {
            //noinspection unchecked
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
    public Aggregator<T, R> out(Class<?> type) {
        return out(morphium.getMapper().getCollectionName(type));
    }

    @Override
    public Aggregator<T, R> out(String db, String collectionName) {
        addOperator(UtilsMap.of("$out", UtilsMap.of("coll", collectionName, "db", db)));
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
     * System Variable Description
     * $$DESCEND $redact returns the fields at the current document level, excluding
     * embedded documents. To include embedded documents and embedded documents
     * within arrays, apply the $cond expression to the embedded documents to
     * determine access for these embedded documents.
     * $$PRUNE $redact excludes all fields at this current document/embedded
     * document level, without further inspection of any of the excluded fields.
     * This applies even if the excluded field contains embedded documents that may
     * have different access levels.
     * $$KEEP $redact returns or keeps all fields at this current document/embedded
     * document level, without further inspection of the fields at this level. This
     * applies even if the included field contains embedded documents that may have
     * different access levels.
     */
    @Override
    public Aggregator<T, R> redact(Expr redact) {
        addOperator(UtilsMap.of("$redact", redact));
        return this;
    }

    @Override
    public Aggregator<T, R> replaceRoot(Expr newRoot) {
        addOperator(UtilsMap.of("$replaceRoot", UtilsMap.of("newRoot", newRoot)));
        return this;
    }

    @Override
    public Aggregator<T, R> replaceWith(Expr newDoc) {
        addOperator(UtilsMap.of("$replaceWith", newDoc));
        return this;
    }

    @Override
    public Aggregator<T, R> sample(int sampleSize) {
        addOperator(UtilsMap.of("$sample", UtilsMap.of("size", sampleSize)));
        return this;
    }

    /**
     * Adds new fields to documents. $set outputs documents that contain all
     * existing fields from the input documents and newly added fields.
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
     * The $sortByCount stage is equivalent to the following $group + $sort
     * sequence:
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
        addOperator(UtilsMap.of("$sortByCount", sortby));
        return this;
    }

    @Override
    public Aggregator<T, R> unionWith(String collection) {
        addOperator(UtilsMap.of("$unionWith", collection));
        return this;
    }

    @Override
    public Aggregator<T, R> unionWith(Aggregator agg) {
        addOperator(UtilsMap.of("$unionWith", UtilsMap.of("coll", (Object) agg.getCollectionName(), "pipeline", agg.getPipeline())));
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
    public Aggregator<T, R> unset(Enum... field) {
        List<String> lst = Arrays.stream(field).map(e -> tf(e.name())).collect(Collectors.toList());
        addOperator(UtilsMap.of("$unset", lst));
        return this;
    }

    @Override
    public Aggregator<T, R> genericStage(String stageName, Object param) {
        if (!(param instanceof Expr)) {
            throw new IllegalArgumentException("inMemAggregation only works with Expr");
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

    /**
     * The collation of the aggregate command this aggregator runs, in wire form (MOR-196). The InMemoryDriver sets
     * it from {@code AggregateMongoCommand.getCollation()}; it takes precedence over {@link #collation(Collation)}.
     * {@link #getCollation()} does not return it.
     */
    public InMemAggregator<T, R> setWireCollation(Map<String, Object> wireCollation) {
        this.wireCollation = wireCollation;
        return this;
    }

    /** the collation the matcher and the sort of this pipeline use */
    private Map<String, Object> collationMap() {
        if (wireCollation != null) {
            return wireCollation;
        }

        return collation == null ? null : collation.toQueryObject();
    }

    /**
     * Builds a MorphiumDriverException shaped like a real mongod command error (numeric
     * mongoCode + message), so that stage/expression failures surface to callers (including
     * over the wire, e.g. PoppyDB) as a proper command error instead of being logged and
     * swallowed into an empty/partial result.
     */
    private MorphiumDriverException mongoCommandError(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> execStep(Map<String, Object> step, List<Map<String, Object >> data) {
        if (step.keySet().size() != 1) {
            throw new IllegalArgumentException("Pipeline start wrong");
        }

        String stage = step.keySet().stream().findFirst().get();
        List<Map<String, Object>> ret = new ArrayList<>();

        switch (stage) {
            case "$unset": {
                boolean list = step.get(stage) instanceof List;
                ProjectionSpec unset = ProjectionSpec.unset(step.get(stage),
                        f -> list ? morphium.getARHelper().getMongoFieldName(type, f) : f);

                for (Map<String, Object> o : data) {
                    ret.add(unset.apply(o, this::computedValueOrMissing, false));
                }

                break;
            }

            case "$project":
            case "$set":
            case "$addFields": {
                boolean addFields = !stage.equals("$project");
                @SuppressWarnings("unchecked")
                Map<String, Object> op = (Map<String, Object>) step.get(stage);
                ProjectionSpec projection = addFields ? ProjectionSpec.addFields(op) : ProjectionSpec.project(op);

                for (Map<String, Object> o : data) {
                    // the expressions see the document as it was before the stage
                    ret.add(projection.apply(o, this::computedValueOrMissing, addFields));
                }

                break;
            }

            case "$count":
                // MongoDB emits no document at all when the stage input is empty
                if (!data.isEmpty()) {
                    ret.add(UtilsMap.of((String) step.get(stage), data.size()));
                }
                break;

            case "$group":
                if (!(step.get(stage) instanceof Map)) {
                    throw mongoCommandError(15947, "a group's fields must be specified in an object");
                }

                @SuppressWarnings("unchecked")
                Map<String, Object> group = (Map<String, Object>) step.get(stage);
                checkAccumulators(group, "_id");
                Map<Object, Map<String, Object>> res = new HashMap<>();
                // The group spec is constant for the whole stage, yet the loop below used to
                // re-derive "is _id a $-field-reference?" from scratch for EVERY document -
                // id.toString() alone allocated a fresh String per document (measurable as
                // Integer.getChars in profiles of counting pipelines, #354). Hoist the
                // interpretation of the non-Map _id spec out of the per-document loop; the
                // Map-typed (expression / combined) _id branch keeps its per-document handling.
                Object idSpec = group.get("_id");
                String idSpecFieldRef = (!(idSpec instanceof Map) && idSpec != null && idSpec.toString().startsWith("$"))
                        ? idSpec.toString().substring(1) : null;

                refuseArrayFormAccumulators(group);

                StringCollator groupColl = QueryHelper.getCollator(collationMap());
                // the keys of the $addToSet lists under a collation
                Map<List<?>, Set<Object>> setKeys = new IdentityHashMap<>();

                for (Map<String, Object> obj : data) {
                    // No per-document copy here (#354): this block only ever READS from the
                    // document (o.get / Expr.evaluate), it never writes to it, and the incoming
                    // documents are already pipeline-owned copies materialized by doAggregation's
                    // find() fetch - so the former "new HashMap<>(obj)" per document was pure
                    // allocation overhead (~0.5us/doc, dominating $group on large collections).
                    // The copy was a shallow one anyway, so accumulator results referencing
                    // nested values shared them with obj before this change too.
                    Map<String, Object> o = obj;
                    Object id = idSpec;

                    if (id instanceof Map) {
                        //deal with combined Group IDs
                        //and expressions in IDs
                        if (((Map <?, ? >) id).keySet().toArray()[0].toString().startsWith("$")) {
                            //expr?
                            var expr = Expr.parse(id);
                            var result = expr.evaluate(obj);
                            // the group is keyed by content (MOR-137): equal byte[] values are one group
                            id = QueryHelper.collationKey(result, groupColl);
                            res.putIfAbsent(id, new LinkedHashMap<>());
                            res.get(id).putIfAbsent("_id", result);
                        } else {
                            log.info("ID is combined...");
                            Map newIdMap = new LinkedHashMap<>();

                            for (var e : ((Map <?, ? >) id).entrySet()) {
                                var k = e.getKey();
                                // an error of the expression is the error of the stage
                                var v = Expr.parse(e.getValue()).evaluateOrMissing(o);

                                while (v instanceof Expr) {
                                    v = ((Expr) v).evaluateOrMissing(o);
                                }

                                if (v != ExprPaths.MISSING) {
                                    newIdMap.put(k, v);
                                }
                            }

                            id = QueryHelper.collationKey(newIdMap, groupColl);
                            res.putIfAbsent(id, new LinkedHashMap<>());
                            res.get(id).putIfAbsent("_id", newIdMap);
                        }
                    } else {
                        // idSpecFieldRef was resolved once before the loop (see above) - only the
                        // per-document field lookup happens here now.
                        if (idSpecFieldRef != null) {
                            id = projectComputedValue(idSpec instanceof String ? idSpec : "$" + idSpecFieldRef, o);
                        }

                        // computeIfAbsent instead of putIfAbsent(id, new HashMap<>()): the latter
                        // allocated a throwaway HashMap for every document after the first one of
                        // its group (#354).
                        // The group is keyed by content (MOR-137): two documents with an equal
                        // byte[] are one group, as on mongod. The _id of the group stays the value.
                        final Object gid = id;
                        id = QueryHelper.collationKey(gid, groupColl);
                        res.computeIfAbsent(id, k -> new LinkedHashMap<>()).putIfAbsent("_id", gid);
                    }

                    for (String fld : group.keySet()) {
                        if (fld.equals("_id")) {
                            continue;
                        }

                        Object opValue = group.get(fld);

                        if (opValue instanceof Map) {
                            //expression?
                            // iterator().next() instead of stream().findFirst().get(): same result
                            // (first key, NoSuchElementException when empty either way), but this
                            // runs once per document per accumulator field and the stream pipeline
                            // allocation showed up in counting-pipeline profiles (#354).
                            @SuppressWarnings("unchecked")
                            String op = ((Map<String, Object>) opValue).keySet().iterator().next();

                            switch (op) {
                                case "$addToSet":
                                case "$push":
                                    Object setValue = computedValueOrMissing(((Map <?, ? >) opValue).get(op), o);
                                    res.get(id).putIfAbsent(fld, new ArrayList<>());

                                    if (setValue == ExprPaths.MISSING) {
                                        break;
                                    }

                                    if (op.equals("$push")) {
                                        //noinspection unchecked
                                        ((List) res.get(id).get(fld)).add(setValue);
                                    } else {
                                        //not using HashSet, it would break the contract
                                        List l = ((List) res.get(id).get(fld));

                                        // BSON equality as the update operator $addToSet (MOR-055, MOR-137):
                                        // List.contains compares a byte[] by identity
                                        final Object candidate = setValue;

                                        // under a collation the keys of a set are kept beside it: a collation key costs more than a comparison
                                        boolean added = groupColl == null
                                                        ? l.stream().noneMatch(existing -> InMemoryDriver.bsonEquals(existing, candidate))
                                                        : setKeys.computeIfAbsent(l, k -> new HashSet<>()).add(QueryHelper.collationKey(candidate, groupColl));

                                        if (added) {
                                            //noinspection unchecked
                                            l.add(setValue);
                                        }
                                    }

                                    break;

                                case "$avg":
                                    // like mongod: non-numeric results neither count nor add up
                                    ((MongoNumbers.Sum) res.get(id).computeIfAbsent(fld, k -> new MongoNumbers.Sum()))
                                        .add(accumulatorOperand(((Map <?, ? >) opValue).get(op), o));
                                    break;

                                case "$first":
                                    res.get(id).putIfAbsent(fld, accumulatorOperand(((Map <?, ? >) opValue).get(op), o));
                                    break;

                                case "$last":
                                    res.get(id).put(fld, accumulatorOperand(((Map <?, ? >) opValue).get(op), o));
                                    break;

                                case "$max": {
                                    Object oVal = accumulatorOperand(((Map <?, ? >) opValue).get(op), o);

                                    // like mongod: null / missing never competes
                                    if (oVal != null) {
                                        res.get(id).putIfAbsent(fld, oVal);

                                        //noinspection unchecked
                                        if (compareAccumulated(res.get(id).get(fld), oVal, groupColl) < 0) {
                                            res.get(id).put(fld, oVal);
                                        }
                                    }

                                    break;
                                }

                                case "$min": {
                                    Object oVal = accumulatorOperand(((Map <?, ? >) opValue).get(op), o);

                                    // like mongod: null / missing never competes
                                    if (oVal != null) {
                                        res.get(id).putIfAbsent(fld, oVal);

                                        //noinspection unchecked
                                        if (compareAccumulated(res.get(id).get(fld), oVal, groupColl) > 0) {
                                            res.get(id).put(fld, oVal);
                                        }
                                    }

                                    break;
                                }

                                case "$count":
                                    ((MongoNumbers.Sum) res.get(id).computeIfAbsent(fld, k -> new MongoNumbers.Sum())).add(1);
                                    break;

                                case "$sum":
                                    // the countDocuments shape {$sum: 1} is a number and skips the operand evaluation (#354)
                                    Object sumSpec = ((Map <?, ? >) opValue).get(op);
                                    ((MongoNumbers.Sum) res.get(id).computeIfAbsent(fld, k -> new MongoNumbers.Sum()))
                                        .add(sumSpec instanceof Number ? sumSpec : accumulatorOperand(sumSpec, o));
                                    break;

                                case "$setUnion":
                                case "$concatArrays":
                                    ArrayAccumulator arrays = (ArrayAccumulator) res.get(id)
                                        .computeIfAbsent(fld, k -> new ArrayAccumulator("$setUnion".equals(op), groupColl));
                                    arrays.add(op, ((Map <?, ? >) opValue).get(op), o);
                                    break;

                                case "$mergeObjects":
                                    // $mergeObjects: Merges multiple documents into a single document
                                    // Can be used to merge objects from an array or multiple field references
                                    Object mergeValue = ((Map<?, ?>) opValue).get(op);
                                    Map<String, Object> mergedDoc = new LinkedHashMap<>();
                                    // a list is the engine's own form: several documents at once
                                    Object merged = computedValueOrMissing(mergeValue, o);

                                    for (Object item : merged instanceof List<?> l ? l : Collections.singletonList(merged)) {
                                        addToMerge(mergedDoc, item);
                                    }

                                    // Merge into existing result for this group
                                    if (!res.get(id).containsKey(fld)) {
                                        res.get(id).put(fld, new LinkedHashMap<String, Object>());
                                    }

                                    if (res.get(id).get(fld) instanceof Map) {
                                        ((Map<String, Object>) res.get(id).get(fld)).putAll(mergedDoc);
                                    } else {
                                        res.get(id).put(fld, mergedDoc);
                                    }
                                    break;

                                case "$stdDevPop":
                                case "$stdDevSamp": {
                                    // Collect the raw (unfiltered) per-document values for this group/field;
                                    // the actual pop/samp math runs once, after all documents have been seen,
                                    // in the finalize pass below (two-pass algorithm - see Expr.computeStdDevPop/Samp).
                                    String calcKey = "$_calc_" + fld;
                                    res.get(id).putIfAbsent(calcKey, new ArrayList<>());
                                    @SuppressWarnings("unchecked")
                                    List<Object> rawValues = (List<Object>) res.get(id).get(calcKey);
                                    Object rawSpec = ((Map<?, ?>) opValue).get(op);

                                    rawValues.add(accumulatorOperand(rawSpec, o));

                                    break;
                                }

                                case "$firstN":
                                case "$lastN":
                                case "$minN":
                                case "$maxN":
                                case "$top":
                                case "$bottom":
                                case "$topN":
                                case "$bottomN":
                                case "$median":
                                case "$percentile":
                                    // needs all documents of the group, see the finalize pass below
                                    //noinspection unchecked
                                    ((List<Map<String, Object>>) res.get(id).computeIfAbsent(fld, k -> new ArrayList<>())).add(o);
                                    break;

                                case "$accumulator":
                                    throw new UnsupportedOperationException(op + " not implemented yet,sorry");

                                default:
                                    if (opValue instanceof Map) {
                                        Map<String, Object> opMap = (Map<String, Object>) opValue;

                                        try {
                                            Expr expr = Expr.parse(opMap);
                                            res.get(id).put(fld, expr.evaluate(o));
                                        } catch (Exception e) {
                                            // Previously this silently dropped the field and only logged
                                            // "unknown accumulator" (log.error ran unconditionally, even on
                                            // success). A $group field must be an accumulator expression; if it
                                            // isn't one we recognize AND it doesn't parse/evaluate as a generic
                                            // expression either, that's the same condition real mongod reports as
                                            // "unknown group operator" (Location15952) - surface it the same way
                                            // instead of returning a document with the field missing.
                                            throw mongoCommandError(15952, "unknown group operator '" + op + "'");
                                        }
                                    } else {
                                        throw mongoCommandError(15952, "unknown group operator '" + op + "'");
                                    }

                                    break;
                            }
                        } else if (opValue instanceof String && opValue.toString().startsWith("$")) {
                            res.get(id).put(fld, projectComputedValue(opValue, o));
                        }
                    }
                }

                // Finalize two-pass accumulators ($stdDevPop/$stdDevSamp): now that every document
                // has been folded into res, replace each group's temporary raw-value list with the
                // actual computed standard deviation and drop the internal "$_calc_" bookkeeping key.
                for (String fld : group.keySet()) {
                    if (fld.equals("_id")) {
                        continue;
                    }

                    Object opValue = group.get(fld);

                    if (!(opValue instanceof Map)) {
                        continue;
                    }

                    String op = ((Map<String, Object>) opValue).keySet().stream().findFirst().orElse(null);

                    if (COLLECTING_ACCUMULATORS.contains(op)) {
                        Object operand = ((Map<?, ?>) opValue).get(op);

                        for (Map<String, Object> groupResult : res.values()) {
                            //noinspection unchecked
                            List<Map<String, Object>> docs = (List<Map<String, Object>>) groupResult.get(fld);
                            groupResult.put(fld, accumulateCollected(op, operand, docs, groupResult.get("_id")));
                        }

                        continue;
                    }

                    if (!"$stdDevPop".equals(op) && !"$stdDevSamp".equals(op)) {
                        continue;
                    }

                    String calcKey = "$_calc_" + fld;

                    for (Map<String, Object> groupResult : res.values()) {
                        Object calc = groupResult.remove(calcKey);
                        @SuppressWarnings("unchecked")
                        List<Object> rawValues = calc instanceof List ? (List<Object>) calc : Collections.emptyList();
                        Double stdDev = "$stdDevPop".equals(op) ? Expr.computeStdDevPop(rawValues) : Expr.computeStdDevSamp(rawValues);
                        groupResult.put(fld, stdDev);
                    }
                }

                for (Map<String, Object> groupResult : res.values()) {
                    groupResult.replaceAll((k, v) -> {
                        if (v instanceof MongoNumbers.Sum sum) {
                            return isAverage(group.get(k)) ? sum.average() : sum.total();
                        }

                        return v instanceof InMemAggregator<?, ?>.ArrayAccumulator a ? a.result() : v;
                    });
                }

                // Catch-all: drop any residual "$_calc_" bookkeeping keys before emitting the group
                // output. Two-pass accumulators ($stdDevPop/$stdDevSamp) consume their own key above;
                // single-pass ones like $avg keep a running "$_calc_<field>" (sum/count) that must not
                // leak into the result. Removing by prefix keeps future "$_calc_" accumulators clean too.
                for (Map<String, Object> groupResult : res.values()) {
                    groupResult.keySet().removeIf(k -> k.startsWith("$_calc_"));
                }

                ret.addAll(res.values());
                break;

            case "$skip":
            case "$limit":
                Object op = step.get(stage);

                if (op instanceof Expr) {
                    op = ((Expr) op).evaluate(new HashMap<>());
                }

                int idx = ((Number) op).intValue();

                if (stage.equals("$limit")) {
                    if (idx < data.size()) {
                        ret.addAll(data.subList(0, idx));
                    } else {
                        ret.addAll(data);
                    }
                } else {
                    // $skip drops the first idx documents. The old expression
                    // data.subList(idx, data.size() - idx) returned size-2*idx documents and threw
                    // IllegalArgumentException for idx > size/2 (#395).
                    if (idx < 0) {
                        throw mongoCommandError(5107200, "Skip value must be non-negative, but received: " + idx);
                    }

                    ret.addAll(data.subList(Math.min(idx, data.size()), data.size()));
                }

                break;

            case "$match":
                if (GeoMatching.containsNear(step.get(stage))) {
                    MorphiumDriverException near = GeoMatching.nearInAggregation();
                    throw mongoCommandError((Integer) near.getMongoCode(), near.getMessage());
                }

                //noinspection unchecked
                Map<String, Object> colMap = collationMap();

                // ret = data.stream().filter((doc) -> QueryHelper.matchesQuery((Map<String, Object>) step.get(stage), doc, colMap)).collect(Collectors.toList());

                for (var doc : data) {
                    if (QueryHelper.matchesQuery((Map<String, Object>) step.get(stage), doc, colMap)) {
                        ret.add(doc);
                    }
                }

                break;

            case "$unwind": {
                // Parse the spec once, before iterating the input documents - the old code
                // reassigned `op` inside the loop, leaking state across documents (#395).
                Object unwindSpec = step.get(stage);
                Object pathSpec = unwindSpec;
                boolean preserveNullAndEmptyArrays = false;
                String includeArrayIndex = null;

                if (unwindSpec instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> spec = (Map<String, Object>) unwindSpec;
                    pathSpec = spec.get("path");
                    preserveNullAndEmptyArrays = Boolean.TRUE.equals(spec.get("preserveNullAndEmptyArrays"));
                    Object idxField = spec.get("includeArrayIndex");

                    if (idxField != null) {
                        includeArrayIndex = idxField.toString();
                    }
                }

                if (pathSpec == null) {
                    throw mongoCommandError(28812, "no path specified to $unwind stage");
                }

                boolean exprPath = pathSpec instanceof Expr;

                for (Map<String, Object> o : data) {
                    Object value;
                    String path;

                    Object field = exprPath ? ((Expr) pathSpec).toQueryObject() : pathSpec;

                    if (exprPath && !(field instanceof String)) {
                        // not a field path but an expression of the Java API
                        value = ((Expr) pathSpec).evaluate(o);
                        path = String.valueOf(field);
                    } else {
                        path = String.valueOf(field);
                        String name = path.startsWith("$") ? path.substring(1) : path;

                        // the Java API names the property: Expr.field(Enum) of a camel case property
                        if (exprPath && !name.contains(".") && !o.containsKey(name)) {
                            name = new AnnotationAndReflectionHelper(true).convertCamelCase(name);
                        }

                        value = valueInDocuments(o, name);
                    }

                    if (path.startsWith("$")) {
                        path = path.substring(1);
                    }

                    if (value instanceof List) {
                        List<?> elements = (List<?>) value;

                        if (!elements.isEmpty()) {
                            long arrayIndex = 0;

                            for (Object element : elements) {
                                Map<String, Object> result = new HashMap<>(o);
                                putUnwoundValue(result, path, element);

                                if (includeArrayIndex != null) {
                                    result.put(includeArrayIndex, arrayIndex);
                                }

                                ret.add(result);
                                arrayIndex++;
                            }

                            continue;
                        }
                    } else if (value != null) {
                        // a non-array, non-null operand is treated as a one-element array (mongod)
                        if (includeArrayIndex != null) {
                            Map<String, Object> result = new HashMap<>(o);
                            result.put(includeArrayIndex, null);
                            ret.add(result);
                        } else {
                            ret.add(new HashMap<>(o));
                        }

                        continue;
                    }

                    // Operand is null, missing, or an empty array. MongoDB drops the document unless
                    // preserveNullAndEmptyArrays is set (#395). The previous `break` dropped every
                    // remaining input document instead of just this one.
                    if (preserveNullAndEmptyArrays) {
                        Map<String, Object> result = new HashMap<>(o);

                        if (value instanceof List) {
                            // an empty array: mongod keeps the document but drops the field itself
                            removeValueByPath(result, path);
                        }

                        if (includeArrayIndex != null) {
                            result.put(includeArrayIndex, null);
                        }

                        ret.add(result);
                    }
                }

                break;
            }

            case "$search":
                // Atlas-only. Previously this logged a warning and broke, leaving the freshly
                // initialized empty `ret` in place, so every input document was silently dropped
                // (#395). Fail loudly instead, like the other unsupported stages.
                throw mongoCommandError(40324,
                    "Unrecognized pipeline stage name: '$search' - Atlas Search is not available on the in-memory driver");

            case "$sort": {
                @SuppressWarnings("unchecked")
                Map<String, Object> keysToSortBy = (Map<String, Object>) step.get(stage);
                List<Map<String, Object>> sortedList = new ArrayList<>(data);
                StringCollator sortCollator = QueryHelper.getCollator(collationMap());

                sortedList.sort((o1, o2) -> {
                    for (Map.Entry<String, Object> entry : keysToSortBy.entrySet()) {
                        String k = entry.getKey();
                        Object v = entry.getValue();
                        boolean descending = v instanceof Number && ((Number) v).intValue() < 0;

                        // Dotted paths are resolved, an array-valued field sorts by its smallest
                        // element (largest when descending), and a missing field sorts as null
                        // (lowest) instead of throwing NPE; strings honor the collation (#395).
                        // Values of different types are ordered by the BSON type (MOR-151).
                        int i = BsonOrder.compareForSort(extractValueByPath(o1, k), extractValueByPath(o2, k), descending, sortCollator);

                        if (i != 0) {
                            return i;
                        }
                    }

                    return 0;
                });
                ret = sortedList;
                break;
            }

            case "$lookup": {
                // from: <collection to join>,
                //       localField: <field from the input documents>,
                //       foreignField: <field from the documents of the "from" collection>,
                //       as: <output array field>
                ret = new ArrayList<>();
                @SuppressWarnings("unchecked")
                Map<String, Object> lookup = (Map<String, Object>) step.get(stage);
                String collection = (String) lookup.get("from");
                String localField = (String) lookup.get("localField");
                String foreignField = (String) lookup.get("foreignField");
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> pipeline = (List<Map<String, Object >> ) lookup.get("pipeline");
                @SuppressWarnings("unchecked")
                Map<String, Object> let = (Map<String, Object>) lookup.get("let");
                String as = (String) lookup.get("as");

                if (let != null && pipeline == null) {
                    // mongod rejects `let` without a `pipeline`; the old code fell into the advanced
                    // branch and cross-joined the whole foreign collection for every input document
                    // (#395).
                    throw mongoCommandError(9, "Cannot specify 'let' without specifying 'pipeline' in $lookup");
                }

                if (pipeline == null && (localField == null || foreignField == null)) {
                    throw mongoCommandError(40324,
                        "$lookup requires either 'localField' and 'foreignField', or 'pipeline'");
                }

                if (pipeline != null) {
                    // Advanced $lookup with pipeline and let variables
                    for (Map<String, Object> doc : data) {
                        // Process let variables - create a context with variables from the current document
                        Map<String, Object> letContext = new HashMap<>();
                        if (let != null) {
                            for (Map.Entry<String, Object> letEntry : let.entrySet()) {
                                String varName = letEntry.getKey();
                                Object varExpr = letEntry.getValue();

                                // Evaluate the let expression against the current document
                                Object varValue;
                                if (varExpr instanceof String strValue && strValue.startsWith("$$")) {
                                    varValue = letContext.containsKey(strValue) ? letContext.get(strValue) : ExprPaths.MISSING;
                                } else {
                                    varValue = computedValueOrMissing(varExpr, doc);
                                }

                                // a variable without a value stays unbound and reads as missing
                                if (varValue == ExprPaths.MISSING) {
                                    continue;
                                }

                                letContext.put("$$" + varName, varValue);
                            }
                        }

                        // Get foreign collection data
                        InMemoryDriver inMemDriver = (InMemoryDriver) morphium.getDriver();
                        Map<String, List<Map<String, Object>>> database = inMemDriver.getDatabase(morphium.getConfig().connectionSettings().getDatabase());
                        List<Map<String, Object>> foreignCollection = database == null ? null : database.get(collection);

                        if (foreignCollection != null) {
                            // Process the pipeline with let context on the foreign collection data
                            List<Map<String, Object>> foreignData = new ArrayList<>(foreignCollection);
                            List<Map<String, Object>> pipelineResults = new ArrayList<>();
                            if (pipeline != null && !pipeline.isEmpty()) {
                                // Apply each pipeline stage with let variable substitution
                                for (Object pipelineItem : pipeline) {
                                    Map<String, Object> pipelineStage;
                                    if (pipelineItem instanceof Expr) {
                                        // Convert Expr to Map representation
                                        pipelineStage = (Map<String, Object>) ((Expr) pipelineItem).toQueryObject();
                                    } else if (pipelineItem instanceof Map) {
                                        pipelineStage = (Map<String, Object>) pipelineItem;
                                    } else {
                                        continue; // Skip unknown types
                                    }

                                    Map<String, Object> processedStage = substituteLetVariables(pipelineStage, letContext);
                                    foreignData = execStep(processedStage, foreignData);
                                }
                                pipelineResults = foreignData;
                            } else {
                                pipelineResults = foreignData;
                            }

                            // Add results to the document
                            Map<String, Object> resultDoc = new LinkedHashMap<>(doc);
                            resultDoc.put(as, pipelineResults);
                            ret.add(resultDoc);
                        } else {
                            // Foreign collection doesn't exist, add empty array
                            Map<String, Object> resultDoc = new LinkedHashMap<>(doc);
                            resultDoc.put(as, new ArrayList<>());
                            ret.add(resultDoc);
                        }
                    }
                    break;
                }

                StringCollator lookupColl = QueryHelper.getCollator(collationMap());

                for (Map<String, Object> doc : data) {
                    // dotted paths and array-valued join keys are both supported (#395)
                    Object localValue = extractValueByPath(doc, localField);
                    InMemoryDriver inMemDriver = (InMemoryDriver) morphium.getDriver();
                    Map<String, List<Map<String, Object>>> database =
                        inMemDriver.getDatabase(morphium.getConfig().connectionSettings().getDatabase());
                    List<Map<String, Object>> foreignCollection = database == null ? null : database.get(collection);

                    if (foreignCollection == null) {
                        foreignCollection = new ArrayList<>();
                    }

                    List<Map<String, Object>> matches = new ArrayList<>();

                    for (Map<String, Object> foreignDoc : foreignCollection) {
                        Object foreignValue = extractValueByPath(foreignDoc, foreignField);

                        if (lookupValuesEqual(localValue, foreignValue, lookupColl)) {
                            matches.add(new HashMap<>(foreignDoc));
                        }
                    }

                    Map<String, Object> resultDoc = new HashMap<>(doc);
                    resultDoc.put(as, matches);
                    ret.add(resultDoc);
                }

                break;
            }

            case "$sample":
                int size = ((Number)((Map) step.get(stage)).get("size")).intValue();
                @SuppressWarnings("unchecked")
                List o = new ArrayList(data);
                Collections.shuffle(o);
                // like mongod: a size >= collection count returns all documents (in random
                // order) - mongosh tab completion samples with size 10 on every collection
                //noinspection unchecked
                ret = o.subList(0, Math.min(size, o.size()));
                break;

            case "$merge": {
                requireNoTransaction("$merge");
                // { $merge: {
                //     into: <collection> -or- { db: <db>, coll: <collection> },
                //     on: <field> -or- [<field>, ...],                          // default: _id
                //     whenMatched: replace|keepExisting|merge|fail|<pipeline>,   // default: merge
                //     whenNotMatched: insert|discard|fail                        // default: insert
                // } }
                // $merge is TERMINAL: it writes to the target collection and yields no documents.
                Object mergeStage = step.get(stage);
                Map<String, Object> mergeSpec;
                if (mergeStage instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> asMap = (Map<String, Object>) mergeStage;
                    mergeSpec = asMap;
                } else if (mergeStage instanceof String) {
                    mergeSpec = Map.of();
                } else {
                    throw mongoCommandError(14, "$merge requires a string or object argument, but found "
                            + (mergeStage == null ? "null" : mergeStage.getClass().getSimpleName()));
                }
                String mergeDb = morphium.getConfig().connectionSettings().getDatabase();
                String mergeColl;

                if (mergeStage instanceof String s) {
                    mergeColl = s;
                } else if (mergeSpec.get("into") instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> into = (Map<String, Object>) mergeSpec.get("into");

                    if (into.get("db") != null) {
                        mergeDb = String.valueOf(into.get("db"));
                    }

                    mergeColl = into.get("coll") == null ? null : String.valueOf(into.get("coll"));
                } else {
                    mergeColl = mergeSpec.get("into") == null ? null : String.valueOf(mergeSpec.get("into"));
                }

                if (mergeColl == null || mergeColl.isEmpty()) {
                    throw mongoCommandError(51178, "$merge 'into' must name a target collection");
                }

                // `on` defaults to _id; a single field may be given as a plain string.
                List<String> onFields = new ArrayList<>();
                Object onSpec = mergeSpec.get("on");

                if (onSpec instanceof List) {
                    for (Object onEntry : (List<?>) onSpec) {
                        onFields.add(String.valueOf(onEntry));
                    }
                } else if (onSpec != null) {
                    onFields.add(String.valueOf(onSpec));
                }

                if (onFields.isEmpty()) {
                    onFields.add("_id");
                }

                // whenMatched may be a custom update pipeline: it runs per match with the EXISTING
                // target document as input and the incoming document bound to $$new (unless a
                // custom `let` replaces the default {new: "$$ROOT"}, as mongod does).
                Object letSpec = mergeSpec.get("let");
                List<Map<String, Object>> matchedPipeline = null;
                String whenMatched = null;

                if (mergeSpec.get("whenMatched") instanceof List) {
                    matchedPipeline = parseMergeWhenMatchedPipeline((List<?>) mergeSpec.get("whenMatched"), letSpec);
                } else {
                    if (letSpec != null) {
                        // mongod rejects this with 51199 as well
                        throw mongoCommandError(51199, "$merge: let is only allowed when whenMatched is a pipeline");
                    }

                    whenMatched = mergeSpec.get("whenMatched") == null
                                  ? "merge" : String.valueOf(mergeSpec.get("whenMatched"));

                    if (!List.of("replace", "keepExisting", "merge", "fail").contains(whenMatched)) {
                        throw mongoCommandError(51190, "unknown $merge whenMatched action '" + whenMatched + "'");
                    }
                }

                String whenNotMatched = mergeSpec.get("whenNotMatched") == null
                                        ? "insert" : String.valueOf(mergeSpec.get("whenNotMatched"));

                if (!List.of("insert", "discard", "fail").contains(whenNotMatched)) {
                    throw mongoCommandError(51191, "unknown $merge whenNotMatched action '" + whenNotMatched + "'");
                }

                InMemoryDriver mergeDriver = (InMemoryDriver) morphium.getDriver();
                // as mongod: the valid documents are written, the command fails at the end
                List<MorphiumDriverException> invalid = new ArrayList<>();

                // a missing "on" field is null, but not for an index that leaves such documents out
                boolean sparse = checkMergeIndex(mergeDriver, mergeDb, mergeColl, onFields);
                // the index on _id is binary, and so is the match on it: as on mongod, "a" and "A" are two documents there
                Map<String, Object> matchCollation = Set.of("_id").equals(new HashSet<>(onFields)) ? null : collationMap();

                for (Map<String, Object> doc : data) {
                    Map<String, Object> onQuery = new HashMap<>();

                    if (onFields.contains("_id") && !doc.containsKey("_id")) {
                        doc = new LinkedHashMap<>(doc);
                        doc.put("_id", new MorphiumId());
                    }

                    for (String onField : onFields) {
                        if (hasArrayOnPath(doc, onField)) {
                            throw mongoCommandError(51185, "$merge write error: 'on' field '" + onField + "' is an array");
                        }

                        Object v = getByPath(doc, onField);

                        if (v == null && sparse) {
                            throw mongoCommandError(51132, "$merge write error: 'on' field '" + onField
                                    + "' cannot be missing, null or undefined if supporting index is sparse");
                        }

                        onQuery.put(onField, v);
                    }

                    // read and write of one document under one lock: parallel $merge runs and writers lose nothing (#608)
                    var targetLock = mergeDriver.writeLockOf(mergeDb, mergeColl);
                    targetLock.lock();

                    try {
                        List<Map<String, Object>> matches = mergeDriver.find(mergeDb, mergeColl, onQuery, null, null, matchCollation, 0, 0);

                        if (matches.isEmpty()) {
                            if ("discard".equals(whenNotMatched)) {
                                continue;
                            }

                            if ("fail".equals(whenNotMatched)) {
                                throw mongoCommandError(13113,
                                    "$merge found no matching document in " + mergeDb + "." + mergeColl
                                    + " and whenNotMatched is 'fail'");
                            }

                            mergeStore(mergeDriver, mergeDb, mergeColl, new HashMap<>(doc), invalid);
                            continue;
                        }

                        if (matches.size() > 1) {
                            // MongoDB requires the `on` fields to identify at most one document (enforced
                            // there by a unique index); refuse rather than picking one arbitrarily.
                            throw mongoCommandError(51268,
                                "$merge 'on' fields " + onFields + " matched " + matches.size()
                                + " documents in " + mergeDb + "." + mergeColl + " - they must be unique");
                        }

                        Map<String, Object> existing = matches.get(0);

                        if (matchedPipeline != null) {
                            Map<String, Object> vars = bindMergeLetVariables(letSpec, doc);
                            Map<String, Object> piped = applyMergeWhenMatchedPipeline(matchedPipeline, existing, vars);
                            piped.put("_id", existing.get("_id"));
                            mergeStore(mergeDriver, mergeDb, mergeColl, piped, invalid);
                            continue;
                        }

                        if ("keepExisting".equals(whenMatched)) {
                            continue;
                        }

                        if ("fail".equals(whenMatched)) {
                            throw mongoCommandError(13114,
                                "$merge matched an existing document in " + mergeDb + "." + mergeColl
                                + " and whenMatched is 'fail'");
                        }

                        // Both replace and merge keep the TARGET's _id; store() is a replace-by-_id, so
                        // "merge" has to build the union itself (incoming fields win over existing ones -
                        // the old scaffold had this precedence inverted).
                        // "merge" starts from the existing document (target-only fields survive),
                        // "replace" starts empty (they do not); the incoming fields are layered on top
                        // either way.
                        Map<String, Object> toStore = "merge".equals(whenMatched)
                                                      ? new HashMap<>(existing) : new HashMap<>();
                        toStore.putAll(doc);
                        toStore.put("_id", existing.get("_id"));
                        mergeStore(mergeDriver, mergeDb, mergeColl, toStore, invalid);
                    } finally {
                        targetLock.unlock();
                    }
                }

                if (!invalid.isEmpty()) {
                    throw invalid.get(0);
                }

                ret = new ArrayList<>();
                break;
            }

            case "$replaceRoot":
            case "$replaceWith":
                Object newRoot;

                // $replaceRoot names the expression in newRoot; the spec of $replaceWith IS the expression, so a document there is a literal (#399)
                if (stage.equals("$replaceRoot") && step.get(stage) instanceof Map) {
                    newRoot = ((Map) step.get(stage)).get("newRoot");
                } else {
                    newRoot = step.get(stage);
                }

                if (newRoot instanceof String && !newRoot.toString().startsWith("$")) {
                    throw new IllegalArgumentException("cannot replace root with single value");
                }

                Expr rootExpression = newRoot instanceof String ? Expr.field(newRoot.toString()) : Expr.parse(newRoot);

                for (Map<String, Object> doc : data) {
                    Object root = rootExpression.evaluate(doc);

                    if (!(root instanceof Map)) {
                        throw mongoCommandError(40228, "'newRoot' expression must evaluate to an object");
                    }

                    //noinspection unchecked
                    ret.add((Map<String, Object>) root);
                }

                break;

            case "$facet":
                op = step.get(stage);

                if (op instanceof Map) {
                    Map<String, Object> facetMap = (Map<String, Object>) op;
                    Map<String, Object> facetResult = new HashMap<>();

                    // Execute each facet pipeline on current data
                    for (Map.Entry<String, Object> facetEntry : facetMap.entrySet()) {
                        String facetName = facetEntry.getKey();
                        Object facetPipeline = facetEntry.getValue();

                        // Run the aggregation pipeline for this facet
                        List<Map<String, Object>> facetResults = new ArrayList<>();
                        if (facetPipeline instanceof List) {
                            // Process the pipeline steps directly on the data
                            List<Map<String, Object>> tempData = new ArrayList<>(data);
                            List<Map<String, Object>> facetSteps = (List<Map<String, Object>>) facetPipeline;

                            // Apply each stage in the pipeline to the data
                            for (Map<String, Object> facetStep : facetSteps) {
                                tempData = execStep(facetStep, tempData);
                            }
                            facetResults = tempData;
                        }
                        facetResult.put(facetName, facetResults);
                    }

                    ret = List.of(facetResult);
                }
                break;

            case "$unionWith": {
                // #337: the documents of another collection, or the result of a sub-pipeline on it, are appended to the
                // stream as it is; the stages before this one do not touch them and the stages after it see all of them
                Object spec = step.get(stage);
                String unionColl;
                List<?> unionStages = List.of();

                if (spec instanceof String name) {
                    unionColl = name;
                } else if (spec instanceof Map<?, ?> unionSpec) {
                    // checked by FilterSyntax.checkPipeline: without coll the sub-pipeline starts with $documents
                    unionColl = (String) unionSpec.get("coll");

                    if (unionSpec.get("pipeline") instanceof List<?> pl) {
                        unionStages = pl;
                    }
                } else {
                    throw mongoCommandError(9, "the $unionWith stage specification must be an object or string");
                }

                InMemoryDriver unionDriver = (InMemoryDriver) morphium.getDriver();
                List<Map<String, Object>> unioned;

                try {
                    unioned = unionColl == null ? new ArrayList<>()
                              : new ArrayList<>(unionDriver.find(morphium.getConfig().connectionSettings().getDatabase(), unionColl, new HashMap<>(), null, null, 0, 0));
                } catch (MorphiumDriverException e) {
                    throw new IllegalArgumentException(e.getMessage(), e);
                }

                for (Object unionStage : unionStages) {
                    unioned = execStep((Map<String, Object>) unionStage, unioned);
                }

                ret = new ArrayList<>(data);
                ret.addAll(unioned);
                break;
            }

            // NOTE: $planCacheStats/$redact/$currentOp/$listLocalSessions/$findAndModyfy/
            // $update were previously mis-grouped onto the $bucket case body and silently ran $bucket
            // logic (or returned an empty result) instead of a real implementation. They are not
            // implemented by the in-memory driver, so they now fall through to the default case and
            // surface as a proper "Unrecognized pipeline stage name" command error (code 40324).
            case "$bucket":
                op = step.get(stage);

                if (op instanceof Map) {
                    Map<String, Object> bucketParams = (Map<String, Object>) op;
                    Object groupByObj = bucketParams.get("groupBy");
                    List<Object> boundaries = (List<Object>) bucketParams.get("boundaries");
                    Object defaultBucket = bucketParams.get("default");
                    Map<String, Object> outputSpec = (Map<String, Object>) bucketParams.get("output");
                    checkAccumulators(outputSpec, null);
                    refuseArrayFormAccumulators(outputSpec);

                    // Evaluate boundary values if they are Expr objects
                    List<Object> evaluatedBoundaries = new ArrayList<>();
                    for (Object boundary : boundaries) {
                        if (boundary instanceof Expr) {
                            evaluatedBoundaries.add(((Expr) boundary).evaluate(new HashMap<>()));
                        } else {
                            evaluatedBoundaries.add(boundary);
                        }
                    }

                    // Evaluate default bucket if it's an Expr
                    Object evaluatedDefaultBucket = defaultBucket;
                    if (defaultBucket instanceof Expr) {
                        evaluatedDefaultBucket = ((Expr) defaultBucket).evaluate(new HashMap<>());
                    }

                    Map<Object, List<Map<String, Object>>> buckets = new LinkedHashMap<>();
                    StringCollator bucketColl = QueryHelper.getCollator(collationMap());

                    // Initialize buckets
                    for (int i = 0; i < evaluatedBoundaries.size() - 1; i++) {
                        buckets.put(evaluatedBoundaries.get(i), new ArrayList<>());
                    }
                    if (evaluatedDefaultBucket != null) {
                        buckets.put(evaluatedDefaultBucket, new ArrayList<>());
                    }

                    // Assign documents to buckets
                    for (Map<String, Object> doc : data) {
                        Object groupValue;

                        if (groupByObj instanceof Expr) {
                            groupValue = ((Expr) groupByObj).evaluate(doc);
                        } else if (groupByObj instanceof String || groupByObj instanceof Map) {
                            groupValue = projectComputedValue(groupByObj, doc);
                        } else {
                            groupValue = groupByObj;
                        }

                        // Find the appropriate bucket
                        boolean assigned = false;
                        for (int i = 0; i < evaluatedBoundaries.size() - 1; i++) {
                            Object lowerBound = evaluatedBoundaries.get(i);
                            Object upperBound = evaluatedBoundaries.get(i + 1);

                            if (BsonOrder.compare(groupValue, lowerBound, bucketColl) >= 0 &&
                                    BsonOrder.compare(groupValue, upperBound, bucketColl) < 0) {
                                buckets.get(lowerBound).add(doc);
                                assigned = true;
                                break;
                            }
                        }

                        // Assign to default bucket if no match
                        if (!assigned && evaluatedDefaultBucket != null) {
                            buckets.get(evaluatedDefaultBucket).add(doc);
                        }
                    }

                    // Generate bucket results
                    ret = new ArrayList<>();
                    for (Map.Entry<Object, List<Map<String, Object>>> bucketEntry : buckets.entrySet()) {
                        if (!bucketEntry.getValue().isEmpty()) {
                            Map<String, Object> bucketResult = new HashMap<>();
                            bucketResult.put("_id", bucketEntry.getKey());

                            // Apply output specifications
                            if (outputSpec != null) {
                                for (Map.Entry<String, Object> outputEntry : outputSpec.entrySet()) {
                                    String outputField = outputEntry.getKey();
                                    Object outputExpr = outputEntry.getValue();

                                    Object result = computeGroupValue(outputExpr, bucketEntry.getValue(), bucketColl);
                                    bucketResult.put(outputField, result);
                                }
                            } else {
                                // Default: add count field when no output specification is provided
                                bucketResult.put("count", bucketEntry.getValue().size());
                            }

                            ret.add(bucketResult);
                        }
                    }
                }
                break;

            case "$bucketAuto":
                op = step.get(stage);

                if (op instanceof Map) {
                    Map<String, Object> bucketAutoParams = (Map<String, Object>) op;
                    Object groupByObj = bucketAutoParams.get("groupBy");
                    Integer numBuckets = (Integer) bucketAutoParams.get("buckets");
                    Map<String, Object> outputSpec = (Map<String, Object>) bucketAutoParams.get("output");
                    checkBucketAutoN(outputSpec);
                    checkAccumulators(outputSpec, null);
                    refuseArrayFormAccumulators(outputSpec);

                    if (numBuckets == null) numBuckets = 5; // Default

                    // Extract values for sorting and bucket creation
                    List<BucketValue> entries = new ArrayList<>();

                    for (Map<String, Object> doc : data) {
                        Object value;
                        if (groupByObj instanceof Expr) {
                            value = ((Expr) groupByObj).evaluate(doc);
                        } else if (groupByObj instanceof String || groupByObj instanceof Map) {
                            value = projectComputedValue(groupByObj, doc);
                        } else {
                            value = groupByObj;
                        }

                        if (value != null) {
                            entries.add(new BucketValue(value, doc));
                        }
                    }

                    // Sort values
                    entries.sort((a, b) -> compareValues(a.value, b.value));

                    // Create auto buckets with equal distribution
                    ret = new ArrayList<>();

                    if (!entries.isEmpty()) {
                        int totalDocs = entries.size();
                        int docsPerBucket = totalDocs / numBuckets;
                        int remainder = totalDocs % numBuckets;

                        int currentIndex = 0;
                        Object lastMaxValue = null;

                        for (int bucketNum = 0; bucketNum < numBuckets && currentIndex < totalDocs; bucketNum++) {
                            // Calculate bucket size (distribute remainder evenly across first buckets)
                            int currentBucketSize = docsPerBucket + (bucketNum < remainder ? 1 : 0);
                            int endIndex = Math.min(currentIndex + currentBucketSize, totalDocs);

                            if (bucketNum == numBuckets - 1) {
                                endIndex = totalDocs; // Last bucket gets all remaining documents
                            }

                            List<Map<String, Object>> bucketDocs = new ArrayList<>();
                            Object minValue = (lastMaxValue != null) ? lastMaxValue : entries.get(currentIndex).value;
                            Object maxValue = entries.get(endIndex - 1).value;

                            for (int j = currentIndex; j < endIndex; j++) {
                                bucketDocs.add(entries.get(j).doc);
                            }

                            if (!bucketDocs.isEmpty()) {
                                Map<String, Object> bucketResult = new HashMap<>();
                                Map<String, Object> idRange = new HashMap<>();
                                idRange.put("min", minValue);
                                idRange.put("max", maxValue);
                                bucketResult.put("_id", idRange);

                                // Apply output specifications
                                if (outputSpec != null) {
                                    for (Map.Entry<String, Object> outputEntry : outputSpec.entrySet()) {
                                        String outputField = outputEntry.getKey();
                                        Object outputExpr = outputEntry.getValue();

                                        Object result = computeGroupValue(outputExpr, bucketDocs, QueryHelper.getCollator(collationMap()));
                                        bucketResult.put(outputField, result);
                                    }
                                } else {
                                    // Default: add count field when no output specification is provided
                                    bucketResult.put("count", bucketDocs.size());
                                }

                                ret.add(bucketResult);
                                lastMaxValue = maxValue;
                            }

                            currentIndex = endIndex;
                        }
                    }
                }
                break;

            case "$sortByCount":
                op = step.get(stage);
                // grouped by value as $group does it (1, 1L and 1.0 are one group); the _id is the first value seen
                Map<Object, Integer> counts = new HashMap<>();
                Map<Object, Object> firstValues = new HashMap<>();
                StringCollator countColl = QueryHelper.getCollator(collationMap());

                // Count occurrences
                for (Map<String, Object> doc : data) {
                    Object value;
                    if (op instanceof Expr) {
                        value = ((Expr) op).evaluate(doc);
                    } else if (op instanceof String || op instanceof Map) {
                        value = projectComputedValue(op, doc);
                    } else {
                        value = op;
                    }

                    Object key = QueryHelper.collationKey(value, countColl);
                    firstValues.putIfAbsent(key, value);
                    counts.merge(key, 1, Integer::sum);
                }

                // Sort by count (descending)
                List<Map<String, Object>> sortByCountResult = new ArrayList<>();
                counts.entrySet().stream()
                      .sorted((a, b) -> b.getValue().compareTo(a.getValue()))
                .forEach(entry -> {
                    Map<String, Object> result = new HashMap<>();
                    result.put("_id", firstValues.get(entry.getKey()));
                    result.put("count", entry.getValue());
                    sortByCountResult.add(result);
                });
                ret = sortByCountResult;
                break;

            case "$graphLookup": {
                op = step.get(stage);

                if (op instanceof Map) {
                    Map<String, Object> graphParams = (Map<String, Object>) op;
                    String fromCollection = (String) graphParams.get("from");
                    Object startWithObj = graphParams.get("startWith");
                    String connectFromField = (String) graphParams.get("connectFromField");
                    String connectToField = (String) graphParams.get("connectToField");
                    String asField = (String) graphParams.get("as");
                    Integer maxDepth = graphParams.get("maxDepth") instanceof Number n ? n.intValue() : null;
                    String depthField = (String) graphParams.get("depthField");
                    Map<String, Object> restrictSearchWithMatch = toQueryMap(graphParams.get("restrictSearchWithMatch"));

                    // Get the foreign collection data
                    InMemoryDriver inMemDriver = (InMemoryDriver) morphium.getDriver();
                    Map<String, List<Map<String, Object>>> database = inMemDriver.getDatabase(morphium.getConfig().connectionSettings().getDatabase());
                    List<Map<String, Object>> foreignCollection = database == null ? null : database.get(fromCollection);

                    if (foreignCollection != null) {
                        StringCollator graphColl = QueryHelper.getCollator(collationMap());
                        // under a collation matchesQuery compiles anew on every call: once for the stage
                        CompiledQuery restrict = graphColl == null || restrictSearchWithMatch == null ? null
                                                 : CompiledQuery.compile(restrictSearchWithMatch, collationMap());

                        for (Map<String, Object> doc : data) {
                            List<Map<String, Object>> graphResults = new ArrayList<>();

                            // Get start value
                            Object startValue;
                            if (startWithObj instanceof Expr) {
                                startValue = ((Expr) startWithObj).evaluate(doc);
                            } else if (startWithObj instanceof String startStr && startStr.startsWith("$")) {
                                startValue = projectComputedValue(startStr, doc);
                            } else if (startWithObj instanceof String startStr) {
                                startValue = extractValueByPath(doc, startStr);
                            } else {
                                startValue = startWithObj;
                            }

                            // Breadth-first traversal. mongod matches connectToField against the
                            // current value and recurses via connectFromField; the old code had the
                            // two swapped, ignored depthField/restrictSearchWithMatch and returned
                            // nothing for maxDepth:0 (#395).
                            Set<Object> visited = new HashSet<>();
                            Set<Object> emittedIds = new HashSet<>();
                            Queue<GraphSearch> toVisit = new LinkedList<>();
                            toVisit.add(new GraphSearch(normalizeGraphValue(startValue), 0));

                            while (!toVisit.isEmpty()) {
                                GraphSearch current = toVisit.poll();

                                // without a collation the value itself, with one its key: "a" and "A" are visited once
                                if (!visited.add(graphColl == null ? current.value : QueryHelper.collationKey(current.value, graphColl))) {
                                    continue;
                                }

                                for (Map<String, Object> foreignDoc : foreignCollection) {
                                    if (restrictSearchWithMatch != null
                                            && !(restrict != null ? restrict.matches(foreignDoc)
                                                    : QueryHelper.matchesQuery(restrictSearchWithMatch, foreignDoc, null))) {
                                        continue;
                                    }

                                    Object connectToValue = extractValueByPath(foreignDoc, connectToField);

                                    if (graphValuesEqual(current.value, connectToValue, graphColl)) {
                                        // mongod emits each foreign document once even when several
                                        // values reach it - dedupe by _id
                                        Object id = foreignDoc.get("_id");
                                        Object dedupeKey = id != null ? id : foreignDoc;

                                        if (!emittedIds.add(dedupeKey)) {
                                            continue;
                                        }

                                        Map<String, Object> match = new HashMap<>(foreignDoc);

                                        if (depthField != null) {
                                            // mongod stores the depth as a 64-bit number
                                            match.put(depthField, (long) current.depth);
                                        }

                                        graphResults.add(match);

                                        if (maxDepth == null || current.depth < maxDepth) {
                                            for (Object connectFromElement : asValueList(extractValueByPath(foreignDoc, connectFromField))) {
                                                Object connectFromValue = normalizeGraphValue(connectFromElement);

                                                if (connectFromValue != null && !visited.contains(graphColl == null ? connectFromValue
                                                        : QueryHelper.collationKey(connectFromValue, graphColl))) {
                                                    toVisit.add(new GraphSearch(connectFromValue, current.depth + 1));
                                                }
                                            }
                                        }
                                    }
                                }
                            }

                            // copy the input document instead of mutating it in place (#395)
                            Map<String, Object> resultDoc = new HashMap<>(doc);
                            resultDoc.put(asField, graphResults);
                            ret.add(resultDoc);
                        }
                    } else {
                        ret = new ArrayList<>(data);
                    }
                }
                break;
            }

            case "$geoNear":
                // the first stage is answered by the driver before the pipeline runs
                throw mongoCommandError(40602, "$geoNear is only valid as the first stage in a pipeline");

            case "$documents":
                ret = stageDocuments(step.get(stage));
                break;

            case "$densify":
                ret = stageDensify(asSpecMap(stage, step.get(stage)), data);
                break;

            case "$fill":
                ret = stageFill(asSpecMap(stage, step.get(stage)), data);
                break;

            case "$setWindowFields":
                ret = stageSetWindowFields(asSpecMap(stage, step.get(stage)), data);
                break;

            case "$out":
                requireNoTransaction("$out");
                ret = stageOut(step.get(stage), data);
                break;

            case "$collStats":
                ret = stageCollStats(asSpecMap(stage, step.get(stage)));
                break;

            case "$listSessions":
                // The in-memory driver keeps no server-side session catalogue, so an empty result
                // set is the honest answer (a real mongod without sessions reports the same).
                ret = new ArrayList<>();
                break;

            case "$currentOp":
                // db-level stage (mongosh's db.currentOp()). The in-memory driver executes
                // commands synchronously on the caller's thread, so there is never a concurrent
                // op to report - empty is the honest answer. PoppyDB answers this stage
                // server-side from its live op registry before it ever reaches this aggregator.
                ret = new ArrayList<>();
                break;

            // $indexStats previously shared $geoNear's body and silently ran geoNear logic (#243).
            // It is not implemented by the in-memory driver, so it is grouped with the other
            // unimplemented stages here and surfaces as a proper command error instead.
            case "$indexStats":
            default:
                // Previously this only logged and fell through, returning whatever partial `ret`
                // had been built up (typically empty) as if the stage had produced no documents.
                // A real mongod rejects an unrecognized/unimplemented pipeline stage outright
                // (Unrecognized pipeline stage name, code 40324) - surface the same shape of
                // error here instead of silently completing with an empty/wrong result.
                throw mongoCommandError(40324, "Unrecognized pipeline stage name: '" + stage + "'");
        }

        return ret;
    }

    @Override
    public List<Map<String, Object>> aggregateMap() {
        return doAggregation();
    }

    private List<Map<String, Object>> doAggregation() {
        return doAggregation(getPipeline());
    }

    private List<Map<String, Object>> doAggregation(List<Map<String, Object>> stages) {
        boolean enabled = true;
        long timeoutMs = JsCommandScope.DEFAULT_TIMEOUT_MS;
        if (getMorphium() != null && getMorphium().getDriver() instanceof InMemoryDriver drv) {
            enabled = drv.isServerSideJavascriptEnabled();
            timeoutMs = drv.getJavascriptTimeoutMs();
        }
        try (JsCommandScope __jsScope = JsCommandScope.open(0, enabled, timeoutMs)) {
            return doAggregationInternal(stages);
        }
    }

    private List<Map<String, Object>> doAggregationInternal(List<Map<String, Object>> stages) {
        if (getMorphium() == null) {
            throw new IllegalStateException("Morphium not set");
        }

        // the whole pipeline before the first stage runs, so that a refused one has no effect
        PathLimit.checkExpression(stages, PathLimit.OTHER);

        Query<?> q;
        // Special handling for Map-based aggregations: there is no @Entity, so creating a typed Query would fail.
        // Use a map query and bind it to the explicit collection name instead.
        if (Map.class.equals(getSearchType()) || getMorphium().getARHelper().getAnnotationFromHierarchy(getSearchType(), Entity.class) == null) {
            q = getMorphium().createMapQuery(getCollectionName());
        } else {
            q = getMorphium().createQueryFor(getSearchType());
            if (getCollectionName() != null) {
                q.setCollectionName(getCollectionName());
            }
        }

        if (getMorphium().getDriver() instanceof InMemoryDriver drv && drv.isNamespaceChecksEnabled()) {
            NamespaceRules.Refusal refusal = NamespaceRules.checkAggregation(q.getDB(), q.getCollectionName(),
                    stages, drv.namespaceLookup());
            if (refusal != null) {
                throw drv.namespaceException(refusal);
            }
        }

        // also without namespace checks, and before the first stage writes anything (#660)
        if (getMorphium().getDriver() instanceof InMemoryDriver drv) {
            NamespaceRules.Refusal placement = NamespaceRules.checkStagePlacement(stages);
            if (placement != null) {
                throw drv.namespaceException(placement);
            }
        }

        List<Map<String, Object>> pipeline = stages;
        QueryHelper.rejectWhereInContext(pipeline);
        // every filter of the pipeline, before the first stage runs
        FilterSyntax.checkPipeline(pipeline);
        List<Map<String, Object>> result;
        int firstStage = 0;

        if (getMorphium().getDriver() instanceof InMemoryDriver drv) {
            // #375: a leading $match is the one stage that still sees the stored documents, so
            // it is answered by the driver's own candidate selection (index-planned, same path
            // as find/count) instead of materializing the whole collection and filtering the
            // copies. The stage is consumed here - the driver applies the very same matcher the
            // $match stage would - and the pipeline continues with the next one.
            if (!pipelineInEncodedForm && drv.storesEncodedForm()) {
                // #336: before the leading $match is handed to the driver, whose find methods take the encoded form
                pipeline = encodedFormOf(pipeline, drv);
            }

            int first = 0;

            while (first < pipeline.size() && Map.of().equals(pipeline.get(first).get("$match"))) {
                first++;
            }

            if (first < pipeline.size() && pipeline.get(first).get("$geoNear") instanceof Map<?, ?> params) {
                try {
                    @SuppressWarnings("unchecked")
                    InMemoryDriver.AggregationInput input = drv.geoNear(q.getDB(), q.getCollectionName(),
                            (Map<String, Object>) params, collationMap());
                    result = input.documents();
                    lastInputStage = input.stage();
                    lastInputDocsExamined = input.docsExamined();
                    firstStage = first + 1;
                } catch (MorphiumDriverException e) {
                    throw new IllegalArgumentException(e.getMessage(), e);
                }
            } else {
                Map<String, Object> leadingMatch = null;

                if (!pipeline.isEmpty() && pipeline.get(0).size() == 1
                        && pipeline.get(0).get("$match") instanceof Map<?, ?> m) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> match = (Map<String, Object>) m;
                    leadingMatch = match;
                    firstStage = 1;
                }

                // what the $group raises is its own error, as in the copying path: not one of the selection of the input, so it is thrown after the try
                Throwable[] stageFailure = new Throwable[1];

                try {
                    InMemoryDriver.AggregationInput input;

                    if (!countsOnly(pipeline, firstStage) && readsOnlyAsFirstStage(pipeline, firstStage)) {
                        // #355: $group reads the stored documents and returns new ones: no copy of the collection, only of the groups
                        Map<String, Object> groupStage = pipeline.get(firstStage);
                        input = drv.aggregateOverStoredDocuments(q.getDB(), q.getCollectionName(), leadingMatch, collationMap(), docs -> {
                            try {
                                return execStep(groupStage, docs);
                            } catch (Throwable t) {
                                stageFailure[0] = t;
                                return new ArrayList<>();
                            }
                        });
                        firstStage++;
                    } else {
                        input = drv.findAggregationInput(q.getDB(), q.getCollectionName(), leadingMatch, collationMap(), countsOnly(pipeline, firstStage));
                    }

                    result = input.documents();
                    lastInputStage = input.stage();
                    lastInputDocsExamined = input.docsExamined();
                } catch (MorphiumDriverException e) {
                    throw new IllegalArgumentException(e.getMessage(), e);
                }

                if (stageFailure[0] != null) {
                    InMemAggregator.<RuntimeException>rethrow(stageFailure[0]);
                }
            }
        } else {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> all = (List<Map<String, Object>>) (List<?>) q.asMapList();
            result = all;
            lastInputStage = "COLLSCAN";
            lastInputDocsExamined = all.size();
        }

        for (int i = firstStage; i < pipeline.size(); i++) {
            //evaluate each step
            result = execStep(pipeline.get(i), result);
        }

        return result;
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void rethrow(Throwable t) throws T {
        throw (T) t;
    }

    /**
     * #355: true if the stage at {@code index} is a {@code $group}: it never changes the documents it is given (its loop only reads them, see {@code execStep}), so
     * it can run over the stored documents instead of copies of them.
     */
    static boolean readsOnlyAsFirstStage(List<Map<String, Object>> pipeline, int index) {
        return index < pipeline.size() && pipeline.get(index).size() == 1 && pipeline.get(index).get("$group") instanceof Map<?, ?>;
    }

    /**
     * #355: true if the stage at {@code index} only counts its input, so that the input needs no content: {@code $count}, and a {@code $group} by a constant that
     * only adds up numbers ({@code {_id: 1, n: {$sum: 1}}}, the {@code countDocuments} of the mongo shell). Such a stage is given one empty stand-in for each document.
     */
    static boolean countsOnly(List<Map<String, Object>> pipeline, int index) {
        if (index >= pipeline.size() || pipeline.get(index).size() != 1) {
            return false;
        }

        Object stage = pipeline.get(index).values().iterator().next();

        switch (pipeline.get(index).keySet().iterator().next()) {
            case "$count":
                return stage instanceof String;

            case "$group":
                if (!(stage instanceof Map<?, ?> group) || group.size() < 2) {
                    return false;
                }

                Object id = group.get("_id");

                // a constant: a number, a boolean or null, and no field path, no operator, no document
                if (!(id == null || id instanceof Number || id instanceof Boolean) || !group.containsKey("_id")) {
                    return false;
                }

                for (Map.Entry<?, ?> field : group.entrySet()) {
                    if ("_id".equals(field.getKey())) {
                        continue;
                    }

                    if (!(field.getValue() instanceof Map<?, ?> accumulator) || accumulator.size() != 1
                            || !(accumulator.get("$sum") instanceof Number)) {
                        return false;
                    }
                }

                return true;

            default:
                return false;
        }
    }

    /**
     * How the input of the most recent {@link #aggregateMap()} was selected: {@code IXSCAN} when a
     * leading {@code $match} was served from an index, {@code COLLSCAN} otherwise (#375). Feeds the
     * driver's slow-aggregation log, which must describe the plan that ran.
     */
    public String getLastInputStage() {
        return lastInputStage;
    }

    /** Number of stored documents the most recent {@link #aggregateMap()} examined to build its input. */
    public long getLastInputDocsExamined() {
        return lastInputDocsExamined;
    }

    private Object normalizeGraphValue(Object value) {
        if (value instanceof Number num) {
            return num.doubleValue();
        }

        return value;
    }

    private boolean graphValuesEqual(Object a, Object b, StringCollator coll) {
        // an array on either side matches if any element matches (array-valued connect fields)
        if (a instanceof List) {
            for (Object x : (List<?>) a) {
                if (graphValuesEqual(x, b, coll)) {
                    return true;
                }
            }

            return false;
        }

        if (b instanceof List) {
            for (Object y : (List<?>) b) {
                if (graphValuesEqual(a, y, coll)) {
                    return true;
                }
            }

            return false;
        }

        if (a == null || b == null) {
            return Objects.equals(a, b);
        }

        if (a instanceof Number && b instanceof Number) {
            return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue()) == 0;
        }

        if (coll != null && a instanceof String x && b instanceof String y) {
            return coll.equal(x, y);
        }

        return Objects.equals(a, b);
    }

    private static List<Object> asValueList(Object value) {
        if (value instanceof List) {
            return (List<Object>) value;
        }

        return value == null ? Collections.emptyList() : Collections.singletonList(value);
    }

    @Override
    public Map<String, Object> explain() throws MorphiumDriverException {
        return explain(null);
    }

    @Override
    public Map<String, Object> explain(ExplainVerbosity verbosity) throws MorphiumDriverException {
        return Doc.of("err", "not supported with inMemDriver", "ok", 0.0);
    }

    /**
     * The comparison of the {@code $group} accumulators {@code $min} and {@code $max}: the BSON comparison order
     * of mongod ({@link BsonOrder}), also for two values of different types (MOR-151) and for a {@code byte[]}
     * (MOR-137).
     */
    private static int compareAccumulated(Object current, Object candidate, StringCollator coll) {
        return BsonOrder.compare(current, candidate, coll);
    }


    /** compares values for bucket assignment ($bucket, $bucketAuto): the BSON comparison order of mongod, see {@link BsonOrder} (MOR-151) */
    private int compareValues(Object value1, Object value2) {
        return BsonOrder.compare(value1, value2);
    }

    private static final class BucketValue {
        final Object value;
        final Map<String, Object> doc;

        BucketValue(Object value, Map<String, Object> doc) {
            this.value = value;
            this.doc = doc;
        }
    }

    /**
     * Helper method to extract group key from group specification
     */
    @SuppressWarnings("unchecked")
    private Object extractGroupKey(Object groupIdSpec, Map<String, Object> doc) {
        if (groupIdSpec == null) {
            return null;
        }

        if (groupIdSpec instanceof String) {
            String fieldName = groupIdSpec.toString();
            if (fieldName.startsWith("$")) {
                fieldName = fieldName.substring(1);
            }
            return doc.get(fieldName);
        }

        if (groupIdSpec instanceof Expr) {
            return ((Expr) groupIdSpec).evaluate(doc);
        }

        if (groupIdSpec instanceof Map) {
            Map<String, Object> result = new HashMap<>();
            Map<String, Object> groupMap = (Map<String, Object>) groupIdSpec;

            for (Map.Entry<String, Object> entry : groupMap.entrySet()) {
                Object value = extractGroupKey(entry.getValue(), doc);
                result.put(entry.getKey(), value);
            }
            return result;
        }

        return groupIdSpec;
    }

    /**
     * Evaluates a non-flag $project value (field reference "$x", an {@link Expr}, or a raw
     * expression map) against a source document, for strict inclusion mode (#240).
     */
    private Object projectComputedValue(Object value, Map<String, Object> o) {
        Object ret = computedValueOrMissing(value, o);
        return ret == ExprPaths.MISSING ? null : ret;
    }

    /** as {@link #projectComputedValue}, but {@link ExprPaths#MISSING} where there is no value (#697) */
    private Object computedValueOrMissing(Object value, Map<String, Object> o) {
        if (value instanceof String s && s.startsWith("$")) {
            if (s.startsWith("$$")) {
                // a variable, not a field: unbound loop variables are refused
                return Expr.field(s).evaluateOrMissing(o);
            }

            return ExprPaths.get(o, s.substring(1));
        }
        if (value instanceof Expr) {
            return ((Expr) value).evaluateOrMissing(o);
        }
        if (value instanceof Map) {
            return Expr.parse(value).evaluateOrMissing(o);
        }
        if (value instanceof List) {
            // MOR-155: the elements of a list are expressions too ([1, "$f"])
            List<Object> ret = new ArrayList<>();

            for (Object element : (List<?>) value) {
                ret.add(projectComputedValue(element, o));
            }

            return ret;
        }
        return value;
    }

    /**
     * Resolves a {@code $group} accumulator operand for one document. An accumulator operand is a
     * full aggregation expression - a literal, a {@code "$field"} reference, a raw operator Map as
     * it arrives over the wire ({@code {$cond: [...]}}) or an {@link Expr} built via the Java API -
     * and mongod evaluates it per document. The accumulators used to special-case only the literal
     * and {@code "$field"} shapes and dropped everything else on the floor, so
     * {@code {$sum: {$cond: ...}}} silently produced 0 next to a correct {@code {$sum: 1}} (#376).
     * Same resolution {@code $project} uses for its computed fields.
     */
    private Object accumulatorOperand(Object spec, Map<String, Object> o) {
        return projectComputedValue(spec, o);
    }

    // ---- pipeline-style update (#399) ------------------------------------------------------

    private static final Object UPDATE_REMOVE = new Object();

    /**
     * The document the stages of a pipeline-style update make of {@code doc}; the driver has checked the stages. The variables are bound as "$name"
     * only, so that none of them hides a field of the document.
     */
    Map<String, Object> applyUpdatePipeline(List<Map<String, Object>> pipeline, Map<String, Object> doc, Map<String, Object> variables) {
        Map<String, Object> bound = new LinkedHashMap<>();
        bound.put("$REMOVE", UPDATE_REMOVE);
        bound.put("$NOW", new Date());

        if (variables != null) {
            variables.forEach((name, value) -> bound.put("$" + name, value));
        }

        Map<String, Object> current = doc;

        for (Map<String, Object> stage : pipeline) {
            String name = stage.keySet().iterator().next();
            Object body = stage.get(name);
            BiFunction<Object, Map<String, Object>, Object> evaluator = (value, document) -> updateExpression(value, document, bound);

            switch (name) {
                case "$unset":
                    current = ProjectionSpec.unset(body, f -> f).apply(current, evaluator, false);
                    break;

                case "$replaceRoot":
                case "$replaceWith": {
                    Object result = updateExpression(name.equals("$replaceRoot") ? ((Map<?, ?>) body).get("newRoot") : body, current, bound);

                    if (!(result instanceof Map)) {
                        throw mongoCommandError(40228, "'newRoot' expression must evaluate to an object");
                    }

                    //noinspection unchecked
                    current = new LinkedHashMap<>((Map<String, Object>) result);
                    break;
                }

                default: {
                    boolean addFields = !name.equals("$project");
                    @SuppressWarnings("unchecked")
                    Map<String, Object> spec = (Map<String, Object>) body;
                    current = (addFields ? ProjectionSpec.addFields(spec) : ProjectionSpec.project(spec)).apply(current, evaluator, addFields);
                }
            }
        }

        return current;
    }

    private Object updateExpression(Object value, Map<String, Object> document, Map<String, Object> variables) {
        Object ret = value;

        if (value instanceof String s && s.startsWith("$") && !s.startsWith("$$")) {
            ret = ExprPaths.get(document, s.substring(1));
        } else if (value instanceof List<?> list) {
            List<Object> elements = new ArrayList<>(list.size());

            for (Object element : list) {
                Object e = updateExpression(element, document, variables);
                elements.add(e == ExprPaths.MISSING ? null : e);
            }

            return elements;
        } else if (value instanceof String || value instanceof Map || value instanceof Expr) {
            boolean expression = !(value instanceof String s) || s.startsWith("$$");

            if (expression) {
                Map<String, Object> context = new LinkedHashMap<>(document);
                context.putAll(variables);
                ret = Expr.parse(value).evaluateOrMissing(context);
            }
        }

        return ret == UPDATE_REMOVE ? ExprPaths.MISSING : ret;
    }

    // ---- $merge whenMatched pipeline (#241) ----------------------------------------------
    //
    // mongod only allows these stages inside a whenMatched update pipeline. They are executed
    // by a small dedicated executor below instead of reusing the execStep() implementations:
    // those evaluate expressions against the bare document, and the pipeline variables ($$new
    // resp. the `let` bindings) could only be smuggled in by writing them into the document
    // itself - which would leak them into the stored result.
    private static final Set<String> MERGE_PIPELINE_STAGES =
        Set.of("$addFields", "$set", "$project", "$unset", "$replaceRoot", "$replaceWith");

    // system variables that are always defined during expression evaluation
    private static final Set<String> MERGE_BUILTIN_VARIABLES = Set.of("ROOT", "CURRENT", "REMOVE", "NOW");

    // sentinel bound to $$REMOVE: a field whose expression evaluates to it is dropped
    private static final Object MERGE_REMOVE_SENTINEL = new Object();

    /** Validates a whenMatched pipeline: stage whitelist plus every $$variable being defined. */
    private List<Map<String, Object>> parseMergeWhenMatchedPipeline(List<?> rawPipeline, Object letSpec) {
        if (letSpec != null && !(letSpec instanceof Map)) {
            throw mongoCommandError(51198, "$merge: let must be a document");
        }

        List<Map<String, Object>> pipeline = new ArrayList<>();

        for (Object stageObj : rawPipeline) {
            Object stageVal = stageObj instanceof Expr ? ((Expr) stageObj).toQueryObject() : stageObj;

            if (!(stageVal instanceof Map) || ((Map<?, ?>) stageVal).size() != 1) {
                throw mongoCommandError(72,
                    "$merge whenMatched pipeline: each stage must be a document with exactly one stage name");
            }

            @SuppressWarnings("unchecked")
            Map<String, Object> stageMap = (Map<String, Object>) stageVal;
            String stageName = stageMap.keySet().iterator().next();

            if (!MERGE_PIPELINE_STAGES.contains(stageName)) {
                throw mongoCommandError(72, "$merge whenMatched pipeline: unsupported stage '" + stageName + "'");
            }

            pipeline.add(stageMap);
        }

        // With a custom `let`, the default {new: "$$ROOT"} is REPLACED, not extended - $$new is
        // then only defined if `let` defines it itself (mongod behaviour). Fail up front instead
        // of silently evaluating undefined variables to null.
        Set<String> defined = new HashSet<>(MERGE_BUILTIN_VARIABLES);

        if (letSpec == null) {
            defined.add("new");
        } else {
            for (Object k : ((Map<?, ?>) letSpec).keySet()) {
                defined.add(String.valueOf(k));
            }
        }

        Set<String> referenced = new HashSet<>();
        collectVariableReferences(pipeline, referenced);
        for (String var : referenced) {
            if (!defined.contains(var)) {
                // 17276 is mongod's "Use of undefined variable" code
                throw mongoCommandError(17276, "$merge whenMatched pipeline: use of undefined variable: " + var);
            }
        }

        return pipeline;
    }

    /** Collects the names of all "$$var" references in an expression tree (best effort - a
     * string literal that merely looks like a variable reference is indistinguishable here). */
    private void collectVariableReferences(Object node, Set<String> out) {
        if (node instanceof Expr) {
            node = ((Expr) node).toQueryObject();
        }

        if (node instanceof String s) {
            if (s.startsWith("$$")) {
                String name = s.substring(2);
                int dot = name.indexOf('.');
                out.add(dot > 0 ? name.substring(0, dot) : name);
            }
        } else if (node instanceof Map) {
            for (Object v : ((Map<?, ?>) node).values()) {
                collectVariableReferences(v, out);
            }
        } else if (node instanceof List) {
            for (Object v : (List<?>) node) {
                collectVariableReferences(v, out);
            }
        }
    }

    /** Evaluates the `let` expressions against the INCOMING document (default: {new: "$$ROOT"})
     * and returns the variable bindings in both spellings ("x" and "$x", see Expr.map). */
    @SuppressWarnings("unchecked")
    private Map<String, Object> bindMergeLetVariables(Object letSpec, Map<String, Object> incoming) {
        Map<String, Object> vars = new HashMap<>();

        if (letSpec == null) {
            vars.put("new", incoming);
            vars.put("$new", incoming);
            return vars;
        }

        // "$$ROOT" inside a let expression refers to the incoming document
        Map<String, Object> letContext = new HashMap<>(incoming);
        letContext.put("ROOT", incoming);
        letContext.put("$ROOT", incoming);
        letContext.put("CURRENT", incoming);
        letContext.put("$CURRENT", incoming);

        for (Map.Entry<String, Object> e : ((Map<String, Object>) letSpec).entrySet()) {
            Object value = e.getValue();
            Object bound;

            if (value instanceof Expr) {
                bound = ((Expr) value).evaluate(letContext);
            } else if (value instanceof String s && s.startsWith("$")) {
                // handles both "$field.path" and "$$ROOT" style references
                bound = Expr.field(s).evaluate(letContext);
            } else if (value instanceof Map) {
                bound = Expr.parse(value).evaluate(letContext);
            } else {
                bound = value;
            }

            vars.put(e.getKey(), bound);
            vars.put("$" + e.getKey(), bound);
        }

        return vars;
    }

    /** Runs a validated whenMatched pipeline on the existing target document. */
    private Map<String, Object> applyMergeWhenMatchedPipeline(List<Map<String, Object>> pipeline,
        Map<String, Object> existing, Map<String, Object> vars) {
        Map<String, Object> current = new HashMap<>(existing);

        for (Map<String, Object> stageMap : pipeline) {
            String stageName = stageMap.keySet().iterator().next();
            Object body = stageMap.get(stageName);

            switch (stageName) {
                case "$set":
                case "$addFields":
                case "$project": {
                    if (body instanceof Expr) {
                        body = ((Expr) body).toQueryObject();
                    }

                    if (!(body instanceof Map)) {
                        throw mongoCommandError(40272, "the " + stageName + " stage specification must be an object");
                    }

                    boolean addFields = !stageName.equals("$project");
                    //noinspection unchecked
                    Map<String, Object> spec = (Map<String, Object>) body;
                    ProjectionSpec projection = addFields ? ProjectionSpec.addFields(spec) : ProjectionSpec.project(spec);
                    current = projection.apply(current, (value, document) -> evaluateMergeExpression(value, document, vars), addFields);
                    break;
                }

                case "$unset":
                    current = ProjectionSpec.unset(body, f -> f).apply(current, this::computedValueOrMissing, false);
                    break;

                case "$replaceRoot":
                case "$replaceWith": {
                    Object rootExpr = body;

                    if ("$replaceRoot".equals(stageName)) {
                        if (body instanceof Expr) {
                            body = ((Expr) body).toQueryObject();
                        }

                        if (!(body instanceof Map) || !((Map<?, ?>) body).containsKey("newRoot")) {
                            throw mongoCommandError(40414, "$replaceRoot requires a 'newRoot' expression");
                        }

                        rootExpr = ((Map<?, ?>) body).get("newRoot");
                    }

                    Object result = evaluateMergeExpression(rootExpr, current, vars);

                    if (!(result instanceof Map)) {
                        throw mongoCommandError(40228, "'newRoot' expression must evaluate to an object");
                    }

                    //noinspection unchecked
                    current = new HashMap<>((Map<String, Object>) result);
                    break;
                }

                default:
                    // unreachable - the pipeline was validated up front
                    throw mongoCommandError(72, "$merge whenMatched pipeline: unsupported stage '" + stageName + "'");
            }
        }

        return current;
    }

    /** Evaluates one expression against the current intermediate document with the pipeline
     * variables bound in both spellings (see Expr.map: "$$x" resolves via the context key "$x"). */
    private Object evaluateMergeExpression(Object value, Map<String, Object> current, Map<String, Object> vars) {
        Map<String, Object> ctx = new HashMap<>(current);
        ctx.put("ROOT", current);
        ctx.put("$ROOT", current);
        ctx.put("CURRENT", current);
        ctx.put("$CURRENT", current);
        ctx.put("REMOVE", MERGE_REMOVE_SENTINEL);
        ctx.put("$REMOVE", MERGE_REMOVE_SENTINEL);
        ctx.put("NOW", new Date());
        ctx.put("$NOW", ctx.get("NOW"));
        ctx.putAll(vars);

        Object ret = value;

        if (value instanceof Expr) {
            ret = ((Expr) value).evaluateOrMissing(ctx);
        } else if (value instanceof String s && s.startsWith("$")) {
            // handles field paths ("$a.b") and variable references ("$$new.a") alike
            ret = Expr.field(s).evaluateOrMissing(ctx);
        } else if (value instanceof Map) {
            ret = Expr.parse(value).evaluateOrMissing(ctx);
        }

        return ret == MERGE_REMOVE_SENTINEL ? ExprPaths.MISSING : ret;
    }

    /** whether the value at the path, or one on the way to it, is an array */
    private static boolean hasArrayOnPath(Map<String, Object> doc, String path) {
        Object current = doc;

        for (String part : path.split("\\.")) {
            if (!(current instanceof Map<?, ?> m)) {
                break;
            }

            current = m.get(part);

            if (current instanceof List) {
                return true;
            }
        }

        return false;
    }

    /** the value at a path that goes through documents only, as $unwind reads it: through an array there is none */
    private static Object valueInDocuments(Map<String, Object> doc, String path) {
        Object current = doc;

        for (String part : path.split("\\.")) {
            if (!(current instanceof Map<?, ?> m)) {
                return null;
            }

            current = m.get(part);
        }

        return current;
    }

    /**
     * $merge needs a unique index on exactly its "on" fields: no hashed or partial one, and one with the collation of the pipeline.
     * The index on _id is always there, and binary: under a collation it serves only a target that does not exist yet, as on mongod.
     *
     * @return whether every index that serves is sparse
     */
    @SuppressWarnings("unchecked")
    private boolean checkMergeIndex(InMemoryDriver driver, String db, String collection, Collection<String> fields) {
        Set<String> on = new HashSet<>(fields);

        Object collation = Collations.effectiveSpec(collationMap());

        if (on.equals(Set.of("_id"))) {
            if (!Collations.effectiveSpec(null).equals(collation) && driver.exists(db, collection)) {
                throw mongoCommandError(51183, "Cannot find index to verify that join fields will be unique");
            }

            return false;
        }

        boolean found = false;
        boolean sparse = true;

        for (Map<String, Object> index : driver.indexesForRead(db, collection)) {
            Set<String> keys = new HashSet<>(index.keySet());
            keys.remove("$options");

            if (keys.equals(on) && keys.stream().allMatch(k -> index.get(k) instanceof Number)
                    && index.get("$options") instanceof Map<?, ?> options && MongoNumbers.isTrue(options.get("unique"))
                    && options.get("partialFilterExpression") == null
                    && Collations.effectiveSpec((Map<String, Object>) options.get("collation")).equals(collation)) {
                found = true;
                sparse &= MongoNumbers.isTrue(options.get("sparse"));
            }
        }

        if (!found) {
            throw mongoCommandError(51183, "Cannot find index to verify that join fields will be unique");
        }

        return sparse;
    }

    /**
     * $setUnion and $concatArrays as accumulators (MongoDB 8.1) of $group, $bucket, $bucketAuto and $setWindowFields: they take the
     * arrays of all documents. A missing field is skipped, null and every other value that is no array are refused.
     */
    private final class ArrayAccumulator {
        private final List<Object> elements = new ArrayList<>();
        private final Set<Object> seen;

        private final StringCollator coll;

        private ArrayAccumulator(boolean distinct, StringCollator coll) {
            seen = distinct ? new HashSet<>() : null;
            this.coll = coll;
        }

        private void add(String op, Object operand, Map<String, Object> doc) {
            Object value = computedValueOrMissing(operand, doc);

            if (value == ExprPaths.MISSING) {
                return;
            }

            if (!(value instanceof List)) {
                throw mongoCommandError(14, op + " requires array inputs, but got " + (value == null ? "null" : value.getClass().getSimpleName()));
            }

            for (Object element : (List<?>) value) {
                if (seen == null || seen.add(QueryHelper.collationKey(element, coll))) {
                    elements.add(element);
                }
            }
        }

        private List<Object> result() {
            return elements;
        }
    }

    /** the accumulators of MongoDB; which of them this driver computes is up to the stages */
    private static final Set<String> ACCUMULATORS = Set.of("$accumulator", "$addToSet", "$avg", "$bottom", "$bottomN", "$concatArrays",
            "$count", "$first", "$firstN", "$last", "$lastN", "$max", "$maxN", "$median", "$mergeObjects", "$min", "$minN",
            "$percentile", "$push", "$setUnion", "$stdDevPop", "$stdDevSamp", "$sum", "$top", "$topN");

    /**
     * What mongod refuses in the fields of $group and in the output of $bucket and $bucketAuto, whether there are documents or not
     * (#697): each field is a document with exactly one accumulator.
     */
    private void checkAccumulators(Map<String, Object> spec, String idField) {
        if (spec == null) {
            return;
        }

        for (Map.Entry<String, Object> field : spec.entrySet()) {
            String name = field.getKey();

            if (name.equals(idField)) {
                continue;
            }

            if (name.indexOf('.') >= 0) {
                throw mongoCommandError(40235, "The field name '" + name + "' cannot contain '.'");
            }

            if (name.startsWith("$")) {
                throw mongoCommandError(40236, "The field name '" + name + "' cannot be an operator name");
            }

            Object value = field.getValue() instanceof Expr e ? e.toQueryObject() : field.getValue();

            if (!(value instanceof Map<?, ?> m) || m.isEmpty() || !String.valueOf(m.keySet().iterator().next()).startsWith("$")) {
                throw mongoCommandError(40234, "The field '" + name + "' must be an accumulator object");
            }

            if (m.size() > 1) {
                throw mongoCommandError(40238, "The field '" + name + "' must specify one accumulator");
            }

            String op = String.valueOf(m.keySet().iterator().next());

            if (!ACCUMULATORS.contains(op)) {
                throw mongoCommandError(15952, "unknown group operator '" + op + "'");
            }

            if (COLLECTING_ACCUMULATORS.contains(op)) {
                checkCollectingAccumulator(op, m.get(op));
            }

            if (op.equals("$count")) {
                Object operand = m.get(op);

                if (operand instanceof List) {
                    throw mongoCommandError(40237, "The $count accumulator is a unary operator");
                }

                if (!(operand instanceof Map<?, ?> empty) || !empty.isEmpty()) {
                    throw mongoCommandError(14, "$count takes no arguments, i.e. $count:{}");
                }
            }
        }
    }

    private static final Set<String> COLLECTING_ACCUMULATORS = Set.of("$firstN", "$lastN", "$minN", "$maxN", "$top", "$bottom", "$topN",
            "$bottomN", "$median", "$percentile");

    private void addToMerge(Map<String, Object> merged, Object item) {
        if (item instanceof Map<?, ?> m) {
            m.forEach((k, v) -> merged.put(String.valueOf(k), v));
        } else if (item != null && item != ExprPaths.MISSING) {
            throw mongoCommandError(5911200, "$mergeObjects only supports objects");
        }
    }

    /** what mongod refuses in the argument of an accumulator that looks at several documents, before it reads one (#698) */
    private void checkCollectingAccumulator(String op, Object operand) {
        boolean statistics = op.equals("$median") || op.equals("$percentile");
        boolean sorting = op.startsWith("$top") || op.startsWith("$bottom");

        if (operand instanceof List) {
            throw mongoCommandError(40237, "The " + op + " accumulator is a unary operator");
        }

        if (!(operand instanceof Map<?, ?> args)) {
            throw mongoCommandError(5787801, "the specification of " + op + " must be an object");
        }

        List<String> names = new ArrayList<>();

        if (statistics) {
            names.add("input");
            names.add("method");

            if (op.equals("$percentile")) {
                names.add("p");
            }
        } else {
            if (!sorting || op.endsWith("N")) {
                names.add("n");
            }

            if (sorting) {
                names.add("sortBy");
                names.add("output");
            } else {
                names.add("input");
            }
        }

        for (Object key : args.keySet()) {
            if (!names.contains(String.valueOf(key))) {
                int code = statistics ? 40415 : sorting ? 5788002 : 5787901;
                throw mongoCommandError(code, "unknown argument of " + op + ": " + key);
            }
        }

        for (String name : names) {
            if (args.containsKey(name)) {
                continue;
            }

            int code = statistics ? 40414 : switch (name) {
                case "n" -> sorting ? 5788003 : 5787906;
                case "input" -> 5787907;
                case "output" -> 5788004;
                default -> 5788005;
            };
            throw mongoCommandError(code, "missing value for '" + name + "' in " + op);
        }

        if (statistics && !"approximate".equals(constantValue(args.get("method")))) {
            throw mongoCommandError(2, "Currently only 'approximate' can be used as a percentile 'method'.");
        }

        if (op.equals("$percentile")) {
            Object p = args.get("p");

            if (p instanceof List<?> l && (l.isEmpty()
                    || l.stream().anyMatch(v -> v instanceof Number n && (n.doubleValue() < 0 || n.doubleValue() > 1)))) {
                throw mongoCommandError(7750303, "The $percentile 'p' field must be an array of numbers from [0.0, 1.0]");
            }
        }

        // an 'n' that is written down is checked here, one that is computed once the group is known
        Object n = names.contains("n") ? args.get("n") : null;

        if (names.contains("n") && !(n instanceof Map) && !(n instanceof Expr) && !(n instanceof String s && s.startsWith("$"))) {
            positiveN(n, 7548606);
        }
    }

    /** in $bucketAuto 'n' is a constant, mongod refuses it with other codes than $group and $bucket do */
    private void checkBucketAutoN(Map<String, Object> output) {
        if (output == null) {
            return;
        }

        for (Object field : output.values()) {
            Object accumulator = field instanceof Expr e ? e.toQueryObject() : field;

            if (!(accumulator instanceof Map<?, ?> m) || m.size() != 1) {
                continue;
            }

            Object operand = m.values().iterator().next();

            if (!COLLECTING_ACCUMULATORS.contains(String.valueOf(m.keySet().iterator().next()))
                    || !(operand instanceof Map<?, ?> args) || !args.containsKey("n")) {
                continue;
            }

            Object n = args.get("n") instanceof Expr e ? e.toQueryObject() : args.get("n");

            if (refersToTheDocument(n)) {
                throw mongoCommandError(4544714, "Can't refer to the group key in $bucketAuto");
            }

            ExprArity.positiveN(n instanceof Map ? Expr.parse(n).evaluate(new HashMap<>()) : n);
        }
    }

    private static boolean refersToTheDocument(Object expression) {
        if (expression instanceof String s) {
            return s.startsWith("$");
        }

        if (expression instanceof Map<?, ?> m) {
            return !m.containsKey("$literal") && m.values().stream().anyMatch(InMemAggregator::refersToTheDocument);
        }

        return expression instanceof List<?> l && l.stream().anyMatch(InMemAggregator::refersToTheDocument);
    }

    private static Object constantValue(Object value) {
        return value instanceof Expr.ValueExpr e ? e.evaluate(new HashMap<>()) : value;
    }

    private int positiveN(Object n, int code) {
        if (!(n instanceof Number number) || number.longValue() < 1) {
            throw mongoCommandError(code, "parameter 'n' must be coercible to a positive 64-bit integer");
        }

        return (int) Math.min(number.longValue(), Integer.MAX_VALUE);
    }

    /** an accumulator over all documents of a group or bucket; 'n' may refer to the {@code _id} of the group */
    @SuppressWarnings("unchecked")
    private Object accumulateCollected(String op, Object operand, List<Map<String, Object>> docs, Object id) {
        Map<String, Object> args = new LinkedHashMap<>((Map<String, Object>) operand);

        if (op.equals("$median") || op.equals("$percentile")) {
            List<Object> numbers = new ArrayList<>();

            for (Map<String, Object> doc : docs) {
                if (projectComputedValue(args.get("input"), doc) instanceof Number n) {
                    numbers.add(n);
                }
            }

            // numbers cannot be mistaken for expressions
            args.put("input", numbers);
            return Expr.parse(Map.of(op, args)).evaluate(new HashMap<>());
        }

        if (args.containsKey("n")) {
            Object spec = args.get("n");
            Object n = spec instanceof Number ? spec
                    : projectComputedValue(spec, id instanceof Map ? (Map<String, Object>) id : new HashMap<>());
            args.put("n", positiveN(n, 7548607));
        }

        return windowAccumulate(op, args, docs, 0, docs.size() - 1);
    }

    /** $group and $bucket take one expression for these accumulators, not the list of arguments of the expression operators */
    private void refuseArrayFormAccumulators(Map<String, Object> spec) {
        if (spec == null) {
            return;
        }

        for (Object value : spec.values()) {
            Object accumulator = value instanceof Expr e ? e.toQueryObject() : value;

            if (accumulator instanceof Map<?, ?> m) {
                for (String op : List.of("$setUnion", "$concatArrays")) {
                    if (m.get(op) instanceof List) {
                        throw mongoCommandError(40237, "The " + op + " accumulator is a unary operator");
                    }
                }
            }
        }
    }

    private static boolean isAverage(Object accumulator) {
        return accumulator instanceof Map<?, ?> m && m.containsKey("$avg");
    }

    /**
     * Helper method to compute group values for aggregation operations like $sum, $avg, etc.
     */
    @SuppressWarnings("unchecked")
    private Object computeGroupValue(Object valueSpec, List<Map<String, Object>> groupDocs, StringCollator coll) {
        if (valueSpec instanceof Expr) {
            // For Expr objects, convert to Map representation and handle as Map
            Expr expr = (Expr) valueSpec;
            Object queryObj = expr.toQueryObject();

            if (queryObj instanceof Map) {
                return computeGroupValue(queryObj, groupDocs, coll);
            }

            // Fallback: Check if it's a simple integer (likely a count)
            Object exprValue = expr.evaluate(new HashMap<>());
            if (exprValue instanceof Number && ((Number) exprValue).intValue() == 1) {
                return groupDocs.size(); // Count
            }

            // Otherwise, assume it's a field reference and compute average
            double sum = 0;
            int count = 0;
            for (Map<String, Object> doc : groupDocs) {
                Object result = expr.evaluate(doc);
                if (result instanceof Number) {
                    sum += ((Number) result).doubleValue();
                    count++;
                }
            }
            return count > 0 ? sum / count : 0;
        } else if (valueSpec instanceof Map) {
            Map<String, Object> specMap = (Map<String, Object>) valueSpec;
            String operation = specMap.keySet().iterator().next();
            Object operand = specMap.get(operation);

            switch (operation) {
                case "$count":
                    return groupDocs.size();

                case "$sum":
                case "$avg": {
                    MongoNumbers.Sum sum = new MongoNumbers.Sum();

                    for (Map<String, Object> doc : groupDocs) {
                        sum.add(accumulatorOperand(operand, doc));
                    }

                    return "$sum".equals(operation) ? sum.total() : sum.average();
                }

                case "$min":
                case "$max": {
                    // values of all types in the BSON order, null and missing do not compete; the value keeps its type (#381)
                    int direction = "$min".equals(operation) ? 1 : -1;
                    Object best = null;

                    for (Map<String, Object> doc : groupDocs) {
                        Object value = accumulatorOperand(operand, doc);

                        if (value != null && (best == null || direction * compareAccumulated(best, value, coll) > 0)) {
                            best = value;
                        }
                    }

                    return best;
                }

                case "$first":
                    if (!groupDocs.isEmpty()) {
                        return projectComputedValue(operand, groupDocs.get(0));
                    }
                    return null;

                case "$last":
                    if (!groupDocs.isEmpty()) {
                        return projectComputedValue(operand, groupDocs.get(groupDocs.size() - 1));
                    }
                    return null;

                case "$push":
                    List<Object> pushList = new ArrayList<>();
                    for (Map<String, Object> doc : groupDocs) {
                        Object pushed = computedValueOrMissing(operand, doc);

                        if (pushed != ExprPaths.MISSING) {
                            pushList.add(pushed);
                        }
                    }
                    return pushList;

                case "$addToSet":
                    // keyed by content (MOR-137): equal byte[] values are one element
                    Map<Object, Object> uniqueSet = new HashMap<>();
                    for (Map<String, Object> doc : groupDocs) {
                        Object value = computedValueOrMissing(operand, doc);

                        if (value != ExprPaths.MISSING) {
                            uniqueSet.putIfAbsent(QueryHelper.collationKey(value, coll), value);
                        }
                    }
                    return new ArrayList<>(uniqueSet.values());

                case "$mergeObjects": {
                    Map<String, Object> merged = new LinkedHashMap<>();

                    for (Map<String, Object> doc : groupDocs) {
                        Object value = computedValueOrMissing(operand, doc);

                        for (Object item : value instanceof List<?> l ? l : Collections.singletonList(value)) {
                            addToMerge(merged, item);
                        }
                    }

                    return merged;
                }

                case "$stdDevPop":
                case "$stdDevSamp":
                    return windowAccumulate(operation, operand, groupDocs, 0, groupDocs.size() - 1);

                case "$firstN":
                case "$lastN":
                case "$minN":
                case "$maxN":
                case "$top":
                case "$bottom":
                case "$topN":
                case "$bottomN":
                case "$median":
                case "$percentile":
                    // the buckets have no _id an argument could refer to
                    return accumulateCollected(operation, operand, groupDocs, null);

                case "$setUnion":
                case "$concatArrays":
                    ArrayAccumulator arrays = new ArrayAccumulator("$setUnion".equals(operation), coll);

                    for (Map<String, Object> doc : groupDocs) {
                        arrays.add(operation, operand, doc);
                    }

                    return arrays.result();

                default:
                    // An unrecognized accumulator operator in a $bucket/$bucketAuto output spec used to
                    // silently return null (a document with the output field missing/null). Real mongod
                    // reports this as "unknown group operator" (Location15952) - surface it the same way
                    // instead of swallowing it.
                    throw mongoCommandError(15952, "unknown group operator '" + operation + "'");
            }
        }

        return valueSpec;
    }

    /**
     * Helper method to check if a string represents a number
     */
    private boolean isNumeric(String str) {
        try {
            Double.parseDouble(str);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /**
     * Set a nested value in a map using dot notation (e.g., "dist.calculated")
     */
    @SuppressWarnings("unchecked")
    private void setNestedValue(Map<String, Object> map, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> current = map;

        for (int i = 0; i < parts.length - 1; i++) {
            String part = parts[i];
            if (!current.containsKey(part)) {
                current.put(part, new LinkedHashMap<String, Object>());
            }
            current = (Map<String, Object>) current.get(part);
        }

        current.put(parts[parts.length - 1], value);
    }

    /**
     * Resolves a dotted path. When a segment lands on an array, the remaining path is mapped over
     * its elements and the results are collected into a list (flattened), the way MongoDB matches a
     * dotted {@code $lookup} key or an array-valued {@code $graphLookup} connect field. Returns null
     * when nothing is found.
     */
    @SuppressWarnings("unchecked")
    private Object extractValueByPath(Map<String, Object> map, String path) {
        String[] parts = path.split("\\.");
        Object current = map;

        for (String part : parts) {
            current = stepInto(current, part);

            if (current == null) {
                return null;
            }
        }

        return current;
    }

    @SuppressWarnings("unchecked")
    private static Object stepInto(Object current, String part) {
        if (current instanceof Map) {
            return ((Map<String, Object>) current).get(part);
        }

        if (current instanceof List) {
            List<Object> collected = new ArrayList<>();

            for (Object item : (List<Object>) current) {
                Object value = stepInto(item, part);

                if (value instanceof List) {
                    collected.addAll((List<Object>) value);
                } else if (value != null) {
                    collected.add(value);
                }
            }

            return collected.isEmpty() ? null : collected;
        }

        return null;
    }

    /**
     * Removes a (possibly dotted) path from an already shallow-copied document, copying the maps
     * along the path so the source document is not touched. Used by {@code $unwind} when mongod
     * drops the field of an empty array under {@code preserveNullAndEmptyArrays}.
     */
    @SuppressWarnings("unchecked")
    private void removeValueByPath(Map<String, Object> target, String path) {
        if (!path.contains(".")) {
            target.remove(path);
            return;
        }

        String[] parts = path.split("\\.");
        Map<String, Object> current = target;

        for (int i = 0; i < parts.length - 1; i++) {
            Object next = current.get(parts[i]);

            if (!(next instanceof Map)) {
                return;
            }

            Map<String, Object> copy = new LinkedHashMap<>((Map<String, Object>) next);
            current.put(parts[i], copy);
            current = copy;
        }

        current.remove(parts[parts.length - 1]);
    }

    /**
     * Writes an unwound value into the (already shallow-copied) output document. Dotted paths are
     * set in place with a copy-on-write of the maps along the path so the source document is never
     * mutated (#395); a flat path keeps the camel-case fallback the stage always had.
     */
    private void putUnwoundValue(Map<String, Object> target, String path, Object value) {
        if (path.contains(".")) {
            setValueByPathCopying(target, path, value);
        } else if (target.containsKey(path)) {
            target.put(path, value);
        } else {
            target.put(new AnnotationAndReflectionHelper(true).convertCamelCase(path), value);
        }
    }

    @SuppressWarnings("unchecked")
    private void setValueByPathCopying(Map<String, Object> target, String path, Object value) {
        String[] parts = path.split("\\.");
        Map<String, Object> current = target;

        for (int i = 0; i < parts.length - 1; i++) {
            Object next = current.get(parts[i]);
            Map<String, Object> copy;

            if (next instanceof Map) {
                copy = new LinkedHashMap<>((Map<String, Object>) next);
            } else {
                copy = new LinkedHashMap<>();
            }

            current.put(parts[i], copy);
            current = copy;
        }

        current.put(parts[parts.length - 1], value);
    }

    /**
     * MongoDB {@code $lookup} equality: two scalars are equal (with numeric/id normalization via
     * {@link QueryHelper#compareValues}), and an array on either side matches if any of its elements
     * matches. This is what makes a {@code localField} holding an array join against a scalar
     * {@code foreignField} (and vice versa), like mongod.
     */
    private static boolean lookupValuesEqual(Object localValue, Object foreignValue, StringCollator coll) {
        if (localValue instanceof List) {
            for (Object l : (List<?>) localValue) {
                if (lookupValuesEqual(l, foreignValue, coll)) {
                    return true;
                }
            }

            return false;
        }

        if (foreignValue instanceof List) {
            for (Object f : (List<?>) foreignValue) {
                if (lookupValuesEqual(localValue, f, coll)) {
                    return true;
                }
            }

            return false;
        }

        return QueryHelper.compareValues(localValue, foreignValue, coll);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> toQueryMap(Object o) {
        if (o instanceof Map) {
            return (Map<String, Object>) o;
        }

        if (o instanceof Query) {
            return ((Query<?>) o).toQueryObject();
        }

        return null;
    }

    private static final class GraphSearch {
        final Object value;
        final int depth;

        GraphSearch(Object value, int depth) {
            this.value = value;
            this.depth = depth;
        }
    }

    /**
     * Substitute let variables in a pipeline stage
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> substituteLetVariables(Map<String, Object> stage, Map<String, Object> letContext) {
        Map<String, Object> result = new LinkedHashMap<>();

        for (Map.Entry<String, Object> entry : stage.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();

            if (value instanceof String) {
                String strValue = (String) value;
                // Replace let variable references like $$order_item
                for (Map.Entry<String, Object> letEntry : letContext.entrySet()) {
                    if (strValue.equals(letEntry.getKey())) {
                        value = letEntry.getValue();
                        break;
                    }
                }
                result.put(key, value);
            } else if (value instanceof Map) {
                // Recursively substitute in nested maps
                result.put(key, substituteLetVariables((Map<String, Object>) value, letContext));
            } else if (value instanceof List) {
                // Substitute in lists
                List<Object> newList = new ArrayList<>();
                for (Object item : (List<?>) value) {
                    if (item instanceof Map) {
                        newList.add(substituteLetVariables((Map<String, Object>) item, letContext));
                    } else if (item instanceof String) {
                        String strItem = (String) item;
                        Object substituted = strItem;
                        for (Map.Entry<String, Object> letEntry : letContext.entrySet()) {
                            if (strItem.equals(letEntry.getKey())) {
                                substituted = letEntry.getValue();
                                break;
                            }
                        }
                        newList.add(substituted);
                    } else {
                        newList.add(item);
                    }
                }
                result.put(key, newList);
            } else {
                result.put(key, value);
            }
        }

        return result;
    }

    private static Object getByPath(Map<String, Object> doc, String path) {
        if (doc == null || path == null) {
            return null;
        }

        String[] parts = path.split("\\.");
        Object cur = doc;

        for (String p : parts) {
            if (!(cur instanceof Map)) {
                return null;
            }

            cur = ((Map) cur).get(p);

            if (cur == null) {
                return null;
            }
        }

        return cur;
    }

    // ---------------------------------------------------------------------------------------
    // #254: $documents / $densify / $fill / $setWindowFields / $out / $collStats
    // ---------------------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Map<String, Object> asSpecMap(String stage, Object spec) {
        if (!(spec instanceof Map)) {
            throw mongoCommandError(40272, "the " + stage + " stage specification must be an object");
        }

        return (Map<String, Object>) spec;
    }

    /**
     * $documents: a literal document source. It replaces whatever the collection scan provided,
     * so pipelines can run without any backing collection (MongoDB restricts this stage to
     * db-level aggregations; the in-memory driver simply ignores the collection input instead).
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> stageDocuments(Object spec) {
        Object docs = spec instanceof Expr ? ((Expr) spec).evaluate(new HashMap<>()) : spec;

        if (!(docs instanceof List)) {
            throw mongoCommandError(5858203, "$documents must evaluate to an array of objects");
        }

        List<Map<String, Object>> ret = new ArrayList<>();

        for (Object entry : (List<?>) docs) {
            Object resolved = entry instanceof Expr ? ((Expr) entry).evaluate(new HashMap<>()) : entry;

            if (!(resolved instanceof Map)) {
                throw mongoCommandError(5858203, "$documents must evaluate to an array of objects");
            }

            Map<String, Object> doc = new LinkedHashMap<>();

            for (Map.Entry<String, Object> e : ((Map<String, Object>) resolved).entrySet()) {
                // literals built through the fluent API may carry Expr values - resolve them
                // without a document context (there is no input document to refer to)
                doc.put(e.getKey(), e.getValue() instanceof Expr ? ((Expr) e.getValue()).evaluate(new HashMap<>()) : e.getValue());
            }

            ret.add(doc);
        }

        return ret;
    }

    /**
     * $out: REPLACE the target collection with the pipeline result. Implemented as clear + write
     * through the driver's own primitives so index definitions, capped/TTL bookkeeping and
     * changestream watchers on the target stay intact (a drop would discard them). Terminal
     * stage - returns no documents.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> stageOut(Object spec, List<Map<String, Object>> data) {
        String outDb = morphium.getConfig().connectionSettings().getDatabase();
        String outColl = null;

        if (spec instanceof Map) {
            Map<String, Object> m = (Map<String, Object>) spec;

            if (m.get("db") != null) {
                outDb = String.valueOf(m.get("db"));
            }

            outColl = m.get("coll") == null ? null : String.valueOf(m.get("coll"));
        } else if (spec != null) {
            outColl = String.valueOf(spec);
        }

        if (outColl == null || outColl.isEmpty()) {
            throw mongoCommandError(40414, "$out requires a target collection name");
        }

        InMemoryDriver drv = (InMemoryDriver) morphium.getDriver();
        List<Map<String, Object>> copies = new ArrayList<>();

        for (Map<String, Object> doc : data) {
            // before the encoding below, which recurses over the document
            if (drv.nestedTooDeep(doc, null)) {
                throw aggregateTooDeep();
            }

            copies.add(new HashMap<>(doc));
        }

        // every result is checked before the target is emptied: a refused $out leaves the old content
        List<Map<String, Object>> toStore = copies.isEmpty() ? copies : storedFormOf(drv, copies);

        CollectionValidator rule = drv.validator(outDb, outColl);

        for (Map<String, Object> doc : toStore) {
            MorphiumDriverException refused = drv.documentTooLarge(doc, false);

            if (refused == null && rule != null) {
                doc.putIfAbsent("_id", new MorphiumId());
                refused = drv.validationError(rule, outDb, outColl, null, doc);
            }

            if (refused != null) {
                throw refused;
            }
        }

        drv.delete(outDb, outColl, new HashMap<>(), null, true, null, null);

        if (!toStore.isEmpty()) {
            drv.store(outDb, outColl, toStore, null);
        }

        return new ArrayList<>();
    }

    /** $out and $merge write around the statement that runs them, as mongod they are refused in a transaction */
    private void requireNoTransaction(String stage) {
        if (morphium != null && morphium.getDriver() instanceof InMemoryDriver drv) {
            drv.requireNoTransaction(stage);
        }
    }

    private void mergeStore(InMemoryDriver drv, String db, String coll, Map<String, Object> doc, List<MorphiumDriverException> invalid) throws MorphiumDriverException {
        try {
            // before the encoding below, which recurses over the document
            drv.checkNestingForReplace(db, coll, doc);
        } catch (MorphiumDriverException e) {
            throw aggregateTooDeep();
        }

        try {
            drv.store(db, coll, storedFormOf(drv, new ArrayList<>(List.of(doc))), null);
        } catch (MorphiumDriverException e) {
            if (e.getErrInfo() == null) {
                throw e;
            }

            invalid.add(e);
        }
    }

    private MorphiumDriverException aggregateTooDeep() {
        return InMemoryDriver.nestingError("Executor error during aggregate command on namespace: "
                + morphium.getConfig().connectionSettings().getDatabase() + "." + getCollectionName()
                + " :: caused by :: " + InMemoryDriver.INSERT_TOO_DEEP);
    }

    /**
     * $collStats as a pipeline stage. Counts are real; byte-size fields are reported as 0 by the
     * same precedent as the dbStats command - the in-memory driver does not track document byte
     * sizes. Latency/queryExec counters are structurally present but zeroed (nothing is metered).
     */
    private List<Map<String, Object>> stageCollStats(Map<String, Object> spec) {
        Set<String> known = Set.of("latencyStats", "storageStats", "count", "queryExecStats");

        for (String k : spec.keySet()) {
            if (!known.contains(k)) {
                throw mongoCommandError(40415, "BSON field '$collStats." + k + "' is an unknown field.");
            }
        }

        String db = morphium.getConfig().connectionSettings().getDatabase();
        String coll = getCollectionName();
        InMemoryDriver drv = (InMemoryDriver) morphium.getDriver();
        long count = drv.find(db, coll, new HashMap<>(), null, null, 0, 0).size();

        Map<String, Object> statsDoc = new LinkedHashMap<>();
        statsDoc.put("ns", db + "." + coll);
        statsDoc.put("host", "inMem");
        statsDoc.put("localTime", new Date());

        if (spec.containsKey("latencyStats")) {
            Map<String, Object> latency = new LinkedHashMap<>();

            for (String op : List.of("reads", "writes", "commands", "transactions")) {
                latency.put(op, Doc.of("latency", 0L, "ops", 0L));
            }

            statsDoc.put("latencyStats", latency);
        }

        if (spec.containsKey("storageStats")) {
            // real BSON data size + estimated index size, same computation as dbStats/collStats
            long size = drv.collectionDataSize(db, coll);
            long indexSize = drv.estimatedIndexSize(db, coll, count);
            Map<String, Object> storage = new LinkedHashMap<>();
            storage.put("size", size);
            storage.put("count", count);
            storage.put("avgObjSize", count > 0 ? (double) size / count : 0.0);
            storage.put("storageSize", size);
            storage.put("freeStorageSize", 0);
            storage.put("capped", false);
            storage.put("totalIndexSize", indexSize);
            storage.put("totalSize", size + indexSize);
            statsDoc.put("storageStats", storage);
        }

        if (spec.containsKey("count")) {
            statsDoc.put("count", count);
        }

        if (spec.containsKey("queryExecStats")) {
            statsDoc.put("queryExecStats", Doc.of("collectionScans", Doc.of("total", 0L, "nonTailable", 0L)));
        }

        List<Map<String, Object>> ret = new ArrayList<>();
        ret.add(statsDoc);
        return ret;
    }

    // ---- $densify -------------------------------------------------------------------------

    private static final Map<String, Long> DENSIFY_UNIT_MILLIS = Map.of(
        "millisecond", 1L, "second", 1000L, "minute", 60000L, "hour", 3600000L,
        "day", 86400000L, "week", 604800000L);
    private static final Map<String, Integer> DENSIFY_UNIT_MONTHS = Map.of(
        "month", 1, "quarter", 3, "year", 12);
    // hard cap so a huge range/tiny step cannot OOM the JVM - real mongod streams, we materialize
    private static final int DENSIFY_MAX_GENERATED = 500_000;

    /**
     * $densify: fills gaps in a numeric or date sequence. Covers the documented core: explicit
     * [lower, upper) bounds, "partition" and "full" bounds, partitionByFields, and date steps
     * with a unit (fixed-length units plus month/quarter/year via calendar arithmetic).
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> stageDensify(Map<String, Object> spec, List<Map<String, Object>> data) {
        Object fieldSpec = spec.get("field");

        if (!(fieldSpec instanceof String) || ((String) fieldSpec).isEmpty()) {
            throw mongoCommandError(5733201, "$densify requires 'field' to be a non-empty string");
        }

        String field = (String) fieldSpec;

        if (!(spec.get("range") instanceof Map)) {
            throw mongoCommandError(5733201, "$densify requires a 'range' object");
        }

        Map<String, Object> range = (Map<String, Object>) spec.get("range");
        Object stepSpec = range.get("step");

        if (!(stepSpec instanceof Number) || ((Number) stepSpec).doubleValue() <= 0) {
            throw mongoCommandError(5733303, "$densify range.step must be a strictly positive number");
        }

        double step = ((Number) stepSpec).doubleValue();
        String unit = range.get("unit") == null ? null : String.valueOf(range.get("unit"));

        if (unit != null && !DENSIFY_UNIT_MILLIS.containsKey(unit) && !DENSIFY_UNIT_MONTHS.containsKey(unit)) {
            throw mongoCommandError(5733201, "$densify range.unit '" + unit + "' is not a valid time unit");
        }

        if (unit != null && DENSIFY_UNIT_MONTHS.containsKey(unit) && step != Math.rint(step)) {
            throw mongoCommandError(5733303, "$densify range.step must be a whole number for unit '" + unit + "'");
        }

        Object bounds = range.get("bounds");
        boolean fullBounds = "full".equals(bounds);
        boolean partitionBounds = "partition".equals(bounds);
        List<?> explicitBounds = bounds instanceof List ? (List<?>) bounds : null;

        if (!fullBounds && !partitionBounds && (explicitBounds == null || explicitBounds.size() != 2)) {
            throw mongoCommandError(5733201, "$densify range.bounds must be 'full', 'partition' or a [lower, upper] array");
        }

        List<String> partitionFields = new ArrayList<>();

        if (spec.get("partitionByFields") instanceof List) {
            for (Object p : (List<?>) spec.get("partitionByFields")) {
                partitionFields.add(String.valueOf(p));
            }
        }

        // determine the value kind (numeric vs date) from the data - it decides how to step
        boolean sawNumber = false;
        boolean sawDate = false;
        Object globalMin = null;
        Object globalMax = null;

        for (Map<String, Object> doc : data) {
            Object v = getByPath(doc, field);

            if (v == null) {
                continue;
            }

            if (v instanceof Number) {
                sawNumber = true;
            } else if (v instanceof Date) {
                sawDate = true;
            } else {
                throw mongoCommandError(5733201, "$densify field '" + field + "' must contain only numeric or date values");
            }

            if (globalMin == null || densifyCompare(v, globalMin) < 0) {
                globalMin = v;
            }

            if (globalMax == null || densifyCompare(v, globalMax) > 0) {
                globalMax = v;
            }
        }

        if (sawNumber && sawDate) {
            throw mongoCommandError(5733201, "$densify field '" + field + "' mixes numeric and date values");
        }

        if (explicitBounds != null) {
            for (Object b : explicitBounds) {
                if (b instanceof Number) {
                    sawNumber = true;
                } else if (b instanceof Date) {
                    sawDate = true;
                } else {
                    throw mongoCommandError(5733201, "$densify range.bounds values must be numeric or dates");
                }
            }

            if (sawNumber && sawDate) {
                throw mongoCommandError(5733201, "$densify range.bounds type must match the field type");
            }
        }

        if (sawNumber && unit != null) {
            throw mongoCommandError(5733201, "$densify range.unit is only valid for date values");
        }

        if (sawDate && unit == null) {
            throw mongoCommandError(5733201, "$densify on a date field requires range.unit");
        }

        // group into partitions, keeping encounter order
        Map<List<Object>, List<Map<String, Object>>> partitions = new LinkedHashMap<>();

        for (Map<String, Object> doc : data) {
            List<Object> key = new ArrayList<>();

            for (String pf : partitionFields) {
                key.add(canonPartitionValue(getByPath(doc, pf)));
            }

            partitions.computeIfAbsent(key, k -> new ArrayList<>()).add(doc);
        }

        if (partitions.isEmpty() && explicitBounds != null && partitionFields.isEmpty()) {
            // no input at all, but explicit bounds still define what to generate
            partitions.put(new ArrayList<>(), new ArrayList<>());
        }

        List<Map<String, Object>> ret = new ArrayList<>();
        int generatedTotal = 0;

        for (Map.Entry<List<Object>, List<Map<String, Object>>> part : partitions.entrySet()) {
            List<Map<String, Object>> docs = part.getValue();
            List<Map<String, Object>> withField = new ArrayList<>();
            Object min = null;
            Object max = null;

            for (Map<String, Object> doc : docs) {
                Object v = getByPath(doc, field);

                if (v == null) {
                    // docs without the densify field pass through untouched
                    ret.add(doc);
                    continue;
                }

                withField.add(doc);

                if (min == null || densifyCompare(v, min) < 0) {
                    min = v;
                }

                if (max == null || densifyCompare(v, max) > 0) {
                    max = v;
                }
            }

            Object lower;
            Object upper;
            boolean upperExclusive;

            if (explicitBounds != null) {
                lower = explicitBounds.get(0);
                upper = explicitBounds.get(1);
                upperExclusive = true;
            } else if (partitionBounds) {
                lower = min;
                upper = max;
                upperExclusive = false;
            } else { // full
                lower = globalMin;
                upper = globalMax;
                upperExclusive = false;
            }

            List<Map<String, Object>> merged = new ArrayList<>(withField);

            if (lower != null && upper != null) {
                Set<Object> existing = new HashSet<>();

                for (Map<String, Object> doc : withField) {
                    existing.add(canonPartitionValue(getByPath(doc, field)));
                }

                for (long k = 0; ; k++) {
                    Object value = densifyAdvance(lower, step, unit, k);
                    int cmp = densifyCompare(value, upper);

                    if (upperExclusive ? cmp >= 0 : cmp > 0) {
                        break;
                    }

                    if (!existing.contains(canonPartitionValue(value))) {
                        if (++generatedTotal > DENSIFY_MAX_GENERATED) {
                            throw mongoCommandError(5897900,
                                "$densify would generate more than " + DENSIFY_MAX_GENERATED
                                + " documents - refusing (range too large for the given step)");
                        }

                        Map<String, Object> gen = new LinkedHashMap<>();

                        for (int i = 0; i < partitionFields.size(); i++) {
                            setNestedValue(gen, partitionFields.get(i), part.getKey().get(i));
                        }

                        setNestedValue(gen, field, value);
                        merged.add(gen);
                    }
                }
            }

            merged.sort((a, b) -> densifyCompare(getByPath(a, field), getByPath(b, field)));
            ret.addAll(merged);
        }

        return ret;
    }

    private int densifyCompare(Object a, Object b) {
        if (a instanceof Number && b instanceof Number) {
            return Double.compare(((Number) a).doubleValue(), ((Number) b).doubleValue());
        }

        if (a instanceof Date && b instanceof Date) {
            return Long.compare(((Date) a).getTime(), ((Date) b).getTime());
        }

        throw mongoCommandError(5733201, "$densify cannot compare values of different types");
    }

    /** lower + k*step, in the value domain: plain numbers, fixed-length time units or months. */
    private Object densifyAdvance(Object lower, double step, String unit, long k) {
        if (lower instanceof Number) {
            double v = ((Number) lower).doubleValue() + k * step;

            // keep whole-number progressions integral so generated values look like the input
            if (v == Math.rint(v) && !Double.isInfinite(v)) {
                return (long) v;
            }

            return v;
        }

        Date d = (Date) lower;

        if (DENSIFY_UNIT_MILLIS.containsKey(unit)) {
            return new Date(d.getTime() + (long)(k * step * DENSIFY_UNIT_MILLIS.get(unit)));
        }

        // month-based units have no fixed length - use calendar arithmetic in UTC
        long months = (long) step * DENSIFY_UNIT_MONTHS.get(unit) * k;
        return Date.from(java.time.ZonedDateTime.ofInstant(d.toInstant(), java.time.ZoneOffset.UTC)
                         .plusMonths(months).toInstant());
    }

    /** Normalizes values used as partition/set keys so 1, 1L and 1.0 land in the same bucket. */
    private Object canonPartitionValue(Object v) {
        if (v instanceof Number) {
            return ((Number) v).doubleValue();
        }

        if (v instanceof Date) {
            return ((Date) v).getTime();
        }

        return v;
    }

    // ---- $fill ----------------------------------------------------------------------------

    /**
     * $fill: fills null/missing values. Covers the documented core: "value" (an expression
     * evaluated against the document), method "locf" (last observed carried forward) and method
     * "linear" (interpolation along a single numeric sortBy field), with partitionBy/
     * partitionByFields and sortBy.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> stageFill(Map<String, Object> spec, List<Map<String, Object>> data) {
        if (!(spec.get("output") instanceof Map) || ((Map<String, Object>) spec.get("output")).isEmpty()) {
            throw mongoCommandError(6050200, "$fill requires a non-empty 'output' object");
        }

        Map<String, Object> output = (Map<String, Object>) spec.get("output");
        Map<String, Object> sortBy = spec.get("sortBy") instanceof Map ? (Map<String, Object>) spec.get("sortBy") : null;

        for (Map.Entry<String, Object> e : output.entrySet()) {
            if (!(e.getValue() instanceof Map)) {
                throw mongoCommandError(6050200, "$fill output." + e.getKey() + " must be an object with 'value' or 'method'");
            }

            Map<String, Object> fieldSpec = (Map<String, Object>) e.getValue();
            boolean hasValue = fieldSpec.containsKey("value");
            Object method = fieldSpec.get("method");

            if (hasValue == (method != null)) {
                throw mongoCommandError(6050200, "$fill output." + e.getKey() + " must specify exactly one of 'value' or 'method'");
            }

            if (method != null) {
                if (!"locf".equals(method) && !"linear".equals(method)) {
                    throw mongoCommandError(6050200, "unknown $fill method '" + method + "' - only 'locf' and 'linear' are supported");
                }

                if (sortBy == null || sortBy.isEmpty()) {
                    throw mongoCommandError(6050201, "$fill method '" + method + "' requires sortBy");
                }

                if ("linear".equals(method) && sortBy.size() != 1) {
                    throw mongoCommandError(6050202, "$fill method 'linear' requires sortBy on exactly one field");
                }
            }
        }

        List<List<Map<String, Object>>> partitions =
            partitionForWindowing(data, spec.get("partitionBy"), (List<Object>) spec.get("partitionByFields"));
        List<Map<String, Object>> ret = new ArrayList<>();

        for (List<Map<String, Object>> partition : partitions) {
            List<Map<String, Object>> docs = new ArrayList<>();

            for (Map<String, Object> d : partition) {
                docs.add(new LinkedHashMap<>(d));
            }

            applySortBy(docs, sortBy);

            for (Map.Entry<String, Object> e : output.entrySet()) {
                String field = e.getKey();
                Map<String, Object> fieldSpec = (Map<String, Object>) e.getValue();

                if (fieldSpec.containsKey("value")) {
                    for (Map<String, Object> doc : docs) {
                        if (getByPath(doc, field) == null) {
                            setNestedValue(doc, field, projectComputedValue(fieldSpec.get("value"), doc));
                        }
                    }
                } else if ("locf".equals(fieldSpec.get("method"))) {
                    Object last = null;

                    for (Map<String, Object> doc : docs) {
                        Object v = getByPath(doc, field);

                        if (v != null) {
                            last = v;
                        } else if (last != null) {
                            setNestedValue(doc, field, last);
                        }
                        // nothing observed yet -> leading nulls stay null
                    }
                } else { // linear
                    fillLinear(docs, field, sortBy.keySet().iterator().next());
                }
            }

            ret.addAll(docs);
        }

        return ret;
    }

    /** Linear interpolation between the surrounding non-null values along the sort field. */
    private void fillLinear(List<Map<String, Object>> docs, String field, String sortField) {
        int prevKnown = -1;

        for (int i = 0; i < docs.size(); i++) {
            Object v = getByPath(docs.get(i), field);

            if (v == null) {
                continue;
            }

            if (!(v instanceof Number)) {
                throw mongoCommandError(6050202, "$fill method 'linear' requires numeric values in field '" + field + "'");
            }

            if (prevKnown >= 0 && i - prevKnown > 1) {
                double v0 = ((Number) getByPath(docs.get(prevKnown), field)).doubleValue();
                double v1 = ((Number) v).doubleValue();
                Object s0raw = getByPath(docs.get(prevKnown), sortField);
                Object s1raw = getByPath(docs.get(i), sortField);

                if (!(s0raw instanceof Number) || !(s1raw instanceof Number)) {
                    throw mongoCommandError(6050202, "$fill method 'linear' requires a numeric sortBy field");
                }

                double s0 = ((Number) s0raw).doubleValue();
                double s1 = ((Number) s1raw).doubleValue();

                for (int j = prevKnown + 1; j < i; j++) {
                    Object sjRaw = getByPath(docs.get(j), sortField);

                    if (!(sjRaw instanceof Number)) {
                        throw mongoCommandError(6050202, "$fill method 'linear' requires a numeric sortBy field");
                    }

                    double sj = ((Number) sjRaw).doubleValue();
                    // degenerate sort distance would divide by zero - fall back to the left value
                    double filled = s1 == s0 ? v0 : v0 + (v1 - v0) * (sj - s0) / (s1 - s0);
                    setNestedValue(docs.get(j), field, filled);
                }
            }

            prevKnown = i;
        }
        // nulls before the first / after the last known value stay null by definition
    }

    // ---- $setWindowFields -----------------------------------------------------------------

    private static final Set<String> SWF_ACCUMULATORS =
        Set.of("$sum", "$avg", "$min", "$max", "$count", "$push", "$first", "$last",
               "$stdDevPop", "$stdDevSamp", "$covariancePop", "$covarianceSamp",
               "$firstN", "$lastN", "$minN", "$maxN", "$top", "$bottom", "$topN", "$bottomN", "$setUnion", "$concatArrays");
    private static final Set<String> SWF_RANK_FAMILY = Set.of("$rank", "$denseRank", "$documentNumber");

    /**
     * $setWindowFields: partitionBy, sortBy, documents- and range-windows (range with optional
     * time unit up to 'week'), and the window functions
     * $sum/$avg/$min/$max/$count/$push/$first/$last/$stdDevPop/$stdDevSamp/$covariancePop/
     * $covarianceSamp/$firstN/$lastN/$minN/$maxN/$top/$bottom/$topN/$bottomN (accumulator
     * family, documents and range windows), $rank/$denseRank/$documentNumber/$shift (need the
     * stage sortBy, no window), $derivative/$integral (single-field sortBy, optional unit),
     * and $expMovingAvg/$linearFill/$locf (partition-sequential, no window). Anything else
     * (e.g. $percentile/$median window state) is rejected with a command error - never
     * silently wrong results.
     */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> stageSetWindowFields(Map<String, Object> spec, List<Map<String, Object>> data) {
        if (!(spec.get("output") instanceof Map) || ((Map<String, Object>) spec.get("output")).isEmpty()) {
            throw mongoCommandError(5397900, "$setWindowFields requires a non-empty 'output' object");
        }

        Map<String, Object> output = (Map<String, Object>) spec.get("output");
        Map<String, Object> sortBy = spec.get("sortBy") instanceof Map ? (Map<String, Object>) spec.get("sortBy") : null;
        List<List<Map<String, Object>>> partitions = partitionForWindowing(data, spec.get("partitionBy"), null);
        List<Map<String, Object>> ret = new ArrayList<>();

        for (List<Map<String, Object>> partition : partitions) {
            List<Map<String, Object>> docs = new ArrayList<>();

            for (Map<String, Object> d : partition) {
                docs.add(new LinkedHashMap<>(d));
            }

            applySortBy(docs, sortBy);
            int n = docs.size();

            for (Map.Entry<String, Object> e : output.entrySet()) {
                String outField = e.getKey();

                if (!(e.getValue() instanceof Map)) {
                    throw mongoCommandError(5397900, "$setWindowFields output." + outField + " must be an object");
                }

                Map<String, Object> fieldSpec = (Map<String, Object>) e.getValue();
                String fn = null;

                for (String k : fieldSpec.keySet()) {
                    if ("window".equals(k)) {
                        continue;
                    }

                    if (fn != null) {
                        throw mongoCommandError(5397900,
                            "$setWindowFields output." + outField + " must contain exactly one window function");
                    }

                    fn = k;
                }

                if (fn == null) {
                    throw mongoCommandError(5397900,
                        "$setWindowFields output." + outField + " must contain a window function");
                }

                Object arg = fieldSpec.get(fn);
                Object windowSpec = fieldSpec.get("window");

                if (SWF_RANK_FAMILY.contains(fn) || "$shift".equals(fn)) {
                    if (windowSpec != null) {
                        throw mongoCommandError(5371601, fn + " does not accept a 'window' specification");
                    }

                    if (sortBy == null || sortBy.isEmpty()) {
                        throw mongoCommandError(5371602, fn + " requires a sortBy");
                    }

                    for (int i = 0; i < n; i++) {
                        setNestedValue(docs.get(i), outField, rankOrShiftValue(fn, arg, docs, i, sortBy));
                    }
                } else if ("$expMovingAvg".equals(fn)) {
                    if (windowSpec != null) {
                        throw mongoCommandError(5371601, fn + " does not accept a 'window' specification");
                    }

                    if (sortBy == null || sortBy.isEmpty()) {
                        throw mongoCommandError(5371602, fn + " requires a sortBy");
                    }

                    applyExpMovingAvg(swfMapArg(fn, arg, "input"), docs, outField);
                } else if ("$linearFill".equals(fn) || "$locf".equals(fn)) {
                    if (windowSpec != null) {
                        throw mongoCommandError(5371601, fn + " does not accept a 'window' specification");
                    }

                    if ("$locf".equals(fn)) {
                        if (sortBy == null || sortBy.isEmpty()) {
                            throw mongoCommandError(5371602, fn + " requires a sortBy");
                        }

                        Object carry = null;

                        for (Map<String, Object> doc : docs) {
                            Object v = projectComputedValue(arg, doc);

                            if (v != null) {
                                carry = v;
                            }

                            setNestedValue(doc, outField, carry);
                        }
                    } else {
                        applyLinearFill(arg, docs, outField, sortBy);
                    }
                } else if ("$derivative".equals(fn) || "$integral".equals(fn)) {
                    Map<String, Object> a = swfMapArg(fn, arg, "input");
                    Long unitMillis = a.get("unit") == null ? null : swfUnitMillis(String.valueOf(a.get("unit")), fn);
                    String sortField = swfSingleSortField(fn, sortBy);

                    for (int i = 0; i < n; i++) {
                        int[] w = resolveWindow(windowSpec, docs, i, sortBy);
                        setNestedValue(docs.get(i), outField,
                            derivativeOrIntegral(fn, a.get("input"), docs, w[0], w[1], sortField, unitMillis));
                    }
                } else if (SWF_ACCUMULATORS.contains(fn)) {
                    for (int i = 0; i < n; i++) {
                        int[] w = resolveWindow(windowSpec, docs, i, sortBy);
                        setNestedValue(docs.get(i), outField, windowAccumulate(fn, arg, docs, w[0], w[1]));
                    }
                } else {
                    throw mongoCommandError(5397901,
                        "window function '" + fn + "' is not supported by the in-memory driver");
                }
            }

            ret.addAll(docs);
        }

        return ret;
    }

    /**
     * Resolves a window spec (documents or range) to inclusive index bounds [lo, hi] around
     * position i; lo &gt; hi denotes an empty window. Default (no window) is the whole partition.
     */
    @SuppressWarnings("unchecked")
    private int[] resolveWindow(Object windowSpec, List<Map<String, Object>> docs, int i, Map<String, Object> sortBy) {
        int n = docs.size();

        if (windowSpec == null) {
            return new int[] {0, n - 1};
        }

        if (!(windowSpec instanceof Map)) {
            throw mongoCommandError(5397903, "'window' must be an object");
        }

        Map<String, Object> w = (Map<String, Object>) windowSpec;

        if (w.containsKey("documents") && w.containsKey("range")) {
            throw mongoCommandError(5397903, "'window' must contain either 'documents' or 'range', not both");
        }

        if (w.containsKey("range")) {
            return rangeWindow(w, docs, i, sortBy);
        }

        if (w.containsKey("unit")) {
            throw mongoCommandError(5397903, "window.unit is only valid together with a range window");
        }

        return documentsWindow(w, i, n);
    }

    /**
     * Resolves a range-window spec: [lo, hi] are value distances to the current document's
     * sortBy value (with a unit: a date, distances in unit-milliseconds). Requires an
     * ascending single-field stage sortBy (mongod code 5339902).
     */
    private int[] rangeWindow(Map<String, Object> w, List<Map<String, Object>> docs, int i, Map<String, Object> sortBy) {
        if (sortBy == null || sortBy.size() != 1) {
            throw mongoCommandError(5339902, "range-based windows require a sortBy with exactly one field");
        }

        Map.Entry<String, Object> s = sortBy.entrySet().iterator().next();

        if (!(s.getValue() instanceof Number) || ((Number) s.getValue()).doubleValue() <= 0) {
            throw mongoCommandError(5339902, "range-based windows require an ascending sortBy");
        }

        Object bounds = w.get("range");

        if (!(bounds instanceof List) || ((List<?>) bounds).size() != 2) {
            throw mongoCommandError(5397903, "window.range must be a [lower, upper] array");
        }

        Long unitMillis = w.get("unit") == null ? null : swfUnitMillis(String.valueOf(w.get("unit")), "window.range");
        String sortField = s.getKey();
        double cur = rangeSortValue(docs.get(i), sortField, unitMillis != null);
        double scale = unitMillis == null ? 1 : unitMillis;
        double loVal = rangeBound(((List<?>) bounds).get(0), cur, scale, true);
        double hiVal = rangeBound(((List<?>) bounds).get(1), cur, scale, false);
        // docs are sorted ascending by the sort field: the window is the contiguous run
        // of documents whose sort value lies in [cur + lo, cur + hi]
        int lo = docs.size();
        int hi = -1;

        for (int j = 0; j < docs.size(); j++) {
            double v = rangeSortValue(docs.get(j), sortField, unitMillis != null);

            if (v >= loVal && j < lo) {
                lo = j;
            }

            if (v <= hiVal) {
                hi = j;
            }
        }

        return new int[] {lo, hi};
    }

    private double rangeBound(Object bound, double cur, double scale, boolean isLower) {
        if ("unbounded".equals(bound)) {
            return isLower ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
        }

        if ("current".equals(bound)) {
            return cur;
        }

        if (bound instanceof Number) {
            return cur + ((Number) bound).doubleValue() * scale;
        }

        throw mongoCommandError(5397903,
            "window.range bounds must be 'unbounded', 'current' or a number, got: " + bound);
    }

    /** The sortBy value of a document inside a range window: a number, or a date with a unit. */
    private double rangeSortValue(Map<String, Object> doc, String sortField, boolean needsDate) {
        Object v = getByPath(doc, sortField);

        if (needsDate) {
            if (v instanceof Date) {
                return ((Date) v).getTime();
            }

            throw mongoCommandError(5397905,
                "range windows with a unit require the sortBy field to hold date values, got: " + v);
        }

        if (v instanceof Number) {
            return ((Number) v).doubleValue();
        }

        throw mongoCommandError(5397905,
            "range windows require the sortBy field to hold numeric values, got: " + v);
    }

    /**
     * Resolves a documents-window spec to inclusive index bounds [lo, hi] around position i;
     * lo &gt; hi denotes an empty window.
     */
    private int[] documentsWindow(Map<String, Object> w, int i, int n) {
        Object docsBounds = w.get("documents");

        if (!(docsBounds instanceof List) || ((List<?>) docsBounds).size() != 2) {
            throw mongoCommandError(5397903, "window.documents must be a [lower, upper] array");
        }

        int lo = windowBound(((List<?>) docsBounds).get(0), i, n, true);
        int hi = windowBound(((List<?>) docsBounds).get(1), i, n, false);
        return new int[] {Math.max(lo, 0), Math.min(hi, n - 1)};
    }

    private int windowBound(Object bound, int i, int n, boolean isLower) {
        if ("unbounded".equals(bound)) {
            return isLower ? 0 : n - 1;
        }

        if ("current".equals(bound)) {
            return i;
        }

        if (bound instanceof Number && ((Number) bound).doubleValue() == Math.rint(((Number) bound).doubleValue())) {
            long off = ((Number) bound).longValue();
            long idx = i + off;
            return (int) Math.max(Math.min(idx, Integer.MAX_VALUE), Integer.MIN_VALUE + 1);
        }

        throw mongoCommandError(5397903,
            "window.documents bounds must be 'unbounded', 'current' or an integer, got: " + bound);
    }

    /** $rank/$denseRank/$documentNumber/$shift over the sorted partition. */
    @SuppressWarnings("unchecked")
    private Object rankOrShiftValue(String fn, Object arg, List<Map<String, Object>> docs, int i, Map<String, Object> sortBy) {
        switch (fn) {
            case "$documentNumber":
                return i + 1;

            case "$rank": {
                // ties (equal sortBy tuple) share the rank of their first occurrence
                int r = i;

                while (r > 0 && sortTupleEquals(docs.get(r - 1), docs.get(i), sortBy)) {
                    r--;
                }

                return r + 1;
            }

            case "$denseRank": {
                int rank = 1;

                for (int j = 1; j <= i; j++) {
                    if (!sortTupleEquals(docs.get(j - 1), docs.get(j), sortBy)) {
                        rank++;
                    }
                }

                return rank;
            }

            case "$shift": {
                if (!(arg instanceof Map)) {
                    throw mongoCommandError(5397900, "$shift requires an object with 'output', 'by' and optional 'default'");
                }

                Map<String, Object> shift = (Map<String, Object>) arg;
                Object bySpec = shift.get("by");

                if (!(bySpec instanceof Number)) {
                    throw mongoCommandError(5397900, "$shift requires an integer 'by'");
                }

                int idx = i + ((Number) bySpec).intValue();

                if (idx >= 0 && idx < docs.size()) {
                    return projectComputedValue(shift.get("output"), docs.get(idx));
                }

                // out of the partition: the default expression may not reference document fields
                Object def = shift.get("default");
                return def == null ? null : projectComputedValue(def, new HashMap<>());
            }

            default:
                throw mongoCommandError(5397901, "window function '" + fn + "' is not supported by the in-memory driver");
        }
    }

    private boolean sortTupleEquals(Map<String, Object> a, Map<String, Object> b, Map<String, Object> sortBy) {
        for (String k : sortBy.keySet()) {
            if (compareSortValues(getByPath(a, k), getByPath(b, k)) != 0) {
                return false;
            }
        }

        return true;
    }

    /** Accumulator-style window functions over the inclusive index window [lo, hi]. */
    private Object windowAccumulate(String fn, Object arg, List<Map<String, Object>> docs, int lo, int hi) {
        switch (fn) {
            case "$count": {
                return Math.max(hi - lo + 1, 0);
            }

            case "$first":
                return lo > hi ? null : projectComputedValue(arg, docs.get(lo));

            case "$last":
                return lo > hi ? null : projectComputedValue(arg, docs.get(hi));

            case "$push": {
                List<Object> values = new ArrayList<>();

                for (int j = lo; j <= hi; j++) {
                    Object value = computedValueOrMissing(arg, docs.get(j));

                    if (value != ExprPaths.MISSING) {
                        values.add(value);
                    }
                }

                return values;
            }

            case "$sum":
            case "$avg": {
                MongoNumbers.Sum sum = new MongoNumbers.Sum();

                for (int j = lo; j <= hi; j++) {
                    sum.add(projectComputedValue(arg, docs.get(j)));
                }

                return "$sum".equals(fn) ? sum.total() : sum.average();
            }

            case "$min":
            case "$max": {
                Object best = null;

                for (int j = lo; j <= hi; j++) {
                    Object v = projectComputedValue(arg, docs.get(j));

                    if (v == null) {
                        // $min/$max ignore null/missing, like their accumulator counterparts
                        continue;
                    }

                    if (best == null) {
                        best = v;
                        continue;
                    }

                    int cmp = compareSortValues(v, best);

                    if ("$min".equals(fn) ? cmp < 0 : cmp > 0) {
                        best = v;
                    }
                }

                return best;
            }

            case "$stdDevPop":
            case "$stdDevSamp": {
                List<Object> values = new ArrayList<>();

                for (int j = lo; j <= hi; j++) {
                    values.add(projectComputedValue(arg, docs.get(j)));
                }

                // non-numeric values are filtered inside the Expr helpers, per mongod semantics
                return "$stdDevPop".equals(fn) ? Expr.computeStdDevPop(values) : Expr.computeStdDevSamp(values);
            }

            case "$covariancePop":
            case "$covarianceSamp": {
                if (!(arg instanceof List) || ((List<?>) arg).size() != 2) {
                    throw mongoCommandError(5397900, fn + " requires an array of exactly two expressions");
                }

                Object xExpr = ((List<?>) arg).get(0);
                Object yExpr = ((List<?>) arg).get(1);
                List<double[]> pairs = new ArrayList<>();

                for (int j = lo; j <= hi; j++) {
                    Object x = projectComputedValue(xExpr, docs.get(j));
                    Object y = projectComputedValue(yExpr, docs.get(j));

                    if (x instanceof Number && y instanceof Number) {
                        pairs.add(new double[] {((Number) x).doubleValue(), ((Number) y).doubleValue()});
                    }
                }

                int cnt = pairs.size();

                if (cnt == 0 || ("$covarianceSamp".equals(fn) && cnt < 2)) {
                    return null;
                }

                double meanX = 0;
                double meanY = 0;

                for (double[] p : pairs) {
                    meanX += p[0];
                    meanY += p[1];
                }

                meanX /= cnt;
                meanY /= cnt;
                double sum = 0;

                for (double[] p : pairs) {
                    sum += (p[0] - meanX) * (p[1] - meanY);
                }

                return "$covariancePop".equals(fn) ? sum / cnt : sum / (cnt - 1);
            }

            case "$firstN":
            case "$lastN": {
                Map<String, Object> a = swfMapArg(fn, arg, "n", "input");
                int count = swfPositiveN(a.get("n"));
                Object input = a.get("input");
                List<Object> values = new ArrayList<>();

                if ("$firstN".equals(fn)) {
                    for (int j = lo; j <= hi && values.size() < count; j++) {
                        values.add(projectComputedValue(input, docs.get(j)));
                    }
                } else {
                    for (int j = Math.max(lo, hi - count + 1); j <= hi; j++) {
                        values.add(projectComputedValue(input, docs.get(j)));
                    }
                }

                return values;
            }

            case "$setUnion":
            case "$concatArrays": {
                ArrayAccumulator arrays = new ArrayAccumulator("$setUnion".equals(fn), null);

                for (int j = lo; j <= hi; j++) {
                    arrays.add(fn, arg, docs.get(j));
                }

                return arrays.result();
            }

            case "$minN":
            case "$maxN": {
                Map<String, Object> a = swfMapArg(fn, arg, "n", "input");
                int count = swfPositiveN(a.get("n"));
                Object input = a.get("input");
                List<Object> values = new ArrayList<>();

                for (int j = lo; j <= hi; j++) {
                    Object v = projectComputedValue(input, docs.get(j));

                    if (v != null) {
                        // like $min/$max, the N-forms ignore null and missing values
                        values.add(v);
                    }
                }

                values.sort(this::compareSortValues);

                if ("$maxN".equals(fn)) {
                    Collections.reverse(values);
                }

                return values.size() > count ? new ArrayList<>(values.subList(0, count)) : values;
            }

            case "$top":
            case "$bottom":
            case "$topN":
            case "$bottomN": {
                boolean nForm = fn.endsWith("N");
                Map<String, Object> a = nForm ? swfMapArg(fn, arg, "n", "sortBy", "output")
                                              : swfMapArg(fn, arg, "sortBy", "output");

                if (!(a.get("sortBy") instanceof Map) || ((Map<?, ?>) a.get("sortBy")).isEmpty()) {
                    throw mongoCommandError(5397900, fn + " requires a non-empty 'sortBy' object");
                }

                @SuppressWarnings("unchecked")
                Map<String, Object> opSortBy = (Map<String, Object>) a.get("sortBy");
                Object output = a.get("output");
                List<Map<String, Object>> windowDocs = new ArrayList<>();

                for (int j = lo; j <= hi; j++) {
                    windowDocs.add(docs.get(j));
                }

                // the operator sorts by its OWN sortBy spec, independent of the stage sortBy
                applySortBy(windowDocs, opSortBy);

                if (!nForm) {
                    if (windowDocs.isEmpty()) {
                        return null;
                    }

                    int idx = "$top".equals(fn) ? 0 : windowDocs.size() - 1;
                    return projectComputedValue(output, windowDocs.get(idx));
                }

                int count = swfPositiveN(a.get("n"));
                List<Object> values = new ArrayList<>();

                if ("$topN".equals(fn)) {
                    for (int j = 0; j < Math.min(count, windowDocs.size()); j++) {
                        values.add(projectComputedValue(output, windowDocs.get(j)));
                    }
                } else {
                    // bottomN: the last n documents, keeping the operator's sort order
                    for (int j = Math.max(0, windowDocs.size() - count); j < windowDocs.size(); j++) {
                        values.add(projectComputedValue(output, windowDocs.get(j)));
                    }
                }

                return values;
            }

            default:
                throw mongoCommandError(5397901, "window function '" + fn + "' is not supported by the in-memory driver");
        }
    }

    /** Validates a window-function argument object: must be a Map containing all required keys. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> swfMapArg(String fn, Object arg, String... requiredKeys) {
        if (!(arg instanceof Map)) {
            throw mongoCommandError(5397900, fn + " requires an object argument");
        }

        Map<String, Object> a = (Map<String, Object>) arg;

        for (String k : requiredKeys) {
            if (!a.containsKey(k)) {
                throw mongoCommandError(5397900, fn + " requires a '" + k + "' field");
            }
        }

        return a;
    }

    /**
     * Resolves a time unit for $derivative/$integral/range windows to its millisecond factor.
     * Calendar units (month/quarter/year) are rejected like mongod does for these operators.
     */
    private long swfUnitMillis(String unit, String context) {
        Long factor = DENSIFY_UNIT_MILLIS.get(unit);

        if (factor == null) {
            throw mongoCommandError(5397904, context + ": unit '" + unit
                + "' is not supported - only 'week', 'day', 'hour', 'minute', 'second' and 'millisecond'");
        }

        return factor;
    }

    /** $derivative/$integral (and $linearFill) need a stage sortBy over exactly one field. */
    private String swfSingleSortField(String fn, Map<String, Object> sortBy) {
        if (sortBy == null || sortBy.size() != 1) {
            throw mongoCommandError(5371801, fn + " requires a sortBy specification with exactly one field");
        }

        return sortBy.keySet().iterator().next();
    }

    /**
     * The sort-axis value of a document for $derivative/$integral: with a unit the sortBy field
     * must hold dates (value in millis), without a unit it must hold numbers.
     */
    private double swfSortAxisValue(String fn, Map<String, Object> doc, String sortField, Long unitMillis) {
        Object v = getByPath(doc, sortField);

        if (unitMillis != null) {
            if (v instanceof Date) {
                return ((Date) v).getTime();
            }

            throw mongoCommandError(5371802,
                fn + " with 'unit' requires the sortBy field to hold date values, got: " + v);
        }

        if (v instanceof Number) {
            return ((Number) v).doubleValue();
        }

        throw mongoCommandError(5371802,
            fn + " requires the sortBy field to hold numeric values (or dates with 'unit'), got: " + v);
    }

    /** Input expression value for $derivative/$integral: numeric, null/missing, or a loud error. */
    private Double swfNumericInput(String fn, Object input, Map<String, Object> doc) {
        Object v = projectComputedValue(input, doc);

        if (v == null) {
            return null;
        }

        if (v instanceof Number) {
            return ((Number) v).doubleValue();
        }

        throw mongoCommandError(5397906, fn + " requires numeric input values, got: " + v);
    }

    /**
     * $derivative: (input[hi] - input[lo]) / (sort[hi] - sort[lo]); $integral: trapezoid rule
     * over the window. With a unit the sort axis is a date measured in unit-milliseconds.
     * Windows with fewer than two documents (and null/missing inputs) yield null - except a
     * single-document $integral, which is 0 (a degenerate trapezoid has no area).
     */
    private Object derivativeOrIntegral(String fn, Object input, List<Map<String, Object>> docs,
            int lo, int hi, String sortField, Long unitMillis) {
        if (lo > hi) {
            return null;
        }

        if ("$derivative".equals(fn)) {
            if (lo == hi) {
                return null;
            }

            Double y0 = swfNumericInput(fn, input, docs.get(lo));
            Double y1 = swfNumericInput(fn, input, docs.get(hi));

            if (y0 == null || y1 == null) {
                return null;
            }

            double dx = swfSortAxisValue(fn, docs.get(hi), sortField, unitMillis)
                - swfSortAxisValue(fn, docs.get(lo), sortField, unitMillis);

            if (unitMillis != null) {
                dx /= unitMillis;
            }

            // a zero sort-distance has no defined slope
            return dx == 0 ? null : (y1 - y0) / dx;
        }

        double sum = 0;

        for (int j = lo; j < hi; j++) {
            Double ya = swfNumericInput(fn, input, docs.get(j));
            Double yb = swfNumericInput(fn, input, docs.get(j + 1));

            if (ya == null || yb == null) {
                return null;
            }

            double dx = swfSortAxisValue(fn, docs.get(j + 1), sortField, unitMillis)
                - swfSortAxisValue(fn, docs.get(j), sortField, unitMillis);

            if (unitMillis != null) {
                dx /= unitMillis;
            }

            sum += (ya + yb) / 2.0 * dx;
        }

        return sum;
    }

    /**
     * $expMovingAvg over the sorted partition: result_0 = input_0,
     * result_i = input_i * alpha + result_{i-1} * (1 - alpha); N is sugar for alpha = 2/(N+1).
     * Non-numeric inputs yield null for that document and leave the state untouched.
     */
    private void applyExpMovingAvg(Map<String, Object> a, List<Map<String, Object>> docs, String outField) {
        boolean hasN = a.containsKey("N");
        boolean hasAlpha = a.containsKey("alpha");

        if (hasN == hasAlpha) {
            throw mongoCommandError(5397900, "$expMovingAvg requires exactly one of 'N' or 'alpha'");
        }

        double alpha;

        if (hasN) {
            Object nVal = a.get("N");

            if (!(nVal instanceof Number) || ((Number) nVal).doubleValue() != Math.rint(((Number) nVal).doubleValue())
                    || ((Number) nVal).longValue() < 1) {
                throw mongoCommandError(5397900, "$expMovingAvg 'N' must be a positive integer, got: " + nVal);
            }

            alpha = 2.0 / (((Number) nVal).doubleValue() + 1.0);
        } else {
            Object alphaVal = a.get("alpha");

            if (!(alphaVal instanceof Number) || ((Number) alphaVal).doubleValue() <= 0
                    || ((Number) alphaVal).doubleValue() >= 1) {
                throw mongoCommandError(5397900, "$expMovingAvg 'alpha' must be a number between 0 and 1 exclusive, got: " + alphaVal);
            }

            alpha = ((Number) alphaVal).doubleValue();
        }

        Object input = a.get("input");
        Double state = null;

        for (Map<String, Object> doc : docs) {
            Object v = projectComputedValue(input, doc);

            if (v instanceof Number) {
                double x = ((Number) v).doubleValue();
                state = state == null ? x : x * alpha + state * (1 - alpha);
                setNestedValue(doc, outField, state);
            } else {
                setNestedValue(doc, outField, null);
            }
        }
    }

    /**
     * $linearFill: null/missing values are interpolated linearly between the surrounding
     * non-null values, proportionally to the sortBy distance (numbers, or dates via their
     * millisecond value). The sortBy values must be strictly increasing (mongod code 605001);
     * edge documents without both anchors stay null.
     */
    private void applyLinearFill(Object arg, List<Map<String, Object>> docs, String outField, Map<String, Object> sortBy) {
        if (sortBy == null || sortBy.size() != 1) {
            throw mongoCommandError(605001, "$linearFill requires a sortBy with exactly one field");
        }

        String sortField = sortBy.keySet().iterator().next();
        int n = docs.size();
        double[] xs = new double[n];
        Double[] ys = new Double[n];

        for (int i = 0; i < n; i++) {
            Object s = getByPath(docs.get(i), sortField);

            if (s instanceof Number) {
                xs[i] = ((Number) s).doubleValue();
            } else if (s instanceof Date) {
                xs[i] = ((Date) s).getTime();
            } else {
                throw mongoCommandError(605001, "$linearFill requires numeric or date sortBy values, got: " + s);
            }

            if (i > 0 && xs[i] <= xs[i - 1]) {
                throw mongoCommandError(605001, "$linearFill requires strictly increasing sortBy values");
            }

            Object v = projectComputedValue(arg, docs.get(i));

            if (v == null) {
                ys[i] = null;
            } else if (v instanceof Number) {
                ys[i] = ((Number) v).doubleValue();
            } else {
                throw mongoCommandError(5397906, "$linearFill requires numeric input values, got: " + v);
            }
        }

        int prevKnown = -1;

        for (int i = 0; i < n; i++) {
            if (ys[i] == null) {
                continue;
            }

            setNestedValue(docs.get(i), outField, ys[i]);

            if (prevKnown >= 0 && i - prevKnown > 1) {
                for (int j = prevKnown + 1; j < i; j++) {
                    double filled = ys[prevKnown]
                        + (ys[i] - ys[prevKnown]) * (xs[j] - xs[prevKnown]) / (xs[i] - xs[prevKnown]);
                    setNestedValue(docs.get(j), outField, filled);
                }
            } else if (prevKnown < 0) {
                // leading nulls without a left anchor stay null
                for (int j = 0; j < i; j++) {
                    setNestedValue(docs.get(j), outField, null);
                }
            }

            prevKnown = i;
        }

        // trailing nulls without a right anchor stay null (also covers an all-null partition)
        for (int j = Math.max(prevKnown + 1, 0); j < n; j++) {
            setNestedValue(docs.get(j), outField, null);
        }
    }

    /** the 'n' of $firstN/$lastN/$minN/$maxN/$topN/$bottomN in a window */
    private int swfPositiveN(Object nSpec) {
        return ExprArity.positiveN(nSpec instanceof Number ? nSpec : projectComputedValue(nSpec, new HashMap<>()));
    }

    // ---- shared windowing helpers ---------------------------------------------------------

    /**
     * Splits documents into partitions (encounter order preserved): by a partitionBy expression,
     * by a partitionByFields list, or a single partition when neither is given.
     */
    private List<List<Map<String, Object>>> partitionForWindowing(List<Map<String, Object>> data,
            Object partitionBy, List<Object> partitionByFields) {
        Map<Object, List<Map<String, Object>>> partitions = new LinkedHashMap<>();

        for (Map<String, Object> doc : data) {
            Object key;

            if (partitionBy != null) {
                Object value = projectComputedValue(partitionBy, doc);

                if (value instanceof List) {
                    throw mongoCommandError(14, "An expression used to partition cannot evaluate to value of type array");
                }

                key = canonPartitionValue(value);
            } else if (partitionByFields != null && !partitionByFields.isEmpty()) {
                List<Object> tuple = new ArrayList<>();

                for (Object f : partitionByFields) {
                    tuple.add(canonPartitionValue(getByPath(doc, String.valueOf(f))));
                }

                key = tuple;
            } else {
                key = Boolean.TRUE;
            }

            partitions.computeIfAbsent(key, k -> new ArrayList<>()).add(doc);
        }

        return new ArrayList<>(partitions.values());
    }

    /** Stable in-place sort by a {field: 1|-1} spec; a null/empty spec keeps the input order. */
    private void applySortBy(List<Map<String, Object>> docs, Map<String, Object> sortBy) {
        if (sortBy == null || sortBy.isEmpty()) {
            return;
        }

        docs.sort((a, b) -> {
            for (Map.Entry<String, Object> e : sortBy.entrySet()) {
                boolean descending = e.getValue() instanceof Number && ((Number) e.getValue()).intValue() < 0;
                int c = BsonOrder.compareForSort(getByPath(a, e.getKey()), getByPath(b, e.getKey()), descending, null);

                if (c != 0) {
                    return c;
                }
            }

            return 0;
        });
    }

    /** the BSON comparison order of mongod for the window functions, see {@link BsonOrder} (MOR-151) */
    private int compareSortValues(Object a, Object b) {
        return BsonOrder.compare(a, b);
    }
}
