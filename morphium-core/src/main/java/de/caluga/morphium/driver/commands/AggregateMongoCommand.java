package de.caluga.morphium.driver.commands;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.retry.FailurePhase;
import de.caluga.morphium.driver.wire.SingleMongoConnectionCursor;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * aggregate command
 */
public class AggregateMongoCommand extends ReadMongoCommand<AggregateMongoCommand> implements MultiResultCommand {
    private List<Map<String, Object>> pipeline;
    private Boolean explain;
    private Boolean allowDiskUse;
    private Integer maxWaitTime;
    private Boolean bypassDocumentValidation;
    private Map<String, Object> readConcern;
    private Map<String, Object> collation;
    private Object hint;
    private Map<String, Object> writeConern;
    private Map<String, Object> let;
    private Integer batchSize;
    private Map<String, Object> cursor;
    private Map<String, Object> querySettings;
    private Boolean allowPartialResults;

    /**
     * Creates a new AggregateMongoCommand with the given connection.
     * @param d the connection
     */
    public AggregateMongoCommand(MongoConnection d) {
        super(d);
    }

    /**
     * Returns the batch size for cursor results.
     * @return batch size
     */
    public Integer getBatchSize() {
        return batchSize;
    }

    /**
     * Sets the batch size for cursor results.
     * @param batchSize batch size to set
     * @return the command itself
     */
    public AggregateMongoCommand setBatchSize(Integer batchSize) {
        this.batchSize = batchSize;
        return this;
    }

    /**
     * Returns the aggregation pipeline stages.
     * @return pipeline
     */
    public List<Map<String, Object>> getPipeline() {
        return pipeline;
    }

    /**
     * Sets the aggregation pipeline stages.
     * @param pipeline pipeline to set
     * @return the command itself
     */
    public AggregateMongoCommand setPipeline(List<Map<String, Object>> pipeline) {
        this.pipeline = pipeline;
        return this;
    }

    /**
     * Returns whether explain mode is enabled.
     * @return explain flag
     */
    public Boolean getExplain() {
        return explain;
    }

    /**
     * Sets the explain mode flag.
     * @param explain explain flag to set
     * @return the command itself
     */
    public AggregateMongoCommand setExplain(Boolean explain) {
        this.explain = explain;
        return this;
    }

    /**
     * Returns whether disk use is allowed for large aggregations.
     * @return allow disk use flag
     */
    public Boolean getAllowDiskUse() {
        return allowDiskUse;
    }

    /**
     * Sets whether disk use is allowed for large aggregations.
     * @param allowDiskUse flag to set
     * @return the command itself
     */
    public AggregateMongoCommand setAllowDiskUse(Boolean allowDiskUse) {
        this.allowDiskUse = allowDiskUse;
        return this;
    }

    /**
     * Returns the maximum wait time in milliseconds.
     * @return max wait time
     */
    public Integer getMaxWaitTime() {
        return maxWaitTime;
    }

    /**
     * Sets the maximum wait time in milliseconds. It is sent as {@code maxTimeMS}, unless that is set too.
     * @param maxWaitTime wait time to set
     * @return the command itself
     */
    public AggregateMongoCommand setMaxWaitTime(Integer maxWaitTime) {
        this.maxWaitTime = maxWaitTime;
        return this;
    }

    /**
     * Returns whether document validation is bypassed.
     * @return bypass document validation flag
     */
    public Boolean getBypassDocumentValidation() {
        return bypassDocumentValidation;
    }

    /**
     * Sets whether to bypass document validation.
     * @param bypassDocumentValidation flag to set
     * @return the command itself
     */
    public AggregateMongoCommand setBypassDocumentValidation(Boolean bypassDocumentValidation) {
        this.bypassDocumentValidation = bypassDocumentValidation;
        return this;
    }

    /**
     * Returns the read concern configuration.
     * @return read concern
     */
    public Map<String, Object> getReadConcern() {
        return readConcern;
    }

    /**
     * Sets the read concern configuration.
     * @param readConcern concern to set
     * @return the command itself
     */
    public AggregateMongoCommand setReadConcern(Map<String, Object> readConcern) {
        this.readConcern = readConcern;
        return this;
    }

    /**
     * Returns the collation settings for this command.
     * @return collation
     */
    public Map<String, Object> getCollation() {
        return collation;
    }

    /**
     * Sets the collation settings for this command.
     * @param collation collation to set
     * @return the command itself
     */
    public AggregateMongoCommand setCollation(Map<String, Object> collation) {
        this.collation = collation;
        return this;
    }

    /**
     * Returns the index hint for this command.
     * @return hint
     */
    public Object getHint() {
        return hint;
    }

    /**
     * Sets the index hint for this command.
     * @param hint hint to set
     * @return the command itself
     */
    public AggregateMongoCommand setHint(Object hint) {
        this.hint = hint;
        return this;
    }

    /**
     * Returns the write concern configuration.
     * @return write concern
     */
    public Map<String, Object> getWriteConern() {
        return writeConern;
    }

    /**
     * Sets the write concern configuration.
     * @param writeConern concern to set
     * @return the command itself
     */
    public AggregateMongoCommand setWriteConern(Map<String, Object> writeConern) {
        this.writeConern = writeConern;
        return this;
    }

    /**
     * Returns the let variables map for this command.
     * @return let map
     */
    public Map<String, Object> getLet() {
        return let;
    }

    /**
     * Sets the let variables map for this command.
     * @param let map to set
     * @return the command itself
     */
    public AggregateMongoCommand setLet(Map<String, Object> let) {
        this.let = let;
        return this;
    }

    /**
     * Returns the cursor configuration map.
     * @return cursor map
     */
    public Map<String, Object> getCursor() {
        return cursor;
    }

    /**
     * Sets the cursor configuration map.
     * @param cursor map to set
     * @return the command itself
     */
    public AggregateMongoCommand setCursor(Map<String, Object> cursor) {
        this.cursor = cursor;
        return this;
    }


    /**
     * MongoDB 9.0 query settings of this execution (indexHints, reject, maxTimeMS, ...), sent as they are; older servers refuse the field.
     */
    public Map<String, Object> getQuerySettings() {
        return querySettings;
    }

    public AggregateMongoCommand setQuerySettings(Map<String, Object> querySettings) {
        this.querySettings = querySettings;
        return this;
    }

    /**
     * Behind a mongos: return what the reachable shards have, see {@code MorphiumCursor.isPartialResultsReturned()}. Not sent while null.
     */
    public Boolean getAllowPartialResults() {
        return allowPartialResults;
    }

    public AggregateMongoCommand setAllowPartialResults(Boolean allowPartialResults) {
        this.allowPartialResults = allowPartialResults;
        return this;
    }

    /** Where a pipeline writes to; {@code db} is null if the stage names none. */
    public record WriteTarget(String db, String coll) {
    }

    /** @return the target of the last stage if it is {@code $out} or {@code $merge}, else null */
    public static WriteTarget writeTargetOf(List<Map<String, Object>> pipeline) {
        if (pipeline == null || pipeline.isEmpty()) {
            return null;
        }

        Map<String, Object> last = pipeline.get(pipeline.size() - 1);

        if (last == null) {
            return null;
        }

        Object spec = last.get("$out");

        if (spec == null) {
            Object merge = last.get("$merge");
            spec = merge instanceof Map<?, ?> m ? m.get("into") : merge;
        }

        if (spec instanceof String coll) {
            return new WriteTarget(null, coll);
        }

        if (spec instanceof Map<?, ?> m && m.get("coll") instanceof String coll) {
            return new WriteTarget(m.get("db") instanceof String db ? db : null, coll);
        }

        return null;
    }

    /** #687: the server answers ok:1 to a write concern it could not satisfy, the result is written then. */
    @Override
    protected void checkFirstReply(MorphiumDriver driver, MorphiumCursor cursor) throws MorphiumDriverException {
        if (!(cursor instanceof SingleMongoConnectionCursor wire) || wire.getWriteConcernErrorReply() == null
                || !(wire.getWriteConcernErrorReply().get("writeConcernError") instanceof Map<?, ?> error)) {
            return;
        }

        WriteTarget target = writeTargetOf(getPipeline());
        String db = target != null && target.db() != null ? target.db() : getDb();
        String coll = target != null ? target.coll() : getColl();
        driver.incrementDriverStat(MorphiumDriver.DriverStatsKey.WRITE_CONCERN_ERRORS);
        WriteConcernNotSatisfiedException e = new WriteConcernNotSatisfiedException("The aggregation into " + db + "." + coll
                + " WAS APPLIED but the write concern was not satisfied: " + error.get("errmsg") + " (code " + error.get("code") + ")");
        e.setMongoCode(error.get("code"));
        e.setDb(db);
        e.setCollection(coll);
        e.setWriteResult(wire.getWriteConcernErrorReply());
        e.setFailurePhase(FailurePhase.POST_REPLY);
        throw e;
    }

    /** {@code $merge} writes, also into existing documents; with explain nothing is written. */
    @Override
    protected boolean writesData() {
        // $out replaces its target, a second run leaves the same result: it stays retried like a read
        return !Boolean.TRUE.equals(getExplain()) && getPipeline() != null
               && getPipeline().stream().anyMatch(s -> s != null && s.containsKey("$merge"));
    }

    @Override
    public Map<String, Object> asMap() {
        var doc = super.asMap();
        doc.putIfAbsent("cursor", new Doc());
        // mongod refuses the name (40415), the server limit is maxTimeMS
        Object maxWait = doc.remove("maxWaitTime");

        if (maxWait != null) {
            doc.putIfAbsent("maxTimeMS", maxWait);
        }

        // the field is misspelled, and so are its public accessors; mongod refuses the name (40415)
        if (doc.remove("writeConern") != null) {
            doc.put("writeConcern", getWriteConern());
        }
        if (getBatchSize() != null) {
            @SuppressWarnings("unchecked")
            Map<String, Object> cursorBatch = (Map<String, Object>) doc.get("cursor");
            cursorBatch.put("batchSize", getBatchSize());
            doc.remove("batchSize");
        } else {
            @SuppressWarnings("unchecked")
            Map<String, Object> cursorDefault = (Map<String, Object>) doc.get("cursor");
            cursorDefault.put("batchSize", getConnection().getDriver().getDefaultBatchSize());
        }
        return doc;
    }

    @Override
    public String getCommandName() {
        return "aggregate";
    }

    /**
     * Executes this command in explain mode with the given verbosity.
     * @param verbosity verbosity level
     * @return explain result
     * @throws MorphiumDriverException in case of error
     */
    public Map<String,Object> explain(ExplainVerbosity verbosity) throws MorphiumDriverException{
        ExplainCommand explainCommand = new ExplainCommand(getConnection());
        explainCommand.setVerbosity(verbosity);
        var m=asMap();
        m.remove("$db");
        m.remove("coll");
        // mongod refuses both inside the explained command (code 9), and nothing is written
        m.remove("explain");
        m.remove("writeConcern");
        explainCommand.setCommand(m);
        explainCommand.setDb(getDb()).setColl(getColl());
        int msg=explainCommand.executeAsync();
        return explainCommand.getConnection().readSingleAnswer(msg);

    }
    @Override
    public AggregateMongoCommand fromMap(Map<String, Object> m) {
        super.fromMap(m);
        if (m.get("writeConcern") instanceof Map<?, ?>) {
            //noinspection unchecked
            setWriteConern((Map<String, Object>) m.get("writeConcern"));
        }
        if (m.containsKey("cursor")){
            batchSize= (Integer) ((Map)m.get("cursor")).get("batchSize");
        }
        return this;
    }

    private Integer maxTimeMS;

    public Integer getMaxTimeMS() {
        return maxTimeMS;
    }

    public AggregateMongoCommand setMaxTimeMS(Integer maxTimeMS) {
        this.maxTimeMS = maxTimeMS;
        return this;
    }
}
