package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.List;
import java.util.Map;

public class FindAndModifyMongoCommand extends WriteMongoCommand<FindAndModifyMongoCommand> {
    private Map<String, Object> query;
    private Map<String, Object> sort;
    private boolean remove;
    private Map<String, Object> update;
    private List<Map<String, Object>> pipeline;
    private boolean newFlag;
    private boolean upsert;
    private Map<String, Object> fields;
    private boolean bypassDocumentValidation;
    private Map<String, Object> collation;
    private Object hint;
    private Map<String, Object> let;
    private List<Map<String, Object>> arrayFilters;
    private Integer maxTimeMS;

    public FindAndModifyMongoCommand(MongoConnection d) {
        super(d);
    }

    public Map<String, Object> getQuery() {
        return query;
    }

    public FindAndModifyMongoCommand setQuery(Map<String, Object> query) {
        this.query = query;
        return this;
    }

    public Map<String, Object> getSort() {
        return sort;
    }

    public FindAndModifyMongoCommand setSort(Map<String, Object> sort) {
        this.sort = sort;
        return this;
    }

    public boolean isRemove() {
        return remove;
    }

    public FindAndModifyMongoCommand setRemove(boolean remove) {
        this.remove = remove;
        return this;
    }

    public Map<String, Object> getUpdate() {
        return update;
    }

    public FindAndModifyMongoCommand setUpdate(Map<String, Object> update) {
        this.update = update;
        return this;
    }

    /** the stages of a pipeline-style update, or null */
    public List<Map<String, Object>> getPipeline() {
        return pipeline;
    }

    /**
     * A pipeline-style update (MongoDB 4.2): the stages ({@code $set}, {@code $unset}, {@code $project}, {@code $addFields}, {@code $replaceRoot},
     * {@code $replaceWith}) turn the matched document into the new one. On the wire it is the {@code update} of the command, which is an array then: use it
     * instead of {@link #setUpdate(Map)}, not together with it.
     */
    public FindAndModifyMongoCommand setPipeline(List<Map<String, Object>> pipeline) {
        this.pipeline = pipeline;
        return this;
    }

    public boolean isNewFlag() {
        return newFlag;
    }

    public FindAndModifyMongoCommand setNewFlag(boolean newFlag) {
        this.newFlag = newFlag;
        return this;
    }

    public boolean isUpsert() {
        return upsert;
    }

    public FindAndModifyMongoCommand setUpsert(boolean upsert) {
        this.upsert = upsert;
        return this;
    }

    public Map<String, Object> getFields() {
        return fields;
    }

    public FindAndModifyMongoCommand setFields(Map<String, Object> fields) {
        this.fields = fields;
        return this;
    }

    public boolean isBypassDocumentValidation() {
        return bypassDocumentValidation;
    }

    public FindAndModifyMongoCommand setBypassDocumentValidation(boolean bypassDocumentValidation) {
        this.bypassDocumentValidation = bypassDocumentValidation;
        return this;
    }

    public List<Map<String, Object>> getArrayFilters() {
        return arrayFilters;
    }

    /** the {@code arrayFilters} of the update, for {@code $[<identifier>]} paths; findAndModify supports them since MongoDB 3.6 */
    public FindAndModifyMongoCommand setArrayFilters(List<Map<String, Object>> arrayFilters) {
        this.arrayFilters = arrayFilters;
        return this;
    }

    public Integer getMaxTimeMS() {
        return maxTimeMS;
    }

    /** the server aborts the command after this many milliseconds (the InMemoryDriver ignores it) */
    public FindAndModifyMongoCommand setMaxTimeMS(Integer maxTimeMS) {
        this.maxTimeMS = maxTimeMS;
        return this;
    }

    public Map<String, Object> getCollation() {
        return collation;
    }

    public FindAndModifyMongoCommand setCollation(Map<String, Object> collation) {
        this.collation = collation;
        return this;
    }

    public Object getHint() {
        return hint;
    }

    public FindAndModifyMongoCommand setHint(Object hint) {
        this.hint = hint;
        return this;
    }

    public Map<String, Object> getLet() {
        return let;
    }

    public FindAndModifyMongoCommand setLet(Map<String, Object> let) {
        this.let = let;
        return this;
    }

    @Override
    public String getCommandName() {
        return "findAndModify";
    }

    /** As for every command, but a pipeline is sent as the {@code update} of the command: mongod knows no field named {@code pipeline} here. */
    @Override
    public Map<String, Object> asMap() {
        if (pipeline != null && update != null) {
            throw new IllegalStateException("findAndModify: an update document and a pipeline are exclusive, set one of them");
        }

        Map<String, Object> map = super.asMap();

        if (pipeline != null) {
            map.remove("pipeline");
            map.put("update", pipeline);
        }

        return map;
    }

    /** The counterpart of {@link #asMap()}: an {@code update} that is an array is the pipeline of the command. */
    @Override
    public FindAndModifyMongoCommand fromMap(Map<String, Object> m) {
        if (m.get("update") instanceof List<?> stages) {
            Map<String, Object> copy = new java.util.LinkedHashMap<>(m);
            copy.remove("update");
            copy.put("pipeline", stages);
            return super.fromMap(copy);
        }

        return super.fromMap(m);
    }

    public Map<String,Object> explain(ExplainVerbosity verbosity) throws MorphiumDriverException{
        ExplainCommand explainCommand = new ExplainCommand(getConnection());
        explainCommand.setVerbosity(verbosity);
        var m=asMap();
        m.remove("$db");
        m.remove("coll");
        explainCommand.setCommand(m);
        explainCommand.setDb(getDb()).setColl(getColl());
        int msg=explainCommand.executeAsync();
        return explainCommand.getConnection().readSingleAnswer(msg);

    }

    /**
     * Runs the command and returns the matched or modified document ({@code value} of the reply), {@code null} if there is none. Use
     * {@link #executeReply()} for the {@code lastErrorObject}, which tells whether an existing document was updated or one was inserted.
     */
    @Override
    public Map<String, Object> execute() throws MorphiumDriverException {
        @SuppressWarnings("unchecked")
        Map<String, Object> value = (Map<String, Object>) executeReply().get("value");
        return value;
    }

    /**
     * Runs the command and returns the whole reply: {@code value} (the document, or {@code null}) and {@code lastErrorObject} with {@code updatedExisting},
     * {@code n} and, if the upsert inserted a document, {@code upserted} (its {@code _id}). A {@code writeErrors} entry in the reply is thrown as in
     * {@link #execute()}.
     */
    public Map<String, Object> executeReply() throws MorphiumDriverException {
        return super.execute();
    }
}
