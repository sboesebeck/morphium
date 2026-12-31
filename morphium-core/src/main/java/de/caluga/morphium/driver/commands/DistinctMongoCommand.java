package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;

import java.util.List;
import java.util.Map;

public class DistinctMongoCommand extends MongoCommand<DistinctMongoCommand> {
    private String key;
    private Map<String, Object> query;
    private Map<String, Object> readConcern;
    private Map<String, Object> collation;

    public DistinctMongoCommand(MongoConnection d) {
        super(d);
    }

    @Override
    public String getCommandName() {
        return "distinct";
    }

    public String getKey() {
        return key;
    }

    public DistinctMongoCommand setKey(String key) {
        this.key = key;
        return this;
    }

    public Map<String, Object> getQuery() {
        return query;
    }

    public DistinctMongoCommand setQuery(Map<String, Object> query) {
        this.query = query;
        return this;
    }

    public Map<String, Object> getReadConcern() {
        return readConcern;
    }

    public DistinctMongoCommand setReadConcern(Map<String, Object> readConcern) {
        this.readConcern = readConcern;
        return this;
    }

    public Map<String, Object> getCollation() {
        return collation;
    }

    public DistinctMongoCommand setCollation(Map<String, Object> collation) {
        this.collation = collation;
        return this;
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
    public List<Object> execute() throws MorphiumDriverException {
        MongoConnection connection = getConnection();
        if (connection == null) throw new IllegalArgumentException("you need to set the connection!");
        MorphiumDriver driver = connection.getDriver();
        // a closed connection is replaced by one for the same read preference
        ReadPreference rp = getReadPreference() != null ? getReadPreference() : connection.getEffectiveReadPreference();
        //noinspection unchecked
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.READ, RetryPolicy.forReads(connection.getDriver()),
                getCommandName() + " (" + getDb() + "." + getColl() + ")", getDb() + "." + getColl(),
                connection.getDriver().isTransactionInProgress(), () -> {
            MongoConnection con = replaceClosedConnection(
                    () -> driver.getReadConnection(rp != null ? rp : driver.getDefaultReadPreference()));
            setMetaData("server", con.getConnectedTo());
            long start = System.currentTimeMillis();
            var msg = con.sendCommand(this);
            var res = con.readSingleAnswer(msg);
            long dur = System.currentTimeMillis() - start;
            setMetaData("duration", dur);
            @SuppressWarnings("unchecked")
            List<Object> values = (List<Object>) res.get("values");
            return values;
        });
    }

    private Integer maxTimeMS;

    public Integer getMaxTimeMS() {
        return maxTimeMS;
    }

    public DistinctMongoCommand setMaxTimeMS(Integer maxTimeMS) {
        this.maxTimeMS = maxTimeMS;
        return this;
    }
}
