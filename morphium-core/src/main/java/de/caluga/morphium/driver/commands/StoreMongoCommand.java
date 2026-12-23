package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.bson.types.ObjectId;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class StoreMongoCommand extends WriteMongoCommand<StoreMongoCommand> {
    private List<Map<String, Object>> docs;
    private Boolean ordered;

    public StoreMongoCommand(MongoConnection d) {
        super(d);
    }

    public List<Map<String, Object>> getDocs() {
        return docs;
    }

    public StoreMongoCommand setDocuments(List<Map<String, Object>> docs) {
        this.docs = docs;
        return this;
    }

    /** false: the documents after a rejected one are stored, too (the write errors of the reply carry the index of each rejected document); null or true: stops at the first one */
    public StoreMongoCommand setOrdered(Boolean ordered) {
        this.ordered = ordered;
        return this;
    }

    public Boolean getOrdered() {
        return ordered;
    }

    @Override
    public Map<String, Object> execute() throws MorphiumDriverException {
        UpdateMongoCommand updateSettings = getUpdateMongoCommand();
        Map<String, Object> result = updateSettings.execute();
        // WriteMongoCommand retry logic may swap the connection on the delegated
        // command (e.g. on "not primary" or transient errors). Propagate the
        // potentially new connection back so our caller releases the right one.
        if (updateSettings.getConnection() != getConnection()) {
            setConnection(updateSettings.getConnection());
        }
        return result;
    }

    @Override
    public int executeAsync() throws MorphiumDriverException {
        UpdateMongoCommand updateSettings = getUpdateMongoCommand();
        return updateSettings.executeAsync();
    }


    private UpdateMongoCommand getUpdateMongoCommand() {
        List<Map<String, Object>> opsLst = new ArrayList<>();
        for (Map<String, Object> o : getDocs()) {
            o.putIfAbsent("_id", new ObjectId());
            Map<String, Object> up = new LinkedHashMap<>();
            up.put("q", Doc.of("_id", o.get("_id")));
            up.put("u", Doc.of("$set", o));
            up.put("upsert", true);
            up.put("multi", false);
            //up.put("arrayFilters",list of arrayfilters)
            //up.put("hint",indexInfo);
            //up.put("c",variablesDocument);
            opsLst.add(up);
        }
        UpdateMongoCommand updateSettings = new UpdateMongoCommand(getConnection()).setDb(getDb()).setColl(getColl())
                .setUpdates(opsLst).setWriteConcern(getWriteConcern()).setOrdered(ordered)
                .setRaiseOnWriteErrors(isRaiseOnWriteErrors());
        setMetaData(updateSettings.getMetaData());
        return updateSettings;
    }

    @Override
    public String getCommandName() {
        return null;
    }
}
