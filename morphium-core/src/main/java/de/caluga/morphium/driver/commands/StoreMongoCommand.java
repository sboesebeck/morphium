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
        try {
            return updateSettings.execute();
        } finally {
            adoptConnectionOf(updateSettings);
        }
    }

    @Override
    public int executeAsync() throws MorphiumDriverException {
        UpdateMongoCommand updateSettings = getUpdateMongoCommand();

        try {
            return updateSettings.executeAsync();
        } finally {
            adoptConnectionOf(updateSettings);
        }
    }

    /**
     * The retry logic may swap the connection on the delegated command (e.g. on "not primary" or
     * transient errors). Take over the one it holds now, also after an error, so that our caller
     * releases the right one.
     */
    private void adoptConnectionOf(UpdateMongoCommand delegate) {
        if (delegate.getConnection() != getConnection()) {
            setConnection(delegate.getConnection());
        }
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
        updateSettings.setRetryNetworkErrors(isRetryNetworkErrors());
        setMetaData(updateSettings.getMetaData());
        return updateSettings;
    }

    @Override
    public String getCommandName() {
        return null;
    }
}
