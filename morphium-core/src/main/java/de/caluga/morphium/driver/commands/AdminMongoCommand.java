package de.caluga.morphium.driver.commands;

import java.util.Map;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;

/**
 * abstract class for all admin Mongo commands
 *
 * @param <T> the command type
 */
public abstract class AdminMongoCommand<T extends MongoCommand> extends MongoCommand<T> implements SingleResultCommand {
    /**
     * Creates a new AdminMongoCommand with the given connection.
     * @param d the connection
     */
    public AdminMongoCommand(MongoConnection d) {
        super(d);
    }

    @Override
    public Map<String, Object> asMap() {
        var m = super.asMap();
        m.put("$db", "admin");
        return m;
    }


    public Map<String, Object> execute() throws MorphiumDriverException {
        MongoConnection connection = getConnection();
        //noinspection unchecked

        setMetaData("server", connection.getConnectedTo());
        long start = System.currentTimeMillis();
        var msg = connection.sendCommand(this);
        var crs = connection.readSingleAnswer(msg);
        long dur = System.currentTimeMillis() - start;
        setMetaData("duration", dur);
        return crs;
    }
}
