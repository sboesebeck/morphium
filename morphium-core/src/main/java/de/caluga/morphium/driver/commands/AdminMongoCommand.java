package de.caluga.morphium.driver.commands;

import java.util.Map;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;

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

    @Override
    public int executeAsync() throws MorphiumDriverException {
        MongoConnection connection = getConnection();
        if (connection == null) throw new IllegalArgumentException("you need to set the connection!");
        //noinspection unchecked
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.ADMIN, RetryPolicy.forAdmin(connection.getDriver()),
                getCommandName() + " (" + getDb() + ")", getDb(),
                connection.getDriver().isTransactionInProgress(), () -> {
            setMetaData("server", connection.getConnectedTo());
            //long start = System.currentTimeMillis();
            var id = connection.sendCommand(this);

            // long dur = System.currentTimeMillis() - start;
            setMetaData("duration", 0); //not waiting!
            return id;
        });
    }
}
