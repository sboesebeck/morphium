package de.caluga.morphium.driver.commands;

import java.util.Map;
import org.slf4j.LoggerFactory;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;

public class DropDatabaseMongoCommand extends MongoCommand<DropDatabaseMongoCommand> implements SingleResultCommand {
    private Map<String, Object> writeConcern;

    public DropDatabaseMongoCommand(MongoConnection d) {
        super(d);
    }

    @Override
    public DropDatabaseMongoCommand setColl(String coll) {
        LoggerFactory.getLogger(DropDatabaseMongoCommand.class).warn("Cannot set collection on DB command");
        return this;
    }

    @Override
    public String getCommandName() {
        return "dropDatabase";
    }

    @Override
    public Map<String, Object> asMap() {
        var m = super.asMap();
        m.put(getCommandName(), 1);
        return m;
    }

    @Override
    public Map<String, Object> execute() throws MorphiumDriverException {
        MongoConnection connection = getConnection();
        if (connection == null) throw new IllegalArgumentException("you need to set the connection!");
        MorphiumDriver driver = connection.getDriver();
        //noinspection unchecked
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.ADMIN, RetryPolicy.forAdmin(connection.getDriver()),
                getCommandName() + " (" + getDb() + ")", getDb(),
                connection.getDriver().isTransactionInProgress(), () -> {
            MongoConnection con = replaceClosedConnection(() -> driver.getPrimaryConnection(null));
            setMetaData("server", con.getConnectedTo());
            long start = System.currentTimeMillis();
            var msg = con.sendCommand(this);
            var crs = con.readSingleAnswer(msg);
            long dur = System.currentTimeMillis() - start;
            setMetaData("duration", dur);
            return crs;
        });
    }
}
