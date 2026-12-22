package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;

import java.util.Map;

public class ShutdownCommand extends AdminMongoCommand<ShutdownCommand> {
    private Boolean force;
    private Integer timeoutSecs;

    public ShutdownCommand(MongoConnection d) {
        super(d);

    }

    public Boolean getForce() {
        return force;
    }

    public ShutdownCommand setForce(Boolean force) {
        this.force = force;
        return this;
    }

    public Integer getTimeoutSecs() {
        return timeoutSecs;
    }

    public ShutdownCommand setTimeoutSecs(Integer timeoutSecs) {
        this.timeoutSecs = timeoutSecs;
        return this;
    }

    @Override
    public String getCommandName() {
        return "shutdown";
    }

    @Override
    public Map<String, Object> asMap() {
        var m= super.asMap();
        m.put(getCommandName(),1);
        return m;
    }


    public Map<String, Object> execute() throws MorphiumDriverException {
       int msg=executeAsync();
       return getConnection().readSingleAnswer(msg);

    }

    @Override
    public int executeAsync() throws MorphiumDriverException {
        //noinspection unchecked
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.ADMIN, RetryPolicy.forAdmin(getConnection().getDriver()),
                getCommandName() + " (" + getDb() + ")", getDb(),
                getConnection().getDriver().isTransactionInProgress(), () -> {
            MongoConnection connection = getConnection();
            //noinspection unchecked

            setMetaData("server", connection.getConnectedTo());
            long start = System.currentTimeMillis();
            var msg = connection.sendCommand(this);
            return msg;
        });
    }
}
