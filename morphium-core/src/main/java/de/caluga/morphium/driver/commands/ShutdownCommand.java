package de.caluga.morphium.driver.commands;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;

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
}
