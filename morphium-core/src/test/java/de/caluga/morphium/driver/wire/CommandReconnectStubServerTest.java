package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.commands.ShutdownCommand;

/**
 * #661: a command whose connection has been closed takes a new one, and the borrowed counter is right
 * afterwards.
 */
@Tag("core")
@Timeout(30)
public class CommandReconnectStubServerTest {

    private ScriptedStubServer server;
    private PooledDriver driver;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        driver = new PooledDriver();
        driver.setHostSeed(List.of(server.address()));
        driver.setConnectionTimeout(1000);
        driver.setMaxWaitTime(2000);
        driver.setServerSelectionTimeout(2000);
        driver.setHeartbeatFrequency(60_000);
        driver.setRetriesOnNetworkError(3);
        driver.setSleepBetweenErrorRetries(20);
        driver.connect();
    }

    @AfterEach
    public void tearDown() throws Exception {
        driver.close();
        server.close();
    }

    private <T extends MongoCommand> void runOnClosedConnection(Function<MongoConnection, T> create, Action<T> action,
            String expected) throws Exception {
        T cmd = create.apply(driver.getPrimaryConnection(null));
        cmd.getConnection().close();

        try {
            action.run(cmd);
        } finally {
            cmd.releaseConnection();
        }

        assertThat(server.received).hasSize(1);
        assertThat(server.received.get(0)).containsKey(expected);
        assertThat(driver.getBorrowedConnections()).isEmpty();
        assertThat(driver.hosts.get(server.address()).getBorrowedConnections()).isZero();
        assertThat(driver.getDriverStats().get(DriverStatsKey.CONNECTIONS_IN_USE)).isZero();
    }

    private interface Action<T> {
        void run(T cmd) throws Exception;
    }

    private static void sendAndRead(MongoCommand<?> cmd) throws Exception {
        int id = cmd.executeAsync();
        cmd.getConnection().readSingleAnswer(id);
    }

    @Test
    public void adminCommandExecuteAsyncTakesANewConnection() throws Exception {
        runOnClosedConnection(c -> new ShutdownCommand(c).setDb("admin"), CommandReconnectStubServerTest::sendAndRead,
                "shutdown");
    }

    @Test
    public void inheritedExecuteAsyncStillTakesANewConnection() throws Exception {
        runOnClosedConnection(c -> {
            GenericCommand cmd = new GenericCommand(c);
            cmd.setDb("testdb");
            cmd.fromMap(Doc.of("ping", 1));
            cmd.setCmdData(Doc.of("ping", 1));
            return cmd;
        }, CommandReconnectStubServerTest::sendAndRead, "ping");
    }

    @Test
    public void distinctTakesANewConnection() throws Exception {
        server.answer(Doc.of("ok", (Object) 1.0, "values", List.of(1, 2)));
        runOnClosedConnection(c -> new DistinctMongoCommand(c).setKey("a").setDb("testdb").setColl("coll"), cmd -> {
            assertThat(((DistinctMongoCommand) cmd).execute()).isEqualTo(List.of(1, 2));
        }, "distinct");
    }

    @Test
    public void dropDatabaseTakesANewConnection() throws Exception {
        runOnClosedConnection(c -> new DropDatabaseMongoCommand(c).setDb("testdb"), cmd -> {
            Map<String, Object> res = ((DropDatabaseMongoCommand) cmd).execute();
            assertThat(res).containsEntry("ok", 1.0);
        }, "dropDatabase");
    }
}
