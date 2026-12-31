package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.Doc;

/**
 * #679: the heartbeat goes on while the application holds the connections of a host, without opening and
 * closing connections all the time, and without taking a busy host for a silent one.
 */
@Tag("core")
@Timeout(30)
public class PooledDriverBorrowedHeartbeatStubServerTest {

    private static final int HEARTBEAT = 50;
    /** the watchdog reseeds after 30 silent cycles */
    private static final long LONGER_THAN_THE_WATCHDOG = 50L * HEARTBEAT;

    private ScriptedStubServer server;
    private PooledDriver driver;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (driver != null) {
            driver.close();
        }

        server.close();
    }

    private void connect(int min, int max, int heartbeat) throws Exception {
        driver = new PooledDriver();
        driver.setHostSeed(List.of(server.address()));
        driver.setMinConnectionsPerHost(min);
        driver.setMaxConnectionsPerHost(max);
        driver.setConnectionTimeout(1000);
        driver.setMaxWaitTime(2000);
        driver.setServerSelectionTimeout(5000);
        driver.setMaxConnectionIdleTime(300);
        driver.setMaxConnectionLifetime(600_000);
        driver.setHeartbeatFrequency(heartbeat);
        driver.connect();
    }

    private double opened() {
        return driver.getDriverStats().get(DriverStatsKey.CONNECTIONS_OPENED);
    }

    private Host host() {
        return driver.hosts.get(server.address());
    }

    private void assertHeartbeatGoesOnWithoutChurn() throws Exception {
        // settle: the connection for the heartbeat is there, surplus ones are gone
        Thread.sleep(800);
        Host host = host();
        double opened = opened();
        int hellos = server.hellos.get();

        Thread.sleep(LONGER_THAN_THE_WATCHDOG);

        assertThat(server.hellos.get() - hellos).as("hellos over the whole time").isGreaterThan(20);
        assertThat(opened()).as("connections opened").isEqualTo(opened);
        assertThat(host()).as("no reseed").isSameAs(host);
    }

    private void ping(MongoConnection con) throws Exception {
        GenericCommand cmd = new GenericCommand(con);
        cmd.setDb("admin");
        cmd.setCmdData(Doc.of("ping", 1));
        con.readSingleAnswer(con.sendCommand(cmd));
    }

    @Test
    public void heartbeatGoesOnWhileTheOnlyConnectionIsBorrowed() throws Exception {
        connect(1, 10, HEARTBEAT);
        MongoConnection con = driver.getPrimaryConnection(null);

        assertHeartbeatGoesOnWithoutChurn();

        ping(con);
        driver.releaseConnection(con);
    }

    @Test
    public void minConnectionsZeroKeepsOneConnectionForTheHeartbeat() throws Exception {
        connect(0, 10, HEARTBEAT);

        assertHeartbeatGoesOnWithoutChurn();

        assertThat(host().getConnectionPool().size() + host().getInternalInUseConnections()).isEqualTo(1);
    }

    @Test
    public void minConnectionsZeroWithABorrowedConnection() throws Exception {
        connect(0, 10, HEARTBEAT);
        MongoConnection con = driver.getPrimaryConnection(null);

        assertHeartbeatGoesOnWithoutChurn();
        driver.releaseConnection(con);
    }

    @Test
    public void allConnectionsBorrowedIsNotSilence() throws Exception {
        connect(1, 1, HEARTBEAT);
        MongoConnection con = driver.getPrimaryConnection(null);
        Host host = host();
        double opened = opened();

        Thread.sleep(LONGER_THAN_THE_WATCHDOG);

        assertThat(host()).as("no reseed").isSameAs(host);
        assertThat(opened()).as("connections opened").isEqualTo(opened);
        ping(con);
        driver.releaseConnection(con);
        assertThat(host().getBorrowedConnections()).isZero();
    }

    @Test
    public void theWatchdogStillActsOnASilentHost() throws Exception {
        connect(1, 10, HEARTBEAT);
        MongoConnection con = driver.getPrimaryConnection(null);
        Host host = host();
        server.holdHello = new CountDownLatch(1);

        awaitNewHost(host, 6000);
        driver.releaseConnection(con);
    }

    @Test
    public void theExemptionOfBorrowedConnectionsIsBounded() throws Exception {
        connect(1, 1, 10);
        MongoConnection con = driver.getPrimaryConnection(null);
        Host host = host();
        long start = System.currentTimeMillis();

        // 300 exempt cycles, then the 30 of the watchdog
        awaitNewHost(host, 15_000);

        assertThat(System.currentTimeMillis() - start).isGreaterThan(3000);
        driver.releaseConnection(con);
    }

    private void awaitNewHost(Host old, long timeout) throws Exception {
        long until = System.currentTimeMillis() + timeout;

        while (host() == old) {
            assertThat(System.currentTimeMillis()).as("the watchdog did not reseed").isLessThan(until);
            Thread.sleep(20);
        }
    }

    @Test
    public void aWaiterGetsTheOnlyConnectionAfterTheHelloAndNoSecondOneIsOpened() throws Exception {
        connect(1, 1, HEARTBEAT);
        CountDownLatch hold = new CountDownLatch(1);
        int hellos = server.hellos.get();
        server.holdHello = hold;

        // the heartbeat now holds the only connection
        while (server.hellos.get() == hellos) {
            Thread.sleep(5);
        }

        int held = server.hellos.get();
        CompletableFuture<MongoConnection> waiter = CompletableFuture.supplyAsync(() -> driver.getPrimaryConnection(null));
        Thread.sleep(500);
        assertThat(server.hellos.get()).as("no hello of a second connection").isEqualTo(held);
        assertThat(waiter).isNotDone();

        server.holdHello = null;
        hold.countDown();
        MongoConnection con = waiter.get(1, TimeUnit.SECONDS);
        driver.releaseConnection(con);
    }
}
