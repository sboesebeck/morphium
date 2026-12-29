package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Field;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.ClearCollectionCommand;
import de.caluga.morphium.driver.commands.CurrentOpCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;

/**
 * GitHub #617: borrowed connections are told apart by the connection itself, not by the local port,
 * which connections to different hosts may share. No server needed: the pools hold fake connections.
 */
@Tag("core")
@Timeout(30)
public class PooledDriverConnectionIdentityTest {
    private static final String A = "nodea:27017";
    private static final String B = "nodeb:27017";
    private static final int SAME_PORT = 50000;

    private PooledDriver driver;
    private Host hostA;
    private Host hostB;
    private FakeConnection conA;
    private FakeConnection conB;

    /** Behaves like a SingleMongoConnection towards the driver: close() reports back to it. */
    private class FakeConnection extends SingleMongoConnection {
        private final String host;
        private volatile boolean connected = true;

        FakeConnection(String host) {
            this.host = host;
        }

        @Override
        public String getConnectedTo() {
            return host + ":27017";
        }

        @Override
        public String getConnectedToHost() {
            return host;
        }

        @Override
        public int getConnectedToPort() {
            return 27017;
        }

        @Override
        public int getSourcePort() {
            return SAME_PORT;
        }

        @Override
        public boolean isConnected() {
            return connected;
        }

        @Override
        public void close() {
            connected = false;
            driver.closeConnection(this);
        }
    }

    @BeforeEach
    public void setUp() throws Exception {
        driver = new PooledDriver();
        driver.setHostSeed(List.of(A, B));
        driver.setServerSelectionTimeout(500);
        driver.setIdleProbeAfterMs(Long.MAX_VALUE);
        Field running = PooledDriver.class.getDeclaredField("running");
        running.setAccessible(true);
        running.set(driver, true);
        hostA = new Host("nodea", 27017);
        hostB = new Host("nodeb", 27017);
        driver.hosts.put(A, hostA);
        driver.hosts.put(B, hostB);
        conA = new FakeConnection("nodea");
        conB = new FakeConnection("nodeb");
        hostA.getConnectionPool().add(new PooledDriver.ConnectionContainer(conA));
        hostB.getConnectionPool().add(new PooledDriver.ConnectionContainer(conB));
    }

    @AfterEach
    public void tearDown() {
        driver.close();
    }

    private void borrowBoth() throws Exception {
        assertThat(driver.borrowConnection(A)).isSameAs(conA);
        assertThat(driver.borrowConnection(B)).isSameAs(conB);
    }

    private void assertNoDrift() {
        assertThat(driver.getConnectionPoolDetails())
        .containsEntry(A + ".COUNTER_DRIFT", 0)
        .containsEntry(B + ".COUNTER_DRIFT", 0);
    }

    private List<Object> borrowed() {
        return driver.getBorrowedConnections().values().stream().<Object>map(PooledDriver.ConnectionContainer::getCon).toList();
    }

    private static List<Object> pooled(Host host) {
        return host.getConnectionPool().stream().<Object>map(PooledDriver.ConnectionContainer::getCon).toList();
    }

    @Test
    public void twoConnectionsWithTheSameLocalPortAreTrackedAndReleasedIndependently() throws Exception {
        borrowBoth();

        assertThat(driver.getBorrowedConnections()).hasSize(2);
        assertThat(hostA.getBorrowedConnections()).isEqualTo(1);
        assertThat(hostB.getBorrowedConnections()).isEqualTo(1);
        assertNoDrift();

        driver.releaseConnection(conA);

        assertThat(pooled(hostA)).containsExactly(conA);
        assertThat(pooled(hostB)).isEmpty();
        assertThat(hostA.getBorrowedConnections()).isZero();
        assertThat(hostB.getBorrowedConnections()).isEqualTo(1);
        assertNoDrift();

        driver.releaseConnection(conB);

        assertThat(pooled(hostA)).containsExactly(conA);
        assertThat(pooled(hostB)).containsExactly(conB);
        assertThat(hostB.getBorrowedConnections()).isZero();
        assertThat(driver.getBorrowedConnections()).isEmpty();
        assertNoDrift();
    }

    @Test
    public void closingABorrowedConnectionCountsItOffExactlyOnce() throws Exception {
        borrowBoth();

        conA.close();
        driver.releaseConnection(conA);

        assertThat(hostA.getBorrowedConnections()).isZero();
        assertThat(hostB.getBorrowedConnections()).isEqualTo(1);
        assertThat(pooled(hostA)).isEmpty();
        assertThat(borrowed()).containsExactly(conB);
        assertNoDrift();
    }

    @Test
    public void removingAHostKeepsTheOtherHostsBorrowedConnection() throws Exception {
        borrowBoth();

        // the primary A does not list B any more
        driver.handleHelloResult(HelloResult.fromMsg(Doc.of("ok", (Object) 1.0, "isWritablePrimary", true,
                                 "hosts", List.of(A), "primary", A, "me", A)), A);

        assertThat(driver.hosts).containsOnlyKeys(A);
        assertThat(borrowed()).containsExactly(conA);
        assertThat(hostA.getBorrowedConnections()).isEqualTo(1);
        assertThat(hostB.getBorrowedConnections()).isZero();

        driver.releaseConnection(conA);

        assertThat(pooled(hostA)).containsExactly(conA);
        assertThat(hostA.getBorrowedConnections()).isZero();
    }

    @Test
    public void releaseAfterTheHostWasCreatedAgainLeavesTheNewCounterAlone() throws Exception {
        borrowBoth();
        Host again = new Host("nodeb", 27017);
        driver.hosts.put(B, again);

        driver.releaseConnection(conB);

        assertThat(again.getBorrowedConnections()).isZero();
        assertThat(hostB.getBorrowedConnections()).isZero();
    }

    /** the command swaps its connection after "not primary" and fails on the new one: nothing stays borrowed */
    @Test
    public void storeAndClearFailingAfterTheSwapGiveTheNewConnectionBack() throws Exception {
        try (ScriptedStubServer server = new ScriptedStubServer()) {
            PooledDriver drv = new PooledDriver();

            try {
                drv.setHostSeed(List.of(server.address()));
                drv.setConnectionTimeout(2000);
                drv.setServerSelectionTimeout(5000);
                drv.setHeartbeatFrequency(100);
                drv.setSleepBetweenErrorRetries(10);
                drv.connect();

                server.answer(ScriptedStubServer.error(10107), ScriptedStubServer.error(2));
                StoreMongoCommand store = new StoreMongoCommand(drv.getPrimaryConnection(null)).setDb("testdb").setColl("coll")
                .setDocuments(List.of(Doc.of("_id", 1)));
                assertThatThrownBy(store::execute).isInstanceOf(MorphiumDriverException.class);
                store.releaseConnection();
                assertThat(drv.getBorrowedConnections()).isEmpty();

                server.answer(ScriptedStubServer.error(10107), ScriptedStubServer.error(2));
                ClearCollectionCommand clear = new ClearCollectionCommand(drv.getPrimaryConnection(null));
                clear.setDb("testdb").setColl("coll");
                assertThatThrownBy(clear::doClear).isInstanceOf(MorphiumDriverException.class);
                clear.releaseConnection();
                assertThat(drv.getBorrowedConnections()).isEmpty();

                new CurrentOpCommand(drv).setDb("admin").setColl("admin").executeAsync();
                assertThat(drv.getBorrowedConnections()).isEmpty();
            } finally {
                drv.close();
            }
        }
    }
}
