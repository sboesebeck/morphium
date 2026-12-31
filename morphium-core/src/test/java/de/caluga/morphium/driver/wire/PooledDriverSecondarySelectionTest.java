package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;

/**
 * #625: the choice of a secondary - the latency window starts at the fastest eligible secondary, and the
 * whole selection ends within serverSelectionTimeout.
 */
@Tag("core")
public class PooledDriverSecondarySelectionTest {

    private static final String PRIMARY = "primary:27017";
    private static final String FAST = "fast:27017";
    private static final String SLOW = "slow:27017";
    private static final Duration LIMIT = Duration.ofSeconds(5);

    /** "connected" without a socket, enough for the liveness checks of borrowConnection */
    private static final class FakeLiveConnection extends SingleMongoConnection {
        private final String host;

        FakeLiveConnection(String host) {
            this.host = host;
        }

        @Override
        public boolean isConnected() {
            return true;
        }

        @Override
        public int getSourcePort() {
            return 4711;
        }

        @Override
        public String getConnectedTo() {
            return host;
        }

        @Override
        public void close() {
        }
    }

    private PooledDriver driver(String... members) {
        PooledDriver drv = new PooledDriver();
        drv.setHostSeed(members);
        drv.setReplicaSet(true);
        drv.setServerSelectionTimeout(600);
        drv.setRetriesOnNetworkError(5);
        drv.setSleepBetweenErrorRetries(20);
        drv.setLocalThreshold(15);

        for (String m : members) {
            drv.hosts.put(m, new Host(m.split(":")[0], 27017));
        }

        HelloResult hello = new HelloResult();
        hello.setWritablePrimary(true);
        hello.setMe(PRIMARY);
        hello.setHosts(List.of(members));
        drv.handleHelloResult(hello, PRIMARY);
        assertThat(drv.getPrimaryNode()).isEqualTo(PRIMARY);
        return drv;
    }

    /** the ping of a host, and the driver's fastest time as a hello would have left it */
    private void ping(PooledDriver drv, String host, long ms) throws Exception {
        drv.hosts.get(host).setPingStats(new PooledDriver.PingStats(ms, ms, ms, ms, 10, 0));
        Field f = PooledDriver.class.getDeclaredField("fastestTime");
        f.setAccessible(true);
        f.setLong(drv, Math.min(f.getLong(drv), ms));
    }

    private void pool(PooledDriver drv, String host, int connections) {
        for (int i = 0; i < connections; i++) {
            drv.hosts.get(host).getConnectionPool().add(new PooledDriver.ConnectionContainer(new FakeLiveConnection(host)));
        }
    }

    private String read(PooledDriver drv, ReadPreference rp) {
        return assertTimeoutPreemptively(LIMIT, () -> {
            MongoConnection con = drv.getReadConnection(rp);
            String host = con.getConnectedTo();
            drv.releaseConnection(con);
            return host;
        });
    }

    @Test
    public void aSecondarySlowerThanThePrimaryIsUsed() throws Exception {
        PooledDriver drv = driver(PRIMARY, FAST);
        ping(drv, PRIMARY, 1);
        ping(drv, FAST, 40);
        pool(drv, PRIMARY, 1);
        pool(drv, FAST, 1);

        assertThat(read(drv, ReadPreference.secondaryPreferred())).isEqualTo(FAST);
        assertThat(read(drv, ReadPreference.secondary())).isEqualTo(FAST);
    }

    @Test
    public void onlyTheSecondaryInsideTheWindowIsUsed() throws Exception {
        PooledDriver drv = driver(PRIMARY, SLOW, FAST);
        ping(drv, PRIMARY, 1);
        ping(drv, FAST, 20);
        ping(drv, SLOW, 100);
        pool(drv, FAST, 1);
        pool(drv, SLOW, 1);
        Set<String> used = new HashSet<>();

        for (int i = 0; i < 6; i++) {
            used.add(read(drv, ReadPreference.secondary()));
        }

        assertThat(used).containsExactly(FAST);
    }

    @Test
    public void secondariesInsideTheWindowTakeTurnsAndOneWithoutSamplesIsEligible() throws Exception {
        PooledDriver drv = driver(PRIMARY, SLOW, FAST);
        ping(drv, FAST, 20);
        pool(drv, FAST, 1);
        pool(drv, SLOW, 1);
        Set<String> used = new HashSet<>();

        for (int i = 0; i < 6; i++) {
            used.add(read(drv, ReadPreference.secondary()));
        }

        assertThat(used).containsExactlyInAnyOrder(FAST, SLOW);
    }

    @Test
    public void aDeadFastestSecondaryDoesNotHideASlowerOne() throws Exception {
        PooledDriver drv = driver(PRIMARY, FAST, SLOW);
        ping(drv, FAST, 10);
        ping(drv, SLOW, 100);
        pool(drv, PRIMARY, 1);
        pool(drv, SLOW, 1);

        for (int i = 0; i < 2; i++) {
            assertThat(read(drv, ReadPreference.secondary())).isEqualTo(SLOW);
        }
    }

    @Test
    public void withoutAReachableSecondaryTheSelectionEndsInTime() throws Exception {
        PooledDriver drv = driver(PRIMARY, FAST, SLOW);
        ping(drv, FAST, 10);
        ping(drv, SLOW, 12);
        pool(drv, PRIMARY, 1);

        long start = System.currentTimeMillis();
        assertThat(read(drv, ReadPreference.secondaryPreferred())).isEqualTo(PRIMARY);
        assertThat(System.currentTimeMillis() - start).isLessThan(1000);

        start = System.currentTimeMillis();
        assertThatThrownBy(() -> assertTimeoutPreemptively(LIMIT, () -> drv.getReadConnection(ReadPreference.secondary())))
            .isInstanceOf(MorphiumDriverException.class);
        assertThat(System.currentTimeMillis() - start).isLessThan(1200);
    }

    @Test
    public void aBusySecondaryIsNotCountedAsFailed() throws Exception {
        PooledDriver drv = driver(PRIMARY, FAST);
        drv.setServerSelectionTimeout(200);
        ping(drv, FAST, 10);

        for (int i = 0; i < 7; i++) {
            assertThatThrownBy(() -> assertTimeoutPreemptively(LIMIT, () -> drv.getReadConnection(ReadPreference.secondary())))
                .isInstanceOf(MorphiumDriverException.class);
        }

        assertThat(drv.hosts).containsKey(FAST);
        assertThat(drv.hosts.get(FAST).getFailures()).isZero();
    }

    @Test
    public void aStrictSecondaryNeverGetsThePrimary() {
        PooledDriver drv = driver(PRIMARY);
        drv.setServerSelectionTimeout(200);
        pool(drv, PRIMARY, 2);

        assertThatThrownBy(() -> assertTimeoutPreemptively(LIMIT, () -> drv.getReadConnection(ReadPreference.secondary())))
            .isInstanceOf(MorphiumDriverException.class)
            .hasMessageContaining("secondary");

        long start = System.currentTimeMillis();
        assertThat(read(drv, ReadPreference.secondaryPreferred())).isEqualTo(PRIMARY);
        assertThat(System.currentTimeMillis() - start).as("no waiting for a set without secondaries").isLessThan(150);
    }

    @Test
    public void aSecondaryDiscoveredWhileSelectingIsUsed() throws Exception {
        PooledDriver drv = driver(PRIMARY, FAST);
        drv.setServerSelectionTimeout(3000);
        drv.hosts.remove(FAST);

        Thread discovery = new Thread(() -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                return;
            }

            Host h = new Host("fast", 27017);
            h.getConnectionPool().add(new PooledDriver.ConnectionContainer(new FakeLiveConnection(FAST)));
            drv.hosts.put(FAST, h);
        });
        discovery.start();

        try {
            assertThat(read(drv, ReadPreference.secondary())).isEqualTo(FAST);
        } finally {
            discovery.join();
        }
    }
}
