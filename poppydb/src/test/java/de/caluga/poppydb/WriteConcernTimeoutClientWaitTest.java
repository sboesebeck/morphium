package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;

/**
 * #596: a {@code @WriteSafety} timeout longer than maxWaitTime has to reach the caller as the server's
 * write concern error, not as a lost reply.
 */
@Tag("server")
public class WriteConcernTimeoutClientWaitTest {

    @NoCache
    @Entity(collectionName = "wtimeout_docs")
    @WriteSafety(level = SafetyLevel.WAIT_FOR_ALL_SLAVES, timeout = 3000)
    public static class Waited {
        @Id
        public MorphiumId id;
        public String value;

        public Waited() {
        }

        public Waited(String value) {
            this.value = value;
        }
    }

    @Test
    @Timeout(180)
    public void pausedSecondaryYieldsWriteConcernErrorAfterWtimeout() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        PoppyDB primary = new PoppyDB(port1, "localhost", 20, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 20, 5);
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        primary.configureReplicaSet("rsWtimeout", hosts, prio);
        secondary.configureReplicaSet("rsWtimeout", hosts, prio);
        Morphium writer = null;
        ReplicationManager rm = null;

        try {
            start(primary, port1);
            waitUntil(primary::isPrimary, "node1 must become primary");
            start(secondary, port2);
            waitUntil(() -> secondary.getReplicationManagerForTest() != null
                      && secondary.getReplicationManagerForTest().isInitialSyncComplete(), "secondary must sync");
            rm = secondary.getReplicationManagerForTest();

            MorphiumConfig cfg = new MorphiumConfig();
            cfg.clusterSettings().setHostSeed(hosts);
            cfg.connectionSettings().setDatabase("wtimeoutwait");
            cfg.cacheSettings().setBufferedWritesEnabled(false);
            writer = new Morphium(cfg);
            Morphium m = writer;
            waitUntil(() -> m.getDriver().getNumReachableHosts() == 2, "driver must see both nodes");
            // both members acknowledge while replication runs
            writer.store(new Waited("replicated"));

            rm.pauseReplicationForTest();
            Throwable thrown = catchThrowable(() -> m.store(new Waited("not replicated")));

            assertThat(thrown).isInstanceOf(WriteConcernNotSatisfiedException.class);
            assertThat(((WriteConcernNotSatisfiedException) thrown).getMongoCode()).isEqualTo(64);
        } finally {
            if (rm != null) {
                rm.resumeReplicationForTest();
            }
            if (writer != null) {
                writer.close();
            }
            secondary.shutdown();
            primary.shutdown();
        }
    }

    private static void start(PoppyDB server, int port) throws Exception {
        server.start();
        waitUntil(() -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        }, "server must listen on " + port);
    }

    private static void waitUntil(java.util.function.BooleanSupplier condition, String message) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as(message).isLessThan(deadline);
            Thread.sleep(50);
        }
    }
}
