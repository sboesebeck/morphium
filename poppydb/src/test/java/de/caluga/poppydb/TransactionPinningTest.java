package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.poppydb.election.ElectionConfig;

/**
 * #602: a transaction of a pooled client, whose commands go over any connection of the pool, is committed or aborted as a whole, and a
 * replication secondary gets what the primary committed.
 */
@Tag("server")
public class TransactionPinningTest {

    private static final String DB = "txpinning";
    private static final int RUNS = 40;

    @Entity(collectionName = "txpin")
    @WriteSafety(level = SafetyLevel.BASIC)
    public static class D {
        @Id
        public String id;
        public int v;

        public D() {
        }

        public D(String id) {
            this.id = id;
        }
    }

    private final List<PoppyDB> nodes = new ArrayList<>();
    private final List<Morphium> clients = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        clients.forEach(Morphium::close);

        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }
    }

    /** One instance per node - configureReplicaSet stores the node's own priority in it. */
    private static ElectionConfig fastElections() {
        return new ElectionConfig()
                .setElectionTimeoutMinMs(2000)
                .setElectionTimeoutMaxMs(4000)
                .setHeartbeatIntervalMs(250)
                .setPriorityTakeoverEnabled(false);
    }

    private void start(PoppyDB node, int port) throws Exception {
        nodes.add(node);
        node.start();
        await(() -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        }, "server on port " + port);
    }

    private static void await(Callable<Boolean> condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, "timeout: " + what);
            Thread.sleep(20);
        }
    }

    private Morphium client(int port) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setHostSeed("localhost:" + port);
        cfg.connectionSettings().setDatabase(DB);
        cfg.connectionSettings().setMaxConnections(10).setMinConnections(5);
        // a commit must not fail because the host is loaded
        cfg.connectionSettings().setMaxWaitTime(60_000);
        Morphium m = new Morphium(cfg);
        clients.add(m);
        return m;
    }

    @Test
    public void allOrNothingWithAPooledClient() throws Exception {
        int port = TestPorts.next();
        start(new PoppyDB(port, "localhost", 50, 5), port);

        for (int readers : new int[] {0, 4}) {
            Morphium m = client(port);
            m.dropCollection(D.class);
            m.store(new D("base"));
            AtomicBoolean run = new AtomicBoolean(true);
            List<Thread> load = new ArrayList<>();
            int lost = 0, leaked = 0, half = 0;
            List<String> errors = new ArrayList<>();

            try {
                for (int i = 0; i < readers; i++) {
                    Thread t = new Thread(() -> {
                        while (run.get()) {
                            try {
                                m.createQueryFor(D.class).countAll();
                            } catch (Exception e) {
                                // only there to keep the pool busy
                            }
                        }
                    });
                    t.start();
                    load.add(t);
                }

                for (int i = 0; i < RUNS; i++) {
                    for (boolean commit : new boolean[] {true, false}) {
                        String a = (commit ? "c" : "a") + i + "-1", b = (commit ? "c" : "a") + i + "-2";

                        try {
                            m.startTransaction();
                            m.store(new D(a));
                            m.store(new D(b));

                            if (commit) {
                                m.commitTransaction();
                            } else {
                                m.abortTransaction();
                            }
                        } catch (Exception e) {
                            errors.add(e.toString());

                            try {
                                m.abortTransaction();
                            } catch (Exception ignored) {
                            }
                        }

                        long c = m.createQueryFor(D.class).f("_id").in(List.of(a, b)).countAll();
                        lost += commit && c == 0 ? 1 : 0;
                        half += c == 1 ? 1 : 0;
                        leaked += !commit && c > 0 ? 1 : 0;
                    }
                }
            } finally {
                run.set(false);

                for (Thread t : load) {
                    t.join();
                }
            }

            assertEquals("lost=0 half=0 leaked=0 errors=[]",
                    "lost=" + lost + " half=" + half + " leaked=" + leaked + " errors=" + errors.stream().limit(3).toList(),
                    "with " + readers + " readers");
        }
    }

    private static List<Object> ids(PoppyDB node) throws Exception {
        return node.getDriver().find(DB, "txpin", Doc.of(), Doc.of("_id", 1), null, 0, 0).stream().map(d -> d.get("_id")).toList();
    }

    @Test
    public void secondaryGetsTheCommittedAndAStepDownEndsTheOpenOne() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        PoppyDB primary = new PoppyDB(port1, "localhost", 50, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 50, 5);
        primary.configureReplicaSet("rsTx", hosts, prio, true, fastElections());
        secondary.configureReplicaSet("rsTx", hosts, prio, true, fastElections());
        start(primary, port1);
        start(secondary, port2);
        await(primary::isPrimary, "node 1 is primary");
        await(() -> secondary.getStats().get("replication") instanceof Map<?, ?> r && Boolean.TRUE.equals(r.get("initialSyncComplete")),
                "initial sync of the secondary");
        Morphium m = client(port1);
        m.store(new D("base"));

        m.startTransaction();
        m.store(new D("aborted"));
        m.abortTransaction();
        m.startTransaction();
        m.store(new D("committed"));
        m.commitTransaction();
        await(() -> ids(secondary).contains("committed"), "the committed document on the secondary");
        assertEquals(List.of("base", "committed"), ids(secondary));

        m.startTransaction();
        m.store(new D("open"));
        primary.getElectionManager().stepDown(30, 5, true);
        await(() -> !primary.isPrimary(), "node 1 stepped down");
        await(secondary::isPrimary, "node 2 is primary");
        PooledDriver driver = (PooledDriver) m.getDriver();
        await(() -> {
            MongoConnection con = driver.getPrimaryConnection(null);

            try {
                return con.getConnectedToPort() == port2;
            } finally {
                driver.releaseConnection(con);
            }
        }, "the driver knows the new primary");
        // the commit goes where the statements ran: that node has recorded the abort, the new primary would not know the transaction
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, driver::commitTransaction);
        assertEquals("251 [TransientTransactionError]", ((Number) e.getMongoCode()).intValue() + " " + e.getErrorLabels());
        assertEquals(List.of("base", "committed"), ids(primary));
    }
}
