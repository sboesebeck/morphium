package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;

/**
 * #607: parallel writes to one document reach the secondary in the order in which the primary applied them. Before, the
 * secondary could keep an older state of the document for good.
 */
@Tag("server")
public class ReplicationWriteOrderTest {

    private static final String DB = "writeorder";
    private static final String COLL = "c";
    private static final String RS_NAME = "rsWriteOrder";
    private static final int DOCS = 600;
    private static final int THREADS = 6;

    private final List<PoppyDB> nodes = new ArrayList<>();
    private final List<SingleMongoConnectDriver> clients = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        clients.forEach(SingleMongoConnectDriver::close);

        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }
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

    private SingleMongoConnectDriver client(int port) throws Exception {
        SingleMongoConnectDriver d = new SingleMongoConnectDriver();
        d.setHostSeed("localhost:" + port);
        d.setDefaultReadPreference(ReadPreference.nearest());
        d.connect(null);
        clients.add(d);
        return d;
    }

    private static Map<Object, Object> values(PoppyDB node) throws Exception {
        Map<Object, Object> ret = new HashMap<>();

        for (Map<String, Object> doc : node.getDriver().find(DB, COLL, Doc.of(), null, null, 0, 0)) {
            ret.put(doc.get("_id"), doc.get("v"));
        }

        return ret;
    }

    @Test
    public void secondaryHasTheStateOfThePrimaryAfterParallelUpdates() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        PoppyDB primary = new PoppyDB(port1, "localhost", 50, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 50, 5);
        primary.configureReplicaSet(RS_NAME, hosts, prio);
        secondary.configureReplicaSet(RS_NAME, hosts, prio);
        start(primary, port1);
        await(primary::isPrimary, "node 1 is primary");
        start(secondary, port2);
        await(() -> secondary.getStats().get("replication") instanceof Map<?, ?> r && Boolean.TRUE.equals(r.get("initialSyncComplete")),
                "initial sync of the secondary");

        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < DOCS; i++) {
            docs.add(Doc.of("_id", i, "v", "init"));
        }

        primary.getDriver().insert(DB, COLL, docs, null);
        List<SingleMongoConnectDriver> writers = new ArrayList<>();

        for (int t = 0; t < THREADS; t++) {
            writers.add(client(port1));
        }

        ExecutorService ex = Executors.newFixedThreadPool(THREADS);
        CyclicBarrier barrier = new CyclicBarrier(THREADS);

        try {
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < THREADS; t++) {
                int thread = t;
                futures.add(ex.submit(() -> {
                    var con = writers.get(thread).getPrimaryConnection(null);

                    for (int i = 0; i < DOCS; i++) {
                        barrier.await(20, TimeUnit.SECONDS);
                        new UpdateMongoCommand(con).setDb(DB).setColl(COLL)
                                .addUpdate(Doc.of("q", Doc.of("_id", i), "u", Doc.of("$set", Doc.of("v", "t" + thread))))
                                .execute();
                    }

                    writers.get(thread).releaseConnection(con);
                    return null;
                }));
            }

            for (Future<?> f : futures) {
                f.get(120, TimeUnit.SECONDS);
            }
        } finally {
            ex.shutdownNow();
        }

        // the stream is applied in order: with the last write there, everything before it is there
        primary.getDriver().insert(DB, COLL, List.of(Doc.of("_id", "sentinel", "v", "s")), null);
        await(() -> secondary.getDriver().find(DB, COLL, Doc.of("_id", "sentinel"), null, null, 0, 0).size() == 1,
                "the last write on the secondary");

        Map<Object, Object> onPrimary = values(primary);
        Map<Object, Object> onSecondary = values(secondary);
        long differing = onPrimary.keySet().stream()
                .filter(id -> !java.util.Objects.equals(onPrimary.get(id), onSecondary.get(id))).count();
        assertEquals(onPrimary.size(), onSecondary.size());
        assertEquals(0, differing, "documents that differ between primary and secondary");
    }
}
