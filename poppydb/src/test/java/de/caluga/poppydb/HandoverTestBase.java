package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.election.ElectionConfig;

/** #715: nodes, wire connections and load writers of the primary handover tests. */
abstract class HandoverTestBase {

    static final String DB = "handover";
    static final String COLL = "docs";
    private static final AtomicInteger MSG_ID = new AtomicInteger(1);

    final List<Node> nodes = new ArrayList<>();
    private final List<Writer> writers = new ArrayList<>();
    private final List<Integer> ports = new ArrayList<>();

    @TempDir
    Path dumps;

    /** a node whose dump can be slowed down */
    static class Node extends PoppyDB {
        final int port;
        volatile long dumpDelayMs;
        volatile boolean dumping;
        volatile boolean dumped;

        Node(int port) {
            super(port, "localhost", 100, 5);
            this.port = port;
        }

        @Override
        int writeDumpFiles() throws IOException {
            dumping = true;

            try {
                Thread.sleep(dumpDelayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            try {
                return super.writeDumpFiles();
            } finally {
                dumped = true;
            }
        }
    }

    @AfterEach
    void tearDown() {
        writers.forEach(w -> w.stop = true);
        writers.forEach(w -> {
            try {
                w.join(40_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });

        for (Node node : nodes) {
            node.dumpDelayMs = 0;
        }

        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }
    }

    /** starts a set of n members and waits until node 0 leads and all others have synced and report */
    List<Node> startSet(String rsName, int n) throws Exception {
        return startSet(rsName, n, config());
    }

    /** for tests that set up a node differently */
    void beforeStart(Node node) {
    }

    ElectionConfig config() {
        return new ElectionConfig()
                .setElectionTimeoutMinMs(800)
                .setElectionTimeoutMaxMs(1600)
                .setHeartbeatIntervalMs(150)
                .setLeaderLeaseTimeoutMs(4000)
                .setPriorityTakeoverEnabled(false);
    }

    List<Node> startSet(String rsName, int n, ElectionConfig config) throws Exception {
        for (int i = 0; i < n; i++) {
            ports.add(TestPorts.next());
        }

        List<String> hosts = ports.stream().map(p -> "localhost:" + p).toList();
        Map<String, Integer> prio = new java.util.HashMap<>();

        for (int i = 0; i < n; i++) {
            prio.put(hosts.get(i), i == 0 ? 100 : 50 - i * 10);
        }

        for (int i = 0; i < n; i++) {
            Node node = new Node(ports.get(i));
            node.configureReplicaSet(rsName, hosts, prio, true, config);
            File dir = dumps.resolve("node" + i).toFile();
            dir.mkdirs();
            node.setDumpDirectory(dir);
            beforeStart(node);
            nodes.add(node);
            node.start();
        }

        await("node 0 leads and all secondaries report", () -> {
            Node first = nodes.get(0);
            return first.isPrimary() && first.getReplicationCoordinator() != null
                    && first.getReplicationCoordinator().getActiveSecondaryCount() == n - 1
                    && nodes.stream().skip(1).allMatch(HandoverTestBase::synced);
        });
        return nodes;
    }

    static boolean synced(PoppyDB node) {
        ReplicationManager rm = node.getReplicationManagerForTest();
        return rm != null && rm.isInitialSyncComplete();
    }

    static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, "timed out: " + what);
            Thread.sleep(10);
        }
    }

    static long millisSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    Node newPrimary(Node old) throws Exception {
        await("a new primary", () -> nodes.stream().anyMatch(n -> n != old && n.isPrimary()));
        return nodes.stream().filter(n -> n != old && n.isPrimary()).findFirst().orElseThrow();
    }

    static Set<String> ids(PoppyDB node) throws Exception {
        Set<String> ids = ConcurrentHashMap.newKeySet();
        node.getDriver().find(DB, COLL, Doc.of(), null, null, 0, 0).forEach(d -> ids.add(String.valueOf(d.get("_id"))));
        return ids;
    }

    static void assertNoneMissing(Set<String> acknowledged, PoppyDB node) throws Exception {
        List<String> missing = new ArrayList<>(acknowledged);
        missing.removeAll(ids(node));
        assertEquals(0, missing.size(), "acknowledged writes missing of " + acknowledged.size());
    }

    static final class Conn implements AutoCloseable {
        private final Socket sock = new Socket();

        Conn(int port) throws IOException {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(30_000);
        }

        void send(Map<String, Object> cmd) throws Exception {
            OpMsg msg = new OpMsg();
            msg.setMessageId(MSG_ID.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
        }

        Map<String, Object> read() throws Exception {
            var reply = (OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream());

            if (reply == null) {
                throw new IOException("connection closed");
            }

            return reply.getFirstDoc();
        }

        Map<String, Object> command(Map<String, Object> cmd) throws Exception {
            send(cmd);
            return read();
        }

        @Override
        public void close() throws IOException {
            sock.close();
        }
    }

    static Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Conn c = new Conn(port)) {
            return c.command(cmd);
        }
    }

    static CompletableFuture<Map<String, Object>> commandAsync(int port, Map<String, Object> cmd) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return command(port, cmd);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }, r -> new Thread(r).start());
    }

    static Map<String, Object> insert(String id, Object w) {
        return Doc.of("insert", COLL, "documents", List.of(Doc.of("_id", id)), "$db", DB,
                "writeConcern", Doc.of("w", w, "wtimeout", 20_000));
    }

    static boolean ok(Map<String, Object> reply) {
        return reply.get("ok") instanceof Number n && n.doubleValue() == 1.0 && !reply.containsKey("writeErrors");
    }

    static int code(Map<String, Object> reply) {
        return reply.get("code") instanceof Number n ? n.intValue() : 0;
    }

    /**
     * Writes until stopped, following the primary. With a session it increments one counter with retryable writes and repeats
     * an operation only after it was refused as not primary.
     */
    final class Writer extends Thread {
        private final String name;
        private final Object w;
        private final UUID lsid;
        final Set<String> acknowledged = ConcurrentHashMap.newKeySet();
        final AtomicInteger applied = new AtomicInteger();
        final AtomicInteger unknown = new AtomicInteger();
        final AtomicInteger concernErrors = new AtomicInteger();
        final AtomicInteger refused = new AtomicInteger();
        volatile boolean stop;

        private Writer(String name, Object w, boolean counter) {
            this.name = name;
            this.w = w;
            this.lsid = counter ? UUID.randomUUID() : null;
        }

        @Override
        public void run() {
            Conn conn = null;
            long txn = 1;
            int i = 0;

            while (!stop) {
                Map<String, Object> cmd;
                String id = name + "-" + i;

                if (lsid == null) {
                    cmd = insert(id, w);
                } else {
                    cmd = Doc.of("update", "counters", "updates",
                            List.of(Doc.of("q", Doc.of("_id", name), "u", Doc.of("$inc", Doc.of("n", 1)), "upsert", true)),
                            "lsid", Doc.of("id", lsid), "txnNumber", txn, "$db", DB);
                    cmd.put("writeConcern", Doc.of("w", w, "wtimeout", 20_000));
                }

                try {
                    if (conn == null) {
                        conn = connectToPrimary();

                        if (conn == null) {
                            Thread.sleep(20);
                            continue;
                        }
                    }

                    Map<String, Object> reply = conn.command(cmd);

                    if (ok(reply)) {
                        applied.incrementAndGet();

                        if (reply.containsKey("writeConcernError")) {
                            concernErrors.incrementAndGet();
                        } else {
                            acknowledged.add(id);
                        }

                        i++;
                        txn++;
                    } else if (code(reply) == 10107 || code(reply) == 13436) {
                        refused.incrementAndGet();
                        conn.close();
                        conn = null;
                        Thread.sleep(20);
                    } else {
                        unknown.incrementAndGet();
                        i++;
                        txn++;
                    }
                } catch (Exception e) {
                    unknown.incrementAndGet();
                    i++;
                    txn++;
                    conn = null;
                }
            }
        }

        private Conn connectToPrimary() {
            for (int port : ports) {
                try {
                    Conn c = new Conn(port);

                    if (Boolean.TRUE.equals(c.command(Doc.of("hello", 1, "$db", "admin")).get("isWritablePrimary"))) {
                        return c;
                    }

                    c.close();
                } catch (Exception e) {
                    // this node is down
                }
            }

            return null;
        }
    }

    Writer writer(String name, Object w) {
        return startWriter(new Writer(name, w, false));
    }

    Writer counterWriter(String name, Object w) {
        return startWriter(new Writer(name, w, true));
    }

    private Writer startWriter(Writer writer) {
        writers.add(writer);
        writer.setDaemon(true);
        writer.start();
        return writer;
    }

    static void stop(Writer... writers) throws Exception {
        for (Writer w : writers) {
            w.stop = true;
        }

        for (Writer w : writers) {
            w.join(40_000);
        }
    }

    static long counter(PoppyDB node, String name) throws Exception {
        var found = node.getDriver().find(DB, "counters", Doc.of("_id", name), null, null, 0, 0);
        return found.isEmpty() ? 0 : ((Number) found.get(0).get("n")).longValue();
    }
}
