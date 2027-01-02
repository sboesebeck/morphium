package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.poppydb.election.ElectionConfig;

/**
 * A secondary that got the indexes by initial sync or by replication has them with all their options: after it became primary the application creates
 * its indexes again and they are accepted.
 */
@Tag("server")
public class IndexOptionsReplicationTest {

    private static final String DB = "idxoptions";

    private final List<PoppyDB> nodes = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }

        nodes.clear();
    }

    private static Map<String, Object> spec(String name, Map<String, Object> key, Object... options) {
        Map<String, Object> ret = new LinkedHashMap<>(Doc.of("name", name, "key", key));

        for (int i = 0; i < options.length; i += 2) {
            ret.put((String) options[i], options[i + 1]);
        }

        return ret;
    }

    private static List<Map<String, Object>> specs(String prefix) {
        Map<String, Object> compound = new LinkedHashMap<>();
        compound.put("a", 1);
        compound.put("t", "text");
        return List.of(
            spec(prefix + "text", Doc.of("t", "text")),
            spec(prefix + "textw", compound, "weights", Doc.of("t", 7, "x", 2), "default_language", "german", "language_override", "lang"),
            spec(prefix + "textwild", Doc.of("$**", "text")),
            spec(prefix + "wildcard", Doc.of("$**", 1), "wildcardProjection", Doc.of("a", 1)),
            spec(prefix + "geo2d", Doc.of("p", "2d"), "min", -10.5, "max", 10.5, "bits", 20),
            spec(prefix + "sphere", Doc.of("g", "2dsphere"), "2dsphereIndexVersion", 3),
            spec(prefix + "levels", Doc.of("l", "2dsphere"), "finestIndexedLevel", 20, "coarsestIndexedLevel", 3),
            spec(prefix + "collation", Doc.of("c", 1), "collation", Doc.of("locale", "de", "strength", 2)),
            spec(prefix + "storage", Doc.of("z", 1), "storageEngine", Doc.of("wiredTiger", Doc.of())),
            spec(prefix + "hidden", Doc.of("h", 1), "hidden", true));
    }

    /** every index in a collection of its own, named like the index */
    private static void create(Morphium m, Map<String, Object> spec) throws Exception {
        var con = m.getDriver().getPrimaryConnection(null);
        var cmd = new CreateIndexesCommand(con).setDb(DB).setColl((String) spec.get("name")).setIndexes(List.of(new LinkedHashMap<>(spec)));

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static Map<String, Object> listing(MorphiumDriver drv, String coll) throws Exception {
        var con = drv.getPrimaryConnection(null);

        try {
            var cursor = con.getAnswerFor(con.sendCommand(new ListIndexesCommand(con).setDb(DB).setColl(coll)), 100);

            while (cursor.hasNext()) {
                Map<String, Object> index = cursor.next();

                if (coll.equals(index.get("name"))) {
                    return index;
                }
            }

            return null;
        } finally {
            drv.releaseConnection(con);
        }
    }

    private static Morphium client(int port) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setHostSeed("localhost:" + port);
        cfg.connectionSettings().setDatabase(DB);
        return new Morphium(cfg);
    }

    private void startServer(PoppyDB srv, int port) throws Exception {
        nodes.add(srv);
        srv.start();
        assertTrue(poll(10_000, () -> {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return true;
            } catch (Exception e) {
                return false;
            }
        }));
    }

    private static boolean poll(long timeoutMs, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;

        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.call())) {
                return true;
            }

            Thread.sleep(150);
        }

        return Boolean.TRUE.equals(condition.call());
    }

    @Test
    public void theNewPrimaryAcceptsTheIndexesOfTheApplication() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        int port3 = TestPorts.next();
        List<String> hosts = List.of("localhost:" + port1, "localhost:" + port2, "localhost:" + port3);
        Map<String, Integer> prio = Map.of(hosts.get(0), 100, hosts.get(1), 50, hosts.get(2), 10);
        List<Integer> ports = List.of(port1, port2, port3);
        List<PoppyDB> set = new ArrayList<>();

        for (int port : ports) {
            PoppyDB node = new PoppyDB(port, "localhost", 20, 5);
            node.configureReplicaSet("rsIdxOptions", hosts, prio, true, new ElectionConfig().setPriorityTakeoverEnabled(false));
            set.add(node);
        }

        // the third node joins later and gets the first indexes by initial sync
        startServer(set.get(0), port1);
        startServer(set.get(1), port2);
        assertTrue(poll(30_000, set.get(0)::isPrimary), "node1 must become primary");
        List<Map<String, Object>> all = new ArrayList<>(specs("sync_"));
        all.addAll(specs("stream_"));

        try (Morphium m = client(port1)) {
            for (var spec : specs("sync_")) {
                create(m, spec);
            }

            startServer(set.get(2), port3);
            assertTrue(poll(60_000, () -> specs("sync_").stream().allMatch(s -> has(set.get(2), s))), "initial sync");

            for (var spec : specs("stream_")) {
                create(m, spec);
            }
        }

        assertTrue(poll(30_000, () -> all.stream().allMatch(s -> has(set.get(1), s) && has(set.get(2), s))), "replication");

        for (var spec : all) {
            String name = (String) spec.get("name");
            Map<String, Object> expected = listing(set.get(0).getDriver(), name);
            assertEquals(String.valueOf(new java.util.TreeMap<>(expected)),
                         String.valueOf(new java.util.TreeMap<>(listing(set.get(1).getDriver(), name))), "node2 " + name);
            assertEquals(String.valueOf(new java.util.TreeMap<>(expected)),
                         String.valueOf(new java.util.TreeMap<>(listing(set.get(2).getDriver(), name))), "node3 " + name);
        }

        assertTrue(set.get(0).getElectionManager().stepDown(60, 0, true), "stepdown should succeed");
        assertTrue(poll(30_000, () -> set.get(1).isPrimary() || set.get(2).isPrimary()), "a new primary");
        int newPrimary = set.get(1).isPrimary() ? port2 : port3;

        try (Morphium m = client(newPrimary)) {
            for (var spec : all) {
                create(m, spec);
            }

            // Morphium's index check
            for (Class<?> entity : List.of(PlainText.class, LanguageText.class)) {
                m.ensureIndicesFor(entity);
                assertTrue(m.getMissingIndicesFor(entity).isEmpty(), entity.getSimpleName());
            }
        }
    }

    @Entity
    @Index("t:text")
    public static class PlainText {
        @Id
        MorphiumId id;
        String t;
    }

    @Entity
    @Index(value = "t:text", options = "default_language:german, language_override:lang")
    public static class LanguageText {
        @Id
        MorphiumId id;
        String t;
    }

    private static boolean has(PoppyDB node, Map<String, Object> spec) {
        try {
            return listing(node.getDriver(), (String) spec.get("name")) != null;
        } catch (Exception e) {
            return false;
        }
    }
}
