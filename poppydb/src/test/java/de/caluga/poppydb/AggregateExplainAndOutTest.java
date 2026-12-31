package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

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
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;

/** #690: aggregate with explain:true writes nothing. #687: $out waits for the secondary with the concern of the target class. */
@Tag("server")
public class AggregateExplainAndOutTest {

    private static final String DB = "aggregate_explain_out";
    private static final String TARGET = "agg_replicated";

    @Entity(collectionName = TARGET)
    @WriteSafety(level = SafetyLevel.WAIT_FOR_ALL_SLAVES, timeout = 20_000)
    public static class Replicated {
        @Id
        public Object id;
    }

    private final List<PoppyDB> nodes = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        nodes.forEach(PoppyDB::shutdown);
    }

    private void start(PoppyDB srv, int port) throws Exception {
        nodes.add(srv);
        srv.start();
        long deadline = System.currentTimeMillis() + 10_000;

        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }

                Thread.sleep(50);
            }
        }
    }

    private static Morphium connect(int... ports) {
        MorphiumConfig cfg = new MorphiumConfig();

        for (int port : ports) {
            cfg.clusterSettings().addHostToSeed("localhost:" + port);
        }

        cfg.connectionSettings().setDatabase(DB);
        cfg.connectionSettings().setMaxConnections(10);
        return new Morphium(cfg);
    }

    private static void insert(Morphium m, int from, int count) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = from; i < from + count; i++) {
            docs.add(Doc.of("_id", i));
        }

        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(DB).setColl("source").setDocuments(docs).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static int count(Morphium m, String coll, ReadPreference rp) throws Exception {
        MongoConnection con = m.getDriver().getReadConnection(rp);
        CountMongoCommand cmd = new CountMongoCommand(con).setDb(DB).setColl(coll);
        cmd.setReadPreference(rp);

        try {
            return cmd.getCount();
        } finally {
            cmd.releaseConnection();
        }
    }

    /** how many writes the primary has answered after waiting for their write concern */
    private static long acknowledgedWaits(Morphium m) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        GenericCommand status = new GenericCommand(con).addKey("serverStatus", 1);
        status.setDb("admin").setCommandName("serverStatus").setColl("1");

        try {
            Map<?, ?> waits = (Map<?, ?>) con.readSingleAnswer(con.sendCommand(status)).get("writeConcernWaits");
            return ((Number) waits.get("acknowledged")).longValue();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    @Test
    public void explainTrueAnswersThePlanAndWritesNothing() throws Exception {
        int port = TestPorts.next();
        start(new PoppyDB(port, "localhost", 100, 1), port);

        try (Morphium m = connect(port)) {
            insert(m, 0, 3);
            List<Map<String, Object>> stages = List.of(Doc.of("$out", "out_target"), Doc.of("$merge", Doc.of("into", "merge_target")),
                    Doc.of("$match", Doc.of()));

            for (Map<String, Object> stage : stages) {
                MongoConnection con = m.getDriver().getPrimaryConnection(null);
                AggregateMongoCommand cmd = new AggregateMongoCommand(con).setDb(DB).setColl("source").setPipeline(List.of(stage))
                        .setExplain(true).setWriteConern(Doc.of("w", 1));

                try {
                    List<Map<String, Object>> reply = cmd.execute();
                    assertEquals(1, reply.size(), stage.toString());
                    assertTrue(reply.get(0).containsKey("queryPlanner"), stage + ": " + reply.get(0).keySet());
                } finally {
                    cmd.releaseConnection();
                }
            }

            assertFalse(m.exists(DB, "out_target"));
            assertFalse(m.exists(DB, "merge_target"));
        }
    }

    @Test
    public void theResultOfOutIsOnTheSecondaryWhenTheAggregationReturns() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        PoppyDB primary = new PoppyDB(port1, "localhost", 100, 5);
        PoppyDB secondary = new PoppyDB(port2, "localhost", 100, 5);
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        primary.configureReplicaSet("rsAggregateOut", hosts, prio);
        secondary.configureReplicaSet("rsAggregateOut", hosts, prio);
        start(primary, port1);
        waitFor(primary::isPrimary);
        start(secondary, port2);
        waitFor(() -> secondary.getStats().get("replication") instanceof Map<?, ?> r && Boolean.TRUE.equals(r.get("initialSyncComplete")));

        try (Morphium m = connect(port1, port2)) {
            waitFor(() -> m.getDriver().getNumReachableHosts() == 2);
            insert(m, 0, 2000);
            int stale = 0;

            for (int round = 0; round < 20; round++) {
                insert(m, 2000 + round, 1);
                var agg = m.createAggregator(Replicated.class, Map.class);
                agg.setCollectionName("source");
                agg.out(Replicated.class);
                assertEquals(Integer.valueOf(2), m.getWriteConcernForClass(Replicated.class).asMap().get("w"));
                long before = acknowledgedWaits(m);
                agg.aggregate();
                // the reads alone would not tell: replication is often done before they are sent
                assertEquals(before + 1, acknowledgedWaits(m), "the primary waited for the secondary");

                if (count(m, TARGET, ReadPreference.secondary()) != 2001 + round) {
                    stale++;
                }
            }

            assertEquals(0, stale, "rounds in which the secondary did not have the whole result");
        }
    }

    private interface Condition {
        boolean holds() throws Exception;
    }

    private static void waitFor(Condition condition) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.holds()) {
            assertTrue(System.currentTimeMillis() < deadline, "not reached within 60s");
            Thread.sleep(50);
        }
    }
}
