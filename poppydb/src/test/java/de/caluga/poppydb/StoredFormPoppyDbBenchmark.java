package de.caluga.poppydb;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.PooledDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * MOR-127 (#336): PoppyDB must not pay for the stored form of the InMemoryDriver. Its command handler calls the direct methods of the embedded driver with values that
 * were decoded from the wire, and those methods do not send anything through the encoder again. This harness measures a single node through a PooledDriver: insert, find
 * by id, findAndModify and one aggregate, each 10000 times per round. The inserts fill a collection of their own; the three other operations run on a collection of 100
 * documents, so that the time is the way of a command through the server and not the scan of a collection (the driver has no index on {@code _id}).
 *
 * <p>Not a test: it asserts only that the operations did what they were asked to. It is tagged {@code manual} and does not run in the normal suite. The class uses nothing
 * that MOR-127 added, so the same file runs on the commit before it. Pass rule of the specification: the median after the change lies inside the minimum-maximum range
 * of the rounds before it.
 *
 * <p>Manual: {@code mvn -pl poppydb -am test -Dtest=StoredFormPoppyDbBenchmark -Dtest.excludeTags= -Dsurefire.failIfNoSpecifiedTests=false -Dmaven.javadoc.skip=true}.
 * The results are printed as greppable {@code STOREDFORM-POPPY } lines: the median and the minimum and maximum of the measured rounds, in milliseconds per 10000 operations.
 */
@Tag("manual")
public class StoredFormPoppyDbBenchmark {
    private static final Logger log = LoggerFactory.getLogger(StoredFormPoppyDbBenchmark.class);
    private static final int N = 10_000;
    private static final int WARMUP_ROUNDS = 3;
    private static final int MEASURED_ROUNDS = 9;
    private static final String COLL = "stored_form_bench";
    private static final String SMALL = "stored_form_bench_small";
    private static final int SMALL_SIZE = 100;

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static void report(String what, List<Double> millis) {
        List<Double> sorted = new ArrayList<>(millis);
        sorted.sort(null);
        int n = sorted.size();
        double median = n % 2 == 1 ? sorted.get(n / 2) : (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2;
        log.info(String.format(Locale.ROOT, "STOREDFORM-POPPY %-24s median %9.2f ms   min %9.2f   max %9.2f   (%d rounds)", what, median, sorted.get(0), sorted.get(n - 1), n));
    }

    private static double millisSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000.0;
    }

    private static Map<String, Object> document(int round, int i) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", "r" + round + "-" + i);
        doc.put("name", "entity number " + i);
        doc.put("counter", i);
        doc.put("stamp", 1_600_000_000_000L + i);
        doc.put("group", "g" + (i % 10));
        return doc;
    }

    @Test
    public void singleNodeThroughAPooledDriver() throws Exception {
        int port = freePort();
        PoppyDB server = new PoppyDB(port, "127.0.0.1", 100, 10);
        server.start();
        long deadline = System.currentTimeMillis() + 10_000;

        while (true) {
            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress("127.0.0.1", port), 250);
                break;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }

                Thread.sleep(50);
            }
        }

        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("stored_form_bench_db");
        cfg.driverSettings().setDriverName(PooledDriver.driverName);
        cfg.clusterSettings().addHostToSeed("127.0.0.1", port);
        cfg.clusterSettings().setHeartbeatFrequency(500);
        cfg.clusterSettings().setReplicaset(false);
        cfg.collectionCheckSettings().setCappedCheck(CappedCheck.NO_CHECK);
        cfg.collectionCheckSettings().setIndexCheck(IndexCheck.NO_CHECK);
        Map<String, List<Double>> results = new LinkedHashMap<>();

        for (String op : List.of("insert x 10000", "find by id x 10000", "findAndModify x 10000", "aggregate x 10000")) {
            results.put(op, new ArrayList<>());
        }

        try (Morphium m = new Morphium(cfg)) {
            String db = m.getDatabase();

            for (int round = 0; round < WARMUP_ROUNDS + MEASURED_ROUNDS; round++) {
                boolean measured = round >= WARMUP_ROUNDS;
                for (String coll : List.of(COLL, SMALL)) {
                    DropMongoCommand drop = new DropMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(coll);

                    try {
                        drop.execute();
                    } finally {
                        drop.releaseConnection();
                    }
                }

                List<Map<String, Object>> small = new ArrayList<>();

                for (int i = 0; i < SMALL_SIZE; i++) {
                    Map<String, Object> doc = document(round, i);
                    doc.put("_id", "s-" + i);
                    small.add(doc);
                }

                InsertMongoCommand fill = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(SMALL).setDocuments(small);

                try {
                    fill.execute();
                } finally {
                    fill.releaseConnection();
                }

                long start = System.nanoTime();

                for (int i = 0; i < N; i++) {
                    InsertMongoCommand cmd = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(COLL).setDocuments(List.of(document(round, i)));

                    try {
                        cmd.execute();
                    } finally {
                        cmd.releaseConnection();
                    }
                }

                double insert = millisSince(start);
                start = System.nanoTime();

                for (int i = 0; i < N; i++) {
                    FindCommand cmd = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(SMALL).setFilter(Doc.of("_id", "s-" + (i % SMALL_SIZE))).setLimit(1);

                    try {
                        assertEquals(1, cmd.execute().size());
                    } finally {
                        // a read command gives its connection back itself; this is for the case that it failed before
                        cmd.releaseConnection();
                    }
                }

                double find = millisSince(start);
                start = System.nanoTime();

                for (int i = 0; i < N; i++) {
                    FindAndModifyMongoCommand cmd = new FindAndModifyMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(SMALL)
                            .setQuery(Doc.of("_id", "s-" + (i % SMALL_SIZE))).setUpdate(Doc.of("$set", Doc.of("name", "changed " + i), "$inc", Doc.of("counter", 1))).setNewFlag(true);

                    try {
                        assertNotNull(cmd.execute());
                    } finally {
                        cmd.releaseConnection();
                    }
                }

                double findAndModify = millisSince(start);
                start = System.nanoTime();

                for (int i = 0; i < N; i++) {
                    List<Map<String, Object>> pipeline = List.of(Doc.of("$match", Doc.of("_id", "s-" + (i % SMALL_SIZE))), Doc.of("$group", Doc.of("_id", "$group", "total", Doc.of("$sum", "$counter"))));
                    AggregateMongoCommand cmd = new AggregateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(SMALL).setPipeline(pipeline);

                    try {
                        assertEquals(1, cmd.execute().size());
                    } finally {
                        cmd.releaseConnection();
                    }
                }

                double aggregate = millisSince(start);

                if (measured) {
                    results.get("insert x 10000").add(insert);
                    results.get("find by id x 10000").add(find);
                    results.get("findAndModify x 10000").add(findAndModify);
                    results.get("aggregate x 10000").add(aggregate);
                }
            }
        } finally {
            server.shutdown();
        }

        results.forEach(StoredFormPoppyDbBenchmark::report);
    }
}
