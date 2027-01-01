package de.caluga.test.morphium.failover;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.PooledDriver;

/**
 * What retryable writes (#568) cost: inserts and single updates per second, with and without retryWrites. Prints, asserts nothing. Run with
 * {@code -Dtest=RetryableWriteCostBenchmarkTest -Dtest.excludeTags=manual} and {@code -Dmorphium.uri}.
 */
@Tag("benchmark")
public class RetryableWriteCostBenchmarkTest {

    private static final String DB = "retrycli_bench";
    private static final int ROUNDS = 5;
    private static final long MILLIS = 3000;

    @Test
    public void cost() throws Exception {
        String uri = System.getProperty("morphium.uri");
        String seed = RetryableWriteProxyTest.backendSeed();
        assumeTrue(seed != null, "needs -Dmorphium.uri of a server without authentication");
        List<String> seeds = List.of(uri.substring("mongodb://".length()).split("[/?]")[0].split(","));
        List<String> table = new ArrayList<>();

        // one unmeasured round to warm up
        measure(seeds, true, "insert", 20, 1000);
        measure(seeds, false, "insert", 20, 1000);

        for (String op : List.of("insert", "update")) {
            for (int threads : List.of(1, 20)) {
                List<Double> with = new ArrayList<>();
                List<Double> without = new ArrayList<>();

                for (int r = 0; r < ROUNDS; r++) {
                    // alternating, so that a drift of the machine hits both alike
                    (r % 2 == 0 ? with : without).add(measure(seeds, r % 2 == 0, op, threads, MILLIS));
                    (r % 2 == 0 ? without : with).add(measure(seeds, r % 2 != 0, op, threads, MILLIS));
                }

                table.add(String.format("| %s | %d | %s | %s |", op, threads, stats(with), stats(without)));
            }
        }

        System.out.println("BENCH " + seeds + " (ops/s, median [min-max] of " + ROUNDS + " rounds of " + MILLIS + " ms)");
        System.out.println("BENCH | op | threads | retryWrites=true | retryWrites=false |");
        table.forEach(l -> System.out.println("BENCH " + l));
    }

    private static String stats(List<Double> values) {
        List<Double> s = values.stream().sorted().toList();
        return String.format("%.0f [%.0f-%.0f]", s.get(s.size() / 2), s.get(0), s.get(s.size() - 1));
    }

    private double measure(List<String> seeds, boolean retryWrites, String op, int threads, long millis) throws Exception {
        PooledDriver driver = new PooledDriver();
        driver.setHostSeed(seeds);
        driver.setMaxConnections(40);
        driver.setMinConnections(threads);
        driver.setMaxWaitTime(20_000);
        driver.setRetryWrites(retryWrites);
        driver.connect();

        try {
            drop(driver);

            if (op.equals("update")) {
                for (int i = 0; i < threads; i++) {
                    run(new InsertMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl("c").setDocuments(List.of(Doc.of("_id", i))));
                }
            }

            AtomicInteger count = new AtomicInteger();
            long end = System.currentTimeMillis() + millis;
            List<Thread> all = new ArrayList<>();

            for (int t = 0; t < threads; t++) {
                int id = t;
                Thread thread = new Thread(() -> {
                    while (System.currentTimeMillis() < end) {
                        try {
                            if (op.equals("insert")) {
                                run(new InsertMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl("c").setDocuments(List.of(Doc.of("v", 1))));
                            } else {
                                run(new UpdateMongoCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl("c")
                                    .setUpdates(List.of(Doc.of("q", Doc.of("_id", id), "u", Doc.of("$inc", Doc.of("v", 1)), "multi", false))));
                            }

                            count.incrementAndGet();
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    }
                });
                all.add(thread);
                thread.start();
            }

            long start = System.nanoTime();

            for (Thread thread : all) {
                thread.join();
            }

            double seconds = Math.max(millis / 1000.0, (System.nanoTime() - start) / 1e9);

            if (driver.getDriverStats().get(DriverStatsKey.RETRIED_WRITES) > 0) {
                throw new IllegalStateException("writes were repeated, the measurement is not clean");
            }

            drop(driver);
            return count.get() / seconds;
        } finally {
            driver.close();
        }
    }

    private static void run(de.caluga.morphium.driver.commands.WriteMongoCommand<?> cmd) throws Exception {
        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void drop(PooledDriver driver) throws Exception {
        var cmd = new DropDatabaseMongoCommand(driver.getPrimaryConnection(null)).setDb(DB);

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }
}
