package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * MOR-127 (#336): what the encoder and decoder round trip of a command costs a Morphium on the InMemoryDriver. Five operations over 10000 small entities: 10000 single
 * stores, 10000 finds by id, one find that returns all of them, one bulk insert of all of them, one aggregate with $match and $group over all of them.
 *
 * <p>Not a test: it asserts only that the operations did what they were asked to. It is tagged {@code benchmark} and does not run in the normal suite. The class uses nothing
 * that MOR-127 added, so the same file runs on the commit before it; compare the two outputs.
 *
 * <p>Manual: {@code mvn -pl morphium-core surefire:test -Dtest=StoredFormBenchmark -Dtest.excludeTags=}. The results are printed as greppable {@code STOREDFORM } lines:
 * the median and the minimum and maximum of the measured rounds, in milliseconds for the whole operation (all 10000 calls).
 */
@Tag("benchmark")
public class StoredFormBenchmark {
    private static final Logger log = LoggerFactory.getLogger(StoredFormBenchmark.class);
    private static final int N = 10_000;
    private static final int WARMUP_ROUNDS = 4;
    private static final int MEASURED_ROUNDS = 9;

    @Entity(collectionName = "stored_form_bench")
    public static class Small {
        @Id
        public MorphiumId id;
        public String name;
        public int counter;
        public long stamp;
        public String group;
    }

    private static List<Small> entities() {
        List<Small> ret = new ArrayList<>(N);

        for (int i = 0; i < N; i++) {
            Small s = new Small();
            s.id = new MorphiumId();
            s.name = "entity number " + i;
            s.counter = i;
            s.stamp = 1_600_000_000_000L + i;
            s.group = "g" + (i % 10);
            ret.add(s);
        }

        return ret;
    }

    private static void report(String what, List<Double> millis) {
        List<Double> sorted = new ArrayList<>(millis);
        sorted.sort(null);
        int n = sorted.size();
        double median = n % 2 == 1 ? sorted.get(n / 2) : (sorted.get(n / 2 - 1) + sorted.get(n / 2)) / 2;
        log.info(String.format(Locale.ROOT, "STOREDFORM %-34s median %9.2f ms   min %9.2f   max %9.2f   (%d rounds)", what, median, sorted.get(0), sorted.get(n - 1), n));
    }

    private static double millisSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000.0;
    }

    @Test
    public void morphiumOnTheInMemoryDriver() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig("stored_form_bench_db", 10, 10_000, 10_000);
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        Map<String, List<Double>> results = new LinkedHashMap<>();

        for (String op : List.of("store x 10000", "find by id x 10000", "one find of 10000", "bulk insert of 10000", "aggregate $match+$group of 10000")) {
            results.put(op, new ArrayList<>());
        }

        try (Morphium m = new Morphium(cfg)) {
            for (int round = 0; round < WARMUP_ROUNDS + MEASURED_ROUNDS; round++) {
                boolean measured = round >= WARMUP_ROUNDS;
                List<Small> entities = entities();
                m.dropCollection(Small.class);

                long start = System.nanoTime();

                for (Small s : entities) {
                    m.store(s);
                }

                double store = millisSince(start);
                start = System.nanoTime();

                for (Small s : entities) {
                    assertNotNull(m.findById(Small.class, s.id));
                }

                double findById = millisSince(start);
                start = System.nanoTime();
                List<Small> all = m.createQueryFor(Small.class).asList();
                double findAll = millisSince(start);
                assertEquals(N, all.size());

                start = System.nanoTime();
                Aggregator<Small, Map> agg = m.createAggregator(Small.class, Map.class);
                agg.match(m.createQueryFor(Small.class).f("counter").gte(0));
                agg.group("$group").sum("total", "$counter").sum("n", 1).end();
                List<Map<String, Object>> groups = agg.aggregateMap();
                double aggregate = millisSince(start);
                assertEquals(10, groups.size());

                m.dropCollection(Small.class);
                List<Small> fresh = entities();
                start = System.nanoTime();
                m.insert(fresh);
                double bulk = millisSince(start);
                assertEquals(N, m.createQueryFor(Small.class).countAll());

                if (measured) {
                    results.get("store x 10000").add(store);
                    results.get("find by id x 10000").add(findById);
                    results.get("one find of 10000").add(findAll);
                    results.get("bulk insert of 10000").add(bulk);
                    results.get("aggregate $match+$group of 10000").add(aggregate);
                }
            }
        }

        results.forEach(StoredFormBenchmark::report);
    }
}
