package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;

/** #608: the whenMatched update of $merge is atomic per document, parallel runs lose nothing (as on MongoDB) */
@Tag("core")
@Tag("inmemory")
public class InMemMergeConcurrencyTest {

    private static final String DB = "mergedb";
    private static final int DOCS = 200;
    private static final int THREADS = 8;
    private static final int ROUNDS = 20;

    @Test
    public void parallelMergesLoseNoUpdate() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase(DB);
        cfg.driverSettings().setDriverName("InMemDriver");
        ExecutorService ex = Executors.newFixedThreadPool(THREADS);

        try (Morphium m = new Morphium(cfg)) {
            InMemoryDriver d = (InMemoryDriver) m.getDriver();
            List<Map<String, Object>> docs = new ArrayList<>();

            for (int i = 0; i < DOCS; i++) {
                docs.add(Doc.of("_id", i, "n", 0));
            }

            d.insert(DB, "src", docs, null);
            d.insert(DB, "dst", docs, null);
            var increment = List.of(Doc.of("$set", Doc.of("n", Doc.of("$add", List.of("$n", 1)))));
            List<Map<String, Object>> pipeline = List.of(Doc.of("$merge", Doc.of("into", "dst", "whenMatched", increment)));
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < THREADS; t++) {
                futures.add(ex.submit(() -> {
                    for (int r = 0; r < ROUNDS; r++) {
                        new AggregateMongoCommand(d).setDb(DB).setColl("src").setPipeline(pipeline).execute();
                    }

                    return null;
                }));
            }

            for (Future<?> f : futures) {
                f.get(120, TimeUnit.SECONDS);
            }

            long sum = d.find(DB, "dst", Doc.of(), null, null, 0, 0).stream().mapToLong(x -> ((Number) x.get("n")).longValue()).sum();
            assertEquals((long) DOCS * THREADS * ROUNDS, sum);
        } finally {
            ex.shutdownNow();
        }
    }
}
