package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The cost of the index of the InMemoryDriver on the paths every insert and every lookup takes (MOR-151: the order of an index is the BSON comparison order of
 * {@link BsonOrder}, an id is keyed as an ObjectId). Not a test: it measures, prints and asserts only that the operations did what they are meant to measure. It is
 * tagged {@code benchmark} and does not run in the suites:
 *
 * <pre>
 * mvn -pl morphium-core surefire:test -Dtest=IndexHotPathBenchmark -Dtest.excludeTags=manual [-Dbench.out=/path/numbers.txt] [-Dbench.label=before]
 * </pre>
 *
 * One collection with the _id index and one index on a long field and one on a string field. Per round: {@value #DOCS} inserts with ObjectId ids (batches of
 * {@value #BATCH}), {@value #DOCS} finds by _id with a MorphiumId, {@value #RANGES} range scans of the long index (asked directly, with both bounds) that return 10 documents each, and one
 * sort over all documents that the string index serves. {@value #WARMUP} rounds to warm up, {@value #ROUNDS} measured; the median, the minimum and the maximum of every operation are
 * printed in milliseconds. To compare two commits, copy this file to a checkout of the other one and run both on the same machine, the one after the other.
 */
@Tag("benchmark")
public class IndexHotPathBenchmark {
    private static final int DOCS = 200_000;
    private static final int BATCH = 1_000;
    private static final int RANGES = 20_000;
    private static final int WARMUP = 3;
    private static final int ROUNDS = 7;
    private static final String DB = "bench";
    private static final String COLL = "index_hot_path";
    private static final String[] OPS = {"insert", "findById", "rangeScan", "indexSort"};

    @Test
    void measure() throws Exception {
        Random random = new Random(42);
        ObjectId[] ids = new ObjectId[DOCS];
        MorphiumId[] probes = new MorphiumId[DOCS];
        long[] longs = new long[DOCS];

        for (int i = 0; i < DOCS; i++) {
            ids[i] = new ObjectId();
            longs[i] = i * 3L;
        }

        // the inserts and the probes do not come in the order of the keys
        for (int i = DOCS - 1; i > 0; i--) {
            int j = random.nextInt(i + 1);
            long t = longs[i];
            longs[i] = longs[j];
            longs[j] = t;
        }

        for (int i = 0; i < DOCS; i++) {
            probes[i] = new MorphiumId(ids[(int) ((i * 7919L) % DOCS)].toHexString());
        }

        long[][] nanos = new long[OPS.length][ROUNDS];

        for (int round = -WARMUP; round < ROUNDS; round++) {
            long[] t = round(ids, probes, longs);

            if (round >= 0) {
                for (int op = 0; op < OPS.length; op++) {
                    nanos[op][round] = t[op];
                }
            }
        }

        String label = System.getProperty("bench.label", "run");
        List<String> lines = new ArrayList<>();

        for (int op = 0; op < OPS.length; op++) {
            long[] sorted = nanos[op].clone();
            Arrays.sort(sorted);
            StringBuilder all = new StringBuilder();

            for (long n : nanos[op]) {
                all.append(all.length() == 0 ? "" : " ").append(n / 1_000_000);
            }

            lines.add(String.format("BENCH %-8s %-10s median=%5d ms  min=%5d  max=%5d  rounds=[%s]", label, OPS[op], sorted[ROUNDS / 2] / 1_000_000, sorted[0] / 1_000_000,
                                    sorted[ROUNDS - 1] / 1_000_000, all));
        }

        lines.forEach(System.out::println);
        String out = System.getProperty("bench.out");

        if (out != null) {
            try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(Path.of(out), StandardOpenOption.CREATE, StandardOpenOption.APPEND))) {
                lines.forEach(w::println);
            }
        }
    }

    private long[] round(ObjectId[] ids, MorphiumId[] probes, long[] longs) throws Exception {
        long[] t = new long[OPS.length];
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();

        try {
            new CreateIndexesCommand(drv).setDb(DB).setColl(COLL).addIndex(new IndexDescription().setKey(Doc.of("l", 1)).setName("l_1")).addIndex(new IndexDescription().setKey(Doc.of("s", 1)).setName("s_1")).execute();
            List<List<Map<String, Object>>> batches = new ArrayList<>();

            for (int i = 0; i < DOCS; i += BATCH) {
                List<Map<String, Object>> batch = new ArrayList<>(BATCH);

                for (int j = i; j < i + BATCH; j++) {
                    Map<String, Object> d = new LinkedHashMap<>();
                    d.put("_id", ids[j]);
                    d.put("l", longs[j]);
                    d.put("s", "value-" + Long.toString(longs[j] * 31 % 1_000_003, 36) + "-" + j);
                    d.put("n", j);
                    batch.add(d);
                }

                batches.add(batch);
            }

            long start = System.nanoTime();

            for (List<Map<String, Object>> batch : batches) {
                new InsertMongoCommand(drv).setDb(DB).setColl(COLL).setDocuments(batch).execute();
            }

            t[0] = System.nanoTime() - start;
            long hitsBefore = drv.indexHits;
            long found = 0;
            start = System.nanoTime();

            for (MorphiumId probe : probes) {
                found += drv.find(DB, COLL, Doc.of("_id", probe), null, null, 0, 0).size();
            }

            t[1] = System.nanoTime() - start;
            assertEquals(DOCS, found, "every find by _id finds its document");
            assertEquals(DOCS, drv.indexHits - hitsBefore, "every find by _id is an index lookup");
            // The range scans ask the index itself, with both bounds. A find with a one-sided range, a sort and a limit is no measure of the index: the driver
            // collects every document from the bound to the end of the index before it takes the first ten (about 100 ms a query at this size).
            CollectionIndexStore store = drv.getIndexStore(DB, COLL);
            String longIndex = null;

            for (Map.Entry<String, IndexDefinition> e : store.definitionsByName().entrySet()) {
                if (e.getValue().fields().equals(List.of("l"))) {
                    longIndex = e.getKey();
                }
            }

            found = 0;
            start = System.nanoTime();

            for (int i = 0; i < RANGES; i++) {
                long from = (i * 104_729L) % (DOCS * 3L - 60);
                from -= from % 3;
                Iterator<Map<String, Object>> it = store.rangeScan(longIndex, IndexKey.of(List.of(from)), true, IndexKey.of(List.of(from + 30)), false, false);

                while (it.hasNext()) {
                    it.next();
                    found++;
                }
            }

            t[2] = System.nanoTime() - start;
            assertEquals(RANGES * 10L, found, "every range scan returns 10 documents");
            long sortsBefore = drv.indexSorts;
            start = System.nanoTime();
            List<Map<String, Object>> sorted = drv.find(DB, COLL, Doc.of(), Doc.of("s", 1), null, 0, 0);
            t[3] = System.nanoTime() - start;
            assertEquals(DOCS, sorted.size(), "the sort returns every document");
            assertEquals(1, drv.indexSorts - sortsBefore, "the sort is served by the index");
            assertTrue(((String) sorted.get(0).get("s")).compareTo((String) sorted.get(DOCS - 1).get("s")) < 0, "sorted");
        } finally {
            drv.close();
        }

        return t;
    }
}
