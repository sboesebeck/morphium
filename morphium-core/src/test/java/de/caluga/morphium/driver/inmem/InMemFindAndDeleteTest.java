package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;

/** #608: parallel findOneAndDelete hands every document to one caller only */
@Tag("core")
@Tag("inmemory")
public class InMemFindAndDeleteTest {

    private static final String DB = "faddb";
    private static final String COLL = "jobs";
    private static final int DOCS = 3000;
    private static final int THREADS = 8;

    private interface Take {
        Map<String, Object> take(InMemoryDriver d) throws Exception;
    }

    @Test
    public void driverMethodHandsOutEveryDocumentOnce() throws Exception {
        consume(d -> d.findAndOneAndDelete(DB, COLL, Doc.of(), null, null));
    }

    @Test
    public void findAndModifyRemoveHandsOutEveryDocumentOnce() throws Exception {
        consume(d -> new FindAndModifyMongoCommand(d).setDb(DB).setColl(COLL).setQuery(Doc.of()).setRemove(true).execute());
    }

    private void consume(Take take) throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.connect();
        ExecutorService ex = Executors.newFixedThreadPool(THREADS);

        try {
            List<Map<String, Object>> docs = new ArrayList<>();

            for (int i = 0; i < DOCS; i++) {
                docs.add(Doc.of("_id", i));
            }

            d.insert(DB, COLL, docs, null);
            Map<Object, AtomicInteger> handedOut = new ConcurrentHashMap<>();
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < THREADS; t++) {
                futures.add(ex.submit(() -> {
                    Map<String, Object> doc;

                    while ((doc = take.take(d)) != null) {
                        handedOut.computeIfAbsent(doc.get("_id"), k -> new AtomicInteger()).incrementAndGet();
                    }

                    return null;
                }));
            }

            for (Future<?> f : futures) {
                f.get(120, TimeUnit.SECONDS);
            }

            assertEquals(DOCS, handedOut.size());
            assertEquals(0, handedOut.values().stream().filter(n -> n.get() > 1).count(), "documents handed out more than once");
        } finally {
            ex.shutdownNow();
            d.close();
        }
    }
}
