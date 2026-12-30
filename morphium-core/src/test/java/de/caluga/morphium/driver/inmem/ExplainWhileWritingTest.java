package de.caluga.morphium.driver.inmem;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.ExplainCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;

import static org.junit.jupiter.api.Assertions.assertNull;

/** #658: explain reads the indexes and documents of a collection, so it needs its read lock. */
@Tag("inmemory")
public class ExplainWhileWritingTest {
    private final String db = "explaindb";
    private final String coll = "docs";

    @Test
    public void explainWithExecutionStatsWhileInserting() throws Exception {
        InMemoryDriver drv = new InMemoryDriver();
        drv.connect();

        try {
            drv.createIndex(db, coll, Doc.of("v", 1), Doc.of("name", "v_1"));
            insert(drv, 0, 2000);
            AtomicBoolean running = new AtomicBoolean(true);
            AtomicReference<Throwable> writerError = new AtomicReference<>();
            Thread writer = new Thread(() -> {
                try {
                    for (int i = 2000; running.get() && i < 200_000; i += 20) {
                        insert(drv, i, 20);
                    }
                } catch (Throwable e) {
                    writerError.set(e);
                }
            });
            writer.start();

            try {
                long end = System.currentTimeMillis() + 2000;

                while (System.currentTimeMillis() < end) {
                    ExplainCommand explain = new ExplainCommand(drv.getPrimaryConnection(null));
                    explain.setDb(db).setColl(coll);
                    explain.setCommand(Doc.of("find", coll, "filter", Doc.of("v", Doc.of("$gte", 0))));
                    explain.setVerbosity(ExplainCommand.ExplainVerbosity.executionStats);
                    Map<String, Object> result = drv.readSingleAnswer(drv.runCommand(explain));
                    org.junit.jupiter.api.Assertions.assertEquals(1.0, result.get("ok"), String.valueOf(result));
                }
            } finally {
                running.set(false);
                writer.join(30_000);
            }

            assertNull(writerError.get());
        } finally {
            drv.close();
        }
    }

    private void insert(InMemoryDriver drv, int from, int count) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = from; i < from + count; i++) {
            docs.add(Doc.of("v", i));
        }

        new InsertMongoCommand(drv).setDb(db).setColl(coll).setDocuments(docs).execute();
    }
}
