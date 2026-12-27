package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateCommand;

/**
 * The collection lock covers one collection, the map of a database is shared by all of them. It has to be a
 * concurrent map whoever creates the database: with a plain HashMap a store() into a new collection lost its own
 * document list while another thread created a second collection (NullPointerException in storeInternal).
 */
@Tag("inmemory")
public class ConcurrentCollectionCreationTest {

    private static final int THREADS = 8;
    private static final int COLLECTIONS = 40;

    private InMemoryDriver drv;

    @BeforeEach
    public void setup() {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() throws Exception {
        drv.close();
    }

    private void create(String db, String coll) throws Exception {
        new CreateCommand(drv).setDb(db).setColl(coll).execute();
    }

    private void storeConcurrently(String db) throws Exception {
        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        CountDownLatch go = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();

        for (int t = 0; t < THREADS; t++) {
            int no = t;
            Thread thread = new Thread(() -> {
                try {
                    go.await();
                    for (int c = 0; c < COLLECTIONS; c++) {
                        drv.store(db, "c_" + no + "_" + c, List.of(Doc.of("_id", 1)), null);
                    }
                } catch (Throwable e) {
                    errors.add(e);
                }
            });
            threads.add(thread);
            thread.start();
        }

        go.countDown();
        for (Thread thread : threads) {
            thread.join();
        }

        assertEquals(List.of(), new ArrayList<>(errors), db);
        for (int t = 0; t < THREADS; t++) {
            for (int c = 0; c < COLLECTIONS; c++) {
                assertEquals(1, drv.countWithCollation(db, "c_" + t + "_" + c, Doc.of(), null, null), db + ".c_" + t + "_" + c);
            }
        }
    }

    @Test
    public void storesIntoADatabaseMadeByCreate() throws Exception {
        for (int round = 0; round < 30; round++) {
            create("made_by_create_" + round, "first");
            storeConcurrently("made_by_create_" + round);
        }
    }

    @Test
    public void storesIntoADatabaseSetFromOutside() throws Exception {
        for (int round = 0; round < 30; round++) {
            drv.setDatabase("set_" + round, new HashMap<>(Map.of("first", new ArrayList<>())));
            storeConcurrently("set_" + round);
        }
    }

    @Test
    public void theMapOfADatabaseIsConcurrent() throws Exception {
        create("by_create", "first");
        assertInstanceOf(ConcurrentMap.class, drv.getDatabase("by_create"));

        drv.setDatabase("by_set", new HashMap<>(Map.of("first", new ArrayList<>())));
        assertInstanceOf(ConcurrentMap.class, drv.getDatabase("by_set"));
    }
}
