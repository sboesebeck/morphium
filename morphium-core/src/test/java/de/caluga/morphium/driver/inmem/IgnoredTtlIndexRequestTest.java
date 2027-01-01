package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.RenameCollectionCommand;

/**
 * #656, #702: createIndexes on keys that have an index already with other options is refused
 * with error 85, so it must not make that index (or the collection) expire documents.
 */
@Tag("inmemory")
public class IgnoredTtlIndexRequestTest {
    private final String db = "ignoredttldb";
    private final String coll = "docs";
    private InMemoryDriver drv;

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.setExpireCheck(3_600_000); // all sweeping is done by the test
        drv.connect();
        Thread.sleep(400);
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    /** one document that is a minute old, one that is two hours old */
    private void insert(String collection) throws Exception {
        long now = System.currentTimeMillis();
        new InsertMongoCommand(drv).setDb(db).setColl(collection).setDocuments(List.of(
                Doc.of("createdAt", new Date(now - 60_000L)),
                Doc.of("createdAt", new Date(now - 7_200_000L)))).execute();
    }

    private int countAfterSweep(String collection) throws Exception {
        drv.runTtlSweepPass();
        return drv.find(db, collection, Doc.of(), null, null, 0, 0).size();
    }

    private void createTtl(String collection, int seconds) throws Exception {
        drv.createIndex(db, collection, Doc.of("createdAt", 1), Doc.of("name", "ttl", "expireAfterSeconds", seconds));
    }

    private static void assertRefused(Executable request) {
        var refused = assertThrows(MorphiumDriverException.class, request);
        assertEquals(85, ((Number) refused.getMongoCode()).intValue());
    }

    @Test
    public void ignoredTtlRequestDeletesNothing() throws Exception {
        drv.createIndex(db, coll, Doc.of("createdAt", 1), Doc.of("name", "plain"));

        assertRefused(() -> createTtl(coll, 0));
        insert(coll); // documents written after the request are the ones it used to expire

        assertEquals(2, countAfterSweep(coll), "the ignored request must not delete documents");
        assertFalse(drv.getIndexes(db, coll).stream()
                .anyMatch(i -> ((Map<?, ?>) i.get("$options")).containsKey("expireAfterSeconds")));
    }

    @Test
    public void ttlIndexCreatedAgainWithOtherValueKeepsItsOwn() throws Exception {
        createTtl(coll, 3600);
        assertRefused(() -> createTtl(coll, 0));
        insert(coll);

        assertEquals(1, countAfterSweep(coll), "expires by the stored 3600 seconds");
    }

    @Test
    public void ttlIndexCreatedTwiceStillExpires() throws Exception {
        createTtl(coll, 3600);
        createTtl(coll, 3600);
        insert(coll);

        assertEquals(1, countAfterSweep(coll));
    }

    @Test
    public void droppedAndCreatedAgainTtlIndexWorks() throws Exception {
        drv.createIndex(db, coll, Doc.of("createdAt", 1), Doc.of("name", "plain"));
        insert(coll);
        dropIndex("plain");

        createTtl(coll, 3600);

        assertEquals(1, countAfterSweep(coll));
    }

    @Test
    public void repeatedRequestRegistersFromTheStoredIndex() throws Exception {
        createTtl(coll, 3600);
        drv.createIndex(db, coll, Doc.of("other", 1), Doc.of("name", "ttl2", "expireAfterSeconds", 3600));
        dropIndex("ttl2"); // takes the registration of the collection with it
        insert(coll);

        assertRefused(() -> createTtl(coll, 0));

        assertEquals(1, countAfterSweep(coll), "expires again, by the stored 3600 seconds");
    }

    @Test
    public void renamedTtlIndexKeepsItsOwn() throws Exception {
        createTtl(coll, 3600);
        insert(coll);
        drv.runCommand(new RenameCollectionCommand(drv).setDb(db).setColl(coll).setTo("renamed"));

        assertRefused(() -> createTtl("renamed", 0));

        assertEquals(1, countAfterSweep("renamed"));
    }

    @Test
    public void restoredTtlIndexKeepsItsOwn(@TempDir File dir) throws Exception {
        createTtl(coll, 3600);
        insert(coll);
        File dump = new File(dir, "dump.json.gz");
        drv.dumpToFile(db, dump);
        drv.resetData();
        drv.restoreFromFile(dump);

        assertRefused(() -> createTtl(coll, 0));

        assertEquals(1, countAfterSweep(coll));
    }

    private void dropIndex(String name) throws Exception {
        new de.caluga.morphium.driver.commands.DropIndexesCommand(drv.getPrimaryConnection(null))
                .setDb(db).setColl(coll).setIndex(name).execute();
    }
}
