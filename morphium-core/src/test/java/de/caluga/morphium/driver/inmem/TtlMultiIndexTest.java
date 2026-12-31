package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.File;
import java.io.FileInputStream;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropIndexesCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;

/** #666: all TTL indexes of a collection count, derived from the stored index definitions */
@Tag("inmemory")
public class TtlMultiIndexTest {
    private static final String DB = "ttlmultidb";
    private static final String COLL = "docs";
    private static final int HOUR = 3600;

    private InMemoryDriver drv;

    @BeforeEach
    public void setup() throws Exception {
        drv = driver();
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    private static InMemoryDriver driver() throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.setExpireCheck(3_600_000); // all sweeping is done by the test
        d.connect();
        Thread.sleep(200); // the first tick of the background sweep comes after 100 ms
        return d;
    }

    private static Date ago(int hours) {
        return new Date(System.currentTimeMillis() - hours * 3_600_000L);
    }

    private void index(String name, Map<String, Object> key, Object... options) throws Exception {
        Map<String, Object> o = Doc.of("name", name);

        for (int i = 0; i < options.length; i += 2) {
            o.put((String) options[i], options[i + 1]);
        }

        drv.createIndex(DB, COLL, key, o);
    }

    private void insert(Map<String, Object> doc) throws Exception {
        new InsertMongoCommand(drv).setDb(DB).setColl(COLL).setDocuments(List.of(doc)).execute();
    }

    private void drop(String name) throws Exception {
        new DropIndexesCommand(drv).setDb(DB).setColl(COLL).setIndex(name).execute();
    }

    private static List<Object> idsAfterSweep(InMemoryDriver d) throws Exception {
        d.runTtlSweepPass();
        List<Object> ids = new ArrayList<>();
        d.find(DB, COLL, Doc.of(), Doc.of("_id", 1), null, 0, 0).forEach(doc -> ids.add(doc.get("_id")));
        return ids;
    }

    @Test
    public void droppingAnotherIndexOnTheSameFieldKeepsTheTtlIndex() throws Exception {
        index("ttl", Doc.of("created", 1), "expireAfterSeconds", HOUR);
        // {created, z}: a key pair whose first field in the stored (hash ordered) index is the TTL field
        index("compound", Doc.of("created", 1, "z", 1));
        index("other", Doc.of("created", 1, "kind", 1));
        drop("compound");
        drop("other");
        insert(Doc.of("_id", 1, "created", ago(2)));

        assertEquals(List.of(), idsAfterSweep(drv));
    }

    @Test
    public void everyTtlIndexCountsAndDroppingOneKeepsTheOther() throws Exception {
        index("a", Doc.of("a", 1), "expireAfterSeconds", HOUR);
        index("b", Doc.of("b", 1), "expireAfterSeconds", HOUR);
        insert(Doc.of("_id", "a", "a", ago(2), "b", ago(0)));
        insert(Doc.of("_id", "b", "a", ago(0), "b", ago(2)));
        insert(Doc.of("_id", "none", "a", ago(0), "b", ago(0)));
        assertEquals(List.of("none"), idsAfterSweep(drv));

        drop("a");
        insert(Doc.of("_id", "a", "a", ago(2)));
        insert(Doc.of("_id", "b", "b", ago(2)));
        assertEquals(List.of("a", "none"), idsAfterSweep(drv));

        drop("b");
        insert(Doc.of("_id", "b", "b", ago(2)));
        assertEquals(List.of("a", "b", "none"), idsAfterSweep(drv));
    }

    @Test
    public void theLaterIndexAppliesToADocumentThePartialFilterOfTheEarlierOneLeavesOut() throws Exception {
        index("a", Doc.of("a", 1), "expireAfterSeconds", HOUR, "partialFilterExpression", Doc.of("kind", "x"));
        index("b", Doc.of("b", 1), "expireAfterSeconds", HOUR);
        insert(Doc.of("_id", "b expired", "kind", "y", "a", ago(10), "b", ago(2)));
        insert(Doc.of("_id", "not covered by a", "kind", "y", "a", ago(10), "b", ago(0)));
        insert(Doc.of("_id", "becomes covered", "kind", "y", "a", ago(3), "b", ago(0)));
        assertEquals(List.of("becomes covered", "not covered by a"), idsAfterSweep(drv));

        // only the field of the filter changes
        new UpdateMongoCommand(drv).setDb(DB).setColl(COLL)
            .addUpdate(Doc.of("q", Doc.of("_id", "becomes covered"), "u", Doc.of("$set", Doc.of("kind", "x")))).execute();
        assertEquals(List.of("not covered by a"), idsAfterSweep(drv));
    }

    @Test
    public void aLazilyRebuiltQueueUsesAllTtlIndexes() throws Exception {
        index("a", Doc.of("a", 1), "expireAfterSeconds", HOUR);
        index("b", Doc.of("b", 1), "expireAfterSeconds", HOUR);
        insert(Doc.of("_id", "b", "b", ago(2)));
        drv.runCommand(new de.caluga.morphium.driver.commands.RenameCollectionCommand(drv)
            .setDb(DB).setColl(COLL).setTo("renamed"));
        drv.runTtlSweepPass();
        assertEquals(0, drv.find(DB, "renamed", Doc.of(), null, null, 0, 0).size());
    }

    @Test
    public void aCompoundTtlIndexIsRefused() throws Exception {
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
            () -> index("ab", Doc.of("a", 1, "b", 1), "expireAfterSeconds", 5));
        assertEquals(67, ((Number) ex.getMongoCode()).intValue());
        assertThat(ex.getMessage()).contains("TTL indexes are single-field indexes, compound indexes do not support TTL");

        CreateIndexesCommand cmd = new CreateIndexesCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
            .setIndexes(List.of(Doc.of("name", "ab", "key", Doc.of("a", 1, "b", 1), "expireAfterSeconds", 5)));
        ex = assertThrows(MorphiumDriverException.class, cmd::execute);
        assertEquals(67, ((Number) ex.getMongoCode()).intValue());

        drv.startTransaction(false);
        ex = assertThrows(MorphiumDriverException.class, () -> index("ab", Doc.of("a", 1, "b", 1), "expireAfterSeconds", 5));
        drv.abortTransaction();
        assertEquals(67, ((Number) ex.getMongoCode()).intValue());

        assertThat(drv.listCollections(DB, null)).as("nothing is created").doesNotContain(COLL);
    }

    /** a node of an older version may have such an index: a dump must not fail because of it */
    @Test
    public void aCompoundTtlIndexOfAnOlderDumpIsCreatedWithoutTtl(@TempDir File tmp) throws Exception {
        try (var scope = drv.storeAsReceived()) {
            index("ab", Doc.of("a", 1, "b", 1), "expireAfterSeconds", HOUR);
        }

        insert(Doc.of("_id", 1, "a", ago(2), "b", 1));
        File dump = new File(tmp, "dump.gz");
        drv.dumpToFile(DB, dump);

        InMemoryDriver target = driver();

        try (FileInputStream in = new FileInputStream(dump)) {
            assertThat(target.restoreInternal(in)).isEmpty();
            assertThat(target.getIndexes(DB, COLL)).anyMatch(i -> "ab".equals(((Map<?, ?>) i.get("$options")).get("name")));
            assertEquals("[1]", idsAfterSweep(target).toString());
        } finally {
            target.close();
        }
    }
}
