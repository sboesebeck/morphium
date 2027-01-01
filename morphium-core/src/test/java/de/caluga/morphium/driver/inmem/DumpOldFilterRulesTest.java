package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #697: a validator or a partial filter that an older version accepted, and that the commands refuse now, is still restored from a dump and taken over by replication,
 * with its index and its collection.
 */
@Tag("inmemory")
public class DumpOldFilterRulesTest {
    private static final String DB = "dump_old_rules";
    private static final String COLL = "c";
    private static final Map<String, Object> OLD_PARTIAL = Doc.of("a", Doc.of("$foo", 1));
    private static final Map<String, Object> OLD_RULE = Doc.of("$expr", Doc.of("$eq", List.of(1)));

    @Test
    public void theCommandsRefuseButDumpAndReplicationTake(@TempDir Path tmp) throws Exception {
        InMemoryDriver src = new InMemoryDriver();
        InMemoryDriver dst = new InMemoryDriver();
        src.connect();
        dst.connect();

        try {
            new InsertMongoCommand(src).setDb(DB).setColl(COLL).setDocuments(List.of(Doc.of("_id", 1, "a", 1))).execute();
            assertEquals(2, assertThrows(MorphiumDriverException.class,
                    () -> src.createIndex(DB, COLL, Doc.of("a", 1), Doc.of("name", "p", "partialFilterExpression", OLD_PARTIAL))).getMongoCode());

            // as a replica takes them from its primary
            try (var scope = src.storeAsReceived()) {
                src.createIndex(DB, COLL, Doc.of("a", 1), Doc.of("name", "p", "partialFilterExpression", OLD_PARTIAL));
            }

            src.applyCollectionOptions(DB, COLL, Doc.of("validator", OLD_RULE));
            File dump = new File(tmp.toFile(), DB + ".morphium.gz");
            src.dumpToFile(DB, dump);
            dst.restoreFromFile(dump);

            assertTrue(String.valueOf(dst.getIndexes(DB, COLL)).contains("name=p"), "the index is restored");
            assertEquals(1, dst.find(DB, COLL, Doc.of(), null, null, null, 0, 0).size());
            assertTrue(String.valueOf(dst.listCollections(DB, null)).contains(COLL));

            // the rule cannot be compiled: it is kept and refuses writes, the data is there
            for (InMemoryDriver drv : List.of(src, dst)) {
                assertEquals("{$expr={$eq=[1]}}", String.valueOf(new java.util.LinkedHashMap<>((Map<?, ?>) drv.validator(DB, COLL).options().get("validator"))), "the rule is kept");
                try {
                    new InsertMongoCommand(drv).setDb(DB).setColl(COLL).setDocuments(List.of(Doc.of("_id", 2, "a", 1))).execute();
                } catch (MorphiumDriverException refused) {
                    // thrown or reported in writeErrors, what counts is that nothing is stored
                }
                assertEquals(1, drv.find(DB, COLL, Doc.of(), null, null, null, 0, 0).size());
            }
        } finally {
            src.close();
            dst.close();
        }
    }

    @Test
    public void anIndexWithAnUnknownLocaleIsRestored(@TempDir Path tmp) throws Exception {
        InMemoryDriver src = new InMemoryDriver();
        InMemoryDriver dst = new InMemoryDriver();
        src.connect();
        dst.connect();
        Map<String, Object> old = Doc.of("name", "c", "unique", true, "collation", Doc.of("locale", "de_DE"));

        try {
            new InsertMongoCommand(src).setDb(DB).setColl(COLL).setDocuments(List.of(Doc.of("_id", 1, "a", "x"))).execute();
            assertEquals(2, assertThrows(MorphiumDriverException.class, () -> src.createIndex(DB, COLL, Doc.of("a", 1), old)).getMongoCode());

            try (var scope = src.storeAsReceived()) {
                src.createIndex(DB, COLL, Doc.of("a", 1), old);
            }

            File dump = new File(tmp.toFile(), DB + ".morphium.gz");
            src.dumpToFile(DB, dump);
            dst.restoreFromFile(dump);

            assertTrue(String.valueOf(dst.getIndexes(DB, COLL)).contains("de_DE"), "the index is restored with its collation");
        } finally {
            src.close();
            dst.close();
        }
    }
}
