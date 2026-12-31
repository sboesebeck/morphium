package de.caluga.test.mongo.suite.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/** #630: the validation rule of a collection on the embedded driver: direct methods, transactions, dump and restore, replicated options */
@Tag("inmemory")
public class InMemValidatorTest {

    private static final String DB = "valdb";
    private static final String COLL = "c";

    private static InMemoryDriver driver() {
        InMemoryDriver driver = new InMemoryDriver();
        driver.connect();
        return driver;
    }

    private static void create(InMemoryDriver driver, Map<String, Object> validator, String level) throws Exception {
        new CreateCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setValidator(validator).setValidationLevel(level).execute();
    }

    private static List<Map<String, Object>> docs(Object... a) {
        List<Map<String, Object>> ret = new ArrayList<>();

        for (Object value : a) {
            ret.add(new java.util.HashMap<>(Doc.of("a", value)));
        }

        return ret;
    }

    private static int count(InMemoryDriver driver) throws Exception {
        return driver.find(DB, COLL, Doc.of(), null, null, 0, 0).size();
    }

    private static void refused(org.junit.jupiter.api.function.Executable write) {
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, write);
        assertEquals(121, ((Number) ex.getMongoCode()).intValue(), ex.getMessage());
    }

    @Test
    public void storeAndFindAndReplaceAreChecked() throws Exception {
        InMemoryDriver driver = driver();
        create(driver, Doc.of("a", Doc.of("$gte", 0)), null);
        refused(() -> driver.store(DB, COLL, docs(-1), null));
        assertEquals(0, count(driver));
        driver.store(DB, COLL, docs(1), null);
        refused(() -> driver.findAndOneAndReplace(DB, COLL, Doc.of(), new java.util.HashMap<>(Doc.of("a", -1)), null, null));
        assertEquals(1, driver.find(DB, COLL, Doc.of("a", 1), null, null, 0, 0).size());
    }

    @Test
    public void aTransactionIsCheckedAtTheStatement() throws Exception {
        InMemoryDriver driver = driver();
        create(driver, Doc.of("a", Doc.of("$gte", 0)), null);
        driver.startTransaction(false);
        assertEquals(121, ((Number) driver.insert(DB, COLL, docs(-1), null).get(0).get("code")).intValue());
        refused(() -> driver.store(DB, COLL, docs(-1), null));
        driver.insert(DB, COLL, docs(1), null);
        driver.commitTransaction();
        assertEquals(1, count(driver));
    }

    @Test
    public void createWithAValidatorIsRefusedInATransaction() throws Exception {
        InMemoryDriver driver = driver();
        driver.startTransaction(false);
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> create(driver, Doc.of("a", 1), null));
        assertEquals(263, ((Number) ex.getMongoCode()).intValue());
        driver.abortTransaction();
    }

    @Test
    public void dumpAndRestoreKeepTheRule(@TempDir File dir) throws Exception {
        InMemoryDriver source = driver();
        Map<String, Object> validator = Doc.of("$jsonSchema", Doc.of("properties", Doc.of("a", Doc.of("bsonType", "string"))),
                                               "a", Doc.of("$regex", Pattern.compile("^x", Pattern.CASE_INSENSITIVE)));
        create(source, validator, "constraint");
        source.insert(DB, COLL, docs("xy"), null);
        // a document that does not satisfy the rule, put in past it
        try (var bypass = source.storeAsReceived()) {
            source.insert(DB, COLL, docs("legacy"), null);
        }

        File dump = new File(dir, "dump.gz");
        source.dumpToFile(DB, dump);
        InMemoryDriver target = driver();
        target.restoreFromFile(dump);

        assertEquals(2, count(target));
        assertEquals(0, target.insert(DB, COLL, docs("Xz"), null).size(), "the flags of the regex survive");
        assertEquals(121, ((Number) target.insert(DB, COLL, docs("no"), null).get(0).get("code")).intValue());
        assertEquals("constraint", target.getPrimaryConnection(null) == null ? null : options(target).get("validationLevel"));
    }

    private static Map<String, Object> options(InMemoryDriver driver) throws Exception {
        var list = new de.caluga.morphium.driver.commands.ListCollectionsCommand(driver.getPrimaryConnection(null)).setDb(DB)
        .setFilter(Doc.of("name", COLL)).execute();
        @SuppressWarnings("unchecked")
        Map<String, Object> ret = (Map<String, Object>) list.get(0).get("options");
        return ret;
    }

    /** what mongod does and this engine cannot is refused, not accepted and ignored */
    /** the variables that $map, $filter and $reduce bind, with their default and their own names (#628) */
    @Test
    public void loopVariablesAreKnownInAValidator() throws Exception {
        List<Object> list = List.of(1, 2);
        List<Map<String, Object>> loops = List.of(
            Doc.of("$map", Doc.of("input", list, "in", Doc.of("$add", List.of("$$this", "$$IDX")))),
            Doc.of("$map", Doc.of("input", list, "as", "e", "arrayIndexAs", "i", "in", Doc.of("$add", List.of("$$e", "$$i")))),
            Doc.of("$filter", Doc.of("input", list, "arrayIndexAs", "i", "cond", Doc.of("$gte", List.of("$$i", 0)))),
            Doc.of("$reduce", Doc.of("input", list, "initialValue", 0, "in", Doc.of("$add", List.of("$$value", "$$this", "$$IDX")))),
            Doc.of("$reduce", Doc.of("input", list, "initialValue", 0, "as", "e", "valueAs", "sum", "arrayIndexAs", "i",
                                     "in", Doc.of("$add", List.of("$$sum", "$$e", "$$i")))));

        for (Map<String, Object> loop : loops) {
            InMemoryDriver driver = driver();

            try {
                create(driver, Doc.of("$expr", loop), "strict");
                assertTrue(driver.hasValidator(DB, COLL), loop.keySet().toString());
                driver.insert(DB, COLL, docs(1), null);
                assertEquals(1, count(driver), loop.keySet().toString());
            } finally {
                driver.close();
            }
        }
    }

    @Test
    public void createRefusesUnsupportedOptions() throws Exception {
        InMemoryDriver driver = driver();

        for (Map<String, Object> option : List.of(Doc.of("viewOn", "other"), Doc.of("pipeline", List.of()), Doc.of("clusteredIndex", Doc.of()),
                Doc.of("encryptedFields", Doc.of()))) {
            var command = new de.caluga.morphium.driver.commands.GenericCommand(driver.getPrimaryConnection(null));
            Map<String, Object> map = Doc.of("create", "v", "$db", DB);
            map.putAll(option);
            command.fromMap(map);
            command.setDb(DB).setColl("v").setCmdData(map);
            var answer = driver.readSingleAnswer(driver.runCommand(command));
            assertEquals(115, ((Number) answer.get("code")).intValue(), option.toString());
        }

        var typed = new CreateCommand(driver.getPrimaryConnection(null)).setDb(DB).setColl("v").setViewOn("other");
        assertEquals(115, ((Number) assertThrows(MorphiumDriverException.class, typed::execute).getMongoCode()).intValue());
    }

    /** a node that gets a rule it does not understand keeps it and refuses writes, it does not apply it silently */
    @Test
    public void aReplicatedRuleThatCannotBeCompiledRefusesWrites() throws Exception {
        InMemoryDriver driver = driver();
        Map<String, Object> options = Doc.of("validator", Doc.of("$jsonSchema", Doc.of("newKeyword", 1)));
        driver.applyCollectionOptions(DB, COLL, options);
        assertEquals(121, ((Number) driver.insert(DB, COLL, docs(1), null).get(0).get("code")).intValue());
        assertEquals(options.get("validator"), options(driver).get("validator"));

        // and data that another node has accepted still comes in
        try (var received = driver.storeAsReceived()) {
            assertEquals(0, driver.insert(DB, COLL, docs(1), null).size());
        }

        driver.applyCollectionOptions(DB, COLL, Doc.of());
        assertEquals(0, driver.insert(DB, COLL, docs(2), null).size());
        assertNull(options(driver).get("validator"));
    }
}
