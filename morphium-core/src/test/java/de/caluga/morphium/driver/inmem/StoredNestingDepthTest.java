package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.GenericCommand;

/** Stored documents are limited to 180 levels of nesting, like on mongod 9.0.4: no element may be deeper than 180. */
@Tag("inmemory")
public class StoredNestingDepthTest {

    private static final String DB = "nesting_db";
    private static final String COLL = "docs";
    private static final String INSERT_MSG = "cannot insert document :: caused by :: object exceeds 180 levels of nesting";
    private static final String UPDATE_MSG = "Plan executor error during update :: caused by :: Document exceeds maximum nesting depth of 180";
    private static final String FAM_MSG = "Plan executor error during findAndModify :: caused by :: Document exceeds maximum nesting depth of 180";

    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    /** The given number of nested containers, documents and arrays in turn; the innermost one is empty or holds a scalar. */
    private static Object nested(int containers, boolean scalarInside) {
        Object value = scalarInside ? Doc.of("s", 1) : Doc.of();

        for (int i = 1; i < containers; i++) {
            value = i % 2 == 0 ? Doc.of("a", value) : new ArrayList<>(List.of(value));
        }

        return value;
    }

    /** {a: {a: ... }} with the given number of documents, the innermost empty. */
    private static Object docs(int containers) {
        Object value = Doc.of();

        for (int i = 1; i < containers; i++) {
            value = Doc.of("a", value);
        }

        return value;
    }

    private static String path(int segments) {
        return IntStream.range(0, segments).mapToObj(i -> "a").collect(Collectors.joining("."));
    }

    private Map<String, Object> run(String db, Object... command) throws Exception {
        Map<String, Object> data = new LinkedHashMap<>();

        for (int i = 0; i < command.length; i += 2) {
            data.put((String) command[i], command[i + 1]);
        }

        data.put("$db", db);
        GenericCommand cmd = new GenericCommand(drv);
        cmd.setDb(db);
        cmd.setColl(COLL);
        cmd.setCmdData(data);
        return drv.readSingleAnswer(drv.runCommand(cmd));
    }

    private void seed(Map<String, Object> doc) throws Exception {
        assertThat(drv.insert(DB, COLL, new ArrayList<>(List.of(doc)), null, true)).isEmpty();
    }

    /** A document that is deeper than allowed, stored by an older version or applied by replication. */
    private void seedDeep(Map<String, Object> doc) throws Exception {
        try (var ignored = drv.bypassNestingLimit()) {
            seed(doc);
        }
    }

    private List<Map<String, Object>> read(String coll) throws Exception {
        return drv.find(DB, coll, Doc.of(), null, null, 0, 0);
    }

    private Map<String, Object> only(String coll) throws Exception {
        List<Map<String, Object>> all = read(coll);
        assertThat(all).hasSize(1);
        return all.get(0);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> errors(Map<String, Object> answer) {
        List<Map<String, Object>> errors = (List<Map<String, Object>>) answer.get("writeErrors");
        return errors == null ? List.of() : errors;
    }

    private static void assertRefused(Map<String, Object> answer, int index, String message) {
        assertThat(errors(answer)).hasSize(1);
        assertThat(errors(answer).get(0).get("index")).isEqualTo(index);
        assertThat(errors(answer).get(0).get("code")).isEqualTo(15);
        assertThat(errors(answer).get(0).get("errmsg")).isEqualTo(message);
    }

    private static void assertCode15(Throwable t, String message) {
        assertThat(t).isInstanceOf(MorphiumDriverException.class).hasMessage(message);
        assertThat(((MorphiumDriverException) t).getMongoCode()).isEqualTo(15);
    }

    private Map<String, Object> update(Object filter, Object update, Object... options) throws Exception {
        Doc statement = Doc.of("q", filter, "u", update);

        for (int i = 0; i < options.length; i += 2) {
            statement.put((String) options[i], options[i + 1]);
        }

        return run(DB, "update", COLL, "updates", List.of(statement));
    }

    @Test
    public void insertAcceptsElementsUpToDepth180() throws Exception {
        assertThat(errors(run(DB, "insert", COLL, "documents", List.of(Doc.of("_id", 1, "x", nested(180, false)))))).isEmpty();
        assertThat(errors(run(DB, "insert", COLL, "documents", List.of(Doc.of("_id", 2, "x", nested(179, true)))))).isEmpty();
        assertThat(read(COLL)).hasSize(2);

        assertRefused(run(DB, "insert", COLL, "documents", List.of(Doc.of("_id", 3, "x", nested(181, false)))), 0, INSERT_MSG);
        assertRefused(run(DB, "insert", COLL, "documents", List.of(Doc.of("_id", 4, "x", nested(180, true)))), 0, INSERT_MSG);
        assertThat(read(COLL)).hasSize(2);
    }

    @Test
    public void orderedInsertStopsAtTheDeepDocument() throws Exception {
        Map<String, Object> answer = run(DB, "insert", COLL, "documents",
                                         List.of(Doc.of("_id", 1), Doc.of("_id", 2, "x", nested(181, false)), Doc.of("_id", 3)));

        assertThat(answer.get("n")).isEqualTo(1);
        assertRefused(answer, 1, INSERT_MSG);
        assertThat(read(COLL)).extracting(d -> d.get("_id")).containsExactly(1);
    }

    @Test
    public void unorderedInsertWritesTheOtherDocuments() throws Exception {
        Map<String, Object> answer = run(DB, "insert", COLL, "ordered", false, "documents",
                                         List.of(Doc.of("_id", 1), Doc.of("_id", 2, "x", nested(181, false)), Doc.of("_id", 3)));

        assertThat(answer.get("n")).isEqualTo(2);
        assertRefused(answer, 1, INSERT_MSG);
        assertThat(read(COLL)).extracting(d -> d.get("_id")).containsExactly(1, 3);
    }

    @Test
    public void orderedInsertReportsOnlyTheEarlierError() throws Exception {
        drv.createIndex(DB, COLL, Doc.of("k", 1), Doc.of("unique", true, "name", "k_1"));

        Map<String, Object> answer = run(DB, "insert", COLL, "documents",
                                         List.of(Doc.of("_id", 1, "k", 1), Doc.of("_id", 2, "k", 1), Doc.of("_id", 3, "x", nested(181, false))));

        assertThat(errors(answer)).hasSize(1);
        assertThat(errors(answer).get(0).get("code")).isEqualTo(11000);
        assertThat(answer.get("n")).isEqualTo(1);
    }

    @Test
    public void refusedInsertLeavesNoEventAndNoIndexEntry() throws Exception {
        drv.createIndex(DB, COLL, Doc.of("k", 1), Doc.of("unique", true, "name", "k_1"));
        long events = drv.getChangeStreamSequence();

        run(DB, "insert", COLL, "documents", List.of(Doc.of("_id", 1, "k", 7, "x", nested(181, false))));

        assertThat(drv.getChangeStreamSequence()).isEqualTo(events);
        seed(Doc.of("_id", 2, "k", 7));
    }

    @Test
    public void depthIsCheckedWithoutSizeLimit() throws Exception {
        drv.setMaxBsonObjectSize(0);

        assertRefused(run(DB, "insert", COLL, "documents", List.of(Doc.of("x", nested(181, false)))), 0, INSERT_MSG);
    }

    @Test
    public void insertRefusesVeryDeepDocumentWithoutStackOverflow() throws Exception {
        assertThat(drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("x", docs(100_000)))), null, true))
            .extracting(e -> e.get("code")).containsExactly(15);
        assertThat(read(COLL)).isEmpty();
    }

    @Test
    public void updateIsRefusedAndChangesNothing() throws Exception {
        seed(Doc.of("_id", 1, "x", 0, "y", 0));
        long events = drv.getChangeStreamSequence();

        Map<String, Object> answer = update(Doc.of("_id", 1), Doc.of("$set", Doc.of("y", 1, "x", nested(181, false))));

        assertRefused(answer, 0, UPDATE_MSG);
        assertThat(only(COLL)).containsEntry("x", 0).containsEntry("y", 0);
        assertThat(drv.getChangeStreamSequence()).isEqualTo(events);
        assertThat(errors(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("x", nested(180, false)))))).isEmpty();
        assertThat(errors(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("x", nested(179, true)))))).isEmpty();
        assertRefused(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("x", nested(180, true)))), 0, UPDATE_MSG);
    }

    @Test
    public void dottedPathCreatesDepth() throws Exception {
        seed(Doc.of("_id", 1));

        assertRefused(update(Doc.of("_id", 1), Doc.of("$set", Doc.of(path(181), 1))), 0, UPDATE_MSG);
        assertThat(only(COLL)).containsOnlyKeys("_id");
        assertThat(errors(update(Doc.of("_id", 1), Doc.of("$set", Doc.of(path(180), 1))))).isEmpty();
    }

    @Test
    public void veryLongPathLeavesTheCollectionReadable() throws Exception {
        seed(Doc.of("_id", 1));

        Map<String, Object> answer = update(Doc.of("_id", 1), Doc.of("$set", Doc.of(path(3000), 1)));

        assertThat(errors(answer)).hasSize(1);
        assertThat(only(COLL)).containsOnlyKeys("_id");
    }

    @Test
    public void pushAndRenameCreateDepth() throws Exception {
        seed(Doc.of("_id", 1, "l", new ArrayList<>(), "d", nested(100, false)));

        assertRefused(update(Doc.of("_id", 1), Doc.of("$push", Doc.of("l", nested(180, false)))), 0, UPDATE_MSG);
        assertRefused(update(Doc.of("_id", 1), Doc.of("$rename", Doc.of("d", path(90)))), 0, UPDATE_MSG);
        assertThat(only(COLL)).containsKeys("l", "d").doesNotContainKey("a");
        assertThat((List<?>) only(COLL).get("l")).isEmpty();
    }

    @Test
    public void multiUpdateStopsAtTheDeepDocument() throws Exception {
        seed(Doc.of("_id", 1, "d", 1));
        seed(Doc.of("_id", 2, "d", nested(100, false)));

        Map<String, Object> answer = update(Doc.of(), Doc.of("$rename", Doc.of("d", path(90))), "multi", true);

        assertRefused(answer, 0, UPDATE_MSG);
        assertThat(answer.get("nModified")).isEqualTo(1);
        assertThat(drv.find(DB, COLL, Doc.of("_id", 2), null, null, 0, 0).get(0)).containsKey("d");
    }

    @Test
    public void orderedUpdateAnswersWithWriteErrors() throws Exception {
        seed(Doc.of("_id", 1));
        List<Map<String, Object>> statements = List.of(
                Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("a1", 1))),
                Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("x", nested(181, false)))),
                Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("a3", 1))));

        assertRefused(run(DB, "update", COLL, "updates", statements), 1, UPDATE_MSG);
        assertThat(only(COLL)).containsKey("a1").doesNotContainKeys("x", "a3");

        assertRefused(run(DB, "update", COLL, "ordered", false, "updates", statements), 1, UPDATE_MSG);
        assertThat(only(COLL)).containsKey("a3").doesNotContainKey("x");
    }

    @Test
    public void upsertIsRefused() throws Exception {
        assertRefused(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("x", nested(181, false))), "upsert", true), 0, UPDATE_MSG);
        assertRefused(update(Doc.of("_id", 2), Doc.of("$set", Doc.of(path(181), 1)), "upsert", true), 0, UPDATE_MSG);
        assertRefused(update(Doc.of(path(181), 1), Doc.of("$set", Doc.of("y", 1)), "upsert", true), 0, UPDATE_MSG);
        assertRefused(update(Doc.of("_id", 3), Doc.of("x", nested(181, false)), "upsert", true), 0, UPDATE_MSG);
        assertThat(read(COLL)).isEmpty();
    }

    @Test
    public void replacementIsRefused() throws Exception {
        seed(Doc.of("_id", 1, "y", 0));

        assertRefused(update(Doc.of("_id", 1), Doc.of("x", nested(181, false))), 0, UPDATE_MSG);
        assertThat(only(COLL)).containsEntry("y", 0).doesNotContainKey("x");
        assertThat(errors(update(Doc.of("_id", 1), Doc.of("x", nested(180, false))))).isEmpty();
    }

    @Test
    public void findAndModifyFailsAsCommand() throws Exception {
        seed(Doc.of("_id", 1));

        assertThatThrownBy(() -> run(DB, "findAndModify", COLL, "query", Doc.of("_id", 1),
                                     "update", Doc.of("$set", Doc.of("x", nested(181, false)))))
            .satisfies(t -> assertCode15(t, FAM_MSG));
        assertThatThrownBy(() -> run(DB, "findAndModify", COLL, "query", Doc.of("_id", 2),
                                     "update", Doc.of("$set", Doc.of("x", nested(181, false))), "upsert", true))
            .satisfies(t -> assertCode15(t, FAM_MSG));
        assertThat(only(COLL)).containsOnlyKeys("_id");
    }

    @Test
    public void bulkWriteReportsPerOperation() throws Exception {
        seed(Doc.of("_id", 1));

        Map<String, Object> answer = run("admin", "bulkWrite", 1, "ordered", false,
                                         "nsInfo", List.of(Doc.of("ns", DB + "." + COLL)),
                                         "ops", List.of(Doc.of("insert", 0, "document", Doc.of("_id", 2, "x", nested(181, false))),
                                                 Doc.of("update", 0, "filter", Doc.of("_id", 1), "updateMods", Doc.of("$set", Doc.of("x", nested(181, false))))));

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> results = (List<Map<String, Object>>) ((Map<String, Object>) answer.get("cursor")).get("firstBatch");
        assertThat(results).extracting(r -> r.get("code")).containsExactly(15, 15);
        assertThat(results).extracting(r -> r.get("errmsg")).containsExactly(INSERT_MSG, UPDATE_MSG);
        assertThat(only(COLL)).containsOnlyKeys("_id");
    }

    @Test
    public void storeIsRefusedAsAWhole() throws Exception {
        seed(Doc.of("_id", 1, "y", 0));
        long events = drv.getChangeStreamSequence();

        assertThatThrownBy(() -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 2), Doc.of("_id", 1, "x", nested(181, false)))), null))
            .satisfies(t -> assertCode15(t, UPDATE_MSG));
        assertThatThrownBy(() -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("x", nested(181, false)))), null))
            .satisfies(t -> assertCode15(t, INSERT_MSG));
        assertThat(only(COLL)).containsEntry("y", 0);
        assertThat(drv.getChangeStreamSequence()).isEqualTo(events);
    }

    private String aggregateInto(Object stage) throws Exception {
        Map<String, Object> answer = run(DB, "aggregate", COLL, "cursor", Doc.of(),
                                         "pipeline", List.of(stage));
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(answer.get("code")).as(String.valueOf(answer.get("errmsg"))).isEqualTo(15);
        assertThat(answer.get("codeName")).isEqualTo("Overflow");
        return (String) answer.get("errmsg");
    }

    @Test
    public void outAndMergeAreRefused() throws Exception {
        seedDeep(Doc.of("_id", 1, "x", nested(181, false)));
        String expected = "Executor error during aggregate command on namespace: " + DB + "." + COLL + " :: caused by :: " + INSERT_MSG;

        assertThat(aggregateInto(Doc.of("$out", "target"))).endsWith(expected);
        assertThat(aggregateInto(Doc.of("$merge", Doc.of("into", "merged")))).endsWith(expected);
        assertThat(read("merged")).isEmpty();

        drv.insert(DB, "merged", new ArrayList<>(List.of(Doc.of("_id", 1, "y", 0))), null, true);
        assertThat(aggregateInto(Doc.of("$merge", Doc.of("into", "merged")))).endsWith(expected);
        assertThat(only("merged")).containsOnlyKeys("_id", "y");
    }

    private void assertOutKeepsTheTarget(int code) throws Exception {
        drv.insert(DB, "target", new ArrayList<>(List.of(Doc.of("_id", 100, "old", true))), null, true);

        Map<String, Object> answer = run(DB, "aggregate", COLL, "cursor", Doc.of(), "pipeline", List.of(Doc.of("$out", "target")));

        assertThat(answer.get("code")).as(String.valueOf(answer.get("errmsg"))).isEqualTo(code);
        assertThat(only("target")).containsEntry("old", true);
    }

    @Test
    public void outKeepsTheTargetWhenAResultIsTooDeep() throws Exception {
        // the first result is fine: nothing of the result may be written either
        seed(Doc.of("_id", 1));
        seedDeep(Doc.of("_id", 2, "x", nested(181, false)));

        assertOutKeepsTheTarget(15);
    }

    @Test
    public void outKeepsTheTargetWhenAResultIsTooLarge() throws Exception {
        seed(Doc.of("_id", 1));
        seed(Doc.of("_id", 2, "x", "x".repeat(2000)));
        drv.setMaxBsonObjectSize(1000);

        assertOutKeepsTheTarget(10334);
    }

    @Test
    public void oldDeepDocumentCanBeRepairedButNotMadeDeeper() throws Exception {
        seedDeep(Doc.of("_id", 1, "x", nested(300, false), "y", 0));

        assertThat(errors(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("y", 1))))).isEmpty();
        assertRefused(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("z", nested(301, false)))), 0, UPDATE_MSG);
        assertThat(errors(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("z", nested(250, false)))))).isEmpty();
        assertThat(errors(update(Doc.of("_id", 1), Doc.of("$unset", Doc.of("x", 1, "z", 1))))).isEmpty();
        assertThat(only(COLL)).containsOnlyKeys("_id", "y");
        assertRefused(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("x", nested(181, false)))), 0, UPDATE_MSG);
    }

    @Test
    public void storeReplacesOldDeepDocumentButNotWithADeeperOne() throws Exception {
        seedDeep(Doc.of("_id", 1, "x", nested(300, false)));

        drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 1, "x", nested(300, false), "y", 1))), null);
        assertThat(only(COLL)).containsEntry("y", 1);
        assertThatThrownBy(() -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 1, "x", nested(301, false)))), null))
            .satisfies(t -> assertCode15(t, UPDATE_MSG));
    }

    @Test
    public void bypassScopeRestoresThePreviousValue() throws Exception {
        try (var outer = drv.bypassNestingLimit()) {
            try (var inner = drv.bypassNestingLimit()) {
                seed(Doc.of("_id", 1, "x", nested(181, false)));
            }

            seed(Doc.of("_id", 2, "x", nested(181, false)));
        }

        assertThat(drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 3, "x", nested(181, false)))), null, true)).hasSize(1);
    }

    private Map<String, Object> aggregate(Object... stages) throws Exception {
        return run(DB, "aggregate", COLL, "cursor", Doc.of(), "pipeline", List.of(stages));
    }

    private static void assertReplyRefused(Map<String, Object> answer) {
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(answer.get("code")).isEqualTo(15);
        assertThat(answer.get("codeName")).isEqualTo("Overflow");
        assertThat((String) answer.get("errmsg")).endsWith("cannot convert document to BSON because it exceeds the limit of 200 levels of nesting");
    }

    @Test
    public void aggregationResultsUpToDepth200() throws Exception {
        seedDeep(Doc.of("_id", 1, "x", nested(200, false)));
        assertThat(aggregate(Doc.of("$match", Doc.of("_id", 1))).get("ok")).isEqualTo(1.0);

        seedDeep(Doc.of("_id", 2, "x", nested(201, false)));
        assertReplyRefused(aggregate(Doc.of("$match", Doc.of("_id", 2))));
        assertReplyRefused(aggregate(Doc.of("$sort", Doc.of("_id", 1)), Doc.of("$limit", 2)));
    }

    @Test
    public void aPipelineThatMultipliesDepthIsRefused() throws Exception {
        seed(Doc.of("_id", 1, "x", 1));
        Object wrapped = "$x";

        for (int i = 0; i < 90; i++) {
            wrapped = Doc.of("a", wrapped);
        }

        List<Object> stages = new ArrayList<>();

        for (int i = 0; i < 100; i++) {
            stages.add(Doc.of("$addFields", Doc.of("x", wrapped)));
        }

        assertReplyRefused(aggregate(stages.toArray()));
    }
}
