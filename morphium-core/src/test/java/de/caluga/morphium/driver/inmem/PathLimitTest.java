package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.WatchCommand;

/** A dotted path with more than 255 dots is refused before it is split or applied. */
@Tag("inmemory")
public class PathLimitTest {

    private static final String DB = "path_db";
    private static final String COLL = "docs";
    private static final String KEY_MSG = "Field paths cannot contain more than 255 '.'";
    private static final String PATH_MSG = "FieldPath is too long";

    /** 255 dots, the longest accepted path */
    private static final String LONGEST = path(255);
    private static final String TOO_LONG = path(256);

    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 1, "x", new ArrayList<>(List.of(1))))), null, true);
    }

    @AfterEach
    public void tearDown() {
        drv.close();
    }

    private static String path(int dots) {
        return "a" + ".a".repeat(dots);
    }

    private Map<String, Object> run(Object... command) throws Exception {
        Map<String, Object> data = new LinkedHashMap<>();

        for (int i = 0; i < command.length; i += 2) {
            data.put((String) command[i], command[i + 1]);
        }

        data.put("$db", DB);
        GenericCommand cmd = new GenericCommand(drv);
        cmd.setDb(DB);
        cmd.setColl(COLL);
        cmd.setCmdData(data);
        return drv.readSingleAnswer(drv.runCommand(cmd));
    }

    private Map<String, Object> update(Object filter, Object update, Object... options) throws Exception {
        Doc statement = Doc.of("q", filter, "u", update);

        for (int i = 0; i < options.length; i += 2) {
            statement.put((String) options[i], options[i + 1]);
        }

        return run("update", COLL, "updates", List.of(statement));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> errors(Map<String, Object> answer) {
        List<Map<String, Object>> errors = (List<Map<String, Object>>) answer.get("writeErrors");
        return errors == null ? List.of() : errors;
    }

    private static void assertWriteError(Map<String, Object> answer, int code, String message) {
        assertThat(errors(answer)).extracting(e -> e.get("code")).containsExactly(code);
        assertThat((String) errors(answer).get(0).get("errmsg")).endsWith(message);
    }

    private void assertRefused(int code, String message, Object... command) {
        assertThatThrownBy(() -> run(command)).isInstanceOfSatisfying(MorphiumDriverException.class, e -> {
            assertThat(e.getMongoCode()).isEqualTo(code);
            assertThat(e.getMessage()).endsWith(message);
        });
    }

    private void assertUnchanged() throws Exception {
        List<Map<String, Object>> all = drv.find(DB, COLL, Doc.of(), null, null, 0, 0);
        assertThat(all).containsExactly(Doc.of("_id", 1, "x", List.of(1)));
    }

    private List<Doc> keyOperators(String path) {
        return List.of(Doc.of("$set", Doc.of(path, 1)), Doc.of("$setOnInsert", Doc.of(path, 1)), Doc.of("$unset", Doc.of(path, 1)),
                       Doc.of("$inc", Doc.of(path, 1)), Doc.of("$mul", Doc.of(path, 1)), Doc.of("$min", Doc.of(path, 1)),
                       Doc.of("$max", Doc.of(path, 1)), Doc.of("$push", Doc.of(path, 1)), Doc.of("$addToSet", Doc.of(path, 1)),
                       Doc.of("$pull", Doc.of(path, 1)), Doc.of("$pop", Doc.of(path, 1)), Doc.of("$currentDate", Doc.of(path, true)),
                       Doc.of("$bit", Doc.of(path, Doc.of("or", 1))), Doc.of("$rename", Doc.of(path, "b")),
                       Doc.of("$rename", Doc.of("x", path)));
    }

    @Test
    public void everyUpdateOperatorRefusesATooLongPath() throws Exception {
        for (Doc op : keyOperators(TOO_LONG)) {
            assertWriteError(update(Doc.of("_id", 1), op), 10396001, KEY_MSG);
        }

        assertWriteError(update(Doc.of("_id", 2), Doc.of("$set", Doc.of(TOO_LONG, 1)), "upsert", true), 10396001, KEY_MSG);
        assertUnchanged();
    }

    @Test
    public void theLongestPathIsNotRefusedByTheLimit() throws Exception {
        for (Doc op : keyOperators(LONGEST)) {
            // writing creates a document that is too deep, which is another refusal
            assertThat(errors(update(Doc.of("_id", 1), op))).as(op.toString()).extracting(e -> e.get("code"))
                .doesNotContain(10396001, 5729100);
        }
    }

    private List<Doc> filters(String path) {
        return List.of(Doc.of(path, 1), Doc.of(path, Doc.of("$gt", 1)), Doc.of("$and", List.of(Doc.of(path, 1))),
                       Doc.of("$or", List.of(Doc.of(path, 1))), Doc.of("$nor", List.of(Doc.of(path, 1))),
                       Doc.of("x", Doc.of("$elemMatch", Doc.of(path, 1))), Doc.of("x", Doc.of("$not", Doc.of("$elemMatch", Doc.of(path, 1)))),
                       Doc.of("x", Doc.of("$all", List.of(Doc.of("$elemMatch", Doc.of(path, 1))))),
                       Doc.of("$expr", Doc.of("$eq", List.of("$" + path, 1))));
    }

    @Test
    public void filtersRefuseATooLongPath() throws Exception {
        for (Doc filter : filters(TOO_LONG)) {
            assertRefused(5729100, PATH_MSG, "find", COLL, "filter", filter);
            assertWriteError(update(filter, Doc.of("$set", Doc.of("y", 1))), 5729100, PATH_MSG);
            assertWriteError(update(filter, Doc.of("$set", Doc.of("y", 1)), "upsert", true), 5729100, PATH_MSG);
            assertWriteError(run("delete", COLL, "deletes", List.of(Doc.of("q", filter, "limit", 0))), 5729100, PATH_MSG);
        }

        assertRefused(5729100, PATH_MSG, "count", COLL, "query", Doc.of(TOO_LONG, 1));
        assertRefused(5729100, PATH_MSG, "findAndModify", COLL, "query", Doc.of(TOO_LONG, 1), "update", Doc.of("$set", Doc.of("y", 1)));
        assertThatThrownBy(() -> drv.find(DB, "missing", Doc.of(TOO_LONG, 1), null, null, 0, 0)).hasMessage(PATH_MSG);
        assertUnchanged();

        for (Doc filter : filters(LONGEST)) {
            run("find", COLL, "filter", filter);
        }
    }

    @Test
    public void pullConditionAndArrayFilters() throws Exception {
        assertWriteError(update(Doc.of("_id", 1), Doc.of("$pull", Doc.of("x", Doc.of(TOO_LONG, 1)))), 5729100, PATH_MSG);
        assertWriteError(update(Doc.of("_id", 1), Doc.of("$set", Doc.of("x.$[e]", 2)), "arrayFilters", List.of(Doc.of("e." + LONGEST, 1))),
                         5729100, PATH_MSG);
        assertUnchanged();
    }

    @Test
    public void sortProjectionAndFields() throws Exception {
        assertRefused(15, PATH_MSG, "find", COLL, "sort", Doc.of(TOO_LONG, 1));
        assertRefused(15, PATH_MSG, "find", COLL, "projection", Doc.of(TOO_LONG, 1));
        assertRefused(15, PATH_MSG, "find", COLL, "projection", Doc.of("y", "$" + TOO_LONG));
        assertRefused(15, PATH_MSG, "findAndModify", COLL, "query", Doc.of("_id", 1), "sort", Doc.of(TOO_LONG, 1),
                      "update", Doc.of("$set", Doc.of("y", 1)));
        assertRefused(15, PATH_MSG, "findAndModify", COLL, "query", Doc.of("_id", 1), "fields", Doc.of(TOO_LONG, 1),
                      "update", Doc.of("$set", Doc.of("y", 1)));
        assertRefused(15, PATH_MSG, "findAndModify", COLL, "query", Doc.of("_id", 1), "fields", Doc.of(TOO_LONG, 1), "remove", true);
        assertUnchanged();

        run("find", COLL, "sort", Doc.of(LONGEST, 1), "projection", Doc.of(LONGEST, 1));
    }

    @Test
    public void indexKeysAreCheckedBeforeTheFirstIndexIsCreated() throws Exception {
        int before = drv.getIndexes(DB, COLL).size();

        assertRefused(10396001, KEY_MSG, "createIndexes", COLL, "indexes",
                      List.of(Doc.of("name", "ok", "key", Doc.of("y", 1)), Doc.of("name", "long", "key", Doc.of(TOO_LONG, 1))));
        assertRefused(5729100, PATH_MSG, "createIndexes", COLL, "indexes",
                      List.of(Doc.of("name", "ok", "key", Doc.of("y", 1)),
                              Doc.of("name", "p", "key", Doc.of("z", 1), "partialFilterExpression", Doc.of(TOO_LONG, 1))));
        assertThatThrownBy(() -> drv.createIndex(DB, COLL, Doc.of(TOO_LONG, 1), Doc.of("name", "direct"))).hasMessage(KEY_MSG);
        assertThat(drv.getIndexes(DB, COLL)).hasSize(before);

        run("createIndexes", COLL, "indexes", List.of(Doc.of("name", "longest", "key", Doc.of(LONGEST, 1))));
    }

    private void assertPipelineRefused(Object... stages) throws Exception {
        Map<String, Object> answer = run("aggregate", COLL, "cursor", Doc.of(), "pipeline", List.of(stages));
        assertThat(answer.get("code")).as(List.of(stages).toString().substring(0, 20) + answer.get("errmsg")).isEqualTo(15);
        assertThat((String) answer.get("errmsg")).endsWith(PATH_MSG);
    }

    @Test
    public void pipelinesAreCheckedBeforeTheFirstStage() throws Exception {
        assertPipelineRefused(Doc.of("$match", Doc.of(TOO_LONG, 1)));
        assertPipelineRefused(Doc.of("$match", Doc.of("$expr", Doc.of("$eq", List.of("$" + TOO_LONG, 1)))));
        assertPipelineRefused(Doc.of("$project", Doc.of("y", "$" + TOO_LONG)));
        assertPipelineRefused(Doc.of("$project", Doc.of(TOO_LONG, 1)));
        assertPipelineRefused(Doc.of("$group", Doc.of("_id", "$" + TOO_LONG)));
        assertPipelineRefused(Doc.of("$sort", Doc.of(TOO_LONG, 1)));
        assertPipelineRefused(Doc.of("$unset", TOO_LONG));
        assertPipelineRefused(Doc.of("$unset", List.of("y", TOO_LONG)));
        assertPipelineRefused(Doc.of("$lookup", Doc.of("from", "o", "localField", TOO_LONG, "foreignField", "y", "as", "r")));
        assertPipelineRefused(Doc.of("$facet", Doc.of("f", List.of(Doc.of("$match", Doc.of(TOO_LONG, 1))))));
        // nothing of the pipeline runs: the $out before the refused stage would empty the collection
        assertPipelineRefused(Doc.of("$match", Doc.of("_id", 2)), Doc.of("$out", COLL), Doc.of("$sort", Doc.of(TOO_LONG, 1)));
        assertUnchanged();

        // a value that is compared, not read as a path
        assertThat(run("aggregate", COLL, "cursor", Doc.of(), "pipeline", List.of(Doc.of("$match", Doc.of("y", "$" + TOO_LONG))))
                   .get("ok")).isEqualTo(1.0);
    }

    @Test
    public void aVeryLongPathIsRefusedWithoutBuildingIt() throws Exception {
        String huge = path(100_000);

        assertWriteError(update(Doc.of("_id", 1), Doc.of("$set", Doc.of(huge, 1))), 10396001, KEY_MSG);
        assertWriteError(update(Doc.of("_id", 1), Doc.of("$unset", Doc.of(huge, 1))), 10396001, KEY_MSG);
        assertWriteError(update(Doc.of(huge, 1), Doc.of("$set", Doc.of("y", 1)), "upsert", true), 5729100, PATH_MSG);
        assertRefused(5729100, PATH_MSG, "find", COLL, "filter", Doc.of(huge, 1));
        assertRefused(10396001, KEY_MSG, "createIndexes", COLL, "indexes", List.of(Doc.of("name", "h", "key", Doc.of(huge, 1))));
        assertUnchanged();
    }

    @Test
    public void aChangeStreamPipelineIsRefusedAtTheSubscription() throws Exception {
        WatchCommand watch = new WatchCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
            .setPipeline(List.of(Doc.of("$match", Doc.of(TOO_LONG, 1))))
            .setCb(new DriverTailableIterationCallback() {
                @Override
                public void incomingData(Map<String, Object> data, long dur) {
                }

                @Override
                public boolean isContinued() {
                    return false;
                }
            });

        assertThatThrownBy(() -> drv.runCommand(watch)).isInstanceOfSatisfying(MorphiumDriverException.class,
                e -> assertThat(e.getMongoCode()).isEqualTo(15));
        assertThatThrownBy(() -> drv.watch(watch)).isInstanceOfSatisfying(MorphiumDriverException.class,
                e -> assertThat(e.getMongoCode()).isEqualTo(15));
    }

    @Test
    public void distinctIsNotLimited() throws Exception {
        assertThat((List<?>) run("distinct", COLL, "key", TOO_LONG).get("values")).isEmpty();
    }
}
