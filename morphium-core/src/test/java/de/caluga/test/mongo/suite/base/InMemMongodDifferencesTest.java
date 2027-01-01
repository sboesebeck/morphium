package de.caluga.test.mongo.suite.base;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;

/**
 * #584: places where the in-memory driver answered differently from mongod. The expected values are what mongod
 * answers; the test runs on mongod (pooled driver) and on the in-memory driver, so a wrong expectation shows on
 * the first.
 */
@Tag("core")
public class InMemMongodDifferencesTest extends MultiDriverTestBase {

    private static String outcome(Op op) {
        try {
            op.run();
            return "ok";
        } catch (MorphiumDriverException e) {
            return e.getMongoCode() instanceof Number n ? "code " + n.intValue() : "no code: " + e.getMessage();
        } catch (Exception e) {
            return "raw " + e.getClass().getSimpleName();
        }
    }

    @FunctionalInterface
    private interface Op {
        Object run() throws Exception;
    }

    @SuppressWarnings("unchecked")
    private static Object parsedQuery(Morphium m, Map<String, Object> explained) {
        Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("explain", explained, "verbosity", "queryPlanner"));
        Object planner = answer.get("queryPlanner");
        return planner instanceof Map<?, ?> p ? ((Map<String, Object>) p).get("parsedQuery") : "no queryPlanner: " + answer;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void explainOfAWrappedCommandPlansItsFilter(Morphium m) throws Exception {
        String coll = "explain_584";
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(Doc.of("_id", 1, "a", 1))).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }

        Map<String, Object> filter = Doc.of("a", 1);
        Map<String, Map<String, Object>> commands = new LinkedHashMap<>();
        commands.put("find", Doc.of("find", coll, "filter", filter));
        commands.put("delete", Doc.of("delete", coll, "deletes", List.of(Doc.of("q", filter, "limit", 1))));
        commands.put("update", Doc.of("update", coll, "updates", List.of(Doc.of("q", filter, "u", Doc.of("$set", Doc.of("b", 1))))));
        commands.put("findAndModify", Doc.of("findAndModify", coll, "query", filter, "update", Doc.of("$set", Doc.of("b", 1))));
        commands.put("distinct", Doc.of("distinct", coll, "key", "a", "query", filter));
        commands.put("aggregate", Doc.of("aggregate", coll, "pipeline", List.of(Doc.of("$match", filter)), "cursor", Doc.of()));
        commands.put("count", Doc.of("count", coll, "query", filter));

        Map<String, String> parsed = new LinkedHashMap<>();
        commands.forEach((name, command) -> parsed.put(name, String.valueOf(parsedQuery(m, command))));
        Map<String, String> empty = new LinkedHashMap<>();
        parsed.forEach((name, q) -> { if (q.equals("{}") || q.startsWith("no queryPlanner")) empty.put(name, q); });
        assertEquals(Map.of(), empty, "explain must plan the filter of the wrapped command: " + parsed);

        // the statistics of the same commands are answered too
        Map<String, Object> stats = new LinkedHashMap<>();
        commands.forEach((name, command) -> {
            Map<String, Object> answer = CollectionValidatorTest.run(m, m.getDatabase(), Doc.of("explain", command, "verbosity", "executionStats"));
            stats.put(name, answer.get("ok") instanceof Number n && n.doubleValue() == 1 && answer.get("executionStats") != null ? "ok" : String.valueOf(answer));
        });
        Map<String, Object> expectedStats = new LinkedHashMap<>();
        commands.keySet().forEach(name -> expectedStats.put(name, "ok"));
        assertEquals(expectedStats, stats);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aCappedCollectionWithoutMaxTakesInserts(Morphium m) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            String coll = "capped_no_max_584";
            new CreateCommand(con).setDb(m.getDatabase()).setColl(coll).setCapped(true).setSize(100_000).execute();
            assertEquals("ok", outcome(() -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll)
                .setDocuments(List.of(Doc.of("_id", 1, "v", "x"), Doc.of("_id", 2, "v", "y"))).execute()));
            assertEquals(2, new CountMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setQuery(Doc.of()).getCount());
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }
}
