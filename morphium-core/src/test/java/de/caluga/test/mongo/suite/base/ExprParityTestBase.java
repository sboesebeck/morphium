package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Assumptions;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Helpers for the parity tests of aggregation expressions. Every expectation is the answer of MongoDB 9.0; numbers are compared
 * with their Java class, because a shell hides the difference between an int and an integral double.
 */
public abstract class ExprParityTestBase extends MultiDriverTestBase {

    protected interface Command<T> {
        T run(MongoConnection con) throws Exception;
    }

    protected static <T> T with(Morphium m, Command<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    /** replaces the content of the collection */
    @SafeVarargs
    protected static void fill(Morphium m, String coll, Map<String, Object>... docs) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(coll).execute());
        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(Arrays.asList(docs)).execute());
    }

    protected static List<Map<String, Object>> aggregate(Morphium m, String coll, List<Map<String, Object>> pipeline) throws Exception {
        return with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setPipeline(pipeline).execute());
    }

    /** the value of the expression, projected from the first document of the collection */
    protected static Object eval(Morphium m, String coll, Object expression) throws Exception {
        return aggregate(m, coll, List.of(Doc.of("$sort", Doc.of("_id", 1)), Doc.of("$limit", 1),
                Doc.of("$project", Doc.of("_id", 0, "r", expression)))).get(0).get("r");
    }

    protected static void check(Morphium m, String coll, Object expected, Object expression) throws Exception {
        Object actual;

        try {
            actual = eval(m, coll, expression);
        } catch (Exception e) {
            throw new AssertionError(expression + ": " + e.getMessage(), e);
        }

        same(expected, actual, String.valueOf(expression));
    }

    /** equal values of the same Java class, also inside of lists and documents */
    protected static void same(Object expected, Object actual, String what) {
        if (expected instanceof BigDecimal d) {
            assertInstanceOf(BigDecimal.class, actual instanceof org.bson.types.Decimal128 x ? x.bigDecimalValue() : actual, what);
            assertEquals(0, d.compareTo(new BigDecimal(actual.toString())), what + " answered " + actual);
        } else if (expected instanceof List<?> l) {
            assertInstanceOf(List.class, actual, what);
            List<?> a = (List<?>) actual;
            assertEquals(l.size(), a.size(), what + " answered " + a);

            for (int i = 0; i < l.size(); i++) {
                same(l.get(i), a.get(i), what + " at " + i);
            }
        } else if (expected instanceof Map<?, ?> map) {
            assertInstanceOf(Map.class, actual, what);
            Map<?, ?> a = (Map<?, ?>) actual;
            assertEquals(map.keySet(), a.keySet(), what + " answered " + a);

            for (Map.Entry<?, ?> e : map.entrySet()) {
                same(e.getValue(), a.get(e.getKey()), what + "." + e.getKey());
            }
        } else {
            assertEquals(expected, actual, what + (actual == null ? "" : " answered a " + actual.getClass().getSimpleName()));
        }
    }

    protected static void refused(Morphium m, String coll, int code, Object expression) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> eval(m, coll, expression), String.valueOf(expression));
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), expression + ": " + e.getMessage());
    }

    protected static void refusedPipeline(Morphium m, String coll, int code, List<Map<String, Object>> pipeline) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> aggregate(m, coll, pipeline), String.valueOf(pipeline));
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), pipeline + ": " + e.getMessage());
    }

    /** skips on a MongoDB that is too old; the InMemoryDriver and PoppyDB implement the newer behaviour, whatever they report */
    protected static void requireMongo(Morphium m, int major, int minor) throws Exception {
        if (isInMemoryBacked(m)) {
            return;
        }

        String[] version = m.runCommand("buildInfo", "none", Doc.of("buildInfo", 1)).get(0).get("version").toString().split("\\.");
        int has = Integer.parseInt(version[0]) * 100 + Integer.parseInt(version[1]);
        Assumptions.assumeTrue(has >= major * 100 + minor, "needs MongoDB " + major + "." + minor);
    }

    protected static List<Object> list(Object... v) {
        return new ArrayList<>(Arrays.asList(v));
    }

    protected static Map<String, Object> op(String operator, Object operand) {
        Map<String, Object> ret = new LinkedHashMap<>();
        ret.put(operator, operand);
        return ret;
    }

    /** as Doc.of, for any number of pairs */
    protected static Map<String, Object> doc(Object... pairs) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (int k = 0; k < pairs.length; k += 2) {
            ret.put((String) pairs[k], pairs[k + 1]);
        }

        return ret;
    }
}
