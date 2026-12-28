package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * GH-401: $currentDate with a timestamp, the times of a reply and conversions and arithmetic on dates and timestamps.
 * Every expectation is the answer of MongoDB 9.
 */
@Tag("core")
public class TimestampAndDateParityTest extends MultiDriverTestBase {

    private static final String COLL = "timestamp_date_parity";

    private interface Command<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T with(Morphium m, Command<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static void fill(Morphium m) throws Exception {
        with(m, con -> new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute());
        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
             .setDocuments(List.of(Doc.of("_id", 1, "t", new MongoTimestamp(100, 5), "d", new Date(100000), "s", "a"))).execute());
    }

    private static Object eval(Morphium m, Object expression) throws Exception {
        List<Map<String, Object>> result = with(m, con -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                                           .setPipeline(List.of(Doc.of("$project", Doc.of("_id", 0, "r", expression)))).execute());
        return result.get(0).get("r");
    }

    private static void refused(Morphium m, int code, Object expression) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> eval(m, expression), expression.toString());
        assertEquals(code, ((Number) e.getMongoCode()).intValue(), expression + ": " + e.getMessage());
    }

    private static Map<String, Object> op(String operator, Object operand) {
        return Doc.of(operator, operand);
    }

    private static Map<String, Object> convert(Object input, Object to, Object onError) {
        Map<String, Object> spec = Doc.of("input", input, "to", to);

        if (onError != null) {
            spec.put("onError", onError);
        }

        return Doc.of("$convert", spec);
    }

    private static List<Object> list(Object... v) {
        return Arrays.asList(v);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void toBoolOfNullAndNumbers(Morphium m) throws Exception {
        try (m) {
            fill(m);
            assertNull(eval(m, op("$toBool", null)));
            assertNull(eval(m, op("$toBool", "$missing")));
            assertEquals(false, eval(m, op("$toBool", 0)));
            assertEquals(false, eval(m, op("$toBool", 0.0)));
            assertEquals(true, eval(m, op("$toBool", 1)));
            assertEquals(true, eval(m, op("$toBool", -2.5)));
            assertEquals(true, eval(m, op("$toBool", "false")));
            assertEquals(false, eval(m, op("$toBool", false)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void currentDate(Morphium m) throws Exception {
        try (m) {
            for (Object spec : list(true, false, Doc.of("$type", "date"))) {
                fill(m);
                update(m, spec);
                assertInstanceOf(Date.class, x(m), spec.toString());
            }

            fill(m);
            update(m, Doc.of("$type", "timestamp"));
            assertInstanceOf(MongoTimestamp.class, x(m));
            MongoTimestamp first = (MongoTimestamp) x(m);
            assertEquals(System.currentTimeMillis() / 1000.0, first.getTime(), 60.0);
            update(m, Doc.of("$type", "timestamp"));
            assertEquals(1, ((MongoTimestamp) x(m)).compareTo(first), "timestamps grow");

            for (Object spec : list(1, "date", null, Doc.of(), Doc.of("$type", "bogus"), Doc.of("$type", 1), Doc.of("y", 1), Doc.of("$type", "timestamp", "y", 1))) {
                fill(m);
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> update(m, spec), String.valueOf(spec));
                // a write error of the statement, the code is in the message or the exception
                assertEquals(2, ((Number) e.getMongoCode()).intValue(), spec + ": " + e.getMessage());
                assertEquals(null, x(m), "nothing written for " + spec);
            }
        }
    }

    private static void update(Morphium m, Object spec) throws Exception {
        Map<String, Object> fields = new java.util.LinkedHashMap<>();
        fields.put("x", spec);
        with(m, con -> new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
             .addUpdate(Doc.of("_id", 1), Doc.of("$currentDate", fields), null, false, false, null, null, null).execute());
    }

    private static Object x(Morphium m) throws Exception {
        return with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(Doc.of("_id", 1)).execute()).get(0).get("x");
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void repliesCarryTimestamps(Morphium m) throws Exception {
        try (m) {
            fill(m);
            Map<String, Object> reply = with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                                             .setDocuments(List.of(Doc.of("_id", 2))).execute());
            assertInstanceOf(MongoTimestamp.class, reply.get("operationTime"));
            assertInstanceOf(MongoTimestamp.class, ((Map<?, ?>) reply.get("$clusterTime")).get("clusterTime"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void conversions(Morphium m) throws Exception {
        try (m) {
            fill(m);

            for (String o : list("$toLong", "$toInt", "$toDouble", "$toDecimal").stream().map(String.class::cast).toList()) {
                refused(m, 241, op(o, "$t"));
            }

            refused(m, 241, op("$toInt", "$d"));
            assertEquals(100000L, eval(m, op("$toLong", "$d")));
            assertEquals(100000.0, eval(m, op("$toDouble", "$d")));
            assertEquals(0, new BigDecimal("100000").compareTo(new BigDecimal(eval(m, op("$toDecimal", "$d")).toString())));
            assertEquals("Timestamp(100, 5)", eval(m, op("$toString", "$t")));
            assertEquals("1970-01-01T00:01:40.000Z", eval(m, op("$toString", "$d")));
            assertEquals(true, eval(m, op("$toBool", "$t")));
            assertEquals(true, eval(m, op("$toBool", "$d")));
            assertEquals(new Date(100000), eval(m, op("$toDate", "$t")));
            assertEquals(null, eval(m, op("$toLong", "$missing")));

            for (Object to : list("long", "int", "double", "decimal", "objectId", 16, 18, 1)) {
                refused(m, 241, convert("$t", to, null));
                assertEquals("E", eval(m, convert("$t", to, "E")), "onError " + to);
            }

            for (Object to : list("string", 2)) {
                assertEquals("Timestamp(100, 5)", eval(m, convert("$t", to, "E")));
                assertEquals("1970-01-01T00:01:40.000Z", eval(m, convert("$d", to, null)));
            }

            for (Object to : list("date", 9)) {
                assertEquals(new Date(100000), eval(m, convert("$t", to, null)));
                assertEquals(new Date(100000), eval(m, convert("$d", to, null)));
            }

            for (Object to : list("int", "objectId", 16)) {
                refused(m, 241, convert("$d", to, null));
                assertEquals("E", eval(m, convert("$d", to, "E")), "onError " + to);
            }

            assertEquals(100000L, eval(m, convert("$d", "long", "E")));
            assertEquals(100000.0, eval(m, convert("$d", 1, null)));
            assertEquals(true, eval(m, convert("$t", "bool", null)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arithmetic(Morphium m) throws Exception {
        try (m) {
            fill(m);
            assertEquals(new Date(100001), eval(m, op("$add", list("$d", 1))));
            assertEquals(new Date(100001), eval(m, op("$add", list(1, "$d"))));
            assertEquals(new Date(100002), eval(m, op("$add", list("$d", 1.5))));
            assertEquals(new Date(100003), eval(m, op("$add", list("$d", 1, 2L))));
            assertEquals(null, eval(m, op("$add", list("$d", null))));
            assertEquals(null, eval(m, op("$add", list("$d", "$missing"))));
            refused(m, 16612, op("$add", list("$d", "$d")));
            refused(m, 14, op("$add", list("$t", 1)));
            refused(m, 14, op("$add", list("$d", "$t")));
            refused(m, 14, op("$add", list("$t", null)));
            refused(m, 14, op("$add", list("$d", "$s")));

            assertEquals(new Date(99999), eval(m, op("$subtract", list("$d", 1))));
            assertEquals(new Date(99998), eval(m, op("$subtract", list("$d", 1.5))));
            assertEquals(0L, eval(m, op("$subtract", list("$d", "$d"))));
            assertEquals(1000L, eval(m, op("$subtract", list(op("$add", list("$d", 1000)), "$d"))));
            assertEquals(null, eval(m, op("$subtract", list("$d", null))));
            assertEquals(null, eval(m, op("$subtract", list(null, "$d"))));
            refused(m, 14, op("$subtract", list("$t", 1)));
            refused(m, 14, op("$subtract", list("$t", "$t")));
            refused(m, 14, op("$subtract", list("$d", "$t")));
            refused(m, 14, op("$subtract", list("$d", "$s")));
            refused(m, 14, op("$subtract", list(1, "$d")));
            refused(m, 14, op("$subtract", list(1, "$t")));

            refused(m, 14, op("$multiply", list("$t", 2)));
            refused(m, 14, op("$multiply", list("$d", 2)));
            refused(m, 14, op("$multiply", list("$d", null)));
            assertEquals(null, eval(m, op("$multiply", list(null, "$d"))));
            assertEquals(6.0, ((Number) eval(m, op("$multiply", list(2, 3)))).doubleValue());
        }
    }
}
