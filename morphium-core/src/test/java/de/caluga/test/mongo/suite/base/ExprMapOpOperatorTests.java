package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.aggregation.Expr;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * #400: these MapOpExpr operators returned their own JSON shape from {@code evaluate()} instead of a
 * value. Each is checked in mongod's document form (as the in-memory driver receives it) against
 * the result documented for mongod.
 */
@Tag("core")
public class ExprMapOpOperatorTests {

    private static Map<String, Object> doc(Object... keyValue) {
        Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 0; i < keyValue.length; i += 2) {
            map.put((String) keyValue[i], keyValue[i + 1]);
        }

        return map;
    }

    private static Object eval(Map<String, Object> expression, Map<String, Object> context) {
        return Expr.parse(expression).evaluate(context);
    }

    private static Object eval(Map<String, Object> expression) {
        return eval(expression, new HashMap<>());
    }

    // 2026-03-05T14:07:09.123Z, a Thursday in ISO week 10
    private static final Date DATE = Date.from(Instant.parse("2026-03-05T14:07:09.123Z"));

    @Test
    public void reduceFoldsWithValueAndThis() {
        Map<String, Object> sum = Map.of("$reduce", doc("input", "$items", "initialValue", 0,
                                                        "in", Map.of("$add", List.of("$$value", "$$this"))));

        assertEquals(10.0, ((Number) eval(sum, UtilsMap.of("items", List.of(1, 2, 3, 4)))).doubleValue());
        assertEquals(0, eval(sum, UtilsMap.of("items", List.of())));
        assertNull(eval(sum, new HashMap<>()));
    }

    @Test
    public void reduceDoesNotLeakVariablesIntoTheContext() {
        Map<String, Object> context = new HashMap<>(UtilsMap.of("items", List.of("a", "b")));
        eval(Map.of("$reduce", doc("input", "$items", "initialValue", "",
                                   "in", Map.of("$concat", List.of("$$value", "$$this")))), context);

        assertEquals(Map.of("items", List.of("a", "b")), context);
    }

    @Test
    public void zipShortestAndLongest() {
        Map<String, Object> ctx = UtilsMap.of("a", List.of(1, 2, 3), "b", List.of("x", "y"));

        assertEquals(List.of(List.of(1, "x"), List.of(2, "y")),
                     eval(Map.of("$zip", doc("inputs", List.of("$a", "$b"))), ctx));
        assertEquals(List.of(List.of(1, "x"), List.of(2, "y"), Arrays.asList(3, null)),
                     eval(Map.of("$zip", doc("inputs", List.of("$a", "$b"), "useLongestLength", true)), ctx));
        assertEquals(List.of(List.of(1, "x"), List.of(2, "y"), List.of(3, "-")),
                     eval(Map.of("$zip", doc("inputs", List.of("$a", "$b"), "useLongestLength", true, "defaults", List.of(0, "-"))), ctx));
        assertNull(eval(Map.of("$zip", doc("inputs", List.of("$a", "$missing"))), ctx));
    }

    @Test
    public void switchTakesFirstMatchingBranchThenDefault() {
        Map<String, Object> grade = Map.of("$switch", doc(
                "branches", List.of(
                        doc("case", Map.of("$gte", List.of("$score", 90)), "then", "A"),
                        doc("case", Map.of("$gte", List.of("$score", 80)), "then", "B")),
                "default", "C"));

        assertEquals("A", eval(grade, UtilsMap.of("score", 95)));
        assertEquals("B", eval(grade, UtilsMap.of("score", 85)));
        assertEquals("C", eval(grade, UtilsMap.of("score", 10)));
    }

    @Test
    public void switchWithoutMatchAndWithoutDefaultFails() {
        Map<String, Object> noDefault = Map.of("$switch", doc("branches", List.of(doc("case", false, "then", "x"))));

        assertThrows(IllegalArgumentException.class, () -> eval(noDefault));
    }

    @Test
    public void dateToPartsCalendarAndIso() {
        assertEquals(doc("year", 2026, "month", 3, "day", 5, "hour", 15, "minute", 7, "second", 9, "millisecond", 123),
                     eval(Map.of("$dateToParts", doc("date", "$d", "timezone", "Europe/Berlin")), UtilsMap.of("d", DATE)));
        assertEquals(doc("isoWeekYear", 2026, "isoWeek", 10, "isoDayOfWeek", 4, "hour", 14, "minute", 7, "second", 9, "millisecond", 123),
                     eval(Map.of("$dateToParts", doc("date", "$d", "iso8601", true)), UtilsMap.of("d", DATE)));
        assertNull(eval(Map.of("$dateToParts", doc("date", "$missing"))));
    }

    @Test
    public void dateToStringFormatsAndDefaults() {
        Map<String, Object> ctx = UtilsMap.of("d", DATE);

        assertEquals("2026-03-05 15:07:09.123 +0100 60",
                     eval(Map.of("$dateToString", doc("date", "$d", "format", "%Y-%m-%d %H:%M:%S.%L %z %Z", "timezone", "Europe/Berlin")), ctx));
        assertEquals("2026-03-05T14:07:09.123Z", eval(Map.of("$dateToString", doc("date", "$d")), ctx));
        assertEquals("064 5 4 09 10 2026 %", eval(Map.of("$dateToString", doc("date", "$d", "format", "%j %w %u %U %V %G %%")), ctx));
        assertEquals("n/a", eval(Map.of("$dateToString", doc("date", "$missing", "onNull", "n/a")), ctx));
        assertNull(eval(Map.of("$dateToString", doc("date", "$missing")), ctx));
    }

    @Test
    public void dateToStringBuilderUsesTheDateOperand() {
        Expr e = Expr.dateToString(Expr.field("d"), Expr.string("%Y"), null, null);

        assertEquals(Map.of("$dateToString", Map.of("date", "$d", "format", "%Y")), e.toQueryObject());
        assertEquals("2026", e.evaluate(UtilsMap.of("d", DATE)));
    }

    @Test
    public void trimFamily() {
        Map<String, Object> ctx = UtilsMap.of("s", "   hello\t\n ");

        assertEquals("hello", eval(Map.of("$trim", doc("input", "$s")), ctx));
        assertEquals("hello\t\n ", eval(Map.of("$ltrim", doc("input", "$s")), ctx));
        assertEquals("   hello", eval(Map.of("$rtrim", doc("input", "$s")), ctx));
        assertEquals("ell", eval(Map.of("$trim", doc("input", "xxhellohx", "chars", "xho"))));
        assertNull(eval(Map.of("$trim", doc("input", "$missing"))));
    }

    @Test
    public void regexFindReturnsMatchIndexAndCaptures() {
        Map<String, Object> ctx = UtilsMap.of("s", "äb 12:30 und 9:05");

        assertEquals(doc("match", "12:30", "idx", 3, "captures", List.of("12", "30")),
                     eval(Map.of("$regexFind", doc("input", "$s", "regex", "(\\d+):(\\d+)")), ctx));
        assertNull(eval(Map.of("$regexFind", doc("input", "$s", "regex", "xyz")), ctx));
        assertEquals(doc("match", "ÄB", "idx", 0, "captures", List.of()),
                     eval(Map.of("$regexFind", doc("input", "ÄB", "regex", "äb", "options", "i"))));
    }

    @Test
    public void regexOptionsAreTheOptionsOfMongod() {
        // MOR-133: u is an option of mongod (it changes nothing there), an unknown or upper-case letter is refused with code 51108
        assertEquals(Boolean.TRUE, eval(Map.of("$regexMatch", doc("input", "abc", "regex", "^AB", "options", "u" + "i"))));
        assertEquals(Boolean.TRUE, eval(Map.of("$regexMatch", doc("input", "abc", "regex", "^ab", "options", "u"))));
        assertEquals(Boolean.FALSE, eval(Map.of("$regexMatch", doc("input", "abc", "regex", "^AB", "options", "u"))));
        assertEquals(Boolean.TRUE, eval(Map.of("$regexMatch", doc("input", "x\nA\nb", "regex", "^a . b$", "options", "xsmi"))));
        assertEquals(doc("match", "ab", "idx", 0, "captures", List.of()), eval(Map.of("$regexFind", doc("input", "ab", "regex", "AB", "options", "iu"))));
        assertEquals(1, ((List<?>) eval(Map.of("$regexFindAll", doc("input", "ab", "regex", "AB", "options", "ui")))).size());
        // only the line feed ends a line, as in a $regex of a filter
        assertEquals(Boolean.FALSE, eval(Map.of("$regexMatch", doc("input", "a\r\nb", "regex", "a$", "options", "m"))));
        assertEquals(Boolean.TRUE, eval(Map.of("$regexMatch", doc("input", "a\nb", "regex", "a$", "options", "m"))));

        for (String bad : new String[] {"q", "I", "l"}) {
            for (String op : new String[] {"$regexMatch", "$regexFind", "$regexFindAll"}) {
                de.caluga.morphium.driver.MorphiumDriverException e = assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class,
                        () -> eval(Map.of(op, doc("input", "abc", "regex", "a", "options", bad))), op + " " + bad);
                assertEquals(51108, e.getMongoCode(), op + " " + bad);
            }
        }
    }

    @Test
    public void regexFindAllReturnsEveryMatch() {
        Map<String, Object> ctx = UtilsMap.of("s", "12:30 und 9:05");

        assertEquals(List.of(doc("match", "12:30", "idx", 0, "captures", List.of("12", "30")),
                             doc("match", "9:05", "idx", 10, "captures", List.of("9", "05"))),
                     eval(Map.of("$regexFindAll", doc("input", "$s", "regex", "(\\d+):(\\d+)")), ctx));
        assertEquals(List.of(), eval(Map.of("$regexFindAll", doc("input", "$missing", "regex", "a"))));
    }

    @Test
    public void replaceOneAndAllAreLiteral() {
        Map<String, Object> ctx = UtilsMap.of("s", "a.b.c");

        assertEquals("a-b.c", eval(Map.of("$replaceOne", doc("input", "$s", "find", ".", "replacement", "-")), ctx));
        assertEquals("a-b-c", eval(Map.of("$replaceAll", doc("input", "$s", "find", ".", "replacement", "-")), ctx));
        assertEquals("a.b.c", eval(Map.of("$replaceOne", doc("input", "$s", "find", "x", "replacement", "-")), ctx));
        assertNull(eval(Map.of("$replaceAll", doc("input", "$s", "find", "$missing", "replacement", "-")), ctx));
    }

    @Test
    public void projectExpressionEvaluatesEachField() {
        Expr project = Expr.project(UtilsMap.of("name", Expr.field("n"), "upper", Expr.toUpper(Expr.field("n"))));

        assertEquals(doc("name", "abc", "upper", "ABC"), project.evaluate(UtilsMap.of("n", "abc")));
    }
}
