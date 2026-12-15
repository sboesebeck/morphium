package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.aggregation.Expr;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Operators written in mongod's named-parameter document form
 * ({@code {$op: {param: value, ...}}}) must both parse and evaluate. The positional builders
 * existed, but the document form ended in "could not parse operation ..." and - even when parsed -
 * the operators fell through to {@code ValueExpr.evaluate()}, which returns the operator's own JSON
 * shape instead of a result.
 */
@Tag("core")
public class ExprNamedParameterTests {
    private final Logger log = LoggerFactory.getLogger(ExprNamedParameterTests.class);

    private static Map<String, Object> payload(Object... keyValue) {
        Map<String, Object> map = new LinkedHashMap<>();

        for (int i = 0; i < keyValue.length; i += 2) {
            map.put((String) keyValue[i], keyValue[i + 1]);
        }

        return map;
    }

    @Test
    public void regexMatchDocumentFormMatchesAndEvaluates() {
        Map<String, Object> query = Map.of("$regexMatch", payload(
            "input", "$time", "regex", "^(?:[01][0-9]|2[0-3]):[0-5][0-9]$", "options", ""));
        Map<String, Object> context = UtilsMap.of("time", "15:00");

        assertEquals(Boolean.TRUE, Expr.parse(query).evaluate(context));
        assertEquals(Boolean.FALSE, Expr.parse(query).evaluate(UtilsMap.of("time", "25:00")));
        assertEquals(Boolean.FALSE, Expr.parse(query).evaluate(UtilsMap.of("time", "")));
        log.info("done");
    }

    @Test
    public void regexMatchHonoursOptions() {
        Map<String, Object> query = Map.of("$regexMatch", payload("input", "$title", "regex", "^abc", "options", "i"));

        assertEquals(Boolean.TRUE, Expr.parse(query).evaluate(UtilsMap.of("title", "ABC def")));
        assertEquals(Boolean.FALSE, Expr.parse(query).evaluate(UtilsMap.of("title", "def ABC")));
    }

    @Test
    public void regexMatchWithoutOptionsStillParses() {
        // the positional builder takes three parameters; a document without options must not fail
        Map<String, Object> query = Map.of("$regexMatch", payload("input", "$time", "regex", "^15:"));

        assertEquals(Boolean.TRUE, Expr.parse(query).evaluate(UtilsMap.of("time", "15:00")));
    }

    @Test
    public void dateFromStringDocumentFormEvaluatesToDate() {
        Map<String, Object> query = Map.of("$dateFromString", payload(
            "dateString", "$date", "format", "%Y-%m-%d", "timezone", "Europe/Berlin", "onError", null));

        Object result = Expr.parse(query).evaluate(UtilsMap.of("date", "2026-12-09"));

        assertTrue(result instanceof Date, "expected a Date, got " + result);
        // midnight in Europe/Berlin (UTC+1 in December)
        assertEquals(Instant.parse("2026-12-08T23:00:00Z"), ((Date) result).toInstant());
    }

    @Test
    public void dateFromStringWithTimeAndTimezoneUsesBerlin() {
        Map<String, Object> query = Map.of("$dateFromString", payload(
            "dateString", Map.of("$concat", List.of("$date", "T", "$time")),
            "format", "%Y-%m-%dT%H:%M", "timezone", "Europe/Berlin", "onError", null));

        Object result = Expr.parse(query).evaluate(UtilsMap.of("date", "2026-12-09", "time", "15:00"));

        assertTrue(result instanceof Date, "expected a Date, got " + result);
        assertEquals(Instant.parse("2026-12-09T14:00:00Z"), ((Date) result).toInstant());
    }

    @Test
    public void dateFromStringWithoutFormatParsesIso() {
        Map<String, Object> query = Map.of("$dateFromString", payload("dateString", "$date"));

        Object result = Expr.parse(query).evaluate(UtilsMap.of("date", "2026-12-09T15:00:00Z"));

        assertTrue(result instanceof Date, "expected a Date, got " + result);
        assertEquals(Instant.parse("2026-12-09T15:00:00Z"), ((Date) result).toInstant());
    }

    @Test
    public void dateFromStringReturnsOnErrorForUnparsableInput() {
        Map<String, Object> query = Map.of("$dateFromString", payload(
            "dateString", "$date", "format", "%Y-%m-%d", "onError", "invalid"));

        assertEquals("invalid", Expr.parse(query).evaluate(UtilsMap.of("date", "")));
        assertEquals("invalid", Expr.parse(query).evaluate(UtilsMap.of("date", "not-a-date")));
    }

    @Test
    public void dateFromStringReturnsOnNullForMissingInput() {
        Map<String, Object> query = Map.of("$dateFromString", payload(
            "dateString", "$date", "format", "%Y-%m-%d", "onError", "invalid", "onNull", "missing"));

        assertEquals("missing", Expr.parse(query).evaluate(UtilsMap.of("date", null)));
    }

    /**
     * A typical release-date expression: a {@code $cond} that picks
     * between two {@code $dateFromString} results depending on whether the date is set.
     */
    @Test
    public void nestedCondOverDateFromStringEvaluates() {
        Map<String, Object> query = Map.of("$cond", List.of(
            Map.of("$ne", List.of("$date", "")),
            Map.of("$dateFromString", payload("dateString", "$date", "format", "%Y-%m-%d",
                "timezone", "Europe/Berlin", "onError", null)),
            Map.of("$dateFromString", payload("dateString", Map.of("$concat", List.of("$publication", "T", "$time")),
                "format", "%Y-%m-%dT%H:%M", "timezone", "Europe/Berlin", "onError", null))));

        Object withDate = Expr.parse(query).evaluate(UtilsMap.of("date", "2026-12-09", "publication", "2026-12-01", "time", "15:00"));
        assertTrue(withDate instanceof Date, "expected a Date, got " + withDate);
        assertEquals(Instant.parse("2026-12-08T23:00:00Z"), ((Date) withDate).toInstant());

        Object withoutDate = Expr.parse(query).evaluate(UtilsMap.of("date", "", "publication", "2026-12-09", "time", "15:00"));
        assertTrue(withoutDate instanceof Date, "expected a Date, got " + withoutDate);
        assertEquals(Instant.parse("2026-12-09T14:00:00Z"), ((Date) withoutDate).toInstant());
    }

    @Test
    public void unknownNamedParameterOperatorStillFallsThrough() {
        // an operator that has no named-parameter mapping must keep the old behaviour (positional lookup)
        Map<String, Object> query = Map.of("$concat", List.of("a", "b"));

        assertEquals("ab", Expr.parse(query).evaluate(UtilsMap.of()));
        assertFalse(Expr.parse(query).evaluate(UtilsMap.of()) instanceof Map);
    }
}
