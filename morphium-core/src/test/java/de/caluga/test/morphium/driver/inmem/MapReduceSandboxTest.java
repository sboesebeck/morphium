package de.caluga.test.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.FunctionNotSupportedException;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Tag("inmemory")
class MapReduceSandboxTest {
    private static final String MAP = "function() { emit(this.key, this.n); }";
    private static final String REDUCE = "(key, values) => values.reduce((a, b) => a + b, 0)";
    private final InMemoryDriver driver = new InMemoryDriver();

    @BeforeEach
    void connect() {
        driver.connect();
    }

    @AfterEach
    void close() {
        driver.shutdown(true);
    }

    private MapReduceCommand command() {
        return new MapReduceCommand(driver).setDb("test").setColl("items").setMap(MAP).setReduce(REDUCE);
    }

    @Test
    void directTypedAndGenericCommandsAreOffByDefault() {
        assertFalse(driver.isMapReduceEnabled());
        assertThrows(FunctionNotSupportedException.class, () -> driver.mapReduce("test", "items", MAP, REDUCE));
        var error = assertThrows(MorphiumDriverException.class, () -> command().execute());
        assertEquals(115, error.getMongoCode());

        var raw = command().asMap();
        raw.put("enableMapReduce", true);
        var answer = driver.readSingleAnswer(driver.runCommand(new GenericCommand(driver).fromMap(raw)));
        assertEquals(0.0, answer.get("ok"));
        assertEquals(115, answer.get("code"));
        assertFalse(answer.containsKey("results"));
    }

    @Test
    void allPhasesUseDataAsValuesAndPreserveGroupingAndFiltering() {
        driver.setMapReduceEnabled(true);
        String key = "a'\\\"\n\u2603";
        driver.store("test", "items", List.of(
                Doc.of("_id", 1, "key", key, "n", 2),
                Doc.of("_id", 2, "key", key, "n", 3),
                Doc.of("_id", 3, "key", "ignored", "n", 1)), null);
        var rows = command().setQuery(Doc.of("n", Doc.of("$gte", 2)))
                .setFinalize("(k, sum) => ({key: k, total: sum * 2})").execute();
        assertEquals(List.of(Doc.of("_id", key, "value", Doc.of("key", key, "total", 10L))), rows);

        driver.setMapReduceEnabled(false);
        assertThrows(FunctionNotSupportedException.class, () -> driver.mapReduce("test", "items", MAP, REDUCE));
    }

    @Test
    void noJavaOrPolyglotBindingsInAnyPhase() {
        driver.setMapReduceEnabled(true);
        driver.store("test", "items", List.of(Doc.of("_id", 1)), null);
        String check = "typeof Java + '/' + typeof Polyglot + '/' + typeof load";
        var rows = command().setMap("function() { emit(true, " + check + "); }")
                .setReduce("(k, v) => [v[0], " + check + "]")
                .setFinalize("(k, v) => [...v, " + check + "]").execute();
        String absent = "undefined/undefined/undefined";
        assertEquals(List.of(absent, absent, absent), rows.getFirst().get("value"));
    }

    @Test
    void failedMapAbortsTheCommandWithoutPartialResultsOrGuestDiagnostics() {
        driver.setMapReduceEnabled(true);
        driver.store("test", "items", List.of(Doc.of("_id", 1)), null);
        var cmd = command().setMap("function() { emit(1, 1); throw new Error('private text'); }");
        var reply = driver.readSingleAnswer(driver.runCommand(cmd));
        assertEquals(0.0, reply.get("ok"));
        assertFalse(reply.containsKey("results"));
        assertFalse(reply.toString().contains("private text"));
    }

    @Test
    void rejectsStatementsAndNonFunctionsEvenOnEmptyInput() {
        driver.setMapReduceEnabled(true);
        assertThrows(MorphiumDriverException.class, () -> command().setMap("function() {}; 1").execute());
        assertThrows(MorphiumDriverException.class, () -> command().setReduce("42").execute());
        assertThrows(MorphiumDriverException.class, () -> command().setFinalize("1, function() {}").execute());
    }

    @Test
    void rejectsOversizedInputAndOutput() {
        driver.setMapReduceEnabled(true);
        driver.store("test", "items", List.of(Doc.of("_id", 1)), null);
        var oversized = assertThrows(MorphiumDriverException.class,
                () -> driver.mapReduce("test", "items", MAP + " ".repeat(65536), REDUCE));
        assertTrue(oversized.getMessage().contains("size limit"));
        assertThrows(MorphiumDriverException.class, () -> driver.mapReduce("test", "items",
                "function() { emit(1, 'a'.repeat(1048576)); }", null));
    }

    @Test
    @Timeout(30)
    void statementLimitFailsTheJobAndNextJobStillWorks() {
        driver.setMapReduceEnabled(true);
        driver.store("test", "items", List.of(Doc.of("_id", 1, "key", "a", "n", 3)), null);
        var error = assertThrows(MorphiumDriverException.class, () -> driver.mapReduce("test", "items",
                "function() { for (let i = 0; i < 2000000; i++) { this.n++; } }", REDUCE));
        assertTrue(error.getMessage().contains("resource limits"));
        assertEquals(List.of(Doc.of("_id", "a", "value", 3L)), driver.mapReduce("test", "items", MAP, null));
    }
}
