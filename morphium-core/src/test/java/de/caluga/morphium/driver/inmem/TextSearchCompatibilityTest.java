package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** #509: unsupported text capabilities must fail even when there are no matches. */
@Tag("inmemory")
class TextSearchCompatibilityTest {
    static final String DB = "text_compatibility";
    static final String COLL = "documents";
    private InMemoryDriver driver;

    @BeforeEach
    void setUp() throws Exception {
        driver = new InMemoryDriver();
        driver.connect();
        driver.createIndex(DB, COLL, Doc.of("body", "text"), Doc.of());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    static Map<String, Object> textQuery(String option, Object value) {
        return Doc.of("$text", Doc.of("$search", "coffee", option, value));
    }

    static Map<String, Object> scoreSpec() {
        return Doc.of("score", Doc.of("$meta", "textScore"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"english", "en", "german", "de", "none", "", "unknown"})
    void rejectsLanguageBeforeScanning(String language) throws Exception {
        var query = textQuery("$language", language);
        assertUnsupported("$language", () -> driver.find(DB, COLL, query, null, null, 0, 0));
        assertUnsupported("$language", () -> driver.count(DB, COLL, query, null, null));
        assertUnsupported("$language", () -> driver.findAggregationInput(DB, COLL, query, null));
        var nested = Doc.of("$and", List.of(Doc.of("_id", -1), query));
        assertUnsupported("$language", () -> driver.find(DB, COLL, nested, null, null, 0, 0));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsDiacriticOptionBeforeScanning(boolean sensitive) {
        var query = textQuery("$diacriticSensitive", sensitive);
        assertUnsupported("$diacriticSensitive", () -> driver.find(DB, COLL, query, null, null, 0, 0));
        assertUnsupported("$diacriticSensitive", () -> driver.count(DB, COLL, query, null, null));
        assertUnsupported("$diacriticSensitive", () -> driver.findAggregationInput(DB, COLL, query, null));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void rejectsScoreForEmptySingleAndMultipleDocuments(int count) throws Exception {
        for (int i = 0; i < count; i++) {
            // A stored field called score must never masquerade as text metadata.
            driver.insert(DB, COLL, List.of(Doc.of("_id", i, "body", "coffee", "score", 99)), null);
        }
        var query = Doc.of("$text", Doc.of("$search", "coffee"));
        assertUnsupported("textScore", () -> driver.find(DB, COLL, query, null, scoreSpec(), 0, 0));
        assertUnsupported("textScore", () -> driver.find(DB, COLL, query, scoreSpec(), null, 0, 0));
        // Bounded top-N sorting and filters with no hits must also reject the request.
        assertUnsupported("textScore", () -> driver.find(DB, COLL, query, scoreSpec(), null, 0, 1));
        assertUnsupported("textScore", () -> driver.find(DB, COLL, Doc.of("_id", -1), null, scoreSpec(), 0, 0));
    }

    @Test
    void rejectsUnsupportedAggregationCapabilitiesOnEmptyInput() {
        var aggregator = new InMemAggregator<>(null, Map.class, Map.class);
        for (String stage : List.of("$project", "$sort", "$addFields", "$set")) {
            assertUnsupported("textScore", () -> aggregator.execStep(Doc.of(stage, scoreSpec()), List.of()));
        }
        assertUnsupported("$language", () -> aggregator.execStep(Doc.of("$match", textQuery("$language", "english")), List.of()));
        assertUnsupported("$diacriticSensitive", () -> aggregator.execStep(Doc.of("$match", textQuery("$diacriticSensitive", true)), List.of()));
        assertUnsupported("textScore", () -> aggregator.execStep(
            Doc.of("$facet", Doc.of("scores", List.of(Doc.of("$project", scoreSpec())))), List.of()));
        assertUnsupported("textScore", () -> aggregator.execStep(
            Doc.of("$project", Doc.of("score", Expr.meta("textScore"))), List.of()));
    }

    @Test
    void aggregationCommandsSurfaceErrorsAndValidateBeforeReadingInput() throws Exception {
        List<Map<String, Object>> stages = List.of(
            Doc.of("$project", scoreSpec()),
            Doc.of("$sort", scoreSpec()),
            Doc.of("$match", textQuery("$language", "english")),
            Doc.of("$match", textQuery("$diacriticSensitive", false)));
        for (var stage : stages) {
            long scansBefore = driver.fullScans;
            int request = driver.sendCommand(new AggregateMongoCommand(driver).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of("$match", Doc.of("_id", -1)), stage)));
            var response = driver.readSingleAnswer(request);
            assertEquals(0.0, ((Number) response.get("ok")).doubleValue(), response.toString());
            assertTrue(response.get("errmsg").toString().contains("InMemoryDriver"), response.toString());
            assertEquals(scansBefore, driver.fullScans, "the whole pipeline must fail before scanning");
        }
    }

    @Test
    void ordinarySearchProjectionAndSortingRemainAvailable() throws Exception {
        driver.insert(DB, COLL, List.of(
            Doc.of("_id", 1, "body", "coffee cake", "rank", 2),
            Doc.of("_id", 2, "body", "coffee", "rank", 1)), null);
        var result = driver.find(DB, COLL, Doc.of("$text", Doc.of("$search", "coffee")),
            Doc.of("rank", 1), Doc.of("body", 1), 0, 0);
        assertEquals(List.of("coffee", "coffee cake"), result.stream().map(d -> d.get("body")).toList());
        assertFalse(result.get(0).containsKey("rank"));
    }

    @Test
    void metadataShapedLiteralsAreNotExpressions() {
        var literal = Doc.of("$meta", "textScore");
        assertDoesNotThrow(() -> QueryHelper.validateTextSearchCapabilities(
            Doc.of("$project", Doc.of("value", Doc.of("$literal", literal)))));
        assertDoesNotThrow(() -> QueryHelper.validateTextSearchCapabilities(
            Doc.of("$project", Doc.of("value", Doc.of("$const", literal)))));
        assertDoesNotThrow(() -> QueryHelper.validateTextSearchCapabilities(
            Doc.of("$match", Doc.of("payload", Doc.of("$eq", literal)))));
        assertDoesNotThrow(() -> QueryHelper.validateQuery(Doc.of("payload", Doc.of("$eq", literal))));
    }

    static void assertUnsupported(String capability, org.junit.jupiter.api.function.Executable action) {
        var error = assertThrows(UnsupportedOperationException.class, action);
        assertTrue(error.getMessage().contains(capability), error.getMessage());
        assertTrue(error.getMessage().contains("InMemoryDriver"), error.getMessage());
    }
}
