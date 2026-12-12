package de.caluga.morphium.driver.inmem;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import de.caluga.morphium.driver.Doc;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static de.caluga.morphium.driver.inmem.TextSearchCompatibilityTest.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * #509: establishes mongod behavior and pins the in-memory support boundary on the same data.
 * Run with -Pexternal -Dmorphium.textSearch.mongodbUri=mongodb://127.0.0.1:27017/ .
 * Each test owns a unique database; no pre-existing collections are touched.
 */
@Tag("external")
class TextSearchMongodParityTest {
    private MongoClient client;
    private MongoDatabase database;
    private MongoCollection<Document> collection;
    private InMemoryDriver driver;

    @BeforeEach
    void setUp() {
        client = MongoClients.create(System.getProperty("morphium.textSearch.mongodbUri",
            "mongodb://127.0.0.1:27017/?serverSelectionTimeoutMS=5000"));
        database = client.getDatabase("morphium_text509_" + UUID.randomUUID().toString().replace("-", ""));
        collection = database.getCollection(COLL);
        driver = new InMemoryDriver();
        driver.connect();
    }

    @AfterEach
    void tearDown() {
        try {
            if (driver != null) driver.close();
            if (database != null) database.drop();
        } finally {
            if (client != null) client.close();
        }
    }

    private void seed(String language, String... bodies) throws Exception {
        collection.createIndex(new Document("body", "text"), new IndexOptions().defaultLanguage(language));
        driver.createIndex(DB, COLL, Doc.of("body", "text"), Doc.of());
        List<Map<String, Object>> docs = new ArrayList<>();
        for (int i = 0; i < bodies.length; i++) {
            docs.add(Doc.of("_id", i + 1, "body", bodies[i]));
        }
        collection.insertMany(docs.stream().map(Document::new).toList());
        driver.insert(DB, COLL, docs, null);
    }

    private static List<Integer> ids(List<? extends Map<String, Object>> documents) {
        return documents.stream().map(d -> ((Number) d.get("_id")).intValue()).sorted().toList();
    }

    private List<Document> mongoFind(Map<String, Object> query) {
        return collection.find(new Document(query)).into(new ArrayList<>());
    }

    @Test
    void basicLiteralSearchAgreesWithMongod() throws Exception {
        seed("none", "coffee cake", "coffee", "tea");
        var query = Doc.of("$text", Doc.of("$search", "coffee"));
        assertEquals(List.of(1, 2), ids(mongoFind(query)));
        assertEquals(ids(mongoFind(query)), ids(driver.find(DB, COLL, query, null, null, 0, 0)));
    }

    @Test
    void scoreProjectionAndSortingWorkOnMongodAndAreExplicitlyRejectedInMemory() throws Exception {
        seed("none", "coffee", "coffee coffee", "tea");
        var query = Doc.of("$text", Doc.of("$search", "coffee"));
        var sort = Doc.of("rank", Doc.of("$meta", "textScore"));
        var scored = collection.find(new Document(query)).projection(new Document(scoreSpec()))
            .sort(new Document(sort)).into(new ArrayList<>());
        assertEquals(List.of(1, 2), ids(scored));
        double first = ((Number) scored.get(0).get("score")).doubleValue();
        double second = ((Number) scored.get(1).get("score")).doubleValue();
        assertTrue(first > second && second > 0, "mongod returns descending relevance scores");

        // The metadata sort key does not need to be projected or exist as a stored field.
        var sorted = collection.find(new Document(query)).sort(new Document(sort)).into(new ArrayList<>());
        assertEquals(scored.stream().map(d -> d.get("_id")).toList(), sorted.stream().map(d -> d.get("_id")).toList());
        assertFalse(sorted.get(0).containsKey("rank"));
        var aggregated = collection.aggregate(List.of(new Document("$match", new Document(query)),
            new Document("$project", new Document(scoreSpec())), new Document("$sort", new Document(sort))))
            .into(new ArrayList<>());
        assertEquals(scored.stream().map(d -> d.get("_id")).toList(),
            aggregated.stream().map(d -> d.get("_id")).toList());
        assertEquals(scored.stream().map(d -> d.get("score")).toList(),
            aggregated.stream().map(d -> d.get("score")).toList());

        assertUnsupported("textScore", () -> driver.find(DB, COLL, query, null, scoreSpec(), 0, 0));
        assertUnsupported("textScore", () -> driver.find(DB, COLL, query, sort, null, 0, 0));
    }

    @Test
    void englishStemmingAndNoneAreDistinctOnMongodAndRejectedInMemory() throws Exception {
        seed("english", "bake", "baking", "tea");
        var english = Doc.of("$text", Doc.of("$search", "baked", "$language", "english"));
        var none = Doc.of("$text", Doc.of("$search", "baked", "$language", "none"));
        assertEquals(List.of(1, 2), ids(mongoFind(english)));
        assertEquals(List.of(), ids(mongoFind(none)));
        for (var query : List.of(english, none)) {
            var aggregated = collection.aggregate(List.of(new Document("$match", new Document(query))))
                .into(new ArrayList<>());
            assertEquals(ids(mongoFind(query)), ids(aggregated));
            assertUnsupported("$language", () -> driver.find(DB, COLL, query, null, null, 0, 0));
        }
    }

    @Test
    void diacriticSensitivityChangesMongodMatchesAndIsRejectedInMemory() throws Exception {
        seed("none", "café", "cafe", "CAFÉ", "tea");
        for (String search : List.of("cafe", "café")) {
            for (boolean sensitive : List.of(false, true)) {
                var query = Doc.of("$text", Doc.of("$search", search, "$diacriticSensitive", sensitive));
                List<Integer> expected = !sensitive ? List.of(1, 2, 3)
                    : search.equals("cafe") ? List.of(2) : List.of(1, 3);
                assertEquals(expected, ids(mongoFind(query)), query.toString());
                var aggregated = collection.aggregate(List.of(new Document("$match", new Document(query))))
                    .into(new ArrayList<>());
                assertEquals(expected, ids(aggregated), query.toString());
                assertUnsupported("$diacriticSensitive", () -> driver.find(DB, COLL, query, null, null, 0, 0));
            }
        }
    }
}
