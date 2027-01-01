package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * #355: a count never reads a document, so it must not copy one. {@code countDocuments} of the mongo shell is the aggregation
 * {@code [{$match: filter}, {$group: {_id: 1, n: {$sum: 1}}}]}; it used to deep-copy every matching document of the collection (on a large one that ended in an
 * OutOfMemoryError on the read path).
 */
@Tag("core")
@Tag("inmemory")
public class InMemCountWithoutCopyTest {
    private static final String DB = "countdb";
    private static final String COLL = "items";
    private static final int DOCS = 500;

    private InMemoryDriver d;

    @BeforeEach
    public void fill() throws Exception {
        d = new InMemoryDriver();
        d.connect();
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int i = 0; i < DOCS; i++) {
            docs.add(Doc.of("_id", i, "a", i % 5, "pad", "x".repeat(50)));
        }

        d.insert(DB, COLL, docs, null);
    }

    @AfterEach
    public void close() {
        d.close();
    }

    private List<Map<String, Object>> aggregate(Object... stages) throws Exception {
        List<Map<String, Object>> pipeline = new ArrayList<>();

        for (Object stage : stages) {
            @SuppressWarnings("unchecked")
            Map<String, Object> st = (Map<String, Object>) stage;
            pipeline.add(st);
        }

        return new AggregateMongoCommand(d).setDb(DB).setColl(COLL).setPipeline(pipeline).execute();
    }

    @Test
    public void theCountCommandCopiesNothing() throws Exception {
        long before = InMemoryDriver.documentCopies();
        Map<String, Object> all = new CountMongoCommand(d).setDb(DB).setColl(COLL).setQuery(Doc.of()).execute();
        Map<String, Object> some = new CountMongoCommand(d).setDb(DB).setColl(COLL).setQuery(Doc.of("a", 1)).execute();
        assertEquals(DOCS, ((Number) all.get("n")).intValue());
        assertEquals(DOCS / 5, ((Number) some.get("n")).intValue());
        assertEquals(0, InMemoryDriver.documentCopies() - before);
    }

    @Test
    public void countDocumentsCopiesNothing() throws Exception {
        long before = InMemoryDriver.documentCopies();
        assertEquals(List.of(Doc.of("_id", 1, "n", DOCS)), aggregate(Doc.of("$match", Doc.of()), Doc.of("$group", Doc.of("_id", 1, "n", Doc.of("$sum", 1)))));
        assertEquals(List.of(Doc.of("_id", 1, "n", DOCS / 5)),
                     aggregate(Doc.of("$match", Doc.of("a", 2)), Doc.of("$group", Doc.of("_id", 1, "n", Doc.of("$sum", 1)))));
        assertEquals(0, InMemoryDriver.documentCopies() - before);
    }

    @Test
    public void aCountStageCopiesNothing() throws Exception {
        long before = InMemoryDriver.documentCopies();
        assertEquals(List.of(Doc.of("c", DOCS)), aggregate(Doc.of("$count", "c")));
        assertEquals(List.of(Doc.of("c", DOCS / 5)), aggregate(Doc.of("$match", Doc.of("a", 3)), Doc.of("$count", "c")));
        assertEquals(0, InMemoryDriver.documentCopies() - before);
    }

    @Test
    public void nothingMatchingGivesNoDocument() throws Exception {
        assertEquals(List.of(), aggregate(Doc.of("$match", Doc.of("a", 99)), Doc.of("$group", Doc.of("_id", 1, "n", Doc.of("$sum", 1)))));
        assertEquals(List.of(), aggregate(Doc.of("$match", Doc.of("a", 99)), Doc.of("$count", "c")));
    }

    @Test
    public void stagesAfterTheCountSeeItsResult() throws Exception {
        assertEquals(List.of(Doc.of("_id", 1, "n", DOCS * 2)),
                     aggregate(Doc.of("$group", Doc.of("_id", 1, "n", Doc.of("$sum", 1))), Doc.of("$set", Doc.of("n", Doc.of("$multiply", List.of("$n", 2))))));
    }

    @Test
    public void aGroupThatReadsTheDocumentsStillSeesThem() throws Exception {
        // the sum of a field and a group by a field need the content of the documents: they are not counts
        List<Map<String, Object>> sum = aggregate(Doc.of("$group", Doc.of("_id", 1, "s", Doc.of("$sum", "$a"))));
        assertEquals(1, sum.size());
        assertEquals(DOCS / 5 * (0 + 1 + 2 + 3 + 4), ((Number) sum.get(0).get("s")).intValue());
        List<Map<String, Object>> byA = aggregate(Doc.of("$group", Doc.of("_id", "$a", "n", Doc.of("$sum", 1))), Doc.of("$sort", Doc.of("_id", 1)));
        assertEquals(5, byA.size());
        assertEquals(DOCS / 5, ((Number) byA.get(0).get("n")).intValue());
    }
}
