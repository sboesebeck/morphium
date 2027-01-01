package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * #337: {@code $unionWith} appends the documents of another collection (or the result of a sub-pipeline on it)
 * to the stream, bypassing the earlier stages of the outer pipeline. mongod and the in-memory driver answer the same.
 */
@Tag("core")
public class UnionWithParityTest extends MultiDriverTestBase {

    private static final String A = "union_a_337";
    private static final String B = "union_b_337";

    private void fill(Morphium m) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            new de.caluga.morphium.driver.commands.DropMongoCommand(con).setDb(m.getDatabase()).setColl(A).execute();
        } catch (Exception e) {
            // the collection does not exist yet
        } finally {
            m.getDriver().releaseConnection(con);
        }
        con = m.getDriver().getPrimaryConnection(null);
        try {
            try {
                new de.caluga.morphium.driver.commands.DropMongoCommand(con).setDb(m.getDatabase()).setColl(B).execute();
            } catch (Exception e) {
                // the collection does not exist yet
            }
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(A)
                .setDocuments(List.of(Doc.of("_id", 1, "n", 1, "src", "a"), Doc.of("_id", 2, "n", 2, "src", "a"), Doc.of("_id", 3, "n", 3, "src", "a"))).execute();
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(B)
                .setDocuments(List.of(Doc.of("_id", 11, "n", 10, "src", "b"), Doc.of("_id", 12, "n", 20, "src", "b"))).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private List<Object> ids(Morphium m, String coll, List<Map<String, Object>> pipeline) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            List<Map<String, Object>> rows = new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setPipeline(pipeline).execute();
            List<Object> ids = new ArrayList<>();
            rows.forEach(r -> ids.add(r.get("_id")));
            return ids;
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> sortById() {
        return Doc.of("$sort", Doc.of("_id", 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aCollectionNameAppendsTheWholeCollection(Morphium m) throws Exception {
        fill(m);
        assertEquals(List.of(1, 2, 3, 11, 12), ids(m, A, List.of(Doc.of("$unionWith", B), sortById())));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aSubPipelineRunsOnTheOtherCollection(Morphium m) throws Exception {
        fill(m);
        assertEquals(List.of(1, 2, 3, 12), ids(m, A, List.of(
            Doc.of("$unionWith", Doc.of("coll", B, "pipeline", List.of(Doc.of("$match", Doc.of("n", Doc.of("$gt", 10)))))),
            sortById())));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theEarlierStagesOfTheOuterPipelineDoNotTouchTheAppendedDocuments(Morphium m) throws Exception {
        fill(m);
        // the $match keeps only a document 3 of A; the documents of B are appended after it and stay
        assertEquals(List.of(3, 11, 12), ids(m, A, List.of(
            Doc.of("$match", Doc.of("n", Doc.of("$gte", 3))), Doc.of("$unionWith", B), sortById())));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void laterStagesSeeTheConcatenation(Morphium m) throws Exception {
        fill(m);
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            List<Map<String, Object>> rows = new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(A)
                .setPipeline(List.of(Doc.of("$unionWith", B), Doc.of("$group", Doc.of("_id", "$src", "count", Doc.of("$sum", 1), "total", Doc.of("$sum", "$n"))),
                    sortByIdString())).execute();
            assertEquals(2, rows.size());
            assertEquals("a", rows.get(0).get("_id"));
            assertEquals(3, ((Number) rows.get(0).get("count")).intValue());
            assertEquals(6, ((Number) rows.get(0).get("total")).intValue());
            assertEquals("b", rows.get(1).get("_id"));
            assertEquals(2, ((Number) rows.get(1).get("count")).intValue());
            assertEquals(30, ((Number) rows.get(1).get("total")).intValue());
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> sortByIdString() {
        return Doc.of("$sort", Doc.of("_id", 1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aCollectionThatDoesNotExistAddsNothing(Morphium m) throws Exception {
        fill(m);
        assertEquals(List.of(1, 2, 3), ids(m, A, List.of(Doc.of("$unionWith", "union_missing_337"), sortById())));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aMalformedSpecificationIsRefusedWithCode9(Morphium m) throws Exception {
        fill(m);
        for (Object spec : List.of(5, Doc.of("pipeline", List.of()))) {
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                var ex = org.junit.jupiter.api.Assertions.assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class,
                    () -> new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(A).setPipeline(List.of(Doc.of("$unionWith", spec))).execute(), String.valueOf(spec));
                assertEquals(9, ((Number) ex.getMongoCode()).intValue(), String.valueOf(spec) + ": " + ex.getMessage());
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theBuilderMethodsWork(Morphium m) throws Exception {
        fill(m);
        Aggregator<Map, Map> byName = m.createAggregator(Map.class, Map.class);
        byName.setCollectionName(A);
        byName.unionWith(B).sort("_id");
        assertEquals(List.of(1, 2, 3, 11, 12), byName.aggregate().stream().map(r -> r.get("_id")).toList());

        Aggregator<Map, Map> inner = m.createAggregator(Map.class, Map.class);
        inner.setCollectionName(B);
        inner.match((de.caluga.morphium.query.Query<Map>) (de.caluga.morphium.query.Query<?>) m.createMapQuery(B).f("n").gt(10));
        Aggregator<Map, Map> byAggregator = m.createAggregator(Map.class, Map.class);
        byAggregator.setCollectionName(A);
        byAggregator.unionWith(inner).sort("_id");
        assertEquals(List.of(1, 2, 3, 12), byAggregator.aggregate().stream().map(r -> r.get("_id")).toList());
    }

    private int codeOf(Morphium m, String coll, Map<String, Object> stage) {
        return ((Number) org.junit.jupiter.api.Assertions.assertThrows(de.caluga.morphium.driver.MorphiumDriverException.class,
                () -> ids(m, coll, List.of(stage)), stage.toString()).getMongoCode()).intValue();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void wrongSpecificationsAreRefusedAlsoWithoutDocuments(Morphium m) throws Exception {
        fill(m);

        for (String coll : List.of(A, "union_missing_337")) {
            assertEquals(40156, codeOf(m, coll, Doc.of("$count", 5)));
            assertEquals(40157, codeOf(m, coll, Doc.of("$count", "")));
            assertEquals(40158, codeOf(m, coll, Doc.of("$count", "$x")));
            assertEquals(40160, codeOf(m, coll, Doc.of("$count", "a.b")));
            assertEquals(40415, codeOf(m, coll, Doc.of("$unionWith", Doc.of("coll", "union_missing_337", "foo", 1))));
            assertEquals(40415, codeOf(m, coll, Doc.of("$unionWith", Doc.of("foo", 1))));
            assertEquals(14, codeOf(m, coll, Doc.of("$unionWith", Doc.of("coll", "union_missing_337", "pipeline", Doc.of()))));
            assertEquals(14, codeOf(m, coll, Doc.of("$unionWith", Doc.of("coll", "union_missing_337", "pipeline", List.of("x")))));
            assertEquals(9, codeOf(m, coll, Doc.of("$unionWith", Doc.of("coll", null, "pipeline", List.of()))));
            assertEquals(2, codeOf(m, coll, Doc.of("$unionWith", Doc.of("coll", "union_missing_337", "pipeline",
                    List.of(Doc.of("$match", Doc.of("a", Doc.of("$foo", 1))))))));
            assertEquals(40157, codeOf(m, coll, Doc.of("$unionWith", Doc.of("coll", "union_missing_337", "pipeline", List.of(Doc.of("$count", ""))))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void documentsWithoutACollectionAreAppended(Morphium m) throws Exception {
        fill(m);
        assertEquals(List.of(1, 2, 3, 100, 101), ids(m, A, List.of(
            Doc.of("$unionWith", Doc.of("pipeline", List.of(Doc.of("$documents", List.of(Doc.of("_id", 100), Doc.of("_id", 101)))))),
            sortById())));
    }
}
