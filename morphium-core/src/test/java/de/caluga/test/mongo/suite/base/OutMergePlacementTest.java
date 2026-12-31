package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.mongo.suite.data.UncachedObject;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** #660: $out and $merge are only allowed as the last stage, codes and texts as mongod */
@Tag("core")
public class OutMergePlacementTest extends MultiDriverTestBase {

    private static final String SRC = "out_placement_src";
    private static final String TARGET = "out_placement_target";

    private static final Map<String, Object> OUT = Doc.of("$out", TARGET);
    private static final Map<String, Object> MERGE = Doc.of("$merge", Doc.of("into", TARGET));
    private static final Map<String, Object> MATCH = Doc.of("$match", Doc.of());

    private static void insert(Morphium m, String coll, Object id) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(Doc.of("_id", id))).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static List<Map<String, Object>> target(Morphium m) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return new FindCommand(con).setDb(m.getDatabase()).setColl(TARGET).setFilter(Doc.of()).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static void seed(Morphium m) throws Exception {
        insert(m, SRC, 1);
        insert(m, TARGET, "untouched");
    }

    private static void refused(Morphium m, int code, String message, boolean explain, List<Map<String, Object>> pipeline) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            AggregateMongoCommand cmd = new AggregateMongoCommand(con).setDb(m.getDatabase()).setColl(SRC).setPipeline(pipeline);
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> {
                if (explain) {
                    cmd.explain(ExplainCommand.ExplainVerbosity.queryPlanner);
                } else {
                    cmd.execute();
                }
            }, pipeline.toString());
            assertEquals(code, ((Number) ex.getMongoCode()).intValue(), pipeline + ": " + ex.getMessage());
            org.junit.jupiter.api.Assertions.assertTrue(ex.getMessage().contains(message), pipeline + ": " + ex.getMessage());
        } finally {
            m.getDriver().releaseConnection(con);
        }

        assertEquals(List.of(Doc.of("_id", "untouched")), target(m), "nothing written: " + pipeline);
    }

    private static Map<String, Object> facet(Map<String, Object> stage) {
        return Doc.of("$facet", Doc.of("f", List.of(stage)));
    }

    private static Map<String, Object> lookup(Map<String, Object> stage) {
        return Doc.of("$lookup", Doc.of("from", SRC, "pipeline", List.of(stage), "as", "r"));
    }

    private static Map<String, Object> unionWith(Map<String, Object> stage) {
        return Doc.of("$unionWith", Doc.of("coll", SRC, "pipeline", List.of(stage)));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStageAfterOutOrMergeIsRefused(Morphium morphium) throws Exception {
        try (morphium) {
            seed(morphium);
            String out = "$out can only be the final stage in the pipeline";
            String merge = "$merge can only be the final stage in the pipeline";
            refused(morphium, 40601, out, false, List.of(OUT, MATCH));
            refused(morphium, 40601, merge, false, List.of(MERGE, MATCH));
            refused(morphium, 40601, out, false, List.of(OUT, MERGE));
            refused(morphium, 40601, merge, false, List.of(MERGE, MERGE));
            refused(morphium, 40601, merge, false, List.of(MERGE, OUT));
            refused(morphium, 40601, out, true, List.of(OUT, MATCH));
            refused(morphium, 40601, merge, true, List.of(MERGE, MATCH));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void outAndMergeInASubPipelineAreRefused(Morphium morphium) throws Exception {
        try (morphium) {
            seed(morphium);

            for (String stage : List.of("$out", "$merge")) {
                Map<String, Object> s = stage.equals("$out") ? OUT : MERGE;
                refused(morphium, 40600, stage + " is not allowed to be used within a $facet stage", false, List.of(facet(s)));
                refused(morphium, 51047, stage + " is not allowed within a $lookup's sub-pipeline", false, List.of(lookup(s)));
                refused(morphium, 31441, stage + " is not allowed within a $unionWith's sub-pipeline", false, List.of(unionWith(s)));
            }

            // the innermost container decides; a nested stage comes before the placement in the outer pipeline
            refused(morphium, 40600, "$facet", false, List.of(lookup(facet(OUT))));
            refused(morphium, 51047, "$lookup", false, List.of(facet(lookup(OUT))));
            refused(morphium, 40600, "$facet", false, List.of(OUT, facet(OUT)));
            refused(morphium, 40600, "$facet", true, List.of(facet(OUT)));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theAggregatorIsRefusedTheSameWay(Morphium morphium) throws Exception {
        try (morphium) {
            seed(morphium);
            Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
            agg.setCollectionName(SRC);
            agg.out(morphium.getDatabase(), TARGET);
            agg.match(morphium.createQueryFor(UncachedObject.class));
            Exception ex = assertThrows(Exception.class, agg::aggregateMap);
            org.junit.jupiter.api.Assertions.assertTrue(ex.getMessage().contains("can only be the final stage"), ex.getMessage());
            assertEquals(List.of(Doc.of("_id", "untouched")), target(morphium));
        }
    }

    /** #681: the collection name alone, the output goes into the database of the aggregation */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void outWithTheCollectionNameOnly(Morphium morphium) throws Exception {
        try (morphium) {
            seed(morphium);
            Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
            agg.setCollectionName(SRC);
            agg.out(TARGET);
            agg.aggregateMap();
            assertEquals(List.of(Doc.of("_id", 1)), target(morphium));

            Aggregator<UncachedObject, Map> byType = morphium.createAggregator(UncachedObject.class, Map.class);
            byType.setCollectionName(SRC);
            byType.out(UncachedObject.class);
            byType.aggregateMap();
            // the class reads from the nearest member, and $out does not wait for the secondaries
            assertEquals(1, morphium.createQueryFor(UncachedObject.class).setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY).countAll());
        }
    }

    /** the placement rule does not depend on the namespace checks, and the explain command of the driver validates, too */
    @ParameterizedTest
    @MethodSource("getMorphiumInstanceForOfflineTests")
    public void inMemoryWithoutNamespaceChecks(Morphium morphium) throws Exception {
        try (morphium) {
            InMemoryDriver driver = (InMemoryDriver) morphium.getDriver();
            seed(morphium);
            driver.setNamespaceChecks(false);

            try {
                refused(morphium, 40601, "$out can only be the final stage", false, List.of(OUT, MATCH));
                refused(morphium, 51047, "$lookup", false, List.of(lookup(OUT)));
                refused(morphium, 40601, "$out can only be the final stage", true, List.of(OUT, MATCH));
                refused(morphium, 40600, "$facet", true, List.of(facet(OUT)));
            } finally {
                driver.setNamespaceChecks(true);
            }
        }
    }
}
