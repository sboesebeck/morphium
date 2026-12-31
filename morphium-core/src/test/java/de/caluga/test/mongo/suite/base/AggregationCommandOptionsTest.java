package de.caluga.test.mongo.suite.base;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** #687, #688, #689: what an aggregation sends is what the server takes and does. */
@Tag("core")
public class AggregationCommandOptionsTest extends MultiDriverTestBase {

    private static final String TARGET = "agg_options_target";

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void explainSucceedsAndWritesNothing(Morphium morphium) throws Exception {
        try (morphium) {
            // the InMemoryDriver has no wire command to explain
            Assumptions.assumeFalse(morphium.getDriver() instanceof InMemoryDriver);
            morphium.store(new UncachedObject("a", 1));

            for (String stage : new String[] {"none", "out", "merge"}) {
                Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
                agg.match(morphium.createQueryFor(UncachedObject.class));

                if (stage.equals("out")) {
                    agg.out(TARGET);
                } else if (stage.equals("merge")) {
                    agg.merge(TARGET);
                }

                assertNotNull(agg.explain(), stage);
                assertFalse(morphium.exists(morphium.getDatabase(), TARGET), "nothing written: " + stage);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anAggregationWithADefaultQueryTimeoutRuns(Morphium morphium) throws Exception {
        try (morphium) {
            morphium.store(new UncachedObject("a", 1));
            int before = morphium.getConfig().connectionSettings().getDefaultQueryTimeoutMS();
            morphium.getConfig().connectionSettings().setDefaultQueryTimeoutMS(30_000);

            try {
                Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
                agg.match(morphium.createQueryFor(UncachedObject.class));
                assertEquals(1, agg.aggregate().size());
            } finally {
                morphium.getConfig().connectionSettings().setDefaultQueryTimeoutMS(before);
            }
        }
    }

    @NoCache
    @Entity(collectionName = "agg_options_replicated")
    @WriteSafety(level = SafetyLevel.WAIT_FOR_ALL_SLAVES, timeout = 20_000)
    public static class Replicated extends UncachedObject {
    }

    /** a write concern no server can meet: ok:1 with a writeConcernError, and the result is there */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUnsatisfiableWriteConcernIsRaisedAndTheDataIsWritten(Morphium morphium) throws Exception {
        try (morphium) {
            // PoppyDB answers w:5 on a single node with a plain ok
            Assumptions.assumeFalse(isInMemoryBacked(morphium));
            Assumptions.assumeTrue(morphium.getDriver().isReplicaSet());
            morphium.store(new UncachedObject("a", 1));

            for (String stage : new String[] {"$out", "$merge"}) {
                for (Object w : new Object[] {50, "nosuchtag"}) {
                    String target = TARGET + stage.substring(1) + w;
                    MongoConnection con = morphium.getDriver().getPrimaryConnection(null);
                    AggregateMongoCommand cmd = new AggregateMongoCommand(con).setDb(morphium.getDatabase())
                            .setColl(morphium.getMapper().getCollectionName(UncachedObject.class))
                            .setPipeline(List.of(Doc.of(stage, stage.equals("$out") ? target : Doc.of("into", target))))
                            .setWriteConern(Doc.of("w", w, "wtimeout", 200));

                    try {
                        WriteConcernNotSatisfiedException e = assertThrows(WriteConcernNotSatisfiedException.class, cmd::execute);
                        assertEquals(w instanceof String ? 79 : 100, ((Number) e.getMongoCode()).intValue(), e.getMessage());
                    } finally {
                        cmd.releaseConnection();
                    }

                    assertEquals(1, count(morphium, target, ReadPreference.primary()));
                }
            }
        }
    }

    /** #687: with WAIT_FOR_ALL_SLAVES the result is on the secondary when the aggregation returns */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theResultIsOnTheSecondaryWhenTheAggregationReturns(Morphium morphium) throws Exception {
        try (morphium) {
            Assumptions.assumeFalse(morphium.getDriver() instanceof InMemoryDriver);
            Assumptions.assumeTrue(morphium.getDriver().isReplicaSet() && morphium.getDriver().getNumReachableHosts() > 1);
            String source = morphium.getMapper().getCollectionName(UncachedObject.class);
            String target = morphium.getMapper().getCollectionName(Replicated.class);
            List<UncachedObject> docs = new ArrayList<>();

            for (int i = 0; i < 2000; i++) {
                docs.add(new UncachedObject("x".repeat(500), i));
            }

            morphium.storeList(docs);
            int stale = 0;

            for (int round = 0; round < 50; round++) {
                morphium.store(new UncachedObject("round", round));
                Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
                agg.setCollectionName(source);
                agg.match(morphium.createQueryFor(UncachedObject.class));
                agg.out(Replicated.class);
                agg.aggregate();

                if (count(morphium, target, ReadPreference.secondary()) != 2001 + round) {
                    stale++;
                }
            }

            assertEquals(0, stale, "rounds in which the secondary did not have the whole result");
        }
    }

    /** read concern local: what the member has, not what the majority has confirmed to it already */
    private static int count(Morphium morphium, String coll, ReadPreference rp) throws Exception {
        MongoConnection con = morphium.getDriver().getReadConnection(rp);
        CountMongoCommand cmd = new CountMongoCommand(con).setDb(morphium.getDatabase()).setColl(coll);
        cmd.setReadConcern(Doc.of("level", "local")).setReadPreference(rp);

        try {
            return cmd.getCount();
        } finally {
            cmd.releaseConnection();
        }
    }

    /** #694: matchAction was replaced by merge in the variant with a class */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void mergeIntoAClassKeepsTheMatchAction(Morphium morphium) throws Exception {
        try (morphium) {
            String target = morphium.getMapper().getCollectionName(MergeTarget.class);
            insert(morphium, "gh694_src", Doc.of("_id", 1, "value", "new"));
            insert(morphium, target, Doc.of("_id", 1, "value", "old"));

            Aggregator<UncachedObject, Map> agg = morphium.createAggregator(UncachedObject.class, Map.class);
            agg.setCollectionName("gh694_src");
            agg.merge(MergeTarget.class, null, null, Aggregator.MergeActionWhenMatched.keepExisting, Aggregator.MergeActionWhenNotMatched.insert);
            agg.aggregateMap();
            assertEquals("old", morphium.findById(MergeTarget.class, 1).value);
        }
    }

    /** #694 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void distinctTakesANullCollation(Morphium morphium) throws Exception {
        try (morphium) {
            insert(morphium, "gh694_src", Doc.of("_id", 1, "value", "new"));
            assertEquals(List.of("new"), morphium.distinct("value", "gh694_src", null));
        }
    }

    /** #690: explain:true of the typed command, the InMemoryDriver ran the pipeline */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theTypedCommandWithExplainWritesNothing(Morphium morphium) throws Exception {
        try (morphium) {
            insert(morphium, "gh694_src", Doc.of("_id", 1, "value", "new"));
            MongoConnection con = morphium.getDriver().getPrimaryConnection(null);

            try {
                AggregateMongoCommand cmd = new AggregateMongoCommand(con).setDb(morphium.getDatabase()).setColl("gh694_src")
                    .setPipeline(List.of(Doc.of("$out", TARGET))).setExplain(true);
                assertNotNull(con.readSingleAnswer(con.sendCommand(cmd)));
            } finally {
                morphium.getDriver().releaseConnection(con);
            }

            assertFalse(morphium.exists(morphium.getDatabase(), TARGET));
        }
    }

    private static void insert(Morphium m, String coll, Map<String, Object> doc) throws Exception {
        InsertMongoCommand cmd = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(doc));

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    @Entity(collectionName = "gh694_target")
    @NoCache
    @de.caluga.morphium.annotations.DefaultReadPreference(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY)
    public static class MergeTarget {
        @de.caluga.morphium.annotations.Id
        public Integer id;
        public String value;
    }
}
