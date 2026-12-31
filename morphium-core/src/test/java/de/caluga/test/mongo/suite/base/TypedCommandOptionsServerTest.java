package de.caluga.test.mongo.suite.base;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** #631: the hint of distinct and the querySettings arrive at the server. */
@Tag("core")
public class TypedCommandOptionsServerTest extends MultiDriverTestBase {

    private static int codeOf(Runnable call) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, call::run);
        return ((Number) e.getMongoCode()).intValue();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theHintOfAQueryReachesDistinct(Morphium morphium) throws Exception {
        try (morphium) {
            // the engine of the InMemoryDriver and PoppyDB ignores hints (MOR-110)
            Assumptions.assumeFalse(isInMemoryBacked(morphium));
            morphium.store(new UncachedObject("a", 1));
            Query<UncachedObject> valid = morphium.createQueryFor(UncachedObject.class).setHintString("_id_");
            assertEquals(List.of("a"), valid.distinct("strValue"));
            assertEquals(List.of("a"), morphium.distinct("str_value", valid));
            valid.explainDistinct("strValue", ExplainVerbosity.queryPlanner);

            Query<UncachedObject> unknown = morphium.createQueryFor(UncachedObject.class).setHintString("no_such_index");
            assertEquals(2, codeOf(() -> unknown.distinct("strValue")));
            assertEquals(2, codeOf(() -> morphium.distinct("str_value", unknown)));
            assertEquals(2, codeOf(() -> unknown.explainDistinct("strValue", ExplainVerbosity.queryPlanner)));
        }
    }

    /** a query the settings reject is refused: they were there */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void querySettingsArriveAtTheServer(Morphium morphium) throws Exception {
        try (morphium) {
            Assumptions.assumeFalse(isInMemoryBacked(morphium));
            morphium.store(new UncachedObject("a", 1));
            String coll = morphium.getMapper().getCollectionName(UncachedObject.class);
            Map<String, Object> reject = Doc.of("reject", true);
            MongoConnection con = morphium.getDriver().getPrimaryConnection(null);

            try {
                FindCommand find = new FindCommand(con).setDb(morphium.getDatabase()).setColl(coll).setQuerySettings(reject);
                MorphiumDriverException e = assertThrows(MorphiumDriverException.class, find::execute);
                Assumptions.assumeFalse(((Number) e.getMongoCode()).intValue() == 40415, "querySettings needs MongoDB 9.0");
                assertEquals(411, ((Number) e.getMongoCode()).intValue(), e.getMessage());
                find.setConnection(null);

                AggregateMongoCommand aggregate = new AggregateMongoCommand(con).setDb(morphium.getDatabase()).setColl(coll)
                        .setPipeline(List.of(Doc.of("$match", Doc.of()))).setQuerySettings(reject);
                assertEquals(411, codeOf(aggregate::execute));
                DistinctMongoCommand distinct = new DistinctMongoCommand(con).setDb(morphium.getDatabase()).setColl(coll)
                        .setKey("str_value").setQuerySettings(reject);
                assertEquals(411, codeOf(distinct::execute));
            } finally {
                morphium.getDriver().releaseConnection(con);
            }
        }
    }
}
