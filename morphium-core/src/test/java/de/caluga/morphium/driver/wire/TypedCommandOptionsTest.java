package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;

/** #631: querySettings, distinct.hint, aggregate.allowPartialResults and partialResultsReturned. */
@Tag("core")
@Timeout(30)
public class TypedCommandOptionsTest {

    private static final Map<String, Object> SETTINGS = Doc.of("maxTimeMS", 800);

    private ScriptedStubServer server;
    private PooledDriver driver;
    private MongoConnection con;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        driver = new PooledDriver();
        driver.setHostSeed(List.of(server.address()));
        driver.setConnectionTimeout(1000);
        driver.setMaxWaitTime(2000);
        driver.setServerSelectionTimeout(2000);
        driver.setHeartbeatFrequency(60_000);
        driver.connect();
        con = driver.getPrimaryConnection(null);
    }

    @AfterEach
    public void tearDown() throws Exception {
        driver.close();
        server.close();
    }

    private Map<String, Object> roundTripFind(Map<String, Object> m) {
        return new FindCommand(con).fromMap(m).asMap();
    }

    private Map<String, Object> roundTripDistinct(Map<String, Object> m) {
        return new DistinctMongoCommand(con).fromMap(m).asMap();
    }

    private Map<String, Object> roundTripAggregate(Map<String, Object> m) {
        return new AggregateMongoCommand(con).fromMap(m).asMap();
    }

    private static Doc find() {
        return Doc.of("find", "orders", "$db", "test");
    }

    private static Doc distinct() {
        return Doc.of("distinct", "orders", "key", "name", "$db", "test");
    }

    private static Doc aggregate() {
        return Doc.of("aggregate", "orders", "pipeline", new ArrayList<>(), "$db", "test");
    }

    @Test
    public void querySettingsSurviveTheRoundTripAndStaySeparateFromMaxTimeMS() {
        assertThat(roundTripFind(find().add("querySettings", SETTINGS).add("maxTimeMS", 5)))
                .containsEntry("querySettings", SETTINGS).containsEntry("maxTimeMS", 5);
        assertThat(roundTripDistinct(distinct().add("querySettings", SETTINGS).add("maxTimeMS", 5)))
                .containsEntry("querySettings", SETTINGS).containsEntry("maxTimeMS", 5);
        assertThat(roundTripAggregate(aggregate().add("querySettings", SETTINGS).add("maxTimeMS", 5)))
                .containsEntry("querySettings", SETTINGS).containsEntry("maxTimeMS", 5);
    }

    @Test
    public void distinctKeepsAHintGivenAsNameOrKeyDocument() {
        assertThat(roundTripDistinct(distinct().add("hint", "name_1"))).containsEntry("hint", "name_1");
        assertThat(roundTripDistinct(distinct().add("hint", Doc.of("name", 1)))).containsEntry("hint", Doc.of("name", 1));
    }

    @Test
    public void aggregateKeepsAllowPartialResultsAsItWasSet() {
        assertThat(roundTripAggregate(aggregate())).doesNotContainKey("allowPartialResults");
        assertThat(roundTripAggregate(aggregate().add("allowPartialResults", false))).containsEntry("allowPartialResults", false);
        assertThat(roundTripAggregate(aggregate().add("allowPartialResults", true))).containsEntry("allowPartialResults", true);
    }

    @Test
    public void commandsWithNothingSetKeepTheirShape() {
        assertThat(roundTripFind(find()).keySet())
                .containsExactlyInAnyOrder("find", "$db", "singleBatch", "$readPreference");
        assertThat(roundTripDistinct(distinct()).keySet())
                .containsExactlyInAnyOrder("distinct", "$db", "key", "$readPreference");
        assertThat(roundTripAggregate(aggregate()).keySet())
                .containsExactlyInAnyOrder("aggregate", "$db", "pipeline", "cursor", "$readPreference");
    }

    private static Map<String, Object> reply(long id, String batch, Boolean partial) {
        Doc cursor = Doc.of("id", (Object) id, "ns", "testdb.coll", batch, List.of(Doc.of("_id", 1)));

        if (partial != null) {
            cursor.put("partialResultsReturned", partial);
        }

        return Doc.of("ok", (Object) 1.0, "cursor", cursor);
    }

    private AggregateMongoCommand partial() {
        return new AggregateMongoCommand(con).setDb("testdb").setColl("coll").setPipeline(new ArrayList<>());
    }

    private boolean flagAfterReadingAll(Map<String, Object> first, Map<String, Object> more) throws Exception {
        server.answer(first, more);
        MorphiumCursor crs = partial().executeIterable(1);
        int docs = 0;

        while (crs.hasNext()) {
            crs.next();
            docs++;
        }

        assertThat(docs).isEqualTo(2);
        con = driver.getPrimaryConnection(null);
        return crs.isPartialResultsReturned();
    }

    @Test
    public void theCursorReportsPartialResultsOfAnyBatch() throws Exception {
        assertThat(flagAfterReadingAll(reply(7, "firstBatch", true), reply(0, "nextBatch", null))).isTrue();
        assertThat(flagAfterReadingAll(reply(7, "firstBatch", null), reply(0, "nextBatch", true))).isTrue();
        assertThat(flagAfterReadingAll(reply(7, "firstBatch", null), reply(0, "nextBatch", null))).isFalse();
    }

    @Test
    public void executeReportsPartialResultsInTheMetaData() throws Exception {
        server.answer(reply(7, "firstBatch", null), reply(0, "nextBatch", true), reply(0, "firstBatch", null));
        AggregateMongoCommand cmd = partial();
        assertThat(cmd.execute()).hasSize(2);
        assertThat(cmd.getMetaData()).containsEntry("partialResultsReturned", true);

        // not left over from the run before
        cmd.setConnection(driver.getPrimaryConnection(null));
        cmd.execute();
        assertThat(cmd.getMetaData()).doesNotContainKey("partialResultsReturned");
    }
}
