package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.WriteMongoCommand;

/**
 * Retryable writes (#568, client half) against a scripted node: which writes carry a session and a transaction number, and what a lost reply turns into.
 */
@Tag("core")
@Timeout(60)
public class RetryableWriteStubServerTest {

    private ScriptedStubServer server;
    private DriverBase driver;

    @BeforeEach
    public void startServer() throws Exception {
        server = new ScriptedStubServer();
        server.helloCustomizer = RetryableWriteStubServerTest::mongodReplicaSet;
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (driver != null) {
            driver.close();
        }

        server.close();
    }

    private static void mongodReplicaSet(Map<String, Object> hello) {
        hello.put("logicalSessionTimeoutMinutes", 30);
    }

    private static void standalone(Map<String, Object> hello) {
        hello.remove("setName");
        hello.remove("hosts");
        hello.remove("primary");
        hello.put("logicalSessionTimeoutMinutes", 30);
    }

    private static java.util.function.Consumer<Map<String, Object>> poppy(String processId) {
        return hello -> {
            mongodReplicaSet(hello);
            hello.put("poppyDB", true);

            if (processId != null) {
                hello.put("poppyCapabilities", Doc.of("retryableWrites", "primary-only", "processId", processId));
            }
        };
    }

    private void connect(DriverBase drv) throws Exception {
        driver = drv;
        drv.setHostSeed(List.of(server.address()));
        drv.setConnectionTimeout(1000);
        drv.setMaxWaitTime(2000);
        drv.setServerSelectionTimeout(3000);
        drv.setHeartbeatFrequency(200);
        drv.setRetriesOnNetworkError(3);
        drv.setSleepBetweenErrorRetries(20);
        drv.connect();
    }

    private void connect(boolean pooled) throws Exception {
        connect(pooled ? new PooledDriver() : new SingleMongoConnectDriver());
    }

    private InsertMongoCommand insert() throws Exception {
        return new InsertMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll").setDocuments(List.of(Doc.of("v", 1)));
    }

    private static Map<String, Object> run(WriteMongoCommand<?> cmd) throws Exception {
        try {
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private Map<String, Object> sent(int i) {
        return server.received.get(i);
    }

    private static UUID lsid(Map<String, Object> cmd) {
        return (UUID) ((Map<?, ?>) cmd.get("lsid")).get("id");
    }

    private static void assertSameWrite(Map<String, Object> first, Map<String, Object> second) {
        assertThat(lsid(second)).isEqualTo(lsid(first));
        assertThat(second.get("txnNumber")).isEqualTo(first.get("txnNumber"));
    }

    private void assertUnnumbered() {
        assertThat(server.received).isNotEmpty();
        server.received.forEach(c -> assertThat(c).doesNotContainKeys("lsid", "txnNumber"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aWriteCarriesASessionAndANumberThatGoesUp(boolean pooled) throws Exception {
        connect(pooled);
        run(insert());
        run(insert());

        assertThat(server.received).hasSize(2);
        assertThat(sent(0).get("txnNumber")).isEqualTo(1L);
        assertThat(sent(1).get("txnNumber")).isEqualTo(2L);
        assertThat(lsid(sent(1))).isEqualTo(lsid(sent(0)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aLostReplyIsRepeatedOnceWithTheSameNumber(boolean pooled) throws Exception {
        connect(pooled);
        server.answer(ScriptedStubServer.DROP);

        assertThat(run(insert()).get("ok")).isEqualTo(1.0);

        assertThat(server.received).hasSize(2);
        assertSameWrite(sent(0), sent(1));
        assertThat(driver.getDriverStats().get(DriverStatsKey.RETRIED_WRITES)).isEqualTo(1.0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aRepetitionWhoseConnectionBreaksIsSentAgain(boolean pooled) throws Exception {
        // after a failover the pool can hand out a second connection to the dead server
        connect(pooled);
        server.answer(ScriptedStubServer.DROP, ScriptedStubServer.DROP);

        assertThat(run(insert()).get("ok")).isEqualTo(1.0);

        assertThat(server.received).hasSize(3);
        assertSameWrite(sent(0), sent(1));
        assertSameWrite(sent(0), sent(2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void repliesLostUntilTheBudgetIsUsedUpAreUnknownAndTheSessionIsDropped(boolean pooled) throws Exception {
        connect(pooled);

        for (int i = 0; i < 50; i++) {
            server.answer(ScriptedStubServer.DROP);
        }

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);
        assertThat(server.received.size()).isBetween(3, 20);
        server.received.forEach(c -> assertSameWrite(sent(0), c));

        server.clearScript();
        run(insert());
        assertThat(lsid(sent(server.received.size() - 1))).isNotEqualTo(lsid(sent(0)));
    }

    @Test
    public void aRepetitionThatTimesOutIsTheLast() throws Exception {
        connect(true);
        driver.setMaxWaitTime(500);
        server.answer(ScriptedStubServer.HOLD, ScriptedStubServer.HOLD);

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);

        assertThat(server.received).hasSize(2);
        assertSameWrite(sent(0), sent(1));
    }

    @Test
    public void aReadTimeoutCountsAsALostReply() throws Exception {
        connect(true);
        driver.setMaxWaitTime(500);
        server.answer(ScriptedStubServer.HOLD);

        run(insert());

        assertThat(server.received).hasSize(2);
        assertSameWrite(sent(0), sent(1));
    }

    @Test
    public void stepDownRejectionsKeepTheNumber() throws Exception {
        connect(true);
        server.answer(ScriptedStubServer.error(10107), ScriptedStubServer.error(189));

        run(insert());

        assertThat(server.received).hasSize(3);
        assertSameWrite(sent(0), sent(1));
        assertSameWrite(sent(0), sent(2));
    }

    @Test
    public void executeTwiceOnOneCommandDrawsTwoNumbers() throws Exception {
        connect(true);
        InsertMongoCommand cmd = insert();

        try {
            cmd.execute();
            assertThat(cmd.asMap()).doesNotContainKeys("lsid", "txnNumber");
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }

        assertThat(sent(1).get("txnNumber")).isNotEqualTo(sent(0).get("txnNumber"));
    }

    @Test
    public void eachChunkIsAWriteOfItsOwn() throws Exception {
        server.helloCustomizer = h -> {
            mongodReplicaSet(h);
            h.put("maxWriteBatchSize", 2);
        };
        connect(true);
        InsertMongoCommand cmd = insert().setDocuments(List.of(Doc.of("v", 1), Doc.of("v", 2), Doc.of("v", 3)));

        run(cmd);

        assertThat(server.received).hasSize(2);
        assertThat(sent(1).get("txnNumber")).isNotEqualTo(sent(0).get("txnNumber"));
    }

    @Test
    public void whatIsRetryable() throws Exception {
        connect(true);
        run(new UpdateMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll")
            .setUpdates(List.of(Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("a", 1)), "multi", false))));
        run(new DeleteMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll").addDelete(Doc.of("q", Doc.of(), "limit", 1)));
        run(new StoreMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll").setDocuments(List.of(Doc.of("a", 1))));
        server.answer(Doc.of("ok", 1.0, "value", Doc.of("a", 1)));
        FindAndModifyMongoCommand fam = new FindAndModifyMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll")
            .setQuery(Doc.of()).setUpdate(Doc.of("$inc", Doc.of("a", 1)));
        run(fam);

        assertThat(server.received).hasSize(4);
        server.received.forEach(c -> assertThat(c).containsKeys("lsid", "txnNumber"));
    }

    @Test
    public void whatIsNotRetryable() throws Exception {
        connect(true);
        run(new UpdateMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll")
            .setUpdates(List.of(Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("a", 1)), "multi", false),
                    Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("a", 1)), "multi", true))));
        run(new DeleteMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll")
            .addDelete(Doc.of("q", Doc.of(), "limit", 1)).addDelete(Doc.of("q", Doc.of(), "limit", 0)));
        run(insert().setWriteConcern(Doc.of("w", 0)));
        run(insert().setDb("admin"));
        run(insert().setDb("config"));
        run(insert().setDb("local"));
        run(new CreateIndexesCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll").addIndex(Doc.of("a", 1), null));

        assertThat(server.received).hasSize(7);
        assertUnnumbered();
    }

    @Test
    public void noNumbersWithRetryWritesOff() throws Exception {
        connect(true);
        driver.setRetryWrites(false);
        server.answer(ScriptedStubServer.DROP);

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);

        assertThat(server.received).hasSize(1);
        assertUnnumbered();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aStandaloneGetsNoNumber(boolean pooled) throws Exception {
        server.helloCustomizer = RetryableWriteStubServerTest::standalone;
        connect(pooled);
        server.answer(ScriptedStubServer.DROP);

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);

        assertThat(server.received).hasSize(1);
        assertUnnumbered();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void anOldPoppyDbGetsNoNumber(boolean pooled) throws Exception {
        server.helloCustomizer = poppy(null);
        connect(pooled);
        server.answer(ScriptedStubServer.DROP);

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);

        assertThat(server.received).hasSize(1);
        assertUnnumbered();
    }

    @Test
    public void cosmosDbGetsNoNumber() throws Exception {
        connect(new SingleMongoConnectDriver() {
            @Override
            public boolean isCosmosDB() {
                return true;
            }
        });
        run(insert());

        assertUnnumbered();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aPoppyDbWithAProcessIdIsRepeated(boolean pooled) throws Exception {
        server.helloCustomizer = poppy("p1");
        connect(pooled);
        server.answer(ScriptedStubServer.DROP);

        run(insert());

        assertThat(server.received).hasSize(2);
        assertSameWrite(sent(0), sent(1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void anotherPoppyProcessGetsNothing(boolean pooled) throws Exception {
        // a restart: the connections to the old process are gone with it
        server.helloCustomizer = h -> poppy(server.received.isEmpty() ? "p1" : "p2").accept(h);
        server.dropAllConnections = true;
        connect(pooled);
        server.answer(ScriptedStubServer.DROP);

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);

        assertThat(server.received).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void aStandaloneAfterALostReplyGetsNothing(boolean pooled) throws Exception {
        server.helloCustomizer = h -> {
            if (server.received.isEmpty()) {
                mongodReplicaSet(h);
            } else {
                standalone(h);
            }
        };
        // the server was replaced, its connections are gone with it
        server.dropAllConnections = true;
        connect(pooled);
        server.answer(ScriptedStubServer.DROP);

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);

        assertThat(server.received).hasSize(1);
    }

    @Test
    public void definitiveAnswersAfterALostReply() throws Exception {
        connect(true);

        for (int code : List.of(11000, 121, 10334)) {
            server.answer(ScriptedStubServer.DROP, ScriptedStubServer.error(code));
            assertThatThrownBy(() -> run(insert())).as("code %d", code).isInstanceOf(MorphiumDriverException.class)
            .isNotInstanceOf(MorphiumWriteStateUnknownException.class);
        }

        server.answer(ScriptedStubServer.DROP, Doc.of("ok", 1.0, "n", 0,
                "writeConcernError", Doc.of("code", 64, "errmsg", "waiting for replication timed out")));
        int before = server.received.size();
        assertThatThrownBy(() -> run(insert())).isInstanceOf(WriteConcernNotSatisfiedException.class);
        assertThat(server.received).hasSize(before + 2);
    }

    @Test
    public void otherAnswersAfterALostReplyAreUnknown() throws Exception {
        connect(true);

        for (int code : List.of(2, 20, 24, 217, 225, 301)) {
            server.answer(ScriptedStubServer.DROP, ScriptedStubServer.error(code));
            int before = server.received.size();
            assertThatThrownBy(() -> run(insert())).as("code %d", code).isInstanceOf(MorphiumWriteStateUnknownException.class);
            assertThat(server.received).as("code %d", code).hasSize(before + 2);
        }
    }

    @Test
    public void aStepDownUntilTheBudgetIsUsedUpAfterALostReplyIsUnknown() throws Exception {
        connect(true);
        server.answer(ScriptedStubServer.DROP);

        for (int i = 0; i < 10; i++) {
            server.answer(ScriptedStubServer.error(10107));
        }

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumWriteStateUnknownException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {20, 301})
    public void aServerThatRefusesTheNumberIsRememberedAndGetsTheWriteWithout(int code) throws Exception {
        connect(true);
        Map<String, Object> refusal = code == 20
            ? Doc.of("ok", 0.0, "code", 20, "errmsg", "Transaction numbers are only allowed on a replica set member or mongos")
            : ScriptedStubServer.error(301);
        server.answer(refusal);

        run(insert());
        run(insert());

        assertThat(server.received).hasSize(3);
        assertThat(sent(0)).containsKey("txnNumber");
        assertThat(sent(1)).doesNotContainKeys("lsid", "txnNumber");
        assertThat(sent(2)).doesNotContainKeys("lsid", "txnNumber");
    }

    /** mongod 9.0 refuses a numbered findAndModify on a time series collection, which works without a number */
    @ParameterizedTest
    @ValueSource(ints = {7308305, 7314600})
    public void aCommandTheServerCannotRunAsRetryableGoesOutWithoutNumber(int code) throws Exception {
        connect(true);
        server.answer(ScriptedStubServer.error(code), Doc.of("ok", 1.0, "value", Doc.of("a", 1)));

        run(new FindAndModifyMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("ts").setQuery(Doc.of()).setRemove(true));
        run(insert());

        assertThat(server.received).hasSize(3);
        assertThat(sent(0)).containsKey("txnNumber");
        assertThat(sent(1)).doesNotContainKeys("lsid", "txnNumber");
        // only this command, not the server
        assertThat(sent(2)).containsKey("txnNumber");
    }

    @Test
    public void anotherCode20IsNotARefusal() throws Exception {
        connect(true);
        server.answer(ScriptedStubServer.error(20));

        assertThatThrownBy(() -> run(insert())).isInstanceOf(MorphiumDriverException.class);
        assertThat(server.received).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void withoutRetryOfNetworkErrorsANumberedWriteIsStillRepeated(boolean store) throws Exception {
        connect(true);
        server.answer(ScriptedStubServer.DROP);
        WriteMongoCommand<?> cmd = store ? new StoreMongoCommand(driver.getPrimaryConnection(null)).setDb("db").setColl("coll")
                                   .setDocuments(List.of(Doc.of("a", 1))) : insert();
        cmd.setRetryNetworkErrors(false);

        run(cmd);

        assertThat(server.received).hasSize(2);
        assertSameWrite(sent(0), sent(1));

        for (int i = 0; i < 50; i++) {
            server.answer(ScriptedStubServer.DROP);
        }

        InsertMongoCommand again = insert();
        again.setRetryNetworkErrors(false);
        assertThatThrownBy(() -> run(again)).isInstanceOf(MorphiumWriteStateUnknownException.class);
    }

    @Test
    public void withoutRetryOfNetworkErrorsAndWithoutSupportTheLostReplyIsThrownAsBefore() throws Exception {
        server.helloCustomizer = null;
        connect(true);
        server.answer(ScriptedStubServer.DROP);
        InsertMongoCommand cmd = insert();
        cmd.setRetryNetworkErrors(false);

        assertThatThrownBy(() -> run(cmd)).isInstanceOf(MorphiumDriverNetworkException.class)
        .isNotInstanceOf(MorphiumWriteStateUnknownException.class);
        assertThat(server.received).hasSize(1);
    }

    @Test
    public void aWriteInATransactionKeepsTheNumberOfTheTransaction() throws Exception {
        connect(true);
        driver.startTransaction(false);

        try {
            run(insert());
        } finally {
            driver.abortTransaction();
        }

        assertThat(sent(0)).containsKeys("startTransaction", "autocommit");
        assertThat(driver.getRetryableSessions().drain()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void closeEndsTheSessionsInThePool(boolean pooled) throws Exception {
        connect(pooled);
        run(insert());
        driver.close();
        driver = null;

        assertThat(server.received).hasSize(2);
        assertThat(sent(1)).containsKey("endSessions");
        assertThat(((List<?>) sent(1).get("endSessions")).size()).isEqualTo(1);
        assertThat(((Map<?, ?>) ((List<?>) sent(1).get("endSessions")).get(0)).get("id")).isEqualTo(lsid(sent(0)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void closeSendsNothingWhenNoSessionWasUsed(boolean pooled) throws Exception {
        connect(pooled);
        driver.close();
        driver = null;

        assertThat(server.received).isEmpty();
    }

    @Test
    public void aServerThatDoesNotAnswerEndSessionsDoesNotHoldUpClose() throws Exception {
        connect(true);
        driver.setMaxWaitTime(30_000);
        run(insert());
        server.answer(ScriptedStubServer.HOLD);
        long start = System.currentTimeMillis();
        driver.close();
        driver = null;

        assertThat(System.currentTimeMillis() - start).isLessThan(5_000);
    }
}
