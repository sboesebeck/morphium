package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;

/** #687: the writeConcernError of an aggregation that writes, its reply timeout and its retries. */
@Tag("core")
@Timeout(30)
public class AggregationWriteConcernStubServerTest {

    private static final Map<String, Object> OUT = Doc.of("$out", "other");
    private static final Map<String, Object> MERGE = Doc.of("$merge", Doc.of("into", Doc.of("db", "otherdb", "coll", "other")));

    private ScriptedStubServer server;
    private PooledDriver driver;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        driver = new PooledDriver();
        driver.setHostSeed(List.of(server.address()));
        driver.setConnectionTimeout(1000);
        driver.setMaxWaitTime(1000);
        driver.setServerSelectionTimeout(2000);
        driver.setHeartbeatFrequency(60_000);
        driver.setRetriesOnNetworkError(3);
        driver.setSleepBetweenErrorRetries(20);
        driver.setRetryReads(true);
        driver.setRetryWrites(true);
        driver.connect();
    }

    @AfterEach
    public void tearDown() throws Exception {
        driver.close();
        server.close();
    }

    private AggregateMongoCommand aggregate(Map<String, Object> stage) throws Exception {
        return new AggregateMongoCommand(driver.getPrimaryConnection(null)).setDb("testdb").setColl("coll").setPipeline(List.of(stage));
    }

    /** as mongod: ok:1, the documents are written, and the error beside the cursor */
    private static Map<String, Object> missed(int code) {
        Map<String, Object> reply = ScriptedStubServer.cursor(0, "firstBatch", 0);
        reply.put("writeConcernError", Doc.of("code", code, "errmsg", "waiting for replication timed out"));
        return reply;
    }

    private void assertNothingBorrowed() {
        assertThat(driver.getBorrowedConnections()).isEmpty();
        assertThat(driver.hosts.get(server.address()).getBorrowedConnections()).isZero();
    }

    private double writeConcernErrors() {
        return driver.getDriverStats().get(DriverStatsKey.WRITE_CONCERN_ERRORS);
    }

    @Test
    public void aWriteConcernErrorIsThrownOnceAndNothingIsSentAgain() throws Exception {
        // 189 is a step-down code: still not sent again, the data is written
        for (int code : new int[] {64, 189}) {
            for (Map<String, Object> stage : List.of(OUT, MERGE)) {
                for (boolean iterable : new boolean[] {false, true}) {
                    server.received.clear();
                    server.answer(missed(code));
                    double before = writeConcernErrors();
                    AggregateMongoCommand cmd = aggregate(stage);
                    Throwable t = catchThrowable(() -> {
                        if (iterable) {
                            cmd.executeIterable(10);
                        } else {
                            cmd.execute();
                        }
                    });

                    assertThat(t).isInstanceOf(WriteConcernNotSatisfiedException.class).hasMessageContaining("WAS APPLIED");
                    WriteConcernNotSatisfiedException e = (WriteConcernNotSatisfiedException) t;
                    assertThat(e.getMongoCode()).isEqualTo(code);
                    assertThat(e.getDb()).isEqualTo(stage == MERGE ? "otherdb" : "testdb");
                    assertThat(e.getCollection()).isEqualTo("other");
                    assertThat(e.getWriteResult()).containsKey("writeConcernError");
                    assertThat(server.received).hasSize(1);
                    assertThat(writeConcernErrors()).isEqualTo(before + 1);
                    cmd.releaseConnection();
                    assertNothingBorrowed();
                }
            }
        }
    }

    @Test
    public void theReplyIsAwaitedForTheWtimeoutOnTopOfMaxWaitTime() throws Exception {
        Map<String, Object> slow = ScriptedStubServer.cursor(0, "firstBatch", 1);
        slow.put(ScriptedStubServer.DELAY, 1800);
        server.answer(slow);
        AggregateMongoCommand cmd = aggregate(MERGE).setWriteConern(Doc.of("w", "majority", "wtimeout", 3000));

        assertThat(cmd.execute()).hasSize(1);
        cmd.releaseConnection();
    }

    @Test
    public void aLostReplyKeepsTheRulesForOutAndMerge() throws Exception {
        Map<String, Object> wc = Doc.of("w", "majority", "wtimeout", 1000);
        server.answer(ScriptedStubServer.DROP);
        AggregateMongoCommand merge = aggregate(MERGE).setWriteConern(wc);
        assertThat(catchThrowable(merge::execute)).isInstanceOf(MorphiumWriteStateUnknownException.class);
        assertThat(server.received).hasSize(1);
        merge.releaseConnection();

        server.received.clear();
        server.answer(ScriptedStubServer.DROP, ScriptedStubServer.cursor(0, "firstBatch", 1));
        AggregateMongoCommand out = aggregate(OUT).setWriteConern(wc);
        assertThat(out.execute()).hasSize(1);
        assertThat(server.received).hasSize(2);
        out.releaseConnection();
        assertNothingBorrowed();
    }

    @Test
    public void insideATransactionNoWriteConcernGoesOut() throws Exception {
        driver.startTransaction(false);

        try {
            AggregateMongoCommand cmd = aggregate(MERGE).setWriteConern(Doc.of("w", "majority"));
            MorphiumCursor crs = cmd.executeIterable(10);
            crs.close();
            cmd.releaseConnection();
            assertThat(server.received.get(0)).containsKey("lsid").doesNotContainKey("writeConcern");
        } finally {
            server.answer(Doc.of("ok", 1.0));
            driver.abortTransaction();
        }
    }
}
