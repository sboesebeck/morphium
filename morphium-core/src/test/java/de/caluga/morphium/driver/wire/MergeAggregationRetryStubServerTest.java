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
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.retry.FailurePhase;

/**
 * #667: an aggregation with {@code $merge} writes, so it is retried like a write - only when it surely did
 * not reach the server.
 */
@Tag("core")
@Timeout(30)
public class MergeAggregationRetryStubServerTest {

    private static final Map<String, Object> MERGE = Doc.of("$merge", Doc.of("into", "other"));
    private static final Map<String, Object> MATCH = Doc.of("$match", Doc.of());

    private ScriptedStubServer server;
    private PooledDriver driver;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        driver = new PooledDriver();
        driver.setHostSeed(List.of(server.address()));
        driver.setConnectionTimeout(1000);
        driver.setMaxWaitTime(2000);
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

    private AggregateMongoCommand aggregate(MongoConnection con, Map<String, Object> stage) {
        return new AggregateMongoCommand(con).setDb("testdb").setColl("coll").setPipeline(List.of(MATCH, stage));
    }

    private interface Run {
        void run() throws Exception;
    }

    private Throwable runAndRelease(MongoCommand<?> cmd, Run run) {
        Throwable t = catchThrowable(run::run);
        cmd.releaseConnection();
        return t;
    }

    private void assertNothingBorrowed() {
        assertThat(driver.getBorrowedConnections()).isEmpty();
        assertThat(driver.hosts.get(server.address()).getBorrowedConnections()).isZero();
    }

    @Test
    public void aggregationWithoutMergeIsSentAgain() {
        server.answer(ScriptedStubServer.DROP, ScriptedStubServer.cursor(0, "firstBatch", 1));
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), Doc.of("$out", "other"));

        assertThat(runAndRelease(cmd, cmd::execute)).isNull();
        assertThat(server.received).hasSize(2);
        assertNothingBorrowed();
    }

    @Test
    public void explainOfAMergeIsSentAgain() {
        server.answer(ScriptedStubServer.DROP, ScriptedStubServer.cursor(0, "firstBatch", 1));
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), MERGE).setExplain(true);

        assertThat(runAndRelease(cmd, cmd::execute)).isNull();
        assertThat(server.received).hasSize(2);
    }

    @Test
    public void mergeWithALostReplyIsSentOnce() {
        server.answer(ScriptedStubServer.DROP);
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), MERGE);

        assertThat(runAndRelease(cmd, cmd::execute)).isInstanceOf(MorphiumWriteStateUnknownException.class);
        assertThat(server.received).hasSize(1);
        assertNothingBorrowed();
    }

    @Test
    public void iterableMergeWithALostReplyIsSentOnce() {
        server.answer(ScriptedStubServer.DROP);
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), MERGE);

        // no release by the caller: AggregationIterator has no handle on the command
        assertThat(catchThrowable(() -> cmd.executeIterable(10))).isInstanceOf(MorphiumWriteStateUnknownException.class);
        assertThat(server.received).hasSize(1);
        assertNothingBorrowed();
    }

    @Test
    public void mergeRejectedByASteppedDownPrimaryIsSentOnce() {
        server.answer(ScriptedStubServer.error(10107));
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), MERGE);

        Throwable t = runAndRelease(cmd, cmd::execute);
        assertThat(t).isInstanceOf(MorphiumDriverException.class);
        assertThat(((MorphiumDriverException) t).getMongoCode()).isEqualTo(10107);
        assertThat(server.received).hasSize(1);
        assertNothingBorrowed();
    }

    @Test
    public void iterableMergeRejectedByASteppedDownPrimaryIsSentOnce() {
        server.answer(ScriptedStubServer.error(10107));
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), MERGE);

        Throwable t = catchThrowable(() -> cmd.executeIterable(10));
        assertThat(t).isInstanceOf(MorphiumDriverException.class);
        assertThat(((MorphiumDriverException) t).getMongoCode()).isEqualTo(10107);
        assertThat(server.received).hasSize(1);
        assertNothingBorrowed();
    }

    /** a connection whose send fails before anything is on the wire */
    private MongoConnection failingToSend() {
        SingleMongoConnection con = new SingleMongoConnection() {
            private boolean open = true;

            @Override
            public boolean isConnected() {
                return open;
            }

            @Override
            public String getConnectedTo() {
                return "nowhere:1";
            }

            @Override
            public void close() {
                open = false;
            }

            @Override
            public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
                open = false;
                throw (MorphiumDriverException) new MorphiumDriverNetworkException("Error sending Request")
                        .setFailurePhase(FailurePhase.SENDING);
            }
        };
        con.setDriver(driver);
        return con;
    }

    @Test
    public void mergeThatDidNotReachTheServerIsSentAgain() {
        server.answer(ScriptedStubServer.cursor(0, "firstBatch", 0));
        AggregateMongoCommand cmd = aggregate(failingToSend(), MERGE);

        assertThat(runAndRelease(cmd, cmd::execute)).isNull();
        assertThat(server.received).hasSize(1);
        assertNothingBorrowed();
    }

    @Test
    public void mergeFollowsRetryWrites() {
        driver.setRetryWrites(false);
        AggregateMongoCommand cmd = aggregate(failingToSend(), MERGE);

        assertThat(runAndRelease(cmd, cmd::execute)).isInstanceOf(MorphiumDriverNetworkException.class);
        assertThat(server.received).isEmpty();
    }

    @Test
    public void iterableFindThatFailsGivesItsConnectionBack() {
        server.answer(ScriptedStubServer.error(2));
        FindCommand cmd = new FindCommand(driver.getPrimaryConnection(null)).setDb("testdb").setColl("coll");

        assertThat(catchThrowable(() -> cmd.executeIterable(10))).isInstanceOf(MorphiumDriverException.class);
        assertNothingBorrowed();
    }

    @Test
    public void aReplyWithoutCursorGivesTheConnectionBack() throws Exception {
        // the caller has nothing left to release: the command forgets its connection
        server.answer(Doc.of("ok", 1.0, "queryPlanner", Doc.of()), Doc.of("ok", 1.0, "queryPlanner", Doc.of()));
        aggregate(driver.getPrimaryConnection(null), MERGE).setExplain(true).execute();
        assertNothingBorrowed();
        aggregate(driver.getPrimaryConnection(null), MERGE).setExplain(true).executeIterable(10);
        assertNothingBorrowed();
    }

    @Test
    public void theWriteConcernIsSentUnderItsName() throws Exception {
        AggregateMongoCommand cmd = aggregate(driver.getPrimaryConnection(null), MERGE).setWriteConern(Doc.of("w", 1));

        try {
            assertThat(cmd.asMap()).containsEntry("writeConcern", Doc.of("w", 1)).doesNotContainKey("writeConern");
            assertThat(new AggregateMongoCommand(cmd.getConnection()).fromMap(cmd.asMap()).getWriteConern()).isEqualTo(Doc.of("w", 1));
        } finally {
            cmd.releaseConnection();
        }
    }
}
