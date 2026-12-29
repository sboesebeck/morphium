package de.caluga.morphium.driver.wire;

import static de.caluga.morphium.driver.wire.ScriptedStubServer.DROP;
import static de.caluga.morphium.driver.wire.ScriptedStubServer.cursor;
import static de.caluga.morphium.driver.wire.ScriptedStubServer.error;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;
import de.caluga.morphium.query.QueryIterator;

/**
 * GitHub #623: the single connection is given back only by the one who holds it. Against a scripted
 * stub server, no MongoDB needed.
 */
@Tag("core")
@Timeout(60)
public class SingleMongoConnectDriverClaimTest {
    private ScriptedStubServer server;
    private SingleMongoConnectDriver driver;

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        driver = new SingleMongoConnectDriver();
        driver.setHostSeed(List.of(server.address()));
        driver.setConnectionTimeout(2000);
        // getConnection() waits five times this long for the claim
        driver.setMaxWaitTime(300);
        driver.setRetriesOnNetworkError(2);
        driver.setSleepBetweenErrorRetries(10);
        driver.setHeartbeatFrequency(50);
        // deterministic: nothing but the test touches the connection
        driver.setHeartbeatEnabled(false);
        driver.connect();
    }

    @AfterEach
    public void tearDown() throws Exception {
        driver.close();
        server.close();
    }

    private SingleMongoConnection raw() throws Exception {
        Field f = SingleMongoConnectDriver.class.getDeclaredField("connection");
        f.setAccessible(true);
        return (SingleMongoConnection) f.get(driver);
    }

    /** the connection is free: a claim can be had and given back */
    private void assertFree() throws Exception {
        MongoConnection con = driver.getConnection();
        assertThat(con.isConnected()).isTrue();
        driver.releaseConnection(con);
    }

    private void assertStillInUse() {
        assertThatThrownBy(() -> driver.getConnection()).isInstanceOf(MorphiumDriverException.class).hasMessageContaining("still in use");
    }

    private FindCommand find(MongoConnection con) {
        return new FindCommand(con).setDb("testdb").setColl("coll").setFilter(Doc.of());
    }

    @Test
    public void lateReleaseOfADeadConnectionLeavesTheNextClaimAlone() throws Exception {
        MongoConnection a = driver.getConnection();
        a.close();
        MongoConnection b = driver.getConnection();

        driver.releaseConnection(a);

        assertStillInUse();
        driver.releaseConnection(b);
        assertFree();
    }

    @Test
    public void secondReleaseDoesNothing() throws Exception {
        MongoConnection a = driver.getConnection();
        driver.releaseConnection(a);
        MongoConnection b = driver.getConnection();

        driver.releaseConnection(a);
        driver.closeConnection(a);

        assertStillInUse();
        driver.releaseConnection(b);
        assertFree();
    }

    @Test
    public void releaseOfNullDoesNothing() throws Exception {
        MongoConnection a = driver.getConnection();

        driver.releaseConnection(null);

        assertStillInUse();
        driver.releaseConnection(a);
        assertFree();
    }

    @Test
    public void releaseOfAnOldRawConnectionDoesNothing() throws Exception {
        SingleMongoConnection old = raw();
        old.close();
        MongoConnection b = driver.getConnection();

        driver.releaseConnection(old);

        assertStillInUse();
        driver.releaseConnection(b);
        assertFree();
    }

    @Test
    public void rawReleaseOfTheHandedOutConnectionFreesIt() throws Exception {
        driver.getConnection();

        driver.releaseConnection(raw());

        assertFree();
    }

    @Test
    public void heartbeatKeepsItsClaimWhileItReconnects() throws Exception {
        CountDownLatch hold = new CountDownLatch(1);
        server.holdHello = hold;
        int seen = server.hellos.get();
        // nobody holds it: the heartbeat finds the dead connection and dials again
        raw().close();
        driver.setHeartbeatFrequency(10_000);
        startHeartbeat();
        long until = System.currentTimeMillis() + 10_000;

        while (server.hellos.get() == seen) {
            assertThat(System.currentTimeMillis()).as("the heartbeat reconnects").isLessThan(until);
            Thread.sleep(10);
        }

        assertStillInUse();
        server.holdHello = null;
        hold.countDown();
    }

    /** setHeartbeatEnabled(true) starts one only for a connected driver */
    private void startHeartbeat() throws Exception {
        Field enabled = SingleMongoConnectDriver.class.getDeclaredField("heartbeatEnabled");
        enabled.setAccessible(true);
        enabled.set(driver, true);
        driver.startHeartbeat();
    }

    @Test
    public void interruptEndsTheWaitForTheClaim() throws Exception {
        driver.setMaxWaitTime(10_000);
        MongoConnection held = driver.getConnection();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interrupted = new AtomicBoolean();
        Thread waiter = new Thread(() -> {
            try {
                driver.getConnection();
            } catch (Exception e) {
                thrown.set(e);
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        waiter.start();
        waiter.interrupt();
        waiter.join(5000);

        assertThat(waiter.isAlive()).isFalse();
        assertThat(thrown.get()).isInstanceOf(MorphiumDriverException.class);
        assertThat(interrupted).isTrue();
        driver.releaseConnection(held);
        assertFree();
    }

    @Test
    public void closedDriverCanBeUsedAgain() throws Exception {
        MongoConnection held = driver.getConnection();
        driver.close();

        driver.connect();

        assertFree();
        driver.releaseConnection(held);
    }

    @Test
    public void runtimeExceptionInConnectLeavesNoClaim() throws Exception {
        driver.close();
        driver.setAuthMechanism("SCRAM-SHA-256");

        assertThatThrownBy(() -> driver.getConnection()).isInstanceOf(IllegalArgumentException.class);

        driver.setAuthMechanism(null);
        assertFree();
    }

    @Test
    public void exhaustedCursorAndListFreeTheConnection() throws Exception {
        server.answer(cursor(42, "firstBatch", 1), cursor(0, "nextBatch", 1));
        FindCommand cmd = find(driver.getConnection());

        assertThat(cmd.execute()).hasSize(2);

        cmd.releaseConnection();
        assertFree();

        MorphiumCursor crs = find(driver.getConnection()).executeIterable(1);

        while (crs.hasNext()) {
            crs.next();
        }

        assertFree();
    }

    @Test
    public void getMoreErrorThroughExecuteIterableFreesTheConnection() throws Exception {
        server.answer(cursor(42, "firstBatch", 1), error(43));
        FindCommand cmd = find(driver.getConnection());
        MorphiumCursor crs = cmd.executeIterable(1);
        crs.next();

        assertThatThrownBy(crs::hasNext).isInstanceOf(MorphiumDriverException.class);
        cmd.releaseConnection();

        assertFree();
    }

    @Test
    public void getMoreErrorThroughQueryIteratorFreesTheConnection() throws Exception {
        server.answer(cursor(42, "firstBatch", 1), error(43));
        QueryIterator<Object> it = new QueryIterator<>();
        Field f = QueryIterator.class.getDeclaredField("cursor");
        f.setAccessible(true);
        f.set(it, find(driver.getConnection()).executeIterable(1));
        it.nextMap();

        assertThatThrownBy(it::hasNext).isInstanceOf(MorphiumDriverException.class);

        assertFree();
    }

    @Test
    public void retriedReadFreesTheConnection() throws Exception {
        server.answer(DROP);
        FindCommand cmd = find(driver.getConnection());

        assertThat(cmd.execute()).hasSize(1);

        cmd.releaseConnection();
        assertFree();
    }

    @Test
    public void writeOnALostConnectionFreesTheConnection() throws Exception {
        server.answer(DROP);
        DeleteMongoCommand cmd = new DeleteMongoCommand(driver.getConnection()).setDb("testdb").setColl("coll")
        .addDelete(Doc.of("q", Doc.of("_id", 1), "limit", 1));

        // the reply is lost: the write is not sent a second time
        assertThatThrownBy(cmd::execute).isInstanceOf(MorphiumDriverException.class);

        cmd.releaseConnection();
        assertFree();
    }

    @Test
    public void executeAsyncOnALostConnectionFreesTheConnection() throws Exception {
        MongoConnection con = driver.getConnection();
        raw().close();
        GenericCommand cmd = new GenericCommand(con);
        cmd.setDb("testdb");
        cmd.setCmdData(Doc.of("ping", 1));

        int id = cmd.executeAsync();
        cmd.getConnection().readSingleAnswer(id);

        cmd.releaseConnection();
        assertFree();
    }

    @Test
    public void storeFailingAfterTheSwapHoldsTheNewConnection() throws Exception {
        // not primary, then an error on the connection borrowed for the retry
        server.answer(error(10107), error(2));
        StoreMongoCommand cmd = new StoreMongoCommand(driver.getConnection()).setDb("testdb").setColl("coll")
        .setDocuments(List.of(Doc.of("_id", 1)));
        MongoConnection first = cmd.getConnection();

        assertThatThrownBy(cmd::execute).isInstanceOf(MorphiumDriverException.class);

        assertThat(cmd.getConnection()).isNotSameAs(first);
        cmd.releaseConnection();
        assertFree();
    }
}
