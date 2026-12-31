package de.caluga.morphium.driver.wire;

import static de.caluga.morphium.driver.wire.ScriptedStubServer.DELAY;
import static de.caluga.morphium.driver.wire.ScriptedStubServer.DROP;
import static de.caluga.morphium.driver.wire.ScriptedStubServer.HOLD;
import static de.caluga.morphium.driver.wire.ScriptedStubServer.error;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.query.Query;

/**
 * GitHub #676: what {@code Query.tail()} sends and how it ends, against a scripted stub server, no MongoDB needed.
 */
@Tag("core")
@Timeout(60)
public class TailCursorWireTest {
    @Entity
    @NoCache
    public static class Stubbed {
        @Id
        public String id;
        public int number;
    }

    private ScriptedStubServer server;
    private Morphium morphium;
    private final List<Integer> seen = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();

    @BeforeEach
    public void setUp() throws Exception {
        server = new ScriptedStubServer();
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().addHostToSeed(server.address());
        cfg.connectionSettings().setDatabase("testdb").setMaxWaitTime(1000).setRetriesOnNetworkError(1).setSleepBetweenNetworkErrorRetries(10);
        cfg.driverSettings().setDriverName(SingleMongoConnectDriver.driverName);
        // the stub answers the commands of the tail only
        cfg.collectionCheckSettings().setIndexCheck(IndexCheck.NO_CHECK).setCappedCheck(CappedCheck.NO_CHECK);
        morphium = new Morphium(cfg);
        server.received.clear();
    }

    @AfterEach
    public void tearDown() throws Exception {
        morphium.close();
        server.close();
    }

    private static Map<String, Object> batch(long id, String name, int... numbers) {
        List<Map<String, Object>> docs = new ArrayList<>();

        for (int n : numbers) {
            docs.add(Doc.of("_id", "t" + n, "number", n));
        }

        return Doc.of("ok", (Object) 1.0, "cursor", Doc.of("id", (Object) id, "ns", "testdb.stubbed", name, docs));
    }

    private Thread tail(int maxWait, Consumer<Stubbed> action) {
        Query<Stubbed> q = morphium.createQueryFor(Stubbed.class);
        Thread t = new Thread(() -> {
            try {
                q.tail(10, maxWait, new AsyncOperationCallback<Stubbed>() {
                    @Override
                    public void onOperationSucceeded(AsyncOperationType type, Query<Stubbed> query, long duration, List<Stubbed> result, Stubbed entity, Object... param) {
                        seen.add(entity.number);
                        action.accept(entity);
                    }

                    @Override
                    public void onOperationError(AsyncOperationType type, Query<Stubbed> query, long duration, String error, Throwable ex, Stubbed entity, Object... param) {
                    }
                });
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        t.setDaemon(true);
        t.start();
        return t;
    }

    private Throwable ending(int maxWait) throws Exception {
        Thread t = tail(maxWait, e -> { });
        t.join(20000);
        assertThat(t.isAlive()).as("tail still running").isFalse();
        return failure.get();
    }

    private List<Map<String, Object>> sent(String command) {
        return server.received.stream().filter(d -> d.containsKey(command)).toList();
    }

    @Test
    public void findIsTailableAwaitDataWithoutMaxTimeAndGetMoreCarriesTheWait() throws Exception {
        server.answer(batch(5, "firstBatch", 1), batch(5, "nextBatch"), batch(0, "nextBatch", 2));

        assertThat(ending(500)).isNull();

        assertThat(seen).containsExactly(1, 2);
        Map<String, Object> find = sent("find").get(0);
        assertThat(find).containsEntry("tailable", true).containsEntry("awaitData", true).doesNotContainKey("maxTimeMS");
        assertThat(sent("getMore")).hasSize(2).allSatisfy(d -> {
            assertThat(d).containsEntry("maxTimeMS", 500).doesNotContainKey("maxTimeMs");
        });
    }

    @Test
    public void waitOfAGetMoreIsCappedAtTenSeconds() throws Exception {
        server.answer(batch(5, "firstBatch", 1), batch(0, "nextBatch"));
        assertThat(ending(60000)).isNull();
        server.answer(batch(5, "firstBatch", 1), batch(0, "nextBatch"));
        assertThat(ending(0)).isNull();

        assertThat(sent("getMore")).hasSize(2).allSatisfy(d -> assertThat(d).containsEntry("maxTimeMS", 10000));
    }

    @Test
    public void errorOfTheGetMoreIsRaised() throws Exception {
        Map<String, Object> notFound = Doc.of("ok", 0.0, "code", 43, "codeName", "CursorNotFound", "errmsg", "scripted error 43");
        server.answer(batch(5, "firstBatch", 1), notFound);

        Throwable t = ending(500);

        assertThat(t).isInstanceOf(MorphiumDriverException.class).hasMessage("Error: 43 - scripted error 43");
        assertThat(((MorphiumDriverException) t).getMongoCode()).isEqualTo(43);
        assertThat(((MorphiumDriverException) t).getMongoReason()).isEqualTo("CursorNotFound");
        // the cleanup runs afterwards and does not replace the exception
        assertThat(sent("killCursors")).hasSize(1);
    }

    @Test
    public void errorOfTheFindIsRaised() throws Exception {
        server.answer(error(2));

        Throwable t = ending(500);

        assertThat(t).isInstanceOf(MorphiumDriverException.class).hasMessage("Error: 2 - scripted error 2");
        assertThat(((MorphiumDriverException) t).getMongoCode()).isEqualTo(2);
    }

    @Test
    public void answerWithoutACursorIsRaised() throws Exception {
        server.answer(Doc.of("ok", (Object) 1.0));

        assertThat(ending(500)).isInstanceOf(MorphiumDriverException.class).hasMessageContaining("cursor");
    }

    @Test
    public void peerThatClosesWhileTheTailWaitsIsRaised() throws Exception {
        server.answer(batch(5, "firstBatch", 1), DROP);

        assertThat(ending(500)).isInstanceOf(MorphiumDriverNoReplyException.class);
        assertThat(seen).containsExactly(1);
    }

    @Test
    public void getMoreThatIsNeverAnsweredIsRaisedAfterWaitPlusMaxWaitTime() throws Exception {
        server.answer(batch(5, "firstBatch", 1), HOLD);
        long start = System.currentTimeMillis();

        assertThat(ending(300)).isInstanceOf(MorphiumDriverNoReplyException.class);
        assertThat(System.currentTimeMillis() - start).isBetween(1200L, 8000L);
    }

    @Test
    public void getMoreMayTakeLongerThanMaxWait() throws Exception {
        Map<String, Object> late = batch(0, "nextBatch", 2);
        late.put(DELAY, 700);
        server.answer(batch(5, "firstBatch", 1), late);

        assertThat(ending(300)).isNull();
        assertThat(seen).containsExactly(1, 2);
    }

    @Test
    public void slowFindMayTakeAsLongAsMaxWait() throws Exception {
        Map<String, Object> late = batch(0, "firstBatch", 1);
        late.put(DELAY, 1500);
        server.answer(late);

        assertThat(ending(5000)).isNull();
        assertThat(seen).containsExactly(1);
    }

    @Test
    public void closeOfMorphiumEndsTheTailNormally() throws Exception {
        server.answer(batch(5, "firstBatch", 1), HOLD);
        Thread t = tail(60000, e -> { });
        waitForGetMore();

        morphium.close();

        t.join(30000);
        assertThat(t.isAlive()).as("tail still running").isFalse();
        assertThat(failure.get()).isNull();
    }

    @Test
    public void closeOfMorphiumInTheCallbackEndsTheTailNormally() throws Exception {
        server.answer(batch(5, "firstBatch", 1, 2, 3));
        Thread t = tail(500, e -> morphium.close());
        t.join(30000);

        assertThat(t.isAlive()).as("tail still running").isFalse();
        assertThat(failure.get()).isNull();
        assertThat(seen).containsExactly(1);
    }

    /** the connection is closed under the tail, not by closing Morphium: the next getMore gets no answer */
    @Test
    public void connectionClosedBetweenTwoBatchesIsRaised() throws Exception {
        server.answer(batch(5, "firstBatch", 1));
        Thread t = tail(500, e -> {
            try {
                morphium.getDriver().close();
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
        });
        t.join(20000);

        assertThat(t.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(MorphiumDriverNoReplyException.class);
    }

    private void waitForGetMore() throws Exception {
        long end = System.currentTimeMillis() + 10000;

        while (sent("getMore").isEmpty()) {
            assertThat(System.currentTimeMillis()).as("no getMore sent").isLessThan(end);
            Thread.sleep(20);
        }
    }
}
