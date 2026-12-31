package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GetMoreMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;

/** #675: what a tailable cursor of the InMemoryDriver keeps, and when it lets go of it */
@Tag("core")
@Tag("inmemory")
public class TailCursorLifecycleTest {

    private static final String DB = "taildb";
    private static final String COLL = "tailed";

    @Entity(collectionName = COLL)
    public static class Entry {
        @Id
        public String id;
    }

    private InMemoryDriver drv;

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        insert("first");
    }

    @AfterEach
    public void tearDown() {
        drv.forceShutdown();
    }

    private void insert(String id) throws Exception {
        drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", id))), null);
    }

    private static FindCommand tailableFind(MongoConnection con) {
        return new FindCommand(con).setTailable(true).setFilter(Doc.of()).setDb(DB).setColl(COLL);
    }

    private static void getMore(MongoConnection con, long cursorId) throws Exception {
        new GetMoreMongoCommand(con).setCursorId(cursorId).setDb(DB).setColl(COLL).executeAsync();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cursorOf(MongoConnection con, int timeout) throws Exception {
        return (Map<String, Object>) con.readNextMessage(timeout).getFirstDoc().get("cursor");
    }

    private static long id(Map<String, Object> cursor) {
        return ((Number) cursor.get("id")).longValue();
    }

    private long open(MongoConnection con) throws Exception {
        tailableFind(con).executeAsync();
        Map<String, Object> cursor = cursorOf(con, 1000);
        assertEquals(1, ((List<?>) cursor.get("firstBatch")).size());
        assertEquals(1, drv.subscriptionCount(DB, COLL));
        return id(cursor);
    }

    private void assertNothingLeft() {
        assertEquals(0, drv.subscriptionCount(DB, COLL), "subscriptions");
        assertEquals(0, drv.tailCursorCount(), "cursors");
    }

    /** #680: as mongod; nothing is opened */
    @Test
    public void singleBatchIsRefusedForATailableFind() {
        MongoConnection con = drv.getPrimaryConnection(null);
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
            () -> tailableFind(con).setSingleBatch(true).executeAsync());
        assertEquals(2, ((Number) ex.getMongoCode()).intValue());
        assertTrue(ex.getMessage().contains("cannot use tailable option with the 'singleBatch' option"), ex.getMessage());
        assertNothingLeft();
    }

    /** a reader that waits for the next batch gets an empty one with the id 0 when the cursor ends */
    private void endsAWaitingReader(Consumer<EndContext> end) throws Exception {
        MongoConnection con = drv.getPrimaryConnection(null);
        long cursorId = open(con);
        getMore(con, cursorId);
        AtomicReference<Thread> reader = new AtomicReference<>();
        CompletableFuture<Map<String, Object>> answer = CompletableFuture.supplyAsync(() -> {
            reader.set(Thread.currentThread());

            try {
                return cursorOf(con, 60_000);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        long deadline = System.currentTimeMillis() + 5000;

        while ((reader.get() == null || reader.get().getState() != Thread.State.TIMED_WAITING) && System.currentTimeMillis() < deadline) {
            Thread.onSpinWait();
        }

        end.accept(new EndContext(con, cursorId));
        Map<String, Object> cursor = answer.get(10, TimeUnit.SECONDS);
        assertEquals(List.of(), cursor.get("nextBatch"));
        assertEquals(0, id(cursor));
        assertNothingLeft();
    }

    private record EndContext(MongoConnection con, long cursorId) {
    }

    @Test
    public void killCursorsEndsTheSubscription() throws Exception {
        endsAWaitingReader(c -> {
            try {
                new KillCursorsCommand(drv.getPrimaryConnection(null)).setCursorIds(c.cursorId()).setDb(DB).setColl(COLL).execute();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    @Test
    public void shutdownWithDataClearedEndsTheSubscription() throws Exception {
        endsAWaitingReader(c -> drv.shutdown(true));
    }

    @Test
    public void shutdownWithDataKeptEndsTheSubscription() throws Exception {
        endsAWaitingReader(c -> drv.shutdown(false));
    }

    @Test
    public void resetDataEndsTheSubscription() throws Exception {
        endsAWaitingReader(c -> drv.resetData());
    }

    @Test
    public void releasedConnectionEndsItsCursor() throws Exception {
        endsAWaitingReader(c -> drv.releaseConnection(c.con()));
    }

    @Test
    public void closedConnectionEndsItsCursor() throws Exception {
        MongoConnection con = drv.getPrimaryConnection(null);
        open(con);
        con.close();
        assertNothingLeft();
    }

    @Test
    public void theDriverItselfCanBeTheConnectionOfATail() throws Exception {
        long cursorId = open(drv);
        getMore(drv, cursorId);
        insert("second");
        Map<String, Object> cursor = cursorOf(drv, 5000);
        assertEquals(1, ((List<?>) cursor.get("nextBatch")).size());
        assertEquals(cursorId, id(cursor));
        drv.killCursors(DB, COLL, cursorId);
        assertNothingLeft();
    }

    @Test
    public void batchSizeLimitsABatchAndKeepsTheRest() throws Exception {
        MongoConnection con = drv.getPrimaryConnection(null);
        long cursorId = open(con);

        for (int i = 0; i < 5; i++) {
            insert("d" + i);
        }

        List<Object> ids = new ArrayList<>();

        while (ids.size() < 5) {
            new GetMoreMongoCommand(con).setCursorId(cursorId).setBatchSize(2).setDb(DB).setColl(COLL).executeAsync();
            List<?> batch = (List<?>) cursorOf(con, 5000).get("nextBatch");
            assertTrue(batch.size() >= 1 && batch.size() <= 2, "batch of " + batch.size());
            batch.forEach(d -> ids.add(((Map<?, ?>) d).get("_id")));
        }

        assertEquals(List.of("d0", "d1", "d2", "d3", "d4"), ids);
        drv.releaseConnection(con);
        assertNothingLeft();
    }

    @Test
    public void aWaitingReaderIsToldAboutTheLimit() throws Exception {
        drv.setTailCursorLimit(0);
        MongoConnection con = drv.getPrimaryConnection(null);
        long cursorId = open(con);
        getMore(con, cursorId);
        insert("second");
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> con.readNextMessage(10_000));
        assertEquals(136, ex.getMongoCode());
        assertNothingLeft();
        // the cursor is unknown now
        getMore(con, cursorId);
        assertEquals(0, id(cursorOf(con, 100)));
    }

    @Test
    public void tailEndsWithCappedPositionLostAtTheLimit() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.driverSettings().setDriverName("InMemDriver");
        cfg.connectionSettings().setDatabase(DB);
        cfg.clusterSettings().setHostSeed(new ArrayList<>());

        try (Morphium m = new Morphium(cfg)) {
            InMemoryDriver driver = (InMemoryDriver) m.getDriver();
            driver.setTailCursorLimit(5);
            Entry first = new Entry();
            first.id = "first";
            m.store(first);
            CountDownLatch inCallback = new CountDownLatch(1);
            CountDownLatch written = new CountDownLatch(1);
            AsyncOperationCallback<Entry> cb = new AsyncOperationCallback<>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<Entry> q, long duration, List<Entry> result, Entry entity, Object... param) {
                    inCallback.countDown();

                    try {
                        written.await();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<Entry> q, long duration, String error, Throwable t, Entry entity, Object... param) {
                }
            };
            CompletableFuture<Void> tail = CompletableFuture.runAsync(() -> m.createQueryFor(Entry.class).tail(10, 60_000, cb));
            assertTrue(inCallback.await(10, TimeUnit.SECONDS));

            for (int i = 0; i < 20; i++) {
                Entry e = new Entry();
                e.id = "e" + i;
                m.store(e);
            }

            // the writer is not held up, and the subscription ends although nobody reads
            long deadline = System.currentTimeMillis() + 10_000;

            while (driver.subscriptionCount(DB, COLL) != 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(5);
            }

            assertEquals(0, driver.subscriptionCount(DB, COLL));
            written.countDown();
            Exception ex = assertThrows(Exception.class, () -> tail.get(10, TimeUnit.SECONDS));
            assertInstanceOf(MorphiumDriverException.class, ex.getCause());
            assertEquals(136, ((MorphiumDriverException) ex.getCause()).getMongoCode());
            assertEquals(0, driver.tailCursorCount());
        }
    }

    @Test
    public void serverModeKeepsNothingForATailableFind() throws Exception {
        drv.setServerMode(true);
        int commandId = drv.sendCommand(tailableFind(drv));
        Map<String, Object> answer = drv.readSingleAnswer(commandId);
        Map<?, ?> cursor = (Map<?, ?>) answer.get("cursor");
        assertEquals(1, ((List<?>) cursor.get("firstBatch")).size());
        assertEquals(commandId, ((Number) cursor.get("id")).intValue());
        assertNothingLeft();
        assertNull(drv.readSingleAnswer(commandId), "the answer is stored once");
    }

    /** the last subscription of a collection goes while a new one comes: the new one must not end up in a list nobody reads any more */
    @Test
    public void aCursorOpenedWhileTheLastOneEndsIsSubscribed() throws Exception {
        MongoConnection[] cons = {drv.getPrimaryConnection(null), drv.getPrimaryConnection(null)};
        CyclicBarrier together = new CyclicBarrier(2);
        long old = drv.sendCommand(tailableFind(cons[0]));

        for (int i = 0; i < 50_000; i++) {
            long ending = old;
            CompletableFuture<Void> end = CompletableFuture.runAsync(() -> {
                try {
                    together.await(10, TimeUnit.SECONDS);
                    drv.killCursors(DB, COLL, ending);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            together.await(10, TimeUnit.SECONDS);
            old = drv.sendCommand(tailableFind(cons[1]));
            end.get(10, TimeUnit.SECONDS);
            assertEquals(1, drv.subscriptionCount(DB, COLL), "round " + i);
        }
    }
}
