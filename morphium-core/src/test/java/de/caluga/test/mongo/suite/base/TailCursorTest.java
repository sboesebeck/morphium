package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.GetMoreMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** #591: {@code Query.tail()} ends its cursor cleanly, and the InMemoryDriver answers a tailable getMore as mongod does */
@Tag("core")
public class TailCursorTest extends MultiDriverTestBase {

    @Entity
    @NoCache
    // thousands of single inserts: with the default (majority, journal) each one waits for the disk
    @WriteSafety(level = SafetyLevel.BASIC)
    public static class Tailed {
        @Id
        public String id;
        public int number;

        public Tailed() {
        }

        Tailed(int number) {
            this.id = "t" + number;
            this.number = number;
        }
    }

    private static final class Callback implements AsyncOperationCallback<Tailed> {
        final List<Integer> seen = new CopyOnWriteArrayList<>();
        private final Consumer<Tailed> action;

        Callback(Consumer<Tailed> action) {
            this.action = action;
        }

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<Tailed> q, long duration, List<Tailed> result, Tailed entity, Object... param) {
            seen.add(entity.number);
            action.accept(entity);
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<Tailed> q, long duration, String error, Throwable t, Tailed entity, Object... param) {
        }
    }

    /** a capped collection with the documents 1..count */
    private static String capped(Morphium m, int count) throws Exception {
        // a name of its own: an idle cursor of an earlier run must not count
        String coll = "tailed_" + System.nanoTime();
        CreateCommand cmd = new CreateCommand(m.getDriver().getPrimaryConnection(null));

        try {
            cmd.setDb(m.getDatabase()).setColl(coll);
            cmd.setCapped(true).setSize(100000).setMax(1000);
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }

        for (int i = 1; i <= count; i++) {
            m.insert(new Tailed(i), coll, null);
        }

        return coll;
    }

    private static Query<Tailed> query(Morphium m, String coll) {
        Query<Tailed> q = m.createQueryFor(Tailed.class);
        q.setCollectionName(coll);
        return q;
    }

    private static MorphiumConfig copy(Morphium m) {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(m.getConfig().asProperties());
        cfg.encryptionSettings().setCredentialsDecryptionKey(m.getConfig().encryptionSettings().getCredentialsDecryptionKey());
        cfg.encryptionSettings().setCredentialsEncryptionKey(m.getConfig().encryptionSettings().getCredentialsEncryptionKey());
        return cfg;
    }

    /** an instance of its own whose pool has one connection: a reply left on it would be read by the next command */
    private static Morphium singleConnection(Morphium m) {
        MorphiumConfig cfg = copy(m);
        cfg.connectionSettings().setMaxConnections(1).setMinConnections(1);
        return new Morphium(cfg);
    }

    private static List<Object> openCursors(Morphium m, String coll) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            GenericCommand cmd = new GenericCommand(con);
            cmd.setCmdData(Doc.of("aggregate", 1, "pipeline", List.of(Doc.of("$currentOp", Doc.of("idleCursors", true, "allUsers", false)),
                                  Doc.of("$match", Doc.of("type", "idleCursor", "ns", m.getDatabase() + "." + coll))), "cursor", Doc.of()));
            cmd.setDb("admin");
            return new ArrayList<>(con.readAnswerFor(con.sendCommand(cmd)));
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private void onMongo(Morphium m, int count, int vetoAt, RuntimeException thrown, List<Integer> expected) throws Exception {
        assumeFalse(m.getDriver() instanceof InMemoryDriver, "cursors of a server");

        try (m; Morphium single = singleConnection(m)) {
            String coll = capped(m, count);
            Callback cb = new Callback(e -> {
                if (e.number == vetoAt) {
                    if (thrown != null) {
                        throw thrown;
                    }

                    throw new MorphiumAccessVetoException("enough");
                }
            });
            Query<Tailed> q = query(single, coll);

            if (thrown == null) {
                q.tail(2, 5000, cb);
            } else {
                assertSame(thrown, assertThrows(RuntimeException.class, () -> q.tail(2, 5000, cb)));
            }

            assertEquals(expected, cb.seen);
            assertEquals(List.of(), openCursors(m, coll), "open cursors");
            assertEquals(count, query(single, coll).asList().size());
            assertEquals(count, query(single, coll).countAll());
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void vetoOnTheFirstDocument(Morphium m) throws Exception {
        onMongo(m, 5, 1, null, List.of(1));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void vetoInTheSecondBatch(Morphium m) throws Exception {
        onMongo(m, 5, 3, null, List.of(1, 2, 3));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void exceptionOfTheCallback(Morphium m) throws Exception {
        onMongo(m, 5, 1, new IllegalStateException("boom"), List.of(1));
    }

    /** guard: an empty capped collection answers a tailable find with the cursor id 0 */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cursorIdZeroEndsTheTail(Morphium m) throws Exception {
        assumeFalse(!(m.getDriver() instanceof InMemoryDriver) && m.getDriver().isPoppyDB(), "PoppyDB keeps the cursor open, the tail goes on");
        onMongo(m, 0, 1, null, List.of());
    }

    /** also in a run against a server */
    static Stream<Arguments> inMemory() {
        return getMorphiumAllInstances(false, true, false, true);
    }

    private static FindCommand tailableFind(Morphium m, MongoConnection con, String coll) {
        return new FindCommand(con).setTailable(true).setFilter(Doc.of()).setDb(m.getDatabase()).setColl(coll);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cursorOf(MongoConnection con, int timeout) throws Exception {
        return (Map<String, Object>) con.readNextMessage(timeout).getFirstDoc().get("cursor");
    }

    private static long id(Map<String, Object> cursor) {
        return ((Number) cursor.get("id")).longValue();
    }

    @ParameterizedTest
    @MethodSource("inMemory")
    public void inMemoryGetMoreTimeoutKeepsTheCursorAndKillEndsTheWatch(Morphium m) throws Exception {
        assumeTrue(m.getDriver() instanceof InMemoryDriver);

        try (m) {
            String coll = capped(m, 1);
            MongoConnection con = m.getDriver().getReadConnection(null);

            try {
                tailableFind(m, con, coll).executeAsync();
                long cursorId = id(cursorOf(con, 1000));
                assertTrue(cursorId != 0);

                for (int i = 0; i < 2; i++) {
                    new GetMoreMongoCommand(con).setCursorId(cursorId).setDb(m.getDatabase()).setColl(coll).executeAsync();
                    Map<String, Object> cursor = cursorOf(con, 200);
                    assertEquals(cursorId, id(cursor), "the same cursor after a timeout");
                    assertEquals(List.of(), cursor.get("nextBatch"));
                }

                // one watch per cursor: a document is delivered once
                new GetMoreMongoCommand(con).setCursorId(cursorId).setDb(m.getDatabase()).setColl(coll).executeAsync();
                m.insert(new Tailed(2), coll, null);
                assertEquals(1, ((List<?>) cursorOf(con, 5000).get("nextBatch")).size());
                assertEquals(List.of(), cursorOf(con, 300).get("nextBatch"), "delivered twice");

                new GetMoreMongoCommand(con).setCursorId(cursorId).setDb(m.getDatabase()).setColl(coll).executeAsync();
                new KillCursorsCommand(con).setCursorIds(cursorId).setDb(m.getDatabase()).setColl(coll).execute();
                m.insert(new Tailed(3), coll, null);
                Thread.sleep(300);
                tailableFind(m, con, coll).executeAsync();
                assertEquals(3, ((List<?>) cursorOf(con, 1000).get("firstBatch")).size(), "the answer of the find, not a late one of the watch");
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("inMemory")
    public void inMemoryTailGoesOnAfterATimeout(Morphium m) throws Exception {
        assumeTrue(m.getDriver() instanceof InMemoryDriver);

        try (m) {
            String coll = capped(m, 1);
            Callback cb = new Callback(e -> {
                if (e.number == 2) {
                    throw new MorphiumAccessVetoException("enough");
                }
            });
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread tail = new Thread(() -> {
                try {
                    query(m, coll).tail(10, 200, cb);
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            tail.setDaemon(true);
            tail.start();
            TestUtils.waitForConditionToBecomeTrue(5000, "nothing read", () -> !cb.seen.isEmpty());
            // some getMore time out
            Thread.sleep(1000);
            assertTrue(tail.isAlive(), "tail ended");
            m.insert(new Tailed(2), coll, null);
            tail.join(5000);
            assertTrue(!tail.isAlive(), "tail did not end: " + cb.seen);
            assertNull(failure.get());
            assertEquals(new ArrayList<>(List.of(1, 2)), new ArrayList<>(cb.seen));
        }
    }

    // ---- #675: a tailable cursor delivers every inserted document ----

    /** an empty capped collection that holds what the tests below insert, then the documents 1..count */
    private static String bigCapped(Morphium m, int count) throws Exception {
        String coll = "tailed_" + System.nanoTime();
        CreateCommand cmd = new CreateCommand(m.getDriver().getPrimaryConnection(null));

        try {
            cmd.setDb(m.getDatabase()).setColl(coll);
            cmd.setCapped(true).setSize(1 << 22).setMax(10000);
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }

        for (int i = 1; i <= count; i++) {
            m.insert(new Tailed(i), coll, null);
        }

        return coll;
    }

    private static List<Integer> range(int from, int to) {
        return new ArrayList<>(IntStream.rangeClosed(from, to).boxed().toList());
    }

    /** a running {@code tail()} that ends itself when it sees the document {@code last} */
    private static final class Tail {
        final Callback cb;
        final Thread thread;
        final AtomicReference<Throwable> failure = new AtomicReference<>();

        Tail(Query<Tailed> q, int last, Consumer<Tailed> action, CountDownLatch starting) {
            cb = new Callback(e -> {
                action.accept(e);

                if (e.number == last) {
                    throw new MorphiumAccessVetoException("enough");
                }
            });
            thread = new Thread(() -> {
                try {
                    if (starting != null) {
                        starting.countDown();
                    }

                    // long: a server counts maxTimeMS of a tailable cursor without awaitData over all its getMores
                    q.tail(100, 30000, cb);
                } catch (Throwable t) {
                    failure.set(t);
                }
            });
            thread.setDaemon(true);
            thread.start();
        }

        Tail(Query<Tailed> q, int last) {
            this(q, last, e -> { }, null);
        }

        void assertDelivered(List<Integer> expected) throws Exception {
            thread.join(20000);
            assertNull(failure.get());
            assertEquals(expected.size(), cb.seen.size(), "number of delivered documents, first: " + cb.seen.stream().limit(20).toList());
            assertEquals(expected, new ArrayList<>(cb.seen));
            assertTrue(!thread.isAlive(), "tail did not end");
        }

        void awaitFirst() throws Exception {
            TestUtils.waitForConditionToBecomeTrue(5000, "nothing read", () -> !cb.seen.isEmpty());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void burstOfInsertsIsDeliveredCompletely(Morphium m) throws Exception {
        try (m) {
            String coll = bigCapped(m, 1);
            Tail tail = new Tail(query(m, coll), 1001);
            tail.awaitFirst();

            for (int i = 2; i <= 1001; i++) {
                m.insert(new Tailed(i), coll, null);
            }

            tail.assertDelivered(range(1, 1001));
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    @ParameterizedTest
    @MethodSource("inMemory")
    public void documentInsertedAfterATimedOutGetMoreIsInTheNextOne(Morphium m) throws Exception {
        assumeTrue(m.getDriver() instanceof InMemoryDriver);

        try (m) {
            String coll = capped(m, 0);
            MongoConnection con = m.getDriver().getPrimaryConnection(null);

            try {
                tailableFind(m, con, coll).setMaxTimeMS(100).executeAsync();
                long cursorId = id(cursorOf(con, 1000));
                new GetMoreMongoCommand(con).setCursorId(cursorId).setDb(m.getDatabase()).setColl(coll).executeAsync();
                assertEquals(List.of(), cursorOf(con, 600).get("nextBatch"));
                m.insert(new Tailed(1), coll, null);
                new GetMoreMongoCommand(con).setCursorId(cursorId).setDb(m.getDatabase()).setColl(coll).executeAsync();
                Map<String, Object> cursor = cursorOf(con, 2000);
                assertEquals(1, ((List<?>) cursor.get("nextBatch")).size());
                assertEquals(cursorId, id(cursor));
                new KillCursorsCommand(con).setCursorIds(cursorId).setDb(m.getDatabase()).setColl(coll).execute();
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void documentsInsertedWhileTheCallbackWorksArrive(Morphium m) throws Exception {
        try (m) {
            String coll = bigCapped(m, 1);
            Tail tail = new Tail(query(m, coll), 101, e -> {
                if (e.number == 1 || e.number == 2) {
                    int from = e.number == 1 ? 2 : 52;

                    for (int i = from; i < from + 50; i++) {
                        m.insert(new Tailed(i), coll, null);
                    }
                }
            }, null);
            tail.assertDelivered(range(1, 101));
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    private void writerWhileTailStarts(Morphium m, int existing) throws Exception {
        String coll = bigCapped(m, existing);
        CountDownLatch starting = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                starting.await();

                for (int i = existing + 1; i <= existing + 2000; i++) {
                    m.insert(new Tailed(i), coll, null);
                }
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        writer.start();
        Tail tail = new Tail(query(m, coll), existing + 2000, e -> { }, starting);
        writer.join(60000);
        assertNull(failure.get());
        tail.assertDelivered(range(1, existing + 2000));
        m.dropCollection(Tailed.class, coll, null);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void writerWhileTailStartsWithExistingDocuments(Morphium m) throws Exception {
        try (m) {
            writerWhileTailStarts(m, 100);
        }
    }

    /** only here: a server closes a tailable cursor on an empty collection */
    @ParameterizedTest
    @MethodSource("inMemory")
    public void writerWhileTailStartsOnAnEmptyCollection(Morphium m) throws Exception {
        assumeTrue(m.getDriver() instanceof InMemoryDriver);

        try (m) {
            writerWhileTailStarts(m, 0);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void updateOfAnExistingDocumentIsNotDelivered(Morphium m) throws Exception {
        try (m) {
            String coll = bigCapped(m, 1);
            Tail tail = new Tail(query(m, coll), 2);
            tail.awaitFirst();
            // lets the getMore of the tail get out; the assertion does not depend on it
            Thread.sleep(300);
            Query<Tailed> first = query(m, coll);
            first.f("_id").eq("t1");
            first.set("number", 7);
            m.insert(new Tailed(2), coll, null);
            tail.assertDelivered(range(1, 2));
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void concurrentTailsGetTheirOwnDocumentsOnly(Morphium m) throws Exception {
        try (m) {
            String a = bigCapped(m, 1);
            String b = bigCapped(m, 0);
            m.insert(new Tailed(1000), b, null);
            List<Tail> tails = List.of(new Tail(query(m, a), 201), new Tail(query(m, a), 201), new Tail(query(m, b), 1200));

            for (Tail t : tails) {
                t.awaitFirst();
            }

            for (int i = 1; i <= 200; i++) {
                m.insert(new Tailed(i + 1), a, null);
                m.insert(new Tailed(i + 1000), b, null);
            }

            tails.get(0).assertDelivered(range(1, 201));
            tails.get(1).assertDelivered(range(1, 201));
            tails.get(2).assertDelivered(range(1000, 1200));
            m.dropCollection(Tailed.class, a, null);
            m.dropCollection(Tailed.class, b, null);
        }
    }

    /** later documents are matched like the first ones: with $or and with the collation of the query */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void onlyMatchingDocumentsAreDelivered(Morphium m) throws Exception {
        try (m) {
            String coll = bigCapped(m, 2);
            Query<Tailed> q = query(m, coll);
            q.or(query(m, coll).f("number").lt(2), query(m, coll).f("id").in(List.of("T5", "T8")));
            q.setCollation(new Collation().locale("en").strength(Collation.Strength.SECONDARY));
            Tail tail = new Tail(q, 8);
            tail.awaitFirst();

            for (int i = 3; i <= 8; i++) {
                m.insert(new Tailed(i), coll, null);
            }

            tail.assertDelivered(List.of(1, 5, 8));
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    // ---- #676: tail() waits on the server and does not end silently ----

    private static boolean realMongo(Morphium m) {
        return !(m.getDriver() instanceof InMemoryDriver) && !m.getDriver().isPoppyDB();
    }

    private static Thread tailing(Query<Tailed> q, int maxWait, Callback cb, AtomicReference<Throwable> failure) {
        Thread tail = new Thread(() -> {
            try {
                q.tail(10, maxWait, cb);
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        tail.setDaemon(true);
        tail.start();
        return tail;
    }

    private static Callback vetoAt(int number) {
        return new Callback(e -> {
            if (e.number == number) {
                throw new MorphiumAccessVetoException("enough");
            }
        });
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void maxWaitDoesNotEndTheTailOfAQuietCollection(Morphium m) throws Exception {
        try (m) {
            String coll = capped(m, 1);
            Callback cb = vetoAt(2);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread tail = tailing(query(m, coll), 200, cb, failure);
            tail.join(5000);
            assertTrue(tail.isAlive(), "tail ended: " + failure.get());
            m.insert(new Tailed(2), coll, null);
            tail.join(5000);
            assertTrue(!tail.isAlive(), "tail did not end: " + cb.seen);
            assertNull(failure.get());
            assertEquals(List.of(1, 2), new ArrayList<>(cb.seen));
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    private static long sent(Morphium m) {
        return m.getDriver().getDriverStats().get(DriverStatsKey.MSG_SENT).longValue();
    }

    /** the pool does not count what a borrowed connection sends: a server is asked through the single connection driver */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void quietTailDoesNotPoll(Morphium m) throws Exception {
        boolean inMemory = m.getDriver() instanceof InMemoryDriver;
        MorphiumConfig cfg = copy(m);
        cfg.driverSettings().setDriverName(inMemory ? InMemoryDriver.driverName : SingleMongoConnectDriver.driverName);

        try (m; Morphium counted = inMemory ? null : new Morphium(cfg)) {
            Morphium tailer = counted == null ? m : counted;
            String coll = capped(m, 1);
            Callback cb = vetoAt(2);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread tail = tailing(query(tailer, coll), 1000, cb, failure);
            TestUtils.waitForConditionToBecomeTrue(5000, "nothing read", () -> !cb.seen.isEmpty());
            long before = sent(tailer);
            tail.join(3000);
            long count = sent(tailer) - before;
            assertTrue(tail.isAlive(), "tail ended: " + failure.get());
            // about three getMore and a few heartbeats; a busy poll sends thousands
            assertTrue(count < 50, "messages sent in 3s: " + count);
            m.insert(new Tailed(2), coll, null);
            tail.join(5000);
            assertNull(failure.get());
            assertEquals(List.of(1, 2), new ArrayList<>(cb.seen));
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void tailOnACollectionThatIsNotCappedIsRaised(Morphium m) throws Exception {
        assumeTrue(realMongo(m), "PoppyDB and the InMemoryDriver accept it");

        try (m) {
            String coll = "tailed_" + System.nanoTime();
            m.insert(new Tailed(1), coll, null);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread tail = tailing(query(m, coll), 1000, vetoAt(2), failure);
            tail.join(10000);
            assertTrue(!tail.isAlive(), "tail still running");
            assertTrue(failure.get() instanceof MorphiumDriverException, "ended with " + failure.get());
            assertTrue(((MorphiumDriverException) failure.get()).getMongoCode() != null, "no code");
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void closeOfMorphiumEndsAWaitingTail(Morphium m) throws Exception {
        try (m) {
            String coll = capped(m, 1);
            Morphium own = new Morphium(copy(m));
            Callback cb = vetoAt(2);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread tail = tailing(query(own, coll), 60000, cb, failure);
            TestUtils.waitForConditionToBecomeTrue(5000, "nothing read", () -> !cb.seen.isEmpty());
            Thread.sleep(300);
            own.close();
            tail.join(30000);
            assertTrue(!tail.isAlive(), "tail still running");
            assertNull(failure.get());
            m.dropCollection(Tailed.class, coll, null);
        }
    }

    /** the driver stays open for the other instance: the tail notices the close with its next answer */
    @ParameterizedTest
    @MethodSource("inMemory")
    public void closeOfOneOfTwoInstancesOnASharedDriverEndsItsTail(Morphium m) throws Exception {
        assumeTrue(m.getDriver() instanceof InMemoryDriver);
        MorphiumConfig cfg = copy(m);
        cfg.driverSettings().setInMemorySharedDatabases(true);
        cfg.connectionSettings().setDatabase(m.getDatabase() + "_shared");

        try (m; Morphium other = new Morphium(cfg); Morphium closed = new Morphium(cfg)) {
            assertSame(other.getDriver(), closed.getDriver());
            String coll = capped(other, 1);
            Callback cb = vetoAt(2);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread tail = tailing(query(closed, coll), 200, cb, failure);
            TestUtils.waitForConditionToBecomeTrue(5000, "nothing read", () -> !cb.seen.isEmpty());
            closed.close();
            tail.join(5000);
            assertTrue(!tail.isAlive(), "tail still running");
            assertNull(failure.get());
        }
    }

    @ParameterizedTest
    @MethodSource("inMemory")
    public void inMemoryGetMoreWaitsItsOwnMaxTime(Morphium m) throws Exception {
        assumeTrue(m.getDriver() instanceof InMemoryDriver);

        try (m) {
            String coll = capped(m, 1);
            MongoConnection con = m.getDriver().getReadConnection(null);

            try {
                tailableFind(m, con, coll).executeAsync();
                long cursorId = id(cursorOf(con, 1000));
                new GetMoreMongoCommand(con).setCursorId(cursorId).setMaxTimeMs(100).setDb(m.getDatabase()).setColl(coll).executeAsync();
                long start = System.currentTimeMillis();
                // bounded by the read timeout
                assertEquals(List.of(), cursorOf(con, 5000).get("nextBatch"));
                assertTrue(System.currentTimeMillis() - start < 2000, "waited for the read timeout");
                new KillCursorsCommand(con).setCursorIds(cursorId).setDb(m.getDatabase()).setColl(coll).execute();
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }
}
