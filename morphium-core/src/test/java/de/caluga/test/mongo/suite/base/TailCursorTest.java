package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.GetMoreMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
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

    /** an instance of its own whose pool has one connection: a reply left on it would be read by the next command */
    private static Morphium singleConnection(Morphium m) {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(m.getConfig().asProperties());
        cfg.encryptionSettings().setCredentialsDecryptionKey(m.getConfig().encryptionSettings().getCredentialsDecryptionKey());
        cfg.encryptionSettings().setCredentialsEncryptionKey(m.getConfig().encryptionSettings().getCredentialsEncryptionKey());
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
}
