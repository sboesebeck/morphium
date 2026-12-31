package de.caluga.test.morphium.driver;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.AggregatorImpl;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.SafetyLevel;
import de.caluga.morphium.annotations.WriteSafety;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.SingleBatchCursor;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.WriteConcernNotSatisfiedException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.SingleMongoConnectionCursor;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.query.Query;
import de.caluga.test.ConnectionMock;
import de.caluga.test.DriverMock;
import de.caluga.test.mongo.suite.data.UncachedObject;

/** What an aggregation of the Aggregator sends (#689, #687) and how a missed write concern reaches the caller. */
@Tag("core")
public class AggregationCommandTest {

    private static final String SAFE = "agg_wc_safe_target";

    @Entity(collectionName = SAFE)
    @WriteSafety(level = SafetyLevel.MAJORITY, timeout = 1234, waitForJournalCommit = false)
    public static class SafeTarget {
        @Id
        public String id;
    }

    @Entity(collectionName = "agg_wc_plain_target")
    public static class PlainTarget {
        @Id
        public String id;
    }

    private static class Server extends DriverMock {
        final List<Map<String, Object>> sent = new ArrayList<>();
        /** the reply with a writeConcernError, when the server answers with one */
        boolean missed;
        int answersRead;

        @Override
        public boolean isReplicaSet() {
            return true;
        }

        @Override
        public boolean hasJournal() {
            return true;
        }

        @Override
        public int getNumReachableHosts() {
            return 3;
        }

        @Override
        public int getReplicaSetSize() {
            return 3;
        }

        final ConnectionMock con = new ConnectionMock() {
            @Override
            public MorphiumDriver getDriver() {
                return Server.this;
            }

            @Override
            public boolean isConnected() {
                return true;
            }

            @Override
            public int sendCommand(MongoCommand cmd) {
                sent.add(cmd.asMap());
                return 1;
            }

            @Override
            public MorphiumCursor getAnswerFor(int queryId, int batchsize) throws MorphiumDriverException {
                answersRead++;

                if (!missed) {
                    return new SingleBatchCursor(new ArrayList<>());
                }

                OpMsg reply = new OpMsg();
                reply.setFirstDoc(Doc.of("ok", 1.0, "cursor", Doc.of("id", 0L, "ns", "aggregation_command.uncached_object", "firstBatch", new ArrayList<>()),
                                         "writeConcernError", Doc.of("code", 100, "errmsg", "Not enough data-bearing nodes")));
                return new SingleMongoConnectionCursor(this, batchsize, true, reply);
            }

            @Override
            public Map<String, Object> readSingleAnswer(int id) {
                return Doc.of("ok", 1.0);
            }
        };

        @Override
        public MongoConnection getPrimaryConnection(WriteConcern wc) {
            return con;
        }

        @Override
        public MongoConnection getReadConnection(ReadPreference rp) {
            return con;
        }

        @Override
        public void releaseConnection(MongoConnection c) {
        }

        @Override
        public boolean isTransactionInProgress() {
            return false;
        }
    }

    private Morphium morphium;
    private MorphiumDriver original;
    private Server server;

    @BeforeEach
    public void setup() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("aggregation_command");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        morphium = new Morphium(cfg);
        original = morphium.getDriver();
        server = new Server();
        morphium.setDriver(server);
    }

    @AfterEach
    public void tearDown() {
        morphium.setDriver(original);
        morphium.close();
    }

    private Aggregator<UncachedObject, Map> aggregator() {
        return new AggregatorImpl<>(morphium, UncachedObject.class, Map.class);
    }

    @Test
    public void explainIsOnlySentWhenItIsSet() {
        aggregator().limit(1).aggregateMap();
        assertFalse(server.sent.get(0).containsKey("explain"));

        Aggregator<UncachedObject, Map> agg = aggregator().limit(1);
        agg.setExplain(true);
        agg.aggregateMap();
        assertEquals(true, server.sent.get(1).get("explain"));
    }

    @Test
    public void theExplainedCommandHasNeitherExplainNorWriteConcern() throws Exception {
        AggregateMongoCommand cmd = aggregator().out("target").getAggregateCmd();
        cmd.setExplain(false).setWriteConern(Doc.of("w", 1));
        cmd.explain(null);
        Map<?, ?> explained = (Map<?, ?>) server.sent.get(0).get("explain");
        assertFalse(explained.containsKey("explain"), explained.keySet().toString());
        assertFalse(explained.containsKey("writeConcern"), explained.keySet().toString());
        // the command of the caller keeps what was set on it
        assertEquals(Doc.of("w", 1), cmd.getWriteConern());
    }

    private Map<String, Object> sentWriteConcern(Consumer<Aggregator<UncachedObject, Map>> stages) {
        server.sent.clear();
        Aggregator<UncachedObject, Map> agg = aggregator();
        stages.accept(agg);
        agg.aggregateMap();
        @SuppressWarnings("unchecked")
        Map<String, Object> wc = (Map<String, Object>) server.sent.get(0).get("writeConcern");
        return wc;
    }

    @Test
    public void outAndMergeCarryTheWriteConcernOfTheTargetClass() {
        String db = morphium.getDatabase();
        Map<String, Object> expected = morphium.getWriteConcernForClass(SafeTarget.class).asMap();
        assertEquals(1234, expected.get("wtimeout"));
        Map<String, Consumer<Aggregator<UncachedObject, Map>>> forms = new java.util.LinkedHashMap<>();
        forms.put("out(Class)", a -> a.out(SafeTarget.class));
        forms.put("merge(Class)", a -> a.merge(SafeTarget.class));
        forms.put("merge(Class, let)", a -> a.merge(SafeTarget.class, null, null, Aggregator.MergeActionWhenMatched.merge,
                Aggregator.MergeActionWhenNotMatched.insert));
        forms.put("out(String)", a -> a.out(SAFE));
        forms.put("out(db, coll)", a -> a.out(db, SAFE));
        forms.put("merge(String)", a -> a.merge(SAFE));
        forms.put("merge(db, coll)", a -> a.merge(db, SAFE));
        forms.put("raw $out", a -> a.genericStage("$out", SAFE));
        forms.put("raw $out document", a -> a.genericStage("$out", Doc.of("db", db, "coll", SAFE)));
        forms.put("raw $merge", a -> a.genericStage("$merge", SAFE));
        forms.put("raw $merge into document", a -> a.genericStage("$merge", Doc.of("into", Doc.of("db", db, "coll", SAFE))));
        forms.put("raw $merge into name", a -> a.addOperator(Doc.of("$merge", Doc.of("into", SAFE))));
        forms.forEach((name, stages) -> assertEquals(expected, sentWriteConcern(stages), name));

        // the class that was given wins over the one the name would find
        assertEquals(morphium.getWriteConcernForClass(UncachedObject.class).asMap(), sentWriteConcern(a -> a.out(UncachedObject.class)));
    }

    @Test
    public void nothingElseGetsAWriteConcern() {
        assertEquals(null, sentWriteConcern(a -> a.limit(1)), "read only");
        assertEquals(null, sentWriteConcern(a -> a.out("agg_wc_no_entity")), "no entity");
        assertEquals(null, sentWriteConcern(a -> a.out(PlainTarget.class)), "no @WriteSafety");
        assertEquals(null, sentWriteConcern(a -> a.out("another_db", SAFE)), "another database, only the name is known");
        assertEquals(null, sentWriteConcern(a -> {
            a.setExplain(true);
            a.out(SafeTarget.class);
        }), "explain");
        // the class given to out() does not stick to another target
        assertEquals(null, sentWriteConcern(a -> a.out(SafeTarget.class).out("agg_wc_no_entity")));
    }

    private static List<Consumer<Aggregator<UncachedObject, Map>>> blockingEntryPoints() {
        return List.of(
                       a -> a.aggregate(),
                       a -> a.aggregateMap(),
                       a -> a.aggregate((AsyncOperationCallback<Map>) null),
                       a -> a.aggregateMap((AsyncOperationCallback<Map<String, Object>>) null),
                       a -> a.aggregateIterable().iterator().hasNext(),
                       a -> a.getAggregateCmd().executeIterable(10));
    }

    @Test
    public void aMissedWriteConcernReachesEveryCaller() {
        server.missed = true;

        for (int i = 0; i < blockingEntryPoints().size(); i++) {
            Consumer<Aggregator<UncachedObject, Map>> run = blockingEntryPoints().get(i);
            server.sent.clear();
            Aggregator<UncachedObject, Map> agg = aggregator().out(SafeTarget.class);
            WriteConcernNotSatisfiedException e = assertThrows(WriteConcernNotSatisfiedException.class, () -> run.accept(agg), "entry point " + i);
            assertEquals(100, ((Number) e.getMongoCode()).intValue());
            assertEquals(SAFE, e.getCollection());
            assertEquals(1, server.sent.size(), "entry point " + i);
        }
    }

    @Test
    public void aMissedWriteConcernReachesTheCallbacks() throws Exception {
        server.missed = true;
        AtomicReference<Throwable> error = new AtomicReference<>();
        List<Consumer<AsyncOperationCallback<Map>>> calls = List.of(
                cb -> aggregator().out(SafeTarget.class).aggregate(cb),
                cb -> aggregator().out(SafeTarget.class).aggregateMap((AsyncOperationCallback) cb));

        for (Consumer<AsyncOperationCallback<Map>> call : calls) {
            CountDownLatch done = new CountDownLatch(1);
            error.set(null);
            call.accept(new AsyncOperationCallback<Map>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<Map> q, long duration, List<Map> result, Map entity, Object... param) {
                    done.countDown();
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<Map> q, long duration, String msg, Throwable t, Map entity, Object... param) {
                    error.set(t);
                    done.countDown();
                }
            });
            assertEquals(true, done.await(10, TimeUnit.SECONDS));
            assertNotNull(error.get());
            assertInstanceOf(WriteConcernNotSatisfiedException.class, error.get());
        }
    }

    @Test
    public void aggregateWithoutCallbackReadsTheAnswerOfAWritingPipeline() {
        aggregator().out(SafeTarget.class).aggregate((AsyncOperationCallback<Map>) null);
        assertEquals(1, server.answersRead);
    }
}
