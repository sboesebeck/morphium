package de.caluga.morphium.driver.inmem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.test.mongo.suite.base.MultiDriverTestBase;
import de.caluga.test.mongo.suite.data.UncachedObject;
import de.caluga.test.support.TestConfig;

/** #551 part B / C8 T2: command classes on every driver, plus the in-memory entry points. */
@Tag("core")
public class NamespaceRulesParityTest extends MultiDriverTestBase {

    @FunctionalInterface
    private interface Op {
        Object run() throws Exception;
    }

    private static int codeOf(Op op) throws Exception {
        try {
            op.run();
            return 0;
        } catch (MorphiumDriverException e) {
            if (e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
            throw e;
        }
    }

    private static <T> T with(Morphium m, java.util.function.Function<MongoConnection, T> fn) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            return fn.apply(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void commandClassesReturnTheSameCodes(Morphium morphium) throws Exception {
        try (Morphium m = morphium) {
            String db = m.getDatabase();
            with(m, con -> {
                try {
                    assertEquals(73, codeOf(() -> new InsertMongoCommand(con).setDb(db).setColl("a$b")
                            .setDocuments(List.of(Doc.of("_id", 1))).execute()));
                    assertEquals(73, codeOf(() -> new InsertMongoCommand(con).setDb("a/b").setColl("c")
                            .setDocuments(List.of(Doc.of("_id", 1))).execute()));
                    assertEquals(73, codeOf(() -> new FindCommand(con).setDb(db).setColl("$a")
                            .setFilter(Doc.of()).execute()));
                    assertEquals(0, codeOf(() -> new CountMongoCommand(con).setDb(db).setColl("a$b")
                            .setQuery(Doc.of()).execute()));
                    assertEquals(73, codeOf(() -> new AggregateMongoCommand(con).setDb(db).setColl("src_ns")
                            .setPipeline(List.of(Doc.of("$out", Doc.of("db", "../x", "coll", "c")))).execute()));
                    assertEquals(73, codeOf(() -> new CreateCommand(con).setDb(db).setColl("system.foo").execute()));
                    String mergeSrc = "ns_merge_src_" + System.nanoTime();
                    String mergeTgt = "ns_merge_tgt_" + System.nanoTime();
                    assertEquals(0, codeOf(() -> new InsertMongoCommand(con).setDb(db).setColl(mergeSrc)
                            .setDocuments(List.of(Doc.of("_id", 1, "v", "x"))).execute()));
                    assertEquals(0, codeOf(() -> new AggregateMongoCommand(con).setDb(db).setColl(mergeSrc)
                            .setPipeline(List.of(Doc.of("$merge", mergeTgt))).execute()));
                    List<Map<String, Object>> merged = new FindCommand(con).setDb(db).setColl(mergeTgt)
                            .setFilter(Doc.of("_id", 1)).execute();
                    assertEquals(1, merged.size(), "string $merge must execute on " + db);
                    return null;
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    @Test
    public void inMemoryBulkContextChecksWriteTarget() throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.connect();
        try {
            BulkRequestContext ctx = d.createBulkContext(null, "w22_rules", "a$b", true, null);
            ctx.addInsertBulkRequest(List.of(Doc.of("_id", 1)));
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, ctx::execute);
            assertEquals(73, ((Number) ex.getMongoCode()).intValue());
            ctx = d.createBulkContext(null, "a/b", "c", true, null);
            ctx.addInsertBulkRequest(List.of(Doc.of("_id", 1)));
            MorphiumDriverException ex2 = assertThrows(MorphiumDriverException.class, ctx::execute);
            assertEquals(73, ((Number) ex2.getMongoCode()).intValue());
        } finally {
            d.close();
        }
    }

    @Test
    public void inMemoryTypedAggregationChecksOutAndMerge() throws Exception {
        var cfg = TestConfig.forDriver("inmem");
        cfg.connectionSettings().setDatabase("w22_rules_agg");
        try (Morphium m = new Morphium(cfg)) {
            Aggregator<UncachedObject, Map> out = m.createAggregator(UncachedObject.class, Map.class);
            out.setCollectionName("src_ns");
            out.out("a$b");
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, out::aggregateMap);
            assertEquals(20, ((Number) ex.getMongoCode()).intValue());

            Aggregator<UncachedObject, Map> merge = m.createAggregator(UncachedObject.class, Map.class);
            merge.setCollectionName("src_ns");
            merge.merge("system.foo");
            MorphiumDriverException ex2 = assertThrows(MorphiumDriverException.class, merge::aggregateMap);
            assertEquals(31319, ((Number) ex2.getMongoCode()).intValue());
        }
    }

    @Test
    public void inMemoryWatchChecksNamespace() throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.connect();
        try {
            WatchCommand watch = new WatchCommand(d).setDb("a b").setColl("c");
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> d.watch(watch));
            assertEquals(73, ((Number) ex.getMongoCode()).intValue());

            new InsertMongoCommand(d).setDb("a b").setColl("c").setDocuments(List.of(Doc.of("_id", 1)))
                    .execute();
            // unreachable: the insert above is refused too
            throw new AssertionError("expected insert to be refused");
        } catch (MorphiumDriverException expected) {
            assertEquals(73, ((Number) expected.getMongoCode()).intValue());
        } finally {
            d.close();
        }
    }
    @Test
    public void inMemoryBufferedWriterChecksWriteTarget() throws Exception {
        var cfg = TestConfig.forDriver("inmem");
        cfg.connectionSettings().setDatabase("w22_rules_buf");
        try (Morphium m = new Morphium(cfg)) {
            BufferedMorphiumWriterImpl bw =
                    (BufferedMorphiumWriterImpl) m.getConfig().writerSettings().getBufferedWriter();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AsyncOperationCallback<UncachedObject> cb = new AsyncOperationCallback<>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<UncachedObject> q,
                        long duration, List<UncachedObject> result, UncachedObject entity, Object... param) {
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<UncachedObject> q,
                        long duration, String error, Throwable t, UncachedObject entity, Object... param) {
                    failure.set(t);
                }
            };
            bw.insert(new UncachedObject("x", 1), "a$b", cb);
            bw.flush();
            assertNotNull(failure.get(), "buffered write failure must reach the callback");
            int code = -1;
            for (Throwable t = failure.get(); t != null; t = t.getCause()) {
                if (t instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                    code = n.intValue();
                }
            }
            assertEquals(73, code);
        }
    }

}
