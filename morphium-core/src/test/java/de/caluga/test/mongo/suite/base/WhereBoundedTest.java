package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DropMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
public class WhereBoundedTest extends MultiDriverTestBase {
    private static final String COLL = "where_bounded";

    private void seed(Morphium m) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            try {
                new DropMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).execute();
            } catch (Exception ignored) {
            }
            List<Map<String, Object>> docs = new ArrayList<>();
            docs.add(Doc.of("_id", 1, "a", 5, "sub", Doc.of("b", 2), "arr", List.of(1, 2)));
            docs.add(Doc.of("_id", 2, "a", 0, "s", "", "n", null, "arr", List.of()));
            docs.add(Doc.of("_id", 3, "a", 9, "s", "x", "o", Doc.of()));
            new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(COLL).setDocuments(docs).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private List<Map<String, Object>> find(Morphium m, Map<String, Object> filter) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            return new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).execute();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private MorphiumDriverException error(Morphium m, Map<String, Object> filter) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        try {
            return assertThrows(MorphiumDriverException.class,
                    () -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL).setFilter(filter).execute());
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static int code(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
        }
        return -1;
    }

    private static List<Object> ids(List<Map<String, Object>> docs) {
        List<Object> r = new ArrayList<>();
        for (Map<String, Object> d : docs) {
            Object id = d.get("_id");
            r.add(id instanceof Number n ? n.intValue() : id);
        }
        return r;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereSemantics(Morphium m) throws Exception {
        try (m) {
            seed(m);
            assertEquals(List.of(1), ids(find(m, Doc.of("$where", "this.a == 5"))));
            assertEquals(List.of(1), ids(find(m, Doc.of("$where", "obj.a == 5"))));
            assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$where", "this === obj"))));
            assertEquals(List.of(1), ids(find(m, Doc.of("$where", "this.sub && this.sub.b == 2"))));
            assertEquals(List.of(1), ids(find(m, Doc.of("$where", "this.arr && this.arr[0] == 1"))));
            assertEquals(List.of(1), ids(find(m, Doc.of("$where", "function(){return this.a == 5}"))));
            assertEquals(List.of(1), ids(find(m, Doc.of("$where", "return this.a == 5"))));
            assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$where", "var q=1; q==1"))));
            assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$where", "(function(){return false})"))));
            for (String truthy : List.of("1", "\"x\"", "({})", "[]", "this.a == 5 || true")) {
                assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$where", truthy))), truthy);
            }
            for (String falsy : List.of("0", "\"\"", "null", "undefined", "NaN")) {
                assertEquals(List.of(), ids(find(m, Doc.of("$where", falsy))), falsy);
            }
            assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$and", List.of(Doc.of("$where", "this.a >= 0"))))));
            assertEquals(List.of(1), ids(find(m, Doc.of("$or", List.of(Doc.of("$where", "this.a == 5"))))));
            assertEquals(List.of(2, 3), ids(find(m, Doc.of("$nor", List.of(Doc.of("$where", "this.a == 5"))))));

            assertEquals(139, code(error(m, Doc.of("$where", "a == 5"))), "field globals are gone");
            assertEquals(139, code(error(m, Doc.of("$where", "throw new Error('boom')"))));
            assertEquals(139, code(error(m, Doc.of("$where", "nosuch == 1"))));
            assertEquals(139, code(error(m, Doc.of("$where", "this.a ==="))));
            assertEquals(139, code(error(m, Doc.of("$where", "throw new Error('boom')"))));
            MorphiumDriverException bad = error(m, Doc.of("$where", 123));
            assertEquals(2, code(bad));
            assertTrue(bad.getMessage().contains("$where got bad type"), bad.getMessage());

            // syntax error also on an empty collection is compile-time 139
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                try {
                    new DropMongoCommand(con).setDb(m.getDatabase()).setColl("where_empty").execute();
                } catch (Exception ignored) {
                }
                MorphiumDriverException syn = assertThrows(MorphiumDriverException.class,
                        () -> new FindCommand(con).setDb(m.getDatabase()).setColl("where_empty")
                            .setFilter(Doc.of("$where", "this.a ===")).execute());
                assertTrue(code(syn) == 139 || code(syn) == 6108306,
                        "empty-collection syntax error code was " + code(syn));
            } finally {
                m.getDriver().releaseConnection(con);
            }

            // document copy
            assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$where", "function(){ this.a = 99; return true; }"))));
            List<Map<String, Object>> stored = find(m, Doc.of("_id", 1));
            assertEquals(5, ((Number) stored.get(0).get("a")).intValue());
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private MorphiumDriverException aggError(Morphium m, List<Map<String, Object>> pipeline) {
        Aggregator<Map<String, Object>, Map<String, Object>> agg =
                (Aggregator) m.createAggregator(Map.class, Map.class);
        agg.setCollectionName(COLL);
        for (Map<String, Object> stage : pipeline) {
            agg.addOperator(stage);
        }
        return assertThrows(MorphiumDriverException.class, agg::aggregate);
    }

    private void assertUpdateRefusedCode2(MongoConnection con, String db, String coll,
                                          Map<String, Object> query, Map<String, Object> update,
                                          List<Map<String, Object>> arrayFilters) throws Exception {
        try {
            Map<String, Object> res = new UpdateMongoCommand(con).setDb(db).setColl(coll)
                    .addUpdate(query, update, null, false, false, null, arrayFilters, null)
                    .setRaiseOnWriteErrors(false).execute();
            List<Map<String, Object>> errs = (List<Map<String, Object>>) res.get("writeErrors");
            assertNotNull(errs, "expected a refusal, got " + res);
            assertEquals(2, ((Number) errs.get(0).get("code")).intValue(), String.valueOf(res));
        } catch (MorphiumDriverException e) {
            assertEquals(2, code(e), e.getMessage());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereRefusals(Morphium m) throws Exception {
        try (m) {
            seed(m);
            assertEquals(2, code(error(m, Doc.of("a", Doc.of("$where", "true")))));
            assertEquals(2, code(error(m, Doc.of("arr", Doc.of("$elemMatch", Doc.of("$where", "true"))))));
            assertEquals(2, code(error(m, Doc.of("$not", Doc.of("$where", "true")))));
            assertTrue(error(m, Doc.of("a", Doc.of("$where", "true"))).getMessage().contains("cannot be applied to a field"));
            assertTrue(error(m, Doc.of("arr", Doc.of("$elemMatch", Doc.of("$where", "true")))).getMessage()
                    .contains("top-level"));

            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                assertUpdateRefusedCode2(con, m.getDatabase(), COLL, Doc.of("_id", 1),
                        Doc.of("$pull", Doc.of("arr", Doc.of("$where", "true"))), null);
                assertUpdateRefusedCode2(con, m.getDatabase(), COLL, Doc.of("_id", 1),
                        Doc.of("$set", Doc.of("arr.$[e]", 9)), List.of(Doc.of("$where", "true")));

                MorphiumDriverException idx = assertThrows(MorphiumDriverException.class,
                        () -> new CreateIndexesCommand(con).setDb(m.getDatabase()).setColl(COLL)
                            .addIndex(new IndexDescription().setKey(Doc.of("a", 1))
                                .setPartialFilterExpression(Doc.of("$where", "true")))
                            .execute());
                assertEquals(2, code(idx));

                MorphiumDriverException validator = assertThrows(MorphiumDriverException.class,
                        () -> new CreateCommand(con).setDb(m.getDatabase()).setColl("where_validated")
                            .setValidator(Doc.of("$where", "true")).execute());
                assertEquals(2, code(validator));

                MorphiumDriverException proj = assertThrows(MorphiumDriverException.class,
                        () -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL)
                            .setFilter(Doc.of()).setProjection(Doc.of("arr", Doc.of("$elemMatch", Doc.of("$where", "true"))))
                            .execute());
                assertEquals(2, code(proj));
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereWriteErrorsUseScriptCode(Morphium m) throws Exception {
        try (m) {
            seed(m);
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                Map<String, Object> del = new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .addDelete(Doc.of("q", Doc.of("$where", "throw new Error('boom')"), "limit", 1))
                        .setRaiseOnWriteErrors(false).execute();
                List<Map<String, Object>> delErr = (List<Map<String, Object>>) del.get("writeErrors");
                assertNotNull(delErr, String.valueOf(del));
                assertEquals(139, ((Number) delErr.get(0).get("code")).intValue());

                Map<String, Object> upd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .addUpdate(Doc.of("$where", "throw new Error('boom')"), Doc.of("$set", Doc.of("z", 1)), null, false, false, null, null, null)
                        .setRaiseOnWriteErrors(false).execute();
                List<Map<String, Object>> updErr = (List<Map<String, Object>>) upd.get("writeErrors");
                assertNotNull(updErr, String.valueOf(upd));
                assertEquals(139, ((Number) updErr.get(0).get("code")).intValue());
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereMaxTimeMSAndRecovery(Morphium m) throws Exception {
        try (m) {
            seed(m);
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                long start = System.nanoTime();
                MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                        () -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL)
                            .setFilter(Doc.of("$where", "while(true){}")).setMaxTimeMS(200).execute());
                long ms = (System.nanoTime() - start) / 1_000_000;
                assertEquals(50, code(ex));
                assertTrue(ms < 3000, "took " + ms + " ms");
                List<Map<String, Object>> next = new FindCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .setFilter(Doc.of("$where", "this.a == 5")).execute();
                assertEquals(List.of(1), ids(next));
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

}
