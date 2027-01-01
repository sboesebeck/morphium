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
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("core")
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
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
                if (m.getDriver() instanceof de.caluga.morphium.driver.inmem.InMemoryDriver) {
                    assertEquals(139, code(syn), "inmem empty-collection syntax error");
                } else {
                    // mongod compiles script on the empty collection at command level (6108306)
                    assertTrue(code(syn) == 139 || code(syn) == 6108306,
                            "mongod empty-collection syntax error code was " + code(syn));
                }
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
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                () -> new UpdateMongoCommand(con).setDb(db).setColl(coll)
                    .addUpdate(query, update, null, false, false, null, arrayFilters, null)
                    .execute());
        assertEquals(2, code(ex), ex.getMessage());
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
                            .addIndex(new IndexDescription().setKey(Doc.of("a", 1)).setName("a_1")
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


    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereSyntaxFormsAndLiteralsParity(Morphium m) throws Exception {
        try (m) {
            seed(m);
            for (String empty : List.of("function(){ return false };", "/*c*/ function(){ return false }",
                    "// c\nfunction(){ return false }", "function f(){ return false }; f()")) {
                assertEquals(List.of(), ids(find(m, Doc.of("$where", empty))), empty);
            }
            // trailing comments are left to the JavaScript parser; a hand-written scan from the end once
            // cut into the function and made these answer nothing (measured on mongod 9.0.4: all match)
            for (String one : List.of("function f(){ return this.a==5 /* one */ } /* two */",
                    "function f(){ return this.a==5 } /* c */ /* d */",
                    "function f(){ return this.a=='*/' || this.a==5 } /* c */",
                    "function(){ return this.a==5 } /*a*/ /*b*/", "function(){ return this.a==5 } /* // */",
                    "function(){ return this.a==5 } /* a /* b */",
                    "function(){ return this.a==5 } ;;; \n ")) {
                assertEquals(List.of(1), ids(find(m, Doc.of("$where", one))), one);
            }
            // a named declaration followed by more text is a script whose value is not the function
            assertEquals(List.of(), ids(find(m, Doc.of("$where", "function f(){ return this.a==5 }; var x=1;"))));
            for (String bad : List.of("function(){ return this.a==5 } // c", "function(){ return this.a==5 } ; // c", "function(){ return this.a==5 }; var x=1;")) {
                assertEquals(139, code(error(m, Doc.of("$where", bad))), bad);
            }
            assertEquals(2, code(error(m, Doc.of("$where", ""))), "empty string");
            for (String bad : List.of("   ", "true //", "doc.a == 1")) {
                assertEquals(139, code(error(m, Doc.of("$where", bad))), bad);
            }
            assertEquals(List.of(), ids(find(m, Doc.of("a", Doc.of("b", Doc.of("$where", 1))))));
            assertEquals(List.of(), ids(find(m, Doc.of("a", Doc.of("$eq", Doc.of("$where", 1))))));
            assertEquals(List.of(1, 2, 3), ids(find(m, Doc.of("$where", "ObjectId() != null"))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aggregationRefusesWhereInMatchLookupAndChangeStream(Morphium m) throws Exception {
        try (m) {
            seed(m);
            assertEquals(2, code(aggError(m, List.of(Doc.of("$match", Doc.of("$where", "true"))))));
            assertEquals(2, code(aggError(m, List.of(Doc.of("$lookup", Doc.of("from", COLL, "as", "joined",
                    "pipeline", List.of(Doc.of("$match", Doc.of("$where", "true")))))))));
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                GenericCommand g = new GenericCommand(con).setDb(m.getDatabase()).setCmdData(
                        Doc.of("aggregate", COLL, "pipeline", List.of(Doc.of("$changeStream", Doc.of()),
                                Doc.of("$match", Doc.of("$where", "true"))), "cursor", Doc.of()));
                int msg = con.sendCommand(g);
                Map<String, Object> answer;
                try {
                    answer = con.readSingleAnswer(msg);
                } catch (MorphiumDriverException wireFailure) {
                    assertEquals(2, code(wireFailure), wireFailure.getMessage());
                    assertTrue(String.valueOf(wireFailure.getMessage()).contains("$where"));
                    assertTrue(!String.valueOf(wireFailure.getMessage()).contains("InvocationTargetException"));
                    return;
                }
                assertEquals(0.0, ((Number) answer.get("ok")).doubleValue(), String.valueOf(answer));
                assertEquals(2, ((Number) answer.get("code")).intValue(), String.valueOf(answer));
                assertTrue(String.valueOf(answer.get("errmsg")).contains("$where"), String.valueOf(answer));
                assertTrue(!String.valueOf(answer.get("errmsg")).contains("InvocationTargetException"), String.valueOf(answer));
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void unorderedWritesContinueAfterFailingWhere(Morphium m) throws Exception {
        try (m) {
            seed(m);
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                Map<String, Object> del = new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .addDelete(Doc.of("q", Doc.of("$where", "throw new Error('boom')"), "limit", 1))
                        .addDelete(Doc.of("q", Doc.of("_id", 2), "limit", 1))
                        .setOrdered(false).setRaiseOnWriteErrors(false).execute();
                List<Map<String, Object>> delErr = (List<Map<String, Object>>) del.get("writeErrors");
                assertNotNull(delErr, String.valueOf(del));
                assertEquals(0, ((Number) delErr.get(0).get("index")).intValue());
                assertEquals(139, ((Number) delErr.get(0).get("code")).intValue());
                assertEquals(List.of(1, 3), ids(find(m, Doc.of())));

                Map<String, Object> upd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(COLL)
                        .addUpdate(Doc.of("$where", "throw new Error('boom')"), Doc.of("$set", Doc.of("z", 1)), null, false, false, null, null, null)
                        .addUpdate(Doc.of("_id", 1), Doc.of("$set", Doc.of("z", 2)), null, false, false, null, null, null)
                        .setOrdered(false).setRaiseOnWriteErrors(false).execute();
                List<Map<String, Object>> updErr = (List<Map<String, Object>>) upd.get("writeErrors");
                assertNotNull(updErr, String.valueOf(upd));
                assertEquals(0, ((Number) updErr.get(0).get("index")).intValue());
                assertEquals(139, ((Number) updErr.get(0).get("code")).intValue());
                List<Map<String, Object>> after = find(m, Doc.of("_id", 1));
                assertEquals(2, ((Number) after.get(0).get("z")).intValue());
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereObjectIdShimAndNegatedDeleteParity(Morphium m) throws Exception {
        try (m) {
            String hex = "507f1f77bcf86cd799439011";
            String keep = "507f1f77bcf86cd799439012";
            String drop = "507f1f77bcf86cd799439013";
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                String coll = "where_oid";
                try {
                    new DropMongoCommand(con).setDb(m.getDatabase()).setColl(coll).execute();
                } catch (Exception ignored) {
                }
                new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(List.of(
                        Doc.of("_id", 1, "a", 1, "ref", new ObjectId(hex)))).execute();
                String delColl = "where_oid_del";
                try {
                    new DropMongoCommand(con).setDb(m.getDatabase()).setColl(delColl).execute();
                } catch (Exception ignored) {
                }
                new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(delColl).setDocuments(List.of(
                        Doc.of("_id", new ObjectId(keep)),
                        Doc.of("_id", new ObjectId(drop)))).execute();
                assertEquals(List.of(1), ids(new FindCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setFilter(Doc.of("$where", "this.ref && this.ref.str == ObjectId('" + hex + "').str")).execute()));
                assertEquals(List.of(1), ids(new FindCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setFilter(Doc.of("$where", "this.ref && this.ref.equals(ObjectId('" + hex + "'))")).execute()));
                assertEquals(List.of(1), ids(new FindCommand(con).setDb(m.getDatabase()).setColl(coll)
                        .setFilter(Doc.of("$where", "this._id == 1 && ObjectId('" + hex.toUpperCase()
                                + "').str == '" + hex + "'")).execute()));

                MongoConnection delCon = m.getDriver().getPrimaryConnection(null);
                try {
                    new DeleteMongoCommand(delCon).setDb(m.getDatabase()).setColl(delColl)
                            .addDelete(Doc.of("q", Doc.of("$where",
                                    "!this._id.equals(ObjectId('" + keep + "'))"), "limit", 0)).execute();
                } finally {
                    m.getDriver().releaseConnection(delCon);
                }
                MongoConnection readCon = m.getDriver().getPrimaryConnection(null);
                try {
                    List<Map<String, Object>> left = new FindCommand(readCon).setDb(m.getDatabase()).setColl(delColl)
                            .setFilter(Doc.of()).execute();
                    assertEquals(1, left.size(), String.valueOf(left));
                    Object remainingId = left.get(0).get("_id");
                    assertTrue(remainingId instanceof ObjectId
                            || remainingId instanceof de.caluga.morphium.driver.MorphiumId, String.valueOf(remainingId));
                    assertEquals(keep, remainingId.toString());
                } finally {
                    m.getDriver().releaseConnection(readCon);
                }
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereFunctionBodyFormsParity(Morphium m) throws Exception {
        try (m) {
            seed(m);
            assertEquals(List.of(), ids(find(m, Doc.of("$where", "var x=1; return false"))));
            assertEquals(List.of(), ids(find(m, Doc.of("$where", "  ;return false"))));
            assertEquals(List.of(1, 3), ids(find(m, Doc.of("$where", "if (this.a) { return true }"))));
            assertEquals(139, code(error(m, Doc.of("$where", "this.a ==="))));
            assertEquals(139, code(error(m, Doc.of("$where", "a == 5"))));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void whereNestedUnderInOrNinRejectedLikeMongod(Morphium m) throws Exception {
        try (m) {
            seed(m);
            for (String op : List.of("$in", "$nin")) {
                MorphiumDriverException ex = error(m, Doc.of("a", Doc.of(op, List.of(Doc.of("$where", "1")))));
                assertEquals(2, code(ex), ex.getMessage());
                assertTrue(ex.getMessage().contains("cannot nest $ under $in"), ex.getMessage());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void maxTimeMsOutOfRangeRejectedLikeMongod(Morphium m) throws Exception {
        try (m) {
            seed(m);
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            try {
                MorphiumDriverException neg = assertThrows(MorphiumDriverException.class,
                        () -> new FindCommand(con).setDb(m.getDatabase()).setColl(COLL)
                                .setFilter(Doc.of()).setMaxTimeMS(-1).execute());
                assertEquals(2, code(neg), neg.getMessage());
                assertTrue(neg.getMessage().contains("maxTimeMS"), neg.getMessage());
                assertTrue(neg.getMessage().contains(">= 0"), neg.getMessage());

                GenericCommand g = new GenericCommand(con).setDb(m.getDatabase()).setCmdData(
                        Doc.of("find", COLL, "filter", Doc.of(), "maxTimeMS", 4294967296L));
                int msg = con.sendCommand(g);
                int got;
                String text;
                try {
                    Map<String, Object> answer = con.readSingleAnswer(msg);
                    got = ((Number) answer.get("code")).intValue();
                    text = String.valueOf(answer.get("errmsg"));
                } catch (MorphiumDriverException wireFailure) {
                    got = code(wireFailure);
                    text = wireFailure.getMessage();
                }
                assertEquals(2, got, text);
                assertTrue(text.contains("maxTimeMS"), text);
                assertTrue(text.contains("2147483647"), text);
            } finally {
                m.getDriver().releaseConnection(con);
            }
        }
    }
}
