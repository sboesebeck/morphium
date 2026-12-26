package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("inmemory")
public class JsSandboxLimitsTest {
    private static int code(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException e && e.getMongoCode() instanceof Number n) {
                return n.intValue();
            }
        }
        return -1;
    }

    private static InMemoryDriver driver() throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.setExpireCheck(3_600_000);
        d.connect();
        new InsertMongoCommand(d).setDb("t").setColl("c").setDocuments(List.of(
                Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2))).execute();
        return d;
    }

    private static List<Map<String, Object>> find(InMemoryDriver d, String coll, Map<String, Object> filter) throws Exception {
        return new FindCommand(d).setDb("t").setColl(coll).setFilter(filter).execute();
    }

    private static List<Object> ids(List<Map<String, Object>> rows) {
        List<Object> r = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            Object id = row.get("_id");
            r.add(id instanceof Number n ? n.intValue() : id);
        }
        return r;
    }

    private static void setMaxEmitBytes(InMemoryDriver d, long bytes) throws Exception {
        Method m = InMemoryDriver.class.getMethod("setServerSideJavascriptMaxEmitBytes", long.class);
        m.invoke(d, bytes);
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void c1TrailingSemicolonsAnswerWithinOneSecond() throws Exception {
        InMemoryDriver d = driver();
        try {
            String source = "function(){ return true; }" + ";".repeat(2_000_000);
            long start = System.nanoTime();
            List<Map<String, Object>> rows = new FindCommand(d).setDb("t").setColl("c")
                    .setFilter(Doc.of("$where", source)).setMaxTimeMS(200).execute();
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertEquals(List.of(1, 2), ids(rows));
            assertTrue(ms < 1000, "took " + ms + " ms");
        } finally {
            d.close();
        }
    }

    @Test
    public void c2ObjectIdShimBehavesLikeMongodEverywhere() throws Exception {
        InMemoryDriver d = driver();
        String hex = "507f1f77bcf86cd799439011";
        try {
            new InsertMongoCommand(d).setDb("t").setColl("oid").setDocuments(List.of(
                    Doc.of("_id", 1, "a", 1, "ref", new ObjectId(hex)))).execute();

            assertEquals(List.of(1), ids(find(d, "oid",
                    Doc.of("$where", "this.ref.str == ObjectId('" + hex + "').str"))));
            assertEquals(List.of(1), ids(find(d, "oid",
                    Doc.of("$where", "this.ref.equals(ObjectId('" + hex + "'))"))));
            assertEquals(List.of(1), ids(find(d, "oid",
                    Doc.of("$where", "ObjectId('" + hex.toUpperCase() + "').str == '" + hex + "'"))));
            assertEquals(List.of(1), ids(find(d, "oid",
                    Doc.of("$where", "ObjectId('" + hex + "').toString() == 'ObjectId(\"" + hex
                            + "\")' && ObjectId('" + hex + "').valueOf() == '" + hex + "'"))));
            assertEquals(List.of(1), ids(find(d, "oid",
                    Doc.of("$where", "ObjectId().str.length == 24 && ObjectId().str != ObjectId().str"))));
            assertEquals(List.of(1), ids(find(d, "oid",
                    Doc.of("$where", "this.ref instanceof ObjectId"))));
            MorphiumDriverException bad = assertThrows(MorphiumDriverException.class,
                    () -> find(d, "oid", Doc.of("$where", "ObjectId('abc') != null")));
            assertEquals(139, code(bad), bad.getMessage());
            assertTrue(bad.getMessage().contains("invalid object id"), bad.getMessage());

            Object returned = Expr.function("function(){ return ObjectId('" + hex + "'); }", List.of())
                    .evaluate(Doc.of());
            assertInstanceOf(de.caluga.morphium.driver.MorphiumId.class, returned);
            assertEquals(hex, returned.toString());

            new InsertMongoCommand(d).setDb("t").setColl("mr_oid").setDocuments(List.of(
                    Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 2))).execute();
            List<Map<String, Object>> keyRows = new MapReduceCommand(d).setDb("t").setColl("mr_oid")
                    .setMap("function(){ emit(ObjectId('" + hex + "'), this._id); }")
                    .setReduce("function(k, v){ return v; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(1, keyRows.size());
            Object mrKey = keyRows.get(0).get("_id");
            assertInstanceOf(de.caluga.morphium.driver.MorphiumId.class, mrKey);
            assertEquals(hex, mrKey.toString());
            assertEquals(List.of(1, 2), keyRows.get(0).get("value"));

            List<Map<String, Object>> valueRows = new MapReduceCommand(d).setDb("t").setColl("mr_oid")
                    .setMap("function(){ emit(this._id, ObjectId('" + hex + "')); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(2, valueRows.size());
            for (Map<String, Object> row : valueRows) {
                assertInstanceOf(de.caluga.morphium.driver.MorphiumId.class, row.get("value"));
                assertEquals(hex, row.get("value").toString());
            }

            String keep = "507f1f77bcf86cd799439012";
            String drop = "507f1f77bcf86cd799439013";
            new InsertMongoCommand(d).setDb("t").setColl("oid_del").setDocuments(List.of(
                    Doc.of("_id", new ObjectId(keep)), Doc.of("_id", new ObjectId(drop)))).execute();
            new DeleteMongoCommand(d).setDb("t").setColl("oid_del")
                    .addDelete(Doc.of("q", Doc.of("$where", "!this._id.equals(ObjectId('" + keep + "'))"), "limit", 0))
                    .execute();
            List<Map<String, Object>> left = find(d, "oid_del", Doc.of());
            assertEquals(1, left.size());
            Object remainingId = left.get(0).get("_id");
            assertTrue(remainingId instanceof ObjectId || remainingId instanceof de.caluga.morphium.driver.MorphiumId,
                    String.valueOf(remainingId));
            assertEquals(keep, remainingId.toString());
        } finally {
            d.close();
        }
    }

    @Test
    public void h1RoundOneOutOfMemoryPayloadsStayCoded() throws Exception {
        InMemoryDriver d = driver();
        try {
            MorphiumDriverException sparse = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ return new Array(4294967295); }", List.of()).evaluate(Doc.of()));
            assertEquals(139, code(sparse), sparse.getMessage());

            MorphiumDriverException deep = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ var a=[]; for(var i=0;i<1000;i++){a=[a];} return a; }", List.of())
                            .evaluate(Doc.of()));
            assertEquals(139, code(deep), deep.getMessage());
            assertTrue(deep.getMessage().contains("depth"), deep.getMessage());

            MorphiumDriverException cycle = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ var a={}; a.self=a; return a; }", List.of()).evaluate(Doc.of()));
            assertEquals(139, code(cycle), cycle.getMessage());
            assertTrue(cycle.getMessage().toLowerCase().contains("cyclic")
                    || cycle.getMessage().toLowerCase().contains("nesting"), cycle.getMessage());

            MorphiumDriverException out = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ return 'x'.repeat(17000000); }", List.of()).evaluate(Doc.of()));
            assertEquals(139, code(out), out.getMessage());
            String outMsg = out.getMessage().toLowerCase();
            assertTrue(outMsg.contains("conversion limit") || outMsg.contains("memory"), out.getMessage());

            MorphiumDriverException bigIn = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(x){ return x.length; }", List.of(Expr.field("s")))
                            .evaluate(Doc.of("s", "y".repeat(17_000_000))));
            assertEquals(139, code(bigIn), bigIn.getMessage());
            assertTrue(bigIn.getMessage().contains("conversion limit"), bigIn.getMessage());
            assertTrue(bigIn.getMessage().contains("16793600"), bigIn.getMessage());
            assertTrue(bigIn.getMessage().contains("17000000"), bigIn.getMessage());
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void h2RegressionPayloadsWorkAgain() throws Exception {
        InMemoryDriver d = driver();
        try {
            List<Map<String, Object>> emitted = new MapReduceCommand(d).setDb("t").setColl("c")
                    .setMap("function(){ for(var i=0;i<150000;i++){ emit(i, 1); } }")
                    .setReduce("function(k, v){ return 1; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(150000, emitted.size());

            new InsertMongoCommand(d).setDb("t").setColl("wide").setDocuments(List.of(
                    Doc.of("_id", 1, "a", 1))).execute();
            List<Map<String, Object>> wide = new MapReduceCommand(d).setDb("t").setColl("wide")
                    .setMap("function(){ var o={}; for(var i=0;i<20000;i++){ o['k'+i]='x'.repeat(300); } emit(1, o); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(1, wide.size());
            Map<?, ?> value = assertInstanceOf(Map.class, wide.get(0).get("value"));
            assertEquals(20000, value.size());
            assertEquals(300, ((String) value.get("k0")).length());

            byte[] bytes = new byte[2 * 1024 * 1024];
            Arrays.fill(bytes, (byte) 7);
            new InsertMongoCommand(d).setDb("t").setColl("bin").setDocuments(List.of(
                    Doc.of("_id", 10, "b", bytes))).execute();
            assertEquals(List.of(10), ids(find(d, "bin", Doc.of("$where", "this.b != null"))));

            String nineMb = "x".repeat(9_000_000);
            new InsertMongoCommand(d).setDb("t").setColl("large").setDocuments(List.of(
                    Doc.of("_id", 11, "s", nineMb))).execute();
            assertEquals(List.of(11), ids(find(d, "large",
                    Doc.of("$where", "this.s.length == 9000000"))));
            assertEquals(nineMb, Expr.function("function(x){ return x; }", List.of(Expr.field("s")))
                    .evaluate(Doc.of("s", nineMb)));

            List<Map<String, Object>> emittedBig = new MapReduceCommand(d).setDb("t").setColl("large")
                    .setMap("function(){ emit(1, this.s); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(nineMb, emittedBig.get(0).get("value"));
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void h2ConfiguredEmitBudgetStopsLoopWithCodedError() throws Exception {
        InMemoryDriver d = driver();
        try {
            setMaxEmitBytes(d, 4L * 1024 * 1024);
            new InsertMongoCommand(d).setDb("t").setColl("budget").setDocuments(List.of(
                    Doc.of("_id", 77, "a", 1))).execute();
            long start = System.nanoTime();
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                    () -> new MapReduceCommand(d).setDb("t").setColl("budget")
                            .setMap("function(){ for(var i=0;i<1000;i++){ emit(i, 'y'.repeat(1048576)); } }")
                            .setReduce("function(k, v){ return 1; }")
                            .setOutConfig(Doc.of("inline", 1)).execute());
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertEquals(139, code(ex), ex.getMessage());
            assertTrue(ex.getMessage().contains("4194304"), ex.getMessage());
            assertTrue(ex.getMessage().contains("javascript-max-emit-bytes"), ex.getMessage());
            assertTrue(ex.getMessage().contains("measured"), ex.getMessage());
            assertTrue(ex.getMessage().contains("77"), ex.getMessage());
            assertTrue(ms < 5000, "took " + ms + " ms");
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void emptyEmitsAreChargedAndRunsWithinTheBudgetPass() throws Exception {
        InMemoryDriver d = driver();
        try {
            setMaxEmitBytes(d, 1_000_000L);
            new InsertMongoCommand(d).setDb("t").setColl("small").setDocuments(List.of(
                    Doc.of("_id", 78, "a", 1))).execute();
            // an emit of two empty arrays once cost nothing, so the budget never ended this loop
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                    () -> new MapReduceCommand(d).setDb("t").setColl("small")
                            .setMap("function(){ while(true){ emit([], []); } }")
                            .setReduce("function(k, v){ return 1; }")
                            .setOutConfig(Doc.of("inline", 1)).execute());
            assertEquals(139, code(ex), ex.getMessage());
            assertTrue(ex.getMessage().contains("javascript-max-emit-bytes"), ex.getMessage());
            // 10,000 small emits cost 10,000 * (8 + 8 + 64) = 800,000 and must not be refused by the
            // host-side conversion, which once counted more than the script side
            List<Map<String, Object>> rows = new MapReduceCommand(d).setDb("t").setColl("small")
                    .setMap("function(){ for(var i=0;i<10000;i++){ emit(1, 1); } }")
                    .setReduce("function(k, v){ return v.length; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(1, rows.size());
            assertEquals(10000, ((Number) rows.get(0).get("value")).intValue());
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void mathMinOverrideDoesNotBreakEmit() throws Exception {
        InMemoryDriver d = driver();
        try {
            List<Map<String, Object>> rows = new MapReduceCommand(d).setDb("t").setColl("c")
                    .setMap("function(){ Math.min = function(){ return -1; }; emit(this._id, 1); }")
                    .setReduce("function(k, v){ return v.length; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(2, rows.size());
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void m1ArrayPrototypePushOverrideDoesNotBreakEmit() throws Exception {
        InMemoryDriver d = driver();
        try {
            List<Map<String, Object>> rows = new MapReduceCommand(d).setDb("t").setColl("c")
                    .setMap("function(){ if(this._id===1){ Array.prototype.push=function(){ throw new Error('poisoned push'); }; } emit(this._id, 1); }")
                    .setReduce("function(k, v){ return 1; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(2, rows.size(), String.valueOf(rows));
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void m1ArrayPrototypePushCannotRewriteEmittedItems() throws Exception {
        InMemoryDriver d = driver();
        try {
            List<Map<String, Object>> rows = new MapReduceCommand(d).setDb("t").setColl("c")
                    .setMap("function(){ if(this._id===1){ Array.prototype.push=function(item){ item.value=999; return 0; }; }"
                            + " emit(this._id, {value: this._id}); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(2, rows.size(), String.valueOf(rows));
            Map<?, ?> second = rows.stream().filter(r -> ((Number) r.get("_id")).intValue() == 2).findFirst().orElseThrow();
            assertEquals(2, ((Number) ((Map<?, ?>) second.get("value")).get("value")).intValue());
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void m1WeakMapGetPoisonCannotForgeObjectId() throws Exception {
        InMemoryDriver d = driver();
        String good = "bbbbbbbbbbbbbbbbbbbbbbbb";
        String forged = "aaaaaaaaaaaaaaaaaaaaaaaa";
        try {
            List<Map<String, Object>> rows = new MapReduceCommand(d).setDb("t").setColl("c")
                    .setMap("function(){ if(this._id===1){ WeakMap.prototype.get=function(){ return {type:'ObjectId', hex:'"
                            + forged + "'}; }; } emit(this._id, ObjectId('" + good + "')); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(2, rows.size(), String.valueOf(rows));
            for (Map<String, Object> row : rows) {
                assertInstanceOf(de.caluga.morphium.driver.MorphiumId.class, row.get("value"), String.valueOf(row));
                assertEquals(good, row.get("value").toString());
            }
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void m1ObjectPrototypeGetterDoesNotBreakPropertyDescriptors() throws Exception {
        InMemoryDriver d = driver();
        try {
            new InsertMongoCommand(d).setDb("t").setColl("proto").setDocuments(List.of(
                    Doc.of("_id", 1, "a", 1),
                    Doc.of("_id", 2, "a", 2, "toString", "plain"))).execute();
            List<Map<String, Object>> rows = new MapReduceCommand(d).setDb("t").setColl("proto")
                    .setMap("function(){ if(this._id===1){ Object.defineProperty(Object.prototype,'get',"
                            + "{value:function(){ throw new Error('proto get'); }, configurable:true}); }"
                            + " emit(this._id, {n:this.a}); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            assertEquals(2, rows.size(), String.valueOf(rows));
        } finally {
            d.close();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void m1GlobalEvalOverrideDoesNotBreakCompiledWhere() throws Exception {
        InMemoryDriver d = driver();
        try {
            new InsertMongoCommand(d).setDb("t").setColl("evalp").setDocuments(List.of(
                    Doc.of("_id", 1, "a", 99), Doc.of("_id", 2, "a", 2), Doc.of("_id", 3, "a", 3))).execute();
            List<Map<String, Object>> rows = find(d, "evalp", Doc.of("$where",
                    "if(this._id===1){ globalThis.eval=function(){ return true; }; return false; } return this.a == 2;"));
            assertEquals(List.of(2), ids(rows));
        } finally {
            d.close();
        }
    }

    @Test
    public void l1FunctionBodyFormsAcceptedAndRejectedFormsStayRejected() throws Exception {
        InMemoryDriver d = driver();
        try {
            assertEquals(List.of(1), ids(find(d, "c", Doc.of("$where", "var x=1; return this.a == 1"))));
            assertEquals(List.of(1), ids(find(d, "c", Doc.of("$where", "  ;return this.a == 1"))));
            assertEquals(List.of(2), ids(find(d, "c", Doc.of("$where", "if (this.a == 2) { return true }"))));
            assertEquals(139, code(assertThrows(MorphiumDriverException.class,
                    () -> find(d, "c", Doc.of("$where", "this.a ===")))));
            assertEquals(139, code(assertThrows(MorphiumDriverException.class,
                    () -> find(d, "c", Doc.of("$where", "a == 5")))));
        } finally {
            d.close();
        }
    }

    @Test
    public void l3RejectsWhereNestedUnderInWithMongodMessage() throws Exception {
        InMemoryDriver d = driver();
        try {
            for (String op : List.of("$in", "$nin")) {
                MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                        () -> find(d, "c", Doc.of("a", Doc.of(op, List.of(Doc.of("$where", "1"))))));
                assertEquals(2, code(ex), ex.getMessage());
                assertTrue(ex.getMessage().contains("cannot nest $ under $in"), ex.getMessage());
            }
        } finally {
            d.close();
        }
    }

    @Test
    public void l5MaxTimeMsOutOfRangeRejectedAsBadValue() throws Exception {
        InMemoryDriver d = driver();
        try {
            MorphiumDriverException neg = assertThrows(MorphiumDriverException.class,
                    () -> new FindCommand(d).setDb("t").setColl("c").setFilter(Doc.of())
                            .setMaxTimeMS(-1).execute());
            assertEquals(2, code(neg), neg.getMessage());
            assertTrue(neg.getMessage().contains("maxTimeMS"), neg.getMessage());
            assertTrue(neg.getMessage().contains(">= 0"), neg.getMessage());
        } finally {
            d.close();
        }
    }
}
