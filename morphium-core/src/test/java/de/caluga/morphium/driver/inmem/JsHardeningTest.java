package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.MapReduceCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("inmemory")
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class JsHardeningTest {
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

    private static Object ids(InMemoryDriver d, String coll, Object where) throws Exception {
        return new FindCommand(d).setDb("t").setColl(coll).setFilter(Doc.of("$where", where)).execute()
                .stream().map(m -> ((Number) m.get("_id")).intValue()).toList();
    }

    private static int writeErrorCode(Object res) {
        if (!(res instanceof Map<?, ?> m)) {
            return -1;
        }
        Object errs = m.get("writeErrors");
        if (!(errs instanceof List<?> l) || l.isEmpty() || !(l.get(0) instanceof Map<?, ?> e)) {
            return -1;
        }
        Object c = e.get("code");
        return c instanceof Number n ? n.intValue() : -1;
    }

    private static int runGeneric(InMemoryDriver d, Map<String, Object> cmd) throws Exception {
        try {
            int id = d.runCommand(new GenericCommand(d).fromMap(cmd));
            Map<String, Object> res = d.readSingleAnswer(id);
            if (res != null && res.get("ok") instanceof Number n && n.doubleValue() == 0.0) {
                Object c = res.get("code");
                return c instanceof Number cn ? cn.intValue() : -1;
            }
            if (res != null) {
                int we = writeErrorCode(res);
                if (we >= 0) {
                    return we;
                }
            }
            return 0;
        } catch (MorphiumDriverException e) {
            int c = code(e);
            if (c >= 0) {
                return c;
            }
            throw e;
        }
    }
    @Test
    public void injectionPayloadsCannotEscapeWrapperOnAnyCommand() throws Exception {
        InMemoryDriver d = driver();
        d.setJavascriptTimeoutMs(200);
        try {
            List<String> payloads = List.of(
                    "return 1}); while(true){}; (function(){",
                    "function(){}), (function(){ while(true){} })(), (function(){}",
                    "function(){ }.x, (function(){ for(;;); }) () , function(){ }");
            for (String payload : payloads) {
                Map<String, Object> q = Doc.of("$where", payload);
                long start = System.nanoTime();
                int fc = code(assertThrows(MorphiumDriverException.class,
                        () -> new FindCommand(d).setDb("t").setColl("c").setFilter(q).execute()));
                assertTrue(fc == 11601 || fc == 139, "find " + payload + " code=" + fc);
                assertTrue((System.nanoTime() - start) / 1_000_000 < 3000);

                int cc = code(assertThrows(MorphiumDriverException.class,
                        () -> new CountMongoCommand(d).setDb("t").setColl("c").setQuery(q).execute()));
                assertTrue(cc == 11601 || cc == 139, "count " + payload + " code=" + cc);

                int dc;
                try {
                    dc = writeErrorCode(new DeleteMongoCommand(d).setDb("t").setColl("c")
                            .addDelete(Doc.of("q", q, "limit", 1)).setRaiseOnWriteErrors(false).execute());
                } catch (MorphiumDriverException e) {
                    dc = code(e);
                }
                assertTrue(dc == 11601 || dc == 139, "delete " + payload + " code=" + dc);

                int uc;
                try {
                    uc = writeErrorCode(new UpdateMongoCommand(d).setDb("t").setColl("c")
                            .addUpdate(q, Doc.of("$set", Doc.of("z", 1)), null, false, false, null, null, null)
                            .setRaiseOnWriteErrors(false).execute());
                } catch (MorphiumDriverException e) {
                    uc = code(e);
                }
                assertTrue(uc == 11601 || uc == 139, "update " + payload + " code=" + uc);

                assertEquals(2, new FindCommand(d).setDb("t").setColl("c").setFilter(Doc.of()).execute().size());
                assertEquals(List.of(1), ids(d, "c", "this.a == 1"));
            }
        } finally {
            d.close();
        }
    }

    @Test
    public void mapReduceAndExprFunctionPayloadsAreGuarded() throws Exception {
        InMemoryDriver d = driver();
        d.setJavascriptTimeoutMs(200);
        try {
            for (String payload : List.of("(()=>{ while(true){} })()", "function(){ while(true){} }")) {
                MorphiumDriverException mapErr = assertThrows(MorphiumDriverException.class,
                        () -> new MapReduceCommand(d).setDb("t").setColl("c").setMap(payload)
                                .setReduce("function(k,v){return 1}").setOutConfig(Doc.of("inline", 1)).execute());
                assertTrue(code(mapErr) == 11601 || code(mapErr) == 139, mapErr.getMessage());
                MorphiumDriverException redErr = assertThrows(MorphiumDriverException.class,
                        () -> new MapReduceCommand(d).setDb("t").setColl("c").setMap("function(){emit(1,1)}")
                                .setReduce(payload).setOutConfig(Doc.of("inline", 1)).execute());
                assertTrue(code(redErr) == 11601 || code(redErr) == 139, redErr.getMessage());
                MorphiumDriverException finErr = assertThrows(MorphiumDriverException.class,
                        () -> new MapReduceCommand(d).setDb("t").setColl("c").setMap("function(){emit(1,1)}")
                                .setReduce("function(k,v){return 1}").setFinalize(payload)
                                .setOutConfig(Doc.of("inline", 1)).execute());
                assertTrue(code(finErr) == 11601 || code(finErr) == 139, finErr.getMessage());
            }
            for (String payload : List.of("function(){ while(true){} }", "function(){}), (function(){ while(true){} })(")) {
                JsSandbox.setTimeoutMs(200);
                MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                        () -> Expr.function(payload, List.of()).evaluate(Doc.of()));
                assertTrue(code(ex) == 11601 || code(ex) == 139, ex.getMessage());
            }
        } finally {
            JsSandbox.resetForTest();
            d.close();
        }
    }

    @Test
    public void streamedAndEmittedCodeCannotBeInjectedAgain() throws Exception {
        InMemoryDriver d = driver();
        try {
            String key = "a\\\"; globalThis.z=1; //";
            MapReduceCommand cmd = new MapReduceCommand(d).setDb("t").setColl("inject")
                    .setMap("function(){ emit(this.k, this.v); }")
                    .setReduce("function(k, vals){ return [k, vals, typeof globalThis.z]; }")
                    .setOutConfig(Doc.of("inline", 1));
            new InsertMongoCommand(d).setDb("t").setColl("inject").setDocuments(List.of(
                    Doc.of("_id", 10, "k", key, "v", 1))).execute();
            List<Map<String, Object>> rows = cmd.execute();
            assertEquals(1, rows.size());
            assertEquals(key, rows.get(0).get("_id"));
            List<?> value = (List<?>) rows.get(0).get("value");
            assertEquals(key, value.get(0));
            assertEquals("undefined", value.get(2));

            Object echo = Expr.function("function(x){ return x; }", List.of(Expr.field("v")))
                    .evaluate(Doc.of("v", key));
            assertEquals(key, echo);
        } finally {
            d.close();
        }
    }
    @Test
    public void conversionAndMemoryAreGuardedAndCoded() throws Exception {
        InMemoryDriver d = driver();
        d.setJavascriptTimeoutMs(300);
        try {
            JsSandbox.setTimeoutMs(300);
            MorphiumDriverException getter = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ return { get a(){ while(true){} } }; }", List.of()).evaluate(Doc.of()));
            assertEquals(11601, code(getter), getter.getMessage());
            MorphiumDriverException proxy = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ return new Proxy({}, { ownKeys: function(){ while(true){} } }); }", List.of())
                            .evaluate(Doc.of()));
            assertEquals(11601, code(proxy), proxy.getMessage());

            MorphiumDriverException sparse = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ return new Array(4294967295); }", List.of()).evaluate(Doc.of()));
            assertEquals(139, code(sparse), sparse.getMessage());
            assertTrue(sparse.getMessage().contains("1000000"), sparse.getMessage());

            MorphiumDriverException deep = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ var a=[]; for(var i=0;i<1000;i++){a=[a];} return a; }", List.of())
                            .evaluate(Doc.of()));
            assertEquals(139, code(deep), deep.getMessage());
            assertTrue(deep.getMessage().contains("depth"), deep.getMessage());

            MorphiumDriverException cycle = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ var a={}; a.self=a; return a; }", List.of()).evaluate(Doc.of()));
            assertEquals(139, code(cycle), cycle.getMessage());
            assertTrue(cycle.getMessage().contains("nesting"), cycle.getMessage());

            String big = "x".repeat(9_000_000);
            MorphiumDriverException in = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(x){ return x.length; }", List.of(Expr.field("s")))
                            .evaluate(Doc.of("s", big)));
            assertEquals(139, code(in), in.getMessage());
            assertTrue(in.getMessage().contains("conversion limit"), in.getMessage());

            MorphiumDriverException out = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ return 'x'.repeat(17000000); }", List.of()).evaluate(Doc.of()));
            assertEquals(139, code(out), out.getMessage());
            assertTrue(out.getMessage().toLowerCase().contains("memory"), out.getMessage());

            MorphiumDriverException emitCount = assertThrows(MorphiumDriverException.class,
                    () -> new MapReduceCommand(d).setDb("t").setColl("c")
                            .setMap("function(){ for(var i=0;i<100001;i++){ emit(i,1); } }")
                            .setReduce("function(k,v){return 1}").setOutConfig(Doc.of("inline", 1)).execute());
            assertEquals(139, code(emitCount), emitCount.getMessage());
            assertTrue(emitCount.getMessage().contains("emit count"), emitCount.getMessage());

            MorphiumDriverException emitBytes = assertThrows(MorphiumDriverException.class,
                    () -> new MapReduceCommand(d).setDb("t").setColl("c")
                            .setMap("function(){ emit(1, 'x'.repeat(9000000)); }")
                            .setReduce("function(k,v){return 1}").setOutConfig(Doc.of("inline", 1)).execute());
            assertEquals(139, code(emitBytes), emitBytes.getMessage());
            assertTrue(emitBytes.getMessage().contains("emit size"), emitBytes.getMessage());
        } finally {
            JsSandbox.resetForTest();
            d.close();
        }
    }

    @Test
    public void largeCollectionTimeoutsAlwaysCarryCode() throws Exception {
        InMemoryDriver d = new InMemoryDriver();
        d.setExpireCheck(3_600_000);
        d.connect();
        try {
            List<Map<String, Object>> docs = new ArrayList<>();
            for (int i = 0; i < 20_000; i++) {
                docs.add(Doc.of("_id", i, "a", i, "sub", Doc.of("l", List.of(1, 2, 3, 4, 5), "m", Doc.of("x", 1))));
            }
            new InsertMongoCommand(d).setDb("t").setColl("big").setDocuments(docs).execute();
            d.setJavascriptTimeoutMs(100);
            for (int i = 0; i < 40; i++) {
                MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                        () -> new FindCommand(d).setDb("t").setColl("big")
                                .setFilter(Doc.of("$where", "this.a < 0")).execute());
                assertEquals(11601, code(ex), "run " + i + ": " + ex.getMessage());
            }
        } finally {
            d.close();
        }
    }

    @Test
    public void perDriverSwitchAndTimeoutAreIndependent() throws Exception {
        InMemoryDriver x = driver();
        InMemoryDriver y = driver();
        try {
            x.setServerSideJavascriptEnabled(false);
            assertEquals(List.of(1), ids(y, "c", "this.a == 1"));
            MorphiumDriverException xw = assertThrows(MorphiumDriverException.class,
                    () -> ids(x, "c", "true"));
            assertEquals(6108304, code(xw));
            int uc;
            try {
                uc = writeErrorCode(new UpdateMongoCommand(x).setDb("t").setColl("c")
                        .addUpdate(Doc.of("$where", "true"), Doc.of("$set", Doc.of("z", 1)), null, false, false, null, null, null)
                        .setRaiseOnWriteErrors(false).execute());
            } catch (MorphiumDriverException e) {
                uc = code(e);
            }
            assertEquals(6108304, uc);

            x.setServerSideJavascriptEnabled(true);
            x.setJavascriptTimeoutMs(100);
            y.setJavascriptTimeoutMs(0);
            long start = System.nanoTime();
            MorphiumDriverException xt = assertThrows(MorphiumDriverException.class,
                    () -> ids(x, "c", "var s=Date.now(); while(Date.now()-s<1000){}; true"));
            assertEquals(11601, code(xt));
            assertTrue((System.nanoTime() - start) / 1_000_000 < 3000);
            assertEquals(List.of(1), ids(y, "c", "this.a == 1"));
            assertEquals(100, x.getJavascriptTimeoutMs());
            assertEquals(0, y.getJavascriptTimeoutMs());

            JsSandbox.setTimeoutMs(150);
            MorphiumDriverException outside = assertThrows(MorphiumDriverException.class,
                    () -> Expr.function("function(){ while(true){} }", List.of()).evaluate(Doc.of()));
            assertEquals(11601, code(outside));
            JsSandbox.setTimeoutMs(60000);
        } finally {
            JsSandbox.resetForTest();
            x.close();
            y.close();
        }
    }

    @Test
    public void scopeHolderBytecodeHasNoGraalReferences() throws Exception {
        byte[] bytes;
        try (var in = JsCommandScope.class.getResourceAsStream("JsCommandScope.class")) {
            assertNotNull(in, "JsCommandScope.class resource");
            bytes = in.readAllBytes();
        }
        // Proof method: raw class-file UTF8 constant-pool scan plus reflection over fields and method signatures.
        String raw = new String(bytes, StandardCharsets.ISO_8859_1);
        assertFalse(raw.contains("org/graalvm"), "constant pool must not name any org/graalvm class");
        assertFalse(raw.contains("org.graalvm"), "constant pool must not name any org.graalvm class");
        for (var f : JsCommandScope.class.getDeclaredFields()) {
            assertFalse(f.getType().getName().startsWith("org.graalvm"), f.getName());
            assertFalse(f.getGenericType().getTypeName().contains("org.graalvm"), f.getName());
        }
        for (var m : JsCommandScope.class.getDeclaredMethods()) {
            assertFalse(m.getReturnType().getName().startsWith("org.graalvm"), m.getName());
            for (var p : m.getParameterTypes()) {
                assertFalse(p.getName().startsWith("org.graalvm"), m.getName());
            }
            for (var ex : m.getExceptionTypes()) {
                assertFalse(ex.getName().startsWith("org.graalvm"), m.getName());
            }
        }
        JsSandbox.resetContextCount();
        try (JsCommandScope s = JsCommandScope.open(0, true, 1000)) {
            assertEquals(1, s.timeoutMs() / 1000);
        }
        assertEquals(0, JsSandbox.contextCount(), "opening/closing a scope without a script creates no context");
    }
    @Test
    public void inMemoryCommandsHonorMaxTimeMS() throws Exception {
        InMemoryDriver d = driver();
        try {
            Map<String, Object> w = Doc.of("$where", "while(true){}");
            List<Map<String, Object>> cmds = List.of(
                    Doc.of("find", "c", "filter", w, "maxTimeMS", 150, "$db", "t"),
                    Doc.of("count", "c", "query", w, "maxTimeMS", 150, "$db", "t"),
                    Doc.of("distinct", "c", "key", "a", "query", w, "maxTimeMS", 150, "$db", "t"),
                    Doc.of("update", "c", "updates", List.of(Doc.of("q", w, "u", Doc.of("$set", Doc.of("z", 1)),
                            "multi", false, "upsert", false)), "maxTimeMS", 150, "$db", "t"),
                    Doc.of("delete", "c", "deletes", List.of(Doc.of("q", w, "limit", 1)), "maxTimeMS", 150, "$db", "t"),
                    Doc.of("aggregate", "c", "pipeline", List.of(Doc.of("$match", Doc.of("$expr",
                            Expr.function("function(){ while(true){} }", List.of())))),
                            "cursor", Doc.of(), "maxTimeMS", 150, "$db", "t"),
                    Doc.of("mapReduce", "c", "map", "function(){ while(true){} }",
                            "reduce", "function(k,v){return 1}", "out", Doc.of("inline", 1), "maxTimeMS", 150, "$db", "t"));
            for (Map<String, Object> cmd : cmds) {
                long start = System.nanoTime();
                int c = runGeneric(d, cmd);
                long ms = (System.nanoTime() - start) / 1_000_000;
                assertEquals(50, c, String.valueOf(cmd.keySet()) + " elapsed=" + ms);
                assertTrue(ms < 3000, String.valueOf(cmd.keySet()) + " took " + ms + " ms");
                assertEquals(List.of(1), ids(d, "c", "this.a == 1"));
            }
        } finally {
            d.close();
        }
    }

    @Test
    public void longIdsTruthinessAndMapReduceErrorCode() throws Exception {
        InMemoryDriver d = driver();
        try {
            new InsertMongoCommand(d).setDb("t").setColl("nums").setDocuments(List.of(
                    Doc.of("_id", 1, "l", 5L), Doc.of("_id", 2, "l", 1L << 60))).execute();
            assertEquals(List.of(1), ids(d, "nums", "typeof this.l == 'number' && this.l === 5"));
            assertEquals(List.of(2), ids(d, "nums", "typeof this.l == 'number' && this.l > 5"));
            new InsertMongoCommand(d).setDb("t").setColl("truth").setDocuments(List.of(
                    Doc.of("_id", 1, "v", 0L), Doc.of("_id", 2, "v", 1L))).execute();
            assertEquals(List.of(2), ids(d, "truth", "this.v"));

            Object num = JsSandbox.evaluateFunction(
                    "function(){ return [2147483647, 2147483648, 9007199254740992, 9007199254740993, 1.5]; }", List.of());
            assertEquals(Arrays.asList(2147483647, 2147483648L, 9007199254740992L, 9007199254740992L, 1.5), num);

            String hex = new ObjectId().toHexString();
            Object real = JsSandbox.evaluateFunction("function(x){ return x; }", List.of(new ObjectId(hex)));
            assertEquals(new ObjectId(hex), real);
            Object fake = JsSandbox.evaluateFunction(
                    "function(){ return { __morphiumIdType: 'ObjectId', str: 'zz' }; }", List.of());
            Map<?, ?> fm = assertInstanceOf(Map.class, fake);
            assertEquals("zz", fm.get("str"));
            assertFalse(fm.values().stream().allMatch(v -> v instanceof ObjectId));

            MorphiumDriverException mr = assertThrows(MorphiumDriverException.class,
                    () -> new MapReduceCommand(d).setDb("t").setColl("c")
                            .setMap("function(){ throw new Error('boom'); }")
                            .setReduce("function(k,v){return 1}").setOutConfig(Doc.of("inline", 1)).execute());
            assertEquals(139, code(mr), mr.getMessage());
        } finally {
            d.close();
        }
    }

    @Test
    public void mapReduceResultTypesStayBsonValues() throws Exception {
        InMemoryDriver d = driver();
        try {
            String hex = new ObjectId().toHexString();
            new InsertMongoCommand(d).setDb("t").setColl("types").setDocuments(List.of(
                    Doc.of("_id", 1, "k", 1, "v", 3),
                    Doc.of("_id", 2, "k", 2.5, "v", 1.5),
                    Doc.of("_id", 3, "k", "d", "v", new Date(0)),
                    Doc.of("_id", 4, "k", "o", "v", new ObjectId(hex)),
                    Doc.of("_id", 5, "k", "m", "v", Doc.of("n", 1)),
                    Doc.of("_id", 6, "k", "a", "v", List.of(1, "x")))).execute();
            List<Map<String, Object>> res = new MapReduceCommand(d).setDb("t").setColl("types")
                    .setMap("function(){ emit(this.k, this.v); }")
                    .setReduce("function(k, v){ return v[0]; }")
                    .setOutConfig(Doc.of("inline", 1)).execute();
            Map<Object, Object> byKey = new java.util.LinkedHashMap<>();
            for (Map<String, Object> row : res) {
                byKey.put(row.get("_id"), row.get("value"));
            }
            assertEquals(3, byKey.get(1));
            assertInstanceOf(Integer.class, byKey.get(1));
            assertEquals(1.5, byKey.get(2.5));
            assertInstanceOf(Double.class, byKey.get(2.5));
            assertEquals(new Date(0), byKey.get("d"));
            assertInstanceOf(Date.class, byKey.get("d"));
            assertInstanceOf(de.caluga.morphium.driver.MorphiumId.class, byKey.get("o"));
            assertEquals(hex, byKey.get("o").toString());
            assertInstanceOf(Map.class, byKey.get("m"));
            assertInstanceOf(List.class, byKey.get("a"));
        } finally {
            d.close();
        }
    }
}
