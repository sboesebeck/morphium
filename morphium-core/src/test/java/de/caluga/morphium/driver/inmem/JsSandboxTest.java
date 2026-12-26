package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("inmemory")
@Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class JsSandboxTest {

    @BeforeEach
    public void setup() {
        JsSandbox.resetForTest();
    }

    @AfterEach
    public void teardown() {
        JsSandbox.resetForTest();
    }

    @Test
    public void sandboxBlocksHostAndScriptingBuiltins() {
        Object types = JsSandbox.evaluateFunction(
                "function(){ return [typeof Polyglot, typeof load, typeof require, typeof print, typeof console].join(','); }",
                List.of());
        assertEquals("undefined,undefined,undefined,undefined,undefined", types);

        MorphiumDriverException javaType = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evalWhere("function(){ return Java.type('java.lang.System').getProperty('java.version'); }", Doc.of("a", 1)));
        assertEquals(139, ((Number) javaType.getMongoCode()).intValue());

        MorphiumDriverException fileRead = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evalWhere("function(){ return new java.io.File('/etc/passwd').exists(); }", Doc.of("a", 1)));
        assertEquals(139, ((Number) fileRead.getMongoCode()).intValue());
    }

    @Test
    public void argumentsAreDataNeverCode() {
        String backslash = "a\\";
        String injection = "\"); while(true){}; (\"";
        String newline = "a\nb";
        for (String s : List.of(backslash, injection, newline)) {
            assertEquals(s, JsSandbox.evaluateFunction("function(x){ return x; }", List.of(s)));
        }
        String oldInjection = "\\\"+String(1337*2)) //";
        assertEquals(oldInjection, JsSandbox.evaluateFunction("function(x){ return x; }", List.of(oldInjection)));
    }

    @Test
    public void valuesConvertStructurallyAndDocumentsAreCopied() {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("a", 5);
        doc.put("sub", Doc.of("b", 2));
        doc.put("arr", new ArrayList<>(List.of(1, 2)));
        String idHex = new ObjectId().toHexString();
        doc.put("oid", new ObjectId(idHex));
        Date date = new Date(123456789L);
        doc.put("date", date);
        assertTrue(JsSandbox.evalWhere("function(){ this.a = 99; return this.sub.b == 2 && this.arr[0] == 1 && this === obj; }", doc));
        assertEquals(5, doc.get("a"), "the script must get a copy, not the stored document");
        assertTrue(JsSandbox.evalWhere("function(){ return this.oid.str == '" + idHex + "' && this.oid.valueOf() == '" + idHex
                + "' && this.oid.toString() == 'ObjectId(\"" + idHex + "\")' && this.date.getTime() == 123456789; }", doc));

        Map<String, Object> arg = Doc.of("n", 1, "arr", List.of("x", 2), "when", date, "id", new MorphiumId(idHex), "re", Pattern.compile("a+", Pattern.CASE_INSENSITIVE));
        @SuppressWarnings("unchecked")
        Map<String, Object> ret = (Map<String, Object>) JsSandbox.evaluateFunction(
                "function(x){ return { n: x.n, arr: x.arr, when: x.when, id: x.id, re: x.re.test('AAA'), undef: undefined }; }",
                List.of(arg));
        assertEquals(1, ((Number) ret.get("n")).intValue());
        assertEquals(List.of("x", 2), ret.get("arr"));
        assertInstanceOf(Date.class, ret.get("when"));
        assertEquals(date.getTime(), ((Date) ret.get("when")).getTime());
        assertEquals(new MorphiumId(idHex), ret.get("id"));
        assertEquals(Boolean.TRUE, ret.get("re"));
        assertTrue(ret.containsKey("undef"));
        assertEquals(null, ret.get("undef"));

        Object num = JsSandbox.evaluateFunction("function(){ return [1, 2147483648, 1.5, null, undefined]; }", List.of());
        assertEquals(Arrays.asList(1, 2147483648L, 1.5, null, null), num);
    }

    @Test
    public void unsupportedDocumentFieldIsOpaqueButFunctionArgumentIsRefused() {
        Map<String, Object> doc = Doc.of("a", 1, "bd", new BigDecimal("1.5"));
        assertTrue(JsSandbox.evalWhere("function(){ return this.a == 1 && typeof this.bd == 'object'; }", doc));

        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evaluateFunction("function(x){ return x; }", List.of(new BigDecimal("1.5"))));
        assertTrue(ex.getMessage().contains("Unsupported") || ex.getMessage().contains("unsupported"), ex.getMessage());
    }

    @Test
    public void contextCreatedOncePerScopeAndNotReusedAcrossScopes() {
        JsSandbox.resetContextCount();
        try (JsCommandScope s = JsSandbox.openScope(0)) {
            for (int i = 0; i < 1000; i++) {
                assertTrue(JsSandbox.evalWhere("this.a >= 0", Doc.of("a", i)));
            }
            assertEquals(1, JsSandbox.contextCount(), "one context per command scope");
            assertTrue(JsSandbox.evalWhere("function(){ globalThis.leak = 1; return true; }", Doc.of()));
        }
        assertEquals(1, JsSandbox.contextCount());
        try (JsCommandScope s = JsSandbox.openScope(0)) {
            assertEquals("undefined", JsSandbox.evaluateFunction("function(){ return typeof globalThis.leak; }", List.of()));
            assertEquals(2, JsSandbox.contextCount());
        }
    }

    /**
     * A recursion is ended by the call count, not by the Java stack (a stack overflow inside the
     * engine can leave one of its locks held for good).
     */
    @Test
    public void recursionIsEndedByTheCallDepthLimit() {
        String rec = "function(){ function f(n){ return n==0 ? 0 : 1+f(n-1) }; return f(%d); }";
        assertEquals(140, ((Number) JsSandbox.evaluateFunction(String.format(rec, 140), List.of())).intValue());
        for (String deep : List.of(String.format(rec, JsSandbox.MAX_CALL_DEPTH + 10),
                "function(){ function f(){ return f() }; return f(); }",
                "function(){ function f(){ return [1].map(f) }; return f(); }")) {
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                    () -> JsSandbox.evaluateFunction(deep, List.of()), deep);
            assertEquals(139, ((Number) ex.getMongoCode()).intValue(), deep);
            assertTrue(ex.getMessage().contains("nested deeper than " + JsSandbox.MAX_CALL_DEPTH), ex.getMessage());
        }
        MorphiumDriverException where = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evalWhere("function(){ function f(){ return f() }; return f(); }", Doc.of("a", 1)));
        assertEquals(139, ((Number) where.getMongoCode()).intValue());
        // the count is exact after returns and after a refusal: 1000 recursions of depth 100 in one
        // call, and a script that catches the refusal goes on
        assertEquals(100000, ((Number) JsSandbox.evaluateFunction(
                "function(){ function f(n){ return n==0 ? 0 : 1+f(n-1) }; var t=0; for (var i=0;i<1000;i++) t+=f(100); return t; }",
                List.of())).intValue());
        assertEquals(140, ((Number) JsSandbox.evaluateFunction(
                "function(){ function g(){ return g() }; try { g() } catch(e) {} function f(n){ return n==0 ? 0 : 1+f(n-1) }; return f(140); }",
                List.of())).intValue());
        // catching the refusal again and again must not lower the count: this once reached 2009 levels
        // and the end of the Java stack
        Object drained = JsSandbox.evaluateFunction(
                "function(){ var max=0; function deep(d){ if (d>max) max=d; return deep(d+1) } "
                + "function at(n){ if (n>0) return at(n-1); "
                + "for (var i=0;i<400;i++){ try { deep(101) } catch(e) {} } } at(100); return max; }", List.of());
        assertTrue(((Number) drained).intValue() <= JsSandbox.MAX_CALL_DEPTH + 5, "reached depth " + drained);
        // an error of the script's own after a caught refusal keeps its own message
        MorphiumDriverException own = assertThrows(MorphiumDriverException.class, () -> JsSandbox.evaluateFunction(
                "function(){ function g(){ return g() }; try { g() } catch(e) {} throw new Error('my own error'); }", List.of()));
        assertTrue(own.getMessage().contains("my own error"), own.getMessage());
        assertTrue(JsSandbox.evalWhere("this.a == 1", Doc.of("a", 1)));
    }

    /**
     * Stopping a script must not leave the calling thread's interrupt flag set: the thread serves the
     * next command, and its first blocking call would fail with an InterruptedException. Measured before
     * the fix: the flag was left behind in about 2 of 100 stopped scripts.
     */
    @Test
    public void stoppedScriptLeavesNoInterruptFlagBehind() {
        JsSandbox.setTimeoutMs(300);
        int leaked = 0;
        for (int i = 0; i < 120; i++) {
            assertThrows(MorphiumDriverException.class,
                    () -> JsSandbox.evalWhere("function f(){try{f()}catch(e){f()}}; f()", Doc.of("a", 1)));
            if (Thread.interrupted()) {
                leaked++;
            }
        }
        assertEquals(0, leaked, "interrupt flags left behind in 120 stopped scripts");
        // an interrupt that was pending before the script started is the caller's and stays, for a short
        // script and for one that is stopped
        for (String script : List.of("this.a == 1", "while(true){}")) {
            Thread.currentThread().interrupt();
            try {
                JsSandbox.evalWhere(script, Doc.of("a", 1));
            } catch (MorphiumDriverException expectedOrNot) {
                // an interrupted caller may get an error; what matters is the flag
            }
            assertTrue(Thread.interrupted(), "the caller's own interrupt must survive: " + script);
        }
        // an interrupt that arrives while the script runs, long before the limit, ends the script as
        // interrupted (not as a time limit) and stays set
        JsSandbox.setTimeoutMs(20000);
        Thread caller = Thread.currentThread();
        Thread other = new Thread(() -> {
            try {
                Thread.sleep(300);
            } catch (InterruptedException ignored) {
            }
            caller.interrupt();
        });
        other.start();
        long start = System.nanoTime();
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evalWhere("while(true){}", Doc.of("a", 1)));
        assertTrue((System.nanoTime() - start) / 1_000_000 < 10000, "ended by the interrupt, not by the limit");
        assertTrue(ex.getMessage().contains("was interrupted"), ex.getMessage());
        assertTrue(Thread.interrupted(), "an interrupt from outside must stay set");
    }

    @Test
    public void timeoutsStopBusyLoopRecursionAndRegexAndThreadRecovers() {
        JsSandbox.setTimeoutMs(300);
        for (String script : List.of(
                "while(true){}",
                "function f(){try{f()}catch(e){f()}}; f()",
                "function(){ var r=/(a+)+b/; var s='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'+'c'; while(true){ r.test(s); } }")) {
            long start = System.nanoTime();
            MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                    () -> JsSandbox.evalWhere(script, Doc.of("a", 1)), script);
            long ms = (System.nanoTime() - start) / 1_000_000;
            assertEquals(11601, ((Number) ex.getMongoCode()).intValue(), script);
            assertTrue(ms < 3000, script + " took " + ms + " ms");
            assertTrue(ex.getMessage().contains("$where"), ex.getMessage());
            assertTrue(ex.getMessage().contains("300"), ex.getMessage());
        }
        assertTrue(JsSandbox.evalWhere("this.a == 1", Doc.of("a", 1)));

        JsSandbox.setTimeoutMs(0);
        long start = System.nanoTime();
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class, () -> {
            try (JsCommandScope s = JsSandbox.openScope(200)) {
                JsSandbox.evalWhere("while(true){}", Doc.of());
            }
        });
        assertEquals(50, ((Number) ex.getMongoCode()).intValue());
        assertTrue((System.nanoTime() - start) / 1_000_000 < 3000);
        assertTrue(JsSandbox.evalWhere("this.a == 1", Doc.of("a", 1)));
    }

    @Test
    public void missingEngineFailsWithCodedError() {
        JsSandbox.setEngineAvailableForTest(false);
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evaluateFunction("function(){ return 1; }", List.of()));
        assertEquals(31264, ((Number) ex.getMongoCode()).intValue());
        assertTrue(ex.getMessage().contains("GraalJS"), ex.getMessage());
    }

    @Test
    public void resourceExhaustionIsCodedAsMemoryAndContextIsDiscarded() {
        MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                () -> JsSandbox.evaluateFunction("function(){ return 'x'.repeat(17000000).length; }", List.of()));
        assertEquals(139, ((Number) ex.getMongoCode()).intValue(), ex.getMessage());
        assertTrue(ex.getMessage().toLowerCase().contains("memory"), ex.getMessage());
        assertEquals("ok", JsSandbox.evaluateFunction("function(){ return 'ok'; }", List.of()));
    }
}
