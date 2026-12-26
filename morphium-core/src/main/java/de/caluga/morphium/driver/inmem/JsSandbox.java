package de.caluga.morphium.driver.inmem;

import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.EnvironmentAccess;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.management.ExecutionListener;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import org.bson.types.ObjectId;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * The single place that evaluates client-supplied JavaScript in the in-memory driver and
 * PoppyDB. Internal API, not part of the public Morphium contract.
 */
public final class JsSandbox {
    static final long DEFAULT_TIMEOUT_MS = 60_000L;
    static final int CODE_MAX_TIME_MS = 50;
    static final int CODE_INTERRUPTED = 11601;
    static final int CODE_SCRIPT = 139;
    static final int CODE_MEMORY = 139;
    static final int CODE_BAD_VALUE = 2;
    static final int CODE_JS_DISABLED_WHERE = 6108304;
    static final int CODE_JS_DISABLED = 31264;

    private static final Object ENGINE_LOCK = new Object();
    private static volatile Engine engine;
    private static volatile ExecutionListener listener;
    private static final ThreadLocal<Scope> CURRENT = new ThreadLocal<>();
    private static final AtomicLong CONTEXT_CREATIONS = new AtomicLong();
    private static volatile long timeoutMs = DEFAULT_TIMEOUT_MS;
    private static volatile boolean enabled = true;
    private static volatile Boolean engineAvailableOverride;

    private static final OutputStream NULL_OUT = OutputStream.nullOutputStream();
    private static final InputStream EMPTY_IN = InputStream.nullInputStream();

    private static final ScheduledThreadPoolExecutor WATCHDOG = new ScheduledThreadPoolExecutor(2, r -> {
        Thread t = new Thread(r, "morphium-js-watchdog");
        t.setDaemon(true);
        return t;
    });

    static {
        WATCHDOG.setRemoveOnCancelPolicy(true);
        WATCHDOG.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    private JsSandbox() {
    }

    private static final class DeadlineReached extends RuntimeException {
        DeadlineReached() {
            super("JavaScript deadline reached", null, false, false);
        }
    }

    private static Engine getEngine() {
        Engine e = engine;
        if (e != null) {
            return e;
        }
        synchronized (ENGINE_LOCK) {
            e = engine;
            if (e == null) {
                if (Boolean.FALSE.equals(engineAvailableOverride)) {
                    throw missingEngine();
                }
                try {
                    e = Engine.newBuilder()
                        .allowExperimentalOptions(true)
                        .option("engine.WarnInterpreterOnly", "false")
                        .out(NULL_OUT).err(NULL_OUT)
                        .build();
                    listener = ExecutionListener.newBuilder()
                        .roots(true)
                        .onEnter(JsSandbox::onEnter)
                        .attach(e);
                    engine = e;
                } catch (RuntimeException | LinkageError ex) {
                    throw missingEngine();
                }
            }
        }
        return e;
    }

    private static void onEnter(org.graalvm.polyglot.management.ExecutionEvent event) {
        Scope s = CURRENT.get();
        if (s != null && s.isPastDeadline()) {
            s.deadlineExceeded = true;
            throw new DeadlineReached();
        }
    }

    static MorphiumDriverException coded(int code, String message) {
        return coded(code, message, null);
    }

    static MorphiumDriverException coded(int code, String message, Throwable cause) {
        MorphiumDriverException ex = cause == null ? new MorphiumDriverException(message)
                                      : new MorphiumDriverException(message, cause);
        ex.setMongoCode(code);
        return ex;
    }

    private static MorphiumDriverException missingEngine() {
        return coded(CODE_JS_DISABLED,
                "JavaScript is not available: add org.graalvm.polyglot:js (GraalJS) to the classpath");
    }

    static void checkEnabled(String operator) {
        if (!enabled) {
            if ("$where".equals(operator)) {
                throw coded(CODE_JS_DISABLED_WHERE, "no globalScriptEngine in $where parsing", null);
            }
            throw coded(CODE_JS_DISABLED,
                    "Cannot run server-side javascript without the javascript engine enabled", null);
        }
    }

    static final class Scope implements AutoCloseable {
        private final boolean owner;
        private final long limitMs;
        private final long deadlineNanos;
        private final int timeoutCode;
        private Context context;
        private final Map<String, Value> functions = new HashMap<>();
        private final Map<String, CompiledWhere> wheres = new HashMap<>();
        private Value hCallWithDoc;
        private Value hEvalWithThis;
        private Value hCompileCheck;
        private Value hMkObj;
        private Value hMkArr;
        private Value hMkDate;
        private Value hMkOid;
        private Value hMkRegex;
        private Value hIsDate;
        private Value hMkOpaque;
        private String operator = "JavaScript";
        private boolean closed;
        private volatile boolean evalActive;
        private volatile boolean deadlineExceeded;

        private static final class CompiledWhere {
            final int kind; // 0 = function, 1 = return body, 2 = eval source
            final Value fn;
            CompiledWhere(int kind, Value fn) {
                this.kind = kind;
                this.fn = fn;
            }
        }

        private Scope(boolean owner, long maxTimeMs) {
            this.owner = owner;
            if (!owner) {
                this.limitMs = 0;
                this.deadlineNanos = 0;
                this.timeoutCode = 0;
                return;
            }
            long script = timeoutMs;
            long cmd = maxTimeMs > 0 ? maxTimeMs : 0;
            long limit;
            int code;
            if (cmd > 0 && (script <= 0 || cmd <= script)) {
                limit = cmd;
                code = CODE_MAX_TIME_MS;
            } else if (script > 0) {
                limit = script;
                code = CODE_INTERRUPTED;
            } else {
                limit = 0;
                code = 0;
            }
            this.limitMs = limit;
            this.timeoutCode = code;
            this.deadlineNanos = limit > 0 ? System.nanoTime() + limit * 1_000_000L : 0L;
        }

        boolean isPastDeadline() {
            return deadlineNanos != 0 && System.nanoTime() - deadlineNanos >= 0;
        }

        private void ensureContext() {
            if (context != null) {
                return;
            }
            checkEnabled(operator);
            try {
                Context c = Context.newBuilder("js")
                    .engine(getEngine())
                    .allowExperimentalOptions(true)
                    .allowHostAccess(HostAccess.NONE)
                    .allowHostClassLookup(s -> false)
                    .allowIO(org.graalvm.polyglot.io.IOAccess.NONE)
                    .allowNativeAccess(false)
                    .allowCreateThread(false)
                    .allowCreateProcess(false)
                    .allowEnvironmentAccess(EnvironmentAccess.NONE)
                    .allowPolyglotAccess(PolyglotAccess.NONE)
                    .option("js.load", "false")
                    .option("js.graal-builtin", "false")
                    .option("js.console", "false")
                    .option("js.print", "false")
                    .option("js.string-length-limit", "16000000")
                    .option("js.java-package-globals", "false")
                    .option("js.polyglot-builtin", "false")
                    .option("js.commonjs-require", "false")
                    .option("js.worker", "false")
                    .option("js.webassembly", "false")
                    .option("js.shell", "false")
                    .in(EMPTY_IN).out(NULL_OUT).err(NULL_OUT)
                    .build();
                context = c;
                CONTEXT_CREATIONS.incrementAndGet();
                initHelpers();
            } catch (MorphiumDriverException e) {
                throw e;
            } catch (RuntimeException | LinkageError e) {
                if (deadlineExceeded || isPastDeadline()) {
                    discardContext();
                    throw timeoutException();
                }
                throw missingEngine();
            }
        }

        private void initHelpers() {
            hCallWithDoc = context.eval("js",
                    "(function(fn, doc){ globalThis.obj = doc; try { return fn.call(doc); } finally { globalThis.obj = null; } })");
            hEvalWithThis = context.eval("js",
                    "(function(src, doc){ globalThis.obj = doc; try { return (function(){ return eval(src); }).call(doc); } finally { globalThis.obj = null; } })");
            hCompileCheck = context.eval("js", "(function(src){ new Function(src); return true; })");
            hMkObj = context.eval("js", "(() => ({}))");
            hMkArr = context.eval("js", "(() => [])");
            hMkDate = context.eval("js", "((ms) => new Date(ms))");
            hMkOid = context.eval("js",
                    "(function(hex, type){ var o = { str: hex, valueOf: function(){ return hex; }, toString: function(){ return 'ObjectId(\"' + hex + '\")'; } };"
                    + " Object.defineProperty(o, '__morphiumIdType', { value: type, enumerable: false }); return o; })");
            hMkRegex = context.eval("js", "((src, flags) => new RegExp(src, flags))");
            hIsDate = context.eval("js", "((x) => x instanceof Date)");
            hMkOpaque = context.eval("js",
                    "(function(name){ var o = {}; Object.defineProperty(o, '__morphiumUnsupported', { value: name, enumerable: false }); return o; })");
        }

        private void discardContext() {
            Context c = context;
            context = null;
            hCallWithDoc = hEvalWithThis = hCompileCheck = hMkObj = hMkArr = hMkDate = hMkOid = hMkRegex = hIsDate = hMkOpaque = null;
            functions.clear();
            wheres.clear();
            if (c != null) {
                try {
                    c.close(true);
                } catch (Throwable ignored) {
                }
            }
        }

        private void watchdogTick() {
            if (!evalActive || closed || context == null || deadlineNanos == 0) {
                return;
            }
            if (System.nanoTime() - deadlineNanos < 0) {
                return;
            }
            deadlineExceeded = true;
            try {
                context.interrupt(java.time.Duration.ofMillis(20));
            } catch (Throwable ignored) {
            }
        }

        private MorphiumDriverException timeoutException() {
            String msg;
            if (timeoutCode == CODE_MAX_TIME_MS) {
                msg = operator + " exceeded maxTimeMS of " + limitMs + " ms (interrupted)";
            } else {
                msg = operator + " exceeded the JavaScript time limit of " + limitMs
                        + " ms (interrupted); change javascript-timeout-ms or set it to 0 for no limit";
            }
            return coded(timeoutCode, msg, null);
        }

        private MorphiumDriverException scriptError(String message, Throwable cause) {
            return coded(CODE_SCRIPT, operator + " failed: " + message, cause);
        }

        private static boolean isMemoryError(PolyglotException pe) {
            if (pe.isResourceExhausted()) {
                return true;
            }
            String m = pe.getMessage();
            if (m == null) {
                return false;
            }
            String lower = m.toLowerCase();
            return lower.contains("invalid string length") || lower.contains("out of memory")
                    || lower.contains("maximum string length") || lower.contains("allocation failed");
        }

        private Value invoke(Value fn, Object... args) {
            ensureContext();
            if (isPastDeadline()) {
                discardContext();
                throw timeoutException();
            }
            evalActive = true;
            ScheduledFuture<?> future = null;
            if (deadlineNanos != 0) {
                long delay = Math.max(0L, (deadlineNanos - System.nanoTime()) / 1_000_000L);
                future = WATCHDOG.scheduleWithFixedDelay(this::watchdogTick, delay, 20, TimeUnit.MILLISECONDS);
            }
            try {
                Value r = fn.execute(args);
                if (deadlineExceeded || isPastDeadline()) {
                    discardContext();
                    throw timeoutException();
                }
                return r;
            } catch (PolyglotException pe) {
                if (deadlineExceeded || isPastDeadline() || pe.isInterrupted() || pe.isCancelled()) {
                    discardContext();
                    throw timeoutException();
                }
                discardContext();
                if (isMemoryError(pe)) {
                    throw coded(CODE_MEMORY, operator + " failed: JavaScript memory exhausted: " + pe.getMessage(), pe);
                }
                throw scriptError(pe.getMessage(), pe);
            } catch (OutOfMemoryError oe) {
                discardContext();
                throw coded(CODE_MEMORY, operator + " failed: JavaScript memory exhausted", oe);
            } catch (RuntimeException re) {
                if (deadlineExceeded || isPastDeadline() || re instanceof DeadlineReached) {
                    discardContext();
                    throw timeoutException();
                }
                discardContext();
                throw scriptError(re.getMessage(), re);
            } finally {
                evalActive = false;
                if (future != null) {
                    future.cancel(false);
                }
            }
        }

        private Value evalScript(String source) {
            ensureContext();
            if (isPastDeadline()) {
                discardContext();
                throw timeoutException();
            }
            try {
                Value v = context.eval("js", source);
                if (deadlineExceeded || isPastDeadline()) {
                    discardContext();
                    throw timeoutException();
                }
                return v;
            } catch (PolyglotException pe) {
                if (deadlineExceeded || isPastDeadline() || pe.isInterrupted() || pe.isCancelled()) {
                    discardContext();
                    throw timeoutException();
                }
                discardContext();
                if (isMemoryError(pe)) {
                    throw coded(CODE_MEMORY, operator + " failed: JavaScript memory exhausted: " + pe.getMessage(), pe);
                }
                throw scriptError(pe.getMessage(), pe);
            } catch (RuntimeException re) {
                discardContext();
                throw scriptError(re.getMessage(), re);
            }
        }

        private CompiledWhere compileWhere(String source) {
            checkEnabled("$where");
            ensureContext();
            CompiledWhere cached = wheres.get(source);
            if (cached != null) {
                return cached;
            }
            String trimmed = source == null ? "" : source.trim();
            CompiledWhere cw;
            if (trimmed.startsWith("function") && trimmed.endsWith("}")) {
                Value fn = evalScript("(" + source + ")");
                if (fn == null || !fn.canExecute()) {
                    discardContext();
                    throw scriptError("$where source is not a function", null);
                }
                cw = new CompiledWhere(0, fn);
            } else if (trimmed.startsWith("return")) {
                Value fn = evalScript("(function(){\n" + source + "\n})");
                cw = new CompiledWhere(1, fn);
            } else {
                try {
                    hCompileCheck.execute(source);
                } catch (PolyglotException pe) {
                    discardContext();
                    throw scriptError("$where compile error: " + pe.getMessage(), pe);
                } catch (RuntimeException re) {
                    discardContext();
                    throw scriptError("$where compile error: " + re.getMessage(), re);
                }
                cw = new CompiledWhere(2, null);
            }
            wheres.put(source, cw);
            return cw;
        }

        private void checkWhereSource(String source) {
            operator = "$where";
            if (source == null) {
                throw coded(CODE_BAD_VALUE, "$where got bad type", null);
            }
            compileWhere(source);
        }

        boolean runWhere(String source, Map<String, Object> doc) {
            operator = "$where";
            checkEnabled("$where");
            if (!(source instanceof String)) {
                throw coded(CODE_BAD_VALUE, "$where got bad type", null);
            }
            ensureContext();
            CompiledWhere cw = compileWhere(source);
            Object jsDoc = toJs(doc, false);
            Value result;
            if (cw.kind == 2) {
                result = invoke(hEvalWithThis, source, jsDoc);
            } else {
                result = invoke(hCallWithDoc, cw.fn, jsDoc);
            }
            return truthy(result);
        }

        Object callFunction(String source, List<Object> args) {
            operator = "$function";
            checkEnabled("$function");
            ensureContext();
            Value fn = functions.get(source);
            if (fn == null) {
                fn = evalScript("(" + source + ")");
                if (fn == null || !fn.canExecute()) {
                    discardContext();
                    throw scriptError("$function source is not a function", null);
                }
                functions.put(source, fn);
            }
            Object[] jsArgs = new Object[args == null ? 0 : args.size()];
            for (int i = 0; i < jsArgs.length; i++) {
                jsArgs[i] = toJs(args.get(i), true);
            }
            Value r = invoke(fn, jsArgs);
            return fromJs(r);
        }

        Object toJs(Object o, boolean strict) {
            if (o == null) {
                return null;
            }
            if (o instanceof Boolean || o instanceof String) {
                return o;
            }
            if (o instanceof Integer || o instanceof Short || o instanceof Byte) {
                return ((Number) o).intValue();
            }
            if (o instanceof Long) {
                return o;
            }
            if (o instanceof Float || o instanceof Double) {
                return ((Number) o).doubleValue();
            }
            if (o instanceof Date) {
                return hMkDate.execute(((Date) o).getTime());
            }
            if (o instanceof ObjectId) {
                return hMkOid.execute(((ObjectId) o).toHexString(), "ObjectId");
            }
            if (o instanceof MorphiumId) {
                return hMkOid.execute(o.toString(), "MorphiumId");
            }
            if (o instanceof Pattern p) {
                StringBuilder flags = new StringBuilder();
                if ((p.flags() & Pattern.CASE_INSENSITIVE) != 0) flags.append('i');
                if ((p.flags() & Pattern.MULTILINE) != 0) flags.append('m');
                if ((p.flags() & Pattern.DOTALL) != 0) flags.append('s');
                return hMkRegex.execute(p.pattern(), flags.toString());
            }
            if (o instanceof Map<?, ?> m) {
                Value obj = hMkObj.execute();
                for (Map.Entry<?, ?> e : m.entrySet()) {
                    String key;
                    if (e.getKey() instanceof String) {
                        key = (String) e.getKey();
                    } else if (strict) {
                        throw coded(CODE_BAD_VALUE, "Unsupported JavaScript map key type: " + typeName(e.getKey()), null);
                    } else {
                        key = String.valueOf(e.getKey());
                    }
                    obj.putMember(key, toJs(e.getValue(), strict));
                }
                return obj;
            }
            if (o instanceof List<?> list) {
                Value arr = hMkArr.execute();
                int i = 0;
                for (Object item : list) {
                    arr.setArrayElement(i++, toJs(item, strict));
                }
                return arr;
            }
            if (o.getClass().isArray()) {
                int len = Array.getLength(o);
                Value arr = hMkArr.execute();
                for (int i = 0; i < len; i++) {
                    arr.setArrayElement(i, toJs(Array.get(o, i), strict));
                }
                return arr;
            }
            if (strict) {
                throw coded(CODE_BAD_VALUE, "Unsupported JavaScript argument type: " + typeName(o), null);
            }
            return hMkOpaque.execute(typeName(o));
        }

        private static String typeName(Object o) {
            return o == null ? "null" : o.getClass().getName();
        }

        Object fromJs(Value v) {
            if (v == null || v.isNull()) {
                return null;
            }
            if (v.isBoolean()) {
                return v.asBoolean();
            }
            if (v.isString()) {
                return v.asString();
            }
            if (v.isNumber()) {
                double d = v.asDouble();
                if (!Double.isNaN(d) && !Double.isInfinite(d) && d == Math.rint(d)) {
                    if (d >= Integer.MIN_VALUE && d <= Integer.MAX_VALUE) {
                        return (int) d;
                    }
                    if (v.fitsInLong()) {
                        return v.asLong();
                    }
                }
                return d;
            }
            if (v.hasArrayElements()) {
                long n = v.getArraySize();
                List<Object> list = new ArrayList<>((int) Math.min(n, 1_000_000L));
                for (long i = 0; i < n; i++) {
                    list.add(fromJs(v.getArrayElement(i)));
                }
                return list;
            }
            if (v.hasMembers()) {
                if (v.hasMember("__morphiumUnsupported")) {
                    String t = String.valueOf(v.getMember("__morphiumUnsupported"));
                    throw coded(CODE_SCRIPT, "Unsupported JavaScript result value: " + t, null);
                }
                if (v.hasMember("__morphiumIdType")) {
                    String type = String.valueOf(v.getMember("__morphiumIdType"));
                    String hex = String.valueOf(v.getMember("str"));
                    return "MorphiumId".equals(type) ? new MorphiumId(hex) : new ObjectId(hex);
                }
                try {
                    if (hIsDate != null && Boolean.TRUE.equals(hIsDate.execute(v).asBoolean())) {
                        Value t = v.getMember("getTime").execute();
                        return new Date(t.asLong());
                    }
                } catch (RuntimeException ignored) {
                }
                Map<String, Object> map = new LinkedHashMap<>();
                for (String key : v.getMemberKeys()) {
                    Value mv = v.getMember(key);
                    if (mv != null && mv.canExecute()) {
                        continue;
                    }
                    map.put(key, fromJs(mv));
                }
                return map;
            }
            if (v.canExecute()) {
                throw coded(CODE_SCRIPT, "Unsupported JavaScript result value: function", null);
            }
            throw coded(CODE_SCRIPT, "Unsupported JavaScript result value", null);
        }

        boolean truthy(Value v) {
            if (v == null || v.isNull()) {
                return false;
            }
            if (v.isBoolean()) {
                return v.asBoolean();
            }
            if (v.isNumber()) {
                double d = v.asDouble();
                return !Double.isNaN(d) && d != 0.0;
            }
            if (v.isString()) {
                return !v.asString().isEmpty();
            }
            return true;
        }

        void setOperator(String op) {
            this.operator = op;
        }

        void requireEnabled() {
            checkEnabled(operator);
        }

        Value compileFunction(String source) {
            Value fn = functions.get(source);
            if (fn == null) {
                fn = evalScript("(" + source + ")");
                if (fn == null || !fn.canExecute()) {
                    discardContext();
                    throw scriptError(operator + " source is not a function", null);
                }
                functions.put(source, fn);
            }
            return fn;
        }

        Value call(Value fn, Object... args) {
            return invoke(fn, args);
        }

        Value callWithThis(Value fn, Object jsThis) {
            return invoke(hCallWithDoc, fn, jsThis);
        }

        Object fromJsValue(Value v) {
            return fromJs(v);
        }

        Value readGlobalArray(String jsExpression) {
            return evalScript(jsExpression);
        }

        @Override
        public void close() {
            if (!owner) {
                return;
            }
            if (closed) {
                return;
            }
            closed = true;
            Context c = context;
            context = null;
            functions.clear();
            wheres.clear();
            if (CURRENT.get() == this) {
                CURRENT.remove();
            }
            if (c != null) {
                try {
                    if (deadlineExceeded) {
                        c.close(true);
                    } else {
                        c.close();
                    }
                } catch (Throwable ignored) {
                }
            }
        }
    }

    static Scope openScope(long maxTimeMs) {
        Scope current = CURRENT.get();
        if (current != null && !current.closed) {
            return new Scope(false, 0);
        }
        Scope s = new Scope(true, maxTimeMs);
        CURRENT.set(s);
        return s;
    }

    static Scope currentScope() {
        return CURRENT.get();
    }

    private static boolean evalWhereInScope(Scope scope, String source, Map<String, Object> doc) {
        return scope.runWhere(source, doc);
    }

    static boolean evalWhere(String source, Map<String, Object> doc) {
        Scope current = CURRENT.get();
        if (current != null && !current.closed) {
            return current.runWhere(source, doc);
        }
        try (Scope s = openScope(0)) {
            return evalWhereInScope(s, source, doc);
        }
    }

    static void validateWhereSource(String source) {
        Scope current = CURRENT.get();
        if (current != null && !current.closed) {
            current.checkWhereSource(source);
            return;
        }
        try (Scope s = openScope(0)) {
            s.checkWhereSource(source);
        }
    }

    /**
     * Evaluates a client function (the Java-built $function expression) in the current command
     * scope or a one-shot scope with the configured limits.
     */
    public static Object evaluateFunction(String source, List<Object> args) {
        Scope current = CURRENT.get();
        if (current != null && !current.closed) {
            return current.callFunction(source, args);
        }
        try (Scope s = openScope(0)) {
            return s.callFunction(source, args);
        }
    }

    static void setTimeoutMs(long ms) {
        if (ms < 0) {
            throw new IllegalArgumentException("javascript-timeout-ms must be >= 0");
        }
        timeoutMs = ms;
    }

    static long getTimeoutMs() {
        return timeoutMs;
    }

    static void setEnabled(boolean value) {
        enabled = value;
    }

    static boolean isEnabled() {
        return enabled;
    }

    static void resetContextCount() {
        CONTEXT_CREATIONS.set(0);
    }

    static long contextCount() {
        return CONTEXT_CREATIONS.get();
    }

    static void setEngineAvailableForTest(Boolean available) {
        engineAvailableOverride = available;
    }

    static void resetForTest() {
        timeoutMs = DEFAULT_TIMEOUT_MS;
        enabled = true;
        engineAvailableOverride = null;
        CONTEXT_CREATIONS.set(0);
        CURRENT.remove();
    }
}
