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
import java.util.IdentityHashMap;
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
 *
 * <p>Every call into the guest context (compilation, execution, and value conversion in both
 * directions) goes through {@link Scope#guarded}, which arms the deadline checked by the
 * engine's {@code ExecutionListener} and the retried-interrupt watchdog. Nothing outside that
 * method touches a {@link Context} or {@link Value}.
 */
public final class JsSandbox {
    static final long DEFAULT_TIMEOUT_MS = JsCommandScope.DEFAULT_TIMEOUT_MS;
    static final int CODE_MAX_TIME_MS = JsCommandScope.CODE_MAX_TIME_MS;
    static final int CODE_INTERRUPTED = JsCommandScope.CODE_INTERRUPTED;
    static final int CODE_SCRIPT = JsCommandScope.CODE_SCRIPT;
    static final int CODE_MEMORY = JsCommandScope.CODE_MEMORY;
    static final int CODE_BAD_VALUE = JsCommandScope.CODE_BAD_VALUE;
    static final int CODE_JS_DISABLED_WHERE = JsCommandScope.CODE_JS_DISABLED_WHERE;
    static final int CODE_JS_DISABLED = JsCommandScope.CODE_JS_DISABLED;

    /** Maximum nesting depth for values crossing the sandbox boundary (BSON's own limit). */
    static final int MAX_DEPTH = 100;
    /** Maximum array length converted in either direction. */
    static final int MAX_ARRAY_LENGTH = 1_000_000;
    /** Maximum converted size in either direction, roughly BSON's 16 MB document limit. */
    static final long MAX_CONVERTED_BYTES = 16L * 1024 * 1024;
    /** Maximum number of emit() calls a mapReduce run may collect. */
    static final int MAX_EMIT_COUNT = 100_000;
    /** Maximum estimated bytes of emit() key/value data a mapReduce run may collect. */
    static final long MAX_EMIT_BYTES = 16L * 1024 * 1024;

    private static final Object ENGINE_LOCK = new Object();
    private static volatile Engine engine;
    private static volatile ExecutionListener listener;
    private static final ThreadLocal<Scope> ACTIVE = new ThreadLocal<>();
    private static final AtomicLong CONTEXT_CREATIONS = new AtomicLong();
    private static volatile long defaultTimeoutMs = DEFAULT_TIMEOUT_MS;
    private static volatile boolean defaultEnabled = true;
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

    private static final class ConversionBudget {
        long bytes;

        void add(long n) {
            bytes += n;
            if (bytes > MAX_CONVERTED_BYTES) {
                throw coded(CODE_SCRIPT, "JavaScript value exceeds the " + MAX_CONVERTED_BYTES + " byte conversion limit", null);
            }
        }
    }

    private interface GuestCall<T> {
        T call();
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
        Scope s = ACTIVE.get();
        if (s != null && s.isPastDeadline()) {
            s.deadlineExceeded = true;
            throw new DeadlineReached();
        }
    }

    static MorphiumDriverException coded(int code, String message) {
        return coded(code, message, null);
    }

    static MorphiumDriverException coded(int code, String message, Throwable cause) {
        return JsCommandScope.coded(code, message, cause);
    }

    private static MorphiumDriverException missingEngine() {
        return coded(CODE_JS_DISABLED,
                "JavaScript is not available: add org.graalvm.polyglot:js (GraalJS) to the classpath");
    }

    static final class Scope {
        private final JsCommandScope command;
        private final long limitMs;
        private final long deadlineNanos;
        private final int timeoutCode;
        private Context context;
        private final Map<String, Value> functions = new HashMap<>();
        private final Map<String, CompiledWhere> wheres = new HashMap<>();
        private Value hMakeObj;
        private Value hMakeArr;
        private Value hMkDate;
        private Value hMkOid;
        private Value hIdInfo;
        private Value hMkRegex;
        private Value hMkOpaque;
        private Value hOpaqueInfo;
        private Value hReadDate;
        private Value hOwnKeys;
        private Value hSetProp;
        private Value hCompileFn;
        private Value hCompileBody;
        private Value hCompileScript;
        private Value hCallWithThis;
        private Value hMrBegin;
        private Value hMrGet;
        private String operator;
        private boolean closed;
        private volatile boolean evalActive;
        private volatile boolean deadlineExceeded;

        private static final class CompiledWhere {
            final int kind; // 0 = function, 1 = return body, 2 = script
            final Value fn;
            CompiledWhere(int kind, Value fn) {
                this.kind = kind;
                this.fn = fn;
            }
        }

        private Scope(JsCommandScope command) {
            this.command = command;
            this.operator = command.operator();
            long script = command.timeoutMs();
            long cmd = command.maxTimeMs() > 0 ? command.maxTimeMs() : 0;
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

        private void checkDeadline() {
            if (deadlineExceeded || isPastDeadline()) {
                deadlineExceeded = true;
                throw new DeadlineReached();
            }
        }

        private MorphiumDriverException timeoutException() {
            String op = operator == null ? "JavaScript" : operator;
            String msg;
            if (timeoutCode == CODE_MAX_TIME_MS) {
                msg = op + " exceeded maxTimeMS of " + limitMs + " ms (interrupted)";
            } else {
                msg = op + " exceeded the JavaScript time limit of " + limitMs
                        + " ms (interrupted); change javascript-timeout-ms or set it to 0 for no limit";
            }
            return coded(timeoutCode, msg, null);
        }

        private MorphiumDriverException scriptError(String message, Throwable cause) {
            String op = operator == null ? "JavaScript" : operator;
            return coded(CODE_SCRIPT, op + " failed: " + message, cause);
        }

        private static String safeMessage(Throwable t) {
            String m = t.getMessage();
            return m == null ? t.getClass().getSimpleName() : m;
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
                    || lower.contains("maximum string length") || lower.contains("allocation failed")
                    || lower.contains("heap");
        }

        private <T> T guarded(String op, GuestCall<T> action) {
            if (closed) {
                throw coded(CODE_SCRIPT, "JavaScript scope already closed", null);
            }
            if (operator == null) {
                operator = op;
            }
            if (isPastDeadline()) {
                deadlineExceeded = true;
                discardContext();
                throw timeoutException();
            }
            Scope prev = ACTIVE.get();
            if (prev == this) {
                return action.call();
            }
            ACTIVE.set(this);
            evalActive = true;
            ScheduledFuture<?> future = null;
            if (deadlineNanos != 0) {
                long delay = Math.max(0L, (deadlineNanos - System.nanoTime()) / 1_000_000L);
                future = WATCHDOG.scheduleWithFixedDelay(this::watchdogTick, delay, 20, TimeUnit.MILLISECONDS);
            }
            try {
                ensureContext();
                T r = action.call();
                if (deadlineExceeded || isPastDeadline()) {
                    deadlineExceeded = true;
                    discardContext();
                    throw timeoutException();
                }
                return r;
            } catch (DeadlineReached dr) {
                deadlineExceeded = true;
                discardContext();
                throw timeoutException();
            } catch (PolyglotException pe) {
                if (deadlineExceeded || isPastDeadline() || pe.isInterrupted() || pe.isCancelled()) {
                    deadlineExceeded = true;
                    discardContext();
                    throw timeoutException();
                }
                discardContext();
                if (isMemoryError(pe)) {
                    throw coded(CODE_MEMORY, (operator == null ? "JavaScript" : operator)
                            + " failed: JavaScript memory exhausted: " + safeMessage(pe), pe);
                }
                throw scriptError(safeMessage(pe), pe);
            } catch (StackOverflowError so) {
                discardContext();
                throw coded(CODE_SCRIPT, (operator == null ? "JavaScript" : operator)
                        + " failed: stack overflow (value too deeply nested or recursive script)", so);
            } catch (OutOfMemoryError oom) {
                discardContext();
                throw coded(CODE_MEMORY, (operator == null ? "JavaScript" : operator)
                        + " failed: JavaScript memory exhausted", oom);
            } catch (MorphiumDriverException me) {
                if (deadlineExceeded || isPastDeadline()) {
                    deadlineExceeded = true;
                    discardContext();
                    throw timeoutException();
                }
                discardContext();
                throw me;
            } catch (RuntimeException re) {
                if (deadlineExceeded || isPastDeadline() || re.getCause() instanceof DeadlineReached) {
                    deadlineExceeded = true;
                    discardContext();
                    throw timeoutException();
                }
                discardContext();
                throw scriptError(safeMessage(re), re);
            } catch (Error err) {
                discardContext();
                throw coded(CODE_SCRIPT, (operator == null ? "JavaScript" : operator)
                        + " failed: " + safeMessage(err), err);
            } finally {
                evalActive = false;
                if (future != null) {
                    future.cancel(false);
                }
                if (prev == null) {
                    ACTIVE.remove();
                } else {
                    ACTIVE.set(prev);
                }
            }
        }

        private void ensureContext() {
            if (context != null) {
                return;
            }
            String op = operator == null ? "JavaScript" : operator;
            command.requireEnabled(op);
            Context c;
            try {
                c = Context.newBuilder("js")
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
            } catch (MorphiumDriverException e) {
                throw e;
            } catch (LinkageError | RuntimeException e) {
                if (deadlineExceeded || isPastDeadline()) {
                    throw new DeadlineReached();
                }
                throw missingEngine();
            }
            context = c;
            CONTEXT_CREATIONS.incrementAndGet();
            initHelpers(c);
        }

        private void initHelpers(Context c) {
            Value helpers = c.eval("js", HELPER_FACTORY);
            hMakeObj = helpers.getArrayElement(0);
            hMakeArr = helpers.getArrayElement(1);
            hMkDate = helpers.getArrayElement(2);
            hMkOid = helpers.getArrayElement(3);
            hIdInfo = helpers.getArrayElement(4);
            hMkRegex = helpers.getArrayElement(5);
            hMkOpaque = helpers.getArrayElement(6);
            hOpaqueInfo = helpers.getArrayElement(7);
            hReadDate = helpers.getArrayElement(8);
            hOwnKeys = helpers.getArrayElement(9);
            hSetProp = helpers.getArrayElement(10);
            hCompileFn = helpers.getArrayElement(11);
            hCompileBody = helpers.getArrayElement(12);
            hCompileScript = helpers.getArrayElement(13);
            hCallWithThis = helpers.getArrayElement(14);
            hMrBegin = helpers.getArrayElement(15);
            hMrGet = helpers.getArrayElement(16);
        }

        private void discardContext() {
            Context c = context;
            context = null;
            hMakeObj = hMakeArr = hMkDate = hMkOid = hIdInfo = hMkRegex = hMkOpaque = hOpaqueInfo = null;
            hReadDate = hOwnKeys = hSetProp = hCompileFn = hCompileBody = hCompileScript = hCallWithThis = null;
            hMrBegin = hMrGet = null;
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

        private static String stripLeadingComments(String s) {
            int i = 0;
            int n = s.length();
            while (i < n) {
                char ch = s.charAt(i);
                if (Character.isWhitespace(ch)) {
                    i++;
                } else if (ch == '/' && i + 1 < n && s.charAt(i + 1) == '/') {
                    i += 2;
                    while (i < n && s.charAt(i) != '\n') {
                        i++;
                    }
                } else if (ch == '/' && i + 1 < n && s.charAt(i + 1) == '*') {
                    int end = s.indexOf("*/", i + 2);
                    if (end < 0) {
                        return "";
                    }
                    i = end + 2;
                } else {
                    break;
                }
            }
            return s.substring(i);
        }

        private static int trailingLineCommentStart(String s) {
            int lineStart = s.lastIndexOf('\n') + 1;
            boolean inSingle = false;
            boolean inDouble = false;
            for (int i = lineStart; i + 1 < s.length(); i++) {
                char ch = s.charAt(i);
                if (ch == '\\' && (inSingle || inDouble)) {
                    i++;
                    continue;
                }
                if (ch == '\'' && !inDouble) {
                    inSingle = !inSingle;
                } else if (ch == '"' && !inSingle) {
                    inDouble = !inDouble;
                } else if (ch == '/' && s.charAt(i + 1) == '/' && !inSingle && !inDouble) {
                    return i;
                }
            }
            return -1;
        }

        private static String stripTrailingNoise(String s) {
            String t = s;
            while (true) {
                t = t.trim();
                if (t.isEmpty()) {
                    return t;
                }
                if (t.endsWith(";")) {
                    t = t.substring(0, t.length() - 1);
                    continue;
                }
                if (t.endsWith("*/")) {
                    int start = t.lastIndexOf("/*");
                    if (start >= 0) {
                        t = t.substring(0, start);
                        continue;
                    }
                }
                int lineComment = trailingLineCommentStart(t);
                if (lineComment >= 0) {
                    t = t.substring(0, lineComment);
                    continue;
                }
                return t;
            }
        }

        private static boolean startsWithFunctionKeyword(String s) {
            String t = s;
            if (t.startsWith("async")) {
                int j = 5;
                while (j < t.length() && Character.isWhitespace(t.charAt(j))) {
                    j++;
                }
                t = t.substring(j);
            }
            if (!t.startsWith("function")) {
                return false;
            }
            if (t.length() == 8) {
                return true;
            }
            char next = t.charAt(8);
            return !Character.isLetterOrDigit(next) && next != '_' && next != '$';
        }

        private static boolean startsWithReturnKeyword(String s) {
            if (!s.startsWith("return")) {
                return false;
            }
            if (s.length() == 6) {
                return true;
            }
            char next = s.charAt(6);
            return !Character.isLetterOrDigit(next) && next != '_' && next != '$';
        }

        private static boolean hasOpenTrailingLineComment(String s) {
            String trimmed = s.substring(0, s.length() - (s.length() - s.stripTrailing().length()));
            return trailingLineCommentStart(trimmed) >= 0;
        }

        private CompiledWhere compileWhereInternal(String source) {
            command.requireEnabled("$where");
            operator = "$where";
            ensureContext();
            CompiledWhere cached = wheres.get(source);
            if (cached != null) {
                return cached;
            }
            if (source == null) {
                throw coded(CODE_BAD_VALUE, "$where got bad type", null);
            }
            if (source.isEmpty()) {
                throw coded(CODE_BAD_VALUE, "code for $where cannot be empty", null);
            }
            String lead = stripLeadingComments(source);
            if (lead.trim().isEmpty()) {
                throw scriptError("$where compile error: empty script", null);
            }
            CompiledWhere cw;
            if (startsWithFunctionKeyword(lead)) {
                String normalized = stripTrailingNoise(source);
                Value fn = null;
                try {
                    fn = hCompileFn.execute(normalized);
                } catch (PolyglotException notJustAFunction) {
                    fn = null;
                }
                if (fn != null && fn.canExecute()) {
                    cw = new CompiledWhere(0, fn);
                } else {
                    if (hasOpenTrailingLineComment(source)) {
                        throw scriptError("$where compile error: unterminated line comment", null);
                    }
                    Value scriptFn = hCompileScript.execute(source);
                    if (scriptFn == null || !scriptFn.canExecute()) {
                        discardContext();
                        throw scriptError("$where source is not a function", null);
                    }
                    cw = new CompiledWhere(2, scriptFn);
                }
            } else if (startsWithReturnKeyword(lead)) {
                Value fn = hCompileBody.execute(source);
                if (fn == null || !fn.canExecute()) {
                    discardContext();
                    throw scriptError("$where source is not a function", null);
                }
                cw = new CompiledWhere(1, fn);
            } else {
                if (hasOpenTrailingLineComment(source)) {
                    throw scriptError("$where compile error: unterminated line comment", null);
                }
                Value fn = hCompileScript.execute(source);
                if (fn == null || !fn.canExecute()) {
                    discardContext();
                    throw scriptError("$where source is not a function", null);
                }
                cw = new CompiledWhere(2, fn);
            }
            wheres.put(source, cw);
            return cw;
        }

        boolean runWhere(String source, Map<String, Object> doc) {
            operator = "$where";
            command.requireEnabled("$where");
            if (!(source instanceof String)) {
                throw coded(CODE_BAD_VALUE, "$where got bad type", null);
            }
            return guarded("$where", () -> {
                CompiledWhere cw = compileWhereInternal(source);
                ConversionBudget budget = new ConversionBudget();
                Value jsDoc = toJsInternal(doc, false, budget, 0, new IdentityHashMap<>());
                Value result = hCallWithThis.execute(cw.fn, jsDoc);
                return truthyInternal(result);
            });
        }

        void checkWhereSource(String source) {
            operator = "$where";
            command.requireEnabled("$where");
            if (!(source instanceof String)) {
                throw coded(CODE_BAD_VALUE, "$where got bad type", null);
            }
            guarded("$where", () -> {
                compileWhereInternal(source);
                return null;
            });
        }

        private Value compileFunctionInternal(String source) {
            Value fn = functions.get(source);
            if (fn == null) {
                if (source == null) {
                    throw scriptError("source is not a function", null);
                }
                fn = hCompileFn.execute(source);
                if (fn == null || !fn.canExecute()) {
                    discardContext();
                    throw scriptError("source is not a function", null);
                }
                functions.put(source, fn);
            }
            return fn;
        }

        Object callFunction(String source, List<Object> args) {
            operator = "$function";
            command.requireEnabled("$function");
            return guarded("$function", () -> {
                Value fn = compileFunctionInternal(source);
                ConversionBudget budget = new ConversionBudget();
                IdentityHashMap<Object, Boolean> seen = new IdentityHashMap<>();
                Object[] jsArgs = new Object[args == null ? 0 : args.size()];
                for (int i = 0; i < jsArgs.length; i++) {
                    checkDeadline();
                    jsArgs[i] = toJsInternal(args.get(i), true, budget, 0, seen);
                }
                Value r = fn.execute(jsArgs);
                return fromJsInternal(r, new ConversionBudget(), 0);
            });
        }

        private Value toJsInternal(Object o, boolean strict, ConversionBudget budget,
                                   int depth, IdentityHashMap<Object, Boolean> seen) {
            checkDeadline();
            if (o == null) {
                budget.add(4);
                return null;
            }
            if (o instanceof Boolean) {
                budget.add(8);
                return context.asValue(o);
            }
            if (o instanceof String s) {
                budget.add(8L + s.length() * 2L);
                return context.asValue(s);
            }
            if (o instanceof Integer || o instanceof Short || o instanceof Byte) {
                budget.add(8);
                return context.asValue(((Number) o).intValue());
            }
            if (o instanceof Long l) {
                budget.add(8);
                return context.asValue(l.doubleValue());
            }
            if (o instanceof Float || o instanceof Double) {
                budget.add(8);
                return context.asValue(((Number) o).doubleValue());
            }
            if (o instanceof Date d) {
                budget.add(16);
                return hMkDate.execute(d.getTime());
            }
            if (o instanceof ObjectId oid) {
                budget.add(40);
                return hMkOid.execute(oid.toHexString(), "ObjectId");
            }
            if (o instanceof MorphiumId mid) {
                budget.add(40);
                return hMkOid.execute(mid.toString(), "MorphiumId");
            }
            if (o instanceof Pattern p) {
                budget.add(40);
                StringBuilder flags = new StringBuilder();
                if ((p.flags() & Pattern.CASE_INSENSITIVE) != 0) flags.append('i');
                if ((p.flags() & Pattern.MULTILINE) != 0) flags.append('m');
                if ((p.flags() & Pattern.DOTALL) != 0) flags.append('s');
                return hMkRegex.execute(p.pattern(), flags.toString());
            }
            if (o instanceof Map<?, ?> m) {
                return containerToJs(o, depth, budget, seen, () -> {
                    Value obj = hMakeObj.execute();
                    for (Map.Entry<?, ?> e : m.entrySet()) {
                        checkDeadline();
                        String key;
                        if (e.getKey() instanceof String) {
                            key = (String) e.getKey();
                        } else if (strict) {
                            throw coded(CODE_BAD_VALUE, "Unsupported JavaScript map key type: " + typeName(e.getKey()), null);
                        } else {
                            key = String.valueOf(e.getKey());
                        }
                        budget.add(8L + key.length() * 2L);
                        Value val = toJsInternal(e.getValue(), strict, budget, depth + 1, seen);
                        if ("__proto__".equals(key) || "constructor".equals(key) || "prototype".equals(key)
                                || "toString".equals(key) || "valueOf".equals(key)) {
                            hSetProp.execute(obj, key, val);
                        } else {
                            obj.putMember(key, val);
                        }
                    }
                    return obj;
                });
            }
            if (o instanceof List<?> list) {
                return containerToJs(o, depth, budget, seen, () -> {
                    if (list.size() > MAX_ARRAY_LENGTH) {
                        throw coded(CODE_SCRIPT, "JavaScript array exceeds the " + MAX_ARRAY_LENGTH + " element limit", null);
                    }
                    Value arr = hMakeArr.execute();
                    int i = 0;
                    for (Object item : list) {
                        checkDeadline();
                        budget.add(8);
                        arr.setArrayElement(i++, toJsInternal(item, strict, budget, depth + 1, seen));
                    }
                    return arr;
                });
            }
            if (o.getClass().isArray()) {
                return containerToJs(o, depth, budget, seen, () -> {
                    int len = Array.getLength(o);
                    if (len > MAX_ARRAY_LENGTH) {
                        throw coded(CODE_SCRIPT, "JavaScript array exceeds the " + MAX_ARRAY_LENGTH + " element limit", null);
                    }
                    Value arr = hMakeArr.execute();
                    for (int i = 0; i < len; i++) {
                        checkDeadline();
                        budget.add(8);
                        arr.setArrayElement(i, toJsInternal(Array.get(o, i), strict, budget, depth + 1, seen));
                    }
                    return arr;
                });
            }
            if (strict) {
                throw coded(CODE_BAD_VALUE, "Unsupported JavaScript argument type: " + typeName(o), null);
            }
            budget.add(16);
            return hMkOpaque.execute(typeName(o));
        }

        private Value containerToJs(Object o, int depth, ConversionBudget budget,
                                    IdentityHashMap<Object, Boolean> seen, java.util.function.Supplier<Value> build) {
            if (depth + 1 > MAX_DEPTH) {
                throw coded(CODE_SCRIPT, "JavaScript value nesting exceeds the depth limit of " + MAX_DEPTH, null);
            }
            if (seen.containsKey(o)) {
                throw coded(CODE_SCRIPT, "JavaScript value is cyclic", null);
            }
            budget.add(16);
            seen.put(o, Boolean.TRUE);
            try {
                return build.get();
            } finally {
                seen.remove(o);
            }
        }

        private static String typeName(Object o) {
            return o == null ? "null" : o.getClass().getName();
        }

        private Object fromJsInternal(Value v, ConversionBudget budget, int depth) {
            checkDeadline();
            if (v == null || v.isNull()) {
                budget.add(4);
                return null;
            }
            if (v.isBoolean()) {
                budget.add(8);
                return v.asBoolean();
            }
            if (v.isString()) {
                String s = v.asString();
                budget.add(8L + s.length() * 2L);
                return s;
            }
            if (v.isNumber()) {
                budget.add(8);
                if (v.fitsInInt()) {
                    return v.asInt();
                }
                if (v.fitsInLong()) {
                    return v.asLong();
                }
                if (v.fitsInDouble()) {
                    return v.asDouble();
                }
                throw coded(CODE_SCRIPT, "Unsupported JavaScript number result", null);
            }
            if (v.hasArrayElements()) {
                if (depth + 1 > MAX_DEPTH) {
                    throw coded(CODE_SCRIPT, "JavaScript result nesting exceeds the depth limit of " + MAX_DEPTH, null);
                }
                long n = v.getArraySize();
                if (n > MAX_ARRAY_LENGTH) {
                    throw coded(CODE_SCRIPT, "JavaScript array exceeds the " + MAX_ARRAY_LENGTH + " element limit", null);
                }
                budget.add(16 + n * 8);
                List<Object> list = new ArrayList<>((int) n);
                for (long i = 0; i < n; i++) {
                    checkDeadline();
                    list.add(fromJsInternal(v.getArrayElement(i), budget, depth + 1));
                }
                return list;
            }
            if (v.canExecute()) {
                throw coded(CODE_SCRIPT, "Unsupported JavaScript result value: function", null);
            }
            if (v.hasMembers()) {
                if (depth + 1 > MAX_DEPTH) {
                    throw coded(CODE_SCRIPT, "JavaScript result nesting exceeds the depth limit of " + MAX_DEPTH, null);
                }
                Value idInfo = hIdInfo.execute(v);
                if (idInfo != null && !idInfo.isNull()) {
                    String type = idInfo.getMember("type").asString();
                    String hex = idInfo.getMember("hex").asString();
                    budget.add(40);
                    try {
                        return "MorphiumId".equals(type) ? new MorphiumId(hex) : new ObjectId(hex);
                    } catch (RuntimeException e) {
                        throw coded(CODE_SCRIPT, "Invalid JavaScript ObjectId result", e);
                    }
                }
                Value opaque = hOpaqueInfo.execute(v);
                if (opaque != null && !opaque.isNull()) {
                    throw coded(CODE_SCRIPT, "Unsupported JavaScript result value: " + opaque.asString(), null);
                }
                Value dates = hReadDate.execute(v);
                if (dates != null && dates.isNumber()) {
                    budget.add(16);
                    return new Date(dates.asLong());
                }
                Value keysValue = hOwnKeys.execute(v);
                long keyCount = keysValue.getArraySize();
                if (keyCount > MAX_ARRAY_LENGTH) {
                    throw coded(CODE_SCRIPT, "JavaScript result has too many members", null);
                }
                Map<String, Object> map = new LinkedHashMap<>();
                budget.add(16 + keyCount * 16);
                for (long i = 0; i < keyCount; i++) {
                    checkDeadline();
                    String key = keysValue.getArrayElement(i).asString();
                    budget.add(key.length() * 2L);
                    Value mv = v.getMember(key);
                    if (mv != null && mv.canExecute()) {
                        continue;
                    }
                    map.put(key, fromJsInternal(mv, budget, depth + 1));
                }
                return map;
            }
            throw coded(CODE_SCRIPT, "Unsupported JavaScript result value", null);
        }

        private boolean truthyInternal(Value v) {
            checkDeadline();
            if (v == null || v.isNull()) {
                return false;
            }
            if (v.isBoolean()) {
                return v.asBoolean();
            }
            if (v.isNumber()) {
                if (!v.fitsInDouble()) {
                    return true;
                }
                double d = v.asDouble();
                return !Double.isNaN(d) && d != 0.0;
            }
            if (v.isString()) {
                return !v.asString().isEmpty();
            }
            return true;
        }

        List<Map<String, Object>> mapReduce(String mapFunction, String reduceFunction,
                                            String finalizeFunction, List<Map<String, Object>> documents) {
            operator = "mapReduce";
            command.requireEnabled("mapReduce");
            return guarded("mapReduce", () -> {
                Value mapFn = compileFunctionInternal(mapFunction);
                boolean hasReduce = reduceFunction != null && !reduceFunction.trim().isEmpty();
                boolean hasFinalize = finalizeFunction != null && !finalizeFunction.trim().isEmpty();
                Value reduceFn = hasReduce ? compileFunctionInternal(reduceFunction) : null;
                Value finalizeFn = hasFinalize ? compileFunctionInternal(finalizeFunction) : null;
                Value mr = hMrBegin.execute(MAX_EMIT_COUNT, MAX_EMIT_BYTES);
                IdentityHashMap<Object, Boolean> seen = new IdentityHashMap<>();
                for (Map<String, Object> doc : documents) {
                    checkDeadline();
                    Value jsDoc = toJsInternal(doc, false, new ConversionBudget(), 0, seen);
                    hCallWithThis.execute(mapFn, jsDoc);
                }
                Value emittedVal = hMrGet.execute(mr);
                Object emittedRaw = fromJsInternal(emittedVal, new ConversionBudget(), 0);
                List<?> emitted = emittedRaw instanceof List<?> l ? l : List.of();
                Map<Object, List<Object>> grouped = new LinkedHashMap<>();
                Map<Object, Object> keyByGroup = new LinkedHashMap<>();
                for (Object item : emitted) {
                    Map<?, ?> em = (Map<?, ?>) item;
                    Object key = em.get("_id");
                    Object groupKey = QueryHelper.contentKey(key);
                    grouped.computeIfAbsent(groupKey, k -> new ArrayList<>()).add(em.get("value"));
                    keyByGroup.putIfAbsent(groupKey, key);
                }
                List<Map<String, Object>> finalResults = new ArrayList<>();
                ConversionBudget outBudget = new ConversionBudget();
                for (Map.Entry<Object, List<Object>> entry : grouped.entrySet()) {
                    checkDeadline();
                    Object key = keyByGroup.get(entry.getKey());
                    List<Object> values = entry.getValue();
                    IdentityHashMap<Object, Boolean> convSeen = new IdentityHashMap<>();
                    Value reduced;
                    if (!hasReduce) {
                        Object raw = values.size() == 1 ? values.get(0) : values;
                        reduced = toJsInternal(raw, false, outBudget, 0, convSeen);
                    } else {
                        Object jsKey = toJsInternal(key, false, outBudget, 0, convSeen);
                        Object jsValues = toJsInternal(values, false, outBudget, 0, convSeen);
                        reduced = reduceFn.execute(jsKey, jsValues);
                    }
                    if (hasFinalize) {
                        Object jsKey = toJsInternal(key, false, outBudget, 0, convSeen);
                        reduced = finalizeFn.execute(jsKey, reduced);
                    }
                    Map<String, Object> result = new LinkedHashMap<>();
                    result.put("_id", key);
                    result.put("value", fromJsInternal(reduced, outBudget, 0));
                    finalResults.add(result);
                }
                return finalResults;
            });
        }

        private void close() {
            if (closed) {
                return;
            }
            closed = true;
            Context c = context;
            context = null;
            functions.clear();
            wheres.clear();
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

    static Scope newScope(JsCommandScope command) {
        return new Scope(command);
    }

    static void closeScope(Object delegate) {
        if (delegate instanceof Scope s) {
            s.close();
        }
    }

    static boolean evalWhereIn(JsCommandScope scope, String source, Map<String, Object> doc) {
        Scope s = (Scope) scope.delegate();
        return s.runWhere(source, doc);
    }

    static void validateWhereIn(JsCommandScope scope, String source) {
        Scope s = (Scope) scope.delegate();
        s.checkWhereSource(source);
    }

    static Object evaluateFunctionIn(JsCommandScope scope, String source, List<Object> args) {
        Scope s = (Scope) scope.delegate();
        return s.callFunction(source, args);
    }

    static List<Map<String, Object>> mapReduceIn(JsCommandScope scope, String mapFunction,
                                                 String reduceFunction, String finalizeFunction,
                                                 List<Map<String, Object>> documents) {
        Scope s = (Scope) scope.delegate();
        return s.mapReduce(mapFunction, reduceFunction, finalizeFunction, documents);
    }

    /**
     * Evaluates a $where predicate in the current command scope, or in a one-shot scope with
     * the default settings when called outside any driver command.
     */
    static boolean evalWhere(String source, Map<String, Object> doc) {
        JsCommandScope current = JsCommandScope.current();
        if (current != null) {
            return current.evalWhere(source, doc);
        }
        try (JsCommandScope s = JsCommandScope.open(0, defaultEnabled, defaultTimeoutMs)) {
            return s.evalWhere(source, doc);
        }
    }

    static void validateWhereSource(String source) {
        JsCommandScope current = JsCommandScope.current();
        if (current != null) {
            current.validateWhereSource(source);
            return;
        }
        try (JsCommandScope s = JsCommandScope.open(0, defaultEnabled, defaultTimeoutMs)) {
            s.validateWhereSource(source);
        }
    }

    /**
     * Evaluates a client function (the Java-built $function expression). Inside a driver
     * command the command's driver settings apply; called directly from user code outside any
     * driver, the default settings apply (JavaScript enabled, 60000 ms script time limit, no
     * maxTimeMS).
     */
    public static Object evaluateFunction(String source, List<Object> args) {
        JsCommandScope current = JsCommandScope.current();
        if (current != null) {
            return current.evaluateFunction(source, args);
        }
        try (JsCommandScope s = JsCommandScope.open(0, defaultEnabled, defaultTimeoutMs)) {
            return s.evaluateFunction(source, args);
        }
    }

    static JsCommandScope openScope(long maxTimeMs) {
        return JsCommandScope.open(maxTimeMs, defaultEnabled, defaultTimeoutMs);
    }

    static void setTimeoutMs(long ms) {
        if (ms < 0) {
            throw new IllegalArgumentException("javascript-timeout-ms must be >= 0");
        }
        defaultTimeoutMs = ms;
    }

    static long getTimeoutMs() {
        return defaultTimeoutMs;
    }

    static void setEnabled(boolean value) {
        defaultEnabled = value;
    }

    static boolean isEnabled() {
        return defaultEnabled;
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
        defaultTimeoutMs = DEFAULT_TIMEOUT_MS;
        defaultEnabled = true;
        engineAvailableOverride = null;
        CONTEXT_CREATIONS.set(0);
        ACTIVE.remove();
        JsCommandScope.resetForTest();
    }

    private static final String HELPER_FACTORY = """
        (function(){
          var __Object=Object, __Array=Array, __Date=Date, __RegExp=RegExp, __WeakMap=WeakMap, __WeakSet=WeakSet;
          var __Function=Function, __JSON=JSON, __TypeError=TypeError, __Error=Error, __String=String;
          var __apply=Reflect.apply;
          var __define=__Object.defineProperty, __keys=__Object.keys, __getDesc=__Object.getOwnPropertyDescriptor;
          var __isArray=__Array.isArray, __stringify=__JSON.stringify;
          var __dateGetTime=__Date.prototype.getTime;
          var __wn=new __WeakMap(), __on=new __WeakMap();
          function setProp(o,k,v){ __apply(__define, __Object, [o,k,{value:v,writable:true,enumerable:true,configurable:true}]); }
          function makeObj(){ return {}; }
          function makeArr(){ return []; }
          function mkDate(ms){ return new __Date(ms); }
          function mkOid(hex,type){
            var o={str:hex};
            setProp(o,'valueOf',function(){ return hex; });
            setProp(o,'toString',function(){ return 'ObjectId("'+hex+'")'; });
            __wn.set(o,{type:type,hex:hex});
            return o;
          }
          function idInfo(o){
            if(o===null || (typeof o!=='object' && typeof o!=='function')){ return null; }
            return __wn.get(o) || null;
          }
          function mkRegex(src,flags){ return new __RegExp(src,flags); }
          function mkOpaque(name){ var o={}; __on.set(o,name); return o; }
          function opaqueInfo(o){
            if(o===null || (typeof o!=='object' && typeof o!=='function')){ return null; }
            return __on.get(o) || null;
          }
          function readDate(o){
            try { var t=__apply(__dateGetTime, o, []); return (typeof t==='number') ? t : null; } catch(e){ return null; }
          }
          function ownKeys(o){ return __keys(o); }
          function compileFn(src){
            var f=new __Function('return ('+src+'\\n);');
            var r=__apply(f, undefined, []);
            if(typeof r!=='function'){ throw new __TypeError('source is not a function'); }
            return r;
          }
          function compileBody(src){ return new __Function(src); }
          function compileScript(src){
            new __Function(src);
            var q=__stringify(src);
            return new __Function('return eval('+q+');');
          }
          function callWithThis(fn,doc){
            globalThis.obj=doc;
            try { return __apply(fn, doc, []); } finally { globalThis.obj=null; }
          }
          function mrBegin(maxCount,maxBytes){
            var results=[], count=0, bytes=0, ws=new __WeakSet();
            var __wsAdd=__WeakSet.prototype.add, __wsHas=__WeakSet.prototype.has, __wsDelete=__WeakSet.prototype.delete;
            function size(v, depth){
              if(v===null || v===undefined){ return 4; }
              var t=typeof v;
              if(t==='string'){ return 8 + v.length*2; }
              if(t==='number' || t==='boolean'){ return 8; }
              if(t==='bigint'){ return 16; }
              if(t==='function' || t==='symbol'){ return 8; }
              if(depth>8){ return 64; }
              if(__apply(__wsHas, ws, [v])){ return 8; }
              __apply(__wsAdd, ws, [v]);
              var s=16;
              try {
                if(__isArray(v)){
                  var len=v.length;
                  if(len>1000000){ return 100000000; }
                  var lim=len<256?len:256;
                  for(var i=0;i<lim;i++){ s+=size(v[i], depth+1); if(s>20000000){ break; } }
                  if(len>lim){ s+=(len-lim)*16; }
                } else if(__apply(__dateGetTime, v, []) !== undefined) {
                  s+=8;
                } else {
                  var ks=__keys(v);
                  var limk=ks.length<128?ks.length:128;
                  for(var j=0;j<ks.length;j++){
                    if(j>=128){ s+=(ks.length-128)*16; break; }
                    var k=ks[j];
                    var d=__getDesc(v,k);
                    if(d && 'value' in d){ s+=k.length*2+size(d.value, depth+1); } else { s+=k.length*2+16; }
                    if(s>20000000){ break; }
                  }
                }
              } catch(e) { s+=64; }
              __apply(__wsDelete, ws, [v]);
              return s;
            }
            function emit(key, value){
              count++;
              if(count>maxCount){ throw new __Error('mapReduce emit count limit exceeded ('+maxCount+')'); }
              bytes += size(key,0) + size(value,0);
              if(bytes>maxBytes){ throw new __Error('mapReduce emit size limit exceeded ('+maxBytes+' bytes)'); }
              results.push({_id:key, value:value});
            }
            globalThis.emit=emit;
            globalThis.ObjectId=function(){
              var hex='0123456789abcdef'; var id='';
              for(var i=0;i<24;i++){ id+=hex.charAt(Math.floor(Math.random()*16)); }
              return id;
            };
            return { get: function(){ return results; } };
          }
          globalThis.ObjectId=function(){ var h='0123456789abcdef', id=''; for(var i=0;i<24;i++){ id+=h.charAt(Math.floor(Math.random()*16)); } return mkOid(id,'ObjectId'); };
          return [makeObj,makeArr,mkDate,mkOid,idInfo,mkRegex,mkOpaque,opaqueInfo,readDate,ownKeys,setProp,
                  compileFn,compileBody,compileScript,callWithThis,mrBegin,
                  function(api){ return api.get(); }];
        })()
        """;
}
