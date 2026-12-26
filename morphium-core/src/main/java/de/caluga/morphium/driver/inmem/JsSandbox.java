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
    /** Maximum converted size in either direction: BSON document limit plus mongod's 16 KB margin. */
    static final long MAX_CONVERTED_BYTES = 16L * 1024 * 1024 + 16L * 1024;
    /** Default total mapReduce emit byte budget (256 MB, 0 = unlimited). */
    static final long DEFAULT_MAX_EMIT_BYTES = JsCommandScope.DEFAULT_MAX_EMIT_BYTES;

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

    /**
     * Nested script calls allowed at one time. A script that recurses without end must be stopped by
     * this count and not by the Java stack: GraalJS turns a StackOverflowError into a RangeError, but
     * an overflow that lands inside one of the engine's own locks can leave that lock held for good,
     * and every later script of the JVM then waits for it (seen once in a test run, three evaluations
     * parked in DynamicObjectLibraryImpl.insertIntoPutCache after the JVM's warning about a stack
     * overflow in ReentrantLock.lock). Measured: plain recursion overflows at about 780 calls on a
     * 1 MB stack and at about 110 on 256 KB, so 300 leaves room for the caller's own frames on the
     * usual 1 MB and more. The engine's own helper calls count as well (a recursive walk over a nested
     * value while a script is 70 calls deep). The count lowers the risk, it does not bound the stack:
     * a recursion through generators (yield*) is not counted per level, and a recursion through
     * built-ins (forEach, sort, JSON.stringify with toJSON) uses more stack per call; both can still
     * overflow before the count is reached, as can any recursion on a thread with a small stack.
     */
    static final int MAX_CALL_DEPTH = 300;

    private static final class CallDepthReached extends RuntimeException {
        CallDepthReached() {
            super("JavaScript call depth limit reached", null, false, false);
        }
    }

    private static final class DeadlineReached extends RuntimeException {
        DeadlineReached() {
            super("JavaScript deadline reached", null, false, false);
        }
    }

    private static final class ConversionBudget {
        final Object docId;
        final long limit;
        long bytes;

        ConversionBudget() {
            this(null);
        }

        ConversionBudget(Object docId) {
            this(docId, MAX_CONVERTED_BYTES);
        }

        ConversionBudget(Object docId, long limit) {
            this.docId = docId;
            this.limit = limit;
        }

        private String suffix() {
            return docId == null ? "" : " (document _id: " + docId + ")";
        }

        long remaining() {
            return Math.max(0L, limit - bytes);
        }

        void add(long n) {
            bytes += n;
            if (bytes > limit) {
                throw coded(CODE_SCRIPT, "JavaScript value exceeds the conversion limit of " + limit
                        + " bytes (BSON 16 MB + 16 KB; measured " + bytes + " bytes)" + suffix(), null);
            }
        }

        void ensureArrayLength(long len, String what) {
            if (len > remaining()) {
                throw coded(CODE_SCRIPT, what + " length " + len
                        + " exceeds the remaining conversion limit of " + remaining()
                        + " bytes (limit " + limit + " bytes; measured " + len + ")" + suffix(), null);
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
                        .onReturn(JsSandbox::onReturn)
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
        if (s == null) {
            return;
        }
        if (s.isPastDeadline()) {
            s.deadlineExceeded = true;
            throw new DeadlineReached();
        }
        if (++s.callDepth > MAX_CALL_DEPTH) {
            // no decrement here: onReturn is called for this frame as well. Decrementing twice let a
            // script that catches the refusal lower the count by one per attempt and recurse past it.
            throw new CallDepthReached();
        }
    }

    private static void onReturn(org.graalvm.polyglot.management.ExecutionEvent event) {
        Scope s = ACTIVE.get();
        if (s != null && s.callDepth > 0) {
            s.callDepth--;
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
        private volatile Context context;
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
        private Object currentDocumentId;
        private boolean closed;
        private volatile boolean evalActive;
        private volatile boolean deadlineExceeded;
        private int callDepth;
        private volatile boolean watchdogInterrupted;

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

        private String docSuffix() {
            if (currentDocumentId == null) {
                return "";
            }
            return " (document _id: " + currentDocumentId + ")";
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
            try {
                return guardedCall(op, action);
            } catch (MorphiumDriverException e) {
                if (!deadlineExceeded && causedByCallDepth(e)) {
                    throw coded(CODE_SCRIPT, (operator == null ? "JavaScript" : operator)
                            + " failed: script calls are nested deeper than " + MAX_CALL_DEPTH
                            + " (recursion without end?)", e);
                }
                throw e;
            }
        }

        private static boolean causedByCallDepth(Throwable t) {
            for (int i = 0; t != null && i < 20; i++, t = t.getCause()) {
                if (t instanceof CallDepthReached) {
                    return true;
                }
                if (t instanceof PolyglotException pe && pe.isHostException()
                        && pe.asHostException() instanceof CallDepthReached) {
                    return true;
                }
            }
            return false;
        }

        private <T> T guardedCall(String op, GuestCall<T> action) {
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
            callDepth = 0;
            watchdogInterrupted = false;
            // an interrupt that is pending now is the caller's own and stays; one that appears while the
            // script is being stopped is the watchdog's and is taken back at the end
            boolean callerInterrupted = Thread.currentThread().isInterrupted();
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
                if (pe.isInterrupted() && !watchdogInterrupted && !deadlineExceeded && !isPastDeadline()) {
                    // not ours: somebody interrupted the calling thread (executor shutdown, cancel).
                    // The script is over, the interrupt goes back to the caller.
                    discardContext();
                    Thread.currentThread().interrupt();
                    throw coded(CODE_INTERRUPTED, (operator == null ? "JavaScript" : operator)
                            + " was interrupted: the calling thread was interrupted", pe);
                }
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
                // under the watchdog's lock: a tick that is interrupting the context right now finishes
                // first, and no later tick touches this thread
                synchronized (watchdogLock) {
                    evalActive = false;
                }
                if (future != null) {
                    future.cancel(false);
                }
                if (callerInterrupted) {
                    // the caller's own interrupt, pending before the script started, stays whatever
                    // stopping the script did to the flag
                    Thread.currentThread().interrupt();
                } else if (watchdogInterrupted) {
                    // Context.interrupt() interrupts the thread to break blocking calls and leaves the flag
                    // set when the script takes longer to unwind than the interrupt waits; the thread
                    // serves the next command, whose first blocking call would fail. An interrupt by
                    // somebody else that arrives while the watchdog is stopping the script cannot be
                    // told apart from the watchdog's and is lost with it.
                    Thread.interrupted();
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
                    .option("js.string-length-limit", String.valueOf(MAX_CONVERTED_BYTES))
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

        private final Object watchdogLock = new Object();

        private void watchdogTick() {
            if (deadlineNanos == 0 || System.nanoTime() - deadlineNanos < 0) {
                return;
            }
            synchronized (watchdogLock) {
                Context c = context;
                if (!evalActive || closed || c == null) {
                    return;
                }
                deadlineExceeded = true;
                watchdogInterrupted = true;
                try {
                    c.interrupt(java.time.Duration.ofMillis(20));
                } catch (Throwable ignored) {
                }
            }
        }

        private int deadlineCounter;

        private void tickDeadline() {
            if ((++deadlineCounter & 1023) == 0) {
                checkDeadline();
            }
        }

        private String stripLeadingComments(String s) {
            int i = 0;
            int n = s.length();
            while (i < n) {
                tickDeadline();
                char ch = s.charAt(i);
                if (Character.isWhitespace(ch)) {
                    i++;
                } else if (ch == '/' && i + 1 < n && s.charAt(i + 1) == '/') {
                    i += 2;
                    while (i < n && s.charAt(i) != '\n') {
                        tickDeadline();
                        i++;
                    }
                } else if (ch == '/' && i + 1 < n && s.charAt(i + 1) == '*') {
                    int j = i + 2;
                    boolean closed = false;
                    while (j + 1 < n) {
                        tickDeadline();
                        if (s.charAt(j) == '*' && s.charAt(j + 1) == '/') {
                            i = j + 2;
                            closed = true;
                            break;
                        }
                        j++;
                    }
                    if (!closed) {
                        return "";
                    }
                } else {
                    break;
                }
            }
            return s.substring(i);
        }

        private int trailingLineCommentStart(String s, int lineStart, int end) {
            boolean inSingle = false;
            boolean inDouble = false;
            for (int i = lineStart; i + 1 < end; i++) {
                tickDeadline();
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

        /**
         * Strips trailing whitespace and semicolons, nothing else. Trailing comments are left to the
         * JavaScript parser: the function text is compiled as {@code return (<text>);}, which accepts
         * block comments. Parsing comments by hand from the end of the text cannot tell a comment from a
         * string and once cut into the function (#550 review round 3). mongod behaves the same:
         * {@code function(){..} ;} is accepted, a final line comment ({@code function(){..} // c}) is a
         * compile error (139) because it swallows the closing parenthesis.
         */
        private String stripTrailingNoise(String s) {
            int end = s.length();
            while (true) {
                while (end > 0 && Character.isWhitespace(s.charAt(end - 1))) {
                    tickDeadline();
                    end--;
                }
                if (end == 0) {
                    return "";
                }
                if (s.charAt(end - 1) == ';') {
                    tickDeadline();
                    end--;
                    continue;
                }
                return s.substring(0, end);
            }
        }

        private boolean startsWithFunctionKeyword(String s) {
            int i = 0;
            int n = s.length();
            if (s.startsWith("async")) {
                i = 5;
                while (i < n && Character.isWhitespace(s.charAt(i))) {
                    tickDeadline();
                    i++;
                }
            }
            if (n - i < 8 || !s.regionMatches(i, "function", 0, 8)) {
                return false;
            }
            if (i + 8 == n) {
                return true;
            }
            char next = s.charAt(i + 8);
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

        private boolean hasOpenTrailingLineComment(String s) {
            int end = s.length();
            while (end > 0 && Character.isWhitespace(s.charAt(end - 1))) {
                tickDeadline();
                end--;
            }
            int lineStart = end - 1;
            while (lineStart > 0 && s.charAt(lineStart - 1) != '\n') {
                tickDeadline();
                lineStart--;
            }
            return trailingLineCommentStart(s, lineStart, end) >= 0;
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
                currentDocumentId = doc == null ? null : doc.get("_id");
                try {
                    ConversionBudget budget = new ConversionBudget(currentDocumentId);
                    Value jsDoc = toJsInternal(doc, false, budget, 0, new IdentityHashMap<>());
                    Value result = hCallWithThis.execute(cw.fn, jsDoc);
                    return truthyInternal(result);
                } finally {
                    currentDocumentId = null;
                }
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
                // a function text often ends in a semicolon ("function(){ .. };"); mongod accepts that
                fn = hCompileFn.execute(stripTrailingNoise(source));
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
                currentDocumentId = null;
                ConversionBudget budget = new ConversionBudget(currentDocumentId);
                IdentityHashMap<Object, Boolean> seen = new IdentityHashMap<>();
                Object[] jsArgs = new Object[args == null ? 0 : args.size()];
                for (int i = 0; i < jsArgs.length; i++) {
                    checkDeadline();
                    jsArgs[i] = toJsInternal(args.get(i), true, budget, 0, seen);
                }
                Value r = fn.execute(jsArgs);
                return fromJsInternal(r, new ConversionBudget(currentDocumentId), 0);
            });
        }

        private Value toJsInternal(Object o, boolean strict, ConversionBudget budget,
                                   int depth, IdentityHashMap<Object, Boolean> seen) {
            checkDeadline();
            if (o == null) {
                budget.add(1);
                return null;
            }
            if (o instanceof Boolean) {
                budget.add(1);
                return context.asValue(o);
            }
            if (o instanceof String s) {
                budget.add(Math.max(1, s.length()));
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
                budget.add(8);
                return hMkDate.execute(d.getTime());
            }
            if (o instanceof ObjectId oid) {
                budget.add(12);
                return hMkOid.execute(oid.toHexString(), "ObjectId");
            }
            if (o instanceof MorphiumId mid) {
                budget.add(12);
                return hMkOid.execute(mid.toString(), "MorphiumId");
            }
            if (o instanceof Pattern p) {
                budget.add(Math.max(1, p.pattern().length()));
                StringBuilder flags = new StringBuilder();
                if ((p.flags() & Pattern.CASE_INSENSITIVE) != 0) flags.append('i');
                if ((p.flags() & Pattern.MULTILINE) != 0) flags.append('m');
                if ((p.flags() & Pattern.DOTALL) != 0) flags.append('s');
                return hMkRegex.execute(p.pattern(), flags.toString());
            }
            if (o instanceof byte[] b) {
                budget.add(Math.max(1, b.length));
                return hMkOpaque.execute("byte[]", b.length);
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
                        budget.add(key.length());
                        Value val = toJsInternal(e.getValue(), strict, budget, depth + 1, seen);
                        hSetProp.execute(obj, key, val);
                    }
                    return obj;
                });
            }
            if (o instanceof List<?> list) {
                return containerToJs(o, depth, budget, seen, () -> {
                    budget.ensureArrayLength(list.size(), "JavaScript array");
                    Value arr = hMakeArr.execute();
                    int i = 0;
                    for (Object item : list) {
                        checkDeadline();
                        arr.setArrayElement(i++, toJsInternal(item, strict, budget, depth + 1, seen));
                    }
                    return arr;
                });
            }
            if (o.getClass().isArray()) {
                return containerToJs(o, depth, budget, seen, () -> {
                    int len = Array.getLength(o);
                    budget.ensureArrayLength(len, "JavaScript array");
                    Value arr = hMakeArr.execute();
                    for (int i = 0; i < len; i++) {
                        checkDeadline();
                        arr.setArrayElement(i, toJsInternal(Array.get(o, i), strict, budget, depth + 1, seen));
                    }
                    return arr;
                });
            }
            if (strict) {
                throw coded(CODE_BAD_VALUE, "Unsupported JavaScript argument type: " + typeName(o), null);
            }
            budget.add(1);
            return hMkOpaque.execute(typeName(o), 0);
        }

        private Value containerToJs(Object o, int depth, ConversionBudget budget,
                                    IdentityHashMap<Object, Boolean> seen, java.util.function.Supplier<Value> build) {
            if (depth + 1 > MAX_DEPTH) {
                throw coded(CODE_SCRIPT, "JavaScript value nesting exceeds the depth limit of " + MAX_DEPTH + docSuffix(), null);
            }
            if (seen.containsKey(o)) {
                throw coded(CODE_SCRIPT, "JavaScript value is cyclic" + docSuffix(), null);
            }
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
                budget.add(1);
                return null;
            }
            if (v.isBoolean()) {
                budget.add(1);
                return v.asBoolean();
            }
            if (v.isString()) {
                String s = v.asString();
                budget.add(Math.max(1, s.length()));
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
                    throw coded(CODE_SCRIPT, "JavaScript result nesting exceeds the depth limit of " + MAX_DEPTH + docSuffix(), null);
                }
                long n = v.getArraySize();
                budget.ensureArrayLength(n, "JavaScript array");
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
                    throw coded(CODE_SCRIPT, "JavaScript result nesting exceeds the depth limit of " + MAX_DEPTH + docSuffix(), null);
                }
                Value idInfo = hIdInfo.execute(v);
                if (idInfo != null && !idInfo.isNull()) {
                    String hex = idInfo.getMember("hex").asString();
                    budget.add(12);
                    try {
                        return new MorphiumId(hex);
                    } catch (RuntimeException e) {
                        throw coded(CODE_SCRIPT, "Invalid JavaScript ObjectId result", e);
                    }
                }
                Value opaque = hOpaqueInfo.execute(v);
                if (opaque != null && !opaque.isNull()) {
                    Value name = opaque.getMember("name");
                    throw coded(CODE_SCRIPT, "Unsupported JavaScript result value: "
                            + (name == null || name.isNull() ? "opaque" : name.asString()), null);
                }
                Value dates = hReadDate.execute(v);
                if (dates != null && dates.isNumber()) {
                    budget.add(8);
                    return new Date(dates.asLong());
                }
                Value keysValue = hOwnKeys.execute(v);
                long keyCount = keysValue.getArraySize();
                budget.ensureArrayLength(keyCount, "JavaScript object members");
                Map<String, Object> map = new LinkedHashMap<>();
                for (long i = 0; i < keyCount; i++) {
                    checkDeadline();
                    String key = keysValue.getArrayElement(i).asString();
                    budget.add(key.length());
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
                Value mr = hMrBegin.execute(command.maxEmitBytes(), MAX_CONVERTED_BYTES);
                IdentityHashMap<Object, Boolean> seen = new IdentityHashMap<>();
                for (Map<String, Object> doc : documents) {
                    checkDeadline();
                    currentDocumentId = doc == null ? null : doc.get("_id");
                    try {
                        Value jsDoc = toJsInternal(doc, false, new ConversionBudget(currentDocumentId), 0, seen);
                        hCallWithThis.execute(mapFn, jsDoc);
                    } finally {
                        currentDocumentId = null;
                    }
                }
                Value emittedVal = hMrGet.execute(mr);
                long emittedLimit = command.maxEmitBytes() > 0
                        ? command.maxEmitBytes() + 65_536L : Long.MAX_VALUE / 4;
                Object emittedRaw = fromJsInternal(emittedVal, new ConversionBudget(currentDocumentId, emittedLimit), 0);
                List<?> emitted = emittedRaw instanceof List<?> l ? l : List.of();
                Map<Object, List<Object>> grouped = new LinkedHashMap<>();
                Map<Object, Object> keyByGroup = new LinkedHashMap<>();
                for (Object item : emitted) {
                    checkDeadline();
                    Map<?, ?> em = (Map<?, ?>) item;
                    Object key = em.get("_id");
                    Object groupKey = QueryHelper.contentKey(key);
                    grouped.computeIfAbsent(groupKey, k -> new ArrayList<>()).add(em.get("value"));
                    keyByGroup.putIfAbsent(groupKey, key);
                }
                List<Map<String, Object>> finalResults = new ArrayList<>();
                for (Map.Entry<Object, List<Object>> entry : grouped.entrySet()) {
                    checkDeadline();
                    Object key = keyByGroup.get(entry.getKey());
                    List<Object> values = entry.getValue();
                    IdentityHashMap<Object, Boolean> convSeen = new IdentityHashMap<>();
                    Value reduced;
                    if (!hasReduce) {
                        Object raw = values.size() == 1 ? values.get(0) : values;
                        reduced = toJsInternal(raw, false, new ConversionBudget(currentDocumentId, emittedLimit), 0, convSeen);
                    } else {
                        Object jsKey = toJsInternal(key, false, new ConversionBudget(currentDocumentId), 0, convSeen);
                        Object jsValues = toJsInternal(values, false, new ConversionBudget(currentDocumentId, emittedLimit), 0, convSeen);
                        reduced = reduceFn.execute(jsKey, jsValues);
                    }
                    if (hasFinalize) {
                        Object jsKey = toJsInternal(key, false, new ConversionBudget(currentDocumentId), 0, convSeen);
                        reduced = finalizeFn.execute(jsKey, reduced);
                    }
                    Map<String, Object> result = new LinkedHashMap<>();
                    result.put("_id", key);
                    result.put("value", fromJsInternal(reduced, new ConversionBudget(currentDocumentId), 0));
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
          var __Math=Math, __random=Math.random, __floor=Math.floor, __min=Math.min, __global=globalThis, __eval=eval;
          var __apply=Reflect.apply;
          var __define=__Object.defineProperty, __keys=__Object.keys, __getDesc=__Object.getOwnPropertyDescriptor;
          var __create=__Object.create, __hasOwn=__Object.prototype.hasOwnProperty;
          var __isArray=__Array.isArray, __stringify=__JSON.stringify, __regexTest=__RegExp.prototype.test;
          var __toLowerCase=__String.prototype.toLowerCase, __indexOf=__String.prototype.indexOf;
          var __dateGetTime=__Date.prototype.getTime;
          var __wmGet=__WeakMap.prototype.get, __wmSet=__WeakMap.prototype.set;
          var __wsAdd=__WeakSet.prototype.add, __wsHas=__WeakSet.prototype.has, __wsDelete=__WeakSet.prototype.delete;
          var __wn=new __WeakMap(), __on=new __WeakMap();
          var __hexRe=/^[0-9a-fA-F]{24}$/;
          var __currentDocId=null;
          function propDesc(v, enumerable){
            return {__proto__: null, value: v, writable: true, enumerable: enumerable, configurable: true};
          }
          function setProp(o,k,v){ __apply(__define, __Object, [o,k,propDesc(v,true)]); }
          function setHidden(o,k,v){ __apply(__define, __Object, [o,k,propDesc(v,false)]); }
          function nullDict(){ return __apply(__create, __Object, [null]); }
          function makeObj(){ return {}; }
          function makeArr(){ return []; }
          function mkDate(ms){ return new __Date(ms); }
          function newOidHex(){
            var h='0123456789abcdef', id='';
            for(var i=0;i<24;i++){
              id += h[__apply(__floor, __Math, [__apply(__random, __Math, [])*16])];
            }
            return id;
          }
          function ObjectId(arg){
            var hex;
            if(arguments.length===0){
              hex=newOidHex();
            } else {
              if(typeof arg!=='string'){ throw new __Error('invalid object id: length'); }
              if(arg.length!==24){ throw new __Error('invalid object id: length'); }
              if(!__apply(__regexTest, __hexRe, [arg])){ throw new __Error('invalid object id: not hex'); }
              hex=__apply(__toLowerCase, arg, []);
            }
            return mkOid(hex,'ObjectId');
          }
          var __oidProto=ObjectId.prototype;
          function mkOid(hex,type){
            var o=__apply(__create, __Object, [__oidProto]);
            setHidden(o,'str',hex);
            setHidden(o,'valueOf',function(){ return hex; });
            setHidden(o,'toString',function(){ return 'ObjectId("'+hex+'")'; });
            setHidden(o,'toJSON',function(){ var j={}; setProp(j,'$oid',hex); return j; });
            setHidden(o,'equals',function(other){
              var i=__apply(__wmGet, __wn, [other]);
              return !!(i && i.hex===hex);
            });
            var rec=nullDict();
            setProp(rec,'type',type);
            setProp(rec,'hex',hex);
            __apply(__wmSet, __wn, [o,rec]);
            return o;
          }
          function idInfo(o){
            if(o===null || (typeof o!=='object' && typeof o!=='function')){ return null; }
            return __apply(__wmGet, __wn, [o]) || null;
          }
          function mkRegex(src,flags){ return new __RegExp(src,flags); }
          function mkOpaque(name,bytes){
            var o={};
            var rec=nullDict();
            setProp(rec,'name',name);
            setProp(rec,'bytes',bytes||0);
            __apply(__wmSet, __on, [o,rec]);
            return o;
          }
          function opaqueInfo(o){
            if(o===null || (typeof o!=='object' && typeof o!=='function')){ return null; }
            return __apply(__wmGet, __on, [o]) || null;
          }
          function readDate(o){
            try {
              var t=__apply(__dateGetTime, o, []);
              return (typeof t==='number') ? t : null;
            } catch(e){ return null; }
          }
          function ownKeys(o){ return __apply(__keys, __Object, [o]); }
          function compileFn(src){
            var f=new __Function('return ('+src+');');
            var r=__apply(f, undefined, []);
            if(typeof r!=='function'){ throw new __TypeError('source is not a function'); }
            return r;
          }
          function compileBody(src){ return new __Function(src); }
          function compileScript(src){
            var body=new __Function(src);
            var q=__stringify(src);
            var wrapper=new __Function('eval', 'return eval('+q+');');
            return function(){
              try {
                return __apply(wrapper, this, [__eval]);
              } catch(e) {
                var msg=(e && e.message) ? __String(e.message) : '';
                if(e && e.name==='SyntaxError' && __apply(__indexOf, msg, ['return'])>=0){
                  return __apply(body, this, arguments);
                }
                throw e;
              }
            };
          }
          function docIdText(doc){
            if(doc===null || typeof doc!=='object'){ return null; }
            var d=__apply(__getDesc, __Object, [doc,'_id']);
            if(!d || !__apply(__hasOwn, d, ['value'])){ return null; }
            var id=d.value;
            if(id===null || id===undefined){ return null; }
            if(typeof id==='string'){ return id; }
            if(typeof id==='number' || typeof id==='boolean'){ return __String(id); }
            var info=__apply(__wmGet, __wn, [id]);
            if(info){ return info.hex; }
            try {
              var s=__stringify(id);
              return (s===undefined) ? __String(id) : s;
            } catch(e){ return __String(id); }
          }
          function docSuffix(){
            return (__currentDocId===null) ? '' : ' (document _id: '+__currentDocId+')';
          }
          function callWithThis(fn,doc){
            var prev=__currentDocId;
            __currentDocId=docIdText(doc);
            try {
              __apply(__define, __Object, [__global,'obj',propDesc(doc,true)]);
              return __apply(fn, doc, []);
            } finally {
              try { __apply(__define, __Object, [__global,'obj',propDesc(null,true)]); } catch(e){}
              __currentDocId=prev;
            }
          }
          function mrBegin(maxBytes, singleLimit){
            var results=[], bytes=0, ws=new __WeakSet(), EMIT_OVERHEAD=64;
            function exceed(ctx, measured, detail){
              var e=nullDict();
              setProp(e,'kind','size');
              setProp(e,'measured',measured);
              setProp(e,'detail',detail);
              throw e;
            }
            function charge(ctx,n,detail){
              if(n > ctx.remaining - ctx.measured){
                exceed(ctx, ctx.measured + n, detail);
              }
              ctx.measured += n;
            }
            function chargeString(ctx,s,detail){
              var len=s.length;
              if(len > ctx.remaining - ctx.measured){
                exceed(ctx, ctx.measured + len, detail);
              }
              ctx.measured += len;
            }
            function walk(v, depth, ctx){
              if(depth>100){
                throw new __Error('mapReduce emit depth limit exceeded (100)' + docSuffix());
              }
              if(v===null || v===undefined){ charge(ctx,1,'null'); return; }
              var t=typeof v;
              if(t==='boolean'){ charge(ctx,1,'boolean'); return; }
              if(t==='number'){ charge(ctx,8,'number'); return; }
              if(t==='string'){ chargeString(ctx,v,'string'); return; }
              if(t==='bigint'){ charge(ctx,16,'bigint'); return; }
              if(t==='function' || t==='symbol'){ charge(ctx,8,t); return; }
              var info=__apply(__wmGet, __wn, [v]);
              if(info){ charge(ctx,12,'ObjectId'); return; }
              var op=__apply(__wmGet, __on, [v]);
              if(op){
                var b=op.bytes||0;
                if(b > ctx.remaining - ctx.measured){ exceed(ctx, ctx.measured + b, op.name || 'binary'); }
                ctx.measured += b;
                return;
              }
              if(readDate(v)!==null){ charge(ctx,8,'date'); return; }
              if(__apply(__wsHas, ws, [v])){ charge(ctx,1,'cycle'); return; }
              __apply(__wsAdd, ws, [v]);
              try {
                if(__isArray(v)){
                  var len=v.length;
                  if(len > ctx.remaining - ctx.measured){
                    exceed(ctx, ctx.measured + len, 'array length '+len);
                  }
                  for(var i=0;i<len;i++){ walk(v[i], depth+1, ctx); }
                } else {
                  var ks=__apply(__keys, __Object, [v]);
                  if(ks.length > ctx.remaining - ctx.measured){
                    exceed(ctx, ctx.measured + ks.length, 'object keys length '+ks.length);
                  }
                  for(var j=0;j<ks.length;j++){
                    var k=ks[j];
                    chargeString(ctx,k,'key');
                    var d=__apply(__getDesc, __Object, [v,k]);
                    if(d && __apply(__hasOwn, d, ['value'])){ walk(d.value, depth+1, ctx); }
                    else { charge(ctx,16,'accessor'); }
                  }
                }
              } finally {
                __apply(__wsDelete, ws, [v]);
              }
            }
            function handleSize(e, base){
              if(e && e.kind==='size'){
                if(e.measured > singleLimit){
                  throw new __Error('JavaScript value exceeds the conversion limit of '+singleLimit
                    +' bytes (BSON 16 MB + 16 KB; measured '+e.measured+' bytes)' + docSuffix());
                }
                var total=base+e.measured;
                throw new __Error('mapReduce emitted data exceeds the configured limit of '+maxBytes
                  +' bytes (measured '+total+' bytes); increase --javascript-max-emit-bytes / '
                  +'setServerSideJavascriptMaxEmitBytes(...) or set 0 for unlimited' + docSuffix());
              }
              throw e;
            }
            function emit(key, value){
              var maxRemaining=(maxBytes>0) ? (maxBytes-bytes) : singleLimit;
              if(maxBytes>0 && maxRemaining<=0){
                var e0=nullDict();
                setProp(e0,'kind','size');
                setProp(e0,'measured',1);
                handleSize(e0,bytes);
              }
              var keyCtx=nullDict();
              setProp(keyCtx,'remaining',__apply(__min, __Math, [singleLimit,maxRemaining]));
              setProp(keyCtx,'measured',0);
              try { walk(key,0,keyCtx); } catch(e){ handleSize(e,bytes); }
              var afterKey=(maxBytes>0) ? (maxBytes-bytes-keyCtx.measured) : singleLimit;
              var valCtx=nullDict();
              setProp(valCtx,'remaining',__apply(__min, __Math, [singleLimit,afterKey]));
              setProp(valCtx,'measured',0);
              try { walk(value,0,valCtx); } catch(e){ handleSize(e,bytes+keyCtx.measured); }
              var add=keyCtx.measured+valCtx.measured+EMIT_OVERHEAD;
              if(maxBytes>0 && bytes+add>maxBytes){
                throw new __Error('mapReduce emitted data exceeds the configured limit of '+maxBytes
                  +' bytes (measured '+(bytes+add)+' bytes); increase --javascript-max-emit-bytes / '
                  +'setServerSideJavascriptMaxEmitBytes(...) or set 0 for unlimited' + docSuffix());
              }
              bytes+=add;
              var item=nullDict();
              setProp(item,'_id',key);
              setProp(item,'value',value);
              setProp(results, results.length, item);
            }
            __apply(__define, __Object, [__global,'emit',propDesc(emit,true)]);
            var api=nullDict();
            setProp(api,'get',function(){ return results; });
            return api;
          }
          __apply(__define, __Object, [__global,'ObjectId',propDesc(ObjectId,true)]);
          return [makeObj,makeArr,mkDate,mkOid,idInfo,mkRegex,mkOpaque,opaqueInfo,readDate,ownKeys,setProp,
                  compileFn,compileBody,compileScript,callWithThis,mrBegin,
                  function(api){ return api.get(); }];
        })()
        """;
}
