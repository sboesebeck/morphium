package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.List;
import java.util.Map;

/**
 * Per-command JavaScript scope holder used by the in-memory driver and PoppyDB on every
 * command. It carries the driver's own enabled flag, script time limit and the command's
 * maxTimeMS, and holds the actual GraalJS-backed sandbox lazily behind an interface so that
 * merely opening and closing a command scope never loads any {@code org.graalvm.*} class.
 * Internal API, not part of the public Morphium contract.
 */
public final class JsCommandScope implements AutoCloseable {
    public static final long DEFAULT_TIMEOUT_MS = 60_000L;
    public static final long DEFAULT_MAX_EMIT_BYTES = 256L * 1024 * 1024;
    static final int CODE_MAX_TIME_MS = 50;
    static final int CODE_INTERRUPTED = 11601;
    static final int CODE_SCRIPT = 139;
    static final int CODE_MEMORY = 139;
    static final int CODE_BAD_VALUE = 2;
    static final int CODE_JS_DISABLED_WHERE = 6108304;
    static final int CODE_JS_DISABLED = 31264;

    /** what runs the scripts of one command; its implementation needs GraalJS, nothing else refers to it */
    interface Sandbox extends AutoCloseable {
        boolean runWhere(String source, Map<String, Object> doc);

        void checkWhereSource(String source);

        Object callFunction(String source, List<Object> args);

        List<Map<String, Object>> mapReduce(String mapFunction, String reduceFunction, String finalizeFunction,
                                            List<Map<String, Object>> documents);

        @Override
        void close();
    }

    private static final ThreadLocal<JsCommandScope> CURRENT = new ThreadLocal<>();

    private final JsCommandScope root;
    private final boolean owner;
    private final boolean enabled;
    private final long timeoutMs;
    private final long maxTimeMs;
    private final long maxEmitBytes;
    private String operator = "JavaScript";
    private Sandbox delegate;
    private boolean closed;

    private JsCommandScope(long maxTimeMs, boolean enabled, long timeoutMs, long maxEmitBytes) {
        this.root = this;
        this.owner = true;
        this.enabled = enabled;
        this.timeoutMs = timeoutMs;
        this.maxTimeMs = maxTimeMs;
        this.maxEmitBytes = maxEmitBytes;
    }

    private JsCommandScope(JsCommandScope root) {
        this.root = root;
        this.owner = false;
        this.enabled = root.enabled;
        this.timeoutMs = root.timeoutMs;
        this.maxTimeMs = root.maxTimeMs;
        this.maxEmitBytes = root.maxEmitBytes;
    }

    /** Opens a scope for one command; nested opens on the same thread share the outer scope. */
    public static JsCommandScope open(long maxTimeMs, boolean enabled, long timeoutMs) {
        return open(maxTimeMs, enabled, timeoutMs, DEFAULT_MAX_EMIT_BYTES);
    }

    /** Opens a scope with an explicit mapReduce total emit byte budget (0 = unlimited). */
    public static JsCommandScope open(long maxTimeMs, boolean enabled, long timeoutMs, long maxEmitBytes) {
        if (maxTimeMs < 0) {
            throw coded(CODE_BAD_VALUE, "BSON field 'maxTimeMS' value must be >= 0, got " + maxTimeMs, null);
        }
        if (maxTimeMs > Integer.MAX_VALUE) {
            throw coded(CODE_BAD_VALUE, "BSON field 'maxTimeMS' value must be <= 2147483647, got " + maxTimeMs, null);
        }
        JsCommandScope cur = CURRENT.get();
        if (cur != null && !cur.closed) {
            return new JsCommandScope(cur.root);
        }
        if (maxEmitBytes < 0) {
            throw new IllegalArgumentException("serverSideJavascriptMaxEmitBytes must be >= 0");
        }
        JsCommandScope s = new JsCommandScope(maxTimeMs, enabled, timeoutMs, maxEmitBytes);
        CURRENT.set(s);
        return s;
    }

    static JsCommandScope current() {
        JsCommandScope cur = CURRENT.get();
        return cur != null && !cur.closed ? cur : null;
    }

    static void resetForTest() {
        JsCommandScope cur = CURRENT.get();
        if (cur != null) {
            try {
                cur.close();
            } catch (RuntimeException ignored) {
            }
        }
        CURRENT.remove();
    }

    JsCommandScope root() {
        return root;
    }

    boolean isEnabled() {
        return root.enabled;
    }

    long timeoutMs() {
        return root.timeoutMs;
    }

    long maxTimeMs() {
        return root.maxTimeMs;
    }

    long maxEmitBytes() {
        return root.maxEmitBytes;
    }

    String operator() {
        return root.operator;
    }

    void setOperator(String operator) {
        root.operator = operator == null ? "JavaScript" : operator;
    }

    void requireEnabled(String op) {
        setOperator(op);
        if (!root.enabled) {
            if ("$where".equals(op)) {
                throw coded(CODE_JS_DISABLED_WHERE, "no globalScriptEngine in $where parsing", null);
            }
            throw coded(CODE_JS_DISABLED,
                    "Cannot run server-side javascript without the javascript engine enabled", null);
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

    private MorphiumDriverException javascriptUnavailable(LinkageError e) {
        String op = operator();
        int code = "$where".equals(op) ? CODE_JS_DISABLED_WHERE : CODE_JS_DISABLED;
        return coded(code,
                String.join("", "JavaScript is not available: add org.", "graalvm.polyglot:js (GraalJS) to the classpath"), e);
    }

    Sandbox delegate() {
        JsCommandScope r = root;
        if (r.delegate == null) {
            try {
                r.delegate = JsSandbox.newScope(r);
            } catch (LinkageError e) {
                throw javascriptUnavailable(e);
            }
        }
        return r.delegate;
    }

    Sandbox peekDelegate() {
        return root.delegate;
    }

    boolean evalWhere(String source, Map<String, Object> doc) {
        requireEnabled("$where");
        try {
            return delegate().runWhere(source, doc);
        } catch (LinkageError e) {
            throw javascriptUnavailable(e);
        }
    }

    void validateWhereSource(String source) {
        requireEnabled("$where");
        try {
            delegate().checkWhereSource(source);
        } catch (LinkageError e) {
            throw javascriptUnavailable(e);
        }
    }

    Object evaluateFunction(String source, List<Object> args) {
        requireEnabled("$function");
        try {
            return delegate().callFunction(source, args);
        } catch (LinkageError e) {
            throw javascriptUnavailable(e);
        }
    }

    List<Map<String, Object>> mapReduce(String mapFunction, String reduceFunction,
                                        String finalizeFunction, List<Map<String, Object>> documents) {
        requireEnabled("mapReduce");
        try {
            return delegate().mapReduce(mapFunction, reduceFunction, finalizeFunction, documents);
        } catch (LinkageError e) {
            throw javascriptUnavailable(e);
        }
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
        Sandbox d = delegate;
        delegate = null;
        if (CURRENT.get() == this) {
            CURRENT.remove();
        }
        if (d != null) {
            d.close();
        }
    }
}
