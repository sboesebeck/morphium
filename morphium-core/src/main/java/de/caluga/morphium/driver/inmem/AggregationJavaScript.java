package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.MongoJSScript;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.ResourceLimits;
import org.graalvm.polyglot.SandboxPolicy;
import org.graalvm.polyglot.Value;

import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/** Opt-in GraalJS execution for trusted, synchronous in-memory aggregation tests (#508). */
public final class AggregationJavaScript {
    private static final ThreadLocal<Engine> ENGINE = new ThreadLocal<>();
    private static final HostAccess NO_HOST_ACCESS = HostAccess.newBuilder(HostAccess.NONE).allowMutableTargetMappings().build();
    private static final ResourceLimits LIMITS = ResourceLimits.newBuilder().statementLimit(100_000, null).build();

    private AggregationJavaScript() {
    }

    /**
     * Enables $function and $accumulator on this thread for the duration of the supplied operation.
     * Only use with trusted pipelines and data. The constrained sandbox shares the JVM heap.
     */
    public static <T> T withEnabled(Supplier<T> operation) {
        if (ENGINE.get() != null) {
            return operation.get();
        }

        try (Engine engine = Engine.newBuilder("js").sandbox(SandboxPolicy.CONSTRAINED)
                .useSystemProperties(false).out(OutputStream.nullOutputStream()).err(OutputStream.nullOutputStream()).build()) {
            ENGINE.set(engine);
            try {
                return operation.get();
            } finally {
                ENGINE.remove();
            }
        }
    }

    private static Engine requireEnabled(String op) {
        Engine engine = ENGINE.get();
        if (engine == null) {
            throw new UnsupportedOperationException(op + " is disabled. Use AggregationJavaScript.withEnabled for trusted pipelines");
        }
        return engine;
    }

    public static Object evaluateFunction(Map<String, Expr> params, Map<String, Object> document) {
        requireEnabled("$function");
        if (params.get("body") == null) {
            throw error(31261, "$function requires body");
        }
        String body = code(params.get("body").toQueryObject(), "$function body", 31262);
        if (params.get("args") == null) {
            throw error(31263, "$function requires args");
        }
        if (params.get("lang") == null) {
            throw error(31418, "$function requires lang");
        }
        if (!"js".equals(params.get("lang").toQueryObject())) {
            throw error(31419, "$function only supports lang 'js'");
        }
        return invoke("$function", body, arguments(params.get("args"), document, "$function args", 31266));
    }

    private static String code(Object value, String field, int errorCode) {
        if (value instanceof MongoJSScript script && script.getContext() == null) {
            return script.getJs();
        }
        if (value instanceof String text) {
            return text;
        }
        throw error(errorCode, field + " must be a String or Code");
    }

    private static List<?> arguments(Expr expr, Map<String, Object> document, String field, int errorCode) {
        if (expr.evaluate(document) instanceof List<?> args) {
            return args;
        }
        throw error(errorCode, field + " must evaluate to an array");
    }

    // Only the engine (compiled code) is shared. Each invocation gets fresh globals and copies
    // of its inputs. No host objects, script bindings or guest values escape the context.
    private static Object invoke(String op, String body, List<?> args) {
        try (Context context = Context.newBuilder("js").engine(requireEnabled(op))
                .sandbox(SandboxPolicy.CONSTRAINED).allowHostAccess(NO_HOST_ACCESS)
                .allowHostClassLookup(null).resourceLimits(LIMITS).build()) {
            Object[] values = new Object[args.size()];
            for (int i = 0; i < values.length; i++) {
                values[i] = toGuest(context, args.get(i));
            }
            Value function = context.eval("js", "(" + body + "\n)");
            if (!function.canExecute()) {
                throw error(139, op + " expected a JavaScript function");
            }
            return new ResultReader().read(function.execute(values), 0);
        } catch (PolyglotException ex) {
            throw error(139, op + " failed: " + ex.getMessage());
        }
    }

    private static Object toGuest(Context context, Object value) {
        if (value == null || value instanceof String || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        if (value instanceof Date date) {
            return context.eval("js", "Date").newInstance(date.getTime());
        }
        if (value instanceof List<?> list) {
            Value array = context.eval("js", "[]");
            for (int i = 0; i < list.size(); i++) {
                array.setArrayElement(i, toGuest(context, list.get(i)));
            }
            return array;
        }
        if (value instanceof Map<?, ?> map) {
            Value object = context.eval("js", "Object.create(null)");
            map.forEach((key, item) -> object.putMember((String) key, toGuest(context, item)));
            // Copy own keys (even "__proto__") onto an ordinary JavaScript document.
            return context.eval("js", "obj => ({...obj})").execute(object);
        }
        throw error(139, "Unsupported JavaScript argument type " + value.getClass().getName());
    }

    // A small number of JS statements can produce a huge sparse array or a graph with
    // many repeated references. Bound the work to materialize the result on the Java side.
    private static final class ResultReader {
        private int remaining = 100_000;

        Object read(Value value, int depth) {
            if (--remaining < 0) {
                throw error(139, "JavaScript result exceeds 100,000 values");
            }
            if (depth > 100) {
                throw error(139, "JavaScript result is cyclic or nested too deeply");
            }
            if (value.isNull()) return null;
            if (value.isBoolean()) return value.asBoolean();
            if (value.isString()) return value.asString();
            if (value.isNumber()) return value.asDouble();
            if (value.isInstant()) return Date.from(value.asInstant());
            if (value.hasArrayElements()) {
                List<Object> result = new ArrayList<>();
                long size = value.getArraySize();
                for (long i = 0; i < size; i++) {
                    result.add(read(value.getArrayElement(i), depth + 1));
                }
                return result;
            }
            if (value.hasMembers() && !value.canExecute()) {
                Map<String, Object> result = new LinkedHashMap<>();
                for (String key : value.getMemberKeys()) {
                    result.put(key, read(value.getMember(key), depth + 1));
                }
                return result;
            }
            throw error(139, "Unsupported JavaScript result");
        }
    }

    private static MorphiumDriverException error(int code, String message) {
        MorphiumDriverException ex = new MorphiumDriverException(message);
        ex.setMongoCode(code);
        return ex;
    }

    /** Parsed once per output field. The caller owns a separate state per group. */
    static final class Accumulator {
        private static final Set<String> FIELDS = Set.of("init", "initArgs", "accumulate", "accumulateArgs", "merge", "finalize", "lang");
        private final String init;
        private final Expr initArgs;
        private final String accumulate;
        private final Expr accumulateArgs;
        private final String finalizeCode;

        Accumulator(Object payload) {
            requireEnabled("$accumulator");
            if (!(payload instanceof Map<?, ?> spec)) {
                throw error(4544701, "$accumulator requires a document");
            }
            for (Object field : spec.keySet()) {
                if (!FIELDS.contains(field)) {
                    throw error(4544706, "$accumulator unexpected field " + field);
                }
            }
            if (spec.containsKey("lang") && !"js".equals(spec.get("lang"))) {
                throw error(4544705, "$accumulator only supports lang 'js'");
            }
            init = code(required(spec, "init", 4544707), "$accumulator init", 4544702);
            initArgs = spec.containsKey("initArgs") ? Expr.parse(spec.get("initArgs")) : Expr.arrayExpr();
            accumulate = code(required(spec, "accumulate", 4544708), "$accumulator accumulate", 4544702);
            // A single in-memory partition never merges partial states, just like standalone mongod.
            code(required(spec, "merge", 4544709), "$accumulator merge", 4544702);
            accumulateArgs = Expr.parse(required(spec, "accumulateArgs", 4544710));
            finalizeCode = spec.containsKey("finalize") ? code(spec.get("finalize"), "$accumulator finalize", 4544702) : null;
        }

        private static Object required(Map<?, ?> spec, String key, int errorCode) {
            if (!spec.containsKey(key)) {
                throw error(errorCode, "$accumulator requires " + key);
            }
            return spec.get(key);
        }

        @SuppressWarnings("unchecked")
        Object init(Object key) {
            Map<String, Object> fields = key instanceof Map ? (Map<String, Object>) key : Map.of();
            return invoke("$accumulator init", init, arguments(initArgs, fields, "$accumulator initArgs", 4544711));
        }

        Object accumulate(Object state, Map<String, Object> document) {
            List<Object> args = new ArrayList<>();
            args.add(state);
            args.addAll(arguments(accumulateArgs, document, "$accumulator accumulateArgs", 4544712));
            return invoke("$accumulator accumulate", accumulate, args);
        }

        Object finish(Object state) {
            return finalizeCode == null ? state : invoke("$accumulator finalize", finalizeCode, Collections.singletonList(state));
        }
    }
}
