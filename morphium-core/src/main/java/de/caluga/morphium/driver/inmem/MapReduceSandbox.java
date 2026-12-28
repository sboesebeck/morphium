package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.Utils;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.ResourceLimits;
import org.graalvm.polyglot.SandboxPolicy;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.io.IOAccess;
import org.json.simple.parser.JSONParser;
import org.json.simple.parser.ParseException;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * One short-lived JVM per opted-in job. GraalJS statement counting alone cannot
 * bound allocations or time spent in built-ins. The bundled runtime has no
 * per-context heap limit, so never fall back to executing in the server JVM.
 */
final class MapReduceSandbox {
    private static final int MAX_FUNCTION_CHARS = 64 * 1024;
    private static final int MAX_RESULT_BYTES = 1024 * 1024;
    private static final int TIMEOUT_SECONDS = 15;

    private final String[] functions;

    MapReduceSandbox(String map, String reduce, String finalize) {
        if (map == null || map.isBlank()) {
            throw new MorphiumDriverException("mapReduce requires a map function");
        }
        functions = new String[]{map, reduce, finalize};
        for (String fn : functions) {
            if (fn != null && fn.length() > MAX_FUNCTION_CHARS) {
                throw new MorphiumDriverException("mapReduce function exceeds size limit");
            }
        }
    }

    List<Map<String, Object>> run(List<Map<String, Object>> documents) {
        // Only fixed JVM options and the application's class path go on the command line.
        var builder = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx128m", "-XX:MaxDirectMemorySize=16m", "-cp", System.getProperty("java.class.path"),
                Worker.class.getName());
        builder.environment().clear();
        builder.redirectError(ProcessBuilder.Redirect.DISCARD);
        try {
            Process worker = builder.start();
            try {
                // Both pipes can block. Cover input, evaluation and output with one deadline.
                var exchange = new FutureTask<>(() -> exchange(worker, documents));
                Thread.ofPlatform().daemon().name("mapReduce-io").start(exchange);
                return parseResults(exchange.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            } finally {
                worker.destroyForcibly();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MorphiumDriverException("mapReduce interrupted", e);
        } catch (TimeoutException e) {
            throw new MorphiumDriverException("mapReduce time limit exceeded", e);
        } catch (IOException | ExecutionException | ParseException e) {
            throw new MorphiumDriverException("mapReduce failed or exceeded its resource limits", e);
        }
    }

    private byte[] exchange(Process worker, List<Map<String, Object>> documents) throws IOException, InterruptedException {
        try (var out = worker.outputWriter(UTF_8)) {
            for (String fn : functions) {
                Utils.writeEscapedJsonString(fn == null ? "" : fn.strip(), out);
                out.newLine();
            }
            for (var doc : documents) {
                Utils.writeJson(doc, out);
                out.newLine();
            }
        }
        try (var in = worker.getInputStream()) {
            byte[] bytes = in.readNBytes(MAX_RESULT_BYTES + 1);
            if (bytes.length > MAX_RESULT_BYTES || worker.waitFor() != 0) {
                throw new IOException("mapReduce worker failed or exceeded its limits");
            }
            return bytes;
        }
    }

    private static List<Map<String, Object>> parseResults(byte[] bytes) throws ParseException {
        Object parsed = new JSONParser().parse(new String(bytes, UTF_8));
        if (!(parsed instanceof List<?> rows)) {
            throw new MorphiumDriverException("Invalid mapReduce result");
        }
        var results = new ArrayList<Map<String, Object>>(rows.size());
        for (Object row : rows) {
            if (!(row instanceof Map<?, ?> fields) || !fields.containsKey("value")) {
                throw new MorphiumDriverException("Invalid mapReduce result");
            }
            Object key = fields.get("_id");
            if (key instanceof Number n) {
                key = n.doubleValue();
            } else if (!(key instanceof String || key instanceof Boolean)) {
                throw new MorphiumDriverException("Invalid mapReduce key");
            }
            Object value = fields.get("value");
            checkDepth(value, 0);
            results.add(Doc.of("_id", key, "value", value));
        }
        return results;
    }

    // Keep deeply nested guest output away from recursive BSON encoding and mapping.
    private static void checkDepth(Object value, int depth) {
        if (depth > 100) {
            throw new MorphiumDriverException("mapReduce result exceeds nesting limit");
        }
        if (value instanceof Map<?, ?> map) {
            map.values().forEach(v -> checkDepth(v, depth + 1));
        } else if (value instanceof List<?> list) {
            list.forEach(v -> checkDepth(v, depth + 1));
        }
    }

    /** The worker's only input is three JSON strings followed by one JSON document per line. */
    static final class Worker {
        private static final String BOOTSTRAP = """
                (() => {
                    const groups = new Map();
                    const parse = JSON.parse, stringify = JSON.stringify, apply = Reflect.apply;
                    globalThis.emit = function(key, value) {
                        if (!groups.has(key)) groups.set(key, []);
                        groups.get(key).push(value);
                    };
                    globalThis.ObjectId = function() {
                        let id = '';
                        for (let i = 0; i < 24; i++) id += Math.floor(Math.random() * 16).toString(16);
                        return id;
                    };
                    return {
                        map(fn, json) { apply(fn, parse(json), []); },
                        finish(reduce, finalize) {
                            const rows = [];
                            for (const [key, values] of groups) {
                                let value = reduce ? reduce(key, values) : (values.length === 1 ? values[0] : values);
                                if (finalize) value = finalize(key, value);
                                rows.push({_id: key, value});
                            }
                            return stringify(rows);
                        }
                    };
                })()
                """;

        public static void main(String[] args) throws IOException {
            try (var in = new BufferedReader(new InputStreamReader(System.in, UTF_8));
                 Context js = Context.newBuilder("js")
                         .sandbox(SandboxPolicy.CONSTRAINED)
                         .allowHostAccess(HostAccess.newBuilder(HostAccess.NONE).allowMutableTargetMappings().build())
                         .allowHostClassLookup(null)
                         .allowIO(IOAccess.NONE)
                         .allowCreateThread(false)
                         .option("js.load", "false")
                         .in(InputStream.nullInputStream())
                         .out(OutputStream.nullOutputStream())
                         .err(OutputStream.nullOutputStream())
                         .resourceLimits(ResourceLimits.newBuilder().statementLimit(1_000_000, null).build())
                         .build()) {
                Value runtime = js.eval("js", BOOTSTRAP);
                Value parse = js.eval("js", "JSON.parse");
                Value map = function(js, parse.execute(in.readLine()).asString());
                Value reduce = function(js, parse.execute(in.readLine()).asString());
                Value finalize = function(js, parse.execute(in.readLine()).asString());
                if (map == null) throw new IllegalArgumentException("Missing map function");

                String line;
                while ((line = in.readLine()) != null) {
                    runtime.invokeMember("map", map, line);
                }
                String result = runtime.invokeMember("finish", reduce, finalize).asString();
                System.out.write(result.getBytes(UTF_8));
                System.out.flush();
            }
        }

        private static Value function(Context js, String source) {
            if (source.isEmpty()) return null;
            // Accept just the function expression. No interpolated declarations, calls or data.
            Value fn = js.eval("js", "(" + source + "\n)");
            var location = fn.getSourceLocation();
            // GraalJS includes the closing newline for expression-bodied arrow functions.
            if (!fn.canExecute() || location == null || location.getCharIndex() != 1
                    || !source.equals(location.getCharacters().toString().stripTrailing())) {
                throw new IllegalArgumentException("Expected a single JavaScript function");
            }
            return fn;
        }
    }
}
