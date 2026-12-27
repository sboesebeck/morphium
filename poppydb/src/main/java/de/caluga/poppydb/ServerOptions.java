package de.caluga.poppydb;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Plain data carrier for the effective PoppyDB server configuration - the former local variables
 * of {@code PoppyDBCLI.configureServer()}, promoted to fields so the parse / validate / build /
 * print steps can share one object. Deliberately NOT an API class: package-private, public
 * fields, no getters/setters, no logic beyond the two rs-seed helpers that parser, validator and
 * server wiring all need.
 */
class ServerOptions {

    /** Where an effective value came from - used by --print-config's per-key annotations. */
    enum Source { DEFAULT, CONFIG_FILE, CLI }

    String bind = "localhost";
    int port = 17017;
    String logLevel = "INFO";
    int memoryWarnPct = 75;
    int memoryRejectPct = 90;
    int maxBsonSizeBytes = 16 * 1024 * 1024;
    boolean serverSideJavascript = false;
    long javascriptTimeoutMs = 60_000L;
    long javascriptMaxEmitBytes = 256L * 1024 * 1024;
    String compressor = "none";
    String rsName = "";
    String rsSeed = "";
    String rsPriorities = "";
    boolean ssl = false;
    String sslKeystore = null;
    String sslKeystorePassword = null;
    boolean auth = false;
    boolean authorization = true;
    String rootUser = null;
    String rootPassword = null;
    String usersFile = null;
    String dumpDir = null;
    long dumpIntervalSec = 0;
    int maxConnections = 500;

    /**
     * Where currentTerm/votedFor are persisted (#316). Independent of the dump directory on
     * purpose: Raft needs this durable even for a server that keeps no dumps, and deriving it
     * from dump-dir alone left such a set silently running without the guarantee.
     */
    String electionStatePath = null;
    int socketTimeoutSec = 300;
    // Replay-buffer byte budget, raw input form (spec: 2026-08-14-replay-buffer-byte-budget.md).
    // Suffix k/m/g = fixed bytes, suffix % = percent of max heap (resolved once at startup),
    // plain number = bytes, 0 = byte cap off. Kept as the raw string so --print-config can show
    // both the input form and the resolved value.
    String replayBuffer = "256m";
    // Count bound of the replication replay buffer (change-stream history) backing secondary
    // resume-after-disconnect. Independent of the byte budget: this is a hard ring-buffer cap
    // that ALWAYS applies, so on a busy bus raising --replay-buffer alone does not fully widen
    // the resume window. Raise together with the byte budget when secondaries must survive
    // longer / higher message rates (default 100_000, must be >= 1).
    int replayBufferEvents = 100_000;
    // Byte budget for a secondary's replication event queue, raw input form - same size syntax
    // as replay-buffer (k/m/g, % of max heap, plain number = bytes, 0 = byte cap off). Unlike
    // the replay buffer this budget never discards events; it blocks the watch reader
    // (backpressure) - see ReplicationManager.setEventQueueByteBudget.
    String eventQueueBudget = "256m";
    // Per-cursor byte budget for a watch cursor's buffered, undelivered events (#321) - same
    // size syntax as replay-buffer. This bounds what ONE slow consumer can pin on the primary
    // (each queued event shares its payload with the replay-buffer entry, so replay eviction
    // frees nothing while a stalled cursor still references it). Overflow kills the cursor,
    // same policy as the count cap; 0 = byte cap off.
    String cursorQueueBudget = "64m";
    // Count cap of one watch cursor's event queue: more undelivered events than this kill the
    // cursor, and a resume whose replay would not fit is answered ChangeStreamHistoryLost up front
    // instead (see MongoCommandHandler.replayBacklogGate). At ~1,000 events/s on a busy bus the
    // default is ~10 s of consumer lag; raise it together with cursor-queue-budget if consumers
    // legitimately pause longer (GC, batch processing) and the heap has the room.
    int cursorQueueEvents = 10_000;
    // Global byte budget across ALL live watch cursors' buffered events (addendum to #321). The
    // per-cursor budget bounds one slow consumer; the fleet total is otherwise unbounded. Same
    // size syntax; overflow kills the newest offending cursor. 0 = global cap off (default).
    String globalCursorBudget = "0";
    // Replication flow control on a primary: brake writers while the slowest secondary's
    // replication-watch queue is above high-water percent of cursor-queue-budget, release below
    // low-water, never hold a single write longer than max-wait. Client change streams never
    // trigger it. On by default like mongod's flow control.
    boolean replicationFlowControl = true;
    int replicationFlowControlHighWater = 50;
    int replicationFlowControlLowWater = 25;
    String replicationFlowControlMaxWait = "1s";

    /** canonical config key (see ConfigLoader) -> origin of the effective value. */
    final Map<String, Source> sources = new LinkedHashMap<>();

    Source sourceOf(String key) {
        return sources.getOrDefault(key, Source.DEFAULT);
    }

    /**
     * The effective startup options as a mongod-style {@code getCmdLineOpts} answer: {@code argv}
     * (the values one could pass to a fresh start) and {@code parsed} (kebab-case keys -> typed
     * values). Secrets (root-password, ssl-keystore-password) are never included, and the two bare
     * boolean flags (ssl, auth) appear in argv only when enabled. Backs the {@code getCmdLineOpts}
     * wire command (#511).
     */
    public Map<String, Object> cmdLineOpts() {
        Map<String, Object> parsed = new LinkedHashMap<>();
        List<String> argv = new ArrayList<>();
        append(parsed, argv, "port", "--port", port);
        append(parsed, argv, "bind", "--bind", bind);
        append(parsed, argv, "log-level", "--log-level", logLevel);
        append(parsed, argv, "memory-warn", "--memory-warn", memoryWarnPct);
        append(parsed, argv, "memory-reject", "--memory-reject", memoryRejectPct);
        append(parsed, argv, "max-bson-size", "--max-bson-size", maxBsonSizeBytes);
        append(parsed, argv, "server-side-javascript", "--server-side-javascript", serverSideJavascript);
        append(parsed, argv, "javascript-timeout-ms", "--javascript-timeout-ms", javascriptTimeoutMs);
        append(parsed, argv, "javascript-max-emit-bytes", "--javascript-max-emit-bytes", javascriptMaxEmitBytes);
        append(parsed, argv, "compressor", "--compressor", compressor);
        append(parsed, argv, "replay-buffer", "--replay-buffer", replayBuffer);
        append(parsed, argv, "replay-buffer-events", "--replay-buffer-events", replayBufferEvents);
        append(parsed, argv, "event-queue-budget", "--event-queue-budget", eventQueueBudget);
        append(parsed, argv, "cursor-queue-budget", "--cursor-queue-budget", cursorQueueBudget);
        append(parsed, argv, "cursor-queue-events", "--cursor-queue-events", cursorQueueEvents);
        append(parsed, argv, "global-cursor-budget", "--global-cursor-budget", globalCursorBudget);
        append(parsed, argv, "replication-flow-control", "--replication-flow-control", replicationFlowControl);
        append(parsed, argv, "replication-flow-control-high-water", "--replication-flow-control-high-water", replicationFlowControlHighWater);
        append(parsed, argv, "replication-flow-control-low-water", "--replication-flow-control-low-water", replicationFlowControlLowWater);
        append(parsed, argv, "replication-flow-control-max-wait", "--replication-flow-control-max-wait", replicationFlowControlMaxWait);
        append(parsed, argv, "rs-name", "--rs-name", rsName);
        append(parsed, argv, "rs-seed", "--rs-seed", rsSeed);
        append(parsed, argv, "rs-priorities", "--rs-priorities", rsPriorities);
        append(parsed, argv, "ssl", "--ssl", ssl);
        append(parsed, argv, "auth", "--auth", auth);
        append(parsed, argv, "authorization", "--authorization", authorization);
        append(parsed, argv, "ssl-keystore", "--sslKeystore", sslKeystore);
        append(parsed, argv, "users-file", "--users-file", usersFile);
        append(parsed, argv, "dump-dir", "--dump-dir", dumpDir);
        append(parsed, argv, "dump-interval", "--dump-interval", dumpIntervalSec);
        append(parsed, argv, "election-state-path", "--election-state-path", electionStatePath);
        append(parsed, argv, "max-connections", "--max-connections", maxConnections);
        append(parsed, argv, "socket-timeout", "--socket-timeout", socketTimeoutSec);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("argv", argv);
        out.put("parsed", parsed);
        out.put("ok", 1.0);
        return out;
    }

    private static void append(Map<String, Object> parsed, List<String> argv,
                               String kebab, String flag, Object value) {
        if (value == null || value instanceof String s && s.isEmpty() && !kebab.equals("bind")
                || "ssl".equals(kebab) && Boolean.FALSE.equals(value)
                || "auth".equals(kebab) && Boolean.FALSE.equals(value)) {
            return; // null / empty / disabled bare-flag keys omitted
        }
        parsed.put(kebab, value);
        if ("ssl".equals(kebab) || "auth".equals(kebab)) {
            argv.add(flag); // bare boolean flag when enabled
        } else {
            argv.add(flag + " " + value);
        }
    }

    /** rs-seed split into host:port entries, default port 27017 - same rules as the old parser. */
    List<String> seedHosts() {
        List<String> hosts = new ArrayList<>();
        if (rsSeed.isBlank()) {
            return hosts;
        }
        for (String s : rsSeed.split(",")) {
            s = s.trim();
            String hst = s;
            int rsport = 27017;
            if (hst.contains(":")) {
                try {
                    rsport = Integer.parseInt(hst.split(":")[1]);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid port in rs-seed entry '" + s + "'");
                }
                hst = hst.split(":")[0];
            }
            hosts.add(hst + ":" + rsport);
        }
        return hosts;
    }

    /**
     * Election priorities per seed host: all 50 unless rs-priorities is given, then one value per
     * host in seed order, each 0-100. Throws IllegalArgumentException with a user-readable message
     * on any mismatch - surfaced by ConfigInspector.validate() and by buildServer().
     */
    Map<String, Integer> seedPriorities() {
        List<String> hosts = seedHosts();
        Map<String, Integer> prios = new java.util.concurrent.ConcurrentHashMap<>();
        if (hosts.isEmpty()) {
            return prios;
        }
        if (rsPriorities.isBlank()) {
            for (String h : hosts) {
                prios.put(h, 50);
            }
            return prios;
        }
        String[] vals = rsPriorities.split(",");
        if (vals.length != hosts.size()) {
            throw new IllegalArgumentException("Number of priorities (" + vals.length
                    + ") must match number of hosts (" + hosts.size() + ")");
        }
        for (int i = 0; i < hosts.size(); i++) {
            int prio;
            try {
                prio = Integer.parseInt(vals[i].trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Priority '" + vals[i].trim() + "' is not a number");
            }
            if (prio < 0 || prio > 100) {
                throw new IllegalArgumentException("Priority must be between 0 and 100, got: " + prio);
            }
            prios.put(hosts.get(i), prio);
        }
        return prios;
    }

    /**
     * replay-buffer resolved to bytes against the current JVM's max heap. Throws
     * IllegalArgumentException with a user-readable message on invalid input - surfaced by
     * ConfigInspector.validate() and by buildServer(), same contract as {@link #seedPriorities()}.
     */
    long replayBufferBytes() {
        return parseByteSize("replay-buffer", replayBuffer, Runtime.getRuntime().maxMemory());
    }

    /**
     * event-queue-budget resolved to bytes against the current JVM's max heap. Same contract as
     * {@link #replayBufferBytes()}.
     */
    long eventQueueBudgetBytes() {
        return parseByteSize("event-queue-budget", eventQueueBudget, Runtime.getRuntime().maxMemory());
    }

    /**
     * cursor-queue-budget resolved to bytes against the current JVM's max heap. Same contract as
     * {@link #replayBufferBytes()}.
     */
    long cursorQueueBudgetBytes() {
        return parseByteSize("cursor-queue-budget", cursorQueueBudget, Runtime.getRuntime().maxMemory());
    }

    /**
     * global-cursor-budget resolved to bytes against the current JVM's max heap. Same contract as
     * {@link #replayBufferBytes()}; {@code 0} disables the global bound.
     */
    long globalCursorBudgetBytes() {
        return parseByteSize("global-cursor-budget", globalCursorBudget, Runtime.getRuntime().maxMemory());
    }

    /**
     * The replication flow-control settings as the server consumes them. Throws
     * IllegalArgumentException with the offending key in the message when the water marks are
     * not ordered percentages or max-wait does not parse, so ConfigInspector and the CLI report
     * it the same way as a bad byte size.
     */
    de.caluga.poppydb.netty.ReplicationFlowControlSettings replicationFlowControlSettings() {
        long maxWaitMs = parseDurationMs("replication-flow-control-max-wait", replicationFlowControlMaxWait);
        try {
            return new de.caluga.poppydb.netty.ReplicationFlowControlSettings(replicationFlowControl,
                replicationFlowControlHighWater, replicationFlowControlLowWater, maxWaitMs);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("replication-flow-control-high-water/-low-water: " + e.getMessage(), e);
        }
    }

    /**
     * Parses a duration: a plain number is milliseconds, {@code 10s} seconds, {@code 2m} minutes,
     * {@code 500ms} milliseconds. {@code key} names the config key in error messages.
     */
    static long parseDurationMs(String key, String input) {
        String v = input == null ? "" : input.trim().toLowerCase(java.util.Locale.ROOT);

        if (v.isEmpty()) {
            throw new IllegalArgumentException(key + " must not be empty - use e.g. 10s, 500ms or 2m");
        }

        long factor = 1;
        String num = v;

        if (v.endsWith("ms")) {
            num = v.substring(0, v.length() - 2);
        } else if (v.endsWith("s")) {
            factor = 1000;
            num = v.substring(0, v.length() - 1);
        } else if (v.endsWith("m")) {
            factor = 60_000;
            num = v.substring(0, v.length() - 1);
        }

        try {
            long value = Long.parseLong(num.trim()) * factor;

            if (value <= 0) {
                throw new IllegalArgumentException(key + " must be a positive duration, got: " + input);
            }

            return value;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " is not a duration (use e.g. 10s, 500ms or 2m), got: " + input);
        }
    }

    /** Kept as a named entry point for the replay-buffer key (and its existing tests). */
    static long parseReplayBufferBytes(String input, long maxHeap) {
        return parseByteSize("replay-buffer", input, maxHeap);
    }

    /**
     * Parses a byte-size value: {@code 512m}/{@code 1g}/{@code 64k} = fixed bytes, {@code 5%}
     * = percent of {@code maxHeap} (resolved here, the max heap is fixed for the JVM's lifetime),
     * a plain number = bytes, {@code 0} = byte cap off. {@code maxHeap} is a parameter so tests
     * can resolve percentages deterministically; {@code key} names the config key in error
     * messages.
     */
    static long parseByteSize(String key, String input, long maxHeap) {
        String v = input == null ? "" : input.trim().toLowerCase(java.util.Locale.ROOT);

        if (v.isEmpty()) {
            throw new IllegalArgumentException(key + " must not be empty - use e.g. 256m, 5% or 0 (off)");
        }

        try {
            if (v.endsWith("%")) {
                double pct = Double.parseDouble(v.substring(0, v.length() - 1).trim());

                if (pct < 0 || pct > 100) {
                    throw new IllegalArgumentException(key + " percentage must be between 0 and 100, got: " + input);
                }

                return (long) (maxHeap * pct / 100.0);
            }

            long factor = 1;
            String num = v;

            if (v.endsWith("k")) {
                factor = 1024;
                num = v.substring(0, v.length() - 1);
            } else if (v.endsWith("m")) {
                factor = 1024 * 1024;
                num = v.substring(0, v.length() - 1);
            } else if (v.endsWith("g")) {
                factor = 1024L * 1024 * 1024;
                num = v.substring(0, v.length() - 1);
            }

            long bytes = Long.parseLong(num.trim()) * factor;

            if (bytes < 0) {
                throw new IllegalArgumentException(key + " must be >= 0 (0 = off), got: " + input);
            }

            return bytes;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " '" + input
                + "' is not a valid size - use a byte count with optional k/m/g suffix (e.g. 256m) or a percentage of the max heap (e.g. 5%)");
        }
    }
}
