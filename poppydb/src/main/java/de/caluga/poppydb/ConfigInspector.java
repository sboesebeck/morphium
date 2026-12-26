package de.caluga.poppydb;

import de.caluga.morphium.driver.wire.SslHelper;
import de.caluga.poppydb.config.ConfigException;
import de.caluga.poppydb.config.UsersFileLoader;
import de.caluga.poppydb.config.UsersFileSpec;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Read-only inspection of a parsed {@link ServerOptions}: semantic validation (--check-config and
 * every startup), deep filesystem checks (--check-config only) and rendering of the effective
 * configuration (--print-config). Static methods, no state, never calls System.exit.
 */
class ConfigInspector {

    record Result(List<String> errors, List<String> warnings) {}

    // OFF/ALL are accepted for backward compatibility with the pre-refactor CLI, which passed
    // --log-level straight to logback's Level.toLevel and therefore silently accepted them too -
    // they stay undocumented (help text and the error message above only advertise the five
    // "real" levels).
    private static final Set<String> LOG_LEVELS = Set.of("ERROR", "WARN", "INFO", "DEBUG", "TRACE", "OFF", "ALL");
    private static final Set<String> COMPRESSORS = Set.of("none", "snappy", "zstd", "zlib");

    /** Collects ALL semantic problems instead of failing at the first one. Never throws. */
    static Result validate(ServerOptions opts) {
        List<String> errors = new ArrayList<>();
        List<String> warnings = new ArrayList<>();

        if (opts.port < 1 || opts.port > 65535) {
            errors.add("port must be between 1 and 65535, got: " + opts.port);
        }
        boolean warnOk = opts.memoryWarnPct >= 1 && opts.memoryWarnPct <= 100;
        boolean rejectOk = opts.memoryRejectPct >= 1 && opts.memoryRejectPct <= 100;
        if (!warnOk) {
            errors.add("memory-warn must be between 1 and 100, got: " + opts.memoryWarnPct);
        }
        if (!rejectOk) {
            errors.add("memory-reject must be between 1 and 100, got: " + opts.memoryRejectPct);
        }
        if (warnOk && rejectOk && opts.memoryWarnPct > opts.memoryRejectPct) {
            errors.add("memory-warn (" + opts.memoryWarnPct + ") must not exceed memory-reject ("
                    + opts.memoryRejectPct + ")");
        }
        if (opts.maxBsonSizeBytes < 0) {
            errors.add("max-bson-size must be >= 0 (0 = off), got: " + opts.maxBsonSizeBytes);
        }
        if (opts.javascriptTimeoutMs < 0) {
            errors.add("javascript-timeout-ms must be >= 0 (0 = no limit), got: " + opts.javascriptTimeoutMs);
        }
        if (opts.javascriptMaxEmitBytes < 0) {
            errors.add("javascript-max-emit-bytes must be >= 0 (0 = unlimited), got: " + opts.javascriptMaxEmitBytes);
        }
        try {
            opts.replayBufferBytes();
        } catch (IllegalArgumentException e) {
            errors.add(e.getMessage());
        }
        if (opts.replayBufferEvents < 1) {
            errors.add("replay-buffer-events must be >= 1, got: " + opts.replayBufferEvents);
        }
        try {
            opts.eventQueueBudgetBytes();
        } catch (IllegalArgumentException e) {
            errors.add(e.getMessage());
        }
        try {
            opts.cursorQueueBudgetBytes();
        } catch (IllegalArgumentException e) {
            errors.add(e.getMessage());
        }
        try {
            opts.globalCursorBudgetBytes();
        } catch (IllegalArgumentException e) {
            errors.add(e.getMessage());
        }
        try {
            opts.replicationFlowControlSettings();
        } catch (IllegalArgumentException e) {
            errors.add(e.getMessage());
        }
        if (opts.maxConnections < 1) {
            errors.add("max-connections must be >= 1, got: " + opts.maxConnections);
        }
        if (opts.cursorQueueEvents < 1) {
            errors.add("cursor-queue-events must be >= 1, got: " + opts.cursorQueueEvents);
        }
        if (opts.socketTimeoutSec < 0) {
            errors.add("socket-timeout must be >= 0, got: " + opts.socketTimeoutSec);
        }
        if (opts.dumpIntervalSec < 0) {
            errors.add("dump-interval must be >= 0, got: " + opts.dumpIntervalSec);
        }
        if (!LOG_LEVELS.contains(opts.logLevel.toUpperCase(Locale.ROOT))) {
            errors.add("Unknown log level '" + opts.logLevel + "' - use ERROR, WARN, INFO, DEBUG or TRACE");
        }
        if (!COMPRESSORS.contains(opts.compressor.toLowerCase(Locale.ROOT))) {
            errors.add("Unknown compressor '" + opts.compressor + "' - use none, snappy, zstd or zlib");
        }
        if ((opts.rootUser == null) != (opts.rootPassword == null)) {
            errors.add("root-user and root-password must be given together");
        }
        if (!opts.rsPriorities.isBlank() && opts.rsSeed.isBlank()) {
            errors.add("rs-priorities requires rs-seed");
        } else {
            try {
                opts.seedHosts();
                opts.seedPriorities();
            } catch (IllegalArgumentException e) {
                errors.add(e.getMessage());
            }
        }

        if (opts.ssl && opts.sslKeystore == null) {
            warnings.add("ssl is enabled but no ssl-keystore is configured - TLS clients will not be able to connect");
        }
        if (opts.sslKeystore == null && opts.sslKeystorePassword != null) {
            warnings.add("ssl-keystore-password is set but ssl-keystore is not - it has no effect");
        }
        if (opts.auth && opts.rootUser == null) {
            warnings.add("auth is enabled but no root-user is configured - only users from a restored dump can authenticate");
        }
        if (!opts.authorization) {
            warnings.add("authorization is false - role enforcement is disabled (deprecated, removed in 7.1); "
                    + "see docs/howtos/migration-v6-to-v7.md");
        }
        if (opts.dumpIntervalSec > 0 && opts.dumpDir == null) {
            warnings.add("dump-interval is set but dump-dir is not - periodic dumps are disabled");
        }
        return new Result(errors, warnings);
    }

    /**
     * Deep checks that touch the filesystem/crypto - only run by --check-config, never at normal
     * startup (startup keeps its existing fail-on-use behavior). Finds the problems that
     * otherwise only appear once the server starts: unloadable keystore (wrong password),
     * missing keystore file, unusable dump directory.
     */
    static Result deepCheck(ServerOptions opts) {
        List<String> errors = new ArrayList<>();
        List<String> warnings = new ArrayList<>();

        if (opts.sslKeystore != null) {
            try {
                Path ks = Paths.get(opts.sslKeystore);
                if (!Files.isRegularFile(ks)) {
                    errors.add("SSL keystore not found: " + ks);
                } else {
                    try {
                        SslHelper.createServerSslContext(opts.sslKeystore, opts.sslKeystorePassword);
                    } catch (Exception e) {
                        errors.add("Cannot load SSL keystore " + ks + ": " + e.getMessage());
                    }
                }
            } catch (InvalidPathException e) {
                errors.add("Invalid ssl-keystore path '" + opts.sslKeystore + "': " + e.getMessage());
            }
        }

        if (opts.electionStatePath != null) {
            // The file itself need not exist yet - the election manager creates it - so the
            // check is on the PARENT: an unwritable or non-directory parent means every
            // persist attempt fails at runtime, which silently costs the Raft durability
            // guarantee this option exists to provide (#316).
            try {
                Path file = Paths.get(opts.electionStatePath);

                if (Files.isDirectory(file)) {
                    errors.add("election-state-path " + file + " is a directory, expected a file");
                } else {
                    Path parent = file.toAbsolutePath().getParent();

                    if (parent == null || !Files.exists(parent)) {
                        errors.add("election-state-path parent directory " + parent + " does not exist");
                    } else if (!Files.isDirectory(parent)) {
                        errors.add("election-state-path parent " + parent + " is not a directory");
                    } else if (!Files.isWritable(parent)) {
                        errors.add("election-state-path parent directory " + parent + " is not writable");
                    } else if (Files.exists(file) && !Files.isWritable(file)) {
                        errors.add("election-state-path " + file + " exists but is not writable");
                    }
                }
            } catch (InvalidPathException e) {
                errors.add("Invalid election-state-path '" + opts.electionStatePath + "': " + e.getMessage());
            }
        }

        if (opts.dumpDir != null) {
            try {
                Path dir = Paths.get(opts.dumpDir);
                if (Files.exists(dir) && !Files.isDirectory(dir)) {
                    errors.add("dump-dir " + dir + " exists but is not a directory");
                } else if (Files.isDirectory(dir) && !Files.isWritable(dir)) {
                    errors.add("dump-dir " + dir + " is not writable");
                } else if (!Files.exists(dir)) {
                    warnings.add("dump-dir " + dir + " does not exist yet");
                }
            } catch (InvalidPathException e) {
                errors.add("Invalid dump-dir path '" + opts.dumpDir + "': " + e.getMessage());
            }
        }

        if (opts.usersFile != null) {
            // UsersFileLoader.load() does the same existence/readability/permission/parse/
            // validation checks startup relies on, and never logs or throws anything containing
            // a pwd value (see its class javadoc) - safe to surface its ConfigException message
            // verbatim as a --check-config error.
            try {
                UsersFileSpec spec = UsersFileLoader.load(opts.usersFile);
                warnings.addAll(spec.warnings());
            } catch (ConfigException e) {
                errors.add(e.getMessage());
            } catch (java.nio.file.InvalidPathException e) {
                // same guard as the ssl-keystore/dump-dir blocks: a malformed path string
                // (e.g. embedded NUL) must become a collected error, never an escaping throw
                errors.add("Invalid users-file path '" + opts.usersFile + "': " + e.getMessage());
            }
        }
        return new Result(errors, warnings);
    }

    /** Renders the effective configuration as a reloadable properties file with source comments. */
    static String render(ServerOptions opts, Path configFile) {
        StringBuilder sb = new StringBuilder();
        sb.append("# PoppyDB effective configuration (--print-config)\n");
        sb.append("# Config file: ").append(configFile != null ? configFile : "none").append('\n');
        sb.append("# Precedence: command line > config file > built-in defaults\n");
        sb.append("# This output is itself a loadable PoppyDB configuration file.\n\n");

        appendKey(sb, opts, "port", String.valueOf(opts.port));
        appendKey(sb, opts, "bind", opts.bind);
        appendKey(sb, opts, "log-level", opts.logLevel.toUpperCase(Locale.ROOT));
        appendKey(sb, opts, "memory-warn", String.valueOf(opts.memoryWarnPct));
        appendKey(sb, opts, "memory-reject", String.valueOf(opts.memoryRejectPct));
        appendKey(sb, opts, "max-bson-size", String.valueOf(opts.maxBsonSizeBytes));
        appendKey(sb, opts, "server-side-javascript", String.valueOf(opts.serverSideJavascript));
        appendKey(sb, opts, "javascript-timeout-ms", String.valueOf(opts.javascriptTimeoutMs));
        appendKey(sb, opts, "javascript-max-emit-bytes", String.valueOf(opts.javascriptMaxEmitBytes));
        appendKey(sb, opts, "replay-buffer", opts.replayBuffer);
        appendKey(sb, opts, "replay-buffer-events", String.valueOf(opts.replayBufferEvents));

        // Resolved value as a comment only - the rendered output must stay a loadable config
        // file, so the key keeps its raw input form (a percentage resolves against max heap).
        try {
            sb.append("# replay-buffer resolved: ").append(opts.replayBufferBytes()).append(" bytes\n");
        } catch (IllegalArgumentException e) {
            // invalid value - validate() reports it, nothing to resolve here
        }

        appendKey(sb, opts, "event-queue-budget", opts.eventQueueBudget);

        try {
            sb.append("# event-queue-budget resolved: ").append(opts.eventQueueBudgetBytes()).append(" bytes\n");
        } catch (IllegalArgumentException e) {
            // invalid value - validate() reports it, nothing to resolve here
        }

        appendKey(sb, opts, "cursor-queue-budget", opts.cursorQueueBudget);

        try {
            sb.append("# cursor-queue-budget resolved: ").append(opts.cursorQueueBudgetBytes()).append(" bytes\n");
        } catch (IllegalArgumentException e) {
            // invalid value - validate() reports it, nothing to resolve here
        }

        appendKey(sb, opts, "cursor-queue-events", String.valueOf(opts.cursorQueueEvents));

        appendKey(sb, opts, "global-cursor-budget", opts.globalCursorBudget);

        try {
            sb.append("# global-cursor-budget resolved: ").append(opts.globalCursorBudgetBytes()).append(" bytes\n");
        } catch (IllegalArgumentException e) {
            // invalid value - validate() reports it, nothing to resolve here
        }

        appendKey(sb, opts, "replication-flow-control", String.valueOf(opts.replicationFlowControl));
        appendKey(sb, opts, "replication-flow-control-high-water", String.valueOf(opts.replicationFlowControlHighWater));
        appendKey(sb, opts, "replication-flow-control-low-water", String.valueOf(opts.replicationFlowControlLowWater));
        appendKey(sb, opts, "replication-flow-control-max-wait", opts.replicationFlowControlMaxWait);

        try {
            var fc = opts.replicationFlowControlSettings();
            sb.append("# replication-flow-control resolved: ").append(fc.enabled() ? "on" : "off")
                .append(", brake at ").append(fc.highWaterPercent()).append("% of cursor-queue-budget, release below ")
                .append(fc.lowWaterPercent()).append("%, max-wait ").append(fc.maxWaitMs()).append(" ms\n");

            if (fc.enabled() && opts.cursorQueueBudgetBytes() == 0) {
                sb.append("# note: cursor-queue-budget is 0, so replication flow control has no reference size and is inactive\n");
            }
        } catch (IllegalArgumentException e) {
            // invalid value - validate() reports it, nothing to resolve here
        }

        appendKey(sb, opts, "compressor", opts.compressor.toLowerCase(Locale.ROOT));
        appendKey(sb, opts, "rs-name", opts.rsName);
        appendKey(sb, opts, "rs-seed", opts.rsSeed);
        appendKey(sb, opts, "rs-priorities", opts.rsPriorities);
        appendKey(sb, opts, "ssl", String.valueOf(opts.ssl));
        appendKey(sb, opts, "ssl-keystore", opts.sslKeystore);
        appendSecret(sb, opts, "ssl-keystore-password", opts.sslKeystorePassword);
        appendKey(sb, opts, "auth", String.valueOf(opts.auth));
        appendKey(sb, opts, "authorization", String.valueOf(opts.authorization));
        appendKey(sb, opts, "root-user", opts.rootUser);
        appendSecret(sb, opts, "root-password", opts.rootPassword);
        appendKey(sb, opts, "users-file", opts.usersFile);
        appendKey(sb, opts, "dump-dir", opts.dumpDir);
        appendKey(sb, opts, "election-state-path", opts.electionStatePath);
        appendKey(sb, opts, "dump-interval", String.valueOf(opts.dumpIntervalSec));
        appendKey(sb, opts, "max-connections", String.valueOf(opts.maxConnections));
        appendKey(sb, opts, "socket-timeout", String.valueOf(opts.socketTimeoutSec));
        return sb.toString();
    }

    private static void appendKey(StringBuilder sb, ServerOptions opts, String key, String value) {
        if (value == null || value.isEmpty()) {
            sb.append("# ").append(key).append("  (unset)\n");
            sb.append("# ").append(key).append("=\n\n");
            return;
        }
        sb.append("# ").append(key).append("  (").append(sourceText(opts.sourceOf(key))).append(")\n");
        sb.append(key).append('=').append(escapeValue(value)).append("\n\n");
    }

    /** Escapes a value per java.util.Properties conventions so the rendered line always
     *  reloads to the identical string: backslash, CR/LF/TAB/FF, and a leading space. */
    private static String escapeValue(String v) {
        StringBuilder sb = new StringBuilder(v.length() + 8);
        for (int i = 0; i < v.length(); i++) {
            char c = v.charAt(i);
            switch (c) {
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                case '\f': sb.append("\\f"); break;
                default: sb.append(c);
            }
        }
        if (sb.length() > 0 && sb.charAt(0) == ' ') {
            sb.insert(0, '\\');
        }
        return sb.toString();
    }

    private static void appendSecret(StringBuilder sb, ServerOptions opts, String key, String value) {
        if (value == null || value.isEmpty()) {
            sb.append("# ").append(key).append("  (unset)\n");
            sb.append("# ").append(key).append("=\n\n");
            return;
        }
        sb.append("# ").append(key).append("  (set, ").append(sourceText(opts.sourceOf(key)))
          .append(") - value not shown\n");
        sb.append("# ").append(key).append("=***\n\n");
    }

    private static String sourceText(ServerOptions.Source s) {
        switch (s) {
            case CONFIG_FILE:
                return "from config file";
            case CLI:
                return "from command line";
            default:
                return "default";
        }
    }
}
