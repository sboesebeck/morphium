package de.caluga.poppydb.auth;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Pure decision logic for PoppyDB authorization (#506). No I/O, no Netty. */
public final class CommandAuthorizer {

    public enum Verdict { ALLOWED, DENIED, UNKNOWN_COMMAND }

    private static final int MAX_NESTING = 32;

    private static final Set<String> TABLE = Set.of(
            // pre-auth / any logged-in user
            "hello", "ismaster", "ping", "buildinfo", "saslstart", "saslcontinue", "logout",
            "whatsmyuri", "connectionstatus", "getfreemonitoringstatus",
            "endsessions", "startsession", "refreshsessions", "aborttransaction", "committransaction",
            "listcommands", "listdatabases", "currentop", "getmore", "killcursors", "poppycursoralive",
            // read
            "find", "count", "distinct", "aggregate", "listcollections", "listindexes",
            "collstats", "dbstats", "dbhash",
            // write
            "insert", "update", "delete", "findandmodify", "bulkwrite", "create", "drop",
            "createindexes", "dropindexes", "renamecollection", "mapreduce",
            // messaging
            "registermessagingcollection", "unregistermessagingsubscriber",
            // database admin
            "dropdatabase", "validate",
            // users
            "createuser", "updateuser", "dropuser", "usersinfo",
            // monitoring
            "serverstatus", "getlog", "hostinfo", "getparameter", "replsetgetstatus",
            "replsetgetconfig", "getmessagingstats", "dumpstatus", "getcmdlineopts",
            // administration
            "shutdown", "dumpnow", "setparameter", "killop", "replsetstepdown",
            "replsetfreeze", "poppyacceptpartialrestore",
            // between members (cluster identity only)
            "requestvote", "appendentries", "replsetprogress", "poppyrestorestatus",
            // explain
            "explain",
            // known to the server but deliberately refused
            "createrole", "authenticate");

    /**
     * Fields the server reads as namespaces (or that scope a change stream / replication watch).
     * A case variant next to the exact field would be read by neither, but is a malformed
     * document and must not slip through.
     */
    private static final Set<String> PROTECTED_FIELDS = Set.of(
            "$db", "to", "nsInfo", "ops", "pipeline", "out", "explain",
            "collection", "collections", "coll", "ns", "db", "lockCollection",
            "poppyReplicationWatch");

    private static final Set<String> FORBIDDEN_AFTER_CHANGE_STREAM = Set.of(
            "$out", "$merge", "$lookup", "$graphLookup", "$unionWith", "$facet");

    /** Package-private for the command-table completeness test. */
    static boolean hasTableEntry(String command) {
        return command != null && TABLE.contains(command.toLowerCase(Locale.ROOT));
    }

    /**
     * @param command         first key of the document, in the client's spelling
     * @param document        the whole command, with "$db"
     * @param grants          roles of the user
     * @param clusterIdentity true for the configured root user: everything is allowed, member commands included
     * @param user            name and db of the caller, for the "own entry" rules
     * @param knownCommands   what listCommands advertises, lower-cased
     */
    public Verdict decide(String command, Map<String, Object> document, List<Grant> grants,
                          boolean clusterIdentity, AuthenticatedUser user, Set<String> knownCommands) {
        return decide(command, document, grants, clusterIdentity, user, knownCommands, 0);
    }

    private Verdict decide(String command, Map<String, Object> document, List<Grant> grants,
                           boolean clusterIdentity, AuthenticatedUser user, Set<String> knownCommands,
                           int depth) {
        if (depth > MAX_NESTING) {
            return Verdict.DENIED;
        }
        if (command == null) {
            return Verdict.UNKNOWN_COMMAND;
        }
        String cmd = command.toLowerCase(Locale.ROOT);
        boolean inTable = TABLE.contains(cmd);
        boolean advertised = knownCommands != null && knownCommands.contains(cmd);
        if (!inTable && !advertised) {
            return Verdict.UNKNOWN_COMMAND;
        }
        if (!inTable) {
            // known to the server (advertised by listCommands) but missing from the table
            return Verdict.DENIED;
        }
        if (clusterIdentity) {
            return Verdict.ALLOWED;
        }
        if (document == null) {
            return Verdict.DENIED;
        }
        try {
            return evaluate(command, cmd, document, grants, user, knownCommands, depth);
        } catch (RuntimeException e) {
            return Verdict.DENIED;
        }
    }

    private Verdict evaluate(String rawCommand, String cmd, Map<String, Object> doc, List<Grant> grants,
                             AuthenticatedUser user, Set<String> knownCommands, int depth) {
        // The dispatcher reads the exact key; a second key differing only in case is ambiguous.
        if (!doc.containsKey(rawCommand) || hasCaseVariant(doc, rawCommand)) {
            return Verdict.DENIED;
        }
        for (String field : PROTECTED_FIELDS) {
            if (hasCaseVariant(doc, field)) {
                return Verdict.DENIED;
            }
        }
        Object rawDb = doc.get("$db");
        if (!(rawDb instanceof String db) || db.isEmpty()) {
            return Verdict.DENIED;
        }

        switch (cmd) {
            // ── any logged-in user ───────────────────────────────────────────────
            case "hello":
            case "ismaster":
            case "ping":
            case "buildinfo":
            case "saslstart":
            case "saslcontinue":
            case "logout":
            case "whatsmyuri":
            case "connectionstatus":
            case "getfreemonitoringstatus":
            case "endsessions":
            case "startsession":
            case "refreshsessions":
            case "aborttransaction":
            case "committransaction":
            case "listcommands":
            case "listdatabases":
            case "currentop":
            case "getmore":
            case "killcursors":
            case "poppycursoralive":
                return Verdict.ALLOWED;

            // ── read ─────────────────────────────────────────────────────────────
            case "find":
            case "count":
            case "distinct":
            case "listindexes":
            case "collstats": {
                String coll = collectionArgument(doc, rawCommand);
                return coll != null && hasRead(grants, db, coll) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "listcollections":
            case "dbstats":
            case "dbhash":
                return hasDbRead(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            case "aggregate":
                return decideAggregate(doc, rawCommand, db, grants);

            // ── write ────────────────────────────────────────────────────────────
            case "insert":
            case "update":
            case "delete":
            case "findandmodify":
            case "create":
            case "drop":
            case "createindexes":
            case "dropindexes": {
                String coll = collectionArgument(doc, rawCommand);
                return coll != null && hasWrite(grants, db, coll) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "bulkwrite":
                return decideBulkWrite(doc, db, grants);
            case "renamecollection":
                return decideRenameCollection(doc, rawCommand, db, grants);
            case "mapreduce":
                return decideMapReduce(doc, rawCommand, db, grants);

            // ── messaging ────────────────────────────────────────────────────────
            case "registermessagingcollection":
            case "unregistermessagingsubscriber": {
                String coll = collectionArgument(doc, rawCommand);
                if (coll == null || !hasWrite(grants, db, coll)) {
                    return Verdict.DENIED;
                }
                if ("registermessagingcollection".equals(cmd)) {
                    Object lock = doc.get("lockCollection");
                    if (lock != null && (!(lock instanceof String lockColl)
                            || isSystemCollection(lockColl))) {
                        return Verdict.DENIED;
                    }
                }
                return Verdict.ALLOWED;
            }

            // ── database admin ───────────────────────────────────────────────────
            case "dropdatabase":
                // dropping admin would wipe admin.system.users through the back door
                if ("admin".equals(db)) {
                    return Verdict.DENIED;
                }
                return hasDbAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            case "validate": {
                String coll = collectionArgument(doc, rawCommand);
                return coll != null && hasDbAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            }

            // ── user management ──────────────────────────────────────────────────
            case "createuser":
            case "updateuser":
                return decideUserWrite(doc, rawCommand, db, grants);
            case "dropuser": {
                Object raw = doc.get(rawCommand);
                if (!(raw instanceof String name) || name.isBlank()) {
                    return Verdict.DENIED;
                }
                return hasUserAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "usersinfo":
                return decideUsersInfo(doc, rawCommand, db, grants, user);

            // ── monitoring ───────────────────────────────────────────────────────
            case "serverstatus":
            case "getlog":
            case "hostinfo":
            case "getparameter":
            case "replsetgetstatus":
            case "replsetgetconfig":
            case "getmessagingstats":
            case "dumpstatus":
            case "getcmdlineopts":
                return hasClusterMonitor(grants) ? Verdict.ALLOWED : Verdict.DENIED;

            // ── administration ───────────────────────────────────────────────────
            case "shutdown":
            case "dumpnow":
            case "setparameter":
            case "killop":
            case "replsetstepdown":
            case "replsetfreeze":
            case "poppyacceptpartialrestore":
                return hasClusterAdmin(grants) ? Verdict.ALLOWED : Verdict.DENIED;

            // ── between cluster members: cluster identity only ───────────────────
            case "requestvote":
            case "appendentries":
            case "replsetprogress":
            case "poppyrestorestatus":
            case "createrole":
            case "authenticate":
                return Verdict.DENIED;

            // ── explain ──────────────────────────────────────────────────────────
            case "explain":
                return decideExplain(doc, rawCommand, db, grants, user, knownCommands, depth);

            default:
                return Verdict.DENIED;
        }
    }

    private Verdict decideExplain(Map<String, Object> doc, String rawCommand, String outerDb,
                                  List<Grant> grants, AuthenticatedUser user, Set<String> knownCommands,
                                  int depth) {
        Object innerRaw = doc.get(rawCommand);
        if (!(innerRaw instanceof Map<?, ?> innerMap) || innerMap.isEmpty()) {
            return Verdict.DENIED;
        }
        Map<String, Object> inner = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : innerMap.entrySet()) {
            if (!(e.getKey() instanceof String key)) {
                return Verdict.DENIED;
            }
            inner.put(key, e.getValue());
        }
        // the server explains on the outer $db and ignores an inner one, so a different one is a decoy
        if (inner.get("$db") != null && !outerDb.equals(inner.get("$db"))) {
            return Verdict.DENIED;
        }
        inner.put("$db", outerDb);
        String innerCmd = selectInnerCommand(inner, knownCommands);
        if (innerCmd == null) {
            return Verdict.DENIED;
        }
        return decide(innerCmd, inner, grants, false, user, knownCommands, depth + 1);
    }

    private static String selectInnerCommand(Map<String, Object> inner, Set<String> knownCommands) {
        for (String preferred : List.of("find", "count", "aggregate")) {
            if (inner.containsKey(preferred)) {
                return preferred;
            }
        }
        for (String key : inner.keySet()) {
            if (key.startsWith("$")) {
                continue;
            }
            String lower = key.toLowerCase(Locale.ROOT);
            if (TABLE.contains(lower) || (knownCommands != null && knownCommands.contains(lower))) {
                return key;
            }
        }
        for (String key : inner.keySet()) {
            if (!key.startsWith("$")) {
                return key;
            }
        }
        return null;
    }

    private static final class Namespace {
        final String db;
        final String coll;
        final boolean dbFromSpec;

        Namespace(String db, String coll, boolean dbFromSpec) {
            this.db = db;
            this.coll = coll;
            this.dbFromSpec = dbFromSpec;
        }
    }

    private static final class AggScan {
        boolean invalid;
        boolean changeStream;
        boolean allChangesForCluster;
        final List<Namespace> reads = new ArrayList<>();
        final List<Namespace> writes = new ArrayList<>();
    }

    private Verdict decideAggregate(Map<String, Object> doc, String rawCommand, String db, List<Grant> grants) {
        Object marker = doc.get("poppyReplicationWatch");
        if ((marker instanceof Boolean b && b) || (marker instanceof Number n && n.intValue() != 0)) {
            return Verdict.DENIED;
        }
        Object targetRaw = doc.get(rawCommand);
        String targetColl = null;
        if (targetRaw instanceof String s && !s.isEmpty()) {
            targetColl = s;
        } else if (targetRaw instanceof Number n && n.intValue() == 1 && n.doubleValue() == 1.0) {
            targetColl = null;
        } else {
            return Verdict.DENIED;
        }

        Object pipelineRaw = doc.get("pipeline");
        if (!(pipelineRaw instanceof List<?> pipeline)) {
            return Verdict.DENIED;
        }

        AggScan scan = new AggScan();
        collectPipeline(pipeline, db, scan, 0, true);
        if (scan.invalid) {
            return Verdict.DENIED;
        }

        if (scan.changeStream) {
            if ("admin".equals(db) || scan.allChangesForCluster) {
                if (!isRoot(grants)) {
                    return Verdict.DENIED;
                }
            } else if (targetColl == null) {
                if (!hasDbRead(grants, db)) {
                    return Verdict.DENIED;
                }
            } else if (!hasRead(grants, db, targetColl)) {
                return Verdict.DENIED;
            }
        } else if (targetColl == null) {
            if (firstStageHasKey(pipeline, "$currentOp") && "admin".equals(db)) {
                if (!hasClusterMonitor(grants)) {
                    return Verdict.DENIED;
                }
            } else if (!hasDbRead(grants, db)) {
                return Verdict.DENIED;
            }
        } else if (!hasRead(grants, db, targetColl)) {
            return Verdict.DENIED;
        }

        return checkNamespaces(grants, scan.reads, scan.writes);
    }

    private static boolean firstStageHasKey(List<?> pipeline, String key) {
        if (pipeline.isEmpty()) {
            return false;
        }
        Object first = pipeline.get(0);
        return first instanceof Map<?, ?> map && map.containsKey(key);
    }

    private void collectPipeline(Object pipelineObj, String currentDb, AggScan scan, int depth, boolean topLevel) {
        if (depth > MAX_NESTING || !(pipelineObj instanceof List<?> pipeline)) {
            scan.invalid = true;
            return;
        }
        for (int i = 0; i < pipeline.size(); i++) {
            if (scan.invalid) {
                return;
            }
            Object stageObj = pipeline.get(i);
            if (!(stageObj instanceof Map<?, ?> stage) || stage.size() != 1) {
                scan.invalid = true;
                return;
            }
            Map.Entry<?, ?> entry = stage.entrySet().iterator().next();
            if (!(entry.getKey() instanceof String stageName)) {
                scan.invalid = true;
                return;
            }
            Object value = entry.getValue();

            if ("$changeStream".equals(stageName)) {
                if (!topLevel || i != 0) {
                    scan.invalid = true;
                    return;
                }
                scan.changeStream = true;
                if (value instanceof Map<?, ?> csMap) {
                    if (!checkVariants(csMap, "allChangesForCluster")) {
                        scan.invalid = true;
                        return;
                    }
                    Object all = csMap.get("allChangesForCluster");
                    scan.allChangesForCluster = Boolean.TRUE.equals(all)
                            || (all instanceof Number n && n.intValue() != 0);
                }
                continue;
            }

            if (topLevel && scan.changeStream && i > 0
                    && FORBIDDEN_AFTER_CHANGE_STREAM.contains(stageName)) {
                scan.invalid = true;
                return;
            }

            switch (stageName) {
                case "$lookup": {
                    if (!(value instanceof Map<?, ?> lookup)) {
                        scan.invalid = true;
                        return;
                    }
                    if (!checkVariants(lookup, "from", "pipeline")) {
                        scan.invalid = true;
                        return;
                    }
                    if (lookup.containsKey("from")) {
                        Namespace ns = namespaceFromSpec(lookup.get("from"), currentDb, scan);
                        if (scan.invalid || ns == null) {
                            scan.invalid = true;
                            return;
                        }
                        scan.reads.add(ns);
                    }
                    if (lookup.containsKey("pipeline")) {
                        collectPipeline(lookup.get("pipeline"), currentDb, scan, depth + 1, false);
                    }
                    break;
                }
                case "$graphLookup": {
                    if (!(value instanceof Map<?, ?> graph)) {
                        scan.invalid = true;
                        return;
                    }
                    if (!checkVariants(graph, "from")) {
                        scan.invalid = true;
                        return;
                    }
                    Namespace ns = namespaceFromSpec(graph.get("from"), currentDb, scan);
                    if (scan.invalid || ns == null) {
                        scan.invalid = true;
                        return;
                    }
                    scan.reads.add(ns);
                    break;
                }
                case "$unionWith": {
                    if (value instanceof String coll) {
                        if (coll.isEmpty()) {
                            scan.invalid = true;
                            return;
                        }
                        scan.reads.add(new Namespace(currentDb, coll, false));
                    } else if (value instanceof Map<?, ?> union) {
                        if (!checkVariants(union, "coll", "pipeline", "db")) {
                            scan.invalid = true;
                            return;
                        }
                        String unionDb = currentDb;
                        boolean dbFromSpec = false;
                        if (union.containsKey("db")) {
                            Object dbRaw = union.get("db");
                            if (!(dbRaw instanceof String ds) || ds.isEmpty()) {
                                scan.invalid = true;
                                return;
                            }
                            unionDb = ds;
                            dbFromSpec = true;
                        }
                        Object collRaw = union.get("coll");
                        if (!(collRaw instanceof String coll) || coll.isEmpty()) {
                            scan.invalid = true;
                            return;
                        }
                        scan.reads.add(new Namespace(unionDb, coll, dbFromSpec));
                        if (union.containsKey("pipeline")) {
                            collectPipeline(union.get("pipeline"), currentDb, scan, depth + 1, false);
                        }
                    } else {
                        scan.invalid = true;
                        return;
                    }
                    break;
                }
                case "$facet": {
                    if (!(value instanceof Map<?, ?> facet)) {
                        scan.invalid = true;
                        return;
                    }
                    for (Object sub : facet.values()) {
                        collectPipeline(sub, currentDb, scan, depth + 1, false);
                    }
                    break;
                }
                case "$out": {
                    Namespace ns = namespaceFromSpec(value, currentDb, scan);
                    if (scan.invalid || ns == null) {
                        scan.invalid = true;
                        return;
                    }
                    scan.writes.add(ns);
                    break;
                }
                case "$merge": {
                    if (!(value instanceof Map<?, ?> merge)) {
                        scan.invalid = true;
                        return;
                    }
                    if (!checkVariants(merge, "into")) {
                        scan.invalid = true;
                        return;
                    }
                    Namespace ns = namespaceFromSpec(merge.get("into"), currentDb, scan);
                    if (scan.invalid || ns == null) {
                        scan.invalid = true;
                        return;
                    }
                    scan.writes.add(ns);
                    break;
                }
                default:
                    // unknown aggregation stage: left to the aggregator
                    break;
            }
        }
    }

    /** Parses a collection name or a {db, coll} document, rejecting case variants of its fields. */
    private static Namespace namespaceFromSpec(Object spec, String currentDb, AggScan scan) {
        if (spec instanceof String coll) {
            if (coll.isEmpty()) {
                return null;
            }
            return new Namespace(currentDb, coll, false);
        }
        if (spec instanceof Map<?, ?> map) {
            if (!checkVariants(map, "db", "coll")) {
                scan.invalid = true;
                return null;
            }
            Object collRaw = map.get("coll");
            if (!(collRaw instanceof String coll) || coll.isEmpty()) {
                return null;
            }
            if (!map.containsKey("db")) {
                return new Namespace(currentDb, coll, false);
            }
            Object dbRaw = map.get("db");
            if (!(dbRaw instanceof String db) || db.isEmpty()) {
                return null;
            }
            return new Namespace(db, coll, true);
        }
        return null;
    }

    private Verdict decideBulkWrite(Map<String, Object> doc, String db, List<Grant> grants) {
        if (!"admin".equals(db)) {
            return Verdict.DENIED;
        }
        Object nsInfoRaw = doc.get("nsInfo");
        Object opsRaw = doc.get("ops");
        if (!(nsInfoRaw instanceof List<?> nsInfo) || !(opsRaw instanceof List<?> ops)) {
            return Verdict.DENIED;
        }
        List<Namespace> namespaces = new ArrayList<>();
        for (Object entry : nsInfo) {
            if (!(entry instanceof Map<?, ?> map) || !checkVariants(map, "ns")) {
                return Verdict.DENIED;
            }
            Object nsRaw = map.get("ns");
            if (!(nsRaw instanceof String ns)) {
                return Verdict.DENIED;
            }
            String[] parts = splitNamespace(ns);
            if (parts == null) {
                return Verdict.DENIED;
            }
            namespaces.add(new Namespace(parts[0], parts[1], false));
        }
        for (Object opObj : ops) {
            if (!(opObj instanceof Map<?, ?> op) || !checkVariants(op, "insert", "update", "delete")) {
                return Verdict.DENIED;
            }
            String opType = op.containsKey("insert") ? "insert"
                    : op.containsKey("update") ? "update"
                    : op.containsKey("delete") ? "delete" : null;
            if (opType == null) {
                return Verdict.DENIED;
            }
            Object nsIdxObj = op.get(opType);
            if (!(nsIdxObj instanceof Number n)) {
                return Verdict.DENIED;
            }
            int nsIdx = n.intValue();
            if (nsIdx < 0 || nsIdx >= namespaces.size()) {
                return Verdict.DENIED;
            }
        }
        for (Namespace ns : namespaces) {
            if (!hasWrite(grants, ns.db, ns.coll)) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict decideRenameCollection(Map<String, Object> doc, String rawCommand, String db,
                                           List<Grant> grants) {
        if (!"admin".equals(db)) {
            return Verdict.DENIED;
        }
        String[] from = splitNamespace(doc.get(rawCommand));
        String[] to = splitNamespace(doc.get("to"));
        if (from == null || to == null) {
            return Verdict.DENIED;
        }
        if (!hasWrite(grants, from[0], from[1]) || !hasWrite(grants, to[0], to[1])) {
            return Verdict.DENIED;
        }
        return Verdict.ALLOWED;
    }

    private Verdict decideMapReduce(Map<String, Object> doc, String rawCommand, String db, List<Grant> grants) {
        Object source = doc.get(rawCommand);
        if (!(source instanceof String src) || src.isEmpty() || !hasRead(grants, db, src)) {
            return Verdict.DENIED;
        }
        Object out = doc.get("out");
        if (out == null) {
            return Verdict.DENIED;
        }
        if (out instanceof String coll) {
            if (coll.isEmpty()) {
                return Verdict.DENIED;
            }
            return hasWrite(grants, db, coll) ? Verdict.ALLOWED : Verdict.DENIED;
        }
        if (!(out instanceof Map<?, ?> outMap)) {
            return Verdict.DENIED;
        }
        if (!checkVariants(outMap, "replace", "merge", "reduce", "coll", "db", "inline")) {
            return Verdict.DENIED;
        }
        Object inline = outMap.get("inline");
        boolean inlineOn = (inline instanceof Boolean b && b)
                || (inline instanceof Number n && n.intValue() != 0);
        boolean hasTarget = outMap.containsKey("replace") || outMap.containsKey("merge")
                || outMap.containsKey("reduce") || outMap.containsKey("coll");
        if (inlineOn) {
            if (hasTarget || outMap.containsKey("db")) {
                return Verdict.DENIED;
            }
            return Verdict.ALLOWED;
        }
        if (!hasTarget) {
            return Verdict.DENIED;
        }
        String explicitDb = db;
        if (outMap.containsKey("db")) {
            Object dbRaw = outMap.get("db");
            if (!(dbRaw instanceof String ds) || ds.isEmpty()) {
                return Verdict.DENIED;
            }
            explicitDb = ds;
        }
        AggScan scan = new AggScan();
        List<Namespace> targets = new ArrayList<>();
        for (String key : List.of("replace", "merge", "reduce", "coll")) {
            if (!outMap.containsKey(key)) {
                continue;
            }
            Namespace target = namespaceFromSpec(outMap.get(key), explicitDb, scan);
            if (scan.invalid || target == null) {
                return Verdict.DENIED;
            }
            targets.add(target);
        }
        for (Namespace target : targets) {
            if (!hasWrite(grants, target.db, target.coll)) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict decideUserWrite(Map<String, Object> doc, String rawCommand, String db, List<Grant> grants) {
        Object raw = doc.get(rawCommand);
        if (!(raw instanceof String name) || name.isBlank()) {
            return Verdict.DENIED;
        }
        if (!hasUserAdmin(grants, db)) {
            return Verdict.DENIED;
        }
        Object rolesRaw = doc.get("roles");
        if (rolesRaw == null) {
            return Verdict.ALLOWED;
        }
        if (!(rolesRaw instanceof List<?> roles)) {
            return Verdict.DENIED;
        }
        for (Object entry : roles) {
            if (entry instanceof String s) {
                if (s.isBlank()) {
                    return Verdict.DENIED;
                }
            } else if (entry instanceof Map<?, ?> map) {
                if (!checkVariants(map, "role", "db")) {
                    return Verdict.DENIED;
                }
                if (!(map.get("role") instanceof String r) || r.isBlank()) {
                    return Verdict.DENIED;
                }
                if (map.containsKey("db")) {
                    if (!(map.get("db") instanceof String d) || d.isEmpty()) {
                        return Verdict.DENIED;
                    }
                }
            } else {
                return Verdict.DENIED;
            }
        }
        List<Grant> toGrant = Grant.fromStored(roles, db);
        return mayGrant(grants, toGrant) ? Verdict.ALLOWED : Verdict.DENIED;
    }

    private Verdict decideUsersInfo(Map<String, Object> doc, String rawCommand, String db,
                                    List<Grant> grants, AuthenticatedUser user) {
        if (Boolean.TRUE.equals(doc.get("showCredentials")) && !isRoot(grants)) {
            return Verdict.DENIED;
        }
        Object argument = doc.get(rawCommand);
        List<?> entries = argument instanceof List<?> list ? list
                : List.of(argument == null ? 1 : argument);
        boolean allInScope = false;
        List<String[]> targets = new ArrayList<>();
        for (Object entry : entries) {
            if (entry instanceof Map<?, ?> spec) {
                if (!checkVariants(spec, "user", "db")) {
                    return Verdict.DENIED;
                }
                Object u = spec.get("user");
                if (!(u instanceof String name) || name.isEmpty()) {
                    return Verdict.DENIED;
                }
                Object d = spec.get("db");
                String targetDb;
                if (d == null) {
                    targetDb = db;
                } else if (d instanceof String ds && !ds.isEmpty()) {
                    targetDb = ds;
                } else {
                    return Verdict.DENIED;
                }
                targets.add(new String[]{targetDb, name});
            } else if (entry instanceof String name) {
                if (name.isEmpty()) {
                    return Verdict.DENIED;
                }
                targets.add(new String[]{db, name});
            } else {
                allInScope = true;
            }
        }

        if (allInScope) {
            boolean forAllDBs = Boolean.TRUE.equals(doc.get("forAllDBs"));
            if (forAllDBs) {
                return hasUserAdminEverywhere(grants) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            return hasUserAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
        }
        if (targets.isEmpty()) {
            return Verdict.ALLOWED;
        }
        boolean allOwn = user != null;
        if (allOwn) {
            for (String[] target : targets) {
                if (!target[0].equals(user.db()) || !target[1].equals(user.name())) {
                    allOwn = false;
                    break;
                }
            }
        }
        if (allOwn) {
            return Verdict.ALLOWED;
        }
        for (String[] target : targets) {
            if (!hasUserAdmin(grants, target[0])) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict checkNamespaces(List<Grant> grants, List<Namespace> reads, List<Namespace> writes) {
        for (Namespace ns : reads) {
            if (!hasRead(grants, ns.db, ns.coll)) {
                return Verdict.DENIED;
            }
        }
        for (Namespace ns : writes) {
            if (!hasWrite(grants, ns.db, ns.coll)) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private static String collectionArgument(Map<String, Object> doc, String exactCommand) {
        Object raw = doc.get(exactCommand);
        if (raw instanceof String s && !s.isEmpty()) {
            return s;
        }
        return null;
    }

    private static boolean hasCaseVariant(Map<?, ?> map, String name) {
        if (map == null) {
            return false;
        }
        for (Object key : map.keySet()) {
            if (key instanceof String s && !s.equals(name) && s.equalsIgnoreCase(name)) {
                return true;
            }
        }
        return false;
    }

    private static boolean checkVariants(Map<?, ?> map, String... names) {
        for (String name : names) {
            if (hasCaseVariant(map, name)) {
                return false;
            }
        }
        return true;
    }

    private static String[] splitNamespace(Object raw) {
        if (!(raw instanceof String ns)) {
            return null;
        }
        int dot = ns.indexOf('.');
        if (dot <= 0 || dot == ns.length() - 1) {
            return null;
        }
        return new String[]{ns.substring(0, dot), ns.substring(dot + 1)};
    }

    private static boolean isSystemCollection(String coll) {
        return coll != null && coll.startsWith("system.");
    }

    // ── role evaluation ─────────────────────────────────────────────────────────

    private static boolean hasRead(List<Grant> grants, String db, String coll) {
        if (isSystemCollection(coll)) {
            return isRoot(grants);
        }
        return hasDbRead(grants, db);
    }

    private static boolean hasWrite(List<Grant> grants, String db, String coll) {
        if (isSystemCollection(coll)) {
            return false;
        }
        return hasDbWrite(grants, db);
    }

    private static boolean hasDbRead(List<Grant> grants, String db) {
        if (isRoot(grants)) {
            return true;
        }
        if (anyRoleOnDb(grants, db, BuiltInRole.READ, BuiltInRole.READ_WRITE, BuiltInRole.DB_OWNER)) {
            return true;
        }
        return hasAnyAdminRole(grants, BuiltInRole.READ_ANY_DATABASE, BuiltInRole.READ_WRITE_ANY_DATABASE);
    }

    private static boolean hasDbWrite(List<Grant> grants, String db) {
        if (isRoot(grants)) {
            return true;
        }
        if (anyRoleOnDb(grants, db, BuiltInRole.READ_WRITE, BuiltInRole.DB_OWNER)) {
            return true;
        }
        return hasAnyAdminRole(grants, BuiltInRole.READ_WRITE_ANY_DATABASE);
    }

    private static boolean hasDbAdmin(List<Grant> grants, String db) {
        if (isRoot(grants)) {
            return true;
        }
        if (anyRoleOnDb(grants, db, BuiltInRole.DB_ADMIN, BuiltInRole.DB_OWNER)) {
            return true;
        }
        return hasAnyAdminRole(grants, BuiltInRole.DB_ADMIN_ANY_DATABASE);
    }

    private static boolean hasUserAdmin(List<Grant> grants, String db) {
        // userAdmin on admin can grant everything, as on mongod
        if (hasUserAdminExact(grants, "admin")) {
            return true;
        }
        return hasUserAdminExact(grants, db);
    }

    private static boolean hasUserAdminEverywhere(List<Grant> grants) {
        return hasUserAdminExact(grants, "admin");
    }

    private static boolean hasUserAdminExact(List<Grant> grants, String db) {
        if (isRoot(grants)) {
            return true;
        }
        if (anyRoleOnDb(grants, db, BuiltInRole.USER_ADMIN, BuiltInRole.DB_OWNER)) {
            return true;
        }
        return hasAnyAdminRole(grants, BuiltInRole.USER_ADMIN_ANY_DATABASE);
    }

    private static boolean hasClusterMonitor(List<Grant> grants) {
        return isRoot(grants)
                || hasAnyAdminRole(grants, BuiltInRole.CLUSTER_MONITOR, BuiltInRole.CLUSTER_ADMIN);
    }

    private static boolean hasClusterAdmin(List<Grant> grants) {
        return isRoot(grants) || hasAnyAdminRole(grants, BuiltInRole.CLUSTER_ADMIN);
    }

    private static boolean isRoot(List<Grant> grants) {
        return hasAnyAdminRole(grants, BuiltInRole.ROOT);
    }

    private static boolean hasAnyAdminRole(List<Grant> grants, BuiltInRole... roles) {
        return anyRoleOnDb(grants, "admin", roles);
    }

    private static boolean anyRoleOnDb(List<Grant> grants, String db, BuiltInRole... roles) {
        if (grants == null || db == null) {
            return false;
        }
        for (Grant grant : grants) {
            if (grant == null || grant.role() == null || !db.equals(grant.db())) {
                continue;
            }
            BuiltInRole role = BuiltInRole.byName(grant.role()).orElse(null);
            if (role == null) {
                continue;
            }
            for (BuiltInRole wanted : roles) {
                if (role == wanted) {
                    return true;
                }
            }
        }
        return false;
    }

    /** May somebody with these grants give out these roles? Plan 4.4, "No escalation". */
    public boolean mayGrant(List<Grant> grants, List<Grant> toGrant) {
        if (toGrant == null) {
            return true;
        }
        for (Grant grant : toGrant) {
            if (grant == null || grant.role() == null || grant.db() == null || grant.db().isEmpty()) {
                return false;
            }
            if (BuiltInRole.byName(grant.role()).isEmpty()) {
                return false;
            }
            if (!hasUserAdmin(grants, grant.db())) {
                return false;
            }
        }
        return true;
    }

    /** True if at least one grant has an effect, for the startup warning. */
    public static boolean hasEffectiveRole(List<Grant> grants) {
        if (grants == null) {
            return false;
        }
        for (Grant grant : grants) {
            if (grant == null || grant.role() == null) {
                continue;
            }
            BuiltInRole role = BuiltInRole.byName(grant.role()).orElse(null);
            if (role == null) {
                continue;
            }
            if (role.adminOnly()) {
                if ("admin".equals(grant.db())) {
                    return true;
                }
            } else if (grant.db() != null && !grant.db().isEmpty()) {
                return true;
            }
        }
        return false;
    }
}
