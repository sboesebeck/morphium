package de.caluga.poppydb.auth;

import de.caluga.morphium.driver.inmem.auth.RoleActions;

import java.util.ArrayList;
import java.util.HashSet;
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
            "endsessions", "startsession", "refreshsessions", "killsessions", "aborttransaction", "committransaction",
            "listcommands", "listdatabases", "currentop", "getmore", "killcursors", "poppycursoralive",
            // read
            "find", "count", "distinct", "aggregate", "listcollections", "listindexes",
            "collstats", "dbstats", "dbhash",
            // write
            "insert", "update", "delete", "findandmodify", "bulkwrite", "create", "drop",
            "createindexes", "dropindexes", "renamecollection", "mapreduce",
            "collmod",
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
            // custom roles (#506 package D)
            "createrole", "updaterole", "droprole", "rolesinfo",
            "grantrolestouser", "revokerolesfromuser",
            // explain
            "explain",
            // known to the server but deliberately refused
            "authenticate");

    /**
     * Fields the server reads as namespaces (or that scope a change stream / replication watch).
     * A case variant next to the exact field would be read by neither, but is a malformed
     * document and must not slip through.
     */
    private static final Set<String> PROTECTED_FIELDS = Set.of(
            "$db", "to", "nsInfo", "ops", "pipeline", "out", "explain",
            "collection", "collections", "coll", "ns", "db", "lockCollection",
            "poppyReplicationWatch", "role", "privileges", "resource", "actions", "roles",
            "user", "pwd", "mechanisms", "customData", "showCredentials", "showPrivileges",
            "showBuiltinRoles", "forAllDBs");

    /** Supplies stored role documents to the authorizer without doing I/O itself. */
    public interface RoleCatalog {
        RoleCatalog NONE = (db, role) -> null;

        Map<String, Object> find(String db, String role);
    }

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
        return decide(command, document, grants, null, clusterIdentity, user, knownCommands,
                RoleCatalog.NONE, 0);
    }

    public Verdict decide(String command, Map<String, Object> document, List<Grant> grants,
                          ResolvedRights rights, boolean clusterIdentity, AuthenticatedUser user,
                          Set<String> knownCommands, RoleCatalog catalog) {
        return decide(command, document, grants, rights, clusterIdentity, user, knownCommands,
                catalog == null ? RoleCatalog.NONE : catalog, 0);
    }

    private Verdict decide(String command, Map<String, Object> document, List<Grant> grants,
                           ResolvedRights rights, boolean clusterIdentity, AuthenticatedUser user,
                           Set<String> knownCommands, RoleCatalog catalog, int depth) {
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
            Verdict builtIn = evaluate(command, cmd, document, grants, user, knownCommands, depth);
            if (builtIn == Verdict.ALLOWED) {
                return mayBypass(command, cmd, document, grants, rights) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            if ((rights != null && rights.hasPrivileges()) || catalog != RoleCatalog.NONE) {
                Verdict combined = evaluateCustom(command, cmd, document, grants,
                        rights == null ? ResolvedRights.empty() : rights, user, knownCommands,
                        catalog, depth);
                if (combined == Verdict.ALLOWED) {
                    return mayBypass(command, cmd, document, grants, rights) ? Verdict.ALLOWED : Verdict.DENIED;
                }
            }
            return builtIn;
        } catch (RuntimeException e) {
            return Verdict.DENIED;
        }
    }

    /** a write with bypassDocumentValidation needs that action on every collection it writes to, as on mongod (#630) */
    private boolean mayBypass(String rawCommand, String cmd, Map<String, Object> doc, List<Grant> grants, ResolvedRights rights) {
        Object flag = doc.get("bypassDocumentValidation");
        if (flag == null || Boolean.FALSE.equals(flag)) {
            return true;
        }
        String db = (String) doc.get("$db");
        List<String[]> targets = new ArrayList<>();
        switch (cmd) {
            case "insert", "update", "findandmodify" -> targets.add(new String[] {db, collectionArgument(doc, rawCommand)});
            case "bulkwrite" -> {
                if (!(doc.get("nsInfo") instanceof List<?> nsInfo)) {
                    return false;
                }
                for (Object entry : nsInfo) {
                    String[] parts = entry instanceof Map<?, ?> map ? splitNamespace(map.get("ns")) : null;
                    if (parts == null) {
                        return false;
                    }
                    targets.add(parts);
                }
            }
            case "aggregate" -> {
                AggScan scan = new AggScan();
                collectPipeline(doc.get("pipeline"), db, scan, 0, true);
                if (scan.invalid) {
                    return false;
                }
                scan.writes.forEach(ns -> targets.add(new String[] {ns.db, ns.coll}));
            }
            default -> {
            }
        }
        return targets.stream().allMatch(t -> t[1] != null
                && requirementAllowed("bypassDocumentValidation", t[0], t[1], grants, rights));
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
            case "killsessions":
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
            case "collmod": {
                String coll = collectionArgument(doc, rawCommand);
                return coll != null && hasDbAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            }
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

            // ── custom roles ────────────────────────────────────────────────────
            case "createrole":
            case "updaterole":
                return roleCommandTargetValid(doc, rawCommand) && hasUserAdmin(grants, db)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "droprole":
                return roleCommandTargetValid(doc, rawCommand) && hasUserAdmin(grants, db)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "grantrolestouser": {
                if (!userCommandTargetValid(doc, rawCommand) || !hasUserAdmin(grants, db)) {
                    return Verdict.DENIED;
                }
                Object rolesRaw = doc.get("roles");
                if (rolesRaw != null && !(rolesRaw instanceof List<?>)) {
                    return Verdict.DENIED;
                }
                return mayGrant(grants, Grant.fromStored(rolesRaw, db)) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "revokerolesfromuser": {
                if (!userCommandTargetValid(doc, rawCommand) || !hasUserAdmin(grants, db)) {
                    return Verdict.DENIED;
                }
                Object rolesRaw = doc.get("roles");
                return rolesRaw == null || rolesRaw instanceof List<?> ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "rolesinfo":
                return decideRolesInfo(doc, rawCommand, db, grants, user);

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
        return decide(innerCmd, inner, grants, null, false, user, knownCommands, RoleCatalog.NONE, depth + 1);
    }

    private static boolean roleCommandTargetValid(Map<String, Object> doc, String rawCommand) {
        Object raw = doc.get(rawCommand);
        return raw instanceof String s && !s.isEmpty();
    }

    private static boolean userCommandTargetValid(Map<String, Object> doc, String rawCommand) {
        Object raw = doc.get(rawCommand);
        return raw instanceof String s && !s.isEmpty();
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
        final List<Namespace> outWrites = new ArrayList<>();
        final List<Namespace> mergeWrites = new ArrayList<>();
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
            if (!firstStageHasKey(pipeline, "$currentOp") && !hasDbRead(grants, db)) {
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
                    scan.outWrites.add(ns);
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
                    scan.mergeWrites.add(ns);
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

    // ── custom-role privileges (#506 package D) ─────────────────────────────────

    private boolean requirementAllowed(String action, String db, String coll, List<Grant> grants,
                                       ResolvedRights rights) {
        if (builtInAllowsAction(action, db, coll, grants)) {
            return true;
        }
        if (coll != null && isSystemCollection(coll)) {
            return false;
        }
        return rights != null && rights.grantsAction(action, db, coll);
    }

    private boolean builtInAllowsAction(String action, String db, String coll, List<Grant> grants) {
        switch (action) {
            case "find":
            case "listIndexes":
            case "collStats":
                return hasRead(grants, db, coll);
            case "listCollections":
            case "dbStats":
            case "dbHash":
                return hasDbRead(grants, db);
            case "insert":
            case "update":
            case "remove":
            case "createCollection":
            case "dropCollection":
            case "createIndex":
            case "dropIndex":
            case "renameCollectionSameDB":
                return hasWrite(grants, db, coll);
            case "dropDatabase":
                return !"admin".equals(db) && hasDbAdmin(grants, db);
            case "bypassDocumentValidation":
            case "collMod":
            case "validate":
                return hasDbAdmin(grants, db);
            case "createUser":
            case "dropUser":
            case "viewUser":
            case "changePassword":
            case "changeCustomData":
            case "createRole":
            case "dropRole":
            case "viewRole":
            case "grantRole":
            case "revokeRole":
                return hasUserAdmin(grants, db);
            case "serverStatus":
            case "inprog":
            case "getLog":
            case "getParameter":
            case "replSetGetStatus":
            case "replSetGetConfig":
            case "hostInfo":
                return hasClusterMonitor(grants);
            case "shutdown":
            case "killop":
            case "setParameter":
            case "replSetStateChange":
                return hasClusterAdmin(grants);
            case "listDatabases":
                return true;
            case "changeStream":
                if ("admin".equals(db)) {
                    return isRoot(grants);
                }
                if (coll == null) {
                    return hasDbRead(grants, db);
                }
                return hasRead(grants, db, coll);
            default:
                return false;
        }
    }

    private Verdict evaluateCustom(String rawCommand, String cmd, Map<String, Object> doc,
                                   List<Grant> grants, ResolvedRights rights, AuthenticatedUser user,
                                   Set<String> knownCommands, RoleCatalog catalog, int depth) {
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
            case "requestvote":
            case "appendentries":
            case "replsetprogress":
            case "poppyrestorestatus":
            case "authenticate":
                return Verdict.DENIED;
            case "find":
            case "count":
            case "distinct":
            case "listindexes":
            case "collstats": {
                String coll = collectionArgument(doc, rawCommand);
                if (coll == null) {
                    return Verdict.DENIED;
                }
                String action = "find";
                if ("listindexes".equals(cmd)) {
                    action = "listIndexes";
                } else if ("collstats".equals(cmd)) {
                    action = "collStats";
                }
                return requirementAllowed(action, db, coll, grants, rights) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "listcollections":
            case "dbstats":
            case "dbhash": {
                String action = "listcollections".equals(cmd) ? "listCollections"
                        : "dbstats".equals(cmd) ? "dbStats" : "dbHash";
                return requirementAllowed(action, db, "", grants, rights) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "insert":
            case "update":
            case "delete":
            case "create":
            case "drop":
            case "createindexes":
            case "dropindexes": {
                String coll = collectionArgument(doc, rawCommand);
                if (coll == null) {
                    return Verdict.DENIED;
                }
                String action = switch (cmd) {
                    case "insert" -> "insert";
                    case "update" -> "update";
                    case "delete" -> "remove";
                    case "create" -> "createCollection";
                    case "drop" -> "dropCollection";
                    case "createindexes" -> "createIndex";
                    default -> "dropIndex";
                };
                if ("update".equals(cmd) && anyUpsert(doc.get("updates"))
                        && !requirementAllowed("insert", db, coll, grants, rights)) {
                    return Verdict.DENIED;
                }
                return requirementAllowed(action, db, coll, grants, rights) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "registermessagingcollection":
            case "unregistermessagingsubscriber": {
                String coll = collectionArgument(doc, rawCommand);
                if (coll == null || !requirementAllowed("insert", db, coll, grants, rights)) {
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
            case "findandmodify":
                return evaluateFindAndModifyCustom(doc, rawCommand, db, grants, rights);
            case "aggregate":
                return evaluateAggregateCustom(doc, rawCommand, db, grants, rights);
            case "bulkwrite":
                return evaluateBulkWriteCustom(doc, db, grants, rights);
            case "renamecollection":
                return evaluateRenameCollectionCustom(doc, rawCommand, db, grants, rights);
            case "mapreduce":
                return evaluateMapReduceCustom(doc, rawCommand, db, grants, rights);
            case "dropdatabase":
                if ("admin".equals(db)) {
                    return Verdict.DENIED;
                }
                return requirementAllowed("dropDatabase", db, "", grants, rights)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "collmod": {
                String coll = collectionArgument(doc, rawCommand);
                return coll != null && requirementAllowed("collMod", db, coll, grants, rights) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "validate": {
                String coll = collectionArgument(doc, rawCommand);
                if (coll == null) {
                    return Verdict.DENIED;
                }
                return requirementAllowed("validate", db, coll, grants, rights)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "createuser":
            case "updateuser":
                return evaluateUserWriteCustom(doc, rawCommand, db, grants, rights, catalog);
            case "dropuser":
                return userCommandTargetValid(doc, rawCommand)
                        && requirementAllowed("dropUser", db, "", grants, rights)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "usersinfo":
                return evaluateUsersInfoCustom(doc, rawCommand, db, grants, rights, user);
            case "createrole":
                return roleCommandTargetValid(doc, rawCommand)
                        && (requirementAllowed("createRole", db, "", grants, rights)
                        || requirementAllowed("grantRole", db, "", grants, rights))
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "updaterole":
                return roleCommandTargetValid(doc, rawCommand)
                        && (requirementAllowed("grantRole", db, "", grants, rights)
                        || requirementAllowed("createRole", db, "", grants, rights))
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "droprole":
                return roleCommandTargetValid(doc, rawCommand)
                        && requirementAllowed("dropRole", db, "", grants, rights)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            case "grantrolestouser":
                return evaluateGrantRolesCustom(doc, rawCommand, db, grants, rights, catalog);
            case "revokerolesfromuser": {
                Object rolesRaw = doc.get("roles");
                if (!userCommandTargetValid(doc, rawCommand)
                        || (rolesRaw != null && !(rolesRaw instanceof List<?>))) {
                    return Verdict.DENIED;
                }
                return requirementAllowed("revokeRole", db, "", grants, rights)
                        ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "rolesinfo":
                return evaluateRolesInfoCustom(doc, rawCommand, db, grants, rights, user);
            case "serverstatus":
            case "getlog":
            case "hostinfo":
            case "getparameter":
            case "replsetgetstatus":
            case "replsetgetconfig":
            case "getmessagingstats":
            case "dumpstatus":
            case "getcmdlineopts":
            case "shutdown":
            case "dumpnow":
            case "setparameter":
            case "killop":
            case "replsetstepdown":
            case "replsetfreeze":
            case "poppyacceptpartialrestore": {
                List<String> actions = RoleActions.COMMAND_ACTIONS.get(cmd);
                if (actions == null || actions.isEmpty()) {
                    return Verdict.DENIED;
                }
                for (String action : actions) {
                    if (!requirementAllowed(action, null, null, grants, rights)) {
                        return Verdict.DENIED;
                    }
                }
                return Verdict.ALLOWED;
            }
            case "explain":
                return evaluateExplainCustom(doc, rawCommand, db, grants, rights, user, knownCommands,
                        catalog, depth);
            default:
                return Verdict.DENIED;
        }
    }

    private Verdict evaluateFindAndModifyCustom(Map<String, Object> doc, String rawCommand, String db,
                                                List<Grant> grants, ResolvedRights rights) {
        String coll = collectionArgument(doc, rawCommand);
        if (coll == null || !requirementAllowed("find", db, coll, grants, rights)) {
            return Verdict.DENIED;
        }
        boolean remove = Boolean.TRUE.equals(doc.get("remove"));
        boolean hasUpdate = doc.get("update") != null || doc.get("updatePipeline") != null;
        if (!remove && !hasUpdate) {
            return Verdict.DENIED;
        }
        if (!requirementAllowed(remove ? "remove" : "update", db, coll, grants, rights)) {
            return Verdict.DENIED;
        }
        Object upsert = doc.get("upsert");
        boolean isUpsert = (upsert instanceof Boolean b && b) || (upsert instanceof Number n && n.intValue() != 0);
        if (isUpsert && !requirementAllowed("insert", db, coll, grants, rights)) {
            return Verdict.DENIED;
        }
        return Verdict.ALLOWED;
    }

    private Verdict evaluateAggregateCustom(Map<String, Object> doc, String rawCommand, String db,
                                            List<Grant> grants, ResolvedRights rights) {
        Object marker = doc.get("poppyReplicationWatch");
        if ((marker instanceof Boolean b && b) || (marker instanceof Number n && n.intValue() != 0)) {
            return Verdict.DENIED;
        }
        Object targetRaw = doc.get(rawCommand);
        String targetColl;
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
                return Verdict.DENIED; // never grantable by a custom role
            }
            if (targetColl == null) {
                if (!requirementAllowed("changeStream", db, "", grants, rights)
                        || !requirementAllowed("find", db, "", grants, rights)) {
                    return Verdict.DENIED;
                }
            } else if (isSystemCollection(targetColl)
                    || !requirementAllowed("changeStream", db, targetColl, grants, rights)
                    || !requirementAllowed("find", db, targetColl, grants, rights)) {
                return Verdict.DENIED;
            }
        } else if (targetColl == null) {
            if (!firstStageHasKey(pipeline, "$currentOp")
                    && !requirementAllowed("find", db, "", grants, rights)) {
                return Verdict.DENIED;
            }
        } else if (!requirementAllowed("find", db, targetColl, grants, rights)) {
            return Verdict.DENIED;
        }
        for (Namespace ns : scan.reads) {
            if (!requirementAllowed("find", ns.db, ns.coll, grants, rights)) {
                return Verdict.DENIED;
            }
        }
        for (Namespace ns : scan.outWrites) {
            if (!requirementAllowed("insert", ns.db, ns.coll, grants, rights)
                    || !requirementAllowed("remove", ns.db, ns.coll, grants, rights)) {
                return Verdict.DENIED;
            }
        }
        for (Namespace ns : scan.mergeWrites) {
            if (!requirementAllowed("insert", ns.db, ns.coll, grants, rights)
                    || !requirementAllowed("update", ns.db, ns.coll, grants, rights)) {
                return Verdict.DENIED;
            }
        }
        for (Namespace ns : scan.writes) {
            if (!scan.outWrites.contains(ns) && !scan.mergeWrites.contains(ns)) {
                if (!requirementAllowed("insert", ns.db, ns.coll, grants, rights)) {
                    return Verdict.DENIED;
                }
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict evaluateBulkWriteCustom(Map<String, Object> doc, String db, List<Grant> grants,
                                            ResolvedRights rights) {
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
            String[] parts = splitNamespace(map.get("ns"));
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
            if (!(op.get(opType) instanceof Number n)) {
                return Verdict.DENIED;
            }
            int nsIdx = n.intValue();
            if (nsIdx < 0 || nsIdx >= namespaces.size()) {
                return Verdict.DENIED;
            }
            Namespace ns = namespaces.get(nsIdx);
            String action = "insert".equals(opType) ? "insert"
                    : "update".equals(opType) ? "update" : "remove";
            if (!requirementAllowed(action, ns.db, ns.coll, grants, rights)
                    || ("update".equals(opType) && isUpsert(op)
                    && !requirementAllowed("insert", ns.db, ns.coll, grants, rights))) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    /** An upsert may create a document, so it needs insert as well. */
    private static boolean isUpsert(Map<?, ?> statement) {
        return isSet(statement, "upsert");
    }

    private static boolean isSet(Map<?, ?> document, String flag) {
        for (Map.Entry<?, ?> e : document.entrySet()) {
            if (e.getKey() instanceof String key && key.equalsIgnoreCase(flag)
                    && e.getValue() != null && !Boolean.FALSE.equals(e.getValue())) {
                return true;
            }
        }
        return false;
    }

    private static boolean anyUpsert(Object updates) {
        if (!(updates instanceof List<?> statements)) {
            return true; // not judgeable: ask for the stronger right
        }
        for (Object s : statements) {
            if (!(s instanceof Map<?, ?> statement) || isUpsert(statement)) {
                return true;
            }
        }
        return false;
    }

    private Verdict evaluateRenameCollectionCustom(Map<String, Object> doc, String rawCommand, String db,
                                                   List<Grant> grants, ResolvedRights rights) {
        if (!"admin".equals(db)) {
            return Verdict.DENIED;
        }
        String[] from = splitNamespace(doc.get(rawCommand));
        String[] to = splitNamespace(doc.get("to"));
        if (from == null || to == null) {
            return Verdict.DENIED;
        }
        boolean ok = requirementAllowed("find", from[0], from[1], grants, rights)
                && requirementAllowed("remove", from[0], from[1], grants, rights)
                && requirementAllowed("dropCollection", from[0], from[1], grants, rights)
                && requirementAllowed("insert", to[0], to[1], grants, rights)
                && requirementAllowed("createCollection", to[0], to[1], grants, rights)
                // replacing the target deletes what is in it
                && (!isSet(doc, "dropTarget") || requirementAllowed("dropCollection", to[0], to[1], grants, rights));
        return ok ? Verdict.ALLOWED : Verdict.DENIED;
    }

    private Verdict evaluateMapReduceCustom(Map<String, Object> doc, String rawCommand, String db,
                                            List<Grant> grants, ResolvedRights rights) {
        Object source = doc.get(rawCommand);
        if (!(source instanceof String src) || src.isEmpty()
                || !requirementAllowed("find", db, src, grants, rights)) {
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
            return requirementAllowed("insert", db, coll, grants, rights)
                    && requirementAllowed("remove", db, coll, grants, rights)
                    ? Verdict.ALLOWED : Verdict.DENIED;
        }
        if (!(out instanceof Map<?, ?> outMap)) {
            return Verdict.DENIED;
        }
        if (!checkVariants(outMap, "replace", "merge", "reduce", "coll", "db", "inline")) {
            return Verdict.DENIED;
        }
        Object inline = outMap.get("inline");
        boolean inlineOn = (inline instanceof Boolean b && b) || (inline instanceof Number n && n.intValue() != 0);
        boolean hasTarget = outMap.containsKey("replace") || outMap.containsKey("merge")
                || outMap.containsKey("reduce") || outMap.containsKey("coll");
        if (inlineOn) {
            return hasTarget || outMap.containsKey("db") ? Verdict.DENIED : Verdict.ALLOWED;
        }
        if (!hasTarget) {
            return Verdict.DENIED;
        }
        String explicitDb = db;
        if (outMap.containsKey("db")) {
            if (!(outMap.get("db") instanceof String ds) || ds.isEmpty()) {
                return Verdict.DENIED;
            }
            explicitDb = ds;
        }
        AggScan scan = new AggScan();
        boolean usesInsert = outMap.containsKey("replace") || outMap.containsKey("coll");
        boolean usesMerge = outMap.containsKey("merge") || outMap.containsKey("reduce");
        for (String key : List.of("replace", "merge", "reduce", "coll")) {
            if (!outMap.containsKey(key)) {
                continue;
            }
            Namespace target = namespaceFromSpec(outMap.get(key), explicitDb, scan);
            if (scan.invalid || target == null) {
                return Verdict.DENIED;
            }
            if (usesInsert && (!requirementAllowed("insert", target.db, target.coll, grants, rights)
                    || !requirementAllowed("remove", target.db, target.coll, grants, rights))) {
                return Verdict.DENIED;
            }
            if (usesMerge && (!requirementAllowed("insert", target.db, target.coll, grants, rights)
                    || !requirementAllowed("update", target.db, target.coll, grants, rights))) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict evaluateUserWriteCustom(Map<String, Object> doc, String rawCommand, String db,
                                            List<Grant> grants, ResolvedRights rights, RoleCatalog catalog) {
        if (!userCommandTargetValid(doc, rawCommand)) {
            return Verdict.DENIED;
        }
        if ("createuser".equals(rawCommand.toLowerCase(Locale.ROOT))) {
            if (!requirementAllowed("createUser", db, "", grants, rights)) {
                return Verdict.DENIED;
            }
        } else {
            boolean pwd = doc.containsKey("pwd") || doc.containsKey("mechanisms");
            boolean rolesPresent = doc.containsKey("roles");
            boolean customData = doc.containsKey("customData");
            if (!pwd && !rolesPresent && !customData) {
                return Verdict.DENIED;
            }
            if (pwd && !requirementAllowed("changePassword", db, "", grants, rights)) {
                return Verdict.DENIED;
            }
            if (customData && !requirementAllowed("changeCustomData", db, "", grants, rights)) {
                return Verdict.DENIED;
            }
            if (rolesPresent && !requirementAllowed("grantRole", db, "", grants, rights)) {
                return Verdict.DENIED;
            }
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
                if (map.containsKey("db") && (!(map.get("db") instanceof String d) || d.isEmpty())) {
                    return Verdict.DENIED;
                }
            } else {
                return Verdict.DENIED;
            }
        }
        return mayGrant(grants, Grant.fromStored(roles, db), catalog)
                ? Verdict.ALLOWED : Verdict.DENIED;
    }

    private Verdict evaluateGrantRolesCustom(Map<String, Object> doc, String rawCommand, String db,
                                             List<Grant> grants, ResolvedRights rights, RoleCatalog catalog) {
        Object rolesRaw = doc.get("roles");
        if (!userCommandTargetValid(doc, rawCommand) || !(rolesRaw instanceof List<?>)) {
            return Verdict.DENIED;
        }
        if (!requirementAllowed("grantRole", db, "", grants, rights)) {
            return Verdict.DENIED;
        }
        return mayGrant(grants, Grant.fromStored(rolesRaw, db), catalog)
                ? Verdict.ALLOWED : Verdict.DENIED;
    }

    private Verdict evaluateUsersInfoCustom(Map<String, Object> doc, String rawCommand, String db,
                                            List<Grant> grants, ResolvedRights rights, AuthenticatedUser user) {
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
                if (!(spec.get("user") instanceof String name) || name.isEmpty()) {
                    return Verdict.DENIED;
                }
                String targetDb = db;
                if (spec.get("db") != null) {
                    if (!(spec.get("db") instanceof String ds) || ds.isEmpty()) {
                        return Verdict.DENIED;
                    }
                    targetDb = ds;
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
            if (Boolean.TRUE.equals(doc.get("forAllDBs"))) {
                return (hasUserAdminEverywhere(grants) || rights.grantsAction("viewUser", null, null))
                        ? Verdict.ALLOWED : Verdict.DENIED;
            }
            return requirementAllowed("viewUser", db, "", grants, rights)
                    ? Verdict.ALLOWED : Verdict.DENIED;
        }
        for (String[] target : targets) {
            if (!requirementAllowed("viewUser", target[0], "", grants, rights)) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict evaluateRolesInfoCustom(Map<String, Object> doc, String rawCommand, String db,
                                            List<Grant> grants, ResolvedRights rights, AuthenticatedUser user) {
        Object argument = doc.get(rawCommand);
        List<?> entries = argument instanceof List<?> list ? list
                : List.of(argument == null ? 1 : argument);
        for (Object entry : entries) {
            if (entry instanceof Map<?, ?> spec) {
                if (!checkVariants(spec, "role", "db")) {
                    return Verdict.DENIED;
                }
                if (!(spec.get("role") instanceof String role) || role.isEmpty()) {
                    return Verdict.DENIED;
                }
                String roleDb = db;
                if (spec.get("db") != null) {
                    if (!(spec.get("db") instanceof String ds) || ds.isEmpty()) {
                        return Verdict.DENIED;
                    }
                    roleDb = ds;
                }
                if (!rolesInfoAllowed(role, roleDb, grants, rights, user)) {
                    return Verdict.DENIED;
                }
            } else if (entry instanceof String role) {
                if (role.isEmpty() || !rolesInfoAllowed(role, db, grants, rights, user)) {
                    return Verdict.DENIED;
                }
            } else if (entry instanceof Number || entry instanceof Boolean) {
                if (!requirementAllowed("viewRole", db, "", grants, rights)) {
                    return Verdict.DENIED;
                }
            } else {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private boolean rolesInfoAllowed(String role, String roleDb, List<Grant> grants, ResolvedRights rights,
                                     AuthenticatedUser user) {
        if (grants != null) {
            for (Grant g : grants) {
                if (role.equals(g.role()) && roleDb.equals(g.db())) {
                    return true;
                }
            }
        }
        return requirementAllowed("viewRole", roleDb, "", grants, rights);
    }

    private Verdict decideRolesInfo(Map<String, Object> doc, String rawCommand, String db,
                                    List<Grant> grants, AuthenticatedUser user) {
        return evaluateRolesInfoCustom(doc, rawCommand, db, grants, ResolvedRights.empty(), user);
    }

    private Verdict evaluateExplainCustom(Map<String, Object> doc, String rawCommand, String outerDb,
                                          List<Grant> grants, ResolvedRights rights, AuthenticatedUser user,
                                          Set<String> knownCommands, RoleCatalog catalog, int depth) {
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
        if (inner.get("$db") != null && !outerDb.equals(inner.get("$db"))) {
            return Verdict.DENIED;
        }
        inner.put("$db", outerDb);
        String innerCmd = selectInnerCommand(inner, knownCommands);
        if (innerCmd == null) {
            return Verdict.DENIED;
        }
        return decide(innerCmd, inner, grants, rights, false, user, knownCommands, catalog, depth + 1);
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

    public static boolean hasDbRead(List<Grant> grants, String db) {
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

    public static boolean hasUserAdmin(List<Grant> grants, String db) {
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

    public static boolean hasClusterMonitor(List<Grant> grants) {
        return isRoot(grants)
                || hasAnyAdminRole(grants, BuiltInRole.CLUSTER_MONITOR, BuiltInRole.CLUSTER_ADMIN);
    }

    public static boolean hasClusterAdmin(List<Grant> grants) {
        return isRoot(grants) || hasAnyAdminRole(grants, BuiltInRole.CLUSTER_ADMIN);
    }

    public static boolean isRoot(List<Grant> grants) {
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
        return mayGrant(grants, toGrant, RoleCatalog.NONE);
    }

    /** Resolves custom roles while checking that the caller may hand out everything they contain. */
    public boolean mayGrant(List<Grant> grants, List<Grant> toGrant, RoleCatalog catalog) {
        if (toGrant == null) {
            return true;
        }
        RoleCatalog cat = catalog == null ? RoleCatalog.NONE : catalog;
        for (Grant grant : toGrant) {
            if (grant == null || grant.role() == null || grant.db() == null || grant.db().isEmpty()) {
                return false;
            }
            if (!hasUserAdmin(grants, grant.db())) {
                return false;
            }
            if (BuiltInRole.byName(grant.role()).isPresent()) {
                continue;
            }
            Map<String, Object> doc = cat.find(grant.db(), grant.role());
            if (doc == null) {
                return false;
            }
            if (!mayHandOutStoredRole(grants, grant.db(), grant.role(), cat)) {
                return false;
            }
        }
        return true;
    }

    /** True if the caller may hand out everything the stored role contains (privileges and roles). */
    public boolean mayHandOutStoredRole(List<Grant> grants, String roleDb, String roleName, RoleCatalog catalog) {
        RoleCatalog cat = catalog == null ? RoleCatalog.NONE : catalog;
        Map<String, Object> doc = cat.find(roleDb, roleName);
        if (doc == null) {
            return false;
        }
        return mayHandOutDefinition(grants, roleDb, doc.get("privileges"), doc.get("roles"), cat,
                new HashSet<>(), 0);
    }

    /** True if the caller may hand out a role definition being created or updated. */
    public boolean mayHandOutDefinition(List<Grant> grants, String roleDb, Object privilegesRaw,
                                        Object rolesRaw, RoleCatalog catalog) {
        return mayHandOutDefinition(grants, roleDb, privilegesRaw, rolesRaw,
                catalog == null ? RoleCatalog.NONE : catalog, new HashSet<>(), 0);
    }

    private boolean mayHandOutDefinition(List<Grant> grants, String roleDb, Object privilegesRaw,
                                         Object rolesRaw, RoleCatalog catalog, Set<String> seen,
                                         int depth) {
        if (depth > 32) {
            return false;
        }
        if (privilegesRaw instanceof List<?> privileges) {
            for (Object p : privileges) {
                if (!(p instanceof Map<?, ?> pm) || !(pm.get("resource") instanceof Map<?, ?> rm)) {
                    return false;
                }
                if (Boolean.TRUE.equals(rm.get("anyResource"))
                        || (rm.get("db") instanceof String ds && ds.isEmpty())) {
                    if (!isRoot(grants)) {
                        return false;
                    }
                } else if (Boolean.TRUE.equals(rm.get("cluster"))) {
                    if (!hasUserAdmin(grants, "admin")) {
                        return false;
                    }
                } else if (rm.get("db") instanceof String resDb && !resDb.isEmpty()) {
                    if (!hasUserAdmin(grants, resDb)) {
                        return false;
                    }
                } else {
                    return false;
                }
            }
        }
        if (rolesRaw instanceof List<?> inherited) {
            for (Object r : inherited) {
                String role = null;
                String db = roleDb;
                if (r instanceof String s) {
                    role = s;
                } else if (r instanceof Map<?, ?> rm) {
                    if (rm.get("role") instanceof String s) {
                        role = s;
                    }
                    if (rm.get("db") instanceof String ds && !ds.isEmpty()) {
                        db = ds;
                    }
                }
                if (role == null || role.isEmpty() || !hasUserAdmin(grants, db)) {
                    return false;
                }
                if (BuiltInRole.byName(role).isPresent()) {
                    continue;
                }
                // each role once: the first refusal ends the whole walk, so a role seen before is either
                // fine or still being checked further up (stored cycle)
                if (!seen.add(db + "\u0000" + role)) {
                    continue;
                }
                Map<String, Object> doc = catalog.find(db, role);
                if (doc == null || !mayHandOutDefinition(grants, db, doc.get("privileges"), doc.get("roles"),
                        catalog, seen, depth + 1)) {
                    return false;
                }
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
