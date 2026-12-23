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
            return evaluate(cmd, document, grants, user, knownCommands, depth);
        } catch (RuntimeException e) {
            return Verdict.DENIED;
        }
    }

    private Verdict evaluate(String cmd, Map<String, Object> doc, List<Grant> grants,
                             AuthenticatedUser user, Set<String> knownCommands, int depth) {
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
                String coll = collectionArgument(doc, cmd);
                return coll != null && hasRead(grants, db, coll) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "listcollections":
            case "dbstats":
            case "dbhash":
                return hasDbRead(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            case "aggregate":
                return decideAggregate(doc, db, grants);

            // ── write ────────────────────────────────────────────────────────────
            case "insert":
            case "update":
            case "delete":
            case "findandmodify":
            case "create":
            case "drop":
            case "createindexes":
            case "dropindexes": {
                String coll = collectionArgument(doc, cmd);
                return coll != null && hasWrite(grants, db, coll) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "bulkwrite":
                return decideBulkWrite(doc, db, grants);
            case "renamecollection":
                return decideRenameCollection(doc, db, grants);
            case "mapreduce":
                return decideMapReduce(doc, db, grants);

            // ── messaging ────────────────────────────────────────────────────────
            case "registermessagingcollection":
            case "unregistermessagingsubscriber": {
                String coll = collectionArgument(doc, cmd);
                return coll != null && hasWrite(grants, db, coll) ? Verdict.ALLOWED : Verdict.DENIED;
            }

            // ── database admin ───────────────────────────────────────────────────
            case "dropdatabase":
                // dropping admin would wipe admin.system.users through the back door
                if ("admin".equals(db)) {
                    return Verdict.DENIED;
                }
                return hasDbAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            case "validate":
                return hasDbAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;

            // ── user management ──────────────────────────────────────────────────
            case "createuser":
            case "updateuser":
                return decideUserWrite(cmd, doc, db, grants);
            case "dropuser": {
                Object raw = commandValue(doc, "dropuser");
                if (!(raw instanceof String name) || name.isBlank()) {
                    return Verdict.DENIED;
                }
                return hasUserAdmin(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            case "usersinfo":
                return decideUsersInfo(doc, db, grants, user);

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
                return decideExplain(doc, db, grants, user, knownCommands, depth);

            default:
                return Verdict.DENIED;
        }
    }

    private Verdict decideExplain(Map<String, Object> doc, String outerDb, List<Grant> grants,
                                  AuthenticatedUser user, Set<String> knownCommands, int depth) {
        Object innerRaw = doc.get("explain");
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
        if (!inner.containsKey("$db") || inner.get("$db") == null) {
            inner.put("$db", outerDb);
        }
        String innerCmd = null;
        for (String key : inner.keySet()) {
            if (!key.startsWith("$")) {
                innerCmd = key;
                break;
            }
        }
        if (innerCmd == null) {
            return Verdict.DENIED;
        }
        return decide(innerCmd, inner, grants, false, user, knownCommands, depth + 1);
    }

    private Verdict decideAggregate(Map<String, Object> doc, String db, List<Grant> grants) {
        Object marker = doc.get("poppyReplicationWatch");
        if ((marker instanceof Boolean b && b) || (marker instanceof Number n && n.intValue() != 0)) {
            return Verdict.DENIED;
        }
        Object targetRaw = commandValue(doc, "aggregate");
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

        boolean changeStream = false;
        boolean allChangesForCluster = false;
        for (Object stageObj : pipeline) {
            if (stageObj instanceof Map<?, ?> stage && stage.containsKey("$changeStream")) {
                changeStream = true;
                Object cs = stage.get("$changeStream");
                if (cs instanceof Map<?, ?> csMap) {
                    Object all = csMap.get("allChangesForCluster");
                    allChangesForCluster = Boolean.TRUE.equals(all)
                            || (all instanceof Number n && n.intValue() != 0);
                }
            }
        }

        if (changeStream) {
            if ("admin".equals(db) || allChangesForCluster) {
                return isRoot(grants) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            if (targetColl == null) {
                return hasDbRead(grants, db) ? Verdict.ALLOWED : Verdict.DENIED;
            }
            return hasRead(grants, db, targetColl) ? Verdict.ALLOWED : Verdict.DENIED;
        }

        if (targetColl == null) {
            if (!hasDbRead(grants, db)) {
                return Verdict.DENIED;
            }
        } else if (!hasRead(grants, db, targetColl)) {
            return Verdict.DENIED;
        }

        List<Namespace> reads = new ArrayList<>();
        List<Namespace> writes = new ArrayList<>();
        if (!collectPipeline(pipeline, db, reads, writes, 0)) {
            return Verdict.DENIED;
        }
        return checkNamespaces(grants, reads, writes);
    }

    private Verdict decideBulkWrite(Map<String, Object> doc, String db, List<Grant> grants) {
        if (!"admin".equals(db)) {
            return Verdict.DENIED;
        }
        Object nsInfoRaw = doc.get("nsInfo");
        if (!(nsInfoRaw instanceof List<?> nsInfo)) {
            return Verdict.DENIED;
        }
        for (Object entry : nsInfo) {
            if (!(entry instanceof Map<?, ?> map) || !(map.get("ns") instanceof String ns)) {
                return Verdict.DENIED;
            }
            String[] parts = splitNamespace(ns);
            if (parts == null || !hasWrite(grants, parts[0], parts[1])) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict decideRenameCollection(Map<String, Object> doc, String db, List<Grant> grants) {
        if (!"admin".equals(db)) {
            return Verdict.DENIED;
        }
        String[] from = splitNamespace(commandValue(doc, "renamecollection"));
        String[] to = splitNamespace(doc.get("to"));
        if (from == null || to == null) {
            return Verdict.DENIED;
        }
        if (!hasWrite(grants, from[0], from[1]) || !hasWrite(grants, to[0], to[1])) {
            return Verdict.DENIED;
        }
        return Verdict.ALLOWED;
    }

    private Verdict decideMapReduce(Map<String, Object> doc, String db, List<Grant> grants) {
        Object source = commandValue(doc, "mapreduce");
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
        Object inline = outMap.get("inline");
        if ((inline instanceof Boolean b && b) || (inline instanceof Number n && n.intValue() != 0)) {
            return Verdict.ALLOWED;
        }
        List<Namespace> targets = new ArrayList<>();
        for (String key : List.of("replace", "merge", "reduce", "coll")) {
            if (!outMap.containsKey(key)) {
                continue;
            }
            Namespace target = namespaceFromSpec(outMap.get(key), db);
            if (target == null) {
                return Verdict.DENIED;
            }
            targets.add(target);
        }
        if (targets.isEmpty()) {
            Namespace direct = namespaceFromMap(outMap, db);
            if (direct == null) {
                return Verdict.DENIED;
            }
            targets.add(direct);
        } else if (outMap.get("db") != null) {
            Object outDbRaw = outMap.get("db");
            if (!(outDbRaw instanceof String outDb) || outDb.isEmpty()) {
                return Verdict.DENIED;
            }
            for (int i = 0; i < targets.size(); i++) {
                Namespace t = targets.get(i);
                if (t.dbFromSpec == false) {
                    targets.set(i, new Namespace(outDb, t.coll, true));
                }
            }
        }
        for (Namespace target : targets) {
            if (target.coll == null || !hasWrite(grants, target.db, target.coll)) {
                return Verdict.DENIED;
            }
        }
        return Verdict.ALLOWED;
    }

    private Verdict decideUserWrite(String cmd, Map<String, Object> doc, String db, List<Grant> grants) {
        Object raw = commandValue(doc, cmd);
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

    private Verdict decideUsersInfo(Map<String, Object> doc, String db, List<Grant> grants,
                                    AuthenticatedUser user) {
        if (Boolean.TRUE.equals(doc.get("showCredentials")) && !isRoot(grants)) {
            return Verdict.DENIED;
        }
        Object argument = doc.get("usersInfo");
        List<?> entries = argument instanceof List<?> list ? list
                : List.of(argument == null ? 1 : argument);
        boolean allInScope = false;
        List<String[]> targets = new ArrayList<>();
        for (Object entry : entries) {
            if (entry instanceof Map<?, ?> spec) {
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

    private boolean collectPipeline(Object pipelineObj, String currentDb, List<Namespace> reads,
                                    List<Namespace> writes, int depth) {
        if (depth > MAX_NESTING || !(pipelineObj instanceof List<?> pipeline)) {
            return false;
        }
        for (Object stageObj : pipeline) {
            if (!(stageObj instanceof Map<?, ?> stage) || stage.isEmpty()) {
                return false;
            }
            for (Map.Entry<?, ?> entry : stage.entrySet()) {
                if (!(entry.getKey() instanceof String stageName)) {
                    return false;
                }
                Object value = entry.getValue();
                switch (stageName) {
                    case "$lookup": {
                        if (!(value instanceof Map<?, ?> lookup)) {
                            return false;
                        }
                        if (lookup.containsKey("from")) {
                            Object from = lookup.get("from");
                            if (from instanceof String coll) {
                                if (coll.isEmpty()) {
                                    return false;
                                }
                                reads.add(new Namespace(currentDb, coll, false));
                            } else if (from instanceof Map<?, ?> fromMap) {
                                Namespace ns = namespaceFromMap(fromMap, currentDb);
                                if (ns == null) {
                                    return false;
                                }
                                reads.add(ns);
                            } else {
                                return false;
                            }
                        }
                        if (lookup.containsKey("pipeline")
                                && !collectPipeline(lookup.get("pipeline"), currentDb, reads, writes, depth + 1)) {
                            return false;
                        }
                        break;
                    }
                    case "$graphLookup": {
                        if (!(value instanceof Map<?, ?> graph)) {
                            return false;
                        }
                        Namespace ns = namespaceFromSpec(graph.get("from"), currentDb);
                        if (ns == null) {
                            return false;
                        }
                        reads.add(ns);
                        break;
                    }
                    case "$unionWith": {
                        if (value instanceof String coll) {
                            if (coll.isEmpty()) {
                                return false;
                            }
                            reads.add(new Namespace(currentDb, coll, false));
                        } else if (value instanceof Map<?, ?> union) {
                            Namespace ns = namespaceFromMap(union, currentDb);
                            if (ns == null) {
                                return false;
                            }
                            reads.add(ns);
                            if (union.containsKey("pipeline")
                                    && !collectPipeline(union.get("pipeline"), currentDb, reads, writes, depth + 1)) {
                                return false;
                            }
                        } else {
                            return false;
                        }
                        break;
                    }
                    case "$facet": {
                        if (!(value instanceof Map<?, ?> facet)) {
                            return false;
                        }
                        for (Object sub : facet.values()) {
                            if (!collectPipeline(sub, currentDb, reads, writes, depth + 1)) {
                                return false;
                            }
                        }
                        break;
                    }
                    case "$out": {
                        Namespace ns = namespaceFromSpec(value, currentDb);
                        if (ns == null) {
                            return false;
                        }
                        writes.add(ns);
                        break;
                    }
                    case "$merge": {
                        if (!(value instanceof Map<?, ?> merge)) {
                            return false;
                        }
                        Namespace ns = namespaceFromSpec(merge.get("into"), currentDb);
                        if (ns == null) {
                            return false;
                        }
                        writes.add(ns);
                        break;
                    }
                    default:
                        // unknown stage: leave to the aggregator
                        break;
                }
            }
        }
        return true;
    }

    /** Parses a collection name or a {db, coll} document. */
    private static Namespace namespaceFromSpec(Object spec, String currentDb) {
        if (spec instanceof String coll) {
            if (coll.isEmpty()) {
                return null;
            }
            return new Namespace(currentDb, coll, false);
        }
        if (spec instanceof Map<?, ?> map) {
            return namespaceFromMap(map, currentDb);
        }
        return null;
    }

    private static Namespace namespaceFromMap(Map<?, ?> map, String currentDb) {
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

    private static String collectionArgument(Map<String, Object> doc, String cmd) {
        Object raw = commandValue(doc, cmd);
        if (raw instanceof String s && !s.isEmpty()) {
            return s;
        }
        return null;
    }

    private static Object commandValue(Map<String, Object> doc, String command) {
        if (doc.containsKey(command)) {
            return doc.get(command);
        }
        for (Map.Entry<String, Object> e : doc.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(command)) {
                return e.getValue();
            }
        }
        return null;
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
