package de.caluga.morphium.driver.inmem;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * mongod namespace rules for commands, renamed to #551 part B. Stateless and cheap on the good
 * path; every check is a single pass over short strings.
 */
public final class NamespaceRules {
    public record Refusal(int code, String codeName, String message) {
    }

    public interface Lookup {
        boolean databaseExists(String db);

        boolean collectionExists(String db, String coll);
    }

    private static final Set<String> COLLECTION_COMMANDS = Set.of(
            "insert", "update", "delete", "find", "count", "distinct", "aggregate",
            "findAndModify", "create", "createIndexes", "listIndexes", "dropIndexes", "drop",
            "collStats", "mapReduce", "createView", "collMod", "reIndex", "killCursors",
            "validate");

    private static final Set<String> WRITE_COMMANDS = Set.of(
            "insert", "update", "delete", "findAndModify", "create", "createIndexes");

    private static final Set<String> DB_ONLY_COMMANDS = Set.of(
            "listCollections", "dropDatabase", "ping", "hello", "isMaster", "ismaster",
            "buildInfo", "hostInfo", "connectionStatus", "currentOp", "listDatabases",
            "listCommands", "replSetGetStatus", "whatsmyuri", "getLastError", "logout",
            "endSessions", "refreshSessions", "killSessions", "killAllSessions",
            "killAllSessionsByPattern", "startSession", "commitTransaction", "abortTransaction",
            "getParameter", "setParameter", "serverStatus", "dbHash", "dbStats",
            "getCmdLineOpts", "getLog", "logRotate", "profile", "top", "fsync", "fsyncUnlock",
            "shutdown", "setFeatureCompatibilityVersion", "createUser", "updateUser",
            "dropUser", "usersInfo", "grantRolesToUser", "revokeRolesFromUser", "createRole",
            "updateRole", "dropRole", "rolesInfo", "grantPrivilegesToRole",
            "revokePrivilegesFromRole", "grantRolesToRole", "revokeRolesFromRole",
            "invalidateUserCache", "changeUserPassword", "saslStart", "saslContinue",
            "compact", "convertToCapped", "cloneCollectionAsCapped");

    private static final Set<String> EXISTING_ALLOWED_COMMANDS = Set.of(
            "find", "count", "distinct", "aggregate", "listCollections", "listIndexes",
            "getMore", "killCursors", "dbHash", "validate", "collStats", "dbStats", "explain",
            "drop", "dropDatabase", "dropIndexes", "renameCollection");

    private NamespaceRules() {
    }

    private static Refusal refusal(int code, String message) {
        String codeName;
        switch (code) {
            case 73:
                codeName = "InvalidNamespace";
                break;
            case 20:
                codeName = "IllegalOperation";
                break;
            case 2:
                codeName = "BadValue";
                break;
            case 14:
                codeName = "TypeMismatch";
                break;
            default:
                codeName = "Location" + code;
                break;
        }
        return new Refusal(code, codeName, message);
    }

    private static int utf8Length(String s) {
        int n = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                n++;
            } else if (c < 0x800) {
                n += 2;
            } else if (Character.isHighSurrogate(c)) {
                n += 4;
                i++;
            } else {
                n += 3;
            }
        }
        return n;
    }

    private static boolean hasNul(String s) {
        return s.indexOf('\0') >= 0;
    }

    private static Refusal checkDatabaseLevel1(String db) {
        if (db.isEmpty()) {
            return refusal(73, "Invalid database name: ''");
        }
        if (hasNul(db) || db.indexOf('/') >= 0 || db.indexOf('\\') >= 0
                || db.indexOf(' ') >= 0 || db.indexOf('"') >= 0 || db.indexOf('.') >= 0) {
            return refusal(73, "Invalid database name: '" + db + "'");
        }
        int bytes = utf8Length(db);
        if (bytes > 63) {
            return refusal(73, "db name must be at most 63 characters, found: " + bytes);
        }
        return null;
    }

    private static Refusal checkCollectionLevel1(String db, String coll) {
        if (coll.isEmpty()) {
            return refusal(73, "Invalid namespace specified: " + db + ".");
        }
        if (hasNul(coll)) {
            return refusal(73, "Invalid namespace specified: " + db + "." + coll);
        }
        if (coll.charAt(0) == '.') {
            return refusal(73, "Collection names cannot start with '.': " + coll);
        }
        return null;
    }

    private static Refusal checkCollectionValue(String db, Object value) {
        if (!(value instanceof String coll)) {
            return refusal(73, "Collection name has invalid type " + typeName(value));
        }
        return checkCollectionLevel1(db, coll);
    }

    private static String typeName(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof String) {
            return "string";
        }
        if (value instanceof Integer) {
            return "int";
        }
        if (value instanceof Long) {
            return "long";
        }
        if (value instanceof Double || value instanceof Float) {
            return "double";
        }
        if (value instanceof Boolean) {
            return "bool";
        }
        if (value instanceof Map) {
            return "object";
        }
        if (value instanceof List) {
            return "array";
        }
        return value.getClass().getSimpleName();
    }

    private static boolean isWritableSystemCollection(String db, String coll) {
        if ("system.users".equals(coll) || "system.js".equals(coll)) {
            return true;
        }
        if (coll.startsWith("system.resharding.")) {
            return true;
        }
        if ("admin".equals(db)
                && ("system.roles".equals(coll) || "system.version".equals(coll)
                        || "system.keys".equals(coll))) {
            return true;
        }
        if ("config".equals(db)
                && ("system.sessions".equals(coll) || "system.preimages".equals(coll))) {
            return true;
        }
        return "local".equals(db) && "system.replset".equals(coll);
    }

    private static Refusal checkLevel2(String db, String coll, String command) {
        if (db.indexOf('$') >= 0) {
            return refusal(73, "Invalid namespace specified: " + db + "." + coll);
        }
        if (coll.indexOf('$') >= 0) {
            return refusal(73, "Invalid collection name: " + coll);
        }
        if (coll.startsWith("system.")) {
            if ("system.views".equals(coll) || "system.profile".equals(coll)) {
                if (!"create".equals(command) && !"createIndexes".equals(command)) {
                    return refusal(73, "cannot write to " + db + "." + coll);
                }
            } else if (!isWritableSystemCollection(db, coll)) {
                return refusal(73, "Invalid system namespace: " + db + "." + coll);
            }
        }
        if (utf8Length(db) + 1 + utf8Length(coll) > 255) {
            return refusal(73, "Fully qualified namespace is too long. Namespace: " + db + "." + coll);
        }
        return null;
    }

    private static Refusal checkLevel1CommandName(String db, String command, Object value) {
        if ("aggregate".equals(command)) {
            if (value instanceof Number n) {
                if (n.doubleValue() == 1.0d) {
                    return null;
                }
                return refusal(2, "invalid value for aggregate");
            }
            return checkCollectionValue(db, value);
        }
        if ("bulkWrite".equals(command) || "explain".equals(command)) {
            return null;
        }
        if (COLLECTION_COMMANDS.contains(command)) {
            return checkCollectionValue(db, value);
        }
        return null;
    }

    /** Public level-1 database name check, used by PoppyDB before its own user-db filter. */
    public static Refusal checkDatabaseName(String db) {
        return checkDatabaseLevel1(db);
    }

    /** Public level-1 collection name check, used by PoppyDB startup warnings. */
    public static Refusal checkCollectionName(String db, String coll) {
        return checkCollectionLevel1(db, coll);
    }


    /** Level 1 only (database and plain collection names), for an unauthenticated client. */
    public static Refusal checkCommandLevel1(Map<String, Object> commandDocument) {
        if (commandDocument == null || commandDocument.isEmpty()) {
            return null;
        }
        Map.Entry<String, Object> first = commandDocument.entrySet().iterator().next();
        String command = first.getKey();
        if (command == null || !isKnownCommand(command)) {
            return null;
        }
        Object dbValue = commandDocument.get("$db");
        if (dbValue == null) {
            return refusal(40414, "The '$db' field is required for command: " + command);
        }
        if (!(dbValue instanceof String db)) {
            return refusal(14, "BSON field '$db' is the wrong type '" + typeName(dbValue)
                    + "', expected type 'string'");
        }
        Refusal r = checkDatabaseLevel1(db);
        if (r != null) {
            return r;
        }
        if ("renameCollection".equals(command)) {
            Object source = first.getValue();
            Object target = commandDocument.get("to");
            Refusal sr = source instanceof String s ? checkRenameNamespaceLevel1(s, "source")
                    : refusal(73, "Invalid source namespace: " + source);
            if (sr != null) {
                return sr;
            }
            return target instanceof String t ? checkRenameNamespaceLevel1(t, "target")
                    : refusal(73, "Invalid target namespace: " + target);
        }
        if ("explain".equals(command)) {
            if (valueMap(first.getValue()) != null) {
                java.util.Map<String, Object> inner = new java.util.LinkedHashMap<>(valueMap(first.getValue()));
                inner.putIfAbsent("$db", db);
                return checkCommandLevel1(inner);
            }
            return null;
        }
        if ("getMore".equals(command)) {
            Object collection = commandDocument.get("collection");
            if (collection == null) {
                return null;
            }
            if (!(collection instanceof String coll)) {
                return refusal(73, "Collection name has invalid type " + typeName(collection));
            }
            return checkCollectionLevel1(db, coll);
        }
        if ("bulkWrite".equals(command)) {
            Object nsInfoValue = commandDocument.get("nsInfo");
            if (nsInfoValue instanceof List<?> list) {
                for (Object entry : list) {
                    if (entry instanceof Map<?, ?> map && map.get("ns") instanceof String ns) {
                        int dot = ns.indexOf('.');
                        if (dot <= 0 || dot == ns.length() - 1) {
                            return refusal(73, "Invalid namespace specified: " + ns);
                        }
                        String nsDb = ns.substring(0, dot);
                        String nsColl = ns.substring(dot + 1);
                        r = checkDatabaseLevel1(nsDb);
                        if (r != null) {
                            return r;
                        }
                        r = checkCollectionLevel1(nsDb, nsColl);
                        if (r != null) {
                            return r;
                        }
                    }
                }
            }
            return null;
        }
        Object value = first.getValue();
        r = checkLevel1CommandName(db, command, value);
        if (r != null) {
            return r;
        }
        if ("aggregate".equals(command)) {
            return checkPipelineLevel1(db, commandDocument.get("pipeline"));
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> valueMap(Object value) {
        return value instanceof Map<?, ?> m ? (Map<String, Object>) m : null;
    }

    private static Refusal checkRenameNamespaceLevel1(String ns, String which) {
        int dot = ns.indexOf('.');
        if (dot <= 0 || dot == ns.length() - 1) {
            return refusal(73, "Invalid " + which + " namespace: " + ns);
        }
        String db = ns.substring(0, dot);
        String coll = ns.substring(dot + 1);
        Refusal r = checkDatabaseLevel1(db);
        if (r != null) {
            return refusal(73, r.message());
        }
        r = checkCollectionLevel1(db, coll);
        if (r != null) {
            return refusal(73, r.message());
        }
        return null;
    }

    private static Refusal checkPipelineLevel1(String db, Object pipelineValue) {
        if (!(pipelineValue instanceof List<?> pipeline)) {
            return null;
        }
        for (Object stageValue : pipeline) {
            if (!(stageValue instanceof Map<?, ?> stage)) {
                continue;
            }
            for (Map.Entry<?, ?> entry : stage.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    continue;
                }
                Object value = entry.getValue();
                if ("$out".equals(name)) {
                    if (value instanceof String coll) {
                        Refusal r = checkCollectionLevel1(db, coll);
                        if (r != null) {
                            return refusal(73, "Invalid $out target namespace, " + db + "." + coll);
                        }
                    } else if (value instanceof Map<?, ?> map) {
                        String tdb = map.get("db") instanceof String s ? s : db;
                        Object tcoll = map.get("coll");
                        Refusal r = checkDatabaseLevel1(tdb);
                        if (r == null && tcoll instanceof String s) {
                            r = checkCollectionLevel1(tdb, s);
                        } else if (!(tcoll instanceof String)) {
                            r = refusal(73, "Invalid $out target namespace, " + tdb);
                        }
                        if (r != null) {
                            return refusal(73, "Invalid $out target namespace, " + tdb + "."
                                    + (tcoll == null ? "" : tcoll));
                        }
                    }
                } else if ("$merge".equals(name)) {
                    if (value instanceof Map<?, ?> map) {
                        Object into = map.get("into");
                        if (into instanceof String s) {
                            if (s.isEmpty()) {
                                return refusal(5786800, "$merge 'into' field cannot be an empty string");
                            }
                            Refusal r = checkCollectionLevel1(db, s);
                            if (r != null) {
                                return refusal(73, r.message());
                            }
                        } else if (into instanceof Map<?, ?> imap) {
                            String tdb = imap.get("db") instanceof String s ? s : db;
                            Object tcoll = imap.get("coll");
                            Refusal r = checkDatabaseLevel1(tdb);
                            if (r != null) {
                                return refusal(73, r.message());
                            }
                            if (tcoll instanceof String s) {
                                r = checkCollectionLevel1(tdb, s);
                                if (r != null) {
                                    return refusal(73, r.message());
                                }
                            } else {
                                return refusal(73, "Invalid $merge target namespace, " + tdb);
                            }
                        }
                    }
                } else if ("$lookup".equals(name) || "$graphLookup".equals(name)) {
                    if (value instanceof Map<?, ?> map) {
                        Refusal r = checkLookupFrom(db, map.get("from"), "invalid " + name + " namespace");
                        if (r != null) {
                            return r;
                        }
                        r = checkPipelineLevel1(db, map.get("pipeline"));
                        if (r != null) {
                            return r;
                        }
                    }
                } else if ("$unionWith".equals(name)) {
                    if (value instanceof String coll) {
                        Refusal r = checkCollectionLevel1(db, coll);
                        if (r != null) {
                            return r;
                        }
                    } else if (value instanceof Map<?, ?> map) {
                        if (map.get("coll") instanceof String coll) {
                            Refusal r = checkCollectionLevel1(db, coll);
                            if (r != null) {
                                return r;
                            }
                        } else if (map.containsKey("coll")) {
                            return refusal(73, "Collection name has invalid type "
                                    + typeName(map.get("coll")));
                        }
                        Refusal r = checkPipelineLevel1(db, map.get("pipeline"));
                        if (r != null) {
                            return r;
                        }
                    }
                } else if ("$facet".equals(name) && value instanceof Map<?, ?> facets) {
                    for (Object sub : facets.values()) {
                        Refusal r = checkPipelineLevel1(db, sub);
                        if (r != null) {
                            return r;
                        }
                    }
                }
            }
        }
        return null;
    }

    public static Refusal checkCommand(Map<String, Object> commandDocument) {
        return checkCommand(commandDocument, null);
    }

    public static Refusal checkCommand(Map<String, Object> commandDocument, Lookup lookup) {
        if (commandDocument == null || commandDocument.isEmpty()) {
            return null;
        }
        Map.Entry<String, Object> first = commandDocument.entrySet().iterator().next();
        String command = first.getKey();
        if (command == null || !isKnownCommand(command)) {
            return null;
        }
        Object dbValue = commandDocument.get("$db");
        if (dbValue == null) {
            return refusal(40414, "The '$db' field is required for command: " + command);
        }
        if (!(dbValue instanceof String db)) {
            return refusal(14, "BSON field '$db' is the wrong type '" + typeName(dbValue)
                    + "', expected type 'string'");
        }
        Refusal base = checkKnownCommand(command, first.getValue(), db, commandDocument, lookup);
        if (base == null) {
            return null;
        }
        if (lookup != null) {
            Refusal accepted = checkExisting(command, first.getValue(), db, commandDocument,
                    base, lookup);
            if (accepted == null) {
                return null;
            }
        }
        return base;
    }

    private static boolean isKnownCommand(String command) {
        return COLLECTION_COMMANDS.contains(command) || WRITE_COMMANDS.contains(command)
                || DB_ONLY_COMMANDS.contains(command) || "bulkWrite".equals(command)
                || "explain".equals(command) || "getMore".equals(command)
                || "renameCollection".equals(command) || "saslStart".equals(command)
                || "saslContinue".equals(command);
    }

    private static Refusal checkKnownCommand(String command, Object value, String db,
            Map<String, Object> commandDocument, Lookup lookup) {
        Refusal dbRefusal = checkDatabaseLevel1(db);
        if (dbRefusal != null) {
            return dbRefusal;
        }
        if ("renameCollection".equals(command)) {
            return checkRename(value, commandDocument.get("to"), lookup);
        }
        if ("explain".equals(command)) {
            return checkExplain(db, value);
        }
        if ("getMore".equals(command)) {
            Object collection = commandDocument.get("collection");
            if (collection == null) {
                return null;
            }
            if (!(collection instanceof String coll)) {
                return refusal(73, "Collection name has invalid type " + typeName(collection));
            }
            return checkCollectionLevel1(db, coll);
        }
        if ("bulkWrite".equals(command)) {
            Refusal r = checkBulkWrite(db, commandDocument);
            if (r != null) {
                return r;
            }
            return null;
        }
        Refusal valueRefusal = checkLevel1CommandName(db, command, value);
        if (valueRefusal != null) {
            return valueRefusal;
        }
        if (value instanceof String coll) {
            if (WRITE_COMMANDS.contains(command)) {
                Refusal r = checkLevel2(db, coll, command);
                if (r != null) {
                    return r;
                }
            } else if (("find".equals(command) || "distinct".equals(command))
                    && coll.indexOf('$') >= 0) {
                return refusal(73, "Invalid collection name: " + coll);
            } else if ("drop".equals(command) && "system.users".equals(coll)) {
                return refusal(20, "cannot drop system collection " + db + "." + coll);
            }
            if ("mapReduce".equals(command)) {
                Refusal r = checkMapReduceOut(db, commandDocument.get("out"));
                if (r != null) {
                    return r;
                }
            }
        } else if ("aggregate".equals(command) && value instanceof Number n
                && n.doubleValue() == 1.0d) {
            Refusal r = checkPipeline(db, commandDocument.get("pipeline"), false);
            if (r != null) {
                return r;
            }
        }
        if ("aggregate".equals(command) && value instanceof String) {
            Refusal r = checkPipeline(db, commandDocument.get("pipeline"), false);
            if (r != null) {
                return r;
            }
        }
        return null;
    }

    private static Refusal checkBulkWrite(String db, Map<String, Object> commandDocument) {
        if (db.indexOf('$') >= 0) {
            return refusal(73, "Invalid namespace specified: " + db);
        }
        Object nsInfoValue = commandDocument.get("nsInfo");
        if (nsInfoValue instanceof List<?> list) {
            for (Object entry : list) {
                if (entry instanceof Map<?, ?> map) {
                    Object nsValue = map.get("ns");
                    if (nsValue instanceof String ns) {
                        Refusal r = checkFullWriteNamespace(ns, "bulkWrite");
                        if (r != null) {
                            return r;
                        }
                    }
                }
            }
        }
        return null;
    }

    private static Refusal checkFullWriteNamespace(String ns, String command) {
        int dot = ns.indexOf('.');
        if (dot <= 0 || dot == ns.length() - 1) {
            return refusal(73, "Invalid namespace specified: " + ns);
        }
        String db = ns.substring(0, dot);
        String coll = ns.substring(dot + 1);
        Refusal r = checkDatabaseLevel1(db);
        if (r != null) {
            return r;
        }
        r = checkCollectionLevel1(db, coll);
        if (r != null) {
            return r;
        }
        return checkLevel2(db, coll, command);
    }

    private static Refusal checkExplain(String db, Object value) {
        if (!(value instanceof Map<?, ?> inner)) {
            return null;
        }
        if (inner.isEmpty()) {
            return null;
        }
        Map.Entry<?, ?> first = inner.entrySet().iterator().next();
        if (!(first.getKey() instanceof String innerCommand)) {
            return null;
        }
        if (!isKnownCommand(innerCommand)) {
            return null;
        }
        Object innerValue = first.getValue();
        Refusal r = checkLevel1CommandName(db, innerCommand, innerValue);
        if (r != null) {
            return r;
        }
        if (innerValue instanceof String coll) {
            if (("find".equals(innerCommand) || "distinct".equals(innerCommand))
                    && coll.indexOf('$') >= 0) {
                return refusal(73, "Invalid collection name: " + coll);
            }
            if ("aggregate".equals(innerCommand)) {
                return checkPipelineLevel1(db, inner.get("pipeline"));
            }
        } else if ("aggregate".equals(innerCommand) && innerValue instanceof Number n
                && n.doubleValue() == 1.0d) {
            return checkPipelineLevel1(db, inner.get("pipeline"));
        }
        return null;
    }

    private static Refusal checkMapReduceOut(String db, Object out) {
        if (out == null) {
            return null;
        }
        if (out instanceof String coll) {
            return checkMapReduceTarget(db, coll, false);
        }
        if (out instanceof Map<?, ?> map) {
            if (map.containsKey("inline")) {
                return null;
            }
            String targetDb = db;
            if (map.get("db") instanceof String s) {
                targetDb = s;
            }
            Object target = map.get("reduce");
            if (target == null) {
                target = map.get("merge");
            }
            if (target instanceof String coll) {
                return checkMapReduceTarget(targetDb, coll, true);
            }
        }
        return null;
    }

    private static Refusal checkMapReduceTarget(String db, String coll, boolean mapForm) {
        if (coll.isEmpty()) {
            return refusal(73, "Invalid namespace specified: " + db + ".");
        }
        if (hasNul(coll)) {
            return refusal(73, "Invalid namespace specified: " + db + "." + coll);
        }
        if (coll.charAt(0) == '.') {
            return refusal(73, "Collection names cannot start with '.': " + coll);
        }
        if (db.indexOf('$') >= 0) {
            return refusal(73, "Invalid namespace specified: " + db + "." + coll);
        }
        if (coll.indexOf('$') >= 0) {
            return refusal(20, "Invalid collection name: " + coll);
        }
        if (coll.startsWith("system.")) {
            if (mapForm) {
                return refusal(31319, "Invalid system namespace: " + db + "." + coll);
            }
            return refusal(17385, "Can't $out to special collection: " + coll);
        }
        if (utf8Length(db) + 1 + utf8Length(coll) > 255) {
            return refusal(20, "Fully qualified namespace is too long. Namespace: " + db + "." + coll);
        }
        return null;
    }

    private static Refusal checkRename(Object sourceValue, Object targetValue, Lookup lookup) {
        if (!(sourceValue instanceof String source)) {
            return refusal(73, "Invalid source namespace: " + sourceValue);
        }
        if (!(targetValue instanceof String target)) {
            return refusal(73, "Invalid target namespace: " + targetValue);
        }
        Refusal sourceRefusal = checkRenameNamespace(source, "source");
        Refusal targetRefusal = checkRenameNamespace(target, "target");
        if (targetRefusal == null && sourceRefusal == null) {
            return null;
        }
        if (lookup != null && sourceRefusal != null && targetRefusal == null) {
            int dot = source.indexOf('.');
            if (dot > 0 && dot < source.length() - 1) {
                String db = source.substring(0, dot);
                String coll = source.substring(dot + 1);
                if (lookup.databaseExists(db) && lookup.collectionExists(db, coll)) {
                    return null;
                }
            }
        }
        return sourceRefusal != null ? sourceRefusal : targetRefusal;
    }

    private static Refusal checkRenameNamespace(String ns, String which) {
        int dot = ns.indexOf('.');
        if (dot <= 0 || dot == ns.length() - 1) {
            return refusal(73, "Invalid " + which + " namespace: " + ns);
        }
        String db = ns.substring(0, dot);
        String coll = ns.substring(dot + 1);
        Refusal r = checkDatabaseLevel1(db);
        if (r != null) {
            return refusal(73, r.message());
        }
        r = checkCollectionLevel1(db, coll);
        if (r != null) {
            return refusal(73, r.message());
        }
        if (db.indexOf('$') >= 0) {
            return refusal(20, "error with " + which + " namespace: Invalid database name: '"
                    + db + "'");
        }
        if (coll.indexOf('$') >= 0) {
            return refusal(20, "error with " + which + " namespace: Invalid collection name: "
                    + coll);
        }
        if (coll.startsWith("system.")) {
            return refusal(20, "error with " + which
                    + " namespace: Invalid system namespace: " + db + "." + coll);
        }
        if (utf8Length(db) + 1 + utf8Length(coll) > 255) {
            return refusal(20, "error with " + which
                    + " namespace: Fully qualified namespace is too long. Namespace: " + ns);
        }
        return null;
    }

    private static Refusal checkPipeline(String db, Object pipelineValue, boolean explainMode) {
        if (!(pipelineValue instanceof List<?> pipeline)) {
            return null;
        }
        for (Object stageValue : pipeline) {
            if (!(stageValue instanceof Map<?, ?> stage)) {
                continue;
            }
            for (Map.Entry<?, ?> entry : stage.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    continue;
                }
                Object value = entry.getValue();
                switch (name) {
                    case "$out":
                        if (!explainMode) {
                            Refusal r = checkOutTarget(db, value);
                            if (r != null) {
                                return r;
                            }
                        }
                        break;
                    case "$merge":
                        if (!explainMode) {
                            Refusal r = checkMergeTarget(db, value);
                            if (r != null) {
                                return r;
                            }
                        }
                        break;
                    case "$lookup":
                        if (value instanceof Map<?, ?> map) {
                            Refusal r = checkLookupFrom(db, map.get("from"), "invalid $lookup namespace");
                            if (r != null) {
                                return r;
                            }
                            r = checkPipeline(db, map.get("pipeline"), explainMode);
                            if (r != null) {
                                return r;
                            }
                        }
                        break;
                    case "$graphLookup":
                        if (value instanceof Map<?, ?> map) {
                            Refusal r = checkLookupFrom(db, map.get("from"),
                                    "invalid $graphLookup namespace");
                            if (r != null) {
                                return r;
                            }
                            r = checkPipeline(db, map.get("pipeline"), explainMode);
                            if (r != null) {
                                return r;
                            }
                        }
                        break;
                    case "$unionWith":
                        if (value instanceof String coll) {
                            Refusal r = checkCollectionLevel1(db, coll);
                            if (r != null) {
                                return r;
                            }
                        } else if (value instanceof Map<?, ?> map) {
                            if (map.containsKey("coll")) {
                                Refusal r = checkCollectionLevel1(db,
                                        map.get("coll") instanceof String s ? s : "");
                                if (r != null) {
                                    return r;
                                }
                            }
                            Refusal r = checkPipeline(db, map.get("pipeline"), explainMode);
                            if (r != null) {
                                return r;
                            }
                        }
                        break;
                    case "$facet":
                        if (value instanceof Map<?, ?> facets) {
                            for (Object sub : facets.values()) {
                                Refusal r = checkPipeline(db, sub, explainMode);
                                if (r != null) {
                                    return r;
                                }
                            }
                        }
                        break;
                    default:
                        break;
                }
            }
        }
        return null;
    }

    private static Refusal checkLookupFrom(String db, Object from, String prefix) {
        if (from == null) {
            return null;
        }
        if (!(from instanceof String coll)) {
            return refusal(73, prefix + ": " + db);
        }
        if (coll.isEmpty()) {
            return refusal(73, prefix + ": " + db);
        }
        if (hasNul(coll)) {
            return refusal(73, prefix + ": " + db + "." + coll);
        }
        if (coll.charAt(0) == '.') {
            return refusal(73, "Collection names cannot start with '.': " + coll);
        }
        return null;
    }

    private static Refusal checkOutTarget(String db, Object value) {
        if (value instanceof String coll) {
            if (coll.isEmpty()) {
                return refusal(73, "Invalid $out target namespace, " + db);
            }
            if (hasNul(coll) || coll.charAt(0) == '.') {
                return refusal(73, "Invalid $out target namespace, " + db + "." + coll);
            }
            if (coll.indexOf('$') >= 0) {
                return refusal(20, "Invalid collection name: " + coll);
            }
            if (db.indexOf('$') >= 0) {
                return refusal(73, "Invalid $out target namespace, " + db + "." + coll);
            }
            if (coll.startsWith("system.")) {
                return refusal(17385, "Can't $out to special collection: " + coll);
            }
            if (utf8Length(db) + 1 + utf8Length(coll) > 255) {
                return refusal(20, "Fully qualified namespace is too long. Namespace: "
                        + db + "." + coll);
            }
            return null;
        }
        if (!(value instanceof Map<?, ?> map)) {
            return refusal(73, "Invalid $out target namespace, " + db);
        }
        Object dbValue = map.get("db");
        Object collValue = map.get("coll");
        String targetDb = dbValue == null ? db : (dbValue instanceof String s ? s : null);
        String targetColl = collValue instanceof String s ? s : null;
        if (targetDb == null) {
            return refusal(73, "Invalid $out target namespace, " + dbValue + "." + collValue);
        }
        Refusal dbRefusal = checkDatabaseLevel1(targetDb);
        if (collValue == null) {
            // The aggregator reports a missing $out.coll itself; only a bad db is a namespace error here.
            if (dbRefusal != null) {
                return refusal(73, "Invalid $out target namespace, " + targetDb);
            }
            return null;
        }
        if (targetColl == null || targetColl.isEmpty()) {
            return refusal(73, "Invalid $out target namespace, " + targetDb + "."
                    + (targetColl == null ? String.valueOf(collValue) : targetColl));
        }
        if (dbRefusal != null) {
            return refusal(73, "Invalid $out target namespace, " + targetDb + "." + targetColl);
        }
        Refusal collRefusal = checkCollectionLevel1(targetDb, targetColl);
        if (collRefusal != null) {
            return refusal(73, "Invalid $out target namespace, " + targetDb + "." + targetColl);
        }
        if (targetColl.indexOf('$') >= 0) {
            return refusal(20, "Invalid collection name: " + targetColl);
        }
        if (targetDb.indexOf('$') >= 0) {
            return refusal(73, "Invalid $out target namespace, " + targetDb + "." + targetColl);
        }
        if (targetColl.startsWith("system.")) {
            return refusal(17385, "Can't $out to special collection: " + targetColl);
        }
        if (utf8Length(targetDb) + 1 + utf8Length(targetColl) > 255) {
            return refusal(20, "Fully qualified namespace is too long. Namespace: "
                    + targetDb + "." + targetColl);
        }
        return null;
    }

    private static Refusal checkMergeTarget(String db, Object value) {
        if (!(value instanceof Map<?, ?> map)) {
            return refusal(73, "Invalid $merge target namespace, " + db);
        }
        Object into = map.get("into");
        String targetDb = db;
        String targetColl;
        if (into instanceof String s) {
            if (s.isEmpty()) {
                return refusal(5786800, "$merge 'into' field cannot be an empty string");
            }
            targetColl = s;
        } else if (into instanceof Map<?, ?> intoMap) {
            Object dbValue = intoMap.get("db");
            if (dbValue != null) {
                if (!(dbValue instanceof String s)) {
                    return refusal(73, "Invalid $merge target namespace, " + db);
                }
                targetDb = s;
            }
            Object collValue = intoMap.get("coll");
            if (!(collValue instanceof String s)) {
                return refusal(73, "Invalid $merge target namespace, " + targetDb);
            }
            targetColl = s;
        } else {
            return refusal(73, "Invalid $merge target namespace, " + db);
        }
        Refusal dbRefusal = checkDatabaseLevel1(targetDb);
        if (dbRefusal != null) {
            return refusal(73, dbRefusal.message());
        }
        Refusal collRefusal = checkCollectionLevel1(targetDb, targetColl);
        if (collRefusal != null) {
            return refusal(73, collRefusal.message());
        }
        if (targetDb.indexOf('$') >= 0 || targetColl.indexOf('$') >= 0) {
            return refusal(73, "Invalid collection name: " + targetColl);
        }
        if (targetColl.startsWith("system.")) {
            return refusal(31319, "Invalid system namespace: " + targetDb + "." + targetColl);
        }
        if (utf8Length(targetDb) + 1 + utf8Length(targetColl) > 255) {
            return refusal(73, "Fully qualified namespace is too long. Namespace: "
                    + targetDb + "." + targetColl);
        }
        return null;
    }

    private static boolean pipelineHasWriteStage(Object pipelineValue) {
        if (!(pipelineValue instanceof List<?> pipeline)) {
            return false;
        }
        for (Object stageValue : pipeline) {
            if (!(stageValue instanceof Map<?, ?> stage)) {
                continue;
            }
            for (Map.Entry<?, ?> entry : stage.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    continue;
                }
                if ("$out".equals(name) || "$merge".equals(name)) {
                    return true;
                }
                Object value = entry.getValue();
                if ("$lookup".equals(name) && value instanceof Map<?, ?> map
                        && pipelineHasWriteStage(map.get("pipeline"))) {
                    return true;
                }
                if ("$unionWith".equals(name) && value instanceof Map<?, ?> map
                        && pipelineHasWriteStage(map.get("pipeline"))) {
                    return true;
                }
                if ("$facet".equals(name) && value instanceof Map<?, ?> facets) {
                    for (Object sub : facets.values()) {
                        if (pipelineHasWriteStage(sub)) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    private static Refusal checkExisting(String command, Object value, String db,
            Map<String, Object> commandDocument, Refusal original, Lookup lookup) {
        if (!EXISTING_ALLOWED_COMMANDS.contains(command)) {
            return original;
        }
        if ("renameCollection".equals(command)) {
            // Handled inside checkRename with the lookup.
            return original;
        }
        if (original.code() != 73) {
            return original;
        }
        if ("explain".equals(command)) {
            if (!(value instanceof Map<?, ?> inner) || inner.isEmpty()) {
                return original;
            }
            Map.Entry<?, ?> first = inner.entrySet().iterator().next();
            if (!(first.getKey() instanceof String innerCommand)
                    || !EXISTING_ALLOWED_COMMANDS.contains(innerCommand)
                    || "renameCollection".equals(innerCommand)) {
                return original;
            }
            Object innerValue = first.getValue();
            if (!namespaceExists(db, innerValue, innerCommand, inner, lookup)) {
                return original;
            }
            return null;
        }
        if ("aggregate".equals(command)
                && pipelineHasWriteStage(commandDocument.get("pipeline"))) {
            return original;
        }
        if ("getMore".equals(command)) {
            Object collValue = commandDocument.get("collection");
            if (!namespaceExists(db, collValue, command, commandDocument, lookup)) {
                return original;
            }
            return null;
        }
        if (!namespaceExists(db, value, command, commandDocument, lookup)) {
            return original;
        }
        if ("aggregate".equals(command)
                && !pipelineTargetsExist(db, commandDocument.get("pipeline"), lookup)) {
            return original;
        }
        return null;
    }

    private static boolean namespaceExists(String db, Object value, String command,
            Map<?, ?> commandDocument, Lookup lookup) {
        Refusal dbRefusal = checkDatabaseLevel1(db);
        if (dbRefusal != null && !lookup.databaseExists(db)) {
            return false;
        }
        if (value instanceof String coll) {
            Refusal collRefusal = checkCollectionLevel1(db, coll);
            if (collRefusal != null && !lookup.collectionExists(db, coll)) {
                return false;
            }
            if ("find".equals(command) || "distinct".equals(command)) {
                if (coll.indexOf('$') >= 0 && !lookup.collectionExists(db, coll)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean pipelineTargetsExist(String db, Object pipelineValue, Lookup lookup) {
        if (!(pipelineValue instanceof List<?> pipeline)) {
            return true;
        }
        for (Object stageValue : pipeline) {
            if (!(stageValue instanceof Map<?, ?> stage)) {
                continue;
            }
            for (Map.Entry<?, ?> entry : stage.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    continue;
                }
                Object value = entry.getValue();
                if ("$lookup".equals(name) || "$graphLookup".equals(name)) {
                    if (value instanceof Map<?, ?> map) {
                        Object from = map.get("from");
                        if (from instanceof String coll && !targetExists(db, coll, lookup)) {
                            return false;
                        }
                        if (!pipelineTargetsExist(db, map.get("pipeline"), lookup)) {
                            return false;
                        }
                    }
                } else if ("$unionWith".equals(name)) {
                    if (value instanceof String coll && !targetExists(db, coll, lookup)) {
                        return false;
                    }
                    if (value instanceof Map<?, ?> map) {
                        Object coll = map.get("coll");
                        if (coll instanceof String s && !targetExists(db, s, lookup)) {
                            return false;
                        }
                        if (!pipelineTargetsExist(db, map.get("pipeline"), lookup)) {
                            return false;
                        }
                    }
                } else if ("$facet".equals(name) && value instanceof Map<?, ?> facets) {
                    for (Object sub : facets.values()) {
                        if (!pipelineTargetsExist(db, sub, lookup)) {
                            return false;
                        }
                    }
                }
            }
        }
        return true;
    }

    private static boolean targetExists(String db, String coll, Lookup lookup) {
        Refusal dbRefusal = checkDatabaseLevel1(db);
        if (dbRefusal != null && !lookup.databaseExists(db)) {
            return false;
        }
        Refusal collRefusal = checkCollectionLevel1(db, coll);
        if (collRefusal != null && !lookup.collectionExists(db, coll)) {
            return false;
        }
        return true;
    }

    public static Refusal checkAggregation(String db, String sourceCollection,
            List<Map<String, Object>> pipeline, Lookup lookup) {
        java.util.Map<String, Object> command = new java.util.LinkedHashMap<>();
        command.put("aggregate", sourceCollection == null ? Integer.valueOf(1) : sourceCollection);
        command.put("pipeline", pipeline);
        command.put("$db", db);
        return checkCommand(command, lookup);
    }

    public static Refusal checkWatch(String db, String collection, Lookup lookup) {
        java.util.Map<String, Object> command = new java.util.LinkedHashMap<>();
        command.put("watch", collection == null ? "" : collection);
        command.put("$db", db);
        Refusal r = checkDatabaseLevel1(db);
        if (r != null) {
            if (lookup != null && lookup.databaseExists(db)
                    && (collection == null || checkCollectionLevel1(db, collection) == null
                            || lookup.collectionExists(db, collection))) {
                return null;
            }
            return r;
        }
        if (collection == null || collection.isEmpty()) {
            return null;
        }
        r = checkCollectionLevel1(db, collection);
        if (r != null && lookup != null && lookup.collectionExists(db, collection)) {
            return null;
        }
        return r;
    }

    public static Refusal checkWriteTarget(String db, String collection) {
        Refusal dbRefusal = checkDatabaseLevel1(db);
        if (dbRefusal != null) {
            return dbRefusal;
        }
        Refusal collRefusal = checkCollectionLevel1(db, collection);
        if (collRefusal != null) {
            return collRefusal;
        }
        return checkLevel2(db, collection, "insert");
    }
}
