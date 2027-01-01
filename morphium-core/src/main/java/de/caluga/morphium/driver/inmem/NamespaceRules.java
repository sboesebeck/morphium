package de.caluga.morphium.driver.inmem;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Namespace validation for Morphium's in-memory and PoppyDB server implementations, modelled
 * after the namespace rules mongod applies before executing a command.
 *
 * <p>Two rule levels exist. Level 1 validates the required {@code $db} field and the plain
 * database and collection names: a database name must not be empty, contain NUL, {@code /},
 * {@code \}, a space, a double quote or a dot, and must be at most 63 UTF-8 bytes; a collection
 * name must not be empty, contain NUL or start with a dot. Level 1 is what an unauthenticated
 * client sees (see {@link #checkCommandLevel1(Map)}), so it does not consult storage and does
 * not enforce the level-2 rules.
 *
 * <p>Level 2 adds the rules that depend on more than the plain name: no {@code $} in a database
 * name or in a collection name written by a write command, {@code $} in the collection name of
 * {@code find}/{@code distinct}, the {@code system.*} collection protection (with the small set
 * of collections mongod itself may write), and the 255-byte limit for a fully qualified
 * namespace. Pipeline stages additionally validate their target namespaces: {@code $out} and
 * {@code $merge} targets, {@code $lookup}/{@code $graphLookup} sources, {@code $unionWith}
 * sources and nested pipelines ({@code $facet}, {@code $lookup}, {@code $unionWith}) up to the
 * maximum nesting depth mongod accepts. Wrong-typed stage values are rejected with mongod's
 * own type or parse error codes instead of being treated as namespace violations.
 *
 * <p>A name-rule violation (a level-1 database or collection name, plus the {@code $} rule for
 * {@code find}/{@code distinct}) can be excused only for a read on an existing namespace: the
 * command must be one of the read/drop commands allowed on existing namespaces
 * (see {@code EXISTING_ALLOWED_COMMANDS}), must not write or create anything, and the value
 * must be a String naming exactly a database or collection that already exists according to
 * the supplied {@link Lookup}. Wrong types, missing fields, {@code system.*} protections and
 * write targets are never excused. Renaming may excuse only a name violation of its source;
 * a {@code system.*} source is always refused, even when it exists.
 *
 * <p>All methods are stateless and safe to call before authentication. The checker is
 * iterative or depth-limited so deep command documents cannot overflow the stack.
 */
public final class NamespaceRules {
    public record Refusal(int code, String codeName, String message) {
    }

    public interface Lookup {
        boolean databaseExists(String db);

        boolean collectionExists(String db, String coll);
    }

    private static final int MAX_NESTING_DEPTH = 100;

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
            case 9:
                codeName = "FailedToParse";
                break;
            case 14:
                codeName = "TypeMismatch";
                break;
            case 72:
                codeName = "InvalidOptions";
                break;
            case 40414:
                codeName = "IDLFailedToParse";
                break;
            default:
                codeName = "Location" + code;
                break;
        }
        return new Refusal(code, codeName, message);
    }

    private static final class Context {
        final Lookup lookup;
        final boolean full;
        final String command;
        final boolean writeStage;

        Context(Lookup lookup, boolean full, String command, boolean writeStage) {
            this.lookup = lookup;
            this.full = full;
            this.command = command;
            this.writeStage = writeStage;
        }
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

    private static boolean isNormalSystemCollection(String db, String coll) {
        return isWritableSystemCollection(db, coll)
                || "system.views".equals(coll) || "system.profile".equals(coll);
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

    private static boolean canExcuseExisting(Context ctx) {
        if (ctx.lookup == null) {
            return false;
        }
        if (!EXISTING_ALLOWED_COMMANDS.contains(ctx.command)) {
            return false;
        }
        if (WRITE_COMMANDS.contains(ctx.command)) {
            return false;
        }
        if ("renameCollection".equals(ctx.command)) {
            return false;
        }
        return !"aggregate".equals(ctx.command) || !ctx.writeStage;
    }

    private static Refusal databaseNameRefusal(Context ctx, String db) {
        Refusal r = checkDatabaseLevel1(db);
        if (r != null && canExcuseExisting(ctx) && ctx.lookup.databaseExists(db)) {
            return null;
        }
        return r;
    }

    private static Refusal collectionNameRefusal(Context ctx, String db, String coll) {
        Refusal r = checkCollectionLevel1(db, coll);
        if (r != null && canExcuseExisting(ctx) && ctx.lookup.collectionExists(db, coll)) {
            return null;
        }
        return r;
    }

    private static Refusal collectionRuleRefusal(Context ctx, String db, String coll, Refusal r) {
        if (r != null && canExcuseExisting(ctx) && ctx.lookup.collectionExists(db, coll)) {
            return null;
        }
        return r;
    }

    private static Refusal checkLevel1CommandName(Context ctx, String db, String command, Object value) {
        if ("aggregate".equals(command)) {
            if (value instanceof Number n) {
                if (n.doubleValue() == 1.0d) {
                    return null;
                }
                return refusal(2, "invalid value for aggregate");
            }
            if (value instanceof String coll) {
                return collectionNameRefusal(ctx, db, coll);
            }
            return checkCollectionValue(db, value);
        }
        if ("bulkWrite".equals(command) || "explain".equals(command)) {
            return null;
        }
        if (COLLECTION_COMMANDS.contains(command)) {
            if (!(value instanceof String coll)) {
                return checkCollectionValue(db, value);
            }
            return collectionNameRefusal(ctx, db, coll);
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

    /** Database name a restored or replicated namespace must satisfy to stay writable. */
    public static Refusal checkRestoredDatabase(String db) {
        Refusal r = checkDatabaseLevel1(db);
        if (r != null) {
            return r;
        }
        if (db.indexOf('$') >= 0) {
            return refusal(73, "Invalid namespace specified: " + db);
        }
        return null;
    }

    /** Collection name a restored or replicated namespace must satisfy to stay writable. */
    public static Refusal checkRestoredCollection(String db, String coll) {
        Refusal r = checkCollectionLevel1(db, coll);
        if (r != null) {
            return r;
        }
        if (coll.indexOf('$') >= 0) {
            return refusal(73, "Invalid collection name: " + coll);
        }
        if (coll.startsWith("system.") && !isNormalSystemCollection(db, coll)) {
            return refusal(73, "Invalid system namespace: " + db + "." + coll);
        }
        if (utf8Length(db) + 1 + utf8Length(coll) > 255) {
            return refusal(73, "Fully qualified namespace is too long. Namespace: " + db + "." + coll);
        }
        return null;
    }

    /** Level 1 only (database and plain collection names), for an unauthenticated client. */
    public static Refusal checkCommandLevel1(Map<String, Object> commandDocument) {
        return checkCommandInternal(commandDocument, null, false);
    }

    public static Refusal checkCommand(Map<String, Object> commandDocument) {
        return checkCommandInternal(commandDocument, null, true);
    }

    public static Refusal checkCommand(Map<String, Object> commandDocument, Lookup lookup) {
        return checkCommandInternal(commandDocument, lookup, true);
    }

    private static Refusal checkCommandInternal(Map<String, Object> commandDocument, Lookup lookup,
            boolean full) {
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
        boolean writeStage = "aggregate".equals(command)
                && pipelineHasWriteStage(commandDocument.get("pipeline"));
        Context ctx = new Context(lookup, full, command, writeStage);
        Refusal dbRefusal = databaseNameRefusal(ctx, db);
        if (dbRefusal != null) {
            return dbRefusal;
        }
        if ("renameCollection".equals(command)) {
            return checkRename(first.getValue(), commandDocument.get("to"), lookup, full);
        }
        if ("explain".equals(command)) {
            return checkExplain(db, first.getValue(), lookup, full);
        }
        if ("getMore".equals(command)) {
            if (!commandDocument.containsKey("collection")) {
                return refusal(40414, "BSON field 'getMore.collection' is missing but a required field");
            }
            Object collection = commandDocument.get("collection");
            if (!(collection instanceof String coll)) {
                return refusal(14, "BSON field 'getMore.collection' is the wrong type '"
                        + typeName(collection) + "', expected type 'string'");
            }
            return collectionNameRefusal(ctx, db, coll);
        }
        if ("bulkWrite".equals(command)) {
            return full ? checkBulkWrite(db, commandDocument)
                    : checkBulkWriteLevel1(db, commandDocument);
        }
        Refusal valueRefusal = checkLevel1CommandName(ctx, db, command, first.getValue());
        if (valueRefusal != null) {
            return valueRefusal;
        }
        Object value = first.getValue();
        if (value instanceof String coll) {
            if (!full && "aggregate".equals(command)) {
                return checkPipeline(db, commandDocument.get("pipeline"), ctx, 0);
            }
            if (WRITE_COMMANDS.contains(command)) {
                Refusal r = checkLevel2(db, coll, command);
                if (r != null) {
                    return r;
                }
            } else if (("find".equals(command) || "distinct".equals(command))
                    && coll.indexOf('$') >= 0) {
                Refusal r = collectionRuleRefusal(ctx, db, coll,
                        refusal(73, "Invalid collection name: " + coll));
                if (r != null) {
                    return r;
                }
            } else if ("drop".equals(command) && "system.users".equals(coll)) {
                return refusal(20, "cannot drop system collection " + db + "." + coll);
            }
            if ("mapReduce".equals(command)) {
                return checkMapReduceOut(db, commandDocument.get("out"));
            }
            if ("aggregate".equals(command)) {
                return checkPipeline(db, commandDocument.get("pipeline"), ctx, 0);
            }
        } else if ("aggregate".equals(command) && value instanceof Number n
                && n.doubleValue() == 1.0d) {
            Refusal r = checkPipeline(db, commandDocument.get("pipeline"), ctx, 0);
            if (r != null) {
                return r;
            }
        }
        return null;
    }

    private static boolean isKnownCommand(String command) {
        return COLLECTION_COMMANDS.contains(command) || WRITE_COMMANDS.contains(command)
                || DB_ONLY_COMMANDS.contains(command) || "bulkWrite".equals(command)
                || "explain".equals(command) || "getMore".equals(command)
                || "renameCollection".equals(command) || "saslStart".equals(command)
                || "saslContinue".equals(command);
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

    private static Refusal checkBulkWriteLevel1(String db, Map<String, Object> commandDocument) {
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
                    Refusal r = checkDatabaseLevel1(nsDb);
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

    private static Refusal checkExplain(String db, Object value, Lookup lookup, boolean full) {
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
        if ("explain".equals(innerCommand)) {
            return refusal(20, "Cannot explain cmd: explain");
        }
        if (!isKnownCommand(innerCommand)) {
            return null;
        }
        Context innerCtx = new Context(full ? lookup : null, full, innerCommand, false);
        Context pipelineCtx = new Context(full ? lookup : null, false, innerCommand, false);
        Object innerValue = first.getValue();
        Refusal r = checkLevel1CommandName(innerCtx, db, innerCommand, innerValue);
        if (r != null) {
            return r;
        }
        if (innerValue instanceof String coll) {
            if (("find".equals(innerCommand) || "distinct".equals(innerCommand))
                    && coll.indexOf('$') >= 0) {
                r = collectionRuleRefusal(innerCtx, db, coll,
                        refusal(73, "Invalid collection name: " + coll));
                if (r != null) {
                    return r;
                }
            }
            if ("aggregate".equals(innerCommand)) {
                return checkPipeline(db, inner.get("pipeline"), pipelineCtx, 0);
            }
        } else if ("aggregate".equals(innerCommand) && innerValue instanceof Number n
                && n.doubleValue() == 1.0d) {
            return checkPipeline(db, inner.get("pipeline"), pipelineCtx, 0);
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
                if (map.size() > 1) {
                    return refusal(72, "'inline' must be specified alone");
                }
                return null;
            }
            String targetDb = db;
            if (map.containsKey("db")) {
                Object dbValue = map.get("db");
                if (!(dbValue instanceof String s)) {
                    return refusal(2, "db field value must be string");
                }
                Refusal r = checkDatabaseLevel1(s);
                if (r != null) {
                    return refusal(73, "Namespace " + s + "." + map.get("replace")
                            + " is not a valid collection name");
                }
                targetDb = s;
            }
            Object replace = map.get("replace");
            if (replace instanceof String coll) {
                Refusal r = checkMapReduceTarget(targetDb, coll, false);
                if (r != null) {
                    return r;
                }
            }
            Object merge = map.get("merge");
            if (merge instanceof String coll) {
                Refusal r = checkMapReduceTarget(targetDb, coll, true);
                if (r != null) {
                    return r;
                }
            }
            Object reduce = map.get("reduce");
            if (reduce instanceof String coll) {
                Refusal r = checkMapReduceTarget(targetDb, coll, true);
                if (r != null) {
                    return r;
                }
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
            return refusal(17385, "Can't output mapReduce results to special collection: " + coll);
        }
        if (utf8Length(db) + 1 + utf8Length(coll) > 255) {
            return refusal(20, "Fully qualified namespace is too long. Namespace: " + db + "." + coll);
        }
        return null;
    }

    /**
     * Level 1 of both names comes before level 2 of either, as on mongod. An existing source may have
     * any invalid name, so that such data can be renamed away, but never a {@code system.*} one.
     */
    private static Refusal checkRename(Object sourceValue, Object targetValue, Lookup lookup, boolean full) {
        if (!(sourceValue instanceof String source)) {
            return refusal(73, "Invalid source namespace: " + sourceValue);
        }
        if (!(targetValue instanceof String target)) {
            return refusal(73, "Invalid target namespace: " + targetValue);
        }
        Refusal sourceLevel1 = checkRenameNamespaceLevel1(source, "source");
        Refusal sourceLevel2 = full && sourceLevel1 == null ? checkRenameNamespaceLevel2(source, "source") : null;
        if ((sourceLevel1 != null || sourceLevel2 != null) && renameSourceExists(source, lookup)) {
            sourceLevel1 = null;
            sourceLevel2 = null;
        }
        if (sourceLevel1 != null) {
            return sourceLevel1;
        }
        Refusal targetLevel1 = checkRenameNamespaceLevel1(target, "target");
        if (targetLevel1 != null) {
            return targetLevel1;
        }
        if (sourceLevel2 != null) {
            return sourceLevel2;
        }
        return full ? checkRenameNamespaceLevel2(target, "target") : null;
    }

    private static boolean renameSourceExists(String source, Lookup lookup) {
        int dot = source.indexOf('.');
        if (lookup == null || dot <= 0 || dot == source.length() - 1) {
            return false;
        }
        String coll = source.substring(dot + 1);
        return !coll.startsWith("system.") && lookup.collectionExists(source.substring(0, dot), coll);
    }

    /** Expects a name that passed level 1. */
    private static Refusal checkRenameNamespaceLevel2(String ns, String which) {
        int dot = ns.indexOf('.');
        String db = ns.substring(0, dot);
        String coll = ns.substring(dot + 1);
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

    private static Refusal checkPipeline(String db, Object pipelineValue, Context ctx, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            return refusal(15, "BSONObj exceeds maximum nested object depth");
        }
        if (!(pipelineValue instanceof List<?> pipeline)) {
            return null;
        }
        if (depth == 0) {
            // before the names of the targets are looked at, as mongod
            Refusal r = checkSubPipelineStages(pipeline, null, 0);
            if (r != null) {
                return r;
            }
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
                    case "$out": {
                        Refusal r = checkOutTarget(db, value, ctx.full);
                        if (r != null) {
                            return r;
                        }
                        break;
                    }
                    case "$merge": {
                        Refusal r = checkMergeTarget(db, value, ctx.full);
                        if (r != null) {
                            return r;
                        }
                        break;
                    }
                    case "$lookup":
                    case "$graphLookup":
                        if (value instanceof Map<?, ?> map) {
                            Refusal r = checkLookupFrom(ctx, db, name, map);
                            if (r != null) {
                                return r;
                            }
                            if (map.get("pipeline") != null) {
                                r = checkPipeline(db, map.get("pipeline"), ctx, depth + 1);
                                if (r != null) {
                                    return r;
                                }
                            }
                        }
                        break;
                    case "$unionWith":
                        if (value instanceof String coll) {
                            Refusal r = collectionNameRefusal(ctx, db, coll);
                            if (r != null) {
                                return r;
                            }
                        } else if (value instanceof Map<?, ?> map) {
                            for (Object field : map.keySet()) {
                                if (!"coll".equals(field) && !"pipeline".equals(field)) {
                                    return refusal(40415, "BSON field '$unionWith." + field + "' is an unknown field.");
                                }
                            }

                            if (map.get("coll") != null) {
                                Object collValue = map.get("coll");
                                if (!(collValue instanceof String coll)) {
                                    return refusal(14, "BSON field '$unionWith.coll' is the wrong type '"
                                            + typeName(collValue) + "', expected type 'string'");
                                }
                                Refusal r = collectionNameRefusal(ctx, db, coll);
                                if (r != null) {
                                    return r;
                                }
                            } else {
                                Object p = map.get("pipeline");
                                if (!(p instanceof List<?> pl) || pl.isEmpty()) {
                                    return refusal(9, "$unionWith stage without explicit collection "
                                            + "must have a pipeline with $documents as first stage");
                                }
                            }
                            if (map.get("pipeline") != null) {
                                Refusal r = checkPipeline(db, map.get("pipeline"), ctx, depth + 1);
                                if (r != null) {
                                    return r;
                                }
                            }
                        } else {
                            return refusal(9, "the $unionWith stage specification must be an object "
                                    + "or string, but found " + typeName(value));
                        }
                        break;
                    case "$facet":
                        if (value instanceof Map<?, ?> facets) {
                            for (Object sub : facets.values()) {
                                Refusal r = checkPipeline(db, sub, ctx, depth + 1);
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

    /**
     * {@code $out} and {@code $merge} are only allowed as the last stage of the outermost pipeline
     * (#660). Codes and texts as mongod; they depend on where the stage is. Independent of the
     * namespace checks.
     */
    public static Refusal checkStagePlacement(List<?> pipeline) {
        Refusal r = checkSubPipelineStages(pipeline, null, 0);
        if (r != null) {
            return r;
        }
        for (int i = 0; i < pipeline.size() - 1; i++) {
            if (pipeline.get(i) instanceof Map<?, ?> stage) {
                String name = stage.containsKey("$out") ? "$out" : stage.containsKey("$merge") ? "$merge" : null;
                if (name != null) {
                    return refusal(40601, name + " can only be the final stage in the pipeline");
                }
            }
        }
        return null;
    }

    /** @param container the stage whose sub-pipeline this is, null for the outermost pipeline */
    private static Refusal checkSubPipelineStages(Object pipelineValue, String container, int depth) {
        if (depth > MAX_NESTING_DEPTH || !(pipelineValue instanceof List<?> pipeline)) {
            return null; // too deep is refused by checkPipeline
        }
        for (Object stageValue : pipeline) {
            if (!(stageValue instanceof Map<?, ?> stage)) {
                continue;
            }
            for (Map.Entry<?, ?> entry : stage.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    continue;
                }
                if (container != null && ("$out".equals(name) || "$merge".equals(name))) {
                    return switch (container) {
                        case "$facet" -> refusal(40600, name + " is not allowed to be used within a $facet stage");
                        case "$lookup" -> refusal(51047, name + " is not allowed within a $lookup's sub-pipeline");
                        default -> refusal(31441, name + " is not allowed within a $unionWith's sub-pipeline");
                    };
                }
                Refusal r = null;
                if (("$lookup".equals(name) || "$unionWith".equals(name)) && entry.getValue() instanceof Map<?, ?> map) {
                    r = checkSubPipelineStages(map.get("pipeline"), name, depth + 1);
                } else if ("$facet".equals(name) && entry.getValue() instanceof Map<?, ?> facets) {
                    for (Object sub : facets.values()) {
                        r = checkSubPipelineStages(sub, name, depth + 1);
                        if (r != null) {
                            break;
                        }
                    }
                }
                if (r != null) {
                    return r;
                }
            }
        }
        return null;
    }

    private static Refusal checkLookupFrom(Context ctx, String db, String stageName,
            Map<?, ?> map) {
        if (!map.containsKey("from")) {
            return null;
        }
        Object from = map.get("from");
        if (!(from instanceof String coll)) {
            return refusal(9, stageName + " 'from' field must be a string"
                    + ("$lookup".equals(stageName) ? " or an object" : "")
                    + ", but found " + typeName(from));
        }
        Refusal r = checkCollectionLevel1(db, coll);
        if (r != null) {
            return collectionRuleRefusal(ctx, db, coll,
                    refusal(73, "invalid " + stageName + " namespace: " + db));
        }
        return null;
    }

    private static Refusal checkOutTarget(String db, Object value, boolean full) {
        if (value instanceof String coll) {
            if (coll.isEmpty()) {
                return refusal(73, "Invalid $out target namespace, " + db);
            }
            if (hasNul(coll) || coll.charAt(0) == '.') {
                return refusal(73, "Invalid $out target namespace, " + db + "." + coll);
            }
            if (full) {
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
            }
            return null;
        }
        if (!(value instanceof Map<?, ?> map)) {
            return refusal(16990, "$out only supports a string or object argument, but found "
                    + typeName(value));
        }
        String targetDb = db;
        if (map.containsKey("db")) {
            Object dbValue = map.get("db");
            if (!(dbValue instanceof String s)) {
                return refusal(14, "BSON field '$out.db' is the wrong type '" + typeName(dbValue)
                        + "', expected type 'string'");
            }
            targetDb = s;
        }
        if (!map.containsKey("coll")) {
            return refusal(40414, "BSON field '$out.coll' is missing but a required field");
        }
        Object collValue = map.get("coll");
        if (!(collValue instanceof String targetColl)) {
            return refusal(14, "BSON field '$out.coll' is the wrong type '" + typeName(collValue)
                    + "', expected type 'string'");
        }
        Refusal dbRefusal = checkDatabaseLevel1(targetDb);
        if (dbRefusal != null) {
            return refusal(73, "Invalid $out target namespace, " + targetDb + "." + targetColl);
        }
        Refusal collRefusal = checkCollectionLevel1(targetDb, targetColl);
        if (collRefusal != null) {
            return refusal(73, "Invalid $out target namespace, " + targetDb + "." + targetColl);
        }
        if (full) {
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
        }
        return null;
    }

    private static Refusal checkMergeTarget(String db, Object value, boolean full) {
        String targetDb = db;
        String targetColl;
        boolean topString = false;
        if (value instanceof String s) {
            topString = true;
            if (s.isEmpty()) {
                return refusal(73, "Invalid $merge target namespace: '" + db + "'");
            }
            targetColl = s;
        } else if (value instanceof Map<?, ?> map) {
            if (!map.containsKey("into")) {
                return refusal(40414, "BSON field '$merge.into' is missing but a required field");
            }
            Object into = map.get("into");
            if (into instanceof String s) {
                if (s.isEmpty()) {
                    return refusal(5786800, "$merge 'into' field cannot be an empty string");
                }
                targetColl = s;
            } else if (into instanceof Map<?, ?> intoMap) {
                if (intoMap.containsKey("db")) {
                    Object dbValue = intoMap.get("db");
                    if (!(dbValue instanceof String s)) {
                        return refusal(14, "BSON field 'into.db' is the wrong type '"
                                + typeName(dbValue) + "', expected type 'string'");
                    }
                    targetDb = s;
                }
                Object collValue = intoMap.get("coll");
                if (!(collValue instanceof String s)) {
                    if (collValue == null) {
                        return refusal(5786801, "$merge 'into' field must specify a 'coll' that is "
                                + "not empty, null or undefined");
                    }
                    return refusal(14, "BSON field 'into.coll' is the wrong type '"
                            + typeName(collValue) + "', expected type 'string'");
                }
                if (s.isEmpty()) {
                    return refusal(5786801, "$merge 'into' field must specify a 'coll' that is "
                            + "not empty, null or undefined");
                }
                targetColl = s;
            } else {
                return refusal(51178, "$merge 'into' field must be either a string or an object, "
                        + "but found " + typeName(into));
            }
        } else {
            return refusal(14, "$merge requires a string or object argument, but found "
                    + typeName(value));
        }
        Refusal dbRefusal = checkDatabaseLevel1(targetDb);
        if (dbRefusal != null) {
            return dbRefusal;
        }
        Refusal collRefusal = checkCollectionLevel1(targetDb, targetColl);
        if (collRefusal != null) {
            return refusal(73, collRefusal.message());
        }
        if (full) {
            if (targetDb.indexOf('$') >= 0 || targetColl.indexOf('$') >= 0) {
                return refusal(73, "Invalid collection name: " + targetColl);
            }
            if (targetColl.startsWith("system.")) {
                if (topString) {
                    return refusal(31319, "Cannot $merge to special collection: " + targetColl);
                }
                return refusal(31319, "Invalid system namespace: " + targetDb + "." + targetColl);
            }
            if (utf8Length(targetDb) + 1 + utf8Length(targetColl) > 255) {
                return refusal(73, "Fully qualified namespace is too long. Namespace: "
                        + targetDb + "." + targetColl);
            }
        }
        return null;
    }

    private static boolean pipelineHasWriteStage(Object pipelineValue) {
        if (!(pipelineValue instanceof List<?>)) {
            return false;
        }
        Deque<Object> pipelines = new ArrayDeque<>();
        Deque<Integer> depths = new ArrayDeque<>();
        pipelines.push(pipelineValue);
        depths.push(0);
        while (!pipelines.isEmpty()) {
            Object current = pipelines.pop();
            int depth = depths.pop();
            if (depth > MAX_NESTING_DEPTH) {
                return true;
            }
            if (!(current instanceof List<?> pipeline)) {
                continue;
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
                    if ("$out".equals(name) || "$merge".equals(name)) {
                        return true;
                    }
                    if (("$lookup".equals(name) || "$graphLookup".equals(name)
                            || "$unionWith".equals(name))
                            && value instanceof Map<?, ?> map && map.get("pipeline") != null) {
                        pipelines.push(map.get("pipeline"));
                        depths.push(depth + 1);
                    }
                    if ("$facet".equals(name) && value instanceof Map<?, ?> facets) {
                        for (Object sub : facets.values()) {
                            if (sub != null) {
                                pipelines.push(sub);
                                depths.push(depth + 1);
                            }
                        }
                    }
                }
            }
        }
        return false;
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
