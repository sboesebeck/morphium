package de.caluga.morphium.driver.inmem.auth;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The single action table of #506 package D: every action a custom role may name, and the
 * actions each command needs. Used by role validation and by the authorizer.
 */
public final class RoleActions {

    /** Names reserved by the built-in roles; mirrored by poppydb's BuiltInRole. */
    public static final Set<String> BUILT_IN_ROLES = Set.of(
            "read", "readWrite", "dbAdmin", "userAdmin", "dbOwner",
            "readAnyDatabase", "readWriteAnyDatabase", "dbAdminAnyDatabase",
            "userAdminAnyDatabase", "clusterMonitor", "clusterAdmin", "root");

    public static final Set<String> ALL_ACTIONS = Set.of(
            "find", "insert", "update", "remove",
            "createCollection", "dropCollection", "createIndex", "dropIndex",
            "listCollections", "listIndexes", "collStats", "dbStats", "dbHash",
            "changeStream", "renameCollectionSameDB", "dropDatabase", "validate",
            "createUser", "dropUser", "viewUser", "changePassword", "changeCustomData",
            "createRole", "dropRole", "viewRole", "grantRole", "revokeRole",
            "serverStatus", "inprog", "killop", "shutdown", "getLog", "getParameter",
            "setParameter", "replSetGetStatus", "replSetGetConfig", "replSetStateChange",
            "listDatabases", "hostInfo", "bypassDocumentValidation", "collMod");

    /** Base action(s) per command; commands with namespace-dependent actions are handled in the authorizer. */
    public static final Map<String, List<String>> COMMAND_ACTIONS = Map.ofEntries(
            Map.entry("hello", List.of()),
            Map.entry("ismaster", List.of()),
            Map.entry("ping", List.of()),
            Map.entry("buildinfo", List.of()),
            Map.entry("saslstart", List.of()),
            Map.entry("saslcontinue", List.of()),
            Map.entry("logout", List.of()),
            Map.entry("whatsmyuri", List.of()),
            Map.entry("connectionstatus", List.of()),
            Map.entry("getfreemonitoringstatus", List.of()),
            Map.entry("endsessions", List.of()),
            Map.entry("startsession", List.of()),
            Map.entry("refreshsessions", List.of()),
            Map.entry("aborttransaction", List.of()),
            Map.entry("committransaction", List.of()),
            Map.entry("listcommands", List.of()),
            Map.entry("getmore", List.of()),
            Map.entry("killcursors", List.of()),
            Map.entry("poppycursoralive", List.of()),
            Map.entry("listdatabases", List.of("listDatabases")),
            Map.entry("currentop", List.of("inprog")),
            Map.entry("find", List.of("find")),
            Map.entry("count", List.of("find")),
            Map.entry("distinct", List.of("find")),
            Map.entry("aggregate", List.of("find")),
            Map.entry("listcollections", List.of("listCollections")),
            Map.entry("listindexes", List.of("listIndexes")),
            Map.entry("collstats", List.of("collStats")),
            Map.entry("dbstats", List.of("dbStats")),
            Map.entry("dbhash", List.of("dbHash")),
            Map.entry("insert", List.of("insert")),
            Map.entry("update", List.of("update")),
            Map.entry("delete", List.of("remove")),
            Map.entry("findandmodify", List.of("find")),
            Map.entry("bulkwrite", List.of()),
            Map.entry("create", List.of("createCollection")),
            Map.entry("drop", List.of("dropCollection")),
            Map.entry("collmod", List.of("collMod")),
            Map.entry("createindexes", List.of("createIndex")),
            Map.entry("dropindexes", List.of("dropIndex")),
            Map.entry("renamecollection", List.of()),
            Map.entry("mapreduce", List.of("find")),
            Map.entry("registermessagingcollection", List.of("insert")),
            Map.entry("unregistermessagingsubscriber", List.of("insert")),
            Map.entry("dropdatabase", List.of("dropDatabase")),
            Map.entry("validate", List.of("validate")),
            Map.entry("createuser", List.of("createUser")),
            Map.entry("updateuser", List.of("changePassword")),
            Map.entry("dropuser", List.of("dropUser")),
            Map.entry("usersinfo", List.of("viewUser")),
            Map.entry("createrole", List.of("createRole")),
            Map.entry("updaterole", List.of("grantRole")),
            Map.entry("droprole", List.of("dropRole")),
            Map.entry("rolesinfo", List.of("viewRole")),
            Map.entry("grantrolestouser", List.of("grantRole")),
            Map.entry("revokerolesfromuser", List.of("revokeRole")),
            Map.entry("serverstatus", List.of("serverStatus")),
            Map.entry("getlog", List.of("getLog")),
            Map.entry("hostinfo", List.of("hostInfo")),
            Map.entry("getparameter", List.of("getParameter")),
            Map.entry("getmessagingstats", List.of("serverStatus")),
            Map.entry("dumpstatus", List.of("serverStatus")),
            Map.entry("getcmdlineopts", List.of("serverStatus")),
            Map.entry("replsetgetstatus", List.of("replSetGetStatus")),
            Map.entry("replsetgetconfig", List.of("replSetGetConfig")),
            Map.entry("shutdown", List.of("shutdown")),
            Map.entry("dumpnow", List.of("shutdown")),
            Map.entry("setparameter", List.of("setParameter")),
            Map.entry("killop", List.of("killop")),
            Map.entry("replsetstepdown", List.of("replSetStateChange")),
            Map.entry("replsetfreeze", List.of("replSetStateChange")),
            Map.entry("poppyacceptpartialrestore", List.of("replSetStateChange")),
            Map.entry("requestvote", List.of()),
            Map.entry("appendentries", List.of()),
            Map.entry("replsetprogress", List.of()),
            Map.entry("poppyrestorestatus", List.of()),
            Map.entry("explain", List.of()),
            Map.entry("authenticate", List.of())
    );

    private RoleActions() {
    }

    public static boolean isKnownAction(String action) {
        return action != null && ALL_ACTIONS.contains(action);
    }

    public static boolean isBuiltInRole(String name) {
        return name != null && BUILT_IN_ROLES.contains(name);
    }
}
