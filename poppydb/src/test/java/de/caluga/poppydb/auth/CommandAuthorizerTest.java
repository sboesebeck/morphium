package de.caluga.poppydb.auth;

import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import de.caluga.poppydb.auth.CommandAuthorizer.Verdict;

import static org.assertj.core.api.Assertions.assertThat;

public class CommandAuthorizerTest {

    private static final CommandAuthorizer AUTH = new CommandAuthorizer();

    private static final Set<String> KNOWN = Set.of(
            "hello", "ismaster", "ping", "buildinfo", "saslstart", "saslcontinue", "logout",
            "whatsmyuri", "connectionstatus", "getfreemonitoringstatus",
            "endsessions", "startsession", "refreshsessions", "aborttransaction", "committransaction",
            "listcommands", "listdatabases", "currentop", "getmore", "killcursors", "poppycursoralive",
            "find", "count", "distinct", "aggregate", "listcollections", "listindexes",
            "collstats", "dbstats", "dbhash",
            "insert", "update", "delete", "findandmodify", "bulkwrite", "create", "drop",
            "createindexes", "dropindexes", "renamecollection", "mapreduce",
            "registermessagingcollection", "unregistermessagingsubscriber",
            "dropdatabase", "validate", "collmod",
            "createuser", "updateuser", "dropuser", "usersinfo",
            "serverstatus", "getlog", "hostinfo", "getparameter", "replsetgetstatus",
            "replsetgetconfig", "getmessagingstats", "dumpstatus", "getcmdlineopts",
            "shutdown", "dumpnow", "setparameter", "killop", "replsetstepdown",
            "replsetfreeze", "poppyacceptpartialrestore",
            "requestvote", "appendentries", "replsetprogress", "poppyrestorestatus",
            "explain", "createrole", "authenticate");

    private static List<Grant> grants(String role, String db) {
        return List.of(new Grant(role, db));
    }

    private static Map<String, Object> doc(String command, Object value, String db) {
        Map<String, Object> m = new HashMap<>();
        m.put(command, value);
        m.put("$db", db);
        return m;
    }

    private static Verdict decide(String command, Map<String, Object> doc, List<Grant> grants) {
        return AUTH.decide(command, doc, grants, false,
                new AuthenticatedUser("shop", "alice"), KNOWN);
    }

    // ── role matrix: every role against every command group ────────────────────

    private static Stream<Arguments> roleMatrix() {
        record Group(String name, String command, Object value, String db) {
        }
        List<Group> groups = List.of(
                new Group("read", "find", "c", "shop"),
                new Group("write", "insert", "c", "shop"),
                new Group("messaging", "registerMessagingCollection", "c", "shop"),
                new Group("dbAdmin", "dropDatabase", 1, "shop"),
                new Group("users", "createUser", "u", "shop"),
                new Group("monitoring", "serverStatus", 1, "admin"),
                new Group("admin", "shutdown", 1, "admin"));

        List<Arguments> out = new ArrayList<>();
        for (BuiltInRole role : BuiltInRole.values()) {
            String roleDb = role.adminOnly() ? "admin" : "shop";
            for (Group group : groups) {
                boolean allowed = allows(role, group.name());
                out.add(Arguments.of(role.roleName(), roleDb, group.name(), group.command(),
                        doc(group.command(), group.value(), group.db()),
                        grants(role.roleName(), roleDb), allowed));
            }
        }
        return out.stream();
    }

    private static boolean allows(BuiltInRole role, String group) {
        return switch (role) {
            case READ -> group.equals("read");
            case READ_WRITE -> group.equals("read") || group.equals("write") || group.equals("messaging");
            case DB_ADMIN -> group.equals("dbAdmin");
            case USER_ADMIN -> group.equals("users");
            case DB_OWNER -> group.equals("read") || group.equals("write")
                    || group.equals("messaging") || group.equals("dbAdmin") || group.equals("users");
            case READ_ANY_DATABASE -> group.equals("read");
            case READ_WRITE_ANY_DATABASE -> group.equals("read") || group.equals("write")
                    || group.equals("messaging");
            case DB_ADMIN_ANY_DATABASE -> group.equals("dbAdmin");
            case USER_ADMIN_ANY_DATABASE -> group.equals("users");
            case CLUSTER_MONITOR -> group.equals("monitoring");
            case CLUSTER_ADMIN -> group.equals("monitoring") || group.equals("admin");
            case ROOT -> true;
        };
    }

    @ParameterizedTest(name = "{0}/{1} -> {2} on {3}")
    @MethodSource("roleMatrix")
    void roleMatrix(String role, String roleDb, String group, String command,
                    Map<String, Object> doc, List<Grant> grants, boolean expectedAllowed) {
        assertThat(decide(command, doc, grants))
                .isEqualTo(expectedAllowed ? CommandAuthorizer.Verdict.ALLOWED
                        : CommandAuthorizer.Verdict.DENIED);
    }

    // ── basic lookup and malformed input ───────────────────────────────────────

    @Test
    void anyLoggedInCommandsNeedNoRole() {
        for (String cmd : List.of("ping", "hello", "isMaster", "buildInfo", "saslStart",
                "saslContinue", "logout", "whatsmyuri", "connectionStatus",
                "getFreeMonitoringStatus", "endSessions", "startSession", "refreshSessions",
                "abortTransaction", "commitTransaction", "listCommands", "listDatabases",
                "currentOp", "getMore", "killCursors", "poppyCursorAlive")) {
            Map<String, Object> d = doc(cmd, 1, "shop");
            assertThat(decide(cmd, d, List.of())).as(cmd).isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        }
    }

    @Test
    void unknownCommandIsUnknownNotDenied() {
        Map<String, Object> d = doc("atlasVersion", 1, "admin");
        assertThat(decide("atlasVersion", d, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.UNKNOWN_COMMAND);
        assertThat(AUTH.decide("atlasVersion", d, List.of(), true, null, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.UNKNOWN_COMMAND);
    }

    @Test
    void advertisedCommandWithoutTableEntryIsDeniedAndTableOnlyCommandStillWorksForClusterIdentity() {
        Map<String, Object> d = doc("futureCommand", 1, "admin");
        assertThat(AUTH.decide("futureCommand", d, List.of(), false, null, Set.of("futurecommand")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("futureCommand", d, List.of(), true, null, Set.of("futurecommand")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> vote = doc("requestVote", 1, "admin");
        assertThat(AUTH.decide("requestVote", vote, List.of(), true, null, Set.of()))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void malformedDocumentIsDeniedUnlessClusterIdentity() {
        assertThat(AUTH.decide("find", Map.of("find", "c"), List.of(new Grant("read", "shop")),
                false, null, KNOWN)).isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("find", doc("find", 42, "shop"), grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("find", doc("find", "c", "shop"), List.of(),
                true, null, KNOWN)).isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(AUTH.decide("find", Map.of("find", "c"), List.of(),
                true, null, KNOWN)).isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void lookupIsLowerCasedButMixedCaseDoesNotBypassTheCheck() {
        Map<String, Object> delete = doc("DELETE", "c", "shop");
        assertThat(decide("DELETE", delete, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        Map<String, Object> find = doc("FiNd", "c", "shop");
        assertThat(decide("FiNd", find, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void documentedButUnsupportedCommandsAreDenied() {
        // createRole/updateRole/dropRole/rolesInfo/grant/revokeRolesFromUser are implemented by
        // #506 package D; authenticate (X.509) is still deliberately refused.
        assertThat(decide("authenticate", doc("authenticate", "x", "$external"), grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    // ── roles only count in their scope ────────────────────────────────────────

    @Test
    void adminOnlyRolesDoNothingOutsideAdmin() {
        for (String role : List.of("readAnyDatabase", "readWriteAnyDatabase", "dbAdminAnyDatabase",
                "userAdminAnyDatabase", "clusterMonitor", "clusterAdmin", "root")) {
            assertThat(decide("find", doc("find", "c", "shop"), grants(role, "shop")))
                    .as(role + " find").isEqualTo(CommandAuthorizer.Verdict.DENIED);
            assertThat(decide("shutdown", doc("shutdown", 1, "admin"), grants(role, "shop")))
                    .as(role + " shutdown").isEqualTo(CommandAuthorizer.Verdict.DENIED);
        }
    }

    @Test
    void dbScopedRoleDoesNotCrossDatabases() {
        assertThat(decide("find", doc("find", "c", "shop"), grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("find", doc("find", "c", "other"), grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("insert", doc("insert", "c", "shop"), grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    // ── system.* protection and change streams ─────────────────────────────────

    @Test
    void systemCollectionsNeedRootForReadsAndClusterIdentityForWrites() {
        Map<String, Object> users = doc("find", "system.users", "admin");
        assertThat(decide("find", users, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("find", users, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> insert = doc("insert", "system.users", "admin");
        assertThat(decide("insert", insert, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("insert", insert, List.of(), true, null, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> lookup = doc("aggregate", "c", "admin");
        lookup.put("pipeline", List.of(Map.of("$lookup",
                Map.of("from", "system.users", "localField", "a", "foreignField", "b", "as", "x"))));
        assertThat(decide("aggregate", lookup, grants("readAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("aggregate", lookup, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> out = doc("aggregate", "c", "shop");
        out.put("pipeline", List.of(Map.of("$out", Map.of("db", "admin", "coll", "system.users"))));
        assertThat(decide("aggregate", out, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("aggregate", out, List.of(), true, null, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> rename = doc("renameCollection", "admin.system.users", "admin");
        rename.put("to", "shop.users");
        assertThat(decide("renameCollection", rename, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void changeStreamsOnAdminOrClusterAreRootOnly() {
        Map<String, Object> adminStream = doc("aggregate", "c", "admin");
        adminStream.put("pipeline", List.of(Map.of("$changeStream", Map.of())));
        assertThat(decide("aggregate", adminStream, grants("readAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("aggregate", adminStream, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> clusterStream = doc("aggregate", 1, "shop");
        clusterStream.put("pipeline", List.of(Map.of("$changeStream", Map.of("allChangesForCluster", true))));
        assertThat(decide("aggregate", clusterStream, grants("readAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("aggregate", clusterStream, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> dbStream = doc("aggregate", "c", "shop");
        dbStream.put("pipeline", List.of(Map.of("$changeStream", Map.of())));
        assertThat(decide("aggregate", dbStream, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("aggregate", dbStream, grants("read", "other")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> usersStream = doc("aggregate", "system.users", "admin");
        usersStream.put("pipeline", List.of(Map.of("$changeStream", Map.of())));
        assertThat(decide("aggregate", usersStream, grants("readAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void replicationWatchAggregateBelongsToClusterIdentityOnly() {
        Map<String, Object> d = doc("aggregate", "c", "shop");
        d.put("pipeline", List.of(Map.of("$changeStream", Map.of())));
        d.put("poppyReplicationWatch", true);
        assertThat(decide("aggregate", d, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("aggregate", d, List.of(), true, null, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void memberCommandsBelongToClusterIdentityOnly() {
        for (String cmd : List.of("requestVote", "appendEntries", "replSetProgress", "poppyRestoreStatus")) {
            Map<String, Object> d = doc(cmd, 1, "admin");
            assertThat(decide(cmd, d, grants("root", "admin"))).as(cmd)
                    .isEqualTo(CommandAuthorizer.Verdict.DENIED);
            assertThat(AUTH.decide(cmd, d, List.of(), true, null, KNOWN)).as(cmd)
                    .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        }
    }

    // ── aggregate namespaces ───────────────────────────────────────────────────

    @Test
    void aggregateLookupAndNestedPipelinesCheckEveryNamespace() {
        Map<String, Object> lookup = doc("aggregate", "c", "shop");
        lookup.put("pipeline", List.of(Map.of("$lookup", Map.of(
                "from", "other", "localField", "a", "foreignField", "b", "as", "x"))));
        assertThat(decide("aggregate", lookup, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> nestedOut = doc("aggregate", "c", "shop");
        nestedOut.put("pipeline", List.of(Map.of("$lookup", Map.of(
                "from", "c", "as", "x",
                "pipeline", List.of(Map.of("$out", Map.of("db", "other", "coll", "x")))))));
        assertThat(decide("aggregate", nestedOut, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("aggregate", nestedOut, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> union = doc("aggregate", "c", "shop");
        union.put("pipeline", List.of(Map.of("$unionWith",
                Map.of("coll", "src", "pipeline", List.of(Map.of("$match", Map.of()))))));
        assertThat(decide("aggregate", union, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("aggregate", union, grants("read", "other")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> facet = doc("aggregate", "c", "shop");
        facet.put("pipeline", List.of(Map.of("$facet", Map.of(
                "one", List.of(Map.of("$merge", Map.of("into", Map.of("db", "other", "coll", "m"))))))));
        assertThat(decide("aggregate", facet, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("aggregate", facet, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void aggregateMalformedPipelineOrStageIsDenied() {
        Map<String, Object> badPipeline = doc("aggregate", "c", "shop");
        badPipeline.put("pipeline", "not-a-list");
        assertThat(decide("aggregate", badPipeline, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> badStage = doc("aggregate", "c", "shop");
        badStage.put("pipeline", List.of(Map.of("$out", 42)));
        assertThat(decide("aggregate", badStage, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> unknownStage = doc("aggregate", "c", "shop");
        unknownStage.put("pipeline", List.of(Map.of("$someFutureStage", Map.of())));
        assertThat(decide("aggregate", unknownStage, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    // ── renameCollection, bulkWrite, mapReduce ─────────────────────────────────

    @Test
    void renameCollectionChecksBothDatabasesAndBothCollections() {
        Map<String, Object> rename = doc("renameCollection", "shop.a", "admin");
        rename.put("to", "other.b");
        assertThat(decide("renameCollection", rename, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("renameCollection", rename, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("renameCollection", rename, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> bad = doc("renameCollection", "nodot", "admin");
        bad.put("to", "other.b");
        assertThat(decide("renameCollection", bad, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> wrongDb = doc("renameCollection", "shop.a", "shop");
        wrongDb.put("to", "shop.b");
        assertThat(decide("renameCollection", wrongDb, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void bypassDocumentValidationNeedsItsOwnRight() {
        List<Grant> writer = grants("readWrite", "shop");
        List<Grant> both = List.of(new Grant("readWrite", "shop"), new Grant("dbAdmin", "shop"));
        Map<String, Map<String, Object>> writes = new HashMap<>();
        writes.put("insert", doc("insert", "c", "shop"));
        writes.put("update", doc("update", "c", "shop"));
        writes.put("findAndModify", doc("findAndModify", "c", "shop"));
        Map<String, Object> bulk = doc("bulkWrite", 1, "admin");
        bulk.put("nsInfo", List.of(Map.of("ns", "shop.c")));
        bulk.put("ops", List.of(Map.of("insert", 0, "document", Map.of())));
        writes.put("bulkWrite", bulk);
        Map<String, Object> out = doc("aggregate", "c", "shop");
        out.put("pipeline", List.of(Map.of("$out", "t")));
        writes.put("aggregate", out);

        writes.forEach((command, document) -> {
            assertThat(decide(command, document, writer)).as(command).isEqualTo(Verdict.ALLOWED);
            document.put("bypassDocumentValidation", true);
            assertThat(decide(command, document, writer)).as(command).isEqualTo(Verdict.DENIED);
            assertThat(decide(command, document, both)).as(command).isEqualTo(Verdict.ALLOWED);
            assertThat(decide(command, document, grants("root", "admin"))).as(command).isEqualTo(Verdict.ALLOWED);
            document.put("bypassDocumentValidation", false);
            assertThat(decide(command, document, writer)).as(command).isEqualTo(Verdict.ALLOWED);
        });
    }

    @Test
    void collModNeedsDbAdmin() {
        Map<String, Object> collMod = doc("collMod", "c", "shop");
        assertThat(decide("collMod", collMod, grants("readWrite", "shop"))).isEqualTo(Verdict.DENIED);
        assertThat(decide("collMod", collMod, grants("dbAdmin", "shop"))).isEqualTo(Verdict.ALLOWED);
        assertThat(decide("collMod", collMod, grants("dbOwner", "shop"))).isEqualTo(Verdict.ALLOWED);
        assertThat(decide("collMod", collMod, grants("dbAdmin", "other"))).isEqualTo(Verdict.DENIED);
    }

    @Test
    void bulkWriteChecksEveryNsInfoEntry() {
        Map<String, Object> bulk = doc("bulkWrite", 1, "admin");
        bulk.put("ops", List.of());
        bulk.put("nsInfo", List.of(Map.of("ns", "shop.a"), Map.of("ns", "other.b")));
        assertThat(decide("bulkWrite", bulk, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("bulkWrite", bulk, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> malformed = doc("bulkWrite", 1, "admin");
        malformed.put("ops", List.of());
        malformed.put("nsInfo", List.of(Map.of("ns", "broken")));
        assertThat(decide("bulkWrite", malformed, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> system = doc("bulkWrite", 1, "admin");
        system.put("ops", List.of());
        system.put("nsInfo", List.of(Map.of("ns", "admin.system.users")));
        assertThat(decide("bulkWrite", system, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void mapReduceReadsSourceAndChecksOutInAllForms() {
        Map<String, Object> inline = doc("mapReduce", "c", "shop");
        inline.put("out", Map.of("inline", 1));
        assertThat(decide("mapReduce", inline, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> strOut = doc("mapReduce", "c", "shop");
        strOut.put("out", "target");
        assertThat(decide("mapReduce", strOut, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("mapReduce", strOut, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> replaceOut = doc("mapReduce", "c", "shop");
        replaceOut.put("out", Map.of("replace", "target"));
        assertThat(decide("mapReduce", replaceOut, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> crossOut = doc("mapReduce", "c", "shop");
        crossOut.put("out", Map.of("merge", Map.of("db", "other", "coll", "target")));
        assertThat(decide("mapReduce", crossOut, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(decide("mapReduce", crossOut, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> missingOut = doc("mapReduce", "c", "shop");
        assertThat(decide("mapReduce", missingOut, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> systemOut = doc("mapReduce", "c", "shop");
        systemOut.put("out", Map.of("replace", Map.of("db", "admin", "coll", "system.users")));
        assertThat(decide("mapReduce", systemOut, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    // ── explain ────────────────────────────────────────────────────────────────

    @Test
    void explainUsesTheExplainedCommandOnTheOuterDb() {
        Map<String, Object> inner = new HashMap<>();
        inner.put("find", "c");
        Map<String, Object> explain = doc("explain", inner, "shop");
        assertThat(decide("explain", explain, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("explain", explain, grants("read", "other")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> innerOther = new HashMap<>();
        innerOther.put("find", "c");
        innerOther.put("$db", "other");
        Map<String, Object> explainOther = doc("explain", innerOther, "shop");
        assertThat(decide("explain", explainOther, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        // the server explains on "shop" and ignores the inner $db: rights on "other" must not help
        assertThat(decide("explain", explainOther, grants("read", "other")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> malformed = doc("explain", "not-a-doc", "shop");
        assertThat(decide("explain", malformed, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> unknownInner = new HashMap<>();
        unknownInner.put("noSuchCommand", 1);
        Map<String, Object> explainUnknown = doc("explain", unknownInner, "shop");
        assertThat(decide("explain", explainUnknown, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.UNKNOWN_COMMAND);
    }

    // ── user commands and no escalation ────────────────────────────────────────

    @Test
    void createAndUpdateUserApplyNoEscalation() {
        Map<String, Object> create = doc("createUser", "u", "shop");
        create.put("roles", List.of("readWrite"));
        assertThat(decide("createUser", create, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> escalate = doc("createUser", "u", "shop");
        escalate.put("roles", List.of(Map.of("role", "root", "db", "admin")));
        assertThat(decide("createUser", escalate, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> adminGrant = doc("createUser", "u", "shop");
        adminGrant.put("roles", List.of(Map.of("role", "root", "db", "admin")));
        assertThat(decide("createUser", adminGrant, grants("userAdmin", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> unknown = doc("updateUser", "u", "shop");
        unknown.put("roles", List.of("noSuchRole"));
        assertThat(decide("updateUser", unknown, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> badRoles = doc("updateUser", "u", "shop");
        badRoles.put("roles", "readWrite");
        assertThat(decide("updateUser", badRoles, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> drop = doc("dropUser", "u", "shop");
        assertThat(decide("dropUser", drop, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("dropUser", drop, grants("userAdmin", "other")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void usersInfoOwnEntryAndCredentialsRules() {
        AuthenticatedUser alice = new AuthenticatedUser("shop", "alice");
        Map<String, Object> own = doc("usersInfo", "alice", "shop");
        assertThat(AUTH.decide("usersInfo", own, List.of(), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> ownWithCreds = doc("usersInfo", "alice", "shop");
        ownWithCreds.put("showCredentials", true);
        assertThat(AUTH.decide("usersInfo", ownWithCreds, List.of(), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("usersInfo", ownWithCreds, grants("root", "admin"), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> other = doc("usersInfo", "bob", "shop");
        assertThat(AUTH.decide("usersInfo", other, List.of(), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("usersInfo", other, grants("userAdmin", "shop"), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> all = doc("usersInfo", 1, "shop");
        assertThat(AUTH.decide("usersInfo", all, grants("userAdmin", "shop"), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> allDbs = doc("usersInfo", 1, "admin");
        allDbs.put("forAllDBs", true);
        assertThat(AUTH.decide("usersInfo", allDbs, grants("userAdmin", "shop"), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("usersInfo", allDbs, grants("userAdminAnyDatabase", "admin"), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> malformed = doc("usersInfo", Map.of("db", "shop"), "shop");
        assertThat(AUTH.decide("usersInfo", malformed, grants("root", "admin"), false, alice, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void userAdminOnAdminCoversEveryDatabase() {
        Map<String, Object> create = doc("createUser", "u", "other");
        create.put("roles", List.of("readWrite"));
        assertThat(decide("createUser", create, grants("userAdmin", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> allDbs = doc("usersInfo", 1, "admin");
        allDbs.put("forAllDBs", true);
        assertThat(decide("usersInfo", allDbs, grants("userAdmin", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void dropDatabaseOnAdminIsRefusedOutsideClusterIdentity() {
        Map<String, Object> dropAdmin = doc("dropDatabase", 1, "admin");
        assertThat(decide("dropDatabase", dropAdmin, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(AUTH.decide("dropDatabase", dropAdmin, List.of(), true, null, KNOWN))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    // ── Grant, BuiltInRole, mayGrant, hasEffectiveRole ─────────────────────────

    @Test
    void grantFromStoredReadsBothFormsAndIgnoresGarbage() {
        assertThat(Grant.fromStored(null, "shop")).isEmpty();
        assertThat(Grant.fromStored("readWrite", "shop")).isEmpty();
        assertThat(Grant.fromStored(List.of("read", "readWrite"), "shop"))
                .containsExactly(new Grant("read", "shop"), new Grant("readWrite", "shop"));
        assertThat(Grant.fromStored(List.of(
                Map.of("role", "read", "db", "other"),
                Map.of("role", "readWrite"),
                Map.of("role", "read", "db", 42),
                nullableDbGrant(),
                Map.of("db", "other"),
                42,
                ""), "shop"))
                .containsExactly(new Grant("read", "other"), new Grant("readWrite", "shop"),
                        new Grant("dbAdmin", "shop"));
    }

    private static Map<String, Object> nullableDbGrant() {
        Map<String, Object> m = new HashMap<>();
        m.put("role", "dbAdmin");
        m.put("db", null);
        return m;
    }

    @Test
    void builtInRoleByNameKnowsExactlyTheSupportedNames() {
        for (BuiltInRole role : BuiltInRole.values()) {
            assertThat(BuiltInRole.byName(role.roleName())).isEqualTo(Optional.of(role));
        }
        assertThat(BuiltInRole.byName("backup")).isEmpty();
        assertThat(BuiltInRole.byName("readwrite")).isEmpty();
        assertThat(BuiltInRole.byName(null)).isEmpty();
    }

    @Test
    void mayGrantRequiresUserAdminOnTheRoleDatabase() {
        assertThat(AUTH.mayGrant(grants("userAdmin", "shop"),
                List.of(new Grant("readWrite", "shop")))).isTrue();
        assertThat(AUTH.mayGrant(grants("userAdmin", "shop"),
                List.of(new Grant("root", "admin")))).isFalse();
        assertThat(AUTH.mayGrant(grants("userAdmin", "admin"),
                List.of(new Grant("readWrite", "shop"), new Grant("root", "admin")))).isTrue();
        assertThat(AUTH.mayGrant(grants("userAdminAnyDatabase", "admin"),
                List.of(new Grant("root", "admin")))).isTrue();
        assertThat(AUTH.mayGrant(grants("dbOwner", "shop"),
                List.of(new Grant("read", "shop")))).isTrue();
        assertThat(AUTH.mayGrant(grants("read", "shop"),
                List.of(new Grant("read", "shop")))).isFalse();
        assertThat(AUTH.mayGrant(grants("root", "admin"),
                List.of(new Grant("readWrite", "other")))).isTrue();
        assertThat(AUTH.mayGrant(grants("root", "admin"),
                List.of(new Grant("noSuchRole", "shop")))).isFalse();
        assertThat(AUTH.mayGrant(List.of(), List.of())).isTrue();
    }

    // ── exact command key and namespace field spellings ────────────────────────

    @Test
    void exactCommandKeyWinsOverCaseVariantDecoy() {
        Map<String, Object> rename = doc("renameCollection", "db2.secret", "admin");
        rename.put("to", "db1.stolen");
        rename.put("renamecollection", "db1.a");
        assertThat(decide("renameCollection", rename, grants("readWrite", "db1")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> findAndModify = doc("findAndModify", "system.users", "admin");
        findAndModify.put("findandmodify", "x");
        assertThat(decide("findAndModify", findAndModify, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void caseVariantOfDbOrNamespaceFieldsIsDenied() {
        Map<String, Object> dbVariant = doc("find", "c", "shop");
        dbVariant.put("$DB", "other");
        assertThat(decide("find", dbVariant, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> toVariant = doc("renameCollection", "shop.a", "admin");
        toVariant.put("to", "shop.b");
        toVariant.put("TO", "other.c");
        assertThat(decide("renameCollection", toVariant, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> nsInfoVariant = doc("bulkWrite", 1, "admin");
        nsInfoVariant.put("ops", List.of());
        nsInfoVariant.put("nsInfo", List.of(Map.of("ns", "shop.a")));
        nsInfoVariant.put("NSINFO", List.of());
        assertThat(decide("bulkWrite", nsInfoVariant, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> opsVariant = doc("bulkWrite", 1, "admin");
        opsVariant.put("ops", List.of());
        opsVariant.put("OPS", List.of());
        opsVariant.put("nsInfo", List.of(Map.of("ns", "shop.a")));
        assertThat(decide("bulkWrite", opsVariant, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> pipelineVariant = doc("aggregate", "c", "shop");
        pipelineVariant.put("pipeline", List.of(Map.of("$match", Map.of())));
        pipelineVariant.put("PIPELINE", List.of());
        assertThat(decide("aggregate", pipelineVariant, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> outVariant = doc("mapReduce", "c", "shop");
        outVariant.put("out", "target");
        outVariant.put("OUT", "other");
        assertThat(decide("mapReduce", outVariant, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> collectionVariant = doc("getMore", 42, "shop");
        collectionVariant.put("collection", "c");
        collectionVariant.put("Collection", "other");
        assertThat(decide("getMore", collectionVariant, List.of()))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> collectionsVariant = doc("dbHash", 1, "shop");
        collectionsVariant.put("collections", List.of("c"));
        collectionsVariant.put("Collections", List.of());
        assertThat(decide("dbHash", collectionsVariant, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> explainInner = doc("explain", null, "shop");
        Map<String, Object> inner = new java.util.LinkedHashMap<>();
        inner.put("find", "c");
        inner.put("Find", "system.users");
        explainInner.put("explain", inner);
        assertThat(decide("explain", explainInner, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> explainVariant = doc("explain", null, "shop");
        explainVariant.put("explain", new java.util.LinkedHashMap<>(Map.of("find", "c")));
        explainVariant.put("Explain", Map.of("find", "system.users"));
        assertThat(decide("explain", explainVariant, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> selector = new HashMap<>();
        selector.put("user", "bob");
        selector.put("db", "shop");
        selector.put("DB", "other");
        Map<String, Object> usersInfoVariant = doc("usersInfo", List.of(selector), "shop");
        assertThat(decide("usersInfo", usersInfoVariant, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> roleMap = new HashMap<>();
        roleMap.put("role", "readWrite");
        roleMap.put("db", "shop");
        roleMap.put("DB", "other");
        Map<String, Object> createUserVariant = doc("createUser", "bob", "shop");
        createUserVariant.put("roles", List.of(roleMap));
        assertThat(decide("createUser", createUserVariant, grants("userAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void caseVariantOfNamespaceFieldInsidePipelineIsDenied() {
        Map<String, Object> lookup = doc("aggregate", "c", "shop");
        Map<String, Object> lookupSpec = new HashMap<>();
        lookupSpec.put("from", "ok");
        lookupSpec.put("FROM", "system.users");
        lookupSpec.put("as", "x");
        lookup.put("pipeline", List.of(Map.of("$lookup", lookupSpec)));
        assertThat(decide("aggregate", lookup, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    // ── change stream pipeline checks ──────────────────────────────────────────

    @Test
    void changeStreamNotFirstOrWithForbiddenStageAfterIsDenied() {
        Map<String, Object> userExample = doc("aggregate", "c", "shop");
        userExample.put("pipeline", List.of(
                Map.of("$out", Map.of("db", "db2", "coll", "x")),
                Map.of("$changeStream", Map.of())));
        assertThat(decide("aggregate", userExample, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> laterChangeStream = doc("aggregate", "c", "shop");
        laterChangeStream.put("pipeline", List.of(
                Map.of("$match", Map.of()),
                Map.of("$changeStream", Map.of())));
        assertThat(decide("aggregate", laterChangeStream, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        List<Object> forbidden = List.of(
                Map.of("$out", Map.of("db", "shop", "coll", "x")),
                Map.of("$merge", Map.of("into", "x")),
                Map.of("$lookup", Map.of("from", "x", "as", "y")),
                Map.of("$graphLookup", Map.of("from", "x")),
                Map.of("$unionWith", "x"),
                Map.of("$facet", Map.of("a", List.of())));
        for (Object stage : forbidden) {
            Map<String, Object> d = doc("aggregate", "c", "shop");
            d.put("pipeline", List.of(Map.of("$changeStream", Map.of()), stage));
            assertThat(decide("aggregate", d, grants("root", "admin"))).as("stage after changeStream: " + stage)
                    .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        }
    }

    @Test
    void nestedChangeStreamIsDenied() {
        Map<String, Object> d = doc("aggregate", "c", "shop");
        d.put("pipeline", List.of(Map.of("$lookup", Map.of(
                "from", "x", "as", "y",
                "pipeline", List.of(Map.of("$changeStream", Map.of()))))));
        assertThat(decide("aggregate", d, grants("root", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void currentOpAggregationIsAllowedForAnyLoggedInUserAndFilteredByTheHandler() {
        Map<String, Object> d = doc("aggregate", 1, "admin");
        d.put("pipeline", List.of(Map.of("$currentOp", Map.of())));
        assertThat(decide("aggregate", d, grants("read", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("aggregate", d, grants("readAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("aggregate", d, grants("clusterMonitor", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void bulkWriteRejectsInvalidOpsIndex() {
        Map<String, Object> bulk = doc("bulkWrite", 1, "admin");
        bulk.put("nsInfo", List.of(Map.of("ns", "shop.a")));
        bulk.put("ops", List.of(Map.of("insert", 3)));
        assertThat(decide("bulkWrite", bulk, grants("readWriteAnyDatabase", "admin")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void validateRejectsNonStringCollection() {
        Map<String, Object> validate = doc("validate", 1, "shop");
        assertThat(decide("validate", validate, grants("dbAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void messagingRegistrationRejectsSystemLockCollection() {
        Map<String, Object> d = doc("registerMessagingCollection", "c", "shop");
        d.put("lockCollection", "system.users");
        assertThat(decide("registerMessagingCollection", d, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void auditRegressionRenameShellBehaviorAndValidateString() {
        Map<String, Object> multiDot = doc("renameCollection", "shop.a.b", "admin");
        multiDot.put("to", "shop.c.d");
        assertThat(decide("renameCollection", multiDot, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);

        Map<String, Object> validate = doc("validate", "c", "shop");
        assertThat(decide("validate", validate, grants("dbAdmin", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }

    @Test
    void stringOutAndMergeUseTheCommandDatabase() {
        Map<String, Object> out = doc("aggregate", "c", "shop");
        out.put("pipeline", List.of(Map.of("$out", "target")));
        assertThat(decide("aggregate", out, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("aggregate", out, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);

        Map<String, Object> merge = doc("aggregate", "c", "shop");
        merge.put("pipeline", List.of(Map.of("$merge", Map.of("into", "target"))));
        assertThat(decide("aggregate", merge, grants("readWrite", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
        assertThat(decide("aggregate", merge, grants("read", "shop")))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
    }

    @Test
    void hasEffectiveRoleDistinguishesAdminOnlyAndUnknownRoles() {
        assertThat(CommandAuthorizer.hasEffectiveRole(null)).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of())).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("read", "shop")))).isTrue();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("root", "admin")))).isTrue();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("root", "shop")))).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("readAnyDatabase", "admin")))).isTrue();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("readAnyDatabase", "shop")))).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("clusterMonitor", "shop")))).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("noSuchRole", "admin")))).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("read", "")))).isFalse();
        assertThat(CommandAuthorizer.hasEffectiveRole(List.of(new Grant("noSuchRole", "shop"),
                new Grant("read", "shop")))).isTrue();
    }

    @Test
    void explainIsDecidedOnTheOuterDatabaseTheServerUses() {
        Map<String, Object> decoy = Doc.of("explain", Doc.of("find", "secret", "$db", "db1"), "$db", "db2");
        Map<String, Object> own = Doc.of("explain", Doc.of("find", "a", "$db", "db1"), "$db", "db1");
        List<Grant> readDb1 = List.of(new Grant("read", "db1"));
        AuthenticatedUser user = new AuthenticatedUser("db1", "u");

        assertThat(new CommandAuthorizer().decide("explain", decoy, readDb1, false, user, Set.of()))
                .isEqualTo(CommandAuthorizer.Verdict.DENIED);
        assertThat(new CommandAuthorizer().decide("explain", own, readDb1, false, user, Set.of()))
                .isEqualTo(CommandAuthorizer.Verdict.ALLOWED);
    }
}
