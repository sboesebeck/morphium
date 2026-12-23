package de.caluga.poppydb.netty;

import com.ongres.scram.client.ChannelBindingPolicy;
import com.ongres.scram.client.ScramClient;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.auth.CreateRoleAdminCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.auth.RoleLookup;
import de.caluga.poppydb.messaging.MessagingOptimizer;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.ongres.scram.common.StringPreparation.SASL_PREPARATION;
import static org.assertj.core.api.Assertions.assertThat;

/** Custom roles end to end through the wire handler (#506 package D). */
public class CustomRoleAuthorizationTest {

    private InMemoryDriver drv;
    private final AtomicInteger msgId = new AtomicInteger(1);
    private final AtomicLong clock = new AtomicLong(1_000_000L);
    private WatchCursorManager cursorManager;
    private FindCursorRegistry findCursorRegistry;
    private CursorOwners cursorOwners;
    private OpRegistry opRegistry;

    @BeforeEach
    void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        drv.setServerMode(true);
        cursorManager = new WatchCursorManager();
        findCursorRegistry = new FindCursorRegistry();
        cursorOwners = new CursorOwners(id -> CursorOwners.exists(cursorManager, findCursorRegistry, drv, id),
                clock::get);
        opRegistry = new OpRegistry();
    }

    @AfterEach
    void tearDown() {
        if (cursorManager != null) {
            cursorManager.shutdown();
        }
        if (findCursorRegistry != null) {
            findCursorRegistry.shutdown();
        }
        if (drv != null) {
            drv.close();
        }
    }

    private MongoCommandHandler handler(String rootUser) {
        MessagingOptimizer optimizer = new MessagingOptimizer(drv);
        optimizer.setWatchCursorManager(cursorManager);
        return new MongoCommandHandler(drv, cursorManager, findCursorRegistry, optimizer,
                new AtomicInteger(1), "localhost", 17017, "rs0", List.of("localhost:17017"), true,
                "localhost:17017", 0, () -> null)
                .setAuthRequired(true)
                .setAuthorizationEnabled(true)
                .setRoleLookup(new RoleLookup(drv, () -> false, clock::get))
                .setCursorOwners(cursorOwners)
                .setOpRegistry(opRegistry)
                .setRootUser(rootUser)
                .setWarningClock(clock::get);
    }

    private Map<String, Object> send(EmbeddedChannel ch, Map<String, Object> cmd) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        ch.runPendingTasks();
        OpMsg reply = ch.readOutbound();
        assertThat(reply).as("no reply for " + cmd.keySet().iterator().next()).isNotNull();
        return reply.getFirstDoc();
    }

    private Map<String, Object> raw(String db, Map<String, Object> cmd) throws Exception {
        return drv.readSingleAnswer(drv.runCommand(new GenericCommand(drv).setCmdData(cmd).setDb(db)));
    }

    private void createUser(String db, String user, String pwd, List<Object> roles) throws Exception {
        Map<String, Object> cmd = new LinkedHashMap<>();
        cmd.put("createUser", user);
        cmd.put("pwd", pwd);
        cmd.put("roles", roles);
        Map<String, Object> res = raw(db, cmd);
        assertThat(res.get("ok")).as("createUser: " + res).isEqualTo(1.0);
    }

    private void createRole(String db, String role, List<Object> privileges, List<Object> roles) throws Exception {
        Map<String, Object> cmd = new LinkedHashMap<>();
        cmd.put("createRole", role);
        cmd.put("privileges", privileges);
        cmd.put("roles", roles);
        Map<String, Object> res = raw(db, cmd);
        assertThat(res.get("ok")).as("createRole " + role + ": " + res).isEqualTo(1.0);
    }

    private void updateRole(String db, String role, List<Object> privileges, List<Object> roles) throws Exception {
        Map<String, Object> cmd = new LinkedHashMap<>();
        cmd.put("updateRole", role);
        cmd.put("privileges", privileges);
        cmd.put("roles", roles);
        Map<String, Object> res = raw(db, cmd);
        assertThat(res.get("ok")).as("updateRole " + role + ": " + res).isEqualTo(1.0);
    }

    private static Map<String, Object> resource(String db, String collection) {
        return Doc.of("db", db, "collection", collection);
    }

    private static Map<String, Object> privilege(Object resource, String... actions) {
        return Doc.of("resource", resource, "actions", List.of(actions));
    }

    private EmbeddedChannel login(MongoCommandHandler h, String user, String db, String pwd) throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(h);
        ScramClient client = ScramClient.builder()
                .advertisedMechanisms(List.of("SCRAM-SHA-256"))
                .username(user)
                .password(pwd.toCharArray())
                .channelBindingPolicy(ChannelBindingPolicy.DISABLE)
                .stringPreparation(SASL_PREPARATION)
                .build();
        Map<String, Object> first = send(ch, Doc.of("saslStart", 1, "mechanism", "SCRAM-SHA-256",
                "payload", client.clientFirstMessage().toString().getBytes(StandardCharsets.UTF_8),
                "options", Doc.of("skipEmptyExchange", true), "$db", db));
        assertThat(first.get("ok")).as("saslStart: " + first).isEqualTo(1.0);
        client.serverFirstMessage(new String((byte[]) first.get("payload"), StandardCharsets.UTF_8));
        Map<String, Object> done = send(ch, Doc.of("saslContinue", 1, "conversationId", first.get("conversationId"),
                "payload", client.clientFinalMessage().toString().getBytes(StandardCharsets.UTF_8), "$db", db));
        assertThat(done.get("ok")).as("saslContinue: " + done).isEqualTo(1.0);
        return ch;
    }

    private static int code(Map<String, Object> reply) {
        return ((Number) reply.get("code")).intValue();
    }

    @Test
    void oneActionAllowsItsCommandAndNothingElse() throws Exception {
        createRole("db1", "onlyFind", List.of(privilege(resource("db1", "c"), "find")), List.of());
        createRole("db1", "onlyInsert", List.of(privilege(resource("db1", "c"), "insert")), List.of());
        createRole("db1", "onlyUpdate", List.of(privilege(resource("db1", "c"), "update")), List.of());
        createRole("db1", "onlyRemove", List.of(privilege(resource("db1", "c"), "remove")), List.of());
        createUser("db1", "f", "pw", List.of("onlyFind"));
        createUser("db1", "i", "pw", List.of("onlyInsert"));
        createUser("db1", "u", "pw", List.of("onlyUpdate"));
        createUser("db1", "r", "pw", List.of("onlyRemove"));

        EmbeddedChannel finder = login(handler(null), "f", "db1", "pw");
        assertThat(send(finder, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(finder, Doc.of("find", "other", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(finder, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)),
                "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(finder, Doc.of("listCollections", 1, "$db", "db1")))).isEqualTo(13);

        EmbeddedChannel inserter = login(handler(null), "i", "db1", "pw");
        assertThat(send(inserter, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)),
                "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(inserter, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);

        EmbeddedChannel updater = login(handler(null), "u", "db1", "pw");
        assertThat(send(updater, Doc.of("update", "c", "updates",
                List.of(Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("x", 1)))), "$db", "db1"))
                .get("ok")).isEqualTo(1.0);
        assertThat(code(send(updater, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);

        EmbeddedChannel remover = login(handler(null), "r", "db1", "pw");
        assertThat(send(remover, Doc.of("delete", "c", "deletes",
                List.of(Doc.of("q", Doc.of("_id", 1), "limit", 1)), "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(remover, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);
    }

    @Test
    void collectionPrivilegeDoesNotOpenNeighbourThroughPipelinesOrRename() throws Exception {
        createRole("db1", "cOnly", List.of(privilege(resource("db1", "c"),
                "find", "insert", "update", "remove", "createCollection", "dropCollection",
                "createIndex", "dropIndex")), List.of());
        drv.store("db1", "c", List.of(Doc.of("_id", 1)), null);
        drv.store("db1", "c2", List.of(Doc.of("_id", 1)), null);
        createUser("db1", "app", "pw", List.of("cOnly"));
        EmbeddedChannel ch = login(handler(null), "app", "db1", "pw");

        Map<String, Object> lookup = send(ch, Doc.of("aggregate", "c", "pipeline",
                List.of(Doc.of("$lookup", Doc.of("from", "c2", "localField", "_id", "foreignField", "_id", "as", "x"))),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(code(lookup)).isEqualTo(13);

        Map<String, Object> union = send(ch, Doc.of("aggregate", "c", "pipeline",
                List.of(Doc.of("$unionWith", "c2")), "cursor", Doc.of(), "$db", "db1"));
        assertThat(code(union)).isEqualTo(13);

        Map<String, Object> out = send(ch, Doc.of("aggregate", "c", "pipeline",
                List.of(Doc.of("$out", "c2")), "cursor", Doc.of(), "$db", "db1"));
        assertThat(code(out)).isEqualTo(13);

        Map<String, Object> merge = send(ch, Doc.of("aggregate", "c", "pipeline",
                List.of(Doc.of("$merge", Doc.of("into", "c2"))), "cursor", Doc.of(), "$db", "db1"));
        assertThat(code(merge)).isEqualTo(13);

        Map<String, Object> rename = send(ch, Doc.of("renameCollection", "db1.c", "to", "db1.c2", "$db", "admin"));
        assertThat(code(rename)).isEqualTo(13);

        Map<String, Object> bulk = send(ch, Doc.of("bulkWrite", 1,
                "nsInfo", List.of(Doc.of("ns", "db1.c"), Doc.of("ns", "db1.c2")),
                "ops", List.of(Doc.of("insert", 0, "document", Doc.of("_id", 2)),
                        Doc.of("insert", 1, "document", Doc.of("_id", 2))), "$db", "admin"));
        assertThat(code(bulk)).isEqualTo(13);
    }

    @Test
    void mixedBuiltInAndCustomRightsComplementPerNamespace() throws Exception {
        createRole("db1", "readC", List.of(privilege(resource("db1", "c"), "find")), List.of());
        createUser("db1", "mix", "pw", List.of("readC", Map.of("role", "readWrite", "db", "db2")));
        drv.store("db1", "c", List.of(Doc.of("_id", 1)), null);
        EmbeddedChannel ch = login(handler(null), "mix", "db1", "pw");
        Map<String, Object> merge = send(ch, Doc.of("aggregate", "c", "pipeline",
                List.of(Doc.of("$merge", Doc.of("into", Doc.of("db", "db2", "coll", "out")))),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(merge.get("ok")).as("$merge: " + merge).isEqualTo(1.0);
    }

    @Test
    void anyResourceNeverOpensSystemCollections() throws Exception {
        createRole("admin", "any", List.of(privilege(Doc.of("anyResource", true),
                "find", "insert", "update", "remove")), List.of());
        createUser("db1", "app", "pw", List.of(Map.of("role", "any", "db", "admin")));
        EmbeddedChannel ch = login(handler(null), "app", "db1", "pw");
        assertThat(code(send(ch, Doc.of("find", "system.users", "filter", Doc.of(), "$db", "admin")))).isEqualTo(13);
        assertThat(code(send(ch, Doc.of("find", "system.roles", "filter", Doc.of(), "$db", "admin")))).isEqualTo(13);
        assertThat(code(send(ch, Doc.of("insert", "system.users", "documents", List.of(Doc.of("_id", "x")),
                "$db", "admin")))).isEqualTo(13);
        Map<String, Object> agg = send(ch, Doc.of("aggregate", "c", "pipeline",
                List.of(Doc.of("$lookup", Doc.of("from", Doc.of("db", "admin", "coll", "system.users"),
                        "localField", "_id", "foreignField", "_id", "as", "u"))),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(code(agg)).isEqualTo(13);
        assertThat(code(send(ch, Doc.of("aggregate", "system.users", "pipeline",
                List.of(Doc.of("$changeStream", Doc.of())), "cursor", Doc.of(), "$db", "admin")))).isEqualTo(13);
    }

    @Test
    void noEscalationForRoleCreationUpdateDropAndGrant() throws Exception {
        createUser("db1", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));
        createUser("db1", "alice", "pw", List.of());
        createUser("admin", "rootrole", "pw", List.of(Map.of("role", "root", "db", "admin")));
        createRole("admin", "rootRole", List.of(privilege(resource("db2", ""), "find")), List.of());
        EmbeddedChannel admin = login(handler(null), "uadmin", "db1", "pw");

        assertThat(code(send(admin, Doc.of("createRole", "r1", "privileges",
                List.of(privilege(resource("db2", "c"), "find")), "roles", List.of(), "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(admin, Doc.of("createRole", "r1", "privileges",
                List.of(privilege(Doc.of("cluster", true), "serverStatus")), "roles", List.of(), "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(admin, Doc.of("createRole", "r1", "privileges",
                List.of(privilege(Doc.of("anyResource", true), "find")), "roles", List.of(), "$db", "db1")))).isEqualTo(13);

        assertThat(send(admin, Doc.of("createRole", "ownRole", "privileges",
                List.of(privilege(resource("db1", "c"), "find")), "roles", List.of(), "$db", "db1"))
                .get("ok")).isEqualTo(1.0);
        assertThat(code(send(admin, Doc.of("grantRolesToUser", "victim", "roles",
                List.of(Map.of("role", "root", "db", "admin")), "$db", "db1")))).isEqualTo(13);
        assertThat(send(admin, Doc.of("grantRolesToUser", "alice", "roles",
                List.of(Map.of("role", "ownRole", "db", "db1")), "$db", "db1")).get("ok")).isEqualTo(1.0);

        // a stored role from outside the command path still may not be rewritten or dropped
        assertThat(code(send(admin, Doc.of("updateRole", "rootRole", "privileges", List.of(),
                "roles", List.of(), "$db", "admin")))).isEqualTo(13);
        assertThat(code(send(admin, Doc.of("dropRole", "rootRole", "$db", "admin")))).isEqualTo(13);

        // root may do all of it
        EmbeddedChannel root = login(handler(null), "rootrole", "admin", "pw");
        assertThat(send(root, Doc.of("updateRole", "rootRole", "privileges", List.of(),
                "roles", List.of(), "$db", "admin")).get("ok")).isEqualTo(1.0);
    }

    @Test
    void mayGrantResolvesStoredCustomRoleContents() throws Exception {
        createUser("db1", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));
        // bypass command validation: a stored role on db1 that contains a privilege on db2
        drv.store("admin", "system.roles", List.of(Doc.of("_id", "db1.sneaky", "role", "sneaky", "db", "db1",
                "privileges", List.of(privilege(resource("db2", "c"), "find")), "roles", List.of())), null);
        EmbeddedChannel admin = login(handler(null), "uadmin", "db1", "pw");
        assertThat(code(send(admin, Doc.of("grantRolesToUser", "uadmin", "roles",
                List.of(Map.of("role", "sneaky", "db", "db1")), "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(admin, Doc.of("createRole", "child", "privileges", List.of(),
                "roles", List.of(Map.of("role", "sneaky", "db", "db1")), "$db", "db1")))).isEqualTo(13);
    }

    @Test
    @SuppressWarnings("unchecked")
    void changedAndDroppedRoleTakeEffectOnOpenConnectionAndEndStream() throws Exception {
        createRole("db1", "watchC", List.of(privilege(resource("db1", "c"), "find", "changeStream")), List.of());
        createUser("db1", "watcher", "pw", List.of("watchC"));
        EmbeddedChannel ch = login(handler(null), "watcher", "db1", "pw");

        assertThat(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")).get("ok")).isEqualTo(1.0);
        Map<String, Object> open = send(ch, Doc.of("aggregate", "c",
                "pipeline", List.of(Doc.of("$changeStream", Doc.of())), "cursor", Doc.of(), "$db", "db1"));
        assertThat(open.get("ok")).as("open stream: " + open).isEqualTo(1.0);
        long cursorId = ((Number) ((Map<String, Object>) open.get("cursor")).get("id")).longValue();

        updateRole("db1", "watchC", List.of(), List.of());
        clock.addAndGet(1000);
        assertThat(code(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);
        Map<String, Object> denied = send(ch, Doc.of("getMore", cursorId, "collection", "c",
                "maxTimeMS", 1, "$db", "db1"));
        assertThat(code(denied)).isEqualTo(13);
        assertThat(cursorManager.hasCursor(cursorId)).isFalse();

        updateRole("db1", "watchC", List.of(privilege(resource("db1", "c"), "find")), List.of());
        clock.addAndGet(1000);
        assertThat(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")).get("ok")).isEqualTo(1.0);

        Map<String, Object> drop = raw("db1", Doc.of("dropRole", "watchC"));
        assertThat(drop.get("ok")).isEqualTo(1.0);
        clock.addAndGet(1000);
        assertThat(code(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);
        List<Map<String, Object>> users = drv.find("admin", "system.users",
                Doc.of("_id", "db1.watcher"), null, null, 0, 1);
        assertThat((List<?>) users.get(0).get("roles")).isEmpty();
    }

    @Test
    void configuredRootUserStaysUntouchableForGrantAndRevoke() throws Exception {
        createUser("admin", "rootadm", "pw", List.of(Map.of("role", "root", "db", "admin")));
        createUser("db1", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));
        EmbeddedChannel admin = login(handler("rootadm"), "uadmin", "db1", "pw");
        assertThat(code(send(admin, Doc.of("grantRolesToUser", "rootadm", "roles",
                List.of(Map.of("role", "read", "db", "db1")), "$db", "admin")))).isEqualTo(13);
        assertThat(code(send(admin, Doc.of("revokeRolesFromUser", "rootadm", "roles",
                List.of(Map.of("role", "root", "db", "admin")), "$db", "admin")))).isEqualTo(13);
    }

    @Test
    void rolesInfoFormsAndAccess() throws Exception {
        createRole("db1", "mine", List.of(privilege(resource("db1", "c"), "find", "insert")), List.of());
        createRole("db1", "other", List.of(privilege(resource("db1", "c"), "find")), List.of());
        createUser("db1", "user", "pw", List.of("mine"));
        createUser("db1", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));

        EmbeddedChannel u = login(handler(null), "user", "db1", "pw");
        assertThat(send(u, Doc.of("rolesInfo", "mine", "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(u, Doc.of("rolesInfo", "other", "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(u, Doc.of("rolesInfo", 1, "$db", "db1")))).isEqualTo(13);

        EmbeddedChannel admin = login(handler(null), "uadmin", "db1", "pw");
        Map<String, Object> info = send(admin, Doc.of("rolesInfo", "mine", "showPrivileges", true, "$db", "db1"));
        assertThat(info.get("ok")).isEqualTo(1.0);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> roles = (List<Map<String, Object>>) info.get("roles");
        assertThat(roles).hasSize(1);
        assertThat((List<?>) roles.get(0).get("privileges")).hasSize(1);
        Map<String, Object> all = send(admin, Doc.of("rolesInfo", 1, "showBuiltinRoles", true, "$db", "db1"));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> allRoles = (List<Map<String, Object>>) all.get("roles");
        assertThat(allRoles).extracting(r -> r.get("role")).contains("mine", "other", "readWrite");
    }

    @Test
    void validationErrorsAndTypedCreateRole() throws Exception {
        assertThat(code(raw("db1", Doc.of("createRole", "x", "privileges", List.of(), "$db", "db1"))))
                .isEqualTo(2); // roles field missing
        assertThat(code(raw("db1", Doc.of("createRole", "read", "privileges", List.of(),
                "roles", List.of())))).isEqualTo(51002); // built-in name refused as an existing role
        assertThat(code(raw("db1", Doc.of("createRole", "x", "privileges",
                List.of(privilege(resource("db1", "c"), "noSuchAction")), "roles", List.of())))).isEqualTo(2);
        assertThat(code(raw("db1", Doc.of("createRole", "x", "privileges",
                List.of(privilege(Doc.of("db", "db1"), "find")), "roles", List.of())))).isEqualTo(2);
        assertThat(code(raw("db1", Doc.of("createRole", "x y", "privileges", List.of(),
                "roles", List.of())))).isEqualTo(2);
        createRole("db1", "dup", List.of(), List.of());
        assertThat(code(raw("db1", Doc.of("createRole", "dup", "privileges", List.of(),
                "roles", List.of())))).isEqualTo(51002);
        assertThat(code(raw("db1", Doc.of("updateRole", "missing", "privileges", List.of(),
                "roles", List.of())))).isEqualTo(31);
        assertThat(code(raw("db1", Doc.of("dropRole", "missing")))).isEqualTo(31);
        assertThat(code(raw("db1", Doc.of("grantRolesToUser", "nobody", "roles",
                List.of("dup"))))).isEqualTo(11);
        createUser("db1", "u", "pw", List.of());
        assertThat(code(raw("db1", Doc.of("grantRolesToUser", "u", "roles",
                List.of("missingRole"))))).isEqualTo(31);

        // inheritance cycle, also indirect through updateRole
        createRole("db1", "a", List.of(), List.of("dup"));
        createRole("db1", "b", List.of(), List.of("a"));
        assertThat(code(raw("db1", Doc.of("updateRole", "a", "roles", List.of("b"))))).isEqualTo(2);
        assertThat(code(raw("db1", Doc.of("updateRole", "dup", "roles", List.of("dup"))))).isEqualTo(2);

        // typed path works
        CreateRoleAdminCommand typed = new CreateRoleAdminCommand(null)
                .setRoleName("typed")
                .setDb("db1")
                .setPrivileges(List.of(new CreateRoleAdminCommand.Privilege()
                        .setActions(List.of("find"))
                        .setResource(new CreateRoleAdminCommand.Resource()
                                .setDb("db1").setCollection("c"))))
                .setRoles(List.of());
        Map<String, Object> typedRes = drv.readSingleAnswer(drv.runCommand(typed));
        assertThat(typedRes.get("ok")).as("typed createRole: " + typedRes).isEqualTo(1.0);

        // dropRole removes the role from users and from other roles
        createRole("db1", "parent", List.of(), List.of("typed"));
        createUser("db1", "holder", "pw", List.of("typed"));
        assertThat(raw("db1", Doc.of("dropRole", "typed")).get("ok")).isEqualTo(1.0);
        List<Map<String, Object>> users = drv.find("admin", "system.users",
                Doc.of("_id", "db1.holder"), null, null, 0, 1);
        assertThat((List<?>) users.get(0).get("roles")).isEmpty();
        List<Map<String, Object>> parent = drv.find("admin", "system.roles",
                Doc.of("_id", "db1.parent"), null, null, 0, 1);
        assertThat((List<?>) parent.get(0).get("roles")).isEmpty();
    }

    @Test
    @SuppressWarnings("unchecked")
    void connectionStatusListsInheritedRoles() throws Exception {
        createRole("db1", "base", List.of(privilege(resource("db1", "c"), "find")), List.of());
        createRole("db1", "top", List.of(), List.of("base"));
        createUser("db1", "u", "pw", List.of("top"));
        EmbeddedChannel ch = login(handler(null), "u", "db1", "pw");
        Map<String, Object> status = send(ch, Doc.of("connectionStatus", 1, "$db", "db1"));
        Map<String, Object> authInfo = (Map<String, Object>) status.get("authInfo");
        List<Map<String, Object>> roles = (List<Map<String, Object>>) authInfo.get("authenticatedUserRoles");
        assertThat(roles).extracting(r -> r.get("role")).contains("top", "base");
    }

    @Test
    void authorizationFalseSkipsCustomRoleEnforcement() throws Exception {
        createUser("db1", "nobody", "pw", List.of());
        MongoCommandHandler h = handler(null).setAuthorizationEnabled(false);
        EmbeddedChannel ch = login(h, "nobody", "db1", "pw");
        assertThat(send(ch, Doc.of("createRole", "free", "privileges", List.of(),
                "roles", List.of(), "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db2")).get("ok")).isEqualTo(1.0);
    }

    /** dropTarget deletes the target, so the rights to rename are not enough (#569). */
    @Test
    public void renamingOverATargetNeedsDropCollectionOnIt() throws Exception {
        createRole("db1", "renamer", List.of(privilege(resource("db1", "a"), "find", "remove", "dropCollection"),
                privilege(resource("db1", "b"), "insert", "createCollection")), List.of());
        createUser("db1", "rn", "pw", List.of(Map.of("role", "renamer", "db", "db1")));
        drv.store("db1", "a", new java.util.ArrayList<>(List.of(Doc.of("_id", 1))), null);
        drv.store("db1", "b", new java.util.ArrayList<>(List.of(Doc.of("_id", 2))), null);
        EmbeddedChannel rn = login(handler("root"), "rn", "db1", "pw");

        assertThat(code(send(rn, Doc.of("renameCollection", "db1.a", "to", "db1.b", "dropTarget", true, "$db", "admin"))))
                .isEqualTo(13);
        assertThat(code(send(rn, Doc.of("renameCollection", "db1.a", "to", "db1.b", "$db", "admin"))))
                .as("allowed, but the target exists").isEqualTo(48);
        assertThat(drv.find("db1", "b", Doc.of("_id", 2), null, null, 0, 0)).hasSize(1);
    }

    /** An upsert creates documents: update alone must not be enough, however the update is sent. */
    @Test
    public void anUpsertNeedsInsertToo() throws Exception {
        drv.store("db1", "a", new java.util.ArrayList<>(List.of(Doc.of("_id", 1, "v", 1))), null);
        createRole("db1", "updater", List.of(Doc.of("resource", Doc.of("db", "db1", "collection", "a"),
                "actions", List.of("update"))), List.of());
        createUser("db1", "u", "pw", List.of(Map.of("role", "updater", "db", "db1")));
        EmbeddedChannel u = login(handler("root"), "u", "db1", "pw");

        Map<String, Object> plain = Doc.of("q", Doc.of("_id", 1), "u", Doc.of("$set", Doc.of("v", 2)));
        Map<String, Object> upsert = Doc.of("q", Doc.of("_id", 9), "u", Doc.of("$set", Doc.of("v", 2)), "upsert", true);
        assertThat(send(u, Doc.of("update", "a", "updates", List.of(plain), "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(u, Doc.of("update", "a", "updates", List.of(plain, upsert), "$db", "db1")))).isEqualTo(13);

        Map<String, Object> op = Doc.of("update", 0, "filter", Doc.of("_id", 9), "updateMods",
                Doc.of("$set", Doc.of("v", 2)), "upsert", true);
        assertThat(code(send(u, Doc.of("bulkWrite", 1, "ops", List.of(op),
                "nsInfo", List.of(Doc.of("ns", "db1.a")), "$db", "admin")))).isEqualTo(13);
        assertThat(drv.find("db1", "a", Doc.of("_id", 9), null, null, 0, 0)).isEmpty();
    }

    /**
     * Each level inherits both roles of the level below, so there are 2^n paths but only 2n roles.
     * Walking every path would let a userAdmin of one database stall the server.
     */
    @Test
    public void widelySharedInheritanceStaysCheap() {
        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(20), this::wideInheritance);
    }

    private void wideInheritance() throws Exception {
        createUser("admin", "ua", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));
        EmbeddedChannel ua = login(handler("root"), "ua", "admin", "pw");
        List<Object> below = List.of(Doc.of("role", "read", "db", "db1"));
        for (int level = 0; level < 30; level++) {
            for (String side : List.of("l", "r")) {
                assertThat(send(ua, Doc.of("createRole", side + level, "privileges", List.of(), "roles", below,
                        "$db", "db1")).get("ok")).isEqualTo(1.0);
            }
            below = List.of(Doc.of("role", "l" + level, "db", "db1"), Doc.of("role", "r" + level, "db", "db1"));
        }
        createUser("db1", "deep", "pw", below);
        drv.store("db1", "a", new java.util.ArrayList<>(List.of(Doc.of("_id", 1))), null);
        EmbeddedChannel deep = login(handler("root"), "deep", "db1", "pw");
        assertThat(send(deep, Doc.of("find", "a", "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(deep, Doc.of("insert", "a", "documents", List.of(Doc.of("_id", 2)), "$db", "db1"))))
                .isEqualTo(13);
    }
}
