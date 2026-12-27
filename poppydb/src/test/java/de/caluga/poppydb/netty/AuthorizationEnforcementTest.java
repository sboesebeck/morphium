package de.caluga.poppydb.netty;

import com.ongres.scram.client.ChannelBindingPolicy;
import com.ongres.scram.client.ScramClient;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.ReplicationCoordinator;
import de.caluga.poppydb.auth.AuthenticatedUser;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.ongres.scram.common.StringPreparation.SASL_PREPARATION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Role enforcement at the wire handler (#506 package C), including the review supplements:
 * deny-by-default, user-command rules, database-name validation, filtered currentOp/listDatabases,
 * change-stream re-check, flow-control re-check and the switch.
 */
public class AuthorizationEnforcementTest {

    private InMemoryDriver drv;
    private final AtomicInteger msgId = new AtomicInteger(1);
    private final AtomicLong clock = new AtomicLong(1_000_000L);
    private WatchCursorManager cursorManager;
    private FindCursorRegistry findCursorRegistry;
    private CursorOwners cursorOwners;
    private OpRegistry opRegistry;

    @BeforeEach
    public void setup() throws Exception {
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
    public void tearDown() {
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

    private MongoCommandHandler handler(boolean auth, boolean authorization) {
        MessagingOptimizer optimizer = new MessagingOptimizer(drv);
        optimizer.setWatchCursorManager(cursorManager);
        MongoCommandHandler h = new MongoCommandHandler(drv, cursorManager, findCursorRegistry, optimizer,
                new AtomicInteger(1), "localhost", 17017, "rs0", List.of("localhost:17017"), true,
                "localhost:17017", 0, () -> null)
                .setAuthRequired(auth)
                .setAuthorizationEnabled(authorization)
                .setRoleLookup(new RoleLookup(drv, () -> false, clock::get))
                .setCursorOwners(cursorOwners)
                .setOpRegistry(opRegistry)
                .setWarningClock(clock::get);
        return h;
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

    private void rawCommand(String db, Map<String, Object> cmd) throws Exception {
        Map<String, Object> res = drv.readSingleAnswer(drv.runCommand(
                new GenericCommand(drv).setCmdData(cmd).setDb(db)));
        assertThat(res.get("ok")).as("raw command " + cmd + ": " + res).isEqualTo(1.0);
    }

    private void createUser(String db, String user, String pwd, List<Object> roles) throws Exception {
        Map<String, Object> cmd = new LinkedHashMap<>();
        cmd.put("createUser", user);
        cmd.put("pwd", pwd);
        cmd.put("roles", roles);
        rawCommand(db, cmd);
    }

    private void setRoles(String db, String user, List<Object> roles) throws Exception {
        Map<String, Object> cmd = new LinkedHashMap<>();
        cmd.put("updateUser", user);
        cmd.put("roles", roles);
        rawCommand(db, cmd);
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
    public void readWriteOnOwnDbAllowedAndEveryOtherDbDenied() throws Exception {
        createUser("db1", "app", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        EmbeddedChannel ch = login(handler(true, true), "app", "db1", "pw");

        assertThat(send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)),
                "$db", "db1")).get("ok")).isEqualTo(1.0);
        assertThat(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")).get("ok")).isEqualTo(1.0);

        Map<String, Object> otherInsert = send(ch, Doc.of("insert", "c", "documents",
                List.of(Doc.of("_id", 2)), "$db", "db2"));
        assertThat(otherInsert.get("ok")).isEqualTo(0.0);
        assertThat(code(otherInsert)).isEqualTo(13);

        Map<String, Object> otherFind = send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db2"));
        assertThat(code(otherFind)).isEqualTo(13);
    }

    @Test
    public void clusterMonitorOnlyCannotAdminister() throws Exception {
        createUser("admin", "mon", "pw", List.of(Map.of("role", "clusterMonitor", "db", "admin")));
        EmbeddedChannel ch = login(handler(true, true), "mon", "admin", "pw");

        assertThat(send(ch, Doc.of("serverStatus", 1, "$db", "admin")).get("ok")).isEqualTo(1.0);
        assertThat(code(send(ch, Doc.of("shutdown", 1, "$db", "admin")))).isEqualTo(13);
        assertThat(code(send(ch, Doc.of("createUser", "x", "pwd", "p", "roles", List.of(), "$db", "db1"))))
                .isEqualTo(13);
        assertThat(code(send(ch, Doc.of("dumpNow", 1, "$db", "admin")))).isEqualTo(13);
        assertThat(code(send(ch, Doc.of("killOp", 1, "op", 1, "$db", "admin")))).isEqualTo(13);
    }

    @Test
    public void userAdminCannotEscalateAndUnknownRolesAnswer31OnlyToUserAdmins() throws Exception {
        createUser("db1", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));
        createUser("db1", "reader", "pw2", List.of(Map.of("role", "read", "db", "db1")));
        EmbeddedChannel admin = login(handler(true, true), "uadmin", "db1", "pw");
        EmbeddedChannel reader = login(handler(true, true), "reader", "db1", "pw2");

        Map<String, Object> escalate = send(admin, Doc.of("createUser", "evil", "pwd", "p",
                "roles", List.of(Map.of("role", "root", "db", "admin")), "$db", "db1"));
        assertThat(code(escalate)).isEqualTo(13);

        Map<String, Object> unknown = send(admin, Doc.of("createUser", "x", "pwd", "p",
                "roles", List.of("noSuchRole"), "$db", "db1"));
        assertThat(unknown.get("ok")).isEqualTo(0.0);
        assertThat(code(unknown)).isEqualTo(31);
        assertThat(unknown.get("codeName")).isEqualTo("RoleNotFound");

        Map<String, Object> unknownUpdate = send(admin, Doc.of("updateUser", "x",
                "roles", List.of("noSuchRole"), "$db", "db1"));
        assertThat(code(unknownUpdate)).isEqualTo(31);

        Map<String, Object> hidden = send(reader, Doc.of("createUser", "x", "pwd", "p",
                "roles", List.of("noSuchRole"), "$db", "db1"));
        assertThat(code(hidden)).as("a caller without userAdmin learns nothing about roles").isEqualTo(13);
    }

    @Test
    public void systemUsersProtectedFromAnyDatabaseRoles() throws Exception {
        createUser("admin", "any", "pw", List.of(Map.of("role", "readWriteAnyDatabase", "db", "admin")));
        EmbeddedChannel ch = login(handler(true, true), "any", "admin", "pw");

        assertThat(code(send(ch, Doc.of("find", "system.users", "filter", Doc.of(), "$db", "admin"))))
                .isEqualTo(13);
        assertThat(code(send(ch, Doc.of("insert", "system.users", "documents",
                List.of(Doc.of("_id", "admin.evil")), "$db", "admin")))).isEqualTo(13);
    }

    @Test
    public void twoUsersWithSameNameInDifferentDatabasesHaveDifferentRights() throws Exception {
        createUser("db1", "bob", "pw1", List.of(Map.of("role", "readWrite", "db", "db1")));
        createUser("db2", "bob", "pw2", List.of(Map.of("role", "read", "db", "db2")));
        EmbeddedChannel ch1 = login(handler(true, true), "bob", "db1", "pw1");
        EmbeddedChannel ch2 = login(handler(true, true), "bob", "db2", "pw2");

        assertThat(send(ch1, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)), "$db", "db1"))
                .get("ok")).isEqualTo(1.0);
        assertThat(code(send(ch2, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 2)), "$db", "db2"))))
                .isEqualTo(13);
        assertThat(send(ch2, Doc.of("find", "c", "filter", Doc.of(), "$db", "db2")).get("ok")).isEqualTo(1.0);
    }

    @Test
    public void withdrawnRoleAndDroppedUserTakeEffectOnAnOpenConnection() throws Exception {
        createUser("db1", "bob", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        EmbeddedChannel ch = login(handler(true, true), "bob", "db1", "pw");
        assertThat(send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)), "$db", "db1"))
                .get("ok")).isEqualTo(1.0);

        setRoles("db1", "bob", List.of(Map.of("role", "read", "db", "db1")));
        clock.addAndGet(1000);
        assertThat(code(send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 2)), "$db", "db1"))))
                .isEqualTo(13);

        rawCommand("db1", Doc.of("dropUser", "bob"));
        clock.addAndGet(1000);
        assertThat(code(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1")))).isEqualTo(13);
    }

    @Test
    public void switchOffBehavesLikeSix() throws Exception {
        createUser("db1", "bob", "pw", List.of());
        EmbeddedChannel ch = login(handler(true, false), "bob", "db1", "pw");

        assertThat(send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)), "$db", "db1"))
                .get("ok")).isEqualTo(1.0);
        assertThat(send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db2")).get("ok")).isEqualTo(1.0);
    }

    @Test
    public void unsupportedAndUnknownCommandsKeepTheirAnswerOrder() throws Exception {
        createUser("db1", "reader", "pw", List.of(Map.of("role", "read", "db", "db1")));
        createUser("admin", "boss", "pw2", List.of(Map.of("role", "clusterAdmin", "db", "admin")));
        EmbeddedChannel reader = login(handler(true, true), "reader", "db1", "pw");
        EmbeddedChannel boss = login(handler(true, true), "boss", "admin", "pw2");

        Map<String, Object> unsupported = send(reader, Doc.of("profile", 1, "$db", "db1"));
        assertThat(code(unsupported)).as("unsupported command must not leak to a reader").isEqualTo(13);

        Map<String, Object> unsupportedBoss = send(boss, Doc.of("profile", 1, "$db", "db1"));
        assertThat(code(unsupportedBoss)).isEqualTo(115);

        Map<String, Object> unknown = send(reader, Doc.of("atlasVersion", 1, "$db", "admin"));
        assertThat(code(unknown)).isEqualTo(59);
        assertThat(unknown.get("codeName")).isEqualTo("CommandNotFound");
    }

    @Test
    public void getCmdLineOptsIsNotPreauthAndNeedsClusterMonitor() throws Exception {
        createUser("db1", "reader", "pw", List.of(Map.of("role", "read", "db", "db1")));
        createUser("admin", "mon", "pw2", List.of(Map.of("role", "clusterMonitor", "db", "admin")));
        EmbeddedChannel anon = new EmbeddedChannel(handler(true, true));
        assertThat(code(send(anon, Doc.of("getCmdLineOpts", 1, "$db", "admin")))).isEqualTo(13);

        EmbeddedChannel reader = login(handler(true, true), "reader", "db1", "pw");
        assertThat(code(send(reader, Doc.of("getCmdLineOpts", 1, "$db", "admin")))).isEqualTo(13);

        EmbeddedChannel mon = login(handler(true, true), "mon", "admin", "pw2");
        assertThat(send(mon, Doc.of("getCmdLineOpts", 1, "$db", "admin")).get("ok")).isEqualTo(1.0);
    }

    @Test
    public void invalidDatabaseNamesAreRejectedForSaslStartAndUserCommands() throws Exception {
        createUser("admin", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "admin")));
        for (String bad : List.of("admin.x", "admin x", "admin/x", "admin\\x", "admin$x")) {
            EmbeddedChannel anon = new EmbeddedChannel(handler(true, true));
            Map<String, Object> sasl = send(anon, Doc.of("saslStart", 1, "mechanism", "SCRAM-SHA-256",
                    "payload", new byte[0], "$db", bad));
            assertThat(code(sasl)).as("saslStart $db=" + bad).isEqualTo(2);

            EmbeddedChannel admin = login(handler(true, true), "uadmin", "admin", "pw");
            Map<String, Object> userCmd = send(admin, Doc.of("createUser", "x", "pwd", "p",
                    "roles", List.of(), "$db", bad));
            int expectedUserCode = bad.equals("admin$x") ? 2 : 73;
            assertThat(code(userCmd)).as("createUser $db=" + bad).isEqualTo(expectedUserCode);
            assertThat(code(send(admin, Doc.of("dropUser", "x", "$db", bad))))
                    .as("dropUser $db=" + bad).isEqualTo(expectedUserCode);
            assertThat(code(send(admin, Doc.of("usersInfo", 1, "$db", bad))))
                    .as("usersInfo $db=" + bad).isEqualTo(expectedUserCode);
        }
    }

    @Test
    public void userAdminCannotChangeOrDropHighPrivilegeTargetsOrRoot() throws Exception {
        createUser("admin", "root", "rootpw", List.of(Map.of("role", "root", "db", "admin")));
        createUser("db1", "boss", "pw", List.of(Map.of("role", "root", "db", "admin")));
        createUser("db1", "cross", "pw", List.of(Map.of("role", "readWrite", "db", "db2")));
        createUser("admin", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "db1")));
        createUser("admin", "rootrole", "pw", List.of(Map.of("role", "root", "db", "admin")));
        createUser("db1", "normal", "pw", List.of(Map.of("role", "read", "db", "db1")));

        EmbeddedChannel adminDb1 = login(handler(true, true), "uadmin", "admin", "pw");
        // rootUser is not configured on this handler; the stored root-role target still counts
        assertThat(code(send(adminDb1, Doc.of("updateUser", "boss", "pwd", "new", "$db", "db1"))))
                .isEqualTo(13);
        assertThat(code(send(adminDb1, Doc.of("dropUser", "boss", "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(adminDb1, Doc.of("updateUser", "cross", "pwd", "new", "$db", "db1"))))
                .isEqualTo(13);
        assertThat(code(send(adminDb1, Doc.of("dropUser", "cross", "$db", "db1")))).isEqualTo(13);
        assertThat(code(send(adminDb1, Doc.of("updateUser", "root", "pwd", "new", "$db", "admin"))))
                .isEqualTo(13);
        assertThat(code(send(adminDb1, Doc.of("dropUser", "root", "$db", "admin")))).isEqualTo(13);
        // a normal user on the same db stays manageable
        assertThat(send(adminDb1, Doc.of("updateUser", "normal", "pwd", "new", "$db", "db1")).get("ok"))
                .isEqualTo(1.0);

        EmbeddedChannel withRootRole = login(handler(true, true), "rootrole", "admin", "pw");
        assertThat(send(withRootRole, Doc.of("updateUser", "cross", "pwd", "new2", "$db", "db1")).get("ok"))
                .isEqualTo(1.0);
        assertThat(send(withRootRole, Doc.of("dropUser", "boss", "$db", "db1")).get("ok"))
                .isEqualTo(1.0);
    }

    @Test
    public void configuredRootUserIsProtectedEvenWithoutStoredRoles() throws Exception {
        createUser("admin", "root", "rootpw", List.of());
        createUser("admin", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "admin")));
        MongoCommandHandler h = handler(true, true).setRootUser("root");
        EmbeddedChannel uadmin = login(h, "uadmin", "admin", "pw");

        assertThat(code(send(uadmin, Doc.of("updateUser", "root", "pwd", "hijack", "$db", "admin"))))
                .isEqualTo(13);
        assertThat(code(send(uadmin, Doc.of("dropUser", "root", "$db", "admin")))).isEqualTo(13);

        EmbeddedChannel root = login(handler(true, true).setRootUser("root"), "root", "admin", "rootpw");
        assertThat(send(root, Doc.of("connectionStatus", 1, "$db", "admin")).get("ok")).isEqualTo(1.0);
    }

    @Test
    public void aMissingRootUserCannotBeCreatedByAUserAdmin() throws Exception {
        createUser("admin", "uadmin", "pw", List.of(Map.of("role", "userAdmin", "db", "admin")));
        createUser("admin", "rootrole", "pw", List.of(Map.of("role", "root", "db", "admin")));
        Map<String, Object> create = Doc.of("createUser", "root", "pwd", "hijack", "roles", List.of(), "$db", "admin");

        // whoever knows the password of "root" on admin is the cluster identity
        EmbeddedChannel uadmin = login(handler(true, true).setRootUser("root"), "uadmin", "admin", "pw");
        assertThat(code(send(uadmin, create))).isEqualTo(13);
        // the name is only special on admin, and only while it is the configured root user
        assertThat(send(uadmin, Doc.of("createUser", "root", "pwd", "x", "roles", List.of(), "$db", "db1")).get("ok"))
                .isEqualTo(1.0);

        EmbeddedChannel withRootRole = login(handler(true, true).setRootUser("root"), "rootrole", "admin", "pw");
        assertThat(send(withRootRole, create).get("ok")).isEqualTo(1.0);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void listDatabasesAndCurrentOpAreFilteredByUser() throws Exception {
        drv.store("db1", "c", List.of(Doc.of("_id", 1)), null);
        drv.store("db2", "c", List.of(Doc.of("_id", 1)), null);
        createUser("db1", "reader", "pw", List.of(Map.of("role", "read", "db", "db1")));
        createUser("admin", "mon", "pw2", List.of(Map.of("role", "clusterMonitor", "db", "admin")));
        OpRegistry.OpEntry foreign = opRegistry.register("find", Doc.of("find", "c", "$db", "db2"),
                "10.0.0.9:1", new AuthenticatedUser("db2", "other"));

        EmbeddedChannel reader = login(handler(true, true), "reader", "db1", "pw");
        Map<String, Object> dbs = send(reader, Doc.of("listDatabases", 1, "$db", "admin"));
        List<String> names = new ArrayList<>();
        for (Map<String, Object> d : (List<Map<String, Object>>) dbs.get("databases")) {
            names.add((String) d.get("name"));
        }
        assertThat(names).contains("db1").doesNotContain("db2");

        Map<String, Object> op = send(reader, Doc.of("currentOp", 1, "$db", "admin"));
        List<Map<String, Object>> inprog = (List<Map<String, Object>>) op.get("inprog");
        assertThat(inprog).noneMatch(o -> ((Number) o.get("opid")).longValue() == foreign.getOpid());

        Map<String, Object> agg = send(reader, Doc.of("aggregate", 1, "pipeline",
                List.of(Doc.of("$currentOp", Doc.of())), "$db", "admin"));
        List<Map<String, Object>> batch = (List<Map<String, Object>>)
                ((Map<String, Object>) agg.get("cursor")).get("firstBatch");
        assertThat(batch).noneMatch(o -> ((Number) o.get("opid")).longValue() == foreign.getOpid());

        EmbeddedChannel mon = login(handler(true, true), "mon", "admin", "pw2");
        Map<String, Object> monDbs = send(mon, Doc.of("listDatabases", 1, "$db", "admin"));
        List<String> monNames = new ArrayList<>();
        for (Map<String, Object> d : (List<Map<String, Object>>) monDbs.get("databases")) {
            monNames.add((String) d.get("name"));
        }
        assertThat(monNames).contains("db1", "db2");

        Map<String, Object> monOp = send(mon, Doc.of("currentOp", 1, "$db", "admin"));
        List<Map<String, Object>> monInprog = (List<Map<String, Object>>) monOp.get("inprog");
        assertThat(monInprog).anyMatch(o -> ((Number) o.get("opid")).longValue() == foreign.getOpid());

        Map<String, Object> monAgg = send(mon, Doc.of("aggregate", 1, "pipeline",
                List.of(Doc.of("$currentOp", Doc.of())), "$db", "admin"));
        List<Map<String, Object>> monBatch = (List<Map<String, Object>>)
                ((Map<String, Object>) monAgg.get("cursor")).get("firstBatch");
        assertThat(monBatch).anyMatch(o -> ((Number) o.get("opid")).longValue() == foreign.getOpid());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void changeStreamIsRecheckedOnEveryGetMore() throws Exception {
        createUser("db1", "watcher", "pw", List.of(Map.of("role", "read", "db", "db1")));
        EmbeddedChannel ch = login(handler(true, true), "watcher", "db1", "pw");

        Map<String, Object> open = send(ch, Doc.of("aggregate", "c",
                "pipeline", List.of(Doc.of("$changeStream", Doc.of())),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(open.get("ok")).as("open change stream: " + open).isEqualTo(1.0);
        long cursorId = ((Number) ((Map<String, Object>) open.get("cursor")).get("id")).longValue();
        assertThat(cursorId).isNotZero();

        setRoles("db1", "watcher", List.of(Map.of("role", "read", "db", "db2")));
        clock.addAndGet(1000);

        Map<String, Object> denied = send(ch, Doc.of("getMore", cursorId, "collection", "c",
                "maxTimeMS", 1, "$db", "db1"));
        assertThat(denied.get("ok")).isEqualTo(0.0);
        assertThat(code(denied)).isEqualTo(13);
        assertThat(cursorManager.hasCursor(cursorId)).as("the withdrawn role ends the stream").isFalse();
    }

    @Test
    public void deniedWarningIsRateLimitedWithInjectableClock() throws Exception {
        createUser("db1", "reader", "pw", List.of(Map.of("role", "read", "db", "db1")));
        MongoCommandHandler h = handler(true, true);
        EmbeddedChannel ch = login(h, "reader", "db1", "pw");

        send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)), "$db", "db1"));
        clock.addAndGet(30_000);
        send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 2)), "$db", "db1"));
        assertThat(h.deniedWarningCount()).isEqualTo(1);
        clock.addAndGet(60_000);
        send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 3)), "$db", "db1"));
        assertThat(h.deniedWarningCount()).isEqualTo(2);
    }

    @Test
    public void parkedWriteIsCheckedWithTheRolesValidWhenItRuns() throws Exception {
        createUser("db1", "writer", "pw", List.of(Map.of("role", "readWrite", "db", "db1")));
        cursorManager.setCursorQueueByteBudget(6 * 1024);
        cursorManager.setReplicationFlowControlSettings(new ReplicationFlowControlSettings(true, 50, 25, 10_000));
        AtomicBoolean syncing = new AtomicBoolean(false);
        MessagingOptimizer optimizer = new MessagingOptimizer(drv);
        optimizer.setWatchCursorManager(cursorManager);
        MongoCommandHandler h = new MongoCommandHandler(drv, cursorManager, findCursorRegistry, optimizer,
                new AtomicInteger(1), "localhost", 17017, "rs0", List.of("localhost:17017"), true,
                "localhost:17017", 0, () -> new ReplicationCoordinator(3), null, syncing::get)
                .setAuthRequired(true)
                .setRoleLookup(new RoleLookup(drv, () -> false, clock::get))
                .setCursorOwners(cursorOwners);
        EmbeddedChannel ch = login(h, "writer", "db1", "pw");

        WatchCommand wcmd = new WatchCommand(drv).setDb("db1").setColl("c").setMaxTimeMS(30000);
        long replCursor = cursorManager.createWatchCursor(drv, wcmd, true, "member-a:27017");
        for (int i = 0; i < 3; i++) {
            drv.store("db1", "c", List.of(Doc.of("_id", "fill-" + i, "payload", "x".repeat(1024))), null);
        }
        for (int i = 0; i < 250 && !cursorManager.replicationFlowControl().isEngaged(); i++) {
            Thread.sleep(20);
        }
        assertThat(cursorManager.replicationFlowControl().isEngaged()).isTrue();

        Map<String, Object> insert = Doc.of("insert", "c", "documents",
                List.of(Doc.of("_id", "parked")), "$db", "db1");
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(insert);
        ch.writeInbound(msg);
        ch.runPendingTasks();
        Object parked = ch.readOutbound();
        assertThat(parked).as("the write is parked").isNull();

        // while the write waits, the role is withdrawn
        setRoles("db1", "writer", List.of(Map.of("role", "read", "db", "db1")));
        clock.addAndGet(1000);

        while (cursorManager.bufferedEventCount(replCursor) > 0) {
            cursorManager.getMore(replCursor, 100).get(5, TimeUnit.SECONDS);
        }
        ch.runPendingTasks();
        OpMsg reply = ch.readOutbound();
        for (int i = 0; reply == null && i < 100; i++) {
            ch.runPendingTasks();
            Thread.sleep(10);
            reply = ch.readOutbound();
        }
        assertThat(reply).isNotNull();
        Map<String, Object> answer = reply.getFirstDoc();
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(code(answer)).isEqualTo(13);
        assertThat(drv.count("db1", "c", Doc.of("_id", "parked"), null, null)).isZero();
    }
}
