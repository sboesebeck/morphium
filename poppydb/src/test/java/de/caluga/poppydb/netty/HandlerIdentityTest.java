package de.caluga.poppydb.netty;

import com.ongres.scram.client.ChannelBindingPolicy;
import com.ongres.scram.client.ScramClient;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.auth.AuthenticatedUser;
import de.caluga.poppydb.auth.RoleLookup;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.ongres.scram.common.StringPreparation.SASL_PREPARATION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The handler's per-connection identity (#506 package B): a user is (db, name) - the db comes
 * from {@code $db} of saslStart - and lifecycle rules around login, failed login, a second
 * login, two interleaved SASL conversations and logout. {@code connectionStatus} reports the
 * real user, its db and the stored roles.
 */
public class HandlerIdentityTest {

    private InMemoryDriver drv;
    private final AtomicInteger msgId = new AtomicInteger(1);

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    public void tearDown() {
        if (drv != null) {
            drv.close();
        }
    }

    private MongoCommandHandler handler(boolean authRequired) {
        MongoCommandHandler h = new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017",
                0, () -> null);
        h.setAuthRequired(authRequired);
        h.setRoleLookup(new RoleLookup(drv, () -> false));
        return h;
    }

    private Map<String, Object> send(EmbeddedChannel ch, Map<String, Object> cmd) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        OpMsg reply = ch.readOutbound();
        assertThat(reply).as("no reply for " + cmd.keySet().iterator().next()).isNotNull();
        return reply.getFirstDoc();
    }

    private void createUser(String db, String user, String pwd, List<Map<String, String>> roles) throws Exception {
        CreateUserAdminCommand cmd = new CreateUserAdminCommand(null).setUserName(user).setPwd(pwd).setRoles(roles);
        cmd.setDb(db);
        Map<String, Object> res = drv.readSingleAnswer(drv.runCommand(cmd));
        assertThat(res.get("ok")).as("createUser " + user + "@" + db + ": " + res).isEqualTo(1.0);
    }

    private ScramClient scramClient(String user, String pwd) {
        return ScramClient.builder()
                .advertisedMechanisms(List.of("SCRAM-SHA-256"))
                .username(user)
                .password(pwd.toCharArray())
                .channelBindingPolicy(ChannelBindingPolicy.DISABLE)
                .stringPreparation(SASL_PREPARATION)
                .build();
    }

    private Map<String, Object> saslStart(EmbeddedChannel ch, ScramClient client, String db) {
        return send(ch, Doc.of("saslStart", 1, "mechanism", "SCRAM-SHA-256",
                "payload", client.clientFirstMessage().toString().getBytes(StandardCharsets.UTF_8),
                "options", Doc.of("skipEmptyExchange", true), "$db", db));
    }

    private Map<String, Object> saslContinue(EmbeddedChannel ch, ScramClient client, Object conversationId, String db) {
        return send(ch, Doc.of("saslContinue", 1, "conversationId", conversationId,
                "payload", client.clientFinalMessage().toString().getBytes(StandardCharsets.UTF_8), "$db", db));
    }

    /** Full SCRAM-SHA-256 exchange on the given auth database. */
    private Map<String, Object> login(EmbeddedChannel ch, String user, String db, String pwd) throws Exception {
        ScramClient client = scramClient(user, pwd);
        Map<String, Object> first = saslStart(ch, client, db);
        assertThat(first.get("ok")).as("saslStart: " + first).isEqualTo(1.0);
        client.serverFirstMessage(new String((byte[]) first.get("payload"), StandardCharsets.UTF_8));
        return saslContinue(ch, client, first.get("conversationId"), db);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> authInfo(EmbeddedChannel ch) {
        Map<String, Object> reply = send(ch, Doc.of("connectionStatus", 1, "$db", "admin"));
        assertThat(reply.get("ok")).isEqualTo(1.0);
        return (Map<String, Object>) reply.get("authInfo");
    }

    @Test
    public void connectionStatusReportsUserDbAndRoles() throws Exception {
        createUser("db1", "bob", "pw1", List.of(Map.of("role", "readWrite", "db", "db1")));
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));

        assertThat(login(ch, "bob", "db1", "pw1").get("ok")).isEqualTo(1.0);

        Map<String, Object> info = authInfo(ch);
        List<Map<String, Object>> users = (List<Map<String, Object>>) info.get("authenticatedUsers");
        assertThat(users).hasSize(1);
        assertThat(users.get(0)).containsEntry("user", "bob").containsEntry("db", "db1");
        List<Map<String, Object>> roles = (List<Map<String, Object>>) info.get("authenticatedUserRoles");
        assertThat(roles).hasSize(1);
        assertThat(roles.get(0)).containsEntry("role", "readWrite").containsEntry("db", "db1");
    }

    @Test
    public void twoUsersWithTheSameNameInTwoDatabases() throws Exception {
        createUser("db1", "bob", "pw1", List.of(Map.of("role", "readWrite", "db", "db1")));
        createUser("db2", "bob", "pw2", List.of(Map.of("role", "read", "db", "db2")));

        EmbeddedChannel ch1 = new EmbeddedChannel(handler(true));
        EmbeddedChannel ch2 = new EmbeddedChannel(handler(true));

        assertThat(login(ch1, "bob", "db1", "pw1").get("ok")).isEqualTo(1.0);
        assertThat(login(ch2, "bob", "db2", "pw2").get("ok")).isEqualTo(1.0);

        Map<String, Object> info1 = authInfo(ch1);
        Map<String, Object> info2 = authInfo(ch2);
        assertThat(((List<Map<String, Object>>) info1.get("authenticatedUsers")).get(0)).containsEntry("db", "db1");
        assertThat(((List<Map<String, Object>>) info1.get("authenticatedUserRoles")).get(0))
                .containsEntry("role", "readWrite");
        assertThat(((List<Map<String, Object>>) info2.get("authenticatedUsers")).get(0)).containsEntry("db", "db2");
        assertThat(((List<Map<String, Object>>) info2.get("authenticatedUserRoles")).get(0))
                .containsEntry("role", "read");

        // bob@db1 cannot log in against db2's bob
        EmbeddedChannel ch3 = new EmbeddedChannel(handler(true));
        assertThat(login(ch3, "bob", "db2", "pw1").get("ok")).isEqualTo(0.0);
        assertThat((List<?>) authInfo(ch3).get("authenticatedUsers")).isEmpty();
    }

    @Test
    public void failedLoginLeavesNoIdentity() throws Exception {
        createUser("db1", "bob", "pw1", List.of());
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));

        ScramClient wrong = scramClient("bob", "wrongpw");
        Map<String, Object> first = saslStart(ch, wrong, "db1");
        assertThat(first.get("ok")).isEqualTo(1.0); // server does not know the password yet
        wrong.serverFirstMessage(new String((byte[]) first.get("payload"), StandardCharsets.UTF_8));
        Map<String, Object> finalReply = saslContinue(ch, wrong, first.get("conversationId"), "db1");
        assertThat(finalReply.get("ok")).as("wrong password: " + finalReply).isEqualTo(0.0);

        assertThat((List<?>) authInfo(ch).get("authenticatedUsers")).isEmpty();
        Map<String, Object> find = send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1"));
        assertThat((Integer) find.get("code")).isEqualTo(13);
    }

    @Test
    public void logoutDropsTheIdentity() throws Exception {
        createUser("db1", "bob", "pw1", List.of());
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));
        assertThat(login(ch, "bob", "db1", "pw1").get("ok")).isEqualTo(1.0);

        assertThat(send(ch, Doc.of("logout", 1, "$db", "admin")).get("ok")).isEqualTo(1.0);

        assertThat((List<?>) authInfo(ch).get("authenticatedUsers")).isEmpty();
        Map<String, Object> find = send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1"));
        assertThat((Integer) find.get("code")).isEqualTo(13);
    }

    @Test
    public void secondLoginOnOneConnectionReplacesTheIdentity() throws Exception {
        createUser("db1", "bob", "pw1", List.of(Map.of("role", "read", "db", "db1")));
        createUser("db2", "alice", "pw2", List.of(Map.of("role", "readWrite", "db", "db2")));
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));

        assertThat(login(ch, "bob", "db1", "pw1").get("ok")).isEqualTo(1.0);
        assertThat(login(ch, "alice", "db2", "pw2").get("ok")).isEqualTo(1.0);

        List<Map<String, Object>> users = (List<Map<String, Object>>) authInfo(ch).get("authenticatedUsers");
        assertThat(users).hasSize(1);
        assertThat(users.get(0)).containsEntry("user", "alice").containsEntry("db", "db2");
    }

    @Test
    public void secondSaslStartDropsTheOldIdentity() throws Exception {
        createUser("db1", "bob", "pw1", List.of());
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));
        assertThat(login(ch, "bob", "db1", "pw1").get("ok")).isEqualTo(1.0);

        // a new saslStart (e.g. an attempted second login) must not leave bob logged in
        ScramClient other = scramClient("bob", "wrongpw");
        saslStart(ch, other, "db1");

        Map<String, Object> find = send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1"));
        assertThat((Integer) find.get("code")).as("old identity is gone: " + find).isEqualTo(13);
    }

    @Test
    public void saslContinueCannotPromoteANameOfAnotherConversation() throws Exception {
        createUser("db1", "alice", "pw-alice", List.of(Map.of("role", "read", "db", "db1")));
        createUser("db1", "bob", "pw-bob", List.of(Map.of("role", "read", "db", "db1")));
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));

        // interleaved: alice's conversation is started first, bob's second - then alice's finishes
        ScramClient alice = scramClient("alice", "pw-alice");
        ScramClient bob = scramClient("bob", "pw-bob");
        Map<String, Object> aliceStart = saslStart(ch, alice, "db1");
        Map<String, Object> bobStart = saslStart(ch, bob, "db1");
        assertThat(aliceStart.get("ok")).isEqualTo(1.0);
        assertThat(bobStart.get("ok")).isEqualTo(1.0);

        alice.serverFirstMessage(new String((byte[]) aliceStart.get("payload"), StandardCharsets.UTF_8));
        Map<String, Object> aliceDone = saslContinue(ch, alice, aliceStart.get("conversationId"), "db1");
        assertThat(aliceDone.get("ok")).isEqualTo(1.0);

        // the verified name is alice - never bob, whose conversation was never completed
        List<Map<String, Object>> users = (List<Map<String, Object>>) authInfo(ch).get("authenticatedUsers");
        assertThat(users).hasSize(1);
        assertThat(users.get(0)).as("only the verified conversation authenticates").containsEntry("user", "alice");
    }

    @Test
    public void saslContinueForAnUnknownConversationDoesNotAuthenticate() throws Exception {
        createUser("db1", "bob", "pw1", List.of());
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));

        // another connection's conversation id, or one this connection never started
        Map<String, Object> reply = send(ch, Doc.of("saslContinue", 1, "conversationId", 4711,
                "payload", new byte[0], "$db", "db1"));
        assertThat(reply.get("ok")).isEqualTo(0.0);
        assertThat((List<?>) authInfo(ch).get("authenticatedUsers")).isEmpty();
    }

    @Test
    public void changedRoleAndDroppedUserShowUpOnAnOpenConnection() throws Exception {
        createUser("db1", "bob", "pw1", List.of(Map.of("role", "read", "db", "db1")));
        java.util.concurrent.atomic.AtomicLong clock = new java.util.concurrent.atomic.AtomicLong(1_000_000L);
        MongoCommandHandler h = new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017",
                0, () -> null);
        h.setAuthRequired(true);
        h.setRoleLookup(new RoleLookup(drv, () -> false, clock::get));
        EmbeddedChannel ch = new EmbeddedChannel(h);
        assertThat(login(ch, "bob", "db1", "pw1").get("ok")).isEqualTo(1.0);

        assertThat(((List<Map<String, Object>>) authInfo(ch).get("authenticatedUserRoles")).get(0))
                .containsEntry("role", "read");

        Map<String, Object> update = new java.util.LinkedHashMap<>();
        update.put("updateUser", "bob");
        update.put("roles", List.of(Map.of("role", "readWrite", "db", "db1")));
        update.put("$db", "db1");
        drv.readSingleAnswer(drv.runCommand(
                new de.caluga.morphium.driver.commands.GenericCommand(drv).setCmdData(update).setDb("db1")));

        clock.addAndGet(500);
        assertThat(((List<Map<String, Object>>) authInfo(ch).get("authenticatedUserRoles")).get(0))
                .as("still cached before 1 s").containsEntry("role", "read");

        clock.addAndGet(500);
        assertThat(((List<Map<String, Object>>) authInfo(ch).get("authenticatedUserRoles")).get(0))
                .as("the changed role is visible").containsEntry("role", "readWrite");

        Map<String, Object> drop = new java.util.LinkedHashMap<>();
        drop.put("dropUser", "bob");
        drop.put("$db", "db1");
        drv.readSingleAnswer(drv.runCommand(
                new de.caluga.morphium.driver.commands.GenericCommand(drv).setCmdData(drop).setDb("db1")));

        clock.addAndGet(1000);
        assertThat((List<?>) authInfo(ch).get("authenticatedUserRoles")).as("dropped user has no roles").isEmpty();
    }

    @Test
    public void withoutAuthNothingChanges() throws Exception {
        createUser("db1", "bob", "pw1", List.of(Map.of("role", "read", "db", "db1")));
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));

        Map<String, Object> find = send(ch, Doc.of("find", "c", "filter", Doc.of(), "$db", "db1"));
        assertThat(find.get("ok")).isEqualTo(1.0);
        assertThat((List<?>) authInfo(ch).get("authenticatedUsers")).isEmpty();
    }

    @Test
    public void clusterIdentityIsTheConfiguredRootUserOnAdminOnly() throws Exception {
        createUser("admin", "root", "pw1", List.of());
        createUser("db1", "root", "pw2", List.of());
        MongoCommandHandler h = handler(true).setRootUser("root");
        EmbeddedChannel ch = new EmbeddedChannel(h);

        assertThat(login(ch, "root", "db1", "pw2").get("ok")).isEqualTo(1.0);
        assertThat(h.isClusterIdentity(new AuthenticatedUser("db1", "root"))).isFalse();

        assertThat(login(ch, "root", "admin", "pw1").get("ok")).isEqualTo(1.0);
        assertThat(h.isClusterIdentity(new AuthenticatedUser("admin", "root"))).isTrue();
        assertThat(h.isClusterIdentity(new AuthenticatedUser("admin", "other"))).isFalse();
        assertThat(h.isClusterIdentity(null)).isFalse();
        // no configured root user: nobody is the cluster identity
        assertThat(handler(true).isClusterIdentity(new AuthenticatedUser("admin", "root"))).isFalse();
    }
}
