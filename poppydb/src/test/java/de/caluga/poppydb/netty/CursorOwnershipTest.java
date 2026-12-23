package de.caluga.poppydb.netty;

import com.ongres.scram.client.ChannelBindingPolicy;
import com.ongres.scram.client.ScramClient;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.auth.RoleLookup;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.ongres.scram.common.StringPreparation.SASL_PREPARATION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Cursor ownership (#506 package B, plan 2.4): find, aggregate, tailable and change stream
 * cursors remember who opened them. getMore, killCursors and poppyCursorAlive by somebody else
 * answer code 13; the owner reads on undisturbed. The cluster identity may do everything, and
 * without --auth nothing changes.
 */
public class CursorOwnershipTest {

    private InMemoryDriver drv;
    private WatchCursorManager cursorManager;
    private FindCursorRegistry findCursorRegistry;
    private CursorOwners cursorOwners;
    private final AtomicInteger msgId = new AtomicInteger(1);

    @BeforeEach
    public void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
        cursorManager = new WatchCursorManager();
        findCursorRegistry = new FindCursorRegistry();
        cursorOwners = new CursorOwners();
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

    private MongoCommandHandler handler(boolean authRequired, String rootUser) {
        MongoCommandHandler h = new MongoCommandHandler(drv, cursorManager, findCursorRegistry, null,
                new AtomicInteger(1), "localhost", 17017, "rs0", List.of("localhost:17017"), true,
                "localhost:17017", 0, () -> null);
        h.setAuthRequired(authRequired);
        h.setRoleLookup(new RoleLookup(drv, () -> false));
        h.setCursorOwners(cursorOwners);
        if (rootUser != null) {
            h.setRootUser(rootUser);
        }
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

    private void createUser(String db, String user, String pwd) throws Exception {
        CreateUserAdminCommand cmd = new CreateUserAdminCommand(null).setUserName(user).setPwd(pwd)
                .setRoles(List.of(Map.of("role", "readWrite", "db", db)));
        cmd.setDb(db);
        Map<String, Object> res = drv.readSingleAnswer(drv.runCommand(cmd));
        assertThat(res.get("ok")).as("createUser " + user + "@" + db + ": " + res).isEqualTo(1.0);
    }

    private EmbeddedChannel loggedIn(String user, String db, String pwd) throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(handler(true, null));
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

    private void insertDocs(String db, String coll, int count) {
        List<Map<String, Object>> docs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            docs.add(Doc.of("_id", i, "v", i));
        }
        drv.insert(db, coll, docs, null, true);
    }

    @SuppressWarnings("unchecked")
    private long openFindCursor(EmbeddedChannel ch, String db, String coll) {
        Map<String, Object> reply = send(ch, Doc.of("find", coll, "filter", Doc.of(),
                "batchSize", 1, "$db", db));
        assertThat(reply.get("ok")).as("find: " + reply).isEqualTo(1.0);
        Map<String, Object> cursor = (Map<String, Object>) reply.get("cursor");
        long id = ((Number) cursor.get("id")).longValue();
        assertThat(id).as("cursor is open").isNotZero();
        return id;
    }

    @Test
    public void foreignGetMoreIsRefusedAndTheOwnerGetsTheRest() throws Exception {
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        long cursorId = openFindCursor(owner, "db1", "coll");

        Map<String, Object> refused = send(other, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat(refused.get("ok")).isEqualTo(0.0);
        assertThat((Integer) refused.get("code")).as("foreign getMore: " + refused).isEqualTo(13);

        // the owner still gets the complete rest
        List<Object> rest = new ArrayList<>();
        long id = cursorId;
        while (id != 0L) {
            Map<String, Object> reply = send(owner, Doc.of("getMore", id, "collection", "coll", "$db", "db1"));
            assertThat(reply.get("ok")).isEqualTo(1.0);
            Map<String, Object> cursor = (Map<String, Object>) reply.get("cursor");
            rest.addAll((List<?>) cursor.get("nextBatch"));
            id = ((Number) cursor.get("id")).longValue();
        }
        assertThat(rest).hasSize(2);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void foreignKillCursorsListsTheIdAndKeepsTheCursor() throws Exception {
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        long cursorId = openFindCursor(owner, "db1", "coll");

        Map<String, Object> reply = send(other, Doc.of("killCursors", "coll", "cursors", List.of(cursorId), "$db", "db1"));
        assertThat(reply.get("cursorsKilled")).as("foreign killCursors: " + reply).isEqualTo(List.of());
        assertThat((List<Object>) reply.get("cursorsNotFound")).containsExactly(cursorId);

        Map<String, Object> getMore = send(owner, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat(getMore.get("ok")).as("the cursor is still alive").isEqualTo(1.0);

        Map<String, Object> ownKill = send(owner, Doc.of("killCursors", "coll", "cursors", List.of(cursorId), "$db", "db1"));
        assertThat((List<Object>) ownKill.get("cursorsKilled")).containsExactly(cursorId);
    }

    @Test
    public void foreignPoppyCursorAliveIsRefused() throws Exception {
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        long cursorId = openFindCursor(owner, "db1", "coll");

        Map<String, Object> refused = send(other, Doc.of("poppyCursorAlive", cursorId, "$db", "admin"));
        assertThat(refused.get("ok")).isEqualTo(0.0);
        assertThat((Integer) refused.get("code")).as("foreign poppyCursorAlive: " + refused).isEqualTo(13);

        Map<String, Object> own = send(owner, Doc.of("poppyCursorAlive", cursorId, "$db", "admin"));
        assertThat(own.get("ok")).as("the owner may ask: " + own).isEqualTo(1.0);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void aggregateCursorBelongsToTheUserWhoOpenedIt() throws Exception {
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        Map<String, Object> reply = send(owner, Doc.of("aggregate", "coll",
                "pipeline", List.of(Doc.of("$match", Doc.of())),
                "cursor", Doc.of("batchSize", 1), "$db", "db1"));
        assertThat(reply.get("ok")).as("aggregate: " + reply).isEqualTo(1.0);
        long cursorId = ((Number) ((Map<String, Object>) reply.get("cursor")).get("id")).longValue();
        assertThat(cursorId).isNotZero();

        Map<String, Object> refused = send(other, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat((Integer) refused.get("code")).as("foreign aggregate getMore: " + refused).isEqualTo(13);

        Map<String, Object> own = send(owner, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat(own.get("ok")).as("owner reads on: " + own).isEqualTo(1.0);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void changeStreamCursorBelongsToTheUserWhoOpenedIt() throws Exception {
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        Map<String, Object> reply = send(owner, Doc.of("aggregate", 1,
                "pipeline", List.of(Doc.of("$changeStream", Doc.of())),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(reply.get("ok")).as("change stream: " + reply).isEqualTo(1.0);
        long cursorId = ((Number) ((Map<String, Object>) reply.get("cursor")).get("id")).longValue();

        Map<String, Object> refused = send(other, Doc.of("getMore", cursorId, "collection", "1", "$db", "db1"));
        assertThat((Integer) refused.get("code")).as("foreign change stream getMore: " + refused).isEqualTo(13);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void tailableCursorBelongsToTheUserWhoOpenedIt() throws Exception {
        insertDocs("db1", "coll", 1);
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        Map<String, Object> reply = send(owner, Doc.of("find", "coll", "filter", Doc.of(),
                "tailable", true, "batchSize", 1, "$db", "db1"));
        assertThat(reply.get("ok")).as("tailable find: " + reply).isEqualTo(1.0);
        long cursorId = ((Number) ((Map<String, Object>) reply.get("cursor")).get("id")).longValue();
        assertThat(cursorId).as("tailable cursor is open").isNotZero();

        Map<String, Object> refused = send(other, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat((Integer) refused.get("code")).as("foreign tailable getMore: " + refused).isEqualTo(13);
    }

    @Test
    public void clusterIdentityMayReadAnyCursor() throws Exception {
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        createUser("admin", "root", "rootpw");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");

        long cursorId = openFindCursor(owner, "db1", "coll");

        EmbeddedChannel rootCh = new EmbeddedChannel(handler(true, "root"));
        ScramClient client = ScramClient.builder()
                .advertisedMechanisms(List.of("SCRAM-SHA-256"))
                .username("root")
                .password("rootpw".toCharArray())
                .channelBindingPolicy(ChannelBindingPolicy.DISABLE)
                .stringPreparation(SASL_PREPARATION)
                .build();
        Map<String, Object> first = send(rootCh, Doc.of("saslStart", 1, "mechanism", "SCRAM-SHA-256",
                "payload", client.clientFirstMessage().toString().getBytes(StandardCharsets.UTF_8),
                "options", Doc.of("skipEmptyExchange", true), "$db", "admin"));
        client.serverFirstMessage(new String((byte[]) first.get("payload"), StandardCharsets.UTF_8));
        assertThat(send(rootCh, Doc.of("saslContinue", 1, "conversationId", first.get("conversationId"),
                "payload", client.clientFinalMessage().toString().getBytes(StandardCharsets.UTF_8),
                "$db", "admin")).get("ok")).isEqualTo(1.0);

        Map<String, Object> getMore = send(rootCh, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat(getMore.get("ok")).as("cluster identity may read any cursor: " + getMore).isEqualTo(1.0);
    }

    @Test
    public void authorizationDisabledTurnsTheOwnerCheckOff() throws Exception {
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");

        MongoCommandHandler otherHandler = handler(true, null).setAuthorizationEnabled(false);
        EmbeddedChannel other = new EmbeddedChannel(otherHandler);
        ScramClient client = ScramClient.builder()
                .advertisedMechanisms(List.of("SCRAM-SHA-256"))
                .username("other")
                .password("pw2".toCharArray())
                .channelBindingPolicy(ChannelBindingPolicy.DISABLE)
                .stringPreparation(SASL_PREPARATION)
                .build();
        Map<String, Object> first = send(other, Doc.of("saslStart", 1, "mechanism", "SCRAM-SHA-256",
                "payload", client.clientFirstMessage().toString().getBytes(StandardCharsets.UTF_8),
                "options", Doc.of("skipEmptyExchange", true), "$db", "db1"));
        client.serverFirstMessage(new String((byte[]) first.get("payload"), StandardCharsets.UTF_8));
        assertThat(send(other, Doc.of("saslContinue", 1, "conversationId", first.get("conversationId"),
                "payload", client.clientFinalMessage().toString().getBytes(StandardCharsets.UTF_8),
                "$db", "db1")).get("ok")).isEqualTo(1.0);

        long cursorId = openFindCursor(owner, "db1", "coll");

        Map<String, Object> getMore = send(other, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat(getMore.get("ok")).as("check is off: " + getMore).isEqualTo(1.0);
    }

    @Test
    public void withoutAuthAnyConnectionMayReadACursor() throws Exception {
        insertDocs("db1", "coll", 3);
        EmbeddedChannel ch1 = new EmbeddedChannel(handler(false, null));
        EmbeddedChannel ch2 = new EmbeddedChannel(handler(false, null));

        long cursorId = openFindCursor(ch1, "db1", "coll");

        Map<String, Object> getMore = send(ch2, Doc.of("getMore", cursorId, "collection", "coll", "$db", "db1"));
        assertThat(getMore.get("ok")).as("without --auth nothing changes: " + getMore).isEqualTo(1.0);
    }
}
