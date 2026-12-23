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
import java.util.concurrent.atomic.AtomicLong;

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

    /** A command that may be answered asynchronously (watch path); pumps the embedded loop. */
    private Map<String, Object> sendAsync(EmbeddedChannel ch, Map<String, Object> cmd) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        OpMsg reply = null;
        long deadline = System.currentTimeMillis() + 3000;
        while (reply == null && System.currentTimeMillis() < deadline) {
            ch.runPendingTasks();
            reply = ch.readOutbound();
            if (reply == null) {
                Thread.sleep(10);
            }
        }
        assertThat(reply).as("no reply for " + cmd.keySet().iterator().next()).isNotNull();
        return reply.getFirstDoc();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void collidingAggregateCursorCannotTakeOverAChangeStream() throws Exception {
        insertDocs("db1", "coll", 2);
        createUser("db1", "victim", "pw1");
        createUser("db1", "attacker", "pw2");
        EmbeddedChannel victim = loggedIn("victim", "db1", "pw1");
        EmbeddedChannel attacker = loggedIn("attacker", "db1", "pw2");

        Map<String, Object> cs = send(victim, Doc.of("aggregate", 1,
                "pipeline", List.of(Doc.of("$changeStream", Doc.of())),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(cs.get("ok")).isEqualTo(1.0);
        long changeStreamId = ((Number) ((Map<String, Object>) cs.get("cursor")).get("id")).longValue();

        // the attacker walks the driver's cursor id sequence with aggregate cursors: with
        // overlapping id ranges one of them lands on the change stream's id and takes it over
        for (int i = 0; i < 1100; i++) {
            Map<String, Object> agg = send(attacker, Doc.of("aggregate", "coll",
                    "pipeline", List.of(Doc.of("$match", Doc.of())),
                    "cursor", Doc.of("batchSize", 1), "$db", "db1"));
            assertThat(agg.get("ok")).as("aggregate " + i + ": " + agg).isEqualTo(1.0);
        }

        Map<String, Object> refused = sendAsync(attacker, Doc.of("getMore", changeStreamId, "collection", "1",
                "maxTimeMS", 50, "$db", "db1"));
        assertThat(refused.get("ok")).as("attacker reads someone else's change stream: " + refused).isEqualTo(0.0);
        assertThat((Integer) refused.get("code")).isEqualTo(13);
    }

    @Test
    public void getMoreOnAnUnknownCursorAnswersAsWithoutAuth() throws Exception {
        createUser("db1", "bob", "pw1");
        EmbeddedChannel auth = loggedIn("bob", "db1", "pw1");
        EmbeddedChannel open = new EmbeddedChannel(handler(false, null));

        Map<String, Object> cmd = Doc.of("getMore", 987_654_321L, "collection", "coll",
                "maxTimeMS", 50, "$db", "db1");
        Map<String, Object> withAuth = send(auth, cmd);
        Map<String, Object> withoutAuth = send(open, cmd);

        assertThat(withAuth.get("ok")).as("auth: " + withAuth + " / open: " + withoutAuth)
                .isEqualTo(withoutAuth.get("ok"));
        assertThat(withAuth.get("code")).isEqualTo(withoutAuth.get("code"));

        Map<String, Object> kill = Doc.of("killCursors", "coll", "cursors", List.of(987_654_321L), "$db", "db1");
        Map<String, Object> killAuth = send(auth, kill);
        Map<String, Object> killOpen = send(open, kill);
        assertThat(killAuth.get("ok")).isEqualTo(killOpen.get("ok"));
        assertThat(killAuth.get("cursorsNotFound")).as("unknown cursor looks the same as before")
                .isEqualTo(killOpen.get("cursorsNotFound"));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void ownerStillGetsHistoryLostForAnEndedChangeStream() throws Exception {
        createUser("db1", "owner", "pw1");
        createUser("db1", "other", "pw2");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");
        EmbeddedChannel other = loggedIn("other", "db1", "pw2");

        Map<String, Object> cs = send(owner, Doc.of("aggregate", 1,
                "pipeline", List.of(Doc.of("$changeStream", Doc.of())),
                "cursor", Doc.of(), "$db", "db1"));
        assertThat(cs.get("ok")).isEqualTo(1.0);
        long cursorId = ((Number) ((Map<String, Object>) cs.get("cursor")).get("id")).longValue();

        cursorManager.failAllUnservable("ChangeStreamHistoryLost: resume window lost");

        Map<String, Object> refused = send(other, Doc.of("getMore", cursorId, "collection", "1",
                "maxTimeMS", 50, "$db", "db1"));
        assertThat((Integer) refused.get("code")).as("foreign user on an ended stream: " + refused).isEqualTo(13);

        Map<String, Object> reply = sendAsync(owner, Doc.of("getMore", cursorId, "collection", "1",
                "maxTimeMS", 50, "$db", "db1"));
        assertThat((Integer) reply.get("code")).as("owner still gets the 286: " + reply).isEqualTo(286);
    }

    @SuppressWarnings("unchecked")
    @Test
    public void oldButUsedChangeStreamSurvivesPruning() throws Exception {
        AtomicLong clock = new AtomicLong(1_000_000L);
        cursorOwners = new CursorOwners(id -> cursorManager.hasCursor(id) || findCursorRegistry.containsKey(id),
                clock::get, 2, 1_000L);
        insertDocs("db1", "coll", 3);
        createUser("db1", "owner", "pw1");
        EmbeddedChannel owner = loggedIn("owner", "db1", "pw1");

        Map<String, Object> cs = send(owner, Doc.of("aggregate", 1,
                "pipeline", List.of(Doc.of("$changeStream", Doc.of())),
                "cursor", Doc.of(), "$db", "db1"));
        long csId = ((Number) ((Map<String, Object>) cs.get("cursor")).get("id")).longValue();

        // two hours later - for a messaging change stream that is the normal case
        clock.addAndGet(7_200_000L);

        // cursors that die without the handler knowing (idle sweeper, driver side close)
        List<Long> dead = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            dead.add(openFindCursor(owner, "db1", "coll"));
        }
        for (Long id : dead) {
            findCursorRegistry.remove(id);
        }
        // one more cursor crosses the bound and triggers the prune
        openFindCursor(owner, "db1", "coll");

        Map<String, Object> reply = sendAsync(owner, Doc.of("getMore", csId, "collection", "1",
                "maxTimeMS", 50, "$db", "db1"));
        assertThat(reply.get("ok")).as("the living change stream kept its owner: " + reply).isEqualTo(1.0);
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
