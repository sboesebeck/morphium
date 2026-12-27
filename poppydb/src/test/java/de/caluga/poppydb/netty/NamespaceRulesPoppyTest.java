package de.caluga.poppydb.netty;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.auth.RoleLookup;
import de.caluga.poppydb.messaging.MessagingOptimizer;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import java.nio.file.Path;
import io.netty.channel.embedded.EmbeddedChannel;
import com.ongres.scram.client.ChannelBindingPolicy;
import com.ongres.scram.client.ScramClient;
import static com.ongres.scram.common.StringPreparation.SASL_PREPARATION;

/** #551 part B / C8 T3: the namespace rules at the PoppyDB wire handler. */
public class NamespaceRulesPoppyTest {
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
        drv.setNamespaceChecks(false);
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

    private MongoCommandHandler handler(boolean auth) {
        MessagingOptimizer optimizer = new MessagingOptimizer(drv);
        optimizer.setWatchCursorManager(cursorManager);
        return new MongoCommandHandler(drv, cursorManager, findCursorRegistry, optimizer,
                new AtomicInteger(1), "localhost", 17017, "rs0", List.of("localhost:17017"), true,
                "localhost:17017", 0, () -> null)
                .setAuthRequired(auth)
                .setAuthorizationEnabled(auth)
                .setCursorOwners(cursorOwners)
                .setOpRegistry(opRegistry)
                .setWarningClock(clock::get)
                .setRoleLookup(new RoleLookup(drv, () -> false));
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

    private static int code(Map<String, Object> reply) {
        return reply.get("code") instanceof Number n ? n.intValue() : 0;
    }

    private List<String> databaseNames(EmbeddedChannel ch) {
        Map<String, Object> reply = send(ch, Doc.of("listDatabases", 1, "$db", "admin"));
        List<String> names = new ArrayList<>();
        for (Object o : (List<?>) reply.get("databases")) {
            names.add(String.valueOf(((Map<?, ?>) o).get("name")));
        }
        return names;
    }

    private List<String> collectionNames(EmbeddedChannel ch, String db) {
        Map<String, Object> reply = send(ch, Doc.of("listCollections", 1, "nameOnly", true, "$db", db));
        List<String> names = new ArrayList<>();
        Map<?, ?> cursor = (Map<?, ?>) reply.get("cursor");
        if (cursor != null && cursor.get("firstBatch") instanceof List<?> batch) {
            for (Object o : batch) {
                names.add(String.valueOf(((Map<?, ?>) o).get("name")));
            }
        }
        return names;
    }

    private void createUser(String user, String pwd) throws Exception {
        CreateUserAdminCommand cmd = new CreateUserAdminCommand(null).setUserName(user).setPwd(pwd)
                .setRoles(List.of(Map.of("role", "readWrite", "db", "authtestdb")));
        cmd.setDb("admin");
        Map<String, Object> res = drv.readSingleAnswer(drv.runCommand(cmd));
        assertThat(res.get("ok")).isEqualTo(1.0);
    }

    private Map<String, Object> authenticate(EmbeddedChannel ch, String user, String pwd) throws Exception {
        ScramClient client = ScramClient.builder()
                .advertisedMechanisms(java.util.List.of("SCRAM-SHA-256"))
                .username(user)
                .password(pwd.toCharArray())
                .channelBindingPolicy(ChannelBindingPolicy.DISABLE)
                .stringPreparation(SASL_PREPARATION)
                .build();
        Map<String, Object> first = send(ch, Doc.of("saslStart", 1, "mechanism", "SCRAM-SHA-256",
                "payload", client.clientFirstMessage().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "options", Doc.of("skipEmptyExchange", true), "$db", "admin"));
        assertThat(first.get("ok")).as("saslStart: " + first).isEqualTo(1.0);
        client.serverFirstMessage(new String((byte[]) first.get("payload"), java.nio.charset.StandardCharsets.UTF_8));
        return send(ch, Doc.of("saslContinue", 1, "conversationId", first.get("conversationId"),
                "payload", client.clientFinalMessage().toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                "$db", "admin"));
    }

    @Test
    public void wireRefusalsAndNoCreation() {
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        assertThat(code(send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)),
                "$db", "a/b")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("insert", "a$b", "documents", List.of(Doc.of("_id", 1)),
                "$db", "w22_wire")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("find", "$a", "filter", Doc.of(), "$db", "w22_wire"))))
                .isEqualTo(73);
        assertThat(code(send(ch, Doc.of("create", "system.foo", "$db", "w22_wire")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("aggregate", "src", "pipeline",
                List.of(Doc.of("$out", Doc.of("db", "../x", "coll", "c"))), "cursor", Doc.of(),
                "$db", "w22_wire")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("bulkWrite", 1, "ops", List.of(),
                "nsInfo", List.of(Doc.of("ns", "w22_wire.a$b")), "$db", "admin")))).isEqualTo(73);
        assertThat(drv.exists("./x")).isFalse();
        assertThat(drv.exists("./x", "c")).isFalse();
        assertThat(drv.exists("a/b")).isFalse();
        assertThat(drv.exists("w22_wire")).isFalse();
        // count on a collection with '$' passes validation; getMore on $cmd.aggregate is level 1 only
        assertThat(send(ch, Doc.of("count", "a$b", "$db", "w22_wire")).get("ok")).isEqualTo(1.0);
        Map<String, Object> getMore = send(ch, Doc.of("getMore", 123L, "collection", "$cmd.aggregate",
                "$db", "w22_wire"));
        assertThat(code(getMore)).isNotEqualTo(73);
        ch.finish();
    }

    @Test
    public void unknownCommandAndCompressedMessage() throws Exception {
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        assertThat(code(send(ch, Doc.of("noSuchCommandAtAll", 1, "$db", "w22_wire")))).isEqualTo(59);

        OpMsg inner = new OpMsg();
        inner.setMessageId(msgId.incrementAndGet());
        inner.setFirstDoc(Doc.of("insert", "a$b", "documents", List.of(Doc.of("_id", 1)),
                "$db", "w22_wire"));
        OpCompressed compressed = new OpCompressed();
        compressed.setMessageId(inner.getMessageId());
        compressed.setOriginalOpCode(OpMsg.OP_CODE);
        compressed.setCompressedMessage(inner.getPayload());
        ch.writeInbound(compressed);
        ch.runPendingTasks();
        OpMsg reply = ch.readOutbound();
        assertThat(reply).isNotNull();
        assertThat(code(reply.getFirstDoc())).isEqualTo(73);
        ch.finish();
    }

    @Test
    public void authNoLoginLevel1OnlyAndNoExistenceLeak() {
        drv.setDatabase("a b", new ConcurrentHashMap<>(Map.of(".a", new ArrayList<>())));
        EmbeddedChannel ch = new EmbeddedChannel(handler(true));
        // existing invalid name still gets 73, without the C4 existence lookup
        assertThat(code(send(ch, Doc.of("find", ".a", "$db", "a b")))).isEqualTo(73);
        // level 2 is hidden behind the login gate: 13
        assertThat(code(send(ch, Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)),
                "$db", "w22_wire")))).isEqualTo(13);
        ch.finish();
    }

    @Test
    public void existingInvalidNamespaceStaysReachable() {
        Map<String, List<Map<String, Object>>> db = new ConcurrentHashMap<>();
        List<Map<String, Object>> coll = new ArrayList<>();
        coll.add(Doc.of("_id", 1, "v", "x"));
        db.put(".a", coll);
        db.put("a$b", new ArrayList<>(List.of(Doc.of("_id", 2))));
        drv.setDatabase("a b", db);
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));

        Map<String, Object> find = send(ch, Doc.of("find", ".a", "filter", Doc.of(), "$db", "a b"));
        assertThat(find.get("ok")).isEqualTo(1.0);
        Map<String, Object> missing = send(ch, Doc.of("find", "missing", "filter", Doc.of(), "$db", "a b"));
        assertThat(missing.get("ok")).isEqualTo(1.0);
        assertThat(drv.exists("a b", "missing")).isFalse();

        assertThat(code(send(ch, Doc.of("insert", ".a", "documents", List.of(Doc.of("_id", 3)),
                "$db", "a b")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("insert", "a$b", "documents", List.of(Doc.of("_id", 3)),
                "$db", "a b")))).isEqualTo(73);

        assertThat(send(ch, Doc.of("drop", ".a", "$db", "a b")).get("ok")).isEqualTo(1.0);
        assertThat(drv.exists("a b", ".a")).isFalse();
        ch.finish();
    }
    @Test
    public void restoreKeepsInvalidNamespacesAndWarnsOnce(@TempDir Path tmp) throws Exception {
        PoppyDB first = new PoppyDB(0, "127.0.0.1", 10, 10);
        first.setDumpDirectory(tmp.toFile());
        try {
            Map<String, List<Map<String, Object>>> db = new ConcurrentHashMap<>();
            db.put(".a", new ArrayList<>(List.of(Doc.of("_id", 1))));
            db.put("a$b", new ArrayList<>(List.of(Doc.of("_id", 2))));
            first.getDriver().setDatabase("a b", db);
            first.getDriver().setDatabase("a$c", new ConcurrentHashMap<>(
                    Map.of("c", new ArrayList<>(List.of(Doc.of("_id", 3))))));
            first.dumpNow();
        } finally {
            first.shutdown();
        }

        PoppyDB second = new PoppyDB(0, "127.0.0.1", 10, 10);
        second.setDumpDirectory(tmp.toFile());
        Logger logger = (Logger) LoggerFactory.getLogger(PoppyDB.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.list = new java.util.concurrent.CopyOnWriteArrayList<>();
        appender.start();
        logger.addAppender(appender);
        try {
            second.restoreFromDump();
            assertThat(second.getDriver().exists("a b", ".a")).isTrue();
            assertThat(second.getDriver().exists("a b", "a$b")).isTrue();
            assertThat(second.getDriver().exists("a$c", "c")).isTrue();
            List<String> warnings = appender.list.stream()
                    .filter(e -> e.getLevel().toInt() >= ch.qos.logback.classic.Level.WARN.toInt())
                    .map(ILoggingEvent::getFormattedMessage)
                    .filter(m -> m.contains("namespace"))
                    .toList();
            long dbWarnings = warnings.stream().filter(m -> m.contains("Database 'a b'")).count();
            assertThat(dbWarnings).isEqualTo(1);
            assertThat(warnings.stream().filter(m -> m.contains(".a") || m.contains("a$b")).count())
                    .isGreaterThanOrEqualTo(2);
        } finally {
            logger.detachAppender(appender);
            second.shutdown();
        }
    }


    @Test
    public void readsWithoutExistingCollectionNeverCreateNamespaces() {
        Map<String, List<Map<String, Object>>> db = new ConcurrentHashMap<>();
        db.put("keep", new ArrayList<>(List.of(Doc.of("_id", 1))));
        drv.setDatabase("a b", db);
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        List<String> dbsBefore = databaseNames(ch);
        List<String> collsBefore = collectionNames(ch, "a b");
        for (String readDb : List.of("w22_missing_read", "a b")) {
            for (String coll : List.of("missing", "a$b", "system.foo")) {
                send(ch, Doc.of("count", coll, "query", Doc.of(), "$db", readDb));
                send(ch, Doc.of("distinct", coll, "key", "_id", "$db", readDb));
                send(ch, Doc.of("aggregate", coll, "pipeline", List.of(), "cursor", Doc.of(), "$db", readDb));
                send(ch, Doc.of("aggregate", coll, "pipeline", List.of(Doc.of("$lookup",
                        Doc.of("from", coll, "localField", "_id", "foreignField", "_id", "as", "z"))),
                        "cursor", Doc.of(), "$db", readDb));
                send(ch, Doc.of("aggregate", coll, "pipeline", List.of(Doc.of("$graphLookup",
                        Doc.of("from", coll, "startWith", "$_id", "connectFromField", "_id",
                                "connectToField", "_id", "as", "g"))),
                        "cursor", Doc.of(), "$db", readDb));
                send(ch, Doc.of("aggregate", coll, "pipeline", List.of(Doc.of("$unionWith", coll)),
                        "cursor", Doc.of(), "$db", readDb));
                send(ch, Doc.of("explain", Doc.of("find", coll, "filter", Doc.of()), "$db", readDb));
                send(ch, Doc.of("explain", Doc.of("count", coll, "query", Doc.of()), "$db", readDb));
                send(ch, Doc.of("listIndexes", coll, "$db", readDb));
                send(ch, Doc.of("collStats", coll, "$db", readDb));
                send(ch, Doc.of("dbHash", 1, "$db", readDb));
                send(ch, Doc.of("listCollections", 1, "$db", readDb));
                send(ch, Doc.of("mapReduce", coll, "map", "function(){}", "reduce", "function(){}",
                        "out", Doc.of("inline", 1), "$db", readDb));
                send(ch, Doc.of("validate", coll, "$db", readDb));
            }
            send(ch, Doc.of("dbStats", 1, "$db", readDb));
            send(ch, Doc.of("find", "missing", "filter", Doc.of(), "$db", readDb));
        }
        assertThat(drv.exists("w22_missing_read")).isFalse();
        assertThat(drv.getDatabase("a b").keySet()).containsExactlyInAnyOrderElementsOf(collsBefore);
        assertThat(databaseNames(ch)).isEqualTo(dbsBefore);
        assertThat(collectionNames(ch, "a b")).isEqualTo(collsBefore);
        ch.finish();
    }

    @Test
    public void dropOfAMissingCollectionCreatesNoDatabase() {
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        for (String db : List.of("w22_missing_drop", "w22$missing_drop")) {
            send(ch, Doc.of("drop", "c", "$db", db));
            assertThat(drv.exists(db)).as(db).isFalse();
        }
        ch.finish();
    }

    @Test
    public void existingDollarCollectionCanBeRenamedAway() {
        Map<String, List<Map<String, Object>>> db = new ConcurrentHashMap<>();
        db.put("a$b", new ArrayList<>(List.of(Doc.of("_id", 1))));
        drv.setDatabase("w22_away", db);
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        Map<String, Object> answer = send(ch, Doc.of("renameCollection", "w22_away.a$b", "to", "w22_away.good",
                "$db", "admin"));
        assertThat(answer.get("ok")).isEqualTo(1.0);
        assertThat(drv.getDatabase("w22_away").keySet()).containsExactly("good");
        assertThat(drv.getDatabase("w22_away").get("good")).hasSize(1);
        ch.finish();
    }

    @Test
    public void wrongTypedDropDoesNotDrop5AndWrongTypesAreCoded() {
        Map<String, List<Map<String, Object>>> db = new ConcurrentHashMap<>();
        db.put("5", new ArrayList<>(List.of(Doc.of("_id", 1, "v", "x"))));
        drv.setDatabase("w22_wire", db);
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        assertThat(code(send(ch, Doc.of("drop", 5, "$db", "w22_wire")))).isEqualTo(73);
        assertThat(drv.exists("w22_wire", "5")).isTrue();
        assertThat(drv.getDatabase("w22_wire").get("5")).hasSize(1);
        assertThat(code(send(ch, Doc.of("find", 5, "$db", "w22_wire")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("aggregate", Map.of("x", 1), "pipeline", List.of(),
                "cursor", Doc.of(), "$db", "w22_wire")))).isEqualTo(73);
        assertThat(code(send(ch, Doc.of("getMore", 1L, "collection", 5, "$db", "w22_wire")))).isEqualTo(14);
        assertThat(code(send(ch, Doc.of("aggregate", "src", "pipeline",
                List.of(Doc.of("$unionWith", Doc.of("coll", 5))), "cursor", Doc.of(),
                "$db", "w22_wire")))).isEqualTo(14);
        assertThat(code(send(ch, Doc.of("aggregate", "src", "pipeline",
                List.of(Doc.of("$lookup", Doc.of("from", 5, "as", "z"))), "cursor", Doc.of(),
                "$db", "w22_wire")))).isEqualTo(9);
        assertThat(code(send(ch, Doc.of("aggregate", "src", "pipeline",
                List.of(Doc.of("$out", 5)), "cursor", Doc.of(), "$db", "w22_wire")))).isEqualTo(16990);
        ch.finish();
    }

    @Test
    public void renameSystemUsersRefusedAndLoginStillWorks() throws Exception {
        createUser("wireuser", "wirepass");
        EmbeddedChannel open = new EmbeddedChannel(handler(false));
        assertThat(code(send(open, Doc.of("renameCollection", "admin.system.users",
                "to", "admin.tgt", "dropTarget", true, "$db", "admin")))).isEqualTo(20);
        assertThat(drv.exists("admin", "system.users")).isTrue();
        assertThat(drv.exists("admin", "tgt")).isFalse();
        open.finish();

        EmbeddedChannel auth = new EmbeddedChannel(handler(true));
        Map<String, Object> authReply = authenticate(auth, "wireuser", "wirepass");
        assertThat(authReply.get("ok")).as("SCRAM exchange: " + authReply).isEqualTo(1.0);
        Map<String, Object> find = send(auth, Doc.of("find", "somecoll", "filter", Doc.of(),
                "$db", "authtestdb"));
        assertThat(find.get("ok")).as("authenticated find: " + find).isEqualTo(1.0);
        auth.finish();
    }

    @Test
    public void nestedDepthAndExplainOfExplainAreCodedWithoutOverflow() {
        List<Map<String, Object>> pipeline = List.of(Doc.of("$limit", 1));
        for (int i = 0; i < 20_000; i++) {
            pipeline = List.of(Doc.of("$facet", Map.of("f", pipeline)));
        }
        EmbeddedChannel ch = new EmbeddedChannel(handler(false));
        Map<String, Object> deep = send(ch, Doc.of("aggregate", "src", "pipeline", pipeline,
                "cursor", Doc.of(), "$db", "w22_wire"));
        assertThat(code(deep)).isEqualTo(15);
        Map<String, Object> explain = send(ch, Doc.of("explain",
                Doc.of("explain", Doc.of("find", "src")), "$db", "w22_wire"));
        assertThat(code(explain)).isEqualTo(20);
        ch.finish();
    }
}
