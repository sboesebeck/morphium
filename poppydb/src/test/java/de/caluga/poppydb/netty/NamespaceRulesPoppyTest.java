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
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.messaging.MessagingOptimizer;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;
import java.nio.file.Path;
import io.netty.channel.embedded.EmbeddedChannel;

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
                .setWarningClock(clock::get);
    }

    private Map<String, Object> send(EmbeddedChannel ch, Map<String, Object> cmd) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd);
        ch.writeInbound(msg);
        ch.runPendingTasks();
        OpMsg reply = ch.readOutbound();
        assertThat(reply).as("no reply for " + cmd).isNotNull();
        return reply.getFirstDoc();
    }

    private static int code(Map<String, Object> reply) {
        return reply.get("code") instanceof Number n ? n.intValue() : 0;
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

}
