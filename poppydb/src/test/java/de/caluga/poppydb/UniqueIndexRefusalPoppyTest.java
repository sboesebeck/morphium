package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** GitHub #616: a unique index on duplicates over the wire and on a secondary. */
@Tag("server")
public class UniqueIndexRefusalPoppyTest {

    private static final String DB = "gh616";
    private static final String COLL = "docs";
    private static final String SECRET = "secret-duplicate";

    private int lastId = 100;

    private Map<String, Object> send(Socket sock, Map<String, Object> command) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setFlags(0);
        msg.setFirstDoc(command);
        byte[] payload = msg.getPayload();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(16 + payload.length, out);
        WireProtocolMessage.writeInt(++lastId, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(OpMsg.OP_CODE, out);
        out.write(payload);
        sock.getOutputStream().write(out.toByteArray());
        sock.getOutputStream().flush();
        return ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream())).getFirstDoc();
    }

    private static Map<String, Object> inTransaction(Map<String, Object> session, Map<String, Object> command) {
        command.put("lsid", session);
        command.put("txnNumber", 1L);
        command.put("autocommit", false);
        return command;
    }

    private static ListAppender<ILoggingEvent> capture() {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.poppydb");
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        return appender;
    }

    private static void release(ListAppender<ILoggingEvent> appender) {
        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.poppydb");
        logger.detachAppender(appender);
        logger.setLevel(null);
    }

    private static List<String> messages(ListAppender<ILoggingEvent> appender, Level level) {
        synchronized (appender) {
            return new ArrayList<>(appender.list).stream().filter(e -> level == null || e.getLevel() == level)
                   .map(e -> e.getFormattedMessage() + (e.getThrowableProxy() == null ? "" : " " + e.getThrowableProxy().getMessage())).toList();
        }
    }

    private static List<Map<String, Object>> duplicates() {
        return List.of(Doc.of("_id", 1, "v", SECRET, "w", 1), Doc.of("_id", 2, "v", SECRET, "w", 2));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void overTheWireTheIndexIsRefusedWithCodeAndCodeName() throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = new PoppyDB(port, "127.0.0.1", 10, 60);
        srv.start();

        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
            sock.setSoTimeout(5000);
            send(sock, Doc.of("insert", COLL, "$db", DB, "documents", duplicates()));
            Map<String, Object> answer;
            ListAppender<ILoggingEvent> log = capture();

            try {
                answer = send(sock, Doc.of("createIndexes", COLL, "$db", DB, "indexes",
                                           List.of(Doc.of("key", Doc.of("w", 1), "name", "w_1"), Doc.of("key", Doc.of("v", 1), "name", "v_1", "unique", true))));
            } finally {
                release(log);
            }

            assertThat(answer.get("ok")).isEqualTo(0.0);
            assertThat(answer.get("code")).isEqualTo(11000);
            assertThat(answer.get("codeName")).isEqualTo("DuplicateKey");
            assertThat((String) answer.get("errmsg")).contains("E11000");
            assertThat(messages(log, null)).anyMatch(s -> s.contains("createIndexes")).noneMatch(s -> s.contains(SECRET));

            Map<String, Object> listed = send(sock, Doc.of("listIndexes", COLL, "$db", DB));
            var batch = (List<Map<String, Object>>) ((Map<String, Object>) listed.get("cursor")).get("firstBatch");
            assertThat(batch).hasSize(1);

            // in a transaction the index over its documents is refused at the commit, and a retry is not offered
            Map<String, Object> session = Doc.of("id", UUID.randomUUID());
            log = capture();

            try {
                Map<String, Object> create = inTransaction(session, Doc.of("createIndexes", "txn", "$db", DB, "indexes",
                                             List.of(Doc.of("key", Doc.of("v", 1), "name", "v_1", "unique", true))));
                create.put("startTransaction", true);
                assertThat(send(sock, create).get("ok")).isEqualTo(1.0);
                assertThat(send(sock, inTransaction(session, Doc.of("insert", "txn", "$db", DB, "documents", duplicates()))).get("ok")).isEqualTo(1.0);
                answer = send(sock, inTransaction(session, Doc.of("commitTransaction", 1, "$db", "admin")));
            } finally {
                release(log);
            }

            assertThat(answer.get("code")).isEqualTo(11000);
            assertThat(answer.get("codeName")).isEqualTo("DuplicateKey");
            assertThat(answer.get("errorLabels")).isNull();
            // the DEBUG trace of every incoming command quotes it as it is, whatever it does; this is about what the refusal logs
            assertThat(messages(log, null)).filteredOn(s -> !s.startsWith("Incoming ")).noneMatch(s -> s.contains(SECRET));
        } finally {
            srv.shutdown();
        }
    }

    private static void create(InMemoryDriver drv, Map<String, Object> key, Map<String, Object> options) throws Exception {
        var con = drv.getPrimaryConnection(null);

        try {
            new CreateIndexesCommand(con).setDb(DB).setColl(COLL).addIndex(key, options).execute();
        } finally {
            drv.releaseConnection(con);
        }
    }

    private static List<String> names(InMemoryDriver drv) throws Exception {
        return new ListIndexesCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL).execute().stream().map(IndexDescription::getName)
               .filter(n -> !n.startsWith("_id")).toList();
    }

    @Test
    public void theIndexSyncOfASecondaryCreatesTheOthersAndCatchesUp() throws Exception {
        InMemoryDriver source = new InMemoryDriver();
        InMemoryDriver local = new InMemoryDriver();
        source.connect();
        local.connect();

        try {
            local.insert(DB, COLL, new ArrayList<>(duplicates()), null);
            create(local, Doc.of("stale", 1), Doc.of("name", "stale_1"));
            create(source, Doc.of("v", 1), Doc.of("name", "v_1", "unique", true));
            create(source, Doc.of("w", 1), Doc.of("name", "w_1"));
            ReplicationManager rm = new ReplicationManager(local, "127.0.0.1", 1);
            ListAppender<ILoggingEvent> log = capture();

            try {
                rm.syncIndexesFrom(source);
                assertThat(names(local)).containsExactly("w_1");
                rm.syncIndexesFrom(source);
                assertThat(messages(log, Level.WARN)).filteredOn(s -> s.contains("v_1")).hasSize(1);
                assertThat(messages(log, null)).noneMatch(s -> s.contains(SECRET));
            } finally {
                release(log);
            }

            local.delete(DB, COLL, Doc.of("_id", 2), null, false, null, null);
            rm.syncIndexesFrom(source);
            assertThat(names(local)).containsExactlyInAnyOrder("w_1", "v_1");
        } finally {
            source.close();
            local.close();
        }
    }

    @Test
    public void aRefusedCreateIndexesEventCountsAsApplied() throws Exception {
        InMemoryDriver local = new InMemoryDriver();
        local.connect();

        try {
            local.insert(DB, COLL, new ArrayList<>(duplicates()), null);
            ReplicationManager rm = new ReplicationManager(local, "127.0.0.1", 1);
            Method apply = ReplicationManager.class.getDeclaredMethod("applyChangeEvent", Map.class, boolean.class);
            apply.setAccessible(true);
            Map<String, Object> event = Doc.of("operationType", "createIndexes", "ns", Doc.of("db", DB, "coll", COLL),
                                               "operationDescription", Doc.of("indexes", List.of(Doc.of("key", Doc.of("v", 1), "name", "v_1", "unique", true))));
            ListAppender<ILoggingEvent> log = capture();

            try {
                assertThat(apply.invoke(rm, event, false)).isEqualTo(true);
                assertThat(messages(log, Level.WARN)).anyMatch(s -> s.contains("v_1"));
                assertThat(messages(log, Level.ERROR)).isEmpty();
                assertThat(messages(log, null)).noneMatch(s -> s.contains(SECRET));
            } finally {
                release(log);
            }

            assertThat(names(local)).isEmpty();
        } finally {
            local.close();
        }
    }
}
