package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/** GitHub #647: whatever the log level, the log of a server names commands and collections, but not what is in the documents. */
@Tag("server")
public class LogContentsTest {

    private static final String DB = "gh647";
    private static final String COLL = "people";
    private static final String SECRET = "secret-content";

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

    private void refused(Socket sock, Map<String, Object> command) throws Exception {
        Map<String, Object> answer = send(sock, command);
        assertThat(Double.valueOf(0.0).equals(answer.get("ok")) || answer.get("writeErrors") != null).as("%s: %s", command, answer).isTrue();
    }

    private static String text(ILoggingEvent e) {
        StringBuilder text = new StringBuilder(e.getLevel() + " " + e.getLoggerName() + ": " + e.getFormattedMessage());

        for (IThrowableProxy t = e.getThrowableProxy(); t != null; t = t.getCause()) {
            text.append(" | ").append(t.getClassName()).append(": ").append(t.getMessage());
        }

        return text.toString();
    }

    @SuppressWarnings("unchecked")
    @Test
    public void theLogNamesCommandAndCollectionButNoContents() throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = new PoppyDB(port, "127.0.0.1", 10, 60);
        srv.setServerSideJavascriptEnabled(true); // mapReduce gets as far as running
        srv.start();
        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga");
        // logback-test.xml sets these two on their own, they do not follow the level of de.caluga
        List<Logger> loggers = List.of(logger, (Logger) LoggerFactory.getLogger("de.caluga.morphium.driver"),
                                       (Logger) LoggerFactory.getLogger("de.caluga.morphium.driver.inmem.InMemoryDriver"));
        List<Level> before = new ArrayList<>();
        loggers.forEach(l -> before.add(l.getLevel()));
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();

        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
            sock.setSoTimeout(5000);
            loggers.forEach(l -> l.setLevel(Level.TRACE));
            logger.addAppender(appender);

            Map<String, Object> watch = send(sock, Doc.of("aggregate", COLL, "$db", DB, "pipeline", List.of(Doc.of("$changeStream", Doc.of())), "cursor", Doc.of()));
            Object cursorId = ((Map<String, Object>) watch.get("cursor")).get("id");

            Map<String, Object> filter = Doc.of("name", SECRET);
            assertThat(send(sock, Doc.of("insert", COLL, "$db", DB, "documents", List.of(Doc.of("_id", SECRET, "name", SECRET)))).get("n")).isEqualTo(1);
            Map<String, Object> events = send(sock, Doc.of("getMore", cursorId, "$db", DB, "collection", COLL, "maxTimeMS", 2000));
            assertThat(events.toString()).as("the client still gets the contents").contains(SECRET);

            Map<String, Object> found = send(sock, Doc.of("find", COLL, "$db", DB, "filter", filter));
            assertThat(found.toString()).contains(SECRET);
            send(sock, Doc.of("count", COLL, "$db", DB, "query", filter));
            send(sock, Doc.of("distinct", COLL, "$db", DB, "key", "name", "query", filter));
            send(sock, Doc.of("aggregate", COLL, "$db", DB, "pipeline", List.of(Doc.of("$match", filter)), "cursor", Doc.of()));
            send(sock, Doc.of("explain", Doc.of("find", COLL, "filter", filter), "$db", DB));
            send(sock, Doc.of("update", COLL, "$db", DB, "updates", List.of(Doc.of("q", filter, "u", Doc.of("$set", Doc.of("other", SECRET))))));
            send(sock, Doc.of("findAndModify", COLL, "$db", DB, "query", filter, "update", Doc.of("$set", Doc.of("other", SECRET + "2"))));

            // refused commands, their errors are logged on higher levels
            assertThat(send(sock, Doc.of("insert", COLL, "$db", DB, "documents", List.of(Doc.of("_id", SECRET)))).get("writeErrors")).isNotNull();
            refused(sock, Doc.of("update", COLL, "$db", DB, "updates", List.of(Doc.of("q", SECRET, "u", Doc.of("$set", Doc.of("a", 1))))));
            refused(sock, Doc.of("update", COLL, "$db", DB, "updates", List.of(Doc.of("q", filter, "u", SECRET))));
            refused(sock, Doc.of("update", COLL, "$db", DB, "updates", List.of(Doc.of("q", filter, "u", Doc.of("$inc", Doc.of("name", 1))))));
            refused(sock, Doc.of("find", COLL, "$db", DB, "filter", Doc.of("name", Doc.of("$noSuchOperator", SECRET))));
            refused(sock, Doc.of("find", COLL, "$db", DB, "filter", Doc.of("name", Doc.of("$regex", "(" + SECRET))));
            refused(sock, Doc.of("find", COLL, "$db", DB, "filter", Doc.of("$where", "function() { throw this.name; }")));
            refused(sock, Doc.of("findAndModify", COLL, "$db", DB, "query", filter, "update", Doc.of("$pop", Doc.of("name", SECRET))));
            refused(sock, Doc.of("aggregate", COLL, "$db", DB, "cursor", Doc.of(), "pipeline",
                                 List.of(Doc.of("$setWindowFields", Doc.of("sortBy", Doc.of("name", 1), "output",
                                         Doc.of("x", Doc.of("$linearFill", "$name")))))));
            refused(sock, Doc.of("aggregate", COLL, "$db", DB, "cursor", Doc.of(), "pipeline",
                                 List.of(Doc.of("$project", Doc.of("x", Doc.of("$toInt", "$name"))))));
            refused(sock, Doc.of("mapReduce", COLL, "$db", DB, "map", "function() { throw this.name; }", "reduce", "function(k, v) { return 1; }",
                                 "out", Doc.of("inline", 1)));
            refused(sock, Doc.of("delete", COLL, "$db", DB, "deletes", List.of(Doc.of("q", Doc.of("name", Doc.of("$noSuchOperator", SECRET)), "limit", 0))));
            send(sock, Doc.of("mapReduce", COLL, "$db", DB, "map", "function() { emit('" + SECRET + "', 1); }", "reduce", "function(k, v) { return 1; }",
                              "query", filter, "out", Doc.of("inline", 1)));

            // the name of a user is the value of the first key here, where other commands have the collection
            send(sock, Doc.of("createUser", SECRET + "-user", "$db", DB, "pwd", SECRET + "-password", "roles", List.of("read")));
            send(sock, Doc.of("usersInfo", SECRET + "-user", "$db", DB));
            send(sock, Doc.of("dropUser", SECRET + "-user", "$db", DB));

            assertThat(send(sock, Doc.of("delete", COLL, "$db", DB, "deletes", List.of(Doc.of("q", filter, "limit", 0)))).get("n")).isEqualTo(1);
        } finally {

            for (int i = 0; i < loggers.size(); i++) {
                loggers.get(i).setLevel(before.get(i));
            }

            logger.detachAppender(appender);
            srv.shutdown();
        }

        List<String> lines;

        synchronized (appender) {
            lines = new ArrayList<>(appender.list).stream().map(LogContentsTest::text).toList();
        }

        assertThat(lines).anyMatch(s -> s.endsWith("Incoming insert on " + DB + "." + COLL))
                         .anyMatch(s -> s.endsWith("Incoming getMore on " + DB + "." + COLL))
                         .anyMatch(s -> s.endsWith("Incoming createUser on " + DB));
        assertThat(lines.stream().filter(s -> s.contains(SECRET)).toList()).isEmpty();
    }
}
