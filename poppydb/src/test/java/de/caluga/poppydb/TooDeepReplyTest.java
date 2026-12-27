package de.caluga.poppydb;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.netty.MongoWireProtocolEncoder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.embedded.EmbeddedChannel;

import static org.assertj.core.api.Assertions.assertThat;

/** A reply that cannot be written, for a document that an older version stored, is answered with code 15 instead of silence. */
@Tag("server")
public class TooDeepReplyTest {

    private int lastId = 100;

    private static Object nested(int containers) {
        Object value = Doc.of();

        for (int i = 1; i < containers; i++) {
            value = Doc.of("a", value);
        }

        return value;
    }

    private static void assertOverflow(Map<String, Object> answer) {
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(answer.get("code")).isEqualTo(15);
        assertThat(answer.get("codeName")).isEqualTo("Overflow");
    }

    @Test
    public void theEncoderAnswersWithAnError() throws Exception {
        EmbeddedChannel channel = new EmbeddedChannel(new MongoWireProtocolEncoder());
        OpMsg reply = new OpMsg();
        reply.setMessageId(7);
        reply.setResponseTo(3);
        reply.setFirstDoc(Doc.of("ok", 1.0, "x", nested(200_000)));

        channel.writeOutbound(reply);

        ByteBuf out = channel.readOutbound();
        assertThat(out).isNotNull();
        OpMsg parsed = (OpMsg) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(ByteBufUtil.getBytes(out)));
        out.release();
        assertThat(parsed.getResponseTo()).isEqualTo(3);
        assertOverflow(parsed.getFirstDoc());
        channel.finishAndReleaseAll();
    }

    private Map<String, Object> send(Socket sock, Doc command) throws Exception {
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
        OpMsg reply = (OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream());
        assertThat(reply.getResponseTo()).isEqualTo(lastId);
        return reply.getFirstDoc();
    }

    /** Stores a document deeper than any request thread can walk, on a thread with a stack large enough for the insert. */
    private static void seed(PoppyDB srv) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try (var ignored = srv.getDriver().bypassNestingLimit()) {
                srv.getDriver().insert("test", "deep", new ArrayList<>(List.of(Doc.of("_id", 1, "x", nested(100_000)))), null, true);
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "seed", 1L << 29);
        thread.start();
        thread.join();
        assertThat(failure.get()).isNull();
    }

    @Test
    public void readingAnOldDeepDocumentIsAnsweredAndTheConnectionStaysUsable() throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = new PoppyDB(port, "127.0.0.1", 10, 60);
        srv.start();
        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.poppydb");
        ListAppender<ILoggingEvent> log = new ListAppender<>();

        try (Socket sock = new Socket()) {
            seed(srv);
            sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
            sock.setSoTimeout(20000);
            log.start();
            logger.addAppender(log);

            List<Doc> reads = List.of(
                    Doc.of("find", "deep", "$db", "test", "filter", Doc.of()),
                    Doc.of("find", "deep", "$db", "test", "filter", Doc.of(), "batchSize", 1),
                    Doc.of("aggregate", "deep", "$db", "test", "cursor", Doc.of(), "pipeline", List.of()),
                    Doc.of("findAndModify", "deep", "$db", "test", "query", Doc.of("_id", 1), "update", Doc.of("$set", Doc.of("y", 1))));

            for (Doc read : reads) {
                log.list.clear();
                assertOverflow(send(sock, read));
                assertThat(log.list).filteredOn(e -> e.getLevel().isGreaterOrEqual(Level.WARN)).as(read.toString())
                    .hasSizeLessThanOrEqualTo(1).allMatch(e -> e.getThrowableProxy() == null);
                assertThat(send(sock, Doc.of("ping", 1, "$db", "admin")).get("ok")).isEqualTo(1.0);
            }
        } finally {
            logger.detachAppender(log);
            srv.shutdown();
        }
    }
}
