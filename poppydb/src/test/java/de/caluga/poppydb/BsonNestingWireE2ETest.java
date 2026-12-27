package de.caluga.poppydb;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.OpReply;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

import static org.assertj.core.api.Assertions.assertThat;

/** Deeply nested and unparsable messages over a real socket: the client always gets an answer or a closed connection. */
@Tag("server")
public class BsonNestingWireE2ETest {

    private static final String TOO_DEEP = "BSONObj exceeds maximum nested object depth: 200";

    private PoppyDB srv;
    private Socket sock;
    private int lastId = 100;

    private void start(boolean auth) throws Exception {
        int port = TestPorts.next();
        srv = new PoppyDB(port, "127.0.0.1", 10, 60);
        srv.setAuthRequired(auth);
        srv.start();
        sock = new Socket();
        sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
        // a missing answer must fail the test as a read timeout, not hang it
        sock.setSoTimeout(5000);
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (sock != null) {
            sock.close();
        }

        if (srv != null) {
            srv.shutdown();
        }
    }

    /** A value with the given number of nested containers, documents and arrays in turn. */
    private static Object nested(int containers) {
        Object value = Doc.of();

        for (int i = 1; i < containers; i++) {
            value = i % 2 == 0 ? Doc.of("a", value) : List.of(value);
        }

        return value;
    }

    private enum Place {
        PING(200), FILTER(199), KIND0_DOCUMENT(198), KIND1_DOCUMENT(200);

        final int highest;

        Place(int highest) {
            this.highest = highest;
        }

        OpMsg message(int levels) {
            OpMsg msg = new OpMsg();
            msg.setFlags(0);

            switch (this) {
                case PING -> msg.setFirstDoc(Doc.of("ping", 1, "$db", "admin", "x", nested(levels)));
                case FILTER -> msg.setFirstDoc(Doc.of("find", "deep", "$db", "test", "filter", Doc.of("x", nested(levels))));
                case KIND0_DOCUMENT -> msg.setFirstDoc(Doc.of("insert", "deep", "$db", "test",
                            "documents", List.of(Doc.of("x", nested(levels)))));
                case KIND1_DOCUMENT -> {
                    msg.setFirstDoc(Doc.of("insert", "deep", "$db", "test"));
                    msg.addDoc("documents", Doc.of("x", nested(levels)));
                }
            }

            return msg;
        }
    }

    private void send(byte[] bytes) throws Exception {
        sock.getOutputStream().write(bytes);
        sock.getOutputStream().flush();
    }

    private static byte[] frame(int opCode, int requestId, byte[] payload) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(16 + payload.length, out);
        WireProtocolMessage.writeInt(requestId, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(opCode, out);
        out.write(payload);
        return out.toByteArray();
    }

    /** Sends the OP_MSG payload, plain or wrapped in OP_COMPRESSED, and returns its request id. */
    private int sendPayload(byte[] payload, boolean compress) throws Exception {
        if (compress) {
            send(compressed(OpMsg.OP_CODE, payload).bytes());
        } else {
            send(frame(OpMsg.OP_CODE, ++lastId, payload));
        }

        return lastId;
    }

    /** OP_MSG payload {ping: 1, x: <type 0x06>}, a type the decoder refuses. */
    private static byte[] unparsable(int flags) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(flags, out);
        out.write(0);
        WireProtocolMessage.writeInt(8, out);
        out.write(new byte[] {0x06, 'x', 0, 0});
        return out.toByteArray();
    }

    private Map<String, Object> read(int requestId) throws Exception {
        OpMsg reply = (OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream());
        assertThat(reply).as("an answer, not a closed connection").isNotNull();
        assertThat(reply.getResponseTo()).isEqualTo(requestId);
        return reply.getFirstDoc();
    }

    private void assertPingWorks() throws Exception {
        OpMsg ping = new OpMsg();
        ping.setFlags(0);
        ping.setFirstDoc(Doc.of("ping", 1, "$db", "admin"));
        assertThat(read(sendPayload(ping.getPayload(), false)).get("ok")).isEqualTo(1.0);
    }

    private static void assertTooDeep(Map<String, Object> answer) {
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(answer.get("code")).isEqualTo(15);
        assertThat(answer.get("codeName")).isEqualTo("Overflow");
        assertThat(answer.get("errmsg")).isEqualTo(TOO_DEEP);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void theLimitIsExactAndTheConnectionStaysUsable(boolean compressed) throws Exception {
        start(false);

        for (Place place : Place.values()) {
            Map<String, Object> accepted = read(sendPayload(place.message(place.highest).getPayload(), compressed));
            assertThat(accepted.get("ok")).as(place + ": " + accepted.get("errmsg")).isEqualTo(1.0);
            // an insert of that depth passes the message limit and is refused by the lower limit of stored documents
            if (place == Place.KIND0_DOCUMENT || place == Place.KIND1_DOCUMENT) {
                assertThat((List<?>) accepted.get("writeErrors")).as(place.name()).hasSize(1);
            } else {
                assertThat(accepted.get("writeErrors")).as(place.name()).isNull();
            }
            assertTooDeep(read(sendPayload(place.message(place.highest + 1).getPayload(), compressed)));
            assertPingWorks();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void aTooDeepMessageBeforeTheLoginIsAnswered(boolean compressed) throws Exception {
        start(true);

        for (Place place : Place.values()) {
            Map<String, Object> answer = read(sendPayload(place.message(place.highest + 1).getPayload(), compressed));
            assertThat(answer.get("code")).as(place.name()).isIn(15, 13);
            assertPingWorks();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void noAnswerWhenMoreToComeIsSet(boolean compressed) throws Exception {
        start(false);
        OpMsg deep = Place.PING.message(201);
        deep.setFlags(OpMsg.MORE_TO_COME);

        sendPayload(deep.getPayload(), compressed);
        sendPayload(unparsable(OpMsg.MORE_TO_COME), compressed);

        // the next answer on the stream is the one of the ping
        assertPingWorks();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void anUnparsableMessageIsAnsweredWithInvalidBson(boolean compressed) throws Exception {
        start(false);

        Map<String, Object> answer = read(sendPayload(unparsable(0), compressed));

        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(answer.get("code")).isEqualTo(22);
        assertThat(answer.get("codeName")).isEqualTo("InvalidBSON");
        assertThat((String) answer.get("errmsg")).startsWith("message could not be parsed: ");
        assertPingWorks();
    }

    @Test
    public void aMessageCompressedTwiceClosesTheConnection() throws Exception {
        start(false);
        OpMsg ping = new OpMsg();
        ping.setFlags(0);
        ping.setFirstDoc(Doc.of("ping", 1, "$db", "admin"));
        OpCompressed inner = compressed(OpMsg.OP_CODE, ping.getPayload());

        send(compressed(WireProtocolMessage.OpCode.OP_COMPRESSED.opCode, inner.getPayload()).bytes());

        assertThat(sock.getInputStream().read()).isEqualTo(-1);
    }

    private OpCompressed compressed(int opCode, byte[] payload) {
        OpCompressed c = new OpCompressed();
        c.setMessageId(++lastId);
        c.setCompressorId(OpCompressed.COMPRESSOR_ZLIB);
        c.setOriginalOpCode(opCode);
        c.setUncompressedSize(payload.length);
        c.setCompressedMessage(payload);
        return c;
    }

    private byte[] opQuery(Doc query) throws Exception {
        return opQueryRaw(BsonEncoder.encodeDocument(query));
    }

    private byte[] opQueryRaw(byte[] bson) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(0, body);
        body.write("admin.$cmd".getBytes());
        body.write(0);
        WireProtocolMessage.writeInt(0, body);
        WireProtocolMessage.writeInt(-1, body);
        body.write(bson);
        return frame(2004, ++lastId, body.toByteArray());
    }

    @Test
    public void anOpQueryAtTheLimitIsAnswered() throws Exception {
        start(false);

        send(opQuery(Doc.of("isMaster", 1, "x", nested(200))));

        OpReply reply = (OpReply) WireProtocolMessage.parseFromStream(sock.getInputStream());
        assertThat(reply.getDocuments().get(0).get("ok")).isEqualTo(1.0);
    }

    @Test
    public void aTooDeepOpQueryClosesTheConnection() throws Exception {
        start(false);

        send(opQuery(Doc.of("isMaster", 1, "x", nested(201))));

        assertThat(sock.getInputStream().read()).as("closed, like mongod").isEqualTo(-1);
    }

    @Test
    public void anUnparsableOpQueryClosesTheConnection() throws Exception {
        start(false);

        send(opQueryRaw(new byte[] {8, 0, 0, 0, 0x06, 'x', 0, 0}));

        assertThat(sock.getInputStream().read()).isEqualTo(-1);
    }

    @Test
    public void aRefusedMessageIsLoggedAsOneLineWithoutStackTrace() throws Exception {
        start(false);
        assertPingWorks();
        Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.poppydb.netty");
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try {
            List<byte[]> payloads = new ArrayList<>();
            payloads.add(Place.PING.message(201).getPayload());
            payloads.add(unparsable(0));
            // a regex that java refuses: the message of that exception quotes the pattern, over several lines
            ByteArrayOutputStream regex = new ByteArrayOutputStream();
            WireProtocolMessage.writeInt(0, regex);
            regex.write(0);
            WireProtocolMessage.writeInt(4 + 3 + 10 + 1, regex);
            regex.write(new byte[] {0x0b, 'x', 0, 's', 'e', 'c', 'r', 'e', 't', '(', 0, 0, 0});
            payloads.add(regex.toByteArray());

            for (boolean compressed : new boolean[] {false, true}) {
                for (byte[] payload : payloads) {
                    appender.list.clear();
                    read(sendPayload(payload, compressed));
                    assertPingWorks();
                    List<ILoggingEvent> events = appender.list.stream()
                                                 .filter(e -> e.getLevel().isGreaterOrEqual(Level.INFO)).toList();
                    assertThat(events).hasSize(1);
                    assertThat(events.get(0).getThrowableProxy()).isNull();
                    assertThat(events.get(0).getFormattedMessage()).doesNotContain("secret").doesNotContain("\n");
                }
            }
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    public void aClientReadsAReplyWith1500Levels() throws Exception {
        start(false);
        srv.getDriver().insert("test", "stored", List.of(Doc.of("_id", 1, "x", nested(1500))), null);
        OpMsg find = new OpMsg();
        find.setFlags(0);
        find.setFirstDoc(Doc.of("find", "stored", "$db", "test"));

        Map<String, Object> answer = read(sendPayload(find.getPayload(), false));

        assertThat(answer.get("ok")).isEqualTo(1.0);
        assertThat(answer.toString()).contains("firstBatch");
    }
}
