package de.caluga.poppydb;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.OpReply;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #209, over a real socket: the legacy isMaster handshake (OP_QUERY, answered with OP_REPLY)
 * still works, and a legacy opcode PoppyDB has no class for any more (OP_UPDATE, OP_INSERT,
 * OP_GET_MORE, OP_DELETE, OP_KILL_CURSORS) is answered with an error instead of leaving the
 * client waiting. The connection stays open and usable in both cases.
 */
@Tag("server")
public class LegacyOpcodeE2ETest {

    private PoppyDB srv;
    private Socket sock;

    @BeforeEach
    public void setUp() throws Exception {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        srv = new PoppyDB(port, "127.0.0.1", 10, 60);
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

    private static void writeInt(int value, ByteArrayOutputStream out) {
        out.write(value & 0xff);
        out.write((value >> 8) & 0xff);
        out.write((value >> 16) & 0xff);
        out.write((value >> 24) & 0xff);
    }

    /**
     * An OP_QUERY as a client puts it on the wire: flags, full collection name, skip, limit, query.
     * Built by hand on purpose: this pins what the server accepts from a foreign client.
     */
    private static byte[] opQuery(int requestId, String fullCollectionName, Doc query) throws Exception {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeInt(0, body);
        body.write(fullCollectionName.getBytes(StandardCharsets.UTF_8));
        body.write(0);
        writeInt(0, body);
        writeInt(-1, body);
        body.write(BsonEncoder.encodeDocument(query));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(16 + body.size(), out);
        writeInt(requestId, out);
        writeInt(0, out);
        writeInt(2004, out);
        out.write(body.toByteArray());
        return out.toByteArray();
    }

    private void send(byte[] bytes) throws Exception {
        sock.getOutputStream().write(bytes);
        sock.getOutputStream().flush();
    }

    private void sendFrame(int opCode, int requestId, int bodyLength) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(16 + bodyLength, out);
        writeInt(requestId, out);
        writeInt(0, out);
        writeInt(opCode, out);
        out.write(new byte[bodyLength], 0, bodyLength);
        send(out.toByteArray());
    }

    private WireProtocolMessage read() throws Exception {
        return WireProtocolMessage.parseFromStream(sock.getInputStream());
    }

    private void assertHelloWorks(int requestId) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(requestId);
        msg.setFlags(0);
        msg.setFirstDoc(Doc.of("hello", 1, "$db", "admin"));
        send(msg.bytes());
        OpMsg reply = (OpMsg) read();
        assertThat(reply.getResponseTo()).isEqualTo(requestId);
        assertThat(reply.getFirstDoc().get("ok")).as("hello: " + reply.getFirstDoc()).isEqualTo(1.0);
    }

    @Test
    public void theLegacyIsMasterHandshakeIsAnsweredWithOpReply() throws Exception {
        send(opQuery(100, "admin.$cmd", Doc.of("isMaster", 1, "helloOk", true)));

        WireProtocolMessage incoming = read();

        assertThat(incoming).isInstanceOf(OpReply.class);
        OpReply reply = (OpReply) incoming;
        assertThat(reply.getResponseTo()).isEqualTo(100);
        assertThat(reply.getFlags() & OpReply.QUERY_FAILURE_FLAG).isZero();
        Map<String, Object> doc = reply.getDocuments().get(0);
        assertThat(doc.get("ok")).isEqualTo(1.0);
        assertThat(doc).containsKey("maxWireVersion");
        // the client then switches to OP_MSG on the same connection
        assertHelloWorks(101);
    }

    @Test
    public void anyOtherOpQueryIsRefusedWithOpReply() throws Exception {
        send(opQuery(200, "test.things", Doc.of("x", 1)));

        OpReply reply = (OpReply) read();

        assertThat(reply.getResponseTo()).isEqualTo(200);
        assertThat(reply.getFlags() & OpReply.QUERY_FAILURE_FLAG).isNotZero();
        assertThat(reply.getDocuments().get(0).get("code")).isEqualTo(5739101);
        assertHelloWorks(201);
    }

    @ParameterizedTest
    @ValueSource(ints = {2001, 2002, 2005, 2006, 2007, 9999})
    public void anOpcodeWithoutAClassIsAnsweredWithAnErrorAndTheConnectionStaysUsable(int opCode) throws Exception {
        sendFrame(opCode, 300, 40);

        WireProtocolMessage incoming = read();

        assertThat(incoming).as("an answer, not EOF").isInstanceOf(OpMsg.class);
        OpMsg err = (OpMsg) incoming;
        assertThat(err.getResponseTo()).isEqualTo(300);
        assertThat(err.getFirstDoc().get("ok")).isEqualTo(0.0);
        assertThat((String) err.getFirstDoc().get("errmsg")).contains("opcode " + opCode);
        assertThat(err.getFirstDoc().get("code")).isEqualTo(115);
        assertHelloWorks(301);
    }

    /** The same inside OP_COMPRESSED: the wrapped opcode has no class either. */
    @ParameterizedTest
    @ValueSource(ints = {2002, 2005, 9999})
    public void anOpcodeWithoutAClassInsideOpCompressedIsAnsweredWithAnError(int opCode) throws Exception {
        OpCompressed c = new OpCompressed();
        c.setMessageId(400);
        c.setCompressorId(OpCompressed.COMPRESSOR_SNAPPY);
        c.setOriginalOpCode(opCode);
        c.setUncompressedSize(40);
        c.setCompressedMessage(new byte[40]);
        send(c.bytes());

        OpMsg err = (OpMsg) read();

        assertThat(err.getResponseTo()).isEqualTo(400);
        assertThat(err.getFirstDoc().get("ok")).isEqualTo(0.0);
        assertThat((String) err.getFirstDoc().get("errmsg")).contains("opcode " + opCode);
        assertThat(err.getFirstDoc().get("code")).isEqualTo(115);
        assertHelloWorks(401);
    }
}
