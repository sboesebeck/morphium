package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.OpReply;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * MOR-153/MOR-223/MOR-166 over a raw socket: what a broken message and a failing command are
 * answered with, and whether the connection goes on. Every answer is read with a timeout of 2
 * seconds: a missing answer fails the test.
 */
@Tag("server")
public class WireRobustnessE2ETest {

    private PoppyDB srv;
    private Socket sock;
    private int lastId = 100;

    @BeforeEach
    public void start() throws Exception {
        int port = TestPorts.next();
        srv = new PoppyDB(port, "127.0.0.1", 10, 60, OpCompressed.COMPRESSOR_ZLIB);
        srv.start();
        sock = new Socket();
        sock.connect(new InetSocketAddress("127.0.0.1", port), 2000);
        sock.setSoTimeout(2000);
    }

    @AfterEach
    public void stop() throws Exception {
        sock.close();
        srv.shutdown();
    }

    private void send(byte[] bytes) throws Exception {
        sock.getOutputStream().write(bytes);
        sock.getOutputStream().flush();
    }

    private byte[] frame(int opCode, byte[] payload) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(16 + payload.length, out);
        WireProtocolMessage.writeInt(++lastId, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(opCode, out);
        out.write(payload);
        return out.toByteArray();
    }

    /** the payload of an OP_COMPRESSED message as given, whether it can be unpacked or not */
    private static byte[] compressedPayload(int originalOpCode, int declaredSize, int compressor, byte[] data) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(originalOpCode, out);
        WireProtocolMessage.writeInt(declaredSize, out);
        out.write(compressor);
        out.write(data);
        return out.toByteArray();
    }

    private OpCompressed compressed(Map<String, Object> command) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setFirstDoc(command);
        byte[] payload = msg.getPayload();
        OpCompressed c = new OpCompressed();
        c.setMessageId(++lastId);
        c.setCompressorId(OpCompressed.COMPRESSOR_ZLIB);
        c.setOriginalOpCode(OpMsg.OP_CODE);
        c.setUncompressedSize(payload.length);
        c.setCompressedMessage(payload);
        return c;
    }

    private Map<String, Object> readOpMsg(int requestId) throws Exception {
        WireProtocolMessage answer = WireProtocolMessage.parseFromStream(sock.getInputStream());
        assertThat(answer).as("an answer, not a closed connection").isNotNull();
        assertThat(answer.getResponseTo()).isEqualTo(requestId);

        if (answer instanceof OpCompressed c) {
            OpMsg inner = new OpMsg();
            inner.parsePayload(c.getCompressedMessage(), 0);
            return inner.getFirstDoc();
        }

        return ((OpMsg) answer).getFirstDoc();
    }

    private Map<String, Object> command(Map<String, Object> command, boolean compress) throws Exception {
        if (compress) {
            send(compressed(command).bytes());
        } else {
            OpMsg msg = new OpMsg();
            msg.setFirstDoc(command);
            send(frame(OpMsg.OP_CODE, msg.getPayload()));
        }

        return readOpMsg(lastId);
    }

    private void assertOpen() throws Exception {
        assertThat(command(Doc.of("ping", 1, "$db", "admin"), false).get("ok")).isEqualTo(1.0);
    }

    private void assertClosed() throws Exception {
        try {
            assertThat(sock.getInputStream().read()).as("the connection must be closed").isEqualTo(-1);
        } catch (SocketException reset) {
            // closed with unread bytes on the way
        }
    }

    private void assertProtocolError(Map<String, Object> answer) {
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat(answer.get("code")).isEqualTo(17);
        assertThat(answer.get("codeName")).isEqualTo("ProtocolError");
    }

    private void assertAnsweredAndClosed(byte[] payload) throws Exception {
        send(frame(2012, payload));
        assertProtocolError(readOpMsg(lastId));
        assertClosed();
    }

    @Test
    public void aBrokenOpMsgIsAnsweredAndTheConnectionStays() throws Exception {
        send(frame(OpMsg.OP_CODE, new byte[] {0, 0, 0, 0, 0, 8, 0, 0, 0, 0x06, 'x', 0, 0}));
        assertThat(readOpMsg(lastId).get("codeName")).isEqualTo("InvalidBSON");
        assertOpen();
    }

    @Test
    public void garbageZlibIsAnsweredAndClosed() throws Exception {
        assertAnsweredAndClosed(compressedPayload(2013, 20, 2, new byte[] {1, 2, 3, 4, 5}));
    }

    @Test
    public void anUnknownCompressorIsAnsweredAndClosed() throws Exception {
        assertAnsweredAndClosed(compressedPayload(2013, 20, 9, new byte[] {1, 2, 3, 4, 5}));
    }

    @Test
    public void aWrongUncompressedSizeIsAnsweredAndClosed() throws Exception {
        OpCompressed c = compressed(Doc.of("ping", 1, "$db", "admin"));
        c.setUncompressedSize(c.getUncompressedSize() + 1);
        send(c.bytes());
        assertProtocolError(readOpMsg(lastId));
        assertClosed();
    }

    @Test
    public void aShortOpCompressedIsAnsweredAndClosed() throws Exception {
        assertAnsweredAndClosed(new byte[] {1, 2});
    }

    @Test
    public void anUndecompressableOpQueryIsAnsweredWithOpReply() throws Exception {
        send(frame(2012, compressedPayload(2004, 20, 2, new byte[] {1, 2, 3})));
        WireProtocolMessage answer = WireProtocolMessage.parseFromStream(sock.getInputStream());
        assertThat(answer).isInstanceOf(OpReply.class);
        assertThat(answer.getResponseTo()).isEqualTo(lastId);
        OpReply reply = (OpReply) answer;
        assertThat(reply.getFlags()).isEqualTo(OpReply.QUERY_FAILURE_FLAG);
        assertProtocolError(reply.getDocuments().get(0));
        assertClosed();
    }

    @Test
    public void whatFollowsAnUndecompressableMessageIsNotRead() throws Exception {
        ByteArrayOutputStream both = new ByteArrayOutputStream();
        both.write(frame(2012, compressedPayload(2013, 20, 9, new byte[] {1})));
        int refused = lastId;
        OpMsg ping = new OpMsg();
        ping.setFirstDoc(Doc.of("ping", 1, "$db", "admin"));
        both.write(frame(OpMsg.OP_CODE, ping.getPayload()));
        send(both.toByteArray());
        assertProtocolError(readOpMsg(refused));
        assertClosed();
    }

    @Test
    public void anImpossibleSizeClosesWithoutAnswer() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(4, out);
        out.write(new byte[12]);
        send(out.toByteArray());
        assertClosed();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void aCodedErrorCarriesItsCodeName(boolean compress) throws Exception {
        Map<String, Object> answer = command(Doc.of("replSetStepDown", 1, "$db", "admin"), compress);
        assertThat(answer.get("code")).isEqualTo(76);
        assertThat(answer.get("codeName")).isEqualTo("NoReplicationEnabled");

        Map<String, Object> located = command(Doc.of("aggregate", "c", "pipeline", List.of(Doc.of("$bogus", 1)),
                "cursor", Doc.of(), "$db", "test"), compress);
        assertThat(located.get("code")).isEqualTo(40324);
        assertThat(located.get("codeName")).isEqualTo("Location40324");
    }

    /** MOR-166 point 2: a failure of the engine is not a failure to decompress. */
    @Test
    public void anUncodedFailureOfACompressedCommandNamesTheFailure() throws Exception {
        Map<String, Object> plain = command(Doc.of("insert", 5, "$db", "test"), false);
        Map<String, Object> answer = command(Doc.of("insert", 5, "$db", "test"), true);
        assertThat(answer.get("ok")).isEqualTo(0.0);
        assertThat((String) answer.get("errmsg")).doesNotContain("ecompress").isEqualTo(plain.get("errmsg"));
        assertOpen();
    }

    /** MOR-223: a refused insert leaves no new collection behind, one accepted document creates it. */
    @Test
    @SuppressWarnings("unchecked")
    public void aRefusedInsertCreatesNoCollection() throws Exception {
        Map<String, Object> deep = Doc.of("x", 1);

        for (int i = 0; i < 197; i++) {
            deep = Doc.of("a", deep);
        }

        for (boolean ordered : new boolean[] {true, false}) {
            Map<String, Object> refused = command(Doc.of("insert", "refused" + ordered, "documents", List.of(deep),
                    "ordered", ordered, "$db", "bounds"), false);
            assertThat((List<Object>) refused.get("writeErrors")).hasSize(1);
        }

        command(Doc.of("insert", "mixed", "documents", List.of(deep, Doc.of("x", 1)), "ordered", false, "$db", "bounds"), false);
        Map<String, Object> listed = command(Doc.of("listCollections", 1, "$db", "bounds"), false);
        List<Map<String, Object>> batch = (List<Map<String, Object>>) ((Map<String, Object>) listed.get("cursor")).get("firstBatch");
        assertThat(batch).extracting(c -> c.get("name")).containsExactly("mixed");
    }
}
