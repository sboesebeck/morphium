package de.caluga.morphium.driver.wire;

import de.caluga.morphium.MorphiumConfig.CompressionType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * MOR-215 / GitHub #503: what the driver offers in the hello and what it compresses, seen by a server that records every message.
 */
@Tag("core")
public class CompressionNegotiationTest {

    /** what arrived: the command, how it was wrapped (null: plain OP_MSG) and its flags */
    private record Received(String command, Integer compressor, int flags, Object offered) {
    }

    /** answers every request with ok; a hello also with the given compression list */
    private static final class RecordingServer implements AutoCloseable {
        private final ServerSocket socket;
        private final List<String> accepts;
        final List<Received> received = Collections.synchronizedList(new ArrayList<>());

        RecordingServer(List<String> accepts) throws Exception {
            this.accepts = accepts;
            socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
            Thread t = new Thread(this::serve);
            t.setDaemon(true);
            t.start();
        }

        private void serve() {
            try (Socket client = socket.accept()) {
                DataInputStream in = new DataInputStream(client.getInputStream());

                while (true) {
                    byte[] header = new byte[16];
                    in.readFully(header);
                    byte[] body = new byte[WireProtocolMessage.readInt(header, 0) - 16];
                    in.readFully(body);
                    ByteArrayOutputStream all = new ByteArrayOutputStream();
                    all.write(header);
                    all.write(body);
                    WireProtocolMessage msg = WireProtocolMessage.parseFromStream(new ByteArrayInputStream(all.toByteArray()));
                    Integer compressor = null;
                    OpMsg request;

                    if (msg instanceof OpCompressed c) {
                        compressor = c.getCompressorId();
                        request = new OpMsg();
                        request.parsePayload(c.getCompressedMessage(), 0);
                    } else {
                        request = (OpMsg) msg;
                    }

                    Map<String, Object> doc = request.getFirstDoc();
                    String command = doc.keySet().iterator().next();
                    received.add(new Received(command, compressor, request.getFlags(), doc.get("compression")));

                    if ((request.getFlags() & OpMsg.MORE_TO_COME) != 0) {
                        continue;
                    }

                    Map<String, Object> answer = Doc.of("ok", 1.0);

                    if (command.equals("hello")) {
                        answer.put("isWritablePrimary", true);

                        if (accepts != null) {
                            answer.put("compression", accepts);
                        }
                    }

                    OpMsg reply = new OpMsg();
                    reply.setMessageId(msg.getMessageId() + 1000);
                    reply.setResponseTo(msg.getMessageId());
                    reply.setFirstDoc(answer);
                    client.getOutputStream().write(reply.bytes());
                    client.getOutputStream().flush();
                }
            } catch (Exception closed) {
                // the test closed the connection
            }
        }

        int port() {
            return socket.getLocalPort();
        }

        @Override
        public void close() throws Exception {
            socket.close();
        }
    }

    private static void send(SingleMongoConnection con, int id, int flags, String command) throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(id);
        msg.setFlags(flags);
        msg.setFirstDoc(Doc.of(command, 1, "$db", "admin"));
        con.sendQuery(msg);

        if ((flags & OpMsg.MORE_TO_COME) == 0) {
            con.readNextMessage(5000);
        }
    }

    private static List<Received> exchange(CompressionType configured, List<String> accepted, int flags, String... commands) throws Exception {
        try (RecordingServer server = new RecordingServer(accepted)) {
            SingleMongoConnectDriver driver = new SingleMongoConnectDriver();
            driver.setCompression(configured.getCode());
            SingleMongoConnection con = new SingleMongoConnection();

            try {
                con.connect(driver, "127.0.0.1", server.port());
                int id = 100_000;

                for (String command : commands) {
                    send(con, id++, flags, command);
                }

                // the answer to the last request says that everything before it arrived
                send(con, id, 0, "ping");
            } finally {
                con.close();
            }

            return new ArrayList<>(server.received);
        }
    }

    @Test
    public void withoutCompressionNothingIsOffered() throws Exception {
        assertNull(exchange(CompressionType.NONE, null, 0).get(0).offered());
    }

    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    public void onlyTheConfiguredCompressorIsOfferedAndUsed(CompressionType type) throws Exception {
        List<Received> received = exchange(type, List.of(type.name().toLowerCase()), 0, "find");
        assertEquals(List.of(type.name().toLowerCase()), received.get(0).offered());
        assertEquals(Integer.valueOf(type.getCode()), received.get(1).compressor());
    }

    @Test
    public void aServerThatDoesNotAcceptTheCompressorGetsPlainMessages() throws Exception {
        assertNull(exchange(CompressionType.SNAPPY, List.of("zlib"), 0, "find").get(1).compressor());
        assertNull(exchange(CompressionType.SNAPPY, null, 0, "find").get(1).compressor());
    }

    @Test
    public void commandsWithSecretsAndTheHandshakeAreNeverCompressed() throws Exception {
        String[] commands = {"hello", "isMaster", "saslStart", "saslContinue", "getnonce", "authenticate", "createUser", "updateUser", "copydbSaslStart", "copydbgetnonce",
                             "copydb"};
        List<Received> received = exchange(CompressionType.ZLIB, List.of("zlib"), 0, commands);

        for (Received r : received.subList(0, 1 + commands.length)) {
            assertNull(r.compressor(), r.command());
        }
    }

    @Test
    public void aCompressedRequestKeepsItsMoreToComeFlag() throws Exception {
        Received insert = exchange(CompressionType.SNAPPY, List.of("snappy"), OpMsg.MORE_TO_COME, "insert").get(1);
        assertEquals(Integer.valueOf(OpCompressed.COMPRESSOR_SNAPPY), insert.compressor());
        assertEquals(OpMsg.MORE_TO_COME, insert.flags());
    }
}
