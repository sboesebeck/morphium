package de.caluga.poppydb;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.MorphiumConfig.CompressionType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * GitHub #503: what PoppyDB negotiates and which replies it compresses, for every {@code --compressor} setting.
 */
@Tag("server")
public class CompressionWireE2ETest {

    private static final List<CompressionType> COMPRESSORS = List.of(CompressionType.SNAPPY, CompressionType.ZLIB, CompressionType.ZSTD);

    private static PoppyDB start(int port, CompressionType server) throws Exception {
        PoppyDB srv = new PoppyDB(port, "localhost", 20, 60, server.getCode());
        srv.start();
        long deadline = System.currentTimeMillis() + 10_000;

        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return srv;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }

                Thread.sleep(50);
            }
        }
    }

    private static OpMsg command(int id, Map<String, Object> doc) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(id);
        msg.setFirstDoc(doc);
        return msg;
    }

    private static WireProtocolMessage wrapped(OpMsg msg, CompressionType type, int declaredSize) throws Exception {
        byte[] payload = msg.getPayload();
        OpCompressed c = new OpCompressed();
        c.setMessageId(msg.getMessageId());
        c.setOriginalOpCode(msg.getOpCode());
        c.setCompressorId(type.getCode());
        c.setUncompressedSize(declaredSize < 0 ? payload.length : declaredSize);
        c.setCompressedMessage(payload);
        return c;
    }

    /** the reply as it came: its compressor (null: plain) and its document */
    private record Reply(Integer compressor, Map<String, Object> doc) {
    }

    private static Reply send(Socket socket, WireProtocolMessage request) throws Exception {
        socket.getOutputStream().write(request.bytes());
        socket.getOutputStream().flush();
        InputStream in = socket.getInputStream();
        WireProtocolMessage answer = WireProtocolMessage.parseFromStream(in);

        if (answer instanceof OpCompressed c) {
            OpMsg inner = new OpMsg();
            inner.parsePayload(c.getCompressedMessage(), 0);
            return new Reply(c.getCompressorId(), inner.getFirstDoc());
        }

        return new Reply(null, ((OpMsg) answer).getFirstDoc());
    }

    private static Map<String, Object> hello(List<String> offered) {
        Doc hello = Doc.of("hello", 1, "$db", "admin");

        if (offered != null) {
            hello.put("compression", offered);
        }

        return hello;
    }

    @ParameterizedTest
    @EnumSource(CompressionType.class)
    public void onlyWhatWasAgreedIsAnsweredCompressed(CompressionType server) throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = start(port, server);
        Integer agreed = server == CompressionType.NONE ? null : server.getCode();
        List<String> expected = server == CompressionType.NONE ? null : List.of(server.name().toLowerCase());

        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(10_000);
            assertEquals(expected, send(socket, command(1, hello(List.of("zstd", "snappy", "zlib")))).doc().get("compression"));
            assertNull(send(socket, command(2, hello(null))).doc().get("compression"), "nothing offered");
            int id = 3;

            for (CompressionType client : COMPRESSORS) {
                // the server reads every compressor, whether it was agreed or not (6.x clients compress without asking)
                Reply ping = send(socket, wrapped(command(id++, Doc.of("ping", 1, "$db", "admin")), client, -1));
                assertEquals(1.0, ping.doc().get("ok"), "ping with " + client);
                assertEquals(client == server ? agreed : null, ping.compressor(), "reply to " + client);

                Reply greeting = send(socket, wrapped(command(id++, hello(List.of(client.name().toLowerCase()))), client, -1));
                assertNull(greeting.compressor(), "a hello reply is never compressed");
            }

            Reply plain = send(socket, command(id, Doc.of("ping", 1, "$db", "admin")));
            assertNull(plain.compressor(), "an uncompressed request is answered uncompressed");
        } finally {
            srv.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(value = CompressionType.class, names = "NONE", mode = EnumSource.Mode.EXCLUDE)
    public void aDeclaredSizeAboveTheLimitIsNotUnpackedAndTheServerStaysUp(CompressionType type) throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = start(port, type);

        try (Socket socket = new Socket("localhost", port)) {
            socket.setSoTimeout(2_000);
            socket.getOutputStream().write(wrapped(command(1, Doc.of("ping", 1, "$db", "admin")), type, Integer.MAX_VALUE - 100).bytes());
            socket.getOutputStream().flush();

            // answered once, the connection is closed, the server goes on (MOR-153)
            OpMsg refusal = (OpMsg) WireProtocolMessage.parseFromStream(socket.getInputStream());
            assertEquals(17, refusal.getFirstDoc().get("code"));
            assertEquals(-1, socket.getInputStream().read());

            try (Socket next = new Socket("localhost", port)) {
                next.setSoTimeout(2_000);
                assertEquals(1.0, send(next, command(2, Doc.of("ping", 1, "$db", "admin"))).doc().get("ok"));
            }
        } finally {
            srv.shutdown();
        }
    }

    @ParameterizedTest
    @EnumSource(CompressionType.class)
    public void theDriverRoundTripsWithEveryServerSetting(CompressionType server) throws Exception {
        int port = TestPorts.next();
        PoppyDB srv = start(port, server);

        try {
            for (CompressionType client : CompressionType.values()) {
                MorphiumConfig cfg = new MorphiumConfig();
                cfg.clusterSettings().setHostSeed("localhost:" + port);
                cfg.connectionSettings().setDatabase("compression_" + client);
                cfg.driverSettings().setCompressionType(client);

                try (Morphium morphium = new Morphium(cfg)) {
                    String large = "compressible ".repeat(100_000);
                    UncachedObject o = new UncachedObject();
                    o.setStrValue(large);
                    morphium.insert(o);
                    assertEquals(large, morphium.createQueryFor(UncachedObject.class).asList().get(0).getStrValue(), client + " against " + server);
                }
            }
        } finally {
            srv.shutdown();
        }
    }
}
