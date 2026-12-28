package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@Tag("server")
class MapReduceWireTest {
    private PoppyDB server;
    private int requestId;

    private Socket start(String... flags) throws Exception {
        int port;
        try (var socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        var options = PoppyDBCLI.parse(flags, 0);
        options.port = port;
        options.bind = "127.0.0.1";
        server = PoppyDBCLI.buildServer(options);
        server.start();
        Socket socket = new Socket(options.bind, port);
        socket.setSoTimeout(20000);
        return socket;
    }

    @AfterEach
    void stop() {
        if (server != null) server.shutdown();
    }

    private Map<String, Object> send(Socket socket, Doc doc) throws Exception {
        OpMsg message = new OpMsg();
        message.setMessageId(++requestId);
        message.setFirstDoc(doc.add("$db", "test"));
        socket.getOutputStream().write(message.bytes());
        socket.getOutputStream().flush();
        return ((OpMsg) WireProtocolMessage.parseFromStream(socket.getInputStream())).getFirstDoc();
    }

    private Doc job() {
        return Doc.of("mapReduce", "items", "map", "function() { emit(this.key, this.n); }",
                "reduce", "(k, values) => values[0]", "out", Doc.of("inline", 1));
    }

    @Test
    void disabledBeforeDispatchEvenIfClientRequestsOptIn() throws Exception {
        try (Socket socket = start()) {
            var reply = send(socket, job().add("enableMapReduce", true));
            assertEquals(0.0, reply.get("ok"));
            assertEquals(115, reply.get("code"));
            assertFalse(reply.containsKey("results"));
            var commands = (Map<?, ?>) send(socket, Doc.of("listCommands", 1)).get("commands");
            assertFalse(commands.containsKey("mapReduce"));
        }
    }

    @Test
    void optInStillRejectsHostLookupAndAllowsNormalJobsOnSameConnection() throws Exception {
        try (Socket socket = start("--enable-map-reduce")) {
            server.getDriver().store("test", "items", List.of(Doc.of("_id", 1, "key", "x", "n", 4)), null);
            var rejected = send(socket, job().add("map", "function() { Java.type('java.lang.String'); }"));
            assertEquals(0.0, rejected.get("ok"));
            assertEquals(139, rejected.get("code"));
            assertFalse(rejected.containsKey("results"));

            var reply = send(socket, job().add("finalize", "(k, n) => n + 1"));
            assertEquals(1.0, reply.get("ok"), reply::toString);
            assertEquals(List.of(Doc.of("_id", "x", "value", 5L)), reply.get("results"));
            var commands = (Map<?, ?>) send(socket, Doc.of("listCommands", 1)).get("commands");
            assertTrue(commands.containsKey("mapReduce"));
        }
    }

    @Test
    void commandLineCanOverrideAnEnabledConfigFile() {
        var opts = PoppyDBCLI.parse(new String[]{"--enable-map-reduce", "--no-map-reduce"}, 1);
        assertFalse(opts.mapReduceEnabled);
        assertEquals(ServerOptions.Source.CLI, opts.sourceOf("enable-map-reduce"));
        assertFalse(((Map<?, ?>) opts.cmdLineOpts().get("parsed")).containsKey("enable-map-reduce"));
    }
}
