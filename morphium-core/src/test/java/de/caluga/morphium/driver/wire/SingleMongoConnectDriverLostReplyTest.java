package de.caluga.morphium.driver.wire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumWriteStateUnknownException;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * A write over {@link SingleMongoConnectDriver} whose reply is lost must surface as
 * {@link MorphiumWriteStateUnknownException}, not as a generic driver error: the connection
 * wrapper used to retry {@code readSingleAnswer} on the same (already closed) connection,
 * turning the lost reply into "Connection closed" and hiding the unknown outcome from the
 * command layer (#293 review).
 */
public class SingleMongoConnectDriverLostReplyTest {

    @Test
    public void lostReplyOnAnInsertIsWriteStateUnknownAndSentOnce() throws Exception {
        try (LostReplyMongod server = new LostReplyMongod()) {
            SingleMongoConnectDriver drv = new SingleMongoConnectDriver();
            drv.setHostSeed(List.of("127.0.0.1:" + server.getPort()));
            drv.setConnectionTimeout(1000);
            drv.setRetriesOnNetworkError(3);
            drv.setSleepBetweenErrorRetries(10);
            drv.setMaxWaitTime(2000);
            drv.setHeartbeatFrequency(500);
            try {
                drv.connect();
                MongoConnection con = drv.getConnection();
                InsertMongoCommand ins = new InsertMongoCommand(con);
                ins.setDb("testdb").setColl("testcoll");
                ins.setDocuments(List.of(Doc.of("value", 42)));

                assertThrows(MorphiumWriteStateUnknownException.class, ins::execute);
                assertEquals(1, server.inserts.get(), "the insert must not be re-sent");
            } finally {
                drv.close();
            }
        }
    }

    /** answers hello, swallows an insert by closing the socket without a reply */
    private static class LostReplyMongod implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final List<Socket> clients = new CopyOnWriteArrayList<>();
        private final AtomicInteger msgId = new AtomicInteger(1000);
        final AtomicInteger inserts = new AtomicInteger();
        private volatile boolean running = true;
        private final int port;

        LostReplyMongod() throws Exception {
            serverSocket = new ServerSocket();
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress("127.0.0.1", 0));
            port = serverSocket.getLocalPort();
            Thread acceptor = new Thread(this::acceptLoop, "lost-reply-mongod-" + port);
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int getPort() {
            return port;
        }

        private void acceptLoop() {
            while (running) {
                try {
                    Socket s = serverSocket.accept();
                    clients.add(s);
                    Thread t = new Thread(() -> serve(s), "lost-reply-conn-" + port);
                    t.setDaemon(true);
                    t.start();
                } catch (Exception e) {
                    return;
                }
            }
        }

        private void serve(Socket s) {
            try {
                InputStream in = s.getInputStream();
                OutputStream out = s.getOutputStream();
                while (running && !s.isClosed()) {
                    WireProtocolMessage incoming = WireProtocolMessage.parseFromStream(in);
                    if (incoming == null || !(incoming instanceof OpMsg request)) {
                        return;
                    }
                    if (request.getFirstDoc() != null && request.getFirstDoc().containsKey("insert")) {
                        inserts.incrementAndGet();
                        s.close(); // the reply is lost
                        return;
                    }
                    String hostPort = "localhost:" + port;
                    OpMsg reply = new OpMsg();
                    reply.setMessageId(msgId.incrementAndGet());
                    reply.setResponseTo(request.getMessageId());
                    reply.setFirstDoc(Doc.of(
                            "ok", (Object) 1.0,
                            "isWritablePrimary", true,
                            "helloOk", true)
                        .add("hosts", List.of(hostPort))
                        .add("primary", hostPort)
                        .add("maxBsonObjectSize", 16 * 1024 * 1024)
                        .add("maxMessageSizeBytes", 48000000)
                        .add("maxWriteBatchSize", 100000)
                        .add("localTime", new Date()));
                    out.write(reply.bytes());
                    out.flush();
                }
            } catch (Exception e) {
                // connection dropped - fine
            }
        }

        @Override
        public void close() {
            running = false;
            for (Socket s : clients) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }
            try {
                serverSocket.close();
            } catch (Exception ignored) {
            }
        }
    }
}
