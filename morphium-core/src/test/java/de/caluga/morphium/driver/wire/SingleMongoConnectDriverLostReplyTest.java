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
import java.util.Map;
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

    @Test
    public void idleConnectionClosedByServerIsReplacedOnTheNextGetConnection() throws Exception {
        try (LostReplyMongod server = new LostReplyMongod()) {
            server.dropInsertReply = false;
            SingleMongoConnectDriver drv = new SingleMongoConnectDriver();
            drv.setHostSeed(List.of("127.0.0.1:" + server.getPort()));
            drv.setConnectionTimeout(1000);
            drv.setRetriesOnNetworkError(3);
            drv.setSleepBetweenErrorRetries(10);
            drv.setMaxWaitTime(2000);
            // keep the heartbeat out of the test: only the borrow path may replace the connection
            drv.setHeartbeatFrequency(3_600_000);
            try {
                drv.connect();
                MongoConnection first = drv.getConnection();
                drv.releaseConnection(first);
                Thread.sleep(300); // let the initial heartbeat settle

                Thread.sleep(1_200); // idle past the 1 s probe threshold
                server.closeOpenConnections();

                MongoConnection second = drv.getConnection();
                InsertMongoCommand ins = new InsertMongoCommand(second);
                ins.setDb("testdb").setColl("testcoll");
                ins.setDocuments(List.of(Doc.of("value", 42)));
                try {
                    Map<String, Object> result = ins.execute();
                    assertEquals(1.0, result.get("ok"));
                } finally {
                    ins.releaseConnection();
                }
                assertEquals(1, server.inserts.get(), "the insert reaches the server exactly once");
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
        private volatile boolean dropInsertReply = true;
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
                        if (dropInsertReply) {
                            s.close(); // the reply is lost
                            return;
                        }
                        sendReply(out, request, Doc.of("ok", 1.0, "n", 1));
                        continue;
                    }
                    String hostPort = "localhost:" + port;
                    sendReply(out, request, Doc.of(
                            "ok", (Object) 1.0,
                            "isWritablePrimary", true,
                            "helloOk", true)
                        .add("hosts", List.of(hostPort))
                        .add("primary", hostPort)
                        .add("maxBsonObjectSize", 16 * 1024 * 1024)
                        .add("maxMessageSizeBytes", 48000000)
                        .add("maxWriteBatchSize", 100000)
                        .add("localTime", new Date()));
                }
            } catch (Exception e) {
                // connection dropped - fine
            }
        }

        private void sendReply(OutputStream out, OpMsg request, Map<String, Object> body) throws Exception {
            OpMsg reply = new OpMsg();
            reply.setMessageId(msgId.incrementAndGet());
            reply.setResponseTo(request.getMessageId());
            reply.setFirstDoc(body);
            out.write(reply.bytes());
            out.flush();
        }

        /** Closes every open client connection like a server restart or idle timeout. */
        void closeOpenConnections() {
            for (Socket s : clients) {
                try {
                    s.close();
                } catch (Exception ignored) {
                }
            }
            clients.clear();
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
