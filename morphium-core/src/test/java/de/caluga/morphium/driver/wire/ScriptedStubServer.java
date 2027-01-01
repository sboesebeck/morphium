package de.caluga.morphium.driver.wire;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;

/**
 * A one-node primary speaking just enough OP_MSG for the wire drivers. Commands other than hello are
 * answered from a script, in order; without a scripted answer they get an answer that fits them.
 */
class ScriptedStubServer implements AutoCloseable {
    /** scripted "answer": the server closes the socket instead */
    static final Map<String, Object> DROP = Doc.of("drop", true);
    /** scripted "answer": the request is never answered, the socket stays open */
    static final Map<String, Object> HOLD = Doc.of("hold", true);
    /** key of a scripted answer: milliseconds to wait before it is sent */
    static final String DELAY = "stubDelayMs";

    /** the commands received, without the hellos */
    final List<Map<String, Object>> received = new CopyOnWriteArrayList<>();

    final AtomicInteger hellos = new AtomicInteger();
    private final ServerSocket serverSocket;
    private final List<Socket> clients = new CopyOnWriteArrayList<>();
    private final Queue<Map<String, Object>> script = new ConcurrentLinkedQueue<>();
    private final AtomicInteger msgId = new AtomicInteger(1000);
    /** while set, hellos are not answered until it is counted down */
    volatile CountDownLatch holdHello;

    /** changes the hello answer, e.g. to advertise what a replica set of mongod does */
    volatile java.util.function.Consumer<Map<String, Object>> helloCustomizer;

    /** while set, a DROP takes all connections with it, as a server which goes away does */
    volatile boolean dropAllConnections;

    ScriptedStubServer() throws Exception {
        serverSocket = new ServerSocket();
        serverSocket.bind(new InetSocketAddress("127.0.0.1", 0));
        daemon(this::acceptLoop);
    }

    String address() {
        return "127.0.0.1:" + serverSocket.getLocalPort();
    }

    @SafeVarargs
    final void answer(Map<String, Object>... answers) {
        script.addAll(List.of(answers));
    }

    final void clearScript() {
        script.clear();
    }

    static Map<String, Object> error(int code) {
        return Doc.of("ok", 0.0, "code", code, "errmsg", "scripted error " + code);
    }

    private static void daemon(Runnable r) {
        Thread t = new Thread(r, "scripted-stub");
        t.setDaemon(true);
        t.start();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                Socket s = serverSocket.accept();
                clients.add(s);
                daemon(() -> serve(s));
            } catch (Exception e) {
                return;
            }
        }
    }

    private void serve(Socket s) {
        try (s) {
            InputStream in = s.getInputStream();
            OutputStream out = s.getOutputStream();

            while (true) {
                if (!(WireProtocolMessage.parseFromStream(in) instanceof OpMsg request)) {
                    return;
                }

                Map<String, Object> doc = request.getFirstDoc();
                Map<String, Object> answer;

                if (doc.containsKey("hello") || doc.containsKey("isMaster") || doc.containsKey("ismaster")) {
                    CountDownLatch hold = holdHello;
                    hellos.incrementAndGet();

                    if (hold != null) {
                        hold.await();
                    }

                    answer = Doc.of("ok", (Object) 1.0, "helloOk", true)
                             .add("isWritablePrimary", true)
                             .add("secondary", false)
                             .add("setName", "rsStub")
                             .add("hosts", List.of(address()))
                             .add("primary", address())
                             .add("me", address())
                             .add("maxBsonObjectSize", 16 * 1024 * 1024)
                             .add("maxMessageSizeBytes", 48000000)
                             .add("maxWriteBatchSize", 100000)
                             .add("localTime", new Date());
                    java.util.function.Consumer<Map<String, Object>> customizer = helloCustomizer;

                    if (customizer != null) {
                        customizer.accept(answer);
                    }
                } else {
                    received.add(doc);
                    answer = script.poll();

                    if (answer == DROP) {
                        if (dropAllConnections) {
                            for (Socket other : clients) {
                                if (other != s) {
                                    other.close();
                                }
                            }
                        }

                        return;
                    }

                    if (answer == HOLD) {
                        continue;
                    }

                    if (answer != null && answer.get(DELAY) instanceof Number delay) {
                        Thread.sleep(delay.longValue());
                        answer = new java.util.LinkedHashMap<>(answer);
                        answer.remove(DELAY);
                    }

                    if (answer == null) {
                        answer = doc.containsKey("find") ? cursor(0, "firstBatch", 1) : Doc.of("ok", (Object) 1.0, "n", 1);
                    }
                }

                OpMsg reply = new OpMsg();
                reply.setMessageId(msgId.incrementAndGet());
                reply.setResponseTo(request.getMessageId());
                reply.setFirstDoc(answer);
                out.write(reply.bytes());
                out.flush();
            }
        } catch (Exception e) {
            // connection died or server shutting down
        }
    }

    static Map<String, Object> cursor(long id, String batch, int docs) {
        List<Map<String, Object>> content = new java.util.ArrayList<>();

        for (int i = 0; i < docs; i++) {
            content.add(Doc.of("_id", i));
        }

        return Doc.of("ok", (Object) 1.0, "cursor", Doc.of("id", (Object) id, "ns", "testdb.coll", batch, content));
    }

    @Override
    public void close() throws Exception {
        CountDownLatch hold = holdHello;

        if (hold != null) {
            hold.countDown();
        }

        serverSocket.close();

        for (Socket s : clients) {
            s.close();
        }
    }
}
