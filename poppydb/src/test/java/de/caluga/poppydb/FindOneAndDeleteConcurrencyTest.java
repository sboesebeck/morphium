package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;

/** #608: clients that call findOneAndDelete at the same time get different documents */
@Tag("server")
public class FindOneAndDeleteConcurrencyTest {

    private static final String DB = "fad";
    private static final String COLL = "jobs";
    private static final int DOCS = 3000;
    private static final int CLIENTS = 8;

    @Test
    public void everyDocumentGoesToOneClient() throws Exception {
        int port = TestPorts.next();
        PoppyDB server = new PoppyDB(port, "localhost", 50, 5);
        List<SingleMongoConnectDriver> clients = new ArrayList<>();
        ExecutorService ex = Executors.newFixedThreadPool(CLIENTS);

        try {
            server.start();
            awaitPort(port);
            List<Map<String, Object>> docs = new ArrayList<>();

            for (int i = 0; i < DOCS; i++) {
                docs.add(Doc.of("_id", i));
            }

            server.getDriver().insert(DB, COLL, docs, null);
            Map<Object, AtomicInteger> handedOut = new ConcurrentHashMap<>();
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < CLIENTS; t++) {
                SingleMongoConnectDriver client = new SingleMongoConnectDriver();
                client.setHostSeed("localhost:" + port);
                client.connect(null);
                clients.add(client);
                futures.add(ex.submit(() -> {
                    var con = client.getPrimaryConnection(null);

                    while (true) {
                        Map<String, Object> doc = new FindAndModifyMongoCommand(con).setDb(DB).setColl(COLL)
                                .setQuery(Doc.of()).setRemove(true).execute();

                        if (doc == null) {
                            break;
                        }

                        handedOut.computeIfAbsent(doc.get("_id"), k -> new AtomicInteger()).incrementAndGet();
                    }

                    client.releaseConnection(con);
                    return null;
                }));
            }

            for (Future<?> f : futures) {
                f.get(120, TimeUnit.SECONDS);
            }

            assertEquals(DOCS, handedOut.size());
            assertEquals(0, handedOut.values().stream().filter(n -> n.get() > 1).count(), "documents handed out more than once");
        } finally {
            ex.shutdownNow();
            clients.forEach(SingleMongoConnectDriver::close);
            server.shutdown();
        }
    }

    private static void awaitPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;

        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return;
            } catch (Exception e) {
                assertTrue(System.currentTimeMillis() < deadline, "server not up on port " + port);
                Thread.sleep(20);
            }
        }
    }
}
