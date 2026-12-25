package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #551 Part A through PoppyDB: a traversal database name created over the wire must not make
 * dumpNow write outside the dump directory, the sequence state is still persisted, and the
 * skipped database is visible in dumpStatus.
 */
@Tag("server")
public class DumpPathSafetyPoppyTest {

    private int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void waitForPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("127.0.0.1", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    @Test
    public void t8_wireCreatedTraversalDatabaseStaysInsideDumpDirectory(@TempDir Path tmp) throws Exception {
        Path parent = tmp.resolve("parent");
        Files.createDirectories(parent);
        Path dump = parent.resolve("dump");
        Files.createDirectories(dump);

        int port = freePort();
        PoppyDB srv = new PoppyDB(port, "127.0.0.1", 100, 10);
        srv.setDumpDirectory(dump.toFile());
        PooledDriver client = new PooledDriver();
        try {
            srv.start();
            waitForPort(port);

            client.setHostSeed("127.0.0.1:" + port);
            client.setMaxConnections(10);
            client.setConnectionTimeout(3000);
            client.connect();
            MongoConnection con = client.getPrimaryConnection(null);
            try {
                assertEquals(0, new CountMongoCommand(con).setDb("../escape").setColl("c")
                        .setQuery(Doc.of()).getCount(),
                        "the read creates the traversal database on the in-memory store");
            } finally {
                client.releaseConnection(con);
            }

            int dumped = srv.dumpNow();

            assertTrue(dumped >= 1, "the good/internal databases must still be dumped");
            assertFalse(Files.exists(parent.resolve("escape.morphium.gz")),
                    "no dump file may appear outside the dump directory");
            List<String> parentNames;
            try (var stream = Files.list(parent)) {
                parentNames = stream.map(p -> p.getFileName().toString()).sorted().toList();
            }
            assertEquals(List.of("dump"), parentNames);
            assertTrue(Files.exists(dump.resolve("sequence-state.properties")),
                    "sequence state must still be persisted when a database was skipped");
            Map<String, Object> status = srv.getDumpStatus();
            Object skipped = status.get("skippedDatabases");
            assertTrue(skipped instanceof List<?> && ((List<?>) skipped).contains("../escape"),
                    "dumpStatus must expose the skipped database: " + status);
        } finally {
            try {
                client.close();
            } catch (Exception ignored) {
            }
            try {
                srv.shutdown();
            } catch (Exception ignored) {
            }
        }
    }
}
