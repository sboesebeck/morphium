package de.caluga.poppydb;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.Reader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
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

            // the server driver starts with local, admin and test; ../escape is skipped
            assertEquals(3, dumped, "local, admin and test must be dumped, ../escape skipped");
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

    @Test
    public void f4_failedDumpDoesNotAdvanceLastDumpMsAndPersistsSequence(@TempDir Path tmp) throws Exception {
        Path dump = tmp.resolve("dump");
        Files.createDirectories(dump);
        PoppyDB srv = new PoppyDB(freePort(), "127.0.0.1", 100, 10);
        srv.setDumpDirectory(dump.toFile());
        try {
            srv.getDriver().store("good", "c", List.of(Doc.of("_id", "1", "v", "x")), null);
            int first = srv.dumpNow();
            assertEquals(4, first, "local, admin, test and good must be dumped");
            long lastDump = ((Number) srv.getDumpStatus().get("lastDumpMs")).longValue();
            assertTrue(lastDump > 0, "a successful dump must advance lastDumpMs");

            Path blocked = dump.resolve("good.morphium.gz.tmp");
            Files.createDirectory(blocked);
            Files.writeString(blocked.resolve("blocker"), "x");
            srv.getDriver().advanceChangeStreamSequenceTo(424242L);

            IOException thrown = assertThrows(IOException.class, srv::dumpNow,
                    "a failed write must raise instead of looking like success");
            assertTrue(thrown.getMessage().contains("good"),
                    "the exception must name the failed database: " + thrown.getMessage());
            assertEquals(lastDump, ((Number) srv.getDumpStatus().get("lastDumpMs")).longValue(),
                    "lastDumpMs must not advance when a dump write failed");
            assertTrue(Files.exists(dump.resolve("sequence-state.properties")),
                    "sequence state must be persisted even though the dump threw");
            Properties props = new Properties();
            try (Reader reader = Files.newBufferedReader(dump.resolve("sequence-state.properties"))) {
                props.load(reader);
            }
            assertEquals("424242", props.getProperty("changeStreamSequence"));
            Files.delete(blocked.resolve("blocker"));
            Files.delete(blocked);
        } finally {
            try {
                srv.shutdown();
            } catch (Exception ignored) {
            }
        }
    }
}
