package de.caluga.poppydb;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.poppydb.election.ElectionConfig;
import io.netty.channel.EventLoopGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * #574: {@code PoppyDB.shutdown()} ends in bounded time, also with a hanging event loop, and the event loop threads
 * (daemons since then) are not what keeps a process alive.
 */
@Tag("server")
public class ShutdownBoundedTest {

    private final List<PoppyDB> servers = new ArrayList<>();
    private final CountDownLatch release = new CountDownLatch(1);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final Logger poppyLogger = (Logger) LoggerFactory.getLogger(PoppyDB.class);

    @BeforeEach
    void attachAppender() {
        logged.start();
        poppyLogger.addAppender(logged);
    }

    @AfterEach
    void cleanup() {
        release.countDown();
        servers.forEach(PoppyDB::shutdown);
        poppyLogger.detachAppender(logged);
    }

    private PoppyDB newServer(int port) {
        PoppyDB server = new PoppyDB(port, "localhost", 100, 60);
        servers.add(server);
        return server;
    }

    private List<String> eventLoopWarnings() {
        return new ArrayList<>(logged.list).stream()
               .filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("event loop"))
               .map(ILoggingEvent::getFormattedMessage)
               .toList();
    }

    @Test
    void blockedEventLoopDoesNotBlockShutdown() throws Exception {
        PoppyDB server = newServer(TestPorts.next());
        server.start();

        var field = PoppyDB.class.getDeclaredField("workerGroup");
        field.setAccessible(true);
        AtomicReference<Thread> blocked = new AtomicReference<>();
        CountDownLatch entered = new CountDownLatch(1);
        ((EventLoopGroup) field.get(server)).next().execute(() -> {
            blocked.set(Thread.currentThread());
            entered.countDown();

            // Deaf to interrupts, as a really hanging loop would be
            while (release.getCount() > 0) {
                try {
                    release.await();
                } catch (InterruptedException ignored) {
                }
            }
        });
        assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

        Thread shutdown = new Thread(server::shutdown, "bounded-shutdown-test");
        shutdown.setDaemon(true);
        shutdown.start();
        shutdown.join(20_000);

        assertThat(shutdown.isAlive()).as("shutdown() still running after 20s").isFalse();
        assertThat(blocked.get().isDaemon()).as("a hanging event loop must not keep the JVM alive").isTrue();
        assertThat(blocked.get().getName()).contains("worker");
        assertThat(eventLoopWarnings()).singleElement().asString()
        .contains("worker")
        .contains(blocked.get().getName())
        .contains(ShutdownBoundedTest.class.getName())
        .contains("lost");
    }

    @Test
    void normalShutdownLogsNoEventLoopWarning() throws Exception {
        PoppyDB server = newServer(TestPorts.next());
        server.start();

        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("localhost", server.getPort()), 2000);
            server.shutdown();
        }

        assertThat(eventLoopWarnings()).isEmpty();
    }

    @Test
    void followerWithoutLoadStopsQuickly() throws Exception {
        List<Integer> ports = List.of(TestPorts.next(), TestPorts.next(), TestPorts.next());
        List<String> hosts = ports.stream().map(p -> "localhost:" + p).toList();
        List<PoppyDB> nodes = new ArrayList<>();
        int priority = 100;

        for (int port : ports) {
            PoppyDB node = newServer(port);
            node.configureReplicaSet("rs0", hosts, null, true, new ElectionConfig()
                                     .setElectionTimeoutMinMs(1000)
                                     .setElectionTimeoutMaxMs(2000)
                                     .setHeartbeatIntervalMs(200)
                                     .setPersistState(false)
                                     .setElectionPriority(priority));
            node.start();
            nodes.add(node);
            priority /= 2;
        }

        // A synced follower has a started replication, so its delayed liveness probe is scheduled
        waitFor(() -> nodes.stream().anyMatch(n -> n.getElectionManager().isLeader())
                && nodes.stream().filter(n -> !n.getElectionManager().isLeader()).noneMatch(PoppyDB::isSecondarySyncing),
                60_000);
        PoppyDB follower = nodes.stream().filter(n -> !n.getElectionManager().isLeader()).findFirst().orElseThrow();

        long start = System.currentTimeMillis();
        follower.shutdown();
        long took = System.currentTimeMillis() - start;
        LoggerFactory.getLogger(ShutdownBoundedTest.class).info("follower shutdown took {}ms", took);

        assertThat(took).isLessThan(2000);
    }

    @Test
    void cliRunsUntilSigterm() throws Exception {
        int port = TestPorts.next();
        Path out = Files.createTempFile("poppydb-cli", ".log");
        Process child = startJvm(out, PoppyDBCLI.class, "--no-config", "--port", String.valueOf(port), "--bind",
                                 "localhost");

        try {
            waitFor(() -> accepts(port), 30_000);
            assertThat(child.waitFor(3, TimeUnit.SECONDS)).as(Files.readString(out)).isFalse();

            child.destroy();

            assertThat(child.waitFor(30, TimeUnit.SECONDS)).as(Files.readString(out)).isTrue();
            assertThat(Files.readString(out)).contains("PoppyDB shutdown complete");
        } finally {
            child.destroyForcibly();
            Files.deleteIfExists(out);
        }
    }

    @Test
    void embeddedServerKeepsTheJvmAliveAfterMainEnds() throws Exception {
        int port = TestPorts.next();
        Path out = Files.createTempFile("poppydb-embedded", ".log");
        Process child = startJvm(out, EmbeddedMain.class, String.valueOf(port));

        try {
            waitFor(() -> read(out).contains(EmbeddedMain.DONE), 30_000);
            assertThat(child.waitFor(5, TimeUnit.SECONDS)).as(read(out)).isFalse();
            assertThat(accepts(port)).isTrue();
        } finally {
            child.destroyForcibly();
            Files.deleteIfExists(out);
        }
    }

    /** An application embedding PoppyDB whose main thread ends right after start(). */
    static class EmbeddedMain {
        static final String DONE = "embedded main done";

        public static void main(String[] args) throws Exception {
            new PoppyDB(Integer.parseInt(args[0]), "localhost", 20, 5).start();
            System.out.println(DONE);
        }
    }

    private static Process startJvm(Path out, Class<?> main, String... args) throws Exception {
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        List<String> command = new ArrayList<>(List.of(java, "-Xmx256m", "-cp", System.getProperty("java.class.path"),
                                               main.getName()));
        command.addAll(List.of(args));
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(out.toFile()).start();
    }

    private static String read(Path file) {
        try {
            return Files.readString(file);
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static boolean accepts(int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("localhost", port), 500);
            return true;
        } catch (java.io.IOException e) {
            return false;
        }
    }

    private static void waitFor(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;

        while (!condition.getAsBoolean()) {
            assertThat(System.currentTimeMillis()).as("timed out").isLessThan(deadline);
            Thread.sleep(50);
        }
    }
}
