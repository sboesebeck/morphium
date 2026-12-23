package de.caluga.test.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.poppydb.PoppyDB;
import de.caluga.poppydb.config.UserSpec;
import de.caluga.poppydb.config.UsersFileSpec;
import de.caluga.test.mongo.suite.base.TestUtils;
import de.caluga.test.mongo.suite.data.UncachedObject;

/**
 * A Morphium change stream of a normal user over real sockets with --auth recovers when the server
 * restarts (#506). The monitor opens a new stream after the restart; the answer to a getMore with
 * an id the server does not know is pinned in CursorOwnershipTest.
 */
@Tag("server")
public class ChangeStreamRestartAuthTest {

    private int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void startServer(PoppyDB srv, int port) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try {
                srv.start();
                break;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(100);
            }
        }
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    private PoppyDB newServer(int port) {
        PoppyDB srv = new PoppyDB(port, "localhost", 100, 1);
        srv.setAuthRequired(true);
        srv.setRootUser("root", "rootpw");
        // the monitor must not log in as root: root may use every cursor, which would hide the 13
        srv.setBootstrapUsers(new UsersFileSpec(null, List.of(new UserSpec("app", "admin", "apppw",
                List.of(Map.of("role", "readWrite", "db", "restart_auth_test")), List.of())), List.of()));
        return srv;
    }

    private Morphium connect(int port) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setHostSeed("localhost:" + port);
        cfg.connectionSettings().setDatabase("restart_auth_test");
        cfg.connectionSettings().setMaxConnections(10);
        cfg.authSettings().setMongoLogin("app").setMongoPassword("apppw").setMongoAuthDb("admin");
        return new Morphium(cfg);
    }

    @Test
    public void changeStreamRecoversAfterRestartWithAuth() throws Exception {
        int port = freePort();
        PoppyDB srv = newServer(port);
        startServer(srv, port);

        var csmLogger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(ChangeStreamMonitor.class);
        var monitorLog = new ListAppender<ILoggingEvent>();
        monitorLog.start();
        csmLogger.addAppender(monitorLog);

        Morphium watcherMorphium = connect(port);
        Morphium writerMorphium = connect(port);
        ChangeStreamMonitor monitor = null;
        try {
            AtomicInteger events = new AtomicInteger();
            monitor = new ChangeStreamMonitor(watcherMorphium, "uncached_object", false);
            monitor.addListener(evt -> {
                events.incrementAndGet();
                return true;
            });
            monitor.start();

            writerMorphium.store(new UncachedObject("before-restart", 1));
            TestUtils.waitForConditionToBecomeTrue(20_000, "monitor never saw the first event",
                () -> events.get() >= 1);

            srv.shutdown();
            writerMorphium.close();
            srv = newServer(port);
            startServer(srv, port);

            writerMorphium = connect(port);
            int before = events.get();
            final Morphium writer = writerMorphium;
            AtomicInteger seq = new AtomicInteger();
            TestUtils.waitForConditionToBecomeTrue(45_000, "no event after restart with --auth",
                () -> {
                    writer.store(new UncachedObject("after-restart", seq.incrementAndGet()));
                    try {
                        Thread.sleep(500);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return events.get() > before;
                });

            long unauthorized = monitorLog.list.stream()
                    .filter(ev -> ev.getFormattedMessage().contains("not authorized"))
                    .count();
            assertEquals(0, unauthorized,
                "the monitor must not see a 13 for the old cursor id after the restart");
        } finally {
            csmLogger.detachAppender(monitorLog);
            if (monitor != null) {
                monitor.terminate();
            }
            watcherMorphium.close();
            writerMorphium.close();
            srv.shutdown();
        }
    }
}
