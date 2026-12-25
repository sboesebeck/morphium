package de.caluga.poppydb.election;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.poppydb.PoppyDB;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Peer drivers only live as long as they are used (#502): a node that was leader or candidate
 * once must not keep sockets to its peers forever, and no driver may stay connected once the
 * client cannot reach it any more.
 */
public class ElectionNetworkClientIdleEvictionTest {

    private PoppyDB peer;
    private ElectionNetworkClient client;

    @AfterEach
    void cleanup() {
        if (client != null) {
            client.stop();
            client = null;
        }
        if (peer != null) {
            try {
                peer.shutdown();
            } catch (Exception e) {
                // best effort
            }
            peer = null;
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    /** Records every driver and lets a test act between "driver borrowed" and "driver used". */
    private static class ObservedClient extends ElectionNetworkClient {
        final List<SingleMongoConnectDriver> created = new CopyOnWriteArrayList<>();
        volatile Consumer<SingleMongoConnectDriver> afterBorrow;
        volatile Runnable whileDialing;

        ObservedClient(ElectionManager em) {
            super(em);
        }

        @Override
        SingleMongoConnectDriver newPeerDriver() {
            SingleMongoConnectDriver driver = super.newPeerDriver();
            created.add(driver);
            return driver;
        }

        @Override
        void afterDial(SingleMongoConnectDriver driver) {
            Runnable hook = whileDialing;
            if (hook != null) {
                whileDialing = null;
                hook.run();
            }
        }

        @Override
        SingleMongoConnectDriver getOrCreateConnection(String address) {
            SingleMongoConnectDriver driver = super.getOrCreateConnection(address);
            Consumer<SingleMongoConnectDriver> hook = afterBorrow;
            if (driver != null && hook != null) {
                afterBorrow = null;
                hook.accept(driver);
            }
            return driver;
        }
    }

    private static ElectionManager managerFor(String peerAddress) {
        return new ElectionManager("localhost:1", List.of("localhost:1", peerAddress), new ElectionConfig());
    }

    private String startPeer(int idleTimeoutSeconds) throws Exception {
        int port = freePort();
        peer = new PoppyDB(port, "localhost", 100, idleTimeoutSeconds);
        peer.start();
        return "localhost:" + port;
    }

    private static void assertAnswered(Map<String, Object> reply) {
        assertNotNull(reply, "the peer must answer");
        assertEquals(1.0, ((Number) reply.get("ok")).doubleValue(), "the peer must have answered: " + reply);
    }

    @Test
    void anUnusedPeerDriverIsClosedAndTheNextExchangeDialsAFreshOne() throws Exception {
        String address = startPeer(60);
        client = new ObservedClient(managerFor(address));
        client.setPeerIdleClose(300, 100);
        client.start();

        assertAnswered(client.exchange(address, Doc.of("ping", 1)));
        SingleMongoConnectDriver first = client.peerConnections.get(address);

        long deadline = System.currentTimeMillis() + 3000;
        while (!client.peerConnections.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }

        assertTrue(client.peerConnections.isEmpty(), "an idle peer driver must be evicted");
        assertTrue(client.peerLastUsed.isEmpty(), "the last-use entry goes with the driver: " + client.peerLastUsed);
        assertFalse(first.isConnected(), "the evicted driver must be closed");
        assertAnswered(client.exchange(address, Doc.of("ping", 1)));
        assertNotSame(first, client.peerConnections.get(address), "a fresh driver is dialed");
    }

    @Test
    void aPeerDriverInUseIsNotEvicted() throws Exception {
        String address = startPeer(60);
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        client.setPeerIdleClose(600, 100);
        client.start();

        for (int i = 0; i < 20; i++) {
            assertAnswered(client.exchange(address, Doc.of("ping", 1)));
            Thread.sleep(100);
        }

        assertEquals(1, observed.created.size(), "a driver in use must stay, not be redialed");
    }

    @Test
    void aDriverEvictedWhileASenderHoldsItDoesNotStayConnected() throws Exception {
        String address = startPeer(60);
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        client.start();
        // stop() runs between borrowing the driver and using it; getConnection() revives a closed driver
        observed.afterBorrow = driver -> observed.stop();

        try {
            client.exchange(address, Doc.of("ping", 1));
        } catch (Exception handled) {
            // a network error is an acceptable outcome for this send
        }

        assertTrue(client.peerConnections.isEmpty(), "precondition: the driver is unreachable");
        assertTrue(client.peerLastUsed.isEmpty(), "a send must not stamp a driver that is gone: " + client.peerLastUsed);
        assertFalse(observed.created.get(0).isConnected(),
                "a driver that is no longer reachable through the client must not stay connected");
    }

    @Test
    void aStoppedClientKeepsNoNewPeerDriver() throws Exception {
        String address = startPeer(60);
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        client.start();
        client.stop();

        assertNull(client.getOrCreateConnection(address), "a stopped client hands out no driver");
        assertTrue(client.peerConnections.isEmpty(), "nothing may be inserted after stop()");
        for (SingleMongoConnectDriver driver : observed.created) {
            assertFalse(driver.isConnected(), "no driver may stay connected");
        }
    }

    @Test
    void stopWhileAPeerIsBeingDialedKeepsNothing() throws Exception {
        String address = startPeer(60);
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        client.start();
        // past the first stopped check, not yet inserted
        observed.whileDialing = observed::stop;

        assertNull(client.getOrCreateConnection(address), "the client was stopped while dialing");
        assertTrue(client.peerConnections.isEmpty(), "nothing may be inserted after stop()");
        assertEquals(1, observed.created.size(), "precondition: one driver was dialed");
        assertFalse(observed.created.get(0).isConnected(), "the dialed driver must be closed");
    }

    @Test
    void aSendThatOutlastsTheIdleLimitCountsAsUseWhenItEnds() throws Exception {
        String address = startPeer(60);
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        // not started: no sweeper thread, the sweep is run by hand right after the send
        client.setPeerIdleClose(300, 60_000);
        assertAnswered(client.exchange(address, Doc.of("ping", 1)));
        SingleMongoConnectDriver driver = client.peerConnections.get(address);
        observed.afterBorrow = d -> sleep(600); // the send takes longer than the idle limit

        assertAnswered(client.exchange(address, Doc.of("ping", 1)));
        client.closeIdlePeerConnections();

        assertSame(driver, client.peerConnections.get(address), "the send just ended, so the driver is not idle");
        assertTrue(driver.isConnected(), "and it stays connected");
    }

    @Test
    void aStoppedClientWorksAgainAfterStart() throws Exception {
        String address = startPeer(60);
        client = new ObservedClient(managerFor(address));
        client.start();
        client.stop();
        client.start();

        assertAnswered(client.exchange(address, Doc.of("ping", 1)));
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aRedialInsideTheDriverDoesNotWidenItsSeedBeyondThePeer() throws Exception {
        int port = freePort();
        String address = "localhost:" + port;
        // a replica-set member: its hello names the other members, which enlarges the seed on every dial
        peer = new PoppyDB(port, "localhost", 100, 60);
        peer.configureReplicaSet("rs0", List.of(address, "localhost:" + freePort(), "localhost:" + freePort()),
                null, true, new ElectionConfig());
        peer.start();
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        client.start();
        SingleMongoConnectDriver driver = client.getOrCreateConnection(address);
        assertNotNull(driver, "precondition: the peer is reachable");
        // the connection dies between the usability check and the send
        observed.afterBorrow = d -> d.getConnection().close();

        assertAnswered(client.exchange(address, Doc.of("ping", 1)));

        assertEquals(List.of(address), List.copyOf(driver.getHostSeed()), "the driver must stay pinned to its peer");
    }

    /** Guard: nothing probes an idle peer socket that the server has closed. */
    @Test
    void anIdleClosedPeerSocketCausesNoConnectionError() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(SingleMongoConnectDriver.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try {
            String address = startPeer(1);
            client = new ElectionNetworkClient(managerFor(address));
            client.start();
            assertNotNull(client.getOrCreateConnection(address), "precondition: the peer is reachable");

            Thread.sleep(2500); // past the peer's 1s idle timeout

            assertEquals(0, new ArrayList<>(appender.list).stream()
                    .filter(e -> e.getLevel() == Level.ERROR && e.getFormattedMessage().contains("Connection error"))
                    .count());
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    void sweepAndStopRacingWithSendersLeaveNoConnectedDriverBehind() throws Exception {
        String address = startPeer(60);
        String alias = "127.0.0.1:" + address.split(":")[1];
        ObservedClient observed = new ObservedClient(managerFor(address));
        client = observed;
        client.setPeerIdleClose(15, 5);
        client.start();

        AtomicInteger answered = new AtomicInteger();
        List<Throwable> fatal = new CopyOnWriteArrayList<>();
        long end = System.currentTimeMillis() + 2000;
        List<Thread> senders = new ArrayList<>();

        for (int i = 0; i < 6; i++) {
            String target = i % 2 == 0 ? address : alias;
            Thread t = new Thread(() -> {
                while (System.currentTimeMillis() < end) {
                    try {
                        if (observed.exchange(target, Doc.of("ping", 1)) != null) {
                            answered.incrementAndGet();
                        }
                        Thread.sleep(ThreadLocalRandom.current().nextInt(30));
                    } catch (Exception networkError) {
                        // handled by the callers in the client: eviction and redial
                    } catch (Throwable e) {
                        fatal.add(e);
                    }
                }
            });
            senders.add(t);
            t.start();
        }

        Thread.sleep(1800);
        client.stop(); // while the senders are still busy
        assertTrue(client.peerConnections.isEmpty(), "stop() must leave the map empty");

        for (Thread t : senders) {
            t.join(30_000);
            assertFalse(t.isAlive(), "a sender hangs");
        }

        assertEquals(List.of(), fatal);
        assertTrue(answered.get() > 0, "precondition: exchanges got through");
        assertTrue(client.peerConnections.isEmpty(), "nothing may be inserted after stop()");
        assertEquals(0, observed.created.stream().filter(SingleMongoConnectDriver::isConnected).count(),
                "orphaned connected drivers, of " + observed.created.size() + " created");
    }
}
