package de.caluga.morphium.driver.wire;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.ReadPreferenceType;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GH #487: a caller was queued for a connection when the heartbeat evicted the primary. It has to
 * get a connection when the SAME node answers again within the grace (single member restart), and
 * must not go to a node nobody has heard from since the eviction.
 */
@Tag("driver")
@Timeout(90)
public class PooledDriverPrimaryReturnsTest {

    private final List<AutoCloseable> closeables = new ArrayList<>();
    private ProbeDriver drv;

    /** Records the borrow attempts of one caller and lets a test act right before its retry. */
    private static final class ProbeDriver extends PooledDriver {
        final AtomicInteger attempts = new AtomicInteger();
        volatile Thread watched;
        volatile Thread intruder;
        volatile RetryHook beforeRetry;

        interface RetryHook {
            void run(String host) throws Exception;
        }

        @Override
        MongoConnection borrowConnection(String host) throws MorphiumDriverException {
            Thread current = Thread.currentThread();

            if (current == intruder) {
                // the intruder only exists for what selectPrimaryConnection does before borrowing
                throw new MorphiumDriverException("intruder does not borrow");
            }

            if (current != watched) {
                return super.borrowConnection(host);
            }

            if (attempts.incrementAndGet() == 2 && beforeRetry != null) {
                try {
                    beforeRetry.run(host);
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }

            return super.borrowConnection(host);
        }

        MongoConnection borrowUnobserved(String host) throws MorphiumDriverException {
            return super.borrowConnection(host);
        }
    }

    /** Just enough of a mongod: answers hello (standalone or one member replica set) and ok. */
    private static final class Backend implements AutoCloseable {
        private final ServerSocket listener;
        private final boolean replicaSet;
        private final List<Socket> open = new CopyOnWriteArrayList<>();
        final AtomicInteger accepted = new AtomicInteger();

        Backend(boolean replicaSet) throws IOException {
            this.replicaSet = replicaSet;
            // loopback only, see PooledDriverDroppedConnectionTest
            listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
            Thread acceptor = new Thread(this::acceptLoop, "primary-returns-backend");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        String address() {
            return "127.0.0.1:" + listener.getLocalPort();
        }

        int openConnections() {
            return open.size();
        }

        private void acceptLoop() {
            while (!listener.isClosed()) {
                try {
                    Socket s = listener.accept();
                    accepted.incrementAndGet();
                    open.add(s);
                    Thread t = new Thread(() -> serve(s), "primary-returns-conn");
                    t.setDaemon(true);
                    t.start();
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void serve(Socket s) {
            try (s) {
                while (true) {
                    WireProtocolMessage req = WireProtocolMessage.parseFromStream(s.getInputStream());

                    if (req == null) {
                        return;
                    }

                    OpMsg msg = (OpMsg) req;
                    Map<String, Object> cmd = msg.getFirstDoc();
                    OpMsg resp = new OpMsg();
                    resp.setMessageId(msg.getMessageId() + 1000);
                    resp.setResponseTo(msg.getMessageId());
                    resp.setFirstDoc(cmd.containsKey("hello") || cmd.containsKey("isMaster")
                            ? hello(address(), replicaSet) : Doc.of("ok", 1.0));
                    s.getOutputStream().write(resp.bytes());
                    s.getOutputStream().flush();
                }
            } catch (Exception ignored) {
            } finally {
                open.remove(s);
            }
        }

        @Override
        public void close() throws IOException {
            listener.close();

            for (Socket s : open) {
                s.close();
            }
        }
    }

    private static Doc hello(String address, boolean replicaSet) {
        Doc hello = Doc.of("ok", 1.0, "isWritablePrimary", true, "helloOk", true, "maxWireVersion", 21,
                "maxBsonObjectSize", 16 * 1024 * 1024, "maxMessageSizeBytes", 48_000_000);
        hello.put("maxWriteBatchSize", 100_000);

        if (replicaSet) {
            hello.put("setName", "rs0");
            hello.put("hosts", List.of(address));
            hello.put("me", address);
            hello.put("primary", address);
        }

        return hello;
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (drv != null) {
            drv.close();
        }

        for (AutoCloseable c : closeables) {
            c.close();
        }
    }

    private Backend backend(boolean replicaSet) throws IOException {
        Backend b = new Backend(replicaSet);
        closeables.add(b);
        return b;
    }

    private void connect(Backend server, int heartbeatMs, int selectionTimeoutMs, int minConnections) throws Exception {
        drv = new ProbeDriver();
        drv.setHostSeed(server.address());
        drv.setMinConnectionsPerHost(minConnections);
        // one connection makes a second caller queue
        drv.setMaxConnectionsPerHost(1);
        drv.setConnectionTimeout(2000);
        drv.setMaxWaitTime(2000);
        drv.setServerSelectionTimeout(selectionTimeoutMs);
        drv.setHeartbeatFrequency(heartbeatMs);
        drv.connect(server.replicaSet ? "rs0" : null);
    }

    private static void await(BooleanSupplier condition, long timeoutMs, String what) throws Exception {
        long until = System.currentTimeMillis() + timeoutMs;

        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > until) {
                throw new AssertionError(what);
            }

            Thread.sleep(10);
        }
    }

    /** A second caller that queues for a connection while the only one is borrowed. */
    private FutureTask<MongoConnection> queuedCaller(String host) throws Exception {
        await(() -> drv.hosts.get(host).getConnectionPool().size() == 1, 10_000, "no pooled connection");
        drv.getPrimaryConnection(null);
        FutureTask<MongoConnection> task = new FutureTask<>(() -> drv.getPrimaryConnection(null));
        Thread t = new Thread(task, "queued-caller");
        t.setDaemon(true);
        drv.watched = t;
        t.start();
        await(() -> drv.hosts.get(host).getWaitCounter() > 0, 10_000, "the caller never queued");
        return task;
    }

    /** What the heartbeat does after MAX_FAILURES failed checks. */
    private void evict(String host) {
        Host old = drv.hosts.get(host);

        while (old != null && drv.hosts.get(host) == old) {
            drv.onConnectionError(host);
        }
    }

    private static Throwable failureOf(FutureTask<MongoConnection> task) throws Exception {
        try {
            task.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        }

        throw new AssertionError("the caller got a connection");
    }

    private static String unusedAddress() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return "127.0.0.1:" + s.getLocalPort();
        }
    }

    @Test
    public void maxOneWithoutMinimumHandsOutTheOneConnection() throws Exception {
        Backend server = backend(true);
        drv = new ProbeDriver();
        drv.setHostSeed(server.address());
        drv.setMinConnectionsPerHost(0);
        drv.setMaxConnectionsPerHost(1);
        drv.setConnectionTimeout(2000);
        drv.setMaxWaitTime(2000);
        // short, so that a failure does not churn through the local ports for long
        drv.setServerSelectionTimeout(1000);
        drv.setHeartbeatFrequency(200);
        drv.connect("rs0");

        for (int i = 0; i < 3; i++) {
            MongoConnection con = drv.getPrimaryConnection(null);
            assertThat(con.isConnected()).isTrue();
            drv.releaseConnection(con);
        }

        // no connection storm: connections are not opened and thrown away again and again
        assertThat(server.accepted.get()).isLessThanOrEqualTo(10);
    }

    @Test
    public void concurrentCallersWithoutMinimumNeverExceedTheMaximum() throws Exception {
        Backend server = backend(true);
        connect(server, 200, 20_000, 0);
        drv.setMaxConnectionsPerHost(3);
        AtomicInteger inUse = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        List<FutureTask<Void>> callers = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            FutureTask<Void> task = new FutureTask<>(() -> {
                for (int n = 0; n < 5; n++) {
                    MongoConnection con = drv.getPrimaryConnection(null);
                    int used = inUse.incrementAndGet();
                    Host host = drv.hosts.get(server.address());
                    most.accumulateAndGet(Math.max(used, host.getBorrowedConnections() + host.getConnectionPool().size()), Math::max);
                    Thread.sleep(20);
                    inUse.decrementAndGet();
                    drv.releaseConnection(con);
                }

                return null;
            });
            callers.add(task);
            Thread t = new Thread(task, "caller-" + i);
            t.setDaemon(true);
            t.start();
        }

        for (FutureTask<Void> task : callers) {
            task.get(60, TimeUnit.SECONDS);
        }

        assertThat(most.get()).isBetween(1, 3);
    }

    /** As {@link #queuedCaller}, but the queued one reads with read preference primary. */
    private FutureTask<MongoConnection> queuedReader(String host) throws Exception {
        await(() -> drv.hosts.get(host).getConnectionPool().size() == 1, 10_000, "no pooled connection");
        drv.getPrimaryConnection(null);
        FutureTask<MongoConnection> task = new FutureTask<>(() -> drv.getReadConnection(ReadPreference.primary()));
        Thread t = new Thread(task, "queued-reader");
        t.setDaemon(true);
        drv.watched = t;
        t.start();
        await(() -> drv.hosts.get(host).getWaitCounter() > 0, 10_000, "the reader never queued");
        return task;
    }

    @Test
    public void primaryReadGetsTheSameHostThatAnswersAgain() throws Exception {
        Backend server = backend(true);
        connect(server, 2000, 30_000, 1);
        var reader = queuedReader(server.address());

        evict(server.address());

        MongoConnection con = reader.get(30, TimeUnit.SECONDS);
        assertThat(con.getConnectedTo()).isEqualTo(server.address());
        assertThat(con.getEffectiveReadPreference().getType()).isEqualTo(ReadPreferenceType.PRIMARY);
        assertThat(drv.attempts.get()).isEqualTo(2);
    }

    @Test
    public void primaryReadGetsTheSuccessor() throws Exception {
        Backend server = backend(true);
        Backend successor = backend(true);
        connect(server, 2000, 30_000, 1);
        var reader = queuedReader(server.address());

        server.close();
        evict(server.address());
        drv.handleHelloResult(HelloResult.fromMsg(hello(successor.address(), true)), successor.address());

        assertThat(reader.get(30, TimeUnit.SECONDS).getConnectedTo()).isEqualTo(successor.address());
    }

    @Test
    public void standaloneReadGetsTheSameHostThatAnswersAgain() throws Exception {
        Backend server = backend(false);
        connect(server, 2000, 30_000, 1);
        var reader = queuedReader(server.address());

        evict(server.address());

        assertThat(reader.get(30, TimeUnit.SECONDS).getConnectedTo()).isEqualTo(server.address());
    }

    @Test
    public void primaryReadGivesUpAfterTheGrace() throws Exception {
        Backend server = backend(true);
        connect(server, 500, 60_000, 1); // grace 1500ms, far below the selection timeout
        var reader = queuedReader(server.address());

        server.close();
        long start = System.currentTimeMillis();
        evict(server.address());

        assertThat(failureOf(reader)).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(System.currentTimeMillis() - start).isBetween(1400L, 20_000L);
    }

    @Test
    public void sameHostThatAnswersAgainIsAccepted() throws Exception {
        Backend server = backend(true);
        connect(server, 2000, 30_000, 1);
        var caller = queuedCaller(server.address());

        evict(server.address());

        MongoConnection con = caller.get(30, TimeUnit.SECONDS);
        assertThat(con.isConnected()).isTrue();
        assertThat(con.getConnectedTo()).isEqualTo(server.address());
        assertThat(drv.attempts.get()).isEqualTo(2);
    }

    /**
     * The queued caller looks at the hosts map only every 100ms. If the host is evicted and added
     * again in between, the caller still holds the pool of the removed Host, which nobody fills.
     */
    @Test
    public void hostReplacedBetweenTwoLooksEndsTheWaitOnTheOldPool() throws Exception {
        Backend server = backend(true);
        connect(server, 2000, 60_000, 1);
        var caller = queuedCaller(server.address());

        evict(server.address());
        drv.reseedIfAllHostsEvicted();

        MongoConnection con = caller.get(30, TimeUnit.SECONDS);
        assertThat(con.isConnected()).isTrue();
        assertThat(drv.attempts.get()).isEqualTo(2);
    }

    @Test
    public void otherHostThatBecomesPrimaryIsAccepted() throws Exception {
        Backend server = backend(true);
        Backend successor = backend(true);
        connect(server, 2000, 30_000, 1);
        var caller = queuedCaller(server.address());

        server.close();
        evict(server.address());
        drv.handleHelloResult(HelloResult.fromMsg(hello(successor.address(), true)), successor.address());

        MongoConnection con = caller.get(30, TimeUnit.SECONDS);
        assertThat(con.getConnectedTo()).isEqualTo(successor.address());
        assertThat(drv.attempts.get()).isEqualTo(2);
    }

    @Test
    public void otherHostEvictedBeforeTheRetryBorrowsIsStillANetworkError() throws Exception {
        Backend server = backend(true);
        Backend successor = backend(true);
        connect(server, 2000, 30_000, 1);
        var caller = queuedCaller(server.address());
        drv.beforeRetry = host -> drv.hosts.remove(host);

        server.close();
        evict(server.address());
        drv.handleHelloResult(HelloResult.fromMsg(hello(successor.address(), true)), successor.address());

        Throwable t = failureOf(caller);
        assertThat(t).isInstanceOf(PooledDriver.HostRemovedException.class).hasMessageContaining(server.address());
        assertThat(t.getSuppressed()).hasSize(1);
        assertThat(t.getSuppressed()[0]).hasMessageContaining("No such host");
    }

    @Test
    public void nobodyComesBackGivesUpAfterTheGrace() throws Exception {
        Backend server = backend(true);
        connect(server, 500, 60_000, 1); // grace 1500ms, far below the selection timeout
        var caller = queuedCaller(server.address());

        server.close();
        long start = System.currentTimeMillis();
        evict(server.address());

        assertThat(failureOf(caller)).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(System.currentTimeMillis() - start).isBetween(1400L, 20_000L);
        assertThat(drv.attempts.get()).isEqualTo(1);
    }

    @Test
    public void primaryWithoutHostEntryIsNotBorrowedFrom() throws Exception {
        Backend server = backend(true);
        connect(server, 500, 60_000, 1);
        var caller = queuedCaller(server.address());
        String unknown = unusedAddress();
        // a hello without a host list names a primary that never gets a hosts entry
        Doc late = hello(unknown, true);
        late.remove("hosts");

        server.close();
        long start = System.currentTimeMillis();
        evict(server.address());

        while (!caller.isDone()) {
            drv.handleHelloResult(HelloResult.fromMsg(late), unknown);
            Thread.sleep(20);
        }

        assertThat(failureOf(caller)).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(System.currentTimeMillis() - start).isGreaterThanOrEqualTo(1400L);
        assertThat(drv.attempts.get()).isEqualTo(1);
    }

    @Test
    public void secondEvictionDuringTheRetryIsNotRetriedAgain() throws Exception {
        Backend server = backend(true);
        connect(server, 2000, 30_000, 1);
        var caller = queuedCaller(server.address());
        drv.beforeRetry = host -> {
            drv.borrowUnobserved(host); // take the only connection so that the retry has to queue
            Thread evictor = new Thread(() -> {
                try {
                    await(() -> drv.hosts.get(host).getWaitCounter() > 0, 10_000, "the retry never queued");
                } catch (Exception e) {
                    throw new AssertionError(e);
                }

                evict(host);
            }, "second-eviction");
            evictor.setDaemon(true);
            evictor.start();
        };

        evict(server.address());

        Throwable t = failureOf(caller);
        assertThat(t).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(t.getSuppressed()).hasSize(1);
        assertThat(drv.attempts.get()).isEqualTo(2);
    }

    @Test
    public void standaloneSeedSetAsPrimaryByAnotherCallerIsNotBorrowedFrom() throws Exception {
        Backend server = backend(false);
        connect(server, 500, 60_000, 1);
        var caller = queuedCaller(server.address());

        server.close();
        long start = System.currentTimeMillis();
        evict(server.address());

        AtomicInteger seedSeen = new AtomicInteger();
        Thread intruder = new Thread(() -> {
            while (!caller.isDone()) {
                try {
                    drv.getPrimaryConnection(null);
                } catch (Exception expected) {
                    // does not borrow, only sets primaryNode from the seed
                }

                if (server.address().equals(drv.getPrimaryNode())) {
                    seedSeen.incrementAndGet();
                }

                try {
                    Thread.sleep(20);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "intruder");
        intruder.setDaemon(true);
        drv.intruder = intruder;
        intruder.start();

        assertThat(failureOf(caller)).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(System.currentTimeMillis() - start).isBetween(1400L, 20_000L);
        assertThat(seedSeen.get()).as("the other caller did set the primary").isPositive();
        assertThat(drv.attempts.get()).isEqualTo(1);
    }

    @Test
    public void lateHelloOfTheEvictedHostIsNotTrusted() throws Exception {
        Backend server = backend(true);
        connect(server, 500, 60_000, 1);
        var caller = queuedCaller(server.address());

        server.close();
        long start = System.currentTimeMillis();
        evict(server.address());

        while (!caller.isDone()) {
            drv.handleHelloResult(HelloResult.fromMsg(hello(server.address(), true)), server.address());
            Thread.sleep(20);
        }

        assertThat(failureOf(caller)).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(System.currentTimeMillis() - start).isBetween(1400L, 20_000L);
        assertThat(drv.attempts.get()).isEqualTo(1);
    }

    @Test
    public void timeoutOfTheRetryOnTheSameHostStaysANetworkError() throws Exception {
        Backend server = backend(true);
        connect(server, 2000, 5000, 1);
        var caller = queuedCaller(server.address());
        drv.beforeRetry = host -> drv.borrowUnobserved(host); // the retry cannot get the only connection

        evict(server.address());

        Throwable t = failureOf(caller);
        assertThat(t).isInstanceOf(PooledDriver.HostRemovedException.class);
        assertThat(t.getSuppressed()).hasSize(1);
        assertThat(t.getSuppressed()[0]).hasMessageContaining("Could not get connection");
    }

    @Test
    public void closeDuringTheGraceEndsTheWaitAtOnce() throws Exception {
        Backend server = backend(true);
        connect(server, 2250, 60_000, 1); // grace 5000ms
        var caller = queuedCaller(server.address());

        server.close();
        evict(server.address());
        Thread.sleep(500);
        assertThat(caller.isDone()).isFalse();
        drv.close();
        long closed = System.currentTimeMillis();

        assertThat(failureOf(caller)).isInstanceOf(MorphiumDriverException.class)
                .hasMessageContaining("shutting down");
        assertThat(System.currentTimeMillis() - closed).isLessThan(2500L);
    }

    @Test
    public void primaryIsFoundAgainWithoutMinimumConnections() throws Exception {
        Backend server = backend(true);
        connect(server, 500, 10_000, 0);
        assertThat(drv.getPrimaryNode()).isEqualTo(server.address());
        int acceptedBefore = server.accepted.get();

        evict(server.address());

        try {
            await(() -> drv.getPrimaryNode() != null, 10_000, "primary not found again");
        } catch (AssertionError e) {
            throw new AssertionError(e.getMessage() + ", connections opened since the eviction: "
                    + (server.accepted.get() - acceptedBefore), e);
        }

        MongoConnection con = drv.getPrimaryConnection(null);
        assertThat(con.isConnected()).isTrue();
        drv.releaseConnection(con);
    }

    @Test
    public void noMinimumConnectionsStillKeepsOneForTheHeartbeat() throws Exception {
        Backend server = backend(true);
        connect(server, 200, 10_000, 0);
        Thread.sleep(1000);
        int acceptedBefore = server.accepted.get();

        Thread.sleep(3000); // about 15 heartbeats

        // #679: one pooled connection carries the hellos, it is not closed and opened again
        assertThat(server.accepted.get()).isEqualTo(acceptedBefore);
        assertThat(server.openConnections()).isEqualTo(1);
    }
}
