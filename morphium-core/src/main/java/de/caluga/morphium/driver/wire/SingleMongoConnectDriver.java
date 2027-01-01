package de.caluga.morphium.driver.wire;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.AggregatorImpl;
import de.caluga.morphium.annotations.Driver;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.retry.OpKind;
import de.caluga.morphium.driver.retry.RetryExecutor;
import de.caluga.morphium.driver.retry.RetryPolicy;
import de.caluga.morphium.driver.MorphiumCursor;
import de.caluga.morphium.driver.MorphiumDriver;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import de.caluga.morphium.driver.MorphiumDriverNoReplyException;
import de.caluga.morphium.driver.MorphiumTransactionContext;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.ReadPreferenceType;
import de.caluga.morphium.driver.WriteConcern;
import de.caluga.morphium.driver.bulk.BulkRequest;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.bulk.DeleteBulkRequest;
import de.caluga.morphium.driver.bulk.InsertBulkRequest;
import de.caluga.morphium.driver.bulk.UpdateBulkRequest;
import de.caluga.morphium.driver.commands.AbortTransactionCommand;
import de.caluga.morphium.driver.commands.CollStatsCommand;
import de.caluga.morphium.driver.commands.CommitTransactionCommand;
import de.caluga.morphium.driver.commands.CurrentOpCommand;
import de.caluga.morphium.driver.commands.DbStatsCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.HelloCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.commands.ReplicastStatusCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.WriteReplyErrors;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.wireprotocol.OpMsg;

/**
 * User: Stephan Bösebeck
 * Date: 02.12.15
 * Time: 23:47
 * <p>
 * connects to one node only!
 */
@Driver(name = "SingleMongoConnectDriver", description = "simple driver only handling one connection")
public class SingleMongoConnectDriver extends DriverBase {

    @Override
    public int getServerSelectionTimeout() {
        // TODO Auto-generated method stub
        return 0;
    }

    @Override
    public void setServerSelectionTimeout(int timeoutInMS) {
        // TODO Auto-generated method stub
    }

    private volatile ScheduledFuture<?> heartbeat;
    private volatile boolean heartbeatEnabled = true;
    /**
     * Number of close() calls, so that whatever they overlap - a connect(), a waiting getConnection(), a heartbeat tick -
     * can tell and does not revive the driver. Changed while holding this.
     */
    private volatile int closeCount = 0;
    public static final String driverName = "SingleMongoConnectDriver";

    private final Logger log = LoggerFactory.getLogger(SingleMongoConnectDriver.class);
    private volatile SingleMongoConnection connection;
    /** Last time the connection was handed to a caller - the anchor of the idle probe. */
    private volatile long lastUsed = 0;
    private volatile long idleProbeAfterMs = SingleMongoConnection.DEFAULT_IDLE_PROBE_AFTER_MS;
    private ConnectionType connectionType = ConnectionType.PRIMARY;
    private int idleSleepTime = 20;
    // guards the single connection: claimed by callers AND by the heartbeat, null when free.
    // Must be atomic - plain-boolean check-then-set raced with the heartbeat and
    // a non-volatile read let getConnection() spin on a stale 'true' forever (#215)
    private final AtomicReference<Claim> claim = new AtomicReference<>();
    private AtomicInteger waitingForHeartbeatCounter = new AtomicInteger(0);

    private volatile boolean inMemoryBackend = false;
    private volatile boolean poppyDB = false;
    private volatile boolean cosmosDB = false;

    private Map<DriverStatsKey, AtomicDecimal> stats = new HashMap<>();
    private volatile ScheduledThreadPoolExecutor executor = createExecutor();

    private ScheduledThreadPoolExecutor createExecutor() {
        return new ScheduledThreadPoolExecutor(5, r -> {
            Thread ret = new Thread(r);
            ret.setName("SCCon_" + (stats.get(DriverStatsKey.THREADS_CREATED).incrementAndGet()));
            ret.setDaemon(true);
            return ret;
        });
    }

    public SingleMongoConnectDriver() {
        for (var e : DriverStatsKey.values()) {
            stats.put(e, new AtomicDecimal(0));
        }
    }

    @Override
    public <T, R> Aggregator<T, R> createAggregator(Morphium morphium, Class<? extends T > type, Class <? extends R > resultType) {
        return new AggregatorImpl<>(morphium, type, resultType);
    }

    @Override
    public Map<DriverStatsKey, Double> getDriverStats() {
        Map<DriverStatsKey, Double> ret = new HashMap<>();
        //copy to avoid concurrent modification
        Map<DriverStatsKey, AtomicDecimal> hashMap = new HashMap<>(stats);

        for (var e : hashMap.entrySet()) {
            ret.put(e.getKey(), e.getValue().get());
        }

        if (connection != null) {
            for (var e : connection.getStats().entrySet()) {
                ret.putIfAbsent(e.getKey(), 0.0);
                ret.put(e.getKey(), ret.get(e.getKey()) + e.getValue());
            }
        }

        return ret;
    }

    /**
     * One claim on the single connection; its identity says who holds it, so that only the holder can
     * give it back (#623). It is unbound while getConnection() or the heartbeat work on the connection
     * and bound to the raw connection right before that one is handed out.
     */
    private static final class Claim {
        private volatile SingleMongoConnection connection;
    }

    public MongoConnection getConnection() throws MorphiumDriverException {
        long waitUntil = System.currentTimeMillis() + getMaxWaitTime() * 5; //just to be sure - single connection!
        // a close() from here on ends this call, it must not revive the driver (MOR-216)
        int closesAtStart = closeCount;

        while (true) {
            // atomically claim the single connection - a plain check-then-set here
            // raced with the heartbeat (both claiming at once) and a non-volatile
            // read could spin on a stale 'true' forever (#215)
            Claim own = new Claim();

            while (!claim.compareAndSet(null, own)) {
                pause(100);

                if (System.currentTimeMillis() > waitUntil) {
                    throw new MorphiumDriverException("could not get connection - still in use after " + getMaxWaitTime());
                }
            }

            boolean handedOut = false;

            try {
                if (closeCount != closesAtStart) {
                    throw closedWhileWaiting();
                }

                SingleMongoConnection con = connection;

                if (con != null && con.isConnected()) {
                    if (System.currentTimeMillis() - lastUsed >= idleProbeAfterMs && con.looksClosed()) {
                        log.info("Idle connection to {} was closed by the peer - reconnecting", con.getConnectedTo());
                        closeCurrentConnection();
                        continue;
                    }

                    MongoConnection ret = handOut(con, own);
                    handedOut = true;
                    return ret;
                }

                if (con != null && !heartbeatEnabled) {
                    // Dead connection and nothing that would repair it in the background (#502):
                    // discard it and dial in the next round.
                    closeCurrentConnection();
                    continue;
                }

                if (con == null) {
                    // No connection at all - never connected, closed, or a failed heartbeat
                    // reconnect left the driver dead (#310). Never hand out a wrapper around
                    // null: that is a non-null object whose every use throws. Try to
                    // (re)connect while we hold the claim - the heartbeat cannot help here,
                    // it may have been cancelled in exactly this state.
                    try {
                        connect(null, closesAtStart);
                    } catch (MorphiumDriverException e) {
                        throw new MorphiumDriverException("could not get connection - no connection and reconnect failed", e);
                    }

                    con = connection;

                    if (con != null && con.isConnected()) {
                        MongoConnection ret = handOut(con, own);
                        handedOut = true;
                        return ret;
                    }
                    // connect() returned but the connection is still not usable -
                    // fall through to the heartbeat wait below
                }
            } finally {
                // every way out that did not hand the connection out gives the claim back
                if (!handedOut) {
                    claim.compareAndSet(own, null);
                }
            }

            // not connected: the claim is free so the heartbeat can repair it, now wait
            if (!heartbeatEnabled) {
                throw new MorphiumDriverNetworkException("could not get connection - not connected and the heartbeat is off");
            }

            log.info("Waiting for heartbeat to fix connection...");
            int waitingCount = waitingForHeartbeatCounter.incrementAndGet();

            // heartbeat == null means nobody is repairing anything - restart it right away
            // instead of handing out failures for 20 more waits (#310)
            if (waitingCount > 20 || heartbeat == null) {
                synchronized (this) {
                    if (closeCount != closesAtStart) {
                        throw closedWhileWaiting();
                    }

                    if (heartbeat != null) {
                        heartbeat.cancel(true);
                    }

                    heartbeat = null;
                    waitingForHeartbeatCounter.set(0);
                    startHeartbeat();
                }
            }

            pause(1000); //waiting for heartbeat

            if (System.currentTimeMillis() > waitUntil) {
                throw new MorphiumDriverException("could not get connection - not connected after " + getMaxWaitTime());
            }
        }
    }

    private MorphiumDriverException closedWhileWaiting() {
        return new MorphiumDriverException("could not get connection - the driver was closed meanwhile");
    }

    /** Sleeps while getConnection() waits; an interrupt ends the wait and keeps the interrupt flag. */
    private void pause(long ms) throws MorphiumDriverException {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MorphiumDriverException("Waiting for connection was aborted", e);
        }
    }

    private MongoConnection handOut(SingleMongoConnection con, Claim own) {
        lastUsed = System.currentTimeMillis();
        own.connection = con;
        incStat(DriverStatsKey.CONNECTIONS_BORROWED);
        return new ConnectionWrapper(con, own);
    }

    /** Gives back exactly this claim; does nothing when it was given back already. */
    private void releaseClaim(Claim held) {
        if (claim.compareAndSet(held, null)) {
            incStat(DriverStatsKey.CONNECTIONS_RELEASED);
        }
    }

    /** Test hook: idle time after which getConnection probes the single connection (no public setting). */
    void setIdleProbeAfterMs(long ms) {
        this.idleProbeAfterMs = ms;
    }

    public ConnectionType getConnectionType() {
        return connectionType;
    }

    public SingleMongoConnectDriver setConnectionType(ConnectionType connectionType) {
        this.connectionType = connectionType;
        return this;
    }

    private String getHost(int hostSeedIndex) {
        return getHost(getHostSeed().get(hostSeedIndex));
    }

    private String getHost(String hostPort) {
        String[] h = hostPort.split(":");
        return h[0];
    }

    private int getPortFromHost(int hostSeedIdx) {
        return getPortFromHost(getHostSeed().get(hostSeedIdx));
    }

    private int getPortFromHost(String host) {
        String[] h = host.split(":");

        if (h.length == 1) {
            return 27017;
        }

        return Integer.parseInt(h[1]);
    }

    @Override
    public void connect() throws MorphiumDriverException {
        connect(null);
    }

    private double decStat(DriverStatsKey k) {
        return stats.get(k).decrementAndGet();
    }

    private double incStat(DriverStatsKey k) {
        return stats.get(k).incrementAndGet();
    }

    @Override
    public void incrementDriverStat(DriverStatsKey key) {
        if (stats.containsKey(key)) {
            stats.get(key).incrementAndGet();
        }
    }

    @Override
    public void connect(String replSet) throws MorphiumDriverException {
        connect(replSet, closeCount);
    }

    /**
     * @param closesAtStart the number of close() calls when the reason for this connect arose; if close() was called since
     *                      then, nothing is connected and this fails
     */
    private void connect(String replSet, int closesAtStart) throws MorphiumDriverException {
        checkAuthSettings();
        //log.info("Connecting");
        int connectToIdx = 0;
        int retries = 0;
        // this attempt's connection - the field may be emptied by close() at any time
        SingleMongoConnection con = null;

        while (true) {
            try {
                incStat(DriverStatsKey.CONNECTIONS_OPENED);

                if (connectToIdx >= getHostSeed().size()) {
                    connectToIdx = 0;
                }

                if (getHostSeed().isEmpty()) {
                    log.error("All hosts unavailable...");
                    throw new MorphiumDriverException("Could not connect!");
                }

                String host = getHostSeed().get(connectToIdx);
                String[] h = host.split(":");
                int port = 27017;

                if (h.length > 1) {
                    port = Integer.parseInt(h[1]);
                }

                log.debug("Connecting to {}:{}", h[0], port);
                con = null;

                synchronized (this) {
                    abortIfClosedSince(closesAtStart, null);
                    con = new SingleMongoConnection();
                    connection = con;
                }

                if (getAuthDb() != null) {
                    con.setCredentials(getAuthDb(), getUser(), getPassword());
                }

                var hello = con.connect(this, h[0], port);
                abortIfClosedSince(closesAtStart, con);

                if (hello == null) {
                    log.error("did not get hello back...");
                    retries++;

                    if (retries > getRetriesOnNetworkError()) {
                        log.error("Max retries reached - aborting");
                        throw new MorphiumDriverNetworkException("Could not connect to " + h[0] + ":" + port);
                    }

                    Thread.sleep(getSleepBetweenErrorRetries());
                    continue;
                }

                //checking hosts
                List<String> members = hello.dataBearingMembers();

                for (String s : members) {
                    if (!getHostSeed().contains(s)) {
                        addToHostSeed(s);
                        log.info("Adding {}", s);
                    }
                }

                // a standalone server answers hello without a list of hosts: there is no replica set to compare the host seed with (MOR-068)
                if (!members.isEmpty()) {
                    for (String hst : new ArrayList<String>(getHostSeed())) {
                        if (!hst.equals(hello.getPrimary()) && !members.contains(hst)) {
                            log.debug("Host {} from hostseed is not part of replicaset anymore", hst);
                            removeFromHostSeed(hst);
                        }
                    }
                }

                if (hello.getPrimary() != null && !getHostSeed().contains(hello.getPrimary())) {
                    addToHostSeed(hello.getPrimary());
                }

                if (!getHostSeed().contains(con.getConnectedTo())) {
                    log.debug("Hostname changed?!?!?");
                    // Only the connection, never close() (#310): connect() runs both from the
                    // heartbeat thread - where close() would cancel the heartbeat and interrupt
                    // the very thread doing the repair, leaving the driver dead again - and from
                    // getConnection(), which holds the claim that close() would
                    // silently release out from under it.
                    closeCurrentConnection();
                    continue;
                }

                if (connectionType.equals(ConnectionType.PRIMARY) && !Boolean.TRUE.equals(hello.getWritablePrimary())) {
                    log.debug("connecting-> want primary connection, got secondary, retrying");
                    con.close();
                    incStat(DriverStatsKey.CONNECTIONS_CLOSED);
                    connection = null;
                    Thread.sleep(1000);//slowing down

                    if (hello.getPrimary() != null) {
                        //checking for primary
                        connectToIdx = getHostSeed().indexOf(hello.getPrimary());
                    } else {
                        connectToIdx++;

                        if (connectToIdx >= getHostSeed().size()) {
                            log.debug("End of hostseed, starting over");
                            connectToIdx = 0;
                        }
                    }

                    continue;
                } else if (connectionType.equals(ConnectionType.SECONDARY) && !Boolean.TRUE.equals(hello.getSecondary())) {
                    log.debug("want secondary connection, got other - retrying");
                    con.close();
                    incStat(DriverStatsKey.CONNECTIONS_CLOSED);
                    connection = null;
                    Thread.sleep(1000);//Slowing down
                    connectToIdx++;

                    if (connectToIdx >= getHostSeed().size()) {
                        log.debug("End of hostseed, starting over");
                        connectToIdx = 0;
                    }

                    continue;
                }

                setMaxBsonObjectSize(hello.getMaxBsonObjectSize());
                setMaxMessageSize(hello.getMaxMessageSizeBytes());
                setMaxWriteBatchSize(hello.getMaxWriteBatchSize());

                // Detect backend type from hello handshake
                if (Boolean.TRUE.equals(hello.getPoppyDB())) {
                    poppyDB = true;
                    log.info("Detected PoppyDB backend (host: {})", host);
                }
                if (Boolean.TRUE.equals(hello.getInMemoryBackend())) {
                    inMemoryBackend = true;
                    log.info("Detected InMemory backend (host: {})", host);
                }

                // CosmosDB detection via hostname (all sovereign clouds)
                String connectedHost = host.split(":")[0].toLowerCase();
                if (isCosmosDBHost(connectedHost)) {
                    cosmosDB = true;
                }
                // Fallback: check seed hosts
                if (!cosmosDB) {
                    for (String seed : getHostSeed()) {
                        String sh = seed.split(":")[0].toLowerCase();
                        if (isCosmosDBHost(sh)) {
                            cosmosDB = true;
                            break;
                        }
                    }
                }
                // Fallback: setName == "globaldb" + SSL
                if (!cosmosDB && "globaldb".equals(hello.getSetName()) && isUseSSL()) {
                    cosmosDB = true;
                }
                if (cosmosDB) {
                    log.info("Detected Azure CosmosDB backend (host: {})", host);
                }

                break;
            } catch (Exception e) {
                // close() pulls the connection out from under a handshake - no retry then
                abortIfClosedSince(closesAtStart, con);
                incStat(DriverStatsKey.ERRORS);
                connectToIdx++;

                if (connectToIdx > getHostSeed().size()) {
                    connectToIdx = 0;
                }

                retries++;

                if (retries > getRetriesOnNetworkError()) {
                    // One summary WARN with the real cause once we actually give up - not one
                    // ERROR-with-stack-trace per attempt. A single unreachable replica-set member
                    // is an expected, retryable condition to most callers (e.g. PoppyDB's
                    // ElectionNetworkClient calls connect() repeatedly - once per vote
                    // request/heartbeat - for as long as a peer stays down; at ERROR-per-attempt
                    // this floods the log with thousands of identical stack traces).
                    log.warn("Could not connect after {} retries", retries, e);
                    throw (new MorphiumDriverException("max retries exceeded", e));
                }

                log.debug("connection attempt {}/{} failed, retrying: {}", retries, getRetriesOnNetworkError(), e.getMessage());

                try {
                    Thread.sleep(getSleepBetweenErrorRetries());
                } catch (InterruptedException e1) {
                    //swallow
                }
            }
        }

        synchronized (this) {
            // one step with respect to close(): no heartbeat may be scheduled after it
            abortIfClosedSince(closesAtStart, con);
            lastUsed = System.currentTimeMillis();
            incStat(DriverStatsKey.CONNECTIONS_IN_POOL);

            try {
                startHeartbeat();
            } catch (IllegalArgumentException e) {
                // a heartbeat frequency <= 0 is rejected by the executor - do not leave the socket open
                closeCurrentConnection();
                throw e;
            }
        }

        // log.info("Connected! "+connection.getConnectedTo()+" / "+getHostSeed().get(connectToIdx));
    }

    /**
     * Switches the driver's own heartbeat on (the default) or off. Meant to be called before
     * {@link #connect()}; on a connected driver "off" cancels the scheduled heartbeat and "on"
     * starts one.
     *
     * <p>Without the heartbeat there is no background reconnect and no primary/secondary
     * re-selection, so the owner of the driver is responsible for liveness. A connection known to
     * be dead is redialed by the next {@link #getConnection()} itself, which throws if that fails.
     *
     * <p>This is separate from {@link #setHeartbeatFrequency(int)}: the frequency is also used as
     * a retry pause and must stay positive.
     */
    public synchronized void setHeartbeatEnabled(boolean enabled) {
        heartbeatEnabled = enabled;

        if (!enabled) {
            if (heartbeat != null) {
                heartbeat.cancel(true);
                heartbeat = null;
            }
        } else if (isConnected()) {
            startHeartbeat();
        }
    }

    public boolean isHeartbeatEnabled() {
        return heartbeatEnabled;
    }

    /** Test hook: runs between the heartbeat's check that it was not cancelled and its reconnect. */
    void beforeHeartbeatReconnect() {
    }

    /**
     * A close() that arrived while connect() was running wins: discard the connect's socket and
     * fail. A connect() or getConnection() started after the close() is not affected.
     */
    private void abortIfClosedSince(int closesAtStart, SingleMongoConnection attempt) throws MorphiumDriverException {
        synchronized (this) {
            if (closeCount == closesAtStart) {
                return;
            }

            if (connection == attempt) {
                connection = null;
            }
        }

        if (attempt != null) {
            try {
                attempt.close();
            } catch (Exception e) {
                // a connection that never got as far as connect() cannot close itself
                log.debug("Could not close the aborted connection", e);
            }
        }

        throw new MorphiumDriverException("connect aborted - the driver was closed meanwhile");
    }

    protected synchronized void startHeartbeat() {
        if (!heartbeatEnabled) {
            return;
        }

        if (heartbeat == null) {
            // close() shuts the executor down (#311) - a driver revived through getConnection()
            // needs a live one again
            if (executor.isShutdown()) {
                executor = createExecutor();
            }

            // log.debug("Starting heartbeat ");
            heartbeat = executor.scheduleWithFixedDelay(()-> {
                // first of all: a close() from here on ends this tick without a reconnect (MOR-216)
                int closesAtStart = closeCount;

                try {
                    // atomically claim the connection - skip this heartbeat if a caller has it
                    Claim own = new Claim();

                    if (!claim.compareAndSet(null, own)) {
                        return;
                    }

                    try {
                        if (connection == null || !connection.isConnected()) {
                            // no (working) connection - e.g. a previous reconnect attempt failed.
                            // Retry on every tick so the driver keeps healing itself (#310) -
                            // but never resurrect a driver that was deliberately closed
                            ScheduledFuture<?> hb = heartbeat;

                            if (hb == null || hb.isCancelled()) {
                                return;
                            }

                            log.info("Heartbeat: no working connection - trying to (re)connect");
                            beforeHeartbeatReconnect();
                            closeCurrentConnection();

                            try {
                                connect(getReplicaSetName(), closesAtStart);
                            } catch (MorphiumDriverException e) {
                                incStat(DriverStatsKey.ERRORS);
                                log.warn("Reconnect failed - will retry on next heartbeat: {}", e.getMessage());
                            }

                            return;
                        }

                        // close() empties the field at any time
                        SingleMongoConnection con = connection;

                        if (con == null) {
                            return;
                        }

                        HelloCommand cmd = new HelloCommand(con).setHelloOk(true).setIncludeClient(false);
                        var hello = cmd.execute();

                        if (hello == null) {
                            log.warn("Could not run heartbeat!");
                            return;
                        }

                        if (connectionType.equals(ConnectionType.PRIMARY) && !Boolean.TRUE.equals(hello.getWritablePrimary())
                                || (connectionType.equals(ConnectionType.SECONDARY) && !Boolean.TRUE.equals(hello.getSecondary()))) {
                            log.warn("state change -> wanted {}, but changed, retrying", connectionType.name());
                            con.close();

                            synchronized (this) {
                                if (connection == con) {
                                    connection = null;
                                }
                            }

                            incStat(DriverStatsKey.FAILOVERS);
                            decStat(DriverStatsKey.CONNECTIONS_IN_POOL);
                            incStat(DriverStatsKey.CONNECTIONS_CLOSED);
                            Thread.sleep(200); // fast reconnect on failover
                            connect(getReplicaSetName(), closesAtStart);
                        }
                    } catch (MorphiumDriverException e) {
                        incStat(DriverStatsKey.ERRORS);
                        log.error("Connection error", e);
                        log.warn("Trying reconnect");
                        // close only the connection - NOT close(): close() cancels the heartbeat
                        // (interrupting our own thread!), and when the connect() below failed,
                        // the driver was left permanently dead: no connection, no scheduled
                        // heartbeat, no way back (#310)
                        closeCurrentConnection();

                        try {
                            Thread.sleep(1000);
                        } catch (InterruptedException ex) {
                            //really?
                        }

                        try {
                            ScheduledFuture<?> hb = heartbeat;

                            if (hb != null && !hb.isCancelled()) {
                                connect(null, closesAtStart);
                            }
                        } catch (MorphiumDriverException ex) {
                            // heartbeat is still scheduled - it retries on the next tick (#310)
                            log.error("Could not reconnect - will retry on next heartbeat", ex);
                        }
                    } catch (InterruptedException e) {
                    } catch (Exception e) {
                        incStat(DriverStatsKey.ERRORS);
                        log.error("Error during heartbeat", e);
                    } finally {
                        claim.compareAndSet(own, null);
                    }
                } catch (Throwable e) {
                    log.error("Heartbeat caught error", e);
                }
            }, 10, getHeartbeatFrequency(), TimeUnit.MILLISECONDS);
        } else {
            log.debug("Heartbeat already scheduled...");
        }
    }

    @Override
    public void watch(WatchCommand settings) throws MorphiumDriverException {
        connection.watch(settings);
    }

    /**
     * A wrapper gives back its own claim and is unusable afterwards; every later release of it does
     * nothing. A raw connection (released by its cursor, or closed) gives back the current claim only
     * if that claim was handed out for this very connection.
     *
     * <p>Remaining gap: a second raw release of the same live connection gives back the claim of
     * whoever got that connection in between - a raw connection does not say who releases it.
     */
    @Override
    public void releaseConnection(MongoConnection con) {
        if (con instanceof ConnectionWrapper) {
            ConnectionWrapper wrapper = (ConnectionWrapper) con;
            releaseClaim(wrapper.claim);
            wrapper.setDelegate(null);
            return;
        }

        Claim current = claim.get();

        if (con != null && current != null && current.connection == con) {
            releaseClaim(current);
        }
    }

    @Override
    public void closeConnection(MongoConnection con) {
        releaseConnection(con);
    }

    @Override
    public MongoConnection getReadConnection(ReadPreference rp) {
        MongoConnection con = getConnection();

        if (con != null) {
            con.setEffectiveReadPreference(readPreferenceForDirectConnection(effectiveReadPreference(rp)));
        }

        return con;
    }

    @Override
    public MongoConnection getPrimaryConnection(WriteConcern wc) {
        MongoConnection con = getConnection();

        if (con != null) {
            con.setEffectiveReadPreference(readPreferenceForDirectConnection(ReadPreference.primary()));
        }

        return con;
    }

    /**
     * The read preference a command on this driver's one connection is sent with. This is a direct
     * connection: with {@link ConnectionType#SECONDARY} or {@link ConnectionType#ANY} it sits on a
     * secondary on purpose, and a secondary answers a {@code mode: "primary"} read with 13435
     * (NotPrimaryNoSecondaryOk) - mongod uses {@code $readPreference} for its secondaryOk decision,
     * PoppyDB does the same. The server selection spec's rule for a direct connection applies: a
     * primary read goes out as {@code primaryPreferred}. On a {@link ConnectionType#PRIMARY}
     * connection the preference is sent unchanged.
     *
     * @param rp the effective read preference, see {@link #effectiveReadPreference(ReadPreference)}
     * @return what the connection is stamped with
     */
    ReadPreference readPreferenceForDirectConnection(ReadPreference rp) {
        if (connectionType != ConnectionType.PRIMARY && rp != null && rp.getType() == ReadPreferenceType.PRIMARY) {
            return ReadPreference.primaryPreferred();
        }

        return rp;
    }

    /** endSessions over the one connection, if nobody else gets in the way within half a second */
    private void endSessionsOnTheConnection() {
        SingleMongoConnection con = connection;
        Claim own = new Claim();

        for (int i = 0; con != null && con.isConnected() && i < 50; i++) {
            if (claim.compareAndSet(null, own)) {
                try {
                    endRetryableSessions(() -> con, c -> { });
                } finally {
                    claim.compareAndSet(own, null);
                }

                return;
            }

            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        getRetryableSessions().drain();
    }

    /**
     * Closes and discards the current connection WITHOUT touching the heartbeat or an
     * unbound claim. Used by the heartbeat's recovery path, which holds the claim
     * itself and must stay scheduled so the driver can keep repairing itself (#310) -
     * close() would cancel the heartbeat (interrupting the very thread running the recovery).
     */
    private void closeCurrentConnection() {
        SingleMongoConnection con = connection;
        connection = null;

        if (con != null) {
            try {
                con.close();
            } catch (Exception e) {
                log.warn("Problem when closing connection", e);
            }

            incStat(DriverStatsKey.CONNECTIONS_CLOSED);
            decStat(DriverStatsKey.CONNECTIONS_IN_POOL);
        }
    }

    @Override
    public void close() {
        endSessionsOnTheConnection();
        incStat(DriverStatsKey.CONNECTIONS_CLOSED);
        decStat(DriverStatsKey.CONNECTIONS_IN_POOL);

        SingleMongoConnection con;

        // the state goes in one step (see connect()), the socket is closed outside the lock
        synchronized (this) {
            closeCount++;
            con = connection;
            connection = null;

            if (heartbeat != null) {
                heartbeat.cancel(true);
            }

            heartbeat = null;

            // Shut the scheduler down too (#311): without this, every discarded driver keeps an
            // idle SCCon_* daemon thread for the lifetime of the process. A long-lived node that
            // redials a flapping peer accumulates one per cycle. startHeartbeat() builds a fresh
            // executor if the driver is used again.
            executor.shutdownNow();
        }

        try {
            if (con != null) {
                con.close();
            }
        } catch (Exception e) {
            log.warn("Problem when closing connection", e);
        }

        // whoever holds it: a borrower must not block a revived driver
        claim.set(null);
    }

    @Override
    public String getName() {
        return driverName;
    }

    @Override
    public void setConnectionUrl(String connectionUrl) {
    }

    public boolean isConnected() {
        return connection != null && connection.isConnected();
    }

    /** the one connection, lost ones are {@code null} until the heartbeat has made a new one */
    private MongoConnection currentConnection() throws MorphiumDriverException {
        MongoConnection con = connection;

        if (con == null) {
            throw new MorphiumDriverNetworkException("no connection to the server");
        }

        return con;
    }

    @Override
    public void commitTransaction() throws MorphiumDriverException {
        if (getTransactionContext() == null) {
            throw new IllegalArgumentException("No transaction in progress, cannot commit");
        }

        MorphiumTransactionContext ctx = getTransactionContext();

        try {
            // without a statement the server knows nothing of the transaction
            if (!ctx.isStarted()) {
                return;
            }

            new CommitTransactionCommand(currentConnection()).setWriteConcern(commitWriteConcern()).setTxnNumber(ctx.getTxnNumber()).setAutocommit(false).setLsid(ctx.getLsid()).execute();
            markTransactionCommitted();
        } catch (de.caluga.morphium.driver.WriteConcernNotSatisfiedException e) {
            // applied on the primary all the same
            markTransactionCommitted();
            throw e;
        } catch (MorphiumDriverException e) {
            throw unknownCommitResult(e);
        } finally {
            clearTransactionContext();
        }
    }

    @Override
    public void abortTransaction() throws MorphiumDriverException {
        if (getTransactionContext() == null) {
            throw new IllegalArgumentException("No transaction in progress, cannot abort");
        }

        MorphiumTransactionContext ctx = getTransactionContext();

        try {
            if (ctx.isStarted()) {
                new AbortTransactionCommand(currentConnection()).setTxnNumber(ctx.getTxnNumber()).setAutocommit(false).setLsid(ctx.getLsid()).execute();
            }
        } catch (MorphiumDriverException e) {
            ignoreAlreadyAborted(e);
        } finally {
            clearTransactionContext();
        }
    }

    @Override
    public Map<String, Object> getCollStats(String db, String coll) throws MorphiumDriverException {
        CollStatsCommand cmd = new CollStatsCommand(getPrimaryConnection(null));

        try {
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    @Override
    public Map<String, Object> getReplsetStatus() throws MorphiumDriverException {
        ReplicastStatusCommand cmd = null;

        try {
            cmd = new ReplicastStatusCommand(getPrimaryConnection(null));
            var result = cmd.execute();
            @SuppressWarnings("unchecked")
            List<Doc> mem = (List) result.get("members");

            if (mem == null) {
                return null;
            }

            mem.stream().filter(d->d.get("optime") instanceof Map).forEach(d->{
                @SuppressWarnings("unchecked")
                Map<String, Doc> optimeMap = (Map<String, Doc>) d.get("optime");
                d.put("optime", optimeMap.get("ts"));
            });
            return result;
        } finally {
            if (cmd != null && cmd.getConnection() != null) {
                cmd.releaseConnection();
            }
        }
    }

    @Override
    public Map<String, Object> getDBStats(String db) throws MorphiumDriverException {
        DbStatsCommand cmd = null;

        try {
            cmd = new DbStatsCommand(getPrimaryConnection(null)).setDb(db);
            return cmd.execute();
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    public List<Map<String, Object>> currentOp(int threshold) throws MorphiumDriverException {
        CurrentOpCommand cmd = null;

        try {
            cmd = new CurrentOpCommand(getPrimaryConnection(null)).setColl("admin").setSecsRunning(threshold);
            return cmd.execute();
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    @Override
    public BulkRequestContext createBulkContext(Morphium m, String db, String collection, boolean ordered, WriteConcern wc) {
        return new BulkRequestContext(m) {
            private final List<BulkRequest> requests = new ArrayList<>();
            public Doc execute() {
                int delCount = 0;
                int matchedCount = 0;
                int insertCount = 0;
                int modifiedCount = 0;
                List<Object> upsertedIds = new ArrayList<>();
                List<MorphiumDriverException> failures = new ArrayList<>();

                try {
                    for (BulkRequest r : requests) {
                        try {
                        if (r instanceof InsertBulkRequest) {
                            var c = getPrimaryConnection(wc);
                            InsertMongoCommand settings = new InsertMongoCommand(c).setRaiseOnWriteErrors(false);

                            try {
                                settings.setRetryNetworkErrors(false);
                                settings.setDb(db).setColl(collection).setComment("Bulk insert").setDocuments(((InsertBulkRequest) r).getToInsert());
                                settings.setWriteConcern(wc != null ? wc.asMap() : null);
                                requireConfirmed(db, collection, settings.execute());
                            } finally {
                                // the one connection of this driver: a rejected insert throws from execute() and must not keep it claimed (MOR-068)
                                settings.releaseConnection();
                            }

                            insertCount += ((InsertBulkRequest) r).getToInsert().size();
                        } else if (r instanceof UpdateBulkRequest) {
                            UpdateBulkRequest up = (UpdateBulkRequest) r;
                            var c = getPrimaryConnection(wc);
                            UpdateMongoCommand upCmd = new UpdateMongoCommand(c).setRaiseOnWriteErrors(false);
                            Map<String, Object> result;

                            try {
                                upCmd.setRetryNetworkErrors(false);
                                upCmd.setWriteConcern(wc != null ? wc.asMap() : null);
                                upCmd.setColl(collection).setDb(db).setUpdates(Arrays.asList(up.toStatement()));
                                result = upCmd.execute();
                            } finally {
                                upCmd.releaseConnection();
                            }

                            if (result.containsKey("n")) {
                                matchedCount += ((Number) result.get("n")).intValue();
                            }
                            if (result.containsKey("nModified")) {
                                modifiedCount += ((Number) result.get("nModified")).intValue();
                            }
                            if (result.containsKey("upserted")) {
                                @SuppressWarnings("unchecked")
                                List<Map<String, Object>> upserted = (List<Map<String, Object>>) result.get("upserted");
                                for (Map<String, Object> u : upserted) {
                                    upsertedIds.add(u.get("_id"));
                                }
                            }
                            requireConfirmed(db, collection, result);
                        } else if (r instanceof DeleteBulkRequest) {
                            DeleteBulkRequest dbr = ((DeleteBulkRequest) r);
                            var c = getPrimaryConnection(wc);
                            DeleteMongoCommand del = new DeleteMongoCommand(c).setRaiseOnWriteErrors(false);
                            Map<String, Object> result;

                            try {
                                del.setRetryNetworkErrors(false);
                                del.setWriteConcern(wc != null ? wc.asMap() : null);
                                del.setColl(collection).setDb(db).setDeletes(Arrays.asList(dbr.toStatement()));
                                result = del.execute();
                            } finally {
                                del.releaseConnection();
                            }

                            if (result.containsKey("n")) {
                                delCount += ((Number) result.get("n")).intValue();
                            }
                            requireConfirmed(db, collection, result);
                        } else {
                            throw new RuntimeException("Unknown operation " + r.getClass().getName());
                        }
                        } catch (MorphiumDriverException e) {
                            failures.add(e);
                            if (ordered) {
                                break;
                            }
                        }
                    }
                } catch (MorphiumDriverException e) {
                    log.error("Got exception: ", e);
                    throw e;
                }

                // Build result document
                Doc res = Doc.of(
                    "num_deleted", delCount,
                    "num_matched", matchedCount,
                    "num_inserted", insertCount,
                    "num_modified", modifiedCount,
                    "num_upserts", upsertedIds.size()
                );

                if (!upsertedIds.isEmpty()) {
                    res.put("upsertedIds", upsertedIds);
                }

                raiseRejected(db, collection, ordered, requests.size(), res, failures);
                return res;
            }
            public UpdateBulkRequest addUpdateBulkRequest() {
                UpdateBulkRequest up = new UpdateBulkRequest();
                requests.add(up);
                return up;
            }
            public InsertBulkRequest addInsertBulkRequest(List<Map<String, Object>> toInsert) {
                InsertBulkRequest in = new InsertBulkRequest(toInsert);
                requests.add(in);
                return in;
            }
            public DeleteBulkRequest addDeleteBulkRequest() {
                DeleteBulkRequest del = new DeleteBulkRequest();
                requests.add(del);
                return del;
            }
        };
    }

    public void closeIteration(MorphiumCursor crs) throws MorphiumDriverException {
        if (crs == null) {
            return;
        }

        killCursors(crs.getDb(), crs.getCollection(), crs.getCursorId());
    }

    protected void killCursors(String db, String coll, long... ids) throws MorphiumDriverException {
        List<Long> cursorIds = new ArrayList<>();

        for (long l : ids) {
            if (l != 0) {
                cursorIds.add(l);
            }
        }

        if (cursorIds.isEmpty()) {
            return;
        }

        KillCursorsCommand k = new KillCursorsCommand(connection).setCursors(cursorIds).setDb(db).setColl(coll);
        var ret = k.execute();
        log.debug("killed cursor");
    }

    private List<Map<String, Object>> readBatches(int waitingfor, int batchSize) throws MorphiumDriverException {
        List<Map<String, Object>> ret = new ArrayList<>();
        String db = null;
        String coll = null;

        while (true) {
            OpMsg reply = connection.readNextMessage(getMaxWaitTime());//connection.getReplyFor(waitingfor, getMaxWaitTime());

            if (reply == null) {
                // no reply for our request - the connection is gone (closed by the peer or by the
                // read deadline inside readNextMessage). Callers wrap this in a NetworkCallHelper,
                // so a retryable network error is what they need - not an NPE on getResponseTo().
                throw new MorphiumDriverNoReplyException("No reply from " + connection.getConnectedTo()
                                                         + " for request " + waitingfor);
            }

            if (reply.getResponseTo() != waitingfor) {
                log.error("Wrong answer - waiting for {} but got {}", waitingfor, reply.getResponseTo());
                log.error("Keys of the document: {}", reply.getFirstDoc() == null ? null : reply.getFirstDoc().keySet());
                continue;
            }

            //                    replies.remove(i);
            @SuppressWarnings("unchecked")
            Map<String, Object> cursor = (Map<String, Object>) reply.getFirstDoc().get("cursor");

            if (cursor == null) {
                //trying result
                if (reply.getFirstDoc().get("result") != null) {
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> result = (List<Map<String, Object>>) reply.getFirstDoc().get("result");
                    return result;
                }

                if (reply.getFirstDoc().containsKey("results")) {
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object>> results = (List<Map<String, Object>>) reply.getFirstDoc().get("results");
                    return results;
                }
                throw new MorphiumDriverException("Mongo Error: " + reply.getFirstDoc().get("codeName") + " - " + reply.getFirstDoc().get("errmsg"));
            }

            if (db == null) {
                //getting ns
                String[] namespace = cursor.get("ns").toString().split("\\.");
                db = namespace[0];

                if (namespace.length > 1) {
                    coll = namespace[1];
                }
            }

            if (cursor.get("firstBatch") != null) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> firstBatch = (List<Map<String, Object>>) cursor.get("firstBatch");
                ret.addAll(firstBatch);
            } else if (cursor.get("nextBatch") != null) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> nextBatch = (List<Map<String, Object>>) cursor.get("nextBatch");
                ret.addAll(nextBatch);
            }

            if (((Long) cursor.get("id")) != 0) {
                //                        log.info("getting next batch for cursor " + cursor.get("id"));
                //there is more! Sending getMore!
                //there is more! Sending getMore!
                OpMsg q = new OpMsg();
                q.setFirstDoc(Doc.of("getMore", (Object) cursor.get("id")).add("$db", db).add("batchSize", batchSize));

                if (coll != null) {
                    q.getFirstDoc().put("collection", coll);
                }

                q.setMessageId(getNextId());
                waitingfor = q.getMessageId();
                connection.sendQuery(q);
            } else {
                break;
            }
        }

        return ret;
    }

    public boolean exists(String db) throws MorphiumDriverException {
        List<String> databases = listDatabases();
        return databases != null && databases.contains(db);
    }

    public Map<String, Object> getDbStats(String db) throws MorphiumDriverException {
        return getDbStats(db, false);
    }

    public Map<String, Object> getDbStats(String db, boolean withStorage) throws MorphiumDriverException {
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.ADMIN, RetryPolicy.forAdmin(this),
                "dbStats (" + db + ")", db, isTransactionInProgress(), () -> {
            OpMsg msg = new OpMsg();
            msg.setMessageId(getNextId());
            Map<String, Object> v = Doc.of("dbStats", 1, "scale", 1024);
            v.put("$db", db);

            if (withStorage) {
                v.put("freeStorage", 1);
            }
            msg.setFirstDoc(v);
            connection.sendQuery(msg);
            OpMsg reply = connection.readNextMessage(getMaxWaitTime());//connection.getReplyFor(msg.getMessageId(), getMaxWaitTime());

            if (reply == null) {
                throw new MorphiumDriverNoReplyException("No reply from " + connection.getConnectedTo()
                                                         + " for request " + msg.getMessageId());
            }

            return reply.getFirstDoc();
        });
    }

    private List<Map<String, Object>> getCollectionInfo(String db, String collection) throws MorphiumDriverException {
        //noinspection unchecked
        // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
        return RetryExecutor.execute(OpKind.READ, RetryPolicy.forReads(this),
                "listCollections (" + db + (collection == null ? "" : "." + collection) + ")", db,
                isTransactionInProgress(), () -> {
            Map<String, Object> cmd = new Doc();
            cmd.put("listCollections", 1);
            OpMsg q = new OpMsg();
            q.setMessageId(getNextId());

            if (collection != null) {
                cmd.put("filter", Doc.of("name", collection));
            }
            cmd.put("$db", db);
            q.setFirstDoc(cmd);
            q.setFlags(0);
            q.setResponseTo(0);

            List<Map<String, Object>> ret;
            connection.sendQuery(q);
            ret = readBatches(q.getMessageId(), getMaxWriteBatchSize());
            return ret;
        });
    }

    @Override
    public boolean isCapped(String db, String coll) throws MorphiumDriverException {
        List<Map<String, Object>> lst = getCollectionInfo(db, coll);

        try {
            if (!lst.isEmpty() && lst.get(0).get("name").equals(coll)) {
                Object capped = ((Map) lst.get(0).get("options")).get("capped");
                return capped != null && capped.equals(true);
            }
        } catch (Exception e) {
            log.error("Error", e);
        }

        return false;
    }

    @Override
    public Map<String, Integer> getNumConnectionsByHost() {
        return UtilsMap.of(connection.getConnectedTo(), 1);
    }

    @Override
    public boolean isInMemoryBackend() {
        return inMemoryBackend;
    }

    @Override
    public boolean isPoppyDB() {
        return poppyDB;
    }

    @Override
    public boolean isCosmosDB() {
        return cosmosDB;
    }

    private static boolean isCosmosDBHost(String host) {
        if (host == null) return false;
        // Azure Global (Commercial Cloud)
        return host.endsWith(".mongo.cosmos.azure.com")
            || host.endsWith(".mongocluster.cosmos.azure.com")
            // Azure China (21Vianet)
            || host.endsWith(".mongo.cosmos.azure.cn")
            || host.endsWith(".mongocluster.cosmos.azure.cn")
            // Azure US Government
            || host.endsWith(".mongo.cosmos.azure.us")
            || host.endsWith(".mongocluster.cosmos.usgovcloudapi.net")
            // Azure Germany (legacy, deprecated but may still exist)
            || host.endsWith(".mongo.cosmos.microsoftazure.de");
    }

    @Override
    public void setIdleSleepTime(int sl) {
        idleSleepTime = sl;
    }

    @Override
    public int getIdleSleepTime() {
        return idleSleepTime;
    }

    private class ConnectionWrapper implements MongoConnection {
        private MongoConnection delegate;
        private final Claim claim;

        public MongoConnection getDelegate() {
            if (delegate == null) {
                // the driver's exception type, not a plain RuntimeException - callers key
                // their retry/failover handling on MorphiumDriverException (#310)
                throw new MorphiumDriverException("Cannot get delegate - Connection released!");
            }

            return delegate;
        }

        ConnectionWrapper(MongoConnection con, Claim claim) {
            delegate = con;
            this.claim = claim;
        }

        public void setDelegate(MongoConnection con) {
            delegate = con;
        }

        @Override
        public MorphiumDriver getDriver() {
            return SingleMongoConnectDriver.this;
        }

        @Override
        public int getSourcePort() {
            return 0;
        }

        // the stamp lives on the wrapped connection - without these two the interface's no-op
        // defaults swallowed it and every command went out as primaryPreferred (#362)
        @Override
        public ReadPreference getEffectiveReadPreference() {
            return getDelegate().getEffectiveReadPreference();
        }

        @Override
        public void setEffectiveReadPreference(ReadPreference readPreference) {
            getDelegate().setEffectiveReadPreference(readPreference);
        }

        // delegated like the read preference above, or no write on this driver would be retryable (#568)
        @Override
        public RetryableWriteSupport getRetryableWriteSupport() {
            return getDelegate().getRetryableWriteSupport();
        }

        @Override
        public void setCredentials(String authDb, String userName, String password) {
            delegate.setCredentials(authDb, userName, password);
        }

        @Override
        public HelloResult connect(MorphiumDriver drv, String host, int port) throws IOException, MorphiumDriverException {
            return getDelegate().connect(drv, host, port);
        }

        @Override
        public void close() {
            try {
                getDelegate().close();
            } finally {
                releaseClaim(claim);
            }
        }

        @Override
        public boolean isConnected() {
            return getDelegate().isConnected();
        }

        @Override
        public String getConnectedTo() {
            return getDelegate().getConnectedTo();
        }

        @Override
        public String getConnectedToHost() {
            return getDelegate().getConnectedToHost();
        }

        @Override
        public int getConnectedToPort() {
            return getDelegate().getConnectedToPort();
        }

        @Override
        public void closeIteration(MorphiumCursor crs) throws MorphiumDriverException {
            getDelegate().closeIteration(crs);
        }

        @Override
        public Map<String, Object> killCursors(String db, String coll, long... ids) throws MorphiumDriverException {
            // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
            return RetryExecutor.execute(OpKind.ADMIN, RetryPolicy.forAdmin(SingleMongoConnectDriver.this),
                    "killCursors", db + "." + coll, SingleMongoConnectDriver.this.isTransactionInProgress(), () -> {
                return getDelegate().killCursors(db, coll, ids);
            });
        }

        // The single-connection wrapper delegates without retrying: a lost reply closes the
        // delegate, so a retry on the same wrapper can only end in "Connection closed", hiding
        // the unknown outcome from the command layer (a write must surface as
        // MorphiumWriteStateUnknownException, #293). The command decides and re-acquires a
        // connection (ReadMongoCommand/WriteMongoCommand).
        @Override
        public OpMsg readNextMessage(int timeout) throws MorphiumDriverException {
            return getDelegate().readNextMessage(timeout);
        }

        @Override
        public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
            return getDelegate().readSingleAnswer(id);
        }

        @Override
        public void watch(WatchCommand settings) throws MorphiumDriverException {
            // #293: one retry mechanism - the classified executor replaces NetworkCallHelper
            RetryExecutor.execute(OpKind.READ, RetryPolicy.forReads(SingleMongoConnectDriver.this),
                    "watch", "", SingleMongoConnectDriver.this.isTransactionInProgress(), () -> {
                getDelegate().watch(settings);
                return null;
            });
            // no close+connect-on-exhaustion here: the watch loop manages its own connection
            // lifecycle (it closes and resumes on a fresh connection, #383)
        }

        @Override
        public List<Map<String, Object>> readAnswerFor(int queryId) throws MorphiumDriverException {
            return getDelegate().readAnswerFor(queryId);
        }

        @Override
        public MorphiumCursor getAnswerFor(int queryId, int batchsize) throws MorphiumDriverException {
            return getDelegate().getAnswerFor(queryId, batchsize);
        }

        @Override
        public List<Map<String, Object>> readAnswerFor(MorphiumCursor crs) throws MorphiumDriverException {
            return getDelegate().readAnswerFor(crs);
        }

        @Override
        public int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
            return getDelegate().sendCommand(cmd);
        }

    }

}
