package de.caluga.morphium.driver.wire;

import de.caluga.morphium.driver.wireprotocol.Compressors;
import de.caluga.morphium.Utils;
import de.caluga.morphium.driver.AuthMechanisms;
import de.caluga.morphium.driver.*;
import de.caluga.morphium.driver.commands.HelloCommand;
import de.caluga.morphium.driver.commands.KillCursorsCommand;
import de.caluga.morphium.driver.commands.MongoCommand;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.commands.auth.SaslAuthCommand;
import de.caluga.morphium.driver.commands.auth.X509AuthCommand;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage.OpCode;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static de.caluga.morphium.driver.MorphiumDriver.DriverStatsKey.*;

public class SingleMongoConnection implements MongoConnection {
    /** Idle time after which a connection is probed before it is handed out again. */
    static final long DEFAULT_IDLE_PROBE_AFTER_MS = 1000;
    /** Short read timeout of the idle probe: no data within this window means alive. */
    private static final int IDLE_PROBE_TIMEOUT_MS = 1;

    private volatile ReadPreference effectiveReadPreference;

    @Override
    public ReadPreference getEffectiveReadPreference() {
        return effectiveReadPreference;
    }

    @Override
    public void setEffectiveReadPreference(ReadPreference readPreference) {
        this.effectiveReadPreference = readPreference;
    }


    private final Logger log = LoggerFactory.getLogger(SingleMongoConnection.class);
    private Socket s;
    private OutputStream out;
    private InputStream in;
    // Cache the source port so it's available even after socket is closed
    // This is needed for proper cleanup in PooledDriver.releaseConnection()
    private volatile int cachedSourcePort = 0;

    private AtomicInteger msgId = new AtomicInteger(1000);

    // requestId -> what is remembered of sent requests whose reply has not been read yet. A
    // connection with a pending reply is POISONED for reuse: the next borrower would read
    // its predecessor's answer ("out of sync: expected reply to X, got reply to Y" - the
    // wire-desync family). PooledDriver.releaseConnection closes such connections instead
    // of pooling them, and the out-of-sync detection uses this map to NAME the command
    // that abandoned its reply. Tracked on send (unless fire-and-forget/moreToCome),
    // cleared on every successfully read message and on close.
    private final Map<Integer, PendingReply> pendingReplies = new ConcurrentHashMap<>();
    // command name of the request the most recently read reply answered (null if unknown) -
    // names the abandoning command when readReplyFor detects an out-of-sync stream
    private volatile String lastReadReplyOrigin;

    // extraWaitMs: how much longer than usual the server may take to answer (#596).
    // toString is the command name, it shows up in pendingReplySummary().
    private record PendingReply(String command, long extraWaitMs) {
        @Override
        public String toString() {
            return command;
        }
    }

    // #383: pacing for the in-place restart of a change stream whose cursor came back
    // exhausted (id 0). A stream that dies right after every (re)registration - PoppyDB ends a
    // stream with a foreign resume token asynchronously, so the first getMore can find the
    // cursor already gone - would otherwise be re-registered in a tight loop with the same dead
    // token (~13,000 registrations/s measured). The first restart is immediate (a one-off
    // exhaustion, e.g. after an invalidate, resumes as before); every further one in a row
    // waits, doubling from MIN up to MAX with jitter, until a getMore reply proves the
    // restarted stream alive.
    static final long WATCH_RESTART_BACKOFF_MIN_MS = 100;
    static final long WATCH_RESTART_BACKOFF_MAX_MS = 5_000;

    // Extra client-side wait on top of a watch getMore's maxTimeMS: the server answers
    // within maxTimeMS, this grace covers network and processing time. Only a truly broken
    // connection exceeds it.
    static final int WATCH_READ_GRACE_MS = 10_000;

    // How long a watch instance must be continuously stable (no restart) before an empty
    // getMore batch is allowed to refresh the consumer's staleness timer via onIdleBatch().
    // A quiet cluster's watch is stable for minutes; a kill/restart livelock restarts every
    // ~100ms and never reaches this grace, so its 30s staleness backstop keeps working.
    static final long STABLE_WATCH_HEARTBEAT_GRACE_MS = 10_000;

    //    private List<OpMsg> replies = Collections.synchronizedList(new ArrayList<>());
    // private Thread readerThread = null;
    // private Map<Integer, OpMsg> incoming = new HashMap<>();
    // private Map<Integer, Long> incomingTimes = new ConcurrentHashMap<>();
    private volatile boolean running = true;

    private Map<MorphiumDriver.DriverStatsKey, AtomicDecimal> stats;
    private String connectedTo;
    private int connectedToPort;
    private volatile boolean connected = false;
    private MorphiumDriver driver;

    private String authDb = null;
    private String user = null;
    private String password = null;

    /**
     * Whether this socket has already completed authentication. MongoDB auth state is
     * per-connection and survives for the lifetime of the socket - re-running the SASL
     * conversation on every hello is pure overhead. Before this flag, every heartbeat
     * hello on a pooled, already-authenticated connection re-ran a full SCRAM handshake
     * (one complete SASL exchange per second per client on auth-enabled clusters).
     */
    private volatile boolean authenticated = false;

    /** the compressor this socket may use: the configured one if the server's hello lists it, else none (#503) */
    private volatile int compressor = OpCompressed.COMPRESSOR_NOOP;

    /** "host:port compressor" already reported as not accepted, so that a pool does not report it for every connection */
    private static final java.util.Set<String> REPORTED_NOT_ACCEPTED = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /**
     * Subject DN extracted from the client certificate after TLS handshake.
     * Populated automatically when {@link DriverBase#isUseSSL()} is {@code true}
     * and the SSLContext contains a client certificate (keystore entry).
     * Used as the {@code user} field in MONGODB-X509 authentication.
     */
    private String x509SubjectDn = null;

    public SingleMongoConnection() {
        stats = new HashMap<>();
        stats.put(MSG_SENT, new AtomicDecimal(0));
        stats.put(REPLY_PROCESSED, new AtomicDecimal(0));
        stats.put(REPLY_RECEIVED, new AtomicDecimal(0));
    }

    @Override
    public void setCredentials(String authDb, String userName, String password) {
        this.authDb = authDb;
        this.user = userName;
        this.password = password;
    }

    @Override
    public HelloResult connect(MorphiumDriver drv, String host, int port) throws MorphiumDriverException {
        driver = drv;
        // fresh socket, fresh auth state - the handshake below authenticates it (if configured)
        authenticated = false;
        compressor = OpCompressed.COMPRESSOR_NOOP;

        try {
            //            log.info("Connecting to " + host + ":" + port);
            if (drv.isUseSSL()) {
                s = createSslSocket(drv, host, port);
            } else {
                s = new Socket();
                int timeout = drv.getConnectionTimeout();
                if (timeout <= 0) {
                    timeout = 1000;
                }
                s.connect(new InetSocketAddress(host, port), timeout);
            }
            s.setKeepAlive(true);
            int readTimeout = drv.getReadTimeout();
            if (readTimeout > 0) {
                s.setSoTimeout(readTimeout);
            }
            out = s.getOutputStream();
            in = s.getInputStream();
        } catch (IOException e) {
            // #293: phase tagging - a failure before the socket exists is a CONNECT failure,
            // never a lost reply: nothing was sent
            throw ((MorphiumDriverException) new MorphiumDriverException("Connection failed: " + host + ":" + port, e)
                    .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.CONNECT));
        }

        // startReaderThread();
        // Cache the source port for later use (needed for cleanup even after socket close)
        cachedSourcePort = s.getLocalPort();
        // The handshake against a freshly connected host must answer quickly. Using
        // maxWaitTime here would make connects to half-dead hosts (TCP accepted, mongod
        // frozen) hang for up to a minute - stalling startup and the heartbeat.
        int helloTimeout = drv.getConnectionTimeout() > 0 ? Math.max(drv.getConnectionTimeout(), 2000) : 5000;
        // Known before the handshake, so a handshake that gets no answer names the host it
        // tried instead of "null:0" (#487); `connected` still flips only after the hello.
        connectedTo = host;
        connectedToPort = port;
        var hello = getHelloResult(true, helloTimeout);
        //log.info("Connected to "+connectedTo+":"+port);
        connected = true;
        return hello;
    }

    /**
     * Extracts the subject DN from the client certificate after the TLS handshake.
     * The subject DN is used as the {@code user} field in MONGODB-X509 authentication.
     * If no client certificate was presented (server-only TLS), {@link #x509SubjectDn}
     * remains {@code null} and the server will derive the identity from the handshake.
     */
    private void extractX509SubjectDn(javax.net.ssl.SSLSocket sslSocket) {
        try {
            java.security.cert.Certificate[] localCerts =
                            sslSocket.getSession().getLocalCertificates();
            if (localCerts != null && localCerts.length > 0
                    && localCerts[0] instanceof java.security.cert.X509Certificate) {
                java.security.cert.X509Certificate cert =
                                (java.security.cert.X509Certificate) localCerts[0];
                // RFC 2253 format: "CN=foo,O=bar,C=DE" – required by MongoDB Atlas
                x509SubjectDn = cert.getSubjectX500Principal()
                                .getName(javax.security.auth.x500.X500Principal.RFC2253);
                log.debug("X.509 client certificate subject DN: {}", x509SubjectDn);
            } else {
                log.debug("No client certificate in TLS session – X.509 auth will rely on server-side DN extraction");
            }
        } catch (Exception e) {
            log.warn("Could not extract X.509 subject DN from TLS session: {}", e.getMessage());
        }
    }

    /**
     * Performs MONGODB-X509 authentication.
     *
     * <p>The client certificate subject DN ({@link #x509SubjectDn}) is passed as
     * the {@code user} field.  If it is {@code null} (no client cert in TLS session),
     * the server derives the identity automatically (MongoDB 3.4+).
     *
     * <p>If an explicit {@link #user} was set via {@link #setCredentials} that value
     * takes precedence, allowing the caller to override the auto-extracted DN.
     */
    private void authenticateX509() throws MorphiumDriverException {
        String subjectDn = (user != null && !user.isBlank()) ? user : x509SubjectDn;

        log.debug("Authenticating with MONGODB-X509, user='{}'",
                  subjectDn != null ? subjectDn : "<derived from TLS session>");

        X509AuthCommand cmd = new X509AuthCommand(this);
        cmd.setUser(subjectDn);
        cmd.execute();
    }

    private Socket createSslSocket(MorphiumDriver drv, String host, int port) throws IOException {
        javax.net.ssl.SSLContext sslContext = null;

        // Try to get custom SSLContext from driver if it's a DriverBase
        if (drv instanceof DriverBase) {
            sslContext = ((DriverBase) drv).getSslContext();
        }

        // Use default SSLContext if none provided
        if (sslContext == null) {
            try {
                sslContext = javax.net.ssl.SSLContext.getDefault();
            } catch (java.security.NoSuchAlgorithmException e) {
                throw new IOException("Failed to get default SSLContext", e);
            }
        }

        javax.net.ssl.SSLSocketFactory factory = sslContext.getSocketFactory();
        javax.net.ssl.SSLSocket sslSocket = (javax.net.ssl.SSLSocket) factory.createSocket();
        int timeout = drv.getConnectionTimeout();
        if (timeout <= 0) {
            timeout = 1000;
        }
        sslSocket.connect(new InetSocketAddress(host, port), timeout);

        // Configure SSL parameters
        javax.net.ssl.SSLParameters params = sslSocket.getSSLParameters();

        // Enable hostname verification unless explicitly disabled
        boolean allowInvalidHostname = false;
        if (drv instanceof DriverBase) {
            allowInvalidHostname = ((DriverBase) drv).isSslInvalidHostNameAllowed();
        }

        if (!allowInvalidHostname) {
            params.setEndpointIdentificationAlgorithm("HTTPS");
        }

        sslSocket.setSSLParameters(params);
        sslSocket.startHandshake();

        // Extract the subject DN from the client certificate (if present).
        // This is needed for MONGODB-X509 authentication – the subject DN is the MongoDB username.
        extractX509SubjectDn(sslSocket);

        log.debug("SSL connection established to {}:{}", host, port);
        return sslSocket;
    }

    public HelloResult getHelloResult(boolean includeClient) throws MorphiumDriverException {
        return getHelloResult(includeClient, getDriver().getMaxWaitTime());
    }

    /**
     * Hello with an explicit reply timeout. Used by the connection handshake and the
     * heartbeat: a hello against a host that accepted the TCP connection but never
     * answers (frozen VM, network partition) must not block for maxWaitTime -
     * otherwise dead-host detection takes minutes.
     */
    public HelloResult getHelloResult(boolean includeClient, int timeoutMs) throws MorphiumDriverException {
        // checked before the hello, which already carries the user name
        String mechanism = AuthMechanisms.normalize(driver.getAuthMechanism());

        if (!authenticated) {
            AuthMechanisms.requireCredentials(mechanism, authDb, user, password);
        }

        // pass this connection so the client metadata (driver name, appName) can be resolved
        HelloCommand cmd = new HelloCommand(this);

        if (authDb != null) {
            cmd.setUser(user);
            cmd.setSaslSupportedMechs(authDb + "." + user);
        }

        if (!includeClient) {
            cmd.setIncludeClient(false);
        }

        cmd.setLoadBalanced(false);
        OpMsg msg = new OpMsg();
        msg.setMessageId(msgId.incrementAndGet());
        msg.setFirstDoc(cmd.asMap());
        // A missing hello reply now throws MorphiumDriverNoReplyException (and closed the
        // socket), so there is nothing to retry here: the old sleep-and-retry loop below only
        // ever slept a second before the next send failed on the already-closed socket.
        OpMsg result = sendAndWaitForReply(msg, timeoutMs);

        Map<String, Object> firstDoc = result.getFirstDoc();
        var hello = HelloResult.fromMsg(firstDoc);

        if (hello == null) {
            close();
            throw new MorphiumDriverNoReplyException("Hello reply from " + connectedTo + " carried no document");
        }

        negotiateCompression(hello);

        if (authenticated) {
            // Auth state is bound to the socket, not the hello - a heartbeat hello on an
            // already-authenticated pooled connection must not re-run the SASL handshake.
        } else if (AuthMechanisms.MONGODB_X509.equals(mechanism)) {
            // X.509 authentication: client certificate was already presented in the TLS
            // handshake. We now send the authenticate command with the subject DN.
            authenticateX509();
            authenticated = true;
        } else if (authDb != null) {
            // Standard SCRAM-SHA-1 / SCRAM-SHA-256 authentication
            SaslAuthCommand auth = new SaslAuthCommand(this);

            auth.setUser(user).setDb(authDb).setPassword(password);

            var offered = hello.getSaslSupportedMechs();

            if (mechanism != null) {
                // the configured one, never another (#505). An empty list (unknown user, Cosmos DB)
                // says nothing about what the server accepts
                if (offered != null && !offered.isEmpty() && !offered.contains(mechanism)) {
                    close();
                    throw new MorphiumDriverException("Error Authenticating: the server does not offer the configured mechanism "
                                                      + mechanism + ", it offers " + offered);
                }

                auth.setMechanism(mechanism);
            } else if (offered == null || offered.isEmpty()) {
                // Cosmos DB does not return saslSupportedMechs in hello response -
                // default to SCRAM-SHA-256 which is the standard mechanism.
                log.warn("No SASL mechanisms offered by server - defaulting to SCRAM-SHA-256");
                auth.setMechanism(AuthMechanisms.SCRAM_SHA_256);
            } else if (offered.contains(AuthMechanisms.SCRAM_SHA_256)) {
                auth.setMechanism(AuthMechanisms.SCRAM_SHA_256);
            } else {
                auth.setMechanism(AuthMechanisms.SCRAM_SHA_1);
            }

            try {
                auth.execute();
                authenticated = true;
            } catch (Exception e) {
                throw new MorphiumDriverException("Error Authenticating", e);
            }
        }

        return hello;
    }

    private void negotiateCompression(HelloResult hello) {
        int wanted = driver.getCompression();
        String name = Compressors.name(wanted);
        boolean accepted = name != null && hello.getCompression() != null && hello.getCompression().contains(name);
        compressor = accepted ? wanted : OpCompressed.COMPRESSOR_NOOP;

        if (name != null && !accepted && REPORTED_NOT_ACCEPTED.add(connectedTo + ":" + connectedToPort + " " + name)) {
            log.warn("{}:{} does not accept the configured compressor {} (it offers {}), messages are sent uncompressed", connectedTo, connectedToPort, name,
                     hello.getCompression());
        }
    }

    @Override
    public MorphiumDriver getDriver() {
        return driver;
    }

    public SingleMongoConnection setDriver(MorphiumDriver d) {
        driver = d;
        return this;
    }

    public Map<MorphiumDriver.DriverStatsKey, Double> getStats() {
        Map<MorphiumDriver.DriverStatsKey, Double> ret = new HashMap<>();
        var s = new HashMap<>(stats);

        for (var e : s.entrySet()) {
            ret.put(e.getKey(), e.getValue().get());
        }

        ret.put(THREADS_CREATED, 1.0);
        // ret.put(REPLY_IN_MEM, (double) incoming.size());
        return ret;
    }

    @Override
    public String getConnectedTo() {
        // Normalize to lowercase for consistent hostname matching in connection pools
        return connectedTo.toLowerCase() + ":" + connectedToPort;
    }

    public String getConnectedToHost() {
        // Normalize to lowercase for consistent hostname matching in connection pools
        return connectedTo.toLowerCase();
    }

    @Override
    public int getConnectedToPort() {
        return connectedToPort;
    }

    @Override
    public void closeIteration(MorphiumCursor crs) throws MorphiumDriverException {
        if (crs == null) {
            return;
        }

        killCursors(crs.getDb(), crs.getCollection(), crs.getCursorId());
    }

    @Override
    public Map<String, Object> killCursors(String db, String coll, long... ids) throws MorphiumDriverException {
        List<Long> cursorIds = new ArrayList<>();

        for (long l : ids) {
            if (l != 0) {
                cursorIds.add(l);
            }
        }

        if (cursorIds.isEmpty()) {
            return null;
        }

        KillCursorsCommand k = new KillCursorsCommand(this).setCursors(cursorIds).setDb(db).setColl(coll);
        var ret = k.execute();
        log.debug("killed cursor");
        return ret;
    }

    @Override
    public boolean isConnected() {
        return connected;
    }

    /**
     * Idle-connection probe on borrow: has the peer closed this socket while it sat in the pool?
     * An idle connection has no data to read, so a 1 ms read timeout means alive; EOF (-1), an
     * unexpected byte or an IOException means dead or an unusable stream. Reads from the socket
     * InputStream (for TLS the SSLSocket stream honors SO_TIMEOUT); the previous timeout is
     * restored either way.
     */
    boolean looksClosed() {
        Socket sock = s;
        InputStream stream = in;
        if (!connected || sock == null || stream == null) {
            return true;
        }
        int previous;
        try {
            previous = sock.getSoTimeout();
            sock.setSoTimeout(IDLE_PROBE_TIMEOUT_MS);
        } catch (SocketException e) {
            return true;
        }
        try {
            stream.read(); // EOF or unsolicited data - either way not a clean idle connection
            return true;
        } catch (SocketTimeoutException alive) {
            return false;
        } catch (IOException e) {
            return true;
        } finally {
            try {
                sock.setSoTimeout(previous);
            } catch (Exception ignored) {
            }
        }
    }

    public boolean isDataAvailable() {

        if (in == null) {
            return false;
        }

        try {
            return in.available() != 0;
        } catch (Exception e) {
            //error?  close connection
            close();
        }

        return false;
    }

    public OpMsg readNextMessage(int timeout) throws MorphiumDriverException {
        if (s == null) {
            throw new MorphiumDriverException("Connection closed");
        }

        // For watch/tailable scenarios, limit consecutive socket timeouts
        // This allows calling code to check isContinued() periodically
        // The timeout parameter is the TOTAL time we wait for a reply. It must not be
        // multiplied by retries: a frozen/partitioned host would otherwise block callers
        // for timeout*100 (with maxWaitTime=60s that is over an hour) and dead-host
        // detection would never kick in.
        long deadline = timeout > 0 ? System.currentTimeMillis() + timeout : Long.MAX_VALUE;

        while (true) {
            try {
                s.setSoTimeout(timeout);
            } catch (SocketException e) {
                close();
                throw new MorphiumDriverException("socket error", e);
            }

            try {
                var incoming = WireProtocolMessage.parseFromStream(in);

                if (incoming == null) {
                    // EOF: the peer closed the socket (its idle timeout, a restart). Nothing
                    // will ever arrive on this stream again, so it must not stay marked
                    // connected - a driver that believed it was would hand the same dead socket
                    // to its next caller, and that caller's request vanished without a trace
                    // (PoppyDB election: one vote request lost per stale peer connection).
                    log.debug("peer closed the connection - closing");
                    close();
                    return null;
                }

                OpMsg msg = null;

                if (incoming instanceof OpCompressed) {
                    var opc = ((OpCompressed)incoming);
                    byte[] msgb = opc.getCompressedMessage();
                    OpMsg message = new OpMsg();
                    message.setMessageId(opc.getMessageId());
                    // the outer OP_COMPRESSED header carries the real responseTo - without it,
                    // reply/request matching would flag every compressed reply as out-of-sync
                    message.setResponseTo(opc.getResponseTo());
                    message.parsePayload(msgb, 0);
                    msg = message;
                } else {
                    msg = (OpMsg)incoming;
                }

                if (msg == null) {
                    return null;
                }

                stats.get(REPLY_RECEIVED).incrementAndGet();
                // central un-track for every read path (readReplyFor, watch loops, ...);
                // remember the origin for the out-of-sync diagnostics in readReplyFor
                PendingReply answered = pendingReplies.remove(msg.getResponseTo());
                lastReadReplyOrigin = answered == null ? null : answered.command();
                return msg;
            } catch (SocketTimeoutException ste) {
                // #293: we are waiting for a reply - tagged below by the callers that turn the
                // timeout into an exception (readReplyFor -> MorphiumDriverNoReplyException)
                // Raw SocketTimeoutException from parseFromStream means 0 bytes were consumed:
                // the stream is still message-aligned, retrying the read is safe.
                if (System.currentTimeMillis() >= deadline) {
                    // No reply within the caller's total timeout. A late reply may still arrive
                    // on this connection - the next user would read a stale answer (watch() reads
                    // without responseTo verification!). Close instead of handing back a landmine.
                    log.debug("socket timeout - deadline reached, closing connection");
                    close();
                    return null;
                }
                log.debug("socket timeout - retrying until deadline");
            } catch (Exception e) {
                // MorphiumDriverNetworkException is always fatal for this connection, even with a
                // SocketTimeoutException cause: parseFromStream wraps a mid-message timeout that
                // way ("stream desynchronized") - retrying the parse would read payload as header.
                if (!(e instanceof MorphiumDriverNetworkException) && e.getCause() instanceof SocketTimeoutException) {
                    if (System.currentTimeMillis() >= deadline) {
                        log.debug("socket timeout - deadline reached, closing connection");
                        close();
                        return null;
                    }
                    log.debug("socket timeout - retrying until deadline");
                    continue;
                } else if (running) {
                    log.warn("Connection error on {} (port {}), closing connection: {}",
                             connectedTo, getSourcePort(), e.getMessage());
                    close();
                    // #293: a failure while reading the reply - the request is already on the
                    // wire, so the outcome is unknown (AWAITING_REPLY), never "not sent"
                    if (e instanceof MorphiumDriverNetworkException ne) {
                        if (ne.getFailurePhase() == null) {
                            ne.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY);
                        }
                        throw ne;
                    }
                    // Check if the cause is a network exception (e.g. wrapped by RuntimeException)
                    if (e.getCause() instanceof MorphiumDriverNetworkException ne) {
                        if (ne.getFailurePhase() == null) {
                            ne.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY);
                        }
                        throw ne;
                    }
                    throw ((MorphiumDriverNetworkException) new MorphiumDriverNetworkException("Connection error: " + e.getMessage(), e)
                            .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY));
                }
                return null;
            }
        }
    }

    @Override
    public void close() {
        running = false;
        connected = false;
        authenticated = false;
        // a closed connection can no longer deliver stale replies - the poison is gone
        pendingReplies.clear();

        if (in != null) {
            try {
                in.close();
            } catch (IOException e) {
                //swallow
            }
        }

        if (out != null) {
            try {
                out.close();
            } catch (IOException e) {
                //swallow
            }
        }

        if (s != null) {
            try {
                s.close();
            } catch (IOException e) {
                //swallow
            }
        }

        in = null;
        out = null;
        s = null;
        driver.closeConnection(this);
    }

    // @Override
    // public void release() {
    //     driver.releaseConnection(this);
    // }


    // @Override
    // public OpMsg getReplyFor(int msgid, long timeout) throws MorphiumDriverException {
    //     long start = System.currentTimeMillis();
    //     while (!incoming.containsKey(msgid)) {
    //         if (lastRead == 0) {
    //             log.error(this+": never read?");
    //         } else if (System.currentTimeMillis() - LastRead > 1000) {
    //             log.error(this+": No reader thread?");
    //         }
    //         try {
    //             synchronized (incoming) {
    //                 incoming.wait(timeout);
    //             }
    //         } catch (InterruptedException e) {
    //             //throw new RuntimeException("Interrupted", e);
    //             //swallow
    //         }
    //
    //         if (!running) {
    //             return null;
    //         }
    //
    //         if (System.currentTimeMillis() - start > 2 * timeout) {
    //             close();
    //             throw new MorphiumDriverException("server did not answer in time: " + timeout + "ms");
    //         }
    //     }
    //
    //     synchronized (incomingTimes) {
    //         incomingTimes.remove(msgid);
    //     }
    //
    //     if (!incoming.containsKey(msgid)) {
    //         log.warn("Did not get reply within " + timeout + "ms");
    //     }
    //
    //     stats.get(REPLY_PROCESSED).incrementAndGet();
    //     return incoming.remove(msgid);
    // }
    //
    public synchronized void sendQuery(OpMsg q) throws MorphiumDriverException {
        if (driver.getTransactionContext() != null) {
            q.getFirstDoc().put("lsid", Doc.of("id", driver.getTransactionContext().getLsid()));
            q.getFirstDoc().put("txnNumber", driver.getTransactionContext().getTxnNumber());

            if (!driver.getTransactionContext().isStarted()) {
                q.getFirstDoc().put("startTransaction", true);

                // the commit has to go to the node the statements ran on
                if (driver.getTransactionContext() instanceof MorphiumTransactionContextImpl ctx && getConnectedToHost() != null) {
                    ctx.setHost(getConnectedToHost() + ":" + getConnectedToPort());
                }

                driver.getTransactionContext().setStarted(true);
            }

            q.getFirstDoc().putIfAbsent("autocommit", driver.getTransactionContext().getAutoCommit());

            // only the end of a transaction has a write concern, mongod refuses one on a statement
            if (!q.getFirstDoc().containsKey("commitTransaction") && !q.getFirstDoc().containsKey("abortTransaction")) {
                q.getFirstDoc().remove("writeConcern");
            }
        }

        try {
            //q.setFlags(4); //slave ok
            if (out == null) {
                close(); //should be already
                // #293: no socket at all - nothing was sent, this is a CONNECT failure
                throw ((MorphiumDriverException) new MorphiumDriverException("closed")
                        .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.CONNECT));
            }

            stats.get(MSG_SENT).incrementAndGet();

            byte[] data = null;

            if (compressor != OpCompressed.COMPRESSOR_NOOP && q.getFirstDoc() != null && !q.getFirstDoc().isEmpty()
                    && Compressors.mayBeCompressed(q.getFirstDoc().keySet().iterator().next())) {
                // #504: the OP_MSG checksum must not survive the OP_COMPRESSED wrap (the compressedMessage excludes the header a
                // header-covering crc32c covers, and the receiver would have nothing to verify against). The other flags stay.
                q.setFlags(q.getFlags() & ~OpMsg.CHECKSUM_PRESENT);
                data = q.getPayload();
            }

            // a message above what the receiver unpacks goes as it is
            if (data != null && data.length <= Compressors.MAX_UNCOMPRESSED_SIZE) {
                var opc = new OpCompressed();
                opc.setOriginalOpCode(OpMsg.OP_CODE);
                opc.setCompressorId(compressor);
                opc.setCompressedMessage(data);
                opc.setSize(data.length + 4);
                // per spec the OP_COMPRESSED header carries the requestID of the original
                // message - a fresh id would make the server reply to an id nobody waits for
                opc.setMessageId(q.getMessageId());
                opc.setUncompressedSize(data.length);
                out.write(opc.bytes());
            } else {
                out.write(q.bytes());
            }

            out.flush();

            // moreToCome on a REQUEST = fire-and-forget (w:0), the server sends no reply
            if ((q.getFlags() & OpMsg.MORE_TO_COME) == 0) {
                Map<String, Object> doc = q.getFirstDoc();
                pendingReplies.put(q.getMessageId(),
                                   new PendingReply(doc == null || doc.isEmpty() ? "?" : doc.keySet().iterator().next(),
                                                    writeConcernWaitMs(doc)));
            }
        } catch (MorphiumDriverException e) {
            close();
            // #293: the write to the socket failed - the server may never have seen the request
            if (e.getFailurePhase() == null) {
                e.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING);
            }
            throw (e);
        } catch (Exception e) {
            close();
            // #293: phase tagging before the wrapping below, so the classifier sees SENDING
            if (e instanceof MorphiumDriverNetworkException ne) {
                if (ne.getFailurePhase() == null) {
                    ne.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING);
                }
                throw ne;
            }
            if (e.getCause() instanceof MorphiumDriverNetworkException ne) {
                if (ne.getFailurePhase() == null) {
                    ne.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING);
                }
                throw ne;
            }
            if (e instanceof java.io.IOException) {
                throw ((MorphiumDriverNetworkException) new MorphiumDriverNetworkException("Error sending Request: " + e.getMessage(), e)
                        .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING));
            }
            throw ((MorphiumDriverException) new MorphiumDriverException("Error sending Request: ", e)
                    .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.SENDING));
        }
    }

    /**
     * True while a sent request's reply has not been read yet. Such a connection is
     * poisoned for reuse (the next borrower would read its predecessor's answer) -
     * {@code PooledDriver.releaseConnection} closes it instead of pooling it.
     */
    @Override
    public boolean hasPendingReplies() {
        return !pendingReplies.isEmpty();
    }

    /** The pending requestId->command entries, for the close-instead-of-pool log line. */
    public String pendingReplySummary() {
        return pendingReplies.toString();
    }

    /**
     * True when every pending reply belongs to a getMore - the expected shape of a
     * tailable/awaitData teardown: stopping to tail structurally means walking away from
     * an in-flight getMore the server is still holding open, there is nothing to fix.
     * Anything else pending means a caller abandoned a reply it should have read.
     */
    public boolean pendingRepliesAreOnlyGetMore() {
        return !pendingReplies.isEmpty() && pendingReplies.values().stream().allMatch(p -> "getMore".equals(p.command()));
    }

    public synchronized OpMsg sendAndWaitForReply(OpMsg q) throws MorphiumDriverException {
        return sendAndWaitForReply(q, driver.getMaxWaitTime());
    }

    public synchronized OpMsg sendAndWaitForReply(OpMsg q, int timeout) throws MorphiumDriverException {
        sendQuery(q);
        return readReplyFor(q.getMessageId(), timeout);
    }

    /**
     * Reads the next message and verifies it actually answers the given request.
     * If the reply's responseTo does not match, this connection's stream is out of sync
     * (a reply was left unread by an earlier aborted/timed-out request) - every subsequent
     * caller would receive its predecessor's answer (seen in prod as "cursor id not found"
     * on fresh finds, 2026-07-11/12). The connection is poisoned: close it and throw a
     * retriable network exception so callers retry on a fresh connection.
     */
    private OpMsg readReplyFor(int requestId, int timeout) throws MorphiumDriverException {
        OpMsg reply = readNextMessage(timeout);

        if (reply == null) {
            // No reply for OUR request. Two causes, one meaning: this connection cannot serve
            // the request any more. Either the peer closed it at a message boundary - typically
            // a connection that sat idle in the pool until the server dropped it (its own pool
            // expiry, a restart, a load balancer's idle timeout) - or the reply missed the
            // caller's deadline. readNextMessage() has already closed the socket in both cases;
            // returning null used to leak "no answer" up as an NPE in the command wrappers or
            // as a silently empty result set on reads, so throw a retryable network error here
            // instead: every caller can retry the request on a fresh connection.
            // #293: the request went out, no reply came back - the outcome is unknown
            throw ((MorphiumDriverNoReplyException) new MorphiumDriverNoReplyException("No reply from " + connectedTo + ":" + connectedToPort
                    + " (local port " + getSourcePort() + ") for request " + requestId
                    + " - connection closed by peer or reply timed out")
                    .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY));
        }

        if (reply.getResponseTo() != requestId) {
            // lastReadReplyOrigin names the command whose caller abandoned this reply without
            // closing the connection - the actual bug to hunt, this here is only the backstop
            log.error("Connection to {} out of sync: expected reply to request {}, got reply to {} "
                      + "(abandoned by command '{}') - closing connection",
                      connectedTo, requestId, reply.getResponseTo(), lastReadReplyOrigin);
            close();
            throw ((MorphiumDriverNetworkException) new MorphiumDriverNetworkException("Connection out of sync: expected reply to request "
                    + requestId + ", got reply to " + reply.getResponseTo())
                    .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY));
        }

        return reply;
    }

    /**
     * How long the server may hold back the reply to this command because of its write concern:
     * {@code wtimeout}, or 0 when the server does not wait for other members (w as a number up to 1).
     * A missing w counts as waiting, the server then applies its default, usually majority.
     */
    private static long writeConcernWaitMs(Map<String, Object> command) {
        if (command == null || !(command.get("writeConcern") instanceof Map<?, ?> wc)
                || !(wc.get("wtimeout") instanceof Number wtimeout) || wtimeout.longValue() <= 0) {
            return 0;
        }

        if (wc.get("w") instanceof Number w && w.intValue() <= 1) {
            return 0;
        }

        return wtimeout.longValue();
    }

    /**
     * Read timeout for the reply to a sent request: {@code maxWaitTime}, plus the {@code wtimeout} the
     * server may spend on the request's write concern (#596). A maxWaitTime without limit stays so.
     * Has to be asked before the reply is read, reading it forgets the request. package-private for testing.
     */
    int replyTimeoutFor(int requestId) {
        int maxWait = driver.getMaxWaitTime();
        PendingReply pending = pendingReplies.get(requestId);

        if (maxWait <= 0 || pending == null) {
            return maxWait;
        }

        // capped before adding, a huge wtimeout must not overflow
        return (int) Math.min(Integer.MAX_VALUE, maxWait + Math.min(pending.extraWaitMs(), Integer.MAX_VALUE));
    }

    @Override
    public Map<String, Object> readSingleAnswer(int id) throws MorphiumDriverException {
        OpMsg reply = readReplyFor(id, replyTimeoutFor(id));

        if (reply.hasCursor()) {
            return getSingleDocAndKillCursor(reply);
        }

        Map<String, Object> doc = reply.getFirstDoc();

        if (doc == null) {
            // a reply without any document cannot be an answer to the command we sent
            close();
            // #293: the request went out and no usable answer came back - outcome unknown
            throw ((MorphiumDriverNoReplyException) new MorphiumDriverNoReplyException("Empty reply from " + connectedTo + " for request " + id)
                    .setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.AWAITING_REPLY));
        }

        Object okObj = doc.get("ok");
        CommandStatus status = CommandStatus.of(okObj);

        if (status == CommandStatus.UNKNOWN) {
            if (okObj == null) {
                // Every command reply carries "ok" - a document without it is not a command reply
                // we know how to judge. Hand it up as-is (a throw here would turn an unknown reply
                // shape into a hard failure), but say so: silently treating it as success used to
                // hide exactly this kind of protocol surprise.
                log.warn("Reply from {} for request {} carries no 'ok' field - treating as success, keys: {}",
                         connectedTo, id, doc.keySet());
            } else {
                log.warn("Reply from {} for request {} has a non-numeric 'ok' ({}) - treating as success",
                         connectedTo, id, okObj.getClass().getSimpleName());
            }
        }

        if (status == CommandStatus.FAILURE) {
            String errmsg = (String) doc.get("errmsg");
            Object codeObj = doc.get("code");
            int code = codeObj instanceof Number ? ((Number) codeObj).intValue() : -1;
            String formattedMsg = "Error: " + code + " - " + errmsg;

            // BSON document size limit: 10334 (legacy) or 17280 (newer storage path) — both mean
            // the single document exceeded MongoDB's hard 16 MB BSON limit. Surface as a
            // dedicated subtype so callers can catch it without parsing error strings.
            if (code == 10334 || code == 17280
                    || (errmsg != null && errmsg.contains("BSONObj size"))) {
                var ex = new MorphiumDocumentTooLargeException(formattedMsg);
                ex.setMongoCode(codeObj);
                ex.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.POST_REPLY);
                ex.setErrorLabels(errorLabelsOf(doc));
                throw ex;
            }

            var ex = new MorphiumDriverException(formattedMsg);
            ex.setMongoCode(codeObj);
            // #293: POST_REPLY - a server answer, not a transport problem; its labels are kept
            ex.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.POST_REPLY);
            ex.setErrorLabels(errorLabelsOf(doc));
            throw ex;
        }

        return doc;
    }

    /** #293: the reply's {@code errorLabels}, when it carries any ({@code null} otherwise). */
    private static java.util.List<String> errorLabelsOf(Map<String, Object> doc) {
        if (doc.get("errorLabels") instanceof java.util.List<?> l && !l.isEmpty()) {
            java.util.List<String> labels = new java.util.ArrayList<>(l.size());
            for (Object o : l) {
                labels.add(String.valueOf(o));
            }
            return labels;
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    @Override
    public synchronized int sendCommand(MongoCommand cmd) throws MorphiumDriverException {
        OpMsg q = new OpMsg();
        q.setMessageId(msgId.incrementAndGet());
        q.setFirstDoc(Doc.of(cmd.asMap()));
        sendQuery(q);
        return q.getMessageId();
    }

    @Override
    public int getSourcePort() {
        if (s != null) {
            // Update cache while socket is available
            cachedSourcePort = s.getLocalPort();
        }
        // Return cached value (works even after socket is closed)
        return cachedSourcePort;
    }

    @Override
    public void watch(WatchCommand command) throws MorphiumDriverException {
        int maxWait = command.getMaxTimeMS();

        if (command.getDb() == null) {
            command.setDb("1");    //watch all dbs!
        }

        if (command.getMaxTimeMS() == null || command.getMaxTimeMS() <= 0) {
            maxWait = driver.getReadTimeout();
        }

        // Track the last resume token to use when restarting the watch
        // This prevents duplicate events when the watch restarts due to timeout or cursor exhaustion
        @SuppressWarnings("unchecked")
        final Map<String, Object>[] lastResumeToken = new Map[]{null};

        OpMsg startMsg = new OpMsg();
        int batchSize = command.getBatchSize() == null ? driver.getDefaultBatchSize() : command.getBatchSize();
        startMsg.setMessageId(msgId.incrementAndGet());
        startMsg.setFirstDoc(command.asMap());
        long start = System.currentTimeMillis();
        sendQuery(startMsg);
        OpMsg msg = startMsg;
        command.setMetaData("server", getConnectedTo());
        long docsProcessed = 0;
        boolean registrationCallbackCalled = false;

        long watchIterations = 0;
        // #383: in-place restarts in a row without a getMore reply that proved the stream alive;
        // the aggregate answer itself is no such proof - an exhausted-on-arrival stream answers
        // it ok:1 with a cursor id and dies on the first getMore
        int restartsInARow = 0;
        boolean firstReplyAfterStart = true;
        // #412 (staleness/quiet-cluster): an idle watch must not be declared stale, but a
        // kill/restart livelock must keep its 30s staleness backstop. Track how long the
        // current watch instance has been stable (no restart); the empty-batch heartbeat
        // (onIdleBatch) only refreshes the consumer's staleness timer once the watch has been
        // continuously stable for STABLE_WATCH_HEARTBEAT_GRACE_MS. A quiet cluster's watch is
        // stable for minutes; a livelock restarts every ~100ms and never reaches the grace.
        long lastWatchRestartAt = System.currentTimeMillis();
        try {
            while (true) {
                watchIterations++;
                OpMsg reply = null;

                try {
                    // The server answers a getMore within maxTimeMS (empty batch on no events).
                    // Waiting only maxWait client-side loses the race against network/processing
                    // time: the client hits its deadline just before the reply arrives, "restarts"
                    // the stream in place and thereby (a) leaks the previous server-side cursor
                    // (seen as hundreds of idle $changeStream cursors in prod) and (b) leaves the
                    // late reply unread in the stream - desyncing every following read (Error 43
                    // on unrelated queries, planner stall 2026-07-11/12). Grant a grace period.
                    reply = readNextMessage(maxWait + WATCH_READ_GRACE_MS);
                } catch (MorphiumDriverException e) {
                    if (e.getMessage().contains("server did not answer in time: ") || e.getMessage().contains("Read timed out")) {
                        log.debug("WATCH: timeout, resending query");
                        msg.setMessageId(msgId.incrementAndGet());
                        sendQuery(msg);
                        continue;
                    }
                    throw (e);
                }

                //log.info("got answer for watch!");

                // Handle null reply (no answer within maxTimeMS + grace)
                // Check isContinued() to allow caller to detect staleness and decide to stop
                if (reply == null) {
                    log.debug("Got null as reply - checking if should continue");
                    if (!command.getCb().isContinued()) {
                        log.debug("Callback indicates stop - exiting watch loop");
                        break;
                    }

                    // No reply although the server must answer within maxTimeMS: this connection
                    // is suspect - a late reply may still be in flight. Restarting the stream on
                    // the same connection would desync the reply stream and leak the server-side
                    // cursor. Close and let the caller (ChangeStreamMonitor) resume on a fresh
                    // connection using its tracked resume token.
                    if (lastResumeToken[0] != null) {
                        command.setResumeAfter(lastResumeToken[0]);
                    }
                    log.warn("watch: no reply within maxTimeMS+{}ms grace on {} - closing connection, caller should resume", WATCH_READ_GRACE_MS, connectedTo);
                    close();
                    throw new MorphiumDriverNetworkException("watch: no reply within maxTimeMS + grace - connection closed, resume on a fresh connection");
                }

                // liveness heartbeat: the server answers a getMore within maxTimeMS even without
                // events - a fresh stamp means the stream is provably alive and in sync
                command.setLastReplyAt(System.currentTimeMillis());

                checkForError(reply);

                @SuppressWarnings("unchecked")
                Map<String, Object> cursor = (Map<String, Object>) reply.getFirstDoc().get("cursor");

                if (cursor == null) {
                    throw new MorphiumDriverException("Could not watch - cursor is null");
                }

                // log.debug("CursorID:" + cursor.get("id").toString());
                long cursorId = Long.parseLong(cursor.get("id").toString());
                command.setMetaData("cursor", cursorId);

                if (cursorId != 0) {
                    if (firstReplyAfterStart) {
                        firstReplyAfterStart = false;
                    } else {
                        // a getMore answered with a live cursor: the stream survived its start
                        restartsInARow = 0;
                    }
                }

                // PoppyDB-specific, best-effort: some servers (PoppyDB primaries) piggyback their
                // current change-stream sequence on the initial aggregate response, following the
                // same convention as the "poppyResumeSequence" resumeAfter marker. A real MongoDB
                // server never sends this field, so it is simply absent there. Stash it as generic
                // command metadata (same mechanism as "cursor"/"server" above) so callers with access
                // to this command instance - e.g. a registrationCallback - can read the primary's
                // sequence at the exact moment the watch was established, without widening the
                // registrationCallback's Runnable signature.
                Object primarySequence = reply.getFirstDoc().get("poppyPrimarySequence");
                if (primarySequence != null) {
                    command.setMetaData("poppyPrimarySequence", primarySequence);
                }

                // Call registration callback once the watch cursor is established
                // This signals to ChangeStreamMonitor that the watch is ready to receive events
                if (!registrationCallbackCalled && command.getRegistrationCallback() != null) {
                    registrationCallbackCalled = true;
                    try {
                        command.getRegistrationCallback().run();
                    } catch (Exception e) {
                        log.warn("Registration callback failed: {}", e.getMessage());
                    }
                }

                @SuppressWarnings("unchecked")
                List<Map<String, Object >> result = (List<Map<String, Object >> ) cursor.get("firstBatch");

                if (result == null) {
                    @SuppressWarnings("unchecked")
                    List<Map<String, Object >> nextBatchResult = (List<Map<String, Object >>) cursor.get("nextBatch");
                    result = nextBatchResult;
                }
                // Track whether we should exit after processing events
                boolean shouldExit = false;
                if (result != null && !result.isEmpty()) {
                    // demoted to debug (#264): one line per watch batch is production log spam
                    // log.debug("WATCH: received batch of {} events for coll={} (iter={})", result.size(), command.getColl(), watchIterations);
                    for (Map<String, Object> o : result) {
                        // Capture resume token from each event (_id is the resume token in change streams)
                        @SuppressWarnings("unchecked")
                        Map<String, Object> eventResumeToken = (Map<String, Object>) o.get("_id");
                        if (eventResumeToken != null) {
                            lastResumeToken[0] = eventResumeToken;
                        }
                        long cbStart = System.currentTimeMillis();
                        command.getCb().incomingData(o, System.currentTimeMillis() - start);
                        long cbDur = System.currentTimeMillis() - cbStart;
                        if (cbDur > 100) {
                            log.warn("WATCH: callback took {}ms for coll={}", cbDur, command.getColl());
                        }
                        docsProcessed++;
                        // Check isContinued() after EACH event, matching InMemoryDriver behavior
                        // This ensures we stop immediately when callback returns false
                        if (!command.getCb().isContinued()) {
                            // log.debug("WATCH: isContinued returned false, will exit - coll={}", command.getColl());
                            shouldExit = true;
                            break;
                        }
                    }
                }

                // The server sends postBatchResumeToken with EVERY reply, including empty batches.
                // It is the only token a consumer has while no events flow - exactly the situation
                // in which a dying watch would otherwise restart at "now" and lose the gap. Only
                // adopt it for fully processed batches (shouldExit means we broke out mid-batch,
                // the token would skip the events we did not deliver).
                if (!shouldExit) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> postBatchResumeToken = (Map<String, Object>) cursor.get("postBatchResumeToken");

                    if (postBatchResumeToken != null) {
                        lastResumeToken[0] = postBatchResumeToken;
                    }
                }

                // Empty-batch liveness heartbeat: a getMore answered with no events is still a
                // server reply - the stream is alive and in sync, just idle. Deliver this fact to
                // the callback so consumers can refresh their staleness timer without waiting for
                // a real event (which on a quiet cluster may never come). Deliberately gated on a
                // STABLE watch instance (STABLE_WATCH_HEARTBEAT_GRACE_MS since the last restart):
                // a quiet cluster's watch is stable for minutes and this keeps it alive, while a
                // kill/restart livelock (ReplicationDeadWatchGateTest) restarts every ~100ms and
                // never reaches the grace - so its 30s staleness backstop still fires and ends
                // the livelock. A blocked reader inside incomingData never reaches here either,
                // so byte-budget backpressure is still correctly declared stale.
                if ((result == null || result.isEmpty())
                        && System.currentTimeMillis() - lastWatchRestartAt >= STABLE_WATCH_HEARTBEAT_GRACE_MS) {
                    command.getCb().onIdleBatch();
                }

                if (shouldExit || !command.getCb().isContinued()) {
                    log.debug("WATCH: exiting loop - shouldExit={}, isContinued={}", shouldExit, command.getCb().isContinued());
                    String coll = command.getColl();

                    if (coll == null) {
                        coll = "1";
                    }

                    killCursors(command.getDb(), coll, cursorId);
                    command.setMetaData("duration", System.currentTimeMillis() - start);
                    break;
                }
                if (cursorId != 0) {
                    msg = new OpMsg();
                    msg.setMessageId(msgId.incrementAndGet());
                    String[] ns = cursor.get("ns").toString().split("\\.");
                    var db = ns[0];
                    String col = cursor.get("ns").toString();

                    if (ns[0].length() + 1 < cursor.get("ns").toString().length()) {
                        col = ((String)cursor.get("ns")).substring(ns[0].length() + 1);
                    }

                    // if (ns.length > 2) {
                    //     for (int i = 2; i < ns.length; i++) {
                    //         col = col + "." + ns[i];
                    //     }
                    // }
                    Doc doc = new Doc();
                    doc.put("getMore", cursorId);
                    doc.put("collection", col);
                    doc.put("batchSize", batchSize);
                    doc.put("maxTimeMS", maxWait);
                    doc.put("$db", db);
                    msg.setFirstDoc(doc);
                    sendQuery(msg);
                } else {
                    long backoff = watchRestartBackoffMs(restartsInARow);

                    if (backoff > 0) {
                        log.warn("WATCH: stream on {} ended right after its registration ({} restarts in a row) - restarting in {}ms",
                                 command.getColl(), restartsInARow, backoff);

                        try {
                            Thread.sleep(backoff);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    } else {
                        log.debug("WATCH: cursor exhausted, restarting");
                    }

                    restartsInARow++;
                    firstReplyAfterStart = true;
                    // A restart resets the stable-watch clock: onIdleBatch must not refresh the
                    // staleness timer until this new instance has been stable for the grace.
                    lastWatchRestartAt = System.currentTimeMillis();
                    // Use resume token if available to prevent duplicate events
                    if (lastResumeToken[0] != null) {
                        command.setResumeAfter(lastResumeToken[0]);
                        startMsg.setFirstDoc(command.asMap());
                        log.debug("Resuming from token after cursor exhausted");
                    }
                    msg = startMsg;
                    msg.setMessageId(msgId.incrementAndGet());
                    sendQuery(msg);
                }
            }
        } finally {
            // Publish the freshest resume token on EVERY exit - normal stop, grace timeout or
            // network death. Without this, a consumer that never received an event has no token
            // at all and its restart begins at "now", silently dropping everything written
            // while the watch was down.
            if (lastResumeToken[0] != null) {
                command.setResumeAfter(lastResumeToken[0]);
            }
        }
    }

    /**
     * How long to wait before the n-th in-place restart in a row (#383): 0 for the first one,
     * then MIN doubling up to MAX, with jitter (half the step fixed, half random) so that clients
     * hit by the same failover do not re-register in lockstep. package-private for testing.
     */
    static long watchRestartBackoffMs(int restartsInARow) {
        if (restartsInARow <= 0) {
            return 0;
        }

        long step = WATCH_RESTART_BACKOFF_MIN_MS << Math.min(restartsInARow - 1, 20);
        step = Math.min(step, WATCH_RESTART_BACKOFF_MAX_MS);
        long half = step / 2;
        return half + java.util.concurrent.ThreadLocalRandom.current().nextLong(half + 1);
    }

    @Override
    public List<Map<String, Object >> readAnswerFor(int queryId) throws MorphiumDriverException {
        return readAnswerFor(getAnswerFor(queryId, driver.getDefaultBatchSize()));
        //return readBatches(queryId, driver.getDefaultBatchSize());
    }

    @Override
    public MorphiumCursor getAnswerFor(int queryId, int batchSize) throws MorphiumDriverException {
        OpMsg reply = readReplyFor(queryId, driver.getMaxWaitTime());
        checkForError(reply);

        if (reply.hasCursor()) {
            return new SingleMongoConnectionCursor(this, batchSize, true, reply).setServer(connectedTo);
        }

        Map<String, Object> doc = reply.getFirstDoc();

        if (doc == null) {
            // no document at all - not "an empty batch". Returning an empty cursor here used to
            // end a result set silently, which is indistinguishable from "no more documents".
            close();
            throw new MorphiumDriverNoReplyException("Empty reply from " + connectedTo + " for request " + queryId);
        }

        if (doc.containsKey("results")) {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> results = (List<Map<String, Object>>) doc.get("results");
            return new SingleBatchCursor(results);
        }

        return new SingleElementCursor(doc);
    }

    private void checkForError(OpMsg msg) throws MorphiumDriverException {
        if (msg == null || msg.getFirstDoc() == null) {
            return;
        }

        Map<String, Object> doc = msg.getFirstDoc();
        CommandStatus status = CommandStatus.of(doc);

        if (status == CommandStatus.FAILURE) {
            Object codeObj = doc.get("code");
            int code = codeObj instanceof Number ? ((Number) codeObj).intValue() : -1;
            String errmsg = "Error: " + codeObj + " - " + doc.get("errmsg");

            var ex = new MorphiumDriverException(errmsg);
            ex.setMongoCode(codeObj);
            // #293: POST_REPLY - the transport was fine, the server answered with this error
            ex.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.POST_REPLY);
            ex.setErrorLabels(errorLabelsOf(doc));
            throw ex;
        }

        // OK, or a reply whose "ok" we cannot judge (no field / not a number): the payload is what
        // the caller came for, and a literal equals(1.0) here used to report an int32 ok:1 as a
        // bogus failure. Deliberately no per-reply WARN - this runs on every read, and a backend
        // that encodes ok differently would flood the log; the single-answer path warns instead.
    }

    @Override
    public List<Map<String, Object >> readAnswerFor(MorphiumCursor crs) throws MorphiumDriverException {
        List<Map<String, Object >> ret = new ArrayList<>();

        while (crs.hasNext()) {
            ret.addAll(crs.getBatch());
            crs.ahead(crs.getBatch().size());
        }

        return ret;
    }

    private Map<String, Object> getSingleDocAndKillCursor(OpMsg msg) throws MorphiumDriverException {
        if (!msg.hasCursor()) {
        return null;
    }

    if (!(msg.getFirstDoc().get("cursor") instanceof Map)) {
            log.error("Cursor has wrong type: {}", msg.getFirstDoc().get("cursor").getClass().getName());
            return null;
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> cursor = (Map<String, Object>) msg.getFirstDoc().get("cursor");
        Map<String, Object> ret = null;

        if (cursor.containsKey("firstBatch")) {
        @SuppressWarnings("unchecked")
            List<Map<String, Object >> lst = (List<Map<String, Object >> ) cursor.get("firstBatch");

            if (lst != null && !lst.isEmpty()) {
                ret = lst.get(0);
            }
        } else {
            @SuppressWarnings("unchecked")
            List<Map<String, Object >> lst = (List<Map<String, Object >> ) cursor.get("nextBatch");

            if (lst != null && !lst.isEmpty()) {
                ret = lst.get(0);
            }
        }

        String[] namespace = cursor.get("ns").toString().split("\\.");
            killCursors(namespace[0], namespace[1], (Long) cursor.get("id"));
                    return ret;
                }

}
