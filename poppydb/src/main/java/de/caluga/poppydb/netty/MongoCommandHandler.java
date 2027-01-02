package de.caluga.poppydb.netty;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.AttributeKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.LogRedaction;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.bson.BsonNestingException;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.inmem.CollationRules;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.inmem.RetryableWriteLedger;
import de.caluga.morphium.driver.inmem.JsCommandScope;
import de.caluga.morphium.driver.inmem.NamespaceRules;
import de.caluga.poppydb.PrimaryHandover;
import de.caluga.poppydb.ReplicationCoordinator;
import de.caluga.poppydb.WriteConcernWaitStats;
import de.caluga.poppydb.auth.AuthenticatedUser;
import de.caluga.poppydb.auth.BuiltInRole;
import de.caluga.poppydb.auth.CommandAuthorizer;
import de.caluga.poppydb.auth.Grant;
import de.caluga.poppydb.auth.ResolvedRights;
import de.caluga.poppydb.auth.RoleLookup;
import de.caluga.poppydb.election.*;
import de.caluga.poppydb.messaging.MessagingCollectionInfo;
import de.caluga.poppydb.messaging.MessagingOptimizer;
import de.caluga.morphium.driver.wire.HelloResult;
import de.caluga.morphium.driver.wireprotocol.*;

import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.HexFormat;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Netty handler for processing MongoDB commands.
 * This is the async equivalent of PoppyDB.incoming().
 */
public class MongoCommandHandler extends ChannelInboundHandlerAdapter {

    private static final Logger log = LoggerFactory.getLogger(MongoCommandHandler.class);

    // Command processing, including the insert/find/update/delete fast paths, runs synchronously
    // on the Netty event loop. A slow command therefore blocks every other connection on the same
    // event loop; moving data commands onto a worker pool (with per-channel response ordering) is
    // a known, deliberate open point, not an oversight. The write-concern wait no longer needs
    // such a pool: it registers a waiter with the replication coordinator (see postWrite), which
    // costs no thread at all.

    // Channel attributes for per-connection state

    // -- replication flow control: write parking (spec 3.4/3.5) --
    // The user-data write commands a current primary may hold back while the gate is engaged.
    // Everything else - reads, admin/cluster commands, the replication commands of the
    // secondaries themselves (reportProgress and friends), hello/heartbeat, election - runs
    // without ever being parked.
    private static final Set<String> GATED_WRITE_COMMANDS = Set.of(
            "insert", "update", "delete", "findandmodify", "bulkwrite");

    // Per-connection parked FIFO and its lookups: the channel maps to the queue, the handler
    // instance and its context (used by the event-loop drains that run outside channelRead).
    private static final AttributeKey<java.util.ArrayDeque<ParkedCommand>> PARKED_WRITES_KEY =
            AttributeKey.valueOf("poppyParkedWrites");
    private static final AttributeKey<MongoCommandHandler> PARKED_WRITES_HANDLER_KEY =
            AttributeKey.valueOf("poppyParkedWritesHandler");
    private static final AttributeKey<ChannelHandlerContext> PARKED_WRITES_CTX_KEY =
            AttributeKey.valueOf("poppyParkedWritesCtx");

    /** The gate's parking token: the channel whose writer is waiting. */
    private static record ParkToken(Channel channel) {}

    /** One command waiting in a connection's FIFO; parkedAtMs anchors its max-wait to the
     *  FIRST park (spec 3.4 step 5: re-parking never restarts it). */
    private static record ParkedCommand(Map<String, Object> doc, String cmd, int requestId, long parkedAtMs) {}

    /** #568: the repetition of a retryable write whose first execution is still running. It is the head of the connection's queue, outside of the FIFO. */
    private static final class LedgerWait {
        private final ParkedCommand command;
        private ScheduledFuture<?> timeout;

        private LedgerWait(ParkedCommand command) {
            this.command = command;
        }
    }

    private static final AttributeKey<LedgerWait> LEDGER_WAIT_KEY = AttributeKey.valueOf("poppyLedgerWait");

    // #715: null where the handler is used without a PoppyDB
    private PrimaryHandover handover;
    private static final int MAX_CATCH_UP_SECS = 60;


    private static final Set<String> WRITE_COMMANDS = Set.of(
            "insert", "update", "delete", "findandmodify",
            "createindexes", "create", "drop", "dropindexes", "dropdatabase", "renamecollection", "bulkwrite", "collmod",
            "createuser", "updateuser", "dropuser",
            "createrole", "updaterole", "droprole", "grantrolestouser", "revokerolesfromuser"
    );

    // Control-plane / handshake / session / election commands that are handled with their
    // own explicit switch case and must NOT go through the data-command middleware
    // (preDispatch). Everything not listed here is treated as a data command: it runs the
    // shared primary/readPreference/transaction checks before dispatch, whether it takes the
    // fast path or the generic path. Keep this in sync with the non-data cases in
    // processOpMsg's switch (all lower-cased).
    // Commands a connection may run BEFORE authenticating when --auth is enabled: the
    // handshake, the SASL conversation itself, logout and basic health probes - mirroring
    // mongod's pre-auth allowance.
    private static final Set<String> PRE_AUTH_COMMANDS = Set.of(
            "hello", "ismaster", "saslstart", "saslcontinue", "logout",
            "ping", "buildinfo",
            // mongod allows these unauthenticated too (connectionStatus then reports no users)
            "whatsmyuri", "connectionstatus");

    private final NamespaceRules.Lookup namespaceLookup = new NamespaceRules.Lookup() {
        @Override
        public boolean databaseExists(String db) {
            return driver.exists(db);
        }

        @Override
        public boolean collectionExists(String db, String coll) {
            return driver.exists(db, coll);
        }
    };

    // Auth enforcement state - one handler instance per channel, so these fields ARE the
    // per-connection authentication state. Enforcement is strictly opt-in via setAuthRequired.
    private volatile boolean authRequired = false;
    private volatile AuthenticatedUser authenticatedUser = null;
    // #568: how long a repetition waits for the first execution of its write
    private volatile long retryableWaitMillis = RetryableWriteLedger.DEFAULT_WAIT_MILLIS;
    // pending SASL conversations of this connection, by conversationId: a saslContinue promotes
    // only the (db, name) that the saslStart of THAT conversation announced
    private final Map<Integer, AuthenticatedUser> pendingAuthConversations = new ConcurrentHashMap<>();
    // name of the connection's configured --rootUser; null means the node has no cluster identity
    private volatile String rootUser = null;
    // --authorization switch (#506 package B): cursor ownership; package C wires the role check
    private volatile boolean authorizationEnabled = true;
    // per-server role lookup (admin.system.users); null leaves the roles unknown
    private volatile RoleLookup roleLookup = null;
    private final CommandAuthorizer authorizer = new CommandAuthorizer();
    private volatile Set<String> knownCommandsCache = null;
    private volatile java.util.function.LongSupplier warningClock = System::currentTimeMillis;
    private final ConcurrentHashMap<String, Long> deniedWarningAt = new ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicLong deniedWarningCount =
            new java.util.concurrent.atomic.AtomicLong();
    // per-server cursor ownership; the handler gets its own when nothing is injected
    private volatile CursorOwners cursorOwners = new CursorOwners();
    // the transactions of the server, shared by all connections; the handler gets its own when nothing is injected
    private volatile TransactionRegistry transactions;
    // the transaction statement this connection is executing, on its event loop
    private TransactionStatement statement;

    private static final class TransactionStatement {
        private final int requestId;
        private final TransactionRegistry.Session session;
        private boolean failed;

        private TransactionStatement(int requestId, TransactionRegistry.Session session) {
            this.requestId = requestId;
            this.session = session;
        }
    }
    // Effective startup options snapshot backing getCmdLineOpts (#511); null on the embedded path.
    private volatile Map<String, Object> cmdLineOpts = null;

    private static final Set<String> CONTROL_COMMANDS = Set.of(
            "getcmdlineopts", "buildinfo", "ismaster", "hello",
            "getfreemonitoringstatus", "ping",
            "registermessagingcollection", "unregistermessagingsubscriber", "getmessagingstats",
            "listdatabases", "endsessions", "startsession", "refreshsessions", "killsessions",
            "aborttransaction", "committransaction", "getmore", "killcursors",
            "getlog", "getparameter", "replsetprogress",
            "requestvote", "appendentries", "replsetgetstatus", "replsetstepdown", "replsetfreeze",
            // #391: the restore-finding probe runs between members of a LEADERLESS set, and the
            // operator's override is for a node that is not primary by definition
            "poppyrestorestatus", "poppyacceptpartialrestore",
            "currentop", "killop", "listcommands", "hostinfo", "connectionstatus", "whatsmyuri",
            "replsetgetconfig", "serverstatus",
            // read-only diagnostics that MUST work on secondaries: dbHash exists to compare
            // replica-set members, validate checks local data<->index consistency
            "dbhash", "validate",
            // Authentication is control plane: with --auth the election client has to SCRAM
            // against its peers before any leader exists, and since #371 every member with peers
            // starts out refusing data-plane commands (13436). Sending saslStart through that
            // guard deadlocked the bootstrap - nobody could authenticate, so nobody could vote.
            "saslstart", "saslcontinue", "logout",
            // Maintenance has to survive RECOVERING (#356): a re-syncing secondary is exactly the
            // node an operator wants to stop, dump or turn up to DEBUG.
            "shutdown", "dumpnow", "dumpstatus", "setparameter"
    );

    // Commands mongod has and PoppyDB deliberately does not. Answered with CommandNotSupported
    // (115) and the reason, before the data-plane middleware and before the generic path - the
    // generic path would answer CommandNotFound, which for a command every mongod has is
    // misleading, or, worse, whatever the embedded driver happens to make of it (#356).
    private static final Map<String, String> UNSUPPORTED_COMMANDS = Map.of(
            "logrotate", "logRotate is not supported - PoppyDB does not rotate its own log; rotation is Logback's "
                    + "(or logrotate's) job, see the admin handbook",
            "fsync", "fsync is not supported - PoppyDB has no journal to flush; use dumpNow to force a dump",
            "compact", "compact is not supported - an in-memory store has no on-disk fragmentation to compact",
            "profile", "profile is not supported - PoppyDB has no database profiler; use currentOp for live operations",
            "connpoolstats", "connPoolStats is not supported - PoppyDB keeps no outbound connection pools of its own; "
                    + "serverStatus.connections has the inbound gauges",
            "replsetreconfig", "replSetReconfig is not supported - the replica set is configured at startup "
                    + "(--rs-seed/--rs-priorities); replSetGetConfig shows the effective configuration",
            "top", "top is not supported by PoppyDB - per-collection operation counters are not tracked; "
                    + "currentOp shows live operations"
    );

    /**
     * Outcome of the shared pre-dispatch middleware. When {@link #errorResponse} is non-null
     * the caller must send it and stop; otherwise dispatch proceeds.
     */
    // package-private: exercised by SecondaryReadPreferenceTest
    static final class CheckResult {
        static final CheckResult PROCEED = new CheckResult(null);
        final Map<String, Object> errorResponse;

        private CheckResult(Map<String, Object> errorResponse) {
            this.errorResponse = errorResponse;
        }

        static CheckResult reject(Map<String, Object> errorResponse) {
            return new CheckResult(errorResponse);
        }

        boolean rejected() {
            return errorResponse != null;
        }
    }

    // Track cursors created by this channel so we can kill them on disconnect
    private final Set<Long> channelCursors = ConcurrentHashMap.newKeySet();

    /**
     * Default retained-window size, expressed as a multiple of the client's batchSize. A cursor
     * never retains more than {@code MAX_RETAINED_BATCHES × batchSize} documents at once —
     * bounding memory for large finds (e.g. a 1M-doc find with batchSize 100 previously pinned
     * ~1M documents per open cursor; now it pins at most 100 × 100 = 10,000).
     */
    private static final int MAX_RETAINED_BATCHES = 10;

    // Server-side find cursors are owned per PoppyDB instance via findCursorRegistry (see
    // field below) — NOT JVM-static. A JVM-static map/sweeper here would let multiple PoppyDB
    // instances in one test JVM observe each other's cursors (see FindCursorRegistry javadoc).

    private final InMemoryDriver driver;
    private final WatchCursorManager cursorManager;
    // Per-PoppyDB-instance registry of server-side find cursors (and their idle-sweeper). Handed
    // in by PoppyDB at construction time, exactly like cursorManager above — see
    // FindCursorRegistry's javadoc for why this must not be JVM-static.
    private final FindCursorRegistry findCursorRegistry;
    private final MessagingOptimizer messagingOptimizer;
    private final AtomicInteger msgId;
    private final String host;
    private final int port;
    private final String rsName;
    private final List<String> hosts;
    private final boolean primary;
    private final String primaryHost;
    private final int compressorId;
    // Resolved live at call time (see #replicationCoordinator()) rather than captured once at
    // connect time: a connection accepted before a leadership change must still observe a
    // coordinator created (or cleared) by a later election, not the value that existed when
    // the connection's pipeline was built.
    private final Supplier<ReplicationCoordinator> replicationCoordinatorSupplier;
    /** When this handler's process started - feeds the per-member {@code uptime} (#356). */
    private static final long startedAtMs = System.currentTimeMillis();
    private final ElectionManager electionManager;
    // Resolved live per command: true while this node is a secondary (re-)running its initial sync
    // and therefore possibly serving from a half-cleared local database. Such a node is RECOVERING
    // and must reject data-plane traffic. Never captured once — a resync that starts after this
    // connection was accepted must still be observed.
    private final BooleanSupplier secondarySyncingSupplier;

    public MongoCommandHandler(InMemoryDriver driver, WatchCursorManager cursorManager,
                               FindCursorRegistry findCursorRegistry,
                               MessagingOptimizer messagingOptimizer,
                               AtomicInteger msgId, String host, int port, String rsName,
                               List<String> hosts, boolean primary, String primaryHost,
                               int compressorId, Supplier<ReplicationCoordinator> replicationCoordinatorSupplier) {
        this(driver, cursorManager, findCursorRegistry, messagingOptimizer, msgId, host, port, rsName, hosts,
             primary, primaryHost, compressorId, replicationCoordinatorSupplier, null, () -> false);
    }

    public MongoCommandHandler(InMemoryDriver driver, WatchCursorManager cursorManager,
                               FindCursorRegistry findCursorRegistry,
                               MessagingOptimizer messagingOptimizer,
                               AtomicInteger msgId, String host, int port, String rsName,
                               List<String> hosts, boolean primary, String primaryHost,
                               int compressorId, Supplier<ReplicationCoordinator> replicationCoordinatorSupplier,
                               ElectionManager electionManager) {
        this(driver, cursorManager, findCursorRegistry, messagingOptimizer, msgId, host, port, rsName, hosts,
             primary, primaryHost, compressorId, replicationCoordinatorSupplier, electionManager, () -> false);
    }

    public MongoCommandHandler(InMemoryDriver driver, WatchCursorManager cursorManager,
                               FindCursorRegistry findCursorRegistry,
                               MessagingOptimizer messagingOptimizer,
                               AtomicInteger msgId, String host, int port, String rsName,
                               List<String> hosts, boolean primary, String primaryHost,
                               int compressorId, Supplier<ReplicationCoordinator> replicationCoordinatorSupplier,
                               ElectionManager electionManager, BooleanSupplier secondarySyncingSupplier) {
        this.driver = driver;
        this.transactions = new TransactionRegistry(driver);
        this.cursorManager = cursorManager;
        this.findCursorRegistry = findCursorRegistry;
        this.messagingOptimizer = messagingOptimizer;
        this.msgId = msgId;
        this.host = host;
        this.port = port;
        this.rsName = rsName;
        this.hosts = hosts;
        this.primary = primary;
        this.primaryHost = primaryHost;
        this.compressorId = compressorId;
        this.replicationCoordinatorSupplier = replicationCoordinatorSupplier;
        this.electionManager = electionManager;
        this.secondarySyncingSupplier = secondarySyncingSupplier == null ? () -> false : secondarySyncingSupplier;
        // Replication flow control: register the shared parking hooks with the manager. The
        // first handler to reach a manager wins; every later one is a no-op (spec 3.4).
        registerFlowControlHooks();
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (!(msg instanceof WireProtocolMessage)) {
            ctx.fireChannelRead(msg);
            return;
        }

        WireProtocolMessage wireMsg = (WireProtocolMessage) msg;
        log.debug("Received {} message, id={}", wireMsg.getClass().getSimpleName(), wireMsg.getMessageId());

        try {
            processMessage(ctx, wireMsg);
        } catch (Exception e) {
            // A failure the engine raised with a code of mongod (a filter mongod refuses: 2, 9, 51091, 51108, ...) is an
            // answer to the client, not a defect of the server: it is logged without the stack trace and answered with the code.
            if (MongoWireProtocolEncoder.causedByStackOverflow(e)) {
                log.warn("Refused {} (requestId={}): StackOverflowError", wireMsg.getClass().getSimpleName(), wireMsg.getMessageId());
            } else if (deepestMongoCode(e) != null) {
                log.debug("Command refused: {}", LogRedaction.describe(e));
            } else {
                log.error("Error processing message: {}", LogRedaction.describe(e), LogRedaction.forLog(e));
            }

            sendResponse(ctx, wireMsg.getMessageId(), errorAnswer(e, "Internal error: "));
        } catch (StackOverflowError e) {
            log.warn("Refused {} (requestId={}): StackOverflowError", wireMsg.getClass().getSimpleName(), wireMsg.getMessageId());

            if (!moreToCome(wireMsg)) {
                sendResponse(ctx, wireMsg.getMessageId(), MongoWireProtocolDecoder.tooDeepError());
            }
        }
    }

    private static boolean moreToCome(WireProtocolMessage msg) {
        if (msg instanceof OpCompressed c) {
            byte[] payload = c.getCompressedMessage();
            return c.getOriginalOpCode() == OpMsg.OP_CODE && MongoWireProtocolDecoder.moreToCome(payload, 0, payload.length);
        }

        return msg instanceof OpMsg m && (m.getFlags() & OpMsg.MORE_TO_COME) != 0;
    }

    private void processMessage(ChannelHandlerContext ctx, WireProtocolMessage msg) throws Exception {
        if (msg instanceof OpCompressed) {
            // Unwrap compressed message - the payload is already decompressed by parsePayload()
            OpCompressed compressed = (OpCompressed) msg;
            byte[] decompressed = compressed.getCompressedMessage();

            // Create inner message based on original opcode
            WireProtocolMessage.OpCode opCode = WireProtocolMessage.OpCode.findByCode(compressed.getOriginalOpCode());
            if (opCode == null) {
                log.error("Unknown original opcode in compressed message: {}", compressed.getOriginalOpCode());
                sendResponse(ctx, compressed.getMessageId(), MongoWireProtocolDecoder.unsupportedOpcodeError(compressed.getOriginalOpCode()));
                return;
            }

            if (opCode == WireProtocolMessage.OpCode.OP_COMPRESSED) {
                // No client compresses twice, and unpacking again would bypass the size limit of the decoder, before the login.
                log.warn("Refused a message compressed twice (requestId={}) - closing connection", compressed.getMessageId());
                ctx.close();
                return;
            }

            WireProtocolMessage inner;

            try {
                inner = opCode.handler.getDeclaredConstructor().newInstance();
                inner.setMessageId(compressed.getMessageId());
                inner.setResponseTo(compressed.getResponseTo());
                inner.setMaxBsonDepth(MongoWireProtocolDecoder.MAX_BSON_DEPTH);
                inner.parsePayload(decompressed, 0);
            } catch (de.caluga.morphium.driver.wireprotocol.OpMsgChecksumException e) {
                // #504: a CRC-32C mismatch on the unwrapped message means the bytes we
                // decompressed are not the bytes the sender checksummed - the stream is
                // untrusted and the OP_MSG spec says to abandon the connection, not to reply.
                log.error("OP_MSG checksum mismatch inside OP_COMPRESSED (requestId={}): {} — closing connection",
                        compressed.getMessageId(), e.getMessage());
                ctx.close();
                return;
            } catch (BsonNestingException e) {
                refuseInner(ctx, compressed, opCode, MongoWireProtocolDecoder.tooDeepError());
                return;
            } catch (Exception e) {
                refuseInner(ctx, compressed, opCode, MongoWireProtocolDecoder.unparsableError(e));
                return;
            }

            log.debug("Unwrapped OpCompressed (compressor={}) -> {}", compressed.getCompressorId(), inner.getClass().getSimpleName());

            if (inner instanceof OpMsg request) {
                compressReply(ctx, compressed.getCompressorId(), request);
            }

            // outside of the try: a failing command is answered like an uncompressed one
            processMessage(ctx, inner);
            return;
        }

        if (msg instanceof OpQuery) {
            processOpQuery(ctx, (OpQuery) msg);
        } else if (msg instanceof OpMsg) {
            try {
                processOpMsg(ctx, (OpMsg) msg);
            } finally {
                // The driver's transaction context is a ThreadLocal that preDispatch/
                // setupTransactionContext (and start/abort/commit) install on THIS Netty
                // event-loop thread for the duration of the command. Many channels are
                // multiplexed onto the same event-loop thread, so it MUST be cleared once the
                // command has been dispatched — otherwise the next command from another channel
                // handled on this thread would inherit this client's open-transaction snapshot
                // (its plain writes joining, and being rolled back with, that transaction). The
                // per-command re-install from the channel attribute makes an unconditional clear
                // here safe. Data commands run synchronously on this thread (so the context is
                // read before this runs); async continuations (getMore/aggregate) execute on
                // other threads that never inherit this ThreadLocal.
                driver.setTransactionContext(null);
            }
        } else {
            log.warn("Unsupported message type: {}", msg.getClass().getSimpleName());
            sendError(ctx, msg.getMessageId(), "Unsupported operation");
        }
    }

    /**
     * The reply to a request that came compressed is compressed the same way, if that is the compressor this server offers: the client
     * can read what it wrote. Not the replies to the handshake and to commands with credentials (#503).
     */
    private void compressReply(ChannelHandlerContext ctx, int requestCompressor, OpMsg request) {
        Map<String, Object> doc = request.getFirstDoc();

        if (requestCompressor != compressorId || (request.getFlags() & OpMsg.MORE_TO_COME) != 0 || doc == null || doc.isEmpty()
                || !Compressors.mayBeCompressed(doc.keySet().iterator().next())) {
            return;
        }

        var attribute = ctx.channel().attr(MongoWireProtocolEncoder.COMPRESSED_REPLIES);
        attribute.setIfAbsent(new java.util.concurrent.ConcurrentHashMap<>());
        attribute.get().put(request.getMessageId(), requestCompressor);
    }

    /** A message inside OP_COMPRESSED that was not parsed: the same answers as for an uncompressed one. */
    private void refuseInner(ChannelHandlerContext ctx, OpCompressed compressed, WireProtocolMessage.OpCode opCode,
                             Map<String, Object> error) {
        log.warn("Refused compressed {} message (requestId={}): {}", opCode.name(), compressed.getMessageId(),
                 error.get("codeName"));

        if (opCode == WireProtocolMessage.OpCode.OP_QUERY) {
            ctx.close();
        } else if (opCode == WireProtocolMessage.OpCode.OP_MSG && !moreToCome(compressed)) {
            sendResponse(ctx, compressed.getMessageId(), error);
        }
    }

    /** buildInfo.versionArray as mongo-tools et al. expect it: the leading numeric components
     *  of the version string, zero-padded to 4 entries ("6.3.2-SNAPSHOT" -> [6,3,2,0]).
     *  mongorestore refuses to talk to a server whose versionArray has fewer than 3 entries. */
    static List<Integer> buildVersionArray(String version) {
        List<Integer> arr = new java.util.ArrayList<>(4);
        for (String part : version.split("[.\\-]")) {
            if (!part.matches("\\d+")) break;
            arr.add(Integer.parseInt(part));
            if (arr.size() == 4) break;
        }
        while (arr.size() < 4) arr.add(0);
        return arr;
    }

    private void processOpQuery(ChannelHandlerContext ctx, OpQuery query) throws Exception {
        Map<String, Object> doc = query.getDoc();
        int requestId = query.getMessageId();

        if (doc.containsKey("ismaster") || doc.containsKey("isMaster")) {
            // isMaster via OpQuery (legacy)
            log.debug("OpQuery->isMaster");
            OpReply reply = new OpReply();
            // AWAIT_CAPABLE like real mongod. QUERY_FAILURE (2) here made strict drivers
            // (mongo-tools/Go) read the hello document as an error and drop the connection,
            // breaking mongodump/mongorestore; lenient drivers (Node, morphium) ignore flags.
            reply.setFlags(OpReply.AWAIT_CAPABLE_FLAG);
            reply.setMessageId(msgId.incrementAndGet());
            reply.setResponseTo(requestId);
            reply.setNumReturned(1);

            Map<String, Object> response = helloAnswer(doc.get("compression"));
            reply.setDocuments(Arrays.asList(response));

            ctx.writeAndFlush(reply);
            return;
        }

        // OpQuery is deprecated
        OpReply reply = new OpReply();
        reply.setFlags(OpReply.QUERY_FAILURE_FLAG);
        reply.setMessageId(msgId.incrementAndGet());
        reply.setResponseTo(requestId);
        reply.setNumReturned(1);
        reply.setDocuments(Arrays.asList(Doc.of(
                "$err", "OP_QUERY is no longer supported. The client driver may require an upgrade.",
                "code", 5739101, "ok", 0.0)));

        ctx.writeAndFlush(reply);
    }

    /** Enable --auth style enforcement for connections handled by this instance. */
    public MongoCommandHandler setAuthRequired(boolean authRequired) {
        this.authRequired = authRequired;
        return this;
    }

    /** The configured --rootUser: the one identity that is the cluster identity (on admin). */
    public MongoCommandHandler setRootUser(String rootUser) {
        this.rootUser = rootUser;
        return this;
    }

    /** The --authorization switch; false turns the role and cursor-owner checks off. */
    public MongoCommandHandler setAuthorizationEnabled(boolean authorizationEnabled) {
        this.authorizationEnabled = authorizationEnabled;
        return this;
    }

    /** The per-server role lookup, shared by all connections of this node. */
    public MongoCommandHandler setRoleLookup(RoleLookup roleLookup) {
        this.roleLookup = roleLookup;
        return this;
    }

    /** Test seam for the denial-warning rate limit. */
    public MongoCommandHandler setWarningClock(java.util.function.LongSupplier warningClock) {
        this.warningClock = warningClock == null ? System::currentTimeMillis : warningClock;
        return this;
    }

    long deniedWarningCount() {
        return deniedWarningCount.get();
    }

    /** The per-server cursor ownership map, shared by all connections of this node. */
    public MongoCommandHandler setCursorOwners(CursorOwners cursorOwners) {
        this.cursorOwners = cursorOwners == null ? new CursorOwners() : cursorOwners;
        return this;
    }

    /** The configured --rootUser on admin: the one identity that is the cluster identity. */
    boolean isClusterIdentity(AuthenticatedUser user) {
        return user != null && rootUser != null
                && "admin".equals(user.db()) && rootUser.equals(user.name());
    }

    /**
     * Cursor ownership (#506 package B): getMore, killCursors and poppyCursorAlive belong to the
     * user that opened the cursor; the cluster identity may do everything. Without --auth - or
     * with the check switched off - nothing changes.
     *
     * <p>Denied is only a cursor that exists and belongs to somebody else or has no known owner.
     * An id that exists nowhere (server restarted, failover, cursor already gone) gets the answer
     * it got before #506 - a 13 there would look like a permanent permission error to a client.
     */
    private boolean mayUseCursor(long cursorId) {
        if (!authorizationEnabled || !authRequired) {
            return true;
        }

        AuthenticatedUser caller = authenticatedUser;

        if (caller == null || isClusterIdentity(caller)) {
            // no caller means the login gate answers this command; cluster identity may do all
            return true;
        }

        if (!CursorOwners.exists(cursorManager, findCursorRegistry, driver, cursorId)) {
            return true;
        }

        AuthenticatedUser owner = cursorOwners.ownerOf(cursorId);
        return owner != null && owner.equals(caller);
    }

    /** Current resolved rights of a user from the per-server lookup. */
    private ResolvedRights currentRights(AuthenticatedUser user) {
        if (user == null) {
            return ResolvedRights.empty();
        }
        RoleLookup lookup = roleLookup;
        return lookup == null ? ResolvedRights.empty() : lookup.resolveRights(user);
    }

    /** Current grants of a user (built-in grants, custom roles inherited included). */
    private List<Grant> currentGrants(AuthenticatedUser user) {
        return currentRights(user).grants();
    }

    private CommandAuthorizer.RoleCatalog roleCatalog() {
        RoleLookup lookup = roleLookup;
        return lookup == null ? CommandAuthorizer.RoleCatalog.NONE : lookup::roleDocument;
    }

    private static boolean isUserCommand(String lower) {
        return "createuser".equals(lower) || "updateuser".equals(lower)
                || "dropuser".equals(lower) || "usersinfo".equals(lower);
    }

    private static boolean isRoleCommand(String lower) {
        return "createrole".equals(lower) || "updaterole".equals(lower)
                || "droprole".equals(lower) || "rolesinfo".equals(lower)
                || "grantrolestouser".equals(lower) || "revokerolesfromuser".equals(lower);
    }

    /** Database names are part of a user's _id; these characters would make users ambiguous. */
    private static boolean isValidUserDb(Object raw) {
        if (!(raw instanceof String db) || db.isEmpty()) {
            return false;
        }
        for (int i = 0; i < db.length(); i++) {
            char c = db.charAt(i);
            if (c == '.' || c == ' ' || c == '/' || c == '\\' || c == '$') {
                return false;
            }
        }
        return true;
    }

    private Set<String> knownCommands() {
        Set<String> cached = knownCommandsCache;
        if (cached != null) {
            return cached;
        }
        synchronized (this) {
            if (knownCommandsCache == null) {
                Set<String> set = new HashSet<>();
                Object commands = processListCommands().get("commands");
                if (commands instanceof Map<?, ?> map) {
                    for (Object key : map.keySet()) {
                        if (key instanceof String s) {
                            set.add(s.toLowerCase(Locale.ROOT));
                        }
                    }
                }
                knownCommandsCache = Collections.unmodifiableSet(set);
            }
            return knownCommandsCache;
        }
    }

    private String unknownRoleName(Object rolesRaw, String defaultDb) {
        if (!(rolesRaw instanceof List<?> list)) {
            return null;
        }
        RoleLookup lookup = roleLookup;
        for (Object entry : list) {
            String name = null;
            String roleDb = defaultDb;
            if (entry instanceof String s) {
                name = s;
            } else if (entry instanceof Map<?, ?> m) {
                if (m.get("role") instanceof String s) {
                    name = s;
                }
                if (m.get("db") instanceof String ds && !ds.isEmpty()) {
                    roleDb = ds;
                }
            }
            if (name != null && !name.isBlank() && BuiltInRole.byName(name).isEmpty()
                    && (lookup == null || lookup.roleDocument(roleDb, name) == null)) {
                return name;
            }
        }
        return null;
    }

    private boolean isKnownRole(String db, String role) {
        if (role == null || role.isBlank()) {
            return false;
        }
        if (BuiltInRole.byName(role).isPresent()) {
            return true;
        }
        RoleLookup lookup = roleLookup;
        return lookup != null && lookup.roleDocument(db, role) != null;
    }

    private boolean mayModifyExistingUser(String db, String targetName) {
        if (rootUser != null && "admin".equals(db) && rootUser.equals(targetName)) {
            return false;
        }
        RoleLookup lookup = roleLookup;
        if (lookup == null) {
            return true;
        }
        AuthenticatedUser target = new AuthenticatedUser(db, targetName);
        Map<String, Object> doc = lookup.userDocument(target);
        if (doc == null) {
            return true;
        }
        ResolvedRights rights = lookup.resolveRights(target);
        for (Grant grant : Grant.fromStored(doc.get("roles"), db)) {
            if (grant.db() != null && ("admin".equals(grant.db()) || !db.equals(grant.db()))) {
                return false;
            }
        }
        for (ResolvedRights.CustomPrivilege p : rights.privileges()) {
            if (p.anyResource() || p.cluster() || p.db() == null || p.db().isEmpty()
                    || "admin".equals(p.db()) || !db.equals(p.db())) {
                return false;
            }
        }
        return true;
    }

    private void warnDenied(AuthenticatedUser user, String cmd, String namespace) {
        long now = warningClock.getAsLong();
        String key = (user == null ? "?" : user.db() + "." + user.name()) + "|" + cmd + "|" + namespace;
        Long previous = deniedWarningAt.get(key);
        if (previous != null && now - previous < 60_000) {
            return;
        }
        if (deniedWarningAt.size() > 1024) {
            deniedWarningAt.clear();
        }
        deniedWarningAt.put(key, now);
        deniedWarningCount.incrementAndGet();
        log.warn("Not authorized: user {} on {} was denied command {} on {}; see docs/howtos/migration-v6-to-v7.md",
                user == null ? "?" : user.name(), user == null ? "?" : user.db(), cmd, namespace);
    }

    /** Database and collection for the log, never contents (#647): the first value of a user or role command is a name, not a collection. */
    private static String loggedNamespace(String cmd, Map<String, Object> doc) {
        String db = String.valueOf(doc.get("$db"));

        String lower = cmd.toLowerCase(java.util.Locale.ROOT);

        if (lower.contains("user") || lower.contains("role")) {
            return db;
        }

        return namespaceFor("getMore".equals(cmd) ? "collection" : cmd, db, doc);
    }

    private static String namespaceFor(String cmd, String db, Map<String, Object> doc) {
        Object coll = doc.get(cmd);
        if (coll instanceof String s && !s.isEmpty()) {
            return db + "." + s;
        }
        return db;
    }

    private Map<String, Object> deny(Map<String, Object> doc, String cmd, String db) {
        warnDenied(authenticatedUser, cmd, namespaceFor(cmd, db, doc));
        return Doc.of("ok", 0.0, "code", 13, "codeName", "Unauthorized",
                "errmsg", "not authorized on " + db + " to execute command " + cmd);
    }

    /** Names that would make the _id of a user or role ambiguous are refused before anything else. */
    private boolean invalidRoleOrDbNames(String lower, String cmd, Map<String, Object> doc) {
        if (!isUserCommand(lower) && !isRoleCommand(lower)) {
            return false;
        }
        if (("createuser".equals(lower) || "updateuser".equals(lower) || "dropuser".equals(lower)
                || "usersinfo".equals(lower)) && !isValidUserDb(doc.get("$db"))) {
            return true;
        }
        if (!isValidUserDb(doc.get("$db"))) {
            return true;
        }
        if ("createrole".equals(lower) || "updaterole".equals(lower) || "droprole".equals(lower)) {
            Object role = doc.get(cmd);
            if (!(role instanceof String s) || !isValidUserDb(s)) {
                return true;
            }
        }
        Object rolesRaw = doc.get("roles");
        if (rolesRaw instanceof List<?> list) {
            for (Object entry : list) {
                if (entry instanceof String s) {
                    if (!isValidUserDb(s)) {
                        return true;
                    }
                } else if (entry instanceof Map<?, ?> m) {
                    if (m.containsKey("role") && (!(m.get("role") instanceof String s) || !isValidUserDb(s))) {
                        return true;
                    }
                    if (m.containsKey("db") && (!(m.get("db") instanceof String ds) || !isValidUserDb(ds))) {
                        return true;
                    }
                } else {
                    return true;
                }
            }
        }
        if ("rolesinfo".equals(lower)) {
            Object arg = doc.get(cmd);
            List<?> entries = arg instanceof List<?> l ? l : List.of(arg == null ? 1 : arg);
            for (Object entry : entries) {
                if (entry instanceof String s && !isValidUserDb(s)) {
                    return true;
                }
                if (entry instanceof Map<?, ?> m) {
                    if (m.containsKey("role") && (!(m.get("role") instanceof String s) || !isValidUserDb(s))) {
                        return true;
                    }
                    if (m.containsKey("db") && (!(m.get("db") instanceof String ds) || !isValidUserDb(ds))) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Role check for every command after login (#506 package C). Returns true when the command
     * was answered here and must not be dispatched. Runs on every redispatch, so a command
     * released from flow-control parking is judged with the roles valid at that moment.
     */
    private boolean enforceAuthorization(ChannelHandlerContext ctx, Map<String, Object> doc,
                                         String cmd, int requestId) {
        String lower = cmd.toLowerCase(Locale.ROOT);
        if (("saslstart".equals(lower) || isUserCommand(lower) || isRoleCommand(lower))
                && !isValidUserDb(doc.get("$db"))) {
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 2, "codeName", "BadValue",
                    "errmsg", "Invalid database name"));
            return true;
        }
        if (invalidRoleOrDbNames(lower, cmd, doc)) {
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 2, "codeName", "BadValue",
                    "errmsg", "Invalid database or role name"));
            return true;
        }
        if (!authRequired || !authorizationEnabled) {
            return false;
        }
        AuthenticatedUser user = authenticatedUser;
        if (user == null) {
            return false; // the login gate handles this command
        }
        boolean clusterIdentity = isClusterIdentity(user);
        ResolvedRights rights = currentRights(user);
        List<Grant> grants = rights.grants();
        String db = doc.get("$db") instanceof String s ? s : "admin";
        CommandAuthorizer.RoleCatalog catalog = roleCatalog();

        if (UNSUPPORTED_COMMANDS.containsKey(lower)) {
            // answered with 115 after this gate; a caller without cluster rights must not learn
            // from that answer that the command exists
            if (!clusterIdentity && !CommandAuthorizer.hasClusterAdmin(grants)) {
                sendResponse(ctx, requestId, deny(doc, cmd, db));
                return true;
            }
            return false;
        }

        boolean mayCheckRoleNames = clusterIdentity
                || CommandAuthorizer.hasUserAdmin(grants, db)
                || rights.grantsAction("createUser", db, "")
                || rights.grantsAction("changePassword", db, "")
                || rights.grantsAction("grantRole", db, "")
                || rights.grantsAction("createRole", db, "")
                || rights.grantsAction("dropRole", db, "");
        if (mayCheckRoleNames && ("createuser".equals(lower) || "updateuser".equals(lower)
                || "grantrolestouser".equals(lower) || "createrole".equals(lower)
                || "updaterole".equals(lower))) {
            String unknown = unknownRoleName(doc.get("roles"), db);
            if (unknown != null) {
                sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 31, "codeName", "RoleNotFound",
                        "errmsg", "Could not find role: " + unknown));
                return true;
            }
        }

        CommandAuthorizer.Verdict verdict = authorizer.decide(cmd, doc, grants, rights, clusterIdentity,
                user, knownCommands(), catalog);
        if (verdict == CommandAuthorizer.Verdict.UNKNOWN_COMMAND) {
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 59, "codeName", "CommandNotFound",
                    "errmsg", "no such command: '" + cmd + "'"));
            return true;
        }
        if (verdict == CommandAuthorizer.Verdict.DENIED) {
            sendResponse(ctx, requestId, deny(doc, cmd, db));
            return true;
        }

        // createUser too: if the root user is missing, whoever creates it anew is the cluster identity
        if (("createuser".equals(lower) || "updateuser".equals(lower) || "dropuser".equals(lower)
                || "grantrolestouser".equals(lower) || "revokerolesfromuser".equals(lower))
                && !clusterIdentity && !CommandAuthorizer.isRoot(grants)) {
            String target = doc.get(cmd) instanceof String s ? s : null;
            if (target != null && !mayModifyExistingUser(db, target)) {
                sendResponse(ctx, requestId, deny(doc, cmd, db));
                return true;
            }
        }

        if (!clusterIdentity && ("createrole".equals(lower) || "updaterole".equals(lower)
                || "droprole".equals(lower))) {
            if ("createrole".equals(lower)) {
                if (!authorizer.mayHandOutDefinition(grants, db, doc.get("privileges"), doc.get("roles"),
                        catalog)) {
                    sendResponse(ctx, requestId, deny(doc, cmd, db));
                    return true;
                }
            } else {
                String role = doc.get(cmd) instanceof String s ? s : null;
                RoleLookup lookup = roleLookup;
                boolean exists = lookup != null && role != null && lookup.roleDocument(db, role) != null;
                if (exists && !authorizer.mayHandOutStoredRole(grants, db, role, catalog)) {
                    sendResponse(ctx, requestId, deny(doc, cmd, db));
                    return true;
                }
                if ("updaterole".equals(lower)
                        && !authorizer.mayHandOutDefinition(grants, db, doc.get("privileges"),
                        doc.get("roles"), catalog)) {
                    sendResponse(ctx, requestId, deny(doc, cmd, db));
                    return true;
                }
            }
        }
        return false;
    }

    private List<Map<String, Object>> visibleOps() {
        if (opRegistry == null) {
            return new ArrayList<>();
        }
        AuthenticatedUser caller = authenticatedUser;
        boolean includeAll = !authRequired || !authorizationEnabled;
        if (!includeAll && caller != null) {
            ResolvedRights rights = currentRights(caller);
            includeAll = isClusterIdentity(caller)
                    || CommandAuthorizer.hasClusterMonitor(rights.grants())
                    || rights.grantsAction("inprog", null, null);
        }
        return opRegistry.snapshot(caller, includeAll || caller == null);
    }

    /** Re-checks a change stream's privilege on every getMore (plan 4.6). */
    private boolean mayContinueChangeStream(long cursorId) {
        if (!authRequired || !authorizationEnabled) {
            return true;
        }
        AuthenticatedUser caller = authenticatedUser;
        if (caller == null || isClusterIdentity(caller)) {
            return true;
        }
        if (cursorManager == null) {
            return true;
        }
        Map<String, Object> registration = cursorManager.watchRegistrationCommand(cursorId);
        if (registration == null) {
            return true; // not a change stream opened through this handler
        }
        ResolvedRights rights = currentRights(caller);
        return authorizer.decide("aggregate", registration, rights.grants(), rights, false, caller,
                knownCommands(), roleCatalog()) == CommandAuthorizer.Verdict.ALLOWED;
    }

    /** The user's roles as a client sees them, inherited roles included. */
    private List<Map<String, Object>> roleDocs(AuthenticatedUser user) {
        List<Map<String, Object>> out = new ArrayList<>();
        java.util.Set<String> seen = new java.util.HashSet<>();
        for (Grant grant : currentRights(user).grants()) {
            if (grant == null || grant.role() == null || grant.db() == null) {
                continue;
            }
            if (seen.add(grant.db() + "\u0000" + grant.role())) {
                out.add(Doc.of("role", grant.role(), "db", grant.db()));
            }
        }
        return out;
    }

    // DevOps command context - optional, wired by PoppyDB; tests may leave them unset.
    private OpRegistry opRegistry;
    private java.util.function.IntSupplier connectionCountSupplier;
    private java.util.function.LongSupplier connectionsCreatedSupplier;
    private Map<String, Integer> rsPriorities;
    private java.util.function.BooleanSupplier dumpNowAction;
    private java.util.function.Supplier<Map<String, Object>> dumpStatusSupplier;

    /** The server-wide op registry backing currentOp/$currentOp/killOp. */
    public MongoCommandHandler setOpRegistry(OpRegistry opRegistry) {
        this.opRegistry = opRegistry;
        return this;
    }

    // The node's cumulative write-concern counters (owned by PoppyDB, outlive every coordinator).
    private WriteConcernWaitStats writeConcernWaitStats;

    /** Counters for serverStatus.writeConcernWaits while this node has no coordinator (secondary). */
    public MongoCommandHandler setWriteConcernWaitStats(WriteConcernWaitStats writeConcernWaitStats) {
        this.writeConcernWaitStats = writeConcernWaitStats;
        return this;
    }

    /** Real connection gauges for serverStatus (Netty channel count, not driver borrows). */
    public MongoCommandHandler setConnectionCounters(java.util.function.IntSupplier current,
            java.util.function.LongSupplier totalCreated) {
        this.connectionCountSupplier = current;
        this.connectionsCreatedSupplier = totalCreated;
        return this;
    }

    private java.util.function.IntSupplier memberConnectionCountSupplier;
    private java.util.function.LongSupplier connectionsRejectedSupplier;

    /**
     * serverStatus.connections.members / rejected (#530): the replica-set member connections
     * (counted apart from the client limit) and the connections rejected since process start.
     */
    public MongoCommandHandler setConnectionLimitCounters(java.util.function.IntSupplier members,
            java.util.function.LongSupplier rejected) {
        this.memberConnectionCountSupplier = members;
        this.connectionsRejectedSupplier = rejected;
        return this;
    }

    /** Per-host election priorities for replSetGetConfig (rs.conf()). */
    public MongoCommandHandler setRsPriorities(Map<String, Integer> rsPriorities) {
        this.rsPriorities = rsPriorities;
        return this;
    }

    /** On-demand dump trigger backing the dumpNow admin command. Starts a dump and returns
     * immediately: true when it started one, false when a dump was already running (#317).
     * Left unset (null) when the server runs without a dump directory. */
    public MongoCommandHandler setDumpNowAction(java.util.function.BooleanSupplier dumpNowAction) {
        this.dumpNowAction = dumpNowAction;
        return this;
    }

    /** Read-only persistence info backing the dumpStatus admin command. Unset means the
     * handler answers enabled:false itself. */
    public MongoCommandHandler setDumpStatusSupplier(java.util.function.Supplier<Map<String, Object>> supplier) {
        this.dumpStatusSupplier = supplier;
        return this;
    }

    /** Effective startup options snapshot for getCmdLineOpts (#511). Unset -> getCmdLineOpts answers empty. */
    public MongoCommandHandler setCmdLineOpts(Map<String, Object> cmdLineOpts) {
        this.cmdLineOpts = cmdLineOpts;
        return this;
    }

    private Runnable shutdownAction;
    private de.caluga.poppydb.LogRingBuffer logBuffer;
    private java.util.function.Supplier<List<String>> startupWarningsSupplier;

    public MongoCommandHandler setPrimaryHandover(PrimaryHandover handover) {
        this.handover = handover;
        return this;
    }

    /** What the {@code shutdown} command runs to stop this node - PoppyDB wires its
     * {@code shutdown()} (#356). The handler answers the client first and then runs the action
     * on a plain thread, never on the event loop: {@code PoppyDB.shutdown()} awaits the event
     * loops and would deadlock against itself. Left unset, the command is refused (115) and not
     * advertised by listCommands. */
    public MongoCommandHandler setShutdownAction(Runnable shutdownAction) {
        this.shutdownAction = shutdownAction;
        return this;
    }

    /** The in-memory log tail answering {@code getLog: "global"} (#356). Unset means an empty log. */
    public MongoCommandHandler setLogBuffer(de.caluga.poppydb.LogRingBuffer logBuffer) {
        this.logBuffer = logBuffer;
        return this;
    }

    /** The real startup warnings for {@code getLog: "startupWarnings"} - no auth, no dump
     * directory, memory watermark off. Unset means none. */
    public MongoCommandHandler setStartupWarningsSupplier(java.util.function.Supplier<List<String>> supplier) {
        this.startupWarningsSupplier = supplier;
        return this;
    }

    /** Best effort: the n= value from the SASL client-first payload; null if unparsable. */
    private static String extractSaslUser(Object payload) {
        try {
            byte[] b = de.caluga.morphium.driver.bson.BinaryData.bytesOf(payload);
            String clientFirst = b != null
                ? new String(b, java.nio.charset.StandardCharsets.UTF_8)
                : String.valueOf(payload);
            return de.caluga.morphium.driver.inmem.auth.ScramServerConversation.extractUser(clientFirst);
        } catch (Exception e) {
            return null;
        }
    }

    private void processOpMsg(ChannelHandlerContext ctx, OpMsg opMsg) throws Exception {
        Map<String, Object> doc = opMsg.getFirstDoc();
        int requestId = opMsg.getMessageId();

        // Kind-1 document-sequence sections (mongorestore/mongoimport bulk writes; morphium
        // clients never send them): per wire spec each sequence is equivalent to an array
        // field of the same name in the command body ("documents"/"updates"/"deletes").
        if (opMsg.getDocuments() != null) {
            for (var seq : opMsg.getDocuments().entrySet()) {
                doc.putIfAbsent(seq.getKey(), seq.getValue());
            }
        }

        String cmd = doc.keySet().iterator().next(); // first key = command name (no stream overhead)

        // #690: aggregate with explain:true is answered as the explain command, as on mongod: nothing
        // runs, so $out and $merge write nothing. Ahead of everything that looks at the command name.
        if (cmd.equals("aggregate") && Boolean.TRUE.equals(doc.get("explain"))) {
            doc = asExplainCommand(doc);
            cmd = "explain";
        }

        if (log.isDebugEnabled()) log.debug("Incoming {} on {}", cmd, loggedNamespace(cmd, doc));

        // #380 instrumentation: count change stream registrations HERE, ahead of the middleware,
        // so the ones the RECOVERING gate refuses (13436) are counted too - the open question
        // is how many arrive, not how many are served. One map lookup per aggregate.
        if (cursorManager != null && cmd.equals("aggregate") && isChangeStreamRegistration(doc)) {
            cursorManager.recordChangeStreamRegistration(changeStreamResumeToken(doc) != null);
        }

        // currentOp/killOp visibility: the op is registered for its synchronous dispatch;
        // write-concern waits continuing on the command executor and deferred getMore
        // responses fall out of scope once dispatch returns.
        OpRegistry.OpEntry op = opRegistry == null ? null
            : opRegistry.register(cmd, doc, String.valueOf(ctx.channel().remoteAddress()), authenticatedUser);

        long jsMaxTimeMs = doc.get("maxTimeMS") instanceof Number n ? n.longValue() : 0L;
        if (jsMaxTimeMs < 0 || jsMaxTimeMs > Integer.MAX_VALUE) {
            String msg = jsMaxTimeMs < 0
                    ? "BSON field 'maxTimeMS' value must be >= 0, got " + jsMaxTimeMs
                    : "BSON field 'maxTimeMS' value must be <= 2147483647, got " + jsMaxTimeMs;
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 2, "codeName", "BadValue", "errmsg", msg));
            return;
        }
        try (JsCommandScope jsScope = JsCommandScope.open(jsMaxTimeMs,
                driver.isServerSideJavascriptEnabled(), driver.getJavascriptTimeoutMs(),
                driver.getServerSideJavascriptMaxEmitBytes())) {
            dispatchOpMsg(ctx, doc, cmd, requestId);
        } finally {
            if (opRegistry != null) {
                opRegistry.deregister(op);
            }
        }
    }

    private static Map<String, Object> asExplainCommand(Map<String, Object> aggregate) {
        Map<String, Object> explained = new LinkedHashMap<>();
        Map<String, Object> explain = new LinkedHashMap<>();
        explain.put("explain", explained);
        explain.put("verbosity", "queryPlanner");

        for (var entry : aggregate.entrySet()) {
            String key = entry.getKey();

            // what belongs to the request stays outside, the rest is the explained command
            if (key.startsWith("$") || key.equals("lsid") || key.equals("txnNumber") || key.equals("autocommit")
                    || key.equals("startTransaction") || key.equals("maxTimeMS")) {
                explain.put(key, entry.getValue());
            } else if (!key.equals("explain") && !key.equals("writeConcern")) {
                explained.put(key, entry.getValue());
            }
        }

        return explain;
    }

    private void sendNamespaceRefusal(ChannelHandlerContext ctx, int requestId,
                                      NamespaceRules.Refusal refusal) {
        sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", refusal.code(),
                "codeName", refusal.codeName(), "errmsg", refusal.message()));
    }

    private void dispatchOpMsg(ChannelHandlerContext ctx, Map<String, Object> doc, String cmd,
                               int requestId) throws Exception {

        // Replication flow control (spec 3.4): park the write before anything of it runs. If the
        // gate is engaged it waits; if this connection already has a parked write, EVERY command
        // - this one and any read behind it - appends to its FIFO to keep wire order.
        if (parkFlowControlledWrite(ctx, doc, cmd, requestId)) {
            return;
        }

        dispatchOpMsgNow(ctx, doc, cmd, requestId);
    }

    /**
     * The ordinary dispatch body. A released parked command re-enters HERE, bypassing the park
     * check: it already waited its turn.
     */
    private void dispatchOpMsgNow(ChannelHandlerContext ctx, Map<String, Object> doc, String cmd,
                                  int requestId) throws Exception {
        String lowerCmd = cmd.toLowerCase(Locale.ROOT);
        boolean sasl = "saslstart".equals(lowerCmd) || "saslcontinue".equals(lowerCmd);

        if (statement == null && isTransactionStatement(doc, lowerCmd)) {
            runTransactionStatement(ctx, doc, cmd, requestId);
            return;
        }

        // #551 part B C2: unauthenticated clients only learn level-1 namespace errors, without the
        // existing-namespace lookup (which would reveal stored names).
        if (!sasl && authRequired && authenticatedUser == null) {
            NamespaceRules.Refusal refusal = NamespaceRules.checkCommandLevel1(doc);
            if (refusal != null) {
                sendNamespaceRefusal(ctx, requestId, refusal);
                return;
            }
        } else if (!sasl && (isUserCommand(lowerCmd) || isRoleCommand(lowerCmd))) {
            // C6: an invalid $db on user/role commands is 73, not the user-db BadValue (2)
            NamespaceRules.Refusal refusal = NamespaceRules.checkCommandLevel1(doc);
            if (refusal != null && refusal.code() == 73) {
                sendNamespaceRefusal(ctx, requestId, refusal);
                return;
            }
        }

        // Auth enforcement (--auth, strictly opt-in): until this connection completed a SCRAM
        // exchange, only the handshake/SASL/health commands may run. One handler instance
        // exists per channel, so authenticatedUser IS the per-connection auth state.
        if (authRequired && authenticatedUser == null && !PRE_AUTH_COMMANDS.contains(lowerCmd)) {
            sendResponse(ctx, requestId, Doc.of(
                "ok", 0.0,
                "code", 13,
                "codeName", "Unauthorized",
                "errmsg", "command " + cmd + " requires authentication"));
            return;
        }

        if (enforceAuthorization(ctx, doc, cmd, requestId)) {
            return;
        }

        if (!sasl) {
            NamespaceRules.Refusal refusal = NamespaceRules.checkCommand(doc, namespaceLookup);
            if (refusal != null) {
                sendNamespaceRefusal(ctx, requestId, refusal);
                return;
            }
        }

        // remember who is trying to authenticate - the identity is bound to its conversation and
        // promoted only when the driver confirms THAT exchange (see processDefaultCommandAsync)
        if (cmd.equals("saslStart")) {
            // a new login attempt drops the identity in force; a still pending conversation of
            // this connection stays bound to its own (db, name) and can only ever promote that
            authenticatedUser = null;
        } else if (cmd.equals("logout")) {
            authenticatedUser = null;
            pendingAuthConversations.clear();
            sendResponse(ctx, requestId, Doc.of("ok", 1.0));
            return;
        }

        String unsupportedReason = UNSUPPORTED_COMMANDS.get(cmd.toLowerCase());

        if (unsupportedReason != null) {
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 115, "codeName", "CommandNotSupported",
                    "errmsg", unsupportedReason));
            return;
        }

        // Shared command middleware: run the primary-rejection, read-preference and
        // transaction-context checks once, before any dispatch variant (the fast-path
        // executors below or the generic processDefaultCommandAsync path). Control-plane
        // commands (hello/ping/election/cursor & session management) are exempt.
        if (!CONTROL_COMMANDS.contains(cmd.toLowerCase())) {
            CheckResult check = preDispatch(ctx, cmd, doc);
            if (check.rejected()) {
                sendResponse(ctx, requestId, check.errorResponse);
                return;
            }
        }

        // the leadership the write is applied under, see postWrite
        ReplicationCoordinator coordinatorAtApply = replicationCoordinator();
        RetryableExecution retryable = null;

        // #568: a write with a session and a transaction number runs once: the repetition of one whose reply was lost gets that reply
        if (isRetryableWrite(cmd, doc)) {
            RetryableWriteLedger.Begin begin;

            try {
                begin = driver.retryableWriteLedger().begin(ledgerSessionKey(doc), ((Number) doc.get("txnNumber")).longValue(), coordinatorAtApply);
            } catch (MorphiumDriverException e) {
                sendResponse(ctx, requestId, errorAnswer(e, ""));
                return;
            }

            if (begin.running() != null) {
                awaitFirstExecution(ctx, new ParkedCommand(doc, cmd, requestId, System.currentTimeMillis()), begin.running());
                return;
            }

            if (begin.replay() != null) {
                // as on mongod the repetition waits for its own write concern
                if (!postWrite(ctx, doc, cmd, begin.replay(), requestId, coordinatorAtApply)) {
                    sendResponse(ctx, requestId, begin.replay());
                }

                return;
            }

            retryable = new RetryableExecution(begin.ticket());
        }

        try {
            executeCommand(ctx, doc, cmd, requestId, coordinatorAtApply, retryable);
        } catch (Exception e) {
            if (retryable != null) {
                retryable.failed(e, errorAnswer(e, ""));
            }

            throw e;
        } finally {
            if (retryable != null) {
                retryable.close();
            }
        }
    }

    private void executeCommand(ChannelHandlerContext ctx, Map<String, Object> doc, String cmd, int requestId,
                                ReplicationCoordinator coordinatorAtApply, RetryableExecution retryable) throws Exception {
        Map<String, Object> answer;

        switch (cmd) {
            case "getCmdLineOpts":
                Map<String, Object> optsSnap = cmdLineOpts;
                answer = optsSnap != null ? optsSnap
                        : Doc.of("argv", List.of(), "parsed", Map.of(), "ok", 1.0);
                break;

            case "buildInfo":
                answer = Doc.of("version", InMemoryDriver.REPORTED_SERVER_VERSION,
                        "versionArray", buildVersionArray(InMemoryDriver.REPORTED_SERVER_VERSION),
                        "buildEnvironment", Doc.of("distarch", "java", "targetarch", "java"),
                        "ok", 1.0);
                break;

            case "ismaster":
            case "isMaster":
            case "hello":
                log.debug("OpMsg->hello/ismaster");
                answer = helloAnswer(doc.get("compression"));
                break;

            case "getFreeMonitoringStatus":
                answer = Doc.of("state", "disabled", "message", "", "url", "", "userReminder", "", "ok", 1.0);
                break;

            case "ping":
                answer = Doc.of("ok", 1.0);
                break;

            case "registerMessagingCollection":
                answer = processRegisterMessagingCollection(doc);
                break;

            case "unregisterMessagingSubscriber":
                answer = processUnregisterMessagingSubscriber(doc);
                break;

            case "getMessagingStats":
                answer = messagingOptimizer != null ? messagingOptimizer.getStats() : Doc.of("ok", 0.0, "errmsg", "Messaging optimizer not available");
                answer.put("ok", 1.0);
                break;

            case "listDatabases": {
                List<Map<String, Object>> dbList = new ArrayList<>();
                AuthenticatedUser caller = authenticatedUser;
                ResolvedRights callerRights = caller == null ? ResolvedRights.empty() : currentRights(caller);
                List<Grant> callerGrants = callerRights.grants();
                boolean allDatabases = !authRequired || !authorizationEnabled
                        || isClusterIdentity(caller)
                        || CommandAuthorizer.hasClusterMonitor(callerGrants)
                        || CommandAuthorizer.hasClusterAdmin(callerGrants)
                        || callerRights.grantsAction("listDatabases", null, null);
                for (String dbName : driver.listDatabases()) {
                    if (allDatabases || CommandAuthorizer.hasDbRead(callerGrants, dbName)
                            || callerRights.hasAnyOnDb(dbName, "find", "listCollections", "listIndexes",
                            "collStats", "dbStats", "dbHash", "changeStream")) {
                        dbList.add(Doc.of("name", dbName, "sizeOnDisk", 0, "empty", false));
                    }
                }
                answer = Doc.of("databases", dbList, "totalSize", 0, "ok", 1.0);
                break;
            }

            case "endSessions":
            case "startSession":
            case "refreshSessions":
                answer = Doc.of("ok", 1.0);
                break;

            case "abortTransaction":
                answer = handleAbortTransaction(doc);
                break;

            case "commitTransaction":
                answer = handleCommitTransaction(doc);
                break;

            case "killSessions":
                answer = handleKillSessions(doc);
                break;

            case "getMore":
                processGetMore(ctx, doc, requestId);
                return; // Async response

            case "killCursors":
                answer = processKillCursors(doc);
                break;

            case "getLog":
                answer = processGetLog(doc);
                break;

            case "getParameter":
                answer = processGetParameter(doc);
                break;

            case "setParameter":
                answer = processSetParameter(doc);
                break;

            case "shutdown":
                processShutdown(ctx, doc, requestId);
                return; // answered inside, the node stops afterwards

            case "replSetProgress":
                answer = processReplSetProgress(doc);
                break;

            // #322: is this watch/tailable cursor still alive on this node? A secondary's
            // initial-sync guard asks this AFTER its snapshot, because its own watch reader may
            // be parked in byte-budget backpressure and therefore unable to notice that this
            // primary killed the cursor (buffer overflow) - the answer is the one liveness
            // signal the blocked reader cannot make stale.
            case "poppyCursorAlive": {
                long aliveCursorId = ((Number) doc.get("poppyCursorAlive")).longValue();
                if (!mayUseCursor(aliveCursorId)) {
                    answer = Doc.of("ok", 0.0, "code", 13, "codeName", "Unauthorized",
                            "errmsg", "not authorized on admin to execute command poppyCursorAlive");
                } else {
                    answer = Doc.of("ok", 1.0, "alive", cursorManager.hasCursor(aliveCursorId));
                }
                break;
            }

            // Election protocol commands
            case "requestVote":
                answer = processRequestVote(doc);
                break;

            case "appendEntries":
                answer = processAppendEntries(doc);
                break;

            case "replSetGetStatus":
                answer = processReplSetGetStatus();
                break;

            case "replSetStepDown":
                answer = processReplSetStepDown(ctx, doc, requestId);

                if (answer == null) {
                    return; // answered once the handover is over
                }

                break;

            case "replSetFreeze":
                answer = processReplSetFreeze(doc);
                break;

            // #391: restore finding exchanged between the members of a leaderless set, and the
            // operator's override for the partial-restore candidacy guard
            case RestoreStatus.COMMAND:
                answer = processRestoreStatus();
                break;

            case "poppyAcceptPartialRestore":
                answer = processAcceptPartialRestore();
                break;

            // ── Direct dispatch for hot-path commands ──
            // Bypasses GenericCommand reflection roundtrip: Map → InMemoryDriver directly.
            case "insert":
                answer = processInsertDirect(doc);
                break;
            case "find":
                answer = processFindDirect(ctx, doc, requestId);
                if (answer == null) {
                    // Tailable cursor — fall through to generic path
                    processDefaultCommandAsync(ctx, doc, cmd, requestId, null);
                    return;
                }
                break;
            case "update":
                answer = processUpdateDirect(doc);
                break;
            case "delete":
                answer = processDeleteDirect(doc);

                // ahead of the notification, which may fail after the delete has happened
                if (retryable != null) {
                    retryable.answered(answer);
                }

                // Must happen HERE, not only in processDefaultCommandAsync: since direct dispatch
                // took over "delete", the generic path is unreachable for it - and with it the
                // only producer of "lock_released". MultiCollectionMessaging skips its own lock
                // monitor on PoppyDB precisely because it expects this push, so without it a
                // released lock wakes nobody and redelivery waits for the poll interval.
                //
                // Runs inline on the event loop, where the generic path used to run it off-thread.
                // Deliberate: for a delete that is NOT a registered lock collection - i.e. every
                // ordinary delete - this costs one null check and one map lookup and returns. For
                // one that is, the work is a set iteration completing parked futures, and doing it
                // inline is what makes the wake immediate; handing it to an executor would add a
                // scheduling hop to the very latency this exists to remove. Should this ever grow
                // beyond map lookups, it belongs off the event loop.
                onceVisible(() -> notifyMessagingCursorsOnLockDelete(doc));
                break;
            case "count":
                answer = processCountDirect(doc);
                break;
            case "distinct":
                answer = processDistinctDirect(doc);
                break;
            case "aggregate":
                // mongosh's db.currentOp() is {aggregate: 1, pipeline: [{$currentOp: {}}, ...]} -
                // answered here from the live op registry, never by the in-memory aggregator
                if (isCurrentOpPipeline(doc)) {
                    answer = processCurrentOpAggregation(doc);
                    break;
                }
                processDefaultCommandAsync(ctx, doc, cmd, requestId, null);
                return; // aggregate is complex, keep generic path

            case "currentOp":
                answer = Doc.of("inprog", visibleOps(), "ok", 1.0);
                break;

            case "killOp": {
                Object opid = doc.get("op");

                if (!(opid instanceof Number n)) {
                    answer = Doc.of("ok", 0.0, "code", 2, "codeName", "BadValue",
                            "errmsg", "killOp requires a numeric op id");
                } else if (opRegistry != null && opRegistry.killOp(n.longValue())) {
                    answer = Doc.of("info", "attempting to kill op", "ok", 1.0);
                } else {
                    answer = Doc.of("ok", 0.0, "errmsg", "no such opid: " + n.longValue());
                }

                break;
            }

            case "dumpNow":
                answer = processDumpNow();
                break;

            case "dumpStatus": {
                Map<String, Object> status = dumpStatusSupplier == null
                        ? Doc.of("enabled", (Object) false) : dumpStatusSupplier.get();
                answer = new LinkedHashMap<>(status);
                answer.put("ok", 1.0);
                break;
            }

            case "listCommands":
                answer = processListCommands();
                break;

            case "hostInfo":
                answer = processHostInfo();
                break;

            case "connectionStatus": {
                List<Map<String, Object>> authUsers = new ArrayList<>();
                List<Map<String, Object>> authRoles = new ArrayList<>();
                AuthenticatedUser user = authenticatedUser;

                if (user != null) {
                    authUsers.add(Doc.of("user", user.name(), "db", user.db()));
                    authRoles.addAll(roleDocs(user));
                }

                answer = Doc.of("authInfo", Doc.of("authenticatedUsers", authUsers,
                        "authenticatedUserRoles", authRoles), "ok", 1.0);
                break;
            }

            case "whatsmyuri": {
                String addr = String.valueOf(ctx.channel().remoteAddress());

                if (addr.startsWith("/")) {
                    addr = addr.substring(1);
                }

                answer = Doc.of("you", addr, "ok", 1.0);
                break;
            }

            case "replSetGetConfig":
                answer = processReplSetGetConfig();
                break;
            case "createIndexes":
                answer = processCreateIndexesDirect(doc);
                break;

            default:
                // Fallback: GenericCommand reflection path for less common commands
                processDefaultCommandAsync(ctx, doc, cmd, requestId, retryable);
                return; // Async response
        }

        // before the replication wait: the write is applied, a repetition must not run it while this one waits or after its connection is gone
        if (retryable != null) {
            retryable.answered(answer);
        }

        if (cmd.equalsIgnoreCase("commitTransaction") && awaitCommit(ctx, doc, answer, requestId)) {
            return; // response will be sent asynchronously after the replication wait
        }

        // Shared write-concern handling for fast-path writes (insert/update/delete/
        // createIndexes). When w>1 this registers a wait with the replication coordinator
        // (no thread involved) and sends the response itself; otherwise we send it here
        // synchronously.
        if (statement == null && changesData(cmd.toLowerCase(), doc)
                && postWrite(ctx, doc, cmd, answer, requestId, coordinatorAtApply)) {
            return; // response will be sent asynchronously after the replication wait
        }

        sendResponse(ctx, requestId, answer);
    }

    // -- replication flow control: write parking (spec 3.4/3.5) --

    /**
     * The gate's parking hooks, shared by every connection of a manager (registered once per
     * manager). They only translate tokens into per-channel event-loop actions, so one
     * stateless instance serves all channels.
     */
    private static final WatchCursorManager.FlowControlHooks FLOW_CONTROL_HOOKS =
            new WatchCursorManager.FlowControlHooks() {
        @Override
        public void parkTokensReleased(List<Object> tokens) {
            forEachParkedChannel(tokens);
        }

        @Override
        public void parkedTokensTimedOut(List<Object> tokens) {
            forEachParkedChannel(tokens);
        }

        @Override
        public void parkedWritesNotPrimary(List<Object> tokens) {
            for (Object token : tokens) {
                if (!(token instanceof ParkToken parked)) {
                    continue;
                }

                Channel channel = parked.channel();
                MongoCommandHandler handler = channel.isActive()
                        ? channel.attr(PARKED_WRITES_HANDLER_KEY).get() : null;

                if (handler != null) {
                    channel.eventLoop().execute(() -> handler.answerParkedWritesNotPrimary(channel));
                }
            }
        }
    };

    private static void forEachParkedChannel(List<Object> tokens) {
        for (Object token : tokens) {
            if (!(token instanceof ParkToken parked)) {
                continue;
            }

            Channel channel = parked.channel();

            if (!channel.isActive()) {
                continue; // a dropped connection discarded its FIFO already
            }

            MongoCommandHandler handler = channel.attr(PARKED_WRITES_HANDLER_KEY).get();

            if (handler != null) {
                channel.eventLoop().execute(() -> handler.drainParked(channel));
            }
        }
    }

    /** Registers the shared parking hooks with this connection's manager, once per manager. */
    private void registerFlowControlHooks() {
        if (cursorManager != null) {
            cursorManager.registerFlowControlHooks(FLOW_CONTROL_HOOKS);
        }
    }

    /**
     * Parks a gated write while the gate is engaged, or appends ANY command that arrives behind
     * an already parked one - per-connection wire order (a read-after-write must observe the
     * write) leaves no other option. Returns true when the command must not execute now.
     */
    private boolean parkFlowControlledWrite(ChannelHandlerContext ctx, Map<String, Object> doc,
                                            String cmd, int requestId) {
        Channel channel = ctx.channel();
        java.util.ArrayDeque<ParkedCommand> fifo = channel.attr(PARKED_WRITES_KEY).get();

        if (channel.attr(LEDGER_WAIT_KEY).get() != null || fifo != null && !fifo.isEmpty()) {
            if (fifo == null) {
                fifo = new java.util.ArrayDeque<>();
                channel.attr(PARKED_WRITES_KEY).set(fifo);
            }

            fifo.addLast(new ParkedCommand(doc, cmd, requestId, cursorManager.flowControlNow()));
            // Counted like the first park: the max-wait ticker must stay alive while ANY command
            // of ANY connection is queued, and every queued command is decremented once when it
            // is executed or dropped. Counting only the first park per connection let the count
            // hit zero with commands still queued - the ticker stopped and max-wait silently
            // died for the rest of the run.
            cursorManager.noteFlowControlParkedWrite();

            if (handover != null && handover.isHolding()) {
                holdForHandover(ctx);
            }

            return true;
        }

        // #715: the primary is handing over, what changes data waits for the outcome
        if (waitsForHandover(doc, cmd)) {
            if (fifo == null) {
                fifo = new java.util.ArrayDeque<>();
                channel.attr(PARKED_WRITES_KEY).set(fifo);
            }

            fifo.addLast(new ParkedCommand(doc, cmd, requestId, cursorManager.flowControlNow()));
            cursorManager.noteFlowControlParkedWrite();
            holdForHandover(ctx);
            channel.config().setAutoRead(false);
            return true;
        }

        if (!GATED_WRITE_COMMANDS.contains(cmd.toLowerCase())) {
            return false;
        }

        // Same guard as postWrite: only a current primary with a replication coordinator brakes.
        // On a secondary or standalone no gate engages, and a replication-internal command never
        // reaches this point (none of them is a gated command).
        ReplicationCoordinator coordinator = replicationCoordinator();
        WatchCursorManager manager = cursorManager;

        if (coordinator == null || manager == null || !isCurrentPrimary()) {
            return false;
        }

        ReplicationFlowControl gate = manager.replicationFlowControl();

        // One gate token per channel, anchored to its oldest queued entry (see drainParked).
        if (!gate.parkIfEngaged(new ParkToken(channel), manager.flowControlNow())) {
            return false; // free gate: run right away, no race with a release
        }

        if (fifo == null) {
            fifo = new java.util.ArrayDeque<>();
            channel.attr(PARKED_WRITES_KEY).set(fifo);
            channel.attr(PARKED_WRITES_HANDLER_KEY).set(this);
            channel.attr(PARKED_WRITES_CTX_KEY).set(ctx);
        }

        fifo.addLast(new ParkedCommand(doc, cmd, requestId, manager.flowControlNow()));
        manager.noteFlowControlParkedWrite();

        // The real backpressure to the writer: stop reading from the socket. The kernel's TCP
        // buffer fills, the client driver blocks in send, and this node buffers nothing beyond
        // the events the write already produced.
        channel.config().setAutoRead(false);
        return true;
    }

    private boolean waitsForHandover(Map<String, Object> doc, String cmd) {
        String lower = cmd.toLowerCase(Locale.ROOT);
        return handover != null && handover.isHolding() && (lower.equals("committransaction") || changesData(lower, doc));
    }

    private void holdForHandover(ChannelHandlerContext ctx) {
        Channel channel = ctx.channel();
        channel.attr(PARKED_WRITES_HANDLER_KEY).set(this);
        channel.attr(PARKED_WRITES_CTX_KEY).set(ctx);
        handover.hold(channel, execute -> {
            if (execute) {
                drainParked(channel);
            } else {
                answerParkedWritesNotPrimary(channel);
            }
        });
    }

    /**
     * Release path (the gate opened), on the channel's event loop: run the FIFO in wire order
     * through the normal dispatch, postWrite included. If the gate re-closes mid-way, the next
     * command re-parks - keeping its original parkedAtMs, so max-wait still counts from the
     * FIRST park (spec 3.4 step 5) - and everything behind it stays waiting. An empty FIFO
     * turns auto-read back on.
     */
    private void drainParked(Channel channel) {
        java.util.ArrayDeque<ParkedCommand> fifo = channel.attr(PARKED_WRITES_KEY).get();
        ChannelHandlerContext ctx = channel.attr(PARKED_WRITES_CTX_KEY).get();

        // #568: a waiting repetition is ahead of everything here, reading stays off until it is answered
        if (fifo == null || ctx == null || channel.attr(LEDGER_WAIT_KEY).get() != null) {
            return;
        }

        if (fifo.isEmpty()) {
            channel.config().setAutoRead(true);
            return;
        }

        ReplicationFlowControl gate = flowControlGate();

        while (true) {
            // #568: the repetition of a running write is ahead of everything here
            if (channel.attr(LEDGER_WAIT_KEY).get() != null) {
                return;
            }

            ParkedCommand head = fifo.peek();

            if (head == null) {
                channel.config().setAutoRead(true);
                return;
            }

            if (waitsForHandover(head.doc(), head.cmd())) {
                holdForHandover(ctx);
                return;
            }

            if (gate != null && gate.isEngaged()) {
                // The gate is closed. The head runs only as a MAX-WAIT override - its entry time
                // anchors the wait to the FIRST park (spec 3.4 step 5), so a command that has
                // waited its full max-wait runs even though the gate is still engaged, while a
                // younger command stops the drain (its own max-wait releases it later).
                if (!parkedCommandExpiredByEntryTime(head)) {
                    // Re-arm the channel's token, anchored to the OLDEST remaining entry's park
                    // time - never a fresh clock reading, or a second write behind the first
                    // would inherit a restarted max-wait window. The overload keeps one token
                    // per channel: an already-armed token stays untouched. If the gate opened
                    // between the check and the park, run the head instead - otherwise it would
                    // sit unarmed under an open gate forever.
                    if (gate.parkIfEngaged(new ParkToken(channel), head.parkedAtMs())) {
                        return;
                    }
                    continue;
                }

                fifo.poll();
                cursorManager.noteFlowControlUnparkedWrites(1);
                executeParkedCommand(ctx, head);
                continue; // keep evaluating: the next head may have expired too
            }

            fifo.poll();
            cursorManager.noteFlowControlUnparkedWrites(1);
            executeParkedCommand(ctx, head);
        }
    }

    /**
     * Role change (spec 3.5): answer every parked command on this connection with
     * NotWritablePrimary (10107) and execute none of them. The client driver resolves the new
     * primary and retries, exactly as it does for any other not-primary error.
     */
    private void answerParkedWritesNotPrimary(Channel channel) {
        java.util.ArrayDeque<ParkedCommand> fifo = channel.attr(PARKED_WRITES_KEY).get();
        ChannelHandlerContext ctx = channel.attr(PARKED_WRITES_CTX_KEY).get();

        // behind a waiting repetition nothing is answered here, that keeps the order: they are refused as not primary when their turn comes
        if (fifo == null || ctx == null || fifo.isEmpty() || channel.attr(LEDGER_WAIT_KEY).get() != null) {
            return;
        }

        Map<String, Object> error = Doc.of(
                "ok", 0.0,
                "code", 10107,
                "codeName", "NotWritablePrimary",
                "errmsg", "node is not primary - the write was waiting and has not been executed");
        int dropped = 0;
        ParkedCommand entry;

        while ((entry = fifo.poll()) != null) {
            dropped++;
            String cmd = entry.cmd().toLowerCase(Locale.ROOT);

            if (cmd.equals("committransaction")) {
                // #715: not executed, and only the registry knows whether an earlier send of it was
                Map<String, Object> answer = handleCommitTransaction(entry.doc());
                boolean nothingCommitted = answer.get("errorLabels") instanceof List<?> labels
                        && labels.contains(TransactionRegistry.TRANSIENT);
                sendResponse(ctx, entry.requestId(), nothingCommitted ? notPrimaryForTransaction() : answer);
                continue;
            }

            // a transaction statement is answered as such: the client may restart the transaction (#658)
            sendResponse(ctx, entry.requestId(), isTransactionStatement(entry.doc(), cmd) ? notPrimaryForTransaction() : error);
        }

        cursorManager.noteFlowControlUnparkedWrites(dropped);
        channel.config().setAutoRead(true);
    }

    /** Runs one released parked command through the normal dispatch (postWrite included). */
    private void executeParkedCommand(ChannelHandlerContext ctx, ParkedCommand entry) {
        try {
            dispatchOpMsgNow(ctx, entry.doc(), entry.cmd(), entry.requestId());
        } catch (Exception e) {
            log.error("Error executing parked command {}: {}", entry.cmd(), LogRedaction.describe(e), LogRedaction.forLog(e));
            sendResponse(ctx, entry.requestId(), errorAnswer(e, ""));
        } finally {
            // Same rule as processOpMsg's finally: a replay runs on the event-loop thread
            // OUTSIDE that wrapper, so the per-command transaction context must be cleared here
            // too - otherwise the next command from another channel on this loop would inherit
            // this client's open-transaction snapshot.
            driver.setTransactionContext(null);
        }
    }

    // -- retryable writes: a repetition waiting for the first execution (#568) --

    /** package-private: tests shorten it */
    void setRetryableWaitMillis(long millis) {
        this.retryableWaitMillis = millis;
    }

    /**
     * Holds the repetition of a running write back without blocking the event loop. Later commands of the connection queue behind it (see
     * {@link #parkFlowControlledWrite}); it runs again, or is answered 24, on this channel's event loop.
     */
    private void awaitFirstExecution(ChannelHandlerContext ctx, ParkedCommand command, CompletableFuture<Void> running) {
        Channel channel = ctx.channel();
        // the gate's release looks for both when what queued behind this is parked again
        channel.attr(PARKED_WRITES_HANDLER_KEY).set(this);
        channel.attr(PARKED_WRITES_CTX_KEY).set(ctx);
        LedgerWait wait = new LedgerWait(command);
        channel.attr(LEDGER_WAIT_KEY).set(wait);
        channel.config().setAutoRead(false);
        wait.timeout = channel.eventLoop().schedule(() -> endLedgerWait(ctx, wait, true), retryableWaitMillis, TimeUnit.MILLISECONDS);
        running.whenComplete((ignored, error) -> channel.eventLoop().execute(() -> endLedgerWait(ctx, wait, false)));
    }

    private void endLedgerWait(ChannelHandlerContext ctx, LedgerWait wait, boolean timedOut) {
        Channel channel = ctx.channel();

        // already ended, or the connection is gone
        if (!channel.attr(LEDGER_WAIT_KEY).compareAndSet(wait, null)) {
            return;
        }

        try {
            if (timedOut) {
                sendResponse(ctx, wait.command.requestId(), Doc.of("ok", 0.0, "code", 24, "codeName", "LockTimeout",
                        "errmsg", "the first execution of this retryable write is still running"));
            } else {
                wait.timeout.cancel(false);

                if (waitsForHandover(wait.command.doc(), wait.command.cmd())) {
                    // #715: ahead of what queued behind it
                    java.util.ArrayDeque<ParkedCommand> fifo = channel.attr(PARKED_WRITES_KEY).get();

                    if (fifo == null) {
                        fifo = new java.util.ArrayDeque<>();
                        channel.attr(PARKED_WRITES_KEY).set(fifo);
                    }

                    fifo.addFirst(wait.command);
                    cursorManager.noteFlowControlParkedWrite();
                    holdForHandover(ctx);
                } else {
                    executeParkedCommand(ctx, wait.command);
                }
            }
        } finally {
            resumeAfterWait(channel);
        }
    }

    private void resumeAfterWait(Channel channel) {
        // executing may have started the next wait
        if (channel.attr(LEDGER_WAIT_KEY).get() == null) {
            if (channel.attr(PARKED_WRITES_KEY).get() == null) {
                channel.config().setAutoRead(true);
            } else {
                drainParked(channel);
            }
        }
    }

    // -- #715: commands answered once a handover is over --

    /**
     * Runs the reply on this channel's event loop once the handover is over. Later commands of the connection queue behind, as behind
     * a waiting repetition. The reply runs also when the connection is gone.
     */
    private void answerAfterHandover(ChannelHandlerContext ctx, CompletableFuture<PrimaryHandover.Outcome> done,
                                     java.util.function.Consumer<PrimaryHandover.Outcome> reply) {
        Channel channel = ctx.channel();
        channel.attr(PARKED_WRITES_HANDLER_KEY).set(this);
        channel.attr(PARKED_WRITES_CTX_KEY).set(ctx);
        LedgerWait wait = new LedgerWait(null);
        channel.attr(LEDGER_WAIT_KEY).set(wait);
        channel.config().setAutoRead(false);
        done.whenComplete((outcome, error) -> channel.eventLoop().execute(() -> {
            try {
                reply.accept(outcome);
            } finally {
                if (channel.attr(LEDGER_WAIT_KEY).compareAndSet(wait, null)) {
                    resumeAfterWait(channel);
                }
            }
        }));
    }

    private ReplicationFlowControl flowControlGate() {
        WatchCursorManager manager = cursorManager;
        return manager == null ? null : manager.replicationFlowControl();
    }

    /** True when the entry's ORIGINAL max-wait elapsed (anchored to the first park, spec 3.4). */
    private boolean parkedCommandExpiredByEntryTime(ParkedCommand entry) {
        WatchCursorManager manager = cursorManager;
        return manager != null
                && entry.parkedAtMs() + manager.flowControlMaxWaitMs() <= manager.flowControlNow();
    }

    private void processGetMore(ChannelHandlerContext ctx, Map<String, Object> doc, int requestId) {
        long cursorId = ((Number) doc.get("getMore")).longValue();
        int maxTimeMs = doc.containsKey("maxTimeMS") ? ((Number) doc.get("maxTimeMS")).intValue() : 5000;
        String collection = (String) doc.get("collection");
        String db = (String) doc.get("$db");
        int batchSize = doc.get("batchSize") instanceof Number n ? n.intValue() : 0;

        if (!mayUseCursor(cursorId)) {
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 13, "codeName", "Unauthorized",
                    "errmsg", "not authorized on " + db + " to execute command getMore"));
            return;
        }
        if (!mayContinueChangeStream(cursorId)) {
            cursorManager.killCursor(cursorId);
            cursorOwners.remove(cursorId);
            channelCursors.remove(cursorId);
            sendResponse(ctx, requestId, deny(doc, "getMore", db == null ? "admin" : db));
            return;
        }

        // Use the client's requested wait time directly — capping to 2000ms caused
        // unnecessary empty round-trips that increased change stream event latency.
        int effectiveWaitMs = maxTimeMs;

        // #389: an ended-and-removed change stream still takes the watch path within its grace,
        // where it is answered 286 - the generic path below would answer it as exhausted.
        if (cursorManager.hasCursor(cursorId) || cursorManager.isEndedWatchCursor(cursorId)) {
            // Async getMore for watch/tailable cursors
            CompletableFuture<List<Map<String, Object>>> future = cursorManager.getMore(cursorId, effectiveWaitMs, batchSize);

            future.whenComplete((batch, error) -> {
                Map<String, Object> answer;
                if (error != null) {
                    Throwable cause = error instanceof java.util.concurrent.CompletionException && error.getCause() != null
                                      ? error.getCause() : error;

                    if (cause instanceof WatchCursorManager.ChangeStreamHistoryLostException) {
                        // Same code the replication resume gate uses: the client has to tell
                        // "the window is gone, resync" apart from an ordinary failure, which a
                        // bare errmsg does not allow.
                        //
                        // Not an ERROR: this is a protocol-defined answer the client handles by
                        // re-establishing its stream. Resume tokens do not survive a change of
                        // primary (#361), so every failover and every rolling restart produces
                        // one of these per change stream - on a bus with a few dozen
                        // participants that is a three-digit burst of alarm noise burying real
                        // errors. Same reasoning as #331 for the IOException family.
                        long occurrence = cursorManager.recordHistoryLost();

                        if (cursorManager.shouldReport(occurrence)) {
                            log.info("getMore on cursor {}: {} - client re-establishes the stream"
                                     + " (occurrence {} of the current burst)",
                                     cursorId, cause.getMessage(), occurrence);
                        } else {
                            log.debug("getMore on cursor {}: {} - client re-establishes the stream",
                                      cursorId, cause.getMessage());
                        }
                        answer = Doc.of("ok", 0.0, "code", 286, "codeName", "ChangeStreamHistoryLost",
                                        "errmsg", cause.getMessage());
                    } else if (cause instanceof WatchCursorManager.TailableCursorEndedException ended) {
                        log.info("getMore on tailable cursor {}: {} (code {})", cursorId, ended.getCodeName(), ended.getCode());
                        answer = Doc.of("ok", 0.0, "code", ended.getCode(), "codeName", ended.getCodeName(),
                                        "errmsg", ended.getMessage());
                    } else {
                        log.error("getMore error for cursor {}: {}", cursorId, LogRedaction.describe(error));
                        answer = Doc.of("ok", 0.0, "errmsg", cause.getMessage());
                    }
                } else {
                    log.debug("getMore returning {} events for cursor {}", batch.size(), cursorId);
                    var cursor = Doc.of("nextBatch", batch, "ns", db + "." + collection, "id", cursorId);
                    answer = Doc.of("ok", 1.0, "cursor", cursor);
                }
                // Dispatch back to Netty event loop to avoid interleaved writes
                // from the CompletableFuture thread and the I/O thread
                final Map<String, Object> finalAnswer = answer;
                ctx.channel().eventLoop().execute(() -> sendResponse(ctx, requestId, finalAnswer));
            });
        } else if (findCursorRegistry.containsKey(cursorId)) {
            // Server-side find cursor — return next batch from the retained (bounded) window.
            // Invariant: whenever a cursor is present in findCursorRegistry, state.remaining is
            // non-empty (established at creation in processFindDirect, maintained below).
            FindCursorRegistry.FindCursorState state = findCursorRegistry.get(cursorId);
            state.lastAccessed = System.currentTimeMillis();

            int count = Math.min(state.batchSize, state.remaining.size());
            List<Map<String, Object>> batch = new ArrayList<>(state.remaining.subList(0, count));
            state.remaining.subList(0, count).clear();

            if (state.remaining.isEmpty()) {
                // Window boundary: refill now to distinguish "truly exhausted" from "more
                // documents exist beyond this window" before deciding whether to close the
                // cursor. Refilling here (rather than waiting for the client's next getMore)
                // avoids both a spurious id:0 close that would drop remaining documents and
                // a spurious extra empty round-trip.
                refillFindCursorWindow(state);
            }

            long returnCursorId = state.remaining.isEmpty() ? 0L : cursorId;
            if (returnCursorId == 0L) {
                findCursorRegistry.remove(cursorId);
                channelCursors.remove(cursorId);
                cursorOwners.remove(cursorId);
            }

            var cursor = Doc.of("nextBatch", batch, "ns", state.db + "." + state.collection, "id", returnCursorId);
            sendResponse(ctx, requestId, Doc.of("ok", 1.0, "cursor", cursor));
        } else {
            // Regular cursor - use driver
            try {
                int cmdMsgId = driver.runCommand(new GenericCommand(driver).fromMap(doc));
                var result = driver.readSingleAnswer(cmdMsgId);
                Map<String, Object> answer = Doc.of("ok", 1.0);
                if (result != null) answer.putAll(result);
                sendResponse(ctx, requestId, answer);
            } catch (Exception e) {
                log.error("getMore error: {}", LogRedaction.describe(e));
                sendResponse(ctx, requestId, errorAnswer(e, ""));
            }
        }
    }

    /** True when an aggregate command's first pipeline stage is $currentOp. */
    @SuppressWarnings("unchecked")
    private boolean isCurrentOpPipeline(Map<String, Object> doc) {
        Object p = doc.get("pipeline");
        return p instanceof List<?> pipeline && !pipeline.isEmpty()
            && pipeline.get(0) instanceof Map<?, ?> first && first.containsKey("$currentOp");
    }

    /** An aggregate whose pipeline opens with $changeStream - a change stream registration. */
    private static boolean isChangeStreamRegistration(Map<String, Object> doc) {
        Object p = doc.get("pipeline");
        return p instanceof List<?> pipeline && !pipeline.isEmpty()
            && pipeline.get(0) instanceof Map<?, ?> first && first.containsKey("$changeStream");
    }

    /** The resumeAfter/startAfter token of a change stream registration, or null if it starts fresh. */
    private static Object changeStreamResumeToken(Map<String, Object> doc) {
        Object first = ((List<?>) doc.get("pipeline")).get(0);
        Object spec = ((Map<?, ?>) first).get("$changeStream");

        if (!(spec instanceof Map<?, ?> changeStream)) {
            return null;
        }

        Object token = changeStream.get("resumeAfter");
        return token != null ? token : changeStream.get("startAfter");
    }

    /**
     * db.currentOp(): answer the $currentOp pipeline from the live op registry. Follow-up
     * $match stages (mongosh appends the currentOp filter as one) are applied; any other
     * follow-up stage is refused loudly rather than silently ignored.
     */
    @SuppressWarnings("unchecked")
    private Map<String, Object> processCurrentOpAggregation(Map<String, Object> doc) {
        List<Map<String, Object>> pipeline = (List<Map<String, Object>>) doc.get("pipeline");
        List<Map<String, Object>> ops = visibleOps();

        for (int i = 1; i < pipeline.size(); i++) {
            Map<String, Object> stage = pipeline.get(i);
            Object match = stage.get("$match");

            if (match instanceof Map<?, ?> m) {
                ops.removeIf(o -> !de.caluga.morphium.driver.inmem.QueryHelper
                    .matchesQuery((Map<String, Object>) m, o, null));
            } else {
                return Doc.of("ok", 0.0, "code", 40324, "errmsg",
                        "PoppyDB supports only $match after $currentOp, got: " + stage.keySet());
            }
        }

        String db = doc.get("$db") instanceof String s ? s : "admin";
        return Doc.of("cursor", Doc.of("firstBatch", ops, "id", 0L, "ns", db + ".$cmd.aggregate"),
                "ok", 1.0);
    }

    /** Triggers the configured on-demand dump and answers right away (#317): the dump itself
     * runs on its own thread - a large dump must neither stall this event loop nor keep the
     * client waiting. {@code status} tells the caller whether this command started a dump
     * ("started") or found one already running ("alreadyRunning"); either way nothing is
     * queued. Whether the dump then succeeded is only visible in the server log (and, for the
     * completion timestamp, in dumpStatus). */
    private Map<String, Object> processDumpNow() {
        if (dumpNowAction == null) {
            return Doc.of("ok", 0.0, "code", 72, "codeName", "InvalidOptions",
                    "errmsg", "no dump directory configured - start the server with --dump-dir");
        }

        try {
            return Doc.of("ok", 1.0, "status", dumpNowAction.getAsBoolean() ? "started" : "alreadyRunning");
        } catch (Exception e) {
            log.error("dumpNow could not be started: {}", e.getMessage(), e);
            return Doc.of("ok", 0.0, "errmsg", "dump could not be started: " + e.getMessage());
        }
    }

    /**
     * {@code shutdown} (#356): stops this node through the wired action. Answers first, then
     * runs the action on its own thread once the reply has left the channel - never on the event
     * loop, which {@code PoppyDB.shutdown()} awaits and would therefore deadlock against.
     *
     * <p>On a primary the node steps down first unless {@code force} is set, so a scripted
     * rolling restart hands leadership over instead of black-holing writes for a full election
     * timeout. Before the step-down the node parks new writes and waits for its secondaries to catch
     * up (see {@link PrimaryHandover}), at most {@code timeoutSecs} (mongod default 15, capped at 60);
     * it refuses re-election for 60s afterwards. Static-config primaries (no election manager) have
     * nothing to hand over to and stop right away.
     *
     * <p>Authentication: this is deliberately not a pre-auth command, so with {@code --auth} only
     * an authenticated connection can stop the node. Auth is binary here - there is no role
     * model - so any authenticated user can; documented as such.
     */
    private void processShutdown(ChannelHandlerContext ctx, Map<String, Object> doc, int requestId) {
        if (shutdownAction == null) {
            sendResponse(ctx, requestId, Doc.of("ok", 0.0, "code", 115, "codeName", "CommandNotSupported",
                    "errmsg", "shutdown over the wire is not available on this server - no shutdown action "
                    + "is wired; stop the process instead"));
            return;
        }

        boolean force = isTruthy(doc.get("force"));
        int timeoutSecs = doc.get("timeoutSecs") instanceof Number n ? n.intValue() : 15;
        String client = String.valueOf(ctx.channel().remoteAddress());
        log.info("shutdown requested over the wire by {} (force={}, timeoutSecs={})", client, force, timeoutSecs);

        if (force && handover != null) {
            handover.skipOnShutdown();
        }

        if (!force && handover != null && electionManager != null && electionManager.isLeader() && electionManager.getPeerCount() > 0) {
            long catchUpMs = Math.clamp(timeoutSecs, 0, MAX_CATCH_UP_SECS) * 1000L;
            CompletableFuture<PrimaryHandover.Outcome> done = handover.startForShutdown(60, catchUpMs);

            if (done == null) {
                sendResponse(ctx, requestId, handoverRunning());
                return;
            }

            answerAfterHandover(ctx, done, outcome -> {
                if (electionManager.isLeader()) {
                    sendResponse(ctx, requestId, couldNotStepDown());
                } else {
                    answerShutdown(ctx, requestId, client);
                }
            });
            return;
        }

        if (!force && electionManager != null && electionManager.isLeader()) {
            // 60s no-election window like replSetStepDown's default: this node is going away,
            // it must not win the election it just triggered while the shutdown is still running
            boolean steppedDown;

            try {
                steppedDown = electionManager.stepDown(60, timeoutSecs, false);
            } catch (Exception e) {
                log.error("step-down before shutdown failed: {}", e.getMessage(), e);
                steppedDown = false;
            }

            if (!steppedDown) {
                sendResponse(ctx, requestId, couldNotStepDown());
                return;
            }
        }

        answerShutdown(ctx, requestId, client);
    }

    private static Map<String, Object> couldNotStepDown() {
        return Doc.of("ok", 0.0, "code", 262, "codeName", "ExceededTimeLimit",
                "errmsg", "shutdown failed: could not step down - retry with force:true to stop without handing over");
    }

    private static Map<String, Object> handoverRunning() {
        return Doc.of("ok", 0.0, "code", 117, "codeName", "ConflictingOperationInProgress",
                "errmsg", "a handover of the primary is already in progress");
    }

    private void answerShutdown(ChannelHandlerContext ctx, int requestId, String client) {
        // The listener fires once the reply is written (or the write failed - the client is gone
        // either way and the node still stops). From there the action runs on a plain thread.
        sendResponse(ctx, requestId, Doc.of("ok", 1.0)).addListener(written -> {
            Thread t = new Thread(() -> {
                try {
                    shutdownAction.run();
                } catch (Exception e) {
                    log.error("shutdown requested by {} failed: {}", client, e.getMessage(), e);
                }
            }, "poppydb-shutdown");
            t.setDaemon(false);
            t.start();
        });
    }

    private static boolean isTruthy(Object v) {
        return Boolean.TRUE.equals(v) || (v instanceof Number n && n.intValue() != 0);
    }

    /** {@code getLog} (#356) in mongod's shape: {@code "*"} lists the names, {@code global} is the
     * in-memory ring buffer, {@code startupWarnings} the real ones. */
    private Map<String, Object> processGetLog(Map<String, Object> doc) {
        if (!(doc.get("getLog") instanceof String name)) {
            return Doc.of("ok", 0.0, "code", 14, "codeName", "TypeMismatch",
                    "errmsg", "Argument to getLog must be of type String");
        }

        switch (name) {
            case "*":
                return Doc.of("names", List.of("global", "startupWarnings"), "ok", 1.0);

            case "global": {
                List<String> lines = logBuffer == null ? List.of() : logBuffer.lines();
                long total = logBuffer == null ? 0L : logBuffer.totalLinesWritten();
                return Doc.of("totalLinesWritten", total, "log", lines, "ok", 1.0);
            }

            case "startupWarnings": {
                List<String> warnings = startupWarningsSupplier == null ? List.of() : startupWarningsSupplier.get();
                return Doc.of("totalLinesWritten", (long) warnings.size(), "log", warnings, "ok", 1.0);
            }

            default:
                return Doc.of("ok", 0.0, "code", 96, "codeName", "OperationFailed",
                        "errmsg", "no RamLog named: " + name);
        }
    }

    // Keys of a get/setParameter document that are not parameter names: the command itself, the
    // wire-level $-fields and the generic command options every command may carry.
    private static final Set<String> PARAMETER_COMMAND_KEYS = Set.of("getparameter", "setparameter",
            "lsid", "comment", "maxtimems", "apiversion", "apistrict", "apideprecationerrors",
            "allparameters", "showdetails");

    private static final String FEATURE_COMPATIBILITY_VERSION = "5.0";

    private static List<String> parameterNames(Map<String, Object> doc) {
        List<String> names = new ArrayList<>();

        for (String k : doc.keySet()) {
            if (!k.startsWith("$") && !PARAMETER_COMMAND_KEYS.contains(k.toLowerCase())) {
                names.add(k);
            }
        }

        return names;
    }

    /** The parameters this server knows, with their current values. */
    private Map<String, Object> knownParameters() {
        Map<String, Object> known = new LinkedHashMap<>();
        known.put("featureCompatibilityVersion", Doc.of("version", FEATURE_COMPATIBILITY_VERSION));
        known.put("logLevel", de.caluga.poppydb.LogRingBuffer.currentVerbosity());
        return known;
    }

    private Map<String, Object> processGetParameter(Map<String, Object> doc) {
        Map<String, Object> known = knownParameters();
        Map<String, Object> answer = new LinkedHashMap<>();

        if ("*".equals(doc.get("getParameter")) || isTruthy(doc.get("allParameters"))) {
            answer.putAll(known);
        } else {
            for (String name : parameterNames(doc)) {
                if (!known.containsKey(name)) {
                    return Doc.of("ok", 0.0, "code", 72, "codeName", "InvalidOptions",
                            "errmsg", "no option found to get: " + name);
                }

                answer.put(name, known.get(name));
            }

            if (answer.isEmpty()) {
                return Doc.of("ok", 0.0, "code", 72, "codeName", "InvalidOptions", "errmsg", "no option found to get");
            }
        }

        answer.put("ok", 1.0);
        return answer;
    }

    /** {@code setParameter} (#356): {@code logLevel} 0..5 as in mongod, mapped onto the Logback
     * root logger (0 = INFO, 1-2 = DEBUG, 3+ = TRACE) - raising a node to DEBUG without a restart
     * is the natural companion of the getLog buffer. Logback has fewer levels than mongod has
     * verbosities, so the effective value is quantized: getParameter (and the {@code was} field)
     * read back 0, 1 or 3, never 2, 4 or 5. Nothing else is settable at runtime. */
    private Map<String, Object> processSetParameter(Map<String, Object> doc) {
        List<String> names = parameterNames(doc);

        if (names.isEmpty()) {
            return Doc.of("ok", 0.0, "code", 72, "codeName", "InvalidOptions", "errmsg", "no parameter to set");
        }

        Map<String, Object> answer = new LinkedHashMap<>();

        for (String name : names) {
            if (!"logLevel".equals(name)) {
                return Doc.of("ok", 0.0, "code", 72, "codeName", "InvalidOptions",
                        "errmsg", "attempted to set unrecognized parameter [" + name + "], use help:true to see options");
            }

            Object v = doc.get(name);

            if (!(v instanceof Number n) || n.intValue() < 0 || n.intValue() > 5 || n.intValue() != n.doubleValue()) {
                return Doc.of("ok", 0.0, "code", 2, "codeName", "BadValue",
                        "errmsg", "logLevel must be an integer between 0 and 5, got: " + v);
            }

            int was = de.caluga.poppydb.LogRingBuffer.currentVerbosity();

            if (!de.caluga.poppydb.LogRingBuffer.setVerbosity(n.intValue())) {
                return Doc.of("ok", 0.0, "code", 115, "codeName", "CommandNotSupported",
                        "errmsg", "logLevel cannot be changed at runtime: SLF4J is not bound to Logback in this JVM");
            }

            log.info("logLevel set to {} over the wire (was {})", n.intValue(), was);
            answer.put("was", was);
        }

        answer.put("ok", 1.0);
        return answer;
    }

    /** Every command name this server answers: wire-level handlers plus the driver's commands. */
    private Map<String, Object> processListCommands() {
        java.util.TreeSet<String> names = new java.util.TreeSet<>(driver.getSupportedCommandNames());
        names.addAll(List.of("hello", "isMaster", "ping", "buildInfo", "getCmdLineOpts",
                "getFreeMonitoringStatus", "getLog", "getParameter", "setParameter", "listDatabases", "serverStatus",
                "currentOp", "killOp", "listCommands", "hostInfo", "connectionStatus", "whatsmyuri",
                "replSetGetStatus", "replSetGetConfig", "replSetStepDown", "replSetFreeze",
                RestoreStatus.COMMAND, "poppyAcceptPartialRestore",
                "saslStart", "saslContinue", "logout", "endSessions", "startSession", "refreshSessions", "killSessions",
                "killCursors", "getMore", "insert", "find", "update", "delete", "count", "distinct",
                "aggregate", "createIndexes", "bulkWrite", "abortTransaction", "commitTransaction",
                "registerMessagingCollection", "unregisterMessagingSubscriber", "getMessagingStats",
                "dbHash", "validate", "dumpNow", "dumpStatus"));

        // The driver's reflection scan lists every MongoCommand class, shutdown included - but
        // the embedded driver's answer to it is a refusal. Only advertise what this server can
        // actually do (#356): a command that is guaranteed to fail must not appear here.
        if (shutdownAction == null) {
            names.remove("shutdown");
        }

        // Explicitly refused commands are not "supported" in any sense a caller cares about
        for (String n : new ArrayList<>(names)) {
            if (UNSUPPORTED_COMMANDS.containsKey(n.toLowerCase())) {
                names.remove(n);
            }
        }

        Map<String, Object> commands = new LinkedHashMap<>();

        for (String n : names) {
            commands.put(n, Doc.of("help", ""));
        }

        return Doc.of("commands", commands, "ok", 1.0);
    }

    private Map<String, Object> processHostInfo() {
        String hostname;

        try {
            hostname = java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            hostname = "localhost";
        }

        Runtime rt = Runtime.getRuntime();
        Doc system = Doc.of();
        system.put("currentTime", new Date());
        system.put("hostname", hostname);
        system.put("cpuAddrSize", 64);
        system.put("memSizeMB", rt.maxMemory() / (1024 * 1024));
        system.put("memLimitMB", rt.maxMemory() / (1024 * 1024));
        system.put("numCores", rt.availableProcessors());
        system.put("cpuArch", System.getProperty("os.arch"));
        system.put("numaEnabled", false);
        Doc os = Doc.of("type", System.getProperty("os.name"),
                "name", System.getProperty("os.name"),
                "version", System.getProperty("os.version"));
        Doc extra = Doc.of("javaVersion", System.getProperty("java.version"), "poppydb", true);
        return Doc.of("system", system, "os", os, "extra", extra, "ok", 1.0);
    }

    /** rs.conf(): the replica-set configuration reconstructed from seeds and priorities. */
    private Map<String, Object> processReplSetGetConfig() {
        if (rsName == null || rsName.isEmpty()) {
            return Doc.of("ok", 0.0, "code", 76, "codeName", "NoReplicationEnabled",
                    "errmsg", "not running with --replSet");
        }

        List<Map<String, Object>> members = new ArrayList<>();
        int id = 0;

        for (String h : hosts) {
            Doc member = Doc.of();
            member.put("_id", id++);
            member.put("host", h);
            member.put("arbiterOnly", false);
            member.put("buildIndexes", true);
            member.put("hidden", false);
            member.put("priority", rsPriorities == null ? 50 : rsPriorities.getOrDefault(h, 50));
            member.put("tags", Doc.of());
            member.put("secondaryDelaySecs", 0L);
            member.put("votes", 1);
            members.add(member);
        }

        long term = 0;

        if (electionManager != null && electionManager.getStats().get("term") instanceof Number n) {
            term = n.longValue();
        }

        Doc config = Doc.of();
        config.put("_id", rsName);
        config.put("version", 1);
        config.put("term", term);
        config.put("protocolVersion", 1L);
        config.put("members", members);
        config.put("settings", Doc.of());
        return Doc.of("config", config, "ok", 1.0);
    }

    private Map<String, Object> processKillCursors(Map<String, Object> doc) {
        List<Long> cursorsToKill = new ArrayList<>();
        Object cursorsObj = doc.get("cursors");
        if (cursorsObj instanceof List) {
            for (Object cursorIdObj : (List<?>) cursorsObj) {
                if (cursorIdObj instanceof Number) {
                    cursorsToKill.add(((Number) cursorIdObj).longValue());
                }
            }
        }

        List<Long> killed = new ArrayList<>();
        List<Long> notFound = new ArrayList<>();

        for (Long cursorId : cursorsToKill) {
            if (!mayUseCursor(cursorId)) {
                // report it like a cursor that cannot be killed and leave it alive, so the
                // answer tells nothing about somebody else's cursor
                notFound.add(cursorId);
            } else if (findCursorRegistry.remove(cursorId) != null) {
                killed.add(cursorId);
                channelCursors.remove(cursorId);
                cursorOwners.remove(cursorId);
            } else if (cursorManager.killCursor(cursorId)) {
                killed.add(cursorId);
                channelCursors.remove(cursorId);
                cursorOwners.remove(cursorId);
            } else {
                notFound.add(cursorId);
            }
        }

        return Doc.of("ok", 1.0, "cursorsKilled", killed, "cursorsNotFound", notFound,
                "cursorsAlive", List.of(), "cursorsUnknown", List.of());
    }

    /**
     * Process commands asynchronously - handles write concern waits without blocking Netty I/O threads.
     */
    @SuppressWarnings("unchecked")
    private void processDefaultCommandAsync(ChannelHandlerContext ctx, Map<String, Object> doc,
                                            String cmd, int requestId, RetryableExecution retryable) {
        try {
            // The primary/readPreference/transaction middleware (preDispatch) has already
            // run in processOpMsg before this generic path was chosen — do not repeat it here.

            // Check for change stream aggregation
            if (doc.containsKey("pipeline")) {
                Object pipelineObj = doc.get("pipeline");
                if (pipelineObj instanceof List && !((List<?>) pipelineObj).isEmpty()) {
                    Object firstStage = ((List<?>) pipelineObj).get(0);
                    if (firstStage instanceof Map && ((Map<?, ?>) firstStage).containsKey("$changeStream")) {
                        sendResponse(ctx, requestId, processChangeStream(doc, String.valueOf(ctx.channel().remoteAddress())));
                        return;
                    }
                }
            }

            // the leadership the write is applied under, see postWrite
            ReplicationCoordinator coordinatorAtApply = replicationCoordinator();

            // the server owns its tailable cursors, the driver only runs the find and reports the later inserts
            if (cmd.equalsIgnoreCase("find") && Boolean.TRUE.equals(doc.get("tailable"))) {
                sendResponse(ctx, requestId, openTailableCursor(doc));
                return;
            }

            // Execute command
            int cmdMsgId = driver.runCommand(new GenericCommand(driver).fromMap(doc));
            var result = driver.readSingleAnswer(cmdMsgId);

            Map<String, Object> answer = Doc.of("ok", 1.0);
            if (result != null) answer.putAll(result);

            if (retryable != null) {
                retryable.answered(answer);
            }

            // a cursor the generic path created (aggregate, listCollections, ...) remembers its owner
            if (answer.get("cursor") instanceof Map<?, ?> cursorDoc
                    && cursorDoc.get("id") instanceof Number n && n.longValue() != 0L) {
                cursorOwners.record(n.longValue(), authenticatedUser);
            }

            // The driver's serverStatus counts its internal connection borrows - overlay the
            // real client-socket gauges the server knows (Netty channel group).
            if (cmd.equals("serverStatus") && connectionCountSupplier != null) {
                int current = connectionCountSupplier.getAsInt();
                long created = connectionsCreatedSupplier == null ? current : connectionsCreatedSupplier.getAsLong();
                Doc connections = Doc.of("current", current,
                        "available", Math.max(0, 1000000 - current), "totalCreated", created);
                if (memberConnectionCountSupplier != null) {
                    connections.put("members", memberConnectionCountSupplier.getAsInt());
                }
                if (connectionsRejectedSupplier != null) {
                    connections.put("rejected", connectionsRejectedSupplier.getAsLong());
                }
                answer.put("connections", connections);
            }

            // #380 instrumentation: the change stream registration counters (see
            // WatchCursorManager.changeStreamStats), so a client can read the rate on demand.
            if (cmd.equals("serverStatus") && cursorManager != null) {
                answer.put("changeStreams", cursorManager.changeStreamStats());
                // Replication flow control: whether writers are being braked right now, by which
                // secondary, and the accumulated wait - the operator's view of the gate.
                answer.put("poppyFlowControl", cursorManager.replicationFlowControl().statusSnapshot());
            }

            // Write-concern waits: how many w>=2 writes of THIS node are waiting for a secondary
            // right now, and how the finished ones ended since process start. Through the
            // coordinator (resolved live) so a leadership change is reflected at once; a node
            // without one has nothing waiting but still reports the counters it collected while
            // it was primary.
            if (cmd.equals("serverStatus")) {
                ReplicationCoordinator statusCoordinator = replicationCoordinator();
                answer.put("writeConcernWaits", statusCoordinator != null
                        ? statusCoordinator.getWaitStats()
                        : writeConcernWaitStats != null
                                ? writeConcernWaitStats.snapshot(0, 0)
                                : WriteConcernWaitStats.emptySnapshot());
            }

            // Promote the identity of THIS SASL conversation once the driver confirms it
            // succeeded. done:true covers both skipEmptyExchange and the empty third round trip.
            if (cmd.equals("saslStart") && Double.valueOf(1.0).equals(answer.get("ok"))) {
                Object convId = answer.get("conversationId");
                Object name = extractSaslUser(doc.get("payload"));

                if (convId instanceof Number n && name instanceof String s) {
                    String db = doc.get("$db") instanceof String d ? d : "admin";
                    pendingAuthConversations.put(n.intValue(), new AuthenticatedUser(db, s));
                }
            } else if (cmd.equals("saslContinue")) {
                Integer convId = doc.get("conversationId") instanceof Number n ? n.intValue() : null;

                if (convId != null && Double.valueOf(1.0).equals(answer.get("ok"))
                        && Boolean.TRUE.equals(answer.get("done"))) {
                    AuthenticatedUser verified = pendingAuthConversations.remove(convId);

                    if (verified != null) {
                        pendingAuthConversations.clear();
                        authenticatedUser = verified;
                        log.debug("connection authenticated as {}@{}", verified.name(), verified.db());
                    }
                } else if (convId != null && !Double.valueOf(1.0).equals(answer.get("ok"))) {
                    // a failed exchange may never be promoted later
                    pendingAuthConversations.remove(convId);
                }
            }

            // Note: messaging cursors are notified of inserts via the normal change stream callback chain.
            // The fast-path infrastructure is in place (notifyMessagingCursorsOnInsert) but disabled
            // to avoid duplicate delivery. Enable when proper coordination is implemented.

            // Notify messaging cursors when a lock is deleted (exclusive message released).
            // This allows other subscribers to re-poll for the now-available message
            // without needing a separate lock-monitor change stream connection.
            // NOTE: "delete" is normally taken by the direct-dispatch path in dispatchOpMsg,
            // which does the same call itself - this stays for any route that still lands here.
            if (cmd.equalsIgnoreCase("delete")) {
                onceVisible(() -> notifyMessagingCursorsOnLockDelete(doc));
            }

            // Shared write-concern handling (w>1 registers a wait with the replication
            // coordinator, which costs no thread, and sends the response itself).
            if (statement == null && changesData(cmd.toLowerCase(), doc)
                    && postWrite(ctx, doc, cmd, answer, requestId, coordinatorAtApply)) {
                return; // Response will be sent asynchronously
            }

            // No replication wait needed - send response immediately
            sendResponse(ctx, requestId, answer);

        } catch (Exception e) {
            // the driver wraps a StackOverflowError of a command that reads a too deeply nested document
            if (MongoWireProtocolEncoder.causedByStackOverflow(e)) {
                log.warn("Refused {} (requestId={}): StackOverflowError", cmd, requestId);
                sendResponse(ctx, requestId, MongoWireProtocolEncoder.documentTooDeepError());
                return;
            }

            // Handle duplicate key errors
            String duplicateKeyMsg = findDuplicateKeyError(e);
            if (duplicateKeyMsg != null) {
                var writeError = Doc.of("index", 0, "code", 11000, "errmsg", "E11000 duplicate key error: " + duplicateKeyMsg);
                Map<String, Object> duplicate = Doc.of("ok", 1.0, "n", 0, "writeErrors", List.of(writeError));

                if (retryable != null) {
                    retryable.answered(duplicate);
                }

                sendResponse(ctx, requestId, duplicate);
                return;
            }

            String errorMsg = getDeepestCauseMessage(e);
            log.error("Error executing command {} (code {}): {}", cmd, deepestMongoCode(e), LogRedaction.describeRoot(e), LogRedaction.forLog(e));
            Doc response = Doc.of("ok", 0.0, "errmsg", errorMsg != null ? errorMsg : "Command failed: " + cmd);
            // Preserve the MongoDB error code when the failure carries one (#373), so a client can
            // act on it - retry it, classify it, surface it. The fast paths keep the code
            // (processInsertDirect's writeErrors, the typed rejections above); this generic
            // catch-all used to drop it, handing the client an ok:0 with only a message and a null
            // mongoCode after checkForError.
            Object mongoCode = deepestMongoCode(e);
            if (mongoCode != null) {
                response.put("code", mongoCode);

                if (Integer.valueOf(15).equals(mongoCode)) {
                    response.put("codeName", "Overflow");
                }

                putCodeName(response, e);
            }
            putErrInfo(response, e);

            if (retryable != null) {
                retryable.failed(e, response);
            }

            sendResponse(ctx, requestId, response);
        }
    }

    /**
     * The deepest {@link MorphiumDriverException#getMongoCode()} in a cause chain, or {@code null}
     * when none carries one (#373). Walks to the deepest coded exception, mirroring
     * {@link #getDeepestCauseMessage} taking the deepest meaningful message, so the code and the
     * message describe the same origin. Package-private for a direct unit test.
     */
    static Object deepestMongoCode(Throwable e) {
        Object code = null;

        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current instanceof MorphiumDriverException mde && mde.getMongoCode() != null) {
                code = mde.getMongoCode();
            }
        }

        return code;
    }

    /**
     * The {@code ok: 0} answer for a failure that left a command. A {@link MorphiumDriverException} with a mongo code (the
     * failure itself or one in its cause chain, the deepest one) is answered the way mongod answers a refused command:
     * {@code code} as a number and the message of that exception as {@code errmsg}, without a prefix, so that the client
     * raises it with a {@code getMongoCode()} and with the text mongod would have sent. A failure without a code keeps the
     * message of the failure behind {@code uncodedPrefix} and carries no {@code code}. Package-private for a direct unit test.
     */
    static Map<String, Object> errorAnswer(Throwable e, String uncodedPrefix) {
        if (MongoWireProtocolEncoder.causedByStackOverflow(e)) {
            return MongoWireProtocolEncoder.documentTooDeepError();
        }

        MorphiumDriverException coded = null;

        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current instanceof MorphiumDriverException mde && mde.getMongoCode() != null) {
                coded = mde;
            }
        }

        if (coded == null) {
            return Doc.of("ok", 0.0, "errmsg", uncodedPrefix + e.getMessage());
        }

        Object code = coded.getMongoCode();

        if (!(code instanceof Number)) {
            try {
                code = Integer.valueOf(code.toString().trim());
            } catch (NumberFormatException notANumber) {
                // not a code of mongod: answered as it is, the client reads it as an object
            }
        }

        Map<String, Object> answer = Doc.of("ok", 0.0, "errmsg", String.valueOf(coded.getMessage()), "code", code);
        putCodeName(answer, e);
        putErrInfo(answer, e);
        return answer;
    }

    /** the errInfo of a failed document validation (#630), for the reply only: it holds the _id */
    private static void putErrInfo(Map<String, Object> answer, Throwable e) {
        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current instanceof MorphiumDriverException mde && mde.getErrInfo() != null) {
                answer.put("errInfo", mde.getErrInfo());
            }
        }
    }

    /** the codeName of the deepest coded exception of the chain, if the engine gave it one (#616) */
    private static void putCodeName(Map<String, Object> answer, Throwable e) {
        Object reason = null;

        for (Throwable current = e; current != null; current = current.getCause()) {
            if (current instanceof MorphiumDriverException mde && mde.getMongoCode() != null) {
                reason = mde.getMongoReason();
            }
        }

        if (reason instanceof String codeName) {
            answer.put("codeName", codeName);
        }
    }

    /**
     * Shared command middleware run before every dispatch variant (the fast-path executors
     * and the generic {@link #processDefaultCommandAsync}). In order:
     * <ol>
     *   <li>reject everything that changes data (see {@code changesData}: the write commands, collMod and an
     *       aggregation with $out or $merge) on a non-primary, whatever the read preference says -
     *       except replication-applied writes, which carry {@code $fromPrimary} (in practice these bypass this handler entirely and
     *       apply straight to the local driver, so the flag is a defensive guard);</li>
     *   <li>reject primary-only reads on a non-primary.</li>
     * </ol>
     * Returns {@link CheckResult#PROCEED} when dispatch may continue, or a rejection carrying
     * the error response the caller must send.
     */
    @SuppressWarnings("unchecked")
    // package-private: exercised by SecondaryReadPreferenceTest
    CheckResult preDispatch(ChannelHandlerContext ctx, String cmd, Map<String, Object> doc) {
        boolean isWriteCommand = changesData(cmd.toLowerCase(), doc);
        boolean isPrimary = isCurrentPrimary();

        // (0) A secondary that is (re-)running its initial sync is RECOVERING: its local database
        // may be half-cleared (clearLocalDatabases runs at the start of every snapshot and on a
        // resync), so a plain read would see empty/partial data with no signal, and a client write
        // would land on data that is about to be overwritten by the snapshot. Reject ALL data-plane
        // traffic with NotPrimaryOrSecondary (13436), exactly like a real RECOVERING member.
        // Replication-applied writes carry $fromPrimary and are exempt (in practice they bypass this
        // handler entirely); control-plane commands never reach preDispatch, so elections and
        // replSet traffic keep flowing.
        if (secondarySyncingSupplier.getAsBoolean() && !Boolean.TRUE.equals(doc.get("$fromPrimary"))) {
            return CheckResult.reject(Doc.of(
                "ok", 0.0,
                "errmsg", "node is recovering",
                "code", 13436,
                "codeName", "NotPrimaryOrSecondary"
            ));
        }

        // (1) Reject writes to secondaries (use dynamic election state if available).
        // Replication-applied writes are flagged $fromPrimary and must pass through.
        if (!isPrimary && isWriteCommand && !Boolean.TRUE.equals(doc.get("$fromPrimary"))) {
            String currentPrimary = getCurrentPrimaryHost();
            Map<String, Object> errorResponse = Doc.of(
                "ok", 0.0,
                "errmsg", "not primary",
                "code", 10107,
                "codeName", "NotWritablePrimary"
            );
            if (currentPrimary != null) {
                errorResponse.put("primaryHost", currentPrimary);
            }
            return CheckResult.reject(errorResponse);
        }

        // (2) Reject primary-only reads on secondaries to ensure consistency. MongoDB's
        // DEFAULT read preference is primary, so a read arriving WITHOUT an explicit
        // $readPreference is a primary read too and must be rejected just like
        // mode:"primary" - previously it silently served possibly-stale secondary data.
        // Mirrors mongod's handling of a direct secondary connection without secondaryOk.
        // Morphium's own wire commands always carry $readPreference - since #362 the one the
        // caller asked for, so a morphium read that asks for the primary and lands on a
        // secondary gets this error too, exactly as on mongod. getMore/control commands never
        // reach preDispatch (CONTROL_COMMANDS).
        if (!isPrimary && !isWriteCommand) {
            Map<String, Object> readPref = (Map<String, Object>) doc.get("$readPreference");
            if (readPref == null || "primary".equalsIgnoreCase((String) readPref.get("mode"))) {
                String currentPrimary = getCurrentPrimaryHost();
                Map<String, Object> errorResponse = Doc.of(
                    "ok", 0.0,
                    "errmsg", "not primary and read preference is primary",
                    "code", 13435,
                    "codeName", "NotPrimaryNoSecondaryOk"
                );
                if (currentPrimary != null) {
                    errorResponse.put("primaryHost", currentPrimary);
                }
                return CheckResult.reject(errorResponse);
            }
        }

        return CheckResult.PROCEED;
    }

    /**
     * Shared write-concern handling for both dispatch paths, called after a successful write.
     * If the effective write concern requires replication acknowledgement (w &gt; 1) this hands the
     * wait to the replication coordinator - no thread is blocked for it - and sends the response
     * itself once the coordinator reports the outcome, returning {@code true}. Otherwise it
     * returns {@code false} and the caller sends the response synchronously.
     *
     * <p>In a replica set of more than one member a w &gt; 1 write is never answered as a plain
     * success without a confirmation (#597): if this node is not primary any more, has no
     * coordinator, or has another one than {@code coordinatorAtApply}, the leadership the write
     * was applied under is gone and the answer carries {@code PrimarySteppedDown} at once.
     *
     * @param coordinatorAtApply the coordinator resolved before the write was applied
     */
    // package-private: exercised by JournalConcernHonestyTest
    boolean postWrite(ChannelHandlerContext ctx, Map<String, Object> doc, String cmd,
                              Map<String, Object> answer, int requestId,
                              ReplicationCoordinator coordinatorAtApply) {
        // PoppyDB has no journal: j:true promises durability that does not exist. Like mongod
        // without journaling, the write is executed but the concern fails honestly (code 2,
        // BadValue). Checked BEFORE the coordinator/primary guards so it also fires standalone,
        // and short-circuits the replication wait - the concern is already unsatisfiable.
        Object wc = doc.get("writeConcern");
        if (wc instanceof Map && Boolean.TRUE.equals(((Map<String, Object>) wc).get("j"))) {
            answer.put("writeConcernError", Doc.of(
                "code", 2,
                "codeName", "BadValue",
                "errmsg", "cannot use 'j' option: PoppyDB has no journal (in-memory store with snapshot persistence)"
            ));
            return false;
        }

        ReplicationCoordinator coordinator = replicationCoordinator();
        boolean canWait = coordinator != null && isCurrentPrimary();
        boolean replicated = rsName != null && !rsName.isEmpty() && hosts != null && hosts.size() > 1;
        if (!canWait && !replicated) {
            return false;
        }

        int w = getWriteConcernW(doc);
        if (w <= 1) {
            return false;
        }

        // nothing was written by a failed command, so there is no concern to fail
        boolean failed = answer.get("ok") instanceof Number ok && ok.doubleValue() == 0;
        if (replicated && !failed && (!canWait || coordinator != coordinatorAtApply)) {
            addWriteConcernOutcome(answer, ReplicationCoordinator.WaitOutcome.STEPPED_DOWN);
            if (writeConcernWaitStats != null) {
                writeConcernWaitStats.recordSteppedDown();
            }
            return false;
        }

        if (!canWait) {
            return false;
        }

        long writeSeq = driver.getChangeStreamSequence();
        long wtimeout = getWriteConcernTimeout(doc);
        // The timeout counts from here, not from when a free slot to wait in turns up: the wait
        // does not occupy one any more.
        long writtenAtMs = System.currentTimeMillis();
        log.debug("Starting replication wait: cmd={}, w={}, wtimeout={}", cmd, w, wtimeout);
        coordinator.awaitReplication(writeSeq, w, wtimeout, writtenAtMs, outcome -> {
            addWriteConcernOutcome(answer, outcome);
            // Dispatch response back to the Netty event loop - the callback may run on the
            // timer thread or on a reporting secondary's thread.
            ctx.channel().eventLoop().execute(() -> sendResponse(ctx, requestId, answer));
        });
        return true;
    }

    private static boolean changesData(String lowerCmd, Map<String, Object> doc) {
        if (WRITE_COMMANDS.contains(lowerCmd) || lowerCmd.equals("collmod")) {
            return true;
        }

        // at any position: a wrong position is not refused yet (#660), the stage still writes
        return lowerCmd.equals("aggregate") && doc.get("pipeline") instanceof List<?> pipeline
                && pipeline.stream().anyMatch(stage -> stage instanceof Map<?, ?> s
                        && (s.containsKey("$out") || s.containsKey("$merge")));
    }

    /**
     * The write concern of a commit (#599), majority if it names none, as on mongod: waits, without blocking a thread, until it is
     * satisfied up to the last event of the transaction, also for a repeated commit. A wait that fails leaves the answer
     * {@code ok:1} with a {@code writeConcernError} and the label {@code UnknownTransactionCommitResult}: the writes are applied
     * here, whether they survive is open.
     *
     * @return true if the answer is sent once the wait is over
     */
    private boolean awaitCommit(ChannelHandlerContext ctx, Map<String, Object> doc, Map<String, Object> answer, int requestId) {
        if (!(answer.remove(TransactionRegistry.COMMIT_POINT) instanceof TransactionRegistry.CommitPoint point)) {
            return false;
        }

        Map<?, ?> wc = doc.get("writeConcern") instanceof Map<?, ?> m ? m : Map.of();

        if (Boolean.TRUE.equals(wc.get("j"))) {
            answer.put("writeConcernError", Doc.of("code", 2, "codeName", "BadValue",
                    "errmsg", "cannot use 'j' option: PoppyDB has no journal (in-memory store with snapshot persistence)"));
            labelUnknownCommit(answer);
            return false;
        }

        if (rsName == null || rsName.isEmpty() || hosts == null || hosts.size() <= 1) {
            return false;
        }

        int w = wc.get("w") == null ? hosts.size() / 2 + 1 : getWriteConcernW(doc);

        if (w <= 1) {
            return false;
        }

        ReplicationCoordinator coordinator = replicationCoordinator();

        if (coordinator == null || coordinator != point.leadership() || !isCurrentPrimary()) {
            addWriteConcernOutcome(answer, ReplicationCoordinator.WaitOutcome.STEPPED_DOWN);
            labelUnknownCommit(answer);

            if (writeConcernWaitStats != null) {
                writeConcernWaitStats.recordSteppedDown();
            }

            return false;
        }

        coordinator.awaitReplication(point.sequence(), w, getWriteConcernTimeout(doc), System.currentTimeMillis(), outcome -> {
            addWriteConcernOutcome(answer, outcome);
            labelUnknownCommit(answer);
            ctx.channel().eventLoop().execute(() -> sendResponse(ctx, requestId, answer));
        });
        return true;
    }

    private static void labelUnknownCommit(Map<String, Object> answer) {
        if (answer.containsKey("writeConcernError")) {
            answer.put("errorLabels", List.of(TransactionRegistry.UNKNOWN_RESULT));
        }
    }

    /**
     * Adds the {@code writeConcernError} for a wait that was not acknowledged; {@code ok} stays as
     * it is. Package-private for WriteConcernWaitAnswerTest.
     */
    static void addWriteConcernOutcome(Map<String, Object> answer, ReplicationCoordinator.WaitOutcome outcome) {
        if (outcome == ReplicationCoordinator.WaitOutcome.TIMEOUT
                || outcome == ReplicationCoordinator.WaitOutcome.NO_SECONDARIES) {
            answer.put("writeConcernError", Doc.of(
                "code", 64,
                "codeName", "WriteConcernTimeout",
                "errmsg", outcome == ReplicationCoordinator.WaitOutcome.NO_SECONDARIES
                        ? "no secondary has reported to this primary" : "waiting for replication timed out",
                "errInfo", Doc.of("wtimeout", true)
            ));
        } else if (outcome == ReplicationCoordinator.WaitOutcome.STEPPED_DOWN) {
            // Deliberately a writeConcernError and NOT a top-level NotWritablePrimary: the
            // write WAS executed locally. A driver that re-sends on a top-level not-primary
            // error would apply a non-idempotent update twice; a failed write concern is
            // reported as such and not re-sent.
            answer.put("writeConcernError", Doc.of(
                "code", 189,
                "codeName", "PrimarySteppedDown",
                "errmsg", "primary stepped down while waiting for replication"
            ));
        }
    }

    /**
     * Single accessor for the replication coordinator, resolved live from the supplier on
     * every call — never captured once at connect time. This means a leadership change that
     * happens after this connection was accepted (coordinator created or cleared by
     * {@code PoppyDB.onLeadershipChange}) is observed immediately, including by connections
     * that predate the change.
     */
    private ReplicationCoordinator replicationCoordinator() {
        return replicationCoordinatorSupplier == null ? null : replicationCoordinatorSupplier.get();
    }

    /**
     * Process replication progress report from a secondary.
     * This is called when a secondary sends its current replication sequence.
     */
    private Map<String, Object> processReplSetProgress(Map<String, Object> doc) {
        ReplicationCoordinator coordinator = replicationCoordinator();
        if (coordinator == null) {
            // Not a primary with replication enabled
            return Doc.of("ok", 0.0, "errmsg", "not primary or replication not enabled");
        }

        String secondaryAddress = (String) doc.get("secondaryAddress");
        Object seqObj = doc.get("sequenceNumber");

        if (secondaryAddress == null || seqObj == null) {
            return Doc.of("ok", 0.0, "errmsg", "missing secondaryAddress or sequenceNumber");
        }

        long sequenceNumber = seqObj instanceof Number ? ((Number) seqObj).longValue() : 0;

        log.debug("Received replication progress from {}: seq={}", secondaryAddress, sequenceNumber);
        coordinator.reportProgress(secondaryAddress, sequenceNumber);

        return Doc.of("ok", 1.0);
    }

    /**
     * Extract write concern 'w' value from command document.
     * Returns 1 if not specified (primary only).
     */
    @SuppressWarnings("unchecked")
    private int getWriteConcernW(Map<String, Object> doc) {
        Object wc = doc.get("writeConcern");
        if (wc instanceof Map) {
            Object w = ((Map<String, Object>) wc).get("w");
            if (w instanceof Number) {
                return ((Number) w).intValue();
            } else if ("majority".equals(w)) {
                // Majority = (replicaSetSize / 2) + 1
                return (hosts.size() / 2) + 1;
            }
        }
        // Default: w=1 (primary only acknowledgment)
        return 1;
    }

    /**
     * Extract write concern timeout from command document.
     * Returns 0 if not specified (use default).
     */
    @SuppressWarnings("unchecked")
    private long getWriteConcernTimeout(Map<String, Object> doc) {
        Object wc = doc.get("writeConcern");
        if (wc instanceof Map) {
            Object wtimeout = ((Map<String, Object>) wc).get("wtimeout");
            if (wtimeout instanceof Number) {
                return ((Number) wtimeout).longValue();
            }
        }
        return 0; // Use default timeout
    }

    /**
     * Register a collection as a messaging collection for optimizations.
     */
    private Map<String, Object> processRegisterMessagingCollection(Map<String, Object> doc) {
        if (messagingOptimizer == null) {
            return Doc.of("ok", 0.0, "errmsg", "Messaging optimizer not available");
        }

        String db = (String) doc.get("$db");
        String collection = (String) doc.get("registerMessagingCollection");
        String lockCollection = (String) doc.get("lockCollection");
        String senderId = (String) doc.get("senderId");

        if (db == null || collection == null) {
            return Doc.of("ok", 0.0, "errmsg", "Missing required fields: $db and collection name");
        }

        log.info("Registering messaging collection: {}.{} (lock: {}, subscriber: {})",
                 db, collection, lockCollection, senderId);

        return messagingOptimizer.registerMessagingCollection(db, collection, lockCollection, senderId);
    }

    /**
     * Unregister a subscriber from a messaging collection.
     */
    private Map<String, Object> processUnregisterMessagingSubscriber(Map<String, Object> doc) {
        if (messagingOptimizer == null) {
            return Doc.of("ok", 0.0, "errmsg", "Messaging optimizer not available");
        }

        String db = (String) doc.get("$db");
        String collection = (String) doc.get("unregisterMessagingSubscriber");
        String senderId = (String) doc.get("senderId");

        if (db == null || collection == null || senderId == null) {
            return Doc.of("ok", 0.0, "errmsg", "Missing required fields: $db, collection name, and senderId");
        }

        log.debug("Unregistering subscriber {} from messaging collection: {}.{}", senderId, db, collection);

        return messagingOptimizer.unregisterMessagingSubscriber(db, collection, senderId);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> processChangeStream(Map<String, Object> doc, String clientAddress) {
        try {
            WatchCommand wcmd = new WatchCommand(driver).fromMap(doc);

            // The replication-watch marker: a PoppyDB secondary tags the aggregate that registers
            // its replication watch with poppyReplicationWatch + poppyMember (its own host:port,
            // the same address it reports via reportProgress). Both are read here at registration
            // and stored on the cursor state, so the cursor manager can tell replication cursors
            // apart from client change streams from the FIRST registration on - the resumeAfter's
            // poppyResumeSequence marker only exists from the first resume, not for a fresh
            // secondary. A client that forges the marker can slow the database; accepted in the
            // auth-less deployment (documented in docs/poppydb.md).
            boolean replication = Boolean.TRUE.equals(wcmd.getPoppyReplicationWatch());
            String memberAddress = wcmd.getPoppyMember();

            // Resume-after-disconnect: a PoppyDB secondary resuming its replication watch tags its
            // resumeAfter token with "poppyResumeSequence" (its lastAppliedSequence). Only these
            // replication resumes are gated here — ordinary change streams (e.g. messaging) that use
            // resumeAfter without the marker keep their previous behaviour. If the primary's replay
            // buffer can no longer cover the gap after that sequence, answer with an explicit
            // ChangeStreamHistoryLost error instead of a silently-truncated replay, so the secondary
            // distinguishes "window lost" and falls back to a full re-sync.
            //
            // A replication watch that restarts IN PLACE (SingleMongoConnection re-sends the
            // aggregate after a cursor died, with the last event's token as resumeAfter) carries
            // no poppyResumeSequence - only the _data token the primary itself minted, which IS
            // the sequence. Those restarts used to bypass this gate entirely: the replay was
            // admitted, blew the budget, the cursor died, the connection restarted - the kill storm
            // seen on the testrunner (39 kills in 2.5 s). The replication marker now identifies
            // them, so the gate reads the sequence from _data for marked watches.
            //
            // Client change streams resuming by a PoppyDB _data token get the SAME backlog gate
            // since the production bus go-live of 21.10.2026: a bus participant that fell ~10 s
            // behind was killed ("slow/absent consumer"), its driver re-sent the aggregate with the
            // last token, the replay of >10,000 events / >256 MB was admitted and killed the fresh
            // cursor within a second, and so on - ~1 kill per second for 20 minutes, the consumer
            // never saw another event and the primary spent its heap on replays (live set 4 % ->
            // 87 %). Only the "window lost" answer is left to the existing asynchronous path for
            // clients (replayHistory's failHistoryLost, #320/#383): that path is what the
            // failover-burst backoff in the driver is built around and it stays as it is.
            Map<String, Object> resumeAfter = wcmd.getResumeAfter();
            Long gatedResumeSeq = null;
            boolean replicationResume = replication;
            if (resumeAfter != null) {
                if (resumeAfter.get("poppyResumeSequence") instanceof Number seqNum) {
                    gatedResumeSeq = seqNum.longValue();
                    replicationResume = true;
                } else {
                    gatedResumeSeq = sequenceOfDataToken(resumeAfter.get("_data"));
                }
            }
            if (gatedResumeSeq != null) {
                long resumeSeq = gatedResumeSeq;
                if (replicationResume && !driver.canResumeChangeStream(resumeSeq)) {
                    log.warn("Resume window lost for secondary (resume sequence {} no longer buffered) — signalling re-sync", resumeSeq);
                    return historyLostReply("resume window lost: sequence " + resumeSeq
                            + " is no longer in the replay buffer");
                }
                Map<String, Object> gateReply = replayBacklogGate(wcmd, resumeSeq, replicationResume, clientAddress);
                if (gateReply != null) {
                    return gateReply;
                }
            }

            long cursorId = cursorManager.createWatchCursor(driver, wcmd, replication, memberAddress, clientAddress);

            // checked after the registration, so none slips through while the node ends the others (#715)
            if (!replication && cursorManager.isClientStreamsEnded()) {
                cursorManager.killCursor(cursorId);
                return Doc.of("ok", 0.0, "code", 11600, "codeName", "InterruptedAtShutdown", "errmsg", "the server is shutting down");
            }

            cursorManager.setWatchRegistrationCommand(cursorId, doc);
            cursorOwners.record(cursorId, authenticatedUser);
            channelCursors.add(cursorId);

            // Read the current sequence right after the subscription is registered (inside
            // createWatchCursor, above) so no write after this point can be missed: any write
            // racing with subscription either lands before this read (its token <= this value,
            // and it is still delivered live through the subscription that was already active) or
            // after it (its token is necessarily greater, so it is not covered by this value and
            // will simply be delivered live too). Piggyback it on the initial aggregate response,
            // following the same wire convention as the "poppyResumeSequence" resumeAfter marker,
            // so a PoppyDB secondary can seed its idle-window resume point (see ReplicationManager)
            // instead of silently starting "from now" after a gap with zero applied events.
            long primarySequenceAtRegistration = driver.getChangeStreamSequence();

            // Register as messaging cursor if this is a registered messaging collection
            if (messagingOptimizer != null &&
                messagingOptimizer.isMessagingCollection(wcmd.getDb(), wcmd.getColl())) {
                // Extract subscriber ID from pipeline filter if present (e.g., sender != "myId")
                // For now, register without subscriber ID - server-side filtering can be added later
                String subscriberId = extractSubscriberIdFromPipeline(doc);
                messagingOptimizer.registerMessagingCursor(cursorId, wcmd.getDb(), wcmd.getColl(), subscriberId);
                log.debug("Registered messaging cursor {} for {}.{}", cursorId, wcmd.getDb(), wcmd.getColl());
            }

            var initialCursor = Doc.of("firstBatch", List.of(),
                    "ns", wcmd.getDb() + "." + wcmd.getColl(), "id", cursorId);
            return Doc.of("ok", 1.0, "cursor", initialCursor,
                    "poppyPrimarySequence", primarySequenceAtRegistration);
        } catch (Exception e) {
            log.error("Error setting up change stream: {}", LogRedaction.describe(e), LogRedaction.forLog(e));
            return errorAnswer(e, "");
        }
    }

    /**
     * The single wire shape every replication-resume gate failure returns: ChangeStreamHistoryLost
     * (286), the marker PoppyDB secondaries' {@code isResumeWindowLost} keys its re-sync fallback on.
     */
    /**
     * The sequence a PoppyDB-minted resume token stands for: the {@code _data} field is the
     * change-stream sequence as 16 hex digits (see InMemoryDriver.createResumeToken). Anything
     * else - a foreign token, a malformed one - yields null and leaves the resume ungated.
     */
    private static Long sequenceOfDataToken(Object data) {
        if (data instanceof String str) {
            try {
                return Long.parseUnsignedLong(str, 16);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return data instanceof Number num ? num.longValue() : null;
    }

    private static Map<String, Object> historyLostReply(String errmsg) {
        // The errmsg carries the code name as well: a Morphium client classifies the failure by
        // message text (ChangeStreamMonitor.handleWatchError looks for "ChangeStreamHistoryLost"),
        // and the driver's exception message is "Error: <code> - <errmsg>" - without the marker in
        // the errmsg a gated resume would be handled as an unclassified error and retried with the
        // very token that was just refused.
        String msg = errmsg.startsWith("ChangeStreamHistoryLost") ? errmsg : "ChangeStreamHistoryLost: " + errmsg;
        return Doc.of(
                "ok", 0.0,
                "code", 286,
                "codeName", "ChangeStreamHistoryLost",
                "errmsg", msg);
    }

    /**
     * The replay-backlog gate for a resume whose window is still replayable: a backlog that does not
     * fit the cursor queue is doomed either way - the replay pushes every buffered event after the
     * resume sequence into the queue, the count cap or the byte budget is exhausted mid-replay, the
     * cursor is killed with a "slow/absent consumer" error, the consumer retries the same token, the
     * window is still contiguous, and it loops. Answering HistoryLost up front costs the consumer a
     * fresh registration (a secondary: a seconds-long full re-sync) instead of a livelock in which
     * it never receives another event.
     *
     * <p>Two bounds, both have to fit:
     * <ul>
     *   <li>the count cap ({@code cursor-queue-events} for a client cursor; a replication cursor
     *       has one, {@code replay-buffer-events}, only without a byte budget), and</li>
     *   <li>the effective byte bound: the tighter of the per-cursor budget and the fleet headroom
     *       under the global budget (see WatchCursorManager). With {@code global-cursor-budget} the
     *       binding constraint is the headroom - a replay that fits this cursor but pushes the fleet
     *       over the global cap would be admitted and then killed mid-replay by the global check,
     *       the same livelock one layer up. Disabled budgets (0) contribute no byte bound.</li>
     * </ul>
     * A replication watch receives every event, so its backlog is counted namespace-blind; a client
     * change stream only receives its own namespace's events and is judged by those alone - a
     * consumer of a quiet collection must not be sent away because the bus next door is busy.
     *
     * @return the ChangeStreamHistoryLost reply when the backlog does not fit, null when the resume
     *         can be served
     */
    private Map<String, Object> replayBacklogGate(WatchCommand wcmd, long resumeSeq, boolean replicationResume,
                                                  String clientAddress) {
        // a replication cursor has its own, larger byte limit and no count cap beside it
        long cursorBudget = replicationResume ? cursorManager.replicationByteLimit()
                : cursorManager.getCursorQueueByteBudget();
        long globalBudget = cursorManager.getGlobalCursorByteBudget();
        long effective = cursorBudget;
        String who = replicationResume
                ? "secondary " + wcmd.getPoppyMember()
                : "client " + clientAddress + " on " + wcmd.getDb() + "." + wcmd.getColl();

        if (globalBudget > 0) {
            long headroom = globalBudget - cursorManager.getTotalQueuedBytes();
            if (headroom <= 0) {
                log.warn("Resume (seq {}) of {} has no global-cursor-budget headroom ({} used of {}) - answering HistoryLost instead of an oversized replay",
                        resumeSeq, who, cursorManager.getTotalQueuedBytes(), globalBudget);
                return historyLostReply("resume has no global cursor budget headroom ("
                        + cursorManager.getTotalQueuedBytes() + " of " + globalBudget + " bytes already queued)");
            }
            effective = cursorBudget == 0 ? headroom : Math.min(cursorBudget, headroom);
        }

        long maxEvents = !replicationResume ? cursorManager.getMaxCursorQueueSize()
                : cursorManager.replicationByteLimit() > 0 ? Long.MAX_VALUE
                : cursorManager.getReplicationCursorQueueSize();
        String eventOption = replicationResume ? "replay-buffer-events" : "cursor-queue-events";
        InMemoryDriver.ReplayBacklog backlog = replicationResume
                ? driver.estimateReplayBacklog(resumeSeq, null, null, maxEvents, effective)
                : driver.estimateReplayBacklog(resumeSeq, wcmd.getDb(), wcmd.getColl(), maxEvents, effective);

        if (backlog.events() > maxEvents) {
            log.warn("Resume (seq {}) of {} would replay {} events > cursor queue capacity {} - answering HistoryLost instead of a replay that is killed mid-way",
                    resumeSeq, who, backlog.events(), maxEvents);
            return historyLostReply("resume backlog of " + backlog.events()
                    + " events exceeds the cursor queue capacity of " + maxEvents + " (" + eventOption + ")");
        }
        if (effective > 0 && backlog.bytes() > effective) {
            log.warn("Resume (seq {}) of {} covers ~{} bytes of backlog > {} byte effective cursor budget - answering HistoryLost instead of a replay that is killed mid-way",
                    resumeSeq, who, backlog.bytes(), effective);
            return historyLostReply("resume backlog " + backlog.bytes()
                    + " bytes exceeds effective cursor budget " + effective);
        }
        return null;
    }

    /**
     * Extract subscriber ID from change stream pipeline for server-side sender filtering.
     * Looks for patterns like: {"$match": {"fullDocument.sender": {"$ne": "subscriberId"}}}
     */
    @SuppressWarnings("unchecked")
    private String extractSubscriberIdFromPipeline(Map<String, Object> doc) {
        try {
            List<Map<String, Object>> pipeline = (List<Map<String, Object>>) doc.get("pipeline");
            if (pipeline == null) return null;

            for (Map<String, Object> stage : pipeline) {
                if (stage.containsKey("$match")) {
                    Map<String, Object> match = (Map<String, Object>) stage.get("$match");
                    // Look for sender filter: fullDocument.sender != subscriberId
                    Object senderFilter = match.get("fullDocument.sender");
                    if (senderFilter instanceof Map) {
                        Object ne = ((Map<String, Object>) senderFilter).get("$ne");
                        if (ne instanceof String) {
                            return (String) ne;
                        }
                    }
                }
            }
        } catch (Exception e) {
            log.trace("Could not extract subscriber ID from pipeline: {}", e.getMessage());
        }
        return null;
    }

    private Map<String, Object> openTailableCursor(Map<String, Object> doc) throws MorphiumDriverException {
        WatchCursorManager.TailableCursor cursor = cursorManager.openTailableCursor(driver, doc);
        cursorOwners.record(cursor.id(), authenticatedUser);
        channelCursors.add(cursor.id());
        log.info("Opened tailable cursor {} for {}.{}", cursor.id(), doc.get("$db"), doc.get("find"));
        return Doc.of("ok", 1.0, "cursor",
                Doc.of("firstBatch", cursor.firstBatch(), "ns", doc.get("$db") + "." + doc.get("find"), "id", cursor.id()));
    }

    /**
     * Fast-path notification for messaging collections.
     * This directly notifies waiting messaging cursors about new messages,
     * bypassing the normal change stream mechanism for lower latency.
     */
    @SuppressWarnings("unchecked")
    private void notifyMessagingCursorsOnInsert(Map<String, Object> doc) {
        if (messagingOptimizer == null) {
            return;
        }

        try {
            String db = (String) doc.get("$db");
            String coll = (String) doc.get("insert");
            Object docsObj = doc.get("documents");

            if (db == null || coll == null || docsObj == null) {
                return;
            }

            // Only process if this is a registered messaging collection
            if (!messagingOptimizer.isMessagingCollection(db, coll)) {
                return;
            }

            List<Map<String, Object>> documents;
            if (docsObj instanceof List) {
                documents = (List<Map<String, Object>>) docsObj;
            } else {
                return;
            }

            int notified = 0;
            for (Map<String, Object> document : documents) {
                if (messagingOptimizer.notifyMessageInsert(db, coll, document)) {
                    notified++;
                }
            }

            if (notified > 0) {
                log.debug("Fast-path: notified messaging cursors for {} documents in {}.{}",
                         notified, db, coll);
            }
        } catch (Exception e) {
            log.debug("Error notifying messaging cursors: {}", e.getMessage());
        }
    }

    /**
     * When a lock document is deleted from a lock collection, notify the messaging cursors
     * of the parent messaging collection. This sends a synthetic "lock_released" event
     * so clients can re-poll for exclusive messages without a separate lock-monitor connection.
     */
    @SuppressWarnings("unchecked")
    private void notifyMessagingCursorsOnLockDelete(Map<String, Object> doc) {
        if (messagingOptimizer == null) {
            return;
        }

        try {
            String db = (String) doc.get("$db");
            String lockColl = (String) doc.get("delete");

            if (db == null || lockColl == null) {
                return;
            }

            // Only process if this is a registered lock collection
            if (!messagingOptimizer.isLockCollection(db, lockColl)) {
                return;
            }

            // Look up the parent messaging collection
            MessagingCollectionInfo info = messagingOptimizer.getMessagingInfoByLockCollection(db, lockColl);
            if (info == null) {
                return;
            }

            // Build a synthetic "lock_released" event for the parent messaging collection.
            // It carries a resume token like every other event: without one, spec-compliant
            // drivers abort the entire stream ("lacks a resume token"), which breaks any
            // third-party client watching a messaging collection (#347). The token is the
            // CURRENT sequence rather than a fresh one - this event is not part of the oplog
            // and cannot be replayed, so a client resuming from it must continue at the next
            // real event, never skip one.
            // clusterTime stays plain epoch millis here, matching the driver-internal event
            // shape: WatchCursorManager rewrites it into a BSON timestamp at the wire boundary
            // (withWireClusterTime), same as for every real event.
            Map<String, Object> event = Doc.of(
                "_id", Doc.of("_data", String.format(Locale.ROOT, "%016x", driver.getChangeStreamSequence())),
                "operationType", "lock_released",
                "ns", Doc.of("db", db, "coll", info.getCollection()),
                "clusterTime", System.currentTimeMillis(),
                "lockCollection", lockColl
            );

            int notified = cursorManager.notifyMessagingEvent(db, info.getCollection(), event, null);
            if (notified > 0) {
                log.debug("Lock-release: notified {} cursors for lock delete in {}.{} -> {}.{}",
                         notified, db, lockColl, db, info.getCollection());
            }
        } catch (Exception e) {
            log.debug("Error notifying messaging cursors on lock delete: {}", e.getMessage());
        }
    }

    /**
     * The name this node has from a client's perspective: the seed-list entry carrying our
     * port when the bind address itself is not a seed (e.g. bound to 0.0.0.0), otherwise
     * bind host:port - wildcard binds resolved to the local hostname. Used for hello ("me")
     * and the rs.status self flag, so both agree with the election member identity.
     */
    private String memberAddress() {
        String effectiveHost = host;

        if ("0.0.0.0".equals(effectiveHost) || "::".equals(effectiveHost)) {
            // Prefer the RS seed entry matching our port BEFORE any DNS lookup:
            // getLocalHost().getCanonicalHostName() below can block for ~30s on hosts
            // without working reverse DNS, and when the seed list already names us the
            // resolved value was discarded anyway.
            if (hosts != null) {
                for (String seed : hosts) {
                    if (seed.endsWith(":" + port)) {
                        return seed;
                    }
                }
            }

            try {
                effectiveHost = java.net.InetAddress.getLocalHost().getCanonicalHostName();
            } catch (Exception e) {
                effectiveHost = "localhost";
            }
        }

        String myAddress = effectiveHost + ":" + port;

        if (hosts != null && !hosts.isEmpty() && !hosts.contains(myAddress)) {
            for (String seed : hosts) {
                if (seed.endsWith(":" + port)) {
                    return seed;
                }
            }
        }

        return myAddress;
    }

    /**
     * The complete hello/isMaster answer: topology from {@link #getHelloResult()} plus the
     * PoppyDB identity flags. Single source for both the OP_QUERY legacy path and the OP_MSG
     * path, so the two can never drift.
     */
    // package-private: exercised by HelloCapabilitiesTest
    Map<String, Object> helloAnswer() {
        return helloAnswer(null);
    }

    /** @param offered the compression list of the hello, the answer lists what of it this server offers (#503) */
    private Map<String, Object> helloAnswer(Object offered) {
        Map<String, Object> answer = getHelloResult().toMsg();
        answer.put("poppyDB", true);
        answer.put("morphiumServer", true);
        answer.put("inMemoryBackend", true);
        // Honest capability advertisement: the hello reply's RS topology + logical sessions
        // make modern drivers enable retryable writes by default. PoppyDB deduplicates them by
        // (lsid, txnNumber) since #568, but only on one node (the ledger is not replicated),
        // and there is no standard hello field to say that, so clients/tooling get an explicit
        // document instead of discovering the gaps at runtime. Documented in docs/poppydb.md.
        Doc capabilities = Doc.of(
            "version", 1,
            // #568: a write with a session and a transaction number runs once, a repetition gets the first reply. The ledger lives in this process and is
            // not replicated: a repetition that reaches another node after a failover is executed again there. bulkWrite is not deduplicated.
            "retryableWrites", "primary-only",
            "journal", false,
            "durability", "snapshot",
            "readConcern", "local",
            "transactions", "partial"
        );
        // #568: a client repeats a write only on a server process that has the ledger of the first send
        capabilities.put("processId", driver.retryableWriteLedger().processId());
        capabilities.put("textSearch", "simplified");
        answer.put("poppyCapabilities", capabilities);
        String compressor = Compressors.name(compressorId);

        if (compressor != null && offered instanceof java.util.Collection<?> list && list.contains(compressor)) {
            answer.put("compression", new ArrayList<>(List.of(compressor)));
        }

        return answer;
    }

    private HelloResult getHelloResult() {
        HelloResult res = new HelloResult();
        res.setHelloOk(true);
        res.setLocalTime(new Date());
        res.setOk(1.0);

        // Derive "me" from the RS seed list entry matching our port, so that
        // clients see a reachable hostname instead of the bind address (e.g. 0.0.0.0).
        String myAddress = memberAddress();
        if (hosts != null && !hosts.isEmpty()) {
            List<String> allHosts = new ArrayList<>(hosts);
            if (!allHosts.contains(myAddress)) {
                allHosts.add(0, myAddress);
            }
            res.setHosts(allHosts);
        }

        // Use atomic snapshot to avoid inconsistent reads between isPrimary and primaryHost
        boolean isPrimary;
        String currentPrimaryHost;
        if (electionManager != null) {
            Object[] snap = electionManager.getLeaderSnapshot();
            isPrimary = (Boolean) snap[0];
            currentPrimaryHost = (String) snap[1];
        } else {
            isPrimary = primary;
            currentPrimaryHost = primaryHost;
        }

        res.setConnectionId(1);
        res.setMaxWireVersion(29); // MongoDB 9.0 (DRIVERS-3435), in step with InMemoryDriver
        res.setMinWireVersion(13);
        res.setMaxMessageSizeBytes(48 * 1024 * 1024); // 48MB, same as MongoDB
        // the driver enforces this limit on every write - advertise the real value so
        // well-behaved clients block oversized documents client-side, like against mongod
        // (16MB by default; 0 = disabled, then advertise a permissive 128MB)
        int maxBson = driver.getMaxBsonObjectSize();
        res.setMaxBsonObjectSize(maxBson > 0 ? maxBson : 128 * 1024 * 1024);
        // In standalone mode (no RS name), behave like real MongoDB:
        // don't set setName, hosts, or secondary — only writablePrimary
        if (rsName != null && !rsName.isEmpty()) {
            res.setWritablePrimary(isPrimary);
            // A secondary that is (re-)running its initial sync is RECOVERING, not a usable
            // secondary: advertise secondary:false so drivers do not route reads to it.
            res.setSecondary(!isPrimary && !secondarySyncingSupplier.getAsBoolean());
            res.setSetName(rsName);
            // In election mode the ElectionManager's snapshot is the only truth about the leader:
            // a stepped-down node has cleared it (#392) and must not fall back to the cached
            // primaryHost, which still names itself - the driver then retried the demoted node
            // instead of waiting for the winner (#393). The static fallback stays for RS
            // configurations without elections.
            String advertisedPrimary = currentPrimaryHost != null ? currentPrimaryHost
                : isPrimary ? myAddress
                : electionManager != null ? null
                : primaryHost;
            res.setPrimary(advertisedPrimary);
            res.setMe(myAddress);
        } else {
            res.setWritablePrimary(true);
            res.setSecondary(false);
            // Standalone mode: report hosts with resolved hostname so clients can connect back
            res.setHosts(Arrays.asList(myAddress));
        }
        res.setLogicalSessionTimeoutMinutes(30);
        res.setMsg("PoppyDB V" + InMemoryDriver.REPORTED_SERVER_VERSION + " (Netty)");

        return res;
    }

    /**
     * Check if this node is currently the primary/leader.
     * Uses ElectionManager if available (dynamic elections), otherwise falls back to static configuration.
     */
    private boolean isCurrentPrimary() {
        if (electionManager != null) {
            return electionManager.isLeader();
        }
        return primary;
    }

    /**
     * Get the current primary host address.
     * Uses ElectionManager if available for dynamic primary detection.
     */
    private String getCurrentPrimaryHost() {
        if (electionManager != null) {
            String leader = electionManager.getCurrentLeader();
            if (leader != null) {
                return resolveToSeedHost(leader);
            }
            // If this node is leader, return own address
            if (electionManager.isLeader()) {
                return resolveToSeedHost(host + ":" + port);
            }
        }
        // Fall back to static configuration
        if (primary) {
            return resolveToSeedHost(host + ":" + port);
        }
        return primaryHost;
    }

    /**
     * Resolve an address like "0.0.0.0:17018" to the matching RS seed entry
     * (e.g. "poppydb.fritz.box:17018") so clients see reachable hostnames.
     */
    private String resolveToSeedHost(String address) {
        if (hosts == null || hosts.isEmpty() || address == null) {
            return address;
        }
        String addrPort = address.contains(":") ? address.substring(address.lastIndexOf(':')) : ":" + port;
        for (String seed : hosts) {
            if (seed.endsWith(addrPort)) {
                return seed;
            }
        }
        return address;
    }

    private io.netty.channel.ChannelFuture sendResponse(ChannelHandlerContext ctx, int requestId, Map<String, Object> answer) {
        // A BSON timestamp's high 32 bits are epoch SECONDS. The raw-value constructor with
        // currentTimeMillis() produced a "valid" timestamp claiming ~1970 (millis >> 32 is a
        // few hundred seconds) - right type, nonsense value. Seconds-based encoding is also
        // strictly LARGER as a raw value, so cluster-time gossip in connected drivers only
        // ever sees the value step forward, never back. Increment 1, not 0: Timestamp(0, 0)
        // is the reserved null timestamp and some drivers special-case inc 0.
        MongoTimestamp now = new MongoTimestamp((int) (System.currentTimeMillis() / 1000L), 1);
        answer.put("$clusterTime", Doc.of("clusterTime", now));
        answer.put("operationTime", now);

        // every coded error answer names its code, as mongod does (MOR-166); write errors have no name there
        if (answer.get("ok") instanceof Number ok && ok.doubleValue() == 0 && answer.get("code") instanceof Number code
                && !answer.containsKey("codeName")) {
            answer.put("codeName", ErrorCodeNames.of(code.intValue()));
        }

        if (statement != null && statement.requestId == requestId) {
            judgeTransactionStatement(answer);
        }

        OpMsg reply = new OpMsg();
        reply.setResponseTo(requestId);
        reply.setMessageId(msgId.incrementAndGet());
        reply.setFirstDoc(answer);

        log.debug("Sending response for request {}: {}", requestId, answer.keySet());
        return ctx.writeAndFlush(reply);
    }

    /**
     * #568: a write mongod would retry: insert, update and delete of single documents and findAndModify that carry a session and a transaction number, outside of a
     * transaction, and not unacknowledged.
     */
    private boolean isRetryableWrite(String cmd, Map<String, Object> doc) {
        if (!(doc.get("txnNumber") instanceof Number) || extractSessionId(doc) == null || doc.containsKey("autocommit")) {
            return false;
        }

        if (doc.get("writeConcern") instanceof Map<?, ?> wc && wc.get("w") instanceof Number w && w.intValue() == 0) {
            return false;
        }

        switch (cmd.toLowerCase()) {
            case "insert":
            case "findandmodify":
                return true;

            case "update":
                return doc.get("updates") instanceof List<?> updates && updates.stream().noneMatch(u -> u instanceof Map<?, ?> m && Boolean.TRUE.equals(m.get("multi")));

            case "delete":
                return doc.get("deletes") instanceof List<?> deletes && deletes.stream().noneMatch(d -> d instanceof Map<?, ?> m && m.get("limit") instanceof Number l && l.intValue() != 1);

            default:
                return false;
        }
    }

    /** the session of a write in the ledger: the user is part of it, a session belongs to who opened it */
    private String ledgerSessionKey(Map<String, Object> doc) {
        return extractSessionId(doc) + "|" + (authenticatedUser == null ? "" : authenticatedUser.db() + "." + authenticatedUser.name());
    }

    /**
     * #568: one execution of a retryable write, a local of its command. It tells the ledger how the execution ended; whether data was changed is recorded by
     * the driver, the shape of the reply does not say it. {@link #close} without an outcome means the outcome is unknown.
     */
    private final class RetryableExecution implements AutoCloseable {
        private RetryableWriteLedger.Ticket ticket;

        private RetryableExecution(RetryableWriteLedger.Ticket ticket) {
            this.ticket = ticket;
            driver.startChangeRecording();
        }

        /** the reply the execution produced, before a write concern has been waited for. A later call does nothing. */
        void answered(Map<String, Object> answer) {
            if (ticket == null) {
                return;
            }

            boolean refused = !(answer.get("ok") instanceof Number ok) || ok.doubleValue() != 1.0
                    || answer.get("writeErrors") instanceof List<?> errors && !errors.isEmpty();

            if (driver.stopChangeRecording() || !refused) {
                Map<String, Object> stored = new LinkedHashMap<>(answer);
                stored.remove("writeConcernError");
                driver.retryableWriteLedger().complete(ticket, stored);
            } else {
                // refused and nothing changed: the repetition runs, as on mongod
                driver.retryableWriteLedger().abandon(ticket);
            }

            ticket = null;
        }

        /** the execution threw: only a refusal of the engine, with its code, says what happened */
        void failed(Exception e, Map<String, Object> answer) {
            if (deepestMongoCode(e) != null || findDuplicateKeyError(e) != null) {
                answered(answer);
            }
        }

        @Override
        public void close() {
            if (ticket != null) {
                driver.stopChangeRecording();
                driver.retryableWriteLedger().unknown(ticket);
                ticket = null;
            }
        }
    }

    private void sendError(ChannelHandlerContext ctx, int requestId, String message) {
        sendResponse(ctx, requestId, Doc.of("ok", 0.0, "errmsg", message));
    }

    // Transaction handling

    TransactionRegistry transactionRegistry() {
        return transactions;
    }

    /** shared by all connections of the server */
    public MongoCommandHandler setTransactionRegistry(TransactionRegistry registry) {
        this.transactions = registry;
        return this;
    }

    /**
     * A statement of a transaction: {@code autocommit: false} with a session and a transaction number. getMore and killCursors carry the
     * same fields, they are not statements: a cursor of a transaction holds what it was opened with.
     */
    private boolean isTransactionStatement(Map<String, Object> doc, String lowerCmd) {
        return Boolean.FALSE.equals(doc.get("autocommit")) && doc.get("txnNumber") instanceof Number && extractSessionId(doc) != null
                && !CONTROL_COMMANDS.contains(lowerCmd) && !(authRequired && authenticatedUser == null);
    }

    private TransactionRegistry.Key transactionKey(String lsid) {
        return new TransactionRegistry.Key(lsid, authenticatedUser);
    }

    private Map<String, Object> notPrimaryForTransaction() {
        return TransactionRegistry.error(10107, "NotWritablePrimary", "not primary", TransactionRegistry.TRANSIENT);
    }

    private void runTransactionStatement(ChannelHandlerContext ctx, Map<String, Object> doc, String cmd, int requestId) {
        TransactionRegistry.Key key = transactionKey(extractSessionId(doc));

        if (!isCurrentPrimary()) {
            transactions.kill(key::equals);
            sendResponse(ctx, requestId, notPrimaryForTransaction());
            return;
        }

        // as on mongod: only the commit has a write concern. Refused before anything happens, the transaction stays
        if (doc.containsKey("writeConcern")) {
            sendResponse(ctx, requestId, TransactionRegistry.error(72, "InvalidOptions",
                    "writeConcern is not allowed within a multi-statement transaction"));
            return;
        }

        TransactionRegistry.Session session;

        try {
            session = transactions.beginStatement(key, ((Number) doc.get("txnNumber")).longValue(), startsTransaction(doc));
        } catch (TransactionRegistry.Refused refused) {
            sendResponse(ctx, requestId, refused.answer);
            return;
        } catch (Exception e) {
            log.error("Could not start a transaction", e);
            sendResponse(ctx, requestId, errorAnswer(e, ""));
            return;
        }

        TransactionStatement current = new TransactionStatement(requestId, session);
        statement = current;

        try {
            driver.setTransactionContext(session.context);
            String refused = refusedInTransaction(doc, cmd);

            if (refused != null) {
                sendResponse(ctx, requestId, TransactionRegistry.error(263, "OperationNotSupportedInTransaction",
                        refused + " not supported inside a transaction"));
            } else {
                dispatchOpMsgNow(ctx, doc, cmd, requestId);
            }
        } catch (Exception e) {
            log.debug("Statement {} of a transaction failed: {}", cmd, LogRedaction.describe(e), LogRedaction.forLog(e));
            sendResponse(ctx, requestId, errorAnswer(e, ""));
        } catch (Error e) {
            current.failed = true;
            throw e;
        } finally {
            driver.setTransactionContext(null);
            statement = null;
            transactions.endStatement(session, current.failed);
        }
    }

    private static String refusedInTransaction(Map<String, Object> doc, String cmd) {
        return switch (cmd) {
            case "count", "listCollections", "listIndexes" -> cmd;
            case "aggregate" -> isChangeStreamRegistration(doc) ? "$changeStream" : null;
            case "find" -> Boolean.TRUE.equals(doc.get("tailable")) ? "a tailable cursor" : null;
            default -> null;
        };
    }

    private static boolean startsTransaction(Map<String, Object> doc) {
        Object start = doc.get("startTransaction");
        return Boolean.TRUE.equals(start) || (start instanceof Number n && n.intValue() == 1);
    }

    /** runs now, or inside a transaction once it is committed */
    private void onceVisible(Runnable notification) {
        if (statement == null) {
            notification.run();
        } else {
            statement.session.afterCommit.add(notification);
        }
    }

    /** the reply of a transaction statement tells whether the transaction survives it: every error but a refused command aborts */
    private void judgeTransactionStatement(Map<String, Object> answer) {
        Object code = answer.get("code");
        boolean failed = !(answer.get("ok") instanceof Number ok && ok.intValue() == 1) && !isCode(code, 263);

        if (answer.get("writeErrors") instanceof List<?> errors) {
            for (Object e : errors) {
                if (e instanceof Map<?, ?> writeError && !isCode(writeError.get("code"), 263)) {
                    failed = true;
                    code = writeError.get("code");
                }
            }
        }

        // bulkWrite reports its failed operations in the cursor
        if (answer.get("nErrors") instanceof Number n && n.intValue() > 0) {
            failed = true;
        }

        if (failed) {
            statement.failed = true;

            if (isCode(code, 112)) {
                answer.put("errorLabels", List.of(TransactionRegistry.TRANSIENT));
            }
        }
    }

    private static boolean isCode(Object code, int expected) {
        return code instanceof Number n && n.intValue() == expected;
    }

    // package-private: exercised by TransactionErrorPropagationTest
    Map<String, Object> handleCommitTransaction(Map<String, Object> doc) {
        String lsid = extractSessionId(doc);

        if (lsid == null || !(doc.get("txnNumber") instanceof Number txnNumber)) {
            return TransactionRegistry.error(72, "InvalidOptions", "commitTransaction requires lsid and txnNumber");
        }

        // a commit does not pass preDispatch
        if (!isCurrentPrimary()) {
            return transactions.commitWhileNotPrimary(transactionKey(lsid), txnNumber.longValue());
        }

        ReplicationCoordinator coordinatorAtApply = replicationCoordinator();
        return transactions.commit(transactionKey(lsid), txnNumber.longValue(), startsTransaction(doc), () -> {
            // checked again under the commit lock: a step down can race
            if (!isCurrentPrimary()) {
                MorphiumDriverException e = new MorphiumDriverException("not primary");
                e.setMongoCode(10107);
                e.setMongoReason("NotWritablePrimary");
                e.setErrorLabels(List.of(TransactionRegistry.TRANSIENT));
                throw e;
            }
        }, coordinatorAtApply);
    }

    // package-private: exercised by TransactionErrorPropagationTest
    Map<String, Object> handleAbortTransaction(Map<String, Object> doc) {
        String lsid = extractSessionId(doc);

        if (lsid == null || !(doc.get("txnNumber") instanceof Number txnNumber)) {
            return TransactionRegistry.error(72, "InvalidOptions", "abortTransaction requires lsid and txnNumber");
        }

        return transactions.abort(transactionKey(lsid), txnNumber.longValue());
    }

    /** aborts the transactions of the given sessions of this user, of all its sessions for an empty list */
    private Map<String, Object> handleKillSessions(Map<String, Object> doc) {
        Set<String> ids = new java.util.HashSet<>();

        if (doc.get("killSessions") instanceof List<?> sessions) {
            for (Object session : sessions) {
                if (session instanceof Map<?, ?> m && m.get("id") != null) {
                    ids.add(sessionKey(m.get("id")));
                }
            }
        }

        AuthenticatedUser caller = authenticatedUser;
        transactions.kill(key -> Objects.equals(key.user(), caller) && (ids.isEmpty() || ids.contains(key.lsid())));
        return Doc.of("ok", 1.0);
    }

    /**
     * BSON binary of subtype 3 and 4 arrives as a UUID, every other subtype as a byte array, whose toString() is a different one each
     * time.
     */
    private static String sessionKey(Object id) {
        byte[] bytes = de.caluga.morphium.driver.bson.BinaryData.bytesOf(id);

        if (bytes != null) {
            if (bytes.length == 16) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                return new UUID(buffer.getLong(), buffer.getLong()).toString();
            }

            return HexFormat.of().formatHex(bytes);
        }

        return id.toString();
    }

    private String extractSessionId(Map<String, Object> doc) {
        Object lsid = doc.get("lsid");
        if (lsid instanceof Map) {
            Object id = ((Map<?, ?>) lsid).get("id");
            if (id != null) {
                return sessionKey(id);
            }
        }
        return null;
    }

    // Error handling helpers

    private String findDuplicateKeyError(Throwable e) {
        Throwable current = e;
        while (current != null) {
            String msg = current.getMessage();
            if (msg != null && msg.contains("Duplicate _id")) {
                return msg;
            }
            current = current.getCause();
        }
        return null;
    }

    private String getDeepestCauseMessage(Throwable e) {
        String msg = e.getMessage();
        Throwable current = e;
        StringBuilder sb = new StringBuilder();
        while (current != null) {
            String currentMsg = current.getMessage();
            if (currentMsg != null && !currentMsg.isEmpty()) {
                // Skip generic exception wrapper messages
                if (!currentMsg.equals("java.lang.reflect.InvocationTargetException") &&
                    !currentMsg.startsWith("java.lang.")) {
                    msg = currentMsg;
                }
            }
            // Also check class name for debugging
            sb.append(current.getClass().getSimpleName());
            if (current.getMessage() != null) {
                sb.append(": ").append(LogRedaction.messageOf(current));
            }
            sb.append(" -> ");
            current = current.getCause();
        }
        log.debug("Exception chain: {}", sb.toString());
        return msg != null ? msg : e.getClass().getSimpleName();
    }

    // ==================== Election Protocol Handlers ====================

    /**
     * Handle vote request from a candidate.
     */
    private Map<String, Object> processRequestVote(Map<String, Object> doc) {
        if (electionManager == null) {
            log.warn("Election not enabled, rejecting vote request");
            return Doc.of("ok", 0, "errmsg", "Election not enabled on this node");
        }

        try {
            VoteRequest request = VoteRequest.fromMap(doc);
            log.debug("Processing vote request: {}", request);

            if (!electionManager.isPeer(request.getCandidateId())) {
                return notAMember("requestVote", request.getCandidateId());
            }

            VoteResponse response = electionManager.handleVoteRequest(request);
            return response.toMap();
        } catch (Exception e) {
            log.error("Error processing vote request: {}", e.getMessage(), e);
            return Doc.of("ok", 0, "errmsg", "Error processing vote request: " + e.getMessage());
        }
    }

    private Map<String, Object> notAMember(String cmd, String address) {
        log.warn("Rejecting {} of {}: not in the seed list of this node", cmd, address);
        return Doc.of("ok", 0.0, "code", 13, "codeName", "Unauthorized",
                "errmsg", cmd + ": " + address + " is not a member of this replica set");
    }

    /**
     * Handle append entries (heartbeat) from leader.
     */
    private Map<String, Object> processAppendEntries(Map<String, Object> doc) {
        if (electionManager == null) {
            log.warn("Election not enabled, rejecting append entries");
            return Doc.of("ok", 0, "errmsg", "Election not enabled on this node");
        }

        try {
            AppendEntriesRequest request = AppendEntriesRequest.fromMap(doc);
            log.trace("Processing append entries: {}", request);

            // the leader of this request is the host this node replicates from and logs in to
            if (!electionManager.isPeer(request.getLeaderId())) {
                return notAMember("appendEntries", request.getLeaderId());
            }

            AppendEntriesResponse response = electionManager.handleAppendEntries(request);
            return response.toMap();
        } catch (Exception e) {
            log.error("Error processing append entries: {}", e.getMessage(), e);
            return Doc.of("ok", 0, "errmsg", "Error processing append entries: " + e.getMessage());
        }
    }

    /**
     * Get replica set status including election state.
     */
    /**
     * Member state of this node for replSetGetStatus (#356).
     *
     * <p>A secondary re-running its initial sync rejects every data-plane command with 13436 and
     * already advertises {@code secondary:false} in hello - but this command, the one an operator
     * types to ask "is this node usable?", used to answer SECONDARY regardless. A rolling restart
     * driven off that answer walks from node to node while each one holds nothing.
     *
     * <p>A syncing node reports RECOVERING (3), never STARTUP2 (5). An earlier version tried to
     * make mongod's distinction between the two by asking whether the node currently holds data -
     * which inverts during exactly the situation it describes: {@code clearLocalDatabases()}
     * empties the store at the start of every sync, so a re-syncing node would have reported
     * STARTUP2 while empty and flipped to RECOVERING as the copy arrived. Backwards. Telling a
     * first sync from a re-sync needs a record of whether this node ever held authoritative data,
     * which the store cannot supply once it has been cleared. Both states say the same thing to a
     * client and to a deploy script - do not send me anything - so this reports the one that is
     * true in every case instead of guessing between them.
     */
    private int myMemberState() {
        boolean syncing = secondarySyncingSupplier.getAsBoolean();
        ElectionState state = electionManager == null ? null : electionManager.getState();
        boolean isPrimaryNow = electionManager == null ? primary : state == ElectionState.LEADER;

        if (!isPrimaryNow && syncing) {
            return 3; // RECOVERING
        }

        if (electionManager == null) {
            return isPrimaryNow ? 1 : 2;
        }

        return switch (state) {
            case LEADER -> 1;
            case FOLLOWER -> 2;
            case CANDIDATE -> 3;
        };
    }

    private static String memberStateStr(int state) {
        return switch (state) {
            case 1 -> "PRIMARY";
            case 2 -> "SECONDARY";
            case 3 -> "RECOVERING";
            case 5 -> "STARTUP2";
            case 8 -> "DOWN";
            default -> "UNKNOWN";
        };
    }

    private Map<String, Object> processReplSetGetStatus() {
        Map<String, Object> status = new LinkedHashMap<>();
        status.put("set", rsName);
        // mongosh computes a member's lag as (date - optimeDate), so without `date` the whole
        // rs.status() output is decoration (#356).
        status.put("date", new java.util.Date());
        status.put("ok", 1.0);

        ReplicationCoordinator coordinator = replicationCoordinator();
        Map<String, Object> replStats = coordinator == null ? null : coordinator.getStats();
        @SuppressWarnings("unchecked")
        Map<String, Object> secondaryStats = replStats == null ? Map.of()
            : (Map<String, Object>) replStats.getOrDefault("secondaries", Map.of());
        long now = System.currentTimeMillis();

        if (electionManager != null) {
            Map<String, Object> electionStats = electionManager.getStats();
            status.put("term", electionStats.get("term"));
            status.put("heartbeatIntervalMillis", (long) electionManager.getHeartbeatIntervalMs());

            int myState = myMemberState();
            status.put("myState", myState);

            List<Map<String, Object>> members = new ArrayList<>();
            String myAddress = electionManager.getMyAddress();
            String currentLeader = electionManager.getCurrentLeader();
            int voters = 1 + electionManager.getPeerAddresses().size();
            status.put("majorityVoteCount", voters / 2 + 1);

            Map<String, Object> selfMember = new LinkedHashMap<>();
            selfMember.put("_id", 0);
            selfMember.put("name", myAddress);
            selfMember.put("health", 1.0);
            selfMember.put("state", myState);
            selfMember.put("stateStr", memberStateStr(myState));
            selfMember.put("uptime", (now - startedAtMs) / 1000);
            selfMember.put("self", true);

            if (myState == 1 && electionManager.getLeaderSinceMs() > 0) {
                selfMember.put("electionDate", new java.util.Date(electionManager.getLeaderSinceMs()));
            } else if (currentLeader != null && !currentLeader.equals(myAddress)) {
                selfMember.put("syncSourceHost", currentLeader);
            }

            members.add(selfMember);

            int memberId = 1;

            for (String peer : electionManager.getPeerAddresses()) {
                Map<String, Object> peerMember = new LinkedHashMap<>();
                peerMember.put("_id", memberId++);
                peerMember.put("name", peer);
                boolean reachable = electionManager.isPeerReachable(peer);
                int peerState;

                if (peer.equals(currentLeader)) {
                    peerState = 1;
                } else if (!reachable) {
                    // Matches real MongoDB's member state for this situation exactly
                    // (state=8, stateStr="DOWN") - was reachable, heartbeat ack has since
                    // gone stale. See ElectionManager#isPeerReachable for why a peer we've
                    // never yet heard from is NOT reported DOWN (avoids a startup race).
                    peerState = 8;
                } else {
                    peerState = 2;
                }

                peerMember.put("health", reachable ? 1.0 : 0.0);
                peerMember.put("state", peerState);
                peerMember.put("stateStr", memberStateStr(peerState));
                long lastContact = electionManager.getPeerLastContactMs(peer);

                if (lastContact > 0) {
                    peerMember.put("lastHeartbeat", new java.util.Date(lastContact));
                }

                addReplicationProgress(peerMember, secondaryStats, peer);
                members.add(peerMember);
            }

            status.put("members", members);
        } else {
            status.put("myState", myMemberState());
            status.put("term", 0);

            List<Map<String, Object>> members = new ArrayList<>();
            int memberId = 0;
            // compare against the seed-list identity, not the raw bind address (0.0.0.0)
            String myAddress = memberAddress();

            for (String h : hosts) {
                Map<String, Object> member = new LinkedHashMap<>();
                member.put("_id", memberId++);
                member.put("name", h);
                boolean isSelf = h.equals(myAddress);
                boolean isPrimary = h.equals(primaryHost);
                int state = isSelf ? myMemberState() : (isPrimary ? 1 : 2);
                member.put("health", 1.0);
                member.put("state", state);
                member.put("stateStr", memberStateStr(state));
                member.put("self", isSelf);

                if (isSelf) {
                    member.put("uptime", (now - startedAtMs) / 1000);
                } else {
                    addReplicationProgress(member, secondaryStats, h);
                }

                members.add(member);
            }

            status.put("members", members);
        }

        // PoppyDB replicates by a write sequence, which has no oplog-shaped equivalent - it gets
        // its own sub-document rather than being squeezed into optime fields that would then mean
        // something different here than they do against mongod (#356).
        if (replStats != null) {
            Map<String, Object> repl = new LinkedHashMap<>();
            repl.put("currentSequence", replStats.get("currentSequence"));
            repl.put("activeSecondaries", replStats.get("activeSecondaries"));
            repl.put("replicaSetSize", replStats.get("replicaSetSize"));
            // Progress is pushed to the primary via replSetProgress, so only the primary holds
            // first-hand numbers. A secondary answering this sees its own view and nothing else -
            // same caveat as rs.status() against a mongod secondary.
            repl.put("lagAccurate", isCurrentPrimary());
            status.put("poppyReplication", repl);
        }

        return status;
    }

    /** Copies one peer's replication progress into its member document, when the primary has it. */
    private void addReplicationProgress(Map<String, Object> member, Map<String, Object> secondaryStats,
                                        String peer) {
        Object raw = secondaryStats.get(peer);

        if (!(raw instanceof Map)) {
            return;
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> sec = (Map<String, Object>) raw;
        Object lastSeq = sec.get("lastSequence");
        Object lag = sec.get("lagSequences");
        Object heartbeat = sec.get("lastHeartbeat");

        if (lastSeq != null) {
            member.put("lastSequence", lastSeq);
        }

        if (lag != null) {
            member.put("lagSequences", lag);
        }

        if (heartbeat instanceof Number && ((Number) heartbeat).longValue() > 0) {
            member.put("lastProgressReceived", new java.util.Date(((Number) heartbeat).longValue()));
        }
    }

    /**
     * Process replSetStepDown command for graceful leadership handoff.
     * This is essential for rolling updates and maintenance operations.
     *
     * Command format:
     * {
     *   replSetStepDown: <seconds>,           // Time to refuse re-election
     *   secondaryCatchUpPeriodSecs: <seconds>,// Time to wait for secondaries to catch up
     *   force: <boolean>                      // Force stepdown even if no eligible secondary
     * }
     *
     * @return the answer, or null if it is sent once the handover is over
     */
    private Map<String, Object> processReplSetStepDown(ChannelHandlerContext ctx, Map<String, Object> doc, int requestId) {
        if (electionManager == null) {
            return Doc.of("ok", 0.0, "errmsg", "Election not enabled on this server", "code", 76);
        }

        if (!electionManager.isLeader()) {
            return Doc.of("ok", 0.0, "errmsg", "not primary so can't step down", "code", 10107);
        }

        // Parse step down duration (default 60 seconds)
        int stepDownSecs = 60;
        Object stepDownVal = doc.get("replSetStepDown");
        if (stepDownVal instanceof Number) {
            stepDownSecs = ((Number) stepDownVal).intValue();
        }

        // Parse secondary catch-up period (default 10 seconds)
        int catchUpSecs = 10;
        Object catchUpVal = doc.get("secondaryCatchUpPeriodSecs");
        if (catchUpVal instanceof Number) {
            catchUpSecs = ((Number) catchUpVal).intValue();
        }

        // Parse force flag
        boolean force = Boolean.TRUE.equals(doc.get("force"));

        log.info("Processing replSetStepDown: stepDownSecs={}, catchUpSecs={}, force={}",
                stepDownSecs, catchUpSecs, force);

        if (handover != null && electionManager.getPeerCount() > 0) {
            CompletableFuture<PrimaryHandover.Outcome> done = handover.start(stepDownSecs,
                    Math.clamp(catchUpSecs, 0, MAX_CATCH_UP_SECS) * 1000L);

            if (done == null) {
                return handoverRunning();
            }

            answerAfterHandover(ctx, done, outcome -> sendResponse(ctx, requestId,
                    outcome == PrimaryHandover.Outcome.STEPPED_DOWN ? Doc.of("ok", 1.0)
                    : Doc.of("ok", 0.0, "errmsg", "Step down failed", "code", 189)));
            return null;
        }

        try {
            // Perform graceful stepdown
            boolean success = electionManager.stepDown(stepDownSecs, catchUpSecs, force);
            if (success) {
                log.info("Successfully stepped down as leader");
                return Doc.of("ok", 1.0);
            } else {
                return Doc.of("ok", 0.0, "errmsg", "Step down failed - no eligible secondary caught up", "code", 189);
            }
        } catch (Exception e) {
            log.error("Error during stepdown: {}", e.getMessage(), e);
            return Doc.of("ok", 0.0, "errmsg", "Step down error: " + e.getMessage(), "code", 1);
        }
    }

    /**
     * Answer a peer's {@code poppyRestoreStatus} probe (#391) with this node's restore finding.
     * Read-only; see {@link RestoreStatus} for the wire form and why this is its own command.
     */
    private Map<String, Object> processRestoreStatus() {
        if (electionManager == null) {
            return Doc.of("ok", 0.0, "errmsg", "Election not enabled on this server", "code", 76);
        }
        return electionManager.restoreStatus().toMap();
    }

    /**
     * {@code poppyAcceptPartialRestore} (#391): lift the partial-restore candidacy guard on THIS
     * node at once, so it may become primary with its incomplete data. For the case the
     * automatic cluster-wide acceptance does not apply (mixed versions during a rolling upgrade,
     * a peer that is down) or when the operator wants to pick a specific node. Answers
     * {@code ok:1} with {@code lifted} (false if there was nothing to lift, or the data is
     * incomplete for another reason than a failed restore) and the failed dump file names.
     */
    private Map<String, Object> processAcceptPartialRestore() {
        if (electionManager == null) {
            return Doc.of("ok", 0.0, "errmsg", "Election not enabled on this server", "code", 76);
        }
        List<String> files = electionManager.getFailedRestoreFiles();
        boolean lifted = electionManager.acceptPartialRestore("operator command poppyAcceptPartialRestore");
        log.warn("poppyAcceptPartialRestore: lifted={}, failed dump files {}", lifted, files);
        return Doc.of("ok", 1.0, "lifted", lifted, "failedFiles", new java.util.ArrayList<>(files),
                "dataComplete", electionManager.isDataComplete());
    }

    /**
     * Process replSetFreeze command to temporarily prevent this node from seeking election.
     * Used for maintenance operations and controlled failover.
     *
     * Command format:
     * {
     *   replSetFreeze: <seconds>  // 0 to unfreeze, positive to freeze for N seconds
     * }
     */
    private Map<String, Object> processReplSetFreeze(Map<String, Object> doc) {
        if (electionManager == null) {
            return Doc.of("ok", 0.0, "errmsg", "Election not enabled on this server", "code", 76);
        }

        int freezeSecs = 0;
        Object freezeVal = doc.get("replSetFreeze");
        if (freezeVal instanceof Number) {
            freezeSecs = ((Number) freezeVal).intValue();
        }

        if (freezeSecs < 0) {
            return Doc.of("ok", 0.0, "errmsg", "freeze time must be >= 0", "code", 1);
        }

        log.info("Processing replSetFreeze: {} seconds", freezeSecs);

        try {
            if (freezeSecs == 0) {
                electionManager.unfreeze();
                log.info("Node unfrozen - can seek election");
            } else {
                electionManager.freeze(freezeSecs);
                log.info("Node frozen for {} seconds - will not seek election", freezeSecs);
            }
            return Doc.of("ok", 1.0);
        } catch (Exception e) {
            log.error("Error during freeze: {}", e.getMessage(), e);
            return Doc.of("ok", 0.0, "errmsg", "Freeze error: " + e.getMessage(), "code", 1);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // #331: routine client disconnects at DEBUG, real errors at ERROR (with stack trace)
        NettyChannelLogging.logChannelException(log, "Handler", ctx, cause);
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        log.debug("Channel inactive, cleaning up ({} cursors to kill)", channelCursors.size());

        // #568: a repetition that waits for its first execution goes with the connection. The first execution is not touched, it tells the ledger itself.
        LedgerWait ledgerWait = ctx.channel().attr(LEDGER_WAIT_KEY).getAndSet(null);

        if (ledgerWait != null && ledgerWait.timeout != null) {
            ledgerWait.timeout.cancel(false);
        }

        // Replication flow control: a dropped connection discards its parked writes - nothing
        // of them was executed and the client got no reply, the same as an abort before sending.
        // The gate must forget their tokens too, or a later release would schedule a drain for a
        // channel that no longer exists.
        java.util.ArrayDeque<ParkedCommand> parkedWrites = ctx.channel().attr(PARKED_WRITES_KEY).getAndSet(null);

        if (parkedWrites != null && !parkedWrites.isEmpty()) {
            if (cursorManager != null) {
                cursorManager.replicationFlowControl().unpark(new ParkToken(ctx.channel()));
                cursorManager.noteFlowControlUnparkedWrites(parkedWrites.size());
            }
            parkedWrites.clear();
        }

        // Kill all cursors owned by this channel to prevent thread/subscription leaks.
        // A cursor is either a watch/tailable cursor (owned by cursorManager) or a
        // server-side find cursor (in this instance's findCursorRegistry) — clean up both,
        // since an unexhausted find cursor would otherwise leak permanently on disconnect.
        for (Long cursorId : channelCursors) {
            cursorOwners.remove(cursorId);
            if (findCursorRegistry.remove(cursorId) != null) {
                log.debug("Removed orphaned find cursor {} on channel disconnect", cursorId);
            } else if (cursorManager.killCursor(cursorId)) {
                log.debug("Killed orphaned cursor {} on channel disconnect", cursorId);
            }
        }
        channelCursors.clear();
        // a transaction survives its connection: it belongs to the session (TransactionRegistry)
        super.channelInactive(ctx);
    }

    // ── Direct dispatch methods for hot-path commands ──
    // These bypass the GenericCommand reflection roundtrip by calling
    // InMemoryDriver methods directly with the parsed Map.

    // TODO: In-process LoopbackDriver shortcut
    //
    // PoppyDB and InMemoryDriver run in the same JVM. The current data path is:
    //   Client → TCP → Netty decode → Map → InMemoryDriver.insert() → Map → Netty encode → TCP → Client
    //
    // A "LoopbackDriver" that implements MorphiumDriver but calls InMemoryDriver
    // directly would skip TCP + Netty entirely, making PoppyDB usable as an
    // embedded in-process database with zero network overhead.
    //
    // The wire protocol path (this class) would remain for external clients.
    // The LoopbackDriver would be selected automatically when the Morphium instance
    // is configured to use the same PoppyDB that runs in-process.

    @SuppressWarnings("unchecked")
    // package-private: exercised by FastPathOptionsTest (no server/socket needed)
    Map<String, Object> processInsertDirect(Map<String, Object> doc) throws MorphiumDriverException {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("insert");
        List<Map<String, Object>> docs = (List<Map<String, Object>>) doc.get("documents");
        if (docs == null) docs = List.of();
        // The fast path used the 4-arg overload, which hardcodes ordered=true - a client's
        // ordered:false (continue past individual failures) was silently ignored (#252).
        boolean ordered = !(Boolean.FALSE.equals(doc.get("ordered")));
        try (var bypass = driver.bypassDocumentValidation(Boolean.TRUE.equals(doc.get("bypassDocumentValidation")))) {
            var writeErrors = driver.insert(db, coll, docs, null, ordered);
            Map<String, Object> answer = Doc.of("ok", 1.0, "n", docs.size());
            if (writeErrors != null && !writeErrors.isEmpty()) {
                answer.put("writeErrors", writeErrors);
                answer.put("n", InMemoryDriver.insertedCountFromWriteErrors(docs.size(), ordered, writeErrors));
            }
            return answer;
        } catch (MorphiumDriverException e) {
            // the driver sets a mongo code for typed failures (11000, 10334, 146 ExceededMemoryLimit from the
            // memory watermark); a failure without a code is not a write error of one document
            Object code = e.getMongoCode();

            if (code == null) {
                throw e;
            }

            return Doc.of("ok", 1.0, "n", 0, "nModified", 0, "writeErrors",
                    List.of(Doc.of("index", 0, "code", code, "errmsg", e.getMessage())));
        }
    }

    /** the hint of a read command of a fast path, refused like mongod does */
    private void checkHintOf(String db, String coll, Map<String, Object> command, Map<String, Object> filter) throws MorphiumDriverException {
        if (command.containsKey("hint")) {
            driver.checkHint(db, coll, command.get("hint"), command.get("collation"), filter, false);
        }
    }

    /** the collation of a command or statement; refused like mongod does if it is none */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> collationOf(Map<String, Object> command) {
        Object collation = command.get("collation");
        CollationRules.check(collation);
        return (Map<String, Object>) collation;
    }

    @SuppressWarnings("unchecked")
    // package-private: exercised by FastPathOptionsTest
    Map<String, Object> processFindDirect(ChannelHandlerContext ctx, Map<String, Object> doc, int requestId) {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("find");
        Map<String, Object> filter = (Map<String, Object>) doc.get("filter");
        Map<String, Object> sort = (Map<String, Object>) doc.get("sort");
        Map<String, Object> projection = (Map<String, Object>) doc.get("projection");
        // The client's collation was ignored on this path (#252 follow-up) - update/delete/
        // count/distinct were fixed, find was not.
        Map<String, Object> collation = collationOf(doc);

        // the generic path reads the reverse natural order
        if (InMemoryDriver.isReverseNatural(doc.get("hint"))) {
            return null;
        }

        checkHintOf(db, coll, doc, filter);
        Integer limit = doc.get("limit") instanceof Number ? ((Number) doc.get("limit")).intValue() : 0;
        Integer skip = doc.get("skip") instanceof Number ? ((Number) doc.get("skip")).intValue() : 0;
        Integer batchSize = doc.get("batchSize") instanceof Number ? ((Number) doc.get("batchSize")).intValue() : 0;

        // Handle tailable cursors via generic path
        if (Boolean.TRUE.equals(doc.get("tailable"))) {
            return null; // signals caller to use generic path — not implemented here
        }

        if (filter == null) filter = Doc.of();

        if (batchSize > 0 && driver.isTransactionInProgress()) {
            // the whole result of the snapshot is kept: a later getMore runs outside of the transaction
            var all = driver.find(db, coll, filter, sort, projection, collation, skip, limit);

            if (all.size() > batchSize) {
                long cursorId = findCursorRegistry.nextCursorId();
                findCursorRegistry.put(cursorId, new FindCursorRegistry.FindCursorState(db, coll, filter, sort, projection,
                        collation, new ArrayList<>(all.subList(batchSize, all.size())), batchSize, skip + all.size(), true, 0));
                cursorOwners.record(cursorId, authenticatedUser);
                channelCursors.add(cursorId);
                return Doc.of("ok", 1.0, "cursor",
                        Doc.of("firstBatch", new ArrayList<>(all.subList(0, batchSize)), "id", cursorId, "ns", db + "." + coll));
            }

            return Doc.of("ok", 1.0, "cursor", Doc.of("firstBatch", all, "id", 0L, "ns", db + "." + coll));
        }

        if (batchSize > 0) {
            // Bounded-retention path: fetch only one window (firstBatch + a retained tail of
            // at most MAX_RETAINED_BATCHES batches) instead of the full matching result set.
            // When the window drains, getMore re-executes this same query with an advanced
            // skip (see refillFindCursorWindow) rather than holding the remainder in memory.
            int windowSize = MAX_RETAINED_BATCHES * batchSize;
            int fetchLimit = batchSize + windowSize;
            if (limit > 0) fetchLimit = Math.min(fetchLimit, limit);
            var window = driver.find(db, coll, filter, sort, projection, collation, skip, fetchLimit);

            if (window.size() > batchSize) {
                List<Map<String, Object>> firstBatch = new ArrayList<>(window.subList(0, batchSize));
                List<Map<String, Object>> retained = new ArrayList<>(window.subList(batchSize, window.size()));
                long cursorId = findCursorRegistry.nextCursorId();
                int nextSkip = skip + window.size();
                boolean hasLimit = limit > 0;
                int remainingLimit = hasLimit ? Math.max(0, limit - window.size()) : 0;
                findCursorRegistry.put(cursorId, new FindCursorRegistry.FindCursorState(db, coll, filter, sort, projection,
                        collation, retained, batchSize, nextSkip, hasLimit, remainingLimit));
                cursorOwners.record(cursorId, authenticatedUser);
                channelCursors.add(cursorId);
                return Doc.of("ok", 1.0, "cursor",
                        Doc.of("firstBatch", firstBatch, "id", cursorId, "ns", db + "." + coll));
            }

            return Doc.of("ok", 1.0, "cursor",
                    Doc.of("firstBatch", window, "id", 0L, "ns", db + "." + coll));
        }

        // No batchSize requested — single-shot fetch of the full (limit-bounded) result set,
        // returned inline with no server-side cursor (unchanged from prior behaviour).
        var results = driver.find(db, coll, filter, sort, projection, collation, skip, limit);
        return Doc.of("ok", 1.0, "cursor",
                Doc.of("firstBatch", results, "id", 0L, "ns", db + "." + coll));
    }

    /**
     * Re-executes {@code state}'s query with an advanced skip offset to refill its retained
     * window once it has drained. No-op if the document budget from an original positive
     * {@code limit} has already been exhausted. See {@link FindCursorRegistry.FindCursorState}
     * for the concurrent-write caveat this re-execution carries.
     */
    // package-private: exercised by FastPathOptionsTest
    void refillFindCursorWindow(FindCursorRegistry.FindCursorState state) {
        if (state.hasLimit && state.remainingLimit <= 0) {
            return;
        }
        int windowSize = MAX_RETAINED_BATCHES * state.batchSize;
        int fetchLimit = state.hasLimit ? Math.min(windowSize, state.remainingLimit) : windowSize;
        if (fetchLimit <= 0) return;
        List<Map<String, Object>> refill = driver.find(state.db, state.collection, state.filter,
                state.sort, state.projection, state.collation, state.nextSkip, fetchLimit);
        state.nextSkip += refill.size();
        if (state.hasLimit) state.remainingLimit -= refill.size();
        state.remaining.addAll(refill);
    }

    @SuppressWarnings("unchecked")
    // package-private: exercised by FastPathOptionsTest
    Map<String, Object> processUpdateDirect(Map<String, Object> doc) {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("update");
        List<Map<String, Object>> updates = (List<Map<String, Object>>) doc.get("updates");
        if (updates == null) return Doc.of("ok", 1.0, "n", 0, "nModified", 0);

        // as mongod: a statement of the wrong shape fails the command before any statement has run
        try {
            InMemoryDriver.checkUpdateStatements(updates);
        } catch (MorphiumDriverException e) {
            return errorAnswer(e, "");
        }

        // like mongod: an ordered update (the default) stops at the first rejected statement, ordered:false goes on (MOR-069)
        boolean ordered = !(Boolean.FALSE.equals(doc.get("ordered")));
        int totalN = 0, totalModified = 0;
        List<Map<String, Object>> writeErrors = new ArrayList<>();
        List<Map<String, Object>> upserted = new ArrayList<>();
        boolean bypassValidation = Boolean.TRUE.equals(doc.get("bypassDocumentValidation"));
        for (int i = 0; i < updates.size(); i++) {
            var upd = updates.get(i);
            Map<String, Object> q = (Map<String, Object>) upd.get("q");
            // u is an update document, a replacement, or an array of stages (a pipeline-style update)
            List<Map<String, Object>> pipeline = upd.get("u") instanceof List<?> stages ? (List<Map<String, Object>>) stages : null;
            Map<String, Object> u = pipeline == null ? (Map<String, Object>) upd.get("u") : null;
            boolean multi = Boolean.TRUE.equals(upd.get("multi"));
            boolean upsert = Boolean.TRUE.equals(upd.get("upsert"));

            // as mongod: the whole command fails at this statement, also an unordered one; the statements before it have run
            if (multi && upd.get("sort") != null) {
                return Doc.of("ok", 0.0, "errmsg", "Cannot specify sort with multi=true", "code", 9, "codeName", "FailedToParse");
            }

            try (var bypass = driver.bypassDocumentValidation(bypassValidation)) {
                // The per-update collation was hardcoded to null here (#252); arrayFilters
                // were dropped entirely, breaking $[<identifier>] updates over the wire (#256).
                if (upd.containsKey("hint")) {
                    driver.checkHint(db, coll, upd.get("hint"), upd.get("collation"), q, upsert);
                }

                var result = driver.update(db, coll, q, (Map<String, Object>) upd.get("sort"), u, pipeline, multi, upsert,
                                           collationOf(upd), null, (List<Map<String, Object>>) upd.get("arrayFilters"),
                                           pipeline == null ? null
                                           : InMemoryDriver.updateVariables((Map<String, Object>) doc.get("let"), (Map<String, Object>) upd.get("c")));
                if (result != null) {
                    totalN += result.getOrDefault("n", 0) instanceof Number ? ((Number) result.get("n")).intValue() : 0;
                    totalModified += result.getOrDefault("nModified", 0) instanceof Number ? ((Number) result.get("nModified")).intValue() : 0;
                    if (result.containsKey("upsertedIds")) {
                        @SuppressWarnings("unchecked")
                        List<Object> ids = (List<Object>) result.get("upsertedIds");
                        for (Object id : ids) {
                            upserted.add(Doc.of("index", i, "_id", id));
                        }
                    }
                    if (result.containsKey("writeErrors")) {
                        @SuppressWarnings("unchecked")
                        List<Map<String, Object>> errors = (List<Map<String, Object>>) result.get("writeErrors");
                        for (Map<String, Object> err : errors) {
                            Map<String, Object> errorWithIndex = new java.util.HashMap<>(err);
                            errorWithIndex.put("index", i);
                            writeErrors.add(errorWithIndex);
                        }
                    }
                }
            } catch (InMemoryDriver.UpdateCommandRefusal e) {
                return errorAnswer(e, "");
            } catch (Exception e) {
                Map<String, Object> writeError = Doc.of("index", i, "code", rejectionCode(e), "errmsg", e.getMessage());
                putErrInfo(writeError, e);
                writeErrors.add(writeError);
            }

            if (ordered && !writeErrors.isEmpty()) {
                break;
            }
        }
        Map<String, Object> answer = Doc.of("ok", 1.0, "n", totalN + upserted.size(), "nModified", totalModified);
        if (!upserted.isEmpty()) answer.put("upserted", upserted);
        if (!writeErrors.isEmpty()) answer.put("writeErrors", writeErrors);
        return answer;
    }

    /**
     * The code of mongod for a statement that the driver rejected (2, 9, 14, 40, 52, 56, 66, 11000, ...): the code of the exception, or the first code of its
     * write errors. A failure without a code (a ClassCastException of an update on a value of the wrong type) is a BadValue (2), not a duplicate key (MOR-069).
     */
    static Object rejectionCode(Exception e) {
        if (e instanceof MorphiumDriverException m) {
            if (m.getMongoCode() != null) {
                return m.getMongoCode();
            }

            if (m.getWriteErrors() != null && !m.getWriteErrors().isEmpty() && m.getWriteErrors().get(0).get("code") != null) {
                return m.getWriteErrors().get(0).get("code");
            }
        }

        return 2;
    }

    @SuppressWarnings("unchecked")
    // package-private: exercised by FastPathOptionsTest
    Map<String, Object> processDeleteDirect(Map<String, Object> doc) {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("delete");
        List<Map<String, Object>> deletes = (List<Map<String, Object>>) doc.get("deletes");
        if (deletes == null) return Doc.of("ok", 1.0, "n", 0);

        // like mongod: an ordered delete (the default) stops at the first rejected statement, ordered:false goes on (MOR-070)
        boolean ordered = !(Boolean.FALSE.equals(doc.get("ordered")));
        int totalDeleted = 0;
        List<Map<String, Object>> writeErrors = new ArrayList<>();
        for (int i = 0; i < deletes.size(); i++) {
            var del = deletes.get(i);
            Map<String, Object> q = (Map<String, Object>) del.get("q");
            int limit = del.get("limit") instanceof Number ? ((Number) del.get("limit")).intValue() : 0;
            try {
                if (del.containsKey("hint")) {
                    driver.checkHint(db, coll, del.get("hint"), del.get("collation"), q, false);
                }

                // The per-delete collation was hardcoded to null here (#252).
                var result = driver.delete(db, coll, q, null, limit != 1,
                                           collationOf(del), null);
                if (result != null && result.get("n") instanceof Number) {
                    totalDeleted += ((Number) result.get("n")).intValue();
                }
            } catch (Exception e) {
                // the delete was swallowed with a log line and answered ok: a query that mongod refuses looked like a delete of nothing
                log.warn("Delete error: {}", LogRedaction.describe(e));
                writeErrors.add(Doc.of("index", i, "code", rejectionCode(e), "errmsg", String.valueOf(e.getMessage())));
            }

            if (ordered && !writeErrors.isEmpty()) {
                break;
            }
        }
        Map<String, Object> answer = Doc.of("ok", 1.0, "n", totalDeleted);
        if (!writeErrors.isEmpty()) answer.put("writeErrors", writeErrors);
        return answer;
    }

    @SuppressWarnings("unchecked")
    // package-private: exercised by FastPathOptionsTest
    Map<String, Object> processCountDirect(Map<String, Object> doc) {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("count");
        Map<String, Object> query = (Map<String, Object>) doc.get("query");
        if (query == null) query = Doc.of();
        checkHintOf(db, coll, doc, query);
        // The client's collation was hardcoded to null here (#252).
        long n = driver.countWithCollation(db, coll, query, collationOf(doc), null);
        // Return as int to match MongoDB wire protocol (CountMongoCommand.getCount casts to Integer)
        try {
            return Doc.of("ok", 1.0, "n", InMemoryDriver.countOf(n, doc));
        } catch (MorphiumDriverException e) {
            return errorAnswer(e, "");
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> processDistinctDirect(Map<String, Object> doc) {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("distinct");
        String key = (String) doc.get("key");
        Map<String, Object> query = (Map<String, Object>) doc.get("query");
        if (query == null) query = Doc.of();
        checkHintOf(db, coll, doc, query);
        // The client's collation was hardcoded to null here (#252).
        var values = driver.distinct(db, coll, key, query, collationOf(doc));
        return Doc.of("ok", 1.0, "values", values);
    }

    @SuppressWarnings("unchecked")
    // package-private: exercised directly by CreateIndexesFastPathTest (no server/socket needed)
    Map<String, Object> processCreateIndexesDirect(Map<String, Object> doc) {
        String db = (String) doc.get("$db");
        String coll = (String) doc.get("createIndexes");
        List<Map<String, Object>> indexes = (List<Map<String, Object>>) doc.get("indexes");
        driver.checkIndexSpecifications(indexes);

        if (indexes != null) {
            List<InMemoryDriver.IndexRequest> requests = new ArrayList<>(indexes.size());

            for (var idx : indexes) {
                Map<String, Object> key = (Map<String, Object>) idx.get("key");
                // Forward the WHOLE index spec (minus the key itself) rather than hand-picking
                // unique/name: expireAfterSeconds (TTL), sparse, background, hidden and
                // partialFilterExpression were silently dropped, so e.g. a TTL index was created but
                // never expired anything (#244). Copying wholesale also means any option the generic
                // command path gains in future does not need this fast path updated separately.
                Map<String, Object> options = new HashMap<>(idx);
                options.remove("key");
                requests.add(new InMemoryDriver.IndexRequest(key, options));
            }

            // all of one command or none (#616)
            driver.createIndexes(db, coll, requests);
        }
        return Doc.of("ok", 1.0);
    }
}
