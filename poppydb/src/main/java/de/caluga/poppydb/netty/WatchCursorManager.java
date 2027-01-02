package de.caluga.poppydb.netty;

import io.netty.channel.ChannelHandlerContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.inmem.InMemoryDriver.ServerTail;
import de.caluga.morphium.driver.inmem.InMemoryDriver.TailListener;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages watch cursors (change streams) and tailable cursors asynchronously.
 *
 * Instead of blocking threads with queue.poll(timeout), this manager uses
 * CompletableFuture to handle getMore requests asynchronously. When an event
 * arrives, all pending getMore requests for that cursor are completed.
 */
public class WatchCursorManager {

    private static final Logger log = LoggerFactory.getLogger(WatchCursorManager.class);

    // Per-cursor buffer cap. A change stream / tailable cursor whose client stops reading
    // must not accumulate events without bound. On overflow the cursor is killed with a
    // CursorKilled-style error rather than risking OOM.
    static final int MAX_CURSOR_QUEUE_SIZE = 10_000;

    // #321: per-cursor byte budget on top of the count cap. The count cap alone lets a slow
    // consumer of ~300KB documents pin ~3GB (10,000 x 300KB) on the primary - each queued event
    // shares its fullDocument payload with the replay-buffer entry, so replay-buffer byte
    // eviction frees nothing while the cursor still references it. 0 disables the byte bound.
    private volatile long cursorQueueByteBudget = DEFAULT_CURSOR_QUEUE_BYTE_BUDGET;
    static final long DEFAULT_CURSOR_QUEUE_BYTE_BUDGET = 64L * 1024 * 1024;

    // #321-addendum: GLOBAL byte budget across ALL live watch cursors' queued events. The
    // per-cursor budget bounds any one slow consumer, but with N open cursors the total is
    // unbounded (124 cursors x per-cursor budget on the acceptance bus's primary). Each queued
    // event's bytes are shared with the replay buffer, so even replay-buffer eviction frees
    // nothing while any cursor still references it; the only real bound is a global one. On
    // overflow the NEWEST offending cursor is killed, the same overflow policy as the per-cursor
    // budget (slow/absent consumer). 0 disables the global bound (default, opt-in to avoid
    // changing behaviour for existing deployments).
    private volatile long globalCursorByteBudget = DEFAULT_GLOBAL_CURSOR_BYTE_BUDGET;
    static final long DEFAULT_GLOBAL_CURSOR_BYTE_BUDGET = 0L;
    /** Sum of state.queuedBytes over every live watch cursor - kept exactly in lockstep with it. */
    private final java.util.concurrent.atomic.AtomicLong totalQueuedBytes =
        new java.util.concurrent.atomic.AtomicLong(0L);

    // #321/#322: injectable count cap - MAX_CURSOR_QUEUE_SIZE stays the default, but tests (and
    // the two-node scenarios of #322) need to shrink it without buffering 10,000 real events.
    private volatile int maxCursorQueueSize = MAX_CURSOR_QUEUE_SIZE;

    // MOR-181/MOR-195: a replication cursor is bounded by bytes only (replicationByteLimit): one
    // large command delivers its events synchronously on the writer thread before the secondary
    // drains a single one, and the flow control gate measures bytes. The event count cap
    // (replay-buffer-events) applies only while there is no byte budget.
    static final int DEFAULT_REPLICATION_CURSOR_QUEUE_SIZE = 100_000;
    private volatile int maxReplicationCursorQueueSize = DEFAULT_REPLICATION_CURSOR_QUEUE_SIZE;

    // the replay buffer's byte budget: queued events share their documents with that buffer, so
    // up to this size they cost little extra
    static final long DEFAULT_REPLAY_BUFFER_BYTE_BUDGET = 256L * 1024 * 1024;
    private volatile long replayBufferByteBudget = DEFAULT_REPLAY_BUFFER_BYTE_BUDGET;

    /** The replay buffer's byte budget, one of the two inputs of the replication cursor limit. */
    public void setReplayBufferByteBudget(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("replayBufferByteBudget must be >= 0 (0 = disabled)");
        }

        this.replayBufferByteBudget = bytes;
    }

    /**
     * Hard byte limit of one replication cursor: the larger of cursor-queue-budget (the flow
     * control gate's reference size) and the replay-buffer byte budget, or four times
     * cursor-queue-budget when the replay buffer has no byte budget. 0 when cursor-queue-budget
     * is 0: then the event count cap is the only bound.
     */
    public long replicationByteLimit() {
        long budget = cursorQueueByteBudget;

        if (budget == 0) {
            return 0;
        }

        long replay = replayBufferByteBudget;

        if (replay == 0) {
            return budget > Long.MAX_VALUE / 4 ? Long.MAX_VALUE : budget * 4;
        }

        return Math.max(budget, replay);
    }

    /** Per-cursor byte budget for buffered, undelivered events; 0 disables the byte bound. */
    public void setCursorQueueByteBudget(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("cursorQueueByteBudget must be >= 0 (0 = disabled)");
        }

        this.cursorQueueByteBudget = bytes;
    }

    public long getCursorQueueByteBudget() {
        return cursorQueueByteBudget;
    }

    /**
     * Replaces the flow-control gate with one running the given settings (the configuration
     * step calls this with the server options). The reference size stays this manager's
     * cursor-queue byte budget. Only expected while nothing is parked: configuration is applied
     * before traffic.
     */
    public void setReplicationFlowControlSettings(ReplicationFlowControlSettings settings) {
        this.flowControlSettings = settings;
        java.util.function.LongSupplier clock = System::currentTimeMillis;
        this.flowControlClock = clock;
        installFlowControlGate(new ReplicationFlowControl(settings, this::getCursorQueueByteBudget, clock));
    }

    /** The active gate; serverStatus reads its statusSnapshot (spec 3.7). */
    public ReplicationFlowControl replicationFlowControl() {
        return flowControl;
    }

    public ReplicationFlowControlSettings replicationFlowControlSettings() {
        return flowControlSettings;
    }

    /** The max-wait of the installed gate (spec 3.4): how long a parked write may wait at most. */
    public long flowControlMaxWaitMs() {
        return flowControlSettings.maxWaitMs();
    }

    /**
     * The gate's clock. Parked-write entry times MUST be recorded with it, not with a separate
     * wall clock: only then does the entry-time max-wait check agree with the gate's own
     * expiry, which the injected test clock changes together.
     */
    public long flowControlNow() {
        return flowControlClock.getAsLong();
    }

    /**
     * Test hook: install a gate whose clock the test controls (wall-clock independent max-wait
     * evaluation), with the currently active settings.
     */
    void setReplicationFlowControlForTest(java.util.function.LongSupplier clock) {
        this.flowControlClock = clock;
        installFlowControlGate(new ReplicationFlowControl(flowControlSettings, this::getCursorQueueByteBudget, clock));
    }

    /**
     * Installs a gate instance and re-attaches the shared release listener when the handler
     * hooks are already registered - releases of a REPLACED gate are still delivered to the
     * same token sink. The old instance's listener is orphaned with it, which is harmless.
     */
    private void installFlowControlGate(ReplicationFlowControl gate) {
        this.flowControl = gate;
        if (flowControlHooks != null) {
            gate.setReleaseListener(this::flowControlTokensReleased);
        }
    }

    /**
     * The handler-side parking hooks for this manager's gate: the handler turns released,
     * timed-out and role-changed tokens into event-loop actions on the token's channel.
     */
    public interface FlowControlHooks {
        /** The gate opened: the tokens' writes may run (schedule each channel's drain). */
        void parkTokensReleased(List<Object> tokens);

        /** The max-wait tick expired the tokens: run exactly the expired write of each channel. */
        void parkedTokensTimedOut(List<Object> tokens);

        /** The node lost the primary role: answer the tokens' writes with NotWritablePrimary. */
        void parkedWritesNotPrimary(List<Object> tokens);
    }

    private final AtomicBoolean flowControlHooksRegistered = new AtomicBoolean(false);
    private volatile FlowControlHooks flowControlHooks;

    /**
     * Registers the handler-side parking hooks exactly once per manager (the gate's
     * setReleaseListener replaces, so every later caller must be a no-op). The hooks attach the
     * gate's release listener; the max-wait expiry tick and the role-change path feed the same
     * hooks. Returns true only for the call that performed the registration.
     */
    public boolean registerFlowControlHooks(FlowControlHooks hooks) {
        if (hooks == null || !flowControlHooksRegistered.compareAndSet(false, true)) {
            return false;
        }
        this.flowControlHooks = hooks;
        flowControl.setReleaseListener(this::flowControlTokensReleased);
        return true;
    }

    private void flowControlTokensReleased(List<Object> tokens) {
        FlowControlHooks hooks = this.flowControlHooks;
        if (hooks != null) {
            hooks.parkTokensReleased(tokens);
        }
    }

    /**
     * Lifecycle hook for {@code PoppyDB.onLeadershipChange} (spec 3.5): the node is no longer
     * primary. The gate is reset (opens, forgets all members) and every parked write is handed
     * to the hooks to be answered NotWritablePrimary (10107) - nothing executes.
     */
    public void failParkedWritesNotPrimary() {
        List<Object> tokens = flowControl.reset();
        if (tokens.isEmpty()) {
            return;
        }
        FlowControlHooks hooks = this.flowControlHooks;
        if (hooks != null) {
            hooks.parkedWritesNotPrimary(tokens);
        }
    }

    // Max-wait expiry: one 100 ms task on this manager's scheduler, alive only while any write
    // is parked (started/stopped on the parked-count transitions, guarded by the count itself -
    // every start/stop pair is bracketed by a count change, so a missed stop is caught by the
    // next tick's count check and a missed start by the next park).
    private static final long FLOW_CONTROL_TICK_MS = 100;
    private final AtomicInteger flowControlParkedWrites = new AtomicInteger(0);
    private final Object flowControlExpiryLock = new Object();
    private java.util.concurrent.ScheduledFuture<?> flowControlExpiryTask;

    /** A parked write entered a connection FIFO (handler side). */
    public void noteFlowControlParkedWrite() {
        if (flowControlParkedWrites.getAndIncrement() == 0) {
            ensureFlowControlExpiryTask();
        }
    }

    /** n parked writes left their connection FIFOs (executed, dropped, or answered 10107). */
    public void noteFlowControlUnparkedWrites(int n) {
        if (n <= 0) {
            return;
        }
        // Clamped at zero: every FIFO entry is counted once on entry and once on exit, so a
        // negative count can only come from a double decrement - a bug, but one that must not
        // disarm the expiry ticker for every later park (getAndIncrement() == 0 would never be
        // seen again). Log it loudly and keep the counter honest.
        int before = flowControlParkedWrites.getAndUpdate(current -> Math.max(0, current - n));
        if (before < n) {
            log.error("flow-control parked-write counter would go negative ({} - {}) - double decrement, clamped at 0",
                    before, n);
        }
        if (before <= n) {
            cancelFlowControlExpiryTask();
        }
    }

    private void ensureFlowControlExpiryTask() {
        synchronized (flowControlExpiryLock) {
            if (flowControlExpiryTask == null) {
                flowControlExpiryTask = scheduler.scheduleWithFixedDelay(
                        this::flowControlExpiryTick, FLOW_CONTROL_TICK_MS, FLOW_CONTROL_TICK_MS,
                        TimeUnit.MILLISECONDS);
            }
        }
    }

    private void cancelFlowControlExpiryTask() {
        synchronized (flowControlExpiryLock) {
            if (flowControlExpiryTask != null) {
                flowControlExpiryTask.cancel(false);
                flowControlExpiryTask = null;
            }
        }
    }

    private void flowControlExpiryTick() {
        if (flowControlParkedWrites.get() <= 0) {
            return;
        }
        List<Object> due = flowControl.expireDue();
        if (due.isEmpty()) {
            return;
        }
        FlowControlHooks hooks = this.flowControlHooks;
        if (hooks != null) {
            hooks.parkedTokensTimedOut(due);
        }
    }

    /** How many commands are queued across all connections' parked FIFOs (test observation). */
    int flowControlParkedWriteCount() {
        return flowControlParkedWrites.get();
    }

    /** Whether the max-wait ticker is currently scheduled (test observation). */
    boolean isFlowControlExpiryScheduledForTest() {
        synchronized (flowControlExpiryLock) {
            return flowControlExpiryTask != null && !flowControlExpiryTask.isCancelled();
        }
    }


    /** Global byte budget across all watch cursors' buffered events; 0 disables the global bound. */
    public void setGlobalCursorByteBudget(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("globalCursorByteBudget must be >= 0 (0 = disabled)");
        }

        this.globalCursorByteBudget = bytes;
    }

    public long getGlobalCursorByteBudget() {
        return globalCursorByteBudget;
    }

    /** Estimated bytes buffered across all live watch cursors (diagnostic). */
    public long getTotalQueuedBytes() {
        return totalQueuedBytes.get();
    }

    /**
     * Count cap for newly created cursors' event queues (existing cursors keep theirs) - the
     * {@code cursor-queue-events} option. A replay or a live backlog that does not fit kills the
     * cursor, and the resume gate in {@code MongoCommandHandler} answers HistoryLost up front to a
     * resume whose replay would not fit.
     */
    public void setMaxCursorQueueSize(int maxEvents) {
        if (maxEvents < 1) {
            throw new IllegalArgumentException("maxCursorQueueSize must be >= 1");
        }

        this.maxCursorQueueSize = maxEvents;
    }

    void setMaxCursorQueueSizeForTest(int maxEvents) {
        setMaxCursorQueueSize(maxEvents);
    }

    /** The count cap a newly created cursor's event queue gets. */
    public int getMaxCursorQueueSize() {
        return maxCursorQueueSize;
    }

    /**
     * Count cap for newly created REPLICATION cursors' event queues - the
     * {@code replay-buffer-events} option (default 100000). Client cursors keep
     * {@link #setMaxCursorQueueSize}. Applied to cursors created from now on.
     */
    public void setReplicationCursorQueueSize(int maxEvents) {
        if (maxEvents < 1) {
            throw new IllegalArgumentException("maxReplicationCursorQueueSize must be >= 1");
        }

        this.maxReplicationCursorQueueSize = maxEvents;
    }

    /** The count cap a newly created replication cursor's event queue gets. */
    public int getReplicationCursorQueueSize() {
        return maxReplicationCursorQueueSize;
    }

    /** Namespace and owner of a cursor for log lines: {@code db.coll client 10.1.2.3:4567} or {@code db.coll replication watch of host:port}. */
    static String describe(WatchCursorState state) {
        String owner = state.replication
                ? "replication watch of " + state.memberAddress
                : "client " + (state.clientAddress == null ? "unknown" : state.clientAddress);
        return state.db + "." + state.collection + " " + owner;
    }

    /** Estimated bytes a watch cursor currently holds undelivered; -1 if it no longer exists. */
    long queuedByteCount(long cursorId) {
        WatchCursorState state = watchCursors.get(cursorId);
        return state == null ? -1 : state.queuedBytes.get();
    }

    // #389: an ended change stream is remembered for a while after its removal, so a getMore
    // that arrives late - after the parked one was answered, or after failAllUnservable - is
    // still answered 286 with the terminal reason, not as an exhausted cursor by the generic
    // getMore path. "Exhausted" (ok:1, id 0) tells the client its stream ended normally; it
    // resumes in place with the same dead token and gets the same answer again (the loop
    // behind #383). Bounded twice: a client's getMore follows its aggregate within
    // milliseconds, so a few seconds of grace cover every real case, and a hard capacity
    // keeps a burst (#380: thousands of ended streams within a second) from growing the map.
    private volatile long endedWatchCursorGraceMs = 10_000;
    private volatile int endedWatchCursorCapacity = 10_000;
    private final ConcurrentMap<Long, EndedWatchCursor> endedWatchCursors = new ConcurrentHashMap<>();

    // tailable is null for a change stream, which is answered as history lost
    private record EndedWatchCursor(String reason, TailableCursorEndedException tailable, long endedAt) {}

    void setEndedWatchCursorGraceMs(long graceMs) {
        this.endedWatchCursorGraceMs = graceMs;
    }

    void setEndedWatchCursorCapacity(int capacity) {
        this.endedWatchCursorCapacity = capacity;
    }

    // Disjoint from the driver's cursor ids (from 1) and FindCursorRegistry's (1L << 41) so a
    // change stream id can never collide with another cursor kind's id (#506, below 2^53 so
    // mongosh keeps representing it exactly).
    static final long CURSOR_ID_BASE = 1L << 40;
    private final AtomicLong cursorIdGenerator = new AtomicLong(CURSOR_ID_BASE);
    private final ConcurrentMap<Long, WatchCursorState> watchCursors = new ConcurrentHashMap<>();
    // The subset of watchCursors whose registration carried the replication-watch marker
    // (poppyReplicationWatch + poppyMember on the aggregate). Kept separate so the flow-control
    // signal (largest queued backlog over the SECONDARIES) never has to scan the cursor map with
    // its client change streams - and so a client stream, by design, can never be mistaken for a
    // replication backlog. A handful of entries (one per secondary); maintained in lockstep with
    // watchCursors: put on creation, removed in removeWatchCursor under the same monitor.
    private final ConcurrentMap<Long, WatchCursorState> replicationCursors = new ConcurrentHashMap<>();
    private final ConcurrentMap<Long, TailableCursorState> tailableCursors = new ConcurrentHashMap<>();
    // Replication flow control (spec 3.3): the hysteresis gate that closes past high water and
    // brakes writers until the slowest replication cursor has drained below low water. volatile
    // because the configuration step swaps the instance at runtime (setReplicationFlowControl
    // Settings) - every event-loop thread offering, draining or removing a cursor must see the
    // current gate, never a torn reference.
    private volatile ReplicationFlowControl flowControl;
    /** The settings of the installed gate, kept for the max-wait the drain loop anchors on. */
    private volatile ReplicationFlowControlSettings flowControlSettings = ReplicationFlowControlSettings.defaults();
    /** The clock the installed gate runs on; parked-write entry times are recorded with it. */
    private volatile java.util.function.LongSupplier flowControlClock = System::currentTimeMillis;
    private final ScheduledExecutorService scheduler;
    private volatile boolean running = true;
    private volatile boolean clientStreamsEnded;

    // Fast-path: Track cursors watching messaging collections
    // Key: "db.collection" -> Set of cursorIds
    private final ConcurrentMap<String, Set<Long>> messagingCursors = new ConcurrentHashMap<>();

    public WatchCursorManager() {
        // The gate's reference size is this manager's cursor-queue byte budget, read live via the
        // supplier on every evaluation - changing the budget changes the flow-control water marks
        // immediately, exactly as it changes the kill threshold.
        this.flowControl = new ReplicationFlowControl(ReplicationFlowControlSettings.defaults(),
                this::getCursorQueueByteBudget);
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "WatchCursorManager-Scheduler");
            t.setDaemon(true);
            return t;
        });
        // shutdown() has answered every waiting getMore, their timeouts must not hold it up
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        this.scheduler = executor;
    }

    /**
     * Generate a new cursor ID.
     */
    // A change of primary invalidates every client's resume token at once (#361), so the
    // expected ChangeStreamHistoryLost answers arrive as one burst - one per change stream,
    // three digits on a bus with a few dozen participants. Logging each of them is unreadable
    // even below ERROR, so the burst is throttled to its powers of two: 1, 2, 4, 8, ... keeps
    // the beginning, the growth and the final order of magnitude, and drops the rest to DEBUG.
    // Shared across connections because the burst is, too - the counter lives here, next to the
    // cursors, and not in the per-connection handler.
    private static final long HISTORY_LOST_QUIET_RESET_MS = 60_000;
    private final java.util.concurrent.atomic.AtomicLong historyLostCount =
            new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong historyLostLastSeen =
            new java.util.concurrent.atomic.AtomicLong();

    /**
     * Count one expected history-lost answer and return its running number. A quiet period
     * starts a fresh count, so the next failover is reported from 1 again instead of
     * disappearing behind a counter that has grown past its next power of two.
     */
    public long recordHistoryLost() {
        long now = System.currentTimeMillis();
        long last = historyLostLastSeen.getAndSet(now);

        if (last != 0 && now - last > HISTORY_LOST_QUIET_RESET_MS) {
            historyLostCount.set(0);
        }

        return historyLostCount.incrementAndGet();
    }

    /** Is this occurrence one of the ones worth a line of its own? (1, 2, 4, 8, ...) */
    public boolean shouldReport(long occurrence) {
        return occurrence > 0 && (occurrence & (occurrence - 1)) == 0;
    }

    // #380 instrumentation: what drove ~40,000 registration attempts per second at a node that
    // had just emptied its store is undecided - ChangeStreamMonitor's retry is paced at 1s, and
    // the repetition was not paced by network round-trips either. Counting what arrives is the
    // measurement that decides it at the next rolling restart; nothing is concluded here.
    // Lifetime totals, never reset: rates are read as deltas between two readings (the CLI's
    // alive line prints them every 10s, serverStatus on demand).
    private final java.util.concurrent.atomic.AtomicLong changeStreamRegistrations =
            new java.util.concurrent.atomic.AtomicLong();
    private final java.util.concurrent.atomic.AtomicLong changeStreamResumeRegistrations =
            new java.util.concurrent.atomic.AtomicLong();

    /** Count one incoming change stream registration (served or refused). */
    public void recordChangeStreamRegistration(boolean withResumeToken) {
        changeStreamRegistrations.incrementAndGet();

        if (withResumeToken) {
            changeStreamResumeRegistrations.incrementAndGet();
        }
    }

    /** Change stream registrations that reached this node since it started, served or refused. */
    public long getChangeStreamRegistrations() {
        return changeStreamRegistrations.get();
    }

    /** The subset of {@link #getChangeStreamRegistrations()} that carried a resume token. */
    public long getChangeStreamResumeRegistrations() {
        return changeStreamResumeRegistrations.get();
    }

    /** The #380 counters plus the number of open streams, as serverStatus and the CLI report them. */
    public Map<String, Object> changeStreamStats() {
        return Doc.of("registrations", changeStreamRegistrations.get(),
                "resumeRegistrations", changeStreamResumeRegistrations.get(),
                "open", (long) watchCursors.size());
    }

    public long nextCursorId() {
        return cursorIdGenerator.incrementAndGet();
    }

    /**
     * Create a new watch cursor for a change stream that is not a replication watch.
     *
     * @return the id of a cursor that is registered and live
     * @throws IllegalStateException if the change stream could not be started - deliberately
     *         unchecked and deliberately NOT swallowed: a caller must not hand a cursor id to a
     *         client for a stream that does not exist. The caller answers this as a failed
     *         command (see {@code MongoCommandHandler.processChangeStream}), which is also where
     *         it is logged - this method does not log it a second time.
     */
    public long createWatchCursor(InMemoryDriver driver, WatchCommand wcmd) {
        return createWatchCursor(driver, wcmd, false, null);
    }

    /**
     * Create a new watch cursor for a change stream.
     *
     * @param replication marks a PoppyDB secondary's replication watch (the aggregate carried
     *        {@code poppyReplicationWatch: true}); such a cursor enters the replication map the
     *        flow-control signal reads
     * @param memberAddress the secondary's own host:port as it reports it, or null for client streams
     * @return the id of a cursor that is registered and live
     * @throws IllegalStateException if the change stream could not be started - deliberately
     *         unchecked and deliberately NOT swallowed: a caller must not hand a cursor id to a
     *         client for a stream that does not exist. The caller answers this as a failed
     *         command (see {@code MongoCommandHandler.processChangeStream}), which is also where
     *         it is logged - this method does not log it a second time.
     */
    public long createWatchCursor(InMemoryDriver driver, WatchCommand wcmd, boolean replication, String memberAddress) {
        return createWatchCursor(driver, wcmd, replication, memberAddress, null);
    }

    /**
     * Create a new watch cursor for a change stream, remembering who registered it.
     *
     * @param clientAddress the remote address of the registering connection (reporting only, may
     *        be null); every kill log names it, so a slow or looping consumer can be identified
     *        from the server log alone
     * @see #createWatchCursor(InMemoryDriver, WatchCommand, boolean, String)
     */
    public long createWatchCursor(InMemoryDriver driver, WatchCommand wcmd, boolean replication, String memberAddress,
                                  String clientAddress) {
        long cursorId = nextCursorId();
        // LinkedBlockingQueue is a linked list, an unbounded capacity allocates nothing up front
        int queueCapacity = !replication ? maxCursorQueueSize
                : replicationByteLimit() > 0 ? Integer.MAX_VALUE : maxReplicationCursorQueueSize;
        WatchCursorState state = new WatchCursorState(cursorId, wcmd.getDb(), wcmd.getColl(), queueCapacity,
                replication, memberAddress, clientAddress);
        watchCursors.put(cursorId, state);

        if (replication) {
            // Registered before the watch starts: only the startup-failure path below can remove
            // the cursor before this put, and that path goes through removeWatchCursor, which
            // removes from the replication map too. A start can never fail across a non-trivially
            // live cursor, and the resulting id is a fresh one nobody else can know yet.
            replicationCursors.put(cursorId, state);
        }

        log.debug("Created watch cursor {} for {}.{}", cursorId, wcmd.getDb(), wcmd.getColl());

        // Set up callback to queue events
        wcmd.setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                log.debug("Watch callback: received event for cursor {}", cursorId);
                onWatchEvent(cursorId, data);
            }

            @Override
            public boolean isContinued() {
                return running && watchCursors.containsKey(cursorId);
            }
        });

        state.wcmd = wcmd;
        // Woken the moment the watch dies, not on the next poll: a parked getMore would
        // otherwise sit out its maxTimeMS and answer empty - a successful-looking reply for a
        // stream already known to be unservable.
        wcmd.setOnTerminalError(reason -> failUnservable(cursorId, reason));

        // Start the watch in the driver - it will register the subscription and return immediately
        // The async loop in InMemoryDriver will handle calling the callback when events arrive
        try {
            log.debug("Starting watch for cursor {}", cursorId);
            // The returned stub reply (ok:1 + an empty-cursor doc) MUST be fetched even though
            // this manager builds its own client reply: runCommand stores it in the driver's
            // by-id result map, and only the matching read removes it - discarding the id leaks
            // one entry per created change stream (same bug class as the ReplicationManager
            // apply-path leak, see WatchCursorResultLeakTest).
            driver.readSingleAnswer(driver.runCommand(wcmd));
            log.debug("Watch started for cursor {}", cursorId);
        } catch (Exception e) {
            // Do NOT hand back a cursor id for a stream that never started: the client would be
            // answered ok:1 with a live-looking cursor, miss every event, and only find out on
            // its first getMore - as an "unknown cursor" error from the generic path, which says
            // nothing about the actual failure. The caller turns this into an ok:0 reply and logs
            // it there, so this stays at debug rather than logging the same failure twice.
            log.debug("Watch command error for cursor {}: {}", cursorId, e.toString());
            removeWatchCursor(cursorId);
            throw new IllegalStateException("could not start change stream on "
                    + wcmd.getDb() + "." + wcmd.getColl() + ": " + e.getMessage(), e);
        }

        return cursorId;
    }

    /** Remember the command document that registered this watch cursor, for per-getMore checks. */
    void setWatchRegistrationCommand(long cursorId, Map<String, Object> doc) {
        WatchCursorState state = watchCursors.get(cursorId);
        if (state != null) {
            state.registrationCommand = doc;
        }
    }

    /** The registration command of a watch cursor, or null when unknown. */
    Map<String, Object> watchRegistrationCommand(long cursorId) {
        WatchCursorState state = watchCursors.get(cursorId);
        return state == null ? null : state.registrationCommand;
    }

    /** The namespace a watch cursor reads, or null when unknown. */
    String[] watchCursorNamespace(long cursorId) {
        WatchCursorState state = watchCursors.get(cursorId);
        return state == null ? null : new String[]{state.db, state.collection};
    }

    /** How many events a watch cursor currently holds undelivered; -1 if it no longer exists.
     * Diagnostics, and the only way for a test to observe the buffered state without draining it. */
    int bufferedEventCount(long cursorId) {
        WatchCursorState state = watchCursors.get(cursorId);
        return state == null ? -1 : state.events.size();
    }

    /**
     * Drop a watch cursor and everything that tracks it. Every removal goes through here: a
     * cursor removed without unregistering its messaging registration leaves a dead id in
     * {@code messagingCursors} forever - the set then never empties, so its key is never removed
     * either, and every later fast-path notification pays a lookup for it on the event loop.
     *
     * @return the removed state, or null if the cursor was already gone
     */
    private WatchCursorState removeWatchCursor(long cursorId) {
        WatchCursorState removed = watchCursors.get(cursorId);

        if (removed == null) {
            return null;
        }

        // Serialize the whole teardown against this cursor's offer/drain accounting: the map
        // removal, the release of its remaining bytes and the queue clear all happen under the
        // cursor's own monitor. Offer and drainWatchEvents take the same monitor, so a remove can
        // never interleave with a drain's subtract or an offer's add for this cursor. Without the
        // clear, a drain that already held the state reference would poll events the removal has
        // just released and subtract them a second time - an undercount that loosens the global
        // cap; without the monitor, the offer/drain/remove interleavings drift the total in both
        // directions (the acceptance bus performed ~1,000 cursor kills in 10 minutes, each one a
        // removal racing live writers).
        synchronized (removed) {
            if (!watchCursors.remove(cursorId, removed)) {
                return null; // lost the race to another remover - it owns the teardown
            }

            unregisterMessagingCursor(cursorId, removed.db, removed.collection);
            // The flow-control signal must not keep braking on a dead secondary: a removed
            // replication cursor leaves the replication map the instant it leaves the cursor map.
            // Same monitor and CAS form as the watchCursors removal above; the state monitor
            // serializes re-registration-of-the-same-id against this teardown (mirroring the
            // messaging-registration rollback in registerMessagingCursor).
            replicationCursors.remove(cursorId, removed);
            totalQueuedBytes.addAndGet(-removed.queuedBytes.getAndSet(0));
            removed.events.clear();
        }

        // Flow-control signal: the member disappears with the cursor, so a dead secondary can
        // never hold the gate closed. Outside the monitor - the gate's release listener executes
        // parked writes, same rule as the offer/drain feeds.
        if (removed.replication) {
            flowControl.onReplicationCursorRemoved(flowControlMemberKey(removed));
        }

        return removed;
    }

    /**
     * Register a cursor as watching a messaging collection for fast-path delivery.
     *
     * @param cursorId The cursor ID
     * @param db Database name
     * @param collection Collection name
     * @param subscriberId The subscriber's sender ID (for server-side filtering)
     */
    public void registerMessagingCursor(long cursorId, String db, String collection, String subscriberId) {
        // Look the state up FIRST: registering an id whose cursor is already gone (a watch that
        // failed to start, or one killed between creation and registration) leaks it - nothing
        // ever unregisters an id that has no cursor.
        WatchCursorState state = watchCursors.get(cursorId);

        if (state == null) {
            log.debug("Not registering messaging cursor {} for {}.{} - the cursor no longer exists",
                      cursorId, db, collection);
            return;
        }

        String key = db + "." + collection;
        messagingCursors.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(cursorId);

        // The cursor can be killed between the lookup above and the add - the kill's
        // unregistration would then run before this registration exists, leaving a dead id
        // behind that nothing ever removes. Re-check and undo, so the invariant "every id in
        // messagingCursors has a live cursor" holds however the two interleave.
        if (!watchCursors.containsKey(cursorId)) {
            unregisterMessagingCursor(cursorId, db, collection);
            log.debug("Rolled back messaging registration for cursor {} - it was killed while registering",
                      cursorId);
            return;
        }

        if (subscriberId != null) {
            state.subscriberId = subscriberId;
        }

        log.debug("Registered messaging cursor {} for {} (subscriber: {})", cursorId, key, subscriberId);
    }

    /**
     * Unregister a messaging cursor.
     */
    public void unregisterMessagingCursor(long cursorId, String db, String collection) {
        String key = db + "." + collection;
        Set<Long> cursors = messagingCursors.get(key);
        if (cursors != null) {
            cursors.remove(cursorId);
            if (cursors.isEmpty()) {
                messagingCursors.remove(key);
            }
        }
    }

    /**
     * Fast-path: Directly notify messaging cursors about a new event.
     * This bypasses the normal change stream subscription mechanism for lower latency.
     *
     * @param db Database name
     * @param collection Collection name
     * @param event The change stream event
     * @param senderToExclude Sender ID to exclude (don't notify sender about their own messages)
     * @return Number of cursors notified
     */
    public int notifyMessagingEvent(String db, String collection, Map<String, Object> event, String senderToExclude) {
        String key = db + "." + collection;
        Set<Long> cursors = messagingCursors.get(key);
        if (cursors == null || cursors.isEmpty()) {
            return 0;
        }

        int notified = 0;
        for (Long cursorId : cursors) {
            WatchCursorState state = watchCursors.get(cursorId);
            if (state == null) {
                continue;
            }

            // Server-side sender filtering: don't notify the sender about their own message
            if (senderToExclude != null && state.subscriberId != null
                    && senderToExclude.equals(state.subscriberId)) {
                log.trace("Fast-path: skipping cursor {} (sender {} excluded)", cursorId, senderToExclude);
                continue;
            }

            // Directly deliver the event
            deliverEventToCursor(state, event);
            notified++;
        }

        if (notified > 0) {
            log.debug("Fast-path: notified {} messaging cursors for {}", notified, key);
        }
        return notified;
    }

    /**
     * Check if a collection has any messaging cursors waiting.
     */
    public boolean hasMessagingCursors(String db, String collection) {
        String key = db + "." + collection;
        Set<Long> cursors = messagingCursors.get(key);
        return cursors != null && !cursors.isEmpty();
    }

    /**
     * Direct event delivery to a cursor (fast-path).
     */
    private void deliverEventToCursor(WatchCursorState state, Map<String, Object> event) {
        if (!offerWatchEvent(state, event)) {
            return; // cursor overflowed and was killed
        }

        // Complete any pending getMore request immediately
        PendingGetMore pending;
        while ((pending = state.pendingGetMores.poll()) != null) {
            List<Map<String, Object>> batch = drainWatchEvents(state);
            log.trace("Fast-path: completing pending getMore for cursor {} with {} events", state.cursorId, batch.size());
            pending.future.complete(batch);
        }
    }

    /**
     * Called when a watch event arrives. Notifies any pending getMore requests.
     */
    private void onWatchEvent(long cursorId, Map<String, Object> event) {
        log.trace("onWatchEvent: cursorId={}, event operationType={}", cursorId, event != null ? event.get("operationType") : "null");
        WatchCursorState state = watchCursors.get(cursorId);
        if (state == null) {
            log.warn("onWatchEvent: cursor {} not found, event will be lost!", cursorId);
            return;
        }

        if (!offerWatchEvent(state, event)) {
            return; // cursor overflowed and was killed
        }
        log.trace("onWatchEvent: queued event for cursor {}, queue size now: {}", cursorId, state.events.size());

        // Complete any pending getMore request
        PendingGetMore pending;
        int completedCount = 0;
        while ((pending = state.pendingGetMores.poll()) != null) {
            List<Map<String, Object>> batch = drainWatchEvents(state);
            log.debug("onWatchEvent: completing pending getMore for cursor {} with {} events", cursorId, batch.size());
            pending.future.complete(batch);
            completedCount++;
        }
    }

    /**
     * Handle a getMore request asynchronously.
     *
     * @param cursorId The cursor ID
     * @param maxTimeMs Maximum time to wait in milliseconds
     * @return CompletableFuture that completes with the batch of events
     */
    public CompletableFuture<List<Map<String, Object>>> getMore(long cursorId, int maxTimeMs) {
        return getMore(cursorId, maxTimeMs, 0);
    }

    /** @param batchSize the batchSize of the getMore, 0 for none; applied to tailable cursors only */
    public CompletableFuture<List<Map<String, Object>>> getMore(long cursorId, int maxTimeMs, int batchSize) {
        WatchCursorState state = watchCursors.get(cursorId);
        if (state != null) {
            return getMoreWatch(state, maxTimeMs);
        }

        // #389: the other branch of the race - the cursor was ended and removed before this
        // getMore arrived. Same answer as the parked branch, so the client sees one condition.
        EndedWatchCursor ended = endedCursor(cursorId);
        if (ended != null) {
            return CompletableFuture.failedFuture(ended.tailable() != null ? ended.tailable() : new ChangeStreamHistoryLostException(ended.reason()));
        }

        TailableCursorState tailableState = tailableCursors.get(cursorId);
        if (tailableState != null) {
            return getMoreTailable(tailableState, maxTimeMs, batchSize);
        }

        // Cursor not found
        CompletableFuture<List<Map<String, Object>>> future = new CompletableFuture<>();
        future.complete(Collections.emptyList());
        return future;
    }

    private CompletableFuture<List<Map<String, Object>>> getMoreWatch(WatchCursorState state, int maxTimeMs) {
        log.debug("getMoreWatch: cursorId={}, maxTimeMs={}, events in queue={}", state.cursorId, maxTimeMs, state.events.size());

        // Check if there are already events available
        if (!state.events.isEmpty()) {
            List<Map<String, Object>> batch = drainWatchEvents(state);
            log.debug("getMoreWatch: returning {} existing events for cursor {}", batch.size(), state.cursorId);
            return CompletableFuture.completedFuture(batch);
        }

        // A stream that ENDED because it cannot be served must not answer like an idle one.
        // Checked after the buffered events above, so whatever was already delivered still
        // reaches the client before the error does.
        if (state.wcmd != null && state.wcmd.getTerminalError() != null) {
            log.warn("Cursor {} ended unservable: {}", state.cursorId, state.wcmd.getTerminalError());
            removeWatchCursor(state.cursorId);
            rememberEnded(state.cursorId, state.wcmd.getTerminalError());
            return CompletableFuture.failedFuture(
                new ChangeStreamHistoryLostException(state.wcmd.getTerminalError()));
        }

        // If not running, return empty immediately
        if (!running) {
            log.debug("getMoreWatch: not running, returning empty for cursor {}", state.cursorId);
            return CompletableFuture.completedFuture(Collections.emptyList());
        }

        // No events available - set up async wait
        log.debug("getMoreWatch: no events available, setting up async wait for cursor {} ({}ms)", state.cursorId, maxTimeMs);
        CompletableFuture<List<Map<String, Object>>> future = new CompletableFuture<>();
        PendingGetMore pending = new PendingGetMore(future);
        state.pendingGetMores.offer(pending);

        // CRITICAL: Re-check events after adding to pendingGetMores to avoid race condition
        // Events might have arrived between the initial isEmpty check and adding the pending
        if (!state.events.isEmpty()) {
            // Try to remove our pending entry and return events immediately
            if (state.pendingGetMores.remove(pending)) {
                List<Map<String, Object>> batch = drainWatchEvents(state);
                log.debug("getMoreWatch: race avoided - found {} events after adding pending for cursor {}", batch.size(), state.cursorId);
                future.complete(batch);
                return future;
            }
            // If remove failed, onWatchEvent already completed our future - just return it
        }

        // Same race, other cause: the stream can die between the terminal check above and the
        // offer. failUnservable would then have drained a still-EMPTY pending queue and dropped
        // the cursor, leaving this request orphaned - and the timeout below would answer it after
        // the FULL maxTimeMS with an empty ok:1 batch carrying a live-looking cursor id, which is
        // exactly the "unservable stream looks idle" bug this check exists to prevent.
        String terminal = state.wcmd == null ? null : state.wcmd.getTerminalError();

        if (terminal != null || !watchCursors.containsKey(state.cursorId)) {
            if (state.pendingGetMores.remove(pending)) {
                if (!state.events.isEmpty()) {
                    future.complete(drainWatchEvents(state));
                } else if (terminal != null) {
                    future.completeExceptionally(new ChangeStreamHistoryLostException(terminal));
                } else {
                    // Killed cursor - same answer killCursor gives its pending requests.
                    future.complete(Collections.emptyList());
                }
            }

            return future;
        }

        // Schedule timeout - handle rejected execution during shutdown
        try {
            scheduler.schedule(() -> {
                if (state.pendingGetMores.remove(pending)) {
                    // Timeout - return whatever events are available (may be empty)
                    List<Map<String, Object>> batch = drainWatchEvents(state);
                    log.debug("getMoreWatch: timeout for cursor {}, returning {} events", state.cursorId, batch.size());
                    future.complete(batch);
                }
            }, maxTimeMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // Scheduler is shutting down - complete immediately
            state.pendingGetMores.remove(pending);
            future.complete(Collections.emptyList());
        }

        return future;
    }

    private CompletableFuture<List<Map<String, Object>>> getMoreTailable(TailableCursorState state, int maxTimeMs, int batchSize) {
        CompletableFuture<List<Map<String, Object>>> future = new CompletableFuture<>();
        PendingGetMore pending = new PendingGetMore(future, batchSize);

        if (state.end != null || state.backlog != null || !state.documents.isEmpty() || !running) {
            answer(state, pending);
            return future;
        }

        state.pendingGetMores.offer(pending);

        // a document may have arrived, or the cursor may have ended, between the check above and the offer
        if (state.end != null || !state.documents.isEmpty()) {
            if (state.pendingGetMores.remove(pending)) {
                answer(state, pending);
            }

            return future;
        }

        // Schedule timeout - handle rejected execution during shutdown
        try {
            scheduler.schedule(() -> {
                if (state.pendingGetMores.remove(pending)) {
                    answer(state, pending);
                }
            }, maxTimeMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // Scheduler is shutting down - complete immediately
            if (state.pendingGetMores.remove(pending)) {
                answer(state, pending);
            }
        }

        return future;
    }

    /** answers a tailable getMore with what waits, or with the error the cursor ended with */
    private void answer(TailableCursorState state, PendingGetMore pending) {
        List<Map<String, Object>> batch = new ArrayList<>();
        TailableCursorEndedException end;

        // one drain at a time: two getMores of a cursor must not mix their documents
        synchronized (state) {
            end = state.end;

            if (end == null && (state.backlog != null || !state.documents.isEmpty())) {
                int max = pending.batchSize > 0 ? pending.batchSize : 100;

                // what the find found comes before what was inserted later
                if (state.backlog != null) {
                    for (Iterator<Map<String, Object>> it = state.backlog.iterator(); it.hasNext() && batch.size() < max;) {
                        batch.add(it.next());
                    }
                }

                int fromBacklog = batch.size();

                for (Iterator<Map<String, Object>> it = state.documents.iterator(); it.hasNext() && batch.size() < max;) {
                    batch.add(it.next());
                }

                // counted and capped first, so that what does not fit stays where it is
                int count = state.driver.byteCappedCount(batch, batch.size());
                batch.subList(count, batch.size()).clear();

                for (int i = 0; i < count; i++) {
                    if (i < fromBacklog) {
                        state.backlog.poll();
                    } else {
                        state.documents.poll();
                    }
                }

                if (state.backlog != null && state.backlog.isEmpty()) {
                    state.backlog = null;
                }
            }
        }

        // completed outside of the monitor: what hangs on the future runs on this thread
        if (end != null) {
            pending.future.completeExceptionally(end);
        } else {
            pending.future.complete(batch);
        }
    }

    /**
     * Watch-cursor drain: same batch-capping rules as {@link #drainEvents} (count checked
     * BEFORE polling - see the comment there), plus the #321 byte accounting - each event
     * subtracts exactly the bytes it added at offer time.
     */
    private List<Map<String, Object>> drainWatchEvents(WatchCursorState state) {
        List<Map<String, Object>> batch = new ArrayList<>();
        long queuedBytesAfterDrain = 0;

        // Same monitor as offerWatchEvent/removeWatchCursor: a drain and a remove/offer for this
        // cursor can never interleave, so each subtracted byte was definitely added by a prior
        // offer and is not also released by a concurrent remove. A drain of an already-removed
        // cursor finds an emptied queue and subtracts nothing.
        synchronized (state) {
            QueuedEvent qe;
            int count = 0;
            while (count < 100 && (qe = state.events.poll()) != null) {
                state.queuedBytes.addAndGet(-qe.bytes());
                totalQueuedBytes.addAndGet(-qe.bytes());
                batch.add(qe.event());
                count++;
            }
            queuedBytesAfterDrain = state.queuedBytes.get();
        }

        // Flow-control signal: a replication cursor's fill shrank below the hysteresis band, or
        // the buffer emptied entirely - the gate may open and release parked writes. Outside the
        // cursor monitor, same rule as the offer feed. Fed only while the cursor is still live:
        // a concurrent removal already reported the member gone through
        // onReplicationCursorRemoved, and a Bytes feed re-adding its fill after that would
        // re-close the gate round a member that no longer exists.
        if (state.replication && watchCursors.get(state.cursorId) == state) {
            flowControl.onReplicationCursorBytes(flowControlMemberKey(state), queuedBytesAfterDrain);
        }

        return batch;
    }

    /**
     * Check if a cursor exists (watch or tailable).
     */
    public boolean hasCursor(long cursorId) {
        return watchCursors.containsKey(cursorId) || tailableCursors.containsKey(cursorId);
    }

    /**
     * Whether the live watch cursor with this id was registered as a replication watch (its
     * aggregate carried the {@code poppyReplicationWatch} marker). Such cursors are the signal
     * source for replication flow control - client change streams never are.
     */
    public boolean isReplicationCursor(long cursorId) {
        return replicationCursors.containsKey(cursorId);
    }

    /**
     * A snapshot of the live replication cursors: cursor id to state. Read-only by convention -
     * the state's {@code queuedBytes} is atomic and {@code memberAddress} is final - callers must
     * not mutate. The flow-control gate reads its signal (best and worst cursor) from this view.
     */
    public Map<Long, WatchCursorState> replicationCursorStates() {
        return new HashMap<>(replicationCursors);
    }

    /**
     * The member holding the largest queued backlog over the live replication cursors, or empty
     * when no replication cursor exists. This is the flow-control signal: the slowest secondary
     * decides whether writers get braked, and it is the member address that gets reported.
     */
    public java.util.Optional<ReplicationCursorBacklog> maxReplicationQueuedBytes() {
        WatchCursorState worst = null;
        long worstBytes = -1;

        for (WatchCursorState s : replicationCursors.values()) {
            long b = s.queuedBytes.get();
            if (b > worstBytes) {
                worstBytes = b;
                worst = s;
            }
        }

        return worst == null ? java.util.Optional.empty()
            : java.util.Optional.of(new ReplicationCursorBacklog(worstBytes, worst.memberAddress));
    }

    /** Largest queued backlog over the replication cursors, with the member holding it. */
    public record ReplicationCursorBacklog(long queuedBytes, String memberAddress) {}


    /**
     * Whether this id belongs to a change stream that was ended and removed within the grace
     * (#389): such a getMore has to take the watch path, where it is answered 286, and not the
     * generic one, where it would be answered as an exhausted cursor.
     * A tailable cursor that the server ended is remembered the same way.
     */
    public boolean isEndedWatchCursor(long cursorId) {
        return endedCursor(cursorId) != null;
    }

    private EndedWatchCursor endedCursor(long cursorId) {
        EndedWatchCursor ended = endedWatchCursors.get(cursorId);

        if (ended == null) {
            return null;
        }

        if (System.currentTimeMillis() - ended.endedAt() > endedWatchCursorGraceMs) {
            endedWatchCursors.remove(cursorId, ended);
            return null;
        }

        return ended;
    }

    private void rememberEnded(long cursorId, String reason) {
        rememberEnded(cursorId, reason, null);
    }

    private void rememberEnded(long cursorId, String reason, TailableCursorEndedException tailable) {
        if (endedWatchCursors.size() >= endedWatchCursorCapacity) {
            long now = System.currentTimeMillis();
            endedWatchCursors.values().removeIf(e -> now - e.endedAt() > endedWatchCursorGraceMs);

            // still full: a burst within the grace - drop the oldest, it had the most time
            while (endedWatchCursors.size() >= endedWatchCursorCapacity) {
                Map.Entry<Long, EndedWatchCursor> oldest = null;

                for (Map.Entry<Long, EndedWatchCursor> e : endedWatchCursors.entrySet()) {
                    if (oldest == null || e.getValue().endedAt() < oldest.getValue().endedAt()) {
                        oldest = e;
                    }
                }

                if (oldest == null || !endedWatchCursors.remove(oldest.getKey(), oldest.getValue())) {
                    break;
                }
            }
        }

        endedWatchCursors.put(cursorId, new EndedWatchCursor(reason, tailable, System.currentTimeMillis()));
    }

    /**
     * Kill a cursor.
     */
    public boolean killCursor(long cursorId) {
        endedWatchCursors.remove(cursorId); // the client let go of it - nothing to remember
        WatchCursorState watchState = removeWatchCursor(cursorId);
        if (watchState != null) {
            // Complete any pending getMore requests with empty results
            PendingGetMore pending;
            while ((pending = watchState.pendingGetMores.poll()) != null) {
                pending.future.complete(Collections.emptyList());
            }
            log.debug("Killed watch cursor {}", cursorId);
            return true;
        }

        TailableCursorState tailableState = tailableCursors.get(cursorId);
        if (tailableState != null) {
            // not remembered: a later getMore goes the way of any unknown cursor
            endTailableCursor(tailableState, new TailableCursorEndedException(237, "CursorKilled", "cursor " + cursorId + " was killed"), false);
            log.debug("Killed tailable cursor {}", cursorId);
            return true;
        }

        return false;
    }

    /**
     * Wire compatibility: real MongoDB sends a change stream event's {@code clusterTime} as a
     * BSON timestamp (0x11), but the driver-internal events carry it as a plain long of epoch
     * millis, which BsonEncoder writes as int64 (0x12). Untyped clients (mongosh, Node) swallow
     * that, typed ones do not - the official Java driver decodes
     * {@code ChangeStreamDocument.clusterTime} as {@code BsonTimestamp} and fails on an int64.
     * Converted HERE, at the server's wire boundary, on purpose: in morphium-core
     * {@code ChangeStreamEvent.clusterTime} is a public long field, so changing the internal
     * representation would ripple through API and deserialization.
     *
     * <p>Timestamp semantics: seconds = the event's creation millis / 1000; increment = the low
     * 32 bits of the change stream sequence already embedded in the resume token
     * ({@code _id._data}). That makes the value deterministic per event - every cursor sees the
     * SAME clusterTime for the same event, which a per-second counter at delivery time could not
     * guarantee - and non-decreasing across consecutive events without any extra state: the
     * sequence is globally monotonic, so within one wall-clock second the increment strictly
     * grows, and across seconds the seconds part dominates.
     *
     * <p>Idempotent by design: only a present {@code Number} is converted - an absent
     * clusterTime (defensive; all known producers set one) or an already-converted
     * {@code MongoTimestamp} passes through untouched. The event map may be an immutable snapshot
     * (buildChangeStreamEvent), so conversion copies shallowly instead of mutating in place.
     */
    static Map<String, Object> withWireClusterTime(Map<String, Object> event) {
        if (event == null || !(event.get("clusterTime") instanceof Number millis)) {
            return event;
        }

        int seconds = (int) (millis.longValue() / 1000L);
        int increment = 0;

        if (event.get("_id") instanceof Map<?, ?> token && token.get("_data") instanceof String hex) {
            try {
                increment = (int) Long.parseUnsignedLong(hex, 16);
            } catch (NumberFormatException e) {
                // Not a poppydb-generated %016x token - the seconds part alone still orders
                // events across seconds, so 0 is a safe increment.
            }
        }

        Map<String, Object> copy = new LinkedHashMap<>(event);
        copy.put("clusterTime", new MongoTimestamp(seconds, increment));
        return copy;
    }

    /**
     * The flow-control key of a replication cursor: its reported member address plus the cursor
     * id ({@code host:port/1042}), or {@code cursor-<id>} when a secondary registered before
     * knowing its address (the gate rejects null keys, and poppyMember can be absent at the first
     * registration of a fresh secondary). The cursor id is part of the key on purpose: during a
     * secondary's reconnect its old and new cursor coexist for a moment, and with the bare member
     * address the kill of the old one wiped the live one's fill out of the gate, which released
     * the brake under full back-pressure. One key per cursor keeps each fill independent; the
     * member stays readable in serverStatus.
     */
    private static String flowControlMemberKey(WatchCursorState state) {
        return state.memberAddress != null ? state.memberAddress + "/" + state.cursorId : "cursor-" + state.cursorId;
    }

    /**
     * Enqueue a change stream event, killing the cursor if its buffer is full.
     *
     * @return true if the event was buffered, false if the cursor overflowed and was killed.
     */
    private boolean offerWatchEvent(WatchCursorState state, Map<String, Object> event) {
        // Wire boundary for change stream events: everything a client receives is queued here
        // (driver subscription and messaging fast-path alike) and leaves via getMore/nextBatch,
        // so this single spot fixes the clusterTime BSON type for all of them. The tailable
        // path (onTailableDocument) carries plain documents and is deliberately untouched.
        event = withWireClusterTime(event);
        long bytes = InMemoryDriver.estimateBsonSize(event);
        long budget = state.replication ? replicationByteLimit() : cursorQueueByteBudget;
        long globalBudget = globalCursorByteBudget;

        // #321-addendum: the global byte bound. Kill the cursor that actually holds the most
        // buffered bytes, not the cursor that happened to receive this event: the replication watch
        // receives every event and would otherwise be the most likely victim while rarely being the
        // culprit. The victim selection and its removal happen WITHOUT holding this cursor's monitor
        // (removeWatchCursor takes only the victim's), so two concurrent offers cannot deadlock.
        // Trade-off, deliberately accepted: a legitimately large-but-not-slow cursor (e.g. a
        // catching-up replication watch) can be the one killed when the fleet total is over budget.
        // The fleet bound itself stays approximate - racing writers can overshoot by one in-flight
        // event each, which is noise against an estimated budget.
        if (globalBudget > 0 && !state.events.isEmpty()
                && totalQueuedBytes.get() + bytes > globalBudget) {
            WatchCursorState victim = largestQueuedCursor();

            if (victim != null) {
                log.warn("Total queued change-stream bytes {} + {} exceed the global budget {} - killing the largest holder (cursor {}, {}, {} bytes buffered, fleet-wide slow consumer)",
                        totalQueuedBytes.get(), bytes, globalBudget, victim.cursorId, describe(victim), victim.queuedBytes.get());
                WatchCursorState removedVictim = removeWatchCursor(victim.cursorId);

                if (removedVictim != null) {
                    failPending(removedVictim.pendingGetMores,
                            "cursor killed: global event buffer budget exceeded (" + globalBudget + " bytes)");
                }

                if (victim == state) {
                    return false; // the offering cursor was itself the largest holder - its event is not admitted
                }
                // otherwise space was freed; fall through and admit the current event below
            }
        }

        long queuedBytesAfterOffer = 0;
        boolean reportAfterOffer = false;

        synchronized (state) {
            // A removal can race this offer: if this state is no longer the live cursor for its id,
            // its bytes were already released by removeWatchCursor - refuse rather than add for a
            // dead cursor nobody will drain.
            if (watchCursors.get(state.cursorId) != state) {
                return false;
            }

            // #321: byte bound on top of the count cap, same estimate the replay-buffer and
            // replication-queue budgets use. Kill is the only viable overflow policy here: in
            // server mode delivery runs synchronously on the WRITER thread, so blocking would
            // stall the whole node's write path for one slow consumer, and dropping would
            // silently lose events. A single event larger than the whole budget is still
            // accepted while the queue is empty (newest-event-survives, like the replay buffer) -
            // killing there would impose a document-size cap MongoDB does not have.
            if (budget > 0 && !state.events.isEmpty() && state.queuedBytes.get() + bytes > budget) {
                log.warn("Change stream cursor {} ({}) exceeded its byte budget ({} bytes buffered + {} incoming > {}) - killing cursor (slow/absent consumer)",
                        state.cursorId, describe(state), state.queuedBytes.get(), bytes, budget);
                WatchCursorState removed = removeWatchCursor(state.cursorId);
                if (removed != null) {
                    failPending(removed.pendingGetMores,
                            "cursor killed: event buffer byte budget exceeded (" + budget + " bytes)");
                }
                return false;
            }

            if (state.events.offer(new QueuedEvent(event, bytes))) {
                state.queuedBytes.addAndGet(bytes);
                totalQueuedBytes.addAndGet(bytes);
                reportAfterOffer = true;
                queuedBytesAfterOffer = state.queuedBytes.get();
            } else {
                log.warn("Change stream cursor {} ({}) exceeded max buffer size {} ({} bytes buffered) - killing cursor (slow/absent consumer)",
                        state.cursorId, describe(state), state.queueCapacity, state.queuedBytes.get());
                WatchCursorState removed = removeWatchCursor(state.cursorId);
                if (removed != null) {
                    failPending(removed.pendingGetMores,
                            "cursor killed: event buffer overflow (max " + state.queueCapacity + " buffered events)");
                }
                return false;
            }
        }

        // Flow-control signal: a replication cursor's fill grew. Deliberately OUTSIDE the
        // cursor monitor - the gate has its own monitor and its release listener is what will
        // execute parked writes, so nesting a cursor monitor around that is forbidden (same
        // rule as the existing cross-cursor comment above the global-budget kill). The bytes
        // were captured inside the monitor, so the reported fill is the exact post-offer value
        // and never a torn read.
        if (reportAfterOffer && state.replication) {
            flowControl.onReplicationCursorBytes(flowControlMemberKey(state), queuedBytesAfterOffer);
        }

        return reportAfterOffer;
    }

    /**
     * The live watch cursor holding the most buffered bytes, or null if none. Read-only snapshot
     * (each queuedBytes is atomic) for the global budget's eviction choice - deliberately NOT the
     * cursor that happened to receive the triggering event.
     */
    private WatchCursorState largestQueuedCursor() {
        WatchCursorState worst = null;
        long worstBytes = -1;

        for (WatchCursorState s : watchCursors.values()) {
            long b = s.queuedBytes.get();
            if (b > worstBytes) {
                worstBytes = b;
                worst = s;
            }
        }

        return worst;
    }

    /**
     * The end of a tailable cursor: the subscription goes, what waits is discarded and a parked getMore gets the error. Callable from inside
     * the listener of the cursor.
     *
     * @param remember answer later getMores with the same error too, for the time and up to the number of ended change streams
     */
    private void endTailableCursor(TailableCursorState state, TailableCursorEndedException end, boolean remember) {
        ServerTail tail;

        synchronized (state) {
            if (state.end != null) {
                return;
            }

            state.end = end;
            tail = state.tail;
            state.tail = null;
            state.documents.clear();
            state.backlog = null;
        }

        // remembered before it is removed, so that a getMore never finds neither
        if (remember) {
            rememberEnded(state.cursorId, end.getMessage(), end);
        }

        tailableCursors.remove(state.cursorId);

        if (tail != null) {
            tail.close();
        }

        PendingGetMore pending;

        while ((pending = state.pendingGetMores.poll()) != null) {
            pending.future.completeExceptionally(end);
        }
    }

    /** A tailable cursor that the server ended: the getMore is answered ok:0 with this code. */
    public static class TailableCursorEndedException extends RuntimeException {
        private final int code;
        private final String codeName;

        TailableCursorEndedException(int code, String codeName, String message) {
            super(codeName + ": " + message);
            this.code = code;
            this.codeName = codeName;
        }

        public int getCode() {
            return code;
        }

        public String getCodeName() {
            return codeName;
        }
    }

    /**
     * A change stream that can no longer be served from the replay buffer - the wire answer is
     * MongoDB's ChangeStreamHistoryLost (286), the same code the replication resume gate in
     * MongoCommandHandler already uses, so a client tells "window lost, resync" apart from an
     * ordinary error.
     */
    public static class ChangeStreamHistoryLostException extends RuntimeException {
        public ChangeStreamHistoryLostException(String message) {
            super(message);
        }
    }

    /**
     * The watch ended unservable. Anything already buffered is still handed over first - it was
     * legitimately delivered before the stream broke - and only once the queue is empty do the
     * waiting requests fail. The cursor is dropped either way: it cannot be served again.
     */
    private void failUnservable(long cursorId, String reason) {
        WatchCursorState state = watchCursors.get(cursorId);

        if (state == null) {
            return;
        }

        PendingGetMore p;

        while (!state.events.isEmpty() && (p = state.pendingGetMores.poll()) != null) {
            p.future.complete(drainWatchEvents(state));
        }

        while ((p = state.pendingGetMores.poll()) != null) {
            p.future.completeExceptionally(new ChangeStreamHistoryLostException(reason));
        }

        // Kept only while it still holds undelivered events, so the next getMore can collect
        // them and then hit the terminal check.
        if (state.events.isEmpty()) {
            removeWatchCursor(cursorId);
            rememberEnded(cursorId, reason);
        }
    }

    /**
     * Ends every registered change stream as unservable - the node is turning RECOVERING (#380).
     *
     * <p>A node that empties its store for a full sync does so under
     * {@code suppressChangeStreamEvents()}: the drops are invisible to the streams registered
     * while it was still primary, which would sit parked through the wipe and continue on the
     * re-synced data with a gap no consumer can detect - precisely what
     * {@code InMemoryDriver.failHistoryLost} exists to prevent for resumes. MongoDB ends every
     * open cursor on the transition to RECOVERING; this is the same, with the answer the clients
     * already key their restart on. The reason therefore has to carry the
     * "ChangeStreamHistoryLost" marker: it is what a parked getMore is answered with (286) and
     * what the next getMore finds as the terminal error.
     *
     * <p>Goes through {@link WatchCommand#setTerminalError} rather than {@link #failUnservable}
     * directly, so the stream is ended the way the driver ends one: the terminal error is set on
     * the command for the later-getMore check, and the hook wakes whatever is parked right now.
     * Tailable cursors end here too, with QueryPlanKilled.
     */
    public void failAllUnservable(String reason) {
        for (WatchCursorState state : new ArrayList<>(watchCursors.values())) {
            if (state.wcmd != null) {
                state.wcmd.setTerminalError(reason);
            } else {
                killCursor(state.cursorId);
            }
        }

        // the refill is invisible to a tailable cursor, and it would get the documents it has had already
        for (TailableCursorState state : new ArrayList<>(tailableCursors.values())) {
            endTailableCursor(state, new TailableCursorEndedException(175, "QueryPlanKilled",
                    "the node is re-syncing its data, the tailable cursor on " + state.db + "." + state.collection + " cannot go on"), true);
        }
    }

    /**
     * #715: a member that stops gets no events any more, its final dump may take long, and a client whose stream stays open here hears nothing until the
     * connection closes. Ends the tailable cursors and takes no new change streams of clients from here on.
     *
     * @return the addresses of the connections with a change stream of a client, for the caller to close
     */
    public Set<String> endClientStreams() {
        clientStreamsEnded = true;

        for (TailableCursorState state : new ArrayList<>(tailableCursors.values())) {
            endTailableCursor(state, new TailableCursorEndedException(11600, "InterruptedAtShutdown", "the server is shutting down"), true);
        }

        return watchCursors.values().stream().filter(s -> !s.replication && s.clientAddress != null).map(s -> s.clientAddress)
                .collect(java.util.stream.Collectors.toSet());
    }

    public boolean isClientStreamsEnded() {
        return clientStreamsEnded;
    }

    /** Fail all pending getMore requests with a CursorKilled-style error. */
    private void failPending(Queue<PendingGetMore> pending, String reason) {
        PendingGetMore p;
        while ((p = pending.poll()) != null) {
            p.future.completeExceptionally(new IllegalStateException(reason));
        }
    }

    // as mongod, for a tailable find without batchSize
    private static final int DEFAULT_FIRST_BATCH_SIZE = 101;

    /** an open tailable cursor: its id and the first batch */
    public record TailableCursor(long id, List<Map<String, Object>> firstBatch) {}

    /**
     * Runs a tailable find and keeps the cursor. The driver subscribes to the later inserts together with the find, so none is missed, and
     * only what was written is delivered. The first batch honours the batchSize of the find and the reply size, the getMores deliver the rest
     * of the result before the later inserts.
     *
     * @param find the find command as it arrived
     */
    public TailableCursor openTailableCursor(InMemoryDriver driver, Map<String, Object> find) throws MorphiumDriverException {
        long cursorId = nextCursorId();
        TailableCursorState state = new TailableCursorState(cursorId, (String) find.get("$db"), String.valueOf(find.get("find")), driver,
                MAX_CURSOR_QUEUE_SIZE);
        // known before the find runs: the listener, a resync and the shutdown can end it from then on
        tailableCursors.put(cursorId, state);

        if (!running) {
            // the shutdown may have gone through the cursors already
            endTailableCursor(state, new TailableCursorEndedException(11600, "InterruptedAtShutdown", "the server is shutting down"), false);
        }

        ServerTail tail = null;

        try {
            tail = driver.openServerTail(find, new TailListener() {
                @Override
                public void inserted(Map<String, Object> document) {
                    onTailableDocument(state, document);
                }

                @Override
                public void failed(Throwable cause) {
                    // no message, it can hold values
                    log.warn("Tailable cursor {} on {}.{} ended: it failed with {}", cursorId, state.db, state.collection,
                            cause.getClass().getSimpleName());
                    endTailableCursor(state, new TailableCursorEndedException(175, "QueryPlanKilled",
                            "the tailable cursor on " + state.db + "." + state.collection + " could not be continued"), true);
                }
            });
        } finally {
            if (tail == null) {
                tailableCursors.remove(cursorId);
            }
        }

        List<Map<String, Object>> result = tail.firstBatch();
        int batchSize = find.get("batchSize") instanceof Number n ? n.intValue() : DEFAULT_FIRST_BATCH_SIZE;
        int first = driver.byteCappedCount(result, Math.max(0, Math.min(batchSize, result.size())));
        boolean ended;

        synchronized (state) {
            ended = state.end != null;

            if (!ended) {
                state.tail = tail;

                if (first < result.size()) {
                    state.backlog = new ArrayDeque<>(result.subList(first, result.size()));
                }
            }
        }

        if (ended) {
            tail.close();
        }

        log.debug("Created tailable cursor {} for {}.{}", cursorId, state.db, state.collection);
        return new TailableCursor(cursorId, new ArrayList<>(result.subList(0, first)));
    }

    /** runs on a writer thread with locks of the driver held: queue and wake, nothing that blocks */
    private void onTailableDocument(TailableCursorState state, Map<String, Object> document) {
        if (state.end != null) {
            return;
        }

        if (!state.documents.offer(document)) {
            log.warn("Tailable cursor {} on {}.{} ended: more than {} documents were waiting to be read", state.cursorId, state.db,
                    state.collection, state.queueCapacity);
            endTailableCursor(state, new TailableCursorEndedException(136, "CappedPositionLost", "more than " + state.queueCapacity
                    + " documents were waiting in the tailable cursor on " + state.db + "." + state.collection), true);
            return;
        }

        PendingGetMore pending;

        while (!state.documents.isEmpty() && (pending = state.pendingGetMores.poll()) != null) {
            answer(state, pending);
        }
    }

    /**
     * Shutdown the cursor manager.
     */
    public void shutdown() {
        running = false;

        // Kill all cursors
        for (Long cursorId : new ArrayList<>(watchCursors.keySet())) {
            killCursor(cursorId);
        }
        for (TailableCursorState state : new ArrayList<>(tailableCursors.values())) {
            endTailableCursor(state, new TailableCursorEndedException(11600, "InterruptedAtShutdown", "the server is shutting down"), false);
        }

        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Get statistics for monitoring.
     */
    public Map<String, Object> getStats() {
        return Map.of(
            "watchCursors", watchCursors.size(),
            "tailableCursors", tailableCursors.size()
        );
    }

    // Internal state classes

    /**
     * A buffered event with its size, estimated ONCE at offer time - the drain subtracts the
     * exact same number it added, so the per-cursor byte counter cannot drift (#321).
     */
    private record QueuedEvent(Map<String, Object> event, long bytes) {}

    // Package-visible (not private) so the flow-control gate and the marker tests in this package
    // can read the replication signal; nothing outside the package ever touches it.
    static class WatchCursorState {
        final long cursorId;
        final String db;
        final String collection;
        // True when this cursor is a PoppyDB secondary's replication watch: the aggregate carried
        // poppyReplicationWatch, so this cursor is a flow-control signal source. False for every
        // client change stream - a hung client must never make the primary brake.
        final boolean replication;
        // The secondary's own host:port as it reported it (same address as reportProgress), null
        // for client streams. Only ever read for reporting; never used to identify a cursor.
        final String memberAddress;
        // The remote address of the connection that registered this cursor, null when unknown.
        // Reporting only: a kill log that names cursor 1174 and nothing else cost an hour of
        // cross-referencing on the production bus (21.10.2026) - the consumer in the kill/resume
        // livelock could not be told apart from 30 other participants.
        final String clientAddress;
        // The command the watch runs under: it carries the reason when the stream ended because
        // it could not be served, which getMore turns into an error instead of an empty batch.
        volatile WatchCommand wcmd;
        // The exact aggregate command that opened this stream, re-checked on every getMore (#506).
        volatile Map<String, Object> registrationCommand;
        // Bounded so a slow/absent consumer cannot grow the buffer without limit.
        // offer() returns false at capacity; the caller then kills the cursor.
        // The capacity this cursor was created with (MOR-181: client cursors use
        // cursor-queue-events, replication cursors replay-buffer-events), named in kill logs.
        final int queueCapacity;
        final Queue<QueuedEvent> events;
        // #321: estimated bytes of everything in `events` - offer-time add, drain-time subtract.
        final AtomicLong queuedBytes = new AtomicLong(0);
        final Queue<PendingGetMore> pendingGetMores = new ConcurrentLinkedQueue<>();
        // For messaging fast-path: subscriber ID for sender filtering
        volatile String subscriberId;

        WatchCursorState(long cursorId, String db, String collection, int queueCapacity,
                         boolean replication, String memberAddress) {
            this(cursorId, db, collection, queueCapacity, replication, memberAddress, null);
        }

        WatchCursorState(long cursorId, String db, String collection, int queueCapacity,
                         boolean replication, String memberAddress, String clientAddress) {
            this.cursorId = cursorId;
            this.db = db;
            this.collection = collection;
            this.replication = replication;
            this.memberAddress = memberAddress;
            this.clientAddress = clientAddress;
            this.queueCapacity = queueCapacity;
            this.events = new LinkedBlockingQueue<>(queueCapacity);
        }
    }

    private static class TailableCursorState {
        final long cursorId;
        final String db;
        final String collection;
        // for the byte cap of a batch
        final InMemoryDriver driver;
        // Bounded - see WatchCursorState.events.
        final int queueCapacity;
        final Queue<Map<String, Object>> documents;
        final Queue<PendingGetMore> pendingGetMores = new ConcurrentLinkedQueue<>();
        // the rest of the result of the find that did not fit into the first batch, null when there is none; not counted for
        // queueCapacity. Changed only while the state is locked.
        volatile Deque<Map<String, Object>> backlog;
        // why the cursor ended, null while it lives
        volatile TailableCursorEndedException end;
        // the subscription in the driver, guarded by the state
        ServerTail tail;

        TailableCursorState(long cursorId, String db, String collection, InMemoryDriver driver, int queueCapacity) {
            this.cursorId = cursorId;
            this.db = db;
            this.collection = collection;
            this.driver = driver;
            this.queueCapacity = queueCapacity;
            this.documents = new LinkedBlockingQueue<>(queueCapacity);
        }
    }

    private static class PendingGetMore {
        final CompletableFuture<List<Map<String, Object>>> future;
        final int batchSize;

        PendingGetMore(CompletableFuture<List<Map<String, Object>>> future) {
            this(future, 0);
        }

        PendingGetMore(CompletableFuture<List<Map<String, Object>>> future, int batchSize) {
            this.future = future;
            this.batchSize = batchSize;
        }
    }
}
