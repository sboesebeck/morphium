package de.caluga.morphium.messaging;

import de.caluga.morphium.*;
import de.caluga.morphium.annotations.Messaging;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.async.AsyncCallbackAdapter;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.changestream.ChangeStreamEvent;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.config.MessagingSettings;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.morphium.messaging.SingleCollectionMessaging.AsyncMessageCallback;
import de.caluga.morphium.messaging.SingleCollectionMessaging.MessageTimeoutException;
import de.caluga.morphium.messaging.SingleCollectionMessaging.ProcessingQueueElement;
import de.caluga.morphium.messaging.SingleCollectionMessaging.SystemShutdownException;
import de.caluga.morphium.query.Query;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.*;
import java.util.stream.Collectors;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * <b>Beta / experimental (see {@link de.caluga.morphium.annotations.Beta}).</b> Behavior,
 * collection layout, or API surface may change without a deprecation cycle. Tracks
 * <a href="https://github.com/sboesebeck/morphium/issues/265">GitHub issue #265</a>.
 * <p>
 * Forked from {@link SingleCollectionMessaging} (a full clone, not a subclass/composition -
 * most of SCM's relevant members are {@code private}). SCM bugfixes may need manual porting
 * here; this class is deliberately isolated so that {@link SingleCollectionMessaging} and
 * {@link MultiCollectionMessaging} remain completely untouched by this feature.
 * <p>
 * <b>Mechanism.</b> Load tests showed that MongoDB messaging throughput is delivery-bound: a
 * single change-stream cursor delivers at a fixed cadence, capping request/reply well below
 * what the collection itself could sustain. {@code MultiCollectionMessaging} reaches higher
 * throughput not because of its per-topic collection split, but because answers/DMs run over a
 * dedicated per-recipient collection with its OWN change-stream cursor - parallelizing the
 * delivery path. {@code DualChannelMessaging} applies exactly that idea on top of an otherwise
 * unmodified {@link SingleCollectionMessaging} core: broadcast/topic traffic keeps using the main
 * collection and its single cursor (bit-identical to SCM, including window-limited polling and
 * the {@code idsInProgress}/{@code processing} backpressure guards), while directed messages
 * (recipients set) and their answers are routed through a second, per-recipient collection
 * ({@link #getDMCollectionName()}) watched by a second {@link ChangeStreamMonitor} and drained by
 * a dedicated dispatcher thread.
 * <p>
 * <b>Mixed-cluster behavior (deliberate, not an oversight).</b> There is no dual-read/dual-write
 * between the two collection layouts. A {@code DualChannelMessaging} instance can still receive
 * and answer requests from legacy {@code StandardMessaging} nodes on the same queue - the forked
 * main lane keeps SCM's answer-handling path as a compatibility side effect, intentionally not
 * removed. The reverse does NOT work: a {@code StandardMessaging} node awaiting an answer from a
 * {@code DualChannelMessaging} responder will time out, because the answer is written to the
 * requester's DM collection, which the legacy node never reads. This is accepted as the cost of
 * the beta opt-in - <b>all messaging participants on a given queue must run
 * {@code DualChannelMessaging} for DM/answer delivery to work</b> - and is logged at WARN on
 * startup (see {@link #run()}).
 */
@SuppressWarnings({ "ConstantConditions", "unchecked", "UnusedDeclaration", "UnusedReturnValue", "BusyWait" })
@Messaging(name = "DualChannelMessaging", description = "Beta: SingleCollectionMessaging fork with a dedicated per-recipient DM/answer collection and second change-stream cursor for parallelized delivery (#265)")
@de.caluga.morphium.annotations.Beta
public class DualChannelMessaging extends Thread implements ShutdownListener, MorphiumMessaging {
    public final static String NAME = "DualChannelMessaging";
    private static final Logger log = LoggerFactory.getLogger(DualChannelMessaging.class);
    private final StatusInfoListener statusInfoListener = new StatusInfoListener();
    // volatile: the setters run on application threads while the messaging thread reads both
    // fields when it installs the status-info listener in run().
    private volatile String statusInfoListenerName = "morphium.status_info";
    private volatile boolean statusInfoListenerEnabled = true;
    private Morphium morphium;
    private volatile boolean running = true;
    // running is true before start() already, so terminate() has a flag of its own
    private volatile boolean terminated;
    private int pause = 100;

    private String id;
    private boolean autoAnswer = false;
    private String hostname;

    private final Map<String, Long> pauseMessages = new ConcurrentHashMap<>();
    // The poll thread iterates this map lock-free (rebuildMainCsIfFilterStale /
    // buildMainCsPipeline), so both the map and the per-topic lists must tolerate concurrent
    // mutation while being iterated - hence ConcurrentHashMap + CopyOnWriteArrayList. The
    // former clone-and-swap was an unsynchronized read-modify-write: two writers cloning the
    // same map made the later swap drop the other's listener.
    private final Map<String, CopyOnWriteArrayList<MessageListener>> listenerByName = new ConcurrentHashMap<>();
    private ParticipantAnnouncer participantAnnouncer;
    private String queueName;
    private String lockCollectionName = null;
    private String collectionName = null;

    private ThreadPoolExecutor threadPool;
    private ScheduledThreadPoolExecutor decouplePool;

    private boolean multithreadded = true;
    private int windowSize = 100;
    private boolean useChangeStream = true;
    private volatile ChangeStreamMonitor changeStreamMonitor;
    private volatile ChangeStreamMonitor lockChangeStreamMonitor;
    // test hook: runs after the monitors have been created and before they are started
    volatile Runnable beforeMonitorStartHook;
    // Watchdog state for the main change stream — used to detect a stalled cursor
    // (events stop arriving while the fallback poll keeps finding unprocessed messages)
    // and trigger a restart without resume token to jump back to the present.
    private volatile long lastCsEventMs = 0;
    private volatile long lastCsRestartMs = 0;
    /**
     * When the poll FIRST saw a message the stream still owes us, with no event since. Reset on
     * every event and on restart. The watchdog needs how long the observation has HELD, not how
     * old the message is: a message the stream missed is still processed and marked within the
     * same tick, so it is never old - gating on its age would keep the watchdog silent through a
     * genuinely dead cursor (#346).
     */
    private volatile long unannouncedSinceMs = 0;
    /** Size at which awaitedAnswerIds() starts warning, and the throttle for that warning. */
    private static final int AWAITED_ANSWERS_WARN_THRESHOLD = 5000;
    private volatile long lastAwaitedAnswersWarnMs = 0;
    private final AtomicLong csStallRestarts = new AtomicLong(0);
    private List<Map<String, Object>> changeStreamPipeline;
    // Topic snapshot the live main-CS pipeline was built with; compared against
    // listenerByName.keySet() by the poll loop to detect a stale filter.
    private volatile Set<String> csFilterTopics = Set.of();
    private int changeStreamMaxWait;
    // Throttles the main-thread-death log so we don't spam every poll cycle once detected.
    private volatile long lastMainThreadDeathLogMs = 0;
    private static List<DualChannelMessaging> allMessagings = new java.util.concurrent.CopyOnWriteArrayList<>();

    // #589: documents that do not map to a Msg are skipped, not fatal
    private final UnreadableMessages unreadable = new UnreadableMessages();

    // answers for messages
    private final Map<MorphiumId, Queue<Msg>> waitingForAnswers = new ConcurrentHashMap<>();

    // Bounded trace of per-message processing decisions (skip reasons, matches, enqueues).
    // The processing pipeline bails out silently in several places, which made the recurring
    // answer-timeout flaky undiagnosable: a real occurrence showed the answer's change-stream
    // event arriving and delivery still failing with no hint why. Dumped only by
    // logAnswerTimeoutDiagnostics - zero log noise in normal operation.
    private static final int DECISION_TRACE_CAPACITY = 512;
    private final ArrayDeque<String> decisionTrace = new ArrayDeque<>();

    private void traceDecision(Object msgId, Object inAnswerTo, String decision) {
        String entry = System.currentTimeMillis() + " " + msgId
                       + (inAnswerTo != null ? " (answer to " + inAnswerTo + ")" : "") + ": " + decision;

        synchronized (decisionTrace) {
            decisionTrace.addLast(entry);

            if (decisionTrace.size() > DECISION_TRACE_CAPACITY) {
                decisionTrace.pollFirst();
            }
        }
    }

    /**
     * All traced processing decisions referencing the given message id - directly, or through a
     * linked message: an entry like "X (answer to REQ): queued" links answer X to request REQ,
     * and X's later entries (dequeue/runnable markers, which only know the element id) would
     * otherwise be invisible when filtering for REQ alone.
     */
    public List<String> getProcessingDecisions(MorphiumId msgId) {
        String idStr = String.valueOf(msgId);

        synchronized (decisionTrace) {
            Set<String> relevantIds = new HashSet<>();
            relevantIds.add(idStr);

            for (String e : decisionTrace) {
                if (e.contains(idStr)) {
                    // entry format: "<ts> <msgId> [(answer to <reqId>)]: <decision>" - the second
                    // token is the id of the message the decision was about
                    String[] parts = e.split(" ", 3);

                    if (parts.length >= 2) {
                        relevantIds.add(parts[1]);
                    }
                }
            }

            return decisionTrace.stream()
                   .filter(e -> relevantIds.stream().anyMatch(e::contains))
                   .collect(Collectors.toList());
        }
    }
    private final Map<MorphiumId, CallbackRequest> waitingForCallbacks = new ConcurrentHashMap<>();

    private final BlockingQueue<ProcessingQueueElement> processing = new PriorityBlockingQueue<>();

    private final AtomicInteger requestPoll = new AtomicInteger(0);
    private final List<MorphiumId> idsInProgress = new java.util.concurrent.CopyOnWriteArrayList<>();
    // Debug counter for InMemoryDriver
    private final AtomicInteger changeStreamEventsReceived = new AtomicInteger(0);
    private MessagingSettings settings = null;
    private MessagingRegistry networkRegistry;
    // Mongo field name of Msg.processedBy ("processed_by"), resolved once via the object mapper in init()
    private String processedByFieldName;
    private String inAnswerToFieldName;
    // ids of answers that are delivered by the receiving thread and not yet marked; also in idsInProgress
    private final Set<MorphiumId> directlyClaimed = ConcurrentHashMap.newKeySet();
    private final ThreadPoolExecutor persistPool = AnswerPersistPool.create();

    // Ready signaling for tests - latch is counted down when change streams are fully initialized
    private final CountDownLatch readyLatch = new CountDownLatch(1);
    private volatile boolean ready = false;

    // ---------------------------------------------------------------------------------------
    // DualChannelMessaging (#265): dedicated per-recipient DM/answer collection + second cursor.
    // Everything above/below this block that is NOT in this block is the unmodified SCM main
    // lane (broadcast/topic traffic - main collection, one change stream, windowed poll,
    // idsInProgress/processing backpressure guards - kept bit-identical to SCM).
    // ---------------------------------------------------------------------------------------
    private volatile ChangeStreamMonitor dmMonitor;
    // test hook: runs before the DM dispatcher thread is set up
    volatile Runnable beforeDmDispatcherStartHook;
    // The DM lane has no stall watchdog that restarts the cursor (the false alarms of such restarts
    // were a problem of their own, #346); a stalled DM stream is made up for by the fallback poll. It
    // only says so (#350): when fallback polls in a row find messages that no event announced, while
    // the stream claims to be live, one WARN is logged, and the next only after an event came again.
    private final AtomicInteger requestDmPoll = new AtomicInteger(0);
    // Bounded processing queue for genuine directed messages (not answers - those are dispatched
    // inline from the CS listener, see handleDmAnswer). Overflow guard caps this at 2x windowSize
    // (see enqueueDmForProcessing) so a cursor backlog cannot grow this unbounded.
    private final BlockingQueue<ProcessingQueueElement> dmProcessing = new PriorityBlockingQueue<>();
    private final List<MorphiumId> dmIdsInProgress = new java.util.concurrent.CopyOnWriteArrayList<>();
    // Same InMemoryDriver-duplicate-event guard as the main lane's docIdsFromChangestreamSet.
    private final Set<Object> dmDocIdsFromChangestreamSet = Collections.synchronizedSet(new LinkedHashSet<>());
    private static final int DM_STALL_POLLS = 3;
    private final Object dmStallLock = new Object();
    // guarded by dmStallLock
    private int dmUnannouncedPolls;
    private long dmUnannouncedSinceMs;
    private boolean dmStallWarned;
    /** number of stall warnings of the DM lane */
    final AtomicInteger dmStallWarnings = new AtomicInteger();
    private volatile Thread dmDispatcherThread;
    private volatile boolean dmDispatcherRunning = false;


    public DualChannelMessaging() {
        allMessagings.add(this);
        id = UUID.randomUUID().toString();
        running = true;
        hostname = System.getenv("HOSTNAME");

        if (hostname == null) {
            try {
                hostname = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException ignored) {
            }
        }

        if (hostname == null) {
            hostname = "unknown host";
        }

        // listeners = new CopyOnWriteArrayList<>();
        requestPoll.set(1);
    }

    // Only the no-arg constructor + init(Morphium[, MessagingSettings]) path is provided here.
    // SCM's legacy deprecated constructors (forRemoval=true, since 6.3) are not duplicated - the
    // registry-based Morphium#createMessaging() path (no-arg constructor + init()) is the only
    // construction API this class needs to support.

    public void init(Morphium m) {
        init(m, m.getConfig().createCopy().messagingSettings());
    }

    public void init(Morphium m, MessagingSettings settings) {
        morphium = m;
        this.settings = settings;
        processedByFieldName = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.processedBy.name());
        inAnswerToFieldName = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.inAnswerTo.name());
        statusInfoListenerEnabled = settings.isMessagingStatusInfoListenerEnabled();
        decouplePool = new ScheduledThreadPoolExecutor(windowSize,
            Thread.ofPlatform().name("decouple_thr-", 0).factory());

        if (settings.getMessagingStatusInfoListenerName() != null) {
            statusInfoListenerName = settings.getMessagingStatusInfoListenerName();
        }

        setWindowSize(settings.getMessagingWindowSize());
        setUseChangeStream(settings.isUseChangeStream());
        setQueueName(settings.getMessageQueueName());
        setPause(settings.getMessagingPollPause());
        setMultithreadded(settings.isMessagingMultithreadded());

        // Same resilience as the run()-side bootstrap: a transient driver failure (broken
        // pooled connection, pool starvation under parallel load) must not fail messaging
        // construction - retry until it works or the instance is terminated.
        retryStartupStep("ensureMessagingCollectionIndices", this::ensureMessagingCollectionIndices);

        if (settings.isMessagingRegistryEnabled()) {
            networkRegistry = new MessagingRegistry(this);
        }
    }

    /**
     * Main/lock collection index bootstrap - init()'s network-touching step, extracted as a
     * protected seam so tests can inject transient failures (startup resilience, caller-thread
     * twin of {@link #ensureDmCollectionIndices()}).
     */
    protected void ensureMessagingCollectionIndices() {
        morphium.ensureIndicesFor(Msg.class, getCollectionName());
        morphium.ensureIndicesFor(MsgLock.class, getLockCollectionName());
    }

    @Override
    public List<MorphiumMessaging> getAlternativeMessagings() {
        List<MorphiumMessaging> ret = new ArrayList<>(allMessagings);
        ret.remove(this);
        return ret;
    }

    @Override
    public void enableStatusInfoListener() {
        setStatusInfoListenerEnabled(true);
    }

    @Override
    public void disableStatusInfoListener() {
        setStatusInfoListenerEnabled(false);
    }

    @Override
    public String getStatusInfoListenerName() {
        return statusInfoListenerName;
    }

    @Override
    public void setStatusInfoListenerName(String statusInfoListenerName) {
        removeStatusInfoListener(this.statusInfoListenerName);
        this.statusInfoListenerName = statusInfoListenerName;
        installStatusInfoListener();
    }

    @Override
    public int getProcessingCount() {
        return processing.size();
    }

    @Override
    public int getInProgressCount() {
        return idsInProgress.size();
    }

    /**
     * @return current depth of the DM lane's bounded processing queue (#265). Not part of
     * {@link MorphiumMessaging} - DM-lane specific, mainly for tests/diagnostics of the overflow
     * guard in {@link #enqueueDmForProcessing(MorphiumId, int, long)}.
     */
    public int getDmProcessingCount() {
        return dmProcessing.size();
    }

    /**
     * @return number of DM-lane messages currently claimed for processing (#265).
     */
    public int getDmInProgressCount() {
        return dmIdsInProgress.size();
    }

    @Override
    public int waitingForAnswersCount() {
        return waitingForAnswers.size();
    }

    @Override
    public int waitingForAnswersTotalCount() {
        int cnt = 0;

        for (Queue l : waitingForAnswers.values()) {
            cnt = cnt + l.size();
        }

        return cnt;
    }

    @Override
    public boolean isStatusInfoListenerEnabled() {
        return statusInfoListenerEnabled;
    }

    @Override
    public void setStatusInfoListenerEnabled(boolean statusInfoListenerEnabled) {
        this.statusInfoListenerEnabled = statusInfoListenerEnabled;

        if (statusInfoListenerEnabled) {
            installStatusInfoListener();
        } else {
            removeStatusInfoListener(statusInfoListenerName);
        }
    }

    /**
     * Installs the status-info listener under the current status-info name. Adds it to whatever
     * is registered under that name instead of replacing the entry: replacing would silently
     * drop an application listener that happens to use the same name, skipping it would leave
     * status queries unanswered.
     */
    private void installStatusInfoListener() {
        listenerByName.compute(statusInfoListenerName, (k, listeners) -> {
            if (listeners == null) {
                listeners = new CopyOnWriteArrayList<>();
            }

            listeners.addIfAbsent(statusInfoListener);
            return listeners;
        });
    }

    /**
     * Counterpart of {@link #installStatusInfoListener()} - removes only the status-info
     * listener, so application listeners registered under the same name survive.
     */
    private void removeStatusInfoListener(String name) {
        listenerByName.computeIfPresent(name, (k, listeners) -> {
            listeners.remove(statusInfoListener);
            return listeners.isEmpty() ? null : listeners;
        });
    }

    @Override
    public Map<String, List<String>> getListenerNames() {
        Map<String, List<String>> ret = new HashMap<>();
        Map<String, List<MessageListener>> localCopy = new HashMap<>(listenerByName);

        for (Map.Entry<String, List<MessageListener>> e : localCopy.entrySet()) {
            List<String> classes = new ArrayList<>();

            for (MessageListener lst : e.getValue()) {
                classes.add(lst.getClass().getName());
            }

            ret.put(e.getKey(), classes);
        }
        return ret;
    }

    // @Override
    // public List<String> getGlobalListeners() {
    // List<MessageListener> localCopy = new ArrayList<>(listeners);
    // List<String> ret = new ArrayList<>();

    // for (MessageListener lst : localCopy) {
    // ret.add(lst.getClass().getName());
    // }

    // return ret;
    // }

    @Override
    public Map<String, Long> getThreadPoolStats() {
        if (threadPool == null)
            return Map.of();

        String prefix = "messaging.threadpool.";
        return UtilsMap.of(prefix + "largest_poolsize", Long.valueOf(threadPool.getLargestPoolSize()))
               .add(prefix + "task_count", threadPool.getTaskCount())
               .add(prefix + "core_size", (long) threadPool.getCorePoolSize())
               .add(prefix + "maximum_pool_size", (long) threadPool.getMaximumPoolSize())
               .add(prefix + "pool_size", (long) threadPool.getPoolSize())
               .add(prefix + "active_count", (long) threadPool.getActiveCount())
               .add(prefix + "completed_task_count", threadPool.getCompletedTaskCount());
    }

    private void initThreadPool() {
        int coreSize = settings.getThreadPoolMessagingCoreSize();
        int maxSize = settings.getThreadPoolMessagingMaxSize();
        if (coreSize <= 0) {
            // With the unbounded queue the pool never grows beyond its core size, and a core size of 0
            // would mean one thread. So 0 means "as many as the maximum" (platform threads); with a
            // core size above 0 the maximum has no effect.
            coreSize = Math.max(1, maxSize);
        }
        threadPool = new ThreadPoolExecutor(
                        coreSize,
                        maxSize,
                        settings.getThreadPoolMessagingKeepAliveTime(),
                        TimeUnit.MILLISECONDS,
                        new LinkedBlockingQueue<>(),
                        Thread.ofPlatform().name("msg-thr-", 0).factory());
    }

    @Override
    public long getPendingMessagesCount() {
        Query<Msg> q1 = morphium.createQueryFor(Msg.class, getCollectionName());
        q1.f(Msg.Fields.sender).ne(id).f(processedByFieldName + ".0").notExists();
        return q1.countAll();
    }

    @Override
    public void removeMessage(Msg m) {
        morphium.delete(m, getCollectionName());
    }

    // Use LinkedHashSet for O(1) contains and add operations (debug duplicate detection only)
    private final Set<Object> docIdsFromChangestreamSet = Collections.synchronizedSet(new LinkedHashSet<>());
    // Prevent duplicate listener invocation within the same JVM instance (especially important for InMem + change streams).
    // Maps message ID to timestamp when it was processed for TTL-based cleanup.
    private final Map<MorphiumId, Long> locallyProcessedMessageIds = new ConcurrentHashMap<>();
    // How long to keep message IDs tracked (30 minutes - should exceed any realistic message TTL)
    private static final long MESSAGE_TRACKING_RETENTION_MS = 30 * 60 * 1000;
    private boolean handleChangeStreamEvent(ChangeStreamEvent evt) {
        // log.debug("CSE: {} incoming change stream event", this.id);
        if (!running) {
            return false;
        }

        try {
            // PoppyDB pushes synthetic "lock_released" events when a lock is deleted.
            // These have no documentKey/fullDocument - just trigger a re-poll.
            if ("lock_released".equals(evt.getOperationType())) {
                // log.debug("CSE: {}: lock_released event received, triggering re-poll", this.id);
                requestPoll.incrementAndGet();
                return running;
            }

            // Requeue update (processedBy cleared, see pipeline): the message is pending
            // again but update events carry no fullDocument - trigger a poll to pick it up.
            if ("update".equals(evt.getOperationType())) {
                // log.debug("CSE: {}: requeue update event received, triggering re-poll", this.id);
                requestPoll.incrementAndGet();
                return running;
            }

            var id = ((Map) evt.getDocumentKey()).get("_id");

            // Per-event counter, log demoted to debug (#264) - the flaky-hunt INFO version was
            // one line per change-stream event, far too chatty for production log levels.
            int totalEvents = changeStreamEventsReceived.incrementAndGet();

            // if (log.isDebugEnabled()) {
            // log.debug("CSE: {}: Change stream event #{} received, id={}", this.id, totalEvents, id);
            // }

            MorphiumId normalizedDocKeyId = null;
            if (id instanceof MorphiumId) {
                normalizedDocKeyId = (MorphiumId) id;
            } else if (id instanceof org.bson.types.ObjectId) {
                normalizedDocKeyId = new MorphiumId((org.bson.types.ObjectId) id);
            } else if (id instanceof String) {
                normalizedDocKeyId = new MorphiumId(id.toString());
            }

            if (id instanceof MorphiumId || id instanceof org.bson.types.ObjectId || id instanceof String) {

                // Use fullDocument from change stream event instead of re-reading
                // The fullDocument is already a snapshot from the insert operation
                Map<String, Object> msg = evt.getFullDocument();

                if (msg == null) {
                    log.error("Msg is null from change stream fullDocument");
                    return running;
                }

                Object rawMsgId = msg.get("_id");
                MorphiumId messageId;
                if (rawMsgId instanceof MorphiumId) {
                    messageId = (MorphiumId) rawMsgId;
                } else if (rawMsgId instanceof org.bson.types.ObjectId) {
                    messageId = new MorphiumId((org.bson.types.ObjectId) rawMsgId);
                } else if (rawMsgId instanceof String) {
                    messageId = new MorphiumId(rawMsgId.toString());
                } else {
                    log.error("Unsupported _id type in change stream fullDocument: {}", rawMsgId == null ? "null" : rawMsgId.getClass().getName());
                    return running;
                }

                // Additional validation for exclusive messages
                Boolean exclusive = (Boolean) msg.get("exclusive");
                if (exclusive != null && exclusive) {
                    @SuppressWarnings("unchecked")
                    List<String> processedBy = (List<String>) msg.get(processedByFieldName);
                    // Only skip if explicitly marked as processed by someone
                    if (processedBy != null && !processedBy.isEmpty()) {
                        // Exclusive message already processed, skip
                        // NOTE: Do NOT add to docIdsFromChangestreamSet so polling can later process it
                        // if processedBy is cleared
                        traceDecision(messageId, msg.get("in_answer_to"), "cs-event: exclusive already processed by " + processedBy + ", skipped");
                        log.debug("Got already processed exclusive message - skipping but not marking as seen");
                        return running;
                    }
                }

                // InMemoryDriver change streams may deliver duplicate insert events; filter them here.
                // Polling remains as a safety net, and this avoids double listener invocation.
                // IMPORTANT: Only add to seen set AFTER processedBy check, so messages that are
                // initially skipped can be picked up by polling later if processedBy is cleared
                if (normalizedDocKeyId != null) {
                    if (docIdsFromChangestreamSet.contains(normalizedDocKeyId)) {
                        traceDecision(messageId, msg.get("in_answer_to"), "cs-event: duplicate event suppressed");
                        return running;
                    }

                    docIdsFromChangestreamSet.add(normalizedDocKeyId);
                    // Keep only recent 1000 IDs to prevent memory growth - clear when exceeded
                    if (docIdsFromChangestreamSet.size() > 1000) {
                        docIdsFromChangestreamSet.clear();
                    }
                }

                MorphiumId requestId = AnswerPersistPool.requestId(msg.get(inAnswerToFieldName));

                if (requestId != null && "insert".equals(evt.getOperationType()) && waitingForAnswers.containsKey(requestId)
                        && deliverAwaitedAnswer(messageId, () -> fromDocument(msg))) {
                    return running;
                }

                // Check both processing queue and idsInProgress to prevent duplicates
                synchronized (processing) {
                    // First check if already in progress (most important for preventing duplicates)
                    if (idsInProgress.contains(messageId)) {
                        traceDecision(messageId, msg.get("in_answer_to"), "cs-event: already in idsInProgress, skipped");
                        log.debug("CHANGESTREAM DUPLICATE CAUGHT: message {} already in idsInProgress", messageId);
                        return running;
                    }

                    // Create processing element
                    ProcessingQueueElement el = new ProcessingQueueElement();
                    Object prio = msg.get("priority");
                    if (prio instanceof Number) {
                        el.setPriority(((Number) prio).intValue());
                    } else {
                        el.setPriority(1000);
                    }
                    el.setId(messageId);
                    Object ts = msg.get("timestamp");
                    if (ts instanceof Number) {
                        el.setTimestamp(((Number) ts).longValue());
                    } else if (ts instanceof Date) {
                        el.setTimestamp(((Date) ts).getTime());
                    } else {
                        el.setTimestamp(System.currentTimeMillis());
                    }

                    // Check if not already queued for processing
                    if (!processing.contains(el)) {
                        processing.add(el);
                        // Add to idsInProgress immediately to prevent duplicate change stream events
                        // This must happen HERE, not in the processing thread, to close the race condition window
                        idsInProgress.add(messageId);

                        traceDecision(messageId, msg.get("in_answer_to"), "cs-event: queued for processing");
                        // log.debug("CSE: {}: Queued message {} for processing, queue size={}", id, messageId, processing.size());
                    } else {
                        traceDecision(messageId, msg.get("in_answer_to"), "cs-event: already in processing queue, skipped");
                        // log.debug("CHANGESTREAM DUPLICATE CAUGHT: Message {} already in processing queue", messageId);
                    }
                }
            } else {
                log.error("Some other id?!?!?" + id.getClass().getName());
            }
        }

        catch (Exception e) {
            log.error("Error during event processing in changestream", e);
        }
        return running;
    }

    /**
     * Register this messaging collection with PoppyDB for optimizations.
     * Only effective when connected to a PoppyDB instance.
     */
    /**
     * DM collection/TTL-index bootstrap - the network-touching startup step, extracted as a
     * protected seam so tests can inject transient failures (startup resilience).
     */
    protected void ensureDmCollectionIndices() {
        morphium.ensureIndicesFor(Msg.class, getDMCollectionName());
    }

    /**
     * Startup steps must survive transient driver failures (a broken pooled connection
     * after a wire hiccup, the heartbeat mid-reconnect): an uncaught exception in run()
     * before {@link #readyLatch} counts down kills this thread and leaves every
     * {@link #waitForReady} caller to time out against an instance that is dead on
     * arrival - the CI failure shape "m4 not ready" (ensureIndicesFor threw
     * "Not connected"). The pool heals underneath, so retry with bounded backoff for as
     * long as the instance is supposed to run. Returns false when terminated/interrupted
     * while retrying - the caller must abort startup then.
     */
    private boolean retryStartupStep(String stepName, Runnable step) {
        int attempt = 0;

        while (running) {
            try {
                step.run();
                return true;
            } catch (Exception e) {
                attempt++;
                long backoffMs = Math.min(5000L, 250L * attempt);
                log.warn("Messaging {} startup step '{}' failed (attempt {}): {} - retrying in {}ms",
                         id, stepName, attempt, e.getMessage(), backoffMs);

                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }

        return false;
    }

    private void registerWithPoppyDB() {
        try {
            if (morphium.getDriver().isPoppyDB()) {
                log.info("Registering messaging collection with PoppyDB: {}", getCollectionName());
                Map<String, Object> cmdData = Doc.of(
                        "lockCollection", getLockCollectionName(),
                        "senderId", id
                                              );
                List<Map<String, Object>> result = morphium.runCommand(
                        "registerMessagingCollection", getCollectionName(), cmdData);
                if (result != null && !result.isEmpty() && Boolean.TRUE.equals(result.get(0).get("registered"))) {
                    log.info("Successfully registered messaging collection with PoppyDB: optimizations={}",
                             result.get(0).get("optimizations"));
                }
            }
        } catch (Exception e) {
            // Registration is optional - don't fail messaging if it doesn't work
            log.debug("Could not register messaging collection with PoppyDB: {}", e.getMessage());
        }
    }

    /**
     * Unregister this messaging subscriber from PoppyDB.
     */
    private void unregisterFromPoppyDB() {
        try {
            if (morphium.getDriver().isPoppyDB()) {
                log.debug("Unregistering messaging subscriber from PoppyDB: {}", id);
                Map<String, Object> cmdData = Doc.of("senderId", id);
                morphium.runCommand("unregisterMessagingSubscriber", getCollectionName(), cmdData);
            }
        } catch (Exception e) {
            log.debug("Could not unregister from PoppyDB: {}", e.getMessage());
        }
    }

    /**
     * Listener wrapper for the main change stream. Updates the liveness marker before
     * delegating to {@link #handleChangeStreamEvent(ChangeStreamEvent)} so the watchdog
     * can detect when the cursor stops delivering events.
     */
    private boolean onMainCsEvent(ChangeStreamEvent evt) {
        lastCsEventMs = System.currentTimeMillis();
        unannouncedSinceMs = 0;
        return handleChangeStreamEvent(evt);
    }

    /**
     * Restart the main change stream if events have stopped arriving while the
     * fallback poll is still finding unprocessed messages — the classic "cursor
     * fell behind" pattern. The fresh monitor starts without a resume token so it
     * jumps straight to the present; any backlog is picked up by the polling path,
     * which is idempotent w.r.t. already-processed messages.
     *
     * Only call from the fallback poll thread, never from a CS listener.
     */
    private void restartMainCsIfStalled(long stallThresholdMs) {
        if (!running || !useChangeStream) return;
        ChangeStreamMonitor old = changeStreamMonitor;
        if (old == null) return;

        // Nothing the stream still owes us: every message the poll found was already announced
        // (or predates the last event). Messages nobody ever marks processed linger until their
        // TTL and must not be read as a stall (#346).
        long since = unannouncedSinceMs;
        if (since <= 0) return;

        long now = System.currentTimeMillis();
        long silenceMs = now - lastCsEventMs;
        if (silenceMs < stallThresholdMs) return;
        // The observation must have HELD for a full threshold: a single tick proves nothing,
        // the event for a message that just arrived may still be in flight. Any event in the
        // meantime clears the marker, so this only trips when the stream stayed silent
        // throughout while the poll kept finding messages it never announced.
        //
        // KNOWN LIMIT - this makes stall detection traffic-gated. A message found by the poll
        // goes into 'processing' and is excluded from the next poll server-side via idsToIgnore,
        // so it carries evidence for roughly two ticks (the processed_by write lands just after
        // the following tick). Holding the marker for a full threshold therefore needs traffic:
        // measured against a silenced cursor, the alarm fires reliably while messages arrive at
        // up to about 2x the poll interval, and never at 3x or slower - see
        // MessagingCsStallWatchdogTest.restartsWhenTheStreamGoesSilentUnderContinuousTraffic.
        // Below that rate - a dead cursor on a quiet deployment, which is the very profile that
        // motivated #346 - the marker is armed and reset in turn and the alarm never fires:
        // delivery degrades silently to poll latency. Accepted over the 2229 false alarms per
        // week the old predicate produced; the fallback poll still delivers, and a cursor that
        // dies observably is caught by the separate justTurnedSuspect path.
        if (now - since < stallThresholdMs) return;
        // Cooldown: don't restart again until the new stream had a fair chance
        // to either deliver an event or prove it is also stuck.
        if (now - lastCsRestartMs < stallThresholdMs) return;

        log.warn("Main change stream for '{}' silent for {}ms while polling found backlog — restarting (restart #{})",
                 getCollectionName(), silenceMs, csStallRestarts.incrementAndGet());

        replaceMainCsMonitor(old);
    }

    /**
     * Rebuild the main change stream when the registered topic set no longer matches the
     * filter the live stream was built with (listener added/removed after the stream
     * started — the topic clause in the server-side $match would otherwise silently drop
     * broadcasts for newly registered topics, degrading them to fallback-poll latency).
     * Runs on every poll tick; a no-op unless the topic set actually changed. Bursts of
     * registrations therefore coalesce into a single rebuild. Delivery during the gap is
     * covered by the poll (addListenerForTopic bumps requestPoll).
     *
     * Only call from the polling thread, same discipline as restartMainCsIfStalled().
     */
    private void rebuildMainCsIfFilterStale() {
        if (!running || !useChangeStream) return;
        if (changeStreamMonitor == null) return;
        Set<String> registered = Set.copyOf(listenerByName.keySet());
        if (registered.equals(csFilterTopics)) return;

        log.info("Topic set changed for '{}' ({} -> {}) — rebuilding main change stream filter",
                 getCollectionName(), csFilterTopics, registered);
        changeStreamPipeline = buildMainCsPipeline(registered);
        // Commit the snapshot only once the fresh monitor is actually up: a failed replace
        // must leave csFilterTopics stale so the next poll tick retries the rebuild.
        if (replaceMainCsMonitor(changeStreamMonitor)) {
            csFilterTopics = registered;
        }
    }

    /**
     * Terminate the given monitor and start a fresh one for the current
     * changeStreamPipeline, rewired identically to the original.
     *
     * @return true if the fresh monitor is up, false if it could not be created/started
     */
    private boolean replaceMainCsMonitor(ChangeStreamMonitor old) {
        try {
            old.terminate();
        } catch (Exception e) {
            log.warn("Error terminating change stream for '{}': {}", getCollectionName(), e.getMessage());
        }

        try {
            ChangeStreamMonitor fresh = new ChangeStreamMonitor(
                            morphium, getCollectionName(), false, changeStreamMaxWait, changeStreamPipeline);
            fresh.addListener(this::onMainCsEvent);
            // same wiring as the original monitor: catch up once the fresh watch is up
            fresh.addWatchEstablishedListener(requestPoll::incrementAndGet);
            changeStreamMonitor = fresh;
            startMonitor(fresh);
            // Reset markers — give the fresh stream the full threshold before re-evaluating.
            lastCsEventMs = System.currentTimeMillis();
            lastCsRestartMs = lastCsEventMs;
            unannouncedSinceMs = 0;
            return true;
        } catch (Exception e) {
            log.error("Failed to restart change stream for '{}'", getCollectionName(), e);
            return false;
        }
    }

    /**
     * @return snapshot of the topics the live main change stream filter was built with —
     *         diagnostic counterpart to getCsStallRestarts()
     */
    public Set<String> getCsFilterTopics() {
        return csFilterTopics;
    }

    /**
     * @return number of times the main change stream watchdog has triggered a restart since startup
     */
    public long getCsStallRestarts() {
        return csStallRestarts.get();
    }

    /**
     * Whether BOTH change streams (message collection + lock collection) are provably alive
     * and in sync: their watch loops receive a server reply at least every maxTimeMS (empty
     * batch heartbeat). A stream falling silent triggers an immediate fallback poll instead
     * of waiting for the regular interval. Public also for diagnostics/monitoring.
     */
    public boolean changeStreamsLive() {
        return changeStreamMonitor != null && changeStreamMonitor.isStreamLive()
               && lockChangeStreamMonitor != null && lockChangeStreamMonitor.isStreamLive();
    }

    /**
     * Detect the "main thread died but instance still appears alive" failure mode observed
     * in production: DualChannelMessaging is itself a Thread, and run() drains the
     * processing queue. If an Error escapes (pre-fix this was possible because the catch
     * was on Exception only) the thread terminates while the change stream cursor and
     * worker pools keep running — listeners get nothing, log goes silent.
     *
     * We can't safely re-start a Thread instance once it has terminated, so the best we
     * can do is fail loud: log at ERROR (throttled to every 30s) so the operator sees it
     * and can restart the application. {@link #isAlive()} reflects the messaging thread
     * itself; this method is invoked from the polling thread, so the check is meaningful.
     */
    private void checkMainThreadAlive() {
        if (!running) return;
        if (isAlive()) return;

        long now = System.currentTimeMillis();
        if (now - lastMainThreadDeathLogMs < 30_000) return;
        lastMainThreadDeathLogMs = now;
        log.error("FATAL: main messaging thread for '{}' is no longer alive but running=true. " +
                  "Listeners will receive nothing until the application is restarted.",
                  getCollectionName());
    }

    /**
     * Build the $match pipeline for the main change stream, filtered server-side to
     * what THIS instance can actually process, for the given snapshot of registered
     * topics. The CALLER commits that snapshot to csFilterTopics — and must only do so
     * once a stream built from this pipeline is actually up, so a failed (re)build
     * leaves the staleness check failing and gets retried (see
     * rebuildMainCsIfFilterStale()).
     */
    private List<Map<String, Object>> buildMainCsPipeline(Set<String> registered) {
        // pipeline for reducing incoming traffic
        List<Map<String, Object>> pipeline = new ArrayList<>();
        Map<String, Object> match = new LinkedHashMap<>();
        Map<String, Object> in = new LinkedHashMap<>();
        // Accept "insert" (new messages), "lock_released" (PoppyDB pushes this when a lock
        // is deleted, so we can re-poll for exclusive messages without a separate connection)
        // and "update" (requeue detection, see the relevance filter below)
        in.put("$in", Arrays.asList("insert", "lock_released", "update"));
        match.put("operationType", in);
        pipeline.add(UtilsMap.of("$match", match));

        // Server-side relevance filter for insert events.
        //
        // Without this, every consumer's change stream cursor receives every insert into
        // the messaging collection — including messages addressed to other consumers and
        // the full payloads of large answers from other producers. Under high traffic
        // (e.g. document-export bursts) this causes the cursor to fall behind, producing
        // intermittent CS delivery delays where messages are only picked up via the
        // fallback poll (~FALLBACK_POLL_INTERVAL × pause latency).
        //
        // This filter restricts inserts to messages that are actually for this instance:
        //   - sender != my id                  → don't echo my own inserts
        //   - recipients me                    → addressed to me (answers and DMs from legacy
        //     senders on the main collection pass regardless of topic)
        //   - recipients null + topic listened → broadcasts only for topics with a registered
        //     listener; everything else would be dropped client-side after a wasted wakeup,
        //     decode and processing-executor slot ("no listener for topic")
        // lock_released events are passed through unchanged (no fullDocument).
        // Use translated Mongo field names so the pipeline survives camelCase mapping changes.
        String senderField = "fullDocument." + morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.sender.name());
        String recipientsField = "fullDocument." + morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.recipients.name());
        String topicField = "fullDocument." + morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.topic.name());
        String inAnswerToField = "fullDocument." + morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.inAnswerTo.name());
        // The status-info topic is always watched: registry discovery must keep working
        // regardless of listener registration state (#283). NOT part of the staleness
        // snapshot below - it never changes with the listener set.
        Set<String> watchedTopics = new HashSet<>(registered);
        watchedTopics.add(statusInfoListenerName);
        // V5-legacy senders store only "name" - "topic" does not exist on those documents,
        // and postLoad() maps it far too late for a server-side filter. preStore() sets
        // name = topic on every 6.x send, so this clause only ever rescues legacy documents.
        String legacyTopicField = "fullDocument.name";
        Map<String, Object> broadcastRelevant = new LinkedHashMap<>();
        broadcastRelevant.put(recipientsField, null);
        // Broadcast answers (inAnswerTo set, no recipients) target the requester's waiter
        // whatever topic they carry - they bypass the topic clause (#283).
        broadcastRelevant.put("$or", Arrays.asList(
                                              UtilsMap.of(topicField, UtilsMap.of("$in", new ArrayList<>(watchedTopics))),
                                              UtilsMap.of(legacyTopicField, UtilsMap.of("$in", new ArrayList<>(watchedTopics))),
                                              UtilsMap.of(inAnswerToField, UtilsMap.of("$ne", null))
                              ));
        Map<String, Object> insertRelevant = new LinkedHashMap<>();
        insertRelevant.put("operationType", "insert");
        insertRelevant.put(senderField, UtilsMap.of("$ne", id));
        insertRelevant.put("$or", Arrays.asList(
                                           broadcastRelevant,
                                           UtilsMap.of(recipientsField, id)
                           ));
        // Requeue detection: clearing processedBy via a plain DB update makes a message
        // pending again but produces no insert event. The requeue signature is
        // updateDescription.updatedFields.processed_by set to an EMPTY array ($size 0) -
        // normal processing marks use positional keys (processed_by.0, ...) and stay filtered.
        String processedByField = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.processedBy.name());
        Map<String, Object> requeueRelevant = new LinkedHashMap<>();
        requeueRelevant.put("operationType", "update");
        requeueRelevant.put("updateDescription.updatedFields." + processedByField, UtilsMap.of("$size", 0));
        Map<String, Object> relevanceMatch = new LinkedHashMap<>();
        relevanceMatch.put("$or", Arrays.asList(
                                           UtilsMap.of("operationType", "lock_released"),
                                           requeueRelevant,
                                           insertRelevant
                           ));
        pipeline.add(UtilsMap.of("$match", relevanceMatch));
        return pipeline;
    }

    private void initChangeStreams() {
        // Use longer maxWait for change streams to avoid constant network polling
        // Change streams are designed to block server-side; short timeouts waste CPU/network
        changeStreamMaxWait = Math.max(pause * 10, morphium.getConfig().connectionSettings().getMaxWaitTime());
        Set<String> registered = Set.copyOf(listenerByName.keySet());
        List<Map<String, Object>> pipeline = buildMainCsPipeline(registered);
        changeStreamPipeline = pipeline;
        ChangeStreamMonitor lockMonitor = new ChangeStreamMonitor(morphium, getLockCollectionName(), false, changeStreamMaxWait,
            List.of(Doc.of("$match", Doc.of("operationType", Doc.of("$eq", "delete")))));
        lockChangeStreamMonitor = lockMonitor;
        lockMonitor.addListener(evt -> {
            // Some lock removed - ask for a poll. Deliberately no query here (#286): this runs on
            // the change-stream callback thread, so a countAll per lock-delete event blocks the
            // stream itself, and it buys nothing. requestPoll is a counter the poll loop reads,
            // zeroes and answers with ONE findMessages(), so M lock deletes in a burst coalesce
            // into a single poll either way - the gate traded M synchronous queries on this
            // thread against at most one query in the poll thread. findMessages() decides what is
            // actually pending, which it queries for correctly regardless.
            requestPoll.incrementAndGet();
            return running;
        });
        changeStreamMonitor = new ChangeStreamMonitor(morphium, getCollectionName(), false, changeStreamMaxWait, pipeline);
        changeStreamMonitor.addListener(this::onMainCsEvent);
        // On every watch (re-)establishment poll once: messages inserted while the stream
        // was down are invisible to the new stream unless a resume token was available.
        changeStreamMonitor.addWatchEstablishedListener(requestPoll::incrementAndGet);
        // Monitor construction succeeded — a throw above propagates and aborts startup, so
        // committing the filter snapshot here can never record a filter no stream was built for.
        csFilterTopics = registered;
        // Same for lock releases: a lock deleted during a lock-monitor gap would otherwise
        // never trigger its re-poll for exclusive messages.
        lockMonitor.addWatchEstablishedListener(requestPoll::incrementAndGet);
        // Initialize liveness markers so the watchdog doesn't fire immediately at startup.
        lastCsEventMs = System.currentTimeMillis();
        lastCsRestartMs = lastCsEventMs;

        // Start both monitors in parallel to speed up initialization
        runHook(beforeMonitorStartHook);
        ChangeStreamMonitor mainMonitor = changeStreamMonitor;
        Thread t1 = Thread.ofPlatform().start(() -> startMonitor(mainMonitor));
        Thread t2 = Thread.ofPlatform().start(() -> startMonitor(lockMonitor));
        try {
            t1.join();
            t2.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Starts a monitor. terminate() may have run between its construction and here, and starting
     * revives a terminated monitor - so the creating thread checks again and terminates it.
     */
    private void startMonitor(ChangeStreamMonitor monitor) {
        monitor.start();

        if (!running) {
            monitor.terminate();
        }
    }

    private static void runHook(Runnable hook) {
        if (hook != null) {
            hook.run();
        }
    }

    private void terminateMonitors() {
        ChangeStreamMonitor main = changeStreamMonitor;

        if (main != null) {
            main.terminate();
        }

        ChangeStreamMonitor lock = lockChangeStreamMonitor;

        if (lock != null) {
            lock.terminate();
        }

        ChangeStreamMonitor dm = dmMonitor;

        if (dm != null) {
            dm.terminate();
        }
    }

    // =========================================================================================
    // DualChannelMessaging (#265): second change-stream cursor for the per-recipient DM/answer
    // collection, its fast-path answer handling, and the dedicated dispatcher for genuine
    // directed (non-answer) messages. None of this touches the main lane above.
    // =========================================================================================

    /**
     * Sets up (and starts) the second {@link ChangeStreamMonitor}, watching this instance's own
     * DM collection ({@link #getDMCollectionName()}) with {@code fullDocument=true}. Mirrors the
     * requeue-detection pipeline shape of the main lane's monitor (see {@link #initChangeStreams()}).
     */
    private void initDmChangeStream() {
        Map<String, Object> requeueRelevant = new LinkedHashMap<>();
        requeueRelevant.put("operationType", "update");
        requeueRelevant.put("updateDescription.updatedFields." + processedByFieldName, UtilsMap.of("$size", 0));
        Map<String, Object> relevanceMatch = new LinkedHashMap<>();
        relevanceMatch.put("$or", Arrays.asList(
                                           UtilsMap.of("operationType", "insert"),
                                           requeueRelevant
                           ));
        List<Map<String, Object>> pipeline = new ArrayList<>();
        pipeline.add(UtilsMap.of("$match", relevanceMatch));

        dmMonitor = new ChangeStreamMonitor(morphium, getDMCollectionName(), true, changeStreamMaxWait, pipeline);
        dmMonitor.addListener(this::onDmCsEvent);
        // Same reasoning as the main lane: on every watch (re-)establishment, poll once so
        // messages inserted while the DM stream was down (or before this instance even started)
        // are not stuck until the fallback poll interval.
        dmMonitor.addWatchEstablishedListener(() -> {
            dmStreamAnnounced();
            requestDmPoll.incrementAndGet();
        });
        ChangeStreamMonitor monitor = dmMonitor;
        runHook(beforeMonitorStartHook);
        startMonitor(monitor);
    }

    /**
     * @return true if the DM change stream is provably alive (server heartbeat within maxTimeMS).
     * Extends {@link #changeStreamsLive()}'s notion of liveness to the DM lane.
     */
    public boolean dmChangeStreamLive() {
        return dmMonitor != null && dmMonitor.isStreamLive();
    }

    /**
     * Listener for the DM collection's change stream. Answers (inAnswerTo != null) are dispatched
     * INLINE, directly on this listener thread - registry status answers first, then delivery to
     * any waitingForAnswers/waitingForCallbacks entry, with the processed_by persist write pushed
     * off onto queueOrRun (see {@link #handleDmAnswer(Msg)} - same "dispatch before persist"
     * pattern as af932867, applied to the DM lane). Genuine directed messages (no inAnswerTo) are
     * NOT processed inline; they are handed to {@link #enqueueDmForProcessing(MorphiumId, int, long)}
     * for the dedicated dispatcher thread to pick up, with a bounded-queue overflow guard.
     */
    private boolean onDmCsEvent(ChangeStreamEvent evt) {
        if (!running) {
            return false;
        }

        dmStreamAnnounced();

        try {
            if ("update".equals(evt.getOperationType())) {
                // requeue signature only (see pipeline) - no fullDocument on this event, just poll.
                requestDmPoll.incrementAndGet();
                return running;
            }

            if (!"insert".equals(evt.getOperationType())) {
                return running;
            }

            Map<String, Object> doc = evt.getFullDocument();

            if (doc == null) {
                requestDmPoll.incrementAndGet();
                return running;
            }

            Msg msg = unreadable.map(morphium, getDMCollectionName(), doc);

            if (msg == null || msg.getMsgId() == null) {
                return running;
            }

            // InMemoryDriver change streams may deliver duplicate insert events; filter them here,
            // same as the main lane's docIdsFromChangestreamSet.
            if (dmDocIdsFromChangestreamSet.contains(msg.getMsgId())) {
                return running;
            }

            dmDocIdsFromChangestreamSet.add(msg.getMsgId());

            if (dmDocIdsFromChangestreamSet.size() > 1000) {
                dmDocIdsFromChangestreamSet.clear();
            }

            if (msg.isAnswer()) {
                handleDmAnswer(msg);
            } else {
                enqueueDmForProcessing(msg.getMsgId(), msg.getPriority(), msg.getTimestamp());
            }
        } catch (Exception e) {
            log.error("Error during DM change stream event processing for '{}'", getDMCollectionName(), e);
        }

        return running;
    }

    /**
     * Answer fast path (see {@link #onDmCsEvent(ChangeStreamEvent)}, and the poll for awaited
     * answers). Delivers to a waiting caller/callback BEFORE persisting the processed_by mark; the
     * majority-acked write and the deletion run on the persist pool, neither on the receiving thread
     * nor on a listener thread (with multithreadded=false that would be the receiving thread, and
     * all listener threads may be waiting for answers). The id is claimed in dmIdsInProgress until
     * the write is done, so the dispatcher and the poll leave it alone.
     */
    private void handleDmAnswer(Msg m) {
        MorphiumId msgId = m.getMsgId();

        boolean claimed;

        synchronized (dmProcessing) {
            claimed = !dmIdsInProgress.contains(msgId) && dmIdsInProgress.add(msgId);
        }

        // a callback does not wait for the dispatcher that has the answer queued (claimCallbackFor
        // lets it fire once); everything else is left to whoever holds the claim
        if (!claimed && !waitingForCallbacks.containsKey(m.getInAnswerTo())) {
            return;
        }

        boolean handedOver = false;

        try {
            Runnable followUp = dispatchDmAnswer(m);

            if (followUp != null) {
                try {
                    persistPool.execute(() -> {
                        try {
                            followUp.run();
                        } finally {
                            if (claimed) {
                                releaseDmClaim(msgId);
                            }
                        }
                    });
                    handedOver = true;
                } catch (RejectedExecutionException e) {
                    log.debug("{}: terminated, answer {} stays unmarked", id, msgId);
                }

                return;
            }
        } finally {
            if (claimed && !handedOver) {
                releaseDmClaim(msgId);
            }
        }

        // No one is waiting (yet, or anymore - the request may have timed out). Fall back to the
        // normal dispatcher path: a re-read there re-evaluates waiters/callbacks once more and,
        // failing that, falls through to topic listener dispatch (an answer can double as a
        // regular message if a listener is registered for its topic).
        enqueueDmForProcessing(msgId, m.getPriority(), m.getTimestamp());
    }

    private void releaseDmClaim(MorphiumId msgId) {
        synchronized (dmProcessing) {
            dmIdsInProgress.remove(msgId);
        }
    }

    /** @return what is left to do after the delivery, null if nobody waits for this answer */
    private Runnable dispatchDmAnswer(Msg m) {
        if (networkRegistry != null && m.getTopic() != null && m.getTopic().equals(getStatusInfoListenerName())) {
            networkRegistry.updateFrom(m);
            return () -> checkDeleteAfterProcessingDm(m);
        }

        final Queue<Msg> answersForMessage = waitingForAnswers.get(m.getInAnswerTo());

        if (answersForMessage != null) {
            if (!m.getProcessedBy().contains(id)) {
                m.getProcessedBy().add(id);
            }

            if (!answersForMessage.contains(m)) {
                answersForMessage.add(m);
            }
        } else {
            final CallbackRequest cbr = claimCallbackFor(m);

            if (cbr == null) {
                return null;
            }

            AsyncMessageCallback cb = cbr.callback;

            if (!m.getProcessedBy().contains(id)) {
                m.getProcessedBy().add(id);
            }

            queueOrRun(() -> {
                if (running) {
                    cb.incomingMessage(m);
                }
            });
        }

        return () -> {
            persistDmProcessedByMark(m);
            checkDeleteAfterProcessingDm(m);
        };
    }

    /**
     * Bounded enqueue for the DM dispatcher. Overflow guard: if the queue already holds more than
     * 2x windowSize elements, the event is dropped and only the poll trigger is incremented - the
     * next fallback poll (window-limited, same as the main lane) will pick the backlog up instead
     * of letting an unbounded cursor backlog grow this queue forever.
     */
    private void enqueueDmForProcessing(MorphiumId messageId, int priority, long timestamp) {
        synchronized (dmProcessing) {
            if (dmIdsInProgress.contains(messageId)) {
                return;
            }

            if (dmProcessing.size() > 2L * windowSize) {
                requestDmPoll.incrementAndGet();
                return;
            }

            ProcessingQueueElement el = new ProcessingQueueElement(priority, timestamp, messageId);

            if (!dmProcessing.contains(el)) {
                dmProcessing.add(el);
                dmIdsInProgress.add(messageId);
            }
        }
    }

    /**
     * Dedicated dispatcher thread for the DM lane, started from {@link #run()}. Drains
     * {@link #dmProcessing} and re-reads/dispatches each element against the DM collection. Unlike
     * the main lane's processing loop, there is no locking/MsgLock involved - the DM collection has
     * exactly one consumer (this instance), so exclusivity is moot there.
     */
    private void dmDispatcherLoop() {
        while (dmDispatcherRunning) {
            try {
                ProcessingQueueElement prEl = dmProcessing.poll(1000, TimeUnit.MILLISECONDS);

                if (prEl == null) {
                    continue;
                }

                processDmElement(prEl);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            } catch (Throwable t) {
                if (dmDispatcherRunning) {
                    log.error("Unhandled throwable in DM dispatcher loop for '{}' — keeping thread alive",
                              getDMCollectionName(), t);
                }
            }
        }
    }

    private void stopDmDispatcher() {
        dmDispatcherRunning = false;
        Thread dispatcher = dmDispatcherThread;

        if (dispatcher != null && dispatcher != Thread.currentThread()) {
            dispatcher.interrupt();

            try {
                dispatcher.join(2000);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void processDmElement(ProcessingQueueElement prEl) {
        try {
            if (!running || morphium == null || morphium.getDriver() == null) {
                return;
            }

            var q = morphium.createQueryFor(Msg.class)
                    .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY).f("_id").eq(prEl.getId());
            q.setCollectionName(getDMCollectionName());
            Msg msg = unreadable.readOne(morphium, getDMCollectionName(), q);

            if (msg == null) {
                return;
            }

            if (msg.getProcessedBy() != null && msg.getProcessedBy().contains(id)) {
                return;
            }

            if (msg.isAnswer()) {
                if (networkRegistry != null && msg.getTopic() != null && msg.getTopic().equals(getStatusInfoListenerName())) {
                    networkRegistry.updateFrom(msg);
                    checkDeleteAfterProcessingDm(msg);
                    return;
                }

                final Queue<Msg> answersForMessage = waitingForAnswers.get(msg.getInAnswerTo());

                if (answersForMessage != null) {
                    if (!msg.getProcessedBy().contains(id)) {
                        msg.getProcessedBy().add(id);
                    }

                    if (!answersForMessage.contains(msg)) {
                        answersForMessage.add(msg);
                    }

                    persistDmProcessedByMark(msg);
                    checkDeleteAfterProcessingDm(msg);
                    return;
                }

                // this path is reached both from the fallback poll and (via
                // enqueueDmForProcessing's fallthrough) from the CS fast path finding neither
                // a waiter nor callback the first time around - same claim gate as there
                final CallbackRequest cbr = claimCallbackFor(msg);

                if (cbr != null) {
                    final Msg theMessage = msg;

                    if (!theMessage.getProcessedBy().contains(id)) {
                        theMessage.getProcessedBy().add(id);
                    }

                    queueOrRun(() -> {
                        if (running) {
                            cbr.callback.incomingMessage(theMessage);
                        }
                    });
                    persistDmProcessedByMark(theMessage);
                    checkDeleteAfterProcessingDm(msg);
                    return;
                }

                // no waiter/callback (anymore) - fall through to topic listener dispatch below,
                // same as the main lane's equivalent fallthrough.
            }

            if (!getListenerNames().containsKey(msg.getTopic())) {
                return;
            }

            processDmMessage(msg);
        } finally {
            synchronized (dmProcessing) {
                dmIdsInProgress.remove(prEl.getId());
            }
        }
    }

    /**
     * Dispatch a genuine directed message to its topic listener(s) against the DM collection.
     * Exception in a listener leaves processed_by empty so the fallback poll redelivers it (until
     * TTL expiry); {@link MessageRejectedException} triggers a DM poll and invokes its rejection
     * handler, mirroring SCM's semantics for the main lane.
     */
    private void processDmMessage(Msg msg) {
        if (msg == null || !running || morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
            return;
        }

        if (msg.getProcessedBy() != null && msg.getProcessedBy().contains(id)) {
            return;
        }

        if (listenerByName.isEmpty()) {
            return;
        }

        List<MessageListener> lst = new ArrayList<>();

        var topicListeners = listenerByName.get(msg.getTopic());

        if (topicListeners != null) {
            lst.addAll(topicListeners);
        }

        boolean wasProcessed = false;
        boolean wasRejected = false;
        List<MessageRejectedException> rejections = new ArrayList<>();

        for (MessageListener l : lst) {
            try {
                if (pauseMessages.containsKey(msg.getTopic())) {
                    requestDmPoll.incrementAndGet();
                    return;
                }

                if ((l.markAsProcessedBeforeExec() || msg.isExclusive()) && !msg.getProcessedBy().contains(id)) {
                    persistDmProcessedByMark(msg);
                    msg.getProcessedBy().add(id);
                }

                // no listener is started after terminate()
                if (!running) {
                    break;
                }

                Msg answer = l.onMessage(this, msg);
                wasProcessed = true;

                if (autoAnswer && answer == null) {
                    answer = new Msg(msg.getTopic(), "received", "");
                }

                if (answer != null) {
                    msg.sendAnswer(this, answer);
                }
            } catch (MessageRejectedException mre) {
                log.info(id + ": DM message was rejected by listener: " + mre.getMessage());
                wasRejected = true;
                rejections.add(mre);
                requestDmPoll.incrementAndGet();
            } catch (Exception e) {
                log.error(id + ": DM listener processing failed", e);
                checkDeleteAfterProcessingDm(msg);
            }
        }

        if (wasRejected) {
            for (MessageRejectedException mre : rejections) {
                if (mre.getRejectionHandler() != null) {
                    try {
                        mre.getRejectionHandler().handleRejection(this, msg);
                    } catch (Exception e) {
                        log.error("Error in DM rejection handling", e);
                    }
                } else {
                    log.error("No rejection handler defined for rejected DM message!");
                }
            }

            // processed_by stays empty (unless a prior markAsProcessedBeforeExec listener already
            // set it) so the fallback poll can redeliver.
            return;
        }

        if (wasProcessed && !msg.getProcessedBy().contains(id)) {
            persistDmProcessedByMark(msg);
            msg.getProcessedBy().add(id);
        }

        if (wasProcessed) {
            checkDeleteAfterProcessingDm(msg);
        }
    }

    /**
     * DB-only $addToSet write for the DM collection - companion to the main lane's
     * {@link #persistProcessedByMark(Msg)}, same fire-and-forget semantics (idempotent, no
     * local-contains shortcut since the caller already mutated the local list).
     */
    private void persistDmProcessedByMark(Msg msg) {
        if (msg == null || !running || morphium == null || morphium.getDriver() == null || morphium.getConfig() == null) {
            return;
        }

        Object queryId = msg.getMsgId();

        if (queryId instanceof MorphiumId) {
            queryId = new org.bson.types.ObjectId(((MorphiumId) queryId).getBytes());
        }

        String dmColl = getDMCollectionName();
        Query<Msg> idq = morphium.createQueryFor(Msg.class, dmColl);
        idq.f("_id").eq(queryId);
        UpdateMongoCommand cmd = null;

        try {
            cmd = new UpdateMongoCommand(
                            morphium.getDriver().getPrimaryConnection(getMorphium().getWriteConcernForClass(Msg.class)));
            cmd.setColl(dmColl).setDb(morphium.getDatabase());
            cmd.addUpdate(idq.toQueryObject(), Doc.of("$addToSet", Doc.of(processedByFieldName, id)),
                          null, false, false, null, null, null);
            Map<String, Object> ret = cmd.execute();
            cmd.releaseConnection();
            cmd = null;

            // legacy null-field shape surfaces as a write error on mongod (#291)
            if (ret.get("writeErrors") != null) {
                LegacyProcessedByRepair.repairNullField(morphium, dmColl, queryId, processedByFieldName, id);
            }
        } catch (MorphiumDriverException e) {
            if (LegacyProcessedByRepair.repairNullField(morphium, dmColl, queryId, processedByFieldName, id)) {
                return;
            }
            log.error("Error persisting processed_by mark for DM message " + msg.getMsgId(), e);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    /**
     * DM-collection companion to the main lane's {@link #checkDeleteAfterProcessing(Msg)}. No
     * MsgLock handling - the DM lane never locks (single consumer).
     */
    private void checkDeleteAfterProcessingDm(Msg obj) {
        if (!running || morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
            return;
        }

        if (!obj.isDeleteAfterProcessing()) {
            return;
        }

        String coll = getDMCollectionName();

        if (obj.getDeleteAfterProcessingTime() == 0) {
            morphium.delete(obj, coll);
            return;
        }

        obj.setDeleteAt(new Date(System.currentTimeMillis() + obj.getDeleteAfterProcessingTime()));
        String deleteAtField = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.deleteAt.name());
        try {
            morphium.setInEntity(obj, coll, deleteAtField, obj.getDeleteAt(), false, null);
        } catch (MorphiumDriverException e) {
            // the deleteAt mark is best effort (a MongoDB TTL index or the scheduled cleanup removes the message anyway); it must not skip the rest
            log.warn("Could not set deleteAt of a processed message: {}", e.getMessage());
        }
        long deleteDelay = Math.max(0, obj.getDeleteAfterProcessingTime()) + TimeUnit.SECONDS.toMillis(1);

        if (decouplePool != null) {
            decouplePool.schedule(() -> {
                if (!running || morphium == null || morphium.getDriver() == null) {
                    return;
                }

                try {
                    morphium.createQueryFor(Msg.class, coll)
                            .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                            .f("_id").eq(obj.getMsgId())
                            .remove();
                } catch (Exception ignored) {
                }
            }, deleteDelay, TimeUnit.MILLISECONDS);
        }
    }

    private void dmStreamAnnounced() {
        synchronized (dmStallLock) {
            dmUnannouncedPolls = 0;
        }
    }

    private void countUnannouncedDmPoll(int unannounced) {
        if (unannounced == 0 || !dmChangeStreamLive()) {
            return;
        }

        synchronized (dmStallLock) {
            long now = System.currentTimeMillis();

            if (dmUnannouncedPolls == 0) {
                dmUnannouncedSinceMs = now;
                dmStallWarned = false;
            }

            dmUnannouncedPolls++;

            if (!dmStallWarned && dmUnannouncedPolls >= DM_STALL_POLLS
                    && now - dmUnannouncedSinceMs >= 2L * settings.getMessagingFallbackPollInterval()) {
                dmStallWarned = true;
                dmStallWarnings.incrementAndGet();
                log.warn("{}: the change stream of '{}' claims to be live, but {} fallback polls in a row found direct messages it did not announce, over {}ms - they arrive by polling only",
                         id, getDMCollectionName(), dmUnannouncedPolls, now - dmUnannouncedSinceMs);
            }
        }
    }

    /**
     * DM-collection poll fallback + backlog scan, mirroring the main lane's windowed poll query
     * shape ({@link #getMessagesForProcessing()}) but simpler: no lock-collection join, no
     * exclusive/lock branching (single consumer). Called from the same decouplePool tick as the
     * main lane's fallback poll (see {@link #run()}).
     *
     * @return how many of the found messages no change stream event has announced
     */
    private int findDmMessages() {
        if (!running) {
            return 0;
        }

        try {
            var idsToIgnore = new ArrayList<MorphiumId>();

            synchronized (dmProcessing) {
                for (var p : dmProcessing) {
                    idsToIgnore.add(p.getId());
                }

                idsToIgnore.addAll(dmIdsInProgress);
            }

            List<Msg> result = unreadable.readAll(morphium, getDMCollectionName(), windowSize, excluded -> {
                Query<Msg> q = morphium.createQueryFor(Msg.class, getDMCollectionName());
                q.f(processedByFieldName + ".0").notExists();

                List<Object> ignore = new ArrayList<>(excluded);
                ignore.addAll(idsToIgnore);

                if (!ignore.isEmpty()) {
                    q.f("_id").nin(ignore);
                }

                // Same relevance filter as the main lane's poll (see getMessagesForProcessing()):
                // a DM for a topic without a registered listener is skipped in processDmElement()
                // WITHOUT a processed_by mark and would otherwise permanently occupy a slot of the
                // sorted limit(windowSize) window, starving deliverable DMs. It stays pending in the
                // DM collection instead; addListenerForTopic() bumps requestDmPoll, so a listener
                // registered later still receives it.
                Set<String> watchedTopics = new HashSet<>(listenerByName.keySet());
                watchedTopics.add(statusInfoListenerName);
                q.or(q.q().f(Msg.Fields.topic).in(watchedTopics),
                     // V5-legacy senders store the topic only in "name"
                     q.q().f("name").in(watchedTopics),
                     // Answers target waiters/callbacks, not topic listeners - but only the ones this
                     // instance actually awaits. An answer nobody awaits is dropped without a
                     // processed_by mark and would otherwise be re-fetched every tick until TTL (#348).
                     q.q().f(Msg.Fields.inAnswerTo).in(awaitedAnswerIds()));

                q.setLimit(windowSize);
                q.sort(Msg.Fields.priority, Msg.Fields.timestamp);

                return q;
            });

            // counted before anything is delivered
            int unannounced = 0;

            for (Msg m : result) {
                if (!dmDocIdsFromChangestreamSet.contains(m.getMsgId())) {
                    unannounced++;
                }
            }

            for (Msg m : result) {
                // the dispatcher may be the one that waits for this answer (#619)
                if (m.isAnswer() && waitingForAnswers.containsKey(m.getInAnswerTo())) {
                    handleDmAnswer(m);
                } else {
                    enqueueDmForProcessing(m.getMsgId(), m.getPriority(), m.getTimestamp());
                }
            }

            if (result.size() >= windowSize) {
                requestDmPoll.incrementAndGet();
            }

            return unannounced;
        } catch (Exception e) {
            if (running) {
                log.error(id + ": Error while polling DM collection", e);
            }

            return 0;
        }
    }

    /**
     * Registry-gated orphan sweep (#265). Setting name is
     * {@link MessagingSettings#isMessagingDmCleanupOrphansOnStartup()} despite running
     * periodically (on the same decouplePool tick as the fallback polls, see {@link #run()}) -
     * "OnStartup" refers to it being on by default from the first startup onward, not to a
     * one-shot execution. Drops per-recipient DM collections that are BOTH empty AND belong to
     * a participant the registry currently considers inactive. Never touches this instance's own
     * collection, and never touches a non-empty collection - an empty collection momentarily
     * belonging to a live participant between messages must keep its TTL index.
     * <p>
     * <b>Known limitation (needs operator sign-off, see final report):</b> liveness is derived
     * from {@link MessagingRegistry#isParticipantActive(String)}, which only reports a
     * participant "active" if it currently has at least one registered topic listener. A pure
     * requester (no listeners, only ever sends/awaits answers) is therefore reported inactive
     * even while alive, and its currently-empty DM collection could be swept - causing a
     * change-stream cursor disruption on that peer and loss of its TTL index until restart. This
     * is only safe in clusters where every DualChannelMessaging participant also registers at
     * least one topic listener (e.g. the built-in status-info listener, if enabled).
     */
    private void sweepOrphanDmCollections() {
        if (networkRegistry == null) {
            return;
        }

        try {
            String ownDmCollection = getDMCollectionName();
            String prefix = getCollectionName() + "_dm_";
            // Server-side filtered via a regex pattern (Morphium.listCollections(pattern) caches
            // results as CollectionInfo, which needs an @Id - see CollectionInfo#name).
            List<String> all = morphium.listCollections(java.util.regex.Pattern.quote(prefix) + ".*");

            if (all == null) {
                return;
            }

            for (String coll : all) {
                if (coll == null || coll.equals(ownDmCollection) || !coll.startsWith(prefix)) {
                    continue;
                }

                String candidateSenderId = coll.substring(prefix.length());

                if (networkRegistry.isParticipantActive(candidateSenderId)) {
                    continue; // considered alive - never touch
                }

                try {
                    long count = morphium.createQueryFor(Msg.class, coll).countAll();

                    if (count == 0) {
                        log.info("DualChannelMessaging orphan sweep: dropping empty, inactive DM collection '{}'", coll);
                        morphium.dropCollection(Msg.class, coll, null);
                    }
                } catch (Exception e) {
                    log.debug("Orphan DM sweep: error checking/dropping '{}': {}", coll, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.debug("Orphan DM collection sweep failed: {}", e.getMessage());
        }
    }

    @Override
    public synchronized void start() {
        // Announce + implementation-mismatch check BEFORE the messaging thread spins up, so
        // ImplementationCheck.THROW can abort startup with a plain exception to the caller (#280).
        participantAnnouncer = new ParticipantAnnouncer(morphium, this, settings, NAME);
        participantAnnouncer.announceAndCheck();
        // morphium.close() ends this instance and wakes callers waiting for answers (GH-624)
        morphium.addShutdownListener(this);
        super.start();
    }

    public void run() {
        setName("Msg " + id);
        // Startup phase timings: readiness stalls under parallel load (waitForReady timeouts,
        // seen only with DualChannelMessaging in CI) need to name the slow phase, not just
        // the total - logged as WARN when startup is suspiciously slow, DEBUG otherwise.
        final long t0 = System.currentTimeMillis();

        if (statusInfoListenerEnabled) {
            installStatusInfoListener();
        }

        // Register with PoppyDB for optimizations if connected
        registerWithPoppyDB();
        final long tPoppy = System.currentTimeMillis();

        // DualChannelMessaging (#265): ensure the DM collection (incl. its TTL index) exists
        // before wiring up its change stream / dispatcher. Done here (not in init()) because
        // setSenderId() can change getSenderId()/getDMCollectionName() between init() and start().
        if (!retryStartupStep("ensureDmCollectionIndices", this::ensureDmCollectionIndices)) {
            log.error("Messaging {} startup aborted (terminated while bootstrapping DM collection)", id);
            return;
        }

        final long tIndices = System.currentTimeMillis();
        log.warn("DualChannelMessaging (beta, #265) starting on queue '{}': ALL messaging "
                 + "participants on this queue must run DualChannelMessaging for DM/answer "
                 + "delivery to work - a legacy StandardMessaging node's answers to THIS "
                 + "instance's requests will time out (see class javadoc).", getCollectionName());

        runHook(beforeDmDispatcherStartHook);
        dmDispatcherRunning = true;
        dmDispatcherThread = Thread.ofPlatform().name("msg-dm-" + id).start(this::dmDispatcherLoop);

        // terminate() may have run before the two lines above and not have seen the dispatcher
        if (!running) {
            stopDmDispatcher();
            return;
        }

        if (useChangeStream) {
            log.info("Changestream init");

            if (!retryStartupStep("initChangeStreams", this::initChangeStreams)) {
                log.error("Messaging {} startup aborted (terminated while initializing change streams)", id);
                return;
            }

            final long tMainCs = System.currentTimeMillis();

            if (!retryStartupStep("initDmChangeStream", this::initDmChangeStream)) {
                log.error("Messaging {} startup aborted (terminated while initializing the DM change stream)", id);
                return;
            }

            final long tDmCs = System.currentTimeMillis();
            // Signal that messaging is now ready (change streams are initialized)
            ready = true;
            readyLatch.countDown();
            long total = tDmCs - t0;
            String timings = String.format("registerPoppy=%dms ensureIndices=%dms mainAndLockCs=%dms dmCs=%dms total=%dms",
                                           tPoppy - t0, tIndices - tPoppy, tMainCs - tIndices, tDmCs - tMainCs, total);

            if (total > 10_000) {
                log.warn("Messaging {} is now ready - SLOW startup: {}", id, timings);
            } else {
                log.info("Messaging {} is now ready ({})", id, timings);
            }
        } else {
            // No change streams, ready immediately
            ready = true;
            readyLatch.countDown();
            log.info("Messaging {} is now ready (no change streams)", id);
        }

        // always run this find in addition to changestream
        try {
            AtomicLong lastRun = new AtomicLong(System.currentTimeMillis());
            // Safety-net poll runs every messagingFallbackPollInterval regardless of stream
            // health (see the poll conditions below for why). Stream liveness - the watch loop
            // receives a server reply at least every maxTimeMS (empty batch heartbeat) - is
            // used to poll IMMEDIATELY when a stream falls silent, instead of on the timer.
            final AtomicLong lastFallbackPoll = new AtomicLong(0);
            final AtomicBoolean streamsWereLive = new AtomicBoolean(false);
            // DM-lane fallback-poll bookkeeping (mirrors the main lane's, separate state) and the
            // registry-gated orphan DM collection sweep (#265) - both run on this same tick,
            // deliberately no dedicated cron thread.
            final AtomicLong lastDmFallbackPoll = new AtomicLong(0);
            final AtomicBoolean dmStreamWasLive = new AtomicBoolean(false);
            final AtomicLong lastDmOrphanSweep = new AtomicLong(0);
            decouplePool.scheduleWithFixedDelay(() -> {

                try {
                    // Liveness-check first — see checkMainThreadAlive() for the failure mode.
                    checkMainThreadAlive();
                    // Keep the server-side topic filter in sync with the registered listeners.
                    rebuildMainCsIfFilterStale();
                    // Cleanup old message tracking entries to prevent unbounded memory growth
                    long cleanupTime = System.currentTimeMillis();
                    locallyProcessedMessageIds.entrySet().removeIf(entry ->
                            cleanupTime - entry.getValue() > MESSAGE_TRACKING_RETENTION_MS);

                    // Poll when:
                    // 1. requestPoll > 0 (lock deleted / watch re-established, messages likely available)
                    // 2. change streams disabled (always poll)
                    // 3. fallback: every messagingFallbackPollInterval - ALWAYS, even while the
                    //    streams are live: messages can (re-)appear without any matching stream
                    //    event (e.g. requeueing by clearing processedBy via a plain DB update)
                    //    and must be found before their TTL expires. Liveness only ADDS urgency:
                    //    a stream falling silent is polled immediately instead of on the timer.
                    boolean shouldFallbackPoll = false;

                    if (useChangeStream) {
                        boolean live = changeStreamsLive();
                        boolean justTurnedSuspect = streamsWereLive.getAndSet(live) && !live;
                        long now = System.currentTimeMillis();

                        if (justTurnedSuspect
                                || now - lastFallbackPoll.get() >= settings.getMessagingFallbackPollInterval()) {
                            lastFallbackPoll.set(now);
                            shouldFallbackPoll = true;
                        }
                    }

                    if (requestPoll.get() > 0 || !useChangeStream || shouldFallbackPoll) {
                        lastRun.set(System.currentTimeMillis());
                        morphium.inc(StatisticKeys.PULL);
                        StatisticValue sk = morphium.getStats().get(StatisticKeys.PULLSKIP);
                        sk.set(sk.get() + requestPoll.get());
                        requestPoll.set(0);
                        long oldestUnannounced = findMessages();
                        // Watchdog: while the poll keeps finding messages the stream never
                        // announced and no event arrives, the cursor has fallen behind — restart
                        // it. Threshold = 2 fallback intervals before declaring a stall, which
                        // avoids false positives from slow networks.
                        if (useChangeStream) {
                            if (oldestUnannounced > 0) {
                                if (unannouncedSinceMs == 0) {
                                    unannouncedSinceMs = System.currentTimeMillis();
                                }

                                restartMainCsIfStalled(2L * settings.getMessagingFallbackPollInterval());
                            } else {
                                unannouncedSinceMs = 0;
                            }
                        }
                    } else {
                        morphium.inc(StatisticKeys.SKIPPED_MSG_UPDATES);
                    }

                    // --- DM lane fallback poll (#265): same three trigger conditions as the main
                    // lane, applied to the DM collection/cursor instead. ---
                    boolean shouldDmFallbackPoll = false;

                    if (useChangeStream) {
                        boolean dmLive = dmChangeStreamLive();
                        boolean dmJustTurnedSuspect = dmStreamWasLive.getAndSet(dmLive) && !dmLive;
                        long now = System.currentTimeMillis();

                        if (dmJustTurnedSuspect
                                || now - lastDmFallbackPoll.get() >= settings.getMessagingFallbackPollInterval()) {
                            lastDmFallbackPoll.set(now);
                            shouldDmFallbackPoll = true;
                        }
                    }

                    if (requestDmPoll.get() > 0 || !useChangeStream || shouldDmFallbackPoll) {
                        // a requested poll may run just ahead of the event of what it finds
                        boolean onTimerOnly = shouldDmFallbackPoll && requestDmPoll.get() == 0;
                        requestDmPoll.set(0);
                        int unannounced = findDmMessages();

                        if (onTimerOnly) {
                            countUnannouncedDmPoll(unannounced);
                        }
                    }

                    // --- Orphan DM collection sweep (#265): registry-gated, drops dead+empty
                    // per-recipient DM collections belonging to former participants of this
                    // queue. Never touches a collection with documents in it (a live participant's
                    // collection could transiently be empty between messages - dropping it would
                    // lose its TTL index). ---
                    if (networkRegistry != null && settings.isMessagingDmCleanupOrphansOnStartup()) {
                        long now = System.currentTimeMillis();

                        if (now - lastDmOrphanSweep.get() >= settings.getMessagingRegistryUpdateInterval() * 1000L) {
                            lastDmOrphanSweep.set(now);
                            sweepOrphanDmCollections();
                        }
                    }
                } catch (Throwable e) {
                    if (running) {
                        log.error("Unhandled exception " + e.getMessage(), e);
                    } else {
                        throw e;
                    }
                }

            }, pause, pause, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException ex) {
            if (running) {
                log.error("Executor died?!?!");
            }
        }

        // Main processing thread!
        while (running) {
            try {
                var prEl = processing.poll(1000, TimeUnit.MILLISECONDS);

                if (prEl == null) {
                    continue;
                }

                // Add to idsInProgress now that we've pulled it from the queue
                // For change stream messages, this is a duplicate add (already added in callback)
                // For polled messages, this is the first time we add it
                // Using synchronized to ensure thread safety
                synchronized (processing) {
                    // queued by the poll and delivered by the change stream since (or the other way round)
                    if (directlyClaimed.contains(prEl.getId())) {
                        continue;
                    }

                    if (!idsInProgress.contains(prEl.getId())) {
                        idsInProgress.add(prEl.getId());
                        log.debug("PROCESSING: {} Added {} to idsInProgress (from queue)", id, prEl.getId());
                    } else {
                        log.debug("PROCESSING: {} Polled {} (already in idsInProgress from changestream)", id, prEl.getId());
                    }
                }

                final ProcessingQueueElement finalPrEl = prEl;
                // Distinguishes "never dequeued" from "runnable stuck in the thread pool" from
                // "runnable ran and bailed" in the decision trace (see the answer-timeout flaky:
                // an answer was queued for processing and then nothing happened for 30s).
                traceDecision(finalPrEl.getId(), null, "processing: dequeued, submitting runnable");
                Runnable r = () -> {
                    boolean wasProcessed = false;
                    Msg msg = null;
                    try {
                        traceDecision(finalPrEl.getId(), null, "processing: runnable started");

                        if (!running || morphium == null || morphium.getDriver() == null) {
                            traceDecision(finalPrEl.getId(), null, "processing: bailing - messaging not running / driver gone");
                            return;
                        }

                        // CRITICAL: Use PRIMARY read preference to avoid stale reads from replicas
                        // With NEAREST, replica lag could cause us to see old processedBy values
                        // which would cause message processing to be incorrectly skipped
                        var q = morphium.createQueryFor(Msg.class)
                                .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY).f("_id").eq(finalPrEl.getId());
                        q.setCollectionName(getCollectionName());
                        msg = unreadable.readOne(morphium, getCollectionName(), q);

                        if (msg == null) {
                            traceDecision(finalPrEl.getId(), null, "processing: reread returned null - message gone from collection");
                            return;
                        }

                        // do not process if no listener registered for this message
                        if (!msg.isAnswer() && !getListenerNames().containsKey(msg.getTopic())) {
                            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: no listener for topic '" + msg.getTopic() + "', skipped");
                            return;
                        }

                        if (!isForMe(msg)) {
                            return;
                        }

                        // Check answers
                        if (msg.isAnswer()) {
                            // the write runs here: idsInProgress keeps the id until it is done
                            Runnable followUp = tryDeliverAnswer(msg);

                            if (followUp != null) {
                                followUp.run();
                                return;
                            }

                            final CallbackRequest cbr = waitingForCallbacks.get(msg.getInAnswerTo());
                            final Msg theMessage = msg;

                            if (cbr != null) {
                                traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: answer matched async callback, delivered");
                                AsyncMessageCallback cb = cbr.callback;
                                Runnable cbRunnable = () -> {
                                    if (!running) {
                                        log.debug("Shutting down - not calling the answer callback");
                                        return;
                                    }

                                    cb.incomingMessage(theMessage);
                                };
                                // Dispatch BEFORE persisting the processed_by mark - same reasoning as
                                // the waiter path above: the callback must not wait for the write, and
                                // idsInProgress shields against redelivery until the write has landed.
                                if (!theMessage.getProcessedBy().contains(id)) {
                                    theMessage.getProcessedBy().add(id);
                                }

                                queueOrRun(cbRunnable);
                                persistProcessedByMark(theMessage);

                                if (cbr.theMessage.isExclusive()) {
                                    waitingForCallbacks.remove(msg.getInAnswerTo());
                                }

                                checkDeleteAfterProcessing(msg);
                                return;
                            }

                            // neither a waiter nor a callback: the request may have timed out
                            // already - or this is the exact silent drop the trace exists for
                            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: answer matched NO waiter/callback, falling through to topic listeners");
                        }

                        if (!getListenerNames().containsKey(msg.getTopic())) {
                            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: no listener for topic '" + msg.getTopic() + "', dropped");
                            return;
                        }

                        // really do handle message
                        if (msg.isExclusive()) {
                            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: handling exclusively (lockAndProcess)");
                            lockAndProcess(msg);
                            wasProcessed = true;
                        } else {
                            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: handling (processMessage)");
                            processMessage(msg);
                            wasProcessed = true;
                        }
                    } finally {
                        synchronized (processing) {
                            // Always remove from idsInProgress when done processing
                            // The database processed_by field handles duplicate prevention
                            idsInProgress.remove(finalPrEl.getId());
                            log.debug("PROCESSING: {} Removed {} from idsInProgress", id, finalPrEl.getId());
                        }
                    }
                };
                queueOrRun(r);
            } catch (Throwable t) {
                // Catch Throwable (not just Exception) so that an Error like OutOfMemoryError
                // does not silently kill the main messaging thread. A dead main thread leaves
                // the change stream cursor running, listeners attached, and the processing
                // queue filling up — but no one drains it, so the whole messaging instance
                // appears alive while delivering nothing. Logging here at least makes the
                // failure visible; the next allocation attempt may still re-throw, but the
                // operator can see what is happening instead of staring at a silent log.
                if (running) {
                    log.error("Unhandled throwable in messaging main loop for '{}' — keeping thread alive",
                              getCollectionName(), t);
                }
            }
        }

        if (log.isDebugEnabled()) {
            log.debug("Messaging " + id + " stopped!");
        }

        listenerByName.clear();
    }

    /** The checks a message passes before anything of this instance gets it. */
    private boolean isForMe(Msg msg) {
        // Never receive messages sent by myself by default.
        // sendMessageToSelf() uses sender="self" and explicit recipient, so it still works.
        if (msg.getSender() != null && msg.getSender().equals(id)) {
            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: sent by myself (sender==me), skipped");
            return false;
        }

        // exclusive message already processed
        if (msg.isExclusive() && msg.getProcessedBy() != null && msg.getProcessedBy().size() != 0) {
            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: exclusive already processed by " + msg.getProcessedBy() + ", skipped");
            return false;
        }

        // I did already process this message
        if (msg.getProcessedBy() != null && msg.getProcessedBy().contains(id)) {
            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: already processed by me, skipped");
            return false;
        }

        // recipient specified, but i am not it
        if (msg.getRecipients() != null && !msg.getRecipients().contains(id)) {
            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: not a recipient (recipients=" + msg.getRecipients() + "), skipped");
            return false;
        }

        return true;
    }

    /**
     * Hands an answer to the caller waiting for it in sendAndAwait* (status answers: to the registry).
     * The processed_by mark is not written here, because that write is majority-acked on MongoDB and
     * neither the waiter nor a receiving thread must pay for it.
     *
     * @return null if nobody waits for it or it is not for this instance, else what is left to do
     */
    private Runnable tryDeliverAnswer(Msg msg) {
        if (!msg.isAnswer() || !isForMe(msg)) {
            return null;
        }

        if (networkRegistry != null && msg.getTopic() != null && msg.getTopic().equals(getStatusInfoListenerName())) {
            networkRegistry.updateFrom(msg);
            return () -> checkDeleteAfterProcessing(msg);
        }

        final Queue<Msg> answersForMessage = waitingForAnswers.get(msg.getInAnswerTo());

        if (answersForMessage == null) {
            return null;
        }

        traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: answer matched waiting request, delivered");

        // marked first, so the delivered answer carries consistent metadata
        if (!msg.getProcessedBy().contains(id)) {
            msg.getProcessedBy().add(id);
        }

        if (!answersForMessage.contains(msg)) {
            answersForMessage.add(msg);
        }

        // an answer that reached its waiter never goes to a topic listener, also if it is seen again
        locallyProcessedMessageIds.put(msg.getMsgId(), System.currentTimeMillis());

        return () -> {
            persistProcessedByMark(msg);
            checkDeleteAfterProcessing(msg);
        };
    }

    /**
     * An awaited answer is delivered by the thread that received it: the listener threads may all be
     * waiting for one, and with multithreadded=false the messaging thread is the one waiting (#619).
     *
     * @return false if it was not delivered and has to go the usual way
     */
    private boolean deliverAwaitedAnswer(MorphiumId msgId, Supplier<Msg> message) {
        synchronized (processing) {
            if (idsInProgress.contains(msgId)) {
                return false;
            }

            directlyClaimed.add(msgId);
            idsInProgress.add(msgId);
        }

        boolean handedOver = false;

        try {
            Msg msg = message.get();
            Runnable followUp = msg == null ? null : tryDeliverAnswer(msg);

            if (followUp == null) {
                return false;
            }

            synchronized (processing) {
                processing.removeIf(el -> msgId.equals(el.getId()));
            }

            try {
                persistPool.execute(() -> {
                    try {
                        followUp.run();
                    } finally {
                        releaseClaim(msgId);
                    }
                });
                handedOver = true;
            } catch (RejectedExecutionException e) {
                log.debug("{}: terminated, answer {} stays unmarked", id, msgId);
            }

            return true;
        } catch (RuntimeException e) {
            // the usual way reads it again and reports a document that cannot be read
            log.debug("{}: could not deliver answer {} directly ({})", id, msgId, e.getClass().getName());
            return false;
        } finally {
            if (!handedOver) {
                releaseClaim(msgId);
            }
        }
    }

    private void releaseClaim(MorphiumId msgId) {
        synchronized (processing) {
            idsInProgress.remove(msgId);
            directlyClaimed.remove(msgId);
        }
    }

    /** the message of a change stream document, with its lifecycle callbacks */
    private Msg fromDocument(Map<String, Object> doc) {
        Msg msg = morphium.getMapper().deserialize(Msg.class, doc);

        if (msg != null) {
            morphium.firePostLoadEvent(msg);
        }

        return msg;
    }

    /** PRIMARY: replica lag would show an old processed_by */
    private Msg readMessage(MorphiumId msgId) {
        var q = morphium.createQueryFor(Msg.class)
                .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY).f("_id").eq(msgId);
        q.setCollectionName(getCollectionName());
        return unreadable.readOne(morphium, getCollectionName(), q);
    }

    @Override
    public int getAsyncMessagesPending() {
        return waitingForCallbacks.size();
    }

    private void checkDeleteAfterProcessing(Msg obj) {
        if (!running || morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
            return;
        }

        if (obj.isDeleteAfterProcessing()) {
            if (obj.getDeleteAfterProcessingTime() == 0) {
                morphium.delete(obj, getCollectionName());
            } else {
                obj.setDeleteAt(new Date(System.currentTimeMillis() + obj.getDeleteAfterProcessingTime()));
                String deleteAtField = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.deleteAt.name());
                try {
                    morphium.setInEntity(obj, getCollectionName(), deleteAtField, obj.getDeleteAt(), false, null);
                } catch (MorphiumDriverException e) {
                    // the deleteAt mark is best effort (a MongoDB TTL index or the scheduled cleanup removes the message anyway); it must not skip the rest
                    log.warn("Could not set deleteAt of a processed message: {}", e.getMessage());
                }

                // MongoDB TTL cleanup is not instantaneous (monitor runs periodically); schedule best-effort cleanup.
                long deleteDelay = Math.max(0, obj.getDeleteAfterProcessingTime()) + TimeUnit.SECONDS.toMillis(1);
                if (decouplePool != null) {
                    decouplePool.schedule(() -> {
                        if (!running || morphium == null || morphium.getDriver() == null) {
                            return;
                        }

                        try {
                            morphium.createQueryFor(Msg.class, getCollectionName())
                                    .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                                    .f("_id").eq(obj.getMsgId())
                                    .remove();
                        } catch (Exception ignored) {
                        }
                    }, deleteDelay, TimeUnit.MILLISECONDS);
                }

                if (obj.isExclusive()) {
                    morphium.createQueryFor(MsgLock.class, getLockCollectionName()).f("_id").eq(obj.getMsgId())
                            .setRaiseOnWriteErrors(false) // best effort: the scheduled cleanup below removes the lock anyway
                            .set(MsgLock.Fields.deleteAt, obj.getDeleteAt());

                    if (decouplePool != null) {
                        decouplePool.schedule(() -> {
                            if (!running || morphium == null || morphium.getDriver() == null) {
                                return;
                            }

                            try {
                                morphium.createQueryFor(MsgLock.class, getLockCollectionName())
                                        .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                                        .f("_id").eq(obj.getMsgId())
                                        .remove();
                            } catch (Exception ignored) {
                            }
                        }, deleteDelay, TimeUnit.MILLISECONDS);
                    }
                }
            }
        }
    }

    /**
     * pause processing for certain messages
     *
     * @param name
     */
    @Override
    public void pauseTopicProcessing(String name) {
        // log.debug("PAusing processing for "+name);
        pauseMessages.putIfAbsent(name, System.currentTimeMillis());
    }

    @Override
    public List<String> getPausedTopics() {
        return new ArrayList<>(pauseMessages.keySet());
    }

    /**
     * unpause processing
     *
     * @param name
     * @return duration or null
     */
    @SuppressWarnings("CommentedOutCode")
    @Override
    public Long unpauseTopicProcessing(String name) {
        if (!pauseMessages.containsKey(name)) {
            return 0L;
        }

        Long ret = pauseMessages.remove(name);

        if (ret != null) {
            ret = System.currentTimeMillis() - ret;
        }

        requestPoll.incrementAndGet();
        return ret;
    }

    /**
     * Ids of the requests this instance is currently awaiting an answer for - by queue
     * (sendAndAwaitFirstAnswer / sendAndAwaitAnswers) or by callback (sendAndAwaitAsync). Used to
     * restrict the poll to answers that can actually be consumed here; both registrations happen
     * before the request is sent, so an answer can never arrive ahead of its entry.
     */
    private Set<MorphiumId> awaitedAnswerIds() {
        Set<MorphiumId> awaited = new HashSet<>(waitingForAnswers.keySet());
        awaited.addAll(waitingForCallbacks.keySet());

        // The set goes into the poll query as an $in list, twice (q1 and q2), on every tick.
        // waitingForAnswers is bounded by blocking threads, but waitingForCallbacks grows with
        // sendAndAwaitAsync rate times timeout - entries only leave when their timeout fires.
        // Far from the BSON limit at this size, but a set this large means callbacks are being
        // registered faster than they are consumed, which is worth knowing about.
        if (awaited.size() >= AWAITED_ANSWERS_WARN_THRESHOLD) {
            long now = System.currentTimeMillis();
            long last = lastAwaitedAnswersWarnMs;

            if (now - last > 60000) {
                lastAwaitedAnswersWarnMs = now;
                log.warn("{}: awaiting {} answers ({} by queue, {} by callback) - every poll ships "
                         + "them as an $in list; check for callbacks that are registered but never answered",
                         id, awaited.size(), waitingForAnswers.size(), waitingForCallbacks.size());
            }
        }

        return awaited;
    }

    private List<ProcessingQueueElement> getMessagesForProcessing() {
        if (!running) {
            return new ArrayList<>();
        }

        // Check if morphium is still valid (not closed)
        if (morphium.getDriver() == null) {
            log.debug(id + ": Morphium driver is null, messaging system is shutting down");
            running = false;  // Stop the messaging loop
            return new ArrayList<>();
        }

        FindCommand fnd = null;

        try {
            Query<Msg> q = morphium.createQueryFor(Msg.class, getCollectionName());

            if (listenerByName.isEmpty()) {
                // No listeners - only answers this instance awaits can be consumed. Same fix as
                // SingleCollectionMessaging's answers-only branch (see the comment there): this
                // must build real ProcessingQueueElements instead of returning idList(), whose
                // unbounded generic smuggled raw MorphiumIds into the typed list and killed
                // every poll with a ClassCastException once a result arrived.
                Query<Msg> answersOnly = q.q().f(Msg.Fields.sender).ne(id).f(processedByFieldName).ne(id)
                                          .f(Msg.Fields.inAnswerTo).in(awaitedAnswerIds());
                List<Object> unreadableAnswers = unreadable.excludedIds(getCollectionName());

                if (!unreadableAnswers.isEmpty()) {
                    answersOnly.f("_id").nin(unreadableAnswers);
                }

                // same (priority, timestamp) order as the main branch: with more awaited answers
                // than window slots, the oldest/most urgent ones go first instead of an
                // arbitrary selection
                answersOnly.sort(Msg.Fields.priority, Msg.Fields.timestamp);
                fnd = new FindCommand(
                                morphium.getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(Msg.class)));
                fnd.setDb(morphium.getDatabase());
                fnd.setFilter(answersOnly.toQueryObject());
                fnd.setProjection(Doc.of("_id", 1, "priority", 1, "timestamp", 1, inAnswerToFieldName, 1));
                fnd.setLimit(windowSize);
                fnd.setSort(answersOnly.getSort());
                fnd.setColl(getCollectionName());
                var answerResult = fnd.execute();
                // to make it work with SingleMongoConnection!
                fnd.releaseConnection();
                fnd = null;
                return toQueueElements(getCollectionName(), answerResult);
            }

            // Skip messages already being processed locally
            // No need to query lock collection - lockMessage() handles already-locked cases atomically
            var idsToIgnore = new ArrayList<Object>(unreadable.excludedIds(getCollectionName()));

            synchronized (processing) {
                for (var p : processing) {
                    idsToIgnore.add(p.getId());
                }

                idsToIgnore.addAll(idsInProgress);

                // Debug logging for InMemoryDriver
                // if (morphium.getDriver().getName().contains("InMem")) {
                // log.info("POLLING DEBUG {}: processing.size={}, idsInProgress.size={}, idsToIgnore.size={}",
                // id, processing.size(), idsInProgress.size(), idsToIgnore.size());
                // }
            }

            // q1: Exclusive messages, not locked yet, not processed yet
            var q1 = q.q().f(Msg.Fields.exclusive).eq(true).f(processedByFieldName + ".0").notExists();
            // q2: non-exclusive messages, cannot be locked, not processed by me yet
            var q2 = q.q().f(Msg.Fields.exclusive).ne(true).f(processedByFieldName).ne(id);
            // Relevance filter - same rationale as SingleCollectionMessaging.getMessagesForProcessing():
            // messages for topics without a registered listener are skipped in processing WITHOUT a
            // processed_by mark (so a listener registered later still gets them), but pre-filter they
            // re-entered every poll and - being older than new arrivals - permanently occupied slots
            // of the (priority, timestamp)-sorted limit(windowSize) window, starving deliverable
            // messages until TTL expiry. Excluding them from the poll query keeps them pending
            // without blocking the window; addListenerForTopic() bumps the poll triggers, so the
            // first poll after a late registration delivers the backlog.
            Set<String> watchedTopics = new HashSet<>(listenerByName.keySet());
            // the status-info topic stays pollable regardless of listener registration state (#283)
            watchedTopics.add(statusInfoListenerName);
            List<Query<Msg>> relevance = List.of(
                q.q().f(Msg.Fields.topic).in(watchedTopics),
                // V5-legacy senders store the topic only in "name"
                q.q().f("name").in(watchedTopics),
                // Answers target waiters/callbacks, not topic listeners - but only the ones this
                // instance actually awaits; see the DM branch above and #348.
                q.q().f(Msg.Fields.inAnswerTo).in(awaitedAnswerIds()));
            q1.or(relevance);
            q2.or(relevance);
            q.f("_id").nin(idsToIgnore);
            q.f(Msg.Fields.sender).ne(id);  // Don't receive messages sent by myself
            q.f(Msg.Fields.recipients).in(Arrays.asList(null, id));
            Set<String> pausedMessagesKeys = pauseMessages.keySet();

            if (!pauseMessages.isEmpty()) {
                // V5/V6 compatibility: check both 'topic' and 'name' fields
                q.f(Msg.Fields.topic).nin(pausedMessagesKeys);
                q.f("name").nin(pausedMessagesKeys);
            }

            q.or(q1, q2);
            // not searching for paused messages
            // Only handle messages we have listener for - not working, because of
            // answers...
            q.setLimit(windowSize);
            q.sort(Msg.Fields.priority, Msg.Fields.timestamp);
            // just trigger unprocessed messages for Changestream...
            int ws = windowSize;
            // get IDs of messages to process
            fnd = new FindCommand(
                            morphium.getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(Msg.class)));
            fnd.setDb(morphium.getDatabase());
            fnd.setFilter(q.toQueryObject());
            fnd.setProjection(Doc.of("_id", 1, "priority", 1, "timestamp", 1, inAnswerToFieldName, 1));
            fnd.setLimit(ws);
            fnd.setBatchSize(q.getBatchSize());
            fnd.setSort(q.getSort());
            fnd.setSkip(q.getSkip());
            fnd.setColl(getCollectionName());
            var result = fnd.execute();
            // to make it work with SingleMongoConnection!
            fnd.releaseConnection();
            fnd = null;
            List<ProcessingQueueElement> queueElements = toQueueElements(getCollectionName(), result);

            // Optimization: Avoid expensive countAll() on every poll
            // If we got exactly windowSize results, there might be more messages
            // If we got fewer, no need to poll again immediately
            if (result.size() >= ws) {
                // Got full batch - likely more messages pending
                requestPoll.incrementAndGet();
            }

            // Debug logging for InMemoryDriver (skip expensive count in production)
            // if (log.isDebugEnabled() && morphium.getDriver().getName().contains("InMem")) {
            // long totalCount = q.countAll();
            // log.debug("POLLING RESULT {}: found {} messages, total in DB={}, idsToIgnore.size={}",
            //           id, queueElements.size(), totalCount, idsToIgnore.size());
            // }

            return queueElements;
        } catch (Exception e) {
            if (running) {
                log.error(id + ": Error while processing", e);
            }

            return null;
        } finally {
            if (fnd != null) {
                fnd.releaseConnection();
            }
        }
    }

    /**
     * Maps a projected poll result (_id, priority, timestamp) onto queue elements - shared by
     * the answers-only and the main poll branch so their element construction cannot drift.
     * Number-tolerant - same fix as SingleCollectionMessaging's poll path (see the comment
     * there): a hard (Integer) cast dies on int64 fields and kills every poll, which is the
     * backlog-recovery path after a failover.
     */
    private List<ProcessingQueueElement> toQueueElements(String collection, List<Map<String, Object>> result) {
        List<ProcessingQueueElement> queueElements = new ArrayList<>();

        for (Map<String, Object> el : result) {
            // what the full read refuses is reported there; here it must only not fail the poll for all the others
            if (!(el.get("_id") instanceof MorphiumId msgId)) {
                unreadable.report(collection, el.get("_id"), new IllegalArgumentException("The _id of a message is an ObjectId"));
                continue;
            }

            int priority = el.get("priority") instanceof Number n ? n.intValue() : 100;
            long timestamp = el.get("timestamp") instanceof Number n ? n.longValue() : System.currentTimeMillis();
            queueElements.add(new ProcessingQueueElement(priority, timestamp, msgId)
                              .setInAnswerTo(AnswerPersistPool.requestId(el.get(inAnswerToFieldName))));
        }

        return queueElements;
    }

    public void triggerCheck() {
        // log.debug("Triggercheck called");
        requestPoll.incrementAndGet();
    }

    /**
     * @return timestamp of the oldest message the main change stream still owes us - i.e. one that
     * was inserted AFTER the last event we received - or 0 if there is no such message. The change
     * stream watchdog uses it as its stall evidence: a message that predates the last event was
     * announced by the stream, so it lingering in the collection means nobody processed it, not
     * that the cursor fell behind (#346).
     */
    private long findMessages() {
        if (!running) {
            return 0;
        }

        // log.debug("getting messages...");
        List<ProcessingQueueElement> messages = getMessagesForProcessing();

        if (messages == null) {
            return 0;
        }

        if (messages.size() == 0) {
            return 0;
        }

        // Snapshot once: a concurrent event must not make part of this batch look announced and
        // the rest overdue.
        //
        // CLOCK ASSUMPTION - this compares two different clocks: Msg.timestamp is stamped by the
        // SENDER in preStore(), lastCsEventMs by the RECEIVER when the event arrives. The margin
        // is not the stall threshold but the change stream delivery latency, i.e. milliseconds.
        // With a sender clock running ahead by more than that, a correctly announced message
        // reads as unannounced, and a lingering one can produce the very false restarts #346
        // removed - bounded, though: each restart re-stamps lastCsEventMs to now, so a drift of
        // D costs on the order of D/threshold restarts per linger episode rather than a storm.
        // A sender clock running behind only delays detection. Fine under NTP, not after a VM
        // suspend or on an unsynchronised host. A clock-free formulation would track the ids the
        // stream actually delivered instead of timestamps.
        long csMark = lastCsEventMs;
        long oldestUnannounced = 0;

        for (ProcessingQueueElement el : messages) {
            if (el.getTimestamp() > csMark && (oldestUnannounced == 0 || el.getTimestamp() < oldestUnannounced)) {
                oldestUnannounced = el.getTimestamp();
            }

            if (el.getInAnswerTo() != null && waitingForAnswers.containsKey(el.getInAnswerTo())
                    && deliverAwaitedAnswer(el.getId(), () -> readMessage(el.getId()))) {
                continue;
            }

            synchronized (processing) {
                if (!processing.contains(el) && !idsInProgress.contains(el.getId())) {
                    processing.add(el);
                    // NOTE: We do NOT add to idsInProgress here
                    // It will be added when the processing thread pulls it from the queue
                    // This prevents messages from getting stuck in idsInProgress if never processed
                    traceDecision(el.getId(), null, "poll: queued for processing");
                } else {
                    traceDecision(el.getId(), null, "poll: skipped (already queued or in progress)");
                }
            }
        }
        return oldestUnannounced;
    }

    @SuppressWarnings("CommentedOutCode")
    private void lockAndProcess(Msg obj) {
        if (lockMessage(obj, id, obj.getDeleteAt())) {
            // Messages can be queued for processing before the exclusive lock exists.
            // If another instance already processed and unlocked, a stale queued message
            // could otherwise be processed again. Re-fetch to ensure processed_by state is current.
            // CRITICAL: Use PRIMARY read preference to avoid reading stale data from secondary replicas
            Msg fresh = null;
            try {
                fresh = morphium.createQueryFor(Msg.class, getCollectionName())
                        .setReadPreferenceLevel(de.caluga.morphium.annotations.ReadPreferenceLevel.PRIMARY)
                        .f("_id").eq(obj.getMsgId())
                        .get();
            } catch (Exception ignored) {
            }

            if (fresh == null) {
                // Message was deleted - release lock for cleanup
                unlockForRetry(obj);
                return;
            }

            if (fresh.getProcessedBy() != null && !fresh.getProcessedBy().isEmpty()) {
                // Already processed by someone else - release our lock
                unlockForRetry(fresh);
                return;
            }

            processMessage(fresh);
        }
    }

    public MsgLock getLock(Msg m) {
        return morphium.findById(MsgLock.class, m.getMsgId(), getLockCollectionName());
    }

    @Override
    public String getLockCollectionName() {
        if (lockCollectionName == null) {
            lockCollectionName = getCollectionName() + "_lck";
        }

        return lockCollectionName;
    }

    public boolean lockMessage(Msg m, String lockId) {
        return lockMessage(m, lockId, null);
    }

    public boolean lockMessage(Msg m, String lockId, Date delAt) {
        long start = System.currentTimeMillis();
        MsgLock lck = new MsgLock(m);
        lck.setLockId(lockId);

        if (delAt != null) {
            lck.setDeleteAt(delAt);
        } else if (m.isTimingOut() && m.getTtl() > 0) {
            // Message has TTL → lock expires after TTL * 2
            lck.setDeleteAt(new Date(System.currentTimeMillis() + m.getTtl() * 2));
        } else {
            // Message has no timeout → lock should also not expire quickly
            // Use 7 days as fallback to prevent stuck locks if job crashes
            lck.setDeleteAt(new Date(System.currentTimeMillis() + 7 * 24 * 60 * 60 * 1000L));
        }

        InsertMongoCommand cmd = null;

        try {
            cmd = new InsertMongoCommand(
                            morphium.getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(MsgLock.class)));
            cmd.setColl(getLockCollectionName()).setDb(morphium.getDatabase())
               .setDocuments(List.of(morphium.getMapper().serialize(lck)));
            cmd.execute();
            return true;
        } catch (Exception e) {
            return false;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    private void processMessage(Msg msg) {
        if (msg == null) {
            return;
        }

        if (morphium == null || morphium.getConfig() == null || morphium.getDriver() == null) {
            return;
        }

        if (!running) {
            // terminate() ran after the lock was taken: only give it back
            unlockForRetry(msg);
            return;
        }

        // Per-instance dedup (broadcasts must not be delivered twice to same instance).
        // If a listener rejects a message, remove the local mark to allow retry.
        boolean locallyMarked = false;
        if (!msg.isExclusive()) {
            locallyMarked = locallyProcessedMessageIds.putIfAbsent(msg.getMsgId(), System.currentTimeMillis()) == null;
            if (!locallyMarked) {
                return;
            }
        }

        // outdated message
        if (msg.isTimingOut() && msg.getTtl() < System.currentTimeMillis() - msg.getTimestamp()) {
            // Delete outdated msg!
            log.debug(getSenderId() + ": Found outdated message - deleting it!");
            morphium.delete(msg, getCollectionName());
            unlockForRetry(msg);
            return;
        }

        if (msg.isExclusive() && msg.getProcessedBy().size() > 0) {
            // Already processed by someone else - they have the lock, not us
            return;
        }

        boolean alreadyUpdatedProcessedBy = false;
        // Duplicate execution is prevented by queue/idsInProgress deduplication and the processed_by checks.
        // Avoid extra database roundtrips here (especially for InMemoryDriver), as they severely impact throughput.
        if (msg.getProcessedBy().contains(id)) {
            // We already processed this message
            return;
        }

        if (listenerByName.isEmpty()) {
            // message cannot be processed, as no listener is defined and message is no
            // answer.
            // if (log.isDebugEnabled()) {
            //     log.debug("Not further processing - no listener for non answer message");
            // }

            // removeProcessingFor(msg);
            unlockForRetry(msg);
            // Allow retry if listener is added later
            if (locallyMarked) {
                locallyProcessedMessageIds.remove(msg.getMsgId());
            }
            // log.info("not processing");
            return;
        }

        // Runnable r = ()->{
        boolean wasProcessed = false;
        boolean wasRejected = false;
        boolean markedForExclusiveOnly = false;
        List<MessageRejectedException> rejections = new ArrayList<>();
        List<MessageListener> lst = new ArrayList<>();

        var topicListeners = listenerByName.get(msg.getTopic());

        if (topicListeners != null) {
            lst.addAll(topicListeners);
        }

        for (MessageListener l : lst) {
            try {
                // no listener is started after terminate()
                if (!running) {
                    break;
                }

                if (pauseMessages.containsKey(msg.getTopic())) {
                    // paused - do not process, release lock for retry later
                    // log.warn("Received paused message?!?!? "+msg1.getMsgId());
                    // processing.remove(msg.getMsgId());
                    // removeProcessingFor(msg);
                    wasProcessed = false;
                    unlockForRetry(msg);
                    // Allow retry when topic is unpaused
                    if (locallyMarked) {
                        locallyProcessedMessageIds.remove(msg.getMsgId());
                    }
                    break;
                }

                // Exclusive messages must set processed_by BEFORE onMessage: exactly-once must not
                // rely on the MsgLock alone. If the lock is lost mid-processing (TTL, cleanup, failover)
                // and the message is re-fetched via the poll path, a second instance would re-lock,
                // see an empty processed_by and process again.
                if ((l.markAsProcessedBeforeExec() || msg.isExclusive()) && !alreadyUpdatedProcessedBy) {
                    boolean updated = updateProcessedBy(msg);
                    if (!updated) {
                        if (!running) {
                            break;
                        }

                        // processed_by update failed - don't call listener, allow retry
                        log.error("Failed to update processed_by before exec for message {} - allowing retry", msg.getMsgId());
                        if (locallyMarked) {
                            locallyProcessedMessageIds.remove(msg.getMsgId());
                        }
                        return;
                    }
                    alreadyUpdatedProcessedBy = true;
                    markedForExclusiveOnly = !l.markAsProcessedBeforeExec();
                }

                // terminate() may have run during the write above
                if (!running) {
                    break;
                }

                // Call listener
                Msg answer = l.onMessage(DualChannelMessaging.this, msg);
                wasProcessed = true;

                if (autoAnswer && answer == null) {
                    answer = new Msg(msg.getTopic(), "received", "");
                }

                if (answer != null) {
                    msg.sendAnswer(DualChannelMessaging.this, answer);

                    if (answer.getRecipients() == null) {
                        log.warn("Recipient of answer is null?!?!");
                    }
                }
            } catch (MessageRejectedException mre) {
                // if (log.isDebugEnabled()){
                // log.info("Message was rejected by listener", mre);
                // } else {
                log.info(id + ": Message was rejected by listener: " + mre.getMessage());
                // }
                wasRejected = true;
                rejections.add(mre);
                requestPoll.incrementAndGet();

                // rollback the pre-exec mark that was only set because the message is exclusive,
                // otherwise the message could never be retried
                if (markedForExclusiveOnly) {
                    removeProcessedBy(msg);
                    alreadyUpdatedProcessedBy = false;
                    markedForExclusiveOnly = false;
                }
            } catch (Exception e) {
                log.error(id + ": listener Processing failed", e);

                // same rollback as for rejections - keep retry semantics for exclusive messages
                if (markedForExclusiveOnly) {
                    removeProcessedBy(msg);
                    alreadyUpdatedProcessedBy = false;
                    markedForExclusiveOnly = false;
                }
                checkDeleteAfterProcessing(msg);
            }
        }

        // }

        if (!running && !wasProcessed && !wasRejected) {
            // terminated before a listener was started: give the message back
            if (alreadyUpdatedProcessedBy) {
                removeProcessedBy(msg);
            }

            if (locallyMarked) {
                locallyProcessedMessageIds.remove(msg.getMsgId());
            }

            unlockForRetry(msg);
            return;
        }

        if (wasRejected) {
            if (locallyMarked) {
                locallyProcessedMessageIds.remove(msg.getMsgId());
            }
            for (MessageRejectedException mre : rejections) {
                if (mre.getRejectionHandler() != null) {
                    try {
                        mre.getRejectionHandler().handleRejection(this, msg);
                    } catch (Exception e) {
                        log.error("Error in rejection handling", e);
                    }
                } else {
                    log.error("No rejection  handler defined!!!");
                }
            }
        }

        if (wasProcessed && !msg.getProcessedBy().contains(id) && !alreadyUpdatedProcessedBy) {
            boolean updated = updateProcessedBy(msg);
            if (!updated) {
                // CRITICAL: Don't release lock if processed_by update failed
                // This prevents another receiver from processing the message again
                // The lock will expire via TTL and the message will be retried
                log.error("Failed to update processed_by for message {} - keeping lock to prevent duplicate", msg.getMsgId());
                return;
            }
        }

        if (!wasRejected && wasProcessed) {
            checkDeleteAfterProcessing(msg);
        }

        unlockIfExclusive(msg);
    }

    /**
     * Release lock for exclusive message to allow retry by another instance.
     * Use this when message was NOT successfully processed (outdated, no listeners, paused, etc.)
     */
    private void unlockForRetry(Msg msg) {
        if (msg.isExclusive()) {
            deleteLock(msg.getMsgId());
        }
    }

    /**
     * Called after successful exclusive message processing.
     * Delete the lock after processing is complete.
     * This is safe because processed_by has already been updated before this is called,
     * so even if another instance reads the message before the lock is deleted,
     * they'll see our ID in processed_by and skip re-processing.
     */
    private void unlockIfExclusive(Msg msg) {
        if (msg.isExclusive()) {
            deleteLock(msg.getMsgId());
        }
    }

    private void deleteLock(MorphiumId msgId) {
        morphium.createQueryFor(MsgLock.class).setCollectionName(getLockCollectionName()).f("_id").eq(msgId)
                .f("lock_id").eq(id).remove();
    }


    private boolean updateProcessedBy(Msg msg) {
        if (msg == null) {
            return false;
        }

        if (!running || morphium == null || morphium.getDriver() == null || morphium.getConfig() == null) {
            return false;
        }

        if (msg.getProcessedBy().contains(id)) {
            return true; // Already processed
        }

        Object queryId = msg.getMsgId();
        if (queryId instanceof MorphiumId) {
            queryId = new org.bson.types.ObjectId(((MorphiumId) queryId).getBytes());
        }
        Query<Msg> idq = morphium.createQueryFor(Msg.class, getCollectionName());
        idq.f("_id").eq(queryId);
        // Don't modify local copy until database update succeeds
        Map<String, Object> qobj = idq.toQueryObject();
        Map<String, Object> set = Doc.of(processedByFieldName, id);
        Map<String, Object> update = Doc.of("$addToSet", set);
        UpdateMongoCommand cmd = null;

        try {
            cmd = new UpdateMongoCommand(
                            morphium.getDriver().getPrimaryConnection(getMorphium().getWriteConcernForClass(Msg.class)));
            cmd.setColl(getCollectionName()).setDb(morphium.getDatabase());
            cmd.addUpdate(qobj, update, null, false, false, null, null, null);
            Map<String, Object> ret = cmd.execute();
            cmd.releaseConnection();
            cmd = null;

            // log.debug("Updating processed by for "+id+" on message "+msg.getMsgId());
            if (ret.get("nModified") == null && ret.get("modified") == null
                    || Integer.valueOf(0).equals(ret.get("nModified"))) {
                if (!running || morphium.getDriver() == null) {
                    return false;
                }

                try {
                    if (morphium.reread(msg, getCollectionName()) != null) {
                        if (!msg.getProcessedBy().contains(id)) {
                            // Legacy/foreign document with an explicit processed_by: null - the
                            // $addToSet was rejected by mongod as a write error (#291).
                            if (LegacyProcessedByRepair.repairNullField(morphium, getCollectionName(),
                                    queryId, processedByFieldName, id)) {
                                msg.getProcessedBy().add(id);
                                return true;
                            }
                            log.warn(id + ": Could not update processed_by in msg " + msg.getMsgId());
                            log.warn(id + ": " + Utils.toJsonString(ret));
                            log.warn(id + ": msg: " + msg.toString());
                            return false; // Update failed
                        }

                        // } else {
                        // log.debug("message deleted by someone else!!!");
                    }
                } catch (RuntimeException rte) {
                    // Can happen during shutdown when Morphium/driver is already closed
                    return false;
                }
                return true; // Already in processed_by (someone else updated it)
            } else {
                // Database update succeeded, now update local copy
                msg.getProcessedBy().add(id);
                return true;
            }
        } catch (MorphiumDriverException e) {
            // The InMemoryDriver surfaces the $addToSet-on-null rejection as an exception
            // rather than a write error - same legacy-document case, same repair (#291).
            if (LegacyProcessedByRepair.repairNullField(morphium, getCollectionName(),
                    queryId, processedByFieldName, id)) {
                msg.getProcessedBy().add(id);
                return true;
            }
            log.error("Error updating processed by - this might lead to duplicate execution!", e);
            return false;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    /**
     * DB-only companion to updateProcessedBy for the answer fast path: the local Msg object has
     * already been marked (so the delivered answer carries consistent metadata) and only the
     * $addToSet write remains. Deliberately no local-contains shortcut - the local list was just
     * mutated, the write must still be attempted. nModified=0 means someone else marked the
     * message or it was already deleted (deleteAfterProcessing race); both are fine for answers,
     * $addToSet is idempotent either way.
     */
    private void persistProcessedByMark(Msg msg) {
        if (msg == null || !running || morphium == null || morphium.getDriver() == null || morphium.getConfig() == null) {
            return;
        }

        Object queryId = msg.getMsgId();
        if (queryId instanceof MorphiumId) {
            queryId = new org.bson.types.ObjectId(((MorphiumId) queryId).getBytes());
        }
        Query<Msg> idq = morphium.createQueryFor(Msg.class, getCollectionName());
        idq.f("_id").eq(queryId);
        UpdateMongoCommand cmd = null;

        try {
            cmd = new UpdateMongoCommand(
                            morphium.getDriver().getPrimaryConnection(getMorphium().getWriteConcernForClass(Msg.class)));
            cmd.setColl(getCollectionName()).setDb(morphium.getDatabase());
            cmd.addUpdate(idq.toQueryObject(), Doc.of("$addToSet", Doc.of(processedByFieldName, id)),
                          null, false, false, null, null, null);
            Map<String, Object> ret = cmd.execute();
            cmd.releaseConnection();
            cmd = null;

            // nModified=0 with a write error present means the legacy null-field shape (#291),
            // not the benign already-marked/already-deleted cases this method tolerates.
            if (ret.get("writeErrors") != null) {
                LegacyProcessedByRepair.repairNullField(morphium, getCollectionName(), queryId, processedByFieldName, id);
            }
        } catch (MorphiumDriverException e) {
            if (LegacyProcessedByRepair.repairNullField(morphium, getCollectionName(), queryId, processedByFieldName, id)) {
                return;
            }
            log.error("Error persisting processed_by mark for answer " + msg.getMsgId(), e);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    /**
     * Rollback for updateProcessedBy: remove our id from processed_by ($pull) so the message
     * can be retried. Used when an exclusive message was marked before exec (see processMessage)
     * but the listener rejected or failed.
     */
    private void removeProcessedBy(Msg msg) {
        if (msg == null) {
            return;
        }

        if (morphium == null || morphium.getDriver() == null || morphium.getConfig() == null) {
            return;
        }

        Object queryId = msg.getMsgId();
        if (queryId instanceof MorphiumId) {
            queryId = new org.bson.types.ObjectId(((MorphiumId) queryId).getBytes());
        }
        Query<Msg> idq = morphium.createQueryFor(Msg.class, getCollectionName());
        idq.f("_id").eq(queryId);
        Map<String, Object> qobj = idq.toQueryObject();
        Map<String, Object> update = Doc.of("$pull", Doc.of(processedByFieldName, id));
        UpdateMongoCommand cmd = null;

        try {
            cmd = new UpdateMongoCommand(
                            morphium.getDriver().getPrimaryConnection(getMorphium().getWriteConcernForClass(Msg.class)));
            cmd.setColl(getCollectionName()).setDb(morphium.getDatabase());
            cmd.addUpdate(qobj, update, null, false, false, null, null, null);
            cmd.execute();
            cmd.releaseConnection();
            cmd = null;
            msg.getProcessedBy().remove(id);
        } catch (MorphiumDriverException e) {
            log.error("Error removing processed_by - message might not be retried!", e);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    private void queueOrRun(Runnable r) {
        if (multithreadded) {
            ThreadPoolExecutor pool = threadPool; // null after onShutdown()

            try {
                if (pool == null) {
                    throw new RejectedExecutionException("thread pool is shut down");
                }

                pool.execute(r);
            } catch (Throwable t) {
                // If thread pool execution fails (e.g., executor shutdown), run synchronously so that
                // the cleanup happens - every task checks 'running' before it calls a listener
                if (running) {
                    log.warn("Thread pool execution failed, running synchronously: {}", t.getMessage());
                } else {
                    log.debug("Shutting down, running task synchronously for its cleanup");
                }

                try {
                    r.run();
                } catch (Throwable inner) {
                    log.error("Error running task synchronously after thread pool failure", inner);
                }
            }
        } else {
            r.run();
        }
    }

    @Override
    public String getCollectionName() {
        if (collectionName == null) {
            if (queueName == null || queueName.isEmpty()) {
                collectionName = "msg";
            } else {
                collectionName = "mmsg_" + queueName;
            }
        }

        return collectionName;
    }

    @Override
    public String getCollectionName(String msgName) {
        return getCollectionName();
    }

    @Override
    public String getCollectionName(Msg msg) {
        return getCollectionName();
    }

    @Override
    public void addListenerForTopic(String n, MessageListener l) {
        if (terminated) {
            log.warn("Messaging terminated - ignoring listener registration for topic {}", n);
            return;
        }

        // compute() and not computeIfAbsent()+add(): the add has to happen under the map's
        // per-key lock, otherwise a concurrent removeListenerForTopic could drop the (now
        // empty) entry between the lookup and the add, and l would land in an orphaned list.
        listenerByName.compute(n, (k, listeners) -> {
            if (listeners == null) {
                listeners = new CopyOnWriteArrayList<>();
            }

            if (!listeners.addIfAbsent(l)) {
                log.error("cowardly refusing to add already registered listener for name " + n);
            }

            return listeners;
        });

        requestPoll.incrementAndGet();
        // the DM lane filters its poll by registered topics too (see findDmMessages()) - a DM
        // that arrived before this registration must be picked up now, not a poll interval later
        requestDmPoll.incrementAndGet();
    }

    @Override
    public void removeListenerForTopic(String n, MessageListener l) {
        listenerByName.computeIfPresent(n, (k, listeners) -> {
            listeners.remove(l);
            return listeners.isEmpty() ? null : listeners;
        });
    }

    @Override
    public String getSenderId() {
        return id;
    }

    @Override
    public DualChannelMessaging setSenderId(String id) {
        this.id = id;
        return this;
    }

    @Override
    public int getPause() {
        return pause;
    }

    @Override
    public DualChannelMessaging setPause(int pause) {
        this.pause = pause;
        return this;
    }

    @Override
    public boolean isRunning() {
        if (useChangeStream) {
            return changeStreamMonitor != null && changeStreamMonitor.isRunning();
        }
        return running;
    }

    /**
     * Returns true if messaging is fully initialized and ready to process messages.
     * This includes having change stream subscriptions active (if using change streams).
     */
    public boolean isReady() {
        return ready;
    }

    /**
     * Waits for messaging to be fully initialized and ready to process messages.
     * This is useful in tests to ensure change stream subscriptions are active
     * before sending messages.
     *
     * @param timeout the maximum time to wait
     * @param unit the time unit of the timeout argument
     * @return true if messaging became ready before timeout, false if timed out
     * @throws InterruptedException if the current thread is interrupted while waiting
     */
    public boolean waitForReady(long timeout, TimeUnit unit) throws InterruptedException {
        return readyLatch.await(timeout, unit);
    }

    @Override
    public void close() {
        terminate();
    }

    @Override
    public void terminate() {
        log.info("Terminate messaging");
        terminated = true;
        // Unregister from PoppyDB before terminating
        unregisterFromPoppyDB();
        if (networkRegistry != null) {
            networkRegistry.terminate();
        }
        running = false;
        if (participantAnnouncer != null) {
            participantAnnouncer.shutdown();
        }
        listenerByName.clear();
        waitingForAnswers.clear();
        processing.clear();
        requestPoll.set(0);
        allMessagings.remove(this);
        if (decouplePool != null) {
            try {
                int sz = decouplePool.shutdownNow().size();

                if (log.isDebugEnabled()) {
                    log.debug("Shutting down with " + sz + " runnables still scheduled");
                }
            } catch (Exception e) {
                log.warn("Exception when shutting down decouple-pool", e);
            }
        }
        morphium.removeShutdownListener(this);
        AnswerPersistPool.terminate(persistPool);
        if (threadPool != null) {
            try {
                int sz = threadPool.shutdownNow().size();

                if (log.isDebugEnabled()) {
                    log.debug("Shutting down with " + sz + " runnables still pending in pool");
                }
            } catch (Exception e) {
                log.warn("Exception when shutting down threadpool");
            }
        }
        // DualChannelMessaging (#265): stop the DM monitor + dispatcher and drop this instance's
        // own per-recipient DM collection. Other instances' DM collections are left untouched
        // here - that's what the registry-gated orphan sweep is for (see sweepOrphanDmCollections).
        terminateMonitors();
        stopDmDispatcher();

        dmProcessing.clear();
        dmIdsInProgress.clear();
        requestDmPoll.set(0);

        try {
            morphium.dropCollection(Msg.class, getDMCollectionName(), null);
        } catch (Exception e) {
            log.warn("Error dropping own DM collection '{}' on terminate: {}", getDMCollectionName(), e.getMessage());
        }
    }

    @Override
    public void queueMessage(final Msg m) {
        if (morphium.getDriver().getName().equals(SingleMongoConnectDriver.driverName)) {
            storeMsg(m, false);
        } else {
            storeMsg(m, true);
        }
    }

    @Override
    public void sendMessage(Msg m) {
        storeMsg(m, false);
    }

    @Override
    public long getNumberOfMessages() {
        return getPendingMessagesCount();
    }

    /**
     * Registry-gated relevance check for a single outgoing message - factored out of
     * {@code storeMsg()} so {@link #sendMessages(List)} can apply the exact same policy
     * (WARN/THROW/IGNORE) per message without duplicating the drift-prone logic.
     */
    private void checkNetworkRegistryBeforeSend(Msg m) {
        if (networkRegistry == null || (m.getTopic() != null && m.getTopic().equals(getStatusInfoListenerName()))) {
            return;
        }

        long registryWaitMs = TimeUnit.SECONDS.toMillis(Math.max(1, settings.getMessagingRegistryUpdateInterval()));

        if (settings.getMessagingRegistryCheckTopics() != MessagingSettings.TopicCheck.IGNORE && (m.getRecipients() == null || m.getRecipients().isEmpty())) {
            if (!networkRegistry.hasActiveListeners(m.getTopic())) {
                networkRegistry.triggerDiscoveryAndWait(registryWaitMs);
            }
            if (!networkRegistry.hasActiveListeners(m.getTopic())) {
                String msg = "No active listeners for topic '" + m.getTopic() + "'";
                if (settings.getMessagingRegistryCheckTopics() == MessagingSettings.TopicCheck.WARN) {
                    log.warn(msg);
                } else {
                    throw new MessageRejectedException(msg);
                }
            }
        }

        if (settings.getMessagingRegistryCheckRecipients() != MessagingSettings.RecipientCheck.IGNORE && m.getRecipients() != null) {
            for (String r : m.getRecipients()) {
                if (!networkRegistry.isParticipantActive(r)) {
                    networkRegistry.triggerDiscoveryAndWait(registryWaitMs);
                }
                if (!networkRegistry.isParticipantActive(r)) {
                    String msg = "Recipient '" + r + "' is not active";
                    if (settings.getMessagingRegistryCheckRecipients() == MessagingSettings.RecipientCheck.WARN) {
                        log.warn(msg);
                    } else {
                        throw new MessageRejectedException(msg);
                    }
                }
            }
        }
    }

    /**
     * Applies the same sender/senderHost/TTL defaults {@code storeMsg()} would - factored out
     * so {@link #sendMessages(List)} can apply them per message before the bulk insert.
     */
    private void prepareForSend(Msg m) {
        m.setSender(id);

        // apply the configured default TTL (Msg.preStore would fall back to the hardcoded 30s)
        if (m.isTimingOut() && m.getTtl() <= 0) {
            m.setTtl(settings.getMessagingDefaultTtl());
        }
        m.setSenderHost(hostname);
    }

    @Override
    public void sendMessages(List<? extends Msg> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        if (!running) {
            log.debug("Messaging terminated - not sending {} messages", messages.size());
            return;
        }

        // Same routing as storeMsg(): broadcasts go into the main collection, directed
        // messages into each recipient's own per-recipient DM collection - a message with N
        // recipients is grouped into N collections (same object, same _id, N inserts), exactly
        // mirroring single-send semantics. Group first, then one bulk insert per collection.
        Map<String, List<Msg>> byCollection = new LinkedHashMap<>();

        for (Msg m : messages) {
            checkNetworkRegistryBeforeSend(m);
            prepareForSend(m);

            if (m.getRecipients() != null && !m.getRecipients().isEmpty()) {
                for (String recipient : m.getRecipients()) {
                    byCollection.computeIfAbsent(getDMCollectionName(recipient), k -> new ArrayList<>()).add(m);
                }
            } else {
                byCollection.computeIfAbsent(getCollectionName(), k -> new ArrayList<>()).add(m);
            }
        }

        for (Map.Entry<String, List<Msg>> e : byCollection.entrySet()) {
            morphium.insert(e.getValue(), e.getKey(), null);
            for (Msg m : e.getValue()) {
                scheduleTimeoutDeletionIfNeeded(m, e.getKey());
            }
        }
    }

    private void storeMsg(Msg m, boolean async) {
        // Don't send messages if messaging has been terminated
        if (!running) {
            log.debug("Messaging terminated - not sending message: {}", m.getTopic());
            return;
        }
        checkNetworkRegistryBeforeSend(m);

        AsyncOperationCallback cb = null;

        if (async) {
            // noinspection unused,unused
            cb = new AsyncOperationCallback() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query q, long duration, List result,
                                                 Object entity, Object... param) {
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query q, long duration, String error, Throwable t,
                                             Object entity, Object... param) {
                    log.error("Error storing msg", t);
                }
            };
        }

        prepareForSend(m);
        try {
            // DualChannelMessaging send-side routing (#265): directed messages (recipients set -
            // requests as well as answers, via Msg#sendAnswer/#setRecipient) go into EACH
            // recipient's own per-recipient DM collection instead of the shared main collection.
            // Broadcasts/topic messages (no recipients) keep using the main collection, watched
            // by the unmodified main-lane change stream - bit-identical to SingleCollectionMessaging.
            if (m.getRecipients() != null && !m.getRecipients().isEmpty()) {
                for (String recipient : m.getRecipients()) {
                    String dmColl = getDMCollectionName(recipient);
                    morphium.insert(m, dmColl, cb);
                    scheduleTimeoutDeletionIfNeeded(m, dmColl);
                }
            } else {
                morphium.insert(m, getCollectionName(), cb);
                scheduleTimeoutDeletionIfNeeded(m, getCollectionName());
            }
        } catch (RuntimeException e) {
            if (networkRegistry != null
                    && settings.getMessagingRegistryCheckRecipients() == MessagingSettings.RecipientCheck.THROW
                    && m.getRecipients() != null
                    && !m.getRecipients().isEmpty()) {
                MessageRejectedException mre = new MessageRejectedException("Recipient '" + m.getRecipients().get(0) + "' is not active");
                mre.initCause(e);
                throw mre;
            }
            throw e;
        }
    }

    private void scheduleTimeoutDeletionIfNeeded(Msg msg, String collectionName) {
        if (msg == null || !running || decouplePool == null || morphium == null || morphium.getDriver() == null) {
            return;
        }

        if (!msg.isTimingOut() || msg.getTtl() <= 0 || msg.getMsgId() == null) {
            return;
        }

        long delay = msg.getTtl();

        try {
            Date deleteAt = msg.getDeleteAt();
            if (deleteAt != null) {
                delay = Math.max(0, deleteAt.getTime() - System.currentTimeMillis());
            }
        } catch (Exception ignored) {
        }

        long effectiveDelay = delay + TimeUnit.SECONDS.toMillis(1);

        decouplePool.schedule(() -> {
            if (!running || morphium == null || morphium.getDriver() == null) {
                return;
            }

            try {
                morphium.createQueryFor(Msg.class, collectionName)
                        .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                        .f("_id").eq(msg.getMsgId())
                        .remove();
            } catch (Exception ignored) {
            }
        }, effectiveDelay, TimeUnit.MILLISECONDS);
    }

    @Override
    public void sendMessageToSelf(Msg m) {
        sendMessageToSelf(m, false);
    }

    @Override
    public void queueMessagetoSelf(Msg m) {
        sendMessageToSelf(m, true);
    }

    private void sendMessageToSelf(Msg m, boolean async) {
        AsyncOperationCallback cb = null;

        // noinspection StatementWithEmptyBody
        if (async) {
            // noinspection unused,unused
            cb = new AsyncCallbackAdapter<>();
        }

        m.setSender("self");
        m.addRecipient(id);
        m.setSenderHost(hostname);
        // Recipient is always "self" (== id) here, so this goes straight into my own DM collection.
        morphium.insert(m, getDMCollectionName(), cb);
    }

    @Override
    public boolean isAutoAnswer() {
        return autoAnswer;
    }

    @Override
    public MorphiumMessaging setAutoAnswer(boolean autoAnswer) {
        this.autoAnswer = autoAnswer;
        return this;
    }

    @Override
    public void onShutdown(Morphium m) {
        log.debug("Got shutdown event...");

        try {
            running = false;
            AnswerPersistPool.terminate(persistPool);

            if (threadPool != null) {
                threadPool.shutdown();
                LockSupport.parkNanos(2000000);
                // Thread.sleep(200);

                if (threadPool != null) {
                    threadPool.shutdownNow();
                }

                threadPool = null;
            }

            if (decouplePool != null) {
                decouplePool.shutdownNow();
            }

            terminateMonitors();
            stopDmDispatcher();
        } catch (Exception e) {
            log.debug("Error during shutdown", e);
        }
    }

    @Override
    public <T extends Msg> T sendAndAwaitFirstAnswer(T theMessage, long timeoutInMs) {
        return sendAndAwaitFirstAnswer(theMessage, timeoutInMs, true);
    }

    /**
     * Sends a message asynchronously and sends all incoming answers via callback.
     * If sent message is exclusive, only one answer will be processed, otherwise
     * all incoming answers up to timeout
     * will be processed.
     *
     * @param theMessage to be sent
     * @param timeoutInMs - milliseconds to wait until listener is removed
     * @param cb - the message callback
     */
    @Override
    public <T extends Msg> void sendAndAwaitAsync(T theMessage, long timeoutInMs,
            SingleCollectionMessaging.AsyncMessageCallback cb) {
        if (!running) {
            throw new SystemShutdownException("Messaging shutting down - abort sending!");
        }

        if (theMessage.getMsgId() == null)
            theMessage.setMsgId(new MorphiumId());

        final MorphiumId requestMsgId = theMessage.getMsgId();
        final CallbackRequest cbr = new CallbackRequest();
        cbr.timestamp = System.currentTimeMillis();
        cbr.theMessage = theMessage;
        cbr.callback = cb;
        cbr.ttl = timeoutInMs;
        waitingForCallbacks.put(requestMsgId, cbr);
        sendMessage(theMessage);
        decouplePool.schedule(() -> {
            waitingForCallbacks.remove(requestMsgId);
        }, timeoutInMs, TimeUnit.MILLISECONDS);
    }

    private class CallbackRequest {
        Msg theMessage;
        AsyncMessageCallback callback;
        long ttl;
        long timestamp;
        // answer msgIds already dispatched to this callback - the per-answer exactly-once
        // gate for broadcast requests (see claimCallbackFor). Bounded by the request's
        // lifetime: the entry (and this set with it) is removed on answer (exclusive),
        // timeout or shutdown.
        final Set<MorphiumId> dispatchedAnswers = ConcurrentHashMap.newKeySet();
    }

    /**
     * Exactly-once dispatch gate for DM answer callbacks, claimed atomically by whichever
     * path (CS fast path or dispatcher thread) gets there first - the DM fast path runs
     * outside dmIdsInProgress, so the async persistDmProcessedByMark write can trigger a
     * fallback poll that redelivers the SAME answer before the mark lands (the
     * double-callback race). Returns the CallbackRequest when the caller may fire the
     * callback for this answer, null otherwise.
     *
     * <p>Exclusive requests expect exactly one answer: atomically removing the entry is
     * the claim. Broadcast requests (non-exclusive sendAndAwaitAsync) legitimately receive
     * one answer PER responder on the same entry - the entry must survive, so there the
     * claim is per answer id: {@code dispatchedAnswers.add} is atomic, the same answer
     * document fires at most once, distinct answers all pass
     * (SendAndAwaitAsyncMultiAnswerTest holds this invariant).
     */
    private CallbackRequest claimCallbackFor(Msg answer) {
        CallbackRequest cbr = waitingForCallbacks.get(answer.getInAnswerTo());

        if (cbr == null) {
            return null;
        }

        if (cbr.theMessage.isExclusive()) {
            return waitingForCallbacks.remove(answer.getInAnswerTo());
        }

        return cbr.dispatchedAnswers.add(answer.getMsgId()) ? cbr : null;
    }

    /**
     * Failure-path-only diagnostics for the recurring answer-timeout flakies (2026-07-21): query the collection state once and name the failing stage -
     * request never processed (delivery/processing), processed without an answer (answer
     * never sent), or answer stored but not delivered back (answer delivery).
     */
    private void logAnswerTimeoutDiagnostics(Msg theMessage, long timeoutInMs) {
        try {
            Msg orig = morphium.createQueryFor(Msg.class, getCollectionName())
                       .f("_id").eq(theMessage.getMsgId()).get();
            long answers = morphium.createQueryFor(Msg.class, getCollectionName())
                           .f(Msg.Fields.inAnswerTo).eq(theMessage.getMsgId()).countAll();
            String verdict;

            if (answers > 0) {
                verdict = "answer(s) stored but not delivered back to this instance (answer delivery failed)";
            } else if (orig == null) {
                verdict = "request gone (deleted/expired) and no answer stored";
            } else if (orig.getProcessedBy() == null || orig.getProcessedBy().isEmpty()) {
                verdict = "request still unprocessed (delivery to/processing by the consumer failed)";
            } else {
                verdict = "request processed by " + orig.getProcessedBy() + " but no answer stored (answer never sent)";
            }

            log.error("answer timeout diagnostics for {}/{} after {}ms (instance {}): request={}, answers stored={} -> {}",
                      theMessage.getTopic(), theMessage.getMsgId(), timeoutInMs, getSenderId(),
                      orig == null ? "GONE" : "present, processedBy=" + orig.getProcessedBy(), answers, verdict);
            // "answers stored=0" at exactly t=timeout can be a TTL artifact (answer TTL often
            // equals the await timeout) - the decision trace shows what THIS instance actually
            // did with the request and any answer to it, including the silent skip paths.
            List<String> decisions = getProcessingDecisions(theMessage.getMsgId());
            log.error("processing decision trace for {} ({} entries): {}",
                      theMessage.getMsgId(), decisions.size(), decisions.isEmpty() ? "NONE - no event or poll ever saw this id" : String.join(" | ", decisions));
        } catch (Exception e) {
            log.error("answer timeout diagnostics failed", e);
        }
    }

    @Override
    public <T extends Msg> T sendAndAwaitFirstAnswer(T theMessage, long timeoutInMs, boolean throwExceptionOnTimeout) {
        if (!running) {
            throw new SystemShutdownException("Messaging shutting down - abort sending!");
        }

        if (theMessage.getMsgId() == null)
            theMessage.setMsgId(new MorphiumId());

        final MorphiumId requestMsgId = theMessage.getMsgId();
        final LinkedBlockingDeque<Msg> blockingQueue = new LinkedBlockingDeque<>();

        try {
            waitingForAnswers.put(requestMsgId, blockingQueue);
            sendMessage(theMessage);
            T firstAnswer = (T) awaitAnswer(blockingQueue, timeoutInMs);

            if (null == firstAnswer && !Thread.currentThread().isInterrupted()) {
                logAnswerTimeoutDiagnostics(theMessage, timeoutInMs);

                if (throwExceptionOnTimeout) {
                    throw new MessageTimeoutException("Did not receive answer for message " + theMessage.getTopic() + "/"
                                                      + requestMsgId + " in time (" + timeoutInMs + "ms)");
                }
            }

            return firstAnswer;
        } finally {
            waitingForAnswers.remove(requestMsgId);
        }
    }

    /**
     * Waits for the first answer in steps of at most 100ms, so that terminate() is noticed.
     *
     * @return the answer, or null at the timeout or when interrupted (the interrupt flag stays set)
     * @throws SystemShutdownException if messaging is terminated and no answer has arrived
     */
    private Msg awaitAnswer(LinkedBlockingDeque<Msg> queue, long timeoutInMs) {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutInMs);

        while (true) {
            long remaining = deadline - System.nanoTime();
            Msg answer;

            try {
                answer = queue.poll(Math.max(0, Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100))), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return queue.poll();
            }

            if (answer != null) {
                return answer;
            }

            if (!running) {
                answer = queue.poll();

                if (answer == null) {
                    throw new SystemShutdownException("Messaging shutting down - abort waiting!");
                }

                return answer;
            }

            if (remaining <= 0) {
                return null;
            }
        }
    }

    @Override
    public <T extends Msg> List<T> sendAndAwaitAnswers(T theMessage, int numberOfAnswers, long timeout) {
        return sendAndAwaitAnswers(theMessage, numberOfAnswers, timeout, false);
    }

    @Override
    public <T extends Msg> List<T> sendAndAwaitAnswers(T theMessage, int numberOfAnswers, long timeout,
            boolean throwExceptionOnTimeout) {
        if (!running) {
            throw new SystemShutdownException("Messaging shutting down - abort sending!");
        }

        MorphiumId requestMsgId = theMessage.getMsgId();

        if (requestMsgId == null) {
            theMessage.setMsgId(new MorphiumId());
            requestMsgId = theMessage.getMsgId();
        }

        // work on the local queue: terminate() clears the map while callers are waiting
        final Queue<Msg> answerList = new LinkedBlockingDeque<>();
        final long parkTime = TimeUnit.MILLISECONDS.toNanos(Math.min(100, morphium.getConfig().driverSettings().getIdleSleepTime()));

        try {
            waitingForAnswers.put(requestMsgId, answerList);
            sendMessage(theMessage);
            long start = System.currentTimeMillis();

            while (true) {
                if (numberOfAnswers > 0 && answerList.size() >= numberOfAnswers) {
                    break;
                }

                // interrupted: return what has arrived, the interrupt flag stays set
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }

                if (!running) {
                    if (answerList.isEmpty()) {
                        throw new SystemShutdownException("Messaging shutting down - abort waiting!");
                    }

                    break;
                }

                // Did not receive any message in time
                if (System.currentTimeMillis() - start > timeout) {
                    if (throwExceptionOnTimeout && answerList.isEmpty()) {
                        logAnswerTimeoutDiagnostics(theMessage, timeout);
                        throw new MessageTimeoutException("Did not receive any answer for message " + theMessage.getTopic()
                                                          + "/" + requestMsgId + "in time (" + timeout + ")");
                    }

                    break;
                }

                LockSupport.parkNanos(parkTime);
            }
        } finally {
            waitingForAnswers.remove(requestMsgId);
        }

        List<T> answers = new ArrayList(answerList);

        if (numberOfAnswers > 0 && answers.size() > numberOfAnswers) {
            return new ArrayList<>(answers.subList(0, numberOfAnswers));
        }

        return answers;
    }

    @Override
    public boolean isProcessMultiple() {
        return windowSize == 1;
    }

    /**
     * @deprecated use {@link #setWindowSize(int)} instead (windowSize 1 corresponds to processMultiple == false)
     */
    @Deprecated(since = "6.3", forRemoval = true)
    @Override
    public MorphiumMessaging setProcessMultiple(boolean processMultiple) {
        if (processMultiple) {
            windowSize = 10;
        } else {
            windowSize = 1;
        }

        return this;
    }

    @Override
    public String getQueueName() {
        return queueName;
    }

    @Override
    public MorphiumMessaging setQueueName(String queueName) {
        if (queueName != null && queueName.equals("msg")) {
            this.queueName = null;
        } else {
            this.queueName = queueName;
        }
        collectionName = null;
        lockCollectionName = null;
        return this;
    }

    @Override
    public boolean isMultithreadded() {
        return multithreadded;
    }

    @Override
    public MorphiumMessaging setMultithreadded(boolean multithreadded) {
        if (!multithreadded && threadPool != null) {
            threadPool.shutdownNow();
            threadPool = null;
        } else if (multithreadded && threadPool == null) {
            initThreadPool();
        }

        this.multithreadded = multithreadded;
        return this;
    }

    @Override
    public int getWindowSize() {
        return windowSize;
    }

    @Override
    public MorphiumMessaging setWindowSize(int windowSize) {
        this.windowSize = windowSize;
        return this;
    }

    @Override
    public boolean isUseChangeStream() {
        return useChangeStream;
    }

    @Override
    public int getRunningTasks() {
        if (threadPool != null) {
            return threadPool.getActiveCount();
        }

        return 0;
    }

    @Override
    public Morphium getMorphium() {
        return morphium;
    }

    /**
     * Just for the understanding: if you do not use the changestream, messaging
     * will
     * poll for new mesages regularly (configured by the pause)
     * setPolling(true) == setUseChangeStream(false)!!!!!!
     **/
    @Override
    public MorphiumMessaging setPolling(boolean doPolling) {
        useChangeStream = !doPolling;
        return this;
    }

    @Override
    public MorphiumMessaging setUseChangeStream(boolean useChangeStream) {
        this.useChangeStream = useChangeStream;
        return this;
    }

    // MessageTimeoutException, SystemShutdownException, ProcessingQueueElement and
    // AsyncMessageCallback are intentionally NOT duplicated here - they are imported from
    // SingleCollectionMessaging (see imports above). AsyncMessageCallback in particular is
    // referenced by type in the MorphiumMessaging interface signature
    // (sendAndAwaitAsync(..., SingleCollectionMessaging.AsyncMessageCallback)), so a locally
    // cloned type would not satisfy the override.

    @Override
    public <T extends Msg> String getLockCollectionName(T topic) {
        return getLockCollectionName();
    }

    @Override
    public String getLockCollectionName(String topic) {
        return getLockCollectionName();
    }

    /**
     * @return the name of this instance's own per-recipient DM/answer collection.
     */
    public String getDMCollectionName() {
        return getDMCollectionName(getSenderId());
    }

    /**
     * Per-recipient DM/answer collection name. Deliberately includes the queue prefix
     * ({@link #getCollectionName()}), unlike {@code MultiCollectionMessaging}'s {@code "dm_" +
     * camelCase(sender)}: this way multiple independent queues on the same database never share
     * a DM collection for the same sender id.
     */
    @Override
    public String getDMCollectionName(String sender) {
        return getCollectionName() + "_dm_" + morphium.getARHelper().createCamelCase(sender, false);

    }
}
