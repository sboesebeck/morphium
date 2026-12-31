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
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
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
 * User: Stephan Bösebeck
 * Date: 26.05.12
 * Time: 15:48
 * <p>
 * Messaging implements a simple, threadsafe and messaging api. Used for cache
 * synchronization.
 * Msg can have several modes:
 * - LockedBy set to ALL (Exclusive Messages): every listener may process it (in
 * parallel), means 1->n. e.g. Cache sync
 * - LockedBy null (non exclusive messages): only one listener at a time
 * - Message listeners may return a Message as answer. Or throw a
 * MessageRejectedException.c
 */

@SuppressWarnings({ "ConstantConditions", "unchecked", "UnusedDeclaration", "UnusedReturnValue", "BusyWait" })
@Messaging(name = "StandardMessaging", description = "Standard message queueing implementation")
public class SingleCollectionMessaging extends Thread implements ShutdownListener, MorphiumMessaging {
    public final static String NAME = "StandardMessaging";
    private static final Logger log = LoggerFactory.getLogger(SingleCollectionMessaging.class);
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
    private static List<SingleCollectionMessaging> allMessagings = new java.util.concurrent.CopyOnWriteArrayList<>();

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


    public SingleCollectionMessaging() {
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

    /**
     * attaches to the default queue named "msg"
     *
     * @param m               - morphium
     * @param pause           - pause between checks
     * @param processMultiple - deprecated, set windowSize to 1 if needed
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, int pause, boolean processMultiple) {
        this(m, null, pause, processMultiple);

        if (!processMultiple)
            setWindowSize(1);
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, int pause) {
        this(m, null, pause, true, 10);
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m) {
        this(m, null, 500, false, 100);
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, int pause, boolean processMultiple, boolean multithreadded,
                                     int windowSize) {
        this(m, null, pause, multithreadded, windowSize);

        if (!processMultiple)
            setWindowSize(1);
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, int pause, boolean multithreadded, int windowSize) {
        this(m, null, pause, multithreadded, windowSize);
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, String queueName, int pause, boolean processMultiple) {
        this(m, queueName, pause, false, m.getConfig().messagingSettings().getMessagingWindowSize());

        if (!processMultiple)
            setWindowSize(1);
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, String queueName, int pause, boolean multithreadded, int windowSize) {
        this(m, queueName, pause, multithreadded, windowSize,
             m.isReplicaSet() || m.getDriver().getName().equals(InMemoryDriver.driverName));
    }

    /**
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, String queueName, int pause, boolean processMultiple,
                                     boolean multithreadded, int windowSize) {
        this(m, queueName, pause, multithreadded, windowSize,
             m.isReplicaSet() || m.getDriver().getName().equals(InMemoryDriver.driverName));

        if (!processMultiple)
            setWindowSize(1);
    }

    /**
     * @deprecated processMultiple is unused; use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, String queueName, int pause, boolean processMultiple,
                                     boolean multithreadded, int windowSize, boolean useChangeStream) {
        this(m, queueName, pause, multithreadded, windowSize, useChangeStream);

        if (!processMultiple)
            setWindowSize(1);
    }

    /**
     * @param m:               the morphium instance to use
     * @param queueName:       The name of the messaging queue
     * @param windowSize:      how many messages to mark for processing at once
     * @param useChangeStream: whether to use changeStream (reccommended!) or not.
     *                         Attention: changestream cannot be used on single
     *                         mongodb instances or mongos sharded clusters - needs
     *                         to be a replicaset!
     *                         morphium automatically sets this value accordingly
     *                         depending on your configuration
     * @param pause: when waiting for incoming messages, especially when
     *        multithreadded == false, how long to wait between polls
     *
     * @deprecated use {@link Morphium#createMessaging()} or {@link Morphium#createMessaging(MessagingSettings)} instead
     */
    @Deprecated(since = "6.3", forRemoval = true)
    public SingleCollectionMessaging(Morphium m, String queueName, int pause, boolean multithreadded, int windowSize,
                                     boolean useChangeStream) {
        this();
        var cfg = m.getConfig().createCopy();
        cfg.messagingSettings().setMessageQueueName(queueName);
        cfg.messagingSettings().setMessagingPollPause(pause);
        cfg.messagingSettings().setMessagingMultithreadded(multithreadded);
        cfg.messagingSettings().setMessagingWindowSize(windowSize);
        cfg.messagingSettings().setUseChangeStream(useChangeStream);
        init(m, cfg.messagingSettings());
    }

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

        morphium.ensureIndicesFor(Msg.class, getCollectionName());
        morphium.ensureIndicesFor(MsgLock.class, getLockCollectionName());

        if (settings.isMessagingRegistryEnabled()) {
            networkRegistry = new MessagingRegistry(this);
        }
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
                log.debug("CSE: {}: lock_released event received, triggering re-poll", this.id);
                requestPoll.incrementAndGet();
                return running;
            }

            // Requeue update (processedBy cleared, see pipeline): the message is pending
            // again but update events carry no fullDocument - trigger a poll to pick it up.
            if ("update".equals(evt.getOperationType())) {
                log.debug("CSE: {}: requeue update event received, triggering re-poll", this.id);
                requestPoll.incrementAndGet();
                return running;
            }

            var id = ((Map) evt.getDocumentKey()).get("_id");

            // Per-event counter, log demoted to debug (#264) - the flaky-hunt INFO version was
            // one line per change-stream event, far too chatty for production log levels.
            int totalEvents = changeStreamEventsReceived.incrementAndGet();

            if (log.isDebugEnabled()) {
                log.debug("CSE: {}: Change stream event #{} received, id={}", this.id, totalEvents, id);
            }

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

                    // Fast path: for non-exclusive insert events the fullDocument is an
                    // authoritative snapshot - nothing mutates a non-exclusive message between
                    // insert and processing that our skip checks depend on, so the processing
                    // runnable can deserialize it directly and skip the per-message PRIMARY
                    // re-fetch. Exclusive messages deliberately do NOT get the document: their
                    // processed_by re-check after claiming the lock needs a fresh read
                    // (correctness, not overhead). Requeue updates and poll pickups never come
                    // through here and keep the re-fetch as staleness protection.
                    if ("insert".equals(evt.getOperationType()) && (exclusive == null || !exclusive)) {
                        el.setFullDocument(msg);
                    }

                    // Check if not already queued for processing
                    if (!processing.contains(el)) {
                        processing.add(el);
                        // Add to idsInProgress immediately to prevent duplicate change stream events
                        // This must happen HERE, not in the processing thread, to close the race condition window
                        idsInProgress.add(messageId);

                        traceDecision(messageId, msg.get("in_answer_to"), el.getFullDocument() != null
                                      ? "cs-event: queued for processing (fullDocument attached)"
                                      : "cs-event: queued for processing");
                        log.debug("CSE: {}: Queued message {} for processing, queue size={}", id, messageId, processing.size());
                    } else {
                        traceDecision(messageId, msg.get("in_answer_to"), "cs-event: already in processing queue, skipped");
                        log.debug("CHANGESTREAM DUPLICATE CAUGHT: Message {} already in processing queue", messageId);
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
     * in production: SingleCollectionMessaging is itself a Thread, and run() drains the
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
        //   - recipients me                    → addressed to me (answers pass regardless of topic)
        //   - recipients null + topic listened → broadcasts only for topics with a registered
        //     listener; everything else would be dropped client-side after a wasted wakeup,
        //     decode and processing-executor slot ("no listener for topic", see queueOrRun path)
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

        if (statusInfoListenerEnabled) {
            installStatusInfoListener();
        }

        // Register with PoppyDB for optimizations if connected
        registerWithPoppyDB();

        if (useChangeStream) {
            log.info("Changestream init");
            initChangeStreams();
            // Signal that messaging is now ready (change streams are initialized)
            ready = true;
            readyLatch.countDown();
            log.info("Messaging {} is now ready", id);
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

                        // Fast path: non-exclusive insert events carry the fullDocument snapshot
                        // (attached in handleChangeStreamEvent) - deserialize it directly and save
                        // the per-message DB roundtrip. All skip checks below run against the
                        // deserialized message exactly as they would against a re-fetched one.
                        Map<String, Object> fullDoc = finalPrEl.getFullDocument();

                        if (fullDoc != null) {
                            try {
                                msg = morphium.getMapper().deserialize(Msg.class, fullDoc);
                                // The raw mapper does not run entity lifecycle callbacks - fire
                                // @PostLoad explicitly (like the query path does after unmarshalling),
                                // otherwise Msg.postLoad()'s V5->V6 name->topic migration is skipped
                                // and legacy messages without a "topic" field get dropped silently.
                                if (msg != null) {
                                    morphium.firePostLoadEvent(msg);
                                }
                            } catch (Exception e) {
                                // the re-fetch below reports a document that cannot be read
                                log.debug("Could not deserialize change stream fullDocument for {} - falling back to re-fetch", finalPrEl.getId(), e);
                                msg = null;
                            }

                            // Defensive: the fast path is for non-exclusive messages only. If an
                            // exclusive message ever slips through (or deserialization produced no
                            // id), discard and take the re-fetch path - exclusive semantics must
                            // stay byte-identical to the pre-fast-path behavior.
                            if (msg != null && (msg.isExclusive() || msg.getMsgId() == null)) {
                                msg = null;
                            }

                            if (msg != null) {
                                traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: using change stream fullDocument (fast path, no re-fetch)");
                            }
                        }

                        if (msg == null) {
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

                            traceDecision(msg.getMsgId(), msg.getInAnswerTo(), "processing: re-fetched from database");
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
                // No listeners - only answers this instance awaits can be consumed. This branch
                // must build real ProcessingQueueElements: it used to return idList(), whose
                // unbounded generic smuggled raw MorphiumIds into the typed list (heap
                // pollution), so the first non-empty result blew up findMessages() with a
                // ClassCastException - swallowed by the poll loop's catch. In the no-listener
                // sendAndAwait* configuration that silently killed both the poll fallback and
                // the change stream stall watchdog.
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
            // Relevance filter (poll-side counterpart of buildMainCsPipeline()'s insert filter):
            // only fetch messages this instance can currently act on. A message for a topic with
            // no registered listener is skipped in processing WITHOUT a processed_by mark - on
            // purpose, so a listener registered later still receives it. But being older than any
            // new arrival, such a message would re-enter every poll and permanently occupy a slot
            // of the (priority, timestamp)-sorted limit(windowSize) window: enough of them starve
            // deliverable messages until TTL expiry. Filtering them out of the poll query instead
            // keeps them pending without blocking the window; addListenerForTopic() bumps
            // requestPoll, so the first poll after a late registration includes the new topic and
            // delivers the backlog.
            Set<String> watchedTopics = new HashSet<>(listenerByName.keySet());
            // the status-info topic stays pollable regardless of listener registration state,
            // mirroring the change stream filter (#283)
            watchedTopics.add(statusInfoListenerName);
            List<Query<Msg>> relevance = List.of(
                q.q().f(Msg.Fields.topic).in(watchedTopics),
                // V5-legacy senders store the topic only in "name" (see buildMainCsPipeline())
                q.q().f("name").in(watchedTopics),
                // Answers target waiters/callbacks, not topic listeners, so they pass regardless of
                // topic - but only the ones this instance is actually waiting for. An answer nobody
                // awaits is dropped by processing without a processed_by mark (on purpose), so
                // admitting every answer here made it re-fetched and re-queued on every tick until
                // its TTL expired, occupying a window slot the whole time (#348). The change stream
                // still delivers it once; it just is not backlog to be re-fetched.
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
     * Number-tolerant on purpose, same rule as this class's changestream path: wire BSON does
     * not guarantee the boxed type (int64 priority occurs after a PoppyDB failover, and real
     * MongoDB may return it any time). A hard (Integer) cast here killed EVERY poll with a
     * ClassCastException - and the poll is exactly the path that recovers the backlog after a
     * changestream outage, so the receiver never delivered again (DriverFailoverProxyTest
     * failure mode).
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
                Msg answer = l.onMessage(SingleCollectionMessaging.this, msg);
                wasProcessed = true;

                if (autoAnswer && answer == null) {
                    answer = new Msg(msg.getTopic(), "received", "");
                }

                if (answer != null) {
                    msg.sendAnswer(SingleCollectionMessaging.this, answer);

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
    public SingleCollectionMessaging setSenderId(String id) {
        this.id = id;
        return this;
    }

    @Override
    public int getPause() {
        return pause;
    }

    @Override
    public SingleCollectionMessaging setPause(int pause) {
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
        terminateMonitors();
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
        for (Msg m : messages) {
            checkNetworkRegistryBeforeSend(m);
            prepareForSend(m);
        }
        List<Msg> toInsert = new ArrayList<>(messages);
        morphium.insert(toInsert, getCollectionName(), null);
        for (Msg m : messages) {
            scheduleTimeoutDeletionIfNeeded(m, getCollectionName());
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
            morphium.insert(m, getCollectionName(), cb);
            scheduleTimeoutDeletionIfNeeded(m, getCollectionName());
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
        morphium.insert(m, getCollectionName(), cb);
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

    public static class MessageTimeoutException extends de.caluga.morphium.MorphiumException {
        public MessageTimeoutException(String msg) {
            super(msg);
        }
    }

    public static class SystemShutdownException extends de.caluga.morphium.MorphiumException {
        public SystemShutdownException(String msg) {
            super(msg);
        }
    }

    public static class ProcessingQueueElement implements Comparable<ProcessingQueueElement> {
        private int priority;
        private MorphiumId id;
        private long timestamp;
        // Optional insert-event snapshot for the non-exclusive fast path: when set, the
        // processing runnable deserializes the message from here instead of re-fetching it.
        // Deliberately NOT part of equals/hashCode/compareTo - queue identity stays the id.
        private Map<String, Object> fullDocument;
        // set by the poll: an awaited answer is delivered without the queue
        private MorphiumId inAnswerTo;

        public ProcessingQueueElement() {
        }

        public ProcessingQueueElement(int priority, long timestamp, MorphiumId id) {
            this.priority = priority;
            this.id = id;
            this.timestamp = timestamp;
        }

        public long getTimestamp() {
            return timestamp;
        }

        public ProcessingQueueElement setTimestamp(long timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public int getPriority() {
            return priority;
        }

        public ProcessingQueueElement setPriority(int priority) {
            this.priority = priority;
            return this;
        }

        public MorphiumId getId() {
            return id;
        }

        public ProcessingQueueElement setId(MorphiumId id) {
            this.id = id;
            return this;
        }

        MorphiumId getInAnswerTo() {
            return inAnswerTo;
        }

        ProcessingQueueElement setInAnswerTo(MorphiumId inAnswerTo) {
            this.inAnswerTo = inAnswerTo;
            return this;
        }

        public Map<String, Object> getFullDocument() {
            return fullDocument;
        }

        public ProcessingQueueElement setFullDocument(Map<String, Object> fullDocument) {
            this.fullDocument = fullDocument;
            return this;
        }

        @Override
        public int compareTo(ProcessingQueueElement o) {
            if (o.getPriority() < priority)
                return 1;

            if (o.getPriority() > priority)
                return -1;

            if (o.getTimestamp() < timestamp)
                return 1;

            if (o.getTimestamp() > timestamp)
                return -1;

            return o.getId().compareTo(id);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;

            if (o == null || getClass() != o.getClass())
                return false;

            ProcessingQueueElement that = (ProcessingQueueElement) o;
            return Objects.equals(id, that.id);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id);
        }
    }

    public interface AsyncMessageCallback {
        void incomingMessage(Msg m);
    }

    @Override
    public <T extends Msg> String getLockCollectionName(T topic) {
        return getLockCollectionName();
    }

    @Override
    public String getLockCollectionName(String topic) {
        return getLockCollectionName();
    }

    @Override
    public String getDMCollectionName(String sender) {
        return getCollectionName();

    }
}
