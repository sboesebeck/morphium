
package de.caluga.morphium.messaging;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import org.apache.commons.lang3.SystemUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.ShutdownListener;
import de.caluga.morphium.Utils;
import de.caluga.morphium.UtilsMap;
import de.caluga.morphium.annotations.Messaging;
import de.caluga.morphium.annotations.ReadPreferenceLevel;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.changestream.ChangeStreamMonitor;
import de.caluga.morphium.config.MessagingSettings;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.messaging.SingleCollectionMessaging.AsyncMessageCallback;
import de.caluga.morphium.messaging.SingleCollectionMessaging.MessageTimeoutException;
import de.caluga.morphium.messaging.SingleCollectionMessaging.SystemShutdownException;
import de.caluga.morphium.query.Query;

/**
 * MessageQueueing implementation with additional features:
 * - using a collection for each message name - reducing load on clients with
 * minimal overhead on MongoDB-Side
 * - adding capability for streaming data. Usually as an answer, but could also
 * be as "just as is"
 */
@Messaging(name = "MultiCollectionMessaging", description = "Advanced multi-collection messaging implementation")
public class MultiCollectionMessaging implements MorphiumMessaging {
    public final static String NAME = "MultiCollectionMessaging";
    private Logger log = LoggerFactory.getLogger(MultiCollectionMessaging.class);
    private Morphium morphium;
    private ParticipantAnnouncer participantAnnouncer;
    private MessagingSettings effectiveSettings;
    private ThreadPoolExecutor threadPool;
    private Set<MorphiumId> processingMessages = ConcurrentHashMap.newKeySet();
    // Track recently completed messages with their completion timestamp
    // This prevents race conditions where a poll query built before processedBy update
    // returns a message that was just processed, but processingMessages no longer contains it
    private Map<MorphiumId, Long> recentlyCompletedMessages = new ConcurrentHashMap<>();
    // How long to keep message IDs in recentlyCompletedMessages (ms)
    private static final long RECENTLY_COMPLETED_RETENTION_MS = 10000;

    // Tracking map for broadcast messages - prevents duplicate delivery to same instance.
    // Unlike processingMessages which is removed after processing, this is only removed on retry or cleanup.
    // Maps message ID to timestamp when it was processed for TTL-based cleanup.
    private final Map<MorphiumId, Long> locallyProcessedBroadcastIds = new ConcurrentHashMap<>();
    // How long to keep broadcast IDs tracked (30 minutes default - should exceed any realistic message TTL)
    private static final long BROADCAST_TRACKING_RETENTION_MS = 30 * 60 * 1000;

    private final Map<MorphiumId, Queue<Msg>> waitingForAnswers = new ConcurrentHashMap<>();
    // #589: documents that do not map to a Msg are skipped, not fatal
    private final UnreadableMessages unreadable = new UnreadableMessages();
    private final Map<MorphiumId, CallbackRequest> waitingForCallbacks = new ConcurrentHashMap<>();

    private enum MType {
        listener, monitor,
    }

    private Map<String, List<Map<MType, Object>>> monitorsByTopic = new ConcurrentHashMap<>();
    private AtomicBoolean running = new AtomicBoolean(false);
    // Lifecycle: after terminate() no monitor is started any more. Not guarded by "this", which is
    // held while a listener runs; nothing that blocks may happen under this lock.
    private final Object lifecycleLock = new Object();
    private volatile boolean terminated;
    private Map<String, String> lockCollectionNames = new ConcurrentHashMap<>();
    private static List<MultiCollectionMessaging> allMessagings = new CopyOnWriteArrayList<>();
    private Set<String> pausedTopics = ConcurrentHashMap.newKeySet();
    private StatusInfoListener statusInfoListener = new StatusInfoListener();
    private String hostname = null;
    private String senderId;

    private Map<String, AtomicInteger> pollTrigger = new ConcurrentHashMap<>();
    // polls that failed and have not worked since: only the first failure is logged as WARN
    private final Set<String> failingPolls = ConcurrentHashMap.newKeySet();
    // morphium.close() terminates this instance, so that nobody keeps waiting for answers
    private final ShutdownListener shutdownListener = m -> terminate();
    // track when a topic was paused, to report elapsed pause time on unpause
    private final Map<String, Long> pausedAt = new ConcurrentHashMap<>();
    // Liveness-gated safety net: per-topic timestamp of the last fallback poll, and whether
    // the topic's streams were live at the previous check (a live->silent transition
    // triggers an immediate poll instead of waiting out the interval).
    private final Map<String, Long> fallbackLastPoll = new ConcurrentHashMap<>();
    private final Map<String, Boolean> fallbackStreamWasLive = new ConcurrentHashMap<>();
    // the same for the direct messages; used by the poll tick only
    private long lastDmFallbackPoll;
    private boolean dmStreamWasLive;

    private ScheduledThreadPoolExecutor decouplePool;
    private final ThreadPoolExecutor persistPool = AnswerPersistPool.create();
    // looks for awaited answers while the other receiving threads may run a listener that waits for one
    private volatile ScheduledThreadPoolExecutor answerPollPool;
    private MessagingRegistry networkRegistry;
    // Mongo field name of Msg.processedBy ("processed_by"), resolved once via the object mapper in init()
    private String processedByFieldName;

    // Ready signaling for tests - latch is counted down when change streams are fully initialized
    private final CountDownLatch readyLatch = new CountDownLatch(1);
    private volatile boolean ready = false;

    // Shared database-level lock monitor - one per MCM instance instead of one per topic.
    // Watches ALL lock collections for delete events and triggers poll for the affected topic.
    private volatile ChangeStreamMonitor sharedLockMonitor;
    // Reverse mapping: lock collection name → topic name, for routing lock-delete events
    private final Map<String, String> lockCollectionToTopic = new ConcurrentHashMap<>();

    private class CallbackRequest {
        Msg theMessage;
        AsyncMessageCallback callback;
        long ttl;
        long timestamp;
    }

    private AsyncOperationCallback aCallback = new AsyncOperationCallback<Msg>() {

        @Override
        public void onOperationError(AsyncOperationType type, Query q,
                                     long duration, String error, Throwable t, Msg entity, Object... param) {
            log.error("Could not store {}", error, t);
        }

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<Msg> q,
                                         long duration, List<Msg> result, Msg entity,
                                         Object... param) {

        }
    };
    private volatile ChangeStreamMonitor directMessagesMonitor;

    public MultiCollectionMessaging() {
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

        decouplePool = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().name("decouple_thr-", 0).factory());
        allMessagings.add(this);

    }

    public List<MorphiumMessaging> getAlternativeMessagings() {
        return new ArrayList<>(allMessagings);
    }

    public String getDMCollectionName() {
        return getDMCollectionName(getSenderId());
    }

    @Override
    public String getDMCollectionName(String sender) {
        return "dm_" + morphium.getARHelper().createCamelCase(sender, false);
    }

    @SuppressWarnings("unchecked")
    @Override
    public void start() {
        if (terminated) {
            throw new IllegalStateException(TERMINATED_START);
        }

        // Announce + implementation-mismatch check BEFORE anything spins up, so
        // ImplementationCheck.THROW can abort startup with a plain exception to the caller (#280).
        participantAnnouncer = new ParticipantAnnouncer(morphium, this, effectiveSettings, NAME);
        participantAnnouncer.announceAndCheck();

        synchronized (lifecycleLock) {
            if (terminated) {
                participantAnnouncer.shutdown();
                throw new IllegalStateException(TERMINATED_START);
            }

            running.set(true);
        }

        schedulePoll(() -> {
            // an escaping throwable would cancel this periodic task for good
            try {
                pollTick();
                failingPolls.remove(POLL_TASK);
            } catch (Throwable t) {
                pollFailed(POLL_TASK, t);
            }
        }, effectiveSettings.getMessagingPollPause());

        String dmCollectionName = getDMCollectionName();
        morphium.ensureIndicesFor(Msg.class, dmCollectionName);

        if (isUseChangeStream()) {
            // Use change stream for DM collection
            List<Map<String, Object>> pipeline = List
                                                 .of(Doc.of("$match", Doc.of("operationType", Doc.of("$eq", "insert"))));
            directMessagesMonitor = new ChangeStreamMonitor(morphium, dmCollectionName, true,
                morphium.getConfig().connectionSettings().getMaxWaitTime(), pipeline);
            // catch up on DMs (incl. answers) inserted while the stream was down
            directMessagesMonitor.addWatchEstablishedListener(() -> {
                pollTrigger.putIfAbsent("dm_all", new AtomicInteger(0));
                pollTrigger.get("dm_all").incrementAndGet();
            });
            directMessagesMonitor.addListener((evt) -> {
                // Skip processing if not running - but always return true to keep listener registered
                if (!running.get()) {
                    return true;
                }
                // All messages coming in here are for me!
                Map<String, Object> doc = evt.getFullDocument();
                Msg msg = unreadable.map(morphium, dmCollectionName, doc);
                if (msg == null) {
                    return true;
                }
                if (msg.isAnswer()) {
                    // Answer handling
                    handleAnswer(msg);
                } else {
                    if (pausedTopics.contains(msg.getTopic())) {
                        return true;

                    }
                    var listeners = listenersOf(msg.getTopic());

                    if (!listeners.isEmpty()) {
                        // Claim first: only the claim holder may set the permanent broadcast marker.
                        if (!processingMessages.add(msg.getMsgId())) {
                            return true;  // Already processing (claim held elsewhere)
                        }

                        // Then the permanent broadcast dedup marker - only now that we hold the claim.
                        if (!msg.isExclusive()) {
                            if (locallyProcessedBroadcastIds.putIfAbsent(msg.getMsgId(), System.currentTimeMillis()) != null) {
                                // The marker is the permanent dedup authority: seeing one means this
                                // broadcast was already fully processed on this instance, so the claim
                                // we just took is released and the message is skipped here
                                // (the marker, not the message's exclusive flag, decides).
                                processingMessages.remove(msg.getMsgId());
                                return true;  // Already processed this broadcast
                            }
                        }

                        // Use atomic counter to track when all listeners have finished
                        var remainingListeners = new java.util.concurrent.atomic.AtomicInteger(listeners.size());
                        var listenerStarted = new AtomicBoolean();

                        for (MessageListener l : listeners) {
                            queueOrRun(() -> {
                                try {
                                    if (!running.get()) {
                                        return;
                                    }
                                    if (l.markAsProcessedBeforeExec()) {
                                        updateProcessedBy(msg);
                                    }
                                    // terminate() may have run during the write above
                                    if (!running.get()) {
                                        if (l.markAsProcessedBeforeExec()) {
                                            revertProcessedByMark(msg);
                                        }
                                        return;
                                    }
                                    listenerStarted.set(true);
                                    try {
                                        var ret = l.onMessage(MultiCollectionMessaging.this, msg);
                                        if (!running.get())
                                            return;
                                        if (ret == null && effectiveSettings.isAutoAnswer()) {
                                            ret = new Msg(msg.getTopic(), "received", "");
                                        }
                                        if (ret != null) {
                                            ret.setRecipient(msg.getSender());
                                            ret.setInAnswerTo(msg.getMsgId());
                                            queueMessage(ret);
                                        }
                                    } catch (Exception e) {
                                        log.error("Error processinig message");
                                    }

                                    var deleted = false;
                                    if (msg.isDeleteAfterProcessing()) {
                                        if (msg.getDeleteAfterProcessingTime() == 0) {
                                            morphium.remove(msg, dmCollectionName);
                                            deleted = true;
                                        } else {
                                            msg.setDeleteAt(
                                                            new Date(System.currentTimeMillis() + msg.getDeleteAfterProcessingTime()));
                                            msg.addProcessedId(getSenderId());
                                            morphium.updateUsingFields(msg, dmCollectionName, (AsyncOperationCallback<Msg>) null,
                                                                       Msg.Fields.deleteAt, Msg.Fields.processedBy);
                                        }
                                    }
                                    if (!deleted && !l.markAsProcessedBeforeExec()) {
                                        updateProcessedBy(msg);
                                    }
                                } finally {
                                    // CRITICAL: Only remove from processingMessages when ALL listeners have finished
                                    // This prevents race condition where message is re-processed while listeners are still running
                                    if (remainingListeners.decrementAndGet() == 0) {
                                        if (!running.get() && !listenerStarted.get()) {
                                            releaseUnhandled(msg);
                                        } else {
                                            // Move to recentlyCompletedMessages before removing from processingMessages
                                            recentlyCompletedMessages.put(msg.getMsgId(), System.currentTimeMillis());
                                            processingMessages.remove(msg.getMsgId());
                                        }
                                    }
                                }
                            });
                        }
                    } else if (running.get()) {
                        // it stays for a listener that is registered later, or expires (#683)
                        log.warn("incoming direct message for topic {} - no listener registered", msg.getTopic());
                    }
                }
                return true;  // Always keep listener registered - cleanup happens in terminate()
            });
            if (startUnlessTerminated(directMessagesMonitor)) {
                directMessagesMonitor.awaitReady(2, TimeUnit.SECONDS);
            }
            pollAndProcess();
        } else {
            // Use polling for both topic messages and DMs
            log.info("Start polling as changestreams are disabled");
            schedulePoll(() -> {
                try {
                    pollAndProcess();
                    pollAndProcessAllDms();
                    failingPolls.remove("dm_all");
                } catch (Throwable e) {
                    pollFailed("dm_all", e);
                }
            }, getPause());
        }
        // Without change streams, or with multithreadded=false, listeners run on the threads that
        // receive: a listener waiting for an answer may block the only one that would bring it (#619)
        if (!isUseChangeStream() || !isMultithreadded()) {
            startAnswerPoll();
        }

        // Signal that messaging is now ready (direct messages change stream is initialized)
        ready = true;
        readyLatch.countDown();
        log.info("MultiCollectionMessaging {} is now ready", senderId);
    }

    private static final String POLL_TASK = "messaging poll task";
    private static final String ANSWER_POLL_TASK = "awaited answers poll";

    private void startAnswerPoll() {
        synchronized (lifecycleLock) {
            if (terminated) {
                return;
            }

            answerPollPool = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().name("msg-answers-", 0).factory());
            answerPollPool.scheduleWithFixedDelay(() -> {
                try {
                    pollAwaitedAnswers();
                    failingPolls.remove(ANSWER_POLL_TASK);
                } catch (Throwable t) {
                    pollFailed(ANSWER_POLL_TASK, t);
                }
            }, getPause(), getPause(), TimeUnit.MILLISECONDS);
        }
    }

    /** Hands awaited answers to their waiters only: nothing here runs user code. */
    private void pollAwaitedAnswers() {
        List<MorphiumId> awaited = new ArrayList<>(waitingForAnswers.keySet());

        if (awaited.isEmpty() || !running.get()) {
            return;
        }

        String dmCollectionName = getDMCollectionName();

        for (Msg m : unreadable.readAll(morphium, dmCollectionName, getWindowSize(), excluded -> {
            var q = morphium.createQueryFor(Msg.class, dmCollectionName)
                    .f(processedByFieldName + ".0").notExists()
                    .f(Msg.Fields.inAnswerTo).in(awaited)
                    .f(Msg.Fields.msgId).nin(with(excluded, processingMessages));
            q.limit(getWindowSize());
            q.sort(Msg.Fields.priority, Msg.Fields.timestamp);
            return q;
        })) {
            if (isAwaitedAnswer(m) && !recentlyCompletedMessages.containsKey(m.getMsgId())) {
                deliverToWaiter(m);
            }
        }
    }
    private static final String TERMINATED_START = "MultiCollectionMessaging was terminated and cannot be started again";

    /** Schedules a periodic poll, unless terminate() has shut down the pool already. */
    private void schedulePoll(Runnable poll, int pause) {
        synchronized (lifecycleLock) {
            if (!terminated) {
                decouplePool.scheduleWithFixedDelay(poll, 1000, pause, TimeUnit.MILLISECONDS);
            }
        }
    }

    /**
     * The only way a monitor is started: either terminate() finds it afterwards and terminates it,
     * or it is terminated right here.
     */
    private boolean startUnlessTerminated(ChangeStreamMonitor monitor) {
        synchronized (lifecycleLock) {
            if (!terminated) {
                monitor.startAsync();
                return true;
            }
        }

        // never started, but registered as a shutdown listener by its constructor
        monitor.terminate();
        return false;
    }

    private boolean ignoreAfterTerminate(Object topics) {
        if (terminated) {
            log.warn("Messaging terminated - ignoring listener registration for topic(s) {}", topics);
        }

        return terminated;
    }

    private void pollTick() {
        // Process poll triggers - handle DMs and regular topics.
        // Regular topics are triggered by the shared lock monitor (lock deleted -> re-poll for exclusive msgs)
        // or by pollAndProcess itself when more messages are available.
        for (var entry : pollTrigger.entrySet()) {
            String name = entry.getKey();

            // taken before the poll: a trigger arriving during the poll is not lost
            if (entry.getValue().getAndSet(0) == 0) {
                continue;
            }

            try {
                if (name.equals("dm_all")) {
                    pollAndProcessAllDms();
                } else if (name.startsWith("dm_")) {
                    pollAndProcessDms(name.substring(3));
                } else {
                    pollAndProcess(name);
                }

                failingPolls.remove(name);
            } catch (Throwable t) {
                // repeated by the next run, after messagingPollPause
                entry.getValue().incrementAndGet();
                pollFailed(name, t);
            }
        }

        // Safety-net fallback polling when change streams are enabled.
        // The regular interval poll must ALWAYS run, even while streams are provably live:
        // messages can (re-)appear without any matching stream event - e.g. requeueing by
        // clearing processedBy via a plain DB update (the pipelines match insert /
        // lock_released only) - and must be found within the poll interval, before their
        // TTL expires. Stream liveness (heartbeat stamped on every watch reply) only ADDS
        // urgency: a stream falling silent is polled IMMEDIATELY instead of on the timer.
        if (isUseChangeStream() && running.get()) {
            long fallbackNow = System.currentTimeMillis();

            for (var topicName : monitorsByTopic.keySet()) {
                try {
                    boolean live = topicStreamsLive(topicName);
                    boolean wasLive = Boolean.TRUE.equals(fallbackStreamWasLive.put(topicName, live));
                    boolean justTurnedSuspect = wasLive && !live;
                    Long lastPoll = fallbackLastPoll.get(topicName);

                    if (justTurnedSuspect || lastPoll == null
                            || fallbackNow - lastPoll >= effectiveSettings.getMessagingFallbackPollInterval()) {
                        fallbackLastPoll.put(topicName, fallbackNow);
                        int rescued = pollAndProcess(topicName);

                        if (rescued > 0 && !live) {
                            log.info("Fallback poll picked up {} message(s) for topic '{}' while its change stream was silent", rescued, topicName);
                        }
                    }
                    failingPolls.remove(topicName);
                } catch (Throwable e) {
                    pollFailed(topicName, e);
                }
            }
        }
        // Direct messages (and answers) need the same safety net: a DM stream that is silent without
        // being re-established would else never be made up for
        if (isUseChangeStream() && running.get()) {
            try {
                ChangeStreamMonitor dm = directMessagesMonitor;
                boolean live = dm != null && dm.isStreamLive();
                boolean justTurnedSuspect = dmStreamWasLive && !live;
                dmStreamWasLive = live;
                long now = System.currentTimeMillis();

                if (justTurnedSuspect || now - lastDmFallbackPoll >= effectiveSettings.getMessagingFallbackPollInterval()) {
                    lastDmFallbackPoll = now;
                    pollDirectFallback();
                }

                failingPolls.remove("dm_all");
            } catch (Throwable e) {
                pollFailed("dm_all", e);
            }
        }

        Map<MorphiumId, CallbackRequest> cp = new HashMap<>(waitingForCallbacks); // copy to avoid concurrent
        // Modification in loop
        for (var entry : cp.entrySet()) {
            if (System.currentTimeMillis() - entry.getValue().timestamp > entry.getValue().ttl) {
                // callback timed out
                decouplePool.schedule(() -> {
                    waitingForCallbacks.remove(entry.getKey());
                }, 1000, TimeUnit.MILLISECONDS);
            }
        }

        // Cleanup recently completed messages that have expired
        long cleanupTime = System.currentTimeMillis();
        recentlyCompletedMessages.entrySet().removeIf(entry ->
                                 cleanupTime - entry.getValue() > RECENTLY_COMPLETED_RETENTION_MS);

        // Cleanup old broadcast tracking entries to prevent unbounded memory growth
        locallyProcessedBroadcastIds.entrySet().removeIf(entry ->
                                    cleanupTime - entry.getValue() > BROADCAST_TRACKING_RETENTION_MS);
    }

    private void pollFailed(String name, Throwable t) {
        // exception messages can quote document contents: only the class above DEBUG
        if (running.get() && failingPolls.add(name)) {
            log.warn("Poll '{}' failed with {} - retrying, further failures are logged at DEBUG until it works again",
                     name, t.getClass().getName());
        }

        log.debug("Poll '{}' failed", name, t);
    }

    @Override
    public void enableStatusInfoListener() {
        effectiveSettings.setMessagingStatusInfoListenerEnabled(true);
        addListenerForTopic(effectiveSettings.getMessagingStatusInfoListenerName(), statusInfoListener);
    }

    @Override
    public void disableStatusInfoListener() {
        effectiveSettings.setMessagingStatusInfoListenerEnabled(false);
        removeListenerForTopic(effectiveSettings.getMessagingStatusInfoListenerName(), statusInfoListener);
    }

    @Override
    public String getStatusInfoListenerName() {
        return effectiveSettings.getMessagingStatusInfoListenerName();
    }

    @Override
    public void setStatusInfoListenerName(String statusInfoListenerName) {
        effectiveSettings.setMessagingStatusInfoListenerName(statusInfoListenerName);
    }

    @Override
    public int getProcessingCount() {
        return threadPool.getActiveCount();
    }

    @Override
    public int getInProgressCount() {
        return getProcessingCount();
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
        return effectiveSettings.isMessagingStatusInfoListenerEnabled();
    }

    @Override
    public void setStatusInfoListenerEnabled(boolean statusInfoListenerEnabled) {
        if (statusInfoListenerEnabled) {
            // avoid duplication
            if (!listenersOf(effectiveSettings.getMessagingStatusInfoListenerName()).contains(statusInfoListener)) {
                addListenerForTopic(effectiveSettings.getMessagingStatusInfoListenerName(), statusInfoListener);
            }
        } else {
            removeListenerForTopic(effectiveSettings.getMessagingStatusInfoListenerName(), statusInfoListener);
        }
    }

    @Override
    public Map<String, List<String>> getListenerNames() {
        Map<String, List<String>> ret = new HashMap<>();
        for (var e : monitorsByTopic.entrySet()) {
            List<String> lst = new ArrayList<>();
            for (Map<MType, Object> l : e.getValue()) {
                MessageListener listener = (MessageListener) l.get(MType.listener);
                lst.add(listener.getClass().getName());
            }
            ret.put(e.getKey(), lst);
        }
        return ret;
    }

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

    @Override
    public long getPendingMessagesCount() {
        long sum = 0;
        for (var msgName : monitorsByTopic.keySet()) {
            Query<Msg> q1 = morphium.createQueryFor(Msg.class, getCollectionName(msgName));
            q1.f(Msg.Fields.sender).ne(getSenderId()).f(processedByFieldName + ".0").notExists();
            sum += q1.countAll();
        }
        return sum;
    }

    @Override
    public void removeMessage(Msg m) {
        morphium.delete(m, getCollectionName(m));
    }

    @Override
    public int getAsyncMessagesPending() {
        return waitingForCallbacks.size();
    }

    @Override
    public void pauseTopicProcessing(String name) {
        pausedTopics.add(name);
        pausedAt.putIfAbsent(name, System.currentTimeMillis());
    }

    @Override
    public List<String> getPausedTopics() {
        return new ArrayList<String>(pausedTopics);
    }

    @Override
    public Long unpauseTopicProcessing(String name) {
        pausedTopics.remove(name);
        Long started = pausedAt.remove(name);
        decouplePool.execute(() -> {
            if (!isUseChangeStream()) {
                pollAndProcess(name);
            }
            pollAndProcessDms(name);
        });
        if (started == null)
            return 0L;
        return System.currentTimeMillis() - started;
    }

    @Override
    public String getCollectionName() {
        return effectiveSettings.getMessageQueueName();
    }

    @Override
    public String getCollectionName(Msg m) {
        return getCollectionName(m.getTopic());
    }

    @Override
    public String getCollectionName(String n) {
        return (getCollectionName() + "_" + n).replaceAll("[\\s\\-/]", "").replaceAll("\\.", "_");
    }

    private MsgLock getLock(Msg m) {
        return morphium.findById(MsgLock.class, m.getMsgId(), getLockCollectionName(m.getTopic()));
    }

    @Override
    public String getLockCollectionName() {
        if (lockCollectionNames.get(".") == null) {
            lockCollectionNames.put(".", getCollectionName() + "_lck");
        }

        return lockCollectionNames.get(".");
    }

    @Override
    public String getLockCollectionName(Msg m) {
        return getLockCollectionName(m.getTopic());
    }

    @Override
    public String getLockCollectionName(String name) {
        if (lockCollectionNames.get(name) == null) {
            String v = getLockCollectionName() + "_" + name;
            v = v.replaceAll("[\\s\\-/]", "").replaceAll("\\.", "_");
            lockCollectionNames.put (name, v);
        }
        return lockCollectionNames.get(name);
    }

    private boolean lockMessage(Msg m, String lockId) {
        return lockMessage(m, lockId, null);
    }

    // private boolean lockMessage(MorphiumId id, String msgName, String lockId) {
    // MsgLock lck = new MsgLock(id);
    // lck.setLockId(lockId);
    // lck.setDeleteAt(new Date(System.currentTimeMillis() + 600000));
    // InsertMongoCommand cmd = null;

    // try {
    // cmd = new InsertMongoCommand(
    // morphium.getDriver().getPrimaryConnection(morphium.getWriteConcernForClass(MsgLock.class)));
    // cmd.setColl(getLockCollectionName(msgName)).setDb(morphium.getDatabase())
    // .setDocuments(List.of(morphium.getMapper().serialize(lck)));
    // cmd.execute();
    // return true;
    // } catch (Exception e) {
    // return false;
    // } finally {
    // if (cmd != null) {
    // cmd.releaseConnection();
    // }
    // }
    // }

    public boolean lockMessage(Msg m, String lockId, Date delAt) {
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
            cmd.setColl(getLockCollectionName(m)).setDb(morphium.getDatabase())
               .setDocuments(List.of(morphium.getMapper().serialize(lck)));
            cmd.execute();
            return true;
        } catch (Exception e) {
            log.info("LOCK: Failed to lock message {} in {}: {}", m.getMsgId(), getLockCollectionName(m), e.getMessage());
            return false;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    private void handleAnswer(Msg m) {
        if (networkRegistry != null && m.getTopic() != null && m.getTopic().equals(getStatusInfoListenerName())) {
            if (claimAnswer(m)) {
                networkRegistry.updateFrom(m);
                markAnswerAndRelease(m);
            }
            return;
        }

        if (deliverToWaiter(m)) {
            return;
        }

        if (pausedTopics.contains(m.getTopic()))
            return;
        final CallbackRequest cbr = waitingForCallbacks.get(m.getInAnswerTo());
        final Msg theMessage = m;

        if (cbr != null) {
            if (!claimAnswer(m)) {
                return;
            }

            AsyncMessageCallback cb = cbr.callback;
            Runnable cbRunnable = () -> {
                if (!running.get()) {
                    log.debug("Shutting down - not calling the answer callback");
                    return;
                }

                cb.incomingMessage(theMessage);
            };
            queueOrRun(cbRunnable);

            // Only exclusive requests are done after one answer; broadcasts keep the callback
            // registered so every responder's answer is delivered (matches SingleCollectionMessaging
            // and the sendAndAwaitAsync javadoc). The scheduled cleanup in sendAndAwaitAsync
            // removes the entry after timeoutInMs either way.
            if (cbr.theMessage.isExclusive()) {
                waitingForCallbacks.remove(m.getInAnswerTo());
            }

            markAnswerAndRelease(m);
        } else {
            // an answer, but no one is waiting for it
            processMessage(theMessage);
        }
    }

    /**
     * The fallback poll of the direct messages, for topics with a listener and for awaited answers.
     */
    private void pollDirectFallback() {
        for (String topic : monitorsByTopic.keySet()) {
            pollAndProcessDms(topic);
        }

        // answers carry the topic of their question, which needs no listener here
        pollAwaitedAnswers();

        if (waitingForCallbacks.isEmpty()) {
            return;
        }

        String dmCollectionName = getDMCollectionName();

        for (Msg m : unreadable.readAll(morphium, dmCollectionName, getWindowSize(), excluded ->
                 morphium.createQueryFor(Msg.class, dmCollectionName)
                 .f(Msg.Fields.inAnswerTo).in(new ArrayList<>(waitingForCallbacks.keySet()))
                 .f(processedByFieldName + ".0").notExists()
                 .f(Msg.Fields.msgId).nin(with(excluded, processingMessages))
                 .limit(getWindowSize()))) {
            if (waitingForCallbacks.containsKey(m.getInAnswerTo())) {
                handleAnswer(m);
            }
        }
    }

    /** @return true if the caller is the only one to deliver this answer now */
    private boolean claimAnswer(Msg m) {
        if (recentlyCompletedMessages.containsKey(m.getMsgId()) || !processingMessages.add(m.getMsgId())) {
            return false;
        }

        recentlyCompletedMessages.put(m.getMsgId(), System.currentTimeMillis());
        return true;
    }

    private void markAnswerAndRelease(Msg m) {
        String senderId = getSenderId();
        if (senderId != null && !m.getProcessedBy().contains(senderId)) {
            m.getProcessedBy().add(senderId);
        }

        try {
            persistPool.execute(() -> {
                try {
                    persistProcessedByMark(m);
                    checkDeleteAfterProcessing(m);
                } finally {
                    processingMessages.remove(m.getMsgId());
                }
            });
        } catch (RejectedExecutionException e) {
            log.debug("Terminated, answer {} stays unmarked", m.getMsgId());
            processingMessages.remove(m.getMsgId());
        }
    }

    /**
     * Hands an answer to the caller waiting for it, on the calling thread. The processed_by mark is
     * written by the persist pool: that write is majority-acked on MongoDB (easily 10ms+) and neither
     * the waiter nor the receiving thread must pay for it.
     *
     * @return true if somebody waits for this answer
     */
    private boolean deliverToWaiter(Msg m) {
        final Queue<Msg> answersForMessage = waitingForAnswers.get(m.getInAnswerTo());

        if (answersForMessage == null) {
            return false;
        }

        // change stream and polls can see the same answer at the same time
        if (!processingMessages.add(m.getMsgId())) {
            return true;
        }

        boolean handedOver = false;

        try {
            // marked first, so the delivered answer carries consistent metadata
            String senderId = getSenderId();
            if (senderId != null && !m.getProcessedBy().contains(senderId)) {
                m.getProcessedBy().add(senderId);
            }

            if (!answersForMessage.contains(m)) {
                answersForMessage.add(m);
            }

            // an answer that reached its waiter never goes to a topic listener, also if a poll read it before the mark
            recentlyCompletedMessages.put(m.getMsgId(), System.currentTimeMillis());

            persistPool.execute(() -> {
                try {
                    persistProcessedByMark(m);
                    checkDeleteAfterProcessing(m);
                } finally {
                    processingMessages.remove(m.getMsgId());
                }
            });
            handedOver = true;
        } catch (RejectedExecutionException e) {
            log.debug("Terminated, answer {} stays unmarked", m.getMsgId());
        } finally {
            if (!handedOver) {
                processingMessages.remove(m.getMsgId());
            }
        }

        return true;
    }

    /** status answers go to the registry, see handleAnswer() */
    private boolean isAwaitedAnswer(Msg m) {
        return m.isAnswer() && waitingForAnswers.containsKey(m.getInAnswerTo())
               && !(networkRegistry != null && getStatusInfoListenerName().equals(m.getTopic()));
    }

    private void processMessage(Msg m) {
        processMessage(m, false);
    }

    /**
     * Process a message with all registered listeners for its topic.
     * @param m the message to process
     * @param alreadyTracked if true, the message is already in processingMessages (caller did atomic add)
     */
    @SuppressWarnings("unchecked")
    private void processMessage(Msg m, boolean alreadyTracked) {
        // one snapshot per message: listeners can be removed concurrently
        var listeners = listenersOf(m.getTopic());

        if (listeners.isEmpty()) {
            // log.error("I {} Got a message I do not have a listener configured for: {}!",
            // getSenderId(), m.getName());
            if (alreadyTracked) {
                releaseOwnLock(m);
                processingMessages.remove(m.getMsgId());
            }
            return; // cannot process message, as there is no listener? HOW?
        }

        // Check if recently completed - prevents race condition where poll query was built
        // before processedBy was updated, but message was just processed
        if (recentlyCompletedMessages.containsKey(m.getMsgId())) {
            if (alreadyTracked) {
                processingMessages.remove(m.getMsgId());
            }
            return;  // Skip - recently processed
        }

        // Claim first: only the claim holder may set the permanent broadcast dedup marker.
        // alreadyTracked=true means the caller (topic pollAndProcess) already holds the claim,
        // so the add is skipped and the marker check below runs only on that one holder.
        if (!alreadyTracked && !processingMessages.add(m.getMsgId())) {
            return;  // Already being processed (claim held elsewhere)
        }

        // Then the permanent broadcast marker - only now that we hold the claim.
        if (!m.isExclusive()) {
            if (locallyProcessedBroadcastIds.putIfAbsent(m.getMsgId(), System.currentTimeMillis()) != null) {
                // This broadcast was already fully processed on this instance. We hold the claim
                // here in both call modes (taken by the caller with alreadyTracked, or just above),
                // so the release is unconditional - a leftover would leak the msgId in
                // processingMessages for ever, which every DM poll carries as a nin() entry.
                processingMessages.remove(m.getMsgId());
                return;  // Already processed this broadcast
            }
        }

        if (m.getTopic() != null && m.getTopic().equals(getStatusInfoListenerName())) {
            log.info("Status topic message {} (answer={}) seen by {} listeners on {}", m.getMsgId(), m.isAnswer(), listeners.size(), getSenderId());
        }

        // Use atomic counter to track when all listeners have finished
        var remainingListeners = new java.util.concurrent.atomic.AtomicInteger(listeners.size());
        var listenerStarted = new AtomicBoolean();

        for (MessageListener l : listeners) {
            Runnable r = () -> {
                Msg current = m; // morphium.reread(m, getCollectionName(m));
                try {
                    if (current == null) {
                        log.info("Reread failed");
                        return;
                    }

                    if (!running.get()) {
                        log.debug("Shutting down - not calling the listener");
                        return;
                    }

                    if (current.getProcessedBy().contains(getSenderId())) {
                        // Don't unlock here - let lock timeout naturally
                        return;
                    }

                    if (pausedTopics.contains(current.getTopic()))
                        return;

                    if (l.markAsProcessedBeforeExec()) {
                        updateProcessedBy(current);
                    }
                    // terminate() may have run during the write above
                    if (!running.get()) {
                        if (l.markAsProcessedBeforeExec()) {
                            revertProcessedByMark(current);
                        }
                        return;
                    }
                    listenerStarted.set(true);
                    var ret = l.onMessage(this, current);
                    if (!running.get())
                        return;
                    if (effectiveSettings.isAutoAnswer() && ret == null) {
                        ret = new Msg(current.getTopic(), "received", "");

                    }
                    if (!checkDeleteAfterProcessing(current) && !l.markAsProcessedBeforeExec()) {
                        updateProcessedBy(current);
                    }

                    if (ret != null) {
                        ret.setSender(getSenderId());
                        ret.setRecipient(current.getSender());
                        ret.setInAnswerTo(current.getMsgId());
                        sendMessage(ret);
                    }
                    // Delete lock after successful exclusive message processing
                    // This is safe because processed_by has already been updated,
                    // so even if another instance reads the message, they'll see our ID
                    if (current.isExclusive()) {
                        unlock(current);
                    }
                } catch (MessageRejectedException mre) {
                    log.warn("Message rejected");
                    // Allow retry for rejected broadcasts
                    if (!current.isExclusive()) {
                        locallyProcessedBroadcastIds.remove(current.getMsgId());
                    }
                    updateProcessedBy(current);
                    unlock(current);
                } catch (Throwable err) {
                    log.error("Error during message processing", err);
                    unlock(current);
                } finally {
                    // CRITICAL: Only remove from processingMessages when ALL listeners have finished
                    // This prevents race condition where message is re-processed while listeners are still running
                    if (remainingListeners.decrementAndGet() == 0) {
                        if (!running.get() && !listenerStarted.get()) {
                            releaseUnhandled(m);
                        } else {
                            // Move to recentlyCompletedMessages before removing from processingMessages
                            // This prevents race condition where a poll query built before processedBy update
                            // returns this message after we remove it from processingMessages
                            recentlyCompletedMessages.put(m.getMsgId(), System.currentTimeMillis());
                            processingMessages.remove(m.getMsgId());
                        }
                    }
                }
            };
            queueOrRun(r);

        }
    }

    @SuppressWarnings("unchecked")
    private void pollAndProcessDms(String name) {
        String dmCollectionName = getDMCollectionName();
        int window = getWindowSize();
        int seen = 0;
        boolean more = false;
        for (Msg m : unreadable.readAll(morphium, dmCollectionName, window + 1, excluded -> {
            var q = morphium.createQueryFor(Msg.class, dmCollectionName).f(processedByFieldName + ".0").notExists() // not processed
                    .f(Msg.Fields.topic).nin(getPausedTopics())
                    .f(Msg.Fields.topic).eq(name).f(Msg.Fields.msgId).nin(with(excluded, processingMessages));
            q.limit(window + 1);
            return q;
        })) {
            if (seen >= window) {
                more = true;
                break;
            }
            var listeners = listenersOf(m.getTopic());

            // listener removed meanwhile: leave the message, do not count it (no re-trigger)
            if (listeners.isEmpty() && !m.isAnswer()) {
                continue;
            }

            if (isAwaitedAnswer(m)) {
                if (!recentlyCompletedMessages.containsKey(m.getMsgId())) {
                    deliverToWaiter(m);
                }

                seen++;
                continue;
            }

            for (int i = 0; i < Math.max(1, listeners.size()); i++) {
                queueOrRun(() -> {
                    if (!running.get()) {
                        return;
                    }

                    if (m.isAnswer()) {
                        handleAnswer(m);
                    } else {
                        processMessage(m);
                    }
                });
            }
            seen++;
        }
        if (more) {
            pollTrigger.putIfAbsent("dm_" + name, new AtomicInteger(0));
            pollTrigger.get("dm_" + name).incrementAndGet();
        }
    }

    /**
     * Poll and process all direct messages (used when change streams are disabled).
     * Unlike pollAndProcessDms which filters by topic, this processes all DMs for this recipient: the answers, and the messages of
     * topics with a listener. The others are left out by the query, so that they do not fill the window (#683).
     */
    private void pollAndProcessAllDms() {
        if (!running.get())
            return;

        String dmCollectionName = getDMCollectionName();
        // Query for unprocessed messages in DM collection
        // Exclude messages already being processed or recently completed
        int window = getWindowSize();
        int seen = 0;
        boolean more = false;

        for (Msg m : unreadable.readAll(morphium, dmCollectionName, window + 1, excluded -> {
            var q = morphium.createQueryFor(Msg.class, dmCollectionName)
                    .f(processedByFieldName + ".0").notExists() // not processed
                    .f(Msg.Fields.msgId).nin(with(excluded, processingMessages));
            q.or(morphium.createQueryFor(Msg.class, dmCollectionName).f(Msg.Fields.inAnswerTo).ne(null),
                 morphium.createQueryFor(Msg.class, dmCollectionName).f(Msg.Fields.topic).in(new ArrayList<>(monitorsByTopic.keySet())));
            q.limit(window + 1);
            q.sort(Msg.Fields.priority, Msg.Fields.timestamp);
            return q;
        })) {
            if (seen >= window) {
                more = true;
                break;
            }

            if (isAwaitedAnswer(m) && !recentlyCompletedMessages.containsKey(m.getMsgId())) {
                deliverToWaiter(m);
                seen++;
                continue;
            }

            // Skip paused topics
            if (pausedTopics.contains(m.getTopic())) {
                continue;
            }

            // Skip if recently completed (prevents duplicate processing due to query timing)
            if (recentlyCompletedMessages.containsKey(m.getMsgId())) {
                continue;
            }

            // Skip if already being processed (check without adding)
            if (processingMessages.contains(m.getMsgId())) {
                continue;
            }

            log.debug("DM polling found message {} (answer={})", m.getMsgId(), m.isAnswer());

            // Let handleAnswer/processMessage manage their own processingMessages tracking
            queueOrRun(() -> {
                if (!running.get()) {
                    return;
                }

                if (m.isAnswer()) {
                    handleAnswer(m);
                } else if (monitorsByTopic.containsKey(m.getTopic())) {
                    processMessage(m);
                }
            });
            seen++;
        }

        // Trigger more polling if there are additional messages
        if (more) {
            pollTrigger.putIfAbsent("dm_all", new AtomicInteger(0));
            pollTrigger.get("dm_all").incrementAndGet();
        }
    }

    /**
     * A topic's delivery is provably healthy only if EVERY change stream monitor subscribed
     * to it reports a fresh server-reply heartbeat - one silent stream means one listener
     * that may be missing messages, and the fallback poll delivers to all of them.
     * No monitors (yet) counts as not live, so callers poll conservatively.
     * Public also for diagnostics/monitoring.
     */
    public boolean topicStreamsLive(String topicName) {
        List<Map<MType, Object>> entries = monitorsByTopic.get(topicName);

        if (entries == null || entries.isEmpty()) {
            return false;
        }

        for (var entry : new ArrayList<>(entries)) {
            var cm = (ChangeStreamMonitor) entry.get(MType.monitor);

            if (cm == null || !cm.isStreamLive()) {
                return false;
            }
        }

        return true;
    }

    /** @return number of messages picked up (dispatched or answered) by this poll */
    private int pollAndProcess(String msgName) {
        if (!running.get())
            return 0;
        // log.debug("PollAndProcess for topic {} - processingMessages: {}", msgName, processingMessages.size());
        // Use more efficient query patterns
        List<MorphiumId> processingIds = new ArrayList<>(processingMessages);

        int window = getWindowSize();
        if (!running.get())
            return 0;
        int seen = 0;
        boolean more = false;
        String collectionName = getCollectionName(msgName);
        for (Msg m : unreadable.readAll(morphium, collectionName, window + 1, excluded -> {
            Query<Msg> q1 = morphium.createQueryFor(Msg.class, getCollectionName(msgName));
            q1.f(Msg.Fields.exclusive).eq(true) // exclusive message
              .f(processedByFieldName + ".0").notExists() // not processed yet (more efficient than eq(null))
              .f(Msg.Fields.sender).ne(getSenderId()); // not sent by me
            if (!processingIds.isEmpty()) {
                q1.f(Msg.Fields.msgId).nin(processingIds); // not processed by me
            }

            Query<Msg> q2 = morphium.createQueryFor(Msg.class, getCollectionName(msgName));
            q2.f(Msg.Fields.exclusive).eq(false) // non-exclusive message
              .f(processedByFieldName).ne(getSenderId()) // not processed by me
              .f(Msg.Fields.sender).ne(getSenderId()); // not sent by me
            if (!processingIds.isEmpty()) {
                q2.f(Msg.Fields.msgId).nin(processingIds); // not processing already
            }

            Query<Msg> q = morphium.createQueryFor(Msg.class, getCollectionName(msgName));
            q.sort(Msg.Fields.priority);
            q.or(q1, q2);
            if (!excluded.isEmpty()) {
                q.f(Msg.Fields.msgId).nin(excluded); // documents that cannot be read
            }
            q.limit(window + 1);
            return q;
        })) {
            if (seen >= window) {
                more = true;
                break;
            }
            if (m.isTimingOut() && System.currentTimeMillis() - m.getTimestamp() > m.getTtl()) {
                log.debug("deleting outdated message");
                morphium.delete(m);
                continue;
            }
            if (pausedTopics.contains(m.getTopic())) {
                // paused
                continue;
            }
            // Check answers
            if (m.isAnswer()) {
                handleAnswer(m);
            } else {
                // happens if pausing is enabled during processing!
                if (pausedTopics.contains(m.getTopic())) {
                    continue;
                }
                if (m.getRecipients() != null && !m.getRecipients().isEmpty()
                        && !m.getRecipients().contains(getSenderId())) {
                    // message not for me
                    log.warn("Got direct message not for me? Recipients: {}", m.getRecipients());
                    continue;
                }

                // Check if recently completed - prevents race condition where poll query was built
                // before processedBy was updated, but message was just processed
                if (recentlyCompletedMessages.containsKey(m.getMsgId())) {
                    continue;  // Skip - recently processed
                }

                // For broadcast messages, check permanent tracking
                if (!m.isExclusive() && locallyProcessedBroadcastIds.containsKey(m.getMsgId())) {
                    continue;  // Already processed this broadcast
                }

                // Use atomic add to claim the message for processing BEFORE locking
                // This prevents race condition with change stream listener
                if (!processingMessages.add(m.getMsgId())) {
                    continue;  // Skip - already being processed by CSM or another poll
                }

                Msg claimed = m;
                boolean locked = false;
                boolean handedOver = false;

                try {
                    if (m.isExclusive()) {
                        // set before the call: a throw can come after the lock was written
                        // (releaseOwnLock only removes a lock of this instance)
                        locked = true;
                        if (!lockMessage(m, getSenderId())) {
                            locked = false;
                            continue;
                        }
                        // Messages can be queued/seen before the exclusive lock exists. If another instance already
                        // processed and unlocked, a stale queued message could otherwise be processed again.
                        // Re-fetch to ensure processed_by state is current.
                        // CRITICAL: Use PRIMARY read preference to avoid stale reads from replicas
                        Msg fresh = null;
                        try {
                            var freshQuery = morphium.createQueryFor(Msg.class)
                                             .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                                             .f("_id").eq(m.getMsgId());
                            freshQuery.setCollectionName(getStorageCollectionNameForMessage(m));
                            fresh = unreadable.readOne(morphium, freshQuery.getCollectionName(), freshQuery);
                        } catch (Exception ignored) {
                        }

                        if (fresh == null || (fresh.getProcessedBy() != null && !fresh.getProcessedBy().isEmpty())) {
                            continue;
                        }

                        m = fresh;
                    }
                    processMessage(m, true);  // true = already tracked in processingMessages
                    handedOver = true;
                } finally {
                    if (!handedOver) {
                        if (locked) {
                            releaseOwnLock(claimed);
                        }

                        // without this the next poll would exclude the message
                        locallyProcessedBroadcastIds.remove(claimed.getMsgId());
                        processingMessages.remove(claimed.getMsgId());
                    }
                }
            }
            seen++;
        }
        if (more) {
            pollTrigger.putIfAbsent(msgName, new AtomicInteger(0));
            pollTrigger.get(msgName).incrementAndGet();
        }

        return seen;
    }

    private boolean checkDeleteAfterProcessing(Msg message) {
        String collName = getStorageCollectionNameForMessage(message);
        if (message.isDeleteAfterProcessing()) {
            if (message.getDeleteAfterProcessingTime() == 0) {
                morphium.delete(message, collName);
                // unlock(message);
                return true;
            } else {
                message.setDeleteAt(new Date(System.currentTimeMillis() + message.getDeleteAfterProcessingTime()));
                String deleteAtField = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.deleteAt.name());
                try {
                    morphium.setInEntity(message, collName, deleteAtField,
                                     new Date(System.currentTimeMillis() + message.getDeleteAfterProcessingTime()), false, null);
                } catch (MorphiumDriverException e) {
                    // the deleteAt mark is best effort (a MongoDB TTL index or the scheduled cleanup removes the message anyway); it must not skip the rest
                    log.warn("Could not set deleteAt of a processed message: {}", e.getMessage());
                }

                // MongoDB TTL cleanup is not instantaneous (monitor runs periodically); schedule best-effort cleanup.
                long deleteDelay = Math.max(0, message.getDeleteAfterProcessingTime()) + TimeUnit.SECONDS.toMillis(1);
                if (decouplePool != null) {
                    decouplePool.schedule(() -> {
                        if (!running.get() || morphium == null || morphium.getDriver() == null) {
                            return;
                        }

                        try {
                            morphium.createQueryFor(Msg.class, collName)
                                    .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                                    .f("_id").eq(message.getMsgId())
                                    .remove();
                        } catch (Exception ignored) {
                        }
                    }, deleteDelay, TimeUnit.MILLISECONDS);
                }

                if (message.isExclusive()) {
                    morphium.createQueryFor(MsgLock.class, getLockCollectionName(message)).f("_id")
                            .eq(message.getMsgId())
                            .setRaiseOnWriteErrors(false) // best effort: the scheduled cleanup below removes the lock anyway
                            .set(MsgLock.Fields.deleteAt,
                                 new Date(System.currentTimeMillis() + message.getDeleteAfterProcessingTime()));

                    if (decouplePool != null) {
                        decouplePool.schedule(() -> {
                            if (!running.get() || morphium == null || morphium.getDriver() == null) {
                                return;
                            }

                            try {
                                morphium.createQueryFor(MsgLock.class, getLockCollectionName(message))
                                        .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                                        .f("_id").eq(message.getMsgId())
                                        .remove();
                            } catch (Exception ignored) {
                            }
                        }, deleteDelay, TimeUnit.MILLISECONDS);
                    }
                }
            }
        }
        return false;
    }

    private void queueOrRun(Runnable r) {
        if (effectiveSettings.isMessagingMultithreadded()) {
            try {
                if (threadPool == null) {
                    throw new RejectedExecutionException("thread pool is shut down");
                }

                threadPool.execute(r);
            } catch (Throwable t) {
                // If thread pool execution fails (e.g., executor shutdown), run synchronously so that
                // the cleanup happens - every task checks 'running' before it calls a listener
                if (running.get()) {
                    log.warn("Thread pool execution failed, running synchronously: {}", t.getMessage());
                } else {
                    log.debug("Shutting down, running task synchronously for its cleanup");
                }

                try {
                    synchronized (this) {
                        r.run();
                    }
                } catch (Throwable inner) {
                    log.error("Error running task synchronously after thread pool failure", inner);
                }
            }
        } else {
            synchronized (this) {
                r.run();
            }
        }
    }

    private static List<Object> with(List<Object> excluded, Collection<MorphiumId> processing) {
        excluded.addAll(processing);
        return excluded;
    }

    private void pollAndProcess() {
        for (String name : monitorsByTopic.keySet()) {
            // one failing topic must not keep the others from being polled
            try {
                pollAndProcess(name);
                failingPolls.remove(name);
            } catch (Throwable t) {
                pollFailed(name, t);
            }
        }
    }

    private String getStorageCollectionNameForMessage(Msg msg) {
        if (msg == null) {
            return null;
        }

        if (msg.getRecipients() != null && !msg.getRecipients().isEmpty()) {
            return getDMCollectionName(getSenderId());
        }

        return getCollectionName(msg);
    }

    /**
     * DB-only companion to updateProcessedBy for the answer fast path: the local Msg object has
     * already been marked (so the delivered answer carries consistent metadata) and only the
     * $addToSet write remains. Deliberately no local-contains shortcut - the local list was just
     * mutated, the write must still be attempted. $addToSet is idempotent, so a concurrent mark
     * or an already-deleted message (deleteAfterProcessing race) is harmless.
     */
    private void persistProcessedByMark(Msg msg) {
        String id = getSenderId();
        if (msg == null || id == null) {
            return;
        }

        Object queryId = msg.getMsgId();
        if (queryId instanceof MorphiumId) {
            queryId = new org.bson.types.ObjectId(((MorphiumId) queryId).getBytes());
        }
        String collName = getStorageCollectionNameForMessage(msg);
        Query<Msg> idq = morphium.createQueryFor(Msg.class, collName);
        idq.f("_id").eq(queryId);
        UpdateMongoCommand cmd = null;

        try {
            cmd = new UpdateMongoCommand(
                            morphium.getDriver().getPrimaryConnection(getMorphium().getWriteConcernForClass(Msg.class)));
            cmd.setColl(collName).setDb(morphium.getDatabase());
            cmd.addUpdate(idq.toQueryObject(), Doc.of("$addToSet", Doc.of(processedByFieldName, id)),
                          null, false, false, null, null, null);
            if (!running.get())
                return; // this happens during tests mainly
            Map<String, Object> ret = cmd.execute();
            cmd.releaseConnection();
            cmd = null;

            // legacy null-field shape surfaces as a write error on mongod (#291)
            if (ret.get("writeErrors") != null) {
                LegacyProcessedByRepair.repairNullField(morphium, collName, queryId, processedByFieldName, id);
            }
        } catch (MorphiumDriverException e) {
            if (LegacyProcessedByRepair.repairNullField(morphium, collName, queryId, processedByFieldName, id)) {
                return;
            }
            log.error("Error persisting processed_by mark for answer " + msg.getMsgId(), e);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    private void updateProcessedBy(Msg msg) {
        if (msg == null) {
            return;
        }

        String id = getSenderId();
        if (id == null) {
            return;
        }

        if (msg.getProcessedBy().contains(id)) {
            return;
        }

        Object queryId = msg.getMsgId();
        if (queryId instanceof MorphiumId) {
            queryId = new org.bson.types.ObjectId(((MorphiumId) queryId).getBytes());
        }
        String collName = getStorageCollectionNameForMessage(msg);
        Query<Msg> idq = morphium.createQueryFor(Msg.class, collName);
        idq.f("_id").eq(queryId);
        Map<String, Object> qobj = idq.toQueryObject();
        Map<String, Object> set = Doc.of(processedByFieldName, id);
        Map<String, Object> update = Doc.of("$addToSet", set);
        UpdateMongoCommand cmd = null;

        try {
            cmd = new UpdateMongoCommand(
                            morphium.getDriver().getPrimaryConnection(getMorphium().getWriteConcernForClass(Msg.class)));
            cmd.setColl(collName).setDb(morphium.getDatabase());
            cmd.addUpdate(qobj, update, null, false, false, null, null, null);
            if (!running.get())
                return; // this happens during tests mainly
            Map<String, Object> ret = cmd.execute();
            cmd.releaseConnection();
            cmd = null;

            Object nModified = ret.get("nModified");
            boolean modified = nModified instanceof Number && ((Number) nModified).intValue() > 0;

            if (!modified) {
                // Could be already updated by another thread; re-read to be sure.
                if (morphium.reread(msg, collName) == null) {
                    return;
                }
                if (!msg.getProcessedBy().contains(id)) {
                    // Legacy/foreign document with an explicit processed_by: null - the
                    // $addToSet was rejected by mongod as a write error (#291).
                    if (LegacyProcessedByRepair.repairNullField(morphium, collName, queryId, processedByFieldName, id)) {
                        msg.getProcessedBy().add(id);
                        return;
                    }
                    log.warn("{}: Could not update processed_by in msg {}", id, msg.getMsgId());
                }
                return;
            }

            msg.getProcessedBy().add(id);
        } catch (MorphiumDriverException e) {
            // The InMemoryDriver surfaces the $addToSet-on-null rejection as an exception
            // rather than a write error - same legacy-document case, same repair (#291).
            if (LegacyProcessedByRepair.repairNullField(morphium, collName, queryId, processedByFieldName, id)) {
                msg.getProcessedBy().add(id);
                return;
            }
            log.error("Error updating processed by - this might lead to duplicate execution!", e);
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    @Override
    public void addListenerForTopic(String n, MessageListener l) {
        if (ignoreAfterTerminate(n)) {
            return;
        }

        // Start monitor first, then do DB calls while cursor is establishing
        var monitors = createTopicMonitorsLight(n, l);
        var cm = (ChangeStreamMonitor) monitors.get(MType.monitor);
        if (!startUnlessTerminated(cm)) {
            return;
        }
        // DB calls (ensureIndices, registerTopic) happen while cursor connects
        try {
            morphium.ensureIndicesFor(Msg.class, getCollectionName(n));
        } catch (Exception e) {
            log.warn("Could not ensure indices for {}: {} - will retry later", getCollectionName(n), e.getMessage());
        }
        registerTopicWithPoppyDB(n);
        // Wait for cursor to be ready (returns immediately if already established)
        cm.awaitReady(10, TimeUnit.SECONDS);
        pollAndProcess(n);
        requestDirectPoll(n);
    }

    /** direct messages may have come before the listener (#683) */
    private void requestDirectPoll(String topic) {
        pollTrigger.computeIfAbsent("dm_" + topic, k -> new AtomicInteger(0)).incrementAndGet();
    }

    @Override
    public void addListenersForTopics(Map<String, MessageListener> listeners) {
        if (listeners.isEmpty() || ignoreAfterTerminate(listeners.keySet())) return;
        if (listeners.size() == 1) {
            var entry = listeners.entrySet().iterator().next();
            addListenerForTopic(entry.getKey(), entry.getValue());
            return;
        }

        log.info("Batch-registering {} topic listeners in parallel", listeners.size());
        long startTime = System.currentTimeMillis();

        // Phase 1: Create all monitors WITHOUT DB calls (no ensureIndices, no registerTopic).
        Map<String, Map<MType, Object>> allMonitors = new LinkedHashMap<>();
        for (var entry : listeners.entrySet()) {
            allMonitors.put(entry.getKey(), createTopicMonitorsLight(entry.getKey(), entry.getValue()));
        }
        log.info("Phase 1: Created {} monitor pairs in {}ms", allMonitors.size(), System.currentTimeMillis() - startTime);

        // Phase 2: Start ALL message monitors async (no waiting per monitor).
        // Lock monitors are omitted to halve connection count - fallback polling handles lock releases.
        List<ChangeStreamMonitor> allCsm = new ArrayList<>();
        for (var entry : allMonitors.values()) {
            var cm = (ChangeStreamMonitor) entry.get(MType.monitor);
            if (startUnlessTerminated(cm)) {
                allCsm.add(cm);
            }
        }
        log.info("Phase 2: Started {} monitors in {}ms", allCsm.size(), System.currentTimeMillis() - startTime);

        // Phase 3: Register topics with PoppyDB and poll for existing messages.
        // Done in a background thread to not block startup - monitors are already receiving
        // new messages via change streams.
        final var topicNames = new ArrayList<>(allMonitors.keySet());
        Thread.ofPlatform().name("mcm-batch-init").start(() -> {
            // Wait for all monitors to establish their change stream cursors
            // (returns immediately per monitor once cursor is ready, max 10s timeout)
            for (var csm : allCsm) {
                csm.awaitReady(10, TimeUnit.SECONDS);
            }
            log.info("Phase 3: Registering {} topics with PoppyDB and polling", topicNames.size());
            for (var topicName : topicNames) {
                if (terminated) return;
                registerTopicWithPoppyDB(topicName);
            }
            for (var topicName : topicNames) {
                if (terminated) return;
                requestDirectPoll(topicName);
                try {
                    pollAndProcess(topicName);
                } catch (Exception e) {
                    log.debug("Initial poll for {} failed: {}", topicName, e.getMessage());
                }
            }
            log.info("Phase 3: Background init completed in {}ms", System.currentTimeMillis() - startTime);
        });

        log.info("Batch registration of {} topics completed in {}ms (background init pending)", listeners.size(),
            System.currentTimeMillis() - startTime);
    }

    /**
     * Create monitors for a topic without starting them. Handles index creation,
     * PoppyDB registration, and monitor setup.
     */
    private Map<MType, Object> createTopicMonitors(String n, MessageListener l) {
        var monitors = createTopicMonitorsLight(n, l);
        try {
            morphium.ensureIndicesFor(Msg.class, getCollectionName(n));
        } catch (Exception e) {
            log.warn("Could not ensure indices for {}: {} - will retry later", getCollectionName(n), e.getMessage());
        }
        registerTopicWithPoppyDB(n);
        return monitors;
    }

    /**
     * Create monitors for a topic without starting them and WITHOUT DB calls.
     * Used by batch registration to avoid connection pool exhaustion.
     */
    @SuppressWarnings("unchecked")
    private Map<MType, Object> createTopicMonitorsLight(String n, MessageListener l) {
        Map<String, Object> match = new LinkedHashMap<>();
        Map<String, Object> in = new LinkedHashMap<>();
        // Accept "insert" (new messages) and "lock_released" (PoppyDB pushes this when
        // a lock is deleted, so we can re-poll for exclusive messages without a separate connection)
        in.put("$in", Arrays.asList("insert", "lock_released"));
        match.put("operationType", in);
        // Also accept REQUEUE updates: clearing processedBy via a plain DB update makes a
        // message pending again but produces no insert event. The requeue signature is
        // updateDescription.updatedFields.processed_by set to an EMPTY array ($size 0) -
        // normal processing marks use positional keys (processed_by.0, ...) and stay filtered.
        Map<String, Object> requeue = new LinkedHashMap<>();
        requeue.put("operationType", "update");
        requeue.put("updateDescription.updatedFields." + processedByFieldName, UtilsMap.of("$size", 0));
        var pipeline = new ArrayList<Map<String, Object>>();
        pipeline.add(UtilsMap.of("$match", UtilsMap.of("$or", Arrays.asList(match, requeue))));
        ChangeStreamMonitor cm = new ChangeStreamMonitor(morphium, getCollectionName(n), false,
            effectiveSettings.getMessagingPollPause(),
            pipeline);
        // Whenever the watch is (re-)established, poll once: messages inserted while the
        // stream was down are invisible to the new stream (it starts at "now" unless a resume
        // token was available) - without this, they wait for the coarse fallback poll.
        cm.addWatchEstablishedListener(() -> {
            pollTrigger.putIfAbsent(n, new AtomicInteger(0));
            pollTrigger.get(n).incrementAndGet();
        });
        cm.addListener((evt) -> {
            // CRITICAL: Always return true to keep the listener registered
            if (!running.get()) {
                return true;
            }

            // PoppyDB sends "lock_released" when a lock is deleted on the lock collection.
            // Trigger a re-poll so exclusive messages can be picked up by another subscriber.
            if ("lock_released".equals(evt.getOperationType())) {
                log.debug("CSM: Lock released event for topic {}, triggering re-poll", n);
                pollTrigger.putIfAbsent(n, new AtomicInteger(0));
                pollTrigger.get(n).incrementAndGet();
                return true;
            }

            // Requeue update (processedBy cleared, see pipeline): the message is pending again
            // but there is no fullDocument here - trigger a poll to pick it up.
            if ("update".equals(evt.getOperationType())) {
                log.debug("CSM: Requeue update event for topic {}, triggering re-poll", n);
                pollTrigger.putIfAbsent(n, new AtomicInteger(0));
                pollTrigger.get(n).incrementAndGet();
                return true;
            }

            // Normal insert event - process the message
            Map<String, Object> map = evt.getFullDocument();

            if (map == null) {
                log.warn("CSM: Change stream event has null fullDocument - skipping");
                return true;
            }

            if (pausedTopics.contains(map.get(Msg.Fields.topic.name()))) {
                log.info("CSM: Topic {} paused", map.get("name"));
                // paused
                return true;
            }

            Msg doc = unreadable.map(morphium, getCollectionName(n), map);
            if (doc == null) {
                return true;
            }
            if (doc.getSender().equals(getSenderId())) {
                log.info("CSM: Message from self, skipping. sender={} getSenderId={}", doc.getSender(), getSenderId());
                return true;
            }

            // Check if recently completed - prevents race condition where fallback poll
            // or change stream delivers a message that was just processed
            if (recentlyCompletedMessages.containsKey(doc.getMsgId())) {
                log.info("CSM: Message {} recently completed, skipping", doc.getMsgId());
                return true;
            }

            // Claim first: only the claim holder may set the permanent broadcast marker.
            if (!processingMessages.add(doc.getMsgId())) {
                log.info("CSM: could not add {} to processingMessages - already processing", doc.getMsgId());
                return true;
            }

            // Then the permanent broadcast dedup marker - only now that we hold the claim.
            if (!doc.isExclusive()) {
                if (locallyProcessedBroadcastIds.putIfAbsent(doc.getMsgId(), System.currentTimeMillis()) != null) {
                    // The marker is the permanent dedup authority: seeing one means this broadcast
                    // was already fully processed on this instance, so the claim we just took is
                    // released and the message is skipped here (the marker, not the message's
                    // exclusive flag, decides).
                    processingMessages.remove(doc.getMsgId());
                    log.info("CSM: Broadcast {} already processed, skipping", doc.getMsgId());
                    return true;  // Already processed this broadcast
                }
            }
            log.info("CSM: Queueing message {} for processing", doc.getMsgId());

            Runnable r = () -> {
                // Only set when the message was actually handed to the listener. Early skips
                // (already processed by someone else, lock lost, reread failed) must NOT mark
                // the message "recently completed" - that would make polls ignore it for
                // RECENTLY_COMPLETED_RETENTION_MS and break requeueing (processedBy cleared
                // externally while the skip-marker is still active).
                boolean handledHere = false;
                try {
                    if (!running.get()) {
                        log.debug("Shutting down - not processing message {}", doc.getMsgId());
                        return;
                    }

                    log.info("CSM-PROC: Starting processing of message {}", doc.getMsgId());
                    // Message already added to processingMessages above
                    // Ensure removal happens in ALL code paths via outer finally block
                    Msg current = doc;
                    if (doc.isExclusive()) {
                        // Check if already processed before attempting to lock
                        if (doc.getProcessedBy() != null && !doc.getProcessedBy().isEmpty()) {
                            log.info("CSM-PROC: Message {} already has processedBy, skipping", doc.getMsgId());
                            return;
                        }
                        log.info("CSM-PROC: Attempting to lock message {}", doc.getMsgId());
                        if (!lockMessage(doc, getSenderId())) {
                            log.info("CSM-PROC: Failed to lock message {}, skipping", doc.getMsgId());
                            return;
                        }
                        log.info("CSM-PROC: Locked message {}", doc.getMsgId());
                        // Messages can be queued/seen before the exclusive lock exists. If another instance already
                        // processed and unlocked, a stale queued message could otherwise be processed again.
                        // Re-fetch to ensure processed_by state is current.
                        // CRITICAL: Use PRIMARY read preference to avoid stale reads from replicas
                        try {
                            var q = morphium.createQueryFor(Msg.class)
                                    .setReadPreferenceLevel(ReadPreferenceLevel.PRIMARY)
                                    .f("_id").eq(doc.getMsgId());
                            q.setCollectionName(getStorageCollectionNameForMessage(doc));
                            current = unreadable.readOne(morphium, q.getCollectionName(), q);
                        } catch (Exception ignored) {
                            current = null;
                        }
                        if (current == null) {
                            unlock(doc);
                            return;
                        }
                        if (current.getProcessedBy() != null && !current.getProcessedBy().isEmpty()) {
                            unlock(current);
                            return;
                        }
                    }
                    if (current == null) {
                        log.info("Reread failed");
                        return;
                    }

                    try {
                        if (l.markAsProcessedBeforeExec()) {
                            updateProcessedBy(current);
                        }
                        // terminate() may have run while locking or writing
                        if (!running.get()) {
                            if (l.markAsProcessedBeforeExec()) {
                                revertProcessedByMark(current);
                            }
                            releaseOwnLock(current);
                            return;
                        }
                        var ret = l.onMessage(this, current);
                        handledHere = true;
                        if (!running.get())
                            return;
                        if (ret == null && effectiveSettings.isAutoAnswer()) {
                            ret = new Msg(current.getTopic(), "received", "");
                        }
                        var deleted = false;
                        if (current.isDeleteAfterProcessing()) {
                            deleted = checkDeleteAfterProcessing(current);
                        }
                        if (!deleted && !l.markAsProcessedBeforeExec()) {
                            updateProcessedBy(current);
                        }
                        if (ret != null) {
                            // send answer
                            ret.setInAnswerTo(current.getMsgId());
                            ret.setRecipients(List.of(current.getSender()));
                            sendMessage(ret);
                        }
                        // Delete lock after successful exclusive message processing
                        // This is safe because processed_by has already been updated,
                        // so even if another instance reads the message, they'll see our ID
                        if (current.isExclusive()) {
                            unlock(current);
                        }
                    } catch (MessageRejectedException mre) {
                        // Allow retry for rejected broadcasts
                        if (!current.isExclusive()) {
                            locallyProcessedBroadcastIds.remove(current.getMsgId());
                        }
                        unlock(current);
                        log.warn("Message rejected", mre);
                    } catch (Exception e) {
                        unlock(current);
                        log.error("Error processing message", e);
                    }
                } catch (Exception e) {
                    log.error("Error during change event processing", e);
                } finally {
                    // CRITICAL: Remove from processingMessages in ALL code paths
                    // This must be in the outer finally to catch early returns.
                    // Only messages that actually reached a listener count as "recently
                    // completed" - skipped ones must stay findable for polls (requeue!).
                    if (handledHere) {
                        recentlyCompletedMessages.put(doc.getMsgId(), System.currentTimeMillis());
                    } else if (!running.get()) {
                        locallyProcessedBroadcastIds.remove(doc.getMsgId());
                    }
                    processingMessages.remove(doc.getMsgId());
                }
            };
            queueOrRun(r);
            return true;  // Always keep listener registered - cleanup happens in terminate()
        });
        // For standard MongoDB: use shared DB-level lock monitor (1 connection for all lock collections).
        // For PoppyDB: no lock monitor needed - server pushes "lock_released" events
        // directly to the message change stream (0 extra connections).
        if (!morphium.getDriver().isPoppyDB()) {
            lockCollectionToTopic.put(getLockCollectionName(n), n);
            ensureSharedLockMonitor();
        }
        monitorsByTopic.compute(n, (k, entries) -> {
            if (entries == null) {
                entries = new CopyOnWriteArrayList<>();
            }

            entries.add(Map.of(MType.monitor, cm, MType.listener, l));
            return entries;
        });
        return Map.of(MType.monitor, cm, MType.listener, l);
    }

    /**
     * Starts a single database-level change stream monitor that watches ALL lock collections
     * for DELETE events. When a lock is deleted (exclusive message released), it triggers
     * a targeted re-poll for the affected topic via pollTrigger.
     * Uses 1 connection instead of N (one per topic).
     */
    private void ensureSharedLockMonitor() {
        synchronized (lifecycleLock) {
            if (!terminated && sharedLockMonitor == null) {
                startSharedLockMonitor();
            }
        }
    }

    /** Caller holds lifecycleLock. */
    private void startSharedLockMonitor() {

        // DB-level change stream: collectionName=null → watches entire database
        // Filter for delete operations only (lock releases)
        var pipeline = List.<Map<String, Object>>of(
            Doc.of("$match", Doc.of("operationType", Doc.of("$eq", "delete")))
        );
        sharedLockMonitor = new ChangeStreamMonitor(morphium, pipeline);
        // a lock release deleted while this stream was down would never trigger its re-poll -
        // on every (re-)establishment, re-poll all subscribed topics once to close the gap
        sharedLockMonitor.addWatchEstablishedListener(() -> {
            for (var topicName : monitorsByTopic.keySet()) {
                pollTrigger.putIfAbsent(topicName, new AtomicInteger(0));
                pollTrigger.get(topicName).incrementAndGet();
            }
        });
        sharedLockMonitor.addListener((evt) -> {
            if (!running.get()) return true;

            String evtCollection = evt.getCollectionName();
            if (evtCollection == null) return true;

            // Look up which topic this lock collection belongs to
            String topicName = lockCollectionToTopic.get(evtCollection);
            if (topicName == null) return true; // not a lock collection we care about

            // Trigger a re-poll for this topic so exclusive messages can be picked up
            log.debug("Lock released in {}, triggering re-poll for topic {}", evtCollection, topicName);
            pollTrigger.putIfAbsent(topicName, new AtomicInteger(0));
            pollTrigger.get(topicName).incrementAndGet();

            return true;
        });
        sharedLockMonitor.startAsync();
        log.info("Started shared DB-level lock monitor (1 connection for all lock collections)");
    }

    private void unlock(Msg msg) {
        if (msg.isExclusive()) {
            morphium.createQueryFor(MsgLock.class).setCollectionName(getLockCollectionName(msg)).f("_id")
                    .eq(msg.getMsgId()).delete();
        } // no need to release lock, if message was not locked
    }

    /** Releases the exclusive lock of a message, only if this instance holds it. */
    private void releaseOwnLock(Msg msg) {
        if (!msg.isExclusive()) {
            return;
        }

        try {
            morphium.createQueryFor(MsgLock.class).setCollectionName(getLockCollectionName(msg)).f("_id")
                    .eq(msg.getMsgId()).f("lock_id").eq(getSenderId()).delete();
        } catch (Exception e) {
            log.warn("Could not release the lock of a message of topic '{}' ({})", msg.getTopic(), e.getClass().getName());
            log.debug("Could not release the lock of message {}", msg.getMsgId(), e);
        }
    }

    /** No listener was started for a claimed message: give up claim, broadcast marker and lock. */
    private void releaseUnhandled(Msg msg) {
        releaseOwnLock(msg);
        locallyProcessedBroadcastIds.remove(msg.getMsgId());
        processingMessages.remove(msg.getMsgId());
    }

    /** Takes back the processed_by mark of a listener that was not started because of terminate(). */
    private void revertProcessedByMark(Msg msg) {
        try {
            var q = morphium.createQueryFor(Msg.class, getStorageCollectionNameForMessage(msg)).f("_id").eq(msg.getMsgId());
            q.pull(Msg.Fields.processedBy, getSenderId());
            msg.getProcessedBy().remove(getSenderId());
        } catch (Exception e) {
            log.warn("Could not revert processed_by of a message of topic '{}' ({})", msg.getTopic(), e.getClass().getName());
            log.debug("Could not revert processed_by of message {}", msg.getMsgId(), e);
        }
    }

    private List<MessageListener> listenersOf(String topic) {
        var entries = topic == null ? null : monitorsByTopic.get(topic);

        if (entries == null) {
            return List.of();
        }

        List<MessageListener> ret = new ArrayList<>();

        for (var entry : List.copyOf(entries)) {
            var listener = (MessageListener) entry.get(MType.listener);

            if (listener != null) {
                ret.add(listener);
            }
        }

        return ret;
    }

    @Override
    public void removeListenerForTopic(String topic, MessageListener l) {
        // The whole lookup-and-remove runs under the map's per-key lock: a concurrent
        // registration must not add to a list that is about to be dropped as empty. The
        // monitor is terminated afterwards - that is a network operation and has no business
        // running inside a ConcurrentHashMap mapping function.
        AtomicReference<Map<MType, Object>> removed = new AtomicReference<>();
        AtomicBoolean topicDropped = new AtomicBoolean();
        monitorsByTopic.computeIfPresent(topic, (k, entries) -> {
            for (var entry : entries) {
                if (entry.get(MType.listener) == l) {
                    removed.set(entry);
                    break;
                }
            }

            if (removed.get() != null) {
                entries.remove(removed.get());
            }

            if (entries.isEmpty()) {
                topicDropped.set(true);
                return null;
            }

            return entries;
        });

        if (removed.get() != null) {
            ((ChangeStreamMonitor) removed.get().get(MType.monitor)).terminate();
        }

        if (topicDropped.get()) {
            lockCollectionToTopic.remove(getLockCollectionName(topic));
        }
    }

    @Override
    public String getSenderId() {
        return senderId;
    }

    @Override
    public MorphiumMessaging setSenderId(String id) {
        senderId = id;
        return this;
    }

    @Override
    public int getPause() {
        return effectiveSettings.getMessagingPollPause();
    }

    @Override
    public MorphiumMessaging setPause(int pause) {
        effectiveSettings.setMessagingPollPause(pause);
        return this;
    }

    /**
     * Register a topic's messaging collection with PoppyDB for optimizations.
     * Only effective when connected to a PoppyDB instance.
     */
    private void registerTopicWithPoppyDB(String topicName) {
        try {
            if (morphium.getDriver().isPoppyDB()) {
                String collection = getCollectionName(topicName);
                String lockCollection = getLockCollectionName(topicName);
                log.info("Registering messaging topic with PoppyDB: {}", collection);
                Map<String, Object> cmdData = Doc.of(
                        "lockCollection", lockCollection,
                        "senderId", getSenderId()
                                              );
                List<Map<String, Object>> result = morphium.runCommand(
                        "registerMessagingCollection", collection, cmdData);
                if (result != null && !result.isEmpty() && Boolean.TRUE.equals(result.get(0).get("registered"))) {
                    log.debug("Registered topic {} with PoppyDB", topicName);
                }
            }
        } catch (Exception e) {
            log.debug("Could not register topic {} with PoppyDB: {}", topicName, e.getMessage());
        }
    }

    /**
     * Unregister all messaging subscriptions from PoppyDB.
     */
    private void unregisterFromPoppyDB() {
        try {
            if (morphium.getDriver().isPoppyDB()) {
                // Unregister all topics
                for (String topicName : monitorsByTopic.keySet()) {
                    String collection = getCollectionName(topicName);
                    Map<String, Object> cmdData = Doc.of("senderId", getSenderId());
                    morphium.runCommand("unregisterMessagingSubscriber", collection, cmdData);
                }
                log.debug("Unregistered messaging subscriber {} from PoppyDB", getSenderId());
            }
        } catch (Exception e) {
            log.debug("Could not unregister from PoppyDB: {}", e.getMessage());
        }
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public boolean isReady() {
        return ready;
    }

    @Override
    public boolean waitForReady(long timeout, TimeUnit unit) throws InterruptedException {
        return readyLatch.await(timeout, unit);
    }

    @Override
    public void close() {
        terminate();
    }

    @Override
    public void terminate() {
        synchronized (lifecycleLock) {
            terminated = true;
            running.set(false);
        }
        if (morphium != null) {
            morphium.removeShutdownListener(shutdownListener);
        }
        if (participantAnnouncer != null) {
            participantAnnouncer.shutdown();
        }
        // Unregister from PoppyDB before terminating
        unregisterFromPoppyDB();
        if (networkRegistry != null) {
            networkRegistry.terminate();
        }
        for (var e : monitorsByTopic.entrySet()) {
            for (var m : e.getValue()) {
                ((ChangeStreamMonitor) m.get(MType.monitor)).terminate();
            }
        }
        if (sharedLockMonitor != null) {
            sharedLockMonitor.terminate();
            sharedLockMonitor = null;
        }
        if (directMessagesMonitor != null)
            directMessagesMonitor.terminate();
        if (threadPool != null) {
            // queued tasks can hold a claim or an exclusive lock: with running == false they only clean up
            for (Runnable pending : threadPool.shutdownNow()) {
                try {
                    pending.run();
                } catch (Throwable t) {
                    log.debug("Cleanup of a pending task failed", t);
                }
            }
        }
        if (decouplePool != null)
            decouplePool.shutdownNow();
        if (answerPollPool != null)
            answerPollPool.shutdownNow();
        AnswerPersistPool.terminate(persistPool);
        if (monitorsByTopic != null)
            monitorsByTopic.clear();
        if (waitingForAnswers != null)
            waitingForAnswers.clear();
        if (waitingForCallbacks != null)
            waitingForCallbacks.clear();
        locallyProcessedBroadcastIds.clear();
        if (allMessagings != null)
            allMessagings.remove(this);
    }

    @SuppressWarnings("unchecked")
    /**
     * Registry-gated relevance check for a single outgoing message - factored out of
     * {@code persistMessage()} so {@link #sendMessages(List)} can apply the exact same policy
     * (WARN/THROW/IGNORE) per message without duplicating the drift-prone logic.
     */
    private void checkNetworkRegistryBeforeSend(Msg m) {
        if (networkRegistry == null || (m.getTopic() != null && m.getTopic().equals(getStatusInfoListenerName()))) {
            return;
        }

        long registryWaitMs = TimeUnit.SECONDS.toMillis(Math.max(1, effectiveSettings.getMessagingRegistryUpdateInterval()));

        if (effectiveSettings.getMessagingRegistryCheckTopics() != MessagingSettings.TopicCheck.IGNORE && (m.getRecipients() == null || m.getRecipients().isEmpty())) {
            if (!networkRegistry.hasActiveListeners(m.getTopic())) {
                networkRegistry.triggerDiscoveryAndWait(registryWaitMs);
            }
            if (!networkRegistry.hasActiveListeners(m.getTopic())) {
                String msg = "No active listeners for topic '" + m.getTopic() + "'";
                if (effectiveSettings.getMessagingRegistryCheckTopics() == MessagingSettings.TopicCheck.WARN) {
                    log.warn(msg);
                } else {
                    throw new MessageRejectedException(msg);
                }
            }
        }

        if (effectiveSettings.getMessagingRegistryCheckRecipients() != MessagingSettings.RecipientCheck.IGNORE && m.getRecipients() != null) {
            for (String r : m.getRecipients()) {
                if (!networkRegistry.isParticipantActive(r)) {
                    networkRegistry.triggerDiscoveryAndWait(registryWaitMs);
                }
                if (!networkRegistry.isParticipantActive(r)) {
                    String msg = "Recipient '" + r + "' is not active";
                    if (effectiveSettings.getMessagingRegistryCheckRecipients() == MessagingSettings.RecipientCheck.WARN) {
                        log.warn(msg);
                    } else {
                        throw new MessageRejectedException(msg);
                    }
                }
            }
        }
    }

    /**
     * Applies the same sender/senderHost/TTL defaults {@code persistMessage()} would -
     * factored out so {@link #sendMessages(List)} can apply them per message before the bulk
     * insert.
     */
    private void prepareForSend(Msg m) {
        m.setSenderHost(hostname);
        m.setSender(getSenderId());

        // apply the configured default TTL (Msg.preStore would fall back to the hardcoded 30s)
        if (m.isTimingOut() && m.getTtl() <= 0) {
            m.setTtl(effectiveSettings.getMessagingDefaultTtl());
        }
    }

    @Override
    public void sendMessages(List<? extends Msg> messages) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        if (!running.get()) {
            log.debug("Messaging terminated - not sending {} messages", messages.size());
            return;
        }

        // Same routing as persistMessage(): broadcasts go into their topic's own collection
        // (getCollectionName(m)), directed messages into each recipient's per-recipient DM
        // collection - a message with N recipients is grouped into N collections (same
        // object, same _id, N inserts), exactly mirroring single-send semantics.
        Map<String, List<Msg>> byCollection = new LinkedHashMap<>();

        for (Msg m : messages) {
            checkNetworkRegistryBeforeSend(m);
            prepareForSend(m);

            if (m.getRecipients() != null && !m.getRecipients().isEmpty()) {
                for (String recipient : m.getRecipients()) {
                    byCollection.computeIfAbsent(getDMCollectionName(recipient), k -> new ArrayList<>()).add(m);
                }
            } else {
                byCollection.computeIfAbsent(getCollectionName(m), k -> new ArrayList<>()).add(m);
            }
        }

        for (Map.Entry<String, List<Msg>> e : byCollection.entrySet()) {
            // explicit type witness: store(T, ...) and store(List<T>, ...) are ambiguous
            // otherwise, since T could itself unify with List<Msg>
            morphium.<Msg>store(e.getValue(), e.getKey(), null);
            for (Msg m : e.getValue()) {
                scheduleTimeoutDeletionIfNeeded(m, e.getKey());
            }
        }
    }

    private void persistMessage(Msg m, boolean async) {
        // Don't send messages if messaging has been terminated
        if (!running.get()) {
            log.debug("Messaging terminated - not sending message: {}", m.getTopic());
            return;
        }
        checkNetworkRegistryBeforeSend(m);
        prepareForSend(m);

        if (m.getRecipients() == null || m.getRecipients().isEmpty()) {
            try {
                if (async) {
                    morphium.store(m, getCollectionName(m), aCallback);
                } else {
                    morphium.store(m, getCollectionName(m), null);
                }
                scheduleTimeoutDeletionIfNeeded(m, getCollectionName(m));
            } catch (RuntimeException e) {
                if (networkRegistry != null
                        && effectiveSettings.getMessagingRegistryCheckRecipients() == MessagingSettings.RecipientCheck.THROW
                        && m.getRecipients() != null
                        && !m.getRecipients().isEmpty()) {
                    MessageRejectedException mre = new MessageRejectedException("Recipient '" + m.getRecipients().get(0) + "' is not active");
                    mre.initCause(e);
                    throw mre;
                }
                throw e;
            }

        } else {
            for (String rec : m.getRecipients()) {
                try {
                    if (async) {
                        morphium.store(m, getDMCollectionName(rec), aCallback);
                    } else {
                        morphium.store(m, getDMCollectionName(rec), null);
                    }
                    scheduleTimeoutDeletionIfNeeded(m, getDMCollectionName(rec));
                } catch (RuntimeException e) {
                    if (networkRegistry != null
                            && effectiveSettings.getMessagingRegistryCheckRecipients() == MessagingSettings.RecipientCheck.THROW) {
                        MessageRejectedException mre = new MessageRejectedException("Recipient '" + rec + "' is not active");
                        mre.initCause(e);
                        throw mre;
                    }
                    throw e;
                }

            }
        }

    }

    private void scheduleTimeoutDeletionIfNeeded(Msg msg, String collectionName) {
        if (msg == null || !running.get() || decouplePool == null || morphium == null || morphium.getDriver() == null) {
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
            if (!running.get() || morphium == null || morphium.getDriver() == null) {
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
    public void queueMessage(Msg m) {
        persistMessage(m, true);
    }

    @Override
    public void sendMessage(Msg m) {
        persistMessage(m, false);
    }

    @Override
    public long getNumberOfMessages() {
        long total = 0;
        // Sum pending per-topic messages this node could process
        try {
            for (var msgName : monitorsByTopic.keySet()) {
                Query<Msg> q1 = morphium.createQueryFor(Msg.class, getCollectionName(msgName));
                // pending = not processed by anyone (exclusive) or not processed by me
                // (broadcast)
                q1.f(Msg.Fields.sender).ne(getSenderId()).f(processedByFieldName + ".0").notExists();
                total += q1.countAll();
            }

            // Include direct messages for this node in its DM collection
            Query<Msg> qdm = morphium.createQueryFor(Msg.class, getDMCollectionName());
            qdm.f(Msg.Fields.sender).ne(getSenderId()).f(processedByFieldName + ".0").notExists();
            total += qdm.countAll();
        } catch (Exception e) {
            log.warn("Error calculating number of messages", e);
        }
        return total;
    }

    @SuppressWarnings("unchecked")
    @Override
    public void sendMessageToSelf(Msg m) {

        m.setSender("self");
        m.setRecipient(getSenderId());
        morphium.store(m, getDMCollectionName(), null);
    }

    @SuppressWarnings("unchecked")
    @Override
    public void queueMessagetoSelf(Msg m) {

        m.setSender("self");
        m.setRecipient(getSenderId());
        morphium.store(m, getDMCollectionName(), aCallback);
    }

    @Override
    public boolean isAutoAnswer() {
        return effectiveSettings.isAutoAnswer();
    }

    @Override
    public MorphiumMessaging setAutoAnswer(boolean autoAnswer) {
        effectiveSettings.setAutoAnswer(autoAnswer);
        return this;
    }

    /**
     * Failure-path-only diagnostics for the recurring answer-timeout flakies (2026-07-21): query the collection state once and name the failing stage -
     * request never processed (delivery/processing), processed without an answer (answer
     * never sent), or answer stored in this instance's DM collection but not delivered
     * back (answer delivery).
     */
    private void logAnswerTimeoutDiagnostics(Msg theMessage, long timeoutInMs) {
        try {
            Msg orig = morphium.createQueryFor(Msg.class, getCollectionName(theMessage))
                .f("_id").eq(theMessage.getMsgId()).get();
            long answers = morphium.createQueryFor(Msg.class, getDMCollectionName())
                .f(Msg.Fields.inAnswerTo).eq(theMessage.getMsgId()).countAll();
            String verdict;

            if (answers > 0) {
                verdict = "answer(s) stored in my DM collection but not delivered back (answer delivery failed)";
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
        } catch (Exception e) {
            log.error("answer timeout diagnostics failed", e);
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T extends Msg> T sendAndAwaitFirstAnswer(T theMessage, long timeoutInMs, boolean throwExceptionOnTimeout) {
        if (!running.get()) {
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

            if (!running.get()) {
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
        if (!running.get()) {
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

                if (!running.get()) {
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
     * @param timeoutInMs milliseconds to wait until listener is removed
     * @param cb - the message callback
     */
    @Override
    public <T extends Msg> void sendAndAwaitAsync(T theMessage, long timeoutInMs,
            SingleCollectionMessaging.AsyncMessageCallback cb) {
        if (!running.get()) {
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

    @Override
    public boolean isProcessMultiple() {
        return effectiveSettings.isProcessMultiple();
    }

    @SuppressWarnings("deprecation")
    @Override
    public MorphiumMessaging setProcessMultiple(boolean processMultiple) {
        effectiveSettings.setProcessMultiple(processMultiple);
        return this;
    }

    @Override
    public String getQueueName() {
        return effectiveSettings.getMessageQueueName();
    }

    @Override
    public MorphiumMessaging setQueueName(String queueName) {
        effectiveSettings.setMessageQueueName(queueName);
        return this;
    }

    @Override
    public boolean isMultithreadded() {
        return effectiveSettings.isMessagingMultithreadded();
    }

    @Override
    public MorphiumMessaging setMultithreadded(boolean multithreadded) {
        effectiveSettings.setMessagingMultithreadded(multithreadded);
        return this;
    }

    @Override
    public int getWindowSize() {
        return effectiveSettings.getMessagingWindowSize();
    }

    @Override
    public MorphiumMessaging setWindowSize(int windowSize) {
        effectiveSettings.setMessagingWindowSize(windowSize);
        return this;
    }

    @Override
    public boolean isUseChangeStream() {
        return morphium.getConfig().clusterSettings().isReplicaset() && effectiveSettings.isUseChangeStream();
    }

    @Override
    public int getRunningTasks() {
        return threadPool == null ? 0 : threadPool.getActiveCount();
    }

    @Override
    public Morphium getMorphium() {
        return morphium;
    }

    @Override
    public MorphiumMessaging setPolling(boolean doPolling) {
        effectiveSettings.setUseChangeStream(!doPolling);
        return this;
    }

    @Override
    public MorphiumMessaging setUseChangeStream(boolean useChangeStream) {
        effectiveSettings.setUseChangeStream(useChangeStream);
        return this;
    }

    @Override
    public void init(Morphium m) {
        init(m, m.getConfig().messagingSettings());
    }

    @Override
    public void init(Morphium m, MessagingSettings overrides) {
        morphium = m;
        processedByFieldName = morphium.getARHelper().getMongoFieldName(Msg.class, Msg.Fields.processedBy.name());

        if (overrides == m.getConfig().messagingSettings()) {
            // create copy of settings, if same as morphiums
            effectiveSettings = m.getConfig().createCopy().messagingSettings();
        } else {
            effectiveSettings = overrides;
        }

        if (effectiveSettings.getMessagingStatusInfoListenerName() == null) {
            effectiveSettings.setMessagingStatusInfoListenerName("morphium.status_info");
        }

        if (effectiveSettings.getSenderId() == null) {
            setSenderId(UUID.randomUUID().toString());
        } else {
            setSenderId(effectiveSettings.getSenderId());
        }
        int coreSize = effectiveSettings.getThreadPoolMessagingCoreSize();
        int maxSize = effectiveSettings.getThreadPoolMessagingMaxSize();
        if (coreSize <= 0) {
            coreSize = Math.max(1, maxSize);
        }
        threadPool = new ThreadPoolExecutor(
                        coreSize,
                        maxSize,
                        effectiveSettings.getThreadPoolMessagingKeepAliveTime(),
                        TimeUnit.MILLISECONDS,
                        new LinkedBlockingQueue<>(),
                        Thread.ofPlatform().name("msg-thr-", 0).factory());

        morphium.addShutdownListener(shutdownListener);

        if (effectiveSettings.isMessagingStatusInfoListenerEnabled()) {
            log.info("Enabling status info listener on topic {}", getStatusInfoListenerName());
            addListenerForTopic(getStatusInfoListenerName(), statusInfoListener);
        } else {
            log.info("Status info listener disabled via settings");
        }

        if (effectiveSettings.isMessagingRegistryEnabled()) {
            networkRegistry = new MessagingRegistry(this);
        }
    }

}
