package de.caluga.morphium.config;

import java.util.Properties;
import java.util.UUID;

import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.SingleCollectionMessaging;

@Embedded
public class MessagingSettings extends Settings {
    private String messagingStatusInfoListenerName = null;
    private boolean messagingStatusInfoListenerEnabled = true;
    private boolean useChangeStream = true;
    private boolean messagingMultithreadded = true;
    private String messagingImplementation = "StandardMessaging";
    private String messageQueueName = "msg";
    private int threadPoolMessagingCoreSize = 0;
    private int threadPoolMessagingMaxSize = 100;
    private long threadPoolMessagingKeepAliveTime = 2000;
    private int messagingWindowSize = 100;
    private int messagingPollPause = 250;
    // TTL for messages sent without one (Msg.ttl <= 0 and timingOut).
    private long messagingDefaultTtl = de.caluga.morphium.messaging.Msg.DEFAULT_TTL_MS;
    // Cadence of the safety-net fallback poll behind the change-stream delivery. Tune it
    // below your shortest application message TTL: a message should get at least one or
    // two rescue polls before it expires.
    private long messagingFallbackPollInterval = de.caluga.morphium.messaging.Msg.DEFAULT_TTL_MS / 3;
    private String senderId = null;
    private boolean autoAnswer = false;
    private boolean processMultiple = true;

    @Transient
    // Default class remains StdMessaging for backward compatibility; new alias SingleCollectionMessaging is also available
    private Class <? extends MorphiumMessaging > messagingClass = SingleCollectionMessaging.class;



    public String getMessagingStatusInfoListenerName() {
        return messagingStatusInfoListenerName;
    }
    public MessagingSettings setMessagingStatusInfoListenerName(String messagingStatusInfoListenerName) {
        this.messagingStatusInfoListenerName = messagingStatusInfoListenerName;
        return this;
    }
    public boolean isMessagingStatusInfoListenerEnabled() {
        return messagingStatusInfoListenerEnabled;
    }
    public MessagingSettings setMessagingStatusInfoListenerEnabled(boolean messagingStatusInfoListenerEnabled) {
        this.messagingStatusInfoListenerEnabled = messagingStatusInfoListenerEnabled;
        return this;
    }
    public String getMessagingImplementation() {
        if (messagingImplementation == null) {
            messagingImplementation = "SingleCollectionMessaging";
        }
        return messagingImplementation;
    }
    public MessagingSettings setMessagingImplementation(String messagingImplementation) {
        this.messagingImplementation = messagingImplementation;
        return this;
    }
    public long getMessagingDefaultTtl() {
        return messagingDefaultTtl;
    }
    public MessagingSettings setMessagingDefaultTtl(long messagingDefaultTtl) {
        this.messagingDefaultTtl = messagingDefaultTtl;
        return this;
    }
    public long getMessagingFallbackPollInterval() {
        return messagingFallbackPollInterval;
    }
    public MessagingSettings setMessagingFallbackPollInterval(long messagingFallbackPollInterval) {
        this.messagingFallbackPollInterval = messagingFallbackPollInterval;
        return this;
    }
    /**
     * Number of listener threads. 0 (the default): as many as {@link #getThreadPoolMessagingMaxSize()}.
     * Greater than 0: exactly that many, the maximum has no effect then.
     */
    public int getThreadPoolMessagingCoreSize() {
        return threadPoolMessagingCoreSize;
    }
    public MessagingSettings setThreadPoolMessagingCoreSize(int threadPoolMessagingCoreSize) {
        this.threadPoolMessagingCoreSize = threadPoolMessagingCoreSize;
        return this;
    }
    /** Number of listener threads if the core size is 0, without effect otherwise. */
    public int getThreadPoolMessagingMaxSize() {
        return threadPoolMessagingMaxSize;
    }
    public MessagingSettings setThreadPoolMessagingMaxSize(int threadPoolMessagingMaxSize) {
        this.threadPoolMessagingMaxSize = threadPoolMessagingMaxSize;
        return this;
    }
    public long getThreadPoolMessagingKeepAliveTime() {
        return threadPoolMessagingKeepAliveTime;
    }
    public MessagingSettings setThreadPoolMessagingKeepAliveTime(long threadPoolMessagingKeepAliveTime) {
        this.threadPoolMessagingKeepAliveTime = threadPoolMessagingKeepAliveTime;
        return this;
    }
    public int getMessagingWindowSize() {
        return messagingWindowSize;
    }
    public MessagingSettings setMessagingWindowSize(int messagingWindowSize) {
        this.messagingWindowSize = messagingWindowSize;
        return this;
    }
    public Class <? extends MorphiumMessaging > getMessagingClass() {
        return messagingClass;
    }
    /**
     * The class {@code Morphium.createMessaging()} instantiates. A class other than the default {@code SingleCollectionMessaging} wins over
     * {@link #setMessagingImplementation(String)}; with the default, or null, the name of the implementation decides. Read when Morphium connects.
     */
    public MessagingSettings setMessagingClass(Class <? extends MorphiumMessaging > messagingClass) {
        this.messagingClass = messagingClass;
        return this;
    }
    public boolean isUseChangeStream() {
        return useChangeStream;
    }
    public void setUseChangeStream(boolean useChangeStrean) {
        this.useChangeStream = useChangeStrean;
    }
    public String getMessageQueueName() {
        return messageQueueName;
    }
    public void setMessageQueueName(String queueName) {
        this.messageQueueName = queueName;
    }
    public int getMessagingPollPause() {
        return messagingPollPause;
    }
    public void setMessagingPollPause(int messagingPollPause) {
        this.messagingPollPause = messagingPollPause;
    }
    public boolean isMessagingMultithreadded() {
        return messagingMultithreadded;
    }
    public void setMessagingMultithreadded(boolean messagingMultithreadded) {
        this.messagingMultithreadded = messagingMultithreadded;
    }
    public String getSenderId() {
        return senderId;
    }
    public void setSenderId(String senderId) {
        this.senderId = senderId;
    }
    public boolean isAutoAnswer() {
        return autoAnswer;
    }
    public void setAutoAnswer(boolean autoAnswer) {
        this.autoAnswer = autoAnswer;
    }
    public boolean isProcessMultiple() {
        return processMultiple;
    }
    public void setProcessMultiple(boolean processMultiple) {
        this.processMultiple = processMultiple;
    }


    public enum TopicCheck {
        IGNORE, WARN, THROW
    }

    public enum RecipientCheck {
        IGNORE, WARN, THROW
    }

    /**
     * What to do when another participant on the same queue runs a DIFFERENT messaging
     * implementation (#280). The collection layouts are not interoperable and there is no
     * bridge, so a mixed queue loses answers/directed messages silently. Detection runs via
     * the layout-independent participants collection every instance announces itself in.
     * WARN (default) logs on startup and whenever a mismatched participant joins later;
     * THROW refuses to start the mismatched instance (later joins still only WARN - throwing
     * from a background thread helps nobody); IGNORE disables announcement and check entirely.
     */
    public enum ImplementationCheck {
        IGNORE, WARN, THROW
    }

    private boolean messagingRegistryEnabled = false;
    private TopicCheck messagingRegistryCheckTopics = TopicCheck.IGNORE;
    private RecipientCheck messagingRegistryCheckRecipients = RecipientCheck.IGNORE;
    private ImplementationCheck messagingImplementationCheck = ImplementationCheck.WARN;
    private int messagingRegistryUpdateInterval = 30;
    private long messagingRegistryParticipantTimeout = 65000;
    private boolean messagingRegistryWaitForInitialSync = false;

    // DualChannelMessaging (beta, #265): whether to sweep and drop orphaned per-recipient DM
    // collections (dead + empty) on the decouplePool scheduler tick. Only effective when
    // messagingRegistryEnabled is also true, since the sweep relies on registry participant
    // liveness to decide "dead". Default on, since orphaned DM collections otherwise accumulate
    // forever (one per historical sender id).
    private boolean messagingDmCleanupOrphansOnStartup = true;

    public boolean isMessagingDmCleanupOrphansOnStartup() {
        return messagingDmCleanupOrphansOnStartup;
    }

    public MessagingSettings setMessagingDmCleanupOrphansOnStartup(boolean messagingDmCleanupOrphansOnStartup) {
        this.messagingDmCleanupOrphansOnStartup = messagingDmCleanupOrphansOnStartup;
        return this;
    }

    public boolean isMessagingRegistryEnabled() {
        return messagingRegistryEnabled;
    }

    public void setMessagingRegistryEnabled(boolean messagingRegistryEnabled) {
        this.messagingRegistryEnabled = messagingRegistryEnabled;
    }

    public TopicCheck getMessagingRegistryCheckTopics() {
        return messagingRegistryCheckTopics;
    }

    public void setMessagingRegistryCheckTopics(TopicCheck messagingRegistryCheckTopics) {
        this.messagingRegistryCheckTopics = messagingRegistryCheckTopics;
    }

    public RecipientCheck getMessagingRegistryCheckRecipients() {
        return messagingRegistryCheckRecipients;
    }

    public void setMessagingRegistryCheckRecipients(RecipientCheck messagingRegistryCheckRecipients) {
        this.messagingRegistryCheckRecipients = messagingRegistryCheckRecipients;
    }

    public ImplementationCheck getMessagingImplementationCheck() {
        return messagingImplementationCheck;
    }

    public void setMessagingImplementationCheck(ImplementationCheck messagingImplementationCheck) {
        this.messagingImplementationCheck = messagingImplementationCheck;
    }

    public int getMessagingRegistryUpdateInterval() {
        return messagingRegistryUpdateInterval;
    }

    public void setMessagingRegistryUpdateInterval(int messagingRegistryUpdateInterval) {
        this.messagingRegistryUpdateInterval = messagingRegistryUpdateInterval;
    }

    public long getMessagingRegistryParticipantTimeout() {
        return messagingRegistryParticipantTimeout;
    }

    public void setMessagingRegistryParticipantTimeout(long messagingRegistryParticipantTimeout) {
        this.messagingRegistryParticipantTimeout = messagingRegistryParticipantTimeout;
    }

    public boolean isMessagingRegistryWaitForInitialSync() {
        return messagingRegistryWaitForInitialSync;
    }

    public void setMessagingRegistryWaitForInitialSync(boolean messagingRegistryWaitForInitialSync) {
        this.messagingRegistryWaitForInitialSync = messagingRegistryWaitForInitialSync;
    }

    /**
     * The messaging class is {@code @Transient}, but it decides which nodes reach each other: an export names it if it is not the default.
     */
    @Override
    public Properties asProperties(String prefix) {
        Properties p = super.asProperties(prefix);

        if (messagingClass != null && messagingClass != SingleCollectionMessaging.class) {
            p.put((prefix == null || prefix.isEmpty() ? "" : prefix + ".") + "messagingClass", messagingClass.getName());
        }

        return p;
    }
}
