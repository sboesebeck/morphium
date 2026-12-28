package de.caluga.morphium.config;

import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Transient;

import javax.net.ssl.SSLContext;
import java.util.ArrayList;
import java.util.List;

@Embedded
public class ConnectionSettings extends Settings {

    private int maxWaitTime = 2000;
    private int defaultQueryTimeoutMS = 0;
    private int connectionTimeout = 0;
    private int heartbeatFrequency = 1000;
    private int maxConnections = 250;
    private int minConnections = 1;
    private String database;
    // #394: one pair of retry settings, applied to the driver when it is constructed from this
    // config (Morphium.java), so cfg.connectionSettings().setRetriesOnNetworkError(10) reaches
    // the driver retries instead of only the ChangeStreamMonitor/SequenceGenerator pause.
    // 5/100 ms are the defaults the driver had, so no installation silently changes its retry
    // behaviour; the ChangeStreamMonitor's re-registration pause is its own setting below.
    private int retriesOnNetworkError = 5;
    private int sleepBetweenNetworkErrorRetries = 100;
    /** Pause before the ChangeStreamMonitor re-registers a watch after a transient failure -
     *  a different thing from a network retry sleep and it wants a different default (1 s).
     *  Was the only reader of {@link #sleepBetweenNetworkErrorRetries} before #394. */
    private int changeStreamReRegistrationPause = 1000;
    private boolean useSSL = false;
    @Transient
    private SSLContext sslContext;
    private boolean sslInvalidHostNameAllowed = false;

    public int getMaxWaitTime() {
        return maxWaitTime;
    }
    public ConnectionSettings setMaxWaitTime(int maxWaitTime) {
        this.maxWaitTime = maxWaitTime;
        return this;
    }

    /**
     * Default server-side time limit (in milliseconds) for queries when no
     * per-query {@code maxTimeMS} is set via {@code Query.setMaxTimeMS()}.
     * <p>
     * MongoDB enforces this as {@code maxTimeMS} across the entire cursor
     * lifecycle (initial {@code find} + all {@code getMore} operations).
     * <p>
     * Default is {@code 0}, which means no server-side time limit
     * (Morphium will set {@code noCursorTimeout} instead).
     */
    public int getDefaultQueryTimeoutMS() {
        return defaultQueryTimeoutMS;
    }

    public ConnectionSettings setDefaultQueryTimeoutMS(int defaultQueryTimeoutMS) {
        this.defaultQueryTimeoutMS = defaultQueryTimeoutMS;
        return this;
    }

    public int getConnectionTimeout() {
        return connectionTimeout;
    }
    public ConnectionSettings setConnectionTimeout(int connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
        return this;
    }

    /**
     * @deprecated since 7.0: the value has no effect. The driver only reads {@code driverSettings().setHeartbeatFrequency(int)}; use that. It is not removed, so that existing code and configurations keep working.
     */
    @Deprecated(since = "7.0", forRemoval = false)
    public int getHeartbeatFrequency() {
        return heartbeatFrequency;
    }
    /**
     * @deprecated since 7.0: the value has no effect. The driver only reads {@code driverSettings().setHeartbeatFrequency(int)}; use that. It is not removed, so that existing code and configurations keep working.
     */
    @Deprecated(since = "7.0", forRemoval = false)
    public ConnectionSettings setHeartbeatFrequency(int heartbeatFrequency) {
        this.heartbeatFrequency = heartbeatFrequency;
        return this;
    }
    public int getMaxConnections() {
        return maxConnections;
    }
    public ConnectionSettings setMaxConnections(int maxConnections) {
        this.maxConnections = maxConnections;
        return this;
    }
    public int getMinConnections() {
        return minConnections;
    }
    public ConnectionSettings setMinConnections(int minConnections) {
        this.minConnections = minConnections;
        return this;
    }
    public String getDatabase() {
        return database;
    }
    public ConnectionSettings setDatabase(String database) {
        this.database = database;
        return this;
    }
    public int getRetriesOnNetworkError() {
        return retriesOnNetworkError;
    }
    public ConnectionSettings setRetriesOnNetworkError(int retriesOnNetworkError) {
        this.retriesOnNetworkError = retriesOnNetworkError;
        return this;
    }
    public int getSleepBetweenNetworkErrorRetries() {
        return sleepBetweenNetworkErrorRetries;
    }

    public ConnectionSettings setSleepBetweenNetworkErrorRetries(int sleepBetweenNetworkErrorRetries) {
        this.sleepBetweenNetworkErrorRetries = sleepBetweenNetworkErrorRetries;
        return this;
    }

    /**
     * Pause before the ChangeStreamMonitor re-registers a watch after a transient failure
     * (history lost, connection closed, unclassified). #394 split it off from
     * {@link #sleepBetweenNetworkErrorRetries}: a watch re-registration is not a network retry
     * and wants its own, longer default (1 s vs. the driver's 100 ms retry pause).
     */
    public int getChangeStreamReRegistrationPause() {
        return changeStreamReRegistrationPause;
    }

    public ConnectionSettings setChangeStreamReRegistrationPause(int changeStreamReRegistrationPause) {
        this.changeStreamReRegistrationPause = changeStreamReRegistrationPause;
        return this;
    }

    public boolean isUseSSL() {
        return useSSL;
    }

    public ConnectionSettings setUseSSL(boolean useSSL) {
        this.useSSL = useSSL;
        return this;
    }

    public SSLContext getSslContext() {
        return sslContext;
    }

    public ConnectionSettings setSslContext(SSLContext sslContext) {
        this.sslContext = sslContext;
        return this;
    }

    public boolean isSslInvalidHostNameAllowed() {
        return sslInvalidHostNameAllowed;
    }

    public ConnectionSettings setSslInvalidHostNameAllowed(boolean sslInvalidHostNameAllowed) {
        this.sslInvalidHostNameAllowed = sslInvalidHostNameAllowed;
        return this;
    }
}
