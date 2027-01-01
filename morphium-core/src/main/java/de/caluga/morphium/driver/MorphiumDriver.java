package de.caluga.morphium.driver;/**
 * Created by stephan on 15.10.15.
 */

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;

import java.io.Closeable;
import java.net.MalformedURLException;
import java.util.List;
import java.util.Map;

/**
 * Morphium driver interface
 * <p>
 * All drivers need to implement this interface. you can add your own drivers to morphium. These are actually not
 * limited to be mongodb drivers. There is also an InMemory implementation.
 **/
@SuppressWarnings({"BooleanMethodIsAlwaysInverted", "RedundantThrows", "UnusedReturnValue"})
public interface MorphiumDriver extends Closeable {

    //     _______. _______ .___________.___________. __  .__   __.   _______      _______.
    //    /       ||   ____||           |           ||  | |  \ |  |  /  _____|    /       |
    //   |   (----`|  |__   `---|  |----`---|  |----`|  | |   \|  | |  |  __     |   (----`
    //    \   \    |   __|      |  |        |  |     |  | |  . `  | |  | |_ |     \   \
    //.----)   |   |  |____     |  |        |  |     |  | |  |\   | |  |__| | .----)   |
    //|_______/    |_______|    |__|        |__|     |__| |__| \__|  \______| |_______/
    String getName();

    /**
     * application name sent to MongoDB as {@code client.application.name} in the connection
     * handshake - visible in db.currentOp(), server logs and profiler output
     */
    default String getAppName() {
        return null;
    }

    default void setAppName(String appName) {
        // optional - drivers that do not send a handshake may ignore this
    }

    /**
     * @return whether a {@code java.time} value inside the maps of a command is sent as a BSON date, as the mappers write it with {@code useBsonDateForJavaTime}: the driver
     * follows the setting of the {@code Morphium} instance it belongs to. Without an instance, and for a driver that does not know the setting, {@code false}: a command is sent as it is.
     * @see JavaTimeBsonDates
     */
    default boolean isJavaTimeAsBsonDate() {
        return false;
    }

    /**
     * @param supplier read fresh for every command, so the setting can change while the driver runs; {@code null} is {@code false}
     */
    default void setJavaTimeAsBsonDate(java.util.function.BooleanSupplier supplier) {
        // optional - a driver that has nothing to send may ignore this
    }

    int getCompression();
    MorphiumDriver setCompression(int type);
    int getIdleSleepTime();
    void setIdleSleepTime(int sl);
    @SuppressWarnings("unused")
    int getMaxBsonObjectSize();

    void setMaxBsonObjectSize(int maxBsonObjectSize);

    int getMaxMessageSize();

    void setMaxMessageSize(int maxMessageSize);

    int getMaxWriteBatchSize();

    void setMaxWriteBatchSize(int maxWriteBatchSize);

    @SuppressWarnings("unused")
    boolean isReplicaSet();

    void setReplicaSet(boolean replicaSet);

    /**
     * Returns true if the backend is an InMemory database (either InMemoryDriver directly
     * or connecting to a PoppyDB with InMemory backend).
     * This is useful for tests that need to skip features not supported by the InMemory backend.
     */
    boolean isInMemoryBackend();

    boolean getDefaultJ();

    int getDefaultWriteTimeout();

    void setDefaultWriteTimeout(int wt);

    int getMaxWaitTime();
    int getServerSelectionTimeout();
    void setServerSelectionTimeout(int timeoutInMS);

    void setMaxWaitTime(int maxWaitTime);

    String[] getCredentials(String db);

    List<String> getHostSeed();

    /**
     * Number of replica-set members this driver currently considers reachable.
     * <p>
     * The seed list ({@link #getHostSeed()}) is the configured topology and is deliberately
     * never shrunk when a member goes down (its address is needed to reconnect once the member
     * comes back). Drivers that monitor member health - the {@code PooledDriver} heartbeat
     * evicts a host after repeated connection failures - report only the members they can still
     * talk to. {@code @WriteSafety(level = WAIT_FOR_ALL_SLAVES)} derives its {@code w} from this
     * value, so a write concern "all nodes" follows the live cluster size instead of blocking
     * forever on a member that is gone.
     * <p>
     * Default: the size of the seed list.
     */
    default int getNumReachableHosts() {
        List<String> seed = getHostSeed();
        return seed == null ? 0 : seed.size();
    }

    /**
     * Number of data-bearing members the replica set is <em>configured</em> with, dead ones
     * included - as opposed to {@link #getNumReachableHosts()}, which counts only the members the
     * driver can currently talk to.
     * <p>
     * Drivers that see the server's hello report the data-bearing members it lists: {@code hosts}
     * plus {@code passives}, the members with priority 0. Arbiters, hidden members and delayed
     * members are in neither list. ({@code SingleMongoConnectDriver} answers with the size of its
     * seed list, which it keeps in step with these two lists.)
     * {@code @WriteSafety(level = WAIT_FOR_ALL_SLAVES)} uses this to tell a genuine
     * one-member set (where "all copies" is one node and a plain {@code w:1} is acknowledged before
     * the majority commit point moves, so the entity's own majority reads miss the write) from a
     * larger set that is temporarily reduced to one reachable member (where a server-side majority
     * can not be satisfied and the write would only run into {@code wtimeout}).
     * <p>
     * Default: the size of the seed list.
     */
    default int getReplicaSetSize() {
        List<String> seed = getHostSeed();
        return seed == null ? 0 : seed.size();
    }

    void setHostSeed(List<String> hosts);

    void setHostSeed(String... host);

    void setConnectionUrl(String connectionUrl) throws MalformedURLException;

    void connect() throws MorphiumDriverException;

    void connect(String replicaSetName) throws MorphiumDriverException;

    boolean isConnected();

    boolean isReplicaset();

    /**
     * Check if connected to a PoppyDB (in-memory MongoDB implementation).
     * This allows clients to use PoppyDB-specific optimizations.
     */
    boolean isPoppyDB();

    /**
     * Whether this backend can honour a write concern with {@code j:true}. PoppyDB has no journal and answers such a
     * write with a {@code writeConcernError} (code 2, BadValue) after it was applied - the same thing mongod does on
     * its in-memory storage engine. An entity annotated {@code @WriteSafety(waitForJournalCommit = true)} (e.g.
     * {@link de.caluga.morphium.messaging.MsgLock}) is therefore not writable there unless the journal flag is
     * dropped; {@link de.caluga.morphium.Morphium#getWriteConcernForClass(Class)} does that, with one warning
     * (MOR-111).
     * <p>
     * {@code @WriteSafety(level = WAIT_FOR_ALL_SLAVES)} adds {@code j:true} on a replica set only when this is true
     * (MOR-202).
     * <p>
     * The answer is derived from the backend type ({@code !isPoppyDB()}), not from the storage engine: a mongod on
     * the in-memory storage engine is not detected, reports a journal here, and answers every write that carries
     * {@code j:true} with a {@code writeConcernError} (code 2).
     */
    default boolean hasJournal() {
        return !isPoppyDB();
    }

    /**
     * Returns true if the backend is Azure CosmosDB for MongoDB API.
     * Detected automatically via hostname and hello handshake signals.
     */
    default boolean isCosmosDB() {
        return false;
    }

    /**
     * Returns the detected backend type (MongoDB, CosmosDB, PoppyDB, InMemory).
     * Derived from the specific detection flags set during connect.
     */
    default BackendType getBackendType() {
        if (isInMemoryBackend()) return BackendType.IN_MEMORY;
        if (isCosmosDB()) return BackendType.COSMOSDB;
        if (isPoppyDB()) return BackendType.POPPY_DB;
        return BackendType.MONGODB;
    }

    public <T, R> Aggregator<T, R> createAggregator(Morphium morphium, Class<? extends T> type, Class<? extends R> resultType);

    List<String> listDatabases() throws MorphiumDriverException;

    List<String> listCollections(String db, String pattern) throws MorphiumDriverException;

    String getReplicaSetName();

    void setReplicaSetName(String replicaSetName);

    @SuppressWarnings("unused")
    //    Map<String, String[]> getCredentials();

    //    void setCredentials(Map<String, String[]> credentials);

    //    void setCredentialsFor(String db, String user, String password);

    int getRetriesOnNetworkError();

    MorphiumDriver setRetriesOnNetworkError(int r);

    int getSleepBetweenErrorRetries();

    MorphiumDriver setSleepBetweenErrorRetries(int s);

    int getMaxConnections();

    MorphiumDriver setMaxConnections(int maxConnections);

    int getMinConnections();

    MorphiumDriver setMinConnections(int minConnections);

    boolean isRetryReads();

    MorphiumDriver setRetryReads(boolean retryReads);

    boolean isRetryWrites();

    /** The sessions retryable writes are numbered with (#568), null for a driver without them. */
    default de.caluga.morphium.driver.retry.RetryableSessions getRetryableSessions() {
        return null;
    }

    MorphiumDriver setRetryWrites(boolean retryWrites);

    int getReadTimeout();

    void setReadTimeout(int readTimeout);

    int getMinConnectionsPerHost();

    void setMinConnectionsPerHost(int minConnectionsPerHost);

    int getMaxConnectionsPerHost();

    void setMaxConnectionsPerHost(int maxConnectionsPerHost);

    void setCredentials(String db, String login, String pwd);

    boolean isCapped(String db, String coll) throws MorphiumDriverException;


    Map<String, Integer> getNumConnectionsByHost();

    /**
     * Get detailed connection pool statistics for monitoring.
     * Default implementation returns empty map for drivers that don't support this.
     */
    default Map<String, Object> getConnectionPoolDetails() {
        return new java.util.HashMap<>();
    }

    ////////////////////////////////////////////////////
    // .___________..______          ___      .__   __.      _______.     ___       ______ .___________. __    ______   .__   __.      _______.
    //|           ||   _  \        /   \     |  \ |  |     /       |    /   \     /      ||           ||  |  /  __  \  |  \ |  |     /       |
    //`---|  |----`|  |_)  |      /  ^  \    |   \|  |    |   (----`   /  ^  \   |  ,----'`---|  |----`|  | |  |  |  | |   \|  |    |   (----`
    //    |  |     |      /      /  /_\  \   |  . `  |     \   \      /  /_\  \  |  |         |  |     |  | |  |  |  | |  . `  |     \   \
    //    |  |     |  |\  \----./  _____  \  |  |\   | .----)   |    /  _____  \ |  `----.    |  |     |  | |  `--'  | |  |\   | .----)   |
    //    |__|     | _| `._____/__/     \__\ |__| \__| |_______/    /__/     \__\ \______|    |__|     |__|  \______/  |__| \__| |_______/


    MorphiumTransactionContext startTransaction(boolean autoCommit);

    boolean isTransactionInProgress();

    void commitTransaction() throws MorphiumDriverException;

    MorphiumTransactionContext getTransactionContext();

    void setTransactionContext(MorphiumTransactionContext ctx);

    void abortTransaction() throws MorphiumDriverException;


    //.______       __    __  .__   __.      ______   ______   .___  ___. .___  ___.      ___      .__   __.  _______
    //|   _  \     |  |  |  | |  \ |  |     /      | /  __  \  |   \/   | |   \/   |     /   \     |  \ |  | |       \
    //|  |_)  |    |  |  |  | |   \|  |    |  ,----'|  |  |  | |  \  /  | |  \  /  |    /  ^  \    |   \|  | |  .--.  |
    //|      /     |  |  |  | |  . `  |    |  |     |  |  |  | |  |\/|  | |  |\/|  |   /  /_\  \   |  . `  | |  |  |  |
    //|  |\  \----.|  `--'  | |  |\   |    |  `----.|  `--'  | |  |  |  | |  |  |  |  /  _____  \  |  |\   | |  '--'  |
    //| _| `._____| \______/  |__| \__|     \______| \______/  |__|  |__| |__|  |__| /__/     \__\ |__| \__| |_______/

    //    SingleElementResult runCommandSingleResult(SingleResultCommand cmd) throws MorphiumDriverException;
    //
    //    CursorResult runCommand(MultiResultCommand cmd) throws MorphiumDriverException;
    //
    //    ListResult runCommandList(MultiResultCommand cmd) throws MorphiumDriverException;

    //Map<String, Object> runCommand(String db, Map<String, Object> cmd) throws MorphiumDriverException;


    Map<String, Object> getReplsetStatus() throws MorphiumDriverException;

    Map<String, Object> getDBStats(String db) throws MorphiumDriverException;

    Map<String, Object> getCollStats(String db, String coll) throws MorphiumDriverException;


    //CursorResult runCommand(String db, Map<String, Object> cmd) throws MorphiumDriverException;


    //RunCommandResult sendCommand(String db, Map<String, Object> cmd) throws MorphiumDriverException;

    int getMaxConnectionLifetime();

    void setMaxConnectionLifetime(int timeout);

    int getMaxConnectionIdleTime();

    void setMaxConnectionIdleTime(int time);

    int getConnectionTimeout();

    void setConnectionTimeout(int timeout);

    int getDefaultW();

    void setDefaultW(int w);

    int getHeartbeatFrequency();

    void setHeartbeatFrequency(int heartbeatFrequency);

    ReadPreference getDefaultReadPreference();

    void setDefaultReadPreference(ReadPreference rp);

    int getDefaultBatchSize();

    void setDefaultBatchSize(int defaultBatchSize);

    boolean isUseSSL();
    void setUseSSL(boolean useSSL);

    javax.net.ssl.SSLContext getSslContext();
    void setSslContext(javax.net.ssl.SSLContext sslContext);

    boolean isSslInvalidHostNameAllowed();
    void setSslInvalidHostNameAllowed(boolean sslInvalidHostNameAllowed);

    /**
     * Returns the authentication mechanism.
     * {@code null} means auto-select SCRAM (default).
     * {@code "MONGODB-X509"} means X.509 client-certificate authentication.
     */
    String getAuthMechanism();

    /**
     * Sets the authentication mechanism.
     * Use {@code "MONGODB-X509"} for X.509 client-certificate authentication with MongoDB Atlas.
     * Requires {@link #setUseSSL(boolean) useSSL=true} and a client certificate in the SSLContext.
     */
    void setAuthMechanism(String mechanism);

    boolean isDefaultJ();

    void setDefaultJ(boolean j);


    //____    __    ____  ___   .___________.  ______  __    __
    //\   \  /  \  /   / /   \  |           | /      ||  |  |  |
    // \   \/    \/   / /  ^  \ `---|  |----`|  ,----'|  |__|  |
    //  \            / /  /_\  \    |  |     |  |     |   __   |
    //   \    /\    / /  _____  \   |  |     |  `----.|  |  |  |
    //    \__/  \__/ /__/     \__\  |__|      \______||__|  |__|
    void watch(WatchCommand settings) throws MorphiumDriverException;

    //  ______   ______   .__   __. .__   __.  _______   ______ .___________. __    ______   .__   __.      _______.
    // /      | /  __  \  |  \ |  | |  \ |  | |   ____| /      ||           ||  |  /  __  \  |  \ |  |     /       |
    //|  ,----'|  |  |  | |   \|  | |   \|  | |  |__   |  ,----'`---|  |----`|  | |  |  |  | |   \|  |    |   (----`
    //|  |     |  |  |  | |  . `  | |  . `  | |   __|  |  |         |  |     |  | |  |  |  | |  . `  |     \   \
    //|  `----.|  `--'  | |  |\   | |  |\   | |  |____ |  `----.    |  |     |  | |  `--'  | |  |\   | .----)   |
    // \______| \______/  |__| \__| |__| \__| |_______| \______|    |__|     |__|  \______/  |__| \__| |_______/
    //MongoConnection getConnection(ConnectionType type);

    MongoConnection getReadConnection(ReadPreference rp);

    MongoConnection getPrimaryConnection(WriteConcern wc) throws MorphiumDriverException;

    /**
     * Tells the driver that {@code rejectedBy} - a connection it handed out for the primary -
     * answered a not-primary/stepdown error (see
     * {@link de.caluga.morphium.driver.commands.StepDownErrors}). A driver with topology
     * discovery uses this to refresh its notion of the primary right away, ahead of its next
     * heartbeat, so that the caller's next {@link #getPrimaryConnection(WriteConcern)} does not
     * hand out the same stale node again (#393). The connection is still borrowed by the caller
     * when this is called and is released by the caller afterwards. The default does nothing:
     * without discovery there is nothing to refresh. Implementations must not throw.
     *
     * @param rejectedBy the primary connection whose node answered "not primary"
     */
    default void refreshPrimaryAfterStepDown(MongoConnection rejectedBy) {
    }

    void releaseConnection(MongoConnection con);
    void closeConnection(MongoConnection con);

    boolean exists(String db, String coll) throws MorphiumDriverException;


    boolean exists(String db) throws MorphiumDriverException;


    BulkRequestContext createBulkContext(Morphium m, String db, String collection, boolean ordered, WriteConcern wc);

    Map<DriverStatsKey, Double> getDriverStats();

    /** Increments one driver statistic counter; drivers without a counter map ignore it. */
    default void incrementDriverStat(DriverStatsKey key) {
    }

    void setLocalThreshold(int threshold);
    int getLocalThreshold();


    enum DriverStatsKey {
        CONNECTIONS_OPENED, CONNECTIONS_CLOSED, CONNECTIONS_BORROWED, CONNECTIONS_RELEASED, CONNECTIONS_IN_POOL,
        ERRORS, FAILOVERS,
        WRITE_CONCERN_ERRORS,
        MSG_SENT, REPLY_PROCESSED, REPLY_IN_MEM, REPLY_RECEIVED,
        THREADS_CREATED, CONNECTIONS_IN_USE,
        THREADS_WAITING_FOR_CONNECTION,
        RETRIED_WRITES,
    }
    enum CompressionType {
        NONE, ZLIB, SNAPPY, ZSTD,
    }
}
