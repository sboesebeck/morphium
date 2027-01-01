package de.caluga.morphium.config;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.ReadPreferenceType;
import de.caluga.morphium.driver.wire.PooledDriver;

import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.util.ArrayList;
import java.util.List;

@Embedded
public class DriverSettings extends Settings {

    private MorphiumConfig.CompressionType compressionType = MorphiumConfig.CompressionType.NONE;
    private String uuidRepresentation;
    // #293: the only retry flags, both default true in 7.0 (they were unread before - the
    // retry loops ran regardless; false now disables retries for that operation kind entirely)
    private boolean retryReads = true;
    private boolean retryWrites = true;
    private int readTimeout = 0;
    // off: the value was not handed to the driver before 7.0, on would change the load distribution (#625)
    private int localThreshold = -1;
    private int maxConnectionIdleTime = 30000;
    private int maxConnectionLifeTime = 600000;
    private int cursorBatchSize = 1000;
    // Batch size for change stream getMore. With batchSize=1 the stream delivers exactly one event
    // per getMore round-trip, which caps throughput at ~1/network-RTT — fine on localhost, but a
    // bottleneck over high-latency links (e.g. SSH/SOCKS tunnels) where a busy stream cannot keep
    // up and falls behind. A larger value lets one round-trip drain many backlogged events without
    // any latency penalty (awaitData still returns as soon as the first event is available).
    // Bounded in practice by MongoDB's ~16MB per-reply limit regardless of this count.
    private int changeStreamBatchSize = 100;
    private int heartbeatFrequency = 1000;
    private int idleSleepTime = 20;


    private String driverName = PooledDriver.driverName;
    // Sent to MongoDB as client.application.name in the connection handshake; shows up in
    // db.currentOp(), server logs and profiler output. MongoDB truncates values over 128 bytes.
    private String appName = "Morphium";
    @Transient
    // primaryPreferred, like the reads morphium sent over the wire before the read preference
    // became wire-effective (#362): on a mongos nothing changes, on a replica set an unconfigured
    // setup reads from the primary, like the official drivers do
    private ReadPreference defaultReadPreference = ReadPreference.primaryPreferred();
    // Kept in sync with defaultReadPreference and, unlike the ReadPreference object itself,
    // serializable - this is what carries the setting through a properties round trip.
    private String defaultReadPreferenceType = ReadPreference.primaryPreferred().getType().name();

    private int serverSelectionTimeout = 30000;
    private boolean inMemorySharedDatabases = false;
    // #336 (MOR-127): the InMemoryDriver sends a command through the BSON encoder and decoder before it runs it, so that it stores what a wire driver reads back from MongoDB.
    // A migration switch for the 7.x line, removed in 8.0; the accessors are deprecated from the start, Morphium itself reads the value through them in one place only.
    private boolean inMemoryStoresEncodedForm = true;
    private boolean sharedConnectionPool = false;

    public int getIdleSleepTime() {
        return idleSleepTime;
    }

    public DriverSettings setIdleSleepTime(int idleSleepTime) {
        this.idleSleepTime = idleSleepTime;
        return this;
    }

    public int getServerSelectionTimeout() {
        return serverSelectionTimeout;
    }
    public DriverSettings setServerSelectionTimeout(int serverSelectionTimeout) {
        this.serverSelectionTimeout = serverSelectionTimeout;
        return this;
    }

    public MorphiumConfig.CompressionType getCompressionType() {
        return compressionType;
    }
    public DriverSettings setCompressionType(MorphiumConfig.CompressionType compressionType) {
        this.compressionType = compressionType;
        return this;
    }
    /**
     * The configured value, which nothing uses.
     *
     * @return the value as configured, may be {@code null}
     * @deprecated since 7.0. The setting has no effect and never had one: the drivers always write a UUID as binary
     *             subtype 4 (standard), and binary subtype 3 is always read as Java legacy. The option {@code uuidRepresentation}
     *             of a connection URI is not evaluated either. It stays so that existing configurations still start. No replacement,
     *             drop the call.
     */
    @Deprecated(since = "7.0", forRemoval = false)
    public String getUuidRepresentation() {
        return uuidRepresentation;
    }

    /**
     * Has no effect, apart from a warning at start for a value other than {@code STANDARD}.
     *
     * @param uuidRepresentation ignored
     * @return this
     * @deprecated since 7.0. The setting has no effect and never had one: the drivers always write a UUID as binary
     *             subtype 4 (standard), and binary subtype 3 is always read as Java legacy. The option {@code uuidRepresentation}
     *             of a connection URI is not evaluated either. It stays so that existing configurations still start. No replacement,
     *             drop the call.
     */
    @Deprecated(since = "7.0", forRemoval = false)
    public DriverSettings setUuidRepresentation(String uuidRepresentation) {
        this.uuidRepresentation = uuidRepresentation;
        return this;
    }
    public boolean isRetryReads() {
        return retryReads;
    }
    public DriverSettings setRetryReads(boolean retryReads) {
        this.retryReads = retryReads;
        return this;
    }
    public boolean isRetryWrites() {
        return retryWrites;
    }
    /**
     * Default true. Writes are retried after rejections (step-down, write conflict) and send failures; false: one attempt, the error goes out at once.
     * <p>On a replica set, a mongos or a PoppyDB which deduplicates them, single-document writes are also retryable writes (#568): insert, an update
     * without a {@code multi} statement, a delete where every statement has limit 1, findAndModify. They carry a session and a transaction number, and a
     * write whose reply is lost is sent again; the server applies it once. This ends with the retry budget, or with the first repetition that waits for its reply in vain. A read timeout counts as a lost reply and the repetition waits
     * as long again, so a write slower than {@code maxWaitTime} usually ends with {@code MorphiumWriteStateUnknownException} after two timeouts.
     * Not retryable: writes inside a transaction, with {@code w: 0}, to the databases admin, config and local, on a standalone mongod or CosmosDB,
     * findAndModify on a time series collection (mongod refuses it, it is sent without a number then), and anything sent with
     * {@code executeAsync()}, a {@code GenericCommand} or {@code sendCommand} directly.
     */
    public DriverSettings setRetryWrites(boolean retryWrites) {
        this.retryWrites = retryWrites;
        return this;
    }
    public int getReadTimeout() {
        return readTimeout;
    }
    public DriverSettings setReadTimeout(int readTimeout) {
        this.readTimeout = readTimeout;
        return this;
    }
    public int getLocalThreshold() {
        return localThreshold;
    }
    public DriverSettings setLocalThreshold(int localThreshold) {
        this.localThreshold = localThreshold;
        return this;
    }
    public int getMaxConnectionIdleTime() {
        return maxConnectionIdleTime;
    }
    public DriverSettings setMaxConnectionIdleTime(int maxConnectionIdleTime) {
        this.maxConnectionIdleTime = maxConnectionIdleTime;
        return this;
    }
    public int getMaxConnectionLifeTime() {
        return maxConnectionLifeTime;
    }
    public DriverSettings setMaxConnectionLifeTime(int maxConnectionLifeTime) {
        this.maxConnectionLifeTime = maxConnectionLifeTime;
        return this;
    }
    public int getCursorBatchSize() {
        return cursorBatchSize;
    }
    public DriverSettings setCursorBatchSize(int cursorBatchSize) {
        this.cursorBatchSize = cursorBatchSize;
        return this;
    }
    public int getChangeStreamBatchSize() {
        return changeStreamBatchSize;
    }
    public DriverSettings setChangeStreamBatchSize(int changeStreamBatchSize) {
        this.changeStreamBatchSize = changeStreamBatchSize;
        return this;
    }
    public String getAppName() {
        return appName;
    }

    public DriverSettings setAppName(String appName) {
        this.appName = appName;
        return this;
    }

    public String getDriverName() {
        return driverName;
    }
    public DriverSettings setDriverName(String driverName) {
        this.driverName = driverName;
        return this;
    }
    public ReadPreference getDefaultReadPreference() {
        // The ReadPreference object is @Transient: it does not survive a properties round trip
        // (Settings.copy() carries it). The type name does survive, so whenever the two have
        // drifted apart it is the one that still knows what was configured, and the object is
        // rebuilt from it.
        if (defaultReadPreferenceType != null
            && (defaultReadPreference == null || defaultReadPreference.getType() == null
                || !defaultReadPreferenceType.equalsIgnoreCase(defaultReadPreference.getType().name()))) {
            ReadPreference rebuilt = readPreferenceFromType(defaultReadPreferenceType);

            if (rebuilt != null) {
                defaultReadPreference = rebuilt;
            }
        }

        return defaultReadPreference;
    }
    public DriverSettings setDefaultReadPreference(ReadPreference defaultReadPreference) {
        this.defaultReadPreference = defaultReadPreference;
        this.defaultReadPreferenceType = defaultReadPreference == null || defaultReadPreference.getType() == null
                                         ? null : defaultReadPreference.getType().name();
        return this;
    }
    public String getDefaultReadPreferenceType() {
        return defaultReadPreferenceType;
    }
    public DriverSettings setDefaultReadPreferenceType(String defaultReadPreferenceType) {
        if (defaultReadPreferenceType == null) {
            this.defaultReadPreferenceType = null;
            this.defaultReadPreference = null;
            return this;
        }

        ReadPreference rp = readPreferenceFromType(defaultReadPreferenceType);

        if (rp == null) {
            // unparseable - keep the previous setting rather than storing a value that would be
            // written out again on the next dump and fail to parse again on the next read
            return this;
        }

        this.defaultReadPreferenceType = defaultReadPreferenceType;
        this.defaultReadPreference = rp;
        return this;
    }

    /**
     * Rebuilds the ReadPreference from its serialized type name. Tag sets are not part of the
     * properties representation, so a tagged preference loses its tags on a round trip.
     * Returns null for an unknown or absent type name, leaving the caller's value untouched.
     */
    private static ReadPreference readPreferenceFromType(String typeName) {
        if (typeName == null || typeName.isBlank()) {
            return null;
        }

        try {
            ReadPreference rp = new ReadPreference();
            rp.setType(ReadPreferenceType.valueOf(typeName.trim().toUpperCase()));
            return rp;
        } catch (IllegalArgumentException e) {
            LoggerFactory.getLogger(DriverSettings.class)
                         .error("Unknown read preference type '{}' - keeping current setting", typeName);
            return null;
        }
    }
    public int getHeartbeatFrequency() {
        return heartbeatFrequency;
    }
    public DriverSettings setHeartbeatFrequency(int heartbeatFrequency) {
        this.heartbeatFrequency = heartbeatFrequency;
        return this;
    }

    public boolean isInMemorySharedDatabases() {
        return inMemorySharedDatabases;
    }

    /**
     * Whether the InMemoryDriver stores and compares the values of a command in the form a wire driver reads back from MongoDB (#336): an enum in a raw map as its String, a
     * Character as an Integer, a Float as a Double, a Set as a List, an {@code org.bson.types.ObjectId} as a MorphiumId; a value the wire encoder refuses is refused. On by
     * default. Off restores the behaviour before 7.0: the driver keeps the Java object of a raw command. One rule per driver: instances that share an InMemoryDriver
     * ({@code inMemorySharedDatabases}, {@code sharedConnectionPool}) must use the same value. No effect on the other drivers.
     *
     * @return true if the InMemoryDriver stores the encoded form
     * @deprecated since 7.0. The switch is a migration aid for tests that rely on the InMemoryDriver keeping the Java object a raw command supplied; it exists for the 7.x
     *             line and is removed in 8.0, where the encoded form is the only one. No replacement: correct the test (see docs/howtos/migration-v6-to-v7.md).
     */
    @Deprecated(since = "7.0", forRemoval = true)
    public boolean isInMemoryStoresEncodedForm() {
        return inMemoryStoresEncodedForm;
    }

    /**
     * See {@link #isInMemoryStoresEncodedForm()}.
     *
     * @param inMemoryStoresEncodedForm false keeps the Java objects of a raw command in the InMemoryDriver, as before 7.0
     * @return this
     * @deprecated since 7.0. The switch is a migration aid for tests that rely on the InMemoryDriver keeping the Java object a raw command supplied; it exists for the 7.x
     *             line and is removed in 8.0, where the encoded form is the only one. No replacement: correct the test (see docs/howtos/migration-v6-to-v7.md).
     */
    @Deprecated(since = "7.0", forRemoval = true)
    public DriverSettings setInMemoryStoresEncodedForm(boolean inMemoryStoresEncodedForm) {
        this.inMemoryStoresEncodedForm = inMemoryStoresEncodedForm;
        return this;
    }

    public DriverSettings setInMemorySharedDatabases(boolean inMemorySharedDatabases) {
        this.inMemorySharedDatabases = inMemorySharedDatabases;
        return this;
    }

    public boolean isSharedConnectionPool() {
        return sharedConnectionPool;
    }

    public DriverSettings setSharedConnectionPool(boolean sharedConnectionPool) {
        this.sharedConnectionPool = sharedConnectionPool;
        return this;
    }
}
