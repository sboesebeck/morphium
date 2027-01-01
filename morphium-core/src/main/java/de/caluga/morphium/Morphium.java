/*
 */
package de.caluga.morphium;

import de.caluga.morphium.objectmapping.ValueFreeRefusal;
import de.caluga.morphium.config.Secrets;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.*;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.lifecycle.*;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.bulk.MorphiumBulkContext;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.cache.MorphiumCacheImpl;
import de.caluga.morphium.changestream.ChangeStreamEvent;
import de.caluga.morphium.changestream.ChangeStreamListener;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.driver.AuthMechanisms;
import de.caluga.morphium.driver.*;
import de.caluga.morphium.driver.commands.*;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import de.caluga.morphium.driver.wireprotocol.OpCompressed;
import de.caluga.morphium.encryption.EncryptionKeyProvider;
import de.caluga.morphium.encryption.ValueEncryptionProvider;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.Msg;
import de.caluga.morphium.config.MessagingSettings;
import de.caluga.morphium.objectmapping.MorphiumObjectMapper;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.UpdateFieldGuards;
import de.caluga.morphium.query.QueryIterator;
import de.caluga.morphium.validation.JavaxValidationStorageListener;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.writer.MorphiumWriter;
import de.caluga.morphium.writer.MorphiumWriterImpl;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfoList;
import io.github.classgraph.ScanResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.ClassFileVersion;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.InvocationHandlerAdapter;
import net.bytebuddy.matcher.ElementMatchers;

import java.io.ByteArrayOutputStream;
import java.io.Serializable;
import java.lang.annotation.Annotation;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import de.caluga.morphium.driver.DnsSrvResolver;

/**
 * This is the single access point for accessing MongoDB. This conains a ton of convenience Methods
 * in a nutshell: all write access goes from Morphium->correct Writer
 * all read access done via query.
 *
 * @author stephan
 */
@SuppressWarnings({"WeakerAccess", "unused", "unchecked", "CommentedOutCode"})
public class Morphium extends MorphiumBase implements AutoCloseable {

    /**
     * singleton is usually not a good idea in j2ee-Context, but as we did it on
     * several places in
     * the Application it's the easiest way Usage: <code>
     * MorphiumConfig cfg=new MorphiumConfig("testdb",false,false,10,5000,2500);
     * cfg.addAddress("localhost",27017);
     * Morphium.config=cfg;
     * Morphium l=Morphium.get();
     * if (l==null) {
     * System.out.println("Error establishing connection!");
     * System.exit(1);
     * }
     * </code>
     *
     * @see MorphiumConfig
     */
    private static final Logger log = LoggerFactory.getLogger(Morphium.class);

    /** one warning per instance when a {@code waitForJournalCommit} requirement is dropped for a backend without journal (MOR-111) */
    private final AtomicBoolean journalDowngradeLogged = new AtomicBoolean(false);
    private final AtomicBoolean distinctHintDroppedLogged = new AtomicBoolean(false);

    private final ThreadLocal<Boolean> enableAutoValues = new ThreadLocal<>();
    private final ThreadLocal<Boolean> enableReadCache = new ThreadLocal<>();
    private final ThreadLocal<Boolean> disableWriteBuffer = new ThreadLocal<>();
    private final ThreadLocal<Boolean> disableAsyncWrites = new ThreadLocal<>();
    private final ThreadLocal<Boolean> preTransactionWriteBufferState = new ThreadLocal<>();
    // private final List<ProfilingListener> profilingListeners;
    private final List<ShutdownListener> shutDownListeners = new CopyOnWriteArrayList<>();
    private MorphiumConfig config;
    private Map<StatisticKeys, StatisticValue> stats = new ConcurrentHashMap<>();
    private List < MorphiumStorageListener<? >> listeners = new CopyOnWriteArrayList<>();
    private AnnotationAndReflectionHelper annotationHelper;
    private MorphiumObjectMapper objectMapper;
    private EncryptionKeyProvider encryptionKeyProvider;
    private ThreadPoolExecutor asyncOperationsThreadPool;
    private MorphiumDriver morphiumDriver;
    // the running async watches of this instance; registered under the lock close() sets "closed" with
    private final Set<AsyncWatch> asyncWatches = ConcurrentHashMap.newKeySet();
    private static final AtomicInteger watchThreadNumber = new AtomicInteger();
    private static final long WATCH_STOP_LIMIT_MS = 5000;
    private static final long WATCH_FORCED_STOP_LIMIT_MS = 1000;

    private JavaxValidationStorageListener lst;
    private ValueEncryptionProvider valueEncryptionProvider;
    private String CREDENTIAL_ENCRYPT_KEY_NAME;
    private final ConcurrentHashMap<String, SequenceGenerator> sequenceGenerators = new ConcurrentHashMap<>();
    private volatile boolean closed;

    private Class <? extends MorphiumMessaging > messagingClass;

    // Key used for shared driver lookup (null if not using shared driver)
    private String sharedDriverKey = null;
    // the part of it that may be logged
    private String sharedDriverKeyShown = null;

    private static java.util.List<Morphium> instances = new java.util.concurrent.CopyOnWriteArrayList<>();
    private static AtomicInteger maxInstances = new AtomicInteger();
    // Map to track InMemoryDriver instances by database name for sharing within a test scope
    private static final ConcurrentHashMap<Class<?>, Class<?>> proxyClassCache = new ConcurrentHashMap<>();
    private static final String PROXY_HANDLER_FIELD = "morphiumHandler";
    private static final java.util.concurrent.ConcurrentHashMap<String, MorphiumDriver> inMemoryDriversByDatabase = new java.util.concurrent.ConcurrentHashMap<>();
    private static final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> inMemoryDriverRefCounts = new java.util.concurrent.ConcurrentHashMap<>();
    // Map to track shared connection pool drivers by hosts+database key
    private static final java.util.concurrent.ConcurrentHashMap<String, MorphiumDriver> sharedDriversByKey = new java.util.concurrent.ConcurrentHashMap<>();
    private static final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicInteger> sharedDriverRefCounts = new java.util.concurrent.ConcurrentHashMap<>();
    // The instances that use a shared driver. A raw command does not know the instance that issues it, so the java.time rule belongs to the driver: the instances must agree on
    // useBsonDateForJavaTime (see joinSharedJavaTimeRule). Guarded by its own monitor, keyed by identity.
    private static final java.util.Map<MorphiumDriver, java.util.List<Morphium>> sharedJavaTimeOwners = new java.util.IdentityHashMap<>();

    public Morphium() {
        // profilingListeners = new CopyOnWriteArrayList<>();
        instances.add(this);

        if (maxInstances.get() < instances.size()) {
            maxInstances.set(instances.size());
            StatisticValue v = new StatisticValue();
            v.set(maxInstances.get());
            stats.putIfAbsent(StatisticKeys.INSTANCE_COUNT, v);
        }
    }

    public Morphium(String host, String db) {
        this();
        MorphiumConfig cfg = new MorphiumConfig(db, 100, 5000, 5000);
        cfg.clusterSettings().addHostToSeed(host);
        // cfg.setReplicasetMonitoring(false);
        setConfig(cfg);
    }

    public Morphium(String host, int port, String db) {
        this();
        MorphiumConfig cfg = new MorphiumConfig(db, 100, 5000, 5000);
        cfg.clusterSettings().addHostToSeed(host, port);
        setConfig(cfg);
    }

    public List<Morphium> getAlternativeMorphiums() {
        List<Morphium> alternativeInstances = new ArrayList<>();

        for (Morphium m : instances) {
            if (m == this) continue;

            alternativeInstances.add(m);
        }

        return alternativeInstances;
    }

    /**
     * init the MongoDbLayer. Uses Morphium-Configuration Object for Configuration.
     * Needs to be set
     * before use or RuntimeException is thrown! us used for de-referencing and
     * automatical save of
     * referenced entities all logging is done in INFO level
     *
     * @see MorphiumConfig
     */
    public Morphium(MorphiumConfig cfg) {
        this();
        setConfig(cfg);
    }

    public MorphiumConfig getConfig() {
        return config;
    }

    public void setConfig(MorphiumConfig cfg) {
        if (config != null) {
            throw new RuntimeException("Cannot change config!");
        }

        // a new configuration opens this instance again (reconnectToDb: close(), then setConfig()); without it the next close() would return early and keep the config
        closed = false;
        config = cfg;
        warnAboutUuidRepresentation();
        annotationHelper = new AnnotationAndReflectionHelper(cfg.objectMappingSettings().isCamelCaseConversionEnabled());
        // the constructor refuses a maximum below the core size; the effective size is set once the driver is known
        asyncOperationsThreadPool = new ThreadPoolExecutor(
                        getConfig().threadPoolSettings().getThreadPoolAsyncOpCoreSize(),
                        getConfig().threadPoolSettings().getThreadPoolAsyncOpMaxSize(),
                        Math.max(1, getConfig().threadPoolSettings().getThreadPoolAsyncOpKeepAliveTime()),
                        TimeUnit.MILLISECONDS,
                        new LinkedBlockingQueue<>(),
                        Thread.ofVirtual().name("asyncOp-", 0).factory()
        );
        initializeAndConnect();
        sizeAsyncOperationsThreadPool();
    }

    /**
     * With an unbounded queue a ThreadPoolExecutor never has more than core threads, so core and
     * maximum are set to the same size and idle threads end. A quarter of the connections: the
     * writer may use half of them already, and the change streams need theirs.
     */
    private void sizeAsyncOperationsThreadPool() {
        int core = getConfig().threadPoolSettings().getThreadPoolAsyncOpCoreSize();
        int max = getConfig().threadPoolSettings().getThreadPoolAsyncOpMaxSize();
        // one connection only: more threads would just wait for it
        int size = morphiumDriver instanceof SingleMongoConnectDriver ? core
                   : Math.min(max, Math.max(core, getConfig().connectionSettings().getMaxConnections() / 4));
        size = Math.max(1, size);
        // size is never above the maximum, so this order is always valid
        asyncOperationsThreadPool.setCorePoolSize(size);
        asyncOperationsThreadPool.setMaximumPoolSize(size);
        asyncOperationsThreadPool.allowCoreThreadTimeOut(true);
    }

    private boolean uuidRepresentationWarned;

    /** The one place that reads the deprecated setting: to tell that it does nothing. */
    @SuppressWarnings("deprecation")
    private void warnAboutUuidRepresentation() {
        String value = config.driverSettings().getUuidRepresentation();

        if (!uuidRepresentationWarned && value != null && !value.isBlank() && !value.equalsIgnoreCase("STANDARD")) {
            uuidRepresentationWarned = true;
            log.warn("uuidRepresentation={} has no effect: a UUID is written as binary subtype 4 (STANDARD), subtype 3 is read as Java legacy", value);
        }
    }

    public ThreadPoolExecutor getAsyncOperationsThreadPool() {
        return asyncOperationsThreadPool;
    }

    /** the messaging class that is set explicitly, null for none and for the default: then the name of the implementation decides */
    private static Class<? extends MorphiumMessaging> explicitMessagingClass(MessagingSettings settings) {
        Class<? extends MorphiumMessaging> cls = settings.getMessagingClass();
        return cls == de.caluga.morphium.messaging.SingleCollectionMessaging.class ? null : cls;
    }

    private void logExplicitMessagingClass() {
        String name = getConfig().messagingSettings().getMessagingImplementation();
        Messaging ann = messagingClass.getAnnotation(Messaging.class);
        log.info("Using Messaging class {}", messagingClass.getName());

        // "StandardMessaging" is the default of the setting, "SingleCollectionMessaging" what the getter returns for null
        if (!name.equals("StandardMessaging") && !name.equals("SingleCollectionMessaging") && (ann == null || !name.equals(ann.name()))) {
            log.warn("messagingImplementation={} is ignored, messagingClass={} is set and wins", name, messagingClass.getName());
        }
    }

    @SuppressWarnings("CommentedOutCode")
    private void initializeAndConnect() {
        if (config == null) {
            throw new RuntimeException("Please specify configuration!");
        }

        for (StatisticKeys k : StatisticKeys.values()) {
            stats.put(k, new StatisticValue());
        }

        // decided on every call: reconnectToDb() may bring a changed configuration
        messagingClass = explicitMessagingClass(getConfig().messagingSettings());

        if (messagingClass != null) {
            logExplicitMessagingClass();
        } else {
            if (getConfig().messagingSettings().getMessagingImplementation() == null) {
                messagingClass = de.caluga.morphium.messaging.SingleCollectionMessaging.class;
                log.info("Using Messaging SingleCollectionMessaging");
            } else {
                try {
                    List<String> messagingNames = ClassGraphCache.getClassesWithAnnotation(Messaging.class.getName());

                    if (log.isDebugEnabled()) {
                        log.debug("Found {} messaging implementations in classpath", messagingNames.size());
                    }

                    for (String cn : messagingNames) {
                        try {
                            Class c = AnnotationAndReflectionHelper.classForName(cn);
                            var ann = (Messaging)c.getAnnotation(Messaging.class);
                            String name = ann.name();

                            if (name.equals(config.messagingSettings().getMessagingImplementation())) {
                                log.info("Using Messaging {}: {}", name, ann.description());
                                messagingClass = c;
                                break;
                            }
                        } catch (Exception e) {
                            log.error("Error handling messaging implementation {}", cn, e);
                        }
                    }
                    if (messagingClass == null) {
                        log.error("Could not find messaging {}, using default", config.messagingSettings().getMessagingImplementation());
                        messagingClass = de.caluga.morphium.messaging.SingleCollectionMessaging.class;
                    }
                } catch (Exception e) {
                    log.error("Could not scan for Messaging implementations", e);
                }
            }
        }

        Runtime.getRuntime().addShutdownHook(new Thread() {
            @Override
            public void run() {
                setName("shutdown_hook");

                try {
                    close();
                } catch (Exception e) {
                    log.error("Morphium shutdown failed", e);
                }
            }
        });

        // #358: the URL is resolved before a driver is created or looked up (the key of a shared driver is made of its result) and
        // before anything is handed to a driver, also to one that was set by hand
        try {
            resolveAtlasUrlIfNeeded();
        } catch (RuntimeException | Error e) {
            closeAfterFailedInitialization();
            throw e;
        }

        if (morphiumDriver == null) {
            if (getConfig().driverSettings().getDriverName() == null) {
                getConfig().driverSettings().setDriverName(SingleMongoConnectDriver.driverName);
                morphiumDriver = new SingleMongoConnectDriver();
            } else {
                try {
                    List<String> driverNames = ClassGraphCache.getClassesWithAnnotation(Driver.class.getName());

                    if (log.isDebugEnabled()) {
                        log.debug("Found " + driverNames.size() + " drivers in classpath");
                    }

                    String driverName = getConfig().driverSettings().getDriverName();

                    for (String cn : driverNames) {
                        try {
                            @SuppressWarnings("rawtypes")
                            Class c = AnnotationAndReflectionHelper.classForName(cn);

                            if (Modifier.isAbstract(c.getModifiers())) {
                                continue;
                            }

                            var driverAnnotation = (Driver)c.getAnnotation(Driver.class);

                            if (driverAnnotation.name().equals(driverName)) {
                                log.debug("Found driverName: {} - {} " + driverName, driverAnnotation.description());

                                // Special handling for InMemoryDriver: optionally share instances within same database
                                // This allows multiple Morphium instances in a test to share the same in-memory database
                                // Different tests (different database names) get different driver instances
                                // Enable sharing with driverSettings().setInMemorySharedDatabases(true) OR setSharedConnectionPool(true)
                                // Both settings have the same effect for InMemoryDriver - they share driver instances by database name
                                if (driverAnnotation.name().equals(InMemoryDriver.driverName) &&
                                    (getConfig().driverSettings().isInMemorySharedDatabases() || getConfig().driverSettings().isSharedConnectionPool())) {
                                    String dbName = getConfig().connectionSettings().getDatabase();
                                    morphiumDriver = inMemoryDriversByDatabase.computeIfAbsent(dbName, k -> {
                                        try {
                                            MorphiumDriver newDriver = (MorphiumDriver) c.getDeclaredConstructor().newInstance();
                                            log.info("Created new shared InMemoryDriver for database '{}' (driver hashcode: {})", dbName, System.identityHashCode(newDriver));
                                            return newDriver;
                                        } catch (Exception e) {
                                            throw new RuntimeException("Failed to create InMemoryDriver", e);
                                        }
                                    });
                                    // Increment reference count for this shared driver
                                    inMemoryDriverRefCounts.computeIfAbsent(dbName, k -> new java.util.concurrent.atomic.AtomicInteger(0)).incrementAndGet();
                                    log.info("Using shared InMemoryDriver for database '{}' (driver hashcode: {}, refCount: {})",
                                             dbName, System.identityHashCode(morphiumDriver), inMemoryDriverRefCounts.get(dbName).get());
                                } else if (!driverAnnotation.name().equals(InMemoryDriver.driverName) && getConfig().driverSettings().isSharedConnectionPool()) {
                                    // Shared connection pool for real drivers (not InMemory)
                                    // Key is based on sorted hosts, database name, TLS and login (without the password)
                                    sharedDriverKey = buildSharedDriverKey();
                                    sharedDriverKeyShown = shownSharedDriverKey();
                                    morphiumDriver = sharedDriversByKey.computeIfAbsent(sharedDriverKey, k -> {
                                        try {
                                            MorphiumDriver newDriver = (MorphiumDriver) c.getDeclaredConstructor().newInstance();
                                            log.info("Created new shared driver for key '{}' (driver hashcode: {})", sharedDriverKeyShown, System.identityHashCode(newDriver));
                                            return newDriver;
                                        } catch (Exception e) {
                                            throw new RuntimeException("Failed to create shared driver", e);
                                        }
                                    });
                                    // Increment reference count for this shared driver
                                    sharedDriverRefCounts.computeIfAbsent(sharedDriverKey, k -> new java.util.concurrent.atomic.AtomicInteger(0)).incrementAndGet();
                                    log.info("Using shared driver for key '{}' (driver hashcode: {}, refCount: {})",
                                             sharedDriverKeyShown, System.identityHashCode(morphiumDriver), sharedDriverRefCounts.get(sharedDriverKey).get());
                                } else {
                                    morphiumDriver = (MorphiumDriver) c.getDeclaredConstructor().newInstance();
                                }
                            }

                            // var flds = annotationHelper.getAllFields(c);
                            // for (var f : flds) {
                            //     if (Modifier.isStatic(f.getModifiers()) && Modifier.isFinal(f.getModifiers()) && Modifier.isPublic(f.getModifiers()) && f.getName().equals("driverName")) {
                            //         String dn = (String) f.get(c);
                            //         log.debug("Found driverName: " + dn);
                            //         if (dn.equals(getConfig().driverSettings().getDriverName())) {
                            //             morphiumDriver = (MorphiumDriver) c.getDeclaredConstructor().newInstance();
                            //         }
                            //         break;
                            //     }
                            // }
                        } catch (Throwable e) {
                            log.error("Could not load driver " + getConfig().driverSettings().getDriverName(), e);
                        }
                    }

                    if (morphiumDriver == null) {
                        morphiumDriver = new SingleMongoConnectDriver(); // default
                    }
                } catch (Exception e) {
                    throw MorphiumException.unchecked(e);
                }
            }
        }

        try {
            configureAndConnectDriver();
        } catch (RuntimeException | Error e) {
            // A throw after the driver exists leaves it - and its non-daemon heartbeat/pool
            // threads - unreachable: the Morphium constructor never hands the caller an instance
            // to close(), so those threads would run for the life of the JVM (IM-951). Run the
            // normal close path here (refcount-aware, so a driver shared with live instances stays
            // up).
            closeAfterFailedInitialization();
            throw e;
        }
    }

    /** Closes this instance after its initialization failed; a failure of the cleanup is only logged, it must not mask the original error. */
    private void closeAfterFailedInitialization() {
        try {
            close();
        } catch (Exception cleanupFailure) {
            log.warn("Cleanup after failed Morphium initialization failed", cleanupFailure);
        }
    }

    private boolean isJavaTimeAsBsonDateConfigured() {
        return getConfig() != null && getConfig().objectMappingSettings().isUseBsonDateForJavaTime();
    }

    /** The stored form of the InMemoryDriver (#336), as this instance is configured. The one place that reads the deprecated migration switch. */
    @SuppressWarnings("removal")
    private boolean isInMemoryStoresEncodedFormConfigured() {
        return getConfig() == null || getConfig().driverSettings().isInMemoryStoresEncodedForm();
    }

    /** Hands the rule for the stored form to an InMemoryDriver; the other drivers have a wire and no such rule. */
    @SuppressWarnings("removal")
    private static void setStoredFormRule(MorphiumDriver driver, java.util.function.BooleanSupplier rule) {
        if (driver instanceof InMemoryDriver inMem) {
            inMem.setStoresEncodedForm(rule);
        }
    }

    /** True when the driver of this instance was taken from the shared ones, so that other instances may use it as well. */
    private boolean usesSharedDriver() {
        if (sharedDriverKey != null) {
            return true;
        }

        return morphiumDriver.getName().equals(InMemoryDriver.driverName) && (getConfig().driverSettings().isInMemorySharedDatabases() || getConfig().driverSettings().isSharedConnectionPool());
    }

    /**
     * A raw command is built from a connection of the driver and does not know the instance that issues it, so the java.time rule ({@code useBsonDateForJavaTime}) is one rule per
     * driver. For a shared driver the instances that use it must agree: the one that disagrees is refused here, with the setting named, instead of silently switching the rule of
     * all the others (the instance that was created last used to win).
     *
     * <p>The stored form of the InMemoryDriver ({@code inMemoryStoresEncodedForm}, #336) is such a rule as well and is handled the same way, here.
     */
    private void joinSharedJavaTimeRule() {
        synchronized (sharedJavaTimeOwners) {
            java.util.List<Morphium> owners = sharedJavaTimeOwners.computeIfAbsent(morphiumDriver, d -> new java.util.concurrent.CopyOnWriteArrayList<>());
            boolean mine = isJavaTimeAsBsonDateConfigured();

            for (Morphium other : owners) {
                if (other.getConfig() != null && other.isJavaTimeAsBsonDateConfigured() != mine) {
                    throw new IllegalStateException("useBsonDateForJavaTime is " + mine + " for this Morphium, but " + other.isJavaTimeAsBsonDateConfigured()
                                                    + " for another instance that uses the same shared driver (database '" + getConfig().connectionSettings().getDatabase()
                                                    + "'). A shared driver sends a java.time value in a raw command one way for all its instances: give every instance that shares the driver the same setting, "
                                                    + "or do not share the driver (sharedConnectionPool / inMemorySharedDatabases).");
                }
            }

            boolean myStoredForm = isInMemoryStoresEncodedFormConfigured();

            if (morphiumDriver instanceof InMemoryDriver) {
                for (Morphium other : owners) {
                    if (other.getConfig() != null && other.isInMemoryStoresEncodedFormConfigured() != myStoredForm) {
                        throw new IllegalStateException("inMemoryStoresEncodedForm is " + myStoredForm + " for this Morphium, but " + other.isInMemoryStoresEncodedFormConfigured()
                                                        + " for another instance that uses the same shared InMemoryDriver (database '" + getConfig().connectionSettings().getDatabase()
                                                        + "'). A shared driver stores the values of a raw command one way for all its instances: give every instance that shares the driver the same setting, "
                                                        + "or do not share the driver (sharedConnectionPool / inMemorySharedDatabases).");
                    }
                }
            }

            owners.add(this);

            if (owners.size() == 1) {
                setStoredFormRule(morphiumDriver, () -> {
                    for (Morphium o : owners) {
                        if (o.getConfig() != null) {
                            return o.isInMemoryStoresEncodedFormConfigured();
                        }
                    }

                    return true;
                });
                // the owners are read live; the rule is the one of the first owner that is still open (all of them agree)
                morphiumDriver.setJavaTimeAsBsonDate(() -> {
                    for (Morphium o : owners) {
                        if (o.getConfig() != null) {
                            return o.isJavaTimeAsBsonDateConfigured();
                        }
                    }

                    return false;
                });
            }
        }
    }

    private void leaveSharedJavaTimeRule() {
        synchronized (sharedJavaTimeOwners) {
            java.util.List<Morphium> owners = sharedJavaTimeOwners.get(morphiumDriver);

            if (owners != null) {
                owners.remove(this);

                if (owners.isEmpty()) {
                    sharedJavaTimeOwners.remove(morphiumDriver);
                }
            }
        }
    }

    /**
     * Driver attribute setup, primary connect and post-connect initialization. Split out of
     * {@link #setConfig(MorphiumConfig)} so a failure anywhere in here is caught in one place and
     * releases the already-created driver instead of leaking its threads.
     */
    private void configureAndConnectDriver() {
        morphiumDriver.setConnectionTimeout(getConfig().connectionSettings().getConnectionTimeout());
        morphiumDriver.setMaxConnections(getConfig().connectionSettings().getMaxConnections());
        morphiumDriver.setMinConnections(getConfig().connectionSettings().getMinConnections());
        morphiumDriver.setReadTimeout(getConfig().driverSettings().getReadTimeout());
        morphiumDriver.setRetryReads(getConfig().driverSettings().isRetryReads());
        morphiumDriver.setRetryWrites(getConfig().driverSettings().isRetryWrites());
        morphiumDriver.setHeartbeatFrequency(getConfig().driverSettings().getHeartbeatFrequency());
        morphiumDriver.setAppName(getConfig().driverSettings().getAppName());
        morphiumDriver.setMaxConnectionIdleTime(getConfig().driverSettings().getMaxConnectionIdleTime());
        morphiumDriver.setMaxConnectionLifetime(getConfig().driverSettings().getMaxConnectionLifeTime());
        morphiumDriver.setMaxWaitTime(getConfig().connectionSettings().getMaxWaitTime());
        // #394: the retry pair of the config now reaches the driver - one pair of settings,
        // applied at construction, with the driver's own 5/100 ms as the defaults (the config
        // pair used to be read only by the ChangeStreamMonitor and the SequenceGenerator, so
        // cfg.connectionSettings().setRetriesOnNetworkError(10) silently left the driver at 5).
        morphiumDriver.setRetriesOnNetworkError(getConfig().connectionSettings().getRetriesOnNetworkError());
        morphiumDriver.setSleepBetweenErrorRetries(getConfig().connectionSettings().getSleepBetweenNetworkErrorRetries());
        morphiumDriver.setIdleSleepTime(getConfig().driverSettings().getIdleSleepTime());
        morphiumDriver.setCompression(getConfig().driverSettings().getCompressionType().getCode());
        morphiumDriver.setDefaultBatchSize(getConfig().driverSettings().getCursorBatchSize());
        morphiumDriver.setServerSelectionTimeout(getConfig().driverSettings().getServerSelectionTimeout());
        morphiumDriver.setLocalThreshold(getConfig().driverSettings().getLocalThreshold());
        // a java.time value in a map that is sent by hand goes the way the mappers write it; read live, like they do
        if (usesSharedDriver()) {
            joinSharedJavaTimeRule();
        } else {
            morphiumDriver.setJavaTimeAsBsonDate(this::isJavaTimeAsBsonDateConfigured);
            setStoredFormRule(morphiumDriver, this::isInMemoryStoresEncodedFormConfigured);
        }

        morphiumDriver.setUseSSL(getConfig().connectionSettings().isUseSSL());
        morphiumDriver.setSslContext(getConfig().connectionSettings().getSslContext());
        morphiumDriver.setSslInvalidHostNameAllowed(getConfig().connectionSettings().isSslInvalidHostNameAllowed());

        if (getConfig().clusterSettings().getHostSeed().isEmpty() && !(morphiumDriver instanceof InMemoryDriver)) {
            throw new RuntimeException("Error - no server address specified!");
        }

        setValidationSupport();

        try {
            objectMapper = new ObjectMapperImpl();
            objectMapper.setMorphium(this);
        } catch (Exception e) {
            throw MorphiumException.unchecked(e);
        }

        try {
            encryptionKeyProvider = getConfig().encryptionSettings().getEncryptionKeyProviderClass().getDeclaredConstructor().newInstance();

            if (getConfig().encryptionSettings().getCredentialsEncryptionKey() != null) {
                encryptionKeyProvider.setEncryptionKey(CREDENTIAL_ENCRYPT_KEY_NAME, getConfig().encryptionSettings().getCredentialsEncryptionKey().getBytes(StandardCharsets.UTF_8));
            }

            if (getConfig().encryptionSettings().getCredentialsDecryptionKey() != null) {
                encryptionKeyProvider.setDecryptionKey(CREDENTIAL_ENCRYPT_KEY_NAME, getConfig().encryptionSettings().getCredentialsDecryptionKey().getBytes(StandardCharsets.UTF_8));
            }
        } catch (Exception e) {
            throw MorphiumException.unchecked(e);
        }

        try {
            valueEncryptionProvider = getConfig().encryptionSettings().getValueEncryptionProviderClass().getDeclaredConstructor().newInstance();
        } catch (Exception e) {
            throw MorphiumException.unchecked(e);
        }

        // Propagate the auth mechanism to the driver before connecting: a value that is not
        // implemented, or a SCRAM mechanism without credentials, fails here, before anything is sent
        String authMechanism = AuthMechanisms.normalize(getConfig().getAuthMechanism());

        if (authMechanism != null) {
            var auth = getConfig().authSettings();
            boolean encrypted = Boolean.TRUE.equals(getConfig().encryptionSettings().getCredentialsEncrypted());
            // with encrypted credentials the auth database defaults to admin
            AuthMechanisms.requireCredentials(authMechanism, encrypted ? "admin" : auth.getMongoAuthDb(), auth.getMongoLogin(),
                                              auth.getMongoPassword());
            morphiumDriver.setAuthMechanism(authMechanism);
        }

        if (getConfig().authSettings().getMongoLogin() != null && getConfig().authSettings().getMongoPassword() != null) {
            if (getConfig().encryptionSettings().getCredentialsEncrypted() != null && getConfig().encryptionSettings().getCredentialsEncrypted()) {
                var key = getEncryptionKeyProvider().getDecryptionKey(CREDENTIAL_ENCRYPT_KEY_NAME);
                valueEncryptionProvider.setEncryptionKey(getEncryptionKeyProvider().getEncryptionKey(CREDENTIAL_ENCRYPT_KEY_NAME));
                valueEncryptionProvider.setDecryptionKey(getEncryptionKeyProvider().getDecryptionKey(CREDENTIAL_ENCRYPT_KEY_NAME));

                if (key == null) {
                    throw new RuntimeException(("Cannot decrypt - no key for mongodb_crendentials set!"));
                }

                try {
                    var user = new String(getValueEncrpytionProvider().decrypt(Base64.getDecoder().decode(getConfig().authSettings().getMongoLogin())));
                    var passwd = new String(getValueEncrpytionProvider().decrypt(Base64.getDecoder().decode(getConfig().authSettings().getMongoPassword())));
                    var authdb = "admin";

                    if (getConfig().authSettings().getMongoAuthDb() != null) {
                        authdb = new String(getValueEncrpytionProvider().decrypt(Base64.getDecoder().decode(getConfig().authSettings().getMongoAuthDb())));
                    }

                    morphiumDriver.setCredentials(authdb, user, passwd);
                } catch (Exception e) {
                    throw new IllegalArgumentException("Credential decryption failed", e);
                }
            } else {
                morphiumDriver.setCredentials(getConfig().authSettings().getMongoAuthDb(), getConfig().authSettings().getMongoLogin(), getConfig().authSettings().getMongoPassword());
            }
        }

        String[] seed = new String[getConfig().clusterSettings().getHostSeed().size()];

        for (int i = 0; i < seed.length; i++) {
            seed[i] = getConfig().clusterSettings().getHostSeed().get(i);
        }

        morphiumDriver.setHostSeed(seed);

        morphiumDriver.connect(getConfig().clusterSettings().getRequiredReplicaSetName());

        if (getConfig().writerSettings().getWriter() == null) {
            getConfig().writerSettings().setWriter(new MorphiumWriterImpl());
        }

        if (getConfig().writerSettings().getBufferedWriter() == null) {
            getConfig().writerSettings().setBufferedWriter(new BufferedMorphiumWriterImpl());
        }

        getConfig().writerSettings().getWriter().setMorphium(this);
        getConfig().writerSettings().getWriter().setMaximumQueingTries(getConfig().writerSettings().getMaximumRetriesWriter());
        getConfig().writerSettings().getWriter().setPauseBetweenTries(getConfig().writerSettings().getRetryWaitTimeWriter());
        getConfig().writerSettings().getBufferedWriter().setMorphium(this);
        getConfig().writerSettings().getBufferedWriter().setMaximumQueingTries(getConfig().writerSettings().getMaximumRetriesBufferedWriter());
        getConfig().writerSettings().getBufferedWriter().setPauseBetweenTries(getConfig().writerSettings().getRetryWaitTimeBufferedWriter());
        getConfig().writerSettings().getAsyncWriter().setMorphium(this);
        getConfig().writerSettings().getAsyncWriter().setMaximumQueingTries(getConfig().writerSettings().getMaximumRetriesAsyncWriter());
        getConfig().writerSettings().getAsyncWriter().setPauseBetweenTries(getConfig().writerSettings().getRetryWaitTimeAsyncWriter());

        if (getConfig().cacheSettings().getCache() == null) {
            // Defaulting to standard Cache impl
            getConfig().cacheSettings().setCache(new MorphiumCacheImpl());
        }

        getConfig().cacheSettings().getCache().setAnnotationAndReflectionHelper(getARHelper());
        getConfig().cacheSettings().getCache().setGlobalCacheTimeout(getConfig().cacheSettings().getGlobalCacheValidTime());
        getConfig().cacheSettings().getCache().setHouskeepingIntervalPause(getConfig().cacheSettings().getHousekeepingTimeout());
        log.debug("Checking for capped collections...");
        // checking capped
        var capped = checkCapped();

        if (capped != null && !capped.isEmpty()) {
            for (@SuppressWarnings("rawtypes") Class cls : capped.keySet()) {
                switch (getConfig().collectionCheckSettings().getCappedCheck()) {
                    case WARN_ON_STARTUP:
                        log.warn("Collection for entity " + cls.getName() + " is not capped although configured!");
                        break;

                    case CONVERT_EXISTING_ON_STARTUP:
                        if (exists(getDatabase(), getMapper().getCollectionName(cls))) {
                            log.warn("Existing collection is not capped - ATTENTION!");
                            // convertToCapped(cls, capped.get(cls).get("size"), capped.get(cls).get("max"),
                            // null);
                        }

                        break;

                    case CREATE_ON_STARTUP:
                        if (!morphiumDriver.exists(getDatabase(), getMapper().getCollectionName(cls))) {
                            MongoConnection primaryConnection = null;
                            CreateCommand cmd = null;

                            try {
                                primaryConnection = morphiumDriver.getPrimaryConnection(null);
                                cmd = new CreateCommand(primaryConnection);
                                cmd.setDb(getDatabase()).setColl(getMapper().getCollectionName(cls)).setCapped(true).setMax(capped.get(cls).get("max")).setSize(capped.get(cls).get("size"));
                                var ret = cmd.execute();
                                log.debug("Created capped collection");
                            } finally {
                                if (primaryConnection != null) {
                                    cmd.releaseConnection();
                                }
                            }

                            // the first write finds the collection and does not create the indexes anymore (#615)
                            if (getConfig().collectionCheckSettings().getIndexCheck().equals(IndexCheck.CREATE_ON_WRITE_NEW_COL) && !Msg.class.isAssignableFrom(cls)) {
                                createIndicesAtStartup(cls, getMapper().getCollectionName(cls));
                            }
                        }

                    case CREATE_ON_WRITE_NEW_COL:
                    case NO_CHECK:
                        break;

                    default:
                        throw new IllegalArgumentException("Unknow value for cappedcheck " + getConfig().collectionCheckSettings().getCappedCheck());
                }
            }
        }

        if (getConfig().collectionCheckSettings().getIndexCheck().equals(IndexCheck.CREATE_ON_STARTUP)) {
            createCollectionsAndIndicesOnStartup();
        } else if (getConfig().collectionCheckSettings().getIndexCheck().equals(IndexCheck.WARN_ON_STARTUP)) {
            Map < Class<?>, List<IndexDescription >> missing = checkIndices(classInfo->!classInfo.getPackageName().startsWith("de.caluga.morphium"));
            if (missing != null && !missing.isEmpty()) {
                for (Class<?> cls : missing.keySet()) {
                    // ignoring message class, messaging creates indexes
                    if (missing.get(cls).size() != 0 && !Msg.class.isAssignableFrom(cls)) {
                        log.warn("Missing indices for entity " + cls.getName() + ": " + missing.get(cls).size());
                    }
                }
            }
        }

        getCache().setValidCacheTime(CollectionInfo.class, 15000);
    }

    /**
     * CREATE_ON_STARTUP (#615): every entity with indexes has them after the start, whether or not its collection existed. Creating an index creates a plain
     * collection, so with CappedCheck.CREATE_ON_WRITE_NEW_COL the collections with options of their own are created first, as the first write would.
     * Message classes are left to messaging, classes of Morphium itself are skipped.
     * <p>
     * A NameProvider is asked once, here. An entity that fails does not stop the others, a missing server stops everything (#587).
     */
    private void createCollectionsAndIndicesOnStartup() {
        List<Class<?>> entities = new ArrayList<>();
        List<String> classNames;

        try {
            classNames = ClassGraphCache.getClassInfoWithAnnotation(Entity.class.getName())
                    .filter(classInfo->!classInfo.getPackageName().startsWith("de.caluga.morphium")).getNames();
        } catch (Exception e) {
            // no class path to scan (native image, for example): the start goes on, as it does in checkIndices()
            log.error("Could not scan for entities, no indices are created", e);
            return;
        }

        for (String cn : classNames) {
            if (cn.startsWith("sun.") || cn.startsWith("com.sun.") || cn.startsWith("org.assertj.") || cn.startsWith("javax.")) {
                continue;
            }

            try {
                Class<?> entity = AnnotationAndReflectionHelper.classForName(cn);

                if (annotationHelper.getAnnotationFromHierarchy(entity, Entity.class) != null && !Msg.class.isAssignableFrom(entity)) {
                    entities.add(entity);
                }
            } catch (Throwable e) {
                log.error("Could not load entity " + cn, e);
            }
        }

        // collections that must not be created as plain ones by an index, because creating them specially failed
        Set<String> failedCollections = new HashSet<>();

        if (getConfig().collectionCheckSettings().getCappedCheck().equals(CappedCheck.CREATE_ON_WRITE_NEW_COL)) {
            for (Class<?> entity : entities) {
                String collection = null;

                try {
                    Entity e = annotationHelper.getAnnotationFromHierarchy(entity, Entity.class);

                    if (e.schemaDef().isEmpty() && e.comment().isEmpty() && !annotationHelper.isAnnotationPresentInHierarchy(entity, Capped.class)
                            && !annotationHelper.isAnnotationPresentInHierarchy(entity, de.caluga.morphium.annotations.Collation.class)) {
                        continue;
                    }

                    collection = getMapper().getCollectionName(entity);

                    if (!exists(getDatabase(), collection)) {
                        MorphiumWriterImpl.createCollectionWithEntityOptions(this, entity, collection);
                    }
                } catch (Throwable e) {
                    if (isNoServer(e)) {
                        log.error("Cannot create collections and indices: no primary available", e);
                        return;
                    }

                    failedCollections.add(collection);
                    log.error("Could not create the collection for entity " + entity.getName(), e);
                }
            }
        }

        for (Class<?> entity : entities) {
            try {
                if (!annotationHelper.isAnnotationPresentInHierarchy(entity, Index.class) && annotationHelper.getFields(entity, Index.class).isEmpty()) {
                    continue;
                }

                String collection = getMapper().getCollectionName(entity);

                if (failedCollections.contains(collection)) {
                    log.error("Not creating indices for entity " + entity.getName() + ": its collection could not be created");
                    continue;
                }

                if (exists(getDatabase(), collection) && !hasMissingIndices(entity)) {
                    continue;
                }

                createIndicesAtStartup(entity, collection);
            } catch (Throwable e) {
                if (isNoServer(e)) {
                    log.error("Cannot create indices: no primary available", e);
                    return;
                }

                log.error("Could not process indices for entity " + entity.getName(), e);
            }
        }
    }

    private boolean hasMissingIndices(Class<?> entity) {
        try {
            return !getMissingIndicesFor(entity).isEmpty();
        } catch (Exception e) {
            if (isNoServer(e)) {
                throw new MorphiumException("Cannot check indices: no primary available", e);
            }

            // an invalid definition must not cost the entity its other indexes: create them one by one, the invalid one is reported there
            log.debug("Could not compare indices of " + entity.getName() + ", creating all of them", e);
            return true;
        }
    }

    /** creates the indexes of an entity with the direct writer, so that they exist when this returns; a failing one is logged and does not stop the others */
    private void createIndicesAtStartup(Class<?> entity, String collection) {
        log.info("Creating indices for entity " + entity.getName());
        ensureIndices(entity, collection, null, getConfig().writerSettings().getWriter(), (index, e) -> {
            if (isNoServer(e)) {
                throw e;
            }

            // the message of a server error can quote documents (the duplicate key, for example), which do not belong into a log
            String reason = e.getMessage() == null ? e.getClass().getSimpleName() : LogRedaction.withoutValues(e.getMessage());
            log.error("Could not create index " + index + " for entity " + entity.getName() + ": " + reason);
        });
    }

    public MorphiumMessaging createMessaging() throws InstantiationException, IllegalAccessException, IllegalArgumentException, InvocationTargetException, NoSuchMethodException, SecurityException {
        MorphiumMessaging messaging = messagingClass.getConstructor().newInstance();
        messaging.init(this);
        return messaging;
    }

    public MorphiumMessaging createMessaging(MessagingSettings overrides) throws InstantiationException, IllegalAccessException, IllegalArgumentException, InvocationTargetException, NoSuchMethodException, SecurityException {
        Class<? extends MorphiumMessaging> cls = overrides == null ? null : explicitMessagingClass(overrides);
        MorphiumMessaging messaging = (cls != null ? cls : messagingClass).getConstructor().newInstance();
        messaging.init(this, overrides);
        return messaging;
    }

    public ValueEncryptionProvider getValueEncrpytionProvider() {
        return valueEncryptionProvider;
    }

    public EncryptionKeyProvider getEncryptionKeyProvider() {
        return encryptionKeyProvider;
    }

    public MorphiumCache getCache() {
        if (getConfig() == null) return null;

        return getConfig().cacheSettings().getCache();
    }

    /**
     * Checks if javax.validation is available and enables validation support.
     *
     * @return true, if validation is supported
     */
    public boolean isValidationEnabled() {
        return lst != null;
    }

    public void disableValidation() {
        if (lst == null) {
            return;
        }

        listeners.remove(lst);
        lst = null;
    }

    public void enableValidation() {
        setValidationSupport();

        if (lst == null) {
            throw new RuntimeException("Validation not possible - javax.validation implementation not in Classpath?");
        }
    }

    /**
     * Resolves the connection URL of {@link de.caluga.morphium.config.ClusterSettings#getAtlasUrl()} and writes what it says into
     * the config (#358): hosts, login, password, {@code authSource}, {@code replicaSet}, {@code authMechanism} and TLS. A
     * {@code mongodb+srv://} URL is looked up in DNS (SRV record for the hosts, TXT record for default options), with raw UDP/TCP
     * DNS - no JNDI, so it works in any JVM environment (including Quarkus).
     *
     * <p>Precedence: explicit config, URL, TXT record, default. The config is written in one step at the end; after a failure it is
     * unchanged, so a second attempt resolves again. Nothing happens without a URL or when a host seed is configured.
     */
    private void resolveAtlasUrlIfNeeded() {
        String atlasUrl = getConfig().clusterSettings().getAtlasUrl();
        if (atlasUrl == null || atlasUrl.isBlank()) {
            return;
        }
        if (!getConfig().clusterSettings().getHostSeed().isEmpty()) {
            return; // already resolved or manually configured
        }
        if (atlasUrl.startsWith("mongodb://")) {
            // A standard connection string carries its hosts literally - no SRV lookup (#357).
            applyStandardConnectionUri(getConfig(), atlasUrl);
            return;
        }

        // the only form of the URI that goes into a message: the userinfo carries the credentials
        String shownUrl = Secrets.redactUri(atlasUrl);

        if (!atlasUrl.startsWith("mongodb+srv://")) {
            log.warn("atlasUrl '{}' is neither a mongodb:// nor a mongodb+srv:// URI - ignoring", shownUrl);
            return;
        }

        // Extract the bare hostname from mongodb+srv://[user:pass@]hostname[/db][?opts]
        String hostname;
        try {
            URI uri = new URI(atlasUrl.replaceFirst("^mongodb\\+srv://", "https://"));
            hostname = uri.getHost();
        } catch (URISyntaxException e) {
            // no cause: the message of a URISyntaxException repeats the whole input
            throw new RuntimeException("Could not parse atlasUrl '" + shownUrl + "': " + e.getReason());
        }

        if (hostname == null || hostname.isBlank()) {
            throw new RuntimeException("Could not extract hostname from atlasUrl '" + shownUrl + "'");
        }

        String srvName = "_mongodb._tcp." + hostname;
        // with a password that is not percent encoded, the "hostname" can be the user name
        boolean nameUnclear = hostsUnclear(atlasUrl);
        String shownSrvName = nameUnclear ? Secrets.MASK : srvName;
        log.info("Resolving Atlas SRV record '{}' (pure-Java DNS, no JNDI)", shownSrvName);

        List<String> resolved;
        try {
            resolved = DnsSrvResolver.resolve(srvName, shownSrvName);
        } catch (Exception e) {
            throw new RuntimeException(
                    "Atlas SRV lookup failed for '" + shownSrvName + "' (atlasUrl='" + shownUrl + "'): " + e.getMessage(), e);
        }

        if (resolved.isEmpty()) {
            throw new RuntimeException(
                    "Atlas SRV lookup returned no records for '" + shownSrvName
                    + "' – verify atlasUrl and network/firewall settings");
        }

        // DNS Seedlist spec: the companion TXT record carries default connection options
        // (authSource, replicaSet). It sits at the bare hostname, not under _mongodb._tcp.
        Map<String, String> txtOptions = DnsSrvResolver.parseTxtOptions(
                DnsSrvResolver.resolveTxt(hostname, nameUnclear ? Secrets.MASK : hostname));
        applySrvConnectionUri(getConfig(), atlasUrl, resolved, txtOptions);
    }

    /** True when what looks like a host of the URL can be a part of a userinfo that is not percent encoded. */
    private static boolean hostsUnclear(String atlasUrl) {
        String shownUrl = Secrets.redactUri(atlasUrl);
        // masked as a whole, or masked although there is no userinfo: then the "hosts" can be parts of one
        return Secrets.MASK.equals(shownUrl) || atlasUrl.indexOf('@') < 0 && !shownUrl.equals(atlasUrl);
    }

    /**
     * Populates the config from a standard {@code mongodb://} connection string (#357). The host
     * list is literal - no SRV lookup. This bites anyone on a managed MongoDB-compatible service without SRV records
     * (Azure Cosmos DB for MongoDB, DocumentDB, a plain replica set reached by host list).
     *
     * <p>Shape: {@code mongodb://[user:pass@]host1[:port][,host2[:port]...][/db][?opt=val&...]}. Precedence and the atomic write
     * are the ones of {@link #resolveAtlasUrlIfNeeded()}. Package-private so a unit test can exercise it without a
     * live server.
     */
    static void applyStandardConnectionUri(MorphiumConfig cfg, String atlasUrl) {
        UrlParts url = UrlParts.of(atlasUrl.substring("mongodb://".length()));
        String shownUrl = Secrets.redactUri(atlasUrl);
        boolean hostsUnclear = hostsUnclear(atlasUrl);

        if (url.hostList().isBlank()) {
            throw new RuntimeException("Could not extract any host from atlasUrl '" + shownUrl + "'");
        }

        List<String> hosts = new ArrayList<>();

        for (String hostPort : url.hostList().split(",")) {
            String hp = hostPort.strip();
            if (hp.isEmpty()) {
                continue;
            }
            int colon = hp.lastIndexOf(':');
            if (colon >= 0) {
                try {
                    Integer.parseInt(hp.substring(colon + 1));
                } catch (NumberFormatException e) {
                    if (hostsUnclear) {
                        throw new RuntimeException("Invalid port in atlasUrl - is the userinfo percent encoded?");
                    }

                    throw new RuntimeException("Invalid port in atlasUrl host '" + hp + "' (atlasUrl='"
                            + shownUrl + "')", e);
                }
                hosts.add(hp);
            } else {
                hosts.add(hp + ":27017");
            }
        }

        applyConnectionUrl(cfg, url, false, hosts, Map.of());

        for (String hp : hosts) {
            log.info("  -> connection-string host {}", hostsUnclear ? Secrets.MASK : hp);
        }
    }

    /**
     * The {@code mongodb+srv://} counterpart of {@link #applyStandardConnectionUri}, without the DNS lookup: userinfo and options
     * of the URL, the hosts of the SRV record and the options of the TXT record. TLS is switched on unless the URL says no.
     *
     * @param srvHosts {@code host:port} entries of the SRV record
     * @param txtOptions options of the TXT record with lower case names, not decoded
     */
    static void applySrvConnectionUri(MorphiumConfig cfg, String atlasUrl, List<String> srvHosts, Map<String, String> txtOptions) {
        applyConnectionUrl(cfg, UrlParts.of(atlasUrl.substring("mongodb+srv://".length())), true, srvHosts, txtOptions);

        for (String hp : srvHosts) {
            log.info("  -> resolved Atlas host {}", hp);
        }
    }

    /** The parts of a connection URL behind the scheme, none of them decoded; userInfo, path and query can be {@code null}. */
    private record UrlParts(String userInfo, String hostList, String path, String query) {
        static UrlParts of(String rest) {
            String query = null;
            int q = rest.indexOf('?');
            if (q >= 0) {
                query = rest.substring(q + 1);
                rest = rest.substring(0, q);
            }

            String path = null;
            int slash = rest.indexOf('/');
            if (slash >= 0) {
                path = rest.substring(slash + 1);
                rest = rest.substring(0, slash);
            }

            // The @ separating userinfo from the host list is the last literal one - a password with
            // an @ in it must be percent-encoded, so the host list itself never contains one.
            String userInfo = null;
            int at = rest.lastIndexOf('@');
            if (at >= 0) {
                userInfo = rest.substring(0, at);
                rest = rest.substring(at + 1);
            }

            return new UrlParts(userInfo, rest, path, query);
        }
    }

    /**
     * Userinfo and options of a connection URL, the same for both schemes. Everything that can fail is computed first, the config
     * is written at the end (#358).
     */
    private static void applyConnectionUrl(MorphiumConfig cfg, UrlParts url, boolean srv, List<String> hosts, Map<String, String> txtOptions) {
        Map<String, String> opts = parseUriOptions(url.query());
        Map<String, String> txt = new LinkedHashMap<>();
        txtOptions.forEach((k, v) -> txt.put(k, percentDecode(v, "TXT record options")));
        var auth = cfg.authSettings();

        // TLS: the URL and the SRV scheme only switch it on
        Boolean tls = booleanOption(opts, "tls");
        Boolean ssl = booleanOption(opts, "ssl");

        if (tls != null && ssl != null && !tls.equals(ssl)) {
            throw new IllegalArgumentException("The options tls and ssl of the atlasUrl contradict each other");
        }

        Boolean tlsOfUrl = tls != null ? tls : ssl;
        boolean enableTls = Boolean.TRUE.equals(tlsOfUrl) || srv && tlsOfUrl == null;
        boolean allowInvalidHostNames = Boolean.TRUE.equals(booleanOption(opts, "tlsallowinvalidhostnames"));

        // credentials: a password of the URL is never combined with another user
        String user = "";
        String password = null;

        if (url.userInfo() != null && !url.userInfo().isBlank()) {
            int colon = url.userInfo().indexOf(':');
            user = percentDecode(colon >= 0 ? url.userInfo().substring(0, colon) : url.userInfo(), "userinfo");
            password = colon >= 0 ? percentDecode(url.userInfo().substring(colon + 1), "userinfo") : null;
        }

        String configuredLogin = emptyToNull(auth.getMongoLogin());
        String configuredPassword = emptyToNull(auth.getMongoPassword());
        boolean loginFromUrl = !user.isBlank() && (configuredLogin == null || configuredLogin.equals(user));
        String loginOfUrl = loginFromUrl && configuredLogin == null ? user : null;
        String passwordOfUrl = loginFromUrl && configuredPassword == null ? emptyToNull(password) : null;
        boolean encrypted = Boolean.TRUE.equals(cfg.encryptionSettings().getCredentialsEncrypted());

        if (encrypted && (loginOfUrl != null || passwordOfUrl != null)) {
            throw new IllegalArgumentException("The login or password of the atlasUrl is plain text and cannot be used with credentialsEncrypted=true: "
                                               + "configure the encrypted values in the authSettings");
        }

        String mechanism = auth.getAuthMechanism() == null || auth.getAuthMechanism().isBlank() ? opts.get("authmechanism") : auth.getAuthMechanism();
        boolean x509 = mechanism != null && AuthMechanisms.MONGODB_X509.equalsIgnoreCase(mechanism.strip());

        // auth database: config, URL, TXT record, and for a login of the URL the database of the path or admin
        boolean authDbConfigured = auth.getMongoAuthDb() != null && !auth.getMongoAuthDb().isBlank();
        String authDbOfUrl = authDbConfigured ? null : opts.get("authsource");

        if (authDbOfUrl != null && authDbOfUrl.isBlank()) {
            authDbOfUrl = null;
        }

        if (encrypted && authDbOfUrl != null) {
            throw new IllegalArgumentException("The authSource of the atlasUrl is plain text and cannot be used with credentialsEncrypted=true: "
                                               + "configure the encrypted value as mongoAuthDb");
        }

        String defaultAuthDb = null;

        if (loginFromUrl && !encrypted && !x509) {
            defaultAuthDb = url.path() == null || url.path().isEmpty() ? "admin" : percentDecode(url.path(), "database");
        }

        // nothing below this line can fail
        for (String hp : hosts) {
            int colon = hp.lastIndexOf(':');
            cfg.clusterSettings().addHostToSeed(hp.substring(0, colon), Integer.parseInt(hp.substring(colon + 1)));
        }

        if (enableTls && !cfg.connectionSettings().isUseSSL()) {
            log.debug("Enabling TLS from the connection string");
            cfg.connectionSettings().setUseSSL(true);
        }

        if (allowInvalidHostNames) {
            cfg.connectionSettings().setSslInvalidHostNameAllowed(true);
        }

        if (loginOfUrl != null) {
            auth.setMongoLogin(loginOfUrl);
        }

        if (passwordOfUrl != null) {
            auth.setMongoPassword(passwordOfUrl);
        }

        applyUriAuthMechanism(cfg, opts);

        if (authDbOfUrl != null) {
            auth.setMongoAuthDb(authDbOfUrl);
        }

        String replicaSet = opts.get("replicaset");

        if (replicaSet != null && !replicaSet.isBlank()
                && (cfg.clusterSettings().getRequiredReplicaSetName() == null || cfg.clusterSettings().getRequiredReplicaSetName().isBlank())) {
            cfg.clusterSettings().setRequiredReplicaSetName(replicaSet);
        }

        // only defaults: what is set by now wins
        if (encrypted) {
            txt.remove("authsource");
        }

        applyAtlasTxtDefaults(cfg, txt);

        if (defaultAuthDb != null && (auth.getMongoAuthDb() == null || auth.getMongoAuthDb().isBlank())) {
            auth.setMongoAuthDb(defaultAuthDb);
        }

        warnAboutUnsupportedOptions(opts);

        if (!x509 && (emptyToNull(auth.getMongoLogin()) == null) != (emptyToNull(auth.getMongoPassword()) == null)) {
            log.warn("Only one of login and password is set after resolving the atlasUrl: no login is done");
        }
    }

    private static String emptyToNull(String s) {
        return s == null || s.isEmpty() ? null : s;
    }

    private static Boolean booleanOption(Map<String, String> opts, String name) {
        String value = opts.get(name);

        if (value == null) {
            return null;
        }

        if (value.equalsIgnoreCase("true")) {
            return Boolean.TRUE;
        }

        if (value.equalsIgnoreCase("false")) {
            return Boolean.FALSE;
        }

        // without the value: it can be a part of a password
        throw new IllegalArgumentException("The option " + name + " of the atlasUrl has to be true or false");
    }

    /** The options of a URL that are used. */
    private static final Set<String> USED_URL_OPTIONS = Set.of("authsource", "replicaset", "authmechanism", "tls", "ssl", "tlsallowinvalidhostnames");

    /** The options of the MongoDB connection string specification: only these names are written to the log. */
    private static final Map<String, String> KNOWN_URL_OPTIONS = java.util.stream.Stream.of(
                    "appName", "authMechanismProperties", "compressors", "connectTimeoutMS", "directConnection", "heartbeatFrequencyMS", "journal",
                    "loadBalanced", "localThresholdMS", "maxConnecting", "maxIdleTimeMS", "maxPoolSize", "maxStalenessSeconds", "minPoolSize",
                    "proxyHost", "proxyPassword", "proxyPort", "proxyUsername", "readConcernLevel", "readPreference", "readPreferenceTags",
                    "retryReads", "retryWrites", "serverMonitoringMode", "serverSelectionTimeoutMS", "serverSelectionTryOnce", "socketTimeoutMS",
                    "srvMaxHosts", "srvServiceName", "timeoutMS", "tlsAllowInvalidCertificates", "tlsCAFile", "tlsCertificateKeyFile",
                    "tlsCertificateKeyFilePassword", "tlsDisableCertificateRevocationCheck", "tlsDisableOCSPEndpointCheck", "tlsInsecure",
                    "uuidRepresentation", "w", "waitQueueMultiple", "waitQueueTimeoutMS", "wtimeoutMS", "zlibCompressionLevel")
            .collect(java.util.stream.Collectors.toUnmodifiableMap(n -> n.toLowerCase(Locale.ROOT), n -> n));

    /** One warning for all options of a URL that have no effect, with their names only. */
    private static void warnAboutUnsupportedOptions(Map<String, String> opts) {
        List<String> names = new ArrayList<>();
        int unknown = 0;

        for (String key : opts.keySet()) {
            if (USED_URL_OPTIONS.contains(key)) {
                continue;
            }

            String known = KNOWN_URL_OPTIONS.get(key);

            if (known != null) {
                names.add(known);
            } else {
                // not written: a password with a raw '?' ends up as an option name
                unknown++;
            }
        }

        if (names.isEmpty() && unknown == 0) {
            return;
        }

        Collections.sort(names);
        String listed = String.join(", ", names);

        if (unknown > 0) {
            listed += (listed.isEmpty() ? "" : " and ") + unknown + (unknown == 1 ? " unknown option" : " unknown options");
        }

        log.warn("Options of the atlasUrl without effect, they must be set in the MorphiumConfig: {}", listed);
    }

    /** {@code authMechanism} of a connection string; a configured mechanism wins (#505). */
    private static void applyUriAuthMechanism(MorphiumConfig cfg, Map<String, String> opts) {
        String fromUri = opts.get("authmechanism");
        String configured = cfg.authSettings().getAuthMechanism();

        if (fromUri != null && (configured == null || configured.isBlank())) {
            cfg.authSettings().setAuthMechanism(fromUri);
        }
    }

    /** Parses a {@code k=v&k2=v2} URI query into lowercase-keyed, percent-decoded options. */
    private static Map<String, String> parseUriOptions(String query) {
        Map<String, String> opts = new LinkedHashMap<>();

        if (query == null || query.isBlank()) {
            return opts;
        }

        for (String pair : query.split("&")) {
            if (pair.isBlank()) {
                continue;
            }
            // a name without '=' is kept with an empty value, so that it is reported like any other option
            int eq = pair.indexOf('=');
            String name = (eq < 0 ? pair : pair.substring(0, eq)).strip().toLowerCase(Locale.ROOT);
            opts.put(name, eq < 0 ? "" : percentDecode(pair.substring(eq + 1).strip(), "URL options"));
        }

        return opts;
    }

    /**
     * Decodes {@code %XX} as UTF-8 (RFC 3986). Unlike {@link java.net.URLDecoder}, which decodes form data, a {@code +} stays a
     * {@code +}. The exception of an invalid escape carries no part of the input, which can be a password.
     *
     * @param what the part of the URL, for the message
     */
    private static String percentDecode(String value, String what) {
        if (value.indexOf('%') < 0) {
            return value;
        }

        ByteArrayOutputStream bytes = new ByteArrayOutputStream(value.length());
        int i = 0;

        while (i < value.length()) {
            int percent = value.indexOf('%', i);

            if (percent != i) {
                int end = percent < 0 ? value.length() : percent;
                bytes.writeBytes(value.substring(i, end).getBytes(StandardCharsets.UTF_8));
                i = end;
                continue;
            }

            int high = i + 2 < value.length() ? hexDigit(value.charAt(i + 1)) : -1;
            int low = high < 0 ? -1 : hexDigit(value.charAt(i + 2));

            if (low < 0) {
                throw new IllegalArgumentException("Invalid percent escape in the " + what + " of the atlasUrl");
            }

            bytes.write(high * 16 + low);
            i += 3;
        }

        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes.toByteArray())).toString();
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("Invalid percent escape in the " + what + " of the atlasUrl: not UTF-8");
        }
    }

    private static int hexDigit(char c) {
        return c < 128 ? Character.digit(c, 16) : -1;
    }

    /**
     * Applies MongoDB DNS-seedlist TXT options as defaults: {@code authSource} maps to the
     * mongo auth DB and {@code replicaSet} to the required replica-set name. Each is only applied
     * when not already configured, so explicit user configuration always takes precedence.
     * Other spec-permitted options (e.g. {@code loadBalanced}) are not supported by Morphium and ignored.
     */
    static void applyAtlasTxtDefaults(MorphiumConfig cfg, Map<String, String> txtOptions) {
        if (txtOptions == null || txtOptions.isEmpty()) {
            return;
        }

        String authSource = txtOptions.get("authsource");
        if (authSource != null && !authSource.isBlank()) {
            String current = cfg.authSettings().getMongoAuthDb();
            if (current == null || current.isBlank()) {
                cfg.authSettings().setMongoAuthDb(authSource);
                log.info("  → applying authSource='{}' from DNS TXT record", authSource);
            } else {
                log.debug("  → ignoring DNS TXT authSource='{}', already configured as '{}'", authSource, current);
            }
        }

        String replicaSet = txtOptions.get("replicaset");
        if (replicaSet != null && !replicaSet.isBlank()) {
            String current = cfg.clusterSettings().getRequiredReplicaSetName();
            if (current == null || current.isBlank()) {
                cfg.clusterSettings().setRequiredReplicaSetName(replicaSet);
                log.info("  → applying replicaSet='{}' from DNS TXT record", replicaSet);
            } else {
                log.debug("  → ignoring DNS TXT replicaSet='{}', already configured as '{}'", replicaSet, current);
            }
        }

        for (String key : txtOptions.keySet()) {
            if (!"authsource".equals(key) && !"replicaset".equals(key)) {
                log.debug("  → ignoring unsupported DNS TXT option '{}'", key);
            }
        }
    }

    @SuppressWarnings("UnusedDeclaration")
    private void setValidationSupport() {
        if (lst != null) {
            if (!listeners.contains(lst)) {
                listeners.add(lst);
            }

            return;
        }

        try {
            getClass().getClassLoader().loadClass("javax.validation.ValidatorFactory");
            lst = new JavaxValidationStorageListener();
            addListener(lst);
            log.debug("Adding javax.validation Support...");
        } catch (Exception cnf) {
            log.debug("Validation disabled!");
        }
    }

    public List<String> listDatabases() {
        try {
            return getDriver().listDatabases();
        } catch (MorphiumDriverException e) {
            throw new MorphiumDriverException("Could not list databases", e);
        }
    }

    public List<String> listCollections() {
        return listCollections(null);
    }

    public List<String> listCollections(String pattern) {
        if (pattern != null) {
            var cachedLst = getCache().getFromCache(CollectionInfo.class, pattern);
            if (cachedLst != null) {
                List<String> ret = new ArrayList<>();

                for (var n : cachedLst) {
                    ret.add(n.getName());
                }

                return ret;
            }
        }

        var result = getDriver().listCollections(getConfig().connectionSettings().getDatabase(), pattern);
        if (pattern == null) {
            return result;
        }
        var lst = new ArrayList<CollectionInfo>();

        for (var r : result) {
            lst.add(new CollectionInfo().setName(r));
        }

        getCache().addToCache(pattern, CollectionInfo.class, lst);
        return result;
    }

    public void reconnectToDb(String db) {
        // not asProperties(): it has neither the keys nor the SSLContext
        MorphiumConfig cfg = getConfig().createCopy();
        cfg.connectionSettings().setDatabase(db);
        close();
        setConfig(cfg);
    }

    public void addListener(MorphiumStorageListener<?> lst) {
        List < MorphiumStorageListener<? >> newList = new ArrayList<>(listeners);
        newList.add(lst);
        listeners = newList;
    }

    public void removeListener(MorphiumStorageListener<?> lst) {
        List < MorphiumStorageListener<? >> newList = new ArrayList<>(listeners);
        newList.remove(lst);
        listeners = newList;
    }

    public MorphiumDriver getDriver() {
        return morphiumDriver;
    }

    public void setDriver(MorphiumDriver drv) {
        morphiumDriver = drv;
    }

    /**
     * Returns the detected backend type (MongoDB, CosmosDB, PoppyDB, InMemory).
     * Convenience method delegating to the driver.
     */
    public BackendType getBackendType() {
        return morphiumDriver.getBackendType();
    }

    /**
     * Builds a key for shared driver lookup: sorted hosts, database name, TLS, login, auth database and mechanism.
     * This ensures that the same driver is reused only for the same connection to the same MongoDB cluster.
     */
    private String buildSharedDriverKey() {
        List<String> hosts = new ArrayList<>(getConfig().clusterSettings().getHostSeed());
        Collections.sort(hosts);
        var auth = getConfig().authSettings();
        String mechanism = auth.getAuthMechanism() == null ? "" : auth.getAuthMechanism().strip().toUpperCase(Locale.ROOT);
        // never the password
        return String.join("\0", String.join(",", hosts), getConfig().connectionSettings().getDatabase(),
                           String.valueOf(getConfig().connectionSettings().isUseSSL()), Objects.toString(auth.getMongoLogin(), ""),
                           Objects.toString(auth.getMongoAuthDb(), ""), mechanism);
    }

    /** What of the shared driver key is logged: hosts, database and TLS, nothing of the login. */
    private String shownSharedDriverKey() {
        String atlasUrl = getConfig().clusterSettings().getAtlasUrl();
        List<String> hosts = new ArrayList<>(getConfig().clusterSettings().getHostSeed());
        Collections.sort(hosts);
        String shownHosts = atlasUrl != null && hostsUnclear(atlasUrl) ? Secrets.MASK : String.join(",", hosts);
        return shownHosts + "/" + getConfig().connectionSettings().getDatabase() + (getConfig().connectionSettings().isUseSSL() ? " (TLS)" : "");
    }

    public Query<Map<String, Object >> createMapQuery(String collection) {
        try {
            Query<Map<String, Object >> q = new Query<>(this, null, getAsyncOperationsThreadPool());
            q.setCollectionName(collection);
            return q;
        } catch (Exception e) {
            log.error("Error", e);
        }
        return null;
    }

    // public <T> Query<T> createQueryByTemplate(T template, String ... fields) {
    //     @SuppressWarnings("rawtypes")
    //     Class cls = template.getClass();
    //     List<String> flds;

    //     if (fields.length > 0) {
    //         flds = new ArrayList<>(Arrays.asList(fields));
    //     } else {
    //         // noinspection unchecked
    //         flds = annotationHelper.getFields(cls);
    //     }

    //     Query<T> q = createQueryFor((Class<T>) cls);

    //     for (String f : flds) {
    //         try {
    //             q.f(f).eq(annotationHelper.getValue(template, f));
    //         } catch (Exception e) {
    //             log.error("Could not read field " + f + " of object " + cls.getName());
    //         }
    //     }

    //     return q;
    // }

    /**
     * search for objects similar to template concerning all given fields. If no
     * fields are
     * specified, all NON Null-Fields are taken into account if specified, field
     * might also be null
     @Deprecated not useful anymore.
     * @param template - what to search for
     * @param fields - fields to use for searching
     * @param <T> - type
     * @return result of search
     */
    // @Deprecated
    // public <T> List<T> findByTemplate(T template, String... fields) {
    //     return createQueryByTemplate(template, fields).asList();
    // }

    /**
     * This method unsets a field
     * @deprecated use {@link #unsetInEntity(Object, String, String, AsyncOperationCallback)} instead.
     */
    // @Deprecated
    // public <T> void unset(final T toSet, String collection, final String field, final AsyncOperationCallback<T> callback) {
    //     unsetInEntity(toSet, collection, field, callback);
    // }

    public <T> void unsetInEntity(final T toSet, String collection, final String field, final AsyncOperationCallback<T> callback) {
        if (toSet == null) {
            throw new RuntimeException("Cannot update null!");
        }

        MorphiumWriter wr = getWriterForClass(toSet.getClass());
        wr.unset(toSet, collection, field, callback);
    }

    public List<Map<String, Object >> runCommand(String command, String collection, Map<String, Object> cmdMap) throws MorphiumDriverException {
        GenericCommand cmd = new GenericCommand(getDriver().getPrimaryConnection(null));

        try {
            cmd.setDb(getDatabase());
            cmd.setColl(collection);
            cmd.setCmdData(cmdMap);
            cmd.setCommandName(command);
            int crs = cmd.executeAsync();
            return cmd.getConnection().readAnswerFor(crs);
        } finally {
            cmd.releaseConnection();
        }
    }

    /**
     * automatically convert the collection for the given type to a capped
     * collection only works
     * if @Capped annotation is given for type
     *
     * @param c - type
     */
    public <T> void ensureCapped(final Class<T> c) {
        ensureCapped(c, null);
    }

    public <T> void ensureCapped(final Class<T> c, final AsyncOperationCallback<T> callback) {
        Runnable r = ()-> {
            String coll = getMapper().getCollectionName(c);
            // DBCollection collection = null;

            try {
                boolean exists = morphiumDriver.exists(getConfig().connectionSettings().getDatabase(), coll);

                if (exists && morphiumDriver.isCapped(getConfig().connectionSettings().getDatabase(), coll)) {
                    return;
                }

                if (!exists) {
                    if (log.isDebugEnabled()) {
                        log.debug("Collection does not exist - ensuring indices / capped" + " status");
                    }

                    MongoConnection primaryConnection = null;
                    CreateCommand create = null;
                    try {
                        primaryConnection = morphiumDriver.getPrimaryConnection(getWriteConcernForClass(c));
                        create = new CreateCommand(primaryConnection);
                        create.setColl(getMapper().getCollectionName(c)).setDb(getDatabase());
                        Capped capped = annotationHelper.getAnnotationFromHierarchy(c, Capped.class);

                        if (capped != null) {
                            create.setSize(capped.maxSize()).setCapped(true).setMax(capped.maxEntries());
                        }

                        // cmd.put("autoIndexId",
                        // (annotationHelper.getIdField(c).getType().equals(MorphiumId.class)));
                        create.execute();
                        create.releaseConnection();
                        create = null;
                        primaryConnection = null;
                    } finally {
                        if (create != null) {
                            create.releaseConnection();
                        } else if (primaryConnection != null) {
                            morphiumDriver.releaseConnection(primaryConnection);
                        }
                    }
                } else {
                    Capped capped = annotationHelper.getAnnotationFromHierarchy(c, Capped.class);

                    if (capped != null) {
                        log.warn("Collection to be capped already exists! ATTENTION!");
                        // convertToCapped(c, capped.maxSize(), capped.maxEntries(), null);
                    }
                }
            } catch (Throwable t) {
                throw MorphiumException.unchecked(t);
            }
        };

        if (callback == null) {
            r.run();
        } else {
            asyncOperationsThreadPool.execute(r);
            // new Thread(r).start();
        }
    }

    @SuppressWarnings("rawtypes")
    public Map<String, Object> simplifyQueryObject(Map<String, Object> q) {
        if (q.keySet().size() == 1 && q.get("$and") != null) {
            Map<String, Object> ret = new HashMap<>();
            List<Map<String, Object >> lst = (List<Map<String, Object >> ) q.get("$and");

            for (Object o : lst) {
                if (o instanceof Map) {
                    // MOR-037: a key that two branches share ($or twice, two conditions on one field) cannot be merged into one map: putAll replaced the earlier predicate and
                    // the query matched more than it asked for. Equal predicates are the same condition; different ones keep the $and.
                    for (Map.Entry<?, ?> e : ((Map<?, ?>) o).entrySet()) {
                        if (ret.containsKey(e.getKey()) && !Objects.equals(ret.get(e.getKey()), e.getValue())) {
                            return q;
                        }

                        // noinspection unchecked
                        ret.put((String) e.getKey(), (Object) e.getValue());
                    }
                } else {
                    // something we cannot handle
                    return q;
                }
            }
            return ret;
        }

        return q;
    }

    public <T> Map<String, Object> push(final Query<T> query, final String field, final Object value, final boolean upsert, final boolean multiple, final AsyncOperationCallback<T> callback) {
        if (query == null || field == null) {
            throw new RuntimeException("Cannot update null!");
        }

        return getWriterForClass(query.getType()).pushPull(MorphiumStorageListener.UpdateTypes.PUSH, query, field, value, upsert, multiple, null);
    }

    // public <T> Map<String, Object> push(final Query<T> query, final String field, final Object value, final boolean upsert, final boolean multiple, final AsyncOperationCallback<T> callback){
    //     return null;
    // }
    @SuppressWarnings("rawtypes")
    public void push(Object entity, String collection, String field, Object value, boolean upsert) {
        RecordEntityGuard.refuseChange(getARHelper(), entity);
        Object id = getId(entity);

        if (!upsert || id != null) {
            Query<?> id1 = createQueryFor(entity.getClass()).f("_id").eq(id);

            if (collection != null) {
                id1.setCollectionName(collection);
            }

            push(id1, field, value, upsert, false);
        }

        Field fld = getARHelper().getField(entity.getClass(), field);

        try {
            if (fld.getType().isArray()) {
                // array handling
                Object a = fld.get(entity);
                Object arr = null;

                if (a == null) {
                    arr = Array.newInstance(((Class) fld.getGenericType()).getComponentType(), 1);
                    Array.set(arr, 0, value);
                } else {
                    arr = Array.newInstance(((Class) fld.getGenericType()).getComponentType(), Array.getLength(a) + 1);

                    for (int i = 0; i < Array.getLength(a); i++) {
                        Array.set(arr, i, Array.get(a, i));
                    }

                    Array.set(arr, Array.getLength(a), value);
                }

                fld.set(entity, arr);
            } else if (Collection.class.isAssignableFrom(fld.getType())) {
                // collection / List etc.
                Collection v = null;
                v = (Collection) fld.get(entity);

                if (v == null) {
                    v = new ArrayList();
                    // noinspection unchecked
                    v.add(value);
                    fld.set(entity, v);
                } else {
                    // noinspection unchecked
                    v.add(value);
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Could not update entity", e);
        }

        if (upsert && id == null) {
            store(entity);
        }
    }


    public <T> Map<String, Object> pull(final T entity, final String field, final Expr value, final boolean upsert, final boolean multiple, final AsyncOperationCallback<T> callback) {
        if (entity == null) {
            throw new IllegalArgumentException("Null Entity cannot be pulled...");
        }

        // noinspection unchecked
        return pull((Query<T>)createQueryFor(entity.getClass()).f("_id").eq(getId(entity)), field, value, upsert, multiple, callback);
    }

    ////////
    /////
    /// SET with Query
    //
    //

    public <T> void saveList(List<T> lst, final AsyncOperationCallback<T> callback) {
        // the whole list first: nothing of it is written if one element is refused
        RecordEntityGuard.checkWrite(this, lst);
        // have to sort list - might have different objects
        List<T> storeDirect = new ArrayList<>();
        List<T> insertDirect = new ArrayList<>();

        if (isWriteBufferEnabledForThread()) {
            final List<T> storeInBg = new ArrayList<>();
            final List<T> insertInBg = new ArrayList<>();

            // checking permission - might take some time ;-(
            for (T o : lst) {
                if (getARHelper().isBufferedWrite(getARHelper().getRealClass(o.getClass())) && !"InMemDriver".equals(getDriver().getName())) {
                    if (getARHelper().getId(o) == null) {
                        insertInBg.add(o);
                    } else {
                        storeInBg.add(o);
                    }
                } else {
                    if (getARHelper().getId(o) == null) {
                        insertDirect.add(o);
                    } else {
                        storeDirect.add(o);
                    }
                }
            }

            getConfig().writerSettings().getBufferedWriter().store(storeInBg, callback);
            getConfig().writerSettings().getWriter().store(storeDirect, callback);
            getConfig().writerSettings().getBufferedWriter().insert(insertInBg, callback);
            getConfig().writerSettings().getWriter().insert(insertDirect, callback);
        } else {
            for (T o : lst) {
                if (getARHelper().getId(o) == null) {
                    insertDirect.add(o);
                } else {
                    storeDirect.add(o);
                }
            }

            getConfig().writerSettings().getWriter().store(storeDirect, callback);
            getConfig().writerSettings().getWriter().insert(insertDirect, callback);
        }

        // Flush all buffered writes to ensure immediate storage
        flush();
    }

    /**
     * This method sets a map of properties (defined by enums in the map) with their associated values
     *
     * @deprecated There is a newer implementation.
     * Please use {@link Morphium setInEntity()} instead.
     */
    @Deprecated
    public <T> void set(final T toSet, String collection, boolean upserts, @SuppressWarnings("rawtypes") final Map<Enum, Object> values, AsyncOperationCallback<T> callback) {
        setInEntity(toSet, collection, upserts, values, callback);
    }

    public <T> void setInEntity(final T entity, String collection, boolean upserts, @SuppressWarnings("rawtypes") final Map<Enum, Object> values, AsyncOperationCallback<T> callback) {
        Map<String, Object> strValues = new HashMap<>();

        for (@SuppressWarnings("rawtypes") Map.Entry<Enum, Object> e : values.entrySet()) {
            strValues.put(e.getKey().name(), e.getValue());
        }

        set(entity, collection, strValues, upserts, callback);
    }

    /**
     * This method sets a map of properties with their associated values
     *
     * @deprecated There is a newer implementation.
     * Please use {@link Morphium#setInEntity(Object, String, Map, boolean, AsyncOperationCallback)}   instead.
     */
    @Deprecated
    public <T> void set(final T toSet, String collection, final Map<String, Object> values, boolean upserts, AsyncOperationCallback<T> callback) {
        setInEntity(toSet, collection, values, upserts, callback);
    }

    @Override
    public <T> void setInEntity(final T entity, String collection, final Map<String, Object> values, boolean upserts, AsyncOperationCallback<T> callback) {
        if (entity == null) {
            throw new RuntimeException("Cannot update null!");
        }

        RecordEntityGuard.refuseChange(getARHelper(), entity);

        if (getId(entity) == null) {
            log.debug("just storing object as it is new...");
            store(entity);
            return;
        }

        annotationHelper.callLifecycleMethod(PreUpdate.class, entity);
        getWriterForClass(entity.getClass()).set(entity, collection, values, upserts, callback);
        annotationHelper.callLifecycleMethod(PostUpdate.class, entity);
    }

    //
    public Map<String, Object> getDbStats(String db) throws MorphiumDriverException {
        return getDriver().getDBStats(db);
    }

    public Map<String, Object> getDbStats() throws MorphiumDriverException {
        return getDriver().getDBStats(getConfig().connectionSettings().getDatabase());
    }

    public Map<String, Object> getCollStats(Class<?> coll) throws MorphiumDriverException {
        return getDriver().getCollStats(getConfig().connectionSettings().getDatabase(), getMapper().getCollectionName(coll));
    }

    public Map<String, Object> getCollStats(String coll) throws MorphiumDriverException {
        return getDriver().getCollStats(getConfig().connectionSettings().getDatabase(), coll);
    }


    public <T> Map<String, Object> inc(@SuppressWarnings("rawtypes") final Map<Enum, Number> fieldsToInc, final Query<T> matching, final boolean upsert, final boolean multiple,
                                       AsyncOperationCallback<T> callback) {
        Map<String, Number> toUpdate = new HashMap<>();

        for (@SuppressWarnings("rawtypes") Map.Entry<Enum, Number> e : fieldsToInc.entrySet()) {
            toUpdate.put(e.getKey().name(), e.getValue());
        }

        return inc(matching, toUpdate, upsert, multiple, callback);
    }

    public <T> Map<String, Object> inc(final Query<T> query, final Map<String, Number> toUpdate, final boolean upsert, final boolean multiple, AsyncOperationCallback<T> callback) {
        if (query == null) {
            throw new RuntimeException("Cannot update null!");
        }

        return getWriterForClass(query.getType()).inc(query, toUpdate, upsert, multiple, callback);
    }

    @Override
    public MorphiumWriter getWriterForClass(Class<?> cls) {
        if (annotationHelper.isBufferedWrite(cls) && isWriteBufferEnabledForThread() && !"InMemDriver".equals(getDriver().getName())) {
            return getConfig().writerSettings().getBufferedWriter();
        } else if (annotationHelper.isAsyncWrite(cls) && isAsyncWritesEnabledForThread()) {
            return getConfig().writerSettings().getAsyncWriter();
        } else {
            return getConfig().writerSettings().getWriter();
        }
    }

    /**
     * Use remove instead, to make it more similar to mongosh
     * @deprecated use {@link Morphium#remove(List, String)}
     **/
    @Deprecated
    public <T> void delete (List<T> lst, String forceCollectionName) {
        remove(lst, forceCollectionName, (AsyncOperationCallback<T>) null);
    }

    /**
     * Use remove instead, to make it more similar to mongosh
     * @deprecated use {@link Morphium#remove(List, String, AsyncOperationCallback)}
     **/
    @Deprecated
    public <T> void delete (List<T> lst, String forceCollectionName, AsyncOperationCallback<T> callback) {
        remove(lst, forceCollectionName, callback);
    }

    public void inc(StatisticKeys k) {
        stats.get(k).inc();
    }

    public MorphiumObjectMapper getMapper() {
        return objectMapper;
    }

    public AnnotationAndReflectionHelper getARHelper() {
        if (annotationHelper == null) {
            return new AnnotationAndReflectionHelper(true);
        }

        return annotationHelper;
    }

    /**
     * careful this actually changes the parameter o!
     *
     * @param o - object to read
     * @param <T> - tpye of the object
     * @return - entity
     */
    public <T> T reread(T o) {
        if (o == null) {
            return null;
        }

        return reread(o, objectMapper.getCollectionName(o.getClass()));
    }

    @SuppressWarnings("CommentedOutCode")
    public <T> T reread(T o, String collection) {
        if (o == null) {
            return null;
        }

        RecordEntityGuard.refuseReread(this, o);
        Object id = getId(o);

        if (id == null) {
            return null;
        }

        Map<String, Object> srch = new HashMap<>();
        srch.put("_id", id);
        FindCommand settings = null;
        MongoConnection con = null;

        try {
            // reread() has to answer with the state that IS in the database: a secondary that has not
            // caught up yet answers with an older version of the document - or with nothing at all,
            // making reread() return null for a document that is there. So this always reads from the
            // primary, like the driver already does inside transactions and after a commit.
            con = morphiumDriver.getReadConnection(ReadPreference.primary());
            settings = new FindCommand(con).setDb(getConfig().connectionSettings().getDatabase()).setColl(collection).setFilter(Doc.of(srch)).setBatchSize(1).setLimit(1);
            List<Map<String, Object >> found = settings.execute();
            settings.releaseConnection();
            settings = null;
            con = null;

            // log.info("Reread took: "+settings.getMetaData().get("duration"));
            if (found != null && !found.isEmpty()) {
                Map<String, Object> dbo = found.get(0);
                Object fromDb = objectMapper.deserialize(o.getClass(), dbo);

                if (fromDb == null) {
                    throw new RuntimeException("could not reread from db");
                }

                List<String> flds = annotationHelper.getFields(o.getClass());

                for (String f : flds) {
                    Field fld = annotationHelper.getField(o.getClass(), f);

                    if (java.lang.reflect.Modifier.isStatic(fld.getModifiers())) {
                        continue;
                    }

                    try {
                        fld.set(o, fld.get(fromDb));
                    } catch (IllegalAccessException e) {
                        log.error("Could not set Value: " + fld);
                    }
                }

                firePostLoadEvent(o);
            } else {
                return null;
            }
        } catch (Throwable e) {
            throw MorphiumException.unchecked(e);
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                morphiumDriver.releaseConnection(con);
            }
        }

        return o;
    }

    /// Event handling
    public void firePreStore(Object o, boolean isNew) {
        if (o == null) {
            return;
        }

        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.preStore(this, o, isNew);
        }

        annotationHelper.callLifecycleMethod(PreStore.class, o);
    }

    public void firePostStore(Object o, boolean isNew) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.postStore(this, o, isNew);
        }

        annotationHelper.callLifecycleMethod(PostStore.class, o);
        // existing object => store last Access, if needed
    }

    public void firePreDrop(@SuppressWarnings("rawtypes") Class cls) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.preDrop(this, cls);
        }
    }

    public <T> void firePostStore(Map<T, Boolean> isNew) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.postStore(this, isNew);
        }

        for (Object o : isNew.keySet()) {
            annotationHelper.callLifecycleMethod(PostStore.class, o);
        }
    }

    public <T> void firePostRemove(List<T> toRemove) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.postRemove(this, toRemove);
        }

        for (Object o : toRemove) {
            annotationHelper.callLifecycleMethod(PostRemove.class, o);
        }
    }

    public <T> void firePostLoad(List<T> loaded) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.postLoad(this, loaded);
        }

        for (Object o : loaded) {
            annotationHelper.callLifecycleMethod(PostLoad.class, o);
        }
    }

    public void firePreStore(Map<Object, Boolean> isNew) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.preStore(this, isNew);
        }

        for (Object o : isNew.keySet()) {
            annotationHelper.callLifecycleMethod(PreStore.class, o);
        }
    }

    public <T> void firePreRemove(List<T> lst) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.preRemove(this, lst);
        }

        for (T o : lst) {
            annotationHelper.callLifecycleMethod(PreRemove.class, o);
        }
    }

    public void firePreRemove(Object o) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            // noinspection unchecked
            l.preRemove(this, o);
        }

        annotationHelper.callLifecycleMethod(PreRemove.class, o);
    }

    public void firePostDropEvent(@SuppressWarnings("rawtypes") Class cls) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.postDrop(this, cls);
        }
    }

    public void firePostUpdateEvent(@SuppressWarnings("rawtypes") Class cls, MorphiumStorageListener.UpdateTypes t) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.postUpdate(this, cls, t);
        }
    }

    public void firePreUpdateEvent(@SuppressWarnings("rawtypes") Class cls, MorphiumStorageListener.UpdateTypes t) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.preUpdate(this, cls, t);
        }
    }

    public void firePostRemoveEvent(Object o) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.postRemove(this, o);
        }

        annotationHelper.callLifecycleMethod(PostRemove.class, o);
    }

    public void firePostRemoveEvent(@SuppressWarnings("rawtypes") Query q) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.postRemove(this, q);
        }
    }

    public void firePreRemoveEvent(@SuppressWarnings("rawtypes") Query q) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.preRemove(this, q);
        }
    }

    /**
     * de-references the given object of type T. If itself or any of its members is
     * a Proxy
     * (PartiallyUpdateableProxy or LazyDeReferencingProxy), it'll be removed and
     * replaced by the
     * real objet. This is not recursive, only the members here are de-referenced
     *
     * @param obj - the object to replact
     * @param <T> - type
     * @return the dereferenced object
     */
    public <T> T deReference(T obj) {
        if (obj instanceof MorphiumProxyMarker) {
            // noinspection unchecked
            obj = (T) ((MorphiumProxyMarker) obj).__getDeref();
        }

        List<Field> flds = getARHelper().getAllFields(obj.getClass());

        for (Field fld : flds) {
            fld.setAccessible(true);
            Reference r = fld.getAnnotation(Reference.class);

            if (r != null && r.lazyLoading()) {
                try {
                    @SuppressWarnings("rawtypes")
                    MorphiumProxyMarker v = (MorphiumProxyMarker) fld.get(obj);
                    Object value = v.__getDeref();
                    fld.set(obj, value);
                } catch (IllegalAccessException e) {
                    log.error("dereferencing of field " + fld.getName() + " failed", e);
                }
            }
        }

        return obj;
    }

    public void setNameProviderForClass(Class<?> cls, NameProvider pro) {
        getMapper().setNameProviderForClass(cls, pro);
    }

    public NameProvider getNameProviderForClass(Class<?> cls) {
        return getMapper().getNameProviderForClass(cls);
    }

    /**
     * will be called by query after unmarshalling
     *
     * @param o - entitiy
     */
    public void firePostLoadEvent(Object o) {
        for (@SuppressWarnings("rawtypes") MorphiumStorageListener l : listeners) {
            l.postLoad(this, o);
        }

        annotationHelper.callLifecycleMethod(PostLoad.class, o);
    }

    public boolean isReplicaSet() {
        return getConfig().clusterSettings().isReplicaset();
    }

    public Entity.ReadConcernLevel getReadConcernForClass(Class<?> cls) {
        if (cls == null) return null;

        var entity = annotationHelper.getAnnotationFromHierarchy(cls, Entity.class);

        if (entity == null) {
            return null;
        }

        return entity.readConcernLevel();
    }

    public ReadPreference getReadPreferenceForClass(Class<?> cls) {
        if (cls == null) {
            return getConfig().driverSettings().getDefaultReadPreference();
        }

        DefaultReadPreference rp = annotationHelper.getAnnotationFromHierarchy(cls, DefaultReadPreference.class);

        if (rp == null) {
            return getConfig().driverSettings().getDefaultReadPreference();
        }

        return rp.value().getPref();
    }

    @SuppressWarnings("rawtypes")
    public MorphiumBulkContext createBulkRequestContext(Class<?> type, boolean ordered) {
        return new MorphiumBulkContext(getDriver().createBulkContext(this, getConfig().connectionSettings().getDatabase(), getMapper().getCollectionName(type), ordered, getWriteConcernForClass(type)));
    }

    @SuppressWarnings({ "rawtypes" })
    public MorphiumBulkContext createBulkRequestContext(String collection, boolean ordered) {
        return new MorphiumBulkContext(getDriver().createBulkContext(this, getConfig().connectionSettings().getDatabase(), collection, ordered, null));
    }

    @SuppressWarnings({"ConstantConditions", "CommentedOutCode"})
    public WriteConcern getWriteConcernForClass(Class<?> cls) {
        WriteSafety safety = annotationHelper.getAnnotationFromHierarchy(cls, WriteSafety.class); // cls.getAnnotation(WriteSafety.class);

        if (safety == null) {
            return null;
        }

        boolean j = safety.waitForJournalCommit();
        int w = safety.level().getValue();
        long timeout = safety.timeout();

        // A backend without a journal (PoppyDB, like mongod on the in-memory engine) answers a write concern with
        // j:true with a writeConcernError (code 2) AFTER the write was applied. Keeping the flag would mean every
        // write of such an entity - MsgLock is annotated waitForJournalCommit = true - is applied and then reported
        // as failed, which MOR-065 turns into a WriteConcernNotSatisfiedException on update and delete. Drop it, the
        // same way the standalone downgrade below drops a w that needs a replica set (MOR-111).
        if (j && getDriver() != null && !getDriver().hasJournal()) {
            if (journalDowngradeLogged.compareAndSet(false, true)) {
                log.warn("@WriteSafety(waitForJournalCommit = true) on {}: backend '{}' has no journal, writing without"
                        + " j:true - the durability promise cannot be kept (logged once per Morphium instance)",
                         cls.getSimpleName(), getDriver().getName());
            }

            j = false;
        }

        // Use the driver's actual replica set state (determined at connect time)
        // rather than the config flag, which defaults to true and may not reflect reality.
        boolean actuallyReplicaSet = getDriver() != null && getDriver().isReplicaSet();

        if (!actuallyReplicaSet) {
            // Standalone MongoDB: downgrade write concern that requires replica set
            if (w > 1 || safety.level() == SafetyLevel.MAJORITY) {
                log.debug("Entity {} has @WriteSafety(level={}) which requires a replica set, "
                        + "but connected to standalone MongoDB. Downgrading to w:1 (BASIC).",
                        cls.getSimpleName(), safety.level());
                w = 1;
            }
        } else if (w > 2) {
            // WAIT_FOR_ALL_SLAVES: w follows the number of members the driver can currently
            // reach, NOT the configured seed. The seed is never shrunk when a member dies
            // (its address is needed to reconnect), so counting it would leave w at the full
            // cluster size after a node loss - unsatisfiable, every write runs into wtimeout
            // until the member returns. The driver's heartbeat marks a member unreachable on
            // its first failed cycle; from then on w drops accordingly.
            int activeNodes = getDriver().getNumReachableHosts();

            if (log.isDebugEnabled()) {
                log.debug("Active nodes now: " + activeNodes);
            }

            if (activeNodes < 1) {
                activeNodes = 1;
            }

            if (activeNodes > 50) {
                activeNodes = 50;
            }

            if (activeNodes == 1 && getDriver().getReplicaSetSize() <= 1) {
                // A genuine one-member set: "all copies" is this one node, and a plain w:1 is
                // acknowledged as soon as the write is applied in memory, BEFORE the majority
                // commit point moves, so the entity's own majority read concern (the @Entity
                // default) may not see the write yet: count/find right after store() came back
                // empty under load (ListTests.listStoringTest on the single-node rs0). w:majority
                // on a one-member set is that same member, journaled - what WAIT_FOR_ALL_SLAVES
                // means here anyway, and the only way the write is visible to its own reads.
                //
                // Deliberately NOT for a larger set reduced to one reachable member: there the
                // server computes majority against its configuration (e.g. PSA with the
                // secondary gone), the concern is unsatisfiable, the write only runs into
                // wtimeout and - as the majority commit point does not move either - gains no
                // visibility. That case keeps the documented "reachable count" behaviour.
                w = SafetyLevel.MAJORITY.getValue();
            } else {
                // Wait for all active slaves
                w = activeNodes;
            }
        }

        if (!actuallyReplicaSet && timeout < 0) {
            timeout = 0;
        }

        // WAIT_FOR_ALL_SLAVES implies j:true on a replica set (MOR-202). w:N is acknowledged when N members have
        // applied the write, but with writeConcernMajorityJournalDefault (the mongod default) the majority commit
        // point follows the JOURNALED optime and moves after that acknowledgement - a read with read concern
        // majority (the @Entity default) directly after the acknowledged write could miss it, even on the primary.
        // Both branches above get it, the numeric w and the w:majority of a one-member set. Deliberately after and
        // outside the journal downgrade block: a backend without a journal (PoppyDB, InMemoryDriver) never gets
        // the implied flag and is not warned about a flag nobody asked for. CosmosDB is left as it was. A mongod on
        // the in-memory storage engine is not detected by hasJournal() and answers j:true with a
        // writeConcernError (code 2).
        if (actuallyReplicaSet && safety.level() == SafetyLevel.WAIT_FOR_ALL_SLAVES && getDriver().hasJournal() && !getDriver().isCosmosDB()) {
            j = true;
        }

        return WriteConcern.getWc(w, j, (int) timeout);
    }

    /**
     * issues a remove command - no lifecycle methods called, no drop, keeps all
     * indexes this way
     *
     * @param cls - class
     */
    public void clearCollection(Class<?> cls) {
        remove(createQueryFor(cls));
    }

    /**
     * issues a remove command - no lifecycle methods calles, no drop, keeps all
     * indexec this way
     * But uses sepcified collection name instead deriving name from class
     *
     * @param cls - class
     * @param colName - CollectionName
     */
    public void clearCollection(Class<?> cls, String colName) {
        @SuppressWarnings("rawtypes")
        Query q = createQueryFor(cls);
        q.setCollectionName(colName);
        remove(q);
    }

    /**
     * clears every single object in collection - reads ALL objects to do so this
     * way Lifecycle
     * methods can be called!
     *
     * @param cls -class
     */
    public void clearCollectionOneByOne(Class<?> cls) {
        inc(StatisticKeys.WRITES);
        List<?> lst = readAll(cls);
        lst.forEach(this::delete);
        getCache().clearCacheIfNecessary(cls);
    }

    /**
     * return a list of all elements stored in morphium for this type
     *
     * @param cls - type to search for, needs to be an Property
     * @param <T> - Type
     * @return - list of all elements stored
     */
    public <T> List<T> readAll(Class <? extends T > cls) {
        inc(StatisticKeys.READS);
        Query<T> qu;
        qu = createQueryFor(cls);
        return qu.asList();
    }

    public <T> Query<T> createQueryFor(Class <? extends T > type, String usingCollectionName) {
        return (Query<T>)createQueryFor(type).setCollectionName(usingCollectionName);
    }

    public <T> Query<T> createQueryFor(Class <? extends T > type) {
        Query<T> q = new Query<>(this, type, getAsyncOperationsThreadPool());
        q.setAutoValuesEnabled(isAutoValuesEnabledForThread());
        return q;
    }

    public <T> QueryIterator <? extends T> iterateAll(Class <? extends T > type) {
        return iterateAll(type, null);
    }

    public <T> QueryIterator <? extends T> iterateAll(Class<? extends T > type, Map <?, ? > sort) {
        inc(StatisticKeys.READS);
        HashMap<String, Object> map = null;

        if (sort != null) {
            map = new LinkedHashMap<String, Object>();

            for (var e : sort.entrySet()) {
                map.put(e.getKey().toString(), e.getValue());
            }
        }

        var lst = createQueryFor(type).setSort(map).asIterable();
        return lst;
    }

    public <T> List<T> readAll(Class<? extends T > type, Map <?, ? > sort) {
        inc(StatisticKeys.READS);
        HashMap<String, Object> map = null;

        if (sort != null) {
            map = new LinkedHashMap<String, Object>();

            for (var e : sort.entrySet()) {
                map.put(e.getKey().toString(), e.getValue());
            }
        }

        List<T> lst = (List<T>)createQueryFor(type).setSort(map).asList();
        return lst;
    }

    public int getEstimatedCount(Class<?> type) {
        var stats = getCollStats(getMapper().getCollectionName(type));

        if (stats == null || stats.isEmpty()) {
            return 0;
        }

        return (Integer) stats.get("count");
    }

    public long getCount(Class<?> type) {
        return createQueryFor(type).countAll();
    }

    /**
     * use query.asList() instead
     * @deprecated - for read access use {@link Query} instead
     * @param q the query to execute
     * @param <T> the type of the result
     * @return list of results
     */
    @Deprecated
    public <T> List<T> find(Query<T> q) {
        return q.asList();
    }

    /**
     * returns a distinct list of values of the given collection Attention: these
     * values are not
     * unmarshalled, you might get MongoMap&lt;String,Object&gt;s
     */
    public List<Object> distinct(String key, @SuppressWarnings("rawtypes") Query q) {
        MongoConnection con = null;
        DistinctMongoCommand settings =
                        null; //new DistinctMongoCommand(con).setColl(q.getCollectionName()).setDb(getConfig().getConnectionSettings().getDatabase()).setQuery(Doc.of(q.toQueryObject())).setKey(key);

        try {
            con = getDriver().getPrimaryConnection(null);
            settings = new DistinctMongoCommand(con).setColl(q.getCollectionName()).setDb(q.getDB()).setQuery(Doc.of(q.toQueryObject())).setKey(key);

            if (q.getCollation() != null) {
                settings.setCollation(Doc.of(q.getCollation().toQueryObject()));
            }

            settings.setHint(q.getHint());

            if (q.getMaxTimeMS() > 0) {
                settings.setMaxTimeMS(q.getMaxTimeMS());
            }

            DistinctMongoCommand cmd = settings;
            return getARHelper().binariesAsDeclared(q.getType(), key, runDistinctWithHint(cmd, () -> cmd.execute()));
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                getDriver().releaseConnection(con);
            }
        }
    }

    /**
     * Runs a distinct or its explain for a {@link Query} with the query's hint. MongoDB knows distinct.hint
     * from 7.1 on; an older server refuses the field, then the command goes out once more without it, as
     * before 7.0. Internal, used by Query and by distinct(); the typed command keeps the error.
     */
    public <R> R runDistinctWithHint(DistinctMongoCommand cmd, java.util.function.Supplier<R> run) {
        try {
            return run.get();
        } catch (MorphiumDriverException e) {
            if (cmd.getHint() == null || !(e.getMongoCode() instanceof Number code) || code.intValue() != 40415
                    || e.getMessage() == null || !e.getMessage().contains("distinct.hint")) {
                throw e;
            }

            if (distinctHintDroppedLogged.compareAndSet(false, true)) {
                log.warn("The server does not know distinct.hint (MongoDB before 7.1), distinct runs without the hint of the query (logged once per Morphium instance)");
            }

            cmd.setHint(null);
            return run.get();
        }
    }

    public List<Object> distinct(String key, @SuppressWarnings("rawtypes") Class cls, Collation collation) {
        MongoConnection con = null;
        DistinctMongoCommand settings = null;

        try {
            con = morphiumDriver.getPrimaryConnection(null);
            settings = new DistinctMongoCommand(con).setColl(objectMapper.getCollectionName(cls)).setDb(getConfig().connectionSettings().getDatabase()).setKey(getARHelper().getMongoFieldName(cls, key));

            if (collation != null) {
                settings.setCollation(Doc.of(collation.toQueryObject()));
            }

            return getARHelper().binariesAsDeclared(cls, key, settings.execute());
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            } else if (con != null) {
                morphiumDriver.releaseConnection(con);
            }
        }
    }


    public List<Object> distinct(String key, String collectionName, Collation collation) {
        MongoConnection con = null;
        DistinctMongoCommand cmd = null;

        try {
            con = getDriver().getPrimaryConnection(null);
            cmd = new DistinctMongoCommand(con);
            cmd.setColl(collectionName).setDb(getConfig().connectionSettings().getDatabase()).setKey(key);

            if (collation != null) {
                cmd.setCollation(collation.toQueryObject());
            }

            return cmd.execute();
            // return morphiumDriver.distinct(getConfig().getConnectionSettings().getDatabase(), collectionName, key, new
            // HashMap<>(), collation, getConfig().getDefaultReadPreference());
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (con != null) {
                getDriver().releaseConnection(con);
            }
        }
    }


    public <T> void findById(Class <? extends T > type, Object id, String collection, @SuppressWarnings("rawtypes") AsyncOperationCallback callback) {
        createQueryFor(type).setCollectionName(collection).f(getARHelper().getIdFieldName(type)).eq(id).get(callback);
    }

    public <T> T findById(Class <? extends T > type, Object id, String collection) {
        inc(StatisticKeys.READS);
        Cache c = getARHelper().getAnnotationFromHierarchy(type, Cache.class); // type.getAnnotation(Cache.class);
        boolean readCacheUsable = c != null && c.readCache() && isReadCacheEnabledForThread() && !"InMemDriver".equals(getDriver().getName());
        // without it the query below reads through the result cache, whose key holds the collection, and counts the hit or miss
        boolean idCacheUsable = readCacheUsable && usesIdCache(type, collection);

        if (idCacheUsable) {
            T cached = getCache().getFromIDCache(type, id);
            if (cached != null) {
                inc(StatisticKeys.CHITS);
                return cached;
            }

            inc(StatisticKeys.CMISS);
        } else if (!readCacheUsable) {
            inc(StatisticKeys.NO_CACHED_READS);
        }

        List<String> ls = annotationHelper.getFields(type, Id.class);

        if (ls.isEmpty()) {
            throw new RuntimeException("Cannot find by ID on non-Entity");
        }

        return createQueryFor(type).setCollectionName(collection).f(ls.get(0)).eq(id).get();
    }

    /**
     * Whether documents of this collection may be read from and put into the id cache, which is keyed by class and id only: the
     * collection has to be the default one of the class, and the class must use the {@link DefaultNameProvider}, as the default
     * collection of another name provider can change.
     *
     * @param type       the entity class
     * @param collection the collection, {@code null} for the default one
     */
    public boolean usesIdCache(Class<?> type, String collection) {
        return getNameProviderForClass(type) instanceof DefaultNameProvider
               && (collection == null || collection.equals(getMapper().getCollectionName(type)));
    }

    /**
     * {@link #findById(Class, Object, String)} without the read cache, for a read that decides what is written or deleted (#605): a cached
     * answer may be outdated, or even the very instance that is being stored.
     */
    <T> T findByIdUncached(Class<? extends T> type, Object id, String collection) {
        Boolean previous = enableReadCache.get();
        enableReadCache.set(false);

        try {
            return findById(type, id, collection);
        } finally {
            if (previous == null) {
                enableReadCache.remove();
            } else {
                enableReadCache.set(previous);
            }
        }
    }

    public <T> List<T> findByField(Class <? extends T > cls, String fld, Object val) {
        Query<T> q = createQueryFor(cls);
        q = q.f(fld).eq(val);
        return q.asList();
    }

    public <T> List<T> findByField(Class<? extends T > cls, Enum<?> fld, Object val) {
        return findByField(cls, fld.name(), val);
    }

    public <T> boolean setAutoValues(T o) throws IllegalAccessException {
        @SuppressWarnings("rawtypes")
        Class type = getARHelper().getRealClass(o.getClass());
        Object id = getARHelper().getId(o);
        boolean aNew = id == null;

        if (!isAutoValuesEnabledForThread()) {
            return aNew;
        }

        if (getARHelper().isAnnotationPresentInHierarchy(type, CreationTime.class)
                || getARHelper().isAnnotationOnAnyField(type, CreationTime.class)) {
            Object reread = null;
            CreationTime ct = getARHelper().getAnnotationFromHierarchy(o.getClass(), CreationTime.class);
            if (ct == null) {
                List<String> ctFields = getARHelper().getFields(type, CreationTime.class);
                if (!ctFields.isEmpty()) {
                    Field ctField = getARHelper().getField(type, ctFields.get(0));
                    ct = ctField.getAnnotation(CreationTime.class);
                }
            }
            boolean checkForNew = ct != null && ct.checkForNew() && getConfig().objectMappingSettings().isCheckForNew();
            List<String> lst = getARHelper().getFields(type, CreationTime.class);

            if (id == null) {
                aNew = true;
            } else {
                if (checkForNew) {
                    reread = findByIdUncached(type, id, null);
                    aNew = reread == null;

                    if (!aNew) {
                        if (lst.isEmpty()) {
                            log.error("Unable to copy @CreationTime - field missing");
                        } else {
                            for (String fld : lst) {
                                Field field = getARHelper().getField(type, fld);
                                Object value = field.get(reread);
                                field.set(o, value);
                            }
                        }
                    }
                } else {
                    aNew = false;
                }
            }

            if (aNew) {
                if (lst.isEmpty()) {
                    log.error("Unable to store creation time as @CreationTime for field is missing");
                } else {
                    long now = System.currentTimeMillis();

                    for (String ctf : lst) {
                        Field f = getARHelper().getField(type, ctf);

                        // Don't overwrite a manually set creation time
                        // For primitive types (long, int), f.get() returns boxed default (0L, 0)
                        // which is not null — treat zero as "not set"
                        Object existing = f.get(o);
                        if (existing != null
                                && !(existing instanceof Number && ((Number) existing).longValue() == 0)) {
                            continue;
                        }

                        Object val = null;

                        if (f.getType().equals(long.class) || f.getType().equals(Long.class)) {
                            val = now;
                        } else if (f.getType().equals(Date.class)) {
                            val = new Date(now);
                        } else if (f.getType().equals(LocalDateTime.class)) {
                            val = LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(now),
                                    java.time.ZoneId.systemDefault());
                        } else if (f.getType().equals(String.class)) {
                            CreationTime ctField = f.getAnnotation(CreationTime.class);
                            SimpleDateFormat df = new SimpleDateFormat(ctField.dateFormat());
                            val = df.format(now);
                        }

                        try {
                            f.set(o, val);
                        } catch (IllegalAccessException e) {
                            log.error("Could not set creation time", e);
                        }
                    }
                }
            }
        }

        if (getARHelper().isAnnotationPresentInHierarchy(type, LastChange.class)
                || getARHelper().isAnnotationOnAnyField(type, LastChange.class)) {
            List<String> lst = getARHelper().getFields(type, LastChange.class);

            if (lst != null && !lst.isEmpty()) {
                long now = System.currentTimeMillis();

                for (String ctf : lst) {
                    Object val = null;
                    Field f = getARHelper().getField(type, ctf);

                    if (f.getType().equals(long.class) || f.getType().equals(Long.class)) {
                        val = now;
                    } else if (f.getType().equals(Date.class)) {
                        val = new Date(now);
                    } else if (f.getType().equals(LocalDateTime.class)) {
                        val = LocalDateTime.ofInstant(java.time.Instant.ofEpochMilli(now),
                                java.time.ZoneId.systemDefault());
                    } else if (f.getType().equals(java.time.Instant.class)) {
                        val = java.time.Instant.ofEpochMilli(now);
                    } else if (f.getType().equals(String.class)) {
                        LastChange ctField = f.getAnnotation(LastChange.class);
                        SimpleDateFormat df = new SimpleDateFormat(ctField.dateFormat());
                        val = df.format(now);
                    }

                    try {
                        f.set(o, val);
                    } catch (IllegalAccessException e) {
                        log.error("Could not set modification time", e);
                    }
                }
            } else {
                log.warn("Could not store last change - @LastChange missing!");
            }
        }

        List<String> autoSeqFields = getARHelper().getFields(type, AutoSequence.class);
        for (String fldName : autoSeqFields) {
            Field f = getARHelper().getField(type, fldName);
            if (!isAutoSequenceUnset(f, o)) {
                continue; // already has a value — never overwrite
            }
            AutoSequence ann = f.getAnnotation(AutoSequence.class);
            String seqName = ".".equals(ann.name())
                    ? getARHelper().getMongoFieldName(type, fldName)
                    : ann.name();
            long next = getOrCreateSequenceGenerator(seqName, ann.inc(), ann.startValue()).getNextValue();
            f.set(o, convertToFieldType(f.getType(), next));
        }

        return aNew;
    }

    /**
     * Allocates sequence numbers for all {@code @AutoSequence}-annotated fields across the entire
     * list in one batch per sequence — {@code getNextBatch(n)} instead of {@code n × getNextValue()}.
     * Called by the writer before processing a list of entities.
     */
    public <T> void setAutoValuesBatch(List<T> lst) throws IllegalAccessException {
        if (lst == null || lst.isEmpty() || !isAutoValuesEnabledForThread()) {
            return;
        }
        // group by real class so we only inspect annotations once per class
        Map<Class<?>, List<T>> byClass = new LinkedHashMap<>();
        for (T o : lst) {
            Class<?> type = getARHelper().getRealClass(o.getClass());
            byClass.computeIfAbsent(type, k -> new ArrayList<>()).add(o);
        }
        for (Map.Entry<Class<?>, List<T>> entry : byClass.entrySet()) {
            Class<?> type = entry.getKey();
            List<T> entities = entry.getValue();
            List<String> autoSeqFields = getARHelper().getFields(type, AutoSequence.class);
            for (String fldName : autoSeqFields) {
                Field f = getARHelper().getField(type, fldName);
                AutoSequence ann = f.getAnnotation(AutoSequence.class);
                String seqName = ".".equals(ann.name())
                        ? getARHelper().getMongoFieldName(type, fldName)
                        : ann.name();
                // collect only entities that still need a value
                List<T> needSeq = new ArrayList<>();
                for (T o : entities) {
                    if (isAutoSequenceUnset(f, o)) {
                        needSeq.add(o);
                    }
                }
                if (needSeq.isEmpty()) {
                    continue;
                }
                SequenceGenerator sg = getOrCreateSequenceGenerator(seqName, ann.inc(), ann.startValue());
                long[] values = sg.getNextBatch(needSeq.size());
                for (int i = 0; i < needSeq.size(); i++) {
                    f.set(needSeq.get(i), convertToFieldType(f.getType(), values[i]));
                }
            }
        }
    }

    private SequenceGenerator getOrCreateSequenceGenerator(String name, int inc, long startValue) {
        SequenceGenerator sg = sequenceGenerators.computeIfAbsent(name, k -> new SequenceGenerator(this, k, inc, startValue));
        if (sg.getInc() != inc || sg.getStartValue() != startValue) {
            log.warn("@AutoSequence '{}': conflicting parameters (existing: inc={}, startValue={} — requested: inc={}, startValue={}). Using existing.",
                    name, sg.getInc(), sg.getStartValue(), inc, startValue);
        }
        return sg;
    }

    /**
     * Returns {@code true} when an {@code @AutoSequence} field should receive a value.
     * <ul>
     *   <li>Boxed types ({@code Long}, {@code Integer}, {@code String}): unset means {@code null}.</li>
     *   <li>Primitive types ({@code long}, {@code int}): unset means the default zero value
     *       ({@code 0}). A field explicitly initialised to {@code 0} is therefore treated
     *       as unset, consistent with how {@code @CreationTime} treats zero timestamps.</li>
     * </ul>
     */
    boolean isAutoSequenceUnset(Field f, Object o) throws IllegalAccessException {
        Object current = f.get(o);
        if (f.getType().isPrimitive()) {
            return current instanceof Number && ((Number) current).longValue() == 0L;
        }
        return current == null;
    }

    private Object convertToFieldType(Class<?> type, long value) {
        if (type == long.class || type == Long.class) {
            return value;
        } else if (type == int.class || type == Integer.class) {
            return Math.toIntExact(value);
        } else if (type == String.class) {
            return String.valueOf(value);
        }
        throw new IllegalArgumentException("@AutoSequence is not supported on field type: " + type.getName()
                + " — use long, Long, int, Integer, or String");
    }

    /**
     * Erase cache entries for the given type. is being called after every store
     * depending on cache
     * settings!
     *
     * @param cls - class
     */
    public void clearCachefor(Class<?> cls) {
        getCache().clearCachefor(cls);
    }

    public void clearCacheforClassIfNecessary(Class<?> cls) {
        getCache().clearCacheIfNecessary(cls);
    }

    public void flush() {
        getConfig().writerSettings().getBufferedWriter().flush();
        getConfig().writerSettings().getWriter().flush();
    }

    public void flush(@SuppressWarnings("rawtypes") Class type) {
        getConfig().writerSettings().getBufferedWriter().flush(type);
        getConfig().writerSettings().getWriter().flush(type);
    }

    public Object getId(Object o) {
        return annotationHelper.getId(o);
    }

    public <T> void dropCollection(Class<T> cls, AsyncOperationCallback<T> callback) {
        dropCollection(cls, getMapper().getCollectionName(cls), callback);
    }

    /**
     * Drops a collection. With a collection name given, {@code cls} does not need to be an entity (for example {@code Map.class}).
     * A collection that does not exist is no error. Every other failure goes to the callback, without a callback it is thrown.
     */
    public <T> void dropCollection(Class<T> cls, String collection, AsyncOperationCallback<T> callback) {
        try {
            getWriterForClass(cls).dropCollection(cls, collection, callback);
        } catch (Exception e) {
            if (isNamespaceNotFound(e)) {
                if (callback != null) {
                    callback.onOperationSucceeded(AsyncOperationType.WRITE, null, 0, null, null, cls);
                }
            } else if (callback != null) {
                callback.onOperationError(AsyncOperationType.WRITE, null, 0, e.getMessage(), e, null, cls);
            } else {
                throw e;
            }
        }
    }

    private static boolean isNamespaceNotFound(Exception e) {
        return e.getMessage() != null && e.getMessage().endsWith("ns not found");
    }

    public void dropCollection(Class<?> cls) {
        try {
            getWriterForClass(cls).dropCollection(cls, getMapper().getCollectionName(cls), null);
        } catch (Exception e) {
            if (!isNamespaceNotFound(e)) {
                throw e;
            }
        }
    }

    @Override
    public <T> void ensureIndicesFor(Class<T> type, String onCollection, AsyncOperationCallback<T> callback, MorphiumWriter wr) {
        ensureIndices(type, onCollection, callback, wr, null);
    }

    /**
     * @param onError gets the key of an index that could not be created, and the reason; the other indexes are created then. With null the first failure is
     *                thrown to the caller
     */
    private <T> void ensureIndices(Class<T> type, String onCollection, AsyncOperationCallback<T> callback, MorphiumWriter wr,
                                   BiConsumer<String, RuntimeException> onError) {
        if (annotationHelper.isAnnotationPresentInHierarchy(type, Index.class)) {
            // List<Annotation> collations =
            // annotationHelper.getAllAnnotationsFromHierachy(type,
            // de.caluga.morphium.annotations.Collation.class);
            List<Annotation> lst = annotationHelper.getAllAnnotationsFromHierachy(type, Index.class);

            for (Annotation a : lst) {
                Index i = (Index) a;

                if (i.value().length > 0) {
                    List<Map<String, Object >> options = null;
                    List<Map<String, Object >> idx;

                    try {
                        if (i.options().length > 0) {
                            // options set
                            options = createIndexKeyMapFrom(i.options());
                        }

                        idx = createIndexKeyMapFrom(i.value());
                    } catch (RuntimeException e) {
                        if (onError == null) {
                            throw e;
                        }

                        onError.accept(Arrays.toString(i.value()), e);
                        continue;
                    }

                    int cnt = 0;
                    for (Map<String, Object> m : idx) {
                        Map<String, Object> optionsMap = null;

                        if (options != null && options.size() > cnt) {
                            optionsMap = options.get(cnt);
                        }

                        if (optionsMap != null && optionsMap.containsKey("")) {
                            optionsMap = null;
                        }

                        try {
                            optionsMap = withCollation(optionsMap, i);
                            wr.createIndex(type, onCollection, IndexDescription.fromMaps(m, optionsMap), callback);
                        } catch (RuntimeException e) {
                            if (e.getMessage() != null && e.getMessage().contains("already exists")) {
                                log.warn("Index already exists: " + e.getMessage());
                            } else if (onError != null) {
                                onError.accept(m.keySet().toString(), e);
                            } else {
                                throw e;
                            }
                        }

                        cnt++;
                    }
                }
            }
        }

        List<String> flds = annotationHelper.getFields(type, Index.class);

        if (flds != null && !flds.isEmpty()) {
            for (String f : flds) {
                try {
                    Index i = annotationHelper.getField(type, f).getAnnotation(Index.class);
                    Map<String, Object> idx = new LinkedHashMap<>();

                    if (i.decrement()) {
                        idx.put(f, -1);
                    } else {
                        idx.put(f, 1);
                    }

                    Map<String, Object> optionsMap = null;

                    if (createIndexKeyMapFrom(i.options()) != null) {
                        optionsMap = createIndexKeyMapFrom(i.options()).get(0);
                    }

                    optionsMap = withCollation(optionsMap, i);
                    wr.createIndex(type, onCollection, IndexDescription.fromMaps(idx, optionsMap), callback);
                } catch (RuntimeException e) {
                    if (e.getMessage() != null && e.getMessage().contains("already exists")) {
                        log.warn("Index already exists: " + e.getMessage());
                    } else if (onError != null) {
                        onError.accept(f, e);
                    } else {
                        throw e;
                    }
                }
            }
        }
    }

    public void ensureIndex(Class<?> cls, Map<String, Object> index) {
        try {
            getWriterForClass(cls).createIndex(cls, getMapper().getCollectionName(cls), IndexDescription.fromMaps(index, null), null);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    public void ensureIndex(Class<?> cls, String collection, Map<String, Object> index, Map<String, Object> options) {
        try {
            getWriterForClass(cls).createIndex(cls, collection, IndexDescription.fromMaps(index, options), null);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    public void ensureIndex(Class<?> cls, String collection, Map<String, Object> index) {
        try {
            getWriterForClass(cls).createIndex(cls, collection, IndexDescription.fromMaps(index, null), null);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    /**
     * ensureIndex(CachedObject.class,"counter","-value");
     * ensureIndex(CachedObject.class,"counter:2d","-value); Similar to sorting
     *
     * @param cls - class
     * @param fldStr - fields
     */
    public <T> void ensureIndex(Class<T> cls, AsyncOperationCallback<T> callback, @SuppressWarnings("rawtypes") Enum... fldStr) {
        ensureIndex(cls, getMapper().getCollectionName(cls), callback, fldStr);
    }

    public <T> void ensureIndex(Class<T> cls, String collection, AsyncOperationCallback<T> callback, @SuppressWarnings("rawtypes") Enum... fldStr) {
        Map<String, Object> m = new LinkedHashMap<>();

        for (Enum<?> e : fldStr) {
            String f = e.name();
            m.put(f, 1);
        }

        try {
            getWriterForClass(cls).createIndex(cls, collection, IndexDescription.fromMaps(m, null), callback);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    public <T> void ensureIndex(Class<T> cls, AsyncOperationCallback<T> callback, String... fldStr) {
        ensureIndex(cls, getMapper().getCollectionName(cls), callback, fldStr);
    }

    public <T> void ensureIndex(Class<T> cls, String collection, AsyncOperationCallback<T> callback, String... fldStr) {
        List<Map<String, Object >> m = createIndexKeyMapFrom(fldStr);
        for (Map<String, Object> idx : m) {
            try {
                getWriterForClass(cls).createIndex(cls, collection, IndexDescription.fromMaps(idx, null), callback);
            } catch (Exception e) {
                if (e.getMessage().contains("already exists")) {
                    log.warn("Index already exists: " + e.getMessage());
                } else {
                    throw (e);
                }
            }
        }
    }

    public <T> void ensureIndex(Class<T> cls, Map<String, Object> index, AsyncOperationCallback<T> callback) {
        ensureIndex(cls, getMapper().getCollectionName(cls), index, callback);
    }

    public <T> void ensureIndex(Class<T> cls, String collection, Map<String, Object> index, Map<String, Object> options, AsyncOperationCallback<T> callback) {
        try {
            getWriterForClass(cls).createIndex(cls, collection, IndexDescription.fromMaps(index, options), callback);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    public <T> void ensureIndex(Class<T> cls, String collection, Map<String, Object> index, AsyncOperationCallback<T> callback) {
        try {
            getWriterForClass(cls).createIndex(cls, collection, IndexDescription.fromMaps(index, null), callback);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    public <T> void createIndex(Class<T> cls, String collection, IndexDescription index, AsyncOperationCallback<T> callback) {
        try {
            getWriterForClass(cls).createIndex(cls, collection, index, callback);
        } catch (Exception e) {
            if (e.getMessage().contains("already exists")) {
                log.warn("Index already exists: " + e.getMessage());
            } else {
                throw (e);
            }
        }
    }

    public List<IndexDescription> getIndexesFromMongo(@SuppressWarnings("rawtypes") Class cls) {
        return getIndexesFromMongo(getMapper().getCollectionName(cls));
    }

    public List<IndexDescription> getIndexesFromMongo(String collection) {
        MongoConnection readConnection = null;
        ListIndexesCommand cmd = null;

        try {
            readConnection = getDriver().getReadConnection(getConfig().driverSettings().getDefaultReadPreference());
            cmd = new ListIndexesCommand(readConnection);
            cmd.setDb(getDatabase()).setColl(collection);
            return cmd.execute();
        } catch (MorphiumDriverException e) {
            // Error code 26 means "ns does not exist" - collection doesn't exist yet
            if (e.getMessage() != null && e.getMessage().contains("Error: 26")) {
                return new ArrayList<>();
            }
            throw e;
        } finally {
            if (cmd != null) {
                cmd.releaseConnection();
            } else if (readConnection != null) {
                getDriver().releaseConnection(readConnection);
            }
        }
    }

    public <T> List<IndexDescription> getIndexesFromEntity(Class<T> type) {
        List<IndexDescription> ret = new ArrayList<>();

        if (annotationHelper.isAnnotationPresentInHierarchy(type, Index.class)) {
            // List<Annotation> collations =
            // annotationHelper.getAllAnnotationsFromHierachy(type,
            // de.caluga.morphium.annotations.Collation.class);
            // Indexes on class level, usually combined ones
            List<Annotation> lst = annotationHelper.getAllAnnotationsFromHierachy(type, Index.class);

            for (Annotation a : lst) {
                Index i = (Index) a;

                if (i.value().length > 0) {
                    List<Map<String, Object >> options = null;
                    if (i.options().length > 0) {
                        // options set
                        options = createIndexKeyMapFrom(i.options());
                    }

                    List<Map<String, Object >> idx = createIndexKeyMapFrom(i.value());
                    int cnt = 0;
                    for (Map<String, Object> m : idx) {
                        Map<String, Object> optionsMap = null;

                        if (options != null && options.size() > cnt) {
                            optionsMap = options.get(cnt);
                        }

                        if (optionsMap != null && optionsMap.containsKey("")) {
                            optionsMap = null;
                        }

                        optionsMap = withCollation(optionsMap, i);

                        if (optionsMap == null || !optionsMap.containsKey("weights")) {
                            if (m.containsValue("text")) {
                                if (optionsMap == null) {
                                    optionsMap = new HashMap<>();
                                }

                                var weights = Doc.of();

                                for (var k : m.keySet()) {
                                    weights.put(k, 1);
                                }

                                optionsMap.put("weights", weights);
                                optionsMap.put("textIndexVersion", 3);
                            }
                        }

                        ret.add(IndexDescription.fromMaps(m, optionsMap));
                        cnt++;
                    }
                }
            }
        }

        // Indexes on Field
        List<String> flds = annotationHelper.getFields(type, Index.class);

        if (flds != null && !flds.isEmpty()) {
            for (String f : flds) {
                Index i = annotationHelper.getField(type, f).getAnnotation(Index.class);
                Map<String, Object> idx = new LinkedHashMap<>();

                if (i.decrement()) {
                    idx.put(f, -1);
                } else {
                    idx.put(f, 1);
                }

                Map<String, Object> optionsMap = null;

                if (createIndexKeyMapFrom(i.options()) != null) {
                    optionsMap = createIndexKeyMapFrom(i.options()).get(0);
                }

                optionsMap = withCollation(optionsMap, i);

                ret.add(IndexDescription.fromMaps(idx, optionsMap));
            }
        }

        return ret;
    }

    //////////////////////////////////////////////////////////////////////////////////

    public int writeBufferCount() {
        return getConfig().writerSettings().getWriter().writeBufferCount() + getConfig().writerSettings().getBufferedWriter().writeBufferCount();
    }

    /**
     * Stores all elements of the list. A {@code null} or empty list is ignored (no write, no callback call); everything
     * else is {@link #saveList(List, String, AsyncOperationCallback)}: the elements are grouped by class and every
     * class is handed to the writer of that class, in the order of the first occurrence of the class in the list
     * (MOR-192). Before, the writer of the first element got the whole list, so that a list that mixed a class with
     * {@code @WriteBuffer} and one without was written (or queued) entirely by the writer of its first element.
     * <p>
     * What this means for the caller:
     * <ul>
     * <li>every class is an own call of its writer. With a callback there is one {@code onOperationSucceeded} or
     * {@code onOperationError} per class, not one for the whole list; a class with {@code @WriteBuffer} reports after
     * the flush, as before. What the params of the call carry is up to the reporter: the direct writer passes the
     * list of the class, the buffered writer nothing, and for an exception thrown in the calling thread
     * {@code saveList} itself calls {@code onOperationError} with the {@code Class} as the last argument and no
     * list.</li>
     * <li>without a callback, what a writer throws reaches the caller unchanged and the classes after the failing one
     * are not written.</li>
     * <li>with a callback nothing is thrown: the direct writer runs on its executor and reports the error to
     * {@code onOperationError} (as before), what a writer throws in the calling thread is reported the same way
     * (before, it was thrown), and the classes after the failing one are still written (before, the one writer call
     * ended with the first error).</li>
     * </ul>
     * Null elements are not supported.
     *
     * @param lst            the entities to store
     * @param collectionName the collection to store into ({@code null}: the collection of each class)
     * @param callback       optional callback ({@code null}: the direct writer writes in the calling thread)
     */
    public <T> void store(List<T> lst, String collectionName, AsyncOperationCallback<T> callback) {
        if (lst == null || lst.isEmpty()) {
            return;
        }

        saveList(lst, collectionName, callback);
    }

    /**
     * adds the collation defined by the locale of an {@link Index} annotation to the options of
     * every index the annotation declares. Returns the options unchanged if no locale is set.
     */
    private static Map<String, Object> withCollation(Map<String, Object> options, Index i) {
        if (i.locale().equals("")) {
            return options;
        }

        Map<String, Object> collation = new LinkedHashMap<>();
        collation.put("locale", i.locale());
        collation.put("caseLevel", i.caseLevel());
        collation.put("caseFirst", i.caseFirst().mongoText);
        collation.put("strength", i.strength().mongoValue);
        collation.put("numericOrdering", i.numericOrdering());
        collation.put("alternate", i.alternate().mongoText);
        collation.put("maxVariable", i.maxVariable().mongoText);
        collation.put("backwards", i.backwards());
        Map<String, Object> ret = options == null ? new LinkedHashMap<>() : new LinkedHashMap<>(options);
        ret.put("collation", collation);
        return ret;
    }

    public List<Map<String, Object >> createIndexKeyMapFrom(String[] fldStr) {
        if (fldStr.length == 0) {
            return null;
        }
        List<Map<String, Object >> lst = new ArrayList<>();

        for (String f : fldStr) {
            Map<String, Object> m = new LinkedHashMap<>();

            for (String idx : f.split(",")) {
                if (idx.contains(":")) {
                    String[] i = idx.split(":");
                    String value = i[1].replaceAll(" ", "");
                    String key = i[0].replaceAll(" ", "");

                    if (value.matches("^['\"].*['\"]$") || value.equals("2d")) {
                        m.put(key, value);
                    } else {
                        try {
                            int v = Integer.parseInt(value);
                            m.put(key, v);
                        } catch (NumberFormatException e) {
                            try {
                                long l = Long.parseLong(value);
                                m.put(key, l);
                            } catch (NumberFormatException ex) {
                                try {
                                    double d = Double.parseDouble(value);
                                    m.put(key, d);
                                } catch (NumberFormatException e1) {
                                    if (value.equalsIgnoreCase("true") || value.equalsIgnoreCase("false")) {
                                        m.put(key, Boolean.parseBoolean(value));
                                    } else {
                                        m.put(key, value);
                                    }
                                }
                            }
                        }
                    }
                } else {
                    idx = idx.replaceAll(" ", "");

                    if (idx.startsWith("-")) {
                        m.put(idx.substring(1), -1);
                    } else {
                        idx = idx.replaceAll("^\\+", "").replaceAll(" ", "");
                        m.put(idx, 1);
                    }
                }
            }

            lst.add(m);
        }
        return lst;
    }

    public String getDatabase() {
        if (getConfig() == null) {
            return null;
        }

        return getConfig().connectionSettings().getDatabase();
    }

    public void ensureIndex(Class<?> cls, String... fldStr) {
        ensureIndex(cls, null, fldStr);
    }

    public void ensureIndex(Class<?> cls, @SuppressWarnings("rawtypes") Enum... fldStr) {
        ensureIndex(cls, null, fldStr);
    }

    public <T> void insertList(@SuppressWarnings("rawtypes") List lst, String collection, AsyncOperationCallback<T> callback) {
        Map < Class<?>, MorphiumWriter> writers = new HashMap<>();
        Map < Class<?>, List<Object >> values = new HashMap<>();
        RecordEntityGuard.checkWrite(this, lst);

        for (Object o : lst) {
            writers.putIfAbsent(o.getClass(), getWriterForClass(o.getClass()));
            values.putIfAbsent(o.getClass(), new ArrayList<>());
            values.get(o.getClass()).add(o);
        }
        for (@SuppressWarnings("rawtypes") Class cls : writers.keySet()) {
            try {
                writers.get(cls).insert((List<T>) values.get(cls), collection, callback);
            } catch (Exception e) {
                // log.error("Write failed for " + cls.getName() + " lst of size " +
                // values.get(cls).size(), e);
                throw MorphiumException.unchecked(e);
            }
        }
    }


    public Map<String, Integer> saveMaps(@SuppressWarnings("rawtypes") Class type, List<Map<String, Object >> lst) throws MorphiumDriverException {
        // GH-593: the maps are written as they are
        lst.forEach(m -> UpdateFieldGuards.rejectEncryptedDocument(getARHelper(), type, m, "saveMaps"));
        StoreMongoCommand store = null;

        try {
            var con = getDriver().getPrimaryConnection(null);
            store = new StoreMongoCommand(con).setColl(getMapper().getCollectionName(type)).setDb(getDatabase()).setDocuments(lst);
            store.execute();
            return null;
        } finally {
            if (store != null) {
                store.releaseConnection();
            }
        }
    }

    /**
     * directly writes data to Mongo, no Mapper used use with caution, as caches are
     * not updated
     * also no checks for validity of fields, no references, no auto-variables no
     * async writing!
     *
     * @param collection - name of colleciton to write to
     * @param lst - list of entries to write
     * @return statistics
     * @throws MorphiumDriverException
     */
    public Map<String, Integer> storeMaps(String collection, List<Map<String, Object >> lst) throws MorphiumDriverException {
        return saveMaps(collection, lst);
    }

    public Map<String, Integer> saveMaps(String collection, List<Map<String, Object >> lst) throws MorphiumDriverException {
        StoreMongoCommand store = null;

        try {
            MongoConnection primaryConnection = getDriver().getPrimaryConnection(null);
            store = new StoreMongoCommand(primaryConnection).setColl(collection).setDb(getDatabase()).setDocuments(lst);
            Map<String, Object> ret = store.execute();
            Map<String, Integer> res = new HashMap<>();
            res.put("stored", (Integer) ret.get("stored"));
            return res;
        } finally {
            if (store != null) {
                store.releaseConnection();
            }
        }
    }

    /**
     * directly writes data to Mongo, no Mapper used use with caution, as caches are
     * not updated
     * also no checks for validity of fields, no references, no auto-variables no
     * async writing!
     *
     * @param collection collection name
     * @param m data to write
     * @return statistics
     * @throws MorphiumDriverException
     */
    public Map<String, Integer> storeMap(String collection, Map<String, Object> m) throws MorphiumDriverException {
        return saveMap(collection, m);
    }

    public Map<String, Integer> saveMap(String collection, Map<String, Object> m) throws MorphiumDriverException {
        MongoConnection primaryConnection = getDriver().getPrimaryConnection(null);
        StoreMongoCommand settings = new StoreMongoCommand(primaryConnection).setDb(getDatabase()).setColl(collection).setDocuments(Arrays.asList(Doc.of(m)));

        try {
            Map<String, Integer> res = new HashMap<>();
            Map<String, Object> result = settings.execute();
            settings.releaseConnection();
            res.put("stored", (Integer) result.get("stored"));
            return res;
        } finally {
            if (settings != null)
                settings.releaseConnection();
        }
    }

    /**
     * directly writes data to Mongo, no Mapper used use with caution, as caches are
     * not updated
     * also no checks for validity of fields, no references, no auto-variables no
     * async writing!
     *
     * @param type - type, used to determine collection name
     * @param m - data to write
     * @return statistics
     * @throws MorphiumDriverException
     */
    public Map<String, Object> storeMap(@SuppressWarnings("rawtypes") Class type, Map<String, Object> m) throws MorphiumDriverException {
        UpdateFieldGuards.rejectEncryptedDocument(getARHelper(), type, m, "storeMap");
        MongoConnection primaryConnection = getDriver().getPrimaryConnection(null);
        StoreMongoCommand settings = new StoreMongoCommand(primaryConnection).setDb(getDatabase()).setColl(getMapper().getCollectionName(type)).setDocuments(Arrays.asList(m));

        try {
            WriteConcern wc = getWriteConcernForClass(type);

            if (wc != null) {
                settings.setWriteConcern(wc.asMap());
            }

            var ret = settings.execute();
            settings.releaseConnection();
            settings = null;
            return ret;
        } finally {
            if (settings != null) {
                settings.releaseConnection();
            }
        }
    }


    /**
     * Stores all elements of the list into the given collection. The elements are grouped by class and handed to the
     * writer of their class; the classes are written one after the other, in the order of their first occurrence in
     * the list.
     * <p>
     * Without a callback, what the writer throws ({@link VersionMismatchException}, the
     * {@link MorphiumDriverException} of a rejected write, what a listener throws) reaches the caller unchanged, as
     * on the store of a single entity, and the classes after the failing one are not written (MOR-190). With a
     * callback the error is reported to {@code onOperationError} and nothing is thrown.
     *
     * @param lst        the entities to store
     * @param collection the collection to store into ({@code null}: the collection of each class)
     * @param callback   optional callback ({@code null}: the direct writer writes in the calling thread)
     */
    public <T> void saveList(List<T> lst, String collection, AsyncOperationCallback<T> callback) {
        // before the split by class, and synchronously also with a callback
        RecordEntityGuard.checkWrite(this, lst);
        // insertion order: the classes are written in the order of their first occurrence in the list
        Map < Class<?>, MorphiumWriter> writers = new LinkedHashMap<>();
        Map < Class<?>, List<Object >> values = new LinkedHashMap<>();

        for (Object o : lst) {
            writers.putIfAbsent(o.getClass(), getWriterForClass(o.getClass()));
            values.putIfAbsent(o.getClass(), new ArrayList<>());
            values.get(o.getClass()).add(o);
        }
        for (@SuppressWarnings("rawtypes") Class cls : writers.keySet()) {
            try {
                writers.get(cls).store((List<T>) values.get(cls), collection, callback);
            } catch (RuntimeException e) {
                if (callback == null) {
                    // MOR-190: nobody else is told about the failure
                    throw e;
                }

                log.error("AWrite failed for " + cls.getName() + " lst of size " + values.get(cls).size(), e);
                callback.onOperationError(AsyncOperationType.WRITE, null, 0, e.getMessage(), e, null, cls);
            }
        }
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public <T> List<FailedStore<T>> storeList(List<T> lst, String collection, boolean continueOnError) {
        if (lst == null || lst.isEmpty()) {
            return List.of();
        }
        RecordEntityGuard.checkWrite(this, lst);
        // Group by writer class to handle mixed-type lists correctly
        Map<MorphiumWriter, List<T>> byWriter = new LinkedHashMap<>();
        for (T o : lst) {
            MorphiumWriter w = getWriterForClass(o.getClass());
            byWriter.computeIfAbsent(w, k -> new ArrayList<>()).add(o);
        }
        List<FailedStore<T>> allFailures = new ArrayList<>();
        for (Map.Entry<MorphiumWriter, List<T>> entry : byWriter.entrySet()) {
            allFailures.addAll(entry.getKey().storeList(entry.getValue(), collection, continueOnError));
        }
        return allFailures;
    }

    //////////////////////////////////////////////////////////////////////
    //////////////////////////////////////////////////
    //////////////////////////////
    /////////////// Statistics
    /////////
    /////
    ///
    public Map<String, Double> getStatistics() {
        return new Statistics(this);
    }

    public void resetStatistics() {
        Map<StatisticKeys, StatisticValue> s = new HashMap<>();

        for (StatisticKeys k : StatisticKeys.values()) {
            s.put(k, new StatisticValue());
        }

        stats = s;
    }

    public Map<StatisticKeys, StatisticValue> getStats() {
        return stats;
    }

    public List<ShutdownListener> getShutDownListeners() {
        return shutDownListeners;
    }

    public void addShutdownListener(ShutdownListener l) {
        shutDownListeners.add(0, l);
    }

    public void removeShutdownListener(ShutdownListener l) {
        shutDownListeners.remove(l);
    }

    /** true as soon as {@link #close()} was called on this instance */
    public boolean isClosed() {
        return closed;
    }

    @SuppressWarnings("CommentedOutCode")
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }

            closed = true;
        }

        List<RuntimeException> failures = new ArrayList<>();
        runShutdownStep("sequence generator cleanup", sequenceGenerators::clear, failures);

        for (ShutdownListener l : new ArrayList<>(shutDownListeners)) {
            try {
                l.onShutdown(this);
            } catch (RuntimeException e) {
                failures.add(new IllegalStateException("Shutdown listener failed: " + l, e));
            }
        }

        // before the async executor and the driver go away: the watches still use their connections
        runShutdownStep("async watch shutdown", this::stopAsyncWatches, failures);

        ThreadPoolExecutor executor = asyncOperationsThreadPool;
        if (executor != null) {
            // Use graceful shutdown instead of shutdownNow() to avoid interrupting
            // in-flight I/O operations which causes "operation was interrupted" errors.
            // Give operations a chance to complete before forcing shutdown.
            runShutdownStep("async executor shutdown", executor::shutdown, failures);
            boolean interrupted = false;
            try {
                // Wait for active tasks to complete - use reasonable timeout
                if (!executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    log.warn("Async operations did not complete in 5 seconds, forcing shutdown");
                    runShutdownStep("async executor forced shutdown", executor::shutdownNow, failures);
                    awaitExecutorTermination(executor, 2, failures);
                }
            } catch (InterruptedException e) {
                interrupted = true;
                failures.add(new IllegalStateException("Interrupted while awaiting async operations", e));
                runShutdownStep("async executor forced shutdown", executor::shutdownNow, failures);
                awaitExecutorTermination(executor, 2, failures);
            } catch (RuntimeException e) {
                failures.add(new IllegalStateException("Failed while awaiting async operations", e));
                runShutdownStep("async executor forced shutdown", executor::shutdownNow, failures);
                awaitExecutorTermination(executor, 2, failures);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        asyncOperationsThreadPool = null;

        MorphiumConfig shutdownConfig = config;
        if (shutdownConfig != null) {
            runShutdownStep("async writer cleanup", () -> {
                if (shutdownConfig.writerSettings().getAsyncWriter() != null) {
                    shutdownConfig.writerSettings().getAsyncWriter().close();
                }
            }, failures);
            runShutdownStep("buffered writer cleanup", () -> {
                if (shutdownConfig.writerSettings().getBufferedWriter() != null) {
                    shutdownConfig.writerSettings().getBufferedWriter().close();
                }
            }, failures);
            runShutdownStep("writer cleanup", () -> {
                if (shutdownConfig.writerSettings().getWriter() != null) {
                    shutdownConfig.writerSettings().getWriter().close();
                }
            }, failures);
        }

        runShutdownStep("driver cleanup", this::releaseDriver, failures);

        if (shutdownConfig != null) {
            runShutdownStep("cache reset", () -> {
                if (shutdownConfig.cacheSettings().getCache() != null) {
                    shutdownConfig.cacheSettings().getCache().resetCache();
                }
            }, failures);
            runShutdownStep("cache cleanup", () -> {
                if (shutdownConfig.cacheSettings().getCache() != null) {
                    shutdownConfig.cacheSettings().getCache().close();
                }
            }, failures);

            runShutdownStep("buffered writer reference cleanup",
                    () -> shutdownConfig.writerSettings().setBufferedWriter(null), failures);
            runShutdownStep("async writer reference cleanup",
                    () -> shutdownConfig.writerSettings().setAsyncWriter(null), failures);
            runShutdownStep("writer reference cleanup",
                    () -> shutdownConfig.writerSettings().setWriter(null), failures);
            runShutdownStep("configuration cleanup", () -> config = null, failures);
        }

        runShutdownStep("Morphium instance deregistration", () -> instances.remove(this), failures);

        if (!failures.isEmpty()) {
            IllegalStateException shutdownFailure = new IllegalStateException(
                    "Morphium shutdown completed with " + failures.size() + " failure(s)");
            for (RuntimeException failure : failures) {
                log.error("Morphium shutdown step failed", failure);
                shutdownFailure.addSuppressed(failure);
            }
            throw shutdownFailure;
        }
    }

    private void runShutdownStep(String step, Runnable cleanup, List<RuntimeException> failures) {
        try {
            cleanup.run();
        } catch (RuntimeException e) {
            failures.add(new IllegalStateException("Failed during " + step, e));
        }
    }

    private void awaitExecutorTermination(ThreadPoolExecutor executor, long seconds,
                                          List<RuntimeException> failures) {
        try {
            if (!executor.awaitTermination(seconds, java.util.concurrent.TimeUnit.SECONDS)) {
                log.warn("Some async operations may not have completed cleanly");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failures.add(new IllegalStateException("Interrupted while awaiting async operations", e));
        } catch (RuntimeException e) {
            failures.add(new IllegalStateException("Failed while awaiting async operations", e));
        }
    }

    /**
     * Releases the driver, honoring the shared-driver reference counts: a driver shared with other
     * live Morphium instances (sharedConnectionPool / inMemorySharedDatabases) is only closed and
     * unregistered by the last instance to let go. This is the driver-teardown step of
     * {@link #close()}, which {@link #setConfig(MorphiumConfig)} also runs when construction fails
     * after the driver was created - the caller then never gets a Morphium to close(), and without
     * this the driver's heartbeat/pool threads would leak for the life of the JVM (IM-951). Safe
     * to call twice: the driver reference is cleared, so the second call is a no-op.
     */
    private void releaseDriver() {
        if (morphiumDriver == null) {
            return;
        }

        leaveSharedJavaTimeRule();

        try {
            // Check if this is a shared InMemoryDriver (enabled via inMemorySharedDatabases OR sharedConnectionPool)
            if (morphiumDriver.getName().equals(InMemoryDriver.driverName) &&
                (getConfig().driverSettings().isInMemorySharedDatabases() || getConfig().driverSettings().isSharedConnectionPool())) {
                String dbName = getConfig().connectionSettings().getDatabase();
                java.util.concurrent.atomic.AtomicInteger refCount = inMemoryDriverRefCounts.get(dbName);
                if (refCount != null) {
                    int remaining = refCount.decrementAndGet();
                    log.info("Decremented InMemoryDriver ref count for database '{}' (driver hashcode: {}, remaining: {})",
                             dbName, System.identityHashCode(morphiumDriver), remaining);
                    // Only close the driver when the last Morphium instance releases it
                    if (remaining == 0) {
                        log.info("Last reference to InMemoryDriver for database '{}', closing driver", dbName);
                        try {
                            morphiumDriver.close();
                        } finally {
                            inMemoryDriversByDatabase.remove(dbName);
                            inMemoryDriverRefCounts.remove(dbName);
                        }
                    } else {
                        log.info("Skipping driver close, {} other Morphium instance(s) still using it", remaining);
                    }
                } else {
                    // Ref count not found, close anyway (shouldn't happen)
                    morphiumDriver.close();
                }
            } else if (sharedDriverKey != null) {
                // Shared connection pool driver
                java.util.concurrent.atomic.AtomicInteger refCount = sharedDriverRefCounts.get(sharedDriverKey);
                if (refCount != null) {
                    int remaining = refCount.decrementAndGet();
                    log.info("Decremented shared driver ref count for key '{}' (driver hashcode: {}, remaining: {})",
                             sharedDriverKeyShown, System.identityHashCode(morphiumDriver), remaining);
                    // Only close the driver when the last Morphium instance releases it
                    if (remaining == 0) {
                        log.info("Last reference to shared driver for key '{}', closing driver", sharedDriverKeyShown);
                        try {
                            morphiumDriver.close();
                        } finally {
                            sharedDriversByKey.remove(sharedDriverKey);
                            sharedDriverRefCounts.remove(sharedDriverKey);
                        }
                    } else {
                        log.info("Skipping driver close, {} other Morphium instance(s) still using it", remaining);
                    }
                } else {
                    // Ref count not found, close anyway (shouldn't happen)
                    morphiumDriver.close();
                }
            } else {
                // Non-shared driver, close normally
                morphiumDriver.close();
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to release Morphium driver", e);
        } finally {
            morphiumDriver = null;
        }
    }

    public String createCamelCase(String n) {
        return annotationHelper.createCamelCase(n, false);
    }

    ////////////////////////////////
    /////// MAP/REDUCE
    /////

    public <T> Map<String, Object> explainMapReduce(Class <? extends T > type, String map, String reduce, ExplainVerbosity verbose) throws MorphiumDriverException {
        MongoConnection readConnection = morphiumDriver.getReadConnection(getReadPreferenceForClass(type));

        MapReduceCommand mr = new MapReduceCommand(readConnection);

        try {
            mr.setDb(getDatabase()).setColl(getMapper().getCollectionName(type)).setMap(map).setReduce(reduce);
            return mr.explain(verbose);
        } finally {
            mr.releaseConnection();
        }
    }

    public <T> List<T> mapReduce(Class <? extends T > type, String map, String reduce) throws MorphiumDriverException {
        MongoConnection readConnection = morphiumDriver.getReadConnection(getReadPreferenceForClass(type));

        MapReduceCommand mr = null;

        try {
            mr = new MapReduceCommand(readConnection).setDb(getDatabase()).setColl(getMapper().getCollectionName(type)).setMap(map).setReduce(reduce);
            List<Map<String, Object >> result = mr.execute();
            List<T> ret = new ArrayList<>();

            for (Map<String, Object> o : result) {
                ret.add(getMapper().deserialize(type, (Map<String, Object>) o.get("value")));
            }
            return ret;
        } finally {
            if (mr != null) {
                mr.releaseConnection();
            } else {
                morphiumDriver.releaseConnection(readConnection);
            }
        }
    }

    /////////////////
    //// AGGREGATOR Support
    ///

    public <T, R> Aggregator<T, R> createAggregator(Class<? extends T > type, Class <? extends R > resultType) {
        Aggregator<T, R> aggregator = getDriver().createAggregator(this, type, resultType);
        return aggregator;
    }

    @SuppressWarnings("unchecked")
    public <T> T createLazyLoadedEntity(Class <? extends T > cls, Object id, String collectionName) {
        if (cls.isRecord()) {
            // the proxy is a subclass, and a record has none; also the proxy for a circle of references
            throw new ValueFreeRefusal(cls.getName() + ": a record cannot be lazy loaded (it is final); use lazyLoading=false");
        }

        try {
            Class<?> proxyClass = proxyClassCache.computeIfAbsent(cls, c ->
                    // Byte Buddy refuses to run on a JVM newer than it knows (Java 25 on 1.15.x
                    // threw for every proxy). With a fallback it emits Java 21 class files on an
                    // unknown VM instead, which every newer JVM loads - morphium's baseline is 21.
                    new ByteBuddy(ClassFileVersion.ofThisVm(ClassFileVersion.JAVA_V21))
                            .subclass(c)
                            .implement(Serializable.class, MorphiumProxyMarker.class)
                            .defineField(PROXY_HANDLER_FIELD, java.lang.reflect.InvocationHandler.class)
                            .method(ElementMatchers.any())
                            .intercept(InvocationHandlerAdapter.toField(PROXY_HANDLER_FIELD))
                            .make()
                            .load(c.getClassLoader(), ClassLoadingStrategy.Default.INJECTION)
                            .getLoaded()
            );
            Object proxy = proxyClass.getDeclaredConstructor().newInstance();
            java.lang.reflect.Field handlerField = proxyClass.getDeclaredField(PROXY_HANDLER_FIELD);
            handlerField.setAccessible(true);
            handlerField.set(proxy, new LazyDeReferencingProxy(this, cls, id, collectionName));
            return (T) proxy;
        } catch (Exception e) {
            throw new RuntimeException("Failed to create lazy-loading proxy for " + cls.getName(), e);
        }
    }

    public int getWriteBufferCount() {
        return getConfig().writerSettings().getBufferedWriter().writeBufferCount() + getConfig().writerSettings().getWriter().writeBufferCount() +
               getConfig().writerSettings().getAsyncWriter().writeBufferCount();
    }

    public int getBufferedWriterBufferCount() {
        return getConfig().writerSettings().getBufferedWriter().writeBufferCount();
    }

    public int getAsyncWriterBufferCount() {
        return getConfig().writerSettings().getAsyncWriter().writeBufferCount();
    }

    public int getWriterBufferCount() {
        return getConfig().writerSettings().getWriter().writeBufferCount();
    }

    public void disableAutoValuesForThread() {
        enableAutoValues.set(false);
    }

    public void enableAutoValuesForThread() {
        enableAutoValues.set(true);
    }

    public boolean isAutoValuesEnabledForThread() {
        if (getConfig() == null) return false;
        if (enableAutoValues == null) return getConfig().objectMappingSettings().isAutoValuesEnabled();

        return ((enableAutoValues.get() == null || enableAutoValues.get()) && getConfig().objectMappingSettings().isAutoValuesEnabled());
    }

    public void disableReadCacheForThread() {
        enableReadCache.set(false);
    }

    public void enableReadCacheForThread() {
        enableReadCache.set(true);
    }

    public boolean isReadCacheEnabledForThread() {
        if (enableReadCache == null) return getConfig().cacheSettings().isReadCacheEnabled();

        return (enableReadCache.get() == null || enableReadCache.get()) && getConfig().cacheSettings().isReadCacheEnabled();
    }

    public void disableWriteBufferForThread() {
        disableWriteBuffer.set(false);
    }

    public void enableWriteBufferForThread() {
        disableWriteBuffer.set(true);
    }

    public boolean isWriteBufferEnabledForThread() {
        return (disableWriteBuffer.get() == null || disableWriteBuffer.get()) && getConfig().cacheSettings().isBufferedWritesEnabled();
    }

    public void disableAsyncWritesForThread() {
        disableAsyncWrites.set(false);
    }

    public void enableAsyncWritesForThread() {
        disableAsyncWrites.set(true);
    }

    public boolean isAsyncWritesEnabledForThread() {
        return (disableAsyncWrites.get() == null || disableAsyncWrites.get()) && getConfig().cacheSettings().isAsyncWritesEnabled();
    }

    /**
     * Resets all per-thread overrides (autoValues, readCache, writeBuffer, asyncWrites)
     * back to their defaults (= follow global config).
     * <p>
     * Call this at the end of a request or task to prevent state leaking between
     * threads in a thread pool. This is especially important with virtual threads
     * where thread-local state is not automatically cleaned up.
     * <p>
     * <b>Future:</b> Once {@code java.lang.ScopedValue} (JEP 487) is finalized,
     * these thread-local overrides should be replaced with scoped values, which
     * provide automatic cleanup at scope exit and are inherently safe with
     * virtual threads.
     */
    public void resetThreadLocalOverrides() {
        enableAutoValues.remove();
        enableReadCache.remove();
        disableWriteBuffer.remove();
        disableAsyncWrites.remove();
        preTransactionWriteBufferState.remove();
    }

    public void queueTask(Runnable runnable) {
        ThreadPoolExecutor executor = asyncOperationsThreadPool;
        if (closed || executor == null || executor.isShutdown()) {
            throw new RejectedExecutionException("Morphium is closed; async task was not submitted");
        }

        executor.execute(runnable);
    }

    /** @return how many async operations could start right now, 0 after close() */
    public int getNumberOfAvailableThreads() {
        ThreadPoolExecutor executor = asyncOperationsThreadPool;
        return executor == null ? 0 : executor.getMaximumPoolSize() - executor.getActiveCount();
    }

    /** @return the number of running async operations, 0 after close() */
    public int getActiveThreads() {
        ThreadPoolExecutor executor = asyncOperationsThreadPool;
        return executor == null ? 0 : executor.getActiveCount();
    }

    public void startTransaction() {
        if (getDriver() != null && !getDriver().isReplicaSet()) {
            log.warn("Transactions require a replica set. Current MongoDB is standalone. "
                    + "Transaction will likely fail.");
        }
        // Save the current write-buffer state and disable buffering for this thread.
        // The BufferedMorphiumWriter flushes on a background thread that does NOT
        // participate in the transaction — buffered writes would bypass it entirely.
        preTransactionWriteBufferState.set(disableWriteBuffer.get());
        disableWriteBufferForThread();

        try {
            getDriver().startTransaction(false);
        } catch (de.caluga.morphium.driver.MorphiumDriverException e) {
            // no transaction was started (InMemory: the memory watermark)
            restorePreTransactionWriteBufferState();
            throw e;
        }
    }

    public MorphiumTransactionContext getTransaction() {
        return getDriver().getTransactionContext();
    }

    public void setTransaction(MorphiumTransactionContext ctx) {
        getDriver().setTransactionContext(ctx);
    }

    public void commitTransaction() {
        try {
            getDriver().commitTransaction();
        } finally {
            restorePreTransactionWriteBufferState();
        }
    }

    public void abortTransaction() {
        try {
            getDriver().abortTransaction();
        } finally {
            restorePreTransactionWriteBufferState();
        }
    }

    private void restorePreTransactionWriteBufferState() {
        Boolean previous = preTransactionWriteBufferState.get();
        preTransactionWriteBufferState.remove();
        if (previous == null) {
            disableWriteBuffer.remove();
        } else {
            disableWriteBuffer.set(previous);
        }
    }

    /**
     * Watches a collection on a thread of its own ({@code morphium-watch-<n>}, a daemon platform thread), so any number of watches run side by side and none of them occupies the
     * pool of the async operations. The watch ends when the listener returns {@code false} or when this instance is closed. The thread is not counted by {@link #getActiveThreads()}.
     * <p>
     * Every watch holds one connection of the driver for as long as it runs. The {@code SingleMongoConnectDriver} has only one, so it can serve one watch at a time: a further one
     * fails after five times {@code maxWaitTime} with an ERROR in the log.
     *
     * @throws RejectedExecutionException if this instance is closed
     */
    public <T> void watchAsync(String collectionName, boolean updateFull, ChangeStreamListener lst) {
        watchAsync(collectionName, updateFull, null, lst);
    }

    /** Like {@link #watchAsync(String, boolean, ChangeStreamListener)}, the server only sends the events that pass the pipeline. */
    public <T> void watchAsync(String collectionName, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        MorphiumConfig cfg = configForWatch();
        String db = cfg.connectionSettings().getDatabase();
        int maxWaitTime = cfg.connectionSettings().getMaxWaitTime();
        startAsyncWatch(db + "." + collectionName, w -> watchCollection(db, collectionName, maxWaitTime, updateFull, pipeline, lst, w));
    }

    /** Like {@link #watchAsync(String, boolean, ChangeStreamListener)} for the collection of an entity. */
    public <T> void watchAsync(Class<T> entity, boolean updateFull, ChangeStreamListener lst) {
        watchAsync(entity, updateFull, null, lst);
    }

    /** Like {@link #watchAsync(String, boolean, List, ChangeStreamListener)} for the collection of an entity. */
    public <T> void watchAsync(Class<T> entity, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        configForWatch();
        watchAsync(getMapper().getCollectionName(entity), updateFull, pipeline, lst);
    }

    private MorphiumConfig configForWatch() {
        MorphiumConfig cfg = config;

        if (closed || cfg == null) {
            throw new RejectedExecutionException("Morphium is closed; watch was not started");
        }

        return cfg;
    }

    private void startAsyncWatch(String namespace, java.util.function.Consumer<AsyncWatch> watchLoop) {
        AsyncWatch watch = new AsyncWatch();
        watch.thread = Thread.ofPlatform().name("morphium-watch-" + watchThreadNumber.incrementAndGet()).daemon(true).unstarted(() -> {
            try {
                watchLoop.accept(watch);
                log.debug("watch on {} finished", namespace);
            } catch (Exception e) {
                if (watch.stop.get()) {
                    log.debug("watch on {} ended while being stopped", namespace, e);
                } else {
                    // neither message nor stack trace here: both may quote document contents
                    log.error("watch on {} failed: {}, error code {}", namespace, e.getClass().getName(), errorCodeOf(e));
                    log.debug("watch on {} failed", namespace, e);
                }
            } finally {
                asyncWatches.remove(watch);
            }
        });

        synchronized (this) {
            configForWatch();
            asyncWatches.add(watch);
            watch.thread.start();
        }
    }

    private static Object errorCodeOf(Throwable t) {
        for (; t != null; t = t.getCause()) {
            if (t instanceof MorphiumDriverException e && e.getMongoCode() != null) {
                return e.getMongoCode();
            }
        }

        return null;
    }

    /**
     * Ends the async watches, first by their stop flag: a wire driver looks at it after every server reply, which comes within {@code maxWaitTime}. A watch that does not end
     * that way is interrupted and its connection closed. The InMemoryDriver waits on a condition, so its watches are interrupted right away.
     */
    private void stopAsyncWatches() {
        List<AsyncWatch> watches = new ArrayList<>(asyncWatches);

        for (AsyncWatch w : watches) {
            w.stop.set(true);
        }

        // close() called from a watch callback: that thread ends after the callback returned
        watches.removeIf(w -> w.thread == Thread.currentThread());

        if (watches.isEmpty()) {
            return;
        }

        boolean inMemory = morphiumDriver instanceof InMemoryDriver;

        if (inMemory) {
            watches.forEach(w -> w.thread.interrupt());
        }

        int maxWaitTime = config.connectionSettings().getMaxWaitTime();
        long limit = inMemory || maxWaitTime <= 0 ? WATCH_STOP_LIMIT_MS : Math.min(maxWaitTime + 500L, WATCH_STOP_LIMIT_MS);
        boolean interrupted = !joinWatches(watches, limit);
        watches.removeIf(w -> !w.thread.isAlive());

        for (AsyncWatch w : watches) {
            log.debug("{} did not stop in time, interrupting it and closing its connection", w.thread.getName());
            w.thread.interrupt();
            MongoConnection con = w.connection;

            // the InMemoryDriver is its own connection, closing that would close the driver
            if (con != null && !inMemory) {
                try {
                    con.close();
                } catch (Exception e) {
                    log.debug("closing the connection of {} failed", w.thread.getName(), e);
                }
            }
        }

        interrupted |= !joinWatches(watches, WATCH_FORCED_STOP_LIMIT_MS);

        for (AsyncWatch w : watches) {
            if (w.thread.isAlive()) {
                log.warn("watch thread {} is still running", w.thread.getName());
            }
        }

        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Waits for the watch threads, all of them within the one limit; false if the waiting thread was interrupted. */
    private static boolean joinWatches(List<AsyncWatch> watches, long limitMillis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(limitMillis);

        try {
            for (AsyncWatch w : watches) {
                long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());

                if (remaining > 0) {
                    w.thread.join(remaining);
                }
            }
        } catch (InterruptedException e) {
            return false;
        }

        return true;
    }

    private static final class AsyncWatch {
        private final AtomicBoolean stop = new AtomicBoolean();
        private Thread thread;
        private volatile MongoConnection connection;
    }

    public <T> void watch(Class<T> entity, boolean updateFull, ChangeStreamListener lst) {
        watch(getMapper().getCollectionName(entity), updateFull, null, lst);
    }

    public <T> void watch(Class<T> entity, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        watch(getMapper().getCollectionName(entity), updateFull, pipeline, lst);
    }

    public <T> void watch(String collectionName, boolean updateFull, ChangeStreamListener lst) {
        watch(collectionName, getConfig().connectionSettings().getMaxWaitTime(), updateFull, null, lst);
    }

    public <T> void watch(String collectionName, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        watch(collectionName, getConfig().connectionSettings().getMaxWaitTime(), updateFull, pipeline, lst);
    }

    public <T> void watch(String collectionName, int maxWaitTime, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        watchCollection(getConfig().connectionSettings().getDatabase(), collectionName, maxWaitTime, updateFull, pipeline, lst, null);
    }

    /** @param async the handle of the async watch this runs for, {@code null} on the caller's own thread */
    private void watchCollection(String db, String collectionName, int maxWaitTime, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst, AsyncWatch async) {
        WatchCommand settings = null;
        try {
            MongoConnection primaryConnection = getDriver().getPrimaryConnection(null);
            settings = new WatchCommand(primaryConnection).setDb(db).setColl(collectionName).setMaxTimeMS(maxWaitTime).setPipeline(pipeline)
            .setFullDocument(updateFull ? WatchCommand.FullDocumentEnum.updateLookup : WatchCommand.FullDocumentEnum.defaultValue).setCb(new DriverTailableIterationCallback() {
                boolean b = true;
                @Override
                public void incomingData(Map<String, Object> data, long dur) {
                    b = processEvent(lst, data);
                }
                @Override
                public boolean isContinued() {
                    return b && (async == null || !async.stop.get());
                }
            });

            if (async != null) {
                async.connection = primaryConnection;

                // waiting for the connection may have taken longer than this instance lives
                if (async.stop.get()) {
                    return;
                }
            }

            if (async != null && getDriver() instanceof PooledDriver) {
                // PooledDriver.watch() reads on a second connection which close() could not get hold of
                settings.watch();
            } else {
                getDriver().watch(settings);
            }
            // settings.releaseConnection();
        } finally {
            if (async != null) {
                async.connection = null;
            }

            if (settings != null) settings.releaseConnection();
        }
    }

    private boolean processEvent(ChangeStreamListener lst, Map<String, Object> doc) {
        Map<String, Object> obj = (Map<String, Object>) doc.get("fullDocument");
        doc.remove("fullDocument");
        Map<String, Object> before = (Map<String, Object>) doc.get("fullDocumentBeforeChange");
        doc.remove("fullDocumentBeforeChange");
        ChangeStreamEvent evt = getMapper().deserialize(ChangeStreamEvent.class, doc);
        evt.setFullDocument(obj);
        evt.setFullDocumentBeforeChange(before);
        return lst.incomingData(evt);
    }

    /**
     * Watches all collections of a database on a thread of its own, see {@link #watchAsync(String, boolean, ChangeStreamListener)}.
     *
     * @return the running flag of the watch: set it to {@code false} to stop the watch, which happens with the next server reply (within {@code maxWaitTime})
     * @throws RejectedExecutionException if this instance is closed
     */
    public <T> AtomicBoolean watchDbAsync(String dbName, boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        AtomicBoolean runningFlag = new AtomicBoolean(true);
        watchDbAsync(dbName, updateFull, pipeline, runningFlag, lst);
        return runningFlag;
    }

    /**
     * Like {@link #watchDbAsync(String, boolean, List, ChangeStreamListener)} for the configured database, with a running flag of the caller.
     *
     * @param runningFlag stops the watch when set to {@code false}, and is set to {@code false} when the listener ends the watch; {@code null} creates a new one
     * @return the running flag of the watch, the one passed in
     */
    public <T> AtomicBoolean watchDbAsync(boolean updateFull, AtomicBoolean runningFlag, ChangeStreamListener lst) {
        AtomicBoolean flag = runningFlag == null ? new AtomicBoolean(true) : runningFlag;
        watchDbAsync(configForWatch().connectionSettings().getDatabase(), updateFull, null, flag, lst);
        return flag;
    }

    /** Like {@link #watchDbAsync(String, boolean, List, ChangeStreamListener)} for the configured database. */
    public <T> AtomicBoolean watchDbAsync(boolean updateFull, List<Map<String, Object >> pipeline, ChangeStreamListener lst) {
        return watchDbAsync(configForWatch().connectionSettings().getDatabase(), updateFull, pipeline, lst);
    }

    private void watchDbAsync(String dbName, boolean updateFull, List<Map<String, Object >> pipeline, AtomicBoolean runningFlag, ChangeStreamListener lst) {
        int maxWaitTime = configForWatch().connectionSettings().getMaxWaitTime();
        startAsyncWatch(dbName, w -> watchDatabase(dbName, maxWaitTime, updateFull, pipeline, runningFlag, lst, w));
    }

    public <T> void watchDb(boolean updateFull, ChangeStreamListener lst) {
        watchDb(getConfig().connectionSettings().getDatabase(), updateFull, lst);
    }

    public <T> void watchDb(String dbName, boolean updateFull, ChangeStreamListener lst) {
        watchDb(dbName, getConfig().connectionSettings().getMaxWaitTime(), updateFull, null, new AtomicBoolean(true), lst);
    }

    public <T> void watchDb(String dbName, boolean updateFull, List<Map<String, Object >> pipeline, AtomicBoolean runningFlag, ChangeStreamListener lst) {
        watchDb(dbName, getConfig().connectionSettings().getMaxWaitTime(), updateFull, pipeline, runningFlag, lst);
    }

    public <T> void watchDb(String dbName, int maxWaitTime, boolean updateFull, List<Map<String, Object >> pipeline, AtomicBoolean runningFlag, ChangeStreamListener lst) {
        watchDatabase(dbName, maxWaitTime, updateFull, pipeline, runningFlag, lst, null);
    }

    private void watchDatabase(String dbName, int maxWaitTime, boolean updateFull, List<Map<String, Object >> pipeline, AtomicBoolean runningFlag, ChangeStreamListener lst,
                               AsyncWatch async) {
        WatchCommand cmd = null;
        try {
            MongoConnection con = getDriver().getPrimaryConnection(null);
            cmd = new WatchCommand(con).setDb(dbName).setMaxTimeMS(maxWaitTime).setFullDocument(updateFull ? WatchCommand.FullDocumentEnum.updateLookup : WatchCommand.FullDocumentEnum.defaultValue)
            .setPipeline(pipeline).setCb(new DriverTailableIterationCallback() {
                @Override
                public void incomingData(Map<String, Object> data, long dur) {
                    ChangeStreamEvent evt = getMapper().deserialize(ChangeStreamEvent.class, data);

                    if (!lst.incomingData(evt)) {
                        runningFlag.set(false);
                    }
                }
                @Override
                public boolean isContinued() {
                    return runningFlag.get() && (async == null || !async.stop.get());
                }
            });

            if (async != null) {
                async.connection = con;

                if (async.stop.get()) {
                    return;
                }
            }

            cmd.watch();
        } finally {
            if (async != null) {
                async.connection = null;
            }

            if (cmd != null) {
                cmd.releaseConnection();
            }
        }
    }

    public void reset() {
        MorphiumConfig cfg = getConfig();

        if (lst != null) {
            listeners.remove(lst);
        }

        close();
        setConfig(cfg);
        initializeAndConnect();
    }

    public List<IndexDescription> getMissingIndicesFor(Class<?> entity) throws MorphiumDriverException {
        return getMissingIndicesFor(entity, objectMapper.getCollectionName(entity));
    }

    @SuppressWarnings("ConstantConditions")
    public List<IndexDescription> getMissingIndicesFor(Class<?> entity, String collection) throws MorphiumDriverException {
        List<IndexDescription> missingIndexDef = new ArrayList<>();
        var fromMongo = getIndexesFromMongo(collection);
        var fromJava = getIndexesFromEntity(entity);

        for (IndexDescription idx : fromJava) {
            if (!fromMongo.contains(idx)) {
                missingIndexDef.add(idx);
            }
        }

        return missingIndexDef;
    }

    /**
     * run trhough classpath, find all Entities, check indices returns a list of
     * Entities, whos
     * indices are missing or different
     */
    public Map < Class<?>, List<IndexDescription >> checkIndices() {
        return checkIndices(null);
    }

    public Map < Class<?>, Map<String, Integer >> checkCapped() {
        Map < Class<?>, Map<String, Integer >> uncappedCollections = new HashMap<>();

        {
            List<String> cappedNames = ClassGraphCache.getClassesWithAnnotation(Capped.class.getName());

            for (String cn : cappedNames) {
                try {
                    if (cn.startsWith("sun.")) {
                        continue;
                    }

                    if (cn.startsWith("com.sun.")) {
                        continue;
                    }

                    if (cn.startsWith("org.assertj.")) {
                        continue;
                    }

                    if (cn.startsWith("javax.")) {
                        continue;
                    }

                    log.debug("Cap-Checking " + cn);
                    Class<?> entity = AnnotationAndReflectionHelper.classForName(cn);

                    if (annotationHelper.getAnnotationFromHierarchy(entity, Entity.class) == null) {
                        continue;
                    }

                    if (annotationHelper.isAnnotationPresentInHierarchy(entity, Capped.class)) {
                        if (!morphiumDriver.isCapped(getConfig().connectionSettings().getDatabase(), getMapper().getCollectionName(entity))) {
                            Capped capped = annotationHelper.getAnnotationFromClass(entity, Capped.class);
                            uncappedCollections.put(entity, UtilsMap.of("max", capped.maxEntries(), "size", capped.maxSize()));
                        }
                    }
                } catch (Exception e) {
                    if (isNoServer(e)) {
                        log.error("Cannot check capped collections: no primary available", e);
                        break;
                    }

                    log.error("error", e);
                }
            }
        }
        return uncappedCollections;
    }

    /** the driver found no server for an operation, so the next one will wait as long and fail as well (#587) */
    private static boolean isNoServer(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof PooledDriver.HostRemovedException || t instanceof PooledDriver.NoSuchHostException) {
                return true;
            }

            if (t instanceof MorphiumDriverException && t.getMessage() != null) {
                String m = t.getMessage().toLowerCase(java.util.Locale.ROOT);

                if (m.contains("no primary") || m.contains("not connected yet")) {
                    return true;
                }
            }
        }

        return false;
    }

    @SuppressWarnings("CommentedOutCode")
    public Map < Class<?>, List<IndexDescription >> checkIndices(ClassInfoList.ClassInfoFilter filter) {
        Map < Class<?>, List<IndexDescription >> missingIndicesByClass = new HashMap<>();

        try {
            ClassInfoList entityInfoList = ClassGraphCache.getClassInfoWithAnnotation(Entity.class.getName());

            if (filter != null) {
                entityInfoList = entityInfoList.filter(filter);
            }

            for (String cn : entityInfoList.getNames()) {
                try {
                    if (cn.startsWith("sun.")) {
                        continue;
                    }

                    if (cn.startsWith("com.sun.")) {
                        continue;
                    }

                    if (cn.startsWith("org.assertj.")) {
                        continue;
                    }

                    if (cn.startsWith("javax.")) {
                        continue;
                    }

                    // logger.info("Checking "+cn);
                    Class<?> entity = AnnotationAndReflectionHelper.classForName(cn);

                    if (annotationHelper.getAnnotationFromHierarchy(entity, Entity.class) == null) {
                        continue;
                    }

                    if (exists(getDatabase(), getMapper().getCollectionName(entity))) {
                        List<IndexDescription> missing = getMissingIndicesFor(entity);

                        if (missing != null && !missing.isEmpty()) {
                            missingIndicesByClass.put(entity, missing);
                        }
                    }
                    // Collection does not exist yet: indices will be created on first write
                    // (depending on IndexCheck/CappedCheck settings). No warning needed here.
                } catch (Throwable e) {
                    // Swallow most errors to keep startup lenient, but stop if there is no server to ask.
                    // Otherwise, startup can appear to "hang" for a very long time because each entity check
                    // waits for the server before failing (and there can be lots of entities).
                    if (isNoServer(e)) {
                        throw new MorphiumException("Cannot check indices: no primary available", e);
                    }

                    if (e.getMessage() == null || !e.getMessage().contains("Error: 26 - ns does not exist:")) {
                        log.error("Could not check indices for " + cn, e);
                    }
                }
            }
        } catch (Exception e) {
            log.error("error", e);
        }
        return missingIndicesByClass;
    }

    @Override
    public String toString() {
        return "Morphium: Driver " + getDriver().getName() + " - " + String.join(",", getConfig().clusterSettings().getHostSeed());
    }
}
