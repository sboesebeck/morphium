package de.caluga.test.morphium;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.config.Settings;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the property keys of a properties / JSON based {@link MorphiumConfig} (GitHub #172).
 * <p>
 * The keys are resolved from the <b>fields of the settings objects</b>, not from setters of
 * {@code MorphiumConfig}: for every field the constructor asks the resolver for the field name
 * ({@code maxConnections}), then for its snake case form ({@code max_connections}), then for the
 * all lower case form ({@code maxconnections}). The list below is the set of keys that worked in
 * 6.3, written out by hand on purpose: a key that gets lost (a renamed field, a settings object
 * that is no longer scanned) has to fail here and not go unnoticed in somebody's properties file.
 */
@Tag("core")
public class MorphiumConfigPropertyKeysTest {

    /** {@code <settings accessor of MorphiumConfig>.<field>} of every key that can be set from properties. */
    private static final List<String> KEYS = List.of(
            "clusterSettings.atlasUrl",
            "clusterSettings.heartbeatFrequency",
            "clusterSettings.replicaSetMonitoringTimeout",
            "clusterSettings.replicaset",
            "clusterSettings.hostSeed",
            "clusterSettings.requiredReplicaSetName",
            "authSettings.mongoLogin",
            "authSettings.mongoPassword",
            "authSettings.mongoAuthDb",
            "authSettings.authMechanism",
            "writerSettings.maximumRetriesBufferedWriter",
            "writerSettings.maximumRetriesWriter",
            "writerSettings.maximumRetriesAsyncWriter",
            "writerSettings.retryWaitTimeBufferedWriter",
            "writerSettings.retryWaitTimeWriter",
            "writerSettings.retryWaitTimeAsyncWriter",
            "writerSettings.writeBufferTime",
            "writerSettings.writeBufferTimeGranularity",
            "writerSettings.threadConnectionMultiplier",
            "threadPoolSettings.threadPoolAsyncOpCoreSize",
            "threadPoolSettings.threadPoolAsyncOpMaxSize",
            "threadPoolSettings.threadPoolAsyncOpKeepAliveTime",
            "driverSettings.compressionType",
            "driverSettings.uuidRepresentation",
            "driverSettings.retryReads",
            "driverSettings.retryWrites",
            "driverSettings.readTimeout",
            "driverSettings.localThreshold",
            "driverSettings.maxConnectionIdleTime",
            "driverSettings.maxConnectionLifeTime",
            "driverSettings.cursorBatchSize",
            "driverSettings.changeStreamBatchSize",
            "driverSettings.heartbeatFrequency",
            "driverSettings.idleSleepTime",
            "driverSettings.driverName",
            "driverSettings.appName",
            "driverSettings.defaultReadPreferenceType",
            "driverSettings.serverSelectionTimeout",
            "driverSettings.inMemorySharedDatabases",
            "driverSettings.inMemoryStoresEncodedForm",
            "driverSettings.sharedConnectionPool",
            "connectionSettings.maxWaitTime",
            "connectionSettings.defaultQueryTimeoutMS",
            "connectionSettings.connectionTimeout",
            "connectionSettings.heartbeatFrequency",
            "connectionSettings.maxConnections",
            "connectionSettings.minConnections",
            "connectionSettings.database",
            "connectionSettings.retriesOnNetworkError",
            "connectionSettings.sleepBetweenNetworkErrorRetries",
            "connectionSettings.changeStreamReRegistrationPause",
            "connectionSettings.useSSL",
            "connectionSettings.sslInvalidHostNameAllowed",
            "cacheSettings.globalCacheValidTime",
            "cacheSettings.writeCacheTimeout",
            "cacheSettings.readCacheEnabled",
            "cacheSettings.asyncWritesEnabled",
            "cacheSettings.bufferedWritesEnabled",
            "cacheSettings.housekeepingTimeout",
            "messagingSettings.messagingStatusInfoListenerName",
            "messagingSettings.messagingStatusInfoListenerEnabled",
            "messagingSettings.useChangeStream",
            "messagingSettings.messagingMultithreadded",
            "messagingSettings.messagingImplementation",
            "messagingSettings.messageQueueName",
            "messagingSettings.threadPoolMessagingCoreSize",
            "messagingSettings.threadPoolMessagingMaxSize",
            "messagingSettings.threadPoolMessagingKeepAliveTime",
            "messagingSettings.messagingWindowSize",
            "messagingSettings.messagingPollPause",
            "messagingSettings.messagingDefaultTtl",
            "messagingSettings.messagingFallbackPollInterval",
            "messagingSettings.senderId",
            "messagingSettings.autoAnswer",
            "messagingSettings.processMultiple",
            "messagingSettings.messagingRegistryEnabled",
            "messagingSettings.messagingRegistryCheckTopics",
            "messagingSettings.messagingRegistryCheckRecipients",
            "messagingSettings.messagingImplementationCheck",
            "messagingSettings.messagingRegistryUpdateInterval",
            "messagingSettings.messagingRegistryParticipantTimeout",
            "messagingSettings.messagingRegistryWaitForInitialSync",
            "messagingSettings.messagingDmCleanupOrphansOnStartup",
            "objectMappingSettings.checkForNew",
            "objectMappingSettings.autoValues",
            "objectMappingSettings.objectSerializationEnabled",
            "objectMappingSettings.javaSerializationMaxArrayLength",
            "objectMappingSettings.javaSerializationMaxDepth",
            "objectMappingSettings.camelCaseConversionEnabled",
            "objectMappingSettings.warnOnNoEntitySerialization",
            "objectMappingSettings.translateAggregationFieldNames",
            "objectMappingSettings.useBsonDateForJavaTime",
            "objectMappingSettings.useBsonDecimal128",
            "objectMappingSettings.enumType",
            "objectMappingSettings.translateUpdateFieldNames",
            "objectMappingSettings.strictEmbeddedNaming",
            "collectionCheckSettings.indexCheck",
            "collectionCheckSettings.cappedCheck",
            "encryptionSettings.credentialsEncrypted"
                                             );

    // ---- the three spellings of a key ------------------------------------------------------

    private static String snake(String field) {
        StringBuilder b = new StringBuilder();

        for (char c : field.toCharArray()) {
            if (Character.isUpperCase(c)) {
                b.append('_');
            }

            b.append(Character.toLowerCase(c));
        }

        return b.toString();
    }

    private static List<String> spellings(String field) {
        List<String> ret = new ArrayList<>();
        ret.add(field);

        if (!snake(field).equals(field)) {
            ret.add(snake(field));
        }

        if (!field.toLowerCase().equals(field)) {
            ret.add(field.toLowerCase());
        }

        return ret;
    }

    // ---- reflection on the settings objects ------------------------------------------------

    private static Settings settingsOf(MorphiumConfig cfg, String accessor) throws Exception {
        return (Settings) MorphiumConfig.class.getMethod(accessor).invoke(cfg);
    }

    private static Field fieldOf(String key) throws Exception {
        String[] k = key.split("\\.");
        Field f = settingsOf(new MorphiumConfig(), k[0]).getClass().getDeclaredField(k[1]);
        f.setAccessible(true);
        return f;
    }

    private static Object valueOf(MorphiumConfig cfg, String key) throws Exception {
        return fieldOf(key).get(settingsOf(cfg, key.split("\\.")[0]));
    }

    /** A value for the properties file that differs from the default of the field. */
    private static String propertyValue(String key) throws Exception {
        Field f = fieldOf(key);
        Class<?> t = f.getType();
        Object def = valueOf(new MorphiumConfig(), key);

        if (t.isEnum()) {
            Object[] constants = t.getEnumConstants();
            Object v = constants[constants.length - 1];
            return (v.equals(def) ? constants[0] : v).toString();
        }

        if (t == int.class || t == long.class) {
            return "4711";
        }

        if (t == boolean.class) {
            return String.valueOf(!((Boolean) def));
        }

        if (t == Boolean.class) {
            return String.valueOf(!Boolean.TRUE.equals(def));
        }

        if (List.class.isAssignableFrom(t)) {
            return "hosta:27017, hostb:27018";
        }

        if (key.endsWith(".defaultReadPreferenceType")) {
            return "SECONDARY";
        }

        return "value-of-" + f.getName();
    }

    /** What the field holds after {@link #propertyValue(String)} was read. */
    private static Object expected(String key) throws Exception {
        Field f = fieldOf(key);
        Class<?> t = f.getType();
        String v = propertyValue(key);

        if (t.isEnum()) {
            for (Object c : t.getEnumConstants()) {
                if (c.toString().equals(v)) {
                    return c;
                }
            }

            throw new IllegalStateException(v);
        }

        if (t == int.class) {
            return Integer.parseInt(v);
        }

        if (t == long.class) {
            return Long.parseLong(v);
        }

        if (t == boolean.class || t == Boolean.class) {
            return Boolean.parseBoolean(v);
        }

        if (List.class.isAssignableFrom(t)) {
            return List.of("hosta:27017", "hostb:27018");
        }

        return v;
    }

    private static Properties allKeys(String prefix) throws Exception {
        Properties p = new Properties();

        for (String key : KEYS) {
            p.put(prefix + key.split("\\.")[1], propertyValue(key));
        }

        return p;
    }

    private static void assertAllKeysSet(MorphiumConfig cfg, String how) throws Exception {
        for (String key : KEYS) {
            assertThat(valueOf(cfg, key)).as("%s: %s", how, key).isEqualTo(expected(key));
        }
    }

    // ---- tests -----------------------------------------------------------------------------

    @Test
    public void everyKeyIsReadInEverySpelling() throws Exception {
        int checked = 0;

        for (String key : KEYS) {
            String field = key.split("\\.")[1];
            // the defaults of a properties based config (the no-arg constructor sets some values of its own)
            Object untouched = valueOf(MorphiumConfig.fromProperties(new Properties()), key);
            assertThat(untouched).as("default of %s must differ from the test value", key).isNotEqualTo(expected(key));

            for (String spelling : spellings(field)) {
                Properties p = new Properties();
                p.put(spelling, propertyValue(key));
                assertThat(valueOf(MorphiumConfig.fromProperties(p), key)).as("key %s for %s", spelling, key).isEqualTo(expected(key));

                Properties prefixed = new Properties();
                prefixed.put("app." + spelling, propertyValue(key));
                assertThat(valueOf(MorphiumConfig.fromProperties("app", prefixed), key)).as("key app.%s for %s", spelling, key).isEqualTo(expected(key));
                // a key of another prefix is not ours
                assertThat(valueOf(MorphiumConfig.fromProperties("other", prefixed), key)).as("key app.%s read with prefix other", spelling)
                .isEqualTo(untouched);
                checked += 2;
            }
        }

        // 99 fields; every one has at least its own name as a key. The transient ones of EncryptionSettings are keys too, see EncryptionSettingsConfigTest
        assertThat(KEYS).hasSize(99);
        assertThat(checked).isGreaterThanOrEqualTo(2 * KEYS.size());
    }

    @Test
    public void theOddSpellingsStayAsTheyAre() throws Exception {
        // the snake case conversion splits at every upper case letter; these keys are in use
        for (String[] k : new String[][] {
                    {"use_s_s_l", "connectionSettings.useSSL"},
                    {"default_query_timeout_m_s", "connectionSettings.defaultQueryTimeoutMS"},
                    {"use_bson_decimal128", "objectMappingSettings.useBsonDecimal128"},
                    {"messaging_multithreadded", "messagingSettings.messagingMultithreadded"},
                }) {
            Properties p = new Properties();
            p.put(k[0], propertyValue(k[1]));
            assertThat(valueOf(MorphiumConfig.fromProperties(p), k[1])).as(k[0]).isEqualTo(expected(k[1]));
        }
    }

    @Test
    public void heartbeatFrequencyIsOneKeyForThreeSettings() {
        Properties p = new Properties();
        p.put("heartbeat_frequency", "4711");
        MorphiumConfig cfg = MorphiumConfig.fromProperties(p);

        assertThat(cfg.driverSettings().getHeartbeatFrequency()).isEqualTo(4711);
        assertThat(cfg.connectionSettings().getHeartbeatFrequency()).isEqualTo(4711);
        assertThat(cfg.clusterSettings().getHeartbeatFrequency()).isEqualTo(4711);
    }

    @Test
    public void hostsIsALegacyKeyForTheHostSeed() {
        Properties p = new Properties();
        p.put("hosts", "[hosta:27017, hostb:27018]");
        assertThat(MorphiumConfig.fromProperties(p).clusterSettings().getHostSeed()).containsExactly("hosta:27017", "hostb:27018");

        Properties prefixed = new Properties();
        prefixed.put("app.hosts", "hosta:27017,hostb:27018");
        assertThat(MorphiumConfig.fromProperties("app", prefixed).clusterSettings().getHostSeed()).containsExactly("hosta:27017", "hostb:27018");

        // hostSeed wins when both are given
        p.put("hostSeed", "hostc:27019");
        assertThat(MorphiumConfig.fromProperties(p).clusterSettings().getHostSeed()).containsExactly("hostc:27019");
    }

    @Test
    public void theReadPreferenceObjectFollowsItsKey() {
        Properties p = new Properties();
        p.put("default_read_preference_type", "SECONDARY_PREFERRED");
        MorphiumConfig cfg = MorphiumConfig.fromProperties(p);

        assertThat(cfg.driverSettings().getDefaultReadPreference().getType().name()).isEqualTo("SECONDARY_PREFERRED");
    }

    @Test
    public void asPropertiesRoundTripKeepsEveryKey() throws Exception {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(allKeys(""));
        assertAllKeysSet(cfg, "fromProperties");

        Properties dumped = cfg.asProperties();
        assertAllKeysSet(MorphiumConfig.fromProperties(dumped), "asProperties -> fromProperties");

        for (String key : KEYS) {
            assertThat(dumped.stringPropertyNames()).as("asProperties writes the field name as key").contains(key.split("\\.")[1]);
        }

        Properties prefixed = cfg.asProperties("app");
        assertThat(prefixed.stringPropertyNames()).allMatch(k -> k.startsWith("app."));
        assertAllKeysSet(MorphiumConfig.fromProperties("app", prefixed), "asProperties(app) -> fromProperties(app)");
    }

    @Test
    public void prefixedPropertiesAreReadInSnakeCaseToo() throws Exception {
        Properties p = new Properties();

        for (String key : KEYS) {
            p.put("app." + snake(key.split("\\.")[1]), propertyValue(key));
        }

        assertAllKeysSet(MorphiumConfig.fromProperties("app", p), "snake case with prefix");
    }

    @Test
    public void jsonRoundTripKeepsEveryKey() throws Exception {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(allKeys(""));
        String json = cfg.toJson();

        for (String key : KEYS) {
            assertThat(json).as("toJson writes the snake case key").contains("\"" + snake(key.split("\\.")[1]) + "\"");
        }

        assertAllKeysSet(MorphiumConfig.createFromJson(json), "toJson -> createFromJson");
    }

    @Test
    public void createCopyKeepsEveryKeyAndIsIndependent() throws Exception {
        MorphiumConfig cfg = MorphiumConfig.fromProperties(allKeys(""));
        MorphiumConfig copy = cfg.createCopy();

        assertAllKeysSet(copy, "createCopy");
        assertThat(copy).isEqualTo(cfg);
        assertThat(copy.hashCode()).isEqualTo(cfg.hashCode());

        copy.connectionSettings().setDatabase("another_db");
        copy.clusterSettings().addHostToSeed("hostc:27019");
        assertAllKeysSet(cfg, "original after the copy was changed");
    }

    @Test
    public void theKeyListIsComplete() throws Exception {
        TreeSet<String> found = new TreeSet<>();
        MorphiumConfig cfg = new MorphiumConfig();

        for (Method m : MorphiumConfig.class.getMethods()) {
            if (m.getParameterCount() != 0 || !Settings.class.isAssignableFrom(m.getReturnType())) {
                continue;
            }

            for (Field f : m.invoke(cfg).getClass().getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers()) || f.isAnnotationPresent(Transient.class)) {
                    continue;
                }

                found.add(m.getName() + "." + f.getName());
            }
        }

        // a new setting is a new key: add it to KEYS; a missing one is a key users lose
        assertThat(found).containsExactlyInAnyOrderElementsOf(KEYS);
    }
}
