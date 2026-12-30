package de.caluga.morphium;

import javax.net.ssl.SSLContext;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.Objects;

import de.caluga.morphium.config.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.json.JsonParseException;
import de.caluga.morphium.json.JsonParser;

import de.caluga.morphium.annotations.AdditionalData;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.driver.ReadPreferenceType;
import de.caluga.morphium.driver.wire.PooledDriver;

    /**
 * Stores the configuration for the MongoDBLayer.
 *
 * @author stephan
 */
@SuppressWarnings({"UnusedDeclaration", "UnusedReturnValue"})
@Embedded
public class MorphiumConfig {
    @AdditionalData(readOnly = false)
    private Map<String, Object> restoreData;


    @Transient
    private static Logger log = LoggerFactory.getLogger(MorphiumConfig.class);
    @Transient
    private MessagingSettings messagingSettings = new MessagingSettings();
    @Transient
    private CollectionCheckSettings collectionCheckSettings = new CollectionCheckSettings();
    @Transient
    private ConnectionSettings connectionSettings = new ConnectionSettings();
    @Transient
    private DriverSettings driverSettings = new DriverSettings();
    @Transient
    private EncryptionSettings encryptionSettings = new EncryptionSettings();
    @Transient
    private ObjectMappingSettings objectMappingSettings = new ObjectMappingSettings();
    @Transient
    private ThreadPoolSettings threadPoolSettings = new ThreadPoolSettings();
    @Transient
    private WriterSettings writerSettings = new WriterSettings();
    @Transient
    private CacheSettings cacheSettings = new CacheSettings();
    @Transient
    private AuthSettings authSettings = new AuthSettings();
    @Transient
    private ClusterSettings clusterSettings = new ClusterSettings();



    @Transient
    private List<Settings> settings = List.of(
            clusterSettings,
            authSettings,
            writerSettings,
            cacheSettings,
            threadPoolSettings,
            objectMappingSettings,
            driverSettings,
            connectionSettings,
            collectionCheckSettings,
            messagingSettings,
            encryptionSettings
                                      );

    private void rebuildSettingsList() {
        settings = List.of(
                                   clusterSettings,
                                   authSettings,
                                   writerSettings,
                                   threadPoolSettings,
                                   objectMappingSettings,
                                   driverSettings,
                                   connectionSettings,
                                   cacheSettings,
                                   collectionCheckSettings,
                                   messagingSettings,
                                   encryptionSettings
                   );
    }


    public MessagingSettings messagingSettings() {
        return messagingSettings;
    }
    public CollectionCheckSettings collectionCheckSettings() {
        return collectionCheckSettings;
    }
    public EncryptionSettings encryptionSettings() {
        return encryptionSettings;
    }
    public ObjectMappingSettings objectMappingSettings() {
        return objectMappingSettings;
    }
    public ThreadPoolSettings threadPoolSettings() {
        return threadPoolSettings;
    }
    public WriterSettings writerSettings() {
        return writerSettings;
    }
    public CacheSettings cacheSettings() {
        return cacheSettings;
    }
    public ConnectionSettings connectionSettings() {
        return connectionSettings;
    }
    public DriverSettings driverSettings() {
        return driverSettings;
    }
    public AuthSettings authSettings() {return authSettings;}
    public ClusterSettings clusterSettings() {return clusterSettings;}

    public MorphiumConfig(final Properties prop) {
        this(null, prop);
    }

    public MorphiumConfig(String prefix, final Properties prop) {
        this(prefix, prop::get);
    }

    public MorphiumConfig(String prefix, MorphiumConfigResolver resolver) {
        AnnotationAndReflectionHelper an = new AnnotationAndReflectionHelper(true); // settings always convert camel

        if (prefix != null && !prefix.isEmpty()) {
            prefix += ".";
        } else {
            prefix = "";
        }

        for (var settingObject : settings) {
            // log.info("======> Settings {} <======", settingObject.getClass().getName());
            // case
            List<Field> flds = an.getAllFields(settingObject.getClass());

            for (Field f : flds) {
                String fName = prefix + f.getName();
                Object setting = resolver.resolveSetting(fName);
                // log.info("fname {} = {}", fName, setting);

                if (setting == null) {
                    //check camelcase
                    fName = prefix + an.convertCamelCase(f.getName());
                    setting = resolver.resolveSetting(fName);
                    // log.info("  camel {} = {}", fName, setting);

                    if (setting == null) {
                        fName = prefix + an.createCamelCase(f.getName(), false);
                        setting = resolver.resolveSetting(fName);
                        // log.info("  decamel {} = {}", fName, setting);

                        if (setting == null) {
                            // log.debug("Setting {} is null - continuing", f.getName());
                            continue;
                        }
                    }
                }

                f.setAccessible(true);
                // log.info("Setting {} in class {} to value {}", f.getName(), settingObject.getClass().getName(), setting);

                try {
                    if (f.getType().isEnum()) {
                        @SuppressWarnings("unchecked")
                        Enum value = Enum.valueOf((Class <? extends Enum > ) f.getType(), (String) setting);
                        f.set(settingObject, value);
                    } else if (f.getType().equals(int.class) || f.getType().equals(Integer.class)) {
                        f.set(settingObject, Integer.parseInt((String) setting));
                    } else if (f.getType().equals(long.class) || f.getType().equals(Long.class)) {
                        f.set(settingObject, Long.parseLong((String) setting));
                    } else if (f.getType().equals(String.class)) {
                        f.set(settingObject, setting);
                    } else if (f.getType().equals(Class.class)) {
                        f.set(settingObject, classSetting(fName, f, setting));
                    } else if (f.getType().equals(boolean.class) || f.getType().equals(Boolean.class)) {
                        f.set(settingObject, setting.equals("true"));
                    } else if (List.class.isAssignableFrom(f.getType())) {
                        f.set(settingObject, listEntries((String) setting));
                    } else if (f.getType().isInstance(setting)) {
                        f.set(settingObject, setting);
                    } else {
                        // not the value: it can be a secret
                        throw new IllegalArgumentException("Setting " + fName + " expects an instance of " + f.getType().getName()
                            + ", got " + setting.getClass().getName());
                    }
                } catch (IllegalAccessException e) {
                    throw new MorphiumException(e);
                }
            }
        }

        if (!clusterSettings.hostSeedIsSet()) {
            String lst = (String) resolver.resolveSetting(prefix + "hosts");

            if (lst != null) {
                for (String s : listEntries(lst)) {
                    clusterSettings.addHostToSeed(s);
                }
            }
        }

        if (resolver.resolveSetting(prefix + "driver_class") != null || resolver.resolveSetting(prefix + "driverClass") != null) {
            String n = prefix + "driver_name";

            if (resolver.resolveSetting(prefix + "driverName") != null) {
                n = prefix + "driverName";
            }

            if (resolver.resolveSetting(n) != null) {
                log.warn("not using driver_class - drivername is set {}", resolver.resolveSetting(n));
                driverSettings.setDriverName((String)resolver.resolveSetting(n));
            } else {
                var s = resolver.resolveSetting(prefix + "driver_class");

                if (s == null) {
                    s = resolver.resolveSetting(prefix + "driverClass");
                }

                try {
                    driverSettings.setDriverName(driverNameOf(AnnotationAndReflectionHelper.classForName((String)s)));
                } catch (Exception e) {
                    log.error("Cannot set driver class {} - using default driver {} instead!", s, PooledDriver.driverName, e);
                    driverSettings.setDriverName(PooledDriver.driverName);
                }
            }
        }
        rebuildSettingsList();
    }


    /**
     * The entries of a list setting: {@code a, b} or {@code [a, b]}. Blank entries are dropped, so {@code []} and an empty value are an empty list.
     */
    private static List<String> listEntries(String value) {
        List<String> ret = new ArrayList<>();

        for (String entry : value.replaceAll("[\\[\\]]", "").split(",")) {
            if (!entry.isBlank()) {
                ret.add(entry.trim());
            }
        }

        return ret;
    }

    /**
     * The value of a setting of type {@link Class}: a class object or the name of a class, which has to be of the type
     * the field is declared with.
     */
    private static Class<?> classSetting(String key, Field field, Object setting) {
        Type bound = ((ParameterizedType) field.getGenericType()).getActualTypeArguments()[0];

        if (bound instanceof WildcardType wildcard) {
            bound = wildcard.getUpperBounds()[0];
        }

        Class<?> expected = (Class<?>) (bound instanceof ParameterizedType p ? p.getRawType() : bound);
        Class<?> cls;

        if (setting instanceof Class<?> c) {
            cls = c;
        } else if (setting instanceof String name) {
            try {
                cls = AnnotationAndReflectionHelper.classForName(name.trim());
            } catch (ClassNotFoundException e) {
                throw new IllegalArgumentException("Setting " + key + ": class not found: " + name, e);
            }
        } else {
            throw new IllegalArgumentException("Setting " + key + " expects a class or a class name, got " + setting.getClass().getName());
        }

        if (!expected.isAssignableFrom(cls)) {
            throw new IllegalArgumentException("Setting " + key + ": " + cls.getName() + " is not a " + expected.getName());
        }

        return cls;
    }

    public MorphiumConfig() {
        this("test", 10, 60000, 10000);
    }

    public MorphiumConfig(String db, int maxConnections, int globalCacheValidTime, int housekeepingTimeout) {
        connectionSettings.setDatabase(db);
        connectionSettings.setMaxConnections(maxConnections);
        cacheSettings.setGlobalCacheValidTime(globalCacheValidTime);
        cacheSettings.setHousekeepingTimeout(housekeepingTimeout);
        rebuildSettingsList();
    }

    public static List<String> getPropertyNames(String prefix) {
        @SuppressWarnings("unchecked")
        List<String> flds = new AnnotationAndReflectionHelper(true).getFields(MorphiumConfig.class);
        List<String> ret = new ArrayList<>();

        for (String f : flds) {
            ret.add(prefix + "." + f);
        }

        return ret;
    }

    @SuppressWarnings("CastCanBeRemovedNarrowingVariableType")
    /**
     * Reads a configuration from a JSON object, as {@link #toJson()} writes it.
     *
     * @throws JsonParseException if the text is no JSON or no JSON object. The exception holds the position, never the text.
     */
    public static MorphiumConfig createFromJson(String json)
    throws NoSuchFieldException, ClassNotFoundException, IllegalAccessException, InstantiationException, JsonParseException, NoSuchMethodException, InvocationTargetException {
        Object parsed;

        try {
            parsed = JsonParser.parse(json);
        } catch (JsonParseException e) {
            // its message has the position, not the text: the configuration holds passwords
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Could not parse the configuration JSON: " + e.getClass().getSimpleName());
        }

        if (!(parsed instanceof Map)) {
            throw new JsonParseException("The configuration must be a JSON object, unexpected value", 0);
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> obj = (Map<String, Object>) parsed;
        Properties p = new Properties();

        for (var e : obj.entrySet()) {
            if (e.getValue() != null) {
                if (e.getValue() instanceof List) {
                    List<?> list = (List<?>) e.getValue();
                    p.put(e.getKey(), list.stream()
                        .map(Object::toString)
                        .collect(java.util.stream.Collectors.joining(", ", "[", "]")));
                } else {
                    p.put(e.getKey(), e.getValue().toString());
                }
            }
        }

        MorphiumConfig cfg = fromProperties(p);

        if (log.isDebugEnabled()) {
            for (var e : obj.entrySet()) {
                log.debug("Adding {} = {}", e.getKey(), cfg.valueForLog(e.getKey(), e.getValue()));
            }
        }

        return cfg;
    }

    /**
     * The value of a configuration key as it may be logged. The key is matched against the settings fields in the
     * spellings the constructor reads (and with any prefix removed).
     */
    private Object valueForLog(String key, Object value) {
        if (value instanceof Map || value instanceof List<?> l && l.stream().anyMatch(v -> v instanceof Map || v instanceof List)) {
            return "(nested value not logged)";
        }

        String name = key.substring(key.lastIndexOf('.') + 1);
        AnnotationAndReflectionHelper an = new AnnotationAndReflectionHelper(true);
        for (Settings s : settings) {
            for (Field f : an.getAllFields(s.getClass())) {
                if (name.equals(f.getName()) || name.equals(an.convertCamelCase(f.getName())) || name.equals(an.createCamelCase(f.getName(), false))) {
                    Object shown = Secrets.redact(f, value);

                    if (shown != value) {
                        return shown;
                    }
                }
            }
        }

        return value;
    }

    /**
     * The name a driver class registers under: its {@code public static String driverName}, as every
     * bundled driver declares it, or else a static {@code getName()}. {@code getName()} is an instance
     * method on the bundled drivers, so it cannot be called without a driver instance.
     */
    private static String driverNameOf(Class<?> driverClass) throws ReflectiveOperationException {
        try {
            Field f = driverClass.getField("driverName");

            if (Modifier.isStatic(f.getModifiers()) && f.get(null) instanceof String name) {
                return name;
            }
        } catch (NoSuchFieldException ignored) {
            // fall through to a static getName()
        }

        Method m = driverClass.getMethod("getName");

        if (!Modifier.isStatic(m.getModifiers())) {
            throw new NoSuchMethodException(driverClass.getName() + " has neither a static driverName field nor a static getName()");
        }

        return (String) m.invoke(null);
    }

    public static MorphiumConfig fromProperties(String prefix, Properties p) {
        return new MorphiumConfig(prefix, p);
    }

    public static MorphiumConfig fromProperties(Properties p) {
        return new MorphiumConfig(p);
    }

    /**
     * use collectionCheckSettings
     */
    public boolean isAutoIndexAndCappedCreationOnWrite() {
        return collectionCheckSettings.getIndexCheck().equals(IndexCheck.CREATE_ON_WRITE_NEW_COL);
    }

    /**
     * use collectionCheckSettings
     */
    public MorphiumConfig setAutoIndexAndCappedCreationOnWrite(boolean autoIndexAndCappedCreationOnWrite) {
        if (autoIndexAndCappedCreationOnWrite) {
            collectionCheckSettings.setIndexCheck(IndexCheck.CREATE_ON_WRITE_NEW_COL);
            collectionCheckSettings.setCappedCheck(CappedCheck.CREATE_ON_WRITE_NEW_COL);
        } else {
            collectionCheckSettings.setIndexCheck(IndexCheck.NO_CHECK);
            collectionCheckSettings.setCappedCheck(CappedCheck.NO_CHECK);
        }

        return this;
    }

    /**
     * Authentication mechanism used when connecting to MongoDB.
     * <ul>
     *   <li>{@code null} or empty - username/password, chosen from the server's answer (default)</li>
     *   <li>{@code "SCRAM-SHA-1"} / {@code "SCRAM-SHA-256"} - exactly this mechanism, see
     *       {@link de.caluga.morphium.config.AuthSettings}</li>
     *   <li>{@code "MONGODB-X509"} – X.509 client-certificate authentication.
     *       Requires {@link #setUseSSL(boolean) useSSL=true} and a keystore containing
     *       the client certificate (configure via {@link #setSslContext(SSLContext)}).</li>
     * </ul>
     */
    public String getAuthMechanism() {
        return authSettings.getAuthMechanism();
    }

    public MorphiumConfig setAuthMechanism(String authMechanism) {
        authSettings.setAuthMechanism(authMechanism);
        return this;
    }

    /**
     * The last top-level delegate that is left in 7.0 (GitHub #172): it is not a pure delegation. It
     * throws a {@link RuntimeException} for an unknown type name (and a {@link NullPointerException}
     * for {@code null}), while {@link DriverSettings#setDefaultReadPreferenceType(String)} logs an
     * unknown name and keeps the previous read preference.
     *
     * @deprecated use {@link DriverSettings#setDefaultReadPreferenceType(String)} via {@code driverSettings()} instead.
     *             It is kept beyond 7.0: a caller whose type name comes from outside would silently lose the check with
     *             the successor.
     */
    @Deprecated(since = "6.3", forRemoval = false)
    public MorphiumConfig setDefaultReadPreferenceType(String stringDefaultReadPreference) {
        driverSettings.setDefaultReadPreferenceType(stringDefaultReadPreference);
        ReadPreferenceType readPreferenceType;

        try {
            readPreferenceType = ReadPreferenceType.valueOf(stringDefaultReadPreference.toUpperCase());
        } catch (IllegalArgumentException e) {
            readPreferenceType = null;
        }

        if (readPreferenceType == null) {
            throw new RuntimeException("Could not set defaultReadPreferenceByString " + stringDefaultReadPreference);
        }

        ReadPreference defaultReadPreference = new ReadPreference();
        defaultReadPreference.setType(readPreferenceType);
        driverSettings.setDefaultReadPreference(defaultReadPreference);
        return this;
    }

    /**
     * JSON representation of the settings for logs and support requests. Secrets are masked: a password is shown as
     * {@code ***}, the userinfo of {@code atlasUrl} is replaced. Because of that the result is not a complete
     * configuration: {@link #createFromJson(String)} would take {@code ***} as the password. Use {@link #toJson()}
     * to export a configuration that can be read back. The two credential encryption keys are not part of it.
     *
     * @return json string without secrets
     */
    @Override
    public String toString() {
        return toJson(true);
    }

    /**
     * JSON representation of the settings that {@link #createFromJson(String)} reads back.
     * <b>Contains the secrets (password, userinfo of {@code atlasUrl}) in clear text</b> - do not log it.
     * {@link #asProperties()} is the unmasked export as properties.
     * <p>
     * The keys of {@link EncryptionSettings} ({@code credentialsEncryptionKey}, {@code credentialsDecryptionKey}) are
     * <b>not</b> exported: a configuration with {@code credentialsEncrypted=true} needs them to be set again after it
     * has been read back. {@code messagingClass} is not exported either.
     *
     * @return json string including secrets
     */
    public String toJson() {
        return toJson(false);
    }

    private String toJson(boolean maskSecrets) {
        try {
            var om = new ObjectMapperImpl();
            om.getARHelper().enableConvertCamelCase();
            Map<String, Object> data = new LinkedHashMap<>();
            for (var s : settings) {
                data.putAll(om.serialize(maskSecrets ? Secrets.masked(s) : s));
            }

            // the provider classes are @Transient, the mapper does not see them
            Properties encryption = encryptionSettings.asProperties();

            for (String name : List.of("encryptionKeyProviderClass", "valueEncryptionProviderClass")) {
                if (encryption.containsKey(name)) {
                    data.put(om.getARHelper().convertCamelCase(name), encryption.get(name));
                }
            }
            return Utils.toJsonString(data);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * returns a property set only containing non-default values set. It is meant for export and contains the
     * secrets in clear text - do not log it.
     * <p>
     * The keys of {@link EncryptionSettings} ({@code credentialsEncryptionKey}, {@code credentialsDecryptionKey}) are
     * <b>not</b> exported: a configuration with {@code credentialsEncrypted=true} needs them to be set again after it
     * has been read back. {@code messagingClass} is not exported either. {@link #createCopy()} carries all of them.
     *
     * @return properties
     */
    public Properties asProperties() {
        return asProperties(null);
    }

    /**
     * As {@link #asProperties()}, but with masked secrets like {@link #toString()}: for showing the configuration, not for
     * reading it back.
     *
     * @return properties without secrets
     */
    public Properties asMaskedProperties() {
        Properties p = new Properties();

        for (Settings s : settings) {
            p.putAll(Secrets.masked(s).asProperties());
        }

        return p;
    }


    /**
     * A copy with its own settings objects. Unlike a round trip through {@link #asProperties()} it carries the
     * {@code @Transient} settings, by reference: keys, provider and messaging classes, {@code SSLContext} and the read
     * preference with its tags. Not copied are the live objects that belong to one {@code Morphium} instance: the cache
     * and the writers.
     *
     * @return the copy
     */
    public MorphiumConfig createCopy() {
        MorphiumConfig c = new MorphiumConfig();
        // deep-copy settings using reflection-based copy to avoid property round-trips
        c.messagingSettings = this.messagingSettings.copy();
        c.collectionCheckSettings = this.collectionCheckSettings.copy();
        c.connectionSettings = this.connectionSettings.copy();
        c.driverSettings = this.driverSettings.copy();
        c.encryptionSettings = this.encryptionSettings.copy();
        c.objectMappingSettings = this.objectMappingSettings.copy();
        c.threadPoolSettings = this.threadPoolSettings.copy();
        c.writerSettings = this.writerSettings.copy();
        c.cacheSettings = this.cacheSettings.copy();
        c.authSettings = this.authSettings.copy();
        c.clusterSettings = this.clusterSettings.copy();

        if (this.restoreData != null) {
            c.restoreData = new LinkedHashMap<>(this.restoreData);
        }

        // rebind list to copied instances
        c.rebuildSettingsList();
        return c;
    }


    /**
     * @param prefix prefix to use in property keys
     * @param effectiveConfig when true, use the current effective config, including
     *        overrides from Environment
     * @return the properties
     */
    @Deprecated
    public Properties asProperties(String prefix, boolean effectiveConfig) {
        return asProperties(prefix);
    }

    public Properties asProperties(String prefix, Settings setting) {
        Properties p = new Properties();
        p.putAll(setting.asProperties(prefix));
        return p;
    }

    @SuppressWarnings("unchecked")
    protected <T extends Settings> T getSettingByType(Class<?> cls) {
        for (var s : settings) {
            if (s.getClass().equals(cls)) return (T) s;
        }
        return null;
    }

    @SuppressWarnings("unchecked")
    public <T extends Settings> T createCopyOf(T setting) {
        return (T) setting.copy();
    }



    public Properties asProperties(String prefix) {
        // if (prefix == null) {
        //     prefix = "";
        // } else {
        //     prefix = prefix + ".";
        // }

        Properties p = new Properties();

        for (var setting : settings) {
            p.putAll(setting.asProperties(prefix));
        }

        // if (effectiveConfig) {
        //     Properties sysprop = System.getProperties();
        //
        //     for (Object sysk : sysprop.keySet()) {
        //         String k = (String) sysk;
        //         if (k.startsWith("morphium.")) {
        //             String value = sysprop.get(k).toString();
        //             k = k.substring(9);
        //             p.put(prefix + k, value);
        //         }
        //     }
        // }
        // }

        return p;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) return true;
        if (other == null) return false;
        if (getClass() != other.getClass()) return false;
        MorphiumConfig that = (MorphiumConfig) other;

        // Compare all setting objects (they have proper equals)
        for (var s : settings) {
            if (!Objects.equals(s, that.getSettingByType(s.getClass()))) return false;

        }
        // AdditionalData contents
        if (!Objects.equals(this.restoreData, that.restoreData)) return false;

        return true;
    }

    @Override
    public int hashCode() {
        int rd = 0;
        if (restoreData != null) rd = restoreData.hashCode();
        return Objects.hash(settings.toArray()) + rd;
    }

// public String getDefaultTags() {
//     driverSettings.settag
//     return defaultTags;
// }

// public MorphiumConfig addDefaultTag(String name, String value) {
//     if (defaultTags != null) {
//         defaultTags += ",";
//     } else {
//         defaultTags = "";
//     }

//     defaultTags += name + ":" + value;
//     return this;
// }

// public List<Map<String, String >> getDefaultTagSet() {
//     if (defaultTags == null) {
//         return null;
//     }
//     List<Map<String, String >> tagList = new ArrayList<>();

//     for (String t : defaultTags.split(",")) {
//         String[] tag = t.split(":");
//         tagList.add(UtilsMap.of(tag[0], tag[1]));
//     }
//     return tagList;
// }

    public int getCursorBatchSize() {
        return driverSettings.getCursorBatchSize();
    }

    public MorphiumConfig setCursorBatchSize(int cursorBatchSize) {
        driverSettings.setCursorBatchSize(cursorBatchSize);
        return this;
    }

    public SSLContext getSslContext() {
        return connectionSettings.getSslContext();
    }

    public void setSslContext(SSLContext sslContext) {
        connectionSettings.setSslContext(sslContext);
    }

    public boolean isUseSSL() {
        return connectionSettings.isUseSSL();
    }

    public void setUseSSL(boolean useSSL) {
        connectionSettings.setUseSSL(useSSL);
    }

    public boolean isSslInvalidHostNameAllowed() {
        return connectionSettings.isSslInvalidHostNameAllowed();
    }

    public void setSslInvalidHostNameAllowed(boolean sslInvalidHostNameAllowed) {
        connectionSettings.setSslInvalidHostNameAllowed(sslInvalidHostNameAllowed);
    }

    /**
     * Has no effect, apart from a warning at start for a value other than {@code STANDARD}.
     *
     * @param uuidRepresentation ignored
     * @since 3.12
     * @deprecated since 7.0. The setting has no effect and never had one: the drivers always write a UUID as binary
     *             subtype 4 (standard), and binary subtype 3 is always read as Java legacy. The option {@code uuidRepresentation}
     *             of a connection URI is not evaluated either. It stays so that existing configurations still start. No replacement,
     *             drop the call.
     */
    @Deprecated(since = "7.0", forRemoval = false)
    public void setUuidRepresentation(String uuidRepresentation) {
        driverSettings.setUuidRepresentation(uuidRepresentation);
    }

    public enum CompressionType {
        NONE(0), ZLIB(2), SNAPPY(1),
        /** needs the optional dependency com.github.luben:zstd-jni */
        ZSTD(3);
        CompressionType(int c) {
            this.code = c;
        }

        private int code;
        public int getCode() {
            return code;
        }

    }

    public Map<String, Object> getRestoreData() {
        return restoreData;
    }

    public void setRestoreData(Map<String, Object> restoreData) {
        this.restoreData = restoreData;
    }

}
