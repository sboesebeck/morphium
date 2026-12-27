package de.caluga.test.morphium;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.cache.MorphiumCacheImpl;
import de.caluga.morphium.config.Settings;
import de.caluga.morphium.driver.ReadPreference;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.encryption.DefaultEncryptionKeyProvider;
import de.caluga.morphium.messaging.MultiCollectionMessaging;
import de.caluga.morphium.writer.MorphiumWriterImpl;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GitHub #577: a copy carries the transient settings, except the live objects that belong to one Morphium instance.
 */
@Tag("core")
public class SettingsCopyTest {

    public static class MyKeyProvider extends DefaultEncryptionKeyProvider {
    }

    public static class MyValueProvider extends AESEncryptionProvider {
    }

    private static final List<String> NOT_COPIED = List.of("cacheSettings.cache", "writerSettings.writer",
            "writerSettings.bufferedWriter", "writerSettings.asyncWriter");

    private static ReadPreference taggedPreference() {
        ReadPreference rp = ReadPreference.secondary();
        rp.addTag("dc", "a");
        return rp;
    }

    /** A non default value for every transient field. */
    private static Map<String, Object> transientValues() throws Exception {
        return Map.ofEntries(
                               Map.entry("encryptionSettings.encryptionKeyProviderClass", MyKeyProvider.class),
                               Map.entry("encryptionSettings.valueEncryptionProviderClass", MyValueProvider.class),
                               Map.entry("encryptionSettings.credentialsEncryptionKey", "MARKER-ENCKEY-C"),
                               Map.entry("encryptionSettings.credentialsDecryptionKey", "MARKER-DECKEY-D"),
                               Map.entry("messagingSettings.messagingClass", MultiCollectionMessaging.class),
                               Map.entry("connectionSettings.sslContext", SSLContext.getDefault()),
                               Map.entry("driverSettings.defaultReadPreference", taggedPreference()),
                               Map.entry("cacheSettings.cache", new MorphiumCacheImpl()),
                               Map.entry("writerSettings.writer", new MorphiumWriterImpl()),
                               Map.entry("writerSettings.bufferedWriter", new MorphiumWriterImpl()),
                               Map.entry("writerSettings.asyncWriter", new MorphiumWriterImpl()));
    }

    private static Settings settingsOf(MorphiumConfig cfg, String key) throws Exception {
        return (Settings) MorphiumConfig.class.getMethod(key.split("\\.")[0]).invoke(cfg);
    }

    private static Field fieldOf(Settings s, String key) throws Exception {
        Field f = s.getClass().getDeclaredField(key.split("\\.")[1]);
        f.setAccessible(true);
        return f;
    }

    private static Object get(MorphiumConfig cfg, String key) throws Exception {
        Settings s = settingsOf(cfg, key);
        return fieldOf(s, key).get(s);
    }

    private static MorphiumConfig configured(Map<String, Object> values) throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();

        for (var e : values.entrySet()) {
            Settings s = settingsOf(cfg, e.getKey());
            Field f = fieldOf(s, e.getKey());
            f.set(s, e.getValue());

            if (e.getKey().endsWith(".defaultReadPreference")) {
                cfg.driverSettings().setDefaultReadPreference((ReadPreference) e.getValue());
            }
        }

        return cfg;
    }

    @Test
    public void createCopyCarriesTransientSettingsButNoLiveObjects() throws Exception {
        Map<String, Object> values = transientValues();
        MorphiumConfig cfg = configured(values);
        MorphiumConfig copy = cfg.createCopy();

        for (var e : values.entrySet()) {
            if (NOT_COPIED.contains(e.getKey())) {
                assertThat(get(copy, e.getKey())).as(e.getKey()).isNull();
            } else {
                assertThat(get(copy, e.getKey())).as(e.getKey()).isSameAs(e.getValue());
            }

            assertThat(get(cfg, e.getKey())).as("original %s", e.getKey()).isSameAs(e.getValue());
        }

        assertThat(copy.driverSettings().getDefaultReadPreference().getTagSet()).containsEntry("dc", "a");
    }

    @Test
    public void settingsCopyAndCopyWithBehaveTheSame() throws Exception {
        MorphiumConfig cfg = configured(transientValues());
        var copy = cfg.createCopyOf(cfg.encryptionSettings());
        assertThat(copy.getCredentialsEncryptionKey()).isEqualTo("MARKER-ENCKEY-C");
        assertThat(copy.getEncryptionKeyProviderClass()).isEqualTo(MyKeyProvider.class);
        // the getter of the copy creates its own writer
        assertThat(cfg.createCopyOf(cfg.writerSettings()).getWriter()).isNotSameAs(cfg.writerSettings().getWriter());
    }

    @Test
    public void everyTransientFieldHasARow() throws Exception {
        TreeSet<String> found = new TreeSet<>();
        MorphiumConfig cfg = new MorphiumConfig();

        for (Method m : MorphiumConfig.class.getMethods()) {
            if (m.getParameterCount() != 0 || !Settings.class.isAssignableFrom(m.getReturnType())) {
                continue;
            }

            for (Field f : m.invoke(cfg).getClass().getDeclaredFields()) {
                if (!Modifier.isStatic(f.getModifiers()) && f.isAnnotationPresent(Transient.class)) {
                    found.add(m.getName() + "." + f.getName());
                }
            }
        }

        assertThat(found).containsExactlyInAnyOrderElementsOf(transientValues().keySet());
    }

    @Test
    public void aMaskedCopyShowsNoKeyAndLeavesTheOriginal() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.encryptionSettings().setCredentialsEncryptionKey("MARKER-ENCKEY-C").setCredentialsDecryptionKey("MARKER-DECKEY-D");

        assertThat(cfg.toString() + cfg.toJson()).doesNotContain("MARKER-ENCKEY-C", "MARKER-DECKEY-D");
        assertThat(cfg.encryptionSettings().getCredentialsEncryptionKey()).isEqualTo("MARKER-ENCKEY-C");
    }
}
