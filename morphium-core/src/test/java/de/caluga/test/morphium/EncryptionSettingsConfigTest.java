package de.caluga.test.morphium;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.encryption.DefaultEncryptionKeyProvider;
import de.caluga.morphium.messaging.MultiCollectionMessaging;
import de.caluga.morphium.messaging.SingleCollectionMessaging;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * GitHub #577: the encryption settings are read from properties, JSON and a resolver, and the provider classes and
 * {@code credentialsEncrypted} survive an export. The keys are never exported.
 */
@Tag("core")
public class EncryptionSettingsConfigTest {

    private static final String ENC_KEY = "MARKER-ENCKEY-C";
    private static final String DEC_KEY = "MARKER-DECKEY-D";

    public static class MyKeyProvider extends DefaultEncryptionKeyProvider {
    }

    public static class MyValueProvider extends AESEncryptionProvider {
    }

    /** field, the three spellings, value */
    private static final String[][] ROWS = {
        {"encryptionKeyProviderClass", "encryption_key_provider_class", "encryptionkeyproviderclass", MyKeyProvider.class.getName()},
        {"valueEncryptionProviderClass", "value_encryption_provider_class", "valueencryptionproviderclass", MyValueProvider.class.getName()},
        {"credentialsEncryptionKey", "credentials_encryption_key", "credentialsencryptionkey", ENC_KEY},
        {"credentialsDecryptionKey", "credentials_decryption_key", "credentialsdecryptionkey", DEC_KEY},
        {"credentialsEncrypted", "credentials_encrypted", "credentialsencrypted", "true"},
    };

    private static Object read(MorphiumConfig cfg, String field) {
        var e = cfg.encryptionSettings();
        return switch (field) {
            case "encryptionKeyProviderClass" -> e.getEncryptionKeyProviderClass().getName();
            case "valueEncryptionProviderClass" -> e.getValueEncryptionProviderClass().getName();
            case "credentialsEncryptionKey" -> e.getCredentialsEncryptionKey();
            case "credentialsDecryptionKey" -> e.getCredentialsDecryptionKey();
            case "credentialsEncrypted" -> String.valueOf(e.getCredentialsEncrypted());
            default -> throw new IllegalArgumentException(field);
        };
    }

    private static Properties props(String key, String value) {
        Properties p = new Properties();
        p.put(key, value);
        return p;
    }

    private static MorphiumConfig full() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.encryptionSettings().setEncryptionKeyProviderClass(MyKeyProvider.class)
           .setValueEncryptionProviderClass(MyValueProvider.class)
           .setCredentialsEncryptionKey(ENC_KEY).setCredentialsDecryptionKey(DEC_KEY).setCredentialsEncrypted(true);
        return cfg;
    }

    private static void assertExported(MorphiumConfig back) {
        assertThat(back.encryptionSettings().getEncryptionKeyProviderClass()).isEqualTo(MyKeyProvider.class);
        assertThat(back.encryptionSettings().getValueEncryptionProviderClass()).isEqualTo(MyValueProvider.class);
        assertThat(back.encryptionSettings().getCredentialsEncrypted()).isTrue();
        assertThat(back.encryptionSettings().getCredentialsEncryptionKey()).isNull();
        assertThat(back.encryptionSettings().getCredentialsDecryptionKey()).isNull();
    }

    @Test
    public void everyKeyIsReadInEverySpellingWithAndWithoutPrefix() {
        for (String[] row : ROWS) {
            for (int i = 0; i < 3; i++) {
                assertThat(read(MorphiumConfig.fromProperties(props(row[i], row[3])), row[0])).as(row[i]).isEqualTo(row[3]);
                assertThat(read(MorphiumConfig.fromProperties("app", props("app." + row[i], row[3])), row[0])).as("app." + row[i]).isEqualTo(row[3]);
                assertThat(read(MorphiumConfig.fromProperties("other", props("app." + row[i], row[3])), row[0]))
                .isEqualTo(read(new MorphiumConfig(), row[0]));
            }
        }
    }

    @Test
    public void aResolverMayReturnStringsOrClassObjects() {
        Map<String, Object> values = Map.of("encryption_key_provider_class", MyKeyProvider.class,
                                            "valueEncryptionProviderClass", MyValueProvider.class.getName(),
                                            "credentials_encryption_key", ENC_KEY);
        MorphiumConfig cfg = new MorphiumConfig(null, values::get);

        assertThat(cfg.encryptionSettings().getEncryptionKeyProviderClass()).isEqualTo(MyKeyProvider.class);
        assertThat(cfg.encryptionSettings().getValueEncryptionProviderClass()).isEqualTo(MyValueProvider.class);
        assertThat(cfg.encryptionSettings().getCredentialsEncryptionKey()).isEqualTo(ENC_KEY);
    }

    @Test
    public void messagingClassIsReadFromPropertiesAndExported() throws Exception {
        Properties p = props("messaging_class", MultiCollectionMessaging.class.getName());
        p.put("database", "x");
        MorphiumConfig cfg = MorphiumConfig.fromProperties(p);
        assertThat(cfg.messagingSettings().getMessagingClass()).isEqualTo(MultiCollectionMessaging.class);
        assertThat(MorphiumConfig.fromProperties(cfg.asProperties()).messagingSettings().getMessagingClass()).isEqualTo(MultiCollectionMessaging.class);
        assertThat(MorphiumConfig.fromProperties("app", cfg.asProperties("app")).messagingSettings().getMessagingClass()).isEqualTo(MultiCollectionMessaging.class);
        assertThat(MorphiumConfig.createFromJson(cfg.toJson()).messagingSettings().getMessagingClass()).isEqualTo(MultiCollectionMessaging.class);
        // the default is not named
        assertThat(new MorphiumConfig().messagingSettings().getMessagingClass()).isEqualTo(SingleCollectionMessaging.class);
        assertThat(new MorphiumConfig().asProperties().stringPropertyNames()).doesNotContain("messagingClass");
        assertThat(new MorphiumConfig().toJson()).doesNotContain("messaging_class");
    }

    @Test
    public void exportsKeepClassesAndFlagButNoKey() throws Exception {
        MorphiumConfig cfg = full();
        Properties p = cfg.asProperties();
        Properties prefixed = cfg.asProperties("app");
        String json = cfg.toJson();

        assertThat(p.toString() + prefixed + json + cfg.toString()).doesNotContain(ENC_KEY, DEC_KEY);
        assertThat(json).contains("\"encryption_key_provider_class\"", "\"value_encryption_provider_class\"", "\"credentials_encrypted\"");
        assertThat(p.stringPropertyNames()).contains("encryptionKeyProviderClass", "valueEncryptionProviderClass", "credentialsEncrypted")
        .doesNotContain("credentialsEncryptionKey", "credentialsDecryptionKey");
        assertExported(MorphiumConfig.fromProperties(p));
        assertExported(MorphiumConfig.fromProperties("app", prefixed));
        assertExported(MorphiumConfig.createFromJson(json));
    }

    @Test
    public void defaultsAreNotExported() {
        MorphiumConfig cfg = new MorphiumConfig();
        assertThat(cfg.asProperties().toString() + cfg.toJson())
        .doesNotContain("ProviderClass", "provider_class", "credentialsEncrypted", "credentials_encrypted\":true");
    }

    @Test
    public void aWrongClassStopsTheStartAndNamesKeyAndClass() {
        for (String key : List.of("encryption_key_provider_class", "valueEncryptionProviderClass", "messaging_class")) {
            for (String cls : List.of("no.such.Provider", String.class.getName())) {
                Properties p = props(key, cls);
                p.put("credentials_encryption_key", ENC_KEY);
                p.put("credentials_decryption_key", DEC_KEY);
                Throwable t = catchThrowable(() -> MorphiumConfig.fromProperties(p));

                assertThat(t).as("%s=%s", key, cls).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(key).hasMessageContaining(cls);
                assertThat(t.getMessage()).doesNotContain(ENC_KEY, DEC_KEY);
            }
        }

        assertThatThrownBy(() -> new MorphiumConfig(null, Map.<String, Object>of("encryptionKeyProviderClass", String.class)::get))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("encryptionKeyProviderClass").hasMessageContaining(String.class.getName());
        assertThatThrownBy(() -> new MorphiumConfig(null, Map.<String, Object>of("encryptionKeyProviderClass", 42)::get))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("encryptionKeyProviderClass");
    }

    @Test
    public void otherTransientSettingsTakeAnInstanceOfTheirTypeOnly() throws Exception {
        SSLContext ssl = SSLContext.getDefault();
        assertThat(new MorphiumConfig(null, Map.<String, Object>of("sslContext", ssl)::get).connectionSettings().getSslContext()).isSameAs(ssl);

        for (String key : List.of("sslContext", "cache", "writer", "buffered_writer", "asyncWriter", "default_read_preference")) {
            Throwable t = catchThrowable(() -> MorphiumConfig.fromProperties(props(key, "MARKER-VALUE")));
            assertThat(t).as(key).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(key).hasMessageContaining("expects");
            assertThat(t.getMessage()).doesNotContain("MARKER-VALUE");
        }
    }

    @Test
    public void createFromJsonDoesNotLogTheKeys() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(MorphiumConfig.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Level before = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        MorphiumConfig cfg;

        try {
            cfg = MorphiumConfig.createFromJson("{\"database\":\"x\",\"credentials_encryption_key\":\"" + ENC_KEY
                    + "\",\"app.credentialsDecryptionKey\":\"" + DEC_KEY + "\",\"credentialsdecryptionkey\":\"" + DEC_KEY + "\"}");
        } finally {
            logger.detachAppender(appender);
            logger.setLevel(before);
        }

        assertThat(cfg.encryptionSettings().getCredentialsEncryptionKey()).isEqualTo(ENC_KEY);
        assertThat(cfg.encryptionSettings().getCredentialsDecryptionKey()).isEqualTo(DEC_KEY);
        assertThat(appender.list).isNotEmpty();
        assertThat(appender.list.stream().map(ILoggingEvent::getFormattedMessage).reduce("", String::concat)).doesNotContain(ENC_KEY, DEC_KEY);
    }
}
