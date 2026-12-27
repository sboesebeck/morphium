package de.caluga.test.morphium;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.encryption.AESEncryptionProvider;
import de.caluga.morphium.encryption.DefaultEncryptionKeyProvider;
import de.caluga.morphium.messaging.jms.JMSConnectionFactory;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLContext;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GitHub #577: {@code reconnectToDb} and the JMS connection factory keep the settings that are not part of an export.
 */
@Tag("core")
public class ReconnectKeepsConfigTest {

    private static final String KEY = "1234567890123456";

    public static class MyKeyProvider extends DefaultEncryptionKeyProvider {
    }

    public static class MyValueProvider extends AESEncryptionProvider {
    }

    private static MorphiumConfig withEncryption(MorphiumConfig cfg) throws Exception {
        cfg.encryptionSettings().setEncryptionKeyProviderClass(MyKeyProvider.class)
           .setValueEncryptionProviderClass(MyValueProvider.class)
           .setCredentialsEncryptionKey(KEY).setCredentialsDecryptionKey(KEY);
        cfg.connectionSettings().setSslContext(SSLContext.getDefault());
        return cfg;
    }

    private static MorphiumConfig inMemoryWithEncryptedLogin() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("gh577_first");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        withEncryption(cfg);
        AESEncryptionProvider enc = new AESEncryptionProvider();
        enc.setEncryptionKey(KEY.getBytes(StandardCharsets.UTF_8));
        String secret = Base64.getEncoder().encodeToString(enc.encrypt("someone".getBytes(StandardCharsets.UTF_8)));
        cfg.authSettings().setMongoLogin(secret).setMongoPassword(secret);
        cfg.encryptionSettings().setCredentialsEncrypted(true);
        return cfg;
    }

    private static void assertKept(MorphiumConfig cfg) throws Exception {
        assertThat(cfg.encryptionSettings().getEncryptionKeyProviderClass()).isEqualTo(MyKeyProvider.class);
        assertThat(cfg.encryptionSettings().getValueEncryptionProviderClass()).isEqualTo(MyValueProvider.class);
        assertThat(cfg.encryptionSettings().getCredentialsEncryptionKey()).isEqualTo(KEY);
        assertThat(cfg.encryptionSettings().getCredentialsDecryptionKey()).isEqualTo(KEY);
        assertThat(cfg.connectionSettings().getSslContext()).isSameAs(SSLContext.getDefault());
    }

    @Test
    public void reconnectToDbKeepsProvidersKeysAndSslContext() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("gh577_first");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        withEncryption(cfg);

        try (Morphium m = new Morphium(cfg)) {
            m.reconnectToDb("gh577_second");

            assertThat(m.getConfig().connectionSettings().getDatabase()).isEqualTo("gh577_second");
            assertThat(cfg.connectionSettings().getDatabase()).isNotEqualTo("gh577_second");
            assertKept(m.getConfig());
            assertThat(m.getEncryptionKeyProvider()).isInstanceOf(MyKeyProvider.class);
            assertThat(m.getCache()).isNotNull();
        }
    }

    @Test
    public void reconnectToDbKeepsEncryptedCredentialsEncrypted() throws Exception {
        try (Morphium m = new Morphium(inMemoryWithEncryptedLogin())) {
            m.reconnectToDb("gh577_second");

            assertThat(m.getConfig().encryptionSettings().getCredentialsEncrypted()).isTrue();
            assertKept(m.getConfig());
        }
    }

    private static Morphium morphiumOf(Object jmsObject) throws Exception {
        Field f = jmsObject.getClass().getDeclaredField("morphium");
        f.setAccessible(true);
        return (Morphium) f.get(jmsObject);
    }

    @Test
    public void jmsConnectionsKeepTheSettingsAndTakeTheLoginAsPlainText() throws Exception {
        try (Morphium m = new Morphium(inMemoryWithEncryptedLogin())) {
            JMSConnectionFactory factory = new JMSConnectionFactory(m);

            for (Object jms : new Object[] {factory.createConnection("user", "secret"), factory.createContext("user", "secret"),
                                            factory.createContext("user", "secret", 1)}) {
                try (Morphium other = morphiumOf(jms)) {
                    assertKept(other.getConfig());
                    assertThat(other.getConfig().authSettings().getMongoLogin()).isEqualTo("user");
                    assertThat(other.getConfig().encryptionSettings().getCredentialsEncrypted()).isFalse();
                }
            }

            assertThat(m.getConfig().encryptionSettings().getCredentialsEncrypted()).isTrue();
        }
    }
}
