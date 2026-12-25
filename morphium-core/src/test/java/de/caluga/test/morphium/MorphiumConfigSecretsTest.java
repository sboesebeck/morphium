package de.caluga.test.morphium;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.config.Secret;
import de.caluga.morphium.config.Secrets;
import de.caluga.morphium.config.Settings;
import org.json.simple.parser.JSONParser;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * GitHub #552: no secret in MorphiumConfig.toString() or in the log.
 */
public class MorphiumConfigSecretsTest {

    private static final String PWD = "MARKER-PASSWORD-A";
    private static final String URI_PWD = "MARKER-URIPWD-B";
    private static final String ENC_KEY = "MARKER-ENCKEY-C";
    private static final String DEC_KEY = "MARKER-DECKEY-D";
    private static final String ATLAS = "mongodb+srv://user:" + URI_PWD + "@cluster0.example.net/db";

    private static MorphiumConfig secretConfig() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.authSettings().setMongoLogin("someone").setMongoPassword(PWD);
        cfg.clusterSettings().setAtlasUrl(ATLAS);
        cfg.encryptionSettings().setCredentialsEncryptionKey(ENC_KEY).setCredentialsDecryptionKey(DEC_KEY);
        return cfg;
    }

    private static Map<?, ?> parse(String json) throws Exception {
        return (Map<?, ?>) new JSONParser().parse(json);
    }

    @Test
    public void toStringMasksEverySecret() throws Exception {
        String s = secretConfig().toString();

        assertThat(s).doesNotContain(PWD, URI_PWD, ENC_KEY, DEC_KEY, "user:");
        assertThat(parse(s).get("mongo_password")).isEqualTo("***");
        assertThat(parse(s).get("atlas_url")).isEqualTo("mongodb+srv://***@cluster0.example.net/db");
        assertThat(parse(s).get("mongo_login")).isEqualTo("someone");
    }

    @Test
    public void toStringDoesNotChangeTheConfig() {
        MorphiumConfig cfg = secretConfig();
        cfg.toString();

        assertThat(cfg.authSettings().getMongoPassword()).isEqualTo(PWD);
        assertThat(cfg.clusterSettings().getAtlasUrl()).isEqualTo(ATLAS);
    }

    @Test
    public void toJsonKeepsTheSecretsForTheRoundTrip() throws Exception {
        String json = secretConfig().toJson();
        assertThat(json).contains(PWD, URI_PWD);

        MorphiumConfig back = MorphiumConfig.createFromJson(json);
        assertThat(back.authSettings().getMongoPassword()).isEqualTo(PWD);
        assertThat(back.clusterSettings().getAtlasUrl()).isEqualTo(ATLAS);
    }

    @Test
    public void toJsonAndToStringDifferOnlyInTheSecrets() throws Exception {
        MorphiumConfig cfg = secretConfig();
        Map<Object, Object> masked = new java.util.HashMap<>(parse(cfg.toString()));
        Map<Object, Object> full = new java.util.HashMap<>(parse(cfg.toJson()));

        assertThat(masked.keySet()).isEqualTo(full.keySet());

        for (String k : new String[] {"mongo_password", "atlas_url"}) {
            masked.remove(k);
            full.remove(k);
        }

        assertThat(masked).isEqualTo(full);
    }

    @Test
    public void unsetSecretsStayUnset() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        assertThat(parse(cfg.toString()).get("mongo_password")).isNull();
        assertThat(cfg.toString()).doesNotContain("***");

        cfg.clusterSettings().setAtlasUrl("mongodb+srv://cluster0.example.net/db?retryWrites=true");
        assertThat(parse(cfg.toString()).get("atlas_url")).isEqualTo("mongodb+srv://cluster0.example.net/db?retryWrites=true");
    }

    @Test
    public void everySecretLookingSettingIsAnnotated() throws Exception {
        Pattern name = Pattern.compile("(?i)password|secret|passphrase|credential.*key|decryptionkey|encryptionkey");
        MorphiumConfig cfg = new MorphiumConfig();
        List<String> matching = new ArrayList<>();
        List<String> annotated = new ArrayList<>();
        List<Class<?>> classes = new ArrayList<>();

        for (Method m : MorphiumConfig.class.getMethods()) {
            if (m.getParameterCount() != 0 || !Settings.class.isAssignableFrom(m.getReturnType()) || Modifier.isStatic(m.getModifiers())) {
                continue;
            }

            Class<?> type = m.invoke(cfg).getClass();
            classes.add(type);

            for (Field f : type.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers())) {
                    continue;
                }

                // encryptionKeyProviderClass names the class that supplies keys, it holds no key
                if (f.getType() != Class.class && name.matcher(f.getName()).find()) {
                    matching.add(f.getName());
                }

                if (f.isAnnotationPresent(Secret.class)) {
                    annotated.add(f.getName());
                }
            }
        }

        assertThat(classes).as("settings accessors scanned").hasSize(11);
        assertThat(matching).containsExactlyInAnyOrder("mongoPassword", "credentialsEncryptionKey", "credentialsDecryptionKey");
        assertThat(annotated).containsExactlyInAnyOrder("mongoPassword", "credentialsEncryptionKey", "credentialsDecryptionKey", "atlasUrl");
        assertThat(de.caluga.morphium.config.ClusterSettings.class.getDeclaredField("atlasUrl").getAnnotation(Secret.class).uri()).isTrue();
    }

    @Test
    public void createFromJsonDoesNotLogSecrets() throws Exception {
        String json = "{\"mongo_password\":\"" + PWD + "\",\"atlasUrl\":\"" + ATLAS + "\",\"credentials_encryption_key\":\"" + ENC_KEY
                      + "\",\"credentialsDecryptionKey\":\"" + DEC_KEY + "\",\"nested\":{\"mongo_password\":\"" + PWD + "\"},\"database\":\"testdb\"}";
        List<ILoggingEvent> events = capture(MorphiumConfig.class.getName(), () -> MorphiumConfig.createFromJson(json));

        assertThat(events).isNotEmpty();
        assertThat(events).extracting(ILoggingEvent::getFormattedMessage)
        .noneMatch(m -> m.contains(PWD) || m.contains(URI_PWD) || m.contains(ENC_KEY) || m.contains(DEC_KEY));
        assertThat(events).noneMatch(e -> e.getLevel().isGreaterOrEqual(Level.INFO) && e.getFormattedMessage().startsWith("Adding "));
    }

    @Test
    public void aJsonParseErrorDoesNotCarryTheText() {
        // a token after the object: json-simple puts it into its message
        Throwable t = catchThrowable(() -> MorphiumConfig.createFromJson("{\"database\":\"testdb\"} \"" + PWD + "\""));

        assertThat(t).isNotNull();
        assertThat(allMessages(t)).doesNotContain(PWD).contains("position");
    }

    @Test
    public void redactUriReplacesTheWholeUserinfo() {
        String[][] rows = {
            {"mongodb://user:pw@host/db", "mongodb://***@host/db"},
            {"mongodb+srv://user:pw@cluster0.example.net/db?opt=1", "mongodb+srv://***@cluster0.example.net/db?opt=1"},
            {"mongodb://user@host:27017", "mongodb://***@host:27017"},
            {"mongodb://host:27017/db", "mongodb://host:27017/db"},
            {"mongodb+srv://cluster0.example.net", "mongodb+srv://cluster0.example.net"},
            {"mongodb://user:p%40s%3Aw@host/db", "mongodb://***@host/db"},
            {"mongodb://user:p@s:w@host/db", "mongodb://***@host/db"},
            {"mongodb://user:pw@h1:27017,h2:27018,h3/db?replicaSet=rs0", "mongodb://***@h1:27017,h2:27018,h3/db?replicaSet=rs0"},
            // not percent encoded: where the userinfo ends is a guess, so nothing is shown
            {"mongodb://user:pa/ss@host/db", "***"},
            {"mongodb://user:pa?ss@host/db", "***"},
            {"mongodb://user:p@ss#w@host/db", "***"},
            {"user:pw@host", "***"},
            {"garbage @ garbage", "***"},
            {"mongodb+srv://user:pw@bad host/db", "***"},
            {"garbage", "garbage"},
            {"", ""},
            {null, null},
        };

        for (String[] r : rows) {
            assertThat(Secrets.redactUri(r[0])).as("%s", r[0]).isEqualTo(r[1]);
        }
    }

    @Test
    public void redactUriMasksAnAuthorityThatIsNoHostList() {
        String[][] rows = {
            {"mongodb://user:S3CR3T", "mongodb://***"},
            {"mongodb+srv://user:S3CR3T", "mongodb+srv://***"},
            {"mongodb://user:S3CR3T/db?replicaSet=rs", "mongodb://***/db?replicaSet=rs"},
            {"mongodb://host:27017,user:S3CR3T", "mongodb://***"},
            {"mongodb://[::1]:S3CR3T", "mongodb://***"},
            {"user:S3CR3T", "***"},
            {"mongodb:user:S3CR3T", "***"},
        };

        for (String[] r : rows) {
            assertThat(Secrets.redactUri(r[0])).as("%s", r[0]).isEqualTo(r[1]);
        }
    }

    @Test
    public void redactUriKeepsAHostListReadable() {
        for (String uri : new String[] {
                    "mongodb://localhost:27017/db", "mongodb://h1:27017,h2:27018/db?replicaSet=rs", "mongodb://h1, h2.example.net:27018",
                    "mongodb://[::1]", "mongodb://[::1]:27017,[2001:db8::2]:27018/db", "mongodb://my_host-1:27017", "mongodb:///db",
                    "host:27017", "host1:27017,host2:27018/db"
                }) {
            assertThat(Secrets.redactUri(uri)).isEqualTo(uri);
        }
    }

    @Test
    public void anAtAfterTheAuthorityMasksEverything() {
        // could be a raw / in a password, so nothing is shown although this one has no userinfo
        assertThat(Secrets.redactUri("mongodb://host/db?x=a@b")).isEqualTo("***");
    }

    @Test
    public void aRawAtInThePasswordDoesNotLeakItsTail() {
        // the last @ is taken as the end of the userinfo, so the tail of the password looks like a host
        assertThat(Secrets.redactUri("mongodb://user:a@b:S3CR3T")).isEqualTo("mongodb://***");
        assertThat(Secrets.redactUri("mongodb://user:a@b:S3CR3T/db?x=1")).isEqualTo("mongodb://***/db?x=1");
        // a clean host list behind the userinfo stays readable
        assertThat(Secrets.redactUri("mongodb://user:pw@h1:27017,h2:27018/db")).isEqualTo("mongodb://***@h1:27017,h2:27018/db");
        assertThat(Secrets.redactUri("mongodb+srv://user:pw@cluster0.example.net/db")).isEqualTo("mongodb+srv://***@cluster0.example.net/db");
    }

    @Test
    public void toStringMasksAUserinfoWithoutAHost() throws Exception {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.clusterSettings().setAtlasUrl("mongodb://user:S3CR3T");

        assertThat(cfg.toString()).doesNotContain("S3CR3T");
        assertThat(parse(cfg.toString()).get("atlas_url")).isEqualTo("mongodb://***");
    }

    interface Action {
        void run() throws Exception;
    }

    /** Runs the action with the logger at DEBUG and returns what it logged; an exception of the action is passed on. */
    static List<ILoggingEvent> capture(String loggerName, Action action) throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(loggerName);
        Level level = logger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.list = new CopyOnWriteArrayList<>();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.DEBUG);

        try {
            action.run();
            return appender.list;
        } finally {
            logger.setLevel(level);
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    static String allMessages(Throwable t) {
        StringBuilder b = new StringBuilder();

        for (IThrowableProxy p = new ch.qos.logback.classic.spi.ThrowableProxy(t); p != null; p = p.getCause()) {
            b.append(p.getClassName()).append(": ").append(p.getMessage()).append('\n');
        }

        return b.toString();
    }
}
