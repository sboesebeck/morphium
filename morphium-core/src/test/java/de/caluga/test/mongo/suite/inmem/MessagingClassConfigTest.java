package de.caluga.test.mongo.suite.inmem;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.config.MessagingSettings;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.messaging.DualChannelMessaging;
import de.caluga.morphium.messaging.MorphiumMessaging;
import de.caluga.morphium.messaging.MultiCollectionMessaging;
import de.caluga.morphium.messaging.SingleCollectionMessaging;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/** #657: {@code messagingSettings().setMessagingClass(...)} decides which messaging {@link Morphium#createMessaging()} returns. */
@Tag("inmemory")
public class MessagingClassConfigTest {

    private static MorphiumConfig config() {
        MorphiumConfig cfg = de.caluga.test.support.TestConfig.forDriver(InMemoryDriver.driverName);
        cfg.clusterSettings().setHostSeed("inMem");
        cfg.clusterSettings().setReplicaset(false);
        cfg.connectionSettings().setDatabase("messaging_class");
        return cfg;
    }

    private static Class<?> created(Morphium m) throws Exception {
        return classOf(m.createMessaging());
    }

    private static Class<?> classOf(MorphiumMessaging messaging) {
        Class<?> cls = messaging.getClass();
        messaging.terminate();
        return cls;
    }

    /** the warnings of Morphium while it is created with this configuration */
    private static List<String> warnings(MorphiumConfig cfg) {
        Logger logger = (Logger) LoggerFactory.getLogger(Morphium.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try (Morphium m = new Morphium(cfg)) {
            return appender.list.stream().filter(e -> e.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage)
                   .filter(s -> s.contains("messagingImplementation")).toList();
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    public void theConfiguredClassIsUsed() throws Exception {
        MorphiumConfig cfg = config();
        cfg.messagingSettings().setMessagingClass(MultiCollectionMessaging.class);

        try (Morphium m = new Morphium(cfg)) {
            assertThat(created(m)).isEqualTo(MultiCollectionMessaging.class);
            assertThat(classOf(m.createMessaging(new MessagingSettings()))).isEqualTo(MultiCollectionMessaging.class);
        }
    }

    @Test
    public void theClassOfAPropertyIsUsed() throws Exception {
        Properties p = config().asProperties();
        p.put("messagingClass", MultiCollectionMessaging.class.getName());

        try (Morphium m = new Morphium(MorphiumConfig.fromProperties(p))) {
            assertThat(created(m)).isEqualTo(MultiCollectionMessaging.class);
        }
    }

    @Test
    public void theClassWinsOverTheName() throws Exception {
        MorphiumConfig cfg = config();
        cfg.messagingSettings().setMessagingClass(MultiCollectionMessaging.class);
        cfg.messagingSettings().setMessagingImplementation("DualChannelMessaging");

        try (Morphium m = new Morphium(cfg)) {
            assertThat(created(m)).isEqualTo(MultiCollectionMessaging.class);
        }
    }

    @Test
    public void withTheDefaultClassOrNoneTheNameDecides() throws Exception {
        for (Class<? extends MorphiumMessaging> cls : java.util.Arrays.asList(SingleCollectionMessaging.class, null)) {
            MorphiumConfig cfg = config();
            cfg.messagingSettings().setMessagingClass(cls);

            try (Morphium m = new Morphium(cfg)) {
                assertThat(created(m)).isEqualTo(SingleCollectionMessaging.class);
            }

            cfg = config();
            cfg.messagingSettings().setMessagingClass(cls);
            cfg.messagingSettings().setMessagingImplementation("MultiCollectionMessaging");

            try (Morphium m = new Morphium(cfg)) {
                assertThat(created(m)).isEqualTo(MultiCollectionMessaging.class);
            }
        }
    }

    @Test
    public void reconnectToDbDecidesAnew() throws Exception {
        MorphiumConfig cfg = config();
        cfg.messagingSettings().setMessagingClass(MultiCollectionMessaging.class);

        try (Morphium m = new Morphium(cfg)) {
            m.reconnectToDb("messaging_class_2");
            assertThat(created(m)).isEqualTo(MultiCollectionMessaging.class);

            m.getConfig().messagingSettings().setMessagingClass(DualChannelMessaging.class);
            m.reconnectToDb("messaging_class_3");
            assertThat(created(m)).isEqualTo(DualChannelMessaging.class);

            m.getConfig().messagingSettings().setMessagingClass(null);
            m.reconnectToDb("messaging_class_4");
            assertThat(created(m)).isEqualTo(SingleCollectionMessaging.class);
        }
    }

    @Test
    public void aClassOfTheOverridesWins() throws Exception {
        MorphiumConfig cfg = config();
        cfg.messagingSettings().setMessagingClass(MultiCollectionMessaging.class);

        try (Morphium m = new Morphium(cfg)) {
            MessagingSettings overrides = new MessagingSettings().setMessagingClass(DualChannelMessaging.class);
            assertThat(classOf(m.createMessaging(overrides))).isEqualTo(DualChannelMessaging.class);
            assertThat(classOf(m.createMessaging(new MessagingSettings().setMessagingClass(null)))).isEqualTo(MultiCollectionMessaging.class);
        }
    }

    @Test
    public void aNameThatSaysSomethingElseIsReported() {
        for (String name : new String[] {"StandardMessaging", "SingleCollectionMessaging", "MultiCollectionMessaging", null}) {
            MorphiumConfig cfg = config();
            cfg.messagingSettings().setMessagingClass(MultiCollectionMessaging.class);
            cfg.messagingSettings().setMessagingImplementation(name);
            assertThat(warnings(cfg)).as("name %s", name).isEmpty();
        }

        MorphiumConfig cfg = config();
        cfg.messagingSettings().setMessagingClass(MultiCollectionMessaging.class);
        cfg.messagingSettings().setMessagingImplementation("DualChannelMessaging");
        assertThat(warnings(cfg)).hasSize(1);
    }
}
