package de.caluga.morphium;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * GitHub #552: the messages Morphium builds from a connection URI carry no userinfo. All cases stay offline: they
 * either fail while the URI is parsed or look up a name below the reserved .invalid domain.
 */
public class AtlasUrlRedactionTest {

    private static final String USER = "MARKERUSER";
    private static final String PW = "MARKERPW";

    /** Connects with the URI and returns everything that was thrown and logged. */
    private static String output(String atlasUrl) {
        Logger logger = (Logger) LoggerFactory.getLogger(Morphium.class);
        Level level = logger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.list = new CopyOnWriteArrayList<>();
        appender.start();
        logger.addAppender(appender);
        logger.setLevel(Level.DEBUG);
        StringBuilder out = new StringBuilder();

        try {
            MorphiumConfig cfg = new MorphiumConfig();
            cfg.clusterSettings().setAtlasUrl(atlasUrl);
            Throwable t = catchThrowable(() -> new Morphium(cfg).close());
            assertThat(t).as("%s must not connect", atlasUrl).isNotNull();
            out.append(ThrowableProxyUtil.asString(new ThrowableProxy(t)));
        } finally {
            logger.setLevel(level);
            logger.detachAppender(appender);
            appender.stop();
        }

        for (ILoggingEvent e : appender.list) {
            out.append(e.getFormattedMessage()).append('\n');

            if (e.getThrowableProxy() != null) {
                out.append(ThrowableProxyUtil.asString(e.getThrowableProxy()));
            }
        }

        return out.toString();
    }

    private static void assertNoUserinfo(String atlasUrl) {
        assertThat(output(atlasUrl)).as(atlasUrl).doesNotContain(PW, USER);
    }

    @Test
    public void unknownScheme() {
        assertNoUserinfo("mongo://" + USER + ":" + PW + "@host.invalid/db");
    }

    @Test
    public void srvUriThatCannotBeParsed() {
        assertNoUserinfo("mongodb+srv://" + USER + ":" + PW + "@bad host/db");
    }

    @Test
    public void srvUriWithoutHostname() {
        assertNoUserinfo("mongodb+srv://" + USER + ":" + PW + "@/db");
    }

    @Test
    public void srvLookupFails() {
        assertNoUserinfo("mongodb+srv://" + USER + ":" + PW + "@nowhere.invalid/db");
    }

    @Test
    public void standardUriWithoutHost() {
        assertNoUserinfo("mongodb://" + USER + ":" + PW + "@/db");
    }

    @Test
    public void standardUriWithABadPort() {
        assertNoUserinfo("mongodb://" + USER + ":" + PW + "@host.invalid:abc/db");
    }

    @Test
    public void standardUriWithAnUnencodedQuestionMarkInThePassword() {
        assertNoUserinfo("mongodb://" + USER + ":x?" + PW + "@host.invalid/db");
    }

    @Test
    public void standardUriWithAnUnencodedSlashInThePassword() {
        assertNoUserinfo("mongodb://" + USER + ":" + PW + "/x@host.invalid/db");
    }

    @Test
    public void aUserinfoTakenForAHostIsNotLogged() throws Exception {
        // the unencoded ? makes "user:1234" look like host and port: nothing throws, the host line is logged
        Logger logger = (Logger) LoggerFactory.getLogger(Morphium.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try {
            Morphium.applyStandardConnectionUri(new MorphiumConfig(), "mongodb://" + USER + ":1234?" + PW + "@host.invalid/db");
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }

        assertThat(appender.list).isNotEmpty();
        assertThat(appender.list).extracting(ILoggingEvent::getFormattedMessage).noneMatch(m -> m.contains(USER) || m.contains("1234"));
    }

    @Test
    public void standardUriThatEndsAfterThePassword() {
        Throwable t = catchThrowable(() -> Morphium.applyStandardConnectionUri(new MorphiumConfig(), "mongodb://user:S3CR3T"));

        assertThat(t).isNotNull();
        assertThat(ThrowableProxyUtil.asString(new ThrowableProxy(t))).doesNotContain("S3CR3T");
    }

    @Test
    public void srvUriThatEndsAfterThePassword() {
        assertThat(output("mongodb+srv://user:S3CR3T")).doesNotContain("S3CR3T");
    }

    @Test
    public void standardUriWithABadEscapeInThePassword() {
        // URLDecoder puts the offending character of the password into its message
        assertThat(output("mongodb://" + USER + ":%QZ@host.invalid/db")).doesNotContain("\"Q\"", USER);
    }
}
