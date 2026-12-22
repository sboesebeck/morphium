package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.poppydb.netty.ReplicationFlowControlSettings;

/**
 * A parked write is only safe while the server releases it before the client's default
 * maxWaitTime (2000 ms) expires - otherwise the client gives up and raises
 * MorphiumWriteStateUnknownException. Starting with a max-wait that reaches that limit must
 * warn (and the default must stay below it).
 */
public class ReplicationFlowControlStartupWarningTest {

    private int nextPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private List<ILoggingEvent> startAndCapture(long maxWaitMs) throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(PoppyDB.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        PoppyDB srv = new PoppyDB(nextPort(), "127.0.0.1", 5, 2);
        srv.setReplicationFlowControlSettings(new ReplicationFlowControlSettings(true, 50, 25, maxWaitMs));
        try {
            srv.start();
        } finally {
            srv.shutdown();
            logger.detachAppender(appender);
        }
        return new ArrayList<>(appender.list);
    }

    @Test
    public void maxWaitAtOrAboveTheDefaultClientMaxWaitWarnsAtStartup() throws Exception {
        List<ILoggingEvent> events = startAndCapture(2000);
        ILoggingEvent warning = events.stream()
                .filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("max-wait"))
                .findFirst().orElse(null);
        assertThat(warning)
                .as("starting with max-wait >= 2000 ms must warn - clients with default maxWaitTime give up first")
                .isNotNull();
        assertThat(warning.getFormattedMessage())
                .contains("2000")
                .contains("maxWaitTime")
                .contains("MorphiumWriteStateUnknownException");
    }

    @Test
    public void theDefaultMaxWaitDoesNotWarn() throws Exception {
        List<ILoggingEvent> events = startAndCapture(ReplicationFlowControlSettings.defaults().maxWaitMs());
        assertThat(events.stream()
                .filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("max-wait"))
                .count())
                .as("the default max-wait must stay below the client's default maxWaitTime")
                .isZero();
    }
}
