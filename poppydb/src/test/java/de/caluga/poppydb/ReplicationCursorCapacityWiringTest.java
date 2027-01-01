package de.caluga.poppydb;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.poppydb.netty.WatchCursorManager;

/**
 * MOR-181 part C wiring: replay-buffer-events configures the replication cursor event capacity
 * (PoppyDB.setReplayBufferEvents, as PoppyDBCLI calls it), and the kill log names the capacity
 * the cursor was created with rather than the client cursor-queue-events value.
 */
public class ReplicationCursorCapacityWiringTest {

    private static final String DB = "replcapwire";
    private static final String COLL = "data";

    @Test
    public void replayBufferEventsWiresTheReplicationCursorCapacityAndKillLog() throws Exception {
        PoppyDB srv = new PoppyDB(0, "localhost", 20, 5);
        Logger managerLog = (Logger) LoggerFactory.getLogger(WatchCursorManager.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Level savedLevel = managerLog.getLevel();
        managerLog.setLevel(Level.WARN);
        managerLog.addAppender(appender);

        try {
            srv.setReplayBufferEvents(2);
            srv.setCursorQueueByteBudget(0); // the event count cap only applies without a byte budget
            WatchCursorManager cursors = srv.getCursorManagerForTest();
            WatchCommand wcmd = new WatchCommand(srv.getDriver()).setDb(DB).setColl(COLL)
                    .setPoppyReplicationWatch(true).setPoppyMember("secondary:27017");
            long cursorId = cursors.createWatchCursor(srv.getDriver(), wcmd, true, "secondary:27017");

            srv.getDriver().store(DB, COLL, List.of(
                    Doc.of("_id", 1, "v", 1),
                    Doc.of("_id", 2, "v", 2),
                    Doc.of("_id", 3, "v", 3)), null);

            long deadline = System.currentTimeMillis() + 5_000;
            while (System.currentTimeMillis() < deadline && cursors.hasCursor(cursorId)) {
                Thread.sleep(20);
            }

            assertThat(cursors.hasCursor(cursorId))
                    .as("the replication cursor must be killed by the configured replay-buffer-events capacity")
                    .isFalse();

            String line = appender.list.stream()
                    .filter(e -> e.getLevel() == Level.WARN)
                    .map(ILoggingEvent::getFormattedMessage)
                    .filter(m -> m.contains("killing"))
                    .findFirst()
                    .orElse("");
            assertThat(line).as("the replication cursor kill must be logged").contains("exceeded max buffer size");
            assertThat(line)
                    .as("the kill log must name the capacity the replication cursor was created with")
                    .contains("exceeded max buffer size 2 ")
                    .doesNotContain("10000");
        } finally {
            managerLog.detachAppender(appender);
            managerLog.setLevel(savedLevel);
            srv.getCursorManagerForTest().shutdown();
            srv.getDriver().close();
        }
    }
}
