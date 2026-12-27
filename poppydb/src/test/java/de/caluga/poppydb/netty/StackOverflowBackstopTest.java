package de.caluga.poppydb.netty;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import io.netty.channel.embedded.EmbeddedChannel;

import static org.assertj.core.api.Assertions.assertThat;

/** A command that overflows the stack is answered, keeps the connection and does not fill the log. */
public class StackOverflowBackstopTest {

    private InMemoryDriver drv;
    private Logger logger;
    private ListAppender<ILoggingEvent> log;

    @BeforeEach
    public void setUp() throws Exception {
        drv = new InMemoryDriver() {
            @Override
            public List<Map<String, Object>> insert(String db, String collection, List<Map<String, Object>> objs,
                                                    Map<String, Object> wc, boolean ordered) {
                throw new StackOverflowError();
            }
        };
        drv.connect();
        logger = (Logger) LoggerFactory.getLogger("de.caluga.poppydb.netty");
        log = new ListAppender<>();
        log.start();
        logger.addAppender(log);
    }

    @AfterEach
    public void tearDown() {
        logger.detachAppender(log);
        drv.close();
    }

    private EmbeddedChannel channel() {
        return new EmbeddedChannel(new MongoCommandHandler(drv, null, null, null, new AtomicInteger(1),
                "localhost", 17017, "rs0", List.of("localhost:17017"), true, "localhost:17017", 0, () -> null));
    }

    private static OpMsg insert(int flags) {
        OpMsg msg = new OpMsg();
        msg.setMessageId(7);
        msg.setFlags(flags);
        msg.setFirstDoc(Doc.of("insert", "c", "$db", "test", "documents", List.of(Doc.of("_id", 1))));
        return msg;
    }

    private List<ILoggingEvent> events() {
        return log.list.stream().filter(e -> e.getLevel().isGreaterOrEqual(Level.INFO)).toList();
    }

    @Test
    public void aStackOverflowInACommandIsAnsweredWithOverflow() {
        EmbeddedChannel ch = channel();
        log.list.clear();

        ch.writeInbound(insert(0));

        OpMsg reply = ch.readOutbound();
        assertThat(reply).isNotNull();
        assertThat(reply.getResponseTo()).isEqualTo(7);
        assertThat(reply.getFirstDoc().get("code")).isEqualTo(15);
        assertThat(reply.getFirstDoc().get("codeName")).isEqualTo("Overflow");
        assertThat(ch.isOpen()).isTrue();
        assertThat(events()).hasSize(1);
        assertThat(events().get(0).getThrowableProxy()).isNull();
    }

    @Test
    public void noAnswerWhenMoreToComeIsSet() {
        EmbeddedChannel ch = channel();

        ch.writeInbound(insert(OpMsg.MORE_TO_COME));

        assertThat((Object) ch.readOutbound()).isNull();
        assertThat(ch.isOpen()).isTrue();
    }

    @Test
    public void aStackOverflowThatReachesExceptionCaughtIsLoggedWithoutStackTrace() {
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());

        ch.pipeline().fireExceptionCaught(new StackOverflowError());

        assertThat(events()).hasSize(1);
        assertThat(events().get(0).getThrowableProxy()).isNull();
    }
}
