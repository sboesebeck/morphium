package de.caluga.poppydb.netty;


import java.util.List;
import java.util.stream.Collectors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;

/**
 * #504: an OP_MSG whose CRC-32C does not match must close the connection - the OP_MSG spec
 * requires abandoning the connection when crc validation fails (mongod does, SERVER-28964),
 * because the stream cannot be trusted any more. A parse error may be answered, a checksum
 * mismatch may not: the answer itself would be built on an untrusted stream.
 */
public class OpMsgChecksumDecoderTest {

    private de.caluga.morphium.driver.inmem.InMemoryDriver drv;
    private de.caluga.poppydb.netty.WatchCursorManager cursorManager;
    private de.caluga.poppydb.messaging.MessagingOptimizer optimizer;
    private final java.util.concurrent.atomic.AtomicInteger msgId = new java.util.concurrent.atomic.AtomicInteger(1);

    private final List<ListAppender<ILoggingEvent>> appenders = new java.util.ArrayList<>();
    private final List<Logger> loggers = new java.util.ArrayList<>();
    private final List<Level> savedLevels = new java.util.ArrayList<>();

    @BeforeEach
    public void setUp() {
        appenders.clear();
        loggers.clear();
        savedLevels.clear();
        drv = new de.caluga.morphium.driver.inmem.InMemoryDriver();
        drv.connect();
        drv.setServerMode(true);
        cursorManager = new de.caluga.poppydb.netty.WatchCursorManager();
        optimizer = new de.caluga.poppydb.messaging.MessagingOptimizer(drv);
        optimizer.setWatchCursorManager(cursorManager);
    }

    @AfterEach
    public void tearDown() {
        if (drv != null) {
            drv.close();
        }
        for (int i = 0; i < loggers.size(); i++) {
            loggers.get(i).detachAppender(appenders.get(i));
            loggers.get(i).setLevel(savedLevels.get(i));
        }
    }

    private ListAppender<ILoggingEvent> capture(Class<?> clazz) {
        Logger logger = (Logger) LoggerFactory.getLogger(clazz);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        savedLevels.add(logger.getLevel());
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        loggers.add(logger);
        appenders.add(appender);
        return appender;
    }

    private byte[] checksummedMessage() throws Exception {
        return checksummedMessage(99);
    }

    private byte[] checksummedMessage(int messageId) throws Exception {
        OpMsg op = new OpMsg();
        op.setMessageId(messageId);
        op.setResponseTo(0);
        op.setFlags(OpMsg.CHECKSUM_PRESENT);
        op.setFirstDoc(Doc.of("insert", "c", "documents", List.of(Doc.of("_id", 1)), "$db", "db"));
        return op.bytes();
    }

    private EmbeddedChannel channel() {
        return new EmbeddedChannel(new MongoWireProtocolDecoder());
    }

    private void writeInbound(EmbeddedChannel ch, byte[] data) {
        ByteBuf buf = Unpooled.wrappedBuffer(data);
        ch.writeInbound(buf);
    }

    @Test
    public void validChecksumPassesThrough() throws Exception {
        EmbeddedChannel ch = channel();
        writeInbound(ch, checksummedMessage());

        Object out = ch.readInbound();
        org.assertj.core.api.Assertions.assertThat(out).isInstanceOf(OpMsg.class);
        org.assertj.core.api.Assertions.assertThat(((OpMsg) out).getMessageId()).isEqualTo(99);
        org.assertj.core.api.Assertions.assertThat(ch.isOpen()).isTrue();
        ch.finishAndReleaseAll();
    }

    @Test
    public void mismatchedChecksumClosesTheConnectionWithoutAnswering() throws Exception {
        ListAppender<ILoggingEvent> log = capture(MongoWireProtocolDecoder.class);
        byte[] data = checksummedMessage();
        // flip a content byte: sections still parse, only the checksum notices
        int content = 0;
        for (int i = 16; i < data.length; i++) {
            if (data[i] == (byte) 'c') {
                content = i;
                break;
            }
        }
        data[content] ^= 0x01;

        EmbeddedChannel ch = channel();
        writeInbound(ch, data);

        Object forwarded = ch.readInbound();
        org.assertj.core.api.Assertions.assertThat(forwarded).as("a corrupt message must not be forwarded").isNull();
        Object reply = ch.readOutbound();
        org.assertj.core.api.Assertions.assertThat(reply).as("no error reply - the connection is abandoned, "
            + "mongod does not answer a checksum mismatch either (SERVER-28964)").isNull();
        org.assertj.core.api.Assertions.assertThat(ch.isOpen()).as("the connection must be closed").isFalse();
        org.assertj.core.api.Assertions.assertThat(log.list).as("the mismatch must be logged").isNotEmpty();
        ch.finishAndReleaseAll();
    }

    @Test
    public void aCorruptMessageDiscardsTheMessagesBehindIt() throws Exception {
        byte[] corrupt = checksummedMessage(99);
        int content = 0;
        for (int i = 16; i < corrupt.length; i++) {
            if (corrupt[i] == (byte) 'c') {
                content = i;
                break;
            }
        }
        corrupt[content] ^= 0x01;
        byte[] valid = checksummedMessage(100);
        byte[] combined = new byte[corrupt.length + valid.length];
        System.arraycopy(corrupt, 0, combined, 0, corrupt.length);
        System.arraycopy(valid, 0, combined, corrupt.length, valid.length);

        EmbeddedChannel ch = channel();
        writeInbound(ch, combined);

        Object forwarded = ch.readInbound();
        org.assertj.core.api.Assertions.assertThat(forwarded)
            .as("the corrupt message and everything buffered behind it must be dropped")
            .isNull();
        org.assertj.core.api.Assertions.assertThat(ch.isOpen()).isFalse();
        ch.finishAndReleaseAll();
    }

    @Test
    public void mismatchedChecksumInACompressedMessageClosesTheConnection() throws Exception {
        ListAppender<ILoggingEvent> log = capture(MongoCommandHandler.class);
        // an OpCompressed wrapping an OpMsg whose checksum does not match - built the way the
        // handler sees it: a decoded WireProtocolMessage, like the other handler tests write
        byte[] inner = checksummedMessage();
        de.caluga.morphium.driver.wireprotocol.OpCompressed compressed =
                new de.caluga.morphium.driver.wireprotocol.OpCompressed();
        compressed.setMessageId(7);
        compressed.setResponseTo(0);
        compressed.setOriginalOpCode(OpMsg.OP_CODE);
        compressed.setCompressorId(de.caluga.morphium.driver.wireprotocol.OpCompressed.COMPRESSOR_NOOP);
        // compressedMessage excludes the 16-byte header
        byte[] withoutHeader = new byte[inner.length - 16];
        System.arraycopy(inner, 16, withoutHeader, 0, withoutHeader.length);
        compressed.setUncompressedSize(withoutHeader.length);
        compressed.setCompressedMessage(withoutHeader);

        EmbeddedChannel ch = new EmbeddedChannel(new MongoCommandHandler(drv, cursorManager,
                new FindCursorRegistry(), optimizer, msgId, "0.0.0.0", 27017, "my-rs",
                List.of("localhost:27017"), true, "localhost:27017", 0, () -> null));
        ch.writeInbound(compressed);

        Object forwarded2 = ch.readInbound();
        org.assertj.core.api.Assertions.assertThat(forwarded2).isNull();
        Object reply2 = ch.readOutbound();
        org.assertj.core.api.Assertions.assertThat(reply2).as("no error reply on a checksum mismatch").isNull();
        org.assertj.core.api.Assertions.assertThat(ch.isOpen()).isFalse();
        org.assertj.core.api.Assertions.assertThat(log.list).isNotEmpty();
        ch.finishAndReleaseAll();
    }
}
