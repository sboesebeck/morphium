package de.caluga.morphium.driver.wireprotocol;

import de.caluga.morphium.MorphiumConfig.CompressionType;
import de.caluga.morphium.driver.Doc;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GitHub #503: round trips of OP_COMPRESSED, and that a small message cannot make the reader allocate much.
 */
@Tag("core")
public class CompressionLimitsTest {

    private static final int LIMIT = 48 * 1024 * 1024;

    private static OpCompressed message(int compressor, byte[] plain) {
        OpCompressed c = new OpCompressed();
        c.setMessageId(7);
        c.setOriginalOpCode(2013);
        c.setCompressorId(compressor);
        c.setUncompressedSize(plain.length);
        c.setCompressedMessage(plain);
        return c;
    }

    /** the OP_COMPRESSED payload of {@code plain} with the declared size replaced */
    private static byte[] payload(int compressor, byte[] plain, int declared) throws IOException {
        OpCompressed c = message(compressor, plain);
        c.setUncompressedSize(declared);
        return c.getPayload();
    }

    private static IOException refused(byte[] payload) {
        return assertThrows(IOException.class, () -> new OpCompressed().parsePayload(payload, 0));
    }

    @ParameterizedTest
    @ValueSource(strings = {"SNAPPY", "ZLIB", "ZSTD"})
    public void roundTrip(String type) throws Exception {
        byte[] plain = "compressible ".repeat(100_000).getBytes();
        OpCompressed read = (OpCompressed) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(message(CompressionType.valueOf(type).getCode(), plain).bytes()));
        assertArrayEquals(plain, read.getCompressedMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    public void aDeclaredSizeBeyondTheMessageLimitIsRefused(int compressor) throws Exception {
        refused(payload(compressor, new byte[10], LIMIT + 1));
        refused(payload(compressor, new byte[10], -1));
    }

    /** more data than the message limit, whatever it declares */
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    public void moreThanTheLimitIsNotUnpacked(int compressor) throws Exception {
        refused(payload(compressor, new byte[LIMIT + 1024], 100));
        refused(payload(compressor, new byte[LIMIT + 1024], LIMIT));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3})
    public void theDataMustHaveTheDeclaredSize(int compressor) throws Exception {
        refused(payload(compressor, new byte[1000], 999));
        refused(payload(compressor, new byte[1000], 1001));
    }

    @Test
    public void aSnappyPreambleThatItsBytesCannotHoldIsRefused() throws Exception {
        // originalOpCode, declared size 48 MB, snappy, then a snappy preamble of 48 MB (varint) followed by nothing
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(2013, out);
        WireProtocolMessage.writeInt(LIMIT, out);
        out.write(1);
        out.write(new byte[] {(byte) 0x80, (byte) 0x80, (byte) 0x80, 0x18});
        refused(out.toByteArray());
    }

    @Test
    public void aHeaderThatClaimsTwoGigabytesIsRefused() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(Integer.MAX_VALUE, out);
        WireProtocolMessage.writeInt(1, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(2013, out);
        Exception e = assertThrows(Exception.class, () -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(out.toByteArray())));
        assertTrue(e.getMessage().contains("limit"), e.getMessage());
    }

    /** a header below the limit whose bytes never arrive must not be allocated ahead */
    @Test
    public void theBodyIsAllocatedAsItArrives() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        WireProtocolMessage.writeInt(500 * 1024 * 1024, out);
        WireProtocolMessage.writeInt(1, out);
        WireProtocolMessage.writeInt(0, out);
        WireProtocolMessage.writeInt(2013, out);
        out.write(new byte[100]);
        com.sun.management.ThreadMXBean threads = (com.sun.management.ThreadMXBean) java.lang.management.ManagementFactory.getThreadMXBean();
        long before = threads.getCurrentThreadAllocatedBytes();
        WireProtocolMessage.parseFromStream(new ByteArrayInputStream(out.toByteArray()));
        long allocated = threads.getCurrentThreadAllocatedBytes() - before;
        assertTrue(allocated < 16 * 1024 * 1024, "allocated " + allocated);
    }

    @Test
    public void aLargeMessageIsStillRead() throws Exception {
        OpMsg msg = new OpMsg();
        msg.setMessageId(1);
        msg.setFirstDoc(Doc.of("v", "x".repeat(9_000_000)));
        OpMsg read = (OpMsg) WireProtocolMessage.parseFromStream(new ByteArrayInputStream(msg.bytes()));
        assertTrue(msg.getFirstDoc().equals(read.getFirstDoc()));
    }
}
