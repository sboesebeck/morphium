package de.caluga.poppydb.netty;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.xerial.snappy.Snappy;

import java.io.ByteArrayOutputStream;
import java.util.zip.DeflaterOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/** The message limit holds for the unpacked size of a compressed message as well, whatever its header claims. */
public class CompressedMessageLimitTest {
    private static final int OVER_LIMIT = 48 * 1024 * 1024 + 1;

    private Object decode(int declaredSize, int compressor, byte[] compressed) {
        ByteBuf buf = Unpooled.buffer();
        buf.writeIntLE(16 + 9 + compressed.length).writeIntLE(1).writeIntLE(0).writeIntLE(2012);
        buf.writeIntLE(2013).writeIntLE(declaredSize).writeByte(compressor).writeBytes(compressed);
        EmbeddedChannel ch = new EmbeddedChannel(new MongoWireProtocolDecoder());
        ch.writeInbound(buf);
        return ch.readInbound();
    }

    private byte[] zlib(int size) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (DeflaterOutputStream z = new DeflaterOutputStream(out)) {
            z.write(new byte[size]);
        }
        return out.toByteArray();
    }

    @Test
    public void normalMessagesAreDecoded() throws Exception {
        assertThat(decode(100, 2, zlib(100))).isNotNull();
        assertThat(decode(100, 1, Snappy.compress(new byte[100]))).isNotNull();
    }

    @Test
    public void aHugeDeclaredSizeIsRefused() throws Exception {
        assertThat(decode(Integer.MAX_VALUE, 2, zlib(100))).isNull();
        assertThat(decode(-1, 2, zlib(100))).isNull();
    }

    @Test
    public void aMessageThatUnpacksToMoreThanTheLimitIsRefused() throws Exception {
        assertThat(decode(100, 2, zlib(OVER_LIMIT))).isNull();
        assertThat(decode(100, 1, Snappy.compress(new byte[OVER_LIMIT]))).isNull();
    }
}
