package de.caluga.morphium.driver.wireprotocol;

import de.caluga.morphium.driver.MorphiumDriverNetworkException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import static de.caluga.morphium.driver.wireprotocol.OpCompressed.COMPRESSOR_SNAPPY;
import static de.caluga.morphium.driver.wireprotocol.OpCompressed.COMPRESSOR_ZLIB;
import static de.caluga.morphium.driver.wireprotocol.WireProtocolMessage.MAX_MESSAGE_SIZE;
import static org.junit.jupiter.api.Assertions.*;

@Tag("driver")
class OpCompressedTest {
    private static OpCompressed message(int compressor, byte[] payload, int declaredSize) {
        OpCompressed msg = new OpCompressed();
        msg.setOriginalOpCode(OpMsg.OP_CODE);
        msg.setCompressorId(compressor);
        msg.setCompressedMessage(payload);
        msg.setUncompressedSize(declaredSize);
        return msg;
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, MAX_MESSAGE_SIZE + 1, Integer.MAX_VALUE})
    void rejectsInvalidSizesBeforeDecoding(int declaredSize) throws IOException {
        for (int compressor : new int[]{COMPRESSOR_ZLIB, COMPRESSOR_SNAPPY}) {
            byte[] payload = message(compressor, new byte[1], declaredSize).getPayload();
            IOException error = assertThrows(IOException.class, () -> new OpCompressed().parsePayload(payload, 0));
            assertTrue(error.getMessage().contains("uncompressedSize"));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {COMPRESSOR_ZLIB, COMPRESSOR_SNAPPY})
    void outputMustExactlyMatchDeclaration(int compressor) throws IOException {
        byte[] data = new byte[32 * 1024 + 1];
        for (int declaredSize : new int[]{1, data.length - 1, data.length + 1, MAX_MESSAGE_SIZE}) {
            byte[] payload = message(compressor, data, declaredSize).getPayload();
            assertThrows(IOException.class, () -> new OpCompressed().parsePayload(payload, 0));
        }
        OpCompressed parsed = new OpCompressed();
        parsed.parsePayload(message(compressor, data, data.length).getPayload(), 0);
        assertArrayEquals(data, parsed.getCompressedMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {COMPRESSOR_ZLIB, COMPRESSOR_SNAPPY})
    void rejectsTruncatedBlockEvenWhenTheHeaderMatches(int compressor) throws IOException {
        byte[] payload = message(compressor, new byte[10], 10).getPayload();
        byte[] truncated = Arrays.copyOf(payload, payload.length - 1);
        assertThrows(IOException.class, () -> new OpCompressed().parsePayload(truncated, 0));
    }

    @Test
    void rejectsIncompletePayloadEvenWhenMoreBytesFollowTheFrame() throws IOException {
        assertThrows(IOException.class, () -> new OpCompressed().parsePayload(new byte[8], 0));
        byte[] payload = message(COMPRESSOR_ZLIB, new byte[10], 10).getPayload();
        OpCompressed parsed = new OpCompressed();
        parsed.setSize(WireProtocolMessage.HEADER_SIZE + payload.length - 1);
        assertThrows(IOException.class, () -> parsed.parsePayload(payload, 0));
    }

    @Test
    void rejectsNestedCompression() throws IOException {
        OpCompressed nested = message(COMPRESSOR_ZLIB, new byte[1], 1);
        nested.setOriginalOpCode(nested.getOpCode());
        byte[] payload = nested.getPayload();
        assertThrows(IOException.class, () -> new OpCompressed().parsePayload(payload, 0));
    }

    @Test
    void clientRejectsMismatchedReplyAsNetworkError() throws IOException {
        byte[] frame = message(COMPRESSOR_ZLIB, new byte[10], 9).bytes();
        var error = assertThrows(MorphiumDriverNetworkException.class,
                () -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(frame)));
        assertInstanceOf(IOException.class, error.getCause());
    }

    @ParameterizedTest
    @ValueSource(ints = {Integer.MIN_VALUE, MAX_MESSAGE_SIZE + 1})
    void clientRejectsInvalidFrameSizeBeforeReadingBody(int size) {
        byte[] header = ByteBuffer.allocate(WireProtocolMessage.HEADER_SIZE).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(size).putInt(1).putInt(0).putInt(WireProtocolMessage.OpCode.OP_COMPRESSED.opCode).array();
        assertThrows(MorphiumDriverNetworkException.class,
                () -> WireProtocolMessage.parseFromStream(new ByteArrayInputStream(header)));
    }
}
