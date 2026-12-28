package de.caluga.morphium.driver.wireprotocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

import org.xerial.snappy.Snappy;

public class OpCompressed extends WireProtocolMessage {
    public final static int COMPRESSOR_NOOP = 0;
    public final static int COMPRESSOR_SNAPPY = 1;
    public final static int COMPRESSOR_ZLIB = 2;
    public final static int COMPRESSOR_ZSTD = 3;
    private static final int COMPRESSION_HEADER_SIZE = 9;
    private int originalOpCode;
    private int uncompressedSize;
    private int compressorId;
    private byte[] compressedMessage;

    @Override
    public void parsePayload(byte[] bytes, int offset) throws IOException {
        // Netty can pass a slice of a backing array containing several messages.
        int payloadSize = getSize() == 0 ? bytes.length - offset : getSize() - HEADER_SIZE;
        if (offset < 0 || payloadSize <= COMPRESSION_HEADER_SIZE || payloadSize > MAX_MESSAGE_SIZE - HEADER_SIZE
                || offset > bytes.length - payloadSize) {
            throw new IOException("Invalid OP_COMPRESSED payload size");
        }

        originalOpCode = readInt(bytes, offset);
        if (originalOpCode == getOpCode()) {
            throw new IOException("Nested OP_COMPRESSED messages are not allowed");
        }
        uncompressedSize = readInt(bytes, offset + 4);
        if (uncompressedSize <= 0 || uncompressedSize > MAX_MESSAGE_SIZE) {
            throw new IOException("Invalid OP_COMPRESSED uncompressedSize: " + uncompressedSize);
        }

        compressorId = Byte.toUnsignedInt(bytes[offset + 8]);
        int start = offset + COMPRESSION_HEADER_SIZE;
        int length = payloadSize - COMPRESSION_HEADER_SIZE;

        if (compressorId == COMPRESSOR_SNAPPY) {
            // Snappy carries its own size. Check both the size and block before allocating output.
            if (Snappy.uncompressedLength(bytes, start, length) != uncompressedSize
                    || !Snappy.isValidCompressedBuffer(bytes, start, length)) {
                throw new IOException("Invalid OP_COMPRESSED Snappy block or size");
            }
            byte[] decoded = new byte[uncompressedSize];
            if (Snappy.uncompress(bytes, start, length, decoded, 0) != uncompressedSize) {
                throw new IOException("Unexpected OP_COMPRESSED Snappy output size");
            }
            compressedMessage = decoded;
        } else if (compressorId == COMPRESSOR_ZLIB) {
            try (var in = new InflaterInputStream(new ByteArrayInputStream(bytes, start, length))) {
                // Grow with actual output, then probe just one byte for overflow.
                byte[] decoded = in.readNBytes(uncompressedSize);
                if (decoded.length != uncompressedSize || in.read() != -1) {
                    throw new IOException("Unexpected OP_COMPRESSED zlib output size");
                }
                compressedMessage = decoded;
            }
        } else if (compressorId == COMPRESSOR_ZSTD) {
            throw new IllegalArgumentException("ZSTD compression not supported!");
        } else {
            throw new IllegalArgumentException("unsupported compression id: " + compressorId);
        }
    }

    @Override
    public byte[] getPayload() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeInt(originalOpCode, out);
        writeInt(uncompressedSize, out);
        out.write((byte)compressorId);

        if (compressorId == COMPRESSOR_SNAPPY) {
            out.write(Snappy.compress(compressedMessage));
        } else if (compressorId == COMPRESSOR_NOOP) {
            out.write(compressedMessage);
        } else if (compressorId == COMPRESSOR_ZLIB) {
            DeflaterOutputStream zlibOut = new DeflaterOutputStream(out);
            zlibOut.write(compressedMessage);
            zlibOut.flush();
            zlibOut.close();
        } else if (compressorId == COMPRESSOR_ZSTD) {
            throw new IllegalArgumentException("ZSTD compression not supported!");
        } else {
            throw new IllegalArgumentException("unsupported compression id: " + compressorId);
        }

        out.flush();
        return out.toByteArray();
    }

    @Override
    public int getOpCode() {
        return OpCode.OP_COMPRESSED.opCode;
    }

    public int getOriginalOpCode() {
        return originalOpCode;
    }

    public void setOriginalOpCode(int originalOpCode) {
        this.originalOpCode = originalOpCode;
    }

    public int getUncompressedSize() {
        return uncompressedSize;
    }

    public void setUncompressedSize(int uncompressedSize) {
        this.uncompressedSize = uncompressedSize;
    }

    public int getCompressorId() {
        return compressorId;
    }

    public void setCompressorId(int compressorId) {
        this.compressorId = compressorId;
    }

    public byte[] getCompressedMessage() {
        return compressedMessage;
    }

    public void setCompressedMessage(byte[] compressedMessage) {
        this.compressedMessage = compressedMessage;
    }
}
