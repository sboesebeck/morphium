package de.caluga.morphium.driver.wireprotocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.zip.DeflaterInputStream;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

import org.xerial.snappy.Snappy;

public class OpCompressed extends WireProtocolMessage {
    public final static int COMPRESSOR_NOOP = 0;
    public final static int COMPRESSOR_SNAPPY = 1;
    public final static int COMPRESSOR_ZLIB = 2;
    public final static int COMPRESSOR_ZSTD = 3;
    private int originalOpCode;
    private int uncompressedSize;
    private int compressorId;
    private byte[] compressedMessage;
    private int maxUncompressedSize = Integer.MAX_VALUE - 8;

    @Override
    public void parsePayload(byte[] bytes, int offset) throws IOException {
        int idx = 0;
        originalOpCode = readInt(bytes, 0);
        idx += 4;
        uncompressedSize = readInt(bytes, idx);
        idx += 4;
        compressorId = (byte)bytes[idx];
        idx++;
        compressedMessage = new byte[bytes.length - idx];
        System.arraycopy(bytes, idx, compressedMessage, 0, compressedMessage.length);

        // uncompressedSize is what the sender claims: check it, but never allocate by it
        if (uncompressedSize < 0 || uncompressedSize > maxUncompressedSize) {
            throw tooLarge(uncompressedSize);
        }

        if (compressorId == COMPRESSOR_SNAPPY) {
            int snappySize = Snappy.uncompressedLength(compressedMessage);

            if (snappySize < 0 || snappySize > maxUncompressedSize) {
                throw tooLarge(snappySize);
            }

            compressedMessage = Snappy.uncompress(compressedMessage);
        } else if (compressorId == COMPRESSOR_ZLIB) {
            try (InflaterInputStream in = new InflaterInputStream(new ByteArrayInputStream(compressedMessage))) {
                // readNBytes grows with the data that really arrives
                byte[] inflated = in.readNBytes(maxUncompressedSize);

                if (in.read() != -1) {
                    throw tooLarge(maxUncompressedSize + 1L);
                }

                compressedMessage = inflated;
            }
        } else if (compressorId == COMPRESSOR_ZSTD) {
            throw new IllegalArgumentException("ZSTD compression not supported!");
        } else {
            throw new IllegalArgumentException("unsupported compression id: " + compressorId);
        }
    }

    /**
     * Upper bound for the uncompressed message, for a server that reads messages of peers it does not trust yet. Has to be set before
     * {@link #parsePayload(byte[], int)}.
     */
    public void setMaxUncompressedSize(int maxUncompressedSize) {
        this.maxUncompressedSize = maxUncompressedSize;
    }

    private IOException tooLarge(long size) {
        return new IOException("uncompressed size " + size + " of a compressed message is invalid, the limit is " + maxUncompressedSize);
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
