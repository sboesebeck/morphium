package de.caluga.morphium.driver.wireprotocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

import org.xerial.snappy.Snappy;

/**
 * The compressors of OP_COMPRESSED (GitHub #503), for client and server.
 */
public final class Compressors {

    /**
     * Largest message that is unpacked, and therefore the largest one that is sent compressed: a few bytes can stand for any amount of
     * data, so the reader has to set the limit. MongoDB's own {@code maxMessageSizeBytes} is 48,000,000.
     */
    public static final int MAX_UNCOMPRESSED_SIZE = 48 * 1024 * 1024;

    /** The commands that are never compressed (the handshake and everything that carries credentials), as the specification lists them. */
    private static final Set<String> NEVER_COMPRESSED = Set.of("hello", "isMaster", "ismaster", "saslStart", "saslContinue", "getnonce", "authenticate", "createUser",
            "updateUser", "copydbSaslStart", "copydbgetnonce", "copydb");

    /** a compressor whose library is optional */
    interface Codec {
        byte[] compress(byte[] data);

        InputStream decompressing(byte[] data) throws IOException;
    }

    private static volatile Codec zstd;

    private Compressors() {
    }

    /**
     * The only way to the class that needs zstd-jni. The lookup comes first for the sake of native images: without the library the
     * builder knows that nothing after it is reached, and it does not stop at references it cannot resolve.
     *
     * @throws LinkageError if the library is missing or does not load
     */
    private static Codec zstd() {
        Codec known = zstd;

        if (known == null) {
            try {
                Class.forName("com.github.luben.zstd.Zstd");
            } catch (ClassNotFoundException e) {
                throw (LinkageError) new NoClassDefFoundError(e.getMessage()).initCause(e);
            }

            known = new ZstdCodec();
            zstd = known;
        }

        return known;
    }

    /** the name used in the hello, or null for no compression and unknown ids */
    public static String name(int compressorId) {
        return switch (compressorId) {
            case OpCompressed.COMPRESSOR_SNAPPY -> "snappy";
            case OpCompressed.COMPRESSOR_ZLIB -> "zlib";
            case OpCompressed.COMPRESSOR_ZSTD -> "zstd";
            default -> null;
        };
    }

    public static boolean mayBeCompressed(String command) {
        return !NEVER_COMPRESSED.contains(command);
    }

    /**
     * @throws IllegalStateException if the library of this compressor is missing or does not load
     */
    public static void requireAvailable(int compressorId) {
        if (compressorId == OpCompressed.COMPRESSOR_ZSTD) {
            try {
                zstd();
            } catch (LinkageError e) {
                throw new IllegalStateException("zstd compression is configured, but the library is not available: add the dependency com.github.luben:zstd-jni to your application ("
                        + e + ")", e);
            }
        }
    }

    static byte[] compress(int compressorId, byte[] data) throws IOException {
        switch (compressorId) {
            case OpCompressed.COMPRESSOR_NOOP:
                return data;
            case OpCompressed.COMPRESSOR_SNAPPY:
                return Snappy.compress(data);
            case OpCompressed.COMPRESSOR_ZLIB:
                ByteArrayOutputStream out = new ByteArrayOutputStream();

                try (DeflaterOutputStream zlib = new DeflaterOutputStream(out)) {
                    zlib.write(data);
                }

                return out.toByteArray();
            case OpCompressed.COMPRESSOR_ZSTD:
                try {
                    return zstd().compress(data);
                } catch (LinkageError e) {
                    throw new IOException("zstd is not available", e);
                }
            default:
                throw new IllegalArgumentException("unsupported compression id: " + compressorId);
        }
    }

    /**
     * Unpacks {@code data}, which has to result in exactly {@code declared} bytes. The caller has checked {@code declared} against its limit;
     * nothing is allocated by it before the data really is there.
     */
    static byte[] decompress(int compressorId, byte[] data, int declared) throws IOException {
        switch (compressorId) {
            case OpCompressed.COMPRESSOR_SNAPPY:
                int size = Snappy.uncompressedLength(data);

                if (size != declared) {
                    throw wrongSize(declared);
                }

                // snappy-java allocates by the preamble of the data, which is checked above; it refuses a preamble its bytes cannot hold
                byte[] unpacked = Snappy.uncompress(data);

                if (unpacked.length != declared) {
                    throw wrongSize(declared);
                }

                return unpacked;
            case OpCompressed.COMPRESSOR_ZLIB:
                try (InputStream in = new InflaterInputStream(new ByteArrayInputStream(data))) {
                    return readExactly(in, declared);
                }
            case OpCompressed.COMPRESSOR_ZSTD:
                try (InputStream in = zstd().decompressing(data)) {
                    return readExactly(in, declared);
                } catch (LinkageError e) {
                    throw new IOException("zstd is not available", e);
                }
            default:
                throw new IllegalArgumentException("unsupported compression id: " + compressorId);
        }
    }

    private static byte[] readExactly(InputStream in, int declared) throws IOException {
        // readNBytes grows with the data that really arrives
        byte[] result = in.readNBytes(declared);

        if (result.length != declared || in.read() != -1) {
            throw wrongSize(declared);
        }

        return result;
    }

    private static IOException wrongSize(int declared) {
        return new IOException("a compressed message does not unpack to the " + declared + " bytes it declares");
    }
}
