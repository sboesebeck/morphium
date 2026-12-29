package de.caluga.morphium.driver.wireprotocol;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdInputStreamNoFinalizer;

/**
 * The only class that refers to zstd-jni, which is optional: it is loaded when zstd is used, see {@link Compressors#zstd()}.
 */
final class ZstdCodec implements Compressors.Codec {

    /** a frame that asks the decompressor for a larger window than this (8 MB, what the format recommends to support) is refused */
    private static final int MAX_WINDOW_LOG = 23;

    ZstdCodec() {
        // loads the native library
        Zstd.compressBound(1);
    }

    @Override
    public byte[] compress(byte[] data) {
        return Zstd.compress(data);
    }

    @Override
    public InputStream decompressing(byte[] data) throws IOException {
        return new ZstdInputStreamNoFinalizer(new ByteArrayInputStream(data)).setLongMax(MAX_WINDOW_LOG);
    }
}
