package de.caluga.test.morphium.failover;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Only one test class at a time steps down the primary of the replica set in {@code morphium.uri}. runtests.sh runs classes in parallel JVMs, hence a
 * file lock.
 */
public class ReplicaSetLock implements BeforeAllCallback, AfterAllCallback {

    private FileChannel channel;
    private FileLock lock;

    @Override
    public void beforeAll(ExtensionContext context) throws Exception {
        String name = "morphium-failover-" + Integer.toHexString(System.getProperty("morphium.uri", "").hashCode()) + ".lock";
        channel = FileChannel.open(Path.of(System.getProperty("java.io.tmpdir"), name), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        lock = channel.lock();
    }

    @Override
    public void afterAll(ExtensionContext context) throws Exception {
        lock.release();
        channel.close();
    }
}
