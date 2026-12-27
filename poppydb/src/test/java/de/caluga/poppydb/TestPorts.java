package de.caluga.poppydb;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Ports for test servers. They lie below the ephemeral range of macOS and Linux, so neither bind(0) nor an
 * outgoing connection takes one between next() and the bind of the server.
 * <p>
 * Each JVM owns one block of the range by keeping the first port of that block bound.
 * <p>
 * Uses only the JDK, TestPortsTest starts it in a second JVM with nothing else on the class path.
 */
public class TestPorts implements AutoCloseable {

    private static final int FIRST = 20000;
    private static final int LAST = 26999;
    private static final int BLOCK_SIZE = 200;

    // holds the lock socket for the life of the JVM, the lock ends with the process
    private static TestPorts shared;

    private final ServerSocket lock;
    private final int blockStart;
    private final int blockSize;
    private int offset;

    TestPorts(int first, int last, int blockSize) {
        this.blockSize = blockSize;
        int blocks = (last - first + 1) / blockSize;
        // surefire starts one JVM per class: random starts keep consecutive classes on different numbers
        int startBlock = ThreadLocalRandom.current().nextInt(blocks);
        ServerSocket claimed = null;
        int claimedStart = 0;

        for (int i = 0; i < blocks && claimed == null; i++) {
            claimedStart = first + ((startBlock + i) % blocks) * blockSize;

            try {
                claimed = bindLoopback(claimedStart);
            } catch (IOException e) {
                // taken by another JVM
            }
        }

        if (claimed == null) {
            throw new IllegalStateException("no free port block in " + first + "-" + last);
        }

        lock = claimed;
        blockStart = claimedStart;
        offset = ThreadLocalRandom.current().nextInt(blockSize - 1);
    }

    public static synchronized int next() {
        if (shared == null) {
            shared = new TestPorts(FIRST, LAST, BLOCK_SIZE);
        }

        return shared.take();
    }

    synchronized int take() {
        for (int i = 0; i < blockSize - 1; i++) {
            // + 1: the first port of the block is the lock
            int port = blockStart + 1 + offset;
            offset = (offset + 1) % (blockSize - 1);

            if (isFree(port)) {
                return port;
            }
        }

        throw new IllegalStateException("no free port in block " + blockStart + "-" + (blockStart + blockSize - 1));
    }

    @Override
    public void close() throws IOException {
        lock.close();
    }

    private static boolean isFree(int port) {
        // macOS needs both probes: a bind on one of the two addresses does not see a listener on the other
        try (ServerSocket wildcard = new ServerSocket(port)) {
            // closed again before the loopback probe
        } catch (IOException e) {
            return false;
        }

        try (ServerSocket loopback = bindLoopback(port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static ServerSocket bindLoopback(int port) throws IOException {
        return new ServerSocket(port, 50, InetAddress.getByAddress(new byte[] {127, 0, 0, 1}));
    }

    /** Prints one port, optionally of the range given as first, last and block size. */
    public static void main(String[] args) throws IOException {
        if (args.length == 0) {
            System.out.println(next());
            return;
        }

        try (TestPorts ports = new TestPorts(Integer.parseInt(args[0]), Integer.parseInt(args[1]),
                Integer.parseInt(args[2]))) {
            System.out.println(ports.take());
        }
    }
}
