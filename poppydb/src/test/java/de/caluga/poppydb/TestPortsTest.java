package de.caluga.poppydb;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The tests with own instances use ranges outside of the default range, to leave its blocks alone. */
public class TestPortsTest {

    @Test
    public void numbersAreInRangeAndDistinctWithinOneRound() {
        Set<Integer> seen = new HashSet<>();

        for (int i = 0; i < 199; i++) {
            int port = TestPorts.next();
            assertTrue(port >= 20000 && port <= 26999, "out of range: " + port);
            assertNotEquals(0, (port - 20000) % 200, "lock port returned: " + port);
            assertTrue(seen.add(port), "handed out twice within one round: " + port);
        }
    }

    @Test
    public void theLockPortIsNeverReturnedAfterWrapAround() throws Exception {
        try (TestPorts ports = new TestPorts(28000, 28009, 10)) {
            for (int i = 0; i < 40; i++) {
                int port = ports.take();
                assertTrue(port > 28000 && port <= 28009, "unexpected port " + port);
            }
        }
    }

    @Test
    public void aPortOccupiedOnLoopbackIsSkipped() throws Exception {
        try (TestPorts ports = new TestPorts(28020, 28029, 10);
                ServerSocket busy = new ServerSocket(28023, 50, InetAddress.getByName("127.0.0.1"))) {
            assertSkipped(ports, busy.getLocalPort());
        }
    }

    @Test
    public void aPortOccupiedOnTheWildcardAddressIsSkipped() throws Exception {
        try (TestPorts ports = new TestPorts(28040, 28049, 10);
                ServerSocket busy = new ServerSocket(28043)) {
            assertSkipped(ports, busy.getLocalPort());
        }
    }

    private void assertSkipped(TestPorts ports, int busyPort) {
        for (int i = 0; i < 20; i++) {
            assertNotEquals(busyPort, ports.take());
        }
    }

    @Test
    public void anExhaustedBlockIsNamed() throws Exception {
        try (TestPorts ports = new TestPorts(28060, 28062, 3);
                ServerSocket first = new ServerSocket(28061);
                ServerSocket second = new ServerSocket(28062)) {
            IllegalStateException e = assertThrows(IllegalStateException.class, ports::take);
            assertTrue(e.getMessage().contains("28060-28062"), e.getMessage());
        }
    }

    @Test
    public void noFreeBlockNamesTheRange() throws Exception {
        try (TestPorts first = new TestPorts(28080, 28099, 10);
                TestPorts second = new TestPorts(28080, 28099, 10)) {
            assertNotEquals((first.take() - 28080) / 10, (second.take() - 28080) / 10);
            IllegalStateException e = assertThrows(IllegalStateException.class,
                    () -> new TestPorts(28080, 28099, 10));
            assertTrue(e.getMessage().contains("28080-28099"), e.getMessage());
        }
    }

    @Test
    public void aSecondJvmGetsADifferentBlock() throws Exception {
        // two blocks only, so that the child cannot get another block just by chance
        try (TestPorts ports = new TestPorts(28100, 28119, 10)) {
            int ownBlock = (ports.take() - 28100) / 10;
            int childPort = portFromChildJvm("28100", "28119", "10");
            assertFalse((childPort - 28100) / 10 == ownBlock, "same block in both JVMs: " + childPort);
        }
    }

    private int portFromChildJvm(String... range) throws Exception {
        String java = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        String classPath = new File(TestPorts.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getPath();
        List<String> command = new java.util.ArrayList<>(List.of(java, "-cp", classPath, TestPorts.class.getName()));
        command.addAll(List.of(range));
        Process child = new ProcessBuilder(command).redirectErrorStream(true).start();

        try {
            assertTrue(child.waitFor(30, TimeUnit.SECONDS), "child JVM did not finish");
            String output = readAll(child);
            assertEquals(0, child.exitValue(), output);
            return Integer.parseInt(output.trim());
        } finally {
            child.destroyForcibly();
        }
    }

    private String readAll(Process child) throws IOException {
        return new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    }
}
