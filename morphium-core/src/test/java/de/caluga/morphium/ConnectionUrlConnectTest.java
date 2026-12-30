package de.caluga.morphium;

import de.caluga.morphium.annotations.Driver;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * #358: what the connection URL says has to reach the driver. Goes through {@code new Morphium(cfg)}; offline, the only
 * server is a local socket on an ephemeral port.
 */
@Tag("core")
public class ConnectionUrlConnectTest {

    /** An InMemoryDriver that is not taken for one, so that it goes the shared-driver way of the network drivers. */
    @Driver(name = UrlTestDriver.driverName, description = "in memory driver that is shared like a network driver")
    public static class UrlTestDriver extends InMemoryDriver {
        public static final String driverName = "UrlTestDriver";
        volatile boolean useSslHandedOver;

        @Override
        public void setUseSSL(boolean useSSL) {
            useSslHandedOver = useSSL;
            super.setUseSSL(useSSL);
        }

        @Override
        public String getName() {
            return driverName;
        }
    }

    private static MorphiumConfig config(String url) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("url_test");
        cfg.clusterSettings().setAtlasUrl(url);
        return cfg;
    }

    @Test
    void tlsOfTheUrlReachesTheDriver() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 10, InetAddress.getByName("127.0.0.1"))) {
            CompletableFuture<Integer> firstByte = new CompletableFuture<>();
            Thread acceptor = Thread.ofPlatform().daemon().start(() -> {
                while (!server.isClosed()) {
                    try (Socket s = server.accept()) {
                        s.setSoTimeout(5000);
                        firstByte.complete(s.getInputStream().read());
                    } catch (IOException e) {
                        // closed at the end of the test
                    }
                }
            });
            MorphiumConfig cfg = config("mongodb://127.0.0.1:" + server.getLocalPort() + "/?tls=true");
            cfg.driverSettings().setDriverName("SingleMongoConnectDriver");
            cfg.connectionSettings().setConnectionTimeout(2000).setMaxWaitTime(1000).setRetriesOnNetworkError(1).setSleepBetweenNetworkErrorRetries(10);
            CompletableFuture<Void> connect = CompletableFuture.runAsync(() -> {
                try {
                    new Morphium(cfg).close();
                } catch (RuntimeException e) {
                    // the server speaks no TLS, only the first byte matters
                }
            });

            assertEquals(0x16, firstByte.get(20, TimeUnit.SECONDS), "a TLS ClientHello was expected");
            connect.get(60, TimeUnit.SECONDS);
        }
    }

    @Test
    void differentUrlsDoNotShareADriver() {
        MorphiumConfig one = config("mongodb://one.invalid:27017");
        MorphiumConfig two = config("mongodb://two.invalid:27017");

        for (MorphiumConfig cfg : new MorphiumConfig[] {one, two}) {
            cfg.driverSettings().setDriverName(UrlTestDriver.driverName);
            cfg.driverSettings().setSharedConnectionPool(true);
        }

        try (Morphium a = new Morphium(one); Morphium b = new Morphium(two)) {
            assertInstanceOf(UrlTestDriver.class, a.getDriver());
            assertNotSame(a.getDriver(), b.getDriver());
        }
    }

    private static MorphiumConfig shared(String url) {
        MorphiumConfig cfg = config(url);
        cfg.driverSettings().setDriverName(UrlTestDriver.driverName);
        cfg.driverSettings().setSharedConnectionPool(true);
        return cfg;
    }

    @Test
    void theUrlIsAlsoResolvedForADriverThatWasSetByHand() {
        MorphiumConfig cfg = config("mongodb://one.invalid:27017/?tls=true");
        UrlTestDriver driver = new UrlTestDriver();

        try (Morphium m = new Morphium()) {
            m.setDriver(driver);
            m.setConfig(cfg);

            assertEquals(List.of("one.invalid:27017"), cfg.clusterSettings().getHostSeed());
            assertTrue(driver.useSslHandedOver);
        }
    }

    @Test
    void aFailedResolutionLeavesTheConfigUnchangedAndCanBeRepeated() {
        MorphiumConfig cfg = shared("mongodb://user:pass@one.invalid:27017/?tls=maybe");
        String before = cfg.toJson();

        for (int attempt = 0; attempt < 2; attempt++) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> new Morphium(cfg));
            assertTrue(e.getMessage().contains("tls"), e.getMessage());
            assertEquals(before, cfg.toJson());
        }

        cfg.clusterSettings().setAtlasUrl("mongodb://user:pass@one.invalid:27017/?tls=true");

        try (Morphium m = new Morphium(cfg)) {
            assertEquals(List.of("one.invalid:27017"), cfg.clusterSettings().getHostSeed());
        }
    }

    @Test
    void aSecondInstanceWithTheSameConfigFindsTheCompleteResult() {
        MorphiumConfig cfg = shared("mongodb://user:pass@one.invalid:27017/?tls=true&replicaSet=rs0");

        try (Morphium a = new Morphium(cfg); Morphium b = new Morphium(cfg)) {
            assertSame(a.getDriver(), b.getDriver());
            assertEquals("admin", cfg.authSettings().getMongoAuthDb());
            assertEquals("pass", cfg.authSettings().getMongoPassword());
            assertEquals("rs0", cfg.clusterSettings().getRequiredReplicaSetName());
            assertTrue(cfg.connectionSettings().isUseSSL());
        }
    }

    @Test
    void theSharedDriverKeyKnowsTlsAndLoginButNotThePassword() {
        String base = "mongodb://MARKERUSER:MARKERPW@one.invalid:27017/";

        try (Morphium m = new Morphium(shared(base))) {
            for (String other : new String[] {
                        base.replace("MARKERUSER", "OTHERUSER"), base + "?tls=true", base + "?authSource=other",
                        base + "?authMechanism=SCRAM-SHA-256", "mongodb://one.invalid:27017/"
                    }) {
                try (Morphium o = new Morphium(shared(other))) {
                    assertNotSame(m.getDriver(), o.getDriver(), other);
                }
            }

            try (Morphium same = new Morphium(shared(base.replace("MARKERPW", "OTHERPW")))) {
                assertSame(m.getDriver(), same.getDriver());
            }
        }
    }

    @Test
    void theLogOfTheSharedDriverShowsNeitherLoginNorPassword() {
        String output = LogCapture.of(() -> {
            try (Morphium m = new Morphium(shared("mongodb://MARKERUSER:MARKERPW@one.invalid:27017/"))) {
                assertNotNull(m.getDriver());
            }
        });

        assertTrue(output.contains("shared driver for key 'one.invalid:27017/url_test'"), output);
        assertFalse(output.contains("MARKERPW"), output);
        assertFalse(output.contains("MARKERUSER"), output);
    }
}
