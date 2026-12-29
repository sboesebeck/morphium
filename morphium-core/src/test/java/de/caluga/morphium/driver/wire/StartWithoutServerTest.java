package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.net.ServerSocket;
import java.time.Duration;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.config.CollectionCheckSettings.IndexCheck;

/**
 * GitHub #587: with a server that is not there every operation waits until the host is removed from the pool, which is right for one operation. The checks at the start
 * must not wait that long for each entity class: they stop at the first one that finds no server.
 */
@Tag("driver")
public class StartWithoutServerTest {

    @Test
    public void theChecksAtTheStartStopWhenThereIsNoServer() throws Exception {
        MorphiumConfig cfg = configWithoutServer();

        // the test class path has hundreds of entities, each of them took about 6 seconds
        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            try (Morphium morphium = new Morphium(cfg)) {
                assertThat(morphium.getDriver()).isInstanceOf(PooledDriver.class);
            }
        });
    }

    /** GitHub #615: the passes that create collections and indexes at the start stop as a whole, they do not wait once per entity */
    @Test
    public void createOnStartupStopsWhenThereIsNoServer() throws Exception {
        MorphiumConfig cfg = configWithoutServer();
        cfg.collectionCheckSettings().setIndexCheck(IndexCheck.CREATE_ON_STARTUP).setCappedCheck(CappedCheck.CREATE_ON_WRITE_NEW_COL);

        assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
            try (Morphium morphium = new Morphium(cfg)) {
                assertThat(morphium.getDriver()).isInstanceOf(PooledDriver.class);
            }
        });
    }

    private static MorphiumConfig configWithoutServer() throws Exception {
        int port;

        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }

        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("start_without_server");
        cfg.clusterSettings().setHostSeed("localhost:" + port);
        cfg.connectionSettings().setMaxWaitTime(5000).setRetriesOnNetworkError(1).setSleepBetweenNetworkErrorRetries(100);
        return cfg;
    }
}
