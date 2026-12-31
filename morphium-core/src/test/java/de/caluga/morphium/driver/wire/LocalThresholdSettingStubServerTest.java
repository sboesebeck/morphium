package de.caluga.morphium.driver.wire;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.config.CollectionCheckSettings;

/** #625: driverSettings().setLocalThreshold() reaches the driver; it is off by default. */
@Tag("core")
@Timeout(30)
public class LocalThresholdSettingStubServerTest {

    private int thresholdOfTheDriver(Integer configured) throws Exception {
        try (ScriptedStubServer server = new ScriptedStubServer()) {
            MorphiumConfig cfg = new MorphiumConfig();
            cfg.connectionSettings().setDatabase("testdb");
            cfg.clusterSettings().addHostToSeed(server.address());
            cfg.driverSettings().setDriverName(PooledDriver.driverName);
            // the stub has no collections to check
            cfg.collectionCheckSettings().setIndexCheck(CollectionCheckSettings.IndexCheck.NO_CHECK)
               .setCappedCheck(CollectionCheckSettings.CappedCheck.NO_CHECK);

            if (configured != null) {
                cfg.driverSettings().setLocalThreshold(configured);
            }

            try (Morphium m = new Morphium(cfg)) {
                return m.getDriver().getLocalThreshold();
            }
        }
    }

    @Test
    public void configuredThresholdReachesTheDriver() throws Exception {
        assertThat(thresholdOfTheDriver(25)).isEqualTo(25);
    }

    @Test
    public void thresholdIsOffByDefault() throws Exception {
        assertThat(new MorphiumConfig().driverSettings().getLocalThreshold()).isEqualTo(-1);
        assertThat(thresholdOfTheDriver(null)).isEqualTo(-1);
    }
}
