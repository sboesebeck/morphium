package de.caluga.test.morphium;

import static org.assertj.core.api.Assertions.assertThat;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * #394: the retry pair of the config reaches the driver. Before the fix the pair was read only
 * by the ChangeStreamMonitor and the SequenceGenerator, so {@code cfg.connectionSettings()
 * .setRetriesOnNetworkError(10)} silently left the driver at its own 5/100 ms - a reader of
 * the production deployment guide could not have known that.
 *
 * <p>The driver's own pair is unchanged and still settable directly (PoppyDB's
 * ReplicationManager and ElectionNetworkClient do), it is just not the only pair any more.
 */
@Tag("core")
public class RetrySettingsSingleSourceTest {

    @Test
    public void theConfigPairReachesTheDriver() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.driverSettings().setDriverName("InMemDriver");
        cfg.connectionSettings().setDatabase("retry_settings_test");
        cfg.connectionSettings().setRetriesOnNetworkError(10);
        cfg.connectionSettings().setSleepBetweenNetworkErrorRetries(250);

        try (Morphium m = new Morphium(cfg)) {
            assertThat(m.getDriver().getRetriesOnNetworkError())
                    .as("cfg.connectionSettings().setRetriesOnNetworkError must reach the driver")
                    .isEqualTo(10);
            assertThat(m.getDriver().getSleepBetweenErrorRetries())
                    .as("cfg.connectionSettings().setSleepBetweenNetworkErrorRetries must reach the driver")
                    .isEqualTo(250);
        }
    }

    @Test
    public void theDefaultsAreTheOnesTheDriverHad() {
        // #394: no installation silently changes its retry behaviour - the config pair now
        // feeds the driver, so its defaults must be the driver's old 5/100 ms, not 1/1000
        MorphiumConfig cfg = new MorphiumConfig();
        assertThat(cfg.connectionSettings().getRetriesOnNetworkError())
                .as("the config default is the driver's 5, so wiring it up changes nothing")
                .isEqualTo(5);
        assertThat(cfg.connectionSettings().getSleepBetweenNetworkErrorRetries())
                .as("the config default is the driver's 100 ms, not 1000")
                .isEqualTo(100);
        // the watch re-registration pause keeps its own, longer default
        assertThat(cfg.connectionSettings().getChangeStreamReRegistrationPause())
                .as("the ChangeStreamMonitor pause is its own setting (#394), 1 s as before")
                .isEqualTo(1000);
    }

    @Test
    public void theTestConfigDefaultsEnableBothRetryFlags() {
        MorphiumConfig cfg = de.caluga.test.support.TestConfig.load();
        assertThat(cfg.driverSettings().isRetryReads())
                .as("the retry flags work since #293 - tests must run with the 7.0 defaults, not with retries off")
                .isTrue();
        assertThat(cfg.driverSettings().isRetryWrites()).isTrue();
    }

    @Test
    public void theDriverPairStaysSettableDirectly() {
        // PoppyDB's ReplicationManager sets the driver pair directly after construction
        // (config.connectionSettings().setRetriesOnNetworkError(3) then
        // getDriver().setRetriesOnNetworkError(3).setSleepBetweenErrorRetries(500))
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.driverSettings().setDriverName("InMemDriver");
        cfg.connectionSettings().setDatabase("retry_settings_test");

        try (Morphium m = new Morphium(cfg)) {
            m.getDriver().setRetriesOnNetworkError(3).setSleepBetweenErrorRetries(500);
            assertThat(m.getDriver().getRetriesOnNetworkError()).isEqualTo(3);
            assertThat(m.getDriver().getSleepBetweenErrorRetries()).isEqualTo(500);
            // and the config is untouched by it - the two layers stay independent once set
            assertThat(cfg.connectionSettings().getRetriesOnNetworkError()).isEqualTo(5);
        }
    }
}
