package de.caluga.test.morphium;

import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnectDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code driverClass} / {@code driver_class} in a properties based config must select that driver.
 * It used to call the instance method {@code getName()} statically via reflection, which always
 * failed and silently fell back to the {@link PooledDriver} - a test config meant to run in memory
 * then tried to reach a real MongoDB.
 */
@Tag("inmemory")
public class MorphiumConfigDriverClassTest {

    private static String driverName(String prefix, Properties p) {
        return new MorphiumConfig(prefix, p).driverSettings().getDriverName();
    }

    @Test
    public void prefixedDriverClassSelectsThatDriver() {
        Properties p = new Properties();
        p.put("app.driverClass", InMemoryDriver.class.getName());

        assertThat(driverName("app", p)).isEqualTo(InMemoryDriver.driverName);
    }

    @Test
    public void unprefixedSnakeCaseDriverClassSelectsThatDriver() {
        Properties p = new Properties();
        p.put("driver_class", SingleMongoConnectDriver.class.getName());

        assertThat(driverName(null, p)).isEqualTo(SingleMongoConnectDriver.driverName);
    }

    @Test
    public void anExplicitDriverNameWinsOverDriverClass() {
        Properties p = new Properties();
        p.put("app.driverClass", InMemoryDriver.class.getName());
        p.put("app.driverName", SingleMongoConnectDriver.driverName);

        assertThat(driverName("app", p)).isEqualTo(SingleMongoConnectDriver.driverName);
    }

    @Test
    public void aDriverNameOfAnotherPrefixDoesNotOverrideDriverClass() {
        Properties p = new Properties();
        p.put("driverName", SingleMongoConnectDriver.driverName);
        p.put("app.driverClass", InMemoryDriver.class.getName());

        assertThat(driverName("app", p)).isEqualTo(InMemoryDriver.driverName);
    }

    @Test
    public void anUnknownDriverClassFallsBackToThePooledDriver() {
        Properties p = new Properties();
        p.put("app.driverClass", "de.example.NoSuchDriver");

        assertThat(driverName("app", p)).isEqualTo(PooledDriver.driverName);
    }
}
