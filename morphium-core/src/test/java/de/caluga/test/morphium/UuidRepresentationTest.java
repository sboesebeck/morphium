package de.caluga.test.morphium;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.BsonEncoder;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GitHub #582: the UUID representation setting has no effect. A UUID is written as binary subtype 4, and a configured
 * other value is named in one warning.
 */
@Tag("core")
public class UuidRepresentationTest {

    @SuppressWarnings("deprecation")
    private static List<ILoggingEvent> warningsFor(String representation) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("gh582");
        cfg.driverSettings().setDriverName(InMemoryDriver.driverName).setUuidRepresentation(representation);
        Logger logger = (Logger) LoggerFactory.getLogger(Morphium.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);

        try (Morphium m = new Morphium(cfg)) {
            // once per instance, a new configuration on the same instance does not repeat it
            m.reconnectToDb("gh582_other");
        } finally {
            logger.detachAppender(appender);
        }

        return appender.list.stream().filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("uuidRepresentation")).toList();
    }

    @Test
    public void aValueOtherThanStandardIsWarnedOnce() {
        assertThat(warningsFor("JAVA_LEGACY")).hasSize(1);
        assertThat(warningsFor("JAVA_LEGACY").get(0).getFormattedMessage()).contains("JAVA_LEGACY", "subtype 4");
    }

    @Test
    public void noWarningForNullBlankOrStandard() {
        for (String value : new String[] {null, "", "  ", "STANDARD", "standard"}) {
            assertThat(warningsFor(value)).as("%s", value).isEmpty();
        }
    }

    @Test
    public void theEncoderWritesSubtype4AlsoNestedAndInAList() {
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        byte[] bytes = BsonEncoder.encodeDocument(Doc.of("u", uuid, "inner", Doc.of("u", uuid), "lst", List.of(uuid)));
        // a binary of 16 bytes: length, subtype 4, the UUID big endian
        String binary = "10000000" + "04" + "00112233445566778899aabbccddeeff";

        assertThat(HexFormat.of().formatHex(bytes).split(binary, -1)).hasSize(4);
    }
}
