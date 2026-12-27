package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GitHub #582: what a real server holds for a UUID while {@code uuidRepresentation} is configured. The server compares
 * with {@code $toUUID}, which is binary subtype 4.
 */
@Tag("core")
public class UuidStoredFormTest extends MultiDriverTestBase {

    @Embedded
    public static class Inner {
        public UUID u;
    }

    @Entity
    public static class UuidHolder {
        @Id
        public MorphiumId id;
        public UUID u;
        public Inner inner;
        public List<UUID> lst;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    @SuppressWarnings("deprecation")
    public void aUuidIsStoredAsSubtype4(Morphium morphium) throws Exception {
        try (morphium) {
            Assumptions.assumeFalse(isInMemoryBacked(morphium), "needs a MongoDB");
            Map<String, Object> buildInfo = morphium.runCommand("buildInfo", "none", Doc.of("buildInfo", 1)).get(0);
            int major = Integer.parseInt(buildInfo.get("version").toString().split("\\.")[0]);
            Assumptions.assumeTrue(major >= 8, "$toUUID needs MongoDB 8.0");

            var cfg = morphium.getConfig().createCopy();
            cfg.driverSettings().setUuidRepresentation("JAVA_LEGACY");

            try (Morphium m = new Morphium(cfg)) {
                m.dropCollection(UuidHolder.class);
                UUID uuid = UUID.randomUUID();
                UuidHolder holder = new UuidHolder();
                holder.u = uuid;
                holder.inner = new Inner();
                holder.inner.u = uuid;
                holder.lst = List.of(uuid);
                m.store(holder);
                Object expected = Doc.of("$toUUID", uuid.toString());

                for (Object stored : new Object[] {"$u", "$inner.u", Doc.of("$arrayElemAt", List.of("$lst", 0))}) {
                    long found = m.createQueryFor(UuidHolder.class).rawQuery(Doc.of("$expr", Doc.of("$eq", List.of(stored, expected)))).countAll();
                    assertThat(found).as("%s", stored).isEqualTo(1);
                }
            }
        }
    }
}
