package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.encryption.Encrypted;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;


/**
 * MOR-178: an {@code @Encrypted} field of a type that a custom mapper handles (Short, BigDecimal, Instant...) is read back as the type, also inside of a list, a set or a map. The
 * text of the field is JSON, and the values in it were left as the JSON parser reads them.
 */
@Tag("core")
public class EncryptedCustomMappedTypesTest extends MultiDriverTestBase {

    private static final byte[] KEY = "1234567890abcdef".getBytes();

    @Entity(collectionName = "enccustom")
    @NoCache
    public static class Holder {
        @Id
        public String id;
        @Encrypted(keyName = "k")
        public Short aShort;
        @Encrypted(keyName = "k")
        public short aPrimitiveShort;
        @Encrypted(keyName = "k")
        public List<Short> shorts;
        @Encrypted(keyName = "k")
        public Set<Short> shortSet;
        @Encrypted(keyName = "k")
        public Short[] shortArray;
        @Encrypted(keyName = "k")
        public Map<String, Short> shortMap;
        @Encrypted(keyName = "k")
        public BigDecimal decimal;
        @Encrypted(keyName = "k")
        public List<BigDecimal> decimals;
        @Encrypted(keyName = "k")
        public Map<String, BigDecimal> decimalMap;
        @Encrypted(keyName = "k")
        public Instant instant;
        @Encrypted(keyName = "k")
        public List<Instant> instants;
        @Encrypted(keyName = "k")
        public List<LocalDate> dates;
        @Encrypted(keyName = "k")
        public AtomicBoolean flag;
        @Encrypted(keyName = "k")
        public List<Long> longs;
        @Encrypted(keyName = "k")
        public List<Float> floats;
    }

    private static Holder holder() {
        Holder h = new Holder();
        h.aShort = 7;
        h.aPrimitiveShort = 9;
        h.shorts = List.of((short) 1, (short) 2, (short) 30000);
        h.shortSet = Set.of((short) 5);
        h.shortArray = new Short[]{3, 4};
        h.shortMap = Map.of("a", (short) 8);
        h.decimal = new BigDecimal("12.5");
        h.decimals = List.of(new BigDecimal("1.25"), new BigDecimal("3"));
        h.decimalMap = Map.of("a", new BigDecimal("0.5"));
        h.instant = Instant.ofEpochSecond(1700000000, 123456789);
        h.instants = List.of(Instant.ofEpochSecond(1700000000), Instant.ofEpochSecond(1800000000, 5));
        h.dates = List.of(LocalDate.of(2026, 12, 30));
        h.flag = new AtomicBoolean(true);
        h.longs = List.of(1L, 5000000000L);
        h.floats = List.of(1.5f);
        return h;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aCustomMappedTypeIsReadBackAsWritten(Morphium m) throws Exception {
        try (m) {
            m.getEncryptionKeyProvider().setEncryptionKey("k", KEY);
            m.getEncryptionKeyProvider().setDecryptionKey("k", KEY);
            m.clearCollection(Holder.class);
            Holder h = holder();
            m.store(h);

            Holder r = m.createQueryFor(Holder.class).f("_id").eq(h.id).get();
            SoftAssertions soft = new SoftAssertions();
            soft.assertThat(r.aShort).isEqualTo((short) 7);
            soft.assertThat(r.aPrimitiveShort).isEqualTo((short) 9);
            soft.assertThat(r.shorts).containsExactly((short) 1, (short) 2, (short) 30000);
            soft.assertThat(r.shortSet).containsExactly((short) 5);
            soft.assertThat(r.shortArray).containsExactly((short) 3, (short) 4);
            soft.assertThat(r.shortMap).containsEntry("a", (short) 8);
            soft.assertThat(r.decimal).isEqualByComparingTo("12.5");
            soft.assertThat(r.decimals).hasSize(2);
            soft.assertThat(r.decimals.get(0)).isInstanceOf(BigDecimal.class).isEqualByComparingTo("1.25");
            soft.assertThat(r.decimalMap.get("a")).isInstanceOf(BigDecimal.class).isEqualByComparingTo("0.5");
            soft.assertThat(r.instant).isEqualTo(h.instant);
            soft.assertThat(r.instants).containsExactlyElementsOf(h.instants);
            soft.assertThat(r.dates).containsExactly(LocalDate.of(2026, 12, 30));
            soft.assertThat(r.flag).isNotNull();
            soft.assertThat(r.flag.get()).isTrue();
            soft.assertThat(r.longs).containsExactly(1L, 5000000000L);
            soft.assertThat(r.floats).containsExactly(1.5f);
            soft.assertAll();
        }
    }
}
