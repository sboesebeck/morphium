package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.objectmapping.BigIntegerTypeMapper;
import de.caluga.morphium.objectmapping.ByteMapper;
import de.caluga.morphium.objectmapping.CharacterMapper;
import de.caluga.morphium.objectmapping.InstantMapper;
import de.caluga.morphium.objectmapping.LocalDateTimeMapper;
import de.caluga.morphium.objectmapping.SingleValueMapper;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * GitHub #589: a stored number is read as its value or refused, never reinterpreted, truncated or wrapped around.
 */
@Tag("core")
public class MapperNumberBoundsTest extends MultiDriverTestBase {

    public record ShortValue(short v) {}

    public record ByteValue(byte v) {}

    public record FloatValue(float v) {}

    public record DoubleValue(double v) {}

    public record CharValue(char v) {}

    public record IntValue(int v) {}

    public record LongValue(Long v) {}

    @Entity
    public static class Big {
        @Id
        public String id;
        public BigInteger number;
    }

    @Entity
    public static class Singles {
        @Id
        public String id;
        public ShortValue s;
        public ByteValue b;
        public FloatValue f;
        public DoubleValue d;
        public CharValue c;
        public IntValue i;
        public LongValue l;
    }

    @Test
    public void bigIntegerReadsAStoredNumberAsItsValue() {
        BigIntegerTypeMapper m = new BigIntegerTypeMapper();
        BigInteger expected = BigInteger.valueOf(31);
        assertAll(
            () -> assertEquals(expected, m.unmarshall(31)),
            () -> assertEquals(expected, m.unmarshall(31L)),
            () -> assertEquals(expected, m.unmarshall(31.0)),
            () -> assertEquals(expected, m.unmarshall(new BigDecimal("31.00"))),
            () -> assertEquals(expected, m.unmarshall(expected)),
            () -> assertEquals(new BigInteger("100000000000000000000"), m.unmarshall(1.0e20)),
            () -> assertEquals(new BigInteger("123456789012345678901234567890"), m.unmarshall(new BigDecimal("123456789012345678901234567890"))),
            () -> assertEquals(expected, m.unmarshall(Decimal128.parse("31"))),
            () -> assertEquals(BigInteger.ZERO, m.unmarshall(Decimal128.NEGATIVE_ZERO)));
    }

    @Test
    public void bigIntegerRefusesWhatIsNoInteger() {
        BigIntegerTypeMapper m = new BigIntegerTypeMapper();

        for (Object value : new Object[] {1.5, Double.NaN, Double.POSITIVE_INFINITY, new BigDecimal("0.5"), Decimal128.NaN, Decimal128.NEGATIVE_INFINITY}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> m.unmarshall(value), String.valueOf(value));
            assertEquals("The number " + value + " is no integer", e.getMessage());
        }
    }

    @Test
    public void bigIntegerKeepsReadingTheHexForms() {
        BigIntegerTypeMapper m = new BigIntegerTypeMapper();
        assertEquals(BigInteger.valueOf(49), m.unmarshall("31"));
        assertEquals(BigInteger.valueOf(49), m.unmarshall(Map.of("type", "biginteger", "value", "31")));
    }

    @Test
    public void singleValueRefusesWhatDoesNotFit() {
        refused(SingleValueMapper.of(IntValue.class), 3_000_000_000L);
        refused(SingleValueMapper.of(IntValue.class), 1.5);
        refused(SingleValueMapper.of(LongValue.class), 1.5);
        refused(SingleValueMapper.of(LongValue.class), 1.0e19);
        refused(SingleValueMapper.of(ShortValue.class), 40_000);
        refused(SingleValueMapper.of(ByteValue.class), 200);
        refused(SingleValueMapper.of(FloatValue.class), 1.0e39);
        refused(SingleValueMapper.of(FloatValue.class), 16_777_217);
        refused(SingleValueMapper.of(DoubleValue.class), 9_007_199_254_740_993L);
        refused(SingleValueMapper.of(DoubleValue.class), new BigDecimal("1E+400"));
        refused(SingleValueMapper.of(CharValue.class), 1.5);
        refused(SingleValueMapper.of(CharValue.class), 65_536);
    }

    @Test
    public void singleValueConvertsWhatFits() {
        assertAll(
            () -> assertEquals(new ShortValue((short) 7), SingleValueMapper.of(ShortValue.class).unmarshall(7)),
            () -> assertEquals(new ByteValue((byte) 7), SingleValueMapper.of(ByteValue.class).unmarshall(7L)),
            () -> assertEquals(new FloatValue(0.1f), SingleValueMapper.of(FloatValue.class).unmarshall(0.1)),
            () -> assertEquals(new FloatValue(Float.NaN), SingleValueMapper.of(FloatValue.class).unmarshall(Double.NaN)),
            () -> assertEquals(new DoubleValue(0.1), SingleValueMapper.of(DoubleValue.class).unmarshall(new BigDecimal("0.1000000000000000000001"))),
            () -> assertEquals(new DoubleValue(9_007_199_254_740_992d), SingleValueMapper.of(DoubleValue.class).unmarshall(9_007_199_254_740_992L)),
            () -> assertEquals(new CharValue('A'), SingleValueMapper.of(CharValue.class).unmarshall(65)),
            () -> assertEquals(new CharValue('A'), SingleValueMapper.of(CharValue.class).unmarshall("A")),
            () -> assertEquals(new IntValue(5), SingleValueMapper.of(IntValue.class).unmarshall(5.0)),
            () -> assertEquals(new LongValue(5L), SingleValueMapper.of(LongValue.class).unmarshall(5)));
    }

    @Test
    public void characterRefusesAFraction() {
        CharacterMapper m = new CharacterMapper();
        assertThrows(IllegalArgumentException.class, () -> m.unmarshall(1.5));
        assertThrows(IllegalArgumentException.class, () -> m.unmarshall(new BigDecimal("65.000000000000000001")));
        assertEquals('A', m.unmarshall(65.0));
    }

    @Test
    public void byteReadsTheIntegerOfTheDecoder() {
        ByteMapper m = new ByteMapper();
        assertEquals((byte) 7, m.unmarshall(7));
        assertEquals((byte) -128, m.unmarshall(-128L));
        assertThrows(IllegalArgumentException.class, () -> m.unmarshall(128));
        assertThrows(IllegalArgumentException.class, () -> m.unmarshall(1.5));
    }

    @Test
    public void javaTimeMembersMustBeWholeNumbers() {
        InstantMapper instant = new InstantMapper();
        LocalDateTimeMapper ldt = new LocalDateTimeMapper();
        assertAll(
            () -> assertThrows(IllegalArgumentException.class, () -> instant.unmarshall(Doc.of("seconds", 1.5, "nanos", 0))),
            () -> assertThrows(IllegalArgumentException.class, () -> instant.unmarshall(Doc.of("seconds", 1, "nanos", 1.5))),
            () -> assertThrows(IllegalArgumentException.class, () -> instant.unmarshall(Doc.of("seconds", 1, "nanos", 4_294_967_296L))),
            () -> assertThrows(IllegalArgumentException.class, () -> ldt.unmarshall(Doc.of("sec", 1.5, "n", 0))),
            () -> assertThrows(IllegalArgumentException.class, () -> ldt.unmarshall(Doc.of("sec", 1, "n", 1.5))),
            () -> assertEquals(Instant.ofEpochSecond(1, 2), instant.unmarshall(Doc.of("seconds", 1.0, "nanos", 2L))),
            () -> assertEquals(LocalDateTime.ofEpochSecond(1, 2, ZoneOffset.UTC), ldt.unmarshall(Doc.of("sec", 1.0, "n", 2L))));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void bigIntegerFieldReadsANumberOfAnotherWriter(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Big.class);
            Big b = new Big();
            b.id = "b";
            b.number = BigInteger.valueOf(31);
            m.store(b);
            assertEquals(BigInteger.valueOf(31), readBig(m), "written by Morphium");

            for (Object stored : List.of(31, 31L, 31.0, new BigDecimal("31"))) {
                rawSet(m, Big.class, "b", Doc.of("number", stored));
                assertEquals(BigInteger.valueOf(31), readBig(m), "stored " + stored.getClass().getSimpleName());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void singleValueComponentsAreReadBack(Morphium m) {
        try (m) {
            registerSingles(m);

            try {
                m.dropCollection(Singles.class);
                Singles s = new Singles();
                s.id = "s";
                s.s = new ShortValue((short) 300);
                s.b = new ByteValue((byte) -3);
                s.f = new FloatValue(1.25f);
                s.d = new DoubleValue(2.5);
                s.c = new CharValue('x');
                s.i = new IntValue(4);
                s.l = new LongValue(5L);
                m.store(s);
                Singles r = m.createQueryFor(Singles.class).f("_id").eq("s").get();
                assertAll(
                    () -> assertEquals(s.s, r.s),
                    () -> assertEquals(s.b, r.b),
                    () -> assertEquals(s.f, r.f),
                    () -> assertEquals(s.d, r.d),
                    () -> assertEquals(s.c, r.c),
                    () -> assertEquals(s.i, r.i),
                    () -> assertEquals(s.l, r.l));
            } finally {
                for (Class<?> c : List.of(ShortValue.class, ByteValue.class, FloatValue.class, DoubleValue.class, CharValue.class, IntValue.class, LongValue.class)) {
                    m.getMapper().deregisterCustomMapperFor(c);
                }
            }
        }
    }

    private static void registerSingles(Morphium m) {
        m.getMapper().registerCustomMapperFor(ShortValue.class, SingleValueMapper.of(ShortValue.class));
        m.getMapper().registerCustomMapperFor(ByteValue.class, SingleValueMapper.of(ByteValue.class));
        m.getMapper().registerCustomMapperFor(FloatValue.class, SingleValueMapper.of(FloatValue.class));
        m.getMapper().registerCustomMapperFor(DoubleValue.class, SingleValueMapper.of(DoubleValue.class));
        m.getMapper().registerCustomMapperFor(CharValue.class, SingleValueMapper.of(CharValue.class));
        m.getMapper().registerCustomMapperFor(IntValue.class, SingleValueMapper.of(IntValue.class));
        m.getMapper().registerCustomMapperFor(LongValue.class, SingleValueMapper.of(LongValue.class));
    }

    private static BigInteger readBig(Morphium m) {
        return m.createQueryFor(Big.class).f("_id").eq("b").get().number;
    }

    private static <T> void refused(SingleValueMapper<T> mapper, Object value) {
        assertThrows(IllegalArgumentException.class, () -> mapper.unmarshall(value), "stored " + value);
    }

    private static void rawSet(Morphium m, Class<?> type, String id, Map<String, Object> values) throws Exception {
        UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type));

        try {
            upd.addUpdate(Doc.of("_id", id), Doc.of("$set", values), null, false, false, null, null, null);
            upd.execute();
        } finally {
            upd.releaseConnection();
        }
    }
}
