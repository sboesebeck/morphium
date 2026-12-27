package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.MongoType;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.objectmapping.AtomicIntegerMapper;
import de.caluga.morphium.objectmapping.AtomicLongMapper;
import de.caluga.morphium.objectmapping.LocalDateMapper;
import de.caluga.morphium.objectmapping.LocalTimeMapper;
import de.caluga.morphium.objectmapping.TimestampMapper;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The type mappers of {@code LocalDate}, {@code LocalTime}, {@code Timestamp}, {@code AtomicLong} and {@code AtomicInteger} read every number type a server can hold (#578).
 * A number that does not fit the target (a fraction, NaN, an infinity, out of range) is refused instead of being truncated or wrapped around.
 */
@Tag("core")
public class MapperNumberTypesTest extends MultiDriverTestBase {

    /** beyond the int range, a nano of day, an epoch day and a timestamp alike */
    private static final long BIG = 30_000_000_000L;

    @Entity
    public static class Times {
        @Id
        public String id;
        public LocalDate day;
        public LocalTime time;
        public Timestamp ts;
        public AtomicLong counter;
        public AtomicInteger small;
        public List<AtomicLong> counters;
        public Map<String, AtomicLong> byName;
        public List<AtomicInteger> smalls;
    }

    // ---- unit, no database ---------------------------------------------------------------------------------------------------------------------------------------------------

    @Test
    public void localDateReadsEveryNumberType() {
        LocalDateMapper m = new LocalDateMapper();
        LocalDate expected = LocalDate.ofEpochDay(19000);
        assertAll(
            () -> assertEquals(expected, m.unmarshall(19000)),
            () -> assertEquals(expected, m.unmarshall(19000L)),
            () -> assertEquals(expected, m.unmarshall(19000.0)),
            () -> assertEquals(expected, m.unmarshall(new BigDecimal("19000.00"))),
            () -> assertEquals(expected, m.unmarshall(BigInteger.valueOf(19000))),
            () -> assertEquals(LocalDate.ofEpochDay(3_000_000_000L), m.unmarshall(3.0e9)));
    }

    @Test
    public void localTimeReadsEveryNumberType() {
        LocalTimeMapper m = new LocalTimeMapper();
        LocalTime expected = LocalTime.ofNanoOfDay(1_500_000_000L);
        assertAll(
            () -> assertEquals(expected, m.unmarshall(1_500_000_000)),
            () -> assertEquals(expected, m.unmarshall(1_500_000_000L)),
            () -> assertEquals(expected, m.unmarshall(1.5e9)),
            () -> assertEquals(expected, m.unmarshall(new BigDecimal("1500000000"))),
            () -> assertEquals(LocalTime.ofNanoOfDay(BIG), m.unmarshall((double) BIG)));
    }

    @Test
    public void timestampReadsEveryNumberType() {
        TimestampMapper m = new TimestampMapper();
        Timestamp expected = new Timestamp(1_000_000_000L);
        assertAll(
            () -> assertEquals(expected, m.unmarshall(1_000_000_000)),
            () -> assertEquals(expected, m.unmarshall(1_000_000_000L)),
            () -> assertEquals(expected, m.unmarshall(1.0e9)),
            () -> assertEquals(expected, m.unmarshall(new BigDecimal("1000000000"))),
            () -> assertEquals(new Timestamp(BIG), m.unmarshall((double) BIG)));
    }

    @Test
    public void atomicLongReadsEveryNumberType() {
        AtomicLongMapper m = new AtomicLongMapper();
        assertAll(
            () -> assertEquals(5L, m.unmarshall(5).get()),
            () -> assertEquals(5L, m.unmarshall(5L).get()),
            () -> assertEquals(5L, m.unmarshall(5.0).get()),
            () -> assertEquals(5L, m.unmarshall(new BigDecimal("5")).get()),
            () -> assertEquals(BIG, m.unmarshall((double) BIG).get()),
            () -> assertEquals(Long.MIN_VALUE, m.unmarshall(-0x1p63).get()),
            () -> assertEquals(5L, m.unmarshall(Decimal128.parse("5")).get()),
            () -> assertEquals(0L, m.unmarshall(Decimal128.NEGATIVE_ZERO).get()));
    }

    @Test
    public void atomicIntegerReadsEveryNumberType() {
        AtomicIntegerMapper m = new AtomicIntegerMapper();
        assertAll(
            () -> assertEquals(5, m.unmarshall(5).get()),
            () -> assertEquals(5, m.unmarshall(5L).get()),
            () -> assertEquals(5, m.unmarshall(5.0).get()),
            () -> assertEquals(5, m.unmarshall(new BigDecimal("5")).get()),
            () -> assertEquals(Integer.MIN_VALUE, m.unmarshall((double) Integer.MIN_VALUE).get()));
    }

    private static void refused(Executable read, String message) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, read);
        assertEquals(message, e.getMessage());
    }

    @Test
    public void aNumberThatDoesNotFitIsRefused() {
        assertAll(
            () -> assertNoNumber(new LocalDateMapper()::unmarshall, "epoch day"),
            () -> assertNoNumber(new LocalTimeMapper()::unmarshall, "nano of day"),
            () -> assertNoNumber(new TimestampMapper()::unmarshall, "timestamp"),
            () -> assertNoNumber(new AtomicLongMapper()::unmarshall, "long"),
            () -> assertNoNumber(new AtomicIntegerMapper()::unmarshall, "int"));
    }

    private static void assertNoNumber(java.util.function.Function<Object, ?> read, String type) {
        for (Number n : new Number[] {1.5, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, new BigDecimal("1.5"), 1.0e19,
                new BigDecimal("1e19"), BigInteger.TWO.pow(64), Decimal128.NaN, Decimal128.POSITIVE_INFINITY}) {
            refused(() -> read.apply(n), "The number " + n + " is no " + type);
        }
    }

    @Test
    public void aNumberOutsideTheRangeOfTheTargetIsRefused() {
        assertAll(
            () -> refused(() -> new AtomicIntegerMapper().unmarshall(3_000_000_000L), "The number 3000000000 is no int"),
            () -> refused(() -> new AtomicIntegerMapper().unmarshall(3.0e9), "The number 3.0E9 is no int"),
            () -> refused(() -> new LocalTimeMapper().unmarshall(-1), "The number -1 is no nano of day"),
            () -> refused(() -> new LocalTimeMapper().unmarshall(86_400_000_000_000L), "The number 86400000000000 is no nano of day"),
            () -> refused(() -> new LocalDateMapper().unmarshall(Long.MAX_VALUE), "The number " + Long.MAX_VALUE + " is no epoch day"));
    }

    /** a value that is no number keeps the exception it had: the value parity expectations pin it */
    @Test
    public void aValueThatIsNoNumberStillRaisesClassCastException() {
        assertAll(
            () -> assertThrows(ClassCastException.class, () -> new LocalDateMapper().unmarshall("1")),
            () -> assertThrows(ClassCastException.class, () -> new LocalTimeMapper().unmarshall("1")),
            () -> assertThrows(ClassCastException.class, () -> new TimestampMapper().unmarshall(new Date())),
            () -> assertThrows(ClassCastException.class, () -> new AtomicLongMapper().unmarshall("1")),
            () -> assertThrows(ClassCastException.class, () -> new AtomicIntegerMapper().unmarshall("1")));
    }

    // ---- the type conversion (containers, setValue) -----------------------------------------------------------------------------------------------------------------------------

    @Test
    public void theTypeConversionKeepsALongForAtomicLong() {
        assertEquals(3_000_000_000L, ((AtomicLong) AnnotationAndReflectionHelper.convertType(3_000_000_000L, "counter", AtomicLong.class)).get());
        assertEquals(5, ((AtomicInteger) AnnotationAndReflectionHelper.convertType(5.0, "small", AtomicInteger.class)).get());
    }

    @Test
    public void theTypeConversionRefusesWhatDoesNotFit() {
        assertAll(
            () -> refused(() -> AnnotationAndReflectionHelper.convertType(3_000_000_000L, "small", AtomicInteger.class), "The number 3000000000 is no int"),
            () -> refused(() -> AnnotationAndReflectionHelper.convertType(1.5, "small", AtomicInteger.class), "The number 1.5 is no int"),
            () -> refused(() -> AnnotationAndReflectionHelper.convertType(1.5, "counter", AtomicLong.class), "The number 1.5 is no long"));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void setValueOfAPlainFieldKeepsTheLong(Morphium m) {
        try (m) {
            Times t = new Times();
            m.getARHelper().setValue(t, 3_000_000_000L, "counter");
            assertEquals(3_000_000_000L, t.counter.get());
            assertThrows(IllegalArgumentException.class, () -> m.getARHelper().setValue(t, 3_000_000_000L, "small"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void longsInContainersAreNotTruncated(Morphium m) throws Exception {
        try (m) {
            store(m);
            rawSet(m, Doc.of(field(m, "counter"), 3_000_000_000L,
                             field(m, "counters"), List.of(3_000_000_000L, 5),
                             field(m, "byName"), Doc.of("a", 3_000_000_000L),
                             field(m, "smalls"), List.of(7L, 8.0)));
            Times t = read(m);
            assertAll(
                () -> assertEquals(3_000_000_000L, t.counter.get(), "plain field"),
                () -> assertEquals(List.of(3_000_000_000L, 5L), t.counters.stream().map(AtomicLong::get).toList(), "List<AtomicLong>"),
                () -> assertEquals(3_000_000_000L, t.byName.get("a").get(), "Map<String, AtomicLong>"),
                () -> assertEquals(List.of(7, 8), t.smalls.stream().map(AtomicInteger::get).toList(), "List<AtomicInteger>"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aLongBeyondTheIntRangeInAListIsRefused(Morphium m) throws Exception {
        try (m) {
            store(m);
            rawSet(m, Doc.of(field(m, "smalls"), List.of(3_000_000_000L)));
            RuntimeException e = assertThrows(RuntimeException.class, () -> read(m));
            Throwable cause = e;

            while (cause.getCause() != null) {
                cause = cause.getCause();
            }

            assertEquals("The number 3000000000 is no int", cause.getMessage());
        }
    }

    private static String field(Morphium m, String javaField) {
        return m.getARHelper().getMongoFieldName(Times.class, javaField);
    }

    /** a raw {@code $set} on the document "t": the values reach the server as they are */
    private static void rawSet(Morphium m, Map<String, Object> values) throws Exception {
        UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(Times.class));

        try {
            upd.addUpdate(Doc.of("_id", "t"), Doc.of("$set", values), null, false, false, null, null, null);
            upd.execute();
        } finally {
            upd.releaseConnection();
        }
    }

    // ---- through a driver ----------------------------------------------------------------------------------------------------------------------------------------------------

    private static void store(Morphium m) {
        m.dropCollection(Times.class);
        Times t = new Times();
        t.id = "t";
        t.day = LocalDate.ofEpochDay(1);
        t.time = LocalTime.ofNanoOfDay(1);
        t.ts = new Timestamp(1);
        t.counter = new AtomicLong(1);
        t.small = new AtomicInteger(1);
        m.store(t);
    }

    /** writes the number as it is (an Integer stays an int32, a Double a double) and proves with {@code $type} that the server holds that type */
    private static void overwrite(Morphium m, String field, Number value, MongoType type) {
        m.createQueryFor(Times.class).f("_id").eq("t").set(field, value);
        assertEquals(1, m.createQueryFor(Times.class).f("_id").eq("t").f(field).type(type).countAll(), "stored type of " + field);
    }

    private static Times read(Morphium m) {
        Times t = m.createQueryFor(Times.class).f("_id").eq("t").get();
        assertNotNull(t);
        return t;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storedInt32IsRead(Morphium m) {
        try (m) {
            for (boolean bsonDate : new boolean[] {false, true}) {
                m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(bsonDate);
                store(m);
                overwrite(m, "day", 19000, MongoType.INTEGER);
                overwrite(m, "time", 1_500_000_000, MongoType.INTEGER);
                overwrite(m, "ts", 1_000_000_000, MongoType.INTEGER);
                overwrite(m, "counter", 7, MongoType.INTEGER);
                overwrite(m, "small", 8, MongoType.INTEGER);
                Times t = read(m);
                assertEquals(LocalDate.ofEpochDay(19000), t.day);
                assertEquals(LocalTime.ofNanoOfDay(1_500_000_000L), t.time);
                assertEquals(new Timestamp(1_000_000_000L), t.ts);
                assertEquals(7L, t.counter.get());
                assertEquals(8, t.small.get());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storedDoubleIsRead(Morphium m) {
        try (m) {
            for (boolean bsonDate : new boolean[] {false, true}) {
                m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(bsonDate);
                store(m);
                overwrite(m, "time", (double) BIG, MongoType.DOUBLE);
                overwrite(m, "ts", (double) BIG, MongoType.DOUBLE);
                Times t = read(m);
                assertEquals(LocalTime.ofNanoOfDay(BIG), t.time);
                assertEquals(new Timestamp(BIG), t.ts);
            }
        }
    }
}
