package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-270: a range on a member of a list, set or array and on a value of a map compares both stored forms, the one of {@code store()} and the one of an update,
 * and is exact at the boundary.
 */
@Tag("core")
public class ContainerRangeQueryTest extends MultiDriverTestBase {
    private static final Instant INSTANT = Instant.ofEpochMilli(1_600_000_000_500L);
    private static final LocalDate DAY = LocalDate.of(2020, 9, 13);

    public enum Color {
        RED, BLUE
    }

    /** stored by a mapper of the application as a document */
    public static class Money {
        public long cents;

        public Money() {
        }

        public Money(long cents) {
            this.cents = cents;
        }
    }

    public static class MoneyMapper implements MorphiumTypeMapper<Money> {
        @Override
        public Object marshall(Money o) {
            return new LinkedHashMap<>(Map.of("cents", o.cents));
        }

        @Override
        public Money unmarshall(Object d) {
            return d == null ? null : new Money(((Number) ((Map<?, ?>) d).get("cents")).longValue());
        }
    }

    @Entity(collectionName = "crq_doc")
    public static class Crq {
        @Id
        public String id;
        public Instant when;
        public List<Instant> instants;
        public List<LocalDateTime> stamps;
        public List<LocalDate> days;
        public List<LocalTime> times;
        public List<BigDecimal> decimals;
        public List<Character> letters;
        public List<Timestamp> timestamps;
        public List<AtomicLong> longs;
        public Set<Instant> instantSet;
        public Instant[] array;
        public Map<String, Instant> typed;
        public Map<String, LocalDate> typedDays;
        public List<Integer> numbers;
        public List<Object> objects;
        public Map<String, Object> payload;
        public List<Money> monies;
        public List<Color> colors;
        public int hits;
    }

    @Entity(collectionName = "crq_cached")
    @Cache(timeout = 60000)
    public static class Cached {
        @Id
        public String id;
        public List<LocalDate> days;
    }

    /** one member type: the field or map path, its element path, and a value below, at and above the bound */
    private record Case(String path, Object lo, Object eq, Object hi) {
    }

    private static List<Case> cases() {
        LocalDateTime stamp = LocalDateTime.of(2020, 9, 13, 12, 0, 0, 500_000_000);
        LocalTime time = LocalTime.of(12, 0, 30);
        return List.of(
                   new Case("instants", INSTANT.minusMillis(1), INSTANT, INSTANT.plusMillis(1)),
                   new Case("stamps", stamp.minusNanos(1_000_000), stamp, stamp.plusNanos(1_000_000)),
                   new Case("days", DAY.minusDays(1), DAY, DAY.plusDays(1)),
                   new Case("times", time.minusSeconds(1), time, time.plusSeconds(1)),
                   new Case("decimals", new BigDecimal("12.25"), new BigDecimal("12.5"), new BigDecimal("12.75")),
                   new Case("letters", 'a', 'b', 'c'),
                   new Case("timestamps", new Timestamp(1_600_000_000_000L), new Timestamp(1_600_000_001_000L), new Timestamp(1_600_000_002_000L)),
                   new Case("longs", new AtomicLong(1), new AtomicLong(2), new AtomicLong(3)),
                   new Case("instantSet", INSTANT.minusSeconds(1), INSTANT, INSTANT.plusSeconds(1)),
                   new Case("array", INSTANT.minusSeconds(1), INSTANT, INSTANT.plusSeconds(1)),
                   new Case("typed.k", INSTANT.minusMillis(1), INSTANT, INSTANT.plusMillis(1)),
                   new Case("typedDays.k", DAY.minusDays(1), DAY, DAY.plusDays(1)));
    }

    private static Query<Crq> q(Morphium m) {
        return m.createQueryFor(Crq.class);
    }

    private static Crq doc(String id) {
        Crq d = new Crq();
        d.id = id;
        return d;
    }

    private static void put(Crq d, String path, Object v) {
        switch (path) {
            case "instants" -> d.instants = new ArrayList<>(List.of((Instant) v));
            case "stamps" -> d.stamps = new ArrayList<>(List.of((LocalDateTime) v));
            case "days" -> d.days = new ArrayList<>(List.of((LocalDate) v));
            case "times" -> d.times = new ArrayList<>(List.of((LocalTime) v));
            case "decimals" -> d.decimals = new ArrayList<>(List.of((BigDecimal) v));
            case "letters" -> d.letters = new ArrayList<>(List.of((Character) v));
            case "timestamps" -> d.timestamps = new ArrayList<>(List.of((Timestamp) v));
            case "longs" -> d.longs = new ArrayList<>(List.of((AtomicLong) v));
            case "instantSet" -> d.instantSet = new LinkedHashSet<>(List.of((Instant) v));
            case "array" -> d.array = new Instant[] {(Instant) v};
            case "typed.k" -> d.typed = new LinkedHashMap<>(Map.of("k", (Instant) v));
            case "typedDays.k" -> d.typedDays = new LinkedHashMap<>(Map.of("k", (LocalDate) v));
            default -> throw new IllegalArgumentException(path);
        }
    }

    /** s-* as store() writes the member, u-* the bare form of an update on the dotted path */
    private static void data(Morphium m, Case c) throws Exception {
        m.clearCollection(Crq.class);
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("lo", c.lo());
        values.put("eq", c.eq());
        values.put("hi", c.hi());

        for (var v : values.entrySet()) {
            for (String form : List.of("s-", "u-")) {
                Crq d = doc(form + v.getKey());
                put(d, c.path(), v.getValue());
                m.store(d);
            }

            String path = c.path().contains(".") ? c.path() : c.path() + ".0";
            q(m).f("_id").eq("u-" + v.getKey()).set(path, v.getValue());
        }

        Thread.sleep(100);
    }

    private static List<String> ids(Query<Crq> query) {
        return query.asList().stream().map(d -> d.id).sorted().toList();
    }

    private static final List<String> LO = List.of("s-lo", "u-lo");
    private static final List<String> LO_EQ = List.of("s-eq", "s-lo", "u-eq", "u-lo");
    private static final List<String> EQ_HI = List.of("s-eq", "s-hi", "u-eq", "u-hi");
    private static final List<String> HI = List.of("s-hi", "u-hi");

    private static void ranges(Morphium m, Case c) {
        String p = c.path();
        Object at = c.eq();
        assertThat(ids(q(m).f(p).gt(at))).as(p + " gt").isEqualTo(HI);
        assertThat(ids(q(m).f(p).gte(at))).as(p + " gte").isEqualTo(EQ_HI);
        assertThat(ids(q(m).f(p).lt(at))).as(p + " lt").isEqualTo(LO);
        assertThat(ids(q(m).f(p).lte(at))).as(p + " lte").isEqualTo(LO_EQ);
        assertThat(ids(q(m).f(p).not().gt(at))).as(p + " not gt").isEqualTo(LO_EQ);
        assertThat(ids(q(m).f(p).not().gte(at))).as(p + " not gte").isEqualTo(LO);
        assertThat(ids(q(m).f(p).not().lt(at))).as(p + " not lt").isEqualTo(EQ_HI);
        assertThat(ids(q(m).f(p).not().lte(at))).as(p + " not lte").isEqualTo(HI);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRangeComparesEveryStoredForm(Morphium m) throws Exception {
        try (m) {
            var settings = m.getConfig().objectMappingSettings();
            boolean date = settings.isUseBsonDateForJavaTime();
            boolean decimal = settings.isUseBsonDecimal128();

            try {
                for (boolean flag : new boolean[] {false, true}) {
                    settings.setUseBsonDateForJavaTime(flag);
                    settings.setUseBsonDecimal128(flag);

                    for (Case c : cases()) {
                        data(m, c);
                        ranges(m, c);
                    }
                }
            } finally {
                settings.setUseBsonDateForJavaTime(date);
                settings.setUseBsonDecimal128(decimal);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void rangesCombine(Morphium m) throws Exception {
        try (m) {
            m.clearCollection(Crq.class);
            Crq both = doc("both");
            both.days = new ArrayList<>(List.of(DAY.minusDays(1), DAY.plusDays(1)));
            both.instants = new ArrayList<>(List.of(INSTANT));
            m.store(both);
            Crq low = doc("low");
            low.days = new ArrayList<>(List.of(DAY.minusDays(1)));
            low.instants = new ArrayList<>(List.of(INSTANT.plusMillis(1)));
            m.store(low);
            Crq high = doc("high");
            high.days = new ArrayList<>(List.of(DAY.plusDays(1)));
            high.instants = new ArrayList<>(List.of(INSTANT.minusMillis(1)));
            m.store(high);
            Thread.sleep(100);

            // two conditions on one path are each met by any element, as on a field of numbers
            assertThat(ids(q(m).f("days").gt(DAY).f("days").lt(DAY))).containsExactly("both");
            assertThat(ids(q(m).f("instants").gte(INSTANT).f("instants").lte(INSTANT))).containsExactly("both");
            // two fields
            assertThat(ids(q(m).f("days").gt(DAY).f("instants").lt(INSTANT))).containsExactly("high");
            assertThat(ids(q(m).f("days").lt(DAY).f("instants").gt(INSTANT))).containsExactly("low");

            Query<Crq> or = q(m).f("id").ne("none");
            or.or(q(m).f("days").gt(DAY).f("instants").gte(INSTANT), q(m).f("instants").gt(INSTANT));
            assertThat(ids(or)).containsExactly("both", "low");

            Query<Crq> nor = q(m).f("days").lt(DAY);
            nor.nor(q(m).f("instants").gt(INSTANT));
            assertThat(ids(nor)).containsExactly("both");

            assertThat(q(m).f("days").gt(DAY).countAll()).isEqualTo(2);
            List<String> iterated = new ArrayList<>();
            q(m).f("days").gt(DAY).asIterable().forEach(d -> iterated.add(d.id));
            assertThat(iterated).containsExactlyInAnyOrder("both", "high");

            // a field object that is used twice does not change the first condition
            Query<Crq> query = q(m);
            var field = query.f("days");
            field.gt(DAY);
            field.lt(DAY);
            assertThat(ids(query)).containsExactly("both");

            q(m).f("days").gt(DAY).set("hits", 1, false, true);
            Thread.sleep(100);
            assertThat(ids(q(m).f("hits").eq(1))).containsExactly("both", "high");
            q(m).f("days").gt(DAY).delete();
            Thread.sleep(100);
            assertThat(ids(q(m))).containsExactly("low");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRangeSeedsNothingIntoAnUpsert(Morphium m) throws Exception {
        try (m) {
            for (Object bound : List.of(DAY, INSTANT)) {
                String path = bound instanceof LocalDate ? "days" : "instants";
                m.clearCollection(Crq.class);
                q(m).f(path).gt(bound).set("hits", 1, true, false);
                Thread.sleep(100);
                List<Map<String, Object>> raw = q(m).asMapList();
                assertThat(raw).hasSize(1);
                assertThat(raw.get(0)).doesNotContainKey(path);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aCachedQueryKeepsItsRange(Morphium m) throws Exception {
        try (m) {
            m.clearCollection(Cached.class);
            Cached c = new Cached();
            c.id = "c";
            c.days = List.of(DAY);
            m.store(c);
            Thread.sleep(200);

            for (int i = 0; i < 2; i++) {
                assertThat(m.createQueryFor(Cached.class).f("days").gte(DAY).asList()).hasSize(1);
                assertThat(m.createQueryFor(Cached.class).f("days").gt(DAY).asList()).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theFilterOfOtherMembersIsUnchanged(Morphium m) throws Exception {
        try (m) {
            Object day = m.getMapper().marshallIfCustomMapped(DAY);
            assertThat(q(m).f("numbers").gt(1).toQueryObject()).isEqualTo(Map.of("numbers", Map.of("$gt", 1)));
            assertThat(q(m).f("numbers").not().gt(1).toQueryObject()).isEqualTo(Map.of("numbers", Map.of("$not", Map.of("$gt", 1))));
            assertThat(q(m).f("when").gt(INSTANT).toQueryObject()).isEqualTo(Map.of("when", Map.of("$gt", m.getMapper().marshallIfCustomMapped(INSTANT))));
            assertThat(q(m).f("objects").gt(DAY).toQueryObject()).isEqualTo(Map.of("objects", Map.of("$gt", day)));
            assertThat(q(m).f("payload.k").gt(DAY).toQueryObject()).isEqualTo(Map.of("payload.k", Map.of("$gt", day)));
            assertThat(q(m).f("colors").gt(Color.BLUE).toQueryObject()).isEqualTo(Map.of("colors", Map.of("$gt", "BLUE")));
            assertThat(q(m).f("days").gt(DAY).toQueryObject()).containsOnlyKeys("$or");
            assertThat(q(m).f("days").not().gt(DAY).toQueryObject()).containsOnlyKeys("$nor");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRangeOnADocumentOfAnApplicationMapperIsRefused(Morphium m) throws Exception {
        try (m) {
            m.getMapper().registerCustomMapperFor(Money.class, new MoneyMapper());

            try {
                m.clearCollection(Crq.class);
                Crq d = doc("1");
                d.monies = List.of(new Money(5));
                m.store(d);
                Thread.sleep(100);

                for (java.util.function.Consumer<Query<Crq>> range : List.<java.util.function.Consumer<Query<Crq>>>of(query -> query.f("monies").gt(new Money(1)),
                        query -> query.f("monies").gte(new Money(1)), query -> query.f("monies").not().lt(new Money(1)), query -> query.f("monies").lte(new Money(1)))) {
                    assertThatThrownBy(() -> range.accept(q(m))).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(Money.class.getName())
                    .hasMessageContaining("use eq/in");
                }

                assertThat(ids(q(m).f("monies").eq(new Money(5)))).containsExactly("1");
            } finally {
                m.getMapper().deregisterCustomMapperFor(Money.class);
            }
        }
    }

    /**
     * The position of a match that is inside {@code $or} only is not found, on mongod and on the InMemoryDriver; nothing is written. This is a limit of the
     * condition of a range, documented in the migration guide.
     */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aPositionalUpdateWithARangeOnAWrapperType(Morphium m) throws Exception {
        try (m) {
            data(m, cases().get(2));
            Runnable update = () -> q(m).f("days").gt(DAY).set("days.$", DAY.plusDays(7), false, true);

            assertThatThrownBy(update::run).hasStackTraceContaining("positional operator");

            Thread.sleep(100);
            assertThat(ids(q(m).f("days").eq(DAY.plusDays(7)))).isEmpty();
        }
    }
}
