package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.data.QueryDescriptor.Condition;
import de.caluga.morphium.data.QueryDescriptor.Operator;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MOR-270: ranges of derived queries and JDQL on members of a list compare every stored form, like {@code Query.f(...)}. Runs on the InMemoryDriver, and on
 * MongoDB too if {@code MORPHIUM_TEST_MONGO=host:port} is set.
 */
class QueryExecutorContainerRangeTest {

    private static final Instant INSTANT = Instant.ofEpochMilli(1_600_000_000_500L);
    private static final LocalDate DAY = LocalDate.of(2020, 9, 13);

    @Entity
    public static class Ranged {
        @Id
        private String id;
        private List<Instant> instants;
        @Aliases({"oldDays"})
        private List<LocalDate> days;
    }

    static class RangedRepo extends AbstractMorphiumRepository<Ranged, String> {
        RangedRepo(Morphium morphium) {
            super(new RepositoryMetadata(Ranged.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private static Morphium morphium(String driver) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase(System.getProperty("morphium.test.db.prefix", "mor270_") + System.nanoTime());

        if (driver.equals("mongo")) {
            String[] hp = System.getenv("MORPHIUM_TEST_MONGO").split(":");
            cfg.clusterSettings().addHostToSeed(hp[0], Integer.parseInt(hp[1]));
            cfg.driverSettings().setDriverName("PooledDriver");
        } else {
            cfg.clusterSettings().addHostToSeed("localhost");
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        }

        return new Morphium(cfg);
    }

    /** three values below, at and above the bound, each as store() writes it and as an update on the dotted path does */
    private static void seed(Morphium m) throws Exception {
        int offset = -1;

        for (String at : List.of("lo", "eq", "hi")) {
            for (String form : List.of("s-", "u-")) {
                Ranged r = new Ranged();
                r.id = form + at;
                r.instants = new ArrayList<>(List.of(INSTANT.plusMillis(offset)));
                r.days = new ArrayList<>(List.of(DAY.plusDays(offset)));
                m.store(r);
            }

            m.createQueryFor(Ranged.class).f("_id").eq("u-" + at).set("instants.0", INSTANT.plusMillis(offset));
            m.createQueryFor(Ranged.class).f("_id").eq("u-" + at).set("days.0", DAY.plusDays(offset));
            offset++;
        }

        Thread.sleep(100);
    }

    private static Query<Ranged> query(Morphium m, String field, Operator op, Object... args) {
        Query<Ranged> query = m.createQueryFor(Ranged.class);
        Condition cond = op == Operator.BETWEEN ? new Condition(field, op, 0, 1) : new Condition(field, op, 0);
        QueryExecutor.applyCondition(query, cond, args, m, Ranged.class);
        return query;
    }

    private static List<String> ids(Query<Ranged> query) {
        return query.asList().stream().map(r -> r.id).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void derivedAndJdqlRangesCompareEveryStoredForm(String driver) throws Exception {
        try (Morphium m = morphium(driver)) {
            try {
                seed(m);

                for (String field : List.of("instants", "days")) {
                    Object bound = field.equals("days") ? DAY : INSTANT;
                    assertThat(ids(query(m, field, Operator.GT, bound))).as(field + " gt").containsExactly("s-hi", "u-hi");
                    assertThat(ids(query(m, field, Operator.GTE, bound))).as(field + " gte").containsExactly("s-eq", "s-hi", "u-eq", "u-hi");
                    assertThat(ids(query(m, field, Operator.LT, bound))).as(field + " lt").containsExactly("s-lo", "u-lo");
                    assertThat(ids(query(m, field, Operator.LTE, bound))).as(field + " lte").containsExactly("s-eq", "s-lo", "u-eq", "u-lo");
                    assertThat(ids(query(m, field, Operator.BETWEEN, bound, bound))).as(field + " between").containsExactly("s-eq", "u-eq");
                    // countBy
                    assertThat(query(m, field, Operator.GT, bound).countAll()).as(field + " count").isEqualTo(2);
                }

                // JDQL goes through Query.f
                @SuppressWarnings("unchecked")
                List<Ranged> found = (List<Ranged>) JdqlMethodBridge.executeJdql(new RangedRepo(m), "WHERE days > ?1", "", -1, -1, -1, -1, new Object[] {DAY}, false, false,
                                     false, false, false, "", false, null);
                assertThat(found.stream().map(r -> r.id)).containsExactlyInAnyOrder("s-hi", "u-hi");

                // deleteBy
                query(m, "instants", Operator.LTE, INSTANT).delete();
                Thread.sleep(100);
                assertThat(ids(m.createQueryFor(Ranged.class))).containsExactly("s-hi", "u-hi");
            } finally {
                m.dropCollection(Ranged.class);
            }
        }
    }
}
