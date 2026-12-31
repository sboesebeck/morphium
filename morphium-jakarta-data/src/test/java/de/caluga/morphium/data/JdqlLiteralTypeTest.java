package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.EnumType;
import de.caluga.morphium.annotations.Enumerated;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-169, MOR-170, MOR-171: a JDQL literal takes the type of the field that it is compared with or written to. On the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port},
 * on MongoDB.
 */
class JdqlLiteralTypeTest {

    enum Kind {
        A, B
    }

    private static final String BIG = "12345678901234567890";

    @Entity
    static class Item {
        @Id
        String id;
        BigInteger bi;
        BigDecimal bd;
        Float fl;
        List<Float> fls;
        int i;
        short sh;
        byte by;
        List<Kind> kinds;
        Set<Kind> set;
        Kind[] array;
        Map<String, Kind> map;
        @Enumerated(EnumType.ORDINAL)
        List<Kind> ordinals;
        @Enumerated(EnumType.ORDINAL)
        Map<String, Kind> ordinalMap;
    }

    static class Repo extends AbstractMorphiumRepository<Item, String> {
        Repo(Morphium morphium) {
            super(new RepositoryMetadata(Item.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    private Morphium morphium;
    private Repo repo;

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private void start(String driver) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("fix695_tests_" + System.nanoTime());

        if (driver.equals("mongo")) {
            String[] hp = System.getenv("MORPHIUM_TEST_MONGO").split(":");
            cfg.clusterSettings().addHostToSeed(hp[0], Integer.parseInt(hp[1]));
            cfg.driverSettings().setDriverName("PooledDriver");
        } else {
            cfg.clusterSettings().addHostToSeed("localhost");
            cfg.driverSettings().setDriverName(InMemoryDriver.driverName);
        }

        morphium = new Morphium(cfg);
        repo = new Repo(morphium);
        Item item = new Item();
        item.id = "a";
        item.bi = new BigInteger(BIG);
        item.bd = new BigDecimal(BIG + ".5");
        item.fl = 0.1f;
        item.fls = List.of(0.1f);
        item.i = 7;
        item.sh = 7;
        item.by = 7;
        item.kinds = List.of(Kind.A);
        item.set = Set.of(Kind.A);
        item.array = new Kind[] {Kind.A};
        item.map = Map.of("k", Kind.A);
        item.ordinals = List.of(Kind.A);
        item.ordinalMap = Map.of("k", Kind.A);
        morphium.store(item);
    }

    @AfterEach
    void stop() {
        if (morphium != null) {
            if (!morphium.getDriver().getName().equals(InMemoryDriver.driverName)) {
                try {
                    var cmd = new de.caluga.morphium.driver.commands.DropDatabaseMongoCommand(morphium.getDriver().getPrimaryConnection(null));
                    cmd.setDb(morphium.getDatabase());

                    try {
                        cmd.execute();
                    } finally {
                        cmd.releaseConnection();
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }

            morphium.close();
        }
    }

    @SuppressWarnings("unchecked")
    private int found(String where) {
        return ((List<Item>) JdqlMethodBridge.executeJdql(repo, "WHERE " + where, "", -1, -1, -1, -1, new Object[0], false, false, false, false, false, "", false, null)).size();
    }

    private long update(String set) {
        return JdqlMethodBridge.executeJdqlUpdate(repo, "UPDATE Item SET " + set + " WHERE id = 'a'", "", new Object[0]);
    }

    private Item read() {
        return morphium.createQueryFor(Item.class).f("id").eq("a").get();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aBigNumberIsABigIntegerOrABigDecimal(String driver) {
        start(driver);

        assertThat(found("bi = " + BIG)).isEqualTo(1);
        assertThat(found("bi IN (1, " + BIG + ")")).isEqualTo(1);
        assertThat(found("bi <> " + BIG)).isZero();
        assertThat(found("bd = " + BIG + ".5")).isEqualTo(1);
        assertThat(found("bd IN (" + BIG + ".5)")).isEqualTo(1);
        assertThat(found("bd <> " + BIG + ".5")).isZero();

        update("bi = 98765432109876543210, bd = " + BIG + "1");
        assertThat(read().bi).isEqualTo(new BigInteger("98765432109876543210"));
        // without useBsonDecimal128 a BigDecimal is stored as a double, by store() as well
        assertThat(read().bd.doubleValue()).isEqualTo(new BigDecimal(BIG + "1").doubleValue());
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aBigDecimalAsDecimal128(String driver) {
        start(driver);
        morphium.getConfig().objectMappingSettings().setUseBsonDecimal128(true);
        Item item = read();
        item.bd = new BigDecimal("100.25");
        morphium.store(item);

        assertThat(found("bd = 100.25")).isEqualTo(1);
        assertThat(found("bd BETWEEN 100 AND 101")).isEqualTo(1);
        assertThat(found("bd > 100.3")).isZero();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aFractionIsAFloatForAFloatField(String driver) {
        start(driver);

        assertThat(found("fl = 0.1")).isEqualTo(1);
        assertThat(found("fls = 0.1")).isEqualTo(1);
        assertThat(found("fls IN (0.1)")).isEqualTo(1);
        assertThat(found("fl = 0.1f")).isEqualTo(1);
        // a double suffix stays a double
        assertThat(found("fl = 0.1d")).isZero();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anIntegerLiteralHasToFitForEqualityAndWrites(String driver) {
        start(driver);

        for (String bad : new String[] {"i = 3000000000", "i IN (1, 3000000000)", "sh <> 40000", "by = 200", "i = " + BIG, "fl = " + BIG, "i < " + BIG}) {
            assertThatThrownBy(() -> found(bad)).as(bad).isInstanceOf(IllegalArgumentException.class).hasMessageContaining(bad.replaceAll(".*?(\\d{3,}).*", "$1"));
        }

        assertThatThrownBy(() -> update("i = 3000000000")).hasMessageContaining("3000000000");
        assertThatThrownBy(() -> update("sh = sh + 40000")).hasMessageContaining("40000");
        assertThat(found("i < 3000000000")).isEqualTo(1);
        assertThat(found("by BETWEEN 1 AND 200")).isEqualTo(1);
        assertThat(found("i = 7L")).isEqualTo(1);
        assertThat(found("i = 7")).isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anEnumConstantForTheElementsOfAContainer(String driver) {
        start(driver);
        String qualified = Kind.class.getName().replace('$', '.') + ".";

        for (String field : new String[] {"kinds", "set", "array", "map.k", "ordinals", "ordinalMap.k"}) {
            for (String constant : new String[] {"A", qualified + "A", "'A'"}) {
                assertThat(found(field + " = " + constant)).as(field + " = " + constant).isEqualTo(1);
                assertThat(found(field + " IN (" + constant + ")")).as(field + " IN " + constant).isEqualTo(1);
                assertThat(found(field + " <> " + constant)).as(field + " <> " + constant).isZero();
            }

            assertThat(found(field + " = B")).isZero();
        }
    }

    public record Row(String id, Object value) {
    }

    private List<?> grouped(String aggregate, String having) {
        return (List<?>) JdqlMethodBridge.executeJdql(repo, "SELECT id, " + aggregate + " GROUP BY id HAVING " + having, "", -1, -1, -1, -1, new Object[0], false, false, false, false, false, "",
                false, Row.class.getName());
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void havingComparesWithTheTypeOfTheField(String driver) {
        start(driver);

        assertThat(grouped("MIN(bi)", "MIN(bi) = " + BIG)).hasSize(1);
        assertThat(grouped("MAX(bd)", "MAX(bd) = " + BIG + ".5")).hasSize(1);
        assertThat(grouped("MIN(fl)", "MIN(fl) = 0.1")).hasSize(1);
        assertThat(grouped("COUNT(this)", "COUNT(this) < 3000000000")).hasSize(1);
        assertThatThrownBy(() -> grouped("COUNT(this)", "COUNT(this) = " + BIG)).hasMessageContaining(BIG);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anAtomicUpdateTakesTheTypeOfTheField(String driver) {
        start(driver);
        AtomicUpdateSpec spec = new AtomicUpdateSpec("id = 'a'", List.of(AtomicUpdateSpec.assignment("bi", null, "98765432109876543210"),
                AtomicUpdateSpec.assignment("fl", null, "0.3")), List.of(), List.of(), false, false, de.caluga.morphium.query.ReturnDocument.AFTER, "", "");
        spec.validate("Repo.bump", AtomicUpdateSpec.Form.COUNT, Set.of(), Set.of("bi", "fl"));

        assertThat(JdqlMethodBridge.executeAtomicCount(repo, spec.encode(), new Object[0])).isEqualTo(1L);
        assertThat(read().bi).isEqualTo(new BigInteger("98765432109876543210"));
        assertThat(found("fl = 0.3")).isEqualTo(1);
    }
}
