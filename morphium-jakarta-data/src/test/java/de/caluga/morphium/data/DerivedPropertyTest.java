package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.AdditionalData;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.annotations.Transient;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * GH-695: the property names of derived methods, on the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port}, on MongoDB.
 */
class DerivedPropertyTest {

    static class Base {
        String inheritedName;
    }

    @Entity
    static class Order extends Base {
        @Id
        String key;
        String customerId;
        @Property(fieldName = "nr")
        String orderNumber;
        @Aliases("old_state")
        String state;
        String URL;
        String zipCode;
        static String staticName;
        transient String transientName;
        @Transient
        String ignored;
    }

    @Entity
    static class Loose {
        @Id
        String id;
        @AdditionalData(readOnly = false)
        Map<String, Object> rest;
    }

    static class OrderRepo extends AbstractMorphiumRepository<Order, String> {
        OrderRepo(Morphium morphium) {
            super(new RepositoryMetadata(Order.class, String.class, "key"));
            setMorphium(morphium);
        }
    }

    static class LooseRepo extends AbstractMorphiumRepository<Loose, String> {
        LooseRepo(Morphium morphium) {
            super(new RepositoryMetadata(Loose.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    private Morphium morphium;
    private OrderRepo orders;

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
        orders = new OrderRepo(morphium);

        for (int i = 1; i <= 3; i++) {
            Order o = new Order();
            o.key = "k" + i;
            o.customerId = "c" + i;
            o.orderNumber = "n" + i;
            o.state = "s" + i;
            o.URL = "u" + i;
            o.zipCode = "z" + i;
            o.inheritedName = "h" + i;
            morphium.store(o);
        }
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

    private Object call(AbstractMorphiumRepository<?, ?> repo, String method, Object... args) {
        return QueryMethodBridge.executeQuery(repo, method, args, false, false, false, false);
    }

    private long remaining() {
        return morphium.createQueryFor(Order.class).countAll();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void everySpellingThatFoundTheFieldStillDoes(String driver) {
        start(driver);

        for (String[] c : new String[][] {{"findByCustomerId", "c1"}, {"findByCustomer_id", "c1"}, {"findByOrderNumber", "n1"}, {"findByNr", "n1"}, {"findByState", "s1"},
                {"findByOld_state", "s1"}, {"findByURL", "u1"}, {"findByZipCode", "z1"}, {"findByZipcode", "z1"}, {"findByInheritedName", "h1"}, {"findByKey", "k1"},
                {"findBy_id", "k1"}, {"findById", "k1"}}) {
            assertThat((List<?>) call(orders, c[0], c[1])).as(c[0]).hasSize(1);
        }

        assertThat((Long) call(orders, "countByZipcodeNot", "z1")).isEqualTo(2L);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void unknownPropertiesAreRefusedAndNothingIsDeleted(String driver) {
        start(driver);

        for (String name : new String[] {"deleteByStatsIsNull", "deleteByStaticNameIsNull", "deleteByTransientNameIsNull", "deleteByIgnoredIsNull", "deleteByStateOrNmaeIsNull"}) {
            Object[] args = name.contains("Or") ? new Object[] {"x"} : new Object[0];
            assertThatThrownBy(() -> call(orders, name, args)).as(name).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("known fields")
                .hasMessageContaining("Order");
        }

        assertThat(remaining()).isEqualTo(3L);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anUnknownKeyOfAnAdditionalDataEntityIsPassedAsWritten(String driver) {
        start(driver);
        Loose l = new Loose();
        l.id = "a";
        l.rest = new java.util.HashMap<>(Map.of("colour", "red"));
        morphium.store(l);

        assertThat((List<?>) call(new LooseRepo(morphium), "findByColour", "red")).hasSize(1);
    }
}
