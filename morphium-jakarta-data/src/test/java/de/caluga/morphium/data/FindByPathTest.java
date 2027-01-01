package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.EnumType;
import de.caluga.morphium.annotations.Enumerated;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import jakarta.data.Order;
import jakarta.data.Sort;
import jakarta.data.page.CursoredPage;
import jakarta.data.page.Page;
import jakarta.data.page.PageRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionStage;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-236: the names of {@code @Find}, {@code @Delete} and {@code @By} parameters get the stored names, as derived methods do. On the InMemoryDriver and, with
 * {@code MORPHIUM_TEST_MONGO=host:port}, on MongoDB.
 */
class FindByPathTest {

    enum Kind {
        HOME, WORK
    }

    @Embedded
    static class City {
        String cityName;
    }

    @Embedded
    static class Address {
        String zipCode;
        @Property(fieldName = "str")
        String street;
        City city;
        @Enumerated(EnumType.ORDINAL)
        Kind kind;
        MorphiumId owner;
    }

    @Embedded
    static class Item {
        String productName;
    }

    @Entity
    static class Person {
        @Id
        String id;
        Address address;
        // shadows the path address_zipCode
        String address_id;
        String firstName;
        @Aliases("old_name")
        String lastName;
        List<Item> items;
        Item[] arr;
        Map<String, Item> byKey;
    }

    static class Repo extends AbstractMorphiumRepository<Person, String> {
        Repo(Morphium morphium) {
            super(new RepositoryMetadata(Person.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    private static final MorphiumId OWNER = new MorphiumId();

    private Morphium morphium;
    private Repo repo;

    static Stream<String> drivers() {
        return System.getenv("MORPHIUM_TEST_MONGO") == null ? Stream.of("inmem") : Stream.of("inmem", "mongo");
    }

    private void start(String driver) {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("last_jak_tests_" + System.nanoTime());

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
        store("p1", "11111", "Main", "Berlin", Kind.HOME, OWNER, "widget", "shadow-1", "Ada", "Lovelace");
        store("p2", "22222", "Side", "Hamburg", Kind.WORK, new MorphiumId(), "gadget", "shadow-2", "Alan", "Turing");
        store("p3", "33333", "Park", "Aachen", Kind.WORK, new MorphiumId(), "gizmo", "shadow-3", "Grace", "Hopper");
    }

    private void store(String id, String zip, String street, String city, Kind kind, MorphiumId owner, String product, String shadow, String first, String last) {
        Person p = new Person();
        p.id = id;
        p.address = new Address();
        p.address.zipCode = zip;
        p.address.street = street;
        p.address.city = new City();
        p.address.city.cityName = city;
        p.address.kind = kind;
        p.address.owner = owner;
        p.address_id = shadow;
        p.firstName = first;
        p.lastName = last;
        p.items = List.of(item(product));
        p.arr = new Item[] {item(product)};
        p.byKey = Map.of("first", item(product));
        morphium.store(p);
    }

    private static Item item(String name) {
        Item item = new Item();
        item.productName = name;
        return item;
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
    private List<Person> list(String spec, String orderBy, Object... args) {
        return (List<Person>) FindMethodBridge.executeFind(repo, spec, orderBy, -1, -1, -1, -1, args, false, false, false, false);
    }

    private List<String> ids(String name, Object value) {
        return list(name + ":0", "", value).stream().map(p -> p.id).sorted().toList();
    }

    private long delete(String name, Object value) {
        return FindMethodBridge.executeAnnotatedDeleteCounted(repo, name + ":0", new Object[] {value});
    }

    private long count() {
        return morphium.createQueryFor(Person.class).countAll();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void everyWayToNameAPath(String driver) {
        start(driver);

        assertThat(ids("address_Zipcode", "11111")).containsExactly("p1");
        assertThat(ids("address.zipCode", "11111")).containsExactly("p1");
        assertThat(ids("address.zip_code", "11111")).containsExactly("p1");
        assertThat(ids("address.street", "Main")).containsExactly("p1");
        assertThat(ids("address.str", "Main")).containsExactly("p1");
        assertThat(ids("address_City_CityName", "Berlin")).containsExactly("p1");
        assertThat(ids("address_id", "shadow-2")).containsExactly("p2");
        assertThat(ids("first_name", "Alan")).containsExactly("p2");
        assertThat(ids("old_name", "Turing")).containsExactly("p2");
        assertThat(ids("id(this)", "p3")).containsExactly("p3");
        assertThat(ids("ID(THIS)", "p3")).containsExactly("p3");
        assertThat(ids("items_productName", "widget")).containsExactly("p1");
        assertThat(ids("items.0.productName", "widget")).containsExactly("p1");
        assertThat(ids("arr_productName", "gadget")).containsExactly("p2");
        assertThat(ids("byKey.first.productName", "gizmo")).containsExactly("p3");
        assertThat(ids("address_Kind", Kind.HOME)).containsExactly("p1");
        assertThat(ids("address_Owner", OWNER.toString())).containsExactly("p1");
        assertThat(ids("address_Owner", OWNER)).containsExactly("p1");
        assertThat(ids("address_Zipcode", null)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @SuppressWarnings("unchecked")
    void everyReturnTypeAsksTheStoredName(String driver) {
        start(driver);
        Object[] args = {"Side", PageRequest.ofSize(1).withTotal()};

        Page<Person> page = (Page<Person>) FindMethodBridge.executeFind(repo, "address_Street:0", "", -1, -1, 1, -1, args, false, false, false, false);
        assertThat(page.content()).extracting(p -> p.id).containsExactly("p2");
        assertThat(page.totalElements()).isEqualTo(1);

        assertThat(((Stream<Person>) FindMethodBridge.executeFind(repo, "address_Street:0", "", -1, -1, -1, -1, new Object[] {"Side"}, false, false, false, true)).map(p -> p.id))
            .containsExactly("p2");
        CompletionStage<Object> async = FindMethodBridge.executeFindAsync(repo, "address_Street:0", "", -1, -1, -1, -1, new Object[] {"Side"}, false, false, false, false);
        assertThat((List<Person>) async.toCompletableFuture().join()).extracting(p -> p.id).containsExactly("p2");

        CursoredPage<Person> first = (CursoredPage<Person>) FindMethodBridge.executeFind(repo, "address_Kind:0", "address_City_CityName:ASC", -1, -1, 1, -1,
            new Object[] {Kind.WORK, PageRequest.ofSize(1).withTotal()}, false, false, true, false);
        assertThat(first.content()).extracting(p -> p.id).containsExactly("p3");
        assertThat(first.totalElements()).isEqualTo(2);
        CursoredPage<Person> second = (CursoredPage<Person>) FindMethodBridge.executeFind(repo, "address_Kind:0", "address_City_CityName:ASC", -1, -1, 1, -1,
            new Object[] {Kind.WORK, first.nextPageRequest()}, false, false, true, false);
        assertThat(second.content()).extracting(p -> p.id).containsExactly("p2");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void deleteUsesTheStoredName(String driver) {
        start(driver);

        assertThat(delete("address_Street", "Main")).isEqualTo(1);
        assertThat(delete("items_productName", "gadget")).isEqualTo(1);
        FindMethodBridge.executeAnnotatedDelete(repo, "arr_productName:0", new Object[] {"gizmo"});
        assertThat(count()).isZero();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anUnknownNameIsRefusedAndNothingIsDeleted(String driver) {
        start(driver);

        for (String name : new String[] {"nope", "address_Nope", "addressCity", "addressZipCode", "$comment"}) {
            assertThatThrownBy(() -> delete(name, "x")).as(name).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> ids(name, "x")).as(name).isInstanceOf(IllegalArgumentException.class);
        }

        assertThatThrownBy(() -> FindMethodBridge.executeAnnotatedDelete(repo, "firstName:0,nope:1", new Object[] {"Ada", "x"})).isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Unknown field 'nope' of Person");
        assertThat(count()).isEqualTo(3);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void onlyTheCurrentNameOfAnAliasedFieldIsAskedFor(String driver) throws Exception {
        start(driver);
        Map<String, Object> legacy = new LinkedHashMap<>();
        legacy.put("_id", "legacy");
        legacy.put("old_name", "Turing");
        morphium.storeMap(Person.class, legacy);

        assertThat(ids("lastName", "Turing")).containsExactly("p2");
        assertThat(ids("old_name", "Turing")).containsExactly("p2");
        assertThat(delete("lastName", "Turing")).isEqualTo(1);
        assertThat(count()).isEqualTo(3);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @SuppressWarnings("unchecked")
    void sortsGetTheStoredNameToo(String driver) {
        start(driver);

        for (String name : new String[] {"address_Street", "address.street", "address.str"}) {
            assertThat(list("", name + ":ASC")).as(name).extracting(p -> p.id).containsExactly("p1", "p3", "p2");
        }

        assertThat((List<Person>) FindMethodBridge.executeFind(repo, "", "address_City_CityName:DESC", -1, 0, -1, -1,
            new Object[] {Order.by(Sort.asc("address.city.cityName"))}, false, false, false, false)).extracting(p -> p.id).containsExactly("p2", "p1", "p3");
        assertThat((List<Person>) FindMethodBridge.executeFind(repo, "", "", 0, -1, -1, -1, new Object[] {Sort.desc("address_Zipcode")}, false, false, false, false))
            .extracting(p -> p.id).containsExactly("p3", "p2", "p1");
        assertThatThrownBy(() -> FindMethodBridge.executeFind(repo, "", "", 0, -1, -1, -1, new Object[] {Sort.asc("nope")}, false, false, false, false))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
