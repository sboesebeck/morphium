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
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import jakarta.data.Sort;
import jakarta.data.page.CursoredPage;
import jakarta.data.page.PageRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * GH-695: paths in derived method names, on the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port}, on MongoDB.
 */
class DerivedPathTest {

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
        @Aliases("former_note")
        String note;
    }

    @Embedded
    static class Item {
        String productName;
    }

    static class Base<T> {
        T payload;
    }

    @Entity
    static class Customer {
        @Id
        String id;
        String name;
    }

    @Entity
    static class Person extends Base<City> {
        @Id
        String id;
        Address address;
        String addressZipCode;
        List<Item> items;
        Map<String, String> attrs;
        Map<String, Item> byKey;
        @Reference
        Customer customer;
        Object free;
        Foo foo;
        FooBar fooBar;
    }

    @Embedded
    static class Foo {
        String barBaz;
    }

    @Embedded
    static class FooBar {
        String baz;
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
        store("p1", "11111", "Main", "Berlin", Kind.HOME, OWNER, "widget", "red");
        store("p2", "22222", "Side", "Hamburg", Kind.WORK, new MorphiumId(), "gadget", "blue");
    }

    private void store(String id, String zip, String street, String city, Kind kind, MorphiumId owner, String product, String colour) {
        Person p = new Person();
        p.id = id;
        p.address = new Address();
        p.address.zipCode = zip;
        p.address.street = street;
        p.address.city = new City();
        p.address.city.cityName = city;
        p.address.kind = kind;
        p.address.owner = owner;
        p.address.note = "note-" + id;
        p.items = List.of(item(product));
        p.byKey = Map.of("first", item(product));
        p.attrs = Map.of("colour", colour);
        p.payload = p.address.city;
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

    private Object call(String method, Object... args) {
        return QueryMethodBridge.executeQuery(repo, method, args, false, false, false, false);
    }

    @SuppressWarnings("unchecked")
    private List<String> ids(String method, Object... args) {
        return ((List<Person>) call(method, args)).stream().map(p -> p.id).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void bothFormsOfAPathFindTheDocument(String driver) {
        start(driver);

        for (String[] c : new String[][] {{"Address_ZipCode", "11111"}, {"Address_Zipcode", "11111"}, {"Address_Street", "Main"}, {"AddressStreet", "Main"},
                {"Address_City_CityName", "Berlin"}, {"AddressCityCityName", "Berlin"}, {"Items_ProductName", "widget"}, {"ItemsProductName", "widget"},
                {"Attrs_Colour", "red"}, {"ByKey_First_ProductName", "widget"}, {"Payload_CityName", "Berlin"}, {"PayloadCityName", "Berlin"}, {"Address_Note", "note-p1"},
                {"AddressNote", "note-p1"}}) {
            assertThat(ids("findBy" + c[0], c[1])).as(c[0]).containsExactly("p1");
            assertThat(ids("findBy" + c[0] + "Not", c[1])).as(c[0] + "Not").containsExactly("p2");
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void ordinalEnumsAndIdsOfAPathAreConverted(String driver) {
        start(driver);

        assertThat(ids("findByAddress_Kind", Kind.HOME)).containsExactly("p1");
        assertThat(ids("findByAddress_KindNot", Kind.HOME)).containsExactly("p2");
        assertThat(ids("findByAddressKindIn", List.of(Kind.WORK))).containsExactly("p2");
        assertThat(ids("findByAddress_Owner", OWNER.toString())).containsExactly("p1");
        assertThat(ids("findByAddress_OwnerNot", OWNER.toString())).containsExactly("p2");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anAliasInAPathIsAskedForAsWell(String driver) {
        start(driver);
        morphium.getDriver();
        morphium.createQueryFor(Person.class).f("id").eq("p2").set("address.former_note", "old");

        assertThat(ids("findByAddress_Note", "old")).containsExactly("p2");
        assertThat(ids("findByAddressNoteNot", "old")).containsExactly("p1");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void countExistsDeleteAndUpdate(String driver) {
        start(driver);

        assertThat(call("countByAddress_City_CityName", "Berlin")).isEqualTo(1L);
        assertThat(call("existsByItemsProductName", "gadget")).isEqualTo(true);
        assertThat(QueryMethodBridge.executeQueryAsync(repo, "findByAddress_ZipCode", new Object[] {"11111"}, false, false, false, false).toCompletableFuture().join())
                .asList().hasSize(1);

        PropertyResolver resolver = new PropertyResolver(morphium.getARHelper(), Person.class);
        AtomicUpdateSpec spec = DerivedUpdate.deriveWith("updateByAddressZipCodeAndAddress_KindNot", "a:0,b:1,address_street:2", true, resolver::resolveUpdateCondition,
                name -> resolver.property(name).path());
        // address.zipCode is shadowed by the field addressZipCode in the name without delimiter
        assertThat(spec.where()).isEqualTo("addressZipCode = :a AND address.kind <> :b");
        assertThat(spec.set()).containsExactly("address.street=:address_street");

        spec = DerivedUpdate.deriveWith("updateByAddress_ZipCodeAndAddress_KindNot", "a:0,b:1,address_street:2", true, resolver::resolveUpdateCondition,
                name -> resolver.property(name).path());
        assertThat(JdqlMethodBridge.executeAtomicCount(repo, spec.encode(), new Object[] {"11111", Kind.WORK, "New"})).isEqualTo(1L);
        assertThat(ids("findByAddress_Street", "New")).containsExactly("p1");

        spec = DerivedUpdate.deriveWith("updateByAddress_OwnerNot", "a:0,address_street:1", true, resolver::resolveUpdateCondition, name -> resolver.property(name).path());
        assertThat(JdqlMethodBridge.executeAtomicCount(repo, spec.encode(), new Object[] {OWNER.toString(), "Other"})).isEqualTo(1L);
        assertThat(ids("findByAddress_Street", "Other")).containsExactly("p2");

        assertThatThrownBy(() -> resolver.resolveUpdateCondition("Items_ProductName")).hasMessageContaining("list or map");

        assertThat(call("deleteByAddress_City_CityNameNot", "Berlin")).isEqualTo(1L);
        assertThat(ids("findByAddressNoteNot", "x")).containsExactly("p1");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void wrongPathsAreRefusedAndNothingIsDeleted(String driver) {
        start(driver);

        Map<String, String> refused = Map.of("Address_Nope", "known fields", "Nope_ZipCode", "known fields", "Address_CityCityName", "delimiter",
                "FooBarBaz", "ambiguous", "Customer_Name", "@Reference", "Address_ZipCode_Length", "Unknown field", "CustomerName", "@Reference");

        refused.forEach((name, message) -> assertThatThrownBy(() -> call("deleteBy" + name + "IsNull")).as(name).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(message));
        assertThat(morphium.createQueryFor(Person.class).countAll()).isEqualTo(2L);
    }

    @SuppressWarnings("unchecked")
    private List<String> ordered(String method, String orderBySpec, Object... args) {
        int sort = args.length > 0 && args[0] instanceof Sort<?> ? 0 : -1;
        return ((List<Person>) QueryMethodBridge.executeQuery(repo, method, args, false, false, false, false, orderBySpec, sort, -1, -1, -1)).stream().map(p -> p.id).toList();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void everyFormOfSortNamesAPath(String driver) {
        start(driver);

        assertThat(ordered("findByIdNotOrderByAddress_StreetDesc", "", "x")).containsExactly("p2", "p1");
        assertThat(ordered("findByIdNotOrderByAddressStreetAsc", "", "x")).containsExactly("p1", "p2");
        assertThat(ordered("findByIdNot", "address.street:DESC", "x")).containsExactly("p2", "p1");
        assertThat(ordered("findByIdNot", "address_city_cityName:DESC", "x")).containsExactly("p2", "p1");

        for (String property : new String[] {"address.street", "address_Street", "AddressStreet", "address.str"}) {
            assertThat((List<?>) QueryMethodBridge.executeQuery(repo, "findByIdNot", new Object[] {"x", Sort.desc(property)}, false, false, false, false, "", 1, -1, -1, -1))
                    .extracting(p -> ((Person) p).id).as(property).containsExactly("p2", "p1");
        }
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aWrongSortIsRefusedBeforeAnyQuery(String driver) {
        start(driver);

        assertThatThrownBy(() -> call("findByIdNotOrderByNopeAsc", "x")).hasMessageContaining("nope");
        assertThatThrownBy(() -> ordered("findByIdNot", "nope:ASC", "x")).hasMessageContaining("nope");
        assertThatThrownBy(() -> QueryMethodBridge.executeQuery(repo, "deleteByIdNot", new Object[] {"x", Sort.asc("nope")}, false, false, false, false, "", 1, -1, -1, -1))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("nope");
        assertThat(morphium.createQueryFor(Person.class).countAll()).isEqualTo(2L);
    }

    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @MethodSource("drivers")
    void aCursoredPageOverAPath(String driver) {
        start(driver);

        CursoredPage<Person> first = (CursoredPage<Person>) QueryMethodBridge.executeQuery(repo, "findByIdNotOrderByAddress_City_CityNameAsc",
                new Object[] {"x", PageRequest.ofSize(1)}, false, false, false, false, "", -1, -1, 1, -1, true);
        assertThat(first.content()).extracting(p -> p.id).containsExactly("p1");
        CursoredPage<Person> second = (CursoredPage<Person>) QueryMethodBridge.executeQuery(repo, "findByIdNotOrderByAddress_City_CityNameAsc",
                new Object[] {"x", first.nextPageRequest()}, false, false, false, false, "", -1, -1, 1, -1, true);
        assertThat(second.content()).extracting(p -> p.id).containsExactly("p2");

        assertThatThrownBy(() -> QueryMethodBridge.executeQuery(repo, "findByIdNotOrderByItems_ProductNameAsc", new Object[] {"x", PageRequest.ofSize(1)}, false, false, false, false,
                "", -1, -1, 1, -1, true)).hasMessageContaining("list or map");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aDirectFieldWinsAndAnUntypedValueIsTakenAsWritten(String driver) {
        start(driver);
        PropertyResolver resolver = new PropertyResolver(morphium.getARHelper(), Person.class);

        assertThat(resolver.resolve("AddressZipCode")).isEqualTo("addressZipCode");
        assertThat(resolver.resolve("Address_ZipCode")).isEqualTo("address.zipCode");
        assertThat(resolver.resolve("Free_Anything")).isEqualTo("free.anything");
    }
}
