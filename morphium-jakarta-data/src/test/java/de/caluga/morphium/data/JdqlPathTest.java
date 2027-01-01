package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.AdditionalData;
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
import de.caluga.morphium.query.ReturnDocument;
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
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-237: every path of a JDQL statement gets the stored names. On the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port}, on MongoDB.
 */
class JdqlPathTest {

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
        int houseNumber;
        String secondLine;
    }

    @Embedded
    static class Item {
        String productName;
        String unitName;
    }

    /** a subtype that is not registered */
    static class SubItem extends Item {
        String extraField;
    }

    @Entity
    static class Customer {
        @Id
        String id;
        String fullName;
    }

    @Entity
    static class Person {
        @Id
        String id;
        Address address;
        String firstName;
        @Aliases("old_name")
        String lastName;
        List<Item> items;
        Item[] arr;
        Map<String, Item> byKey;
        Map<Kind, String> byKind;
        @Reference
        Customer customer;
        Object free;
    }

    @Entity
    static class Open {
        @Id
        String id;
        String knownName;
        @AdditionalData(readOnly = false)
        Map<String, Object> rest;
    }

    public record ByStreet(String street, long count) {
    }

    public record ByPlace(String street, String city, long count, long total) {
    }

    static class Repo extends AbstractMorphiumRepository<Person, String> {
        Repo(Morphium morphium) {
            super(new RepositoryMetadata(Person.class, String.class, "id"));
            setMorphium(morphium);
        }
    }

    static class OpenRepo extends AbstractMorphiumRepository<Open, String> {
        OpenRepo(Morphium morphium) {
            super(new RepositoryMetadata(Open.class, String.class, "id"));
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
        store("p1", "Main", "Berlin", 1, Kind.HOME, OWNER, "widget", "Lovelace");
        store("p2", "Side", "Hamburg", 2, Kind.WORK, new MorphiumId(), "gadget", "Turing");
        store("p3", "Park", "Aachen", 4, Kind.WORK, new MorphiumId(), "gizmo", "Hopper");
    }

    private void store(String id, String street, String city, int number, Kind kind, MorphiumId owner, String product, String last) {
        Person p = new Person();
        p.id = id;
        p.address = new Address();
        p.address.zipCode = "z" + number;
        p.address.street = street;
        p.address.city = new City();
        p.address.city.cityName = city;
        p.address.kind = kind;
        p.address.owner = owner;
        p.address.houseNumber = number;
        p.address.secondLine = number == 1 ? "x" : null;
        p.firstName = "f" + id;
        p.lastName = last;
        p.items = List.of(item(product));
        p.arr = new Item[] {item(product)};
        p.byKey = Map.of("street", item(product));
        p.byKind = Map.of(Kind.HOME, product);
        p.free = Map.of("someKey", product);
        morphium.store(p);
    }

    private static Item item(String name) {
        Item item = new Item();
        item.productName = name;
        item.unitName = "pc";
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

    private Object run(String jdql, String params, Object... args) {
        return JdqlMethodBridge.executeJdql(repo, jdql, params, -1, -1, -1, -1, args, false, false, false, false, false, "", false, null);
    }

    @SuppressWarnings("unchecked")
    private List<String> ids(String where) {
        return ((List<Person>) run("WHERE " + where, "")).stream().map(p -> p.id).sorted().toList();
    }

    private Person read(String id) {
        return morphium.createQueryFor(Person.class).f("id").eq(id).get();
    }

    private long update(String jdql) {
        return JdqlMethodBridge.executeJdqlUpdate(repo, jdql, "", new Object[0]);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void pathsInEveryOperator(String driver) {
        start(driver);

        assertThat(ids("address.street = 'Main'")).containsExactly("p1");
        assertThat(ids("items.productName = 'widget'")).containsExactly("p1");
        assertThat(ids("arr.productName = 'gadget'")).containsExactly("p2");
        assertThat(ids("arr.productName <> 'gadget'")).containsExactly("p1", "p3");
        assertThat(ids("byKey.street.productName = 'gizmo'")).containsExactly("p3");
        assertThat(ids("address.street IN ('Main', 'Side')")).containsExactly("p1", "p2");
        assertThat(ids("address.street NOT IN ('Main', 'Side')")).containsExactly("p3");
        assertThat(ids("items.productName IN ('widget')")).containsExactly("p1");
        assertThat(ids("address.houseNumber BETWEEN 2 AND 4")).containsExactly("p2", "p3");
        assertThat(ids("address.houseNumber NOT BETWEEN 2 AND 3")).containsExactly("p1", "p3");
        assertThat(ids("address.street LIKE 'Ma%'")).containsExactly("p1");
        assertThat(ids("address.street NOT LIKE 'Ma%'")).containsExactly("p2", "p3");
        assertThat(ids("items.productName LIKE 'g%'")).containsExactly("p2", "p3");
        assertThat(ids("address.secondLine IS NULL")).containsExactly("p2", "p3");
        assertThat(ids("address.secondLine IS NOT NULL")).containsExactly("p1");
        assertThat(ids("address.city.cityName = 'Aachen' OR address.street = 'Main'")).containsExactly("p1", "p3");
        assertThat(ids("NOT (items.productName = 'widget' OR address.street = 'Side')")).containsExactly("p3");
        assertThat(ids("address.owner = '" + OWNER + "'")).containsExactly("p1");
        assertThat(ids("address.kind = HOME")).containsExactly("p1");
        assertThat(((List<?>) run("WHERE address.owner = :o", "o:0", OWNER.toString()))).hasSize(1);
        assertThat((long) JdqlMethodBridge.executeJdql(repo, "WHERE items.productName = 'widget'", "", -1, -1, -1, -1, new Object[0], false, true, false, false, false, "", false, null))
            .isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void idThisIsTheId(String driver) {
        start(driver);

        assertThat(ids("id(this) = 'p2'")).containsExactly("p2");
        assertThat(ids("ID(THIS) IN ('p1', 'p3')")).containsExactly("p1", "p3");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void onlyTheCurrentNameOfAnAliasIsAskedFor(String driver) throws Exception {
        start(driver);
        Map<String, Object> legacy = new LinkedHashMap<>();
        legacy.put("_id", "legacy");
        legacy.put("old_name", "Turing");
        morphium.storeMap(Person.class, legacy);

        assertThat(ids("lastName = 'Turing'")).containsExactly("p2");
        assertThat(ids("old_name = 'Turing'")).containsExactly("p2");
        assertThat(ids("lastName <> 'Turing'")).containsExactly("legacy", "p1", "p3");
        assertThat(JdqlMethodBridge.executeJdqlDelete(repo, "DELETE FROM Person WHERE lastName = 'Turing'", "", new Object[0])).isEqualTo(1);
        assertThat(read("legacy")).isNotNull();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @SuppressWarnings("unchecked")
    void orderAndSelect(String driver) {
        start(driver);

        assertThat((List<Person>) run("ORDER BY address.street", "")).extracting(p -> p.id).containsExactly("p1", "p3", "p2");
        assertThat((List<Person>) JdqlMethodBridge.executeJdql(repo, "WHERE address.houseNumber > 0", "", 0, -1, -1, -1, new Object[] {Sort.desc("address_Street")}, false, false,
                false, false, false, "", false, null)).extracting(p -> p.id).containsExactly("p2", "p3", "p1");
        assertThat((List<Person>) run("SELECT address.street WHERE id = 'p1'", "")).singleElement().satisfies(p -> {
            assertThat(p.address.street).isEqualTo("Main");
            assertThat(p.firstName).isNull();
        });
        assertThat((List<String>) JdqlMethodBridge.executeJdql(repo, "SELECT address.street ORDER BY address.street", "", -1, -1, -1, -1, new Object[0], false, false, false,
                false, false, "", false, "java.lang.String")).containsExactly("Main", "Park", "Side");
        assertThat((List<String>) JdqlMethodBridge.executeJdql(repo, "SELECT byKey.street.productName ORDER BY address.street", "", -1, -1, -1, -1, new Object[0], false, false,
                false, false, false, "", false, "java.lang.String")).containsExactly("widget", "gizmo", "gadget");
        CursoredPage<Person> first = (CursoredPage<Person>) JdqlMethodBridge.executeJdql(repo, "ORDER BY address.street", "", -1, -1, 0, -1,
                new Object[] {PageRequest.ofSize(2)}, false, false, false, false, true, "", false, null);
        assertThat(first.content()).extracting(p -> p.id).containsExactly("p1", "p3");
        CursoredPage<Person> second = (CursoredPage<Person>) JdqlMethodBridge.executeJdql(repo, "ORDER BY address.street", "", -1, -1, 0, -1,
                new Object[] {first.nextPageRequest()}, false, false, false, false, true, "", false, null);
        assertThat(second.content()).extracting(p -> p.id).containsExactly("p2");
        Page<Person> page = (Page<Person>) JdqlMethodBridge.executeJdql(repo, "WHERE address.kind = WORK", "", -1, -1, 0, -1,
                new Object[] {PageRequest.ofSize(1).withTotal()}, false, false, false, false, false, "", false, null);
        assertThat(page.totalElements()).isEqualTo(2);
    }

    private Object aggregate(String jdql, Class<?> record) {
        return JdqlMethodBridge.executeJdql(repo, jdql, "", -1, -1, -1, -1, new Object[0], false, false, false, false, false, "", false, record == null ? null : record.getName());
    }

    @ParameterizedTest
    @MethodSource("drivers")
    @SuppressWarnings("unchecked")
    void aggregatesOnPaths(String driver) {
        start(driver);

        assertThat(aggregate("SELECT COUNT(address.secondLine)", null)).isEqualTo(1L);
        // the in memory driver sums to a double
        assertThat(((Number) aggregate("SELECT SUM(address.houseNumber)", null)).longValue()).isEqualTo(7);
        assertThat(((Number) aggregate("SELECT MIN(address.houseNumber) WHERE address.kind = WORK", null)).longValue()).isEqualTo(2);
        assertThat((List<ByStreet>) aggregate("SELECT address.street, COUNT(this) GROUP BY address.street HAVING COUNT(this) > 0 ORDER BY address.street", ByStreet.class))
            .containsExactly(new ByStreet("Main", 1), new ByStreet("Park", 1), new ByStreet("Side", 1));
        assertThat((List<ByPlace>) aggregate("SELECT address.street, address.city.cityName, COUNT(this), SUM(address.houseNumber) GROUP BY address.street, address.city.cityName"
                + " HAVING SUM(address.houseNumber) > 1 ORDER BY address.city.cityName", ByPlace.class))
            .containsExactly(new ByPlace("Park", "Aachen", 1, 4), new ByPlace("Side", "Hamburg", 1, 2));
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void writesSelectAndChangeByPath(String driver) {
        start(driver);

        assertThat(update("UPDATE Person SET firstName = 'w' WHERE items.productName = 'widget'")).isEqualTo(1);
        assertThat(read("p1").firstName).isEqualTo("w");
        assertThat(update("UPDATE Person SET address.street = 'New', byKey.street.productName = 'n', items.0.productName = 'i' WHERE id = 'p1'")).isEqualTo(1);
        Person p1 = read("p1");
        assertThat(p1.address.street).isEqualTo("New");
        assertThat(p1.byKey.get("street").productName).isEqualTo("n");
        assertThat(p1.items.get(0).productName).isEqualTo("i");
        assertThat(ids("address.street = 'New' AND items.productName = 'i'")).containsExactly("p1");
        assertThat(update("UPDATE Person SET address.houseNumber = address.houseNumber + 10, address.kind = 'WORK' WHERE id = 'p1'")).isEqualTo(1);
        assertThat(read("p1").address.houseNumber).isEqualTo(11);
        assertThat(ids("address.kind = WORK AND id = 'p1'")).containsExactly("p1");

        String spec = new AtomicUpdateSpec("items.productName = 'gizmo'", List.of("address.street='Atomic'"), List.of(), List.of("address.houseNumber=1"), false, false,
                ReturnDocument.AFTER, "address.street:ASC", "").encode();
        Person changed = (Person) JdqlMethodBridge.executeAtomicDocument(repo, spec, new Object[0]);
        assertThat(changed.address.street).isEqualTo("Atomic");
        assertThat(changed.address.houseNumber).isEqualTo(5);

        assertThat(JdqlMethodBridge.executeJdqlDelete(repo, "DELETE FROM Person WHERE arr.productName = 'gadget'", "", new Object[0])).isEqualTo(1);
        assertThat(morphium.createQueryFor(Person.class).countAll()).isEqualTo(2);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void anUpdateThroughAListWithoutAPositionIsRefused(String driver) {
        start(driver);

        for (String set : new String[] {"items.productName = 'x'", "items.productName = NULL", "arr.productName = 'x'", "items.unitName = 'x', firstName = 'y'"}) {
            assertThatThrownBy(() -> update("UPDATE Person SET " + set + " WHERE id = 'p1'")).as(set).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Person").hasMessageContaining(set.substring(0, set.indexOf(' ')));
        }

        String spec = new AtomicUpdateSpec("id = 'nobody'", List.of("items.productName='x'"), List.of(), List.of(), true, false, ReturnDocument.AFTER, "", "").encode();
        assertThatThrownBy(() -> JdqlMethodBridge.executeAtomicCount(repo, spec, new Object[0])).isInstanceOf(IllegalArgumentException.class);
        assertThat(read("p1").firstName).isEqualTo("fp1");
        assertThat(read("p1").items.get(0).productName).isEqualTo("widget");
        assertThat(morphium.createQueryFor(Person.class).countAll()).isEqualTo(3);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void whatCannotBeTranslatedIsSentAsWritten(String driver) {
        start(driver);

        // a path through a @Reference, an enum-keyed map and the fields of an Object
        assertThat(ids("customer.fullName = 'x'")).isEmpty();
        assertThat(ids("byKind.HOME = 'widget'")).containsExactly("p1");
        assertThat(ids("free.someKey = 'gadget'")).containsExactly("p2");
        Person p = read("p1");
        SubItem sub = new SubItem();
        sub.productName = "s";
        sub.extraField = "e";
        p.items = List.of(sub);
        morphium.store(p);
        assertThat(ids("items.extra_field = 'e'")).containsExactly("p1");
        assertThatThrownBy(() -> ids("nope = 'x'")).hasMessageContaining("Field not found nope");

        OpenRepo open = new OpenRepo(morphium);
        Open o = new Open();
        o.id = "o";
        o.knownName = "k";
        o.rest = new LinkedHashMap<>(Map.of("extraKey", "e"));
        morphium.store(o);

        for (String where : new String[] {"knownName = 'k'", "extraKey = 'e'"}) {
            assertThat((List<?>) JdqlMethodBridge.executeJdql(open, "WHERE " + where, "", -1, -1, -1, -1, new Object[0], false, false, false, false, false, "", false, null))
                .as(where).hasSize(1);
        }
    }
}
