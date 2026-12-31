package de.caluga.morphium.quarkus.deployment;

import de.caluga.morphium.annotations.AdditionalData;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.Transient;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Indexer;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** GH-695: what the build accepts and refuses in the property names of derived methods; the runtime cases are in {@code DerivedPathTest}. */
class JandexPropertiesTest {

    @Embedded
    public static class City {
        public String cityName;
    }

    @Embedded
    public static class Address {
        public String zipCode;
        public City city;
    }

    @Embedded
    public static class Item {
        public String productName;
    }

    @Embedded
    public static class Foo {
        public String barBaz;
    }

    @Embedded
    public static class FooBar {
        public String baz;
    }

    public static class Base<T> {
        public T payload;
        public String inherited;
    }

    public static class NotIndexed {
        public String anything;
    }

    @Entity
    public static class Person extends Base<City> {
        @Id
        public String key;
        public Address address;
        public List<Item> items;
        public Map<String, String> attrs;
        @Reference
        public Address referenced;
        @Transient
        public String ignored;
        public NotIndexed other;
        public Object free;
        public Foo foo;
        public FooBar fooBar;
    }

    @Entity
    public static class Loose {
        @Id
        public String id;
        @AdditionalData
        public Map<String, Object> rest;
    }

    private static JandexProperties properties(Class<?> entity) throws Exception {
        Indexer indexer = new Indexer();

        for (Class<?> c : new Class<?>[] {City.class, Address.class, Item.class, Foo.class, FooBar.class, Base.class, Person.class, Loose.class}) {
            try (InputStream in = JandexPropertiesTest.class.getClassLoader().getResourceAsStream(c.getName().replace('.', '/') + ".class")) {
                indexer.index(in);
            }
        }

        IndexView index = indexer.complete();
        return new JandexProperties(index, index.getClassByName(DotName.createSimple(entity.getName())));
    }

    @Test
    void acceptsWhatTheRuntimeResolves() throws Exception {
        JandexProperties p = properties(Person.class);

        Map<String, String> accepted = Map.ofEntries(Map.entry("Inherited", "inherited"), Map.entry("Id", "key"), Map.entry("_id", "key"),
                Map.entry("Address_Zipcode", "address.zipCode"), Map.entry("AddressZipCode", "address.zipCode"), Map.entry("AddressCityCityName", "address.city.cityName"),
                Map.entry("Items_ProductName", "items.productName"), Map.entry("ItemsProductName", "items.productName"), Map.entry("Attrs_Colour", "attrs.colour"),
                Map.entry("Payload_CityName", "payload.cityName"), Map.entry("PayloadCityName", "payload.cityName"), Map.entry("Other_Anything", "other.anything"),
                Map.entry("Free_Anything", "free.anything"), Map.entry("OtherAnything", "otherAnything"));

        accepted.forEach((name, path) -> assertThat(p.resolve(name)).as(name).isEqualTo(path));
        assertThat(properties(Loose.class).resolve("Colour")).isEqualTo("colour");
    }

    @Test
    void aSortNameTakesADot() throws Exception {
        JandexProperties p = properties(Person.class);

        assertThat(p.resolveValue("address.city.cityName")).isEqualTo("address.city.cityName");
        assertThatThrownBy(() -> p.resolveValue("address.nope")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesWhatTheIndexShowsToBeWrong() throws Exception {
        JandexProperties p = properties(Person.class);

        for (String name : new String[] {"Nope", "Address_Nope", "Nope_ZipCode", "Payload_Nope", "Ignored", "Referenced_ZipCode", "FooBarBaz", "Address_CityCityName"}) {
            assertThatThrownBy(() -> p.resolve(name)).as(name).isInstanceOf(IllegalArgumentException.class);
        }

        assertThatThrownBy(() -> p.resolveUpdateCondition("Items_ProductName")).hasMessageContaining("list or map");
    }
}
