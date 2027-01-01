package de.caluga.morphium.data;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;
import de.caluga.morphium.annotations.Aliases;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * GH-710: a condition on a field with {@code @Aliases} that asks for null is true only if every name is null or missing, one that asks for a value that is not null is true if one name
 * holds it. On the InMemoryDriver and, with {@code MORPHIUM_TEST_MONGO=host:port}, on MongoDB.
 */
class DerivedAliasNullTest {

    @Entity
    static class Thing {
        @Id
        String id;
        @Aliases("old_name")
        String name;
        @Aliases("old_tags")
        List<String> tags;
    }

    static class Repo extends AbstractMorphiumRepository<Thing, String> {
        Repo(Morphium morphium) {
            super(new RepositoryMetadata(Thing.class, String.class, "id"));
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
        // current: under the current name, legacy: under the old name, nul: an explicit null, none: no key at all
        store("current", "name", "a", "tags", List.of("x"));
        store("legacy", "old_name", "b", "old_tags", List.of("y"));
        store("nul", "name", null, "tags", List.of());
        store("none");
    }

    private void store(String id, Object... keyValues) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", id);

        for (int i = 0; i < keyValues.length; i += 2) {
            doc.put((String) keyValues[i], keyValues[i + 1]);
        }

        try {
            morphium.storeMap(Thing.class, doc);
        } catch (Exception e) {
            throw new IllegalStateException(e);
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

    private Object call(String method, Object... args) {
        return QueryMethodBridge.executeQuery(repo, method, args, false, false, false, false);
    }

    @SuppressWarnings("unchecked")
    private List<String> ids(String method, Object... args) {
        return ((List<Thing>) call(method, args)).stream().map(t -> t.id).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void nullIsAskedForUnderEveryName(String driver) {
        start(driver);

        assertThat(ids("findByNameIsNull")).as("IsNull").containsExactly("none", "nul");
        assertThat(ids("findByName", (Object) null)).as("equals null").containsExactly("none", "nul");
        assertThat(ids("findByNameIn", Arrays.asList("a", null))).as("In with null").containsExactly("current", "none", "nul");
        assertThat(ids("findByNameGreaterThanEqual", (Object) null)).as("GreaterThanEqual null").containsExactly("none", "nul");
        assertThat(ids("findByNameLessThanEqual", (Object) null)).as("LessThanEqual null").containsExactly("none", "nul");
        // $toLower of a missing field is the empty string
        assertThat(ids("findByNameIgnoreCaseLessThan", "A")).as("IgnoreCaseLessThan").containsExactly("none", "nul");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void aValueUnderOneNameIsNotNull(String driver) {
        start(driver);

        assertThat(ids("findByNameIsNotNull")).as("IsNotNull").containsExactly("current", "legacy");
        assertThat(ids("findByNameNot", (Object) null)).as("not null").containsExactly("current", "legacy");
        assertThat(ids("findByNameNotIn", Arrays.asList("a", null))).as("NotIn with null").containsExactly("legacy");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void negationsOfAValueHoldForEveryName(String driver) {
        start(driver);

        assertThat(ids("findByNameNot", "a")).containsExactly("legacy", "none", "nul");
        assertThat(ids("findByNameNot", "b")).containsExactly("current", "none", "nul");
        assertThat(ids("findByNameNotIn", List.of("b"))).containsExactly("current", "none", "nul");
        assertThat(ids("findByNameNotContains", "b")).containsExactly("current", "none", "nul");
        assertThat(ids("findByTagsIsNotEmpty")).containsExactly("current", "legacy", "none");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void deleteByIsNullKeepsTheDocumentsThatHoldAName(String driver) {
        start(driver);

        assertThat(call("deleteByNameIsNull")).isEqualTo(2L);
        assertThat(ids("findByIdNot", "x")).containsExactly("current", "legacy");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void deleteByNullKeepsTheDocumentsThatHoldAName(String driver) {
        start(driver);

        assertThat(call("deleteByName", (Object) null)).isEqualTo(2L);
        assertThat(ids("findByIdNot", "x")).containsExactly("current", "legacy");
    }
}
