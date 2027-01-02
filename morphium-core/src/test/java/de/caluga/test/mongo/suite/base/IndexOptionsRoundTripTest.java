package de.caluga.test.mongo.suite.base;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.wire.MongoConnection;

/** An index created from its listing is the same index, and the original can be created again, as on MongoDB */
@Tag("core")
public class IndexOptionsRoundTripTest extends MultiDriverTestBase {
    private static final String COLL = "idx_options_";

    private record Case(String name, Map<String, Object> key, Map<String, Object> options, Map<String, Object> listed) {
    }

    private static final Map<String, Object> TEXT_DEFAULTS = Doc.of("default_language", "english", "language_override", "language", "textIndexVersion", 3);

    private static Map<String, Object> text(Map<String, Object> weights, Object... other) {
        Map<String, Object> ret = new LinkedHashMap<>(TEXT_DEFAULTS);
        ret.put("weights", weights);

        for (int i = 0; i < other.length; i += 2) {
            ret.put((String) other[i], other[i + 1]);
        }

        return ret;
    }

    private static Map<String, Object> ordered(Object... pairs) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (int i = 0; i < pairs.length; i += 2) {
            ret.put((String) pairs[i], pairs[i + 1]);
        }

        return ret;
    }

    private static List<Case> cases() {
        return List.of(
            new Case("text", Doc.of("t", "text"), Doc.of(), text(Doc.of("t", 1))),
            new Case("textw", Doc.of("t", "text"), Doc.of("weights", Doc.of("t", 7)), text(Doc.of("t", 7))),
            new Case("textother", Doc.of("t", "text"), Doc.of("weights", Doc.of("x", 5)), text(ordered("t", 1, "x", 5))),
            new Case("textcomp", ordered("a", 1, "t", "text", "u", "text"),
                     Doc.of("weights", Doc.of("u", 4), "default_language", "german", "language_override", "lang"),
                     text(ordered("t", 1, "u", 4), "default_language", "german", "language_override", "lang")),
            new Case("textwild", Doc.of("$**", "text"), Doc.of(), text(Doc.of("$**", 1))),
            new Case("wildcard", Doc.of("$**", 1), Doc.of("wildcardProjection", Doc.of("a", 1)), Doc.of("wildcardProjection", Doc.of("a", 1))),
            new Case("geo2d", Doc.of("p", "2d"), Doc.of("min", -10.5, "max", 10.5, "bits", 20), Doc.of("min", -10.5, "max", 10.5, "bits", 20)),
            new Case("sphere", Doc.of("g", "2dsphere"), Doc.of("2dsphereIndexVersion", 3), Doc.of("2dsphereIndexVersion", 3)),
            new Case("levels", Doc.of("g", "2dsphere"), Doc.of("finestIndexedLevel", 20, "coarsestIndexedLevel", 3),
                     Doc.of("finestIndexedLevel", 20, "coarsestIndexedLevel", 3)),
            new Case("bucket", Doc.of("g", "2dsphere"), Doc.of("bucketSize", 5), Doc.of("bucketSize", 5)),
            new Case("collation", Doc.of("c", 1), Doc.of("collation", Doc.of("locale", "de", "strength", 2)), Doc.of()),
            new Case("storage", Doc.of("z", 1), Doc.of("storageEngine", Doc.of("wiredTiger", Doc.of())),
                     Doc.of("storageEngine", Doc.of("wiredTiger", Doc.of()))),
            new Case("hidden", Doc.of("h", 1), Doc.of("hidden", true), Doc.of("hidden", true)));
    }

    private static MongoConnection connect(Morphium m) throws Exception {
        return m.getDriver().getPrimaryConnection(null);
    }

    private static String db(Morphium m) {
        return m.getConfig().connectionSettings().getDatabase();
    }

    /** 0 if the command was done, else the code it was refused with */
    private static int create(Morphium m, String coll, Map<String, Object> spec) throws Exception {
        MongoConnection con = connect(m);

        try {
            new CreateIndexesCommand(con).setDb(db(m)).setColl(coll).setIndexes(List.of(new LinkedHashMap<>(spec))).execute();
            return 0;
        } catch (MorphiumDriverException e) {
            return ((Number) e.getMongoCode()).intValue();
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    /** the listing as the server sends it: IndexDescription does not carry every option */
    private static Map<String, Object> listing(Morphium m, String coll, String name) throws Exception {
        MongoConnection con = connect(m);

        try {
            var cmd = new ListIndexesCommand(con).setDb(db(m)).setColl(coll);
            var cursor = con.getAnswerFor(con.sendCommand(cmd), 100);

            while (cursor.hasNext()) {
                Map<String, Object> index = cursor.next();

                if (name.equals(index.get("name"))) {
                    return new LinkedHashMap<>(index);
                }
            }

            return null;
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static Map<String, Object> spec(Case c) {
        Map<String, Object> ret = ordered("key", c.key(), "name", c.name());
        ret.putAll(c.options());
        return ret;
    }

    /** numbers by value: the wire does not keep their classes */
    private static Object byValue(Object value) {
        if (value instanceof Number n) {
            return n.doubleValue();
        }

        if (value instanceof Map<?, ?> map) {
            Map<Object, Object> ret = new HashMap<>();
            map.forEach((k, v) -> ret.put(k, byValue(v)));
            return ret;
        }

        return value;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theListingAndTheOriginalAreTheSameIndex(Morphium m) throws Exception {
        try (m) {
            List<String> wrong = new ArrayList<>();

            for (Case c : cases()) {
                String coll = COLL + c.name();
                m.dropCollection(Object.class, coll, null);
                assertThat(create(m, coll, spec(c))).as(c.name() + ": create").isZero();
                Map<String, Object> listed = listing(m, coll, c.name());

                for (var e : c.listed().entrySet()) {
                    if (!java.util.Objects.equals(byValue(e.getValue()), byValue(listed.get(e.getKey())))) {
                        wrong.add(c.name() + ": " + e.getKey() + " listed as " + listed.get(e.getKey()));
                    }
                }

                int again = create(m, coll, listed);
                int original = create(m, coll, spec(c));
                // what a secondary or a restore does, then the application asks for its own index again
                m.dropCollection(Object.class, coll, null);
                int fromListing = create(m, coll, listed);
                int app = create(m, coll, spec(c));
                int listedAgain = create(m, coll, listed);

                if (again != 0 || original != 0 || fromListing != 0 || app != 0 || listedAgain != 0) {
                    wrong.add(c.name() + ": codes " + List.of(again, original, fromListing, app, listedAgain));
                } else if (!byValue(listed).equals(byValue(listing(m, coll, c.name())))) {
                    wrong.add(c.name() + ": listing changed from " + listed + " to " + listing(m, coll, c.name()));
                }

                m.dropCollection(Object.class, coll, null);
            }

            assertThat(wrong).isEmpty();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void otherOptionsAreStillRefused(Morphium m) throws Exception {
        try (m) {
            List<String> wrong = new ArrayList<>();
            record Other(String name, Object... options) {
            }

            List<Other> others = List.of(
                new Other("text", "weights", Doc.of("t", 2)), new Other("text", "default_language", "german"),
                new Other("text", "language_override", "lang"), new Other("textw", "weights", Doc.of("t", 8)),
                new Other("textw"), new Other("textother"), new Other("textcomp", "weights", Doc.of("u", 4)),
                new Other("wildcard", "wildcardProjection", Doc.of("b", 1)), new Other("wildcard"),
                new Other("geo2d", "min", -10, "max", 10, "bits", 20), new Other("geo2d", "min", -10.5, "max", 10.5, "bits", 21));

            for (Case c : cases()) {
                String coll = COLL + c.name();
                List<Other> own = others.stream().filter(o -> o.name().equals(c.name())).toList();

                if (own.isEmpty()) {
                    continue;
                }

                m.dropCollection(Object.class, coll, null);
                assertThat(create(m, coll, spec(c))).isZero();

                for (Other o : own) {
                    Map<String, Object> other = ordered("key", c.key(), "name", c.name());

                    for (int i = 0; i < o.options().length; i += 2) {
                        other.put((String) o.options()[i], o.options()[i + 1]);
                    }

                    int code = create(m, coll, other);

                    // the projection says which index it is, as the collation does
                    if (code != (o.name().equals("wildcard") ? 86 : 85)) {
                        wrong.add(other + ": " + code);
                    }
                }

                m.dropCollection(Object.class, coll, null);
            }

            assertThat(wrong).isEmpty();
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anotherProjectionIsAnotherIndex(Morphium m) throws Exception {
        try (m) {
            String coll = COLL + "projections";
            Map<String, Object> key = Doc.of("$**", 1);
            m.dropCollection(Object.class, coll, null);
            assertThat(create(m, coll, ordered("key", key, "name", "a", "wildcardProjection", Doc.of("a", 1)))).isZero();
            assertThat(create(m, coll, ordered("key", key, "name", "b", "wildcardProjection", Doc.of("b", 1)))).isZero();
            assertThat(create(m, coll, ordered("key", key, "name", "a", "wildcardProjection", Doc.of("a", true)))).isZero();
            m.dropCollection(Object.class, coll, null);
        }
    }

    @Entity
    @Index("t:text")
    public static class PlainText {
        @Id
        MorphiumId id;
        String t;
    }

    @Entity
    @Index(value = "t:text", options = "default_language:german, language_override:lang")
    public static class LanguageText {
        @Id
        MorphiumId id;
        String t;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void noTextIndexOfAnEntityIsReportedMissing(Morphium m) throws Exception {
        try (m) {
            for (Class<?> entity : List.of(PlainText.class, LanguageText.class)) {
                m.dropCollection(entity);
                m.ensureIndicesFor(entity);
                assertThat(m.getMissingIndicesFor(entity)).as(entity.getSimpleName()).isEmpty();
                m.dropCollection(entity);
            }
        }
    }
}
