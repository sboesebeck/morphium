package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.IndexDescription;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Index;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropIndexesCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.ListCollectionsCommand;
import de.caluga.morphium.driver.commands.ListIndexesCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** GitHub #702: createIndexes refuses what MongoDB refuses, with its code. */
@Tag("core")
public class CreateIndexesParityTest extends MultiDriverTestBase {
    private static final String COLL = "create_idx_parity";

    private interface OnConnection<T> {
        T run(MongoConnection con) throws Exception;
    }

    private static <T> T on(Morphium m, OnConnection<T> command) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            return command.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    private static String db(Morphium m) {
        return m.getConfig().connectionSettings().getDatabase();
    }

    /** a key or option document from pairs, in order */
    private static Map<String, Object> doc(Object... pairs) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (int i = 0; i < pairs.length; i += 2) {
            ret.put((String) pairs[i], pairs[i + 1]);
        }

        return ret;
    }

    private static Map<String, Object> spec(Map<String, Object> key, String name, Object... options) {
        Map<String, Object> ret = doc("key", key, "name", name);
        ret.putAll(doc(options));
        return ret;
    }

    private static final Map<String, Object> A = doc("a", 1);
    private static final Map<String, Object> B = doc("b", 1);

    /** 0 if the command was done, else the code it was refused with */
    @SafeVarargs
    private static int create(Morphium m, String coll, Map<String, Object>... specs) throws Exception {
        List<Map<String, Object>> indexes = new ArrayList<>();

        for (var s : specs) {
            indexes.add(new LinkedHashMap<>(s));
        }

        try {
            on(m, con -> new CreateIndexesCommand(con).setDb(db(m)).setColl(coll).setIndexes(indexes).execute());
        } catch (MorphiumDriverException e) {
            return ((Number) e.getMongoCode()).intValue();
        }

        return 0;
    }

    private static List<String> names(Morphium m) throws Exception {
        return on(m, con -> new ListIndexesCommand(con).setDb(db(m)).setColl(COLL).execute()).stream().map(IndexDescription::getName).sorted().toList();
    }

    private static boolean exists(Morphium m) throws Exception {
        return on(m, con -> new ListCollectionsCommand(con).setDb(db(m)).execute()).stream().anyMatch(c -> COLL.equals(c.get("name")));
    }

    /** the collection with one index "one" on {a: 1} */
    private static void setup(Morphium m) throws Exception {
        m.dropCollection(Object.class, COLL, null);
        assertThat(create(m, COLL, spec(A, "one"))).isZero();
    }

    private record Row(int code, Map<String, Object> spec) {
    }

    private static Row row(int code, Map<String, Object> key, String name, Object... options) {
        return new Row(code, spec(key, name, options));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void refusesWhatMongoDbRefuses(Morphium m) throws Exception {
        try (m) {
            List<Row> rows = new ArrayList<>(List.of(
                row(85, A, "two"), row(86, B, "one"), row(86, A, "one", "unique", true), row(86, A, "one", "sparse", true),
                row(86, A, "one", "partialFilterExpression", doc("a", 1)), row(86, A, "one", "collation", doc("locale", "de")),
                row(85, A, "one", "expireAfterSeconds", 5), row(85, A, "two", "expireAfterSeconds", 5), row(85, A, "one", "hidden", true),
                row(85, A, "two", "background", true), row(85, A, "two", "unique", false), row(85, doc("a", 1.0), "two"),
                row(85, A, "two", "expireAfterSeconds", "5"),
                row(2, doc("_id", -1), "x"), row(197, doc("_id", 1), "x", "unique", true), row(197, doc("_id", 1), "_id_", "unique", false),
                row(197, doc("_id", 1), "x", "expireAfterSeconds", 5), row(197, doc("_id", 1), "x", "sparse", true),
                row(197, doc("_id", 1), "x", "hidden", true), row(197, doc("_id", 1), "x", "background", true),
                row(197, doc("_id", 1), "x", "partialFilterExpression", doc("a", 1)), row(2, B, "_id_"), row(2, A, "_id_"),
                row(67, B, "t", "expireAfterSeconds", -1), row(67, B, "t", "expireAfterSeconds", "5"), row(67, B, "t", "expireAfterSeconds", true),
                row(67, B, "t", "expireAfterSeconds", 2147483648L), row(67, doc(), "t"), row(67, doc("d", 0), "t"), row(67, doc("d", -0.0), "t"),
                row(67, doc("d", "x"), "t"), row(67, doc("d", true), "t"), row(67, doc("d", null), "t"), row(67, doc("d", ""), "t"),
                row(67, doc("d", doc()), "t"), row(67, doc("", 1), "t"), row(67, doc("$a", 1), "t"), row(67, doc("a..b", 1), "t"),
                row(67, doc("a.$b", 1), "t"), row(67, doc("d", 0), "_id_"), row(67, B, ""), row(2, B, "*"),
                row(197, B, "t", "foo", 1), row(197, doc("d", 0), "t", "foo", 1), row(197, B, "t", "defaultLanguage", "en"),
                row(197, B, "t", "languageOverride", "x"), row(197, B, "t", "safe", true), row(14, B, "t", "unique", "yes"),
                row(14, B, "t", "sparse", "x")));
            rows.add(new Row(14, doc("key", B, "name", 5)));
            rows.add(new Row(14, doc("key", "b", "name", "t")));
            rows.add(new Row(9, doc("name", "t")));
            rows.add(new Row(9, doc("key", B)));
            rows.add(new Row(67, doc("key", doc("d", 0))));

            try {
                setup(m);

                for (Row row : rows) {
                    assertThat(create(m, COLL, row.spec())).as("code of " + row.spec()).isEqualTo(row.code());
                    assertThat(names(m)).as("indexes after " + row.spec()).containsExactly("_id_", "one");
                }

                assertThat(create(m, COLL)).as("no index at all").isEqualTo(2);
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void acceptsWhatMongoDbAccepts(Morphium m) throws Exception {
        try (m) {
            try {
                setup(m);

                for (var same : List.of(spec(A, "one"), spec(doc("a", 1.0), "one"), spec(A, "one", "unique", false, "sparse", false),
                                        spec(A, "one", "background", true), spec(doc("_id", 1), "x"), spec(doc("_id", 1.0), "_id_"))) {
                    assertThat(create(m, COLL, same)).as("code of " + same).isZero();
                    assertThat(names(m)).as("indexes after " + same).containsExactly("_id_", "one");
                }

                assertThat(create(m, COLL, spec(A, "one"), spec(A, "one"))).as("an existing index twice").isZero();

                for (var other : List.of(spec(B, "b", "unique", 1, "sparse", 1.0), spec(doc("c", -2), "c"), spec(doc("d", 1.5), "d"), spec(doc("e", "2d"), "e"),
                                         spec(doc("f", "hashed"), "f"), spec(doc("a.$id", 1), "g"), spec(doc("i", 1), "_id_1"),
                                         spec(doc("j", 1), "j", "expireAfterSeconds", 0, "bucketSize", 1, "dropDups", true, "v", 2))) {
                    assertThat(create(m, COLL, other)).as("code of " + other).isZero();
                }

                assertThat(names(m)).containsExactly("_id_", "_id_1", "b", "c", "d", "e", "f", "g", "j", "one");
                // 1 and 1.0 are stored as true
                assertThat(create(m, COLL, spec(B, "b", "unique", true, "sparse", true))).isZero();
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    /** #703: the key $** is a field of the index and not one of the driver's own fields */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void wildcardIndexes(Morphium m) throws Exception {
        try (m) {
            try {
                setup(m);
                assertThat(create(m, COLL, spec(doc("$**", 1), "all"), spec(doc("b.$**", 1), "below"), spec(doc("$**", -1), "down"))).isZero();
                Map<String, Object> keys = new LinkedHashMap<>();

                for (IndexDescription index : on(m, con -> new ListIndexesCommand(con).setDb(db(m)).setColl(COLL).execute())) {
                    index.getKey().forEach((field, direction) -> keys.put(index.getName() + " " + field, ((Number) direction).intValue()));
                }

                assertThat(keys).isEqualTo(doc("_id_ _id", 1, "one a", 1, "all $**", 1, "below b.$**", 1, "down $**", -1));
                assertThat(create(m, COLL, spec(doc("$**", 1), "all"))).as("the same one").isZero();
                assertThat(create(m, COLL, spec(doc("$**", 1), "other"))).as("another name").isEqualTo(85);

                for (Row row : List.of(row(67, doc("c.$**", 1), "c", "unique", true), row(67, doc("c.$**", 1), "c", "sparse", true),
                                       row(67, doc("c.$**", 1), "c", "expireAfterSeconds", 5), row(67, doc("$**", "hashed"), "c"),
                                       row(0, doc("c.$**", 1), "c", "unique", false))) {
                    assertThat(create(m, COLL, row.spec())).as("code of " + row.spec()).isEqualTo(row.code());
                }

                insert(m, doc("_id", 1, "b", doc("c", 2)));
                assertThat(count(m, doc("b.c", 2))).isEqualTo(1);
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    private record Several(int code, Map<String, Object> first, Map<String, Object> second) {
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void allIndexesOfOneCommandOrNone(Morphium m) throws Exception {
        try (m) {
            var b = spec(B, "b");
            List<Several> rows = List.of(new Several(67, b, spec(doc("d", 0), "d")), new Several(85, b, spec(A, "two")), new Several(68, b, b),
                                         new Several(85, b, spec(B, "b2")), new Several(86, b, spec(doc("d", 1), "b")), new Several(86, b, spec(B, "b", "unique", true)),
                                         new Several(67, spec(A, "two"), spec(doc("d", 0), "d")));

            try {
                for (Several row : rows) {
                    setup(m);
                    assertThat(create(m, COLL, row.first(), row.second())).as("code of " + row.first() + ", " + row.second()).isEqualTo(row.code());
                    assertThat(names(m)).containsExactly("_id_", "one");
                }

                m.dropCollection(Object.class, COLL, null);
                assertThat(create(m, COLL, b, spec(doc("d", 0), "d"))).isEqualTo(67);
                assertThat(exists(m)).as("a refused command creates no collection").isFalse();
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    private static int dropError(Morphium m, Object index) throws Exception {
        try {
            on(m, con -> new DropIndexesCommand(con).setDb(db(m)).setColl(COLL).setIndex(index).execute());
        } catch (MorphiumDriverException e) {
            return ((Number) e.getMongoCode()).intValue();
        }

        return 0;
    }

    private static void insert(Morphium m, Map<String, Object> document) throws Exception {
        on(m, con -> new InsertMongoCommand(con).setDb(db(m)).setColl(COLL).setDocuments(List.of(document)).execute());
    }

    private static int insertError(Morphium m, Map<String, Object> document) throws Exception {
        try {
            insert(m, document);
        } catch (MorphiumDriverException e) {
            return ((Number) e.getMongoCode()).intValue();
        }

        return 0;
    }

    private static int count(Morphium m, Map<String, Object> filter) throws Exception {
        return on(m, con -> new FindCommand(con).setDb(db(m)).setColl(COLL).setFilter(filter).execute()).size();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void twoIndexesOnOneKey(Morphium m) throws Exception {
        try (m) {
            try {
                m.dropCollection(Object.class, COLL, null);
                insert(m, doc("a", 1));
                insert(m, doc("a", 7));
                insert(m, doc("c", 1));
                // the partial one first: it must not answer for the documents it leaves out
                assertThat(create(m, COLL, spec(A, "some", "partialFilterExpression", doc("a", doc("$gt", 5))))).isZero();
                assertThat(create(m, COLL, spec(A, "plain"))).isZero();
                assertThat(create(m, COLL, spec(A, "sparse", "sparse", true))).isZero();
                assertThat(create(m, COLL, spec(A, "de", "collation", doc("locale", "de")))).isZero();
                assertThat(create(m, COLL, spec(A, "de", "collation", doc("locale", "de", "strength", 3)))).as("the default spelled out").isZero();
                assertThat(create(m, COLL, spec(A, "de2", "collation", doc("locale", "de")))).isEqualTo(85);
                assertThat(count(m, doc("a", 1))).isEqualTo(1);
                assertThat(count(m, doc("a", null))).isEqualTo(1);
                assertThat(insertError(m, doc("a", 1))).isZero();
                assertThat(create(m, COLL, spec(A, "uniq", "unique", true))).as("duplicates").isEqualTo(11000);
                assertThat(create(m, COLL, spec(doc("c", 1), "c"), spec(doc("c", 1), "cu", "unique", true, "sparse", true))).isZero();
                assertThat(insertError(m, doc("c", 1))).as("unique beside plain").isEqualTo(11000);
                assertThat(names(m)).containsExactly("_id_", "c", "cu", "de", "plain", "some", "sparse");

                assertThat(dropError(m, doc("c", 1))).as("drop by a key two indexes have").isEqualTo(181);
                assertThat(dropError(m, "cu")).isZero();
                assertThat(insertError(m, doc("c", 1))).isZero();
                assertThat(dropError(m, doc("c", 1))).isZero();
                assertThat(names(m)).containsExactly("_id_", "de", "plain", "some", "sparse");
            } finally {
                m.dropCollection(Object.class, COLL, null);
            }
        }
    }

    @Entity
    public static class Indexed {
        @Id
        public MorphiumId id;
        @Index
        public String name;
        @Index(options = "unique:true")
        public String number;
    }

    /** what ensureIndicesFor does when the collection already has an index in the way */
    private static String ensure(Morphium m, Map<String, Object> inTheWay) throws Exception {
        String coll = m.getMapper().getCollectionName(Indexed.class);
        m.dropCollection(Indexed.class);
        assertThat(create(m, coll, inTheWay)).isZero();

        try {
            m.ensureIndicesFor(Indexed.class);
        } catch (RuntimeException e) {
            Throwable cause = e;

            while (cause != null && !(cause instanceof MorphiumDriverException)) {
                cause = cause.getCause();
            }

            return cause == null ? e.toString() : "refused with " + ((MorphiumDriverException) cause).getMongoCode();
        }

        return "done " + on(m, con -> new ListIndexesCommand(con).setDb(db(m)).setColl(coll).execute()).stream().map(IndexDescription::getName).sorted().toList();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void morphiumToleratesWhatItToleratesWithMongoDb(Morphium m) throws Exception {
        try (m) {
            try {
                // error 85 is logged and the other indexes are created
                assertThat(ensure(m, spec(doc("name", 1), "mine"))).isEqualTo("done [_id_, mine, number_1]");
                assertThat(ensure(m, spec(doc("number", 1), "mine", "unique", true))).isEqualTo("done [_id_, mine, name_1]");
                // a unique index beside a plain one of the application
                assertThat(ensure(m, spec(doc("number", 1), "mine"))).isEqualTo("done [_id_, mine, name_1, number_1]");
                // error 86 is not tolerated
                assertThat(ensure(m, spec(doc("other", 1), "name_1"))).isEqualTo("refused with 86");
                assertThat(ensure(m, spec(doc("number", 1), "number_1"))).isEqualTo("refused with 86");
                // and a second start is a no-op
                m.dropCollection(Indexed.class);
                m.ensureIndicesFor(Indexed.class);
                m.ensureIndicesFor(Indexed.class);
            } finally {
                m.dropCollection(Indexed.class);
            }
        }
    }
}
