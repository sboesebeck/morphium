package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.query.Query;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MOR-125/MOR-126: a condition on a member of a list, set or array and on a value of a map finds every stored form of the value: the one of {@code store()} and the
 * one of an update. A condition on a field is sent as it was before.
 */
@Tag("core")
public class ContainerValueQueryTest extends MultiDriverTestBase {
    private static final Instant INSTANT = Instant.ofEpochMilli(1_600_000_000_000L);
    private static final LocalDate DAY = LocalDate.of(2020, 9, 13);
    private static final BigDecimal DECIMAL = new BigDecimal("12.5");
    private static final BigInteger BIG = new BigInteger("123456789012345678901");

    public enum Color {
        RED, BLUE
    }

    @Embedded
    public static class Emb {
        public String a;
        public Instant when;
        public List<Instant> times;
    }

    @Entity(collectionName = "cvq_target")
    public static class Target {
        @Id
        public String id;
    }

    @Embedded
    public static class Secret {
        @Encrypted(keyName = "k")
        public String s;
        @Reference
        public Target target;
    }

    @Entity(collectionName = "cvq_doc")
    public static class Cvq {
        @Id
        public String id;
        public Instant when;
        public Color color;
        public BigInteger big;
        public List<Instant> instants;
        public List<LocalDate> days;
        public List<BigDecimal> decimals;
        public List<BigInteger> bigs;
        public Instant[] array;
        public List<Color> colors;
        public List<Object> objects;
        public Map<String, Object> payload;
        public Map<String, Instant> typed;
        public Emb emb;
        public List<Emb> embs;
        public Secret secret;
        public int hits;
    }

    private static Query<Cvq> q(Morphium m) {
        return m.createQueryFor(Cvq.class);
    }

    private static Cvq doc(String id) {
        Cvq d = new Cvq();
        d.id = id;
        return d;
    }

    private static List<Object> values() {
        return List.of(INSTANT, DAY, DECIMAL, BIG, Color.RED);
    }

    private static String listField(Object value) {
        return value instanceof Instant ? "instants" : value instanceof LocalDate ? "days" : value instanceof BigDecimal ? "decimals" : value instanceof BigInteger ? "bigs" : "objects";
    }

    private static void stored(Morphium m, Object value) {
        Cvq d = doc("store");
        d.payload = new LinkedHashMap<>(Map.of("k", value));

        if (value instanceof Instant i) {
            d.instants = new ArrayList<>(List.of(i));
            d.array = new Instant[] {i};
            d.typed = new LinkedHashMap<>(Map.of("k", i));
        } else if (value instanceof LocalDate day) {
            d.days = new ArrayList<>(List.of(day));
        } else if (value instanceof BigDecimal dec) {
            d.decimals = new ArrayList<>(List.of(dec));
        } else if (value instanceof BigInteger big) {
            d.bigs = new ArrayList<>(List.of(big));
        } else {
            d.objects = new ArrayList<>(List.of(value));
        }

        m.store(d);
    }

    /** the same value written by an update: by set() on the whole list, on a dotted map path, by push() */
    private static void updated(Morphium m, Object value) {
        for (String id : List.of("set", "push", "raw")) {
            m.store(doc(id));
            // mongod does not write below a null
            q(m).f("_id").eq(id).unset("payload");
        }

        q(m).f("_id").eq("set").set(listField(value), new ArrayList<>(List.of(value)));
        q(m).f("_id").eq("set").set("payload.k", value);
        q(m).f("_id").eq("push").unset(listField(value));
        q(m).f("_id").eq("push").push(listField(value), value);
        // the bare form of a map value, as a raw write or an older update wrote it
        q(m).f("_id").eq("raw").modify().set("payload.k", value).updateOne();
    }

    private static List<String> ids(Query<Cvq> query) {
        return query.asList().stream().map(d -> d.id).sorted().toList();
    }

    private static void check(Morphium m, String field, Object value, List<String> holding, List<String> all) {
        List<String> others = all.stream().filter(id -> !holding.contains(id)).toList();
        String at = field + " " + value.getClass().getSimpleName();
        assertThat(ids(q(m).f(field).eq(value))).as(at + " eq").isEqualTo(holding);
        assertThat(ids(q(m).f(field).in(List.of(value)))).as(at + " in").isEqualTo(holding);
        assertThat(ids(q(m).f(field).ne(value))).as(at + " ne").isEqualTo(others);
        assertThat(ids(q(m).f(field).nin(List.of(value)))).as(at + " nin").isEqualTo(others);
        assertThat(ids(q(m).f(field).not().eq(value))).as(at + " not().eq").isEqualTo(others);
        assertThat(ids(q(m).f(field).not().in(List.of(value)))).as(at + " not().in").isEqualTo(others);
    }

    private static void matrix(Morphium m) throws Exception {
        for (Object value : values()) {
            m.clearCollection(Cvq.class);
            stored(m, value);
            updated(m, value);
            Thread.sleep(100);
            List<String> all = List.of("push", "raw", "set", "store");
            check(m, listField(value), value, List.of("push", "set", "store"), all);
            check(m, "payload.k", value, List.of("raw", "set", "store"), all);

            if (value instanceof Instant) {
                check(m, "array", value, List.of("store"), all);
                check(m, "typed.k", value, List.of("store"), all);
                assertThat(ids(q(m).f("instants.0").eq(value))).as("positional").isEqualTo(List.of("push", "set", "store"));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyStoredFormIsFound(Morphium m) throws Exception {
        try (m) {
            var settings = m.getConfig().objectMappingSettings();
            boolean date = settings.isUseBsonDateForJavaTime();
            boolean decimal = settings.isUseBsonDecimal128();

            try {
                for (boolean flag : new boolean[] {true, false}) {
                    settings.setUseBsonDateForJavaTime(flag);
                    settings.setUseBsonDecimal128(flag);
                    matrix(m);
                }
            } finally {
                settings.setUseBsonDateForJavaTime(date);
                settings.setUseBsonDecimal128(decimal);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aFieldConditionIsSentAsBefore(Morphium m) throws Exception {
        try (m) {
            Object stored = m.getMapper().marshallIfCustomMapped(INSTANT);
            assertThat(q(m).f("when").eq(INSTANT).toQueryObject()).isEqualTo(Map.of("when", stored));
            assertThat(q(m).f("color").eq(Color.RED).toQueryObject()).isEqualTo(Map.of("color", "RED"));
            assertThat(q(m).f("big").eq(BIG).toQueryObject()).isEqualTo(Map.of("big", m.getMapper().marshallIfCustomMapped(BIG)));
            assertThat(q(m).f("colors").eq(Color.RED).toQueryObject()).isEqualTo(Map.of("colors", "RED"));
            assertThat(q(m).f("id").eq("x").toQueryObject()).isEqualTo(Map.of("_id", "x"));
            assertThat(q(m).f("embs.when").eq(INSTANT).toQueryObject()).isEqualTo(Map.of("embs.when", stored));
            // a field of an embedded element that is itself a list has both forms again
            assertThat((Map<String, Object>) q(m).f("embs.times").eq(INSTANT).toQueryObject().get("embs.times")).containsOnlyKeys("$in");
            m.clearCollection(Cvq.class);
            Cvq d = doc("1");
            Emb e = new Emb();
            e.times = List.of(INSTANT);
            d.embs = List.of(e);
            m.store(d);
            Thread.sleep(100);
            assertThat(ids(q(m).f("embs.times").eq(INSTANT))).containsExactly("1");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anUpsertSeedsWhatItSeededBefore(Morphium m) throws Exception {
        try (m) {
            Object stored = m.getMapper().marshallIfCustomMapped(INSTANT);
            Map<String, java.util.function.Consumer<Query<Cvq>>> upserts = new LinkedHashMap<>();
            upserts.put("set", query -> query.set("hits", 1, true, false));
            upserts.put("inc", query -> query.inc("hits", 1, true, false));
            upserts.put("inc map", query -> m.inc(query, Map.of("hits", (Number) 1), true, false, null));
            upserts.put("push", query -> query.push("objects", "x", true, false, null));
            upserts.put("pushAll", query -> query.pushAll("objects", List.of("x"), true, false, null));
            upserts.put("findOneAndUpdate", query -> query.findOneAndUpdate(Map.of("$inc", Map.of("hits", 1)), true, true));
            upserts.put("modify", query -> query.modify().inc("hits", 1).upsert().updateOne());
            upserts.put("findOneAndUpdate modify", query -> query.modify().inc("hits", 1).upsert().findOneAndUpdate(de.caluga.morphium.query.ReturnDocument.AFTER));
            upserts.put("bulk", query -> {
                var ctx = m.createBulkRequestContext(Cvq.class, true);
                ctx.addSetRequest(query, "hits", 1, true, false);
                ctx.runBulk();
            });
            upserts.put("buffered set", query -> m.getConfig().writerSettings().getBufferedWriter().set(query, Map.of("hits", (Object) 1), true, false, null));
            upserts.put("buffered inc", query -> m.getConfig().writerSettings().getBufferedWriter().inc(query, "hits", 1, true, false, null));
            upserts.put("buffered push", query -> m.getConfig().writerSettings().getBufferedWriter().pushPull(
                        de.caluga.morphium.MorphiumStorageListener.UpdateTypes.PUSH, query, "objects", "x", true, false, null));

            for (var upsert : upserts.entrySet()) {
                for (String path : List.of("payload.k", "typed.k", "instants.0", "instants")) {
                    // what an equality on a list seeds is no list: such a document is not read as the entity, today as before
                    if (upsert.getKey().startsWith("findOneAndUpdate") && path.startsWith("instants")) {
                        continue;
                    }

                    m.clearCollection(Cvq.class);
                    Thread.sleep(50);

                    for (int run = 0; run < 2; run++) {
                        upsert.getValue().accept(q(m).f(path).eq(INSTANT));
                        m.getConfig().writerSettings().getBufferedWriter().flush();
                        Thread.sleep(100);
                    }

                    List<Map<String, Object>> raw = q(m).asMapList();
                    assertThat(raw).as(upsert.getKey() + " " + path).hasSize(1);
                    // mongod seeds an index of a path that does not exist as a key of a document
                    int dot = path.indexOf('.');
                    Object value = dot < 0 ? raw.get(0).get(path) : ((Map<?, ?>) raw.get(0).get(path.substring(0, dot))).get(path.substring(dot + 1));
                    assertThat(value).as(upsert.getKey() + " " + path).isEqualTo(stored);
                }
            }

            // a single value of in() seeds too, two do not
            m.clearCollection(Cvq.class);
            q(m).f("payload.k").in(List.of(INSTANT)).set("hits", 1, true, false);
            q(m).f("payload.k").in(List.of(INSTANT)).set("hits", 2, true, false);
            Thread.sleep(100);
            assertThat(q(m).countAll()).isEqualTo(1);
            // an update of the path wins over the filter
            m.clearCollection(Cvq.class);
            q(m).f("payload.k").eq(INSTANT).set("payload", Map.of("other", 1), true, false);
            Thread.sleep(100);
            assertThat((Map<?, ?>) q(m).asMapList().get(0).get("payload")).isEqualTo(Map.of("other", 1));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anEmbeddedValueIsRefusedBeforeAnythingIsSent(Morphium m) throws Exception {
        try (m) {
            m.clearCollection(Target.class);
            Secret secret = new Secret();
            secret.s = "plain";
            secret.target = new Target();
            Emb emb = new Emb();
            emb.a = "a";

            for (Object value : List.of(emb, secret)) {
                for (String field : List.of("emb", "embs", "payload.k")) {
                    assertThatThrownBy(() -> q(m).f(field).eq(value)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("\"field.name\"");
                    assertThatThrownBy(() -> q(m).f(field).ne(value)).isInstanceOf(IllegalArgumentException.class);
                    assertThatThrownBy(() -> q(m).f(field).in(List.of(value))).isInstanceOf(IllegalArgumentException.class);
                    assertThatThrownBy(() -> q(m).f(field).nin(List.of(value))).isInstanceOf(IllegalArgumentException.class);
                    assertThatThrownBy(() -> q(m).f(field).gt(value)).isInstanceOf(IllegalArgumentException.class);
                }
            }

            assertThat(secret.target.id).isNull();
            assertThat(m.createQueryFor(Target.class).countAll()).isZero();
            // a Map with exactly the stored keys is the way
            m.clearCollection(Cvq.class);
            Cvq d = doc("1");
            d.emb = emb;
            m.store(d);
            Thread.sleep(100);
            assertThat(ids(q(m).f("emb").eq(Doc.of("a", "a", "when", null, "times", null)))).hasSizeLessThanOrEqualTo(1);
            assertThat(ids(q(m).f("emb.a").eq("a"))).containsExactly("1");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aRangeOnABigIntegerIsRefused(Morphium m) throws Exception {
        try (m) {
            for (String field : List.of("big", "bigs", "payload.k", "hits")) {
                for (var range : List.<java.util.function.Consumer<Query<Cvq>>>of(x -> x.f(field).lt(BIG), x -> x.f(field).lte(BIG), x -> x.f(field).gt(BIG),
                        x -> x.f(field).gte(BIG))) {
                    assertThatThrownBy(() -> range.accept(q(m))).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("BigInteger is stored as a document");
                }
            }
        }
    }
}
