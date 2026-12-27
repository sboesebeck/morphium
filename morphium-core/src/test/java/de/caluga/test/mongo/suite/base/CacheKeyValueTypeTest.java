package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.Utils;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.cache.MorphiumCache;
import de.caluga.morphium.cache.MorphiumCacheJCacheImpl;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.query.Query;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/** #579: queries that match different documents have different read cache keys. */
@Tag("core")
public class CacheKeyValueTypeTest extends MultiDriverTestBase {

    @Entity
    @Cache
    public static class CkDoc {
        @Id
        public String id;
        public Object value;
        public Map<String, Object> attributes;
        public String name;
    }

    private static final AnnotationAndReflectionHelper HELPER = new AnnotationAndReflectionHelper(true);

    private enum Color {
        RED
    }

    private static Map<String, Object> map(Object... kv) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (int i = 0; i < kv.length; i += 2) {
            ret.put((String) kv[i], kv[i + 1]);
        }

        return ret;
    }

    private static String key(Object value) {
        return Utils.getCacheKey(CkDoc.class, map("a", value), null, null, "coll", 0, 0, HELPER);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static String key(Map<String, Object> sort, Map<String, Object> projection) {
        return Utils.getCacheKey(CkDoc.class, map(), (Map) sort, projection, "coll", 0, 0, HELPER);
    }

    private static Executable differ(String name, Object a, Object b) {
        return () -> assertNotEquals(key(a), key(b), name);
    }

    private static Executable same(String name, Object a, Object b) {
        return () -> assertEquals(key(a), key(b), name);
    }

    private static Expr expr(Object value) {
        return new Expr() {
            @Override
            public Object toQueryObject() {
                return value;
            }

            @Override
            public Object evaluate(Map<String, Object> context) {
                return value;
            }
        };
    }

    @Test
    public void valuesThatMatchDifferentDocumentsHaveDifferentKeys() {
        String hex = new MorphiumId().toString();
        UUID uuid = UUID.randomUUID();
        Date date = new Date(1_000_000);
        assertAll(differ("String and int", "1", 1),
            differ("String and null", "null", null),
            differ("String and boolean", "true", true),
            differ("ObjectId and hex String", new ObjectId(hex), hex),
            differ("MorphiumId and hex String", new MorphiumId(hex), hex),
            differ("String imitating a second condition", map("x", "1, y=2"), map("x", "1", "y", "2")),
            differ("in with one and two elements", map("$in", List.of("a, b")), map("$in", List.of("a", "b"))),
            differ("String containing a quote", List.of("a\",\"b"), List.of("a", "b")),
            differ("escaped backslash", List.of("a\\", "b"), List.of("a\\\",\"b")),
            differ("Pattern flags", Pattern.compile("a"), Pattern.compile("a", Pattern.CASE_INSENSITIVE)),
            differ("Pattern and String", Pattern.compile("a"), "a"),
            differ("Date and long", date, date.getTime()),
            differ("UUID and String", uuid, uuid.toString()),
            differ("enum and String", Color.RED, "RED"),
            differ("BigDecimal and long", new BigDecimal("1"), 1L),
            differ("Decimal128 and String", Decimal128.parse("1"), "1"),
            differ("fraction", 1.5, 1),
            differ("large double", 1e300, Long.MAX_VALUE),
            differ("2^63", 0x1p63, Long.MAX_VALUE),
            differ("NaN and String", Double.NaN, "NaN"),
            differ("infinities", Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY),
            differ("byte[] content", new byte[] {1}, new byte[] {2}),
            differ("byte[] and int[]", new byte[] {1}, new int[] {1}),
            differ("Expr content", expr("1"), expr(1)),
            differ("unknown type never hits", new Object(), new Object()),
            differ("unknown type with toString never hits", new StringBuilder("a"), new StringBuilder("a")));
    }

    @Test
    public void valuesThatMatchTheSameDocumentsShareAKey() {
        String hex = new MorphiumId().toString();
        assertAll(same("int and long", 1, 1L),
            same("short, byte and int", (short) 1, (byte) 1),
            same("integral double", 1.0, 1),
            same("float and double", 1.5f, 1.5d),
            same("negative zero", -0.0, 0),
            same("ObjectId and MorphiumId", new ObjectId(hex), new MorphiumId(hex)),
            same("byte[] by content", new byte[] {1, 2}, new byte[] {1, 2}),
            same("Pattern", Pattern.compile("a", Pattern.CASE_INSENSITIVE), Pattern.compile("a", Pattern.CASE_INSENSITIVE)),
            same("primitive array and list", new int[] {1, 2}, List.of(1, 2)),
            same("object array and list", new String[] {"a"}, List.of("a")),
            same("Expr", expr(map("x", 1)), map("x", 1)),
            same("Date", new Date(5), new Date(5)));
    }

    @Test
    public void sortAndProjectionAreTypedToo() {
        Map<String, Object> full = map("_id", 1, "value", 1, "attributes", 1, "name", 1);
        assertAll(() -> assertEquals(key(null, null), key(null, full), "a projection of exactly the class fields is the full query"),
            () -> assertNotEquals(key(null, full), key(null, map("_id", 0, "value", 1, "attributes", 1, "name", 1)), "_id excluded"),
            () -> assertNotEquals(key(null, full), key(null, map("_id", 0, "value", 0, "attributes", 0, "name", 0)), "exclusion of all fields"),
            () -> assertNotEquals(key(null, full), key(null, map("_id", 1, "value", map("$slice", 1), "attributes", 1, "name", 1)), "operator projection"),
            () -> assertNotEquals(key(null, map("name", 1)), key(null, map("name", "1")), "projection value type"),
            () -> assertNotEquals(key(map("name", 1), null), key(map("name", "1"), null), "sort value type"),
            () -> assertDoesNotThrow(() -> key(map("score", map("$meta", "textScore")), null), "$meta sort"),
            () -> assertNotEquals(key(map("a:1 b", 1), null), key(map("a", 1, "b", 1), null), "sort field name"));
    }

    private void storeDocs(Morphium m) {
        CkDoc s = new CkDoc();
        s.id = "string";
        s.value = "1";
        s.attributes = map("x", "1");
        s.name = "s";
        m.store(s);
        CkDoc i = new CkDoc();
        i.id = "int";
        i.value = 1;
        i.attributes = map("x", 1);
        i.name = "i";
        m.store(i);
    }

    private static List<String> ids(List<CkDoc> docs) {
        List<String> ret = new ArrayList<>();

        for (CkDoc d : docs) {
            ret.add(d.id);
        }

        return ret;
    }

    private static List<String> names(List<Map<String, Object>> docs) {
        List<String> ret = new ArrayList<>();

        for (Map<String, Object> d : docs) {
            ret.add((String) d.get("name"));
        }

        return ret;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void cachedReadsDoNotAnswerForAnotherQuery(Morphium m) throws Exception {
        try (m) {
            assumeFalse(m.getDriver() instanceof InMemoryDriver, "the read cache is off on the InMemoryDriver");
            MorphiumCache original = m.getCache();
            MorphiumCacheJCacheImpl jcache = new MorphiumCacheJCacheImpl();
            jcache.setAnnotationAndReflectionHelper(m.getARHelper());
            jcache.setGlobalCacheTimeout(60000);
            m.clearCollection(CkDoc.class);
            storeDocs(m);
            Thread.sleep(100);
            List<Executable> rows = new ArrayList<>();

            try {
                for (MorphiumCache cache : Arrays.asList(original, jcache)) {
                    m.getConfig().cacheSettings().setCache(cache);
                    String n = cache.getClass().getSimpleName() + " ";
                    check(rows, n + "Object field", () -> {
                        cache.clearCachefor(CkDoc.class);
                        assertEquals(List.of("string"), ids(q(m).f("value").eq("1").asList()));
                        assertEquals(List.of("int"), ids(q(m).f("value").eq(1).asList()));
                    });
                    check(rows, n + "Map field", () -> {
                        cache.clearCachefor(CkDoc.class);
                        assertEquals(List.of("string"), ids(q(m).f("attributes.x").eq("1").asList()));
                        assertEquals(List.of("int"), ids(q(m).f("attributes.x").eq(1).asList()));
                    });
                    check(rows, n + "projection without _id", () -> {
                        cache.clearCachefor(CkDoc.class);
                        Query<CkDoc> p = q(m).sort("_id").setProjection("name", "value", "attributes").hideFieldInProjection("_id");
                        assertEquals(2, p.asList().size());
                        assertEquals(2, p.asList().size());
                        assertEquals(List.of("int", "string"), ids(q(m).sort("_id").asList()));
                    });
                    check(rows, n + "asMapList", () -> {
                        cache.clearCachefor(CkDoc.class);
                        assertEquals(List.of("i", "s"), names(q(m).sort("_id").asMapList()));
                    });
                    check(rows, n + "asMapList after a write", () -> {
                        cache.clearCachefor(CkDoc.class);
                        Query<CkDoc> p = q(m).f("_id").eq("int").setProjection("name");
                        assertEquals(List.of("i"), names(p.asMapList()));
                        q(m).f("_id").eq("int").set("name", "changed");
                        Thread.sleep(100);

                        try {
                            assertEquals(List.of("changed"), names(p.asMapList()));
                        } finally {
                            q(m).f("_id").eq("int").set("name", "i");
                            Thread.sleep(100);
                        }
                    });
                }
            } finally {
                m.getConfig().cacheSettings().setCache(original);
                jcache.close();
            }

            assertAll(rows);
        }
    }

    private interface Check {
        void run() throws Exception;
    }

    private static void check(List<Executable> rows, String name, Check c) {
        try {
            c.run();
        } catch (Throwable t) {
            rows.add(() -> {
                throw new AssertionError(name + " -> " + t, t);
            });
        }
    }

    private static Query<CkDoc> q(Morphium m) {
        return m.createQueryFor(CkDoc.class);
    }
}
