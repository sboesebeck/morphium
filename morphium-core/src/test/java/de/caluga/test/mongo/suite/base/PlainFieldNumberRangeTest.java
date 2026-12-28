package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Version;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * GitHub #589: a stored number that does not fit a plain numeric field, element or record component raises; it was truncated or wrapped around.
 */
@Tag("core")
public class PlainFieldNumberRangeTest extends MultiDriverTestBase {

    private static final long BEYOND_INT = 3_000_000_000L;

    @Embedded
    public static class Inner {
        public int n;
    }

    @Embedded
    public record Values(int p, Integer boxed, byte b, float f) {}

    @Entity
    public static class Plain {
        @Id
        public String id;
        public int i;
        public Integer boxedInt;
        public long l;
        public Long boxedLong;
        public byte b;
        public Byte boxedByte;
        public short s;
        public float f;
        public Float boxedFloat;
        public double d;
        public int[] ints;
        public Integer[] boxedInts;
        public long[] longs;
        public byte[] bytes;
        public double[] doubles;
        public float[] floats;
        public short[] shorts;
        public List<Integer> intList;
        public List<Byte> byteList;
        public List<Float> floatList;
        public Set<Long> longSet;
        public Map<String, Integer> intMap;
        public List<List<Integer>> nested;
        public Map<String, List<Long>> listMap;
        public Inner inner;
        public List<Inner> inners;
        public Values values;
    }

    @Entity
    public static class Versioned {
        @Id
        public String id;
        @Version
        public int version;
    }

    /** field, stored value, what the message has to name */
    private record Case(String field, Object stored, String names) {}

    private static final List<Case> REFUSED = List.of(
        new Case("i", BEYOND_INT, "'i'"), new Case("i", 1.5, "'i'"), new Case("i", Double.NaN, "'i'"), new Case("i", Double.POSITIVE_INFINITY, "'i'"),
        new Case("boxedInt", BEYOND_INT, "'boxedInt'"), new Case("l", 1.5, "'l'"), new Case("l", 1.0e19, "'l'"), new Case("boxedLong", 1.5, "'boxedLong'"),
        new Case("b", 300, "'b'"), new Case("boxedByte", -129, "'boxedByte'"), new Case("s", 40_000, "'s'"),
        new Case("f", 1.0e39, "'f'"), new Case("boxedFloat", -1.0e39, "'boxedFloat'"), new Case("d", new BigDecimal("1E+400"), "'d'"),
        new Case("i", new MongoTimestamp(1L << 40), "'i'"),
        new Case("ints", List.of(1, BEYOND_INT), "'ints' element [1]"), new Case("boxedInts", List.of(1.5), "'boxedInts' element [0]"),
        new Case("longs", List.of(1.5), "'longs' element [0]"), new Case("bytes", List.of(300), "'bytes' element [0]"),
        new Case("doubles", List.of(new BigDecimal("1E+400")), "'doubles' element [0]"), new Case("floats", List.of(1.0e39), "'floats' element [0]"),
        new Case("shorts", List.of(40_000), "'shorts' element [0]"),
        new Case("intList", List.of(1, 1.5), "'intList' element [1]"), new Case("byteList", List.of(300), "'byteList' element [0]"),
        new Case("floatList", List.of(1.0e39), "'floatList' element [0]"), new Case("longSet", List.of(1.5), "'longSet' element [0]"),
        new Case("intMap", Doc.of("a", BEYOND_INT), "'intMap' element ['a']"), new Case("intList", List.of(new MongoTimestamp(1L << 40)), "'intList' element [0]"),
        new Case("nested", List.of(List.of(BEYOND_INT)), "'nested' element [0][0]"), new Case("listMap", Doc.of("a", List.of(1.5)), "'listMap' element ['a'][0]"),
        new Case("inner", Doc.of("n", 1.5), "'n'"), new Case("inners", List.of(Doc.of("n", 1.5)), "'n'"),
        new Case("values", Doc.of("p", BEYOND_INT), "'p'"), new Case("values", Doc.of("boxed", 1.5), "'boxed'"),
        new Case("values", Doc.of("b", 300), "'b'"), new Case("values", Doc.of("f", 1.0e39), "'f'"));

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNumberThatDoesNotFitIsRefused(Morphium m) {
        try (m) {
            List<org.junit.jupiter.api.function.Executable> checks = new ArrayList<>();

            for (Case c : REFUSED) {
                checks.add(() -> {
                    Map<String, Object> doc = new HashMap<>(Doc.of("_id", "x", field(m, c.field()), c.stored()));
                    RuntimeException e = assertThrows(RuntimeException.class, () -> m.getMapper().deserialize(Plain.class, doc), c.field() + "=" + c.stored());
                    // a plain field is named as in the class, a container with its stored name (as for the mappers)
                    String stored = c.names().replace("'" + c.field() + "' element", "'" + field(m, c.field()) + "' element");
                    assertTrue(e.getMessage().contains(stored), e.getMessage());
                    // the class that declares the field, or the entity that holds the container
                    assertTrue(e.getMessage().contains("PlainFieldNumberRangeTest$"), e.getMessage());
                    assertTrue(root(e) instanceof IllegalArgumentException, String.valueOf(root(e)));
                    assertTrue(root(e).getMessage().startsWith("The number "), root(e).getMessage());
                });
            }

            assertAll(checks);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aNumberThatFitsIsConverted(Morphium m) {
        try (m) {
            Map<String, Object> doc = new HashMap<>(Doc.of("_id", "x", "i", 1.0, "l", new BigDecimal("2")));
            doc.putAll(Doc.of("b", 3L, "f", 16_777_217L, "d", 9_007_199_254_740_993L));
            doc.putAll(Doc.of(field(m, "intList"), List.of(1.0, 2L), field(m, "bytes"), List.of(1, 2L), field(m, "floatList"), List.of(0.1)));
            doc.put("values", Doc.of("p", 4.0, "f", 0.1));
            Plain p = m.getMapper().deserialize(Plain.class, doc);
            assertEquals(1, p.i);
            assertEquals(2L, p.l);
            assertEquals((byte) 3, p.b);
            // a float or double target rounds a large integer as usual
            assertEquals(16_777_216f, p.f);
            assertEquals(9_007_199_254_740_992d, p.d);
            assertEquals(List.of(1, 2), p.intList);
            assertArrayEquals(new byte[] {1, 2}, p.bytes);
            assertEquals(List.of(0.1f), p.floatList);
            assertEquals(new Values(4, null, (byte) 0, 0.1f), p.values);
            assertTrue(Float.isNaN(m.getMapper().deserialize(Plain.class, new HashMap<>(Doc.of("_id", "x", "f", Double.NaN))).f));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void oneSuchDocumentFailsEveryKindOfRead(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Plain.class);
            insert(m, Plain.class, Doc.of("_id", "good", "i", 1), Doc.of("_id", "bad", "i", BEYOND_INT));
            assertEquals(1, m.createQueryFor(Plain.class).f("_id").eq("good").get().i);
            Map<String, Function<Morphium, Object>> reads = Map.of(
                "get", x -> x.createQueryFor(Plain.class).f("_id").eq("bad").get(),
                "asList", x -> x.createQueryFor(Plain.class).asList(),
                "iterator", x -> {
                    for (Plain ignored : x.createQueryFor(Plain.class).asIterable()) {
                    }

                    return null;
                },
                "projection", x -> x.createQueryFor(Plain.class).f("_id").eq("bad").setProjection("i").get(),
                "aggregate", x -> x.createAggregator(Plain.class, Plain.class).match(x.createQueryFor(Plain.class)).aggregate(),
                "findById", x -> x.findById(Plain.class, "bad"));

            for (var read : reads.entrySet()) {
                RuntimeException e = assertThrows(RuntimeException.class, () -> read.getValue().apply(m), read.getKey());
                assertEquals("The number 3000000000 is no int", root(e).getMessage(), read.getKey());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aVersionThatDoesNotFitIsRefused(Morphium m) throws Exception {
        try (m) {
            m.dropCollection(Versioned.class);
            insert(m, Versioned.class, Doc.of("_id", "v", "version", BEYOND_INT));
            RuntimeException e = assertThrows(RuntimeException.class, () -> m.createQueryFor(Versioned.class).get());
            assertTrue(e.getMessage().contains("'version'"), e.getMessage());
        }
    }

    /** the query of the migration guide, item 36, for an int field and a list of int */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void theQueryOfTheMigrationGuideFindsTheValues(Morphium m) throws Exception {
        try (m) {
            if (m.getDriver() instanceof InMemoryDriver || m.getDriver().isPoppyDB()) {
                return; // meant for MongoDB: the matcher of the InMemoryDriver, which PoppyDB uses too, does not know $cond there
            }

            String collection = "plain_number_guide";
            m.dropCollection(Plain.class);
            insert(m, collection, Doc.of("_id", "fits", "i", 5, "list", List.of(1, 2.0)), Doc.of("_id", "whole", "i", 2.0), Doc.of("_id", "none"),
                Doc.of("_id", "text", "i", "7"), Doc.of("_id", "big", "i", BEYOND_INT), Doc.of("_id", "small", "i", -BEYOND_INT),
                Doc.of("_id", "fraction", "i", 1.5, "list", List.of(1, 1.5)), Doc.of("_id", "nan", "i", Double.NaN),
                Doc.of("_id", "infinite", "i", Double.POSITIVE_INFINITY), Doc.of("_id", "decimal", "i", new BigDecimal("0.5")),
                Doc.of("_id", "biglist", "list", List.of(BEYOND_INT)));

            assertEquals(Set.of("big", "small", "fraction", "nan", "infinite", "decimal"), find(m, collection, Doc.of("$expr", doesNotFit("$i"))));
            assertEquals(Set.of("fraction", "biglist"), find(m, collection, Doc.of("$expr", Doc.of("$anyElementTrue", List.of(
                Doc.of("$map", Doc.of("input", Doc.of("$ifNull", List.of("$list", List.of())), "as", "v", "in", doesNotFit("$$v"))))))));
        }
    }

    private static Map<String, Object> doesNotFit(String value) {
        return Doc.of("$cond", List.of(Doc.of("$isNumber", value),
            Doc.of("$or", List.of(Doc.of("$lt", List.of(value, -2147483648L)), Doc.of("$gt", List.of(value, 2147483647L)),
                Doc.of("$ne", List.of(value, Doc.of("$trunc", value))))), false));
    }

    private static Set<Object> find(Morphium m, String collection, Map<String, Object> filter) throws Exception {
        FindCommand find = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection).setFilter(filter);

        try {
            return find.execute().stream().map(d -> d.get("_id")).collect(java.util.stream.Collectors.toSet());
        } finally {
            find.releaseConnection();
        }
    }

    @SafeVarargs
    private static void insert(Morphium m, Class<?> type, Map<String, Object>... docs) throws Exception {
        insert(m, m.getMapper().getCollectionName(type), docs);
    }

    @SafeVarargs
    private static void insert(Morphium m, String collection, Map<String, Object>... docs) throws Exception {
        InsertMongoCommand insert = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(collection);

        try {
            insert.setDocuments(List.of(docs));
            insert.execute();
        } finally {
            insert.releaseConnection();
        }
    }

    private static String field(Morphium m, String javaField) {
        return m.getARHelper().getMongoFieldName(Plain.class, javaField);
    }

    private static Throwable root(Throwable t) {
        while (t.getCause() != null) {
            t = t.getCause();
        }

        return t;
    }
}
