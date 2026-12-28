package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.AnnotationAndReflectionHelper;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.Utils;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.encryption.Encrypted;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.objectmapping.EncryptedValues;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** GH-611: null elements of lists, and NaN and Infinity, in {@code @Encrypted} fields. */
@Tag("core")
public class EncryptedNullAndNonFiniteTest extends MultiDriverTestBase {

    private static final byte[] KEY = "1234567890abcdef".getBytes();

    @Embedded
    public static class Sub {
        public List<String> strings;
        public Double number;
        public double primitive;
        public List<Double> numbers;
    }

    @Entity(collectionName = "encnulls")
    @NoCache
    public static class Holder {
        @Id
        public String id;
        @Encrypted(keyName = "k")
        public List<String> strings;
        @Encrypted(keyName = "k")
        public List<String> onlyNulls;
        @Encrypted(keyName = "k")
        public List<List<Integer>> nested;
        @Encrypted(keyName = "k")
        public List<MorphiumId> ids;
        @Encrypted(keyName = "k")
        public List<Date> dates;
        @Encrypted(keyName = "k")
        public Map<String, Object> map;
        @Encrypted(keyName = "k")
        public String[] array;
        @Encrypted(keyName = "k")
        public Sub sub;
        @Encrypted(keyName = "k")
        public Double number;
        @Encrypted(keyName = "k")
        public double primitive;
        @Encrypted(keyName = "k")
        public float single;
        @Encrypted(keyName = "k")
        public List<Double> numbers;
        @Encrypted(keyName = "k")
        public Map<String, Double> numberMap;
        @Encrypted(keyName = "k")
        public double[] doubles;
        @Encrypted(keyName = "k")
        public Object object;
    }

    private static Holder roundTrip(Morphium m, Holder h) throws Exception {
        m.getEncryptionKeyProvider().setEncryptionKey("k", KEY);
        m.getEncryptionKeyProvider().setDecryptionKey("k", KEY);
        m.clearCollection(Holder.class);
        h.id = "1";
        m.store(h);
        Thread.sleep(100);
        return m.createQueryFor(Holder.class).f("_id").eq("1").get();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void nullElementsOfListsAreKept(Morphium m) throws Exception {
        try (m) {
            Holder h = new Holder();
            h.strings = Arrays.asList("a", null, "c");
            h.onlyNulls = Arrays.asList(null, null);
            h.nested = Arrays.asList(Arrays.asList(1, null), null, Arrays.asList((Integer) null));
            h.ids = Arrays.asList(null, new MorphiumId("507f1f77bcf86cd799439011"));
            h.dates = Arrays.asList(new Date(5), null);
            h.map = new LinkedHashMap<>();
            h.map.put("k", Arrays.asList(1, null, 3));
            h.map.put("n", null);
            h.array = new String[] {null, "x", null};
            h.sub = new Sub();
            h.sub.strings = Arrays.asList(null, "s");

            Holder r = roundTrip(m, h);

            assertThat(r.strings).containsExactly("a", null, "c");
            assertThat(r.onlyNulls).containsExactly(null, null);
            assertThat(r.nested).isEqualTo(h.nested);
            assertThat(r.ids).isEqualTo(h.ids);
            assertThat(r.dates).isEqualTo(h.dates);
            // numbers in an untyped map are read as Long, as before
            assertThat(r.map).containsExactly(Map.entry("k", Arrays.asList(1L, null, 3L)), new java.util.AbstractMap.SimpleEntry<>("n", null));
            assertThat(r.array).containsExactly(null, "x", null);
            assertThat(r.sub.strings).containsExactly(null, "s");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void nanAndInfinityAreReadBack(Morphium m) throws Exception {
        try (m) {
            for (double v : new double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
                Holder h = new Holder();
                h.number = v;
                h.primitive = v;
                h.single = (float) v;
                h.numbers = Arrays.asList(1.5, v, null);
                h.numberMap = new LinkedHashMap<>(Map.of("k", v));
                h.map = new LinkedHashMap<>();
                h.map.put("k", v);
                h.map.put("text", "NaN Infinity -Infinity");
                h.map.put("list", Arrays.asList(v, "NaN"));
                h.doubles = new double[] {v, 2.0};
                h.sub = new Sub();
                h.sub.number = v;
                h.sub.primitive = v;
                h.sub.numbers = List.of(v);
                h.object = new ArrayList<>(List.of(v));

                Holder r = roundTrip(m, h);

                assertThat(r.number).isEqualTo(Double.valueOf(v));
                assertThat(Double.valueOf(r.primitive)).isEqualTo(Double.valueOf(v));
                assertThat(Float.valueOf(r.single)).isEqualTo(Float.valueOf((float) v));
                assertThat(r.numbers).containsExactly(1.5, v, null);
                assertThat(r.numberMap).isEqualTo(h.numberMap);
                assertThat(r.map).isEqualTo(h.map);
                assertThat(Arrays.equals(r.doubles, new double[] {v, 2.0})).as(Arrays.toString(r.doubles)).isTrue();
                assertThat(r.sub.number).isEqualTo(Double.valueOf(v));
                assertThat(Double.valueOf(r.sub.primitive)).isEqualTo(Double.valueOf(v));
                assertThat(r.sub.numbers).containsExactly(v);
                assertThat(r.object).isEqualTo(h.object);
            }
        }
    }

    /** a field that can hold a String keeps one that looks like a list: the writer puts a space in front of its lists */
    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aStringThatLooksLikeAListWithNanStaysAString(Morphium m) throws Exception {
        try (m) {
            for (String text : List.of("[NaN]", "{\"k\":NaN}", "NaN")) {
                Holder h = new Holder();
                h.object = text;
                assertThat(roundTrip(m, h).object).isEqualTo(text);
            }
        }
    }

    @Test
    public void theJsonWriterWritesNullElements() {
        assertThat(Utils.toJsonString(Arrays.asList(1, null, 3))).isEqualTo(" [ 1, null, 3]");
        assertThat(Utils.toJsonString(new Object[] {null, null})).isEqualTo(" [ null, null]");
        assertThat(Utils.toJsonString(null)).isEmpty();
    }

    private static Object decode(String field, String text) throws Exception {
        return EncryptedValues.decode(new AnnotationAndReflectionHelper(true), Holder.class.getField(field), text);
    }

    /** 6.x left the place of a null element empty: these texts are what its writer produced */
    @Test
    public void theEmptyPlacesThat6xWroteAreReadAsNull() throws Exception {
        assertThat(decode("strings", " [ \"a\", , \"c\"]")).isEqualTo(Arrays.asList("a", null, "c"));
        assertThat(decode("strings", " [ , \"a\"]")).isEqualTo(Arrays.asList(null, "a"));
        assertThat(decode("strings", " [ \"a\", ]")).isEqualTo(Arrays.asList("a", null));
        assertThat(decode("onlyNulls", " [ , , ]")).isEqualTo(Arrays.asList(null, null, null));
        assertThat(decode("nested", " [  [ 1, ], ,  [ 2]]")).isEqualTo(Arrays.asList(Arrays.asList(1L, null), null, List.of(2L)));
        assertThat(decode("map", "{ \"k\" :  [ 1, , 3], \"n\" :  null } "))
            .isEqualTo(new LinkedHashMap<>(Map.of("k", Arrays.asList(1L, null, 3L))) {{ put("n", null); }});
        assertThat(decode("numbers", " [ NaN, , 1.5]")).isEqualTo(Arrays.asList(Double.NaN, null, 1.5));
        assertThat(decode("object", " [ 1, , 3]")).isEqualTo(Arrays.asList(1L, null, 3L));
    }

    @Test
    public void nothingElseIsTakenForAnEmptyPlace() throws Exception {
        // a list with one null and an empty one are the same text in 6.x
        assertThat(decode("strings", " [ ]")).isEqualTo(List.of());
        assertThat(decode("strings", " [ \"[ , ,]\", \"q\\\", ,]\"]")).isEqualTo(List.of("[ , ,]", "q\", ,]"));
        assertThat(decode("strings", " [ \"\", \"\"]")).isEqualTo(List.of("", ""));
        // an Object field: not the form of the writer, so it is read as before
        assertThat(decode("object", "[1,,3]")).isEqualTo(List.of(1L, 3L));
    }
}
