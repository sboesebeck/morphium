package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import org.bson.types.Decimal128;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.bson.MongoTimestamp;

/** #714: a dump keeps the class of the numbers the store holds */
@Tag("inmemory")
public class DumpNumberTypesTest {

    private static final String DB = "dump_number_types";
    private static final String COLL = "coll";

    @TempDir
    Path tmp;

    private InMemoryDriver restore(InMemoryDriver src) throws Exception {
        File f = tmp.resolve(DB + ".morphium.gz").toFile();
        src.dumpToFile(DB, f);
        InMemoryDriver dst = new InMemoryDriver();
        dst.restoreFromFile(f);
        return dst;
    }

    private static InMemoryDriver driverWith(Map<String, Object> doc) {
        InMemoryDriver drv = new InMemoryDriver();
        Map<String, List<Map<String, Object>>> db = new HashMap<>();
        db.put(COLL, new ArrayList<>(List.of(doc)));
        drv.setDatabase(DB, db);
        return drv;
    }

    private static Map<String, Object> doc(Object... keysAndValues) {
        Map<String, Object> ret = new LinkedHashMap<>();

        for (int i = 0; i < keysAndValues.length; i += 2) {
            ret.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }

        return ret;
    }

    private Map<String, Object> roundTrip(Map<String, Object> doc) throws Exception {
        return restore(driverWith(doc)).getDatabase(DB).get(COLL).get(0);
    }

    private static Map<String, Object> indexOf(InMemoryDriver drv, String name) {
        return drv.getIndexes(DB, COLL).stream().filter(i -> name.equals(((Map<?, ?>) i.get("$options")).get("name"))).findFirst().orElseThrow();
    }

    private static Object optionOf(InMemoryDriver drv, String index, String option) {
        return ((Map<?, ?>) indexOf(drv, index).get("$options")).get(option);
    }

    private InMemoryDriver restoreText(String json) throws Exception {
        File f = tmp.resolve("text.morphium.gz").toFile();

        try (Writer w = new OutputStreamWriter(new GZIPOutputStream(new FileOutputStream(f)), StandardCharsets.UTF_8)) {
            w.write(json);
        }

        InMemoryDriver drv = new InMemoryDriver();
        drv.restoreFromFile(f);
        return drv;
    }

    private static String dumpText(File f) throws Exception {
        try (InputStream in = new GZIPInputStream(Files.newInputStream(f.toPath()))) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    public void integersAndLongsKeepTheirClass() throws Exception {
        Map<String, Object> back = roundTrip(doc("_id", "n", "int", 5, "negInt", -7, "minInt", Integer.MIN_VALUE, "maxInt", Integer.MAX_VALUE,
                    "long", 5L, "negLong", -7L, "zero", 0L, "edgeLong", (long) Integer.MIN_VALUE, "bigLong", Integer.MAX_VALUE + 1L,
                    "maxLong", Long.MAX_VALUE, "double", 5.0, "float", 5.5f));

        assertThat(back.get("int")).isEqualTo(5);
        assertThat(back.get("negInt")).isEqualTo(-7);
        assertThat(back.get("minInt")).isEqualTo(Integer.MIN_VALUE);
        assertThat(back.get("maxInt")).isEqualTo(Integer.MAX_VALUE);
        assertThat(back.get("long")).isEqualTo(5L);
        assertThat(back.get("negLong")).isEqualTo(-7L);
        assertThat(back.get("zero")).isEqualTo(0L);
        assertThat(back.get("edgeLong")).isEqualTo((long) Integer.MIN_VALUE);
        assertThat(back.get("bigLong")).isEqualTo(Integer.MAX_VALUE + 1L);
        assertThat(back.get("maxLong")).isEqualTo(Long.MAX_VALUE);
        assertThat(back.get("double")).isEqualTo(5.0);
        assertThat(back.get("float")).isEqualTo(5.5);
    }

    @Test
    public void otherIntegralClassesFollowTheirBsonType() throws Exception {
        BigInteger huge = new BigInteger("123456789012345678901234567890");
        Map<String, Object> back = roundTrip(doc("_id", "n", "short", (short) 3, "byte", (byte) 4, "atomicInt", new AtomicInteger(5),
                    "atomicLong", new AtomicLong(6), "smallBigInteger", BigInteger.valueOf(7), "longBigInteger", BigInteger.valueOf(1L << 40),
                    "huge", huge, "longs", new long[] {1, 1L << 40}, "ints", new int[] {2}, "set", Set.of(8L)));

        assertThat(back.get("short")).isEqualTo(3);
        assertThat(back.get("byte")).isEqualTo(4);
        assertThat(back.get("atomicInt")).isEqualTo(5);
        assertThat(back.get("atomicLong")).isEqualTo(6L);
        assertThat(back.get("smallBigInteger")).isEqualTo(7L);
        assertThat(back.get("longBigInteger")).isEqualTo(1L << 40);
        assertThat(back.get("huge")).isEqualTo(huge);
        assertThat(back.get("longs")).isEqualTo(List.of(1L, 1L << 40));
        assertThat(back.get("ints")).isEqualTo(List.of(2));
        assertThat(back.get("set")).isEqualTo(List.of(8L));
    }

    @Test
    public void nestedValuesKeepTheirClass() throws Exception {
        Map<String, Object> back = roundTrip(Doc.of("_id", Doc.of("a", 1, "b", 2L),
                    "sub", Doc.of("list", List.of(1, 2L, List.of(3L, new BigDecimal("1.0")), Doc.of("i", 4, "l", 4L)))));

        assertThat(back.get("_id")).isEqualTo(Doc.of("a", 1, "b", 2L));
        assertThat(back.get("sub")).isEqualTo(Doc.of("list", List.of(1, 2L, List.of(3L, new BigDecimal("1.0")), Doc.of("i", 4, "l", 4L))));
    }

    @Test
    public void decimalsKeepClassDigitsAndScale() throws Exception {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("_id", "dec");

        for (String s : new String[] {"5", "-7", "1E+3", "1.50", "0E-10", "0.00", "12345678901234567890123456789012345",
                    "3.14159265358979323846264338327950288419716939937510"}) {
            values.put("bd " + s.replace('.', '_'), new BigDecimal(s));
        }

        for (String s : new String[] {"NaN", "Infinity", "-Infinity", "-0", "-0.00", "2.50", "1E+3"}) {
            values.put("d128 " + s.replace('.', '_'), Decimal128.parse(s));
        }

        Map<String, Object> back = roundTrip(new LinkedHashMap<>(values));

        // equals of both classes compares the scale
        assertThat(back).isEqualTo(values);
        values.forEach((k, v) -> assertThat(back.get(k).getClass()).as(k).isEqualTo(v.getClass()));
    }

    @Test
    public void anIntegerIdIsFoundByIntegerAndLong() throws Exception {
        InMemoryDriver dst = restore(driverWith(Doc.of("_id", 42, "v", 1)));

        assertThat(dst.getDatabase(DB).get(COLL).get(0).get("_id")).isEqualTo(42);
        assertThat(dst.find(DB, COLL, Doc.of("_id", 42), null, null, 0, 0)).hasSize(1);
        assertThat(dst.find(DB, COLL, Doc.of("_id", 42L), null, null, 0, 0)).hasSize(1);
    }

    @Test
    public void formatFollowsTheDatabaseName() throws Exception {
        File f = tmp.resolve(DB + ".morphium.gz").toFile();
        driverWith(Doc.of("_id", 1)).dumpToFile(DB, f);

        assertThat(dumpText(f)).matches("(?s)^\\{ \"_id\" : \\d+, \"db\" : \"" + DB + "\", \"format\" : 2, .*");
    }

    @Test
    public void aDumpWithoutFormatRestoresAsBefore() throws Exception {
        Map<String, Object> doc = restoreText("{ \"_id\" : 1, \"db\" : \"" + DB + "\", \"data\" : { \"coll\" : [ { \"_id\" : 5, \"d\" : 1.5, "
                + "\"dec\" : { \"class_name\" : \"java.math.BigDecimal\", \"value\" : \"1\" }, "
                + "\"d128\" : { \"class_name\" : \"org.bson.types.Decimal128\", \"value\" : \"NaN\" } } ] } }")
            .getDatabase(DB).get(COLL).get(0);

        assertThat(doc.get("_id")).isEqualTo(5L);
        assertThat(doc.get("d")).isEqualTo(1.5);
        assertThat(doc.get("dec")).isEqualTo(Doc.of("class_name", "java.math.BigDecimal", "value", "1"));
        assertThat(doc.get("d128")).isEqualTo(Doc.of("class_name", "org.bson.types.Decimal128", "value", "NaN"));
    }

    /** data that came from a 6.x dump stays Long, also in the next dump */
    @Test
    public void the6xFixtureStaysLong() throws Exception {
        InMemoryDriver first = new InMemoryDriver();

        try (InputStream in = getClass().getResourceAsStream("/dump/dump-6.3.13.morphium.gz")) {
            first.restoreInternal(in);
        }

        File f = tmp.resolve("fix.morphium.gz").toFile();
        first.dumpToFile("fix", f);
        InMemoryDriver second = new InMemoryDriver();
        second.restoreFromFile(f);

        for (InMemoryDriver drv : List.of(first, second)) {
            Map<String, Object> doc = drv.getDatabase("fix").get("coll").get(0);
            assertThat(doc.get("int")).isEqualTo(5L);
            assertThat(doc.get("long")).isEqualTo(5_000_000_000L);
            assertThat(doc.get("date")).isEqualTo(new Date(1700000000123L));
        }
    }

    @Test
    public void aNewerFormatIsRefused() {
        assertThatThrownBy(() -> restoreText("{ \"_id\" : 1, \"db\" : \"" + DB + "\", \"format\" : 3, \"data\" : { } }"))
            .hasMessageContaining("format 3");
    }

    /** documents of users that only look like one of the new markers stay what they are */
    @Test
    public void lookAlikesOfTheDecimalMarkersStayDocuments() throws Exception {
        for (String cn : new String[] {"java.math.BigDecimal", "org.bson.types.Decimal128"}) {
            for (Map<String, Object> lookAlike : List.of(Doc.of("class_name", cn, "value", "abc"), Doc.of("class_name", cn, "value", 5),
                    Doc.of("class_name", cn, "value", 5L), Doc.of("class_name", cn, "value", "1", "flags", 1),
                    Doc.of("class_name", cn, "value", null), Doc.of("class_name", cn, "value", Doc.of("a", 1L)))) {
                Map<String, Object> back = roundTrip(Doc.of("_id", 1, "sub", new LinkedHashMap<>(lookAlike)));

                assertThat(back.get("sub")).as(lookAlike.toString()).isEqualTo(lookAlike);
            }
        }
    }

    /** the existing markers accept a small long as value: that restored before and has to stay so */
    @Test
    public void existingMarkersStillTakeASmallLong() throws Exception {
        Map<String, Object> back = roundTrip(Doc.of("_id", 1,
                    "date", Doc.of("class_name", "java.util.Date", "value", 5L),
                    "ts", Doc.of("class_name", MongoTimestamp.class.getName(), "value", 5L),
                    "double", Doc.of("class_name", "java.lang.Double", "value", 5L),
                    "regex", Doc.of("class_name", "java.util.regex.Pattern", "value", 5L, "flags", 2L),
                    "unknown", Doc.of("class_name", "java.lang.Long", "value", "abc")));

        assertThat(back.get("date")).isEqualTo(new Date(5));
        assertThat(((MongoTimestamp) back.get("ts")).getValue()).isEqualTo(5L);
        assertThat(back.get("double")).isEqualTo(5.0);
        assertThat(back.get("regex")).isInstanceOf(java.util.regex.Pattern.class);
        assertThat(back.get("unknown")).isEqualTo(Doc.of("class_name", "java.lang.Long", "value", "abc"));
    }

    @Test
    public void indexDefinitionsCappedOptionsAndValidatorsRoundTrip() throws Exception {
        InMemoryDriver src = driverWith(Doc.of("_id", 1, "a", 1));
        src.createIndex(DB, COLL, Doc.of("a", 1), Doc.of("name", "ttl", "expireAfterSeconds", 3600));
        src.createIndex(DB, COLL, Doc.of("b", -1), Doc.of("name", "partial", "partialFilterExpression",
                        Doc.of("x", Doc.of("$gt", 5L), "y", Doc.of("$lt", new BigDecimal("1.50")), "z", 3)));
        src.createIndex(DB, COLL, Doc.of("t", "text"), Doc.of("name", "text", "weights", Doc.of("t", 7)));
        Map<String, Object> options = Doc.of("capped", true, "size", 100000L, "max", 10, "validator", Doc.of("a", Doc.of("$gt", 0L)));
        src.applyCollectionOptions(DB, COLL, options);

        InMemoryDriver dst = restore(src);

        // a restore registers the whole dumped spec as options, so compare the values the client gave
        assertThat(optionOf(dst, "ttl", "expireAfterSeconds")).isEqualTo(3600);
        assertThat(optionOf(dst, "partial", "partialFilterExpression")).isEqualTo(optionOf(src, "partial", "partialFilterExpression"));
        assertThat(restore(dst).getIndexes(DB, COLL)).containsExactlyInAnyOrderElementsOf(dst.getIndexes(DB, COLL));
        assertThat(dst.validator(DB, COLL).options()).isEqualTo(src.validator(DB, COLL).options());

        File again = tmp.resolve("again.morphium.gz").toFile();
        dst.dumpToFile(DB, again);
        assertThat(dumpText(again)).contains("\"capped\" : true").contains("\"size\" : 100000").contains("\"max\" : 10");
    }

    /** as before the change: directions and the int32 options become Integer whatever the client sent */
    @Test
    public void indexNumbersAreStillNormalized() throws Exception {
        InMemoryDriver src = driverWith(Doc.of("_id", 1));
        src.createIndex(DB, COLL, Doc.of("a", 1L), Doc.of("name", "ttl", "expireAfterSeconds", 3600L));

        InMemoryDriver dst = restore(src);

        assertThat(indexOf(dst, "ttl").get("a")).isEqualTo(1);
        assertThat(optionOf(dst, "ttl", "expireAfterSeconds")).isEqualTo(3600);
    }
}
