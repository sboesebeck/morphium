package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Reference;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.objectmapping.JavaSerialization;
import de.caluga.morphium.objectmapping.MorphiumTypeMapper;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A container element whose declared type has a custom mapper is read through that mapper when it is stored in the legacy form without {@code class_name} (MOR-134).
 * <p>
 * {@code store()} writes an element of a {@code List<Instant>} with a {@code class_name} (setting off) or as the wrapper {@code {value: date}} (setting on), and both were read.
 * The form without {@code class_name} is what a {@code $push} through {@code findOneAndUpdate(Map)} of 6.3.17 left in existing collections and what a raw command writes: the
 * sub-document of {@code Instant}, {@code LocalDateTime} and {@code BigInteger}, the bare number of {@code LocalDate}, {@code LocalTime} and {@code BigDecimal}. Such an element came
 * back as a {@code HashMap} or a {@code Long} inside a typed list, and the application got a {@code ClassCastException} far from the read.
 * <p>
 * Every literal is inserted as a raw map: an {@code Instant} object in a raw insert becomes a date with the setting on and stays an object on the InMemoryDriver. The read is the
 * same code for both settings of {@code useBsonDateForJavaTime}; every test runs with both to show it. Runs against the pooled driver (real MongoDB) and the InMemoryDriver.
 */
@Tag("core")
public class ContainerElementLegacyFormTest extends MultiDriverTestBase {

    private static final Instant I = Instant.ofEpochSecond(1600000000L, 123000000);
    private static final LocalDateTime LDT = LocalDateTime.ofEpochSecond(1600000000L, 5000, ZoneOffset.UTC);

    public static class InstantList extends ArrayList<Instant> {
    }

    @Embedded
    public static class Emb {
        public String name;
        public Instant when;
    }

    @Entity
    public static class Ref {
        @Id
        public String id;
        public String name;
    }

    /** A type with a mapper of its own: the read does not depend on the mapper being one of the defaults. */
    public static class Marker {
        public final String v;

        public Marker(String v) {
            this.v = v;
        }
    }

    public static class MarkerMapper implements MorphiumTypeMapper<Marker> {
        @Override
        public Object marshall(Marker o) {
            return Doc.of("marker", o.v);
        }

        @Override
        public Marker unmarshall(Object d) {
            Object v = d instanceof Map<?, ?> map ? map.get("marker") : d;
            return v == null || "none".equals(v) ? null : new Marker(v.toString());
        }
    }

    @Entity
    public static class MarkerHolder {
        @Id
        public String id;
        public List<Marker> markers;
    }

    @Entity
    public static class GenericHolder<T> {
        @Id
        public String id;
        public List<T> items;
    }

    @Entity
    public static class Holder {
        @Id
        public String id;

        public List<Instant> instList;
        public Set<Instant> instSet;
        public Map<String, Instant> instMap;
        public Instant[] instArr;
        public List<List<Instant>> instNested;
        public Map<String, List<Instant>> instMapOfLists;

        public List<LocalDateTime> ldtList;
        public Set<LocalDateTime> ldtSet;
        public Map<String, LocalDateTime> ldtMap;
        public LocalDateTime[] ldtArr;
        public List<List<LocalDateTime>> ldtNested;
        public Map<String, List<LocalDateTime>> ldtMapOfLists;

        public List<BigInteger> biList;
        public Set<BigInteger> biSet;
        public Map<String, BigInteger> biMap;
        public BigInteger[] biArr;
        public List<List<BigInteger>> biNested;
        public Map<String, List<BigInteger>> biMapOfLists;

        public List<LocalDate> ldList;
        public Set<LocalDate> ldSet;
        public Map<String, LocalDate> ldMap;
        public LocalDate[] ldArr;
        public List<List<LocalDate>> ldNested;
        public Map<String, List<LocalDate>> ldMapOfLists;

        public List<LocalTime> ltList;
        public Set<LocalTime> ltSet;
        public Map<String, LocalTime> ltMap;
        public LocalTime[] ltArr;
        public List<List<LocalTime>> ltNested;
        public Map<String, List<LocalTime>> ltMapOfLists;

        public List<BigDecimal> bdList;
        public Set<BigDecimal> bdSet;
        public Map<String, BigDecimal> bdMap;
        public BigDecimal[] bdArr;
        public List<List<BigDecimal>> bdNested;
        public Map<String, List<BigDecimal>> bdMapOfLists;

        // top-level fields, for the lenient numbers and for the failure of a field
        public Instant at;
        public LocalDateTime ldtField;

        // what stays as it is
        public List<Object> objects;
        @SuppressWarnings("rawtypes")
        public List rawList;
        public Map<String, Object> payload;
        public List<? extends Instant> wildcard;
        public InstantList subclass;
        public List<Number> numbers;
        public List<Emb> embs;
        public List<Ref> entities;
        @Reference
        public List<Ref> refs;
        public List<AtomicLong> atomics;
        public List<Short> shorts;
        public List<Character> chars;
    }

    private record Fx(String name, String prefix, Supplier<Object> legacy, Object expected) {
    }

    private static Map<String, Object> legacyInstant() {
        return Doc.of("type", "instant", "seconds", 1600000000L, "nanos", 123000000);
    }

    private static Map<String, Object> legacyBigInteger() {
        return Doc.of("type", "biginteger", "value", "1f");
    }

    private static final List<Fx> FIXTURES = List.of(
            new Fx("Instant{type,seconds:Long,nanos:Integer}", "inst", ContainerElementLegacyFormTest::legacyInstant, I),
            new Fx("LocalDateTime{sec:Long,n:Integer}", "ldt", () -> Doc.of("sec", 1600000000L, "n", 5000), LDT),
            new Fx("BigInteger{type,value:hex}", "bi", ContainerElementLegacyFormTest::legacyBigInteger, BigInteger.valueOf(31)),
            new Fx("LocalDate:Long", "ld", () -> 18500L, LocalDate.ofEpochDay(18500L)),
            new Fx("LocalTime:Long", "lt", () -> 3600000000000L, LocalTime.of(1, 0)),
            new Fx("BigDecimal:Double", "bd", () -> 12.5d, new BigDecimal("12.5")),
            new Fx("BigDecimal:Integer", "bd", () -> 7, new BigDecimal("7")),
            new Fx("BigDecimal:Long", "bd", () -> 5000000000L, new BigDecimal("5000000000")));

    private static final String[] SHAPES = {"List", "Set", "Map", "Arr", "Nested", "MapOfLists"};

    // ---- helpers -------------------------------------------------------------------------------------------------------------------------------------------------------------

    private static Morphium prepare(Morphium m, boolean flag) {
        m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(flag);
        m.dropCollection(Holder.class);
        m.dropCollection(Ref.class);
        m.dropCollection(MarkerHolder.class);
        m.dropCollection(GenericHolder.class);
        m.dropCollection(Src.class);
        return m;
    }

    private static String stored(Morphium m, String javaField) {
        return m.getARHelper().getMongoFieldName(Holder.class, javaField);
    }

    private static void rawInsert(Morphium m, Class<?> type, Map<String, Object> doc) throws Exception {
        InsertMongoCommand ins = new InsertMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setDocuments(List.of(doc));

        try {
            ins.execute();
        } finally {
            ins.releaseConnection();
        }
    }

    private static void rawUpdate(Morphium m, Class<?> type, Map<String, Object> filter, Map<String, Object> update) throws Exception {
        UpdateMongoCommand upd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type));

        try {
            upd.addUpdate(filter, update, null, false, false, null, null, null);
            upd.execute();
        } finally {
            upd.releaseConnection();
        }
    }

    private static Map<String, Object> rawGet(Morphium m, Class<?> type, Object id) throws Exception {
        FindCommand f = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(m.getDatabase()).setColl(m.getMapper().getCollectionName(type)).setFilter(Doc.of("_id", id));

        try {
            return f.execute().get(0);
        } finally {
            f.releaseConnection();
        }
    }

    private static Holder read(Morphium m, String id) {
        Holder h = m.createQueryFor(Holder.class).f("_id").eq(id).get();
        assertNotNull(h, "document " + id + " was not read");
        return h;
    }

    /** Inserts {@code {_id, field: value}} raw and reads the field through the mapper. */
    private static Object rawThenRead(Morphium m, String id, String javaField, Object value) throws Exception {
        rawInsert(m, Holder.class, Doc.of("_id", id, stored(m, javaField), value));
        return Holder.class.getField(javaField).get(read(m, id));
    }

    private static Object shaped(String shape, Object element) {
        return switch (shape) {
            case "List", "Set", "Arr" -> new ArrayList<>(List.of(element));
            case "Map" -> Doc.of("k", element);
            case "Nested" -> new ArrayList<>(List.of(new ArrayList<>(List.of(element))));
            case "MapOfLists" -> Doc.of("k", new ArrayList<>(List.of(element)));
            default -> throw new IllegalArgumentException(shape);
        };
    }

    /** The one element of what was read for a shape, or a description of why there is none. */
    private static Object onlyElement(String shape, Object read) {
        if (read == null) {
            return "(field is null)";
        }

        return switch (shape) {
            case "List", "Set" -> ((Collection<?>) read).size() == 1 ? ((Collection<?>) read).iterator().next() : "(size " + ((Collection<?>) read).size() + ")";
            case "Arr" -> Array.getLength(read) == 1 ? Array.get(read, 0) : "(length " + Array.getLength(read) + ")";
            case "Map" -> ((Map<?, ?>) read).get("k");
            case "Nested" -> onlyElement("List", ((List<?>) read).get(0));
            case "MapOfLists" -> onlyElement("List", ((Map<?, ?>) read).get("k"));
            default -> throw new IllegalArgumentException(shape);
        };
    }

    private static String describe(Object o) {
        return o == null ? "null" : o.getClass().getSimpleName() + " " + o;
    }

    private static Throwable rootWithMessage(Throwable t, String part) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c.getMessage() != null && c.getMessage().contains(part)) {
                return c;
            }
        }

        return null;
    }

    /** One line per cell: the red-before table of the task is this output on the unchanged code. */
    private static void report(Morphium m, List<String> wrong, String cell, String outcome) {
        String line = "MOR134-CELL\t" + m.getDriver().getName() + "\t" + cell + "\t" + outcome;
        System.out.println(line);

        if (!"ok".equals(outcome)) {
            wrong.add(cell + " -> " + outcome);
        }
    }

    // ---- 1. the legacy form of every type, in every container ----------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void legacyElementIsReadAsTheDeclaredType(Morphium m) throws Exception {
        try (m) {
            List<String> wrong = new ArrayList<>();
            int n = 0;

            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);

                for (Fx fx : FIXTURES) {
                    for (String shape : SHAPES) {
                        String cell = "flag=" + flag + "\t" + fx.name() + "\t" + shape;
                        String outcome;

                        try {
                            Object element = onlyElement(shape, rawThenRead(m, "c" + n++, fx.prefix() + shape, shaped(shape, fx.legacy().get())));
                            outcome = fx.expected().equals(element) ? "ok" : describe(element);
                        } catch (Throwable t) {
                            outcome = "raised " + t.getClass().getSimpleName() + ": " + String.valueOf(t.getMessage()).replaceAll("\\s+", " ");
                            outcome = outcome.substring(0, Math.min(200, outcome.length()));
                        }

                        report(m, wrong, cell, outcome);
                    }
                }
            }

            if (!wrong.isEmpty()) {
                fail(wrong.size() + " container element(s) in the legacy form are not read as the declared type:\n" + String.join("\n", wrong));
            }
        }
    }

    // ---- 2. the reproduction of the ledger task --------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void rawInsertAndRawPushAreReadTyped(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                String field = stored(m, "instList");
                rawInsert(m, Holder.class, Doc.of("_id", "legacy", field, new ArrayList<>(List.of(Doc.of("type", "instant", "seconds", 1600000000L, "nanos", 0)))));
                rawUpdate(m, Holder.class, Doc.of("_id", "legacy"), Doc.of("$push", Doc.of(field, Doc.of("type", "instant", "seconds", 1600000001L, "nanos", 5))));

                // what is stored is the sub-document without class_name, with either setting
                List<?> raw = (List<?>) rawGet(m, Holder.class, "legacy").get(field);
                assertEquals(2, raw.size());
                assertInstanceOf(Map.class, raw.get(1));
                assertTrue(!((Map<?, ?>) raw.get(1)).containsKey("class_name"), "the pushed element has no class_name: " + raw.get(1));

                Holder h = read(m, "legacy");
                assertEquals(2, h.instList.size());

                for (Object o : h.instList) {
                    assertInstanceOf(Instant.class, o, "flag=" + flag + ": the element of a List<Instant>");
                }

                assertEquals(List.of(Instant.ofEpochSecond(1600000000L, 0), Instant.ofEpochSecond(1600000001L, 5)), h.instList);
            }
        }
    }

    // ---- 3. numbers of another width (a document written by mongosh or with a Java int literal) ----------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void secondsAsInt32OrDoubleAreRead(Morphium m) throws Exception {
        try (m) {
            record Lenient(String name, String listField, String topField, Supplier<Object> legacy, Object expected) {
            }
            Instant whole = Instant.ofEpochSecond(1600000000L, 7);
            LocalDateTime wholeLdt = LocalDateTime.ofEpochSecond(1600000000L, 7, ZoneOffset.UTC);
            List<Lenient> cases = List.of(
                    new Lenient("Instant{seconds:Integer,nanos:Integer}", "instList", "at", () -> Doc.of("type", "instant", "seconds", 1600000000, "nanos", 7), whole),
                    new Lenient("Instant{seconds:Double,nanos:Double}", "instList", "at", () -> Doc.of("type", "instant", "seconds", 1600000000d, "nanos", 7d), whole),
                    new Lenient("Instant{seconds:Long,nanos:Long}", "instList", "at", () -> Doc.of("type", "instant", "seconds", 1600000000L, "nanos", 7L), whole),
                    new Lenient("LocalDateTime{sec:Integer,n:Integer}", "ldtList", "ldtField", () -> Doc.of("sec", 1600000000, "n", 7), wholeLdt),
                    new Lenient("LocalDateTime{sec:Double,n:Double}", "ldtList", "ldtField", () -> Doc.of("sec", 1600000000d, "n", 7d), wholeLdt),
                    new Lenient("LocalDateTime{sec:Long,n:Long}", "ldtList", "ldtField", () -> Doc.of("sec", 1600000000L, "n", 7L), wholeLdt));
            List<String> wrong = new ArrayList<>();
            int n = 0;

            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);

                for (Lenient c : cases) {
                    for (String where : new String[] {"element", "field"}) {
                        String outcome;

                        try {
                            Object got = where.equals("element") ? onlyElement("List", rawThenRead(m, "l" + n++, c.listField(), shaped("List", c.legacy().get())))
                                         : rawThenRead(m, "l" + n++, c.topField(), c.legacy().get());
                            outcome = c.expected().equals(got) ? "ok" : describe(got);
                        } catch (Throwable t) {
                            Throwable cce = t;

                            while (cce.getCause() != null) {
                                cce = cce.getCause();
                            }

                            outcome = "raised " + t.getClass().getSimpleName() + " (root " + cce.getClass().getSimpleName() + ")";
                        }

                        report(m, wrong, "flag=" + flag + "\t" + c.name() + "\t" + where, outcome);
                    }
                }
            }

            if (!wrong.isEmpty()) {
                fail(wrong.size() + " legacy map(s) with numbers of another width are not read:\n" + String.join("\n", wrong));
            }
        }
    }

    // ---- 4. an element the mapper cannot read raises, as a field does ----------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void unreadableElementRaisesWithFieldAndPosition(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                Supplier<Map<String, Object>> broken = () -> Doc.of("type", "instant", "nanos", 0); // no seconds

                // the reference: a top-level field with the same map
                rawInsert(m, Holder.class, Doc.of("_id", "field", stored(m, "at"), broken.get()));
                Throwable fromField = assertThrows(Throwable.class, () -> m.createQueryFor(Holder.class).f("_id").eq("field").get());
                Throwable fieldCause = rootWithMessage(fromField, "Deserialization failed for field '" + stored(m, "at") + "'");
                assertNotNull(fieldCause, "the failure of a field names the field: " + fromField);

                // a list element
                rawInsert(m, Holder.class, Doc.of("_id", "list", stored(m, "instList"), new ArrayList<>(List.of(legacyInstant(), broken.get()))));
                Throwable fromList = assertThrows(Throwable.class, () -> m.createQueryFor(Holder.class).f("_id").eq("list").get(), "a List<Instant> with an unreadable element was read");
                Throwable listCause = rootWithMessage(fromList, "Deserialization failed for field '" + stored(m, "instList") + "'");
                assertNotNull(listCause, "the failure of an element names the field: " + fromList + " / " + fromList.getCause());
                assertTrue(listCause.getMessage().contains("[1]"), "the failure names the index of the element: " + listCause.getMessage());
                assertTrue(listCause.getMessage().contains(Instant.class.getName()), "the failure names the element type: " + listCause.getMessage());
                assertEquals(fromField.getClass(), fromList.getClass(), "an element raises what a field raises");
                assertEquals(fieldCause.getClass(), listCause.getClass(), "an element raises what a field raises");

                // a map value
                rawInsert(m, Holder.class, Doc.of("_id", "map", stored(m, "instMap"), Doc.of("good", legacyInstant(), "bad", broken.get())));
                Throwable fromMap = assertThrows(Throwable.class, () -> m.createQueryFor(Holder.class).f("_id").eq("map").get(), "a Map<String, Instant> with an unreadable value was read");
                Throwable mapCause = rootWithMessage(fromMap, "Deserialization failed for field '" + stored(m, "instMap") + "'");
                assertNotNull(mapCause, "the failure of a map value names the field: " + fromMap + " / " + fromMap.getCause());
                assertTrue(mapCause.getMessage().contains("['bad']"), "the failure names the key: " + mapCause.getMessage());

                // nested: the position is the path
                rawInsert(m, Holder.class, Doc.of("_id", "nested", stored(m, "instMapOfLists"), Doc.of("k", new ArrayList<>(List.of(legacyInstant(), legacyInstant(), broken.get())))));
                Throwable fromNested = assertThrows(Throwable.class, () -> m.createQueryFor(Holder.class).f("_id").eq("nested").get());
                Throwable nestedCause = rootWithMessage(fromNested, "Deserialization failed for field '" + stored(m, "instMapOfLists") + "'");
                assertNotNull(nestedCause, "the failure of a nested element names the field: " + fromNested + " / " + fromNested.getCause());
                assertTrue(nestedCause.getMessage().contains("['k'][2]"), "the failure names the path: " + nestedCause.getMessage());

                // a scalar that neither the conversion nor the mapper can read
                rawInsert(m, Holder.class, Doc.of("_id", "scalar", stored(m, "ldList"), new ArrayList<>(List.of(18500L, "no date"))));
                Throwable fromScalar = assertThrows(Throwable.class, () -> m.createQueryFor(Holder.class).f("_id").eq("scalar").get(), "a List<LocalDate> with a string that is no date was read");
                Throwable scalarCause = rootWithMessage(fromScalar, "Deserialization failed for field '" + stored(m, "ldList") + "'");
                assertNotNull(scalarCause, "the failure of a scalar element names the field: " + fromScalar + " / " + fromScalar.getCause());
                assertTrue(scalarCause.getMessage().contains("[1]"), "the failure names the index of the element: " + scalarCause.getMessage());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void mapperThatReturnsNullKeepsThePosition(Morphium m) throws Exception {
        try (m) {
            prepare(m, false);
            m.getMapper().registerCustomMapperFor(Marker.class, new MarkerMapper());
            String field = m.getARHelper().getMongoFieldName(MarkerHolder.class, "markers");
            // a map the mapper reads, a map and a scalar it answers null for, a scalar it reads
            rawInsert(m, MarkerHolder.class, Doc.of("_id", "m", field, new ArrayList<>(List.of(Doc.of("marker", "a"), Doc.of("marker", "none"), "none", "b"))));
            MarkerHolder h = m.createQueryFor(MarkerHolder.class).f("_id").eq("m").get();
            assertEquals(4, h.markers.size(), "the list keeps its length");
            assertInstanceOf(Marker.class, h.markers.get(0));
            assertEquals("a", h.markers.get(0).v);
            assertNull(h.markers.get(1));
            assertNull(h.markers.get(2));
            assertInstanceOf(Marker.class, h.markers.get(3));
            assertEquals("b", h.markers.get(3).v);
        }
    }

    // ---- 5. what is read as before ---------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void elementsThatStoreWroteAreReadAsBefore(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                Holder h = new Holder();
                h.id = "stored";
                h.instList = new ArrayList<>(List.of(I));
                h.instSet = new java.util.LinkedHashSet<>(List.of(I));
                h.instMap = new java.util.HashMap<>(Map.of("k", I));
                h.ldtList = new ArrayList<>(List.of(LDT));
                h.biList = new ArrayList<>(List.of(BigInteger.valueOf(31)));
                h.ldList = new ArrayList<>(List.of(LocalDate.ofEpochDay(18500L)));
                h.ltMap = new java.util.HashMap<>(Map.of("k", LocalTime.of(1, 0)));
                h.bdList = new ArrayList<>(List.of(new BigDecimal("12.5")));
                m.store(h);

                // the form store() writes: with class_name (setting off) or the value wrapper (setting on)
                Object element = ((List<?>) rawGet(m, Holder.class, "stored").get(stored(m, "instList"))).get(0);

                if (element instanceof Map<?, ?> map) {
                    assertTrue(flag ? map.containsKey("value") : map.containsKey("class_name"), "flag=" + flag + ": the element store() wrote: " + map);
                }

                Holder back = read(m, "stored");
                // a date has milliseconds, and I has no smaller part
                assertEquals(List.of(I), back.instList);
                assertEquals(Set.of(I), back.instSet);
                assertEquals(Map.of("k", I), back.instMap);
                assertEquals(List.of(LDT.withNano(0)), back.ldtList.stream().map(l -> l.withNano(0)).toList());
                assertEquals(List.of(BigInteger.valueOf(31)), back.biList);
                assertEquals(List.of(LocalDate.ofEpochDay(18500L)), back.ldList);
                assertEquals(Map.of("k", LocalTime.of(1, 0)), back.ltMap);
                assertEquals(0, new BigDecimal("12.5").compareTo(back.bdList.get(0)));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void classNameAndValueWrapperAreReadAsBefore(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                Map<String, Object> withClassName = legacyInstant();
                withClassName.put("class_name", Instant.class.getName());
                assertEquals(List.of(I), rawThenRead(m, "cn", "instList", new ArrayList<>(List.of(withClassName))));
                assertEquals(Map.of("k", I), rawThenRead(m, "cnMap", "instMap", Doc.of("k", new java.util.HashMap<>(withClassName))));
                assertEquals(List.of(I), rawThenRead(m, "wrapper", "instList", new ArrayList<>(List.of(Doc.of("value", Date.from(I))))));
                assertEquals(Map.of("k", I), rawThenRead(m, "wrapperMap", "instMap", Doc.of("k", Doc.of("value", Date.from(I)))));
                assertEquals(List.of(LocalDate.ofEpochDay(18500L)), rawThenRead(m, "wrapperLd", "ldList", new ArrayList<>(List.of(Doc.of("value", 18500L)))));
                assertEquals(List.of(new BigDecimal("12.5")), rawThenRead(m, "wrapperBd", "bdList", new ArrayList<>(List.of(Doc.of("value", 12.5d)))));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void valuesTheConversionReadsKeepTheirResult(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                // design 2: the mapper is the fallback only. These were read by the conversion and still are.
                List<?> atomics = (List<?>) rawThenRead(m, "atomics", "atomics", new ArrayList<>(List.of(5)));
                assertInstanceOf(AtomicLong.class, atomics.get(0));
                assertEquals(5L, ((AtomicLong) atomics.get(0)).get());
                assertEquals(List.of((short) 7), rawThenRead(m, "shorts", "shorts", new ArrayList<>(List.of(7))));
                assertEquals(List.of('A'), rawThenRead(m, "chars", "chars", new ArrayList<>(List.of(65))));
                assertEquals(List.of(I), rawThenRead(m, "dateInst", "instList", new ArrayList<>(List.of(Date.from(I)))));
                assertEquals(List.of(LocalDate.ofEpochDay(18500L)), rawThenRead(m, "dateLd", "ldList", new ArrayList<>(List.of(Date.from(LocalDate.ofEpochDay(18500L).atStartOfDay(ZoneOffset.UTC).toInstant())))));
                assertEquals(Map.of("k", I), rawThenRead(m, "dateMap", "instMap", Doc.of("k", Date.from(I))));
                assertEquals(List.of(I), rawThenRead(m, "isoInst", "instList", new ArrayList<>(List.of(I.toString()))));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void serializationBlobElementIsReadAsBefore(Morphium m) throws Exception {
        try (m) {
            prepare(m, false);
            boolean original = m.getConfig().objectMappingSettings().isObjectSerializationEnabled();
            m.getConfig().objectMappingSettings().setObjectSerializationEnabled(true);

            try {
                // a blob is neither the legacy form of a mapper nor the value wrapper: while Java serialization is switched on it keeps the path it had.
                // Switched off, the blob of a Short is read all the same (MOR-173, ShortCollectionsTest); the blob of a Character is refused as every other blob.
                assertEquals(List.of('x'), rawThenRead(m, "blobChar", "chars", new ArrayList<>(List.of(Doc.of("_b64data", JavaSerialization.write('x'))))));
                assertEquals(List.of((short) 9), rawThenRead(m, "blobShort", "shorts", new ArrayList<>(List.of(Doc.of("_b64data", JavaSerialization.write((short) 9))))));
            } finally {
                m.getConfig().objectMappingSettings().setObjectSerializationEnabled(original);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void undeclaredElementTypesStayUntouched(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);

                // no declared type: Object, a raw List, Map<String, Object> (MOR-125)
                for (String field : new String[] {"objects", "rawList"}) {
                    Object element = ((List<?>) rawThenRead(m, field, field, new ArrayList<>(List.of(legacyInstant())))).get(0);
                    assertInstanceOf(Map.class, element, field);
                    assertEquals("instant", ((Map<?, ?>) element).get("type"), field);
                    assertEquals(1600000000L, ((Number) ((Map<?, ?>) element).get("seconds")).longValue(), field);
                }

                Object payloadValue = ((Map<?, ?>) rawThenRead(m, "payload", "payload", Doc.of("when", legacyInstant(), "n", 5, "bi", legacyBigInteger()))).get("when");
                assertInstanceOf(Map.class, payloadValue, "a value in a Map<String, Object>");
                assertEquals("instant", ((Map<?, ?>) payloadValue).get("type"));
                assertEquals(5, ((Map<?, ?>) Holder.class.getField("payload").get(read(m, "payload"))).get("n"));
                assertInstanceOf(Map.class, ((Map<?, ?>) Holder.class.getField("payload").get(read(m, "payload"))).get("bi"));

                // the resolver does not give the element type for a wildcard (it answers the class of the WildcardType object) and for a type variable
                assertInstanceOf(Map.class, ((List<?>) rawThenRead(m, "wildcard", "wildcard", new ArrayList<>(List.of(legacyInstant())))).get(0), "List<? extends Instant>");
                rawInsert(m, GenericHolder.class, Doc.of("_id", "generic", "items", new ArrayList<>(List.of(legacyInstant()))));
                GenericHolder<?> generic = m.createQueryFor(GenericHolder.class).f("_id").eq("generic").get();
                assertInstanceOf(Map.class, generic.items.get(0), "List<T>");

                // a supertype of a mapped type has no mapper: the lookup is exact
                List<?> numbers = (List<?>) rawThenRead(m, "numbers", "numbers", new ArrayList<>(List.of(legacyBigInteger(), 5)));
                assertInstanceOf(Map.class, numbers.get(0), "List<Number>");
                assertEquals(5, numbers.get(1));

                // a Map<String, T> whose stored value is a list: the list is read without an element type
                Object listInMap = ((Map<?, ?>) rawThenRead(m, "listInMap", "instMap", Doc.of("k", new ArrayList<>(List.of(legacyInstant()))))).get("k");
                assertInstanceOf(List.class, listInMap);
                assertInstanceOf(Map.class, ((List<?>) listInMap).get(0));
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void nonGenericSubclassOfACollectionIsReadAsBefore(Morphium m) throws Exception {
        try (m) {
            prepare(m, false);
            rawInsert(m, Holder.class, Doc.of("_id", "subclass", stored(m, "subclass"), new ArrayList<>(List.of(legacyInstant()))));
            // the field type InstantList gives no element type, and the mapper builds an ArrayList for it: the read fails as it did
            assertThrows(Throwable.class, () -> m.createQueryFor(Holder.class).f("_id").eq("subclass").get());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void embeddedEntityAndReferenceElementsAreReadAsBefore(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                List<?> embs = (List<?>) rawThenRead(m, "embs", "embs", new ArrayList<>(List.of(Doc.of("name", "e", "when", legacyInstant()))));
                assertInstanceOf(Emb.class, embs.get(0));
                assertEquals("e", ((Emb) embs.get(0)).name);
                assertEquals(I, ((Emb) embs.get(0)).when);

                List<?> entities = (List<?>) rawThenRead(m, "entities", "entities", new ArrayList<>(List.of(Doc.of("_id", "r0", "name", "inline"))));
                assertInstanceOf(Ref.class, entities.get(0));
                assertEquals("inline", ((Ref) entities.get(0)).name);

                Ref r = new Ref();
                r.id = "r1";
                r.name = "referenced";
                m.store(r);
                Holder h = new Holder();
                h.id = "refs";
                h.refs = new ArrayList<>(List.of(r));
                m.store(h);
                Holder back = read(m, "refs");
                assertEquals(1, back.refs.size());
                assertEquals("referenced", back.refs.get(0).name);
            }
        }
    }

    // ---- 6. arrays --------------------------------------------------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arraysOfMappedTypesRoundTripThroughStore(Morphium m) throws Exception {
        try (m) {
            for (boolean flag : new boolean[] {false, true}) {
                prepare(m, flag);
                Holder h = new Holder();
                h.id = "arrays";
                h.instArr = new Instant[] {I};
                h.ldtArr = new LocalDateTime[] {LDT.withNano(0)};
                h.biArr = new BigInteger[] {BigInteger.valueOf(31)};
                h.ldArr = new LocalDate[] {LocalDate.ofEpochDay(18500L)};
                h.ltArr = new LocalTime[] {LocalTime.of(1, 0)};
                h.bdArr = new BigDecimal[] {new BigDecimal("12.5")};
                m.store(h);
                Holder back = read(m, "arrays");
                assertEquals(List.of(I), List.of(back.instArr));
                assertEquals(List.of(LDT.withNano(0)), List.of(back.ldtArr));
                assertEquals(List.of(BigInteger.valueOf(31)), List.of(back.biArr));
                assertEquals(List.of(LocalDate.ofEpochDay(18500L)), List.of(back.ldArr));
                assertEquals(List.of(LocalTime.of(1, 0)), List.of(back.ltArr));
                assertEquals(0, new BigDecimal("12.5").compareTo(back.bdArr[0]));
            }
        }
    }

    // ---- 7. aggregation results use the same reader ------------------------------------------------------------------------------------------------------------------------------

    @Entity
    public static class Src {
        @Id
        public String id;
        public String grp;
        public Instant at;
    }

    @Embedded
    public static class Grouped {
        public List<Instant> instants;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aggregationResultWithPushedInstants(Morphium m) throws Exception {
        try (m) {
            prepare(m, false);

            // the field of a document that store() wrote with the setting off is the legacy map without class_name; it is inserted raw here so that both drivers hold that form
            for (int i = 0; i < 2; i++) {
                rawInsert(m, Src.class, Doc.of("_id", "s" + i, "grp", "g", "at", Doc.of("type", "instant", "seconds", 1600000000L + i, "nanos", 0)));
            }

            Aggregator<Src, Grouped> agg = m.createAggregator(Src.class, Grouped.class);
            agg.group("$grp").push("instants", "$at").end();
            List<Grouped> result = agg.aggregate();
            assertEquals(1, result.size());
            assertEquals(2, result.get(0).instants.size());

            for (Object o : result.get(0).instants) {
                assertInstanceOf(Instant.class, o, "the element of a List<Instant> in an aggregation result");
            }

            assertEquals(Set.of(Instant.ofEpochSecond(1600000000L), Instant.ofEpochSecond(1600000001L)), Set.copyOf(result.get(0).instants));
        }
    }
}
