package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumStorageListener.UpdateTypes;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.LastChange;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #583: every update method of the direct and of the buffered writer sets the {@code @LastChange} fields in the stored form that {@code store()} writes. Both writers
 * are called directly: {@code Morphium} never hands an entity to the buffered writer on the InMemoryDriver.
 */
@Tag("core")
public class LastChangeWriterParityTest extends MultiDriverTestBase {

    private static final String[] LAST_CHANGE = {"changed_long", "changed_date", "changed_ldt", "changed_instant", "changed_str", "chg_renamed"};
    private static final long SENTINEL = 1000L;

    @Entity
    @WriteBuffer(size = 100, timeout = 100)
    public static class Stamped {
        @Id
        public String id;
        public String name;
        public int counter;
        public List<String> tags = new ArrayList<>();
        @LastChange
        public long changedLong;
        @LastChange
        public Date changedDate;
        @LastChange
        public LocalDateTime changedLdt;
        @LastChange
        public Instant changedInstant;
        @LastChange(dateFormat = "'at' yyyy-MM-dd HH:mm:ss.SSS")
        public String changedStr;
        @LastChange
        @Property(fieldName = "chg_renamed")
        public long changedRenamed;
    }

    private interface Op {
        void run(MorphiumWriter w, Stamped e, Query<Stamped> q, String coll, AsyncOperationCallback<Stamped> cb) throws Exception;
    }

    /** a row: the operation, the stored names of the LastChange fields it names itself, and what it does to the document */
    private record Row(String name, List<String> named, Op op, Check check) {
    }

    private interface Check {
        void check(Map<String, Object> doc) throws Exception;
    }

    private static final class Waiter implements AsyncOperationCallback<Stamped> {
        private final CountDownLatch latch = new CountDownLatch(1);
        private final AtomicReference<String> error = new AtomicReference<>();

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<Stamped> q, long duration, List<Stamped> result, Stamped entity, Object... param) {
            latch.countDown();
        }

        @Override
        public void onOperationError(AsyncOperationType type, Query<Stamped> q, long duration, String err, Throwable t, Stamped entity, Object... param) {
            error.set(err + " / " + t);
            latch.countDown();
        }
    }

    private static final AtomicInteger IDS = new AtomicInteger();

    private static List<Row> rows() {
        List<Row> rows = new ArrayList<>();
        rows.add(new Row("updateUsingFields", List.of(), (w, e, q, c, cb) -> {
            e.name = "x";
            w.updateUsingFields(e, c, cb, "name");
        }, d -> assertEquals("x", d.get("name"))));
        // the automatic value wins over the value of the entity, also when the field is in the list
        rows.add(new Row("updateUsingFields with the LastChange field", List.of(), (w, e, q, c, cb) -> {
            e.name = "x";
            w.updateUsingFields(e, c, cb, "name", "changed_long", "changed_date");
        }, d -> assertEquals("x", d.get("name"))));
        rows.add(new Row("set entity", List.of(), (w, e, q, c, cb) -> w.set(e, c, Map.of("name", "x"), false, cb), d -> assertEquals("x", d.get("name"))));
        rows.add(new Row("set query", List.of(), (w, e, q, c, cb) -> w.set(q, Map.of("name", "x"), false, false, cb), d -> assertEquals("x", d.get("name"))));
        rows.add(new Row("inc query field", List.of(), (w, e, q, c, cb) -> w.inc(q, "counter", 1, false, false, cb), d -> assertEquals(1, num(d, "counter"))));
        rows.add(new Row("inc query map", List.of(), (w, e, q, c, cb) -> w.inc(q, Map.of("counter", 2), false, false, cb), d -> assertEquals(2, num(d, "counter"))));
        rows.add(new Row("inc entity", List.of(), (w, e, q, c, cb) -> w.inc(e, c, "counter", 3, cb), d -> assertEquals(3, num(d, "counter"))));
        rows.add(new Row("pop", List.of(), (w, e, q, c, cb) -> w.pop(e, c, "tags", false, cb), d -> assertEquals(2, ((List<?>) d.get("tags")).size())));
        rows.add(new Row("push", List.of(), (w, e, q, c, cb) -> w.pushPull(UpdateTypes.PUSH, q, "tags", "z", false, false, cb),
                         d -> assertEquals(4, ((List<?>) d.get("tags")).size())));
        rows.add(new Row("pull", List.of(), (w, e, q, c, cb) -> w.pushPull(UpdateTypes.PULL, q, "tags", "a", false, false, cb),
                         d -> assertEquals(List.of("b", "c"), d.get("tags"))));
        rows.add(new Row("addToSet", List.of(), (w, e, q, c, cb) -> w.pushPull(UpdateTypes.ADD_TO_SET, q, "tags", "z", false, false, cb),
                         d -> assertEquals(4, ((List<?>) d.get("tags")).size())));
        rows.add(new Row("pushAll", List.of(), (w, e, q, c, cb) -> w.pushPullAll(UpdateTypes.PUSH, q, "tags", List.of("x", "y"), false, false, cb),
                         d -> assertEquals(5, ((List<?>) d.get("tags")).size())));
        rows.add(new Row("pullAll", List.of(), (w, e, q, c, cb) -> w.pushPullAll(UpdateTypes.PULL, q, "tags", List.of("a", "b"), false, false, cb),
                         d -> assertEquals(List.of("c"), d.get("tags"))));
        rows.add(new Row("addAllToSet", List.of(), (w, e, q, c, cb) -> w.pushPullAll(UpdateTypes.ADD_TO_SET, q, "tags", List.of("a", "y"), false, false, cb),
                         d -> assertEquals(4, ((List<?>) d.get("tags")).size())));
        // the filter is on the LastChange field: every element has to arrive although the first write changes it
        rows.add(new Row("pushAll filtered by LastChange", List.of(), (w, e, q, c, cb) -> w.pushPullAll(UpdateTypes.PUSH, q.f("changedLong").eq(SENTINEL), "tags",
                         List.of("x", "y", "z"), false, false, cb), d -> assertEquals(6, ((List<?>) d.get("tags")).size())));
        rows.add(new Row("unset entity", List.of(), (w, e, q, c, cb) -> w.unset(e, c, "name", cb), d -> assertFalse(d.containsKey("name"))));
        rows.add(new Row("unset query field", List.of(), (w, e, q, c, cb) -> w.unset(q, "name", false, cb), d -> assertFalse(d.containsKey("name"))));
        rows.add(new Row("unset query fields", List.of(), (w, e, q, c, cb) -> w.unset(q, cb, false, "name", "counter"), d -> assertFalse(d.containsKey("name"))));
        // another operator on a LastChange field: the caller wins
        rows.add(new Row("inc query on LastChange", List.of("changed_long"), (w, e, q, c, cb) -> w.inc(q, "changedLong", 5, false, false, cb),
                         d -> assertEquals(SENTINEL + 5, num(d, "changed_long"))));
        rows.add(new Row("inc query map on renamed LastChange", List.of("chg_renamed"), (w, e, q, c, cb) -> w.inc(q, Map.of("changedRenamed", 5), false, false, cb),
                         d -> assertEquals(SENTINEL + 5, num(d, "chg_renamed"))));
        rows.add(new Row("inc entity on LastChange", List.of("changed_long"), (w, e, q, c, cb) -> w.inc(e, c, "changedLong", 5, cb),
                         d -> assertEquals(SENTINEL + 5, num(d, "changed_long"))));
        rows.add(new Row("unset query on LastChange", List.of("changed_date"), (w, e, q, c, cb) -> w.unset(q, "changedDate", false, cb),
                         d -> assertFalse(d.containsKey("changed_date"))));
        rows.add(new Row("unset entity on LastChange", List.of("changed_date"), (w, e, q, c, cb) -> w.unset(e, c, "changedDate", cb),
                         d -> assertFalse(d.containsKey("changed_date"))));
        // explicit values win
        rows.add(new Row("set by java name", List.of("changed_long"), (w, e, q, c, cb) -> w.set(q, Map.of("changedLong", 42L), false, false, cb),
                         d -> assertEquals(42L, num(d, "changed_long"))));
        rows.add(new Row("set renamed by java name", List.of("chg_renamed"), (w, e, q, c, cb) -> w.set(q, Map.of("changedRenamed", 43L), false, false, cb),
                         d -> assertEquals(43L, num(d, "chg_renamed"))));
        rows.add(new Row("set renamed by stored name", List.of("chg_renamed"), (w, e, q, c, cb) -> w.set(q, Map.of("chg_renamed", 44L), false, false, cb),
                         d -> assertEquals(44L, num(d, "chg_renamed"))));
        return rows;
    }

    private static long num(Map<String, Object> doc, String key) {
        return ((Number) doc.get(key)).longValue();
    }

    private static List<String> writerNames() {
        return List.of("direct", "buffered");
    }

    private static MorphiumWriter writer(Morphium m, String name) {
        return name.equals("direct") ? m.getConfig().writerSettings().getWriter() : m.getConfig().writerSettings().getBufferedWriter();
    }

    private static Stamped sentinel() {
        Stamped e = new Stamped();
        e.id = "id" + IDS.incrementAndGet();
        e.name = "n";
        e.tags = new ArrayList<>(List.of("a", "b", "c"));
        e.changedLong = SENTINEL;
        e.changedDate = new Date(SENTINEL);
        e.changedLdt = LocalDateTime.of(2000, 1, 1, 0, 0);
        e.changedInstant = Instant.ofEpochMilli(SENTINEL);
        e.changedStr = "sentinel";
        e.changedRenamed = SENTINEL;
        return e;
    }

    private static Stamped insertSentinel(Morphium m, String coll) {
        Stamped e = sentinel();
        m.disableAutoValuesForThread();

        try {
            m.getConfig().writerSettings().getWriter().insert(e, coll, null);
        } finally {
            m.enableAutoValuesForThread();
        }

        return e;
    }

    private static Query<Stamped> query(Morphium m, String coll, String id) {
        Query<Stamped> q = m.createQueryFor(Stamped.class).f("id").eq(id);
        q.setCollectionName(coll);
        return q;
    }

    private static Map<String, Object> raw(Morphium m, String coll, String id) throws Exception {
        List<Map<String, Object>> docs = query(m, coll, id).asMapList();
        assertEquals(1, docs.size(), "document " + id);
        return docs.get(0);
    }

    private static String collectionOf(Morphium m) {
        return m.getMapper().getCollectionName(Stamped.class);
    }

    /** runs the operation and waits until it is written: the direct writer through a callback (the task runs on another thread), the buffered one through a flush */
    private static void runAndWait(Morphium m, String writerName, Row row, Stamped e, String coll) throws Exception {
        MorphiumWriter w = writer(m, writerName);
        Waiter cb = new Waiter();
        row.op().run(w, e, query(m, coll, e.id), coll, cb);

        if (writerName.equals("buffered")) {
            w.flush();
            TestUtils.waitForConditionToBecomeTrue(10000, "buffer not empty", () -> w.writeBufferCount() == 0);
        }

        assertTrue(cb.latch.await(10, TimeUnit.SECONDS), "no callback");
        assertNull(cb.error.get());
    }

    /** the stored form of each LastChange field as store() writes it */
    private static Map<String, Object> storedByStore(Morphium m) throws Exception {
        Stamped e = new Stamped();
        e.id = "ref" + IDS.incrementAndGet();
        m.getConfig().writerSettings().getWriter().store(e, collectionOf(m), null);
        return raw(m, collectionOf(m), e.id);
    }

    private static void assertStamped(Map<String, Object> reference, Map<String, Object> doc, String field) {
        Object value = doc.get(field);
        assertNotNull(value, field);
        assertNotNull(reference.get(field), "store() writes " + field);
        assertEquals(reference.get(field).getClass(), value.getClass(), "stored type of " + field);

        switch (field) {
            case "changed_long", "chg_renamed" -> assertTrue(((Number) value).longValue() > SENTINEL, field + " not set: " + value);
            case "changed_str" -> assertTrue(((String) value).startsWith("at "), field + " not formatted: " + value);
            case "changed_date" -> assertTrue(((Date) value).getTime() > SENTINEL, field + " not set: " + value);
            default -> {
                // LocalDateTime and Instant: the type and the changed value are checked
            }
        }
    }

    private void verifyRows(Morphium m) throws Exception {
        Map<String, Object> reference = storedByStore(m);
        String coll = collectionOf(m);
        List<Executable> results = new ArrayList<>();

        for (String writerName : writerNames()) {
            for (Row row : rows()) {
                String label = writerName + ": " + row.name();

                try {
                    Stamped e = insertSentinel(m, coll);
                    Map<String, Object> before = raw(m, coll, e.id);
                    runAndWait(m, writerName, row, e, coll);
                    Map<String, Object> doc = raw(m, coll, e.id);
                    row.check().check(doc);

                    for (String field : LAST_CHANGE) {
                        if (row.named().contains(field)) {
                            continue;
                        }

                        assertNotEquals(before.get(field), doc.get(field), field + " unchanged");
                        assertStamped(reference, doc, field);
                    }

                    // the entity can be loaded again
                    if (!row.name().startsWith("unset") || row.named().isEmpty()) {
                        assertNotNull(query(m, coll, e.id).get());
                    }
                } catch (Throwable t) {
                    results.add(() -> {
                        throw new AssertionError(label + " -> " + t, t);
                    });
                }
            }
        }

        assertAll(results);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyUpdateMethodSetsLastChange(Morphium m) throws Exception {
        try (m) {
            verifyRows(m);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void storedFormFollowsBsonDateSetting(Morphium m) throws Exception {
        try (m) {
            m.getConfig().objectMappingSettings().setUseBsonDateForJavaTime(true);
            verifyRows(m);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void updateUsingFieldsSetsTheEntityToTheWrittenValue(Morphium m) throws Exception {
        try (m) {
            String coll = collectionOf(m);

            for (String writerName : writerNames()) {
                Stamped e = insertSentinel(m, coll);
                runAndWait(m, writerName, rows().get(0), e, coll);
                Map<String, Object> doc = raw(m, coll, e.id);
                assertEquals(num(doc, "changed_long"), e.changedLong, writerName);
                assertEquals(num(doc, "chg_renamed"), e.changedRenamed, writerName);
                assertEquals(doc.get("changed_str"), e.changedStr, writerName);
                assertEquals(doc.get("changed_date"), e.changedDate, writerName);
                assertEquals(m.getMapper().marshallUpdateValue(e.changedLdt), doc.get("changed_ldt"), writerName);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void autoValuesOffForTheThreadLeavesLastChangeAlone(Morphium m) throws Exception {
        try (m) {
            String coll = collectionOf(m);
            List<Executable> results = new ArrayList<>();

            for (String writerName : writerNames()) {
                for (Row row : rows()) {
                    if (!row.named().isEmpty() || row.name().startsWith("updateUsingFields with")) {
                        continue;
                    }

                    Stamped e = insertSentinel(m, coll);
                    Map<String, Object> before = raw(m, coll, e.id);
                    m.disableAutoValuesForThread();

                    try {
                        runAndWait(m, writerName, row, e, coll);
                        Map<String, Object> doc = raw(m, coll, e.id);

                        for (String field : LAST_CHANGE) {
                            results.add(() -> assertEquals(before.get(field), doc.get(field), writerName + ": " + row.name() + ": " + field));
                        }
                    } catch (Throwable t) {
                        results.add(() -> {
                            throw new AssertionError(writerName + ": " + row.name() + " -> " + t, t);
                        });
                    } finally {
                        m.enableAutoValuesForThread();
                    }
                }
            }

            assertAll(results);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void autoValuesOffWritesTheEntityValue(Morphium m) throws Exception {
        try (m) {
            String coll = collectionOf(m);

            for (String writerName : writerNames()) {
                Stamped e = insertSentinel(m, coll);
                e.changedLong = 77;
                m.disableAutoValuesForThread();

                try {
                    runAndWait(m, writerName, new Row("uuf", List.of(), (w, en, q, c, cb) -> w.updateUsingFields(en, c, cb, "changed_long"), d -> { }), e, coll);
                } finally {
                    m.enableAutoValuesForThread();
                }

                assertEquals(77L, num(raw(m, coll, e.id), "changed_long"), writerName);
                assertEquals(77L, e.changedLong, writerName);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void setOnAnEntityHonoursTheCollection(Morphium m) throws Exception {
        try (m) {
            String other = "stamped_other";

            for (String writerName : writerNames()) {
                Stamped e = insertSentinel(m, other);
                m.disableAutoValuesForThread();

                try {
                    m.getConfig().writerSettings().getWriter().insert(e, collectionOf(m), null);
                } finally {
                    m.enableAutoValuesForThread();
                }

                runAndWait(m, writerName, new Row("set", List.of(), (w, en, q, c, cb) -> w.set(en, c, Map.of("name", "x"), false, cb), d -> { }), e, other);
                assertEquals("x", raw(m, other, e.id).get("name"), writerName);
                assertEquals("n", raw(m, collectionOf(m), e.id).get("name"), writerName + ": default collection untouched");
            }
        }
    }
}
