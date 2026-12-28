package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Collation;
import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.MorphiumStorageListener;
import de.caluga.morphium.MorphiumStorageListener.UpdateTypes;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Embedded;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.Property;
import de.caluga.morphium.annotations.caching.NoCache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.bulk.MorphiumBulkContext;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * #590: the buffered writer writes what the direct writer writes, only later. Every case runs the same call with both writers on separate collections and compares the
 * documents. Both writers are called directly, and every buffered call proves that it was buffered: {@code Morphium} itself never hands a write to the buffered writer on
 * the InMemoryDriver.
 */
@Tag("core")
public class BufferedWriterParityTest extends MultiDriverTestBase {

    private static final AtomicInteger NUMBER = new AtomicInteger();

    @Embedded
    public static class Inner {
        @Property(fieldName = "my_value")
        public int myValue;
        public List<Integer> myList = new ArrayList<>();
    }

    @Entity
    @NoCache
    @CreationTime
    @WriteBuffer(size = 100, timeout = 600000)
    public static class Buf {
        @Id
        public String id;
        public String name;
        public int counter;
        public List<Integer> nums;
        public List<String> tags;
        public Inner inner;
        public Date stamp;
        @CreationTime
        public Date created;
    }

    /** an operation on a writer; the query is on the collection of the writer */
    private interface Op {
        void run(MorphiumWriter w, Query<Buf> q) throws Exception;
    }

    private static Buf doc(String id, String name, int counter) {
        Buf b = new Buf();
        b.id = id;
        b.name = name;
        b.counter = counter;
        b.nums = new ArrayList<>(List.of(1, 20, 3));
        b.tags = new ArrayList<>(List.of("a"));
        b.inner = new Inner();
        b.inner.myValue = 5;
        b.inner.myList = new ArrayList<>(List.of(1, 2));
        return b;
    }

    private static List<Buf> fixture() {
        return List.of(doc("1", "abc", 1), doc("2", "ABC", 2), doc("3", "other", 3));
    }

    private static String newCollection(Morphium m) {
        return "bwparity_" + NUMBER.incrementAndGet();
    }

    private static Query<Buf> query(Morphium m, String coll) {
        Query<Buf> q = m.createQueryFor(Buf.class);
        q.setCollectionName(coll);
        return q;
    }

    private static String insert(Morphium m, List<Buf> docs) {
        String coll = newCollection(m);
        m.disableAutoValuesForThread();

        try {
            for (Buf b : docs) {
                m.getConfig().writerSettings().getWriter().insert(b, coll, null);
            }
        } finally {
            m.enableAutoValuesForThread();
        }

        return coll;
    }

    private static Map<String, Map<String, Object>> read(Morphium m, String coll) throws Exception {
        Map<String, Map<String, Object>> ret = new LinkedHashMap<>();

        for (Map<String, Object> d : query(m, coll).sort("_id").asMapList()) {
            ret.put(String.valueOf(d.get("_id")), d);
        }

        return ret;
    }

    private static void direct(Morphium m, String coll, Op op) throws Exception {
        op.run(m.getConfig().writerSettings().getWriter(), query(m, coll));
    }

    /** runs the operation with the buffered writer, proves that nothing is written before the flush, changes what the caller may change, flushes */
    private static void buffered(Morphium m, String coll, Op op, Runnable afterCall) throws Exception {
        MorphiumWriter w = m.getConfig().writerSettings().getBufferedWriter();
        Map<String, Map<String, Object>> before = read(m, coll);
        int count = w.writeBufferCount();
        op.run(w, query(m, coll));
        assertEquals(count + 1, w.writeBufferCount(), "the write was not buffered");
        assertEquals(before, read(m, coll), "written before the flush");
        afterCall.run();
        flush(w);
    }

    private static void flush(MorphiumWriter w) throws Exception {
        w.flush();
        TestUtils.waitForConditionToBecomeTrue(10000, "buffer not empty", () -> w.writeBufferCount() == 0);
    }

    /** both writers, same call, same documents afterwards */
    private Map<String, Map<String, Object>> assertParity(Morphium m, List<Buf> docs, Op op) throws Exception {
        String d = insert(m, docs);
        String b = insert(m, docs);
        direct(m, d, op);
        buffered(m, b, op, () -> {
        });
        Map<String, Map<String, Object>> expected = read(m, d);
        assertEquals(expected, read(m, b));
        return expected;
    }

    private static Collation caseInsensitive() {
        return new Collation().locale("en").strength(Collation.Strength.SECONDARY);
    }

    private static int num(Map<String, Object> doc, String key) {
        return ((Number) doc.get(key)).intValue();
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void collationOfAnUpdate(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.set(q.f("name").eq("aBc").setCollation(caseInsensitive()), Map.of("counter", 7), false, true, null));
            assertEquals(7, num(docs.get("1"), "counter"));
            assertEquals(7, num(docs.get("2"), "counter"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void collationOfADelete(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.remove(q.f("name").eq("aBc").setCollation(caseInsensitive()), true, null));
            assertEquals(1, docs.size());
        }
    }

    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void arrayFilters(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.set(q.f("id").eq("1").setArrayFilters(Map.of("big", Map.of("$gte", 10))),
                                    Map.of("nums.$[big]", 0), false, false, null));
            assertEquals(List.of(1, 0, 3), docs.get("1").get("nums"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortOfASingleInc(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.inc(q.sort("-counter"), "counter", 100, false, false, null));
            assertEquals(103, num(docs.get("3"), "counter"));
            docs = assertParity(m, fixture(), (w, q) -> w.inc(q.sort("-counter"), Map.of("counter", 100), false, false, null));
            assertEquals(103, num(docs.get("3"), "counter"));
        }
    }

    /** multiple with limit 1 is the single write, including the upsert; the direct writer is not consistent here, so the documents are checked, not compared */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitOneIsASingleWrite(Morphium m) throws Exception {
        try (m) {
            Map<String, Op> ops = new LinkedHashMap<>();
            ops.put("set", (w, q) -> w.set(q.f("counter").lt(10).limit(1), Map.of("name", "x"), false, true, null));
            ops.put("inc", (w, q) -> w.inc(q.f("counter").lt(10).limit(1), "counter", 100, false, true, null));
            ops.put("incMap", (w, q) -> w.inc(q.f("counter").lt(10).limit(1), Map.of("counter", 100), false, true, null));
            ops.put("pushPull", (w, q) -> w.pushPull(UpdateTypes.PUSH, q.f("counter").lt(10).limit(1), "tags", "x", false, true, null));
            ops.put("pushPullAll", (w, q) -> w.pushPullAll(UpdateTypes.PUSH, q.f("counter").lt(10).limit(1), "tags", List.of("x", "y"), false, true, null));
            ops.put("unset", (w, q) -> w.unset(q.f("counter").lt(10).limit(1), "name", true, null));
            ops.put("unsetFields", (w, q) -> w.unset(q.f("counter").lt(10).limit(1), null, true, "name", "counter"));

            for (var e : ops.entrySet()) {
                String coll = insert(m, fixture());
                var before = read(m, coll);
                buffered(m, coll, e.getValue(), () -> {
                });
                var after = read(m, coll);
                long changed = before.keySet().stream().filter(k -> !before.get(k).equals(after.get(k))).count();
                assertEquals(1, changed, e.getKey());
            }

            String coll = insert(m, fixture());
            buffered(m, coll, (w, q) -> w.remove(q.f("counter").lt(10).limit(1), true, null), () -> {
            });
            assertEquals(2, read(m, coll).size());

            buffered(m, coll, (w, q) -> w.inc(q.f("name").eq("new").limit(1), "counter", 3, true, true, null), () -> {
            });
            assertEquals(3, read(m, coll).size(), "upsert with limit 1");
            buffered(m, coll, (w, q) -> w.set(q.f("name").eq("new2").limit(1), Map.of("counter", 4), true, true, null), () -> {
            });
            assertEquals(4, read(m, coll).size(), "upsert with limit 1");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitAboveOneIsRefusedOnTheCallingThread(Morphium m) throws Exception {
        try (m) {
            Map<String, Op> ops = new LinkedHashMap<>();
            ops.put("set", (w, q) -> w.set(q.limit(2), Map.of("name", "x"), false, true, null));
            ops.put("inc", (w, q) -> w.inc(q.limit(2), "counter", 1, false, true, null));
            ops.put("inc ", (w, q) -> w.inc(q.limit(2), Map.of("counter", 1), false, true, null));
            ops.put("pushPull", (w, q) -> w.pushPull(UpdateTypes.PUSH, q.limit(2), "tags", "x", false, true, null));
            ops.put("pushPullAll", (w, q) -> w.pushPullAll(UpdateTypes.PUSH, q.limit(2), "tags", List.of("x"), false, true, null));
            ops.put("unset", (w, q) -> w.unset(q.limit(2), "name", true, null));
            ops.put("unset ", (w, q) -> w.unset(q.limit(2), null, true, "name"));
            ops.put("remove", (w, q) -> w.remove(q.limit(2), true, null));
            ops.put("remove ", (w, q) -> w.remove(q.limit(2), null));
            String coll = insert(m, fixture());
            MorphiumWriter w = m.getConfig().writerSettings().getBufferedWriter();
            var before = read(m, coll);

            for (var e : ops.entrySet()) {
                int count = w.writeBufferCount();
                IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> e.getValue().run(w, query(m, coll)), e.getKey());
                assertTrue(ex.getMessage().contains(e.getKey().trim()), ex.getMessage());
                assertTrue(ex.getMessage().contains("limit"), ex.getMessage());
                assertEquals(count, w.writeBufferCount(), "queued: " + e.getKey());
            }

            flush(w);
            assertEquals(before, read(m, coll));
        }
    }

    /** guard: a limit without multiple means nothing, as with the direct writer */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void limitWithoutMultipleIsIgnored(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.inc(q.f("id").eq("1").limit(2), "counter", 100, false, false, null));
            assertEquals(101, num(docs.get("1"), "counter"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void creationTimeOnUpsert(Morphium m) throws Exception {
        try (m) {
            Map<String, Op> ops = new LinkedHashMap<>();
            ops.put("set", (w, q) -> w.set(q.f("id").eq("9"), Map.of("counter", 1), true, false, null));
            ops.put("push", (w, q) -> w.pushPull(UpdateTypes.PUSH, q.f("id").eq("9"), "tags", "x", true, false, null));
            ops.put("pushAll", (w, q) -> w.pushPullAll(UpdateTypes.PUSH, q.f("id").eq("9"), "tags", List.of("x"), true, false, null));

            for (var e : ops.entrySet()) {
                // the insert: both set the creation time, the values differ in the time only
                String d = insert(m, fixture());
                String b = insert(m, fixture());
                direct(m, d, e.getValue());
                buffered(m, b, e.getValue(), () -> {
                });
                var expected = read(m, d).get("9");
                var actual = read(m, b).get("9");
                assertNotNull(expected.remove("created"), e.getKey() + " direct");
                assertNotNull(actual.remove("created"), e.getKey() + " buffered");
                assertEquals(expected, actual, e.getKey());
                // the match: the creation time is not touched
                Map<String, Object> first = read(m, b).get("9");
                buffered(m, b, e.getValue(), () -> {
                });
                assertEquals(first.get("created"), read(m, b).get("9").get("created"), e.getKey());
            }
        }
    }

    /** an operator on the creation time field wins, two operators on one path would be a conflict */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void creationTimeNamedByTheUpdate(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.set(q.f("id").eq("9"), Map.of("created", new Date(1000)), true, false, null));
            assertEquals(new Date(1000), docs.get("9").get("created"));
            String coll = insert(m, fixture());
            buffered(m, coll, (w, q) -> w.set(q.f("id").eq("9"), Map.of("$min", Map.of("created", new Date(2000))), true, false, null), () -> {
            });
            assertEquals(new Date(2000), read(m, coll).get("9").get("created"));
            buffered(m, coll, (w, q) -> w.set(q.f("id").eq("8"), Map.of("$currentDate", Map.of("created", true)), true, false, null), () -> {
            });
            assertNotNull(read(m, coll).get("8").get("created"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void operatorInsideSet(Morphium m) throws Exception {
        try (m) {
            Op op = (w, q) -> w.set(q.f("id").eq("1"), Map.of("$currentDate", Map.of("stamp", true), "$set", Map.of("name", "n"), "counter", 9), false, false, null);
            String d = insert(m, fixture());
            String b = insert(m, fixture());
            direct(m, d, op);
            buffered(m, b, op, () -> {
            });
            var expected = read(m, d).get("1");
            var actual = read(m, b).get("1");
            assertNotNull(expected.remove("stamp"));
            assertNotNull(actual.remove("stamp"));
            assertEquals(expected, actual);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void dottedJavaPathInInc(Morphium m) throws Exception {
        try (m) {
            var docs = assertParity(m, fixture(), (w, q) -> w.inc(q.f("id").eq("1"), "inner.myValue", 1, false, false, null));
            assertEquals(6, num((Map<String, Object>) docs.get("1").get("inner"), "my_value"));
            assertParity(m, fixture(), (w, q) -> w.inc(q.f("id").eq("1"), Map.of("inner.myValue", 1), false, false, null));
            // the direct writer refuses a dotted path for an entity, so the document is checked
            String coll = insert(m, fixture());
            buffered(m, coll, (w, q) -> w.inc(doc("1", "", 0), q.getCollectionName(), "inner.myValue", 1, null), () -> {
            });
            assertEquals(6, num((Map<String, Object>) read(m, coll).get("1").get("inner"), "my_value"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void dottedJavaPathInUnsetAndPop(Morphium m) throws Exception {
        try (m) {
            assertParity(m, fixture(), (w, q) -> w.unset(q.f("id").eq("1"), "inner.myValue", false, null));
            assertParity(m, fixture(), (w, q) -> w.unset(q.f("id").eq("1"), null, false, "inner.myValue"));
            String coll = insert(m, fixture());
            buffered(m, coll, (w, q) -> w.unset(doc("1", "", 0), q.getCollectionName(), "inner.myValue", null), () -> {
            });
            assertFalse(((Map<?, ?>) read(m, coll).get("1").get("inner")).containsKey("my_value"));
            coll = insert(m, fixture());
            buffered(m, coll, (w, q) -> w.pop(doc("1", "", 0), q.getCollectionName(), "inner.myList", false, null), () -> {
            });
            assertEquals(1, ((List<?>) ((Map<?, ?>) read(m, coll).get("1").get("inner")).get("my_list")).size());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void emptyListCreatesTheField(Morphium m) throws Exception {
        try (m) {
            for (UpdateTypes type : List.of(UpdateTypes.PUSH, UpdateTypes.ADD_TO_SET)) {
                String d = insert(m, fixture());
                String b = insert(m, fixture());
                m.getConfig().writerSettings().getWriter().unset(query(m, d).f("id").eq("1"), "tags", false, null);
                m.getConfig().writerSettings().getWriter().unset(query(m, b).f("id").eq("1"), "tags", false, null);
                Op op = (w, q) -> w.pushPullAll(type, q.f("id").eq("1"), "tags", List.of(), false, false, null);
                direct(m, d, op);
                buffered(m, b, op, () -> {
                });
                assertEquals(List.of(), read(m, d).get("1").get("tags"), type.name());
                assertEquals(read(m, d), read(m, b), type.name());
            }
        }
    }

    /** the elements of a pushAll with upsert and without multiple go into one document */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void pushAllUpsertsOneDocument(Morphium m) throws Exception {
        try (m) {
            Op op = (w, q) -> w.pushPullAll(UpdateTypes.ADD_TO_SET, q.f("id").eq("9"), "tags", List.of("x", "y"), true, false, null);
            String d = insert(m, fixture());
            String b = insert(m, fixture());
            direct(m, d, op);
            buffered(m, b, op, () -> {
            });
            var expected = read(m, d);
            var actual = read(m, b);
            assertNotNull(expected.get("9").remove("created"));
            assertNotNull(actual.get("9").remove("created"));
            assertEquals(expected, actual);
            assertEquals(List.of("x", "y"), actual.get("9").get("tags"));
        }
    }

    /** guard: upsert with a filter that has two conditions, the filter is simplified for the upsert as the direct writer does */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void upsertWithTwoConditions(Morphium m) throws Exception {
        try (m) {
            Op op = (w, q) -> w.inc(q.f("name").eq("zz").f("counter").eq(50), "counter", 2, true, false, null);
            String d = insert(m, fixture());
            String b = insert(m, fixture());
            direct(m, d, op);
            buffered(m, b, op, () -> {
            });
            var expected = new ArrayList<>(read(m, d).values());
            var actual = new ArrayList<>(read(m, b).values());
            expected.forEach(x -> x.remove("_id"));
            actual.forEach(x -> x.remove("_id"));
            assertEquals(4, actual.size());
            assertTrue(actual.containsAll(expected), expected + " / " + actual);
        }
    }

    /** filter, sort, array filters, values and field names are those of the moment of the call */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void changesAfterTheCallAreNotSeen(Morphium m) throws Exception {
        try (m) {
            AtomicReference<Query<Buf>> used = new AtomicReference<>();
            Map<String, Number> incs = new LinkedHashMap<>(Map.of("counter", 10));
            List<Object> names = new ArrayList<>(List.of("abc"));
            Map<String, Object> filter = new LinkedHashMap<>(Map.of("$gte", 10));
            String[] fields = {"name"};
            String coll = insert(m, fixture());
            buffered(m, coll, (w, q) -> {
                used.set(q.f("name").in(names));
                w.inc(used.get(), incs, false, true, null);
            }, () -> {
                used.get().f("counter").eq(1000);
                names.set(0, "other");
                incs.put("counter", 1000);
            });
            assertEquals(11, num(read(m, coll).get("1"), "counter"));
            assertEquals(3, num(read(m, coll).get("3"), "counter"));

            buffered(m, coll, (w, q) -> {
                used.set(q.f("id").eq("1").setArrayFilters(Map.of("big", filter)));
                w.set(used.get(), Map.of("nums.$[big]", 0), false, false, null);
            }, () -> filter.put("$gte", 0));
            assertEquals(List.of(1, 0, 3), read(m, coll).get("1").get("nums"));

            buffered(m, coll, (w, q) -> w.unset(q.f("id").eq("1"), null, false, fields), () -> fields[0] = "counter");
            assertFalse(read(m, coll).get("1").containsKey("name"));
            assertTrue(read(m, coll).get("1").containsKey("counter"));

            buffered(m, coll, (w, q) -> {
                used.set(q.f("id").eq("2"));
                w.remove(used.get(), true, null);
            }, () -> used.get().f("counter").eq(1000));
            assertNull(read(m, coll).get("2"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void preRemoveListenerNarrowsTheQuery(Morphium m) throws Exception {
        try (m) {
            AtomicInteger calls = new AtomicInteger();
            MorphiumStorageListener<Object> listener = new MorphiumStorageAdapterImpl() {
                @SuppressWarnings({"rawtypes", "unchecked"})
                @Override
                public void preRemove(Morphium morphium, Query q) {
                    calls.incrementAndGet();
                    q.f("counter").eq(1);
                }
            };
            m.addListener(listener);

            try {
                for (boolean multiple : new boolean[] {true, false}) {
                    String coll = insert(m, fixture());
                    calls.set(0);
                    buffered(m, coll, (w, q) -> {
                        if (multiple) {
                            w.remove(q, null);
                        } else {
                            w.remove(q, false, null);
                        }

                        assertEquals(1, calls.get(), "the pre event is fired on the calling thread");
                    }, () -> {
                    });
                    assertEquals(List.of("2", "3"), new ArrayList<>(read(m, coll).keySet()));
                }
            } finally {
                m.removeListener(listener);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void preRemoveVetoReachesTheCaller(Morphium m) throws Exception {
        try (m) {
            MorphiumStorageListener<Object> listener = new MorphiumStorageAdapterImpl() {
                @SuppressWarnings("rawtypes")
                @Override
                public void preRemove(Morphium morphium, Query q) {
                    throw new MorphiumAccessVetoException("no");
                }
            };
            String coll = insert(m, fixture());
            MorphiumWriter w = m.getConfig().writerSettings().getBufferedWriter();
            m.addListener(listener);

            try {
                assertThrows(MorphiumAccessVetoException.class, () -> w.remove(query(m, coll), null));
                assertEquals(0, w.writeBufferCount());
            } finally {
                m.removeListener(listener);
            }

            flush(w);
            assertEquals(3, read(m, coll).size());
        }
    }

    /** the bulk context hands collation and array filters of its queries on */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void bulkContextUsesCollationAndArrayFilters(Morphium m) throws Exception {
        try (m) {
            String coll = insert(m, fixture());
            MorphiumBulkContext<Buf> ctx = m.createBulkRequestContext(coll, true);
            ctx.addSetRequest(query(m, coll).f("name").eq("aBc").setCollation(caseInsensitive()), "counter", 7, false, true);
            ctx.addCustomUpdateRequest(query(m, coll).f("name").eq("OTHER").setCollation(caseInsensitive()), Map.of("$inc", Map.of("counter", 100)), false, false);
            ctx.addSetRequest(query(m, coll).f("id").eq("1").setArrayFilters(Map.of("big", Map.of("$gte", 10))), "nums.$[big]", 0, false, false);
            ctx.runBulk();
            var docs = read(m, coll);
            assertEquals(7, num(docs.get("2"), "counter"));
            assertEquals(103, num(docs.get("3"), "counter"));
            assertEquals(List.of(1, 0, 3), docs.get("1").get("nums"));
            ctx = m.createBulkRequestContext(coll, true);
            ctx.addDeleteRequest(query(m, coll).f("name").eq("aBc").setCollation(caseInsensitive()), true);
            ctx.runBulk();
            assertEquals(1, read(m, coll).size());
        }
    }

    /** the sort of an update statement is honoured, also by the command path of the InMemoryDriver (PoppyDB goes through it) */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortOfAnUpdateStatement(Morphium m) throws Exception {
        try (m) {
            String coll = insert(m, fixture());
            update(m, coll, Doc.of("q", Doc.of(), "u", Doc.of("$inc", Doc.of("counter", 100)), "multi", false, "sort", Doc.of("counter", -1)));
            assertEquals(103, num(read(m, coll).get("3"), "counter"));
        }
    }

    /** guard on MongoDB: sort and multi are refused; the command fails at that statement, also for an empty sort, earlier statements have run */
    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void sortWithMultiIsRefused(Morphium m) throws Exception {
        try (m) {
            for (Map<String, Object> sort : List.of(Doc.of("counter", -1), Doc.of())) {
                String coll = insert(m, fixture());
                MorphiumDriverException ex = assertThrows(MorphiumDriverException.class,
                        () -> update(m, coll, Doc.of("q", Doc.of("_id", "1"), "u", Doc.of("$inc", Doc.of("counter", 100)), "multi", false),
                                     Doc.of("q", Doc.of(), "u", Doc.of("$inc", Doc.of("counter", 1000)), "multi", true, "sort", sort),
                                     Doc.of("q", Doc.of("_id", "3"), "u", Doc.of("$inc", Doc.of("counter", 100)), "multi", false)));
                assertEquals(9, ((Number) ex.getMongoCode()).intValue(), ex.getMessage());
                assertTrue(ex.getMessage().contains("Cannot specify sort with multi=true"), ex.getMessage());
                var docs = read(m, coll);
                assertEquals(101, num(docs.get("1"), "counter"));
                assertEquals(2, num(docs.get("2"), "counter"));
                assertEquals(3, num(docs.get("3"), "counter"));
            }
        }
    }

    @SafeVarargs
    private static void update(Morphium m, String coll, Map<String, Object>... statements) throws Exception {
        UpdateMongoCommand cmd = new UpdateMongoCommand(m.getDriver().getPrimaryConnection(null));

        try {
            cmd.setDb(m.getDatabase()).setColl(coll);
            cmd.setUpdates(new ArrayList<>(List.of(statements)));
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static class MorphiumStorageAdapterImpl extends de.caluga.morphium.MorphiumStorageAdapter<Object> {
    }
}
