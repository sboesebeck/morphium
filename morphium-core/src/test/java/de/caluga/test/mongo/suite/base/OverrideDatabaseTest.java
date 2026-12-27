package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumAccessVetoException;
import de.caluga.morphium.MorphiumException;
import de.caluga.morphium.MorphiumStorageListener.UpdateTypes;
import de.caluga.morphium.annotations.Capped;
import de.caluga.morphium.annotations.CreationTime;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.annotations.caching.Cache;
import de.caluga.morphium.annotations.caching.WriteBuffer;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.bulk.MorphiumBulkContext;
import de.caluga.morphium.config.CollectionCheckSettings.CappedCheck;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.DropDatabaseMongoCommand;
import de.caluga.morphium.driver.commands.ExplainCommand.ExplainVerbosity;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.StoreMongoCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.writer.BufferedMorphiumWriterImpl;
import de.caluga.morphium.writer.MorphiumWriter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/** #580: a query with {@code overrideDB} reads and writes that database, in every operation. */
@Tag("core")
public class OverrideDatabaseTest extends MultiDriverTestBase {

    @Entity
    public static class OvDoc {
        @Id
        public String id;
        public String name;
        public int counter;
        public List<String> tags = new ArrayList<>();
    }

    @Entity
    @Cache
    public static class OvCached {
        @Id
        public String id;
        public String name;
    }

    @Entity
    @WriteBuffer(size = 100, timeout = 100)
    public static class OvBuffered {
        @Id
        public String id;
        public String name;
        public int counter;
        public List<String> tags = new ArrayList<>();
    }

    @Entity
    @Capped(maxSize = 100000, maxEntries = 100)
    public static class OvCapped {
        @Id
        public String id;
        public String name;
    }

    @Entity
    public static class OvCreated {
        @Id
        public String id;
        public String name;
        @CreationTime
        public long created;
    }

    private interface Row {
        void run(Morphium m, String other) throws Exception;
    }

    private static String db(Morphium m) {
        return m.getConfig().connectionSettings().getDatabase();
    }

    private static String coll(Morphium m, Class<?> cls) {
        return m.getMapper().getCollectionName(cls);
    }

    private static <T> Query<T> other(Morphium m, Class<T> cls, String db) {
        Query<T> q = m.createQueryFor(cls);
        q.overrideDB(db);
        return q;
    }

    @SafeVarargs
    private static void put(Morphium m, String db, Class<?> cls, Map<String, Object>... docs) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);
        StoreMongoCommand cmd = new StoreMongoCommand(con).setDb(db).setColl(coll(m, cls)).setDocuments(new ArrayList<>(List.of(docs)));

        try {
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static List<Map<String, Object>> raw(Morphium m, String db, Class<?> cls) throws Exception {
        FindCommand cmd = new FindCommand(m.getDriver().getPrimaryConnection(null)).setDb(db).setColl(coll(m, cls)).setSort(Map.of("_id", 1));

        try {
            return cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static void drop(Morphium m, String db) throws Exception {
        DropDatabaseMongoCommand cmd = new DropDatabaseMongoCommand(m.getDriver().getPrimaryConnection(null));

        try {
            cmd.setDb(db);
            cmd.execute();
        } finally {
            cmd.releaseConnection();
        }
    }

    private static Map<String, Object> doc(String id, String name) {
        return Doc.of("_id", id, "name", name, "counter", 1, "tags", new ArrayList<>(List.of("t")));
    }

    /** the same collection in both databases: default has a and b, the other has a and c, and names tell them apart */
    private static void seed(Morphium m, String other, Class<?> cls) throws Exception {
        drop(m, other);

        // not clearCollection(): for a @WriteBuffer class it is queued and could run after the documents below are stored
        m.getConfig().writerSettings().getWriter().remove(m.createQueryFor(cls), null);
        put(m, db(m), cls, doc("a", "default"), doc("b", "default"));
        put(m, other, cls, doc("a", "other"), doc("c", "other"), doc("d", "other"));
    }

    private static List<String> ids(List<Map<String, Object>> docs) {
        return docs.stream().map(d -> String.valueOf(d.get("_id"))).sorted().collect(Collectors.toList());
    }

    private static void assertDefaultUnchanged(Morphium m, Class<?> cls) throws Exception {
        List<Map<String, Object>> docs = raw(m, db(m), cls);
        assertEquals(List.of("a", "b"), ids(docs), "default database");

        for (Map<String, Object> d : docs) {
            assertEquals("default", d.get("name"), "default database");
            assertEquals(1, ((Number) d.get("counter")).intValue(), "default database");
            assertEquals(List.of("t"), d.get("tags"), "default database");
        }
    }

    private static Map<String, Object> one(Morphium m, String db, Class<?> cls, String id) throws Exception {
        return raw(m, db, cls).stream().filter(d -> id.equals(String.valueOf(d.get("_id")))).findFirst().orElse(null);
    }

    private static List<String> names(List<OvDoc> lst) {
        return lst.stream().map(d -> d.name).distinct().collect(Collectors.toList());
    }

    private void runRows(Morphium m, Class<?> cls, List<Map.Entry<String, Row>> rows, boolean defaultUnchanged) throws Exception {
        String other = db(m) + "_ovr";
        List<Executable> results = new ArrayList<>();

        try {
            for (Map.Entry<String, Row> row : rows) {
                try {
                    seed(m, other, cls);
                    row.getValue().run(m, other);

                    if (defaultUnchanged) {
                        assertDefaultUnchanged(m, cls);
                    }
                } catch (Throwable t) {
                    results.add(() -> {
                        throw new AssertionError(row.getKey() + " -> " + t, t);
                    });
                }
            }
        } finally {
            drop(m, other);
        }

        assertAll(results);
    }

    private static Map.Entry<String, Row> row(String name, Row r) {
        return Map.entry(name, r);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void readsUseTheOverride(Morphium m) throws Exception {
        try (m) {
            List<Map.Entry<String, Row>> rows = new ArrayList<>();
            rows.add(row("asList", (mo, o) -> assertEquals(List.of("other"), names(other(mo, OvDoc.class, o).asList()))));
            rows.add(row("get", (mo, o) -> assertEquals("other", other(mo, OvDoc.class, o).f("id").eq("a").get().name)));
            rows.add(row("asIterable over several windows", (mo, o) -> {
                List<OvDoc> ret = new ArrayList<>();

                for (OvDoc d : other(mo, OvDoc.class, o).sort("id").asIterable(1)) {
                    ret.add(d);
                }

                assertEquals(List.of("a", "c", "d"), ret.stream().map(d -> d.id).collect(Collectors.toList()));
                assertEquals(List.of("other"), names(ret));
            }));
            rows.add(row("asMapList", (mo, o) -> assertEquals(List.of("a", "c", "d"), ids(other(mo, OvDoc.class, o).asMapList()))));
            rows.add(row("idList", (mo, o) -> assertEquals(3, other(mo, OvDoc.class, o).idList().size())));
            rows.add(row("complexQuery", (mo, o) -> assertEquals(3, other(mo, OvDoc.class, o).complexQuery(Doc.of()).size())));
            rows.add(row("countAll", (mo, o) -> assertEquals(3, other(mo, OvDoc.class, o).countAll())));
            rows.add(row("Query.distinct", (mo, o) -> assertEquals(List.of("other"), other(mo, OvDoc.class, o).distinct("name"))));
            rows.add(row("Morphium.distinct", (mo, o) -> assertEquals(List.of("other"), mo.distinct("name", other(mo, OvDoc.class, o)))));
            rows.add(row("q() keeps the override", (mo, o) -> assertEquals(3, other(mo, OvDoc.class, o).q().asList().size())));
            rows.add(row("clone() keeps the override", (mo, o) -> assertEquals(3, other(mo, OvDoc.class, o).clone().asList().size())));
            rows.add(row("getById", (mo, o) -> assertEquals("other", other(mo, OvDoc.class, o).getById("a").name)));
            runRows(m, OvDoc.class, rows, true);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void tailUsesTheOverride(Morphium m) throws Exception {
        try (m) {
            assumeFalse(m.getDriver() instanceof InMemoryDriver, "no tailable cursor on the InMemoryDriver");
            String other = db(m) + "_tail";

            try {
                CreateCommand cmd = new CreateCommand(m.getDriver().getPrimaryConnection(null));
                cmd.setDb(other).setColl(coll(m, OvDoc.class));
                cmd.setCapped(true).setSize(100000);
                cmd.execute();
                cmd.releaseConnection();
                put(m, other, OvDoc.class, doc("a", "other"));
                AtomicReference<String> seen = new AtomicReference<>();
                AsyncOperationCallback<OvDoc> first = new AsyncOperationCallback<OvDoc>() {
                    @Override
                    public void onOperationSucceeded(AsyncOperationType type, Query<OvDoc> q, long duration, List<OvDoc> result, OvDoc entity, Object... param) {
                        seen.set(entity.name);
                        throw new MorphiumAccessVetoException("enough");
                    }

                    @Override
                    public void onOperationError(AsyncOperationType type, Query<OvDoc> q, long duration, String error, Throwable t, OvDoc entity, Object... param) {
                    }
                };

                try {
                    other(m, OvDoc.class, other).tail(10, 2000, first);
                } catch (MorphiumException e) {
                    // tail() still sends a getMore after the callback ended it, and the reply to its killCursors gets lost (#591, remove this catch with the fix)
                    log.info("tail ended with {}", e.getMessage());
                }

                assertEquals("other", seen.get());
            } finally {
                drop(m, other);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void writesUseTheOverride(Morphium m) throws Exception {
        try (m) {
            List<Map.Entry<String, Row>> rows = new ArrayList<>();
            rows.add(row("delete", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").delete();
                assertEquals(List.of("c", "d"), ids(raw(mo, o, OvDoc.class)));
            }));
            rows.add(row("remove all", (mo, o) -> {
                mo.remove(other(mo, OvDoc.class, o));
                assertEquals(List.of(), ids(raw(mo, o, OvDoc.class)));
            }));
            rows.add(row("remove single", (mo, o) -> {
                mo.getWriterForClass(OvDoc.class).remove(other(mo, OvDoc.class, o), false, null);
                assertEquals(2, raw(mo, o, OvDoc.class).size());
            }));
            rows.add(row("delete with limit", (mo, o) -> {
                // the server takes a limit of 0 or 1 only
                other(mo, OvDoc.class, o).limit(1).delete();
                assertEquals(2, raw(mo, o, OvDoc.class).size());
            }));
            rows.add(row("explainRemove", (mo, o) -> {
                Map<String, Object> explain = mo.getWriterForClass(OvDoc.class).explainRemove(ExplainVerbosity.queryPlanner, other(mo, OvDoc.class, o));
                Object planner = explain.get("queryPlanner");

                if (planner instanceof Map<?, ?> p && p.get("namespace") != null) {
                    assertEquals(o + "." + coll(mo, OvDoc.class), p.get("namespace"));
                }
            }));
            rows.add(row("set", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").set("name", "new");
                assertEquals("new", one(mo, o, OvDoc.class, "a").get("name"));
            }));
            rows.add(row("inc", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").inc("counter", 1);
                assertEquals(2, ((Number) one(mo, o, OvDoc.class, "a").get("counter")).intValue());
            }));
            rows.add(row("inc map", (mo, o) -> {
                mo.getWriterForClass(OvDoc.class).inc(other(mo, OvDoc.class, o).f("id").eq("a"), Map.of("counter", 5), false, false, null);
                assertEquals(6, ((Number) one(mo, o, OvDoc.class, "a").get("counter")).intValue());
            }));
            rows.add(row("unset", (mo, o) -> {
                mo.unsetQ(other(mo, OvDoc.class, o).f("id").eq("a"), "name");
                assertEquals(null, one(mo, o, OvDoc.class, "a").get("name"));
            }));
            rows.add(row("push", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").push("tags", "u");
                assertEquals(List.of("t", "u"), one(mo, o, OvDoc.class, "a").get("tags"));
            }));
            rows.add(row("pull", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").pull("tags", "t");
                assertEquals(List.of(), one(mo, o, OvDoc.class, "a").get("tags"));
            }));
            rows.add(row("addToSet", (mo, o) -> {
                mo.addToSet(other(mo, OvDoc.class, o).f("id").eq("a"), "tags", "u");
                assertEquals(List.of("t", "u"), one(mo, o, OvDoc.class, "a").get("tags"));
            }));
            rows.add(row("pushAll", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").pushAll("tags", List.of("u", "v"));
                assertEquals(List.of("t", "u", "v"), one(mo, o, OvDoc.class, "a").get("tags"));
            }));
            rows.add(row("upsert", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("z").set("name", "new", true, false);
                assertEquals("new", one(mo, o, OvDoc.class, "z").get("name"));
            }));
            rows.add(row("findOneAndDelete", (mo, o) -> {
                assertEquals("other", other(mo, OvDoc.class, o).f("id").eq("a").findOneAndDelete().name);
                assertEquals(List.of("c", "d"), ids(raw(mo, o, OvDoc.class)));
            }));
            rows.add(row("findOneAndUpdate", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").findOneAndUpdate(Map.of("$set", Map.of("name", "new")));
                assertEquals("new", one(mo, o, OvDoc.class, "a").get("name"));
            }));
            rows.add(row("modify", (mo, o) -> {
                other(mo, OvDoc.class, o).f("id").eq("a").modify().set("name", "new").updateOne();
                assertEquals("new", one(mo, o, OvDoc.class, "a").get("name"));
            }));
            runRows(m, OvDoc.class, rows, true);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void upsertsIntoAForeignDatabaseUseItForTheirChecks(Morphium m) throws Exception {
        try (m) {
            String other = db(m) + "_upsert";
            m.getConfig().collectionCheckSettings().setCappedCheck(CappedCheck.CREATE_ON_WRITE_NEW_COL);

            try {
                m.dropCollection(OvCapped.class);
                other(m, OvCapped.class, other).f("id").eq("x").set("name", "new", true, false);
                assertTrue(!m.getDriver().exists(db(m), coll(m, OvCapped.class)), "no collection may be created in the default database");
                assertEquals("new", one(m, other, OvCapped.class, "x").get("name"));

                put(m, other, OvCreated.class, Doc.of("_id", "x", "name", "old", "created", 5L));
                other(m, OvCreated.class, other).f("id").eq("x").set("name", "new", true, false);
                assertEquals(5L, ((Number) one(m, other, OvCreated.class, "x").get("created")).longValue(), "the creation time of an existing document stays");
            } finally {
                drop(m, other);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void foreignQueriesDoNotUseTheReadCache(Morphium m) throws Exception {
        try (m) {
            assumeFalse(m.getDriver() instanceof InMemoryDriver, "the read cache is off on the InMemoryDriver");
            List<Map.Entry<String, Row>> rows = new ArrayList<>();
            rows.add(row("asList default, override, default", (mo, o) -> {
                assertEquals(2, mo.createQueryFor(OvCached.class).asList().size());
                assertEquals(3, other(mo, OvCached.class, o).asList().size());
                assertEquals(2, mo.createQueryFor(OvCached.class).asList().size());
            }));
            rows.add(row("get", (mo, o) -> {
                assertEquals("default", mo.createQueryFor(OvCached.class).f("id").eq("a").get().name);
                assertEquals("other", other(mo, OvCached.class, o).f("id").eq("a").get().name);
                assertEquals("default", mo.createQueryFor(OvCached.class).f("id").eq("a").get().name);
            }));
            rows.add(row("idList", (mo, o) -> {
                assertEquals(2, mo.createQueryFor(OvCached.class).idList().size());
                assertEquals(3, other(mo, OvCached.class, o).idList().size());
            }));
            rows.add(row("complexQuery", (mo, o) -> {
                assertEquals(2, mo.createQueryFor(OvCached.class).complexQuery(Doc.of()).size());
                assertEquals(3, other(mo, OvCached.class, o).complexQuery(Doc.of()).size());
            }));
            rows.add(row("asList does not fill the id cache", (mo, o) -> {
                other(mo, OvCached.class, o).asList();
                assertEquals("default", mo.findById(OvCached.class, "a").name);
            }));
            rows.add(row("findOneAndDelete with a warmed cache", (mo, o) -> {
                mo.createQueryFor(OvCached.class).f("id").eq("a").asList();
                other(mo, OvCached.class, o).f("id").eq("a").asList();
                assertEquals("other", other(mo, OvCached.class, o).f("id").eq("a").findOneAndDelete().name);
                assertEquals(List.of("c", "d"), ids(raw(mo, o, OvCached.class)));
                assertEquals(List.of("a", "b"), ids(raw(mo, db(mo), OvCached.class)));
            }));
            runRows(m, OvCached.class, rows, false);
        }
    }

    private static final class Errors implements AsyncOperationCallback<OvBuffered> {
        private final List<String> errors = new ArrayList<>();

        @Override
        public void onOperationSucceeded(AsyncOperationType type, Query<OvBuffered> q, long duration, List<OvBuffered> result, OvBuffered entity, Object... param) {
        }

        @Override
        public synchronized void onOperationError(AsyncOperationType type, Query<OvBuffered> q, long duration, String error, Throwable t, OvBuffered entity, Object... param) {
            errors.add(error + " " + t);
        }
    }

    private static void flush(MorphiumWriter w) {
        w.flush();
        TestUtils.waitForConditionToBecomeTrue(10000, "buffer not empty", () -> w.writeBufferCount() == 0);
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void bufferedWritesGoToTheDatabaseOfTheQuery(Morphium m) throws Exception {
        try (m) {
            MorphiumWriter w = m.getConfig().writerSettings().getBufferedWriter();
            List<Map.Entry<String, Row>> rows = new ArrayList<>();
            rows.add(row("set, inc, unset, push, pushAll, delete in one flush with writes to both databases", (mo, o) -> {
                Errors cb = new Errors();
                w.set(other(mo, OvBuffered.class, o).f("id").eq("a"), Map.of("name", "first"), false, false, cb);
                w.set(mo.createQueryFor(OvBuffered.class).f("id").eq("a"), Map.of("name", "mine"), false, false, cb);
                w.set(other(mo, OvBuffered.class, o).f("id").eq("a"), Map.of("name", "second"), false, false, cb);
                w.inc(other(mo, OvBuffered.class, o).f("id").eq("a"), "counter", 1, false, false, cb);
                w.inc(other(mo, OvBuffered.class, o).f("id").eq("a"), Map.of("counter", 2), false, false, cb);
                w.pushPull(UpdateTypes.PUSH, other(mo, OvBuffered.class, o).f("id").eq("a"), "tags", "u", false, false, cb);
                w.pushPullAll(UpdateTypes.PUSH, other(mo, OvBuffered.class, o).f("id").eq("a"), "tags", List.of("v", "w"), false, false, cb);
                w.unset(other(mo, OvBuffered.class, o).f("id").eq("c"), "name", false, cb);
                w.unset(other(mo, OvBuffered.class, o).f("id").eq("c"), cb, false, "tags");
                w.remove(other(mo, OvBuffered.class, o).f("id").eq("d"), cb);
                flush(w);
                assertEquals(List.of(), cb.errors);
                Map<String, Object> a = one(mo, o, OvBuffered.class, "a");
                assertEquals("second", a.get("name"), "order of the writes of one collection");
                assertEquals(4, ((Number) a.get("counter")).intValue());
                assertEquals(List.of("t", "u", "v", "w"), a.get("tags"));
                assertEquals(null, one(mo, o, OvBuffered.class, "c").get("name"));
                assertEquals(null, one(mo, o, OvBuffered.class, "c").get("tags"));
                assertEquals(List.of("a", "c"), ids(raw(mo, o, OvBuffered.class)));
                assertEquals("mine", one(mo, db(mo), OvBuffered.class, "a").get("name"));
                assertEquals(1, ((Number) one(mo, db(mo), OvBuffered.class, "a").get("counter")).intValue());
                assertEquals(List.of("a", "b"), ids(raw(mo, db(mo), OvBuffered.class)));
            }));
            rows.add(row("errors reach the callback", (mo, o) -> {
                Errors cb = new Errors();
                w.inc(other(mo, OvBuffered.class, o).f("id").eq("a"), "name", 1, false, false, cb);
                flush(w);
                assertEquals(1, cb.errors.size(), "callback");
                BufferedMorphiumWriterImpl.UnresolvedWrite failed = ((BufferedMorphiumWriterImpl) w).getUnresolvedWrites().stream().reduce((x, y) -> y).orElse(null);
                assertNotNull(failed);
                assertEquals(o, failed.getDatabase());
                ((BufferedMorphiumWriterImpl) w).discardUnresolvedWrite(failed);
            }));
            runRows(m, OvBuffered.class, rows, false);
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void bulkContextAndAggregatorRefuseAForeignQuery(Morphium m) throws Exception {
        try (m) {
            String other = db(m) + "_refused";
            Query<OvDoc> foreign = other(m, OvDoc.class, other);
            MorphiumBulkContext<OvDoc> bulk = m.createBulkRequestContext(OvDoc.class, false);
            List<Executable> calls = new ArrayList<>();
            calls.add(() -> assertRefused(other, m, () -> bulk.addSetRequest(foreign, "name", "x", false, false)));
            calls.add(() -> assertRefused(other, m, () -> bulk.addIncRequest(foreign, "counter", 1, false, false)));
            calls.add(() -> assertRefused(other, m, () -> bulk.addDeleteRequest(foreign, false)));
            calls.add(() -> assertRefused(other, m, () -> bulk.addCustomUpdateRequest(foreign, Doc.of("$set", Doc.of("name", "x")), false, false)));
            calls.add(() -> assertRefused(other, m, () -> m.createAggregator(OvDoc.class, Map.class).match(foreign)));
            calls.add(() -> assertRefused(other, m, () -> m.createAggregator(OvDoc.class, Map.class).matchSubQuery(foreign)));
            assertAll(calls);
            assertEquals(0, bulk.getNumberOfRequests());
        }
    }

    private static void assertRefused(String other, Morphium m, Executable call) {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertTrue(e.getMessage().contains(other) && e.getMessage().contains(db(m)), e.getMessage());
    }
}
