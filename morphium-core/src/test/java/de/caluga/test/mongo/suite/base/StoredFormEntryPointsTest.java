package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.aggregation.Aggregator;
import de.caluga.morphium.aggregation.Expr;
import de.caluga.morphium.annotations.Entity;
import de.caluga.morphium.annotations.Id;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.bulk.BulkRequestContext;
import de.caluga.morphium.driver.bulk.UpdateBulkRequest;
import de.caluga.morphium.driver.commands.FindAndModifyMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.GenericCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.commands.WatchCommand;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.morphium.driver.wire.MongoConnection;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * MOR-127 (#336): a value that a caller supplies in a raw map reaches the store, the matcher and the aggregation of the InMemoryDriver as what a wire driver reads back from
 * MongoDB for the same command, through every entry point that normalises: a command that is sent ({@code sendCommand}: insert, update, replace, findAndModify, a generic
 * command), the bulk context, the typed aggregation ({@code $match}, {@code $out}, {@code $merge}) and the pipeline of a watch.
 *
 * <p>The values are the ones the encoder changes: an enum (String), a Character (Integer), a Float (Double), a Set (List), a Calendar (Date), and a map that holds them. The
 * expected shape is written down once and asserted on every driver; MongoDB is the reference. The InMemoryDriver is read through {@code getDatabase()}, so that the stored
 * object is seen and not what a find makes of it.
 */
@Tag("core")
public class StoredFormEntryPointsTest extends MultiDriverTestBase {
    private static final long MILLIS = 1_600_000_000_000L;

    public enum Shape { ROUND, SQUARE }

    @Entity(collectionName = "stored_form_agg_source")
    public static class AggSource {
        @Id
        public String id;
    }

    @FunctionalInterface
    private interface Action {
        void run(MongoConnection con) throws Exception;
    }

    private static Calendar calendar() {
        Calendar c = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        c.setTimeInMillis(MILLIS);
        return c;
    }

    private static Map<String, Object> flatValues() {
        Map<String, Object> v = new LinkedHashMap<>();
        v.put("en", Shape.ROUND);
        v.put("ch", 'A');
        v.put("fl", 1.5f);
        v.put("set", new LinkedHashSet<>(List.of("x", "y")));
        v.put("cal", calendar());
        return v;
    }

    /** the values a caller supplies: the flat ones and a map that holds them again */
    private static Map<String, Object> values() {
        Map<String, Object> v = flatValues();
        v.put("nested", flatValues());
        return v;
    }

    private static void assertFlatShape(String where, Map<?, ?> stored) {
        assertEquals(String.class, typeOf(stored.get("en")), where + ": an enum is stored as a String");
        assertEquals("ROUND", stored.get("en"), where);
        assertEquals(Integer.class, typeOf(stored.get("ch")), where + ": a Character is stored as an Integer");
        assertEquals(65, stored.get("ch"), where);
        assertEquals(Double.class, typeOf(stored.get("fl")), where + ": a Float is stored as a Double");
        assertEquals(1.5d, stored.get("fl"), where);
        assertTrue(stored.get("set") instanceof List, where + ": a Set is stored as a List, got " + typeOf(stored.get("set")));
        assertEquals(List.of("x", "y"), stored.get("set"), where);
        assertEquals(Date.class, typeOf(stored.get("cal")), where + ": a Calendar is stored as a Date");
        assertEquals(new Date(MILLIS), stored.get("cal"), where);
    }

    /** the one statement of the stored shape, for every entry point and every driver */
    private static void assertStoredShape(Morphium m, String where, Map<String, Object> stored) {
        String at = "[" + m.getDriver().getName() + "] " + where;
        assertNotNull(stored, at + ": the document is stored");
        assertFlatShape(at, stored);
        assertTrue(stored.get("nested") instanceof Map, at + ": nested is a document, got " + typeOf(stored.get("nested")));
        assertFlatShape(at + " nested", (Map<?, ?>) stored.get("nested"));
    }

    private static Class<?> typeOf(Object o) {
        return o == null ? null : o.getClass();
    }

    private static void with(Morphium m, Action action) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            action.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    /** the stored document: the object the InMemoryDriver holds, or what a find reads from MongoDB */
    private static Map<String, Object> stored(Morphium m, String coll, String id) throws Exception {
        if (m.getDriver() instanceof InMemoryDriver drv) {
            var db = drv.getDatabase(m.getDatabase());
            List<Map<String, Object>> docs = db == null ? null : db.get(coll);

            if (docs == null) {
                return null;
            }

            for (Map<String, Object> d : new ArrayList<>(docs)) {
                if (id.equals(d.get("_id"))) {
                    return d;
                }
            }

            return null;
        }

        AtomicReference<Map<String, Object>> ret = new AtomicReference<>();
        with(m, con -> {
            List<Map<String, Object>> res = new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(Doc.of("_id", id)).execute();
            ret.set(res.isEmpty() ? null : res.get(0));
        });
        return ret.get();
    }

    private static void seed(Morphium m, String coll, String id) throws Exception {
        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(new ArrayList<>(List.of(new LinkedHashMap<>(Doc.of("_id", id, "n", 1))))).execute());
    }

    private static Map<String, Object> docWithValues(String id) {
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", id);
        doc.putAll(values());
        return doc;
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anInsertCommandStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl("sf_insert").setDocuments(new ArrayList<>(List.of(docWithValues("i1")))).execute());
            assertStoredShape(m, "insert", stored(m, "sf_insert", "i1"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void anUpdateCommandStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            seed(m, "sf_update", "u1");
            with(m, con -> {
                UpdateMongoCommand cmd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl("sf_update");
                cmd.addUpdate(Doc.of("_id", "u1"), Doc.of("$set", values()), null, false, false, null, null, null);
                cmd.execute();
            });
            assertStoredShape(m, "update $set", stored(m, "sf_update", "u1"));
            // an upsert stores the values of the update and of $setOnInsert
            with(m, con -> {
                UpdateMongoCommand cmd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl("sf_update");
                cmd.addUpdate(Doc.of("_id", "u2"), Doc.of("$setOnInsert", values()), null, true, false, null, null, null);
                cmd.execute();
            });
            assertStoredShape(m, "upsert $setOnInsert", stored(m, "sf_update", "u2"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aReplacementStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            seed(m, "sf_replace", "r1");
            with(m, con -> {
                UpdateMongoCommand cmd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl("sf_replace");
                // no operator: the document replaces the stored one
                cmd.addUpdate(Doc.of("_id", "r1"), new Doc(values()), null, false, false, null, null, null);
                cmd.execute();
            });
            Map<String, Object> stored = stored(m, "sf_replace", "r1");
            assertStoredShape(m, "replace", stored);
            assertNull(stored.get("n"), "the document was replaced");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aFindAndModifyStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            seed(m, "sf_fam", "f1");
            with(m, con -> new FindAndModifyMongoCommand(con).setDb(m.getDatabase()).setColl("sf_fam").setQuery(Doc.of("_id", "f1")).setUpdate(Doc.of("$set", values())).setNewFlag(true).execute());
            assertStoredShape(m, "findAndModify", stored(m, "sf_fam", "f1"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aGenericCommandStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            with(m, con -> {
                Map<String, Object> data = new LinkedHashMap<>();
                data.put("insert", "sf_generic");
                data.put("documents", new ArrayList<>(List.of(docWithValues("g1"))));
                GenericCommand cmd = new GenericCommand(con).setDb(m.getDatabase()).setCmdData(data);
                int id = con.sendCommand(cmd);
                Map<String, Object> answer = con.readSingleAnswer(id);
                assertEquals(1.0, ((Number) answer.get("ok")).doubleValue(), String.valueOf(answer));
            });
            assertStoredShape(m, "generic insert", stored(m, "sf_generic", "g1"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aBulkStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            seed(m, "sf_bulk", "b2");
            BulkRequestContext bulk = m.getDriver().createBulkContext(m, m.getDatabase(), "sf_bulk", true, null);
            bulk.addInsertBulkRequest(new ArrayList<>(List.of(docWithValues("b1"))));
            UpdateBulkRequest up = bulk.addUpdateBulkRequest();
            up.setQuery(Doc.of("_id", "b2"));
            up.setCmd(Doc.of("$set", values()));
            bulk.execute();
            assertStoredShape(m, "bulk insert", stored(m, "sf_bulk", "b1"));
            assertStoredShape(m, "bulk update", stored(m, "sf_bulk", "b2"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aBulkFilterIsComparedInTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl("sf_bulk_filter").setDocuments(new ArrayList<>(List.of(docWithValues("bf1")))).execute());
            BulkRequestContext bulk = m.getDriver().createBulkContext(m, m.getDatabase(), "sf_bulk_filter", true, null);
            UpdateBulkRequest up = bulk.addUpdateBulkRequest();
            up.setQuery(Doc.of("en", Shape.ROUND, "ch", 'A', "fl", 1.5f));
            up.setCmd(Doc.of("$set", Doc.of("hit", true)));
            bulk.execute();
            assertEquals(Boolean.TRUE, stored(m, "sf_bulk_filter", "bf1").get("hit"), "[" + m.getDriver().getName() + "] the raw filter of a bulk update finds the stored values");
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aTypedAggregationMatchesInTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            String coll = m.getMapper().getCollectionName(AggSource.class);
            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(new ArrayList<>(List.of(docWithValues("m1")))).execute());

            for (Map.Entry<String, Object> value : values().entrySet()) {
                Aggregator<AggSource, Map> agg = m.createAggregator(AggSource.class, Map.class);
                agg.addOperator(new LinkedHashMap<>(Doc.of("$match", new LinkedHashMap<>(Doc.of(value.getKey(), value.getValue())))));
                assertEquals(1, agg.aggregateMap().size(), "[" + m.getDriver().getName() + "] a raw $match with the " + value.getKey() + " value finds the stored document");
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aTypedAggregationKeepsTheExpressionsOfItsBuilderMethods(Morphium m) throws Exception {
        try (m) {
            String coll = m.getMapper().getCollectionName(AggSource.class);
            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setDocuments(new ArrayList<>(List.of(docWithValues("x1")))).execute());
            // an expression of the builder next to a raw map of the caller, in one pipeline: the InMemoryDriver keeps the first as an object and normalises the second
            Aggregator<AggSource, Map> agg = m.createAggregator(AggSource.class, Map.class);
            agg.match(Expr.gt(Expr.field("ch"), Expr.intExpr(60)));
            agg.addOperator(new LinkedHashMap<>(Doc.of("$match", new LinkedHashMap<>(Doc.of("en", Shape.ROUND, "fl", 1.5f)))));
            agg.addFields(new LinkedHashMap<>(Doc.of("doubled", Expr.multiply(Expr.field("ch"), Expr.intExpr(2)))));
            List<Map<String, Object>> found = agg.aggregateMap();
            assertEquals(1, found.size(), "[" + m.getDriver().getName() + "] the expression and the raw $match both find the stored document");
            assertEquals(130, ((Number) found.get(0).get("doubled")).intValue());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aTypedAggregationWithOutStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            String coll = m.getMapper().getCollectionName(AggSource.class);
            seed(m, coll, "o1");
            Aggregator<AggSource, Map> agg = m.createAggregator(AggSource.class, Map.class);
            agg.addOperator(new LinkedHashMap<>(Doc.of("$match", Doc.of("_id", "o1"))));
            agg.addOperator(new LinkedHashMap<>(Doc.of("$addFields", constants())));
            agg.addOperator(new LinkedHashMap<>(Doc.of("$out", "sf_out_target")));
            agg.aggregateMap();
            assertStoredConstants(m, "$out", stored(m, "sf_out_target", "o1"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void aTypedAggregationWithMergeStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            String coll = m.getMapper().getCollectionName(AggSource.class);
            seed(m, coll, "g1");
            seed(m, coll, "g2");
            // g2 exists in the target: whenMatched merge keeps its other fields
            with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl("sf_merge_target").setDocuments(new ArrayList<>(List.of(new LinkedHashMap<>(Doc.of("_id", "g2", "kept", "yes"))))).execute());
            Aggregator<AggSource, Map> agg = m.createAggregator(AggSource.class, Map.class);
            agg.addOperator(new LinkedHashMap<>(Doc.of("$addFields", constants())));
            agg.addOperator(new LinkedHashMap<>(Doc.of("$merge", Doc.of("into", "sf_merge_target", "on", "_id", "whenMatched", "merge", "whenNotMatched", "insert"))));
            agg.aggregateMap();
            assertStoredConstants(m, "$merge insert", stored(m, "sf_merge_target", "g1"));
            Map<String, Object> merged = stored(m, "sf_merge_target", "g2");
            assertStoredConstants(m, "$merge merge", merged);
            assertEquals("yes", merged.get("kept"), "whenMatched merge keeps the fields of the target");
        }
    }

    /**
     * The values as the constants of an $addFields stage, in one document: a document without an operator is a document of constants for the server, and a String that does
     * not start with a dollar sign, a number, a date and an array of them are constants in it. (The InMemoryDriver adds a field for a document and for an expression only,
     * not for a constant at the top of $addFields, and does not know $literal; hence the document.)
     */
    private static Map<String, Object> constants() {
        return new LinkedHashMap<>(Doc.of("wrap", values()));
    }

    /** the stored shape of the document that {@link #constants()} adds */
    @SuppressWarnings("unchecked")
    private static void assertStoredConstants(Morphium m, String where, Map<String, Object> stored) {
        assertNotNull(stored, "[" + m.getDriver().getName() + "] " + where + ": the document is stored");
        assertTrue(stored.get("wrap") instanceof Map, "[" + m.getDriver().getName() + "] " + where + ": the added document, got " + typeOf(stored.get("wrap")));
        assertStoredShape(m, where, (Map<String, Object>) stored.get("wrap"));
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theRawAggregateCommandWithOutStoresTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            seed(m, "sf_rawagg_source", "a1");
            with(m, con -> {
                List<Map<String, Object>> pipeline = new ArrayList<>();
                pipeline.add(new LinkedHashMap<>(Doc.of("$addFields", constants())));
                pipeline.add(new LinkedHashMap<>(Doc.of("$out", "sf_rawagg_target")));
                new de.caluga.morphium.driver.commands.AggregateMongoCommand(con).setDb(m.getDatabase()).setColl("sf_rawagg_source").setPipeline(pipeline).execute();
            });
            assertStoredConstants(m, "aggregate command with $out", stored(m, "sf_rawagg_target", "a1"));
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstancesNoSingle")
    public void theWatchPipelineIsComparedInTheEncodedForm(Morphium m) throws Exception {
        try (m) {
            // mongod answers $changeStream with error 40573 on a standalone server; the InMemoryDriver and PoppyDB serve it without a replica set
            assumeTrue(isInMemoryBacked(m) || m.getDriver().isReplicaSet(), "a change stream needs a replica set; this server is standalone");
            String coll = "sf_watch";
            seed(m, coll, "w0");
            List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
            CountDownLatch got = new CountDownLatch(1);
            AtomicBoolean running = new AtomicBoolean(true);
            AtomicReference<Throwable> failure = new AtomicReference<>();
            MongoConnection con = m.getDriver().getPrimaryConnection(null);
            List<Map<String, Object>> pipeline = new ArrayList<>();
            // the raw values of the caller: an enum, a Character and a Float
            pipeline.add(new LinkedHashMap<>(Doc.of("$match", new LinkedHashMap<>(Doc.of("fullDocument.en", Shape.ROUND, "fullDocument.ch", 'A', "fullDocument.fl", 1.5f)))));
            WatchCommand watch = new WatchCommand(con).setDb(m.getDatabase()).setColl(coll).setMaxTimeMS(500).setPipeline(pipeline).setCb(new DriverTailableIterationCallback() {
                @Override
                public void incomingData(Map<String, Object> data, long dur) {
                    events.add(data);
                    got.countDown();
                }

                @Override
                public boolean isContinued() {
                    return running.get();
                }
            });
            Thread t = new Thread(() -> {
                try {
                    watch.watch();
                } catch (Throwable e) {
                    failure.set(e);
                } finally {
                    watch.releaseConnection();
                }
            }, "stored-form-watch");
            t.setDaemon(true);
            t.start();

            try {
                long end = System.currentTimeMillis() + 15_000;
                int n = 0;

                // the registration of the stream is not signalled: write until an event arrives
                while (got.getCount() > 0 && System.currentTimeMillis() < end && failure.get() == null) {
                    String id = "w" + (++n);
                    with(m, c -> new InsertMongoCommand(c).setDb(m.getDatabase()).setColl(coll).setDocuments(new ArrayList<>(List.of(docWithValues(id)))).execute());
                    got.await(500, TimeUnit.MILLISECONDS);
                }

                assertNull(failure.get(), "[" + m.getDriver().getName() + "] the watch failed: " + failure.get());
                assertTrue(got.getCount() == 0, "[" + m.getDriver().getName() + "] the raw $match of the watch pipeline finds the inserted document");
                Object full = events.get(0).get("fullDocument");
                assertTrue(full instanceof Map, String.valueOf(events.get(0)));
                assertEquals("ROUND", ((Map<?, ?>) full).get("en"));
            } finally {
                running.set(false);
                t.join(10_000);
            }
        }
    }
}
