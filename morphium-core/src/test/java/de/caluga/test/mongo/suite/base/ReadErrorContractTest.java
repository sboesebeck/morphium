package de.caluga.test.mongo.suite.base;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.async.AsyncOperationCallback;
import de.caluga.morphium.async.AsyncOperationType;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.CountMongoCommand;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.DistinctMongoCommand;
import de.caluga.morphium.driver.commands.FindCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.query.Query;
import de.caluga.test.mongo.suite.data.UncachedObject;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MOR-139, #211: a read that could not be executed is not an empty answer. No match is {@code null} for a single-result method and an empty list for a list method; a driver error
 * reaches the caller as the unchecked {@link MorphiumDriverException} (some read methods wrap it in a {@code RuntimeException}, see the migration page), on every driver.
 *
 * <p>The reproduction is a filter value the wire encoder refuses ({@code Optional}, {@code BigInteger}): the command cannot even be sent. {@code Query.countAll()} used to log that
 * and answer 0, and the InMemoryDriver, which does not encode, used to answer 0, {@code null} or an empty list for every read, and to run an update or a delete with such a filter.
 */
@Tag("core")
public class ReadErrorContractTest extends MultiDriverTestBase {
    private static final AtomicInteger COUNTER = new AtomicInteger();

    @FunctionalInterface
    private interface Action {
        void run(MongoConnection con) throws Exception;
    }

    /** the two reproductions of the ticket, as functions that build the query on a fresh Query object */
    private static Map<String, Function<Morphium, Query<UncachedObject>>> unencodableQueries() {
        Map<String, Function<Morphium, Query<UncachedObject>>> queries = new LinkedHashMap<>();
        queries.put("eq(Optional)", m -> m.createQueryFor(UncachedObject.class).f("str_value").eq(Optional.of("x")));
        queries.put("rawQuery(BigInteger)", m -> m.createQueryFor(UncachedObject.class).rawQuery(Doc.of("counter", new BigInteger("5"))));
        return queries;
    }

    private static void fill(Morphium m) throws Exception {
        m.dropCollection(UncachedObject.class);
        List<UncachedObject> objects = new ArrayList<>();

        for (int i = 1; i <= 5; i++) {
            objects.add(new UncachedObject("x", i));
        }

        m.storeList(objects);
        TestUtils.waitForConditionToBecomeTrue(10000, "the documents did not arrive", () -> m.createQueryFor(UncachedObject.class).countAll() == 5);
    }

    /** the MorphiumDriverException in the cause chain: some read methods wrap it into a RuntimeException (#210 is the task that removes the wrapping) */
    private static MorphiumDriverException driverException(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof MorphiumDriverException mde) {
                return mde;
            }
        }

        throw new AssertionError("no MorphiumDriverException in the cause chain", t);
    }

    private static void assertUnencodable(Throwable t, String what) {
        MorphiumDriverException mde = driverException(t);
        assertTrue(mde.getMessage().startsWith("Error sending Request"), what + ": " + mde.getMessage());
        Throwable cause = mde.getCause();
        assertNotNull(cause, what + ": the cause of the refusal");
        assertTrue(cause.getMessage().startsWith("Unhandled Data type: "), what + ": " + cause.getMessage());
    }

    private static void assertRefused(String what, Executable read) {
        Throwable t = assertThrows(Throwable.class, read, what + " answered instead of raising");
        assertUnencodable(t, what);
    }

    private static void with(Morphium m, Action action) throws Exception {
        MongoConnection con = m.getDriver().getPrimaryConnection(null);

        try {
            action.run(con);
        } finally {
            m.getDriver().releaseConnection(con);
        }
    }

    /** a collection of its own with the documents {_id: 1, n: 1} and {_id: 2, n: 2} */
    private static String fresh(Morphium m) throws Exception {
        String coll = "read_contract_" + COUNTER.incrementAndGet() + "_" + System.nanoTime();
        with(m, con -> new InsertMongoCommand(con).setDb(m.getDatabase()).setColl(coll)
                .setDocuments(new ArrayList<>(List.of(new LinkedHashMap<>(Doc.of("_id", 1, "n", 1)), new LinkedHashMap<>(Doc.of("_id", 2, "n", 2))))).execute());
        return coll;
    }

    private static void assertUnchanged(Morphium m, String coll) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>();
        with(m, con -> docs.addAll(new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(Map.of()).setSort(Doc.of("_id", 1)).execute()));
        assertEquals(2, docs.size(), String.valueOf(docs));
        assertEquals(Map.of("_id", 1, "n", 1), new LinkedHashMap<>(docs.get(0)), "the first document is unchanged");
        assertEquals(Map.of("_id", 2, "n", 2), new LinkedHashMap<>(docs.get(1)), "the second document is unchanged");
    }

    // ---- acceptance 1: countAll() raises what get() raises -------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void countAllRaisesWhatGetRaises(Morphium m) throws Exception {
        try (m) {
            fill(m);

            for (var entry : unencodableQueries().entrySet()) {
                Throwable fromGet = assertThrows(Throwable.class, () -> entry.getValue().apply(m).get(), entry.getKey() + ": get() answered instead of raising");
                Throwable fromCount = assertThrows(Throwable.class, () -> entry.getValue().apply(m).countAll(), entry.getKey() + ": countAll() answered instead of raising");
                assertUnencodable(fromGet, entry.getKey() + " get()");
                assertEquals(fromGet.getClass(), fromCount.getClass(), entry.getKey() + ": countAll() raises the type get() raises");
                assertEquals(fromGet.getMessage(), fromCount.getMessage(), entry.getKey() + ": countAll() raises the message get() raises");
                assertEquals(String.valueOf(fromGet.getCause()), String.valueOf(fromCount.getCause()), entry.getKey() + ": with the same cause");
            }

            // the connection that refused the command serves the next read
            assertEquals(5, m.createQueryFor(UncachedObject.class).countAll());
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void countAllWithACallbackReportsTheErrorToTheCallback(Morphium m) throws Exception {
        try (m) {
            fill(m);
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<Throwable> error = new AtomicReference<>();
            AtomicReference<Object> answer = new AtomicReference<>();
            m.createQueryFor(UncachedObject.class).f("str_value").eq(Optional.of("x")).countAll(new AsyncOperationCallback<UncachedObject>() {
                @Override
                public void onOperationSucceeded(AsyncOperationType type, Query<UncachedObject> q, long duration, List<UncachedObject> result, UncachedObject entity, Object... param) {
                    answer.set(param == null || param.length == 0 ? "no count" : param[0]);
                    done.countDown();
                }

                @Override
                public void onOperationError(AsyncOperationType type, Query<UncachedObject> q, long duration, String errorMessage, Throwable t, UncachedObject entity, Object... param) {
                    error.set(t);
                    done.countDown();
                }
            });
            assertTrue(done.await(20, TimeUnit.SECONDS), "the callback was not called");
            assertNull(answer.get(), "the count that could not be taken was reported as a success");
            assertUnencodable(error.get(), "countAll(callback)");
        }
    }

    // ---- acceptance 3: every read method of Query and Morphium raises for a read that could not be executed --------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void everyReadMethodRaisesForAQueryThatCannotBeSent(Morphium m) throws Exception {
        try (m) {
            fill(m);

            for (var entry : unencodableQueries().entrySet()) {
                String name = entry.getKey();
                Function<Morphium, Query<UncachedObject>> q = entry.getValue();
                assertRefused(name + " get()", () -> q.apply(m).get());
                assertRefused(name + " asList()", () -> q.apply(m).asList());
                assertRefused(name + " asMapList()", () -> q.apply(m).asMapList());
                assertRefused(name + " idList()", () -> q.apply(m).idList());
                assertRefused(name + " countAll()", () -> q.apply(m).countAll());
                assertRefused(name + " distinct()", () -> q.apply(m).distinct("counter"));
                assertRefused(name + " Morphium.distinct()", () -> m.distinct("counter", q.apply(m)));
                assertRefused(name + " Morphium.find()", () -> m.find(q.apply(m)));
                assertRefused(name + " asIterable().hasNext()", () -> q.apply(m).asIterable().hasNext());
                assertRefused(name + " asIterable(2).next()", () -> q.apply(m).asIterable(2).next());
                assertRefused(name + " asIterable().getCount()", () -> q.apply(m).asIterable().getCount());
                assertRefused(name + " asMapIterable().hasNext()", () -> q.apply(m).asMapIterable().hasNext());
                assertRefused(name + " stream()", () -> {
                    try (var stream = q.apply(m).stream()) {
                        stream.count();
                    }
                });
                assertRefused(name + " getCursor()", () -> q.apply(m).getCursor());
                assertRefused(name + " explain()", () -> q.apply(m).explain());
                assertRefused(name + " explainCount()", () -> q.apply(m).explainCount(null));
                assertRefused(name + " explainDistinct()", () -> q.apply(m).explainDistinct("counter", null));
                assertRefused(name + " findOneAndDelete()", () -> q.apply(m).findOneAndDelete());
                assertRefused(name + " findOneAndUpdate()", () -> q.apply(m).findOneAndUpdate(Doc.of("$set", Doc.of("str_value", "changed"))));
            }

            // the raw maps of the deprecated complexQuery family
            Map<String, Object> raw = Doc.of("counter", new BigInteger("5"));
            assertRefused("complexQuery()", () -> m.createQueryFor(UncachedObject.class).complexQuery(raw));
            // complexQueryOne(Map) without a sort fails with a NullPointerException before it reads, for every query: not a part of this contract
            assertRefused("complexQueryOne()", () -> m.createQueryFor(UncachedObject.class).complexQueryOne(raw, Map.of("counter", 1)));
            assertRefused("complexQueryCount()", () -> m.createQueryFor(UncachedObject.class).complexQueryCount(raw));
            assertRefused("findByField()", () -> m.findByField(UncachedObject.class, "str_value", Optional.of("x")));

            // nothing was deleted or changed by the two find-and-modify reads
            assertEquals(5, m.createQueryFor(UncachedObject.class).f("str_value").eq("x").countAll());
        }
    }

    // ---- the other half of the contract: no match is not an error -------------------------------------------------------------------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void noMatchIsNullOrEmptyAndNotAnError(Morphium m) throws Exception {
        try (m) {
            fill(m);
            Function<Morphium, Query<UncachedObject>> q = mo -> mo.createQueryFor(UncachedObject.class).f("str_value").eq("nobody");
            assertNull(q.apply(m).get());
            assertTrue(q.apply(m).asList().isEmpty());
            assertTrue(q.apply(m).asMapList().isEmpty());
            assertTrue(q.apply(m).idList().isEmpty());
            assertEquals(0, q.apply(m).countAll());
            assertTrue(q.apply(m).distinct("counter").isEmpty());
            assertFalse(q.apply(m).asIterable().hasNext());
            assertNull(q.apply(m).findOneAndDelete());
            assertNull(q.apply(m).findOneAndUpdate(Doc.of("$set", Doc.of("str_value", "changed"))));
            assertEquals(5, m.createQueryFor(UncachedObject.class).countAll());
        }
    }

    // ---- acceptance 2: a filter the wire encoder refuses is refused by every driver, before anything is read or written --------------------------------

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void aCommandWithAnUnencodableFilterIsRefusedOnEveryDriver(Morphium m) throws Exception {
        try (m) {
            Map<String, Object> values = new LinkedHashMap<>();
            values.put("Optional", Optional.of("x"));
            values.put("BigInteger", new BigInteger("5"));
            values.put("nested in $in", Doc.of("$in", new ArrayList<>(List.of(1, Optional.of(2)))));

            for (var value : values.entrySet()) {
                String coll = fresh(m);
                String name = value.getKey();
                Doc filter = Doc.of("n", value.getValue());
                assertRefused(name + " find", () -> with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(filter).execute()));
                assertRefused(name + " find, iterable", () -> with(m, con -> new FindCommand(con).setDb(m.getDatabase()).setColl(coll).setFilter(filter).executeIterable(10)));
                assertRefused(name + " count", () -> with(m, con -> new CountMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setQuery(filter).getCount()));
                assertRefused(name + " distinct", () -> with(m, con -> new DistinctMongoCommand(con).setDb(m.getDatabase()).setColl(coll).setKey("n").setQuery(filter).execute()));
                assertRefused(name + " update", () -> with(m, con -> {
                    UpdateMongoCommand cmd = new UpdateMongoCommand(con).setDb(m.getDatabase()).setColl(coll);
                    cmd.addUpdate(Doc.of("_id", 1), Doc.of("$set", Doc.of("n", 100)), null, false, false, null, null, null);
                    cmd.addUpdate(filter, Doc.of("$set", Doc.of("n", 200)), null, false, true, null, null, null);
                    cmd.execute();
                }));
                // the first statement is fine and the second is not: the command is not sent, so the first is not applied either
                assertRefused(name + " delete", () -> with(m, con -> {
                    DeleteMongoCommand cmd = new DeleteMongoCommand(con).setDb(m.getDatabase()).setColl(coll);
                    cmd.addDelete(Doc.of("q", Doc.of("_id", 1), "limit", 0));
                    cmd.addDelete(Doc.of("q", filter, "limit", 0));
                    cmd.execute();
                }));
                assertUnchanged(m, coll);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("getMorphiumInstances")
    public void anUpdateOrADeleteByAQueryThatCannotBeSentRaisesAndWritesNothing(Morphium m) throws Exception {
        try (m) {
            fill(m);

            for (var entry : unencodableQueries().entrySet()) {
                String name = entry.getKey();
                assertRefused(name + " query.set()", () -> entry.getValue().apply(m).set("str_value", "changed", false, true));
                assertRefused(name + " query.delete()", () -> entry.getValue().apply(m).delete());
                assertRefused(name + " morphium.delete(query)", () -> m.delete(entry.getValue().apply(m)));
            }

            assertEquals(5, m.createQueryFor(UncachedObject.class).f("str_value").eq("x").countAll(), "nothing was deleted or changed");
        }
    }
}
