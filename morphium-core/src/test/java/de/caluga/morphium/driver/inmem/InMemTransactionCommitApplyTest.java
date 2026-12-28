package de.caluga.morphium.driver.inmem;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.DriverTailableIterationCallback;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.commands.AggregateMongoCommand;
import de.caluga.morphium.driver.commands.auth.CreateUserAdminCommand;
import de.caluga.morphium.driver.commands.CreateCommand;
import de.caluga.morphium.driver.commands.CreateIndexesCommand;
import de.caluga.morphium.driver.commands.DropIndexesCommand;
import de.caluga.morphium.driver.commands.WatchCommand;

/**
 * #601: a transaction is applied per document and announced at the commit. A commit is applied completely or not at all, never overwrites the write of
 * somebody else and is announced in the order in which the states arose.
 */
@Tag("inmemory")
@Timeout(60)
public class InMemTransactionCommitApplyTest {

    private static final String DB = "tx_apply_db";
    private static final String COLL = "c";

    private InMemoryDriver drv;
    private final List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
    private final AtomicBoolean watching = new AtomicBoolean(true);

    @BeforeEach
    void setup() throws Exception {
        drv = new InMemoryDriver();
        drv.connect();
    }

    @AfterEach
    void teardown() {
        watching.set(false);

        if (drv.isTransactionInProgress()) {
            drv.abortTransaction();
        }

        drv.close();
    }

    private void watch(String coll) throws Exception {
        WatchCommand w = new WatchCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(coll).setCb(new DriverTailableIterationCallback() {
            @Override
            public void incomingData(Map<String, Object> data, long dur) {
                events.add(data);
            }

            @Override
            public boolean isContinued() {
                return watching.get();
            }
        });
        Thread t = new Thread(() -> {
            try {
                drv.watch(w);
            } catch (Exception ignored) {
            }
        });
        t.setDaemon(true);
        t.start();
        Thread.sleep(300);
    }

    private void insert(Object... docs) throws Exception {
        List<Map<String, Object>> list = new ArrayList<>();

        for (Object d : docs) {
            @SuppressWarnings("unchecked")
            Map<String, Object> m = (Map<String, Object>) d;
            list.add(m);
        }

        drv.insert(DB, COLL, list, null);
    }

    private void set(Object id, String field, Object value) throws Exception {
        drv.update(DB, COLL, Doc.of("_id", id), null, Doc.of("$set", Doc.of(field, value)), false, false, null, null);
    }

    private Map<String, Object> byId(Object id) throws Exception {
        List<Map<String, Object>> found = drv.find(DB, COLL, Doc.of("_id", id), null, null, 0, 0);
        return found.isEmpty() ? null : found.get(0);
    }

    private long count() throws Exception {
        return drv.find(DB, COLL, Doc.of(), null, null, 0, 0).size();
    }

    /** waits for the event of a write made now: everything the driver emitted before it has arrived, too */
    private void drainEvents() throws Exception {
        drv.insert(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", "sentinel" + System.nanoTime()))), null);
        long deadline = System.currentTimeMillis() + 10_000;

        while (events.stream().noneMatch(InMemTransactionCommitApplyTest::isSentinel) && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }

        events.removeIf(InMemTransactionCommitApplyTest::isSentinel);
    }

    private static boolean isSentinel(Map<String, Object> e) {
        return e.get("documentKey") instanceof Map<?, ?> k && String.valueOf(k.get("_id")).startsWith("sentinel");
    }

    private List<String> eventSummary() {
        return events.stream().map(e -> e.get("operationType") + ":" + ((Map<?, ?>) e.get("documentKey")).get("_id")).toList();
    }

    /** runs the action on a thread without a transaction */
    private static void outside(ThrowingRunnable action) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                action.run();
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        t.start();
        t.join(20_000);
        assertThat(t.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    private void assertWriteConflict() {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> drv.commitTransaction());
        assertThat(e.getMongoCode()).isEqualTo(112);
        assertThat(e.getErrorLabels()).contains("TransientTransactionError");
        assertThat(drv.isTransactionInProgress()).isFalse();
    }

    @Test
    void nothingIsAnnouncedWhileOpenAndEverythingInOrderAfterTheCommit() throws Exception {
        insert(Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 1));
        watch(COLL);
        drv.startTransaction(false);
        insert(Doc.of("_id", 3, "a", 1));
        set(1, "a", 2);
        drv.delete(DB, COLL, Doc.of("_id", 2), null, false, null, null);
        drv.findAndOneAndUpdate(DB, COLL, Doc.of("_id", 3), Doc.of("$set", Doc.of("a", 3)), null, null);
        drv.update(DB, COLL, Doc.of("_id", 4), null, Doc.of("$set", Doc.of("a", 1)), false, true, null, null);
        drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 5, "a", 1), Doc.of("_id", 1, "a", 7))), null);
        var bulk = drv.createBulkContext(null, DB, COLL, true, null);
        bulk.addInsertBulkRequest(new ArrayList<>(List.of(Doc.of("_id", 6))));
        bulk.addDeleteBulkRequest().setQuery(Doc.of("_id", 6));
        bulk.execute();
        Thread.sleep(300);
        assertThat(events).isEmpty();

        drv.commitTransaction();
        drainEvents();

        assertThat(eventSummary()).containsExactly("insert:3", "update:1", "delete:2", "update:3", "insert:4", "insert:5", "update:1", "insert:6",
                                                   "delete:6");
        assertThat(events.stream().map(e -> ((Map<?, ?>) e.get("lsid")).get("id")).distinct()).hasSize(1);
        assertThat(events.stream().map(e -> e.get("txnNumber")).distinct()).hasSize(1);
        assertThat(byId(1)).containsEntry("a", 7);
        assertThat(byId(2)).isNull();
        assertThat(byId(3)).containsEntry("a", 3);
        assertThat(count()).isEqualTo(5); // 1, 3, 4, 5 and the sentinel
    }

    @Test
    void anAbortAnnouncesNothing() throws Exception {
        insert(Doc.of("_id", 1, "a", 1));
        watch(COLL);
        drv.startTransaction(false);
        insert(Doc.of("_id", 2));
        set(1, "a", 2);
        drv.delete(DB, COLL, Doc.of("_id", 1), null, false, null, null);
        drv.abortTransaction();
        drainEvents();

        assertThat(events).isEmpty();
        assertThat(byId(1)).containsEntry("a", 1);
        assertThat(byId(2)).isNull();
    }

    @Test
    void writesOfOthersToTheSameCollectionSurviveTheCommit() throws Exception {
        insert(Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 1), Doc.of("_id", 3, "a", 1));
        drv.startTransaction(false);
        set(1, "a", 2);
        outside(() -> {
            set(2, "a", 5);
            drv.delete(DB, COLL, Doc.of("_id", 3), null, false, null, null);
            insert(Doc.of("_id", 4, "a", 1));
        });
        drv.commitTransaction();

        assertThat(byId(1)).containsEntry("a", 2);
        assertThat(byId(2)).containsEntry("a", 5);
        assertThat(byId(3)).isNull();
        assertThat(byId(4)).isNotNull();
    }

    @Test
    void anOutsideUpdateOfAWrittenDocumentIsAWriteConflictAndNothingIsApplied() throws Exception {
        insert(Doc.of("_id", 1, "a", 1), Doc.of("_id", 2, "a", 1));
        watch(COLL);
        drv.startTransaction(false);
        set(2, "a", 2);
        set(1, "a", 2);
        insert(Doc.of("_id", 3));
        outside(() -> set(1, "a", 9));
        assertWriteConflict();
        drainEvents();

        assertThat(byId(1)).containsEntry("a", 9);
        assertThat(byId(2)).containsEntry("a", 1);
        assertThat(byId(3)).isNull();
        assertThat(eventSummary()).containsExactly("update:1");
    }

    @Test
    void anOutsideDeleteOfAWrittenDocumentIsAWriteConflict() throws Exception {
        insert(Doc.of("_id", 1, "a", 1));
        drv.startTransaction(false);
        set(1, "a", 2);
        outside(() -> drv.delete(DB, COLL, Doc.of("_id", 1), null, false, null, null));
        assertWriteConflict();
        assertThat(byId(1)).isNull();
    }

    @Test
    void anOutsideInsertOfTheSameIdIsAWriteConflict() throws Exception {
        insert(Doc.of("_id", 0));
        drv.startTransaction(false);
        insert(Doc.of("_id", 1, "who", "tx"));
        outside(() -> insert(Doc.of("_id", 1, "who", "outside")));
        assertWriteConflict();
        assertThat(byId(1)).containsEntry("who", "outside");
    }

    @Test
    void aUniqueKeyCanMoveFromOneDocumentToAnother() throws Exception {
        drv.createIndex(DB, COLL, Doc.of("k", 1), Doc.of("unique", true));
        insert(Doc.of("_id", 1, "k", "x"), Doc.of("_id", 2, "k", "y"));
        drv.startTransaction(false);
        set(1, "k", "tmp");
        set(2, "k", "x");
        set(1, "k", "y");
        drv.commitTransaction();

        assertThat(byId(1)).containsEntry("k", "y");
        assertThat(byId(2)).containsEntry("k", "x");
        assertThat(drv.find(DB, COLL, Doc.of("k", "x"), null, null, 0, 0)).extracting(d -> d.get("_id")).containsExactly(2);
        assertThrows(MorphiumDriverException.class, () -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 3, "k", "x"))), null));
    }

    @Test
    void aUniqueKeyTakenOutsideIsAWriteConflictAndTheIndexStaysCorrect() throws Exception {
        drv.createIndex(DB, COLL, Doc.of("k", 1), Doc.of("unique", true));
        insert(Doc.of("_id", 1, "k", "a"));
        watch(COLL);
        drv.startTransaction(false);
        set(1, "k", "b");
        insert(Doc.of("_id", 2, "k", "taken"));
        outside(() -> insert(Doc.of("_id", 3, "k", "taken")));
        assertWriteConflict();
        drainEvents();

        assertThat(eventSummary()).containsExactly("insert:3");
        assertThat(byId(2)).isNull();
        assertThat(drv.find(DB, COLL, Doc.of("k", "a"), null, null, 0, 0)).hasSize(1);
        assertThat(drv.find(DB, COLL, Doc.of("k", "b"), null, null, 0, 0)).isEmpty();
        assertThrows(MorphiumDriverException.class, () -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 4, "k", "a"))), null));
    }

    @Test
    void aFailedStatementLeavesNothingToApply() throws Exception {
        drv.createIndex(DB, COLL, Doc.of("k", 1), Doc.of("unique", true));
        insert(Doc.of("_id", 1, "k", 1), Doc.of("_id", 2, "k", 2));
        watch(COLL);
        drv.startTransaction(false);
        // the multi update changes the first document and fails on the second
        assertThrows(MorphiumDriverException.class,
                     () -> drv.update(DB, COLL, Doc.of(), null, Doc.of("$set", Doc.of("k", 7)), true, false, null, null));
        assertThrows(MorphiumDriverException.class,
                     () -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 3, "k", 3), Doc.of("_id", 4, "k", 1))), null));
        assertThat(byId(1)).containsEntry("k", 1);
        assertThat(byId(3)).isNull();
        drv.commitTransaction();
        drainEvents();

        assertThat(events).isEmpty();
        assertThat(byId(1)).containsEntry("k", 1);
        assertThat(byId(2)).containsEntry("k", 2);
        assertThat(byId(3)).isNull();
    }

    @Test
    void aStoreThatViolatesAUniqueIndexKeepsTheDocument() throws Exception {
        drv.createIndex(DB, COLL, Doc.of("k", 1), Doc.of("unique", true));
        insert(Doc.of("_id", 1, "k", 1), Doc.of("_id", 2, "k", 2));
        assertThrows(MorphiumDriverException.class, () -> drv.store(DB, COLL, new ArrayList<>(List.of(Doc.of("_id", 1, "k", 2))), null));

        assertThat(byId(1)).containsEntry("k", 1);
    }

    @Test
    void commitsOnTheSameCollectionsInOppositeOrderDoNotDeadlock() throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();

        for (int t = 0; t < 2; t++) {
            int me = t;
            Thread thread = new Thread(() -> {
                try {
                    for (int i = 0; i < 100; i++) {
                        drv.startTransaction(false);
                        String first = me == 0 ? "a" : "b";
                        String second = me == 0 ? "b" : "a";
                        drv.insert(DB, first, new ArrayList<>(List.of(Doc.of("_id", me + "_" + i))), null);
                        drv.insert(DB, second, new ArrayList<>(List.of(Doc.of("_id", me + "_" + i))), null);
                        drv.commitTransaction();
                    }
                } catch (Throwable e) {
                    failure.set(e);
                }
            });
            thread.setDaemon(true);
            threads.add(thread);
            thread.start();
        }

        for (Thread t : threads) {
            t.join(30_000);
            assertThat(t.isAlive()).isFalse();
        }

        assertThat(failure.get()).isNull();
        assertThat(drv.find(DB, "a", Doc.of(), null, null, 0, 0)).hasSize(200);
        assertThat(drv.find(DB, "b", Doc.of(), null, null, 0, 0)).hasSize(200);
    }

    @Test
    void aTransactionNeverStartsOnHalfACommit() throws Exception {
        drv.insert(DB, "a", new ArrayList<>(List.of(Doc.of("_id", 1, "n", 0))), null);

        // enough documents between the two that the copy at the start takes a while
        for (int i = 0; i < 2000; i++) {
            insert(Doc.of("_id", i));
        }

        drv.insert(DB, "b", new ArrayList<>(List.of(Doc.of("_id", 1, "n", 0))), null);
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                for (int n = 1; running.get(); n++) {
                    drv.startTransaction(false);
                    drv.update(DB, "a", Doc.of("_id", 1), null, Doc.of("$set", Doc.of("n", n)), false, false, null, null);
                    drv.update(DB, "b", Doc.of("_id", 1), null, Doc.of("$set", Doc.of("n", n)), false, false, null, null);
                    drv.commitTransaction();
                }
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        writer.start();

        try {
            for (int i = 0; i < 150; i++) {
                drv.startTransaction(false);
                Object a = drv.find(DB, "a", Doc.of(), null, null, 0, 0).get(0).get("n");
                Object b = drv.find(DB, "b", Doc.of(), null, null, 0, 0).get(0).get("n");
                drv.abortTransaction();
                assertThat(a).isEqualTo(b);
            }
        } finally {
            running.set(false);
            writer.join(20_000);
        }

        assertThat(failure.get()).isNull();
    }

    @Test
    void eventOrderIsStateOrderWithAParallelWriterOnTheSameDocument() throws Exception {
        insert(Doc.of("_id", 1, "v", "start"));
        watch(COLL);
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                for (int i = 0; running.get() && i < 500; i++) {
                    set(1, "v", "outside" + i);
                    Thread.sleep(1);
                }
            } catch (Throwable e) {
                failure.set(e);
            }
        });
        writer.start();
        int commits = 0;

        for (int i = 0; i < 300 && commits < 20; i++) {
            drv.startTransaction(false);
            set(1, "v", "tx" + i);

            try {
                drv.commitTransaction();
                commits++;
            } catch (MorphiumDriverException e) {
                assertThat(e.getMongoCode()).isEqualTo(112);
            }
        }

        running.set(false);
        writer.join(20_000);
        drainEvents();
        assertThat(failure.get()).isNull();
        assertThat(commits).isPositive();

        long lastToken = -1;
        String last = null;

        // by resume token: the order in which a resumed stream or a secondary applies them
        for (Map<String, Object> e : events.stream().sorted((x, y) -> token(x).compareTo(token(y))).toList()) {
            last = (String) ((Map<?, ?>) ((Map<?, ?>) e.get("updateDescription")).get("updatedFields")).get("v");
        }

        assertThat(last).isEqualTo(byId(1).get("v"));
    }

    @Test
    void theCommitReportsItsLastSequenceAndCanBeRefusedByAPrecondition() throws Exception {
        insert(Doc.of("_id", 1, "a", 1));
        drv.startTransaction(false);
        set(1, "a", 2);
        var context = drv.getTransactionContext();
        drv.setTransactionContext(null);
        assertThat(byId(1)).containsEntry("a", 1);

        // another thread installs the context, as PoppyDB does for every command of a session
        outside(() -> {
            drv.setTransactionContext(context);
            insert(Doc.of("_id", 2));
            assertThrows(IllegalStateException.class, () -> drv.commitTransaction(() -> {
                throw new IllegalStateException("not primary");
            }));
            assertThat(drv.isTransactionInProgress()).isFalse();
        });
        assertThat(byId(1)).containsEntry("a", 1);
        assertThat(byId(2)).isNull();

        drv.startTransaction(false);
        set(1, "a", 3);
        insert(Doc.of("_id", 2));
        InMemoryDriver.CommitResult result = drv.commitTransaction(() -> { });
        assertThat(result.eventCount()).isEqualTo(2);
        assertThat(result.lastSequence()).isEqualTo(drv.getChangeStreamSequence());
    }

    private static String token(Map<String, Object> event) {
        return (String) ((Map<?, ?>) event.get("_id")).get("_data");
    }

    private void assertRefused(ThrowingRunnable action) {
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, action::run);
        assertThat(e.getMongoCode()).isEqualTo(263);
        assertThat(drv.isTransactionInProgress()).isTrue();
    }

    @Test
    void whatCannotBeUndoneIsRefusedAndTheTransactionStaysUsable() throws Exception {
        insert(Doc.of("_id", 1));
        drv.createIndex(DB, COLL, Doc.of("a", 1), Doc.of("name", "a_1"));
        new CreateCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl("capped").setCapped(true).setSize(100_000).setMax(10).execute();
        drv.startTransaction(false);

        assertRefused(() -> drv.drop(DB, COLL, null));
        assertRefused(() -> new DropIndexesCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL).setIndex("a_1").execute());
        assertRefused(() -> drv.createIndex(DB, COLL, Doc.of("b", 1), Doc.of()));
        assertRefused(() -> drv.insert(DB, "capped", new ArrayList<>(List.of(Doc.of("_id", 1))), null));
        assertRefused(() -> drv.store(DB, "capped", new ArrayList<>(List.of(Doc.of("_id", 1))), null));
        // an index that exists is a no-op, like on mongod
        drv.createIndex(DB, COLL, Doc.of("a", 1), Doc.of("name", "a_1"));
        new CreateIndexesCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL).addIndex(Doc.of("a", 1), Doc.of("name", "a_1")).execute();

        for (String stage : new String[] {"$out", "$merge"}) {
            var aggregate = new AggregateMongoCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl(COLL)
                .setPipeline(List.of(Doc.of(stage, "target")));
            Map<String, Object> answer = drv.readSingleAnswer(drv.sendCommand(aggregate));
            assertThat(answer.get("code")).as(stage + " " + answer).isEqualTo(263);
        }

        assertThat(drv.isTransactionInProgress()).isTrue();
        assertRefused(() -> new CreateUserAdminCommand(drv.getPrimaryConnection(null)).setUserName("u").setPwd("p").setDb("admin").execute());
        insert(Doc.of("_id", 2));
        drv.commitTransaction();
        assertThat(count()).isEqualTo(2);
        assertThat(drv.getIndexes(DB, COLL)).hasSize(2);
    }

    @Test
    void collectionsAndIndexesCreatedInATransactionAppearAtTheCommit() throws Exception {
        watch("fresh");

        for (boolean commit : new boolean[] {false, true}) {
            drv.startTransaction(false);
            new CreateCommand(drv.getPrimaryConnection(null)).setDb(DB).setColl("made").execute();
            drv.createIndex(DB, "fresh", Doc.of("k", 1), Doc.of("unique", true));
            drv.insert(DB, "fresh", new ArrayList<>(List.of(Doc.of("_id", 1, "k", 1))), null);
            outside(() -> {
                assertThat(drv.getCollectionNames(DB)).doesNotContain("made", "fresh");
                assertThat(drv.getIndexes(DB, "fresh")).hasSize(1);
            });

            if (commit) {
                drv.commitTransaction();
            } else {
                drv.abortTransaction();
                assertThat(drv.getCollectionNames(DB)).doesNotContain("made", "fresh");
                assertThat(drv.getIndexes(DB, "fresh")).hasSize(1);
                assertThat(events).isEmpty();
            }
        }

        assertThat(drv.getCollectionNames(DB)).contains("made", "fresh");
        assertThat(drv.insert(DB, "fresh", new ArrayList<>(List.of(Doc.of("_id", 2, "k", 1))), null, false)).hasSize(1);
    }
}
