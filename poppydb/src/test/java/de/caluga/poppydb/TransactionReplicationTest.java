package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.commands.DeleteMongoCommand;
import de.caluga.morphium.driver.commands.InsertMongoCommand;
import de.caluga.morphium.driver.commands.UpdateMongoCommand;
import de.caluga.morphium.driver.wire.MongoConnection;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.poppydb.election.ElectionConfig;

/** #599: a secondary applies the writes of a commit as a whole. */
@Tag("server")
public class TransactionReplicationTest {

    private static final String DB = "txrepl";

    private PoppyDB primary;
    private PoppyDB secondary;
    private PooledDriver driver;

    private static ElectionConfig fastElections() {
        return new ElectionConfig().setElectionTimeoutMinMs(2000).setElectionTimeoutMaxMs(4000).setHeartbeatIntervalMs(250)
                .setPriorityTakeoverEnabled(false);
    }

    @BeforeEach
    public void setup() throws Exception {
        int port1 = TestPorts.next();
        int port2 = TestPorts.next();
        var hosts = List.of("localhost:" + port1, "localhost:" + port2);
        var prio = Map.of("localhost:" + port1, 300, "localhost:" + port2, 100);
        primary = new PoppyDB(port1, "localhost", 50, 60);
        secondary = new PoppyDB(port2, "localhost", 50, 60);
        primary.configureReplicaSet("rsAt", hosts, prio, true, fastElections());
        secondary.configureReplicaSet("rsAt", hosts, prio, true, fastElections());

        for (PoppyDB node : List.of(primary, secondary)) {
            node.start();
        }

        for (int port : new int[] {port1, port2}) {
            await(() -> {
                try (Socket s = new Socket()) {
                    s.connect(new InetSocketAddress("localhost", port), 250);
                    return true;
                } catch (Exception e) {
                    return false;
                }
            }, "server on port " + port);
        }

        await(primary::isPrimary, "node 1 is primary");
        await(() -> secondary.getStats().get("replication") instanceof Map<?, ?> r && Boolean.TRUE.equals(r.get("initialSyncComplete")),
                "initial sync of the secondary");
        driver = new PooledDriver();
        driver.setHostSeed("localhost:" + port1, "localhost:" + port2);
        driver.setReplicaSet(true);
        driver.setMaxWaitTime(60_000);
        driver.setServerSelectionTimeout(30_000);
        driver.connect();
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (driver != null) {
            driver.close();
        }

        secondary.shutdown();
        primary.shutdown();
    }

    private static void await(java.util.concurrent.Callable<Boolean> condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;

        while (!condition.call()) {
            assertTrue(System.currentTimeMillis() < deadline, "timeout: " + what);
            Thread.sleep(20);
        }
    }

    private interface Writes {
        void run(MongoConnection con) throws Exception;
    }

    private void write(Writes writes) throws Exception {
        MongoConnection con = driver.getPrimaryConnection(null);

        try {
            writes.run(con);
        } finally {
            driver.releaseConnection(con);
        }
    }

    private void insert(String coll, int from, int count, Object value) throws Exception {
        List<Map<String, Object>> docs = new ArrayList<>(count);

        for (int i = from; i < from + count; i++) {
            docs.add(Doc.of("_id", i, "v", value));
        }

        write(con -> new InsertMongoCommand(con).setDb(DB).setColl(coll).setDocuments(docs).execute());
    }

    private List<Map<String, Object>> onSecondary(String coll) throws Exception {
        return secondary.getDriver().find(DB, coll, Doc.of(), null, null, 0, 0);
    }

    /** reads the collection of the secondary while {@code action} runs, until {@code done}; returns every state seen */
    private Set<String> statesDuring(String coll, java.util.concurrent.Callable<Boolean> done, Writes action) throws Exception {
        Set<String> seen = ConcurrentHashMap.newKeySet();
        AtomicBoolean stop = new AtomicBoolean();
        Thread reader = new Thread(() -> {
            while (!stop.get()) {
                try {
                    var docs = onSecondary(coll);
                    var values = docs.stream().map(d -> String.valueOf(d.get("v"))).distinct().sorted().toList();
                    seen.add(docs.size() + " " + values);
                } catch (Exception e) {
                    seen.add(e.toString());
                }
            }
        });
        reader.start();

        try {
            write(action);
            await(done, "the secondary has the commit");
        } finally {
            stop.set(true);
            reader.join();
        }

        return seen;
    }

    @Test
    public void aCommitAppearsAsAWholeAndAnAbortNotAtAll() throws Exception {
        int n = 5000;
        insert("c", 0, n, "old");
        await(() -> onSecondary("c").size() == n, "the documents");
        driver.startTransaction(false);
        insert("c", n, n, "new");
        driver.abortTransaction();
        driver.startTransaction(false);
        write(con -> new UpdateMongoCommand(con).setDb(DB).setColl("c")
                .addUpdate(Doc.of("q", Doc.of(), "u", Doc.of("$set", Doc.of("v", "new")), "multi", true)).execute());
        write(con -> new DeleteMongoCommand(con).setDb(DB).setColl("c").addDelete(Doc.of("q", Doc.of("_id", 0), "limit", 1)).execute());
        insert("c", n, 1000, "new");
        Set<String> seen = statesDuring("c", () -> onSecondary("c").size() == n + 999, con -> driver.commitTransaction());
        assertTrue(Set.of(n + " [old]", (n + 999) + " [new]").containsAll(seen), seen.toString());
        assertEquals((n + 999) + " [new]", onSecondary("c").size() + " " + onSecondary("c").stream().map(d -> d.get("v")).distinct().toList());
    }

    /** more events than the replay buffer of the primary holds, and several collections */
    @Test
    public void aLargeCommitArrives() throws Exception {
        primary.getDriver().setChangeStreamHistoryLimit(1000);
        insert("big", 0, 1, "old");
        await(() -> onSecondary("big").size() == 1, "the document");
        driver.startTransaction(false);
        insert("big", 1, 4000, "new");
        insert("other", 0, 10, "new");
        driver.commitTransaction();
        await(() -> onSecondary("big").size() == 4001 && onSecondary("other").size() == 10, "the commit");
        insert("big", 9000, 1, "after");
        await(() -> onSecondary("big").size() == 4002, "replication goes on");
    }

    /** the unique values of two documents are swapped by deleting and inserting: only the end state is applicable */
    @Test
    public void aUniqueIndexIsCheckedAgainstTheEndState() throws Exception {
        primary.getDriver().createIndex(DB, "u", Doc.of("v", 1), Doc.of("unique", true));
        insert("u", 1, 1, "a");
        insert("u", 2, 1, "b");
        await(() -> onSecondary("u").size() == 2, "the documents");
        driver.startTransaction(false);
        write(con -> new DeleteMongoCommand(con).setDb(DB).setColl("u").addDelete(Doc.of("q", Doc.of(), "limit", 0)).execute());
        insert("u", 1, 1, "b");
        insert("u", 2, 1, "a");
        driver.commitTransaction();
        await(() -> onSecondary("u").stream().map(d -> d.get("_id") + "" + d.get("v")).sorted().toList().equals(List.of("1b", "2a")),
                "the swap");
    }
}
