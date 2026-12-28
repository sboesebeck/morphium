package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.election.AppendEntriesResponse;
import de.caluga.poppydb.election.ElectionConfig;
import de.caluga.poppydb.election.ElectionManager;
import de.caluga.poppydb.election.VoteResponse;

/**
 * #597: the replication coordinator belongs to a leadership, from the moment isLeader() is true
 * until that leadership ends - also while the leadership callback is still waiting for the PoppyDB
 * monitor. The test holds that monitor to keep the callback waiting, and it plays the two other
 * members of the set itself, so it decides when an election can be won.
 */
@Tag("server")
public class LeadershipWindowTest {

    private final ExecutorService network = Executors.newSingleThreadExecutor();
    private final AtomicBoolean grantVotes = new AtomicBoolean(false);
    private PoppyDB db;
    private ElectionManager election;
    private int port;

    @AfterEach
    public void tearDown() {
        if (db != null) {
            db.shutdown();
        }
        network.shutdownNow();
    }

    /** A started member of a set of three; the other two exist only as answers of this test. */
    private void startMember() throws Exception {
        port = TestPorts.next();
        List<String> hosts = List.of("localhost:" + port, "localhost:" + TestPorts.next(),
                "localhost:" + TestPorts.next());
        ElectionConfig config = new ElectionConfig().setElectionTimeoutMinMs(200).setElectionTimeoutMaxMs(400)
                .setHeartbeatIntervalMs(50);
        db = new PoppyDB(port, "localhost", 10, 5);
        db.configureReplicaSet("rsWindow", hosts, Map.of(hosts.get(0), 100, hosts.get(1), 50, hosts.get(2), 50),
                true, config);
        // waits for an election that nobody can win yet
        db.start();
        election = db.getElectionManager();
        election.setSendVoteRequest((peer, request) -> network.execute(() -> {
            if (grantVotes.get()) {
                election.handleVoteResponse(peer, request,
                        new VoteResponse(request.getTerm(), true, peer));
            }
        }));
        election.setSendAppendEntries((peer, request) -> network.execute(() ->
                election.handleAppendEntriesResponse(peer,
                        new AppendEntriesResponse(request.getTerm(), true).setFollowerId(peer))));
    }

    private static void await(BooleanSupplier condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    private Socket send(Object w, long wtimeout) throws Exception {
        Socket sock = new Socket();
        sock.connect(new InetSocketAddress("localhost", port), 2000);
        sock.setSoTimeout(5_000);
        OpMsg msg = new OpMsg();
        msg.setMessageId(1);
        msg.setFirstDoc(Doc.of("insert", "docs", "$db", "gh597", "documents", List.of(Doc.of("v", 1)),
                "writeConcern", Doc.of("w", w, "wtimeout", wtimeout)));
        sock.getOutputStream().write(msg.bytes());
        sock.getOutputStream().flush();
        return sock;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> writeConcernError(Socket sock) throws Exception {
        Map<String, Object> reply = ((OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream()))
                .getFirstDoc();
        assertEquals(1.0, ((Number) reply.get("ok")).doubleValue(), "the write was executed: " + reply);
        return (Map<String, Object>) reply.get("writeConcernError");
    }

    @Test
    @Timeout(90)
    public void coordinatorIsThereWhenTheNodeIsLeader() throws Exception {
        startMember();

        synchronized (db) {
            grantVotes.set(true);
            await(election::isLeader, "the node to win the election");

            try (Socket sock = send(5, 500)) {
                Map<String, Object> wce = writeConcernError(sock);
                assertNotNull(wce, "w:5 in a set of three was answered as a plain success");
                assertEquals(64, ((Number) wce.get("code")).intValue(), "error: " + wce);
            }
        }
    }

    @Test
    @Timeout(90)
    public void everyLeadershipHasItsOwnCoordinator() throws Exception {
        startMember();
        grantVotes.set(true);
        await(() -> election.isLeader() && db.getReplicationCoordinator() != null, "the first leadership");
        // let the callback of the first leadership finish before the monitor is taken
        await(() -> db.isPrimary() && db.getPrimaryHost() != null, "the first leadership callback");
        ReplicationCoordinator first = db.getReplicationCoordinator();
        // a live secondary that never gets anywhere: the wait can only end with the leadership
        first.reportProgress("localhost:1", -1);

        try (Socket sock = send(3, 60_000)) {
            await(() -> ((Number) first.getWaitStats().get("waiting")).intValue() == 1, "the write to wait");

            synchronized (db) {
                grantVotes.set(false);
                election.stepDown(0, 0, true);
                assertNull(db.getReplicationCoordinator(), "no leadership, no coordinator");
                grantVotes.set(true);
                await(election::isLeader, "the second leadership");

                Map<String, Object> wce = writeConcernError(sock);
                assertNotNull(wce, "the wait of the ended leadership");
                assertEquals(189, ((Number) wce.get("code")).intValue(), "error: " + wce);
                assertNotNull(db.getReplicationCoordinator(), "the new leadership has a coordinator");
                assertNotSame(first, db.getReplicationCoordinator(), "and it is its own one");
            }
        }
    }

    /** #609: nobody has reported to this new primary yet; the write waits for its wtimeout, not for 100 ms */
    @Test
    @Timeout(90)
    public void aNewLeaderWaitsForTheWtimeoutBeforeItGivesUp() throws Exception {
        startMember();
        grantVotes.set(true);
        await(() -> election.isLeader() && db.isPrimary() && db.getPrimaryHost() != null, "the leadership");
        long startedAtMs = System.currentTimeMillis();

        try (Socket sock = send(2, 1_000)) {
            Map<String, Object> wce = writeConcernError(sock);
            assertNotNull(wce, "nobody acknowledged");
            assertEquals(64, ((Number) wce.get("code")).intValue(), "error: " + wce);
            long waited = System.currentTimeMillis() - startedAtMs;
            assertTrue(waited >= 1_000, "given up after " + waited + " ms");
        }
    }

    /** A leader body that runs after its leadership has ended must not leave a coordinator behind. */
    @Test
    @Timeout(90)
    public void lateLeaderBodyOnAFollowerCreatesNoCoordinator() throws Exception {
        startMember();
        assertEquals(false, election.isLeader());

        db.onLeadershipChangeSynchronized(true, db.applyLeadershipFlip(true));

        assertNull(db.getReplicationCoordinator());
    }
}
