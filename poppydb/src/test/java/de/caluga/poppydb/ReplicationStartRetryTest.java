package de.caluga.poppydb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.wire.PooledDriver;
import de.caluga.morphium.driver.wire.SingleMongoConnection;
import de.caluga.morphium.driver.wireprotocol.OpMsg;
import de.caluga.morphium.driver.wireprotocol.WireProtocolMessage;
import de.caluga.poppydb.election.AppendEntriesRequest;
import de.caluga.poppydb.election.ElectionManager;

/**
 * Regression test for Finding B of the leadership-hardening task: a follower whose FIRST
 * {@code startReplicationToLeader()} attempt fails must not stay replication-less forever -
 * ElectionManager only re-fires {@code onLeaderDiscovered()} on an actual leader CHANGE, so
 * without an independent retry the follower would need a whole new leader change (a real
 * failover) to get another chance. See PoppyDB's {@code scheduleReplicationRetry}/
 * {@code retryReplicationStart} (1s-doubling backoff capped at 30s), wired from the
 * package-private {@code handleReplicationStartFailure} seam this test drives directly.
 *
 * <p><b>Why a seam, not a port-blocking RS test:</b> the task brief's preferred approach - start
 * a follower pointing at a leader whose port isn't listening yet, so the first attempt fails -
 * was tried first and is empirically NOT viable against the current Morphium client: for the
 * single-host, non-replica-set-configured target {@code ReplicationManager} always uses,
 * {@code PooledDriver.connect()} swallows an unreachable seed internally (deferring to its own
 * background heartbeat reconnection) instead of throwing synchronously. Proof this isn't just a
 * theoretical concern: a port-blocking version of this test was written and PASSED even with
 * {@link PoppyDB#handleReplicationStartFailure} 's retry-scheduling call temporarily disabled -
 * i.e. it passed for a reason having nothing to do with the fix under test, driven entirely by
 * the Morphium client's own reconnection. That result is recorded in task-1-report.md. This test
 * instead drives the exact failure-handling code directly, per the brief's sanctioned fallback.
 *
 * <p>The two tests below are deliberately independent: the first proves the retry-scheduling and
 * "no leader known yet" guard never crash and never fabricate progress when nothing is known
 * about a leader; the second proves that once a leader IS known and reachable, the scheduled
 * retry actually results in live replication. The second test's leader-knowledge is supplied via
 * {@link ElectionManager#handleAppendEntries} (the same public-API injection technique
 * {@link StepdownReplicationTest} established) - which, being the first-ever change of
 * currentLeader, also fires ElectionManager's own {@code onLeaderDiscovered} dispatch once. That
 * dispatch and this test's own scheduled retry both target the same (by-then reachable) leader,
 * so this second test alone cannot prove exclusivity the way the first test's null-leader case
 * does - it verifies the retry chain's wiring end-to-end (guards, re-reading the current leader,
 * eventually-live replication), which is what the brief asks for ("succeeds against a
 * now-reachable leader"), not that the retry was the ONLY possible path to success.
 */
@Tag("server")
public class ReplicationStartRetryTest {

    private static final AtomicInteger MSG_ID = new AtomicInteger(1);

    /** Started nodes, shut down in reverse start order on teardown. */
    private final List<PoppyDB> nodes = new ArrayList<>();

    @AfterEach
    public void tearDown() {
        for (int i = nodes.size() - 1; i >= 0; i--) {
            try {
                nodes.get(i).shutdown();
            } catch (Exception ignored) {
            }
        }
        nodes.clear();
    }

    // ---- RS bootstrap helpers (pattern of UserFailoverTest / StepdownReplicationTest) ----

    private int nextPort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private void startServer(PoppyDB srv, int port) throws Exception {
        nodes.add(srv);
        srv.start();
        long deadline = System.currentTimeMillis() + 10_000;
        while (true) {
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("localhost", port), 250);
                return;
            } catch (Exception e) {
                if (System.currentTimeMillis() > deadline) {
                    throw e;
                }
                Thread.sleep(50);
            }
        }
    }

    /** Poll a condition with generous timeout - replication/retry is asynchronous, never fixed-sleep. */
    private boolean poll(long timeoutMs, Callable<Boolean> condition) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (Boolean.TRUE.equals(condition.call())) {
                return true;
            }
            Thread.sleep(100);
        }
        return false;
    }

    // ---- wire helpers --------------------------------------------------------------------

    /** Send one OP_MSG command over a raw socket to a node and return the reply's first document. */
    private Map<String, Object> command(int port, Map<String, Object> cmd) throws Exception {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress("localhost", port), 2000);
            sock.setSoTimeout(15_000);
            OpMsg msg = new OpMsg();
            msg.setMessageId(MSG_ID.incrementAndGet());
            msg.setFlags(0);
            msg.setFirstDoc(cmd);
            sock.getOutputStream().write(msg.bytes());
            sock.getOutputStream().flush();
            OpMsg reply = (OpMsg) WireProtocolMessage.parseFromStream(sock.getInputStream());
            return reply.getFirstDoc();
        }
    }

    private double okOf(Map<String, Object> reply) {
        Object v = reply.get("ok");
        return v instanceof Number ? ((Number) v).doubleValue() : 0.0;
    }

    /**
     * Real SCRAM client login against ONE specific node (modeled on {@link UserFailoverTest}):
     * SingleMongoConnection performs the SCRAM handshake during connect, and the server verifies
     * it against its own local admin.system.users. True iff the handshake succeeds.
     */
    private boolean scramLoginWorks(int port, String user, String password) {
        PooledDriver carrier = new PooledDriver();
        carrier.setConnectionTimeout(3000);
        SingleMongoConnection con = new SingleMongoConnection();
        con.setCredentials("admin", user, password);
        try {
            con.connect(carrier, "localhost", port);
            return true;
        } catch (Exception e) {
            return false;
        } finally {
            try {
                con.close();
            } catch (Exception ignored) {
            }
            try {
                carrier.close();
            } catch (Exception ignored) {
            }
        }
    }

    // ---- tests -----------------------------------------------------------------------------

    /**
     * A scheduled retry that fires while no leader is known yet must safely no-op (never crash,
     * never fabricate a ReplicationManager) - {@code retryReplicationStart}'s
     * {@code electionManager.getCurrentLeader() == null} guard.
     */
    @Test
    public void scheduledRetryIsSafeNoOpWhenNoLeaderIsKnown() throws Exception {
        int followerPort = nextPort();
        int fakeLeaderPort = nextPort(); // never bound - address is never dialed, guard bails first
        String fakeLeaderAddress = "localhost:" + fakeLeaderPort;
        String followerAddress = "localhost:" + followerPort;
        List<String> hosts = List.of(fakeLeaderAddress, followerAddress);
        Map<String, Integer> prio = Map.of(fakeLeaderAddress, 100, followerAddress, 50);

        PoppyDB follower = new PoppyDB(followerPort, "localhost", 20, 5);
        follower.configureReplicaSet("rsRetryNoLeader", hosts, prio, true, null);
        startServer(follower, followerPort);

        assertNull(follower.getElectionManager().getCurrentLeader(), "sanity: no leader known yet");
        assertNull(follower.getReplicationManagerForTest(), "sanity: nothing replicating yet");

        ReplicationManager dummy = new ReplicationManager(follower.getDriver(), "localhost", fakeLeaderPort);
        follower.handleReplicationStartFailure(fakeLeaderAddress, dummy,
                new Exception("simulated Finding B failure"), PoppyDB.REPLICATION_RETRY_INITIAL_DELAY_MS);

        // Wait past the scheduled retry (fires at +1s) - it must find no leader known and no-op,
        // not crash and not have connected to anything.
        Thread.sleep(PoppyDB.REPLICATION_RETRY_INITIAL_DELAY_MS + 500);
        assertNull(follower.getReplicationManagerForTest(),
                "retry must stay a no-op while no leader is known - nothing to connect to");
    }

    /**
     * The Finding B scenario itself: a simulated failed first attempt schedules a retry: once a
     * leader is known and reachable, the retry chain results in live replication without this
     * test ever calling {@code startReplicationToLeader} a second time itself - only PoppyDB's
     * own retry does that.
     */
    @Test
    public void followerRetriesFailedReplicationStartAndEventuallyReplicates() throws Exception {
        int leaderPort = nextPort();
        int followerPort = nextPort();
        String leaderAddress = "localhost:" + leaderPort;
        String followerAddress = "localhost:" + followerPort;
        List<String> hosts = List.of(leaderAddress, followerAddress);
        Map<String, Integer> prio = Map.of(leaderAddress, 100, followerAddress, 50);

        // Leader up first and reachable throughout - static (non-election) mode, so it never
        // runs its own ElectionManager and can't independently send follower a heartbeat outside
        // the one injected below.
        PoppyDB leader = new PoppyDB(leaderPort, "localhost", 20, 5);
        leader.configureReplicaSet("rsRetrySucceeds", hosts, prio);
        startServer(leader, leaderPort);
        assertTrue(leader.isPrimary(), "leader must be primary (higher static-mode priority)");

        PoppyDB follower = new PoppyDB(followerPort, "localhost", 20, 5);
        follower.configureReplicaSet("rsRetrySucceeds", hosts, prio, true, null);
        startServer(follower, followerPort);

        ElectionManager followerEm = follower.getElectionManager();
        assertNotNull(followerEm, "follower must have an ElectionManager in election mode");
        assertNull(follower.getReplicationManagerForTest(), "no replication attempted yet");

        // Simulate that a first attempt against leaderAddress already failed (Finding B's catch
        // block, driven directly) - schedules a retry for +1s.
        ReplicationManager dummy = new ReplicationManager(follower.getDriver(), "localhost", leaderPort);
        follower.handleReplicationStartFailure(leaderAddress, dummy,
                new Exception("simulated Finding B failure"), PoppyDB.REPLICATION_RETRY_INITIAL_DELAY_MS);
        assertNull(follower.getReplicationManagerForTest(),
                "the simulated failure itself must not have started anything");

        // Make the leader resolvable via ElectionManager so the retry's re-read of
        // getCurrentLeader() has something to find - see the class javadoc for the caveat this
        // also fires ElectionManager's own onLeaderDiscovered dispatch once.
        long term = followerEm.getCurrentTerm();
        followerEm.handleAppendEntries(AppendEntriesRequest.heartbeat(term, leaderAddress, 0, 0, 0));

        Map<String, Object> createReply = command(leaderPort, Doc.of(
                "createUser", "retry-user", "pwd", "retry-pw", "roles", List.of(Map.of("role", "read", "db", "admin")), "$db", "admin"));
        assertEquals(1.0, okOf(createReply), "createUser on the leader must succeed: " + createReply);

        assertTrue(poll(30_000, () -> follower.getReplicationManagerForTest() != null),
                "the follower must end up replicating from the leader");
        assertTrue(poll(30_000, () -> scramLoginWorks(followerPort, "retry-user", "retry-pw")),
                "a user created on the leader must replicate to the follower");
    }

    // ---- liveness-probe tests (silently-dead replication start, see PoppyDB.probeReplicationLiveness) ----

    /**
     * Sets up a follower with a REAL, successfully started ReplicationManager against a reachable
     * leader (so {@code start()} does not throw and {@code isWatchLive()} is genuinely true at
     * first), then forces {@code watchLive} back to false via the existing
     * {@link ReplicationManager#setWatchLiveForTest} hook - reproducing, without depending on
     * actually reaching an unreachable port, the exact state a swallowed-connect-failure leaves
     * behind: a live-looking, non-null ReplicationManager whose watch never registered.
     */
    private PoppyDB startLeaderAndConnectedFollower(String rsName, int leaderPort, int followerPort) throws Exception {
        String leaderAddress = "localhost:" + leaderPort;
        String followerAddress = "localhost:" + followerPort;
        List<String> hosts = List.of(leaderAddress, followerAddress);
        Map<String, Integer> prio = Map.of(leaderAddress, 100, followerAddress, 50);

        PoppyDB leader = new PoppyDB(leaderPort, "localhost", 20, 5);
        leader.configureReplicaSet(rsName, hosts, prio);
        startServer(leader, leaderPort);

        PoppyDB follower = new PoppyDB(followerPort, "localhost", 20, 5);
        follower.configureReplicaSet(rsName, hosts, prio, true, null);
        startServer(follower, followerPort);

        ElectionManager followerEm = follower.getElectionManager();
        long term = followerEm.getCurrentTerm();
        followerEm.handleAppendEntries(AppendEntriesRequest.heartbeat(term, leaderAddress, 0, 0, 0));

        assertTrue(poll(30_000, () -> follower.getReplicationManagerForTest() != null),
                "sanity: follower must actually start replicating from the leader first");
        return follower;
    }

    /**
     * The core fix under test: a probe firing against a same-instance ReplicationManager whose
     * watch never (or no longer) registered must tear it down and feed the retry chain - proven
     * end-to-end by observing the RM go null and then a fresh one reappear once the retry re-dials
     * the (still perfectly reachable) leader.
     */
    @Test
    public void probeTearsDownNeverLiveReplicationManagerAndSchedulesRetry() throws Exception {
        int leaderPort = nextPort();
        int followerPort = nextPort();
        PoppyDB follower = startLeaderAndConnectedFollower("rsProbeDead", leaderPort, followerPort);
        String leaderAddress = "localhost:" + leaderPort;

        ReplicationManager live = follower.getReplicationManagerForTest();
        assertNotNull(live, "sanity: real replication is up before the probe runs");
        // Simulate the swallowed-connect-failure end state: the watch is not live AND it never
        // registered at all. Both matter - this RM really connected, so its watchGeneration is
        // >= 1 and must be reset too, otherwise we'd be simulating a transient watch gap (which
        // the probe must IGNORE, see probeNoOpsDuringTransientWatchGap below), not a
        // never-came-up connection.
        // Re-simulated until the probe actually sees the simulated state, because the
        // simulation fights the manager's own machinery: setWatchLiveForTest(false) is exactly
        // what provokes the watch-retry loop to re-register, and every registration bumps
        // watchGeneration back above 0 - which makes probeReplicationLiveness take its
        // hasWatchEverRegistered() early return and tear nothing down. Losing that race is not
        // a failure of the code under test, it just means we never got to exercise it.
        //
        // This weakens nothing: the probe still MUST tear the target down, and a probe that
        // stopped doing so fails here after exhausting the attempts. What the loop removes is
        // load dependence - the single-shot version passed locally and failed on the busy test
        // runner, twice.
        boolean tornDown = false;

        for (int attempt = 0; attempt < 20 && !tornDown; attempt++) {
            live.setWatchLiveForTest(false);
            live.watchGeneration.set(0);
            follower.probeReplicationLiveness(leaderAddress, live);
            tornDown = !live.running.get();
        }

        // Asserting the target was actually STOPPED is strictly more than the original null
        // check on the field verified - that one also passed for a probe which cleared the
        // field while leaving the manager running, i.e. leaking it. Both properties asserted
        // here are monotonic (stopping never un-stops, the probe target is never re-assigned),
        // so neither can race the retry that installs a fresh manager 1s later.
        assertTrue(tornDown, "a never-live probe target must be stopped by the probe");
        assertNotSame(live, follower.getReplicationManagerForTest(),
                "a never-live probe target must no longer be the assigned ReplicationManager");

        // ... and the backoff retry chain it feeds must re-establish replication against the
        // still-reachable leader without any further test intervention.
        assertTrue(poll(30_000, () -> {
            ReplicationManager rm = follower.getReplicationManagerForTest();
            return rm != null && rm != live;
        }), "the retry chain fed by the probe must reconnect with a fresh ReplicationManager");
    }

    /**
     * A probe firing while the target ReplicationManager's watch IS live must no-op: nothing is
     * torn down, the same instance stays assigned.
     */
    @Test
    public void probeNoOpsWhenWatchIsLive() throws Exception {
        int leaderPort = nextPort();
        int followerPort = nextPort();
        PoppyDB follower = startLeaderAndConnectedFollower("rsProbeLive", leaderPort, followerPort);
        String leaderAddress = "localhost:" + leaderPort;

        ReplicationManager live = follower.getReplicationManagerForTest();
        assertTrue(poll(10_000, live::isWatchLive), "sanity: watch must be live against a real reachable leader");

        follower.probeReplicationLiveness(leaderAddress, live);

        assertTrue(follower.getReplicationManagerForTest() == live,
                "a live probe target must be left running untouched");
    }

    /**
     * 2026-08-06 review finding: {@code watchLive} routinely drops to false between two watch
     * sessions (the watch loop's finally block) - a probe sampling exactly such a gap must NOT
     * tear down a ReplicationManager whose connection did come up (watchGeneration >= 1 proves
     * a watch registered at least once). Before the fix the probe checked the instantaneous
     * {@code isWatchLive()} and this test fails with the RM torn down and replaced.
     */
    @Test
    public void probeNoOpsDuringTransientWatchGap() throws Exception {
        int leaderPort = nextPort();
        int followerPort = nextPort();
        PoppyDB follower = startLeaderAndConnectedFollower("rsProbeGap", leaderPort, followerPort);
        String leaderAddress = "localhost:" + leaderPort;

        ReplicationManager live = follower.getReplicationManagerForTest();
        assertTrue(poll(10_000, () -> live.watchGeneration.get() >= 1),
                "sanity: the watch must have registered at least once against a real leader");
        live.setWatchLiveForTest(false); // transient gap: not live right now, but it WAS live

        follower.probeReplicationLiveness(leaderAddress, live);

        assertTrue(follower.getReplicationManagerForTest() == live,
                "a transient watch gap must not get a healthy ReplicationManager torn down");
    }

    /**
     * A probe firing after its target ReplicationManager was already superseded (a newer
     * leadership/discovery transition replaced it) must no-op - it must never tear down whatever
     * is CURRENTLY assigned just because the instance it was originally scheduled for is stale.
     */
    @Test
    public void probeNoOpsWhenReplicationManagerWasReplaced() throws Exception {
        int leaderPort = nextPort();
        int followerPort = nextPort();
        PoppyDB follower = startLeaderAndConnectedFollower("rsProbeReplaced", leaderPort, followerPort);
        String leaderAddress = "localhost:" + leaderPort;

        ReplicationManager current = follower.getReplicationManagerForTest();
        ReplicationManager stale = new ReplicationManager(follower.getDriver(), "localhost", leaderPort);

        follower.probeReplicationLiveness(leaderAddress, stale);

        assertTrue(follower.getReplicationManagerForTest() == current,
                "a probe for a superseded instance must not touch the currently assigned one");
    }
}
