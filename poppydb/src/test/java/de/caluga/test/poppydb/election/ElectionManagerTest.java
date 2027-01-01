package de.caluga.test.poppydb.election;

import de.caluga.poppydb.election.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ElectionManager.
 */
public class ElectionManagerTest {

    private static final Logger log = LoggerFactory.getLogger(ElectionManagerTest.class);

    private List<ElectionManager> managers = new ArrayList<>();

    @AfterEach
    void cleanup() {
        for (ElectionManager manager : managers) {
            try {
                manager.stop();
            } catch (Exception e) {
                // ignore
            }
        }
        managers.clear();
    }

    @Test
    void testSingleNodeAutoElect() throws Exception {
        log.info("Testing single node auto-election");

        // Single node cluster should auto-elect as leader
        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(50)
                .setElectionTimeoutMaxMs(100);

        List<String> hosts = List.of("localhost:27017");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        CountDownLatch leaderLatch = new CountDownLatch(1);
        manager.setOnLeadershipChange(isLeader -> {
            if (isLeader) {
                log.info("Node became leader");
                leaderLatch.countDown();
            }
        });

        manager.start();

        // Should become leader quickly (single node)
        assertTrue(leaderLatch.await(5, TimeUnit.SECONDS), "Should become leader");
        assertEquals(ElectionState.LEADER, manager.getState());
        assertTrue(manager.isLeader());
        assertEquals("localhost:27017", manager.getCurrentLeader());
    }

    @Test
    void testVoteRequestGranted() throws Exception {
        log.info("Testing vote request - vote granted");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(1000)  // Long timeout to prevent auto-election
                .setElectionTimeoutMaxMs(2000);

        List<String> hosts = List.of("localhost:27017", "localhost:27018", "localhost:27019");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        manager.start();

        // Wait a bit for initialization
        Thread.sleep(50);

        // Manager should be follower (hasn't timed out yet)
        assertEquals(ElectionState.FOLLOWER, manager.getState());

        // Send vote request from another node with higher term
        VoteRequest request = new VoteRequest(1, "localhost:27018", 0, 0);
        VoteResponse response = manager.handleVoteRequest(request);

        assertTrue(response.isVoteGranted(), "Vote should be granted");
        assertEquals(1, response.getTerm());
    }

    @Test
    void testVoteRequestDeniedLowerTerm() throws Exception {
        log.info("Testing vote request - denied due to lower term");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(1000)
                .setElectionTimeoutMaxMs(2000);

        List<String> hosts = List.of("localhost:27017", "localhost:27018");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        manager.start();
        Thread.sleep(50);

        // First, update manager's term by handling a higher term vote request
        VoteRequest request1 = new VoteRequest(5, "localhost:27018", 0, 0);
        manager.handleVoteRequest(request1);
        assertEquals(5, manager.getCurrentTerm());

        // Now try with lower term - should be denied
        VoteRequest request2 = new VoteRequest(3, "localhost:27019", 0, 0);
        VoteResponse response = manager.handleVoteRequest(request2);

        assertFalse(response.isVoteGranted(), "Vote should be denied for lower term");
        assertEquals(5, response.getTerm());
    }

    @Test
    void testVoteRequestDeniedAlreadyVoted() throws Exception {
        log.info("Testing vote request - denied because already voted");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(1000)
                .setElectionTimeoutMaxMs(2000);

        List<String> hosts = List.of("localhost:27017", "localhost:27018", "localhost:27019");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        manager.start();
        Thread.sleep(50);

        // Vote for first candidate
        VoteRequest request1 = new VoteRequest(1, "localhost:27018", 0, 0);
        VoteResponse response1 = manager.handleVoteRequest(request1);
        assertTrue(response1.isVoteGranted(), "First vote should be granted");

        // Second candidate in same term should be denied
        VoteRequest request2 = new VoteRequest(1, "localhost:27019", 0, 0);
        VoteResponse response2 = manager.handleVoteRequest(request2);
        assertFalse(response2.isVoteGranted(), "Second vote in same term should be denied");
    }

    @Test
    void testPriorityDenialDoesNotStarveOwnElectionTimer() throws Exception {
        log.info("Testing that repeated priority-denied vote requests don't push back our own candidacy");

        // Reproduces a real 42s (vs. the ~8s typical) election observed on poppydb.fritz.box
        // during the 6.3.0 pre-release full suite run: a lower-priority node's timeout fired
        // first and it kept retrying with a new term every ~8s; each retry - though correctly
        // denied here on priority grounds - was resetting the denier's own election timer,
        // repeatedly deferring the very candidacy the priority check exists to protect.
        //
        // Design note (2026-08-07, after THREE flaky iterations of this test - see git history):
        // any shape that OBSERVES the CANDIDATE state is inherently racy, because under a
        // continuous barrage CANDIDATE is a transient state by design: becomeCandidate() bumps
        // our term to k+1, and the barrage's next-but-one request (term k+2 > k+1) legitimately
        // knocks us back to FOLLOWER via the higher-term becomeFollower() path within one or two
        // sender periods. Polling getState() - or re-asserting it after the poll - races that
        // ~30-60ms window (attempts 1 and 2 died of exactly this). Attempt 3's measured 2/20
        // local flake was subtler still: its "deniedCount > 5" sanity check raced the fix
        // WORKING - on a low timeout draw the node turned candidate after exactly 5 denials,
        // the poll stopped the sender, and the sanity check failed the test even though the
        // election behavior was perfect (surefire logs show "became CANDIDATE at term 6" at
        // ~0.19s in both failures).
        //
        // So: don't observe the state at all. The invariant is "the node STARTS ITS OWN
        // ELECTION while denials are still arriving", and starting an election has a positive,
        // latching, production-visible signal - becomeCandidate() calls requestVotes(), which
        // invokes the sendVoteRequest callback for every peer. Counting down a latch there
        // cannot be un-rung by the (correct) subsequent demotion, needs no poll, and needs no
        // tuned window: with the fix it fires ~one election timeout after start(); with the bug
        // the barrage (30ms cadence, far below the ~325ms minimum effective timeout) resets the
        // timer forever and the latch deterministically never fires within the generous await.
        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(300)
                .setElectionTimeoutMaxMs(400)
                .setElectionPriority(75);  // effective timeout ~325-425ms (priority adds 25ms)

        List<String> hosts = List.of("localhost:27017", "localhost:27018", "localhost:27019");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        AtomicInteger deniedCount = new AtomicInteger(0);
        AtomicInteger grantedCount = new AtomicInteger(0);

        // Fires (once per peer) as soon as the node starts its own election round. Since
        // PreVote (#306), the FIRST outgoing vote request of a round is the PreVote probe,
        // sent while still FOLLOWER (PreVote deliberately never leaves that state - the term
        // increment and CANDIDATE transition only happen after a pre-granted majority). The
        // invariant this test protects is unchanged: the node STARTS ITS OWN election round
        // while denials are still arriving - the positive, latching signal is still the
        // sendVoteRequest callback. Capture the denial count and the request as they were at
        // that exact moment (the callback runs under the state lock) - asserting on live state
        // afterwards would race the barrage-driven updates.
        CountDownLatch candidacyLatch = new CountDownLatch(1);
        AtomicInteger denialsAtCandidacy = new AtomicInteger(-1);
        AtomicReference<ElectionState> stateAtCandidacy = new AtomicReference<>();
        AtomicReference<VoteRequest> firstOutgoingRequest = new AtomicReference<>();
        manager.setSendVoteRequest((peer, req) -> {
            denialsAtCandidacy.compareAndSet(-1, deniedCount.get());
            stateAtCandidacy.compareAndSet(null, manager.getState());
            firstOutgoingRequest.compareAndSet(null, req);
            candidacyLatch.countDown();
        });

        manager.start();
        assertEquals(ElectionState.FOLLOWER, manager.getState());

        // A lower-priority peer (localhost:27019) repeatedly starts a new election, term by
        // term, every 30ms - continuously, much faster than our own election timeout, for the
        // whole duration of the await below. Before the fix, each denied request still reset
        // our timer via becomeFollower(), so this barrage postponed our own candidacy for as
        // long as it kept arriving.
        AtomicBoolean keepDenying = new AtomicBoolean(true);
        Thread denialSender = new Thread(() -> {
            int term = 1;
            while (keepDenying.get()) {
                try {
                    VoteRequest request = new VoteRequest(term++, "localhost:27019", 0, 0, 50);
                    VoteResponse response = manager.handleVoteRequest(request);
                    if (response.isVoteGranted()) {
                        grantedCount.incrementAndGet();
                    } else {
                        deniedCount.incrementAndGet();
                    }
                    Thread.sleep(30);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "denial-sender");
        denialSender.start();
        boolean becameCandidate;
        try {
            becameCandidate = candidacyLatch.await(5, TimeUnit.SECONDS);
        } finally {
            keepDenying.set(false);
            denialSender.join(2000);
        }

        assertTrue(becameCandidate,
                "Node should have started its own election despite continuous lower-priority vote requests");
        // Since PreVote (#306) an election round opens with a PreVote probe sent from FOLLOWER
        // state - reaching CANDIDATE (and bumping the term) requires a pre-granted majority,
        // which this test's silent peers never provide. The pre-#306 assertion (first request
        // sent from CANDIDATE state) is therefore intentionally inverted.
        assertEquals(ElectionState.FOLLOWER, stateAtCandidacy.get(),
                "the opening PreVote probe must be sent from FOLLOWER state (no term bump before a pre-granted majority)");
        assertTrue(firstOutgoingRequest.get().isPreVote(),
                "the first outgoing request of an election round must be a PreVote probe");
        // Sanity: the barrage was actually in flight BEFORE candidacy - otherwise this test
        // would pass for the wrong reason (e.g. a broken sender thread, or denials so sparse
        // the timer was never contested). At a 30ms cadence against a >= 325ms effective
        // timeout ~10 denials are expected, but the sender thread starts AFTER the timer and
        // on a loaded runner its first iterations lag by hundreds of milliseconds (testrunner
        // 2026-10-21: exactly 2 denials before a perfectly timed candidacy). One denial before
        // the latch fired is all the invariant needs - the timer was contested and still fired.
        assertTrue(denialsAtCandidacy.get() >= 1,
                "expected at least one denied vote request before candidacy, got " + denialsAtCandidacy.get());
        assertTrue(deniedCount.get() >= 3,
                "the barrage must have kept running during the await, got " + deniedCount.get() + " denials in total");
        // Our higher-priority node must never actually vote for the lower-priority candidate.
        assertEquals(0, grantedCount.get(),
                "no vote must ever be granted to the lower-priority candidate");
    }

    @Test
    void testLeaderDiscoveryFiresOnFirstHeartbeat() throws Exception {
        log.info("Testing onLeaderDiscovered fires on first heartbeat (and only on change)");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(5000)
                .setElectionTimeoutMaxMs(10000);

        List<String> hosts = List.of("localhost:27017", "localhost:27018", "localhost:27019");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        List<String> discovered = new ArrayList<>();
        CountDownLatch discoveredLatch = new CountDownLatch(1);
        manager.setOnLeaderDiscovered((leader, term) -> {
            synchronized (discovered) {
                discovered.add(leader);
            }
            discoveredLatch.countDown();
        });

        manager.start();

        // First heartbeat from the leader: term 1 > term 0 takes the becomeFollower()
        // path which also updates currentLeader - the callback must still fire,
        // otherwise a follower never learns about the leader and never replicates
        manager.handleAppendEntries(AppendEntriesRequest.heartbeat(1, "localhost:27018", 0, 0, 0));
        assertTrue(discoveredLatch.await(5, TimeUnit.SECONDS),
                "onLeaderDiscovered must fire on the first heartbeat from a new leader");

        // Repeated heartbeats from the same leader must NOT re-fire (anti-flapping)
        for (int i = 0; i < 5; i++) {
            manager.handleAppendEntries(AppendEntriesRequest.heartbeat(1, "localhost:27018", 0, 0, 0));
        }
        Thread.sleep(100);
        synchronized (discovered) {
            assertEquals(List.of("localhost:27018"), discovered,
                    "same leader must not re-trigger discovery");
        }

        // A different leader (higher term) must fire again
        CountDownLatch newLeaderLatch = new CountDownLatch(1);
        manager.setOnLeaderDiscovered((leader, term) -> {
            synchronized (discovered) {
                discovered.add(leader);
            }
            newLeaderLatch.countDown();
        });
        manager.handleAppendEntries(AppendEntriesRequest.heartbeat(2, "localhost:27019", 0, 0, 0));
        assertTrue(newLeaderLatch.await(5, TimeUnit.SECONDS),
                "onLeaderDiscovered must fire when the leader changes");
        synchronized (discovered) {
            assertEquals(List.of("localhost:27018", "localhost:27019"), discovered);
        }
    }

    @Test
    void testHeartbeatResetsElectionTimer() throws Exception {
        log.info("Testing heartbeat resets election timer");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(100)
                .setElectionTimeoutMaxMs(150);

        List<String> hosts = List.of("localhost:27017", "localhost:27018");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        manager.start();
        Thread.sleep(30);

        assertEquals(ElectionState.FOLLOWER, manager.getState());

        // Keep sending heartbeats to prevent election
        for (int i = 0; i < 10; i++) {
            AppendEntriesRequest heartbeat = AppendEntriesRequest.heartbeat(1, "localhost:27018", 0, 0, 0);
            manager.handleAppendEntries(heartbeat);
            Thread.sleep(50);
        }

        // Should still be follower after 500ms because heartbeats reset timer
        assertEquals(ElectionState.FOLLOWER, manager.getState());
        assertEquals("localhost:27018", manager.getCurrentLeader());
    }

    @Test
    void testStepDownOnHigherTerm() throws Exception {
        log.info("Testing step down on higher term heartbeat");

        // Use longer election timeout to prevent re-election during test
        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(50)
                .setElectionTimeoutMaxMs(100);

        // Single node - will become leader
        List<String> hosts = List.of("localhost:27017");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        CountDownLatch leaderLatch = new CountDownLatch(1);
        CountDownLatch stepDownLatch = new CountDownLatch(1);

        manager.setOnLeadershipChange(isLeader -> {
            if (isLeader) {
                leaderLatch.countDown();
            } else {
                stepDownLatch.countDown();
            }
        });

        manager.start();
        assertTrue(leaderLatch.await(5, TimeUnit.SECONDS));
        assertEquals(ElectionState.LEADER, manager.getState());

        long originalTerm = manager.getCurrentTerm();

        // Receive heartbeat from node claiming to be leader with higher term
        // This simulates a scenario where another leader exists with higher term
        AppendEntriesRequest higherTermHeartbeat = AppendEntriesRequest.heartbeat(
                originalTerm + 10,  // Much higher term
                "localhost:27018",
                0, 0, 0
        );

        manager.handleAppendEntries(higherTermHeartbeat);

        // Wait for step down callback to confirm state transition
        assertTrue(stepDownLatch.await(5, TimeUnit.SECONDS), "Should step down from leader");

        // Verify state was updated (check immediately after callback - state may change again due to re-election)
        assertEquals(originalTerm + 10, manager.getCurrentTerm(), "Term should be updated to higher term");
        assertEquals("localhost:27018", manager.getCurrentLeader(), "Leader should be updated");
        // Note: State may become LEADER again in single-node mode after re-election,
        // but the stepDownLatch confirms the step-down did occur
    }

    @Test
    void testVoteRequestLogComparison() throws Exception {
        log.info("Testing vote request log comparison");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(1000)
                .setElectionTimeoutMaxMs(2000);

        List<String> hosts = List.of("localhost:27017", "localhost:27018");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        // Set our log state to reflect real (non-empty) replication progress.
        manager.updateLogIndex(10, 2);

        manager.start();
        Thread.sleep(50);

        // isLogAtLeastAsUpToDate is deliberately NOT a Raft term/index comparison (see its
        // javadoc): replication sequences are primary-local and lastLogTerm is only a
        // currentTerm stand-in, so term ordering across nodes isn't meaningful here. The one
        // invariant it enforces: an empty candidate (index 0) must never win against a voter
        // that holds data (index > 0) - a stale-but-non-empty candidate is intentionally NOT
        // denied by this check (handled elsewhere: fail-closed resync + candidacy restraint).
        VoteRequest emptyCandidateRequest = new VoteRequest(3, "localhost:27018", 0, 0);
        VoteResponse response1 = manager.handleVoteRequest(emptyCandidateRequest);
        assertFalse(response1.isVoteGranted(), "Should deny vote to an empty candidate (index 0) when we hold data");

        // Any non-zero index is granted, even if numerically behind our own index.
        VoteRequest nonEmptyCandidateRequest = new VoteRequest(4, "localhost:27019", 5, 1);
        VoteResponse response2 = manager.handleVoteRequest(nonEmptyCandidateRequest);
        assertTrue(response2.isVoteGranted(), "Should grant vote to any non-empty candidate");
    }

    @Test
    void testGetStats() throws Exception {
        log.info("Testing getStats");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(50)
                .setElectionTimeoutMaxMs(100);

        List<String> hosts = List.of("localhost:27017");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        // Wait for the election instead of assuming a fixed window: a Thread.sleep(200) was
        // too short under load (5 phases + module stage in parallel) - the election timer of
        // the ScheduledExecutorService can fire much later, and the test then saw FOLLOWER
        // instead of LEADER (flaked in the module run on 2026-10-12, always green in isolation).
        // Same latch pattern as testSingleNodeAutoElect; every latch in this class waits up to
        // 5s for the same reason - the bound only matters when the transition never happens.
        CountDownLatch leaderLatch = new CountDownLatch(1);
        manager.setOnLeadershipChange(isLeader -> {
            if (isLeader) {
                leaderLatch.countDown();
            }
        });

        manager.start();

        assertTrue(leaderLatch.await(5, TimeUnit.SECONDS),
                "single-node manager must become leader");

        var stats = manager.getStats();

        assertEquals("localhost:27017", stats.get("myAddress"));
        assertEquals("LEADER", stats.get("state"));
        assertNotNull(stats.get("term"));
        assertEquals("localhost:27017", stats.get("leader"));
        assertEquals(0, stats.get("peerCount"));
        assertTrue((Boolean) stats.get("running"));
    }

    @Test
    void testForceStepDown() throws Exception {
        log.info("Testing forced step down");

        ElectionConfig config = new ElectionConfig()
                .setElectionTimeoutMinMs(50)
                .setElectionTimeoutMaxMs(100);

        List<String> hosts = List.of("localhost:27017");
        ElectionManager manager = new ElectionManager("localhost:27017", hosts, config);
        managers.add(manager);

        CountDownLatch leaderLatch = new CountDownLatch(1);
        manager.setOnLeadershipChange(isLeader -> {
            if (isLeader) leaderLatch.countDown();
        });

        manager.start();
        assertTrue(leaderLatch.await(5, TimeUnit.SECONDS));
        assertEquals(ElectionState.LEADER, manager.getState());

        // Force step down
        manager.stepDown();

        assertEquals(ElectionState.FOLLOWER, manager.getState());
    }
}
