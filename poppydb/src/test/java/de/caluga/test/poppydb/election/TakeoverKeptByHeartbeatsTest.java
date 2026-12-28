package de.caluga.test.poppydb.election;

import de.caluga.poppydb.election.*;
import de.caluga.test.mongo.suite.base.TestUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * #575: a priority takeover holds as long as the new leader's heartbeats arrive. The node that yielded starts no
 * election then. If the heartbeats stop, it does campaign, however early they stop - failover has to work. So an
 * election shortly after a takeover means a gap in the heartbeats longer than the election timeout.
 *
 * <p>Same in-memory transport harness as {@link YieldedLeaderFailoverTest}.
 */
public class TakeoverKeptByHeartbeatsTest {

    private static final String N1 = "node1:17017";
    private static final String N2 = "node2:17017";
    private static final String N3 = "node3:17017";
    private static final List<String> HOSTS = List.of(N1, N2, N3);
    private static final int ELECTION_TIMEOUT_MAX_MS = 2000;

    private final Map<String, ElectionManager> nodes = new ConcurrentHashMap<>();
    private final ExecutorService network = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "takeover-test-net");
        t.setDaemon(true);
        return t;
    });

    /** vote and pre-vote requests n2 has sent */
    private final AtomicInteger requestsOfN2 = new AtomicInteger();
    /** true: each peer gets one heartbeat of n1 and nothing after it */
    private volatile boolean oneHeartbeatOnly = false;
    private final Set<String> heartbeatFromN1 = ConcurrentHashMap.newKeySet();
    /** requestsOfN2 when the first heartbeat of n1 reached n2 */
    private volatile int requestsAtFirstHeartbeat = -1;

    @AfterEach
    void cleanup() {
        nodes.values().forEach(ElectionManager::stop);
        nodes.clear();
        network.shutdownNow();
    }

    private void wire(ElectionManager source) {
        source.setSendVoteRequest((peer, request) -> {
            if (N2.equals(source.getMyAddress())) {
                requestsOfN2.incrementAndGet();
            }
            network.submit(() -> {
                ElectionManager target = nodes.get(peer);
                if (target == null || !target.isRunning()) {
                    return;
                }
                source.handleVoteResponse(peer, request, target.handleVoteRequest(request));
            });
        });
        source.setSendAppendEntries((peer, request) -> network.submit(() -> {
            ElectionManager target = nodes.get(peer);
            if (target == null || !target.isRunning()) {
                return;
            }
            boolean fromN1 = N1.equals(source.getMyAddress());
            if (fromN1 && !heartbeatFromN1.add(peer) && oneHeartbeatOnly) {
                return;
            }
            if (fromN1 && N2.equals(peer) && requestsAtFirstHeartbeat < 0) {
                requestsAtFirstHeartbeat = requestsOfN2.get();
            }
            source.handleAppendEntriesResponse(peer, target.handleAppendEntries(request));
        }));
    }

    private ElectionManager start(String address, int priority) {
        ElectionManager manager = new ElectionManager(address, HOSTS, new ElectionConfig()
                .setElectionTimeoutMinMs(1000)
                .setElectionTimeoutMaxMs(ELECTION_TIMEOUT_MAX_MS)
                .setHeartbeatIntervalMs(200)
                .setElectionPriority(priority)
                .setPriorityTakeoverEnabled(true)
                .setPriorityTakeoverCheckIntervalMs(100)
                .setPriorityTakeoverMinStabilityMs(500)
                .setPriorityTakeoverStepDownSecs(10));
        nodes.put(address, manager);
        wire(manager);
        manager.start();
        return manager;
    }

    /** n2 leads, then n1 joins; returns once n2 has received a heartbeat of n1. */
    private ElectionManager takeover() {
        ElectionManager n2 = start(N2, 50);
        start(N3, 25);
        TestUtils.waitForConditionToBecomeTrue(10000, "n2 must win the initial election while n1 is absent",
                () -> n2.isLeader());
        start(N1, 100);
        TestUtils.waitForConditionToBecomeTrue(15000, "n1 must take over", () -> requestsAtFirstHeartbeat >= 0);
        return n2;
    }

    @Test
    void yieldedNodeStartsNoElectionWhileHeartbeatsArrive() throws Exception {
        ElectionManager n2 = takeover();
        long term = n2.getCurrentTerm();

        Thread.sleep(3L * ELECTION_TIMEOUT_MAX_MS);

        assertEquals(requestsAtFirstHeartbeat, requestsOfN2.get(), "n2 must not campaign after the takeover");
        assertEquals(term, n2.getCurrentTerm());
        assertEquals(ElectionState.FOLLOWER, n2.getState());
        assertTrue(nodes.get(N1).isLeader(), "n1 must still lead");
    }

    @Test
    void yieldedNodeCampaignsAfterOneHeartbeatAndSilence() {
        oneHeartbeatOnly = true;
        takeover();

        TestUtils.waitForConditionToBecomeTrue(4L * ELECTION_TIMEOUT_MAX_MS,
                "n2 must campaign once the new leader has gone silent",
                () -> requestsOfN2.get() > requestsAtFirstHeartbeat);
    }
}
