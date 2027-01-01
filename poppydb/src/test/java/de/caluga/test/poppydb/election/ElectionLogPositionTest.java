package de.caluga.test.poppydb.election;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.poppydb.election.AppendEntriesRequest;
import de.caluga.poppydb.election.ElectionConfig;
import de.caluga.poppydb.election.ElectionManager;
import de.caluga.poppydb.election.ElectionState;
import de.caluga.poppydb.election.LogPosition;
import de.caluga.poppydb.election.VoteRequest;
import de.caluga.poppydb.election.VoteResponse;
import de.caluga.test.mongo.suite.base.TestUtils;

/** #713: a voter refuses a candidate with surely older data. Node addresses are labels, nothing is bound. */
public class ElectionLogPositionTest {

    private static final String N1 = "node1:17017";
    private static final String N2 = "node2:17017";
    private static final String N3 = "node3:17017";
    private static final List<String> HOSTS = List.of(N1, N2, N3);

    private final List<ElectionManager> managers = new ArrayList<>();
    private final ExecutorService network = Executors.newCachedThreadPool();

    @AfterEach
    void cleanup() {
        managers.forEach(ElectionManager::stop);
        network.shutdownNow();
    }

    private ElectionManager node(String address, int priority) {
        ElectionManager manager = new ElectionManager(address, HOSTS, new ElectionConfig()
                .setElectionTimeoutMinMs(100)
                .setElectionTimeoutMaxMs(200)
                .setHeartbeatIntervalMs(30)
                .setElectionPriority(priority)
                .setPriorityTakeoverEnabled(false));
        manager.updateLogIndex(5, 1);
        managers.add(manager);
        return manager;
    }

    private static LogPosition at(long sequence) {
        return new LogPosition(N1, 3, sequence);
    }

    private static void publish(ElectionManager manager, LogPosition position) {
        manager.publishLogPosition(position, () -> true);
    }

    private static VoteRequest request(ElectionManager voter, LogPosition position, int priority, boolean preVote) {
        long term = preVote ? voter.getCurrentTerm() : voter.getCurrentTerm() + 1;
        return new VoteRequest(term, N2, 5, 1, priority).setPreVote(preVote).setPosition(position);
    }

    private boolean granted(LogPosition own, LogPosition candidate, boolean preVote, int voterPriority, int candidatePriority) {
        ElectionManager voter = node(N3, voterPriority);
        if (own != null) {
            publish(voter, own);
        }
        return voter.handleVoteRequest(request(voter, candidate, candidatePriority, preVote)).isVoteGranted();
    }

    @Test
    void comparesOnlyWithinTheSameLeaderAndTerm() {
        assertTrue(at(1).isOlderThan(at(2)));
        assertFalse(at(2).isOlderThan(at(2)));
        assertFalse(at(3).isOlderThan(at(2)));
        assertFalse(at(1).isOlderThan(null));
        assertFalse(at(1).isOlderThan(new LogPosition(N1, 4, 2)), "same address, other term");
        assertFalse(at(1).isOlderThan(new LogPosition(N2, 3, 2)), "other address, same term");
        assertFalse(at(1).isOlderThan(new LogPosition(N1, 2, 2)), "terms are not ordered");
    }

    @Test
    void voteAndPreVoteRefuseOnlySurelyOlderData() {
        for (boolean preVote : new boolean[] {false, true}) {
            String kind = preVote ? "PreVote" : "vote";
            assertFalse(granted(at(10), at(9), preVote, 50, 50), kind + ": lower sequence");
            assertTrue(granted(at(10), at(10), preVote, 50, 50), kind + ": equal");
            assertTrue(granted(at(10), at(11), preVote, 50, 50), kind + ": newer");
            assertTrue(granted(at(10), new LogPosition(N1, 2, 1), preVote, 50, 50), kind + ": older term is not comparable");
            assertTrue(granted(at(10), new LogPosition(N1, 4, 1), preVote, 50, 50), kind + ": newer term is not comparable");
            assertTrue(granted(at(10), new LogPosition(N2, 3, 1), preVote, 50, 50), kind + ": other leader");
            assertTrue(granted(at(10), null, preVote, 50, 50), kind + ": request without position");
            assertTrue(granted(null, at(1), preVote, 50, 50), kind + ": voter without position");
        }
    }

    @Test
    void aStalePreferredVoterDoesNotRefuseTheUpToDateCandidate() {
        for (boolean preVote : new boolean[] {false, true}) {
            assertTrue(granted(at(9), at(10), preVote, 100, 10), "older voter must not refuse for priority, preVote=" + preVote);
            assertFalse(granted(at(10), at(10), preVote, 100, 10), "equal data: priority counts, preVote=" + preVote);
            assertFalse(granted(at(9), null, preVote, 100, 10), "unknown candidate: priority counts, preVote=" + preVote);
        }
    }

    @Test
    void positionSurvivesSerialisation() {
        VoteRequest with = new VoteRequest(2, N2, 5, 1, 50).setPosition(at(7));
        assertEquals(at(7), VoteRequest.fromMap(with.toMap()).getPosition());

        VoteRequest without = new VoteRequest(2, N2, 5, 1, 50);
        Map<String, Object> map = without.toMap();
        assertFalse(map.containsKey("positionLeader") || map.containsKey("positionTerm") || map.containsKey("positionSequence"));
        assertNull(VoteRequest.fromMap(map).getPosition());
    }

    @Test
    void holderKeepsTheHighestSequenceOfALabelAndIgnoresAReplacedSync() {
        ElectionManager manager = node(N3, 50);
        assertNull(manager.getLogPosition(), "a fresh process has no position");
        publish(manager, at(10));
        publish(manager, at(8));
        assertEquals(at(10), manager.getLogPosition());
        manager.publishLogPosition(at(20), () -> false);
        assertEquals(at(10), manager.getLogPosition());
        LogPosition other = new LogPosition(N2, 4, 1);
        publish(manager, other);
        assertEquals(other, manager.getLogPosition());
    }

    @Test
    void afterAVoteForAnotherMemberTheOldLeaderIsNotAcknowledged() throws Exception {
        ElectionManager follower = node(N3, 50);
        follower.handleAppendEntries(AppendEntriesRequest.heartbeat(3, N1, 5, 1, 5));
        assertTrue(follower.publishLogPosition(at(10), () -> true));
        Thread.sleep(150); // past the minimum election timeout, else leader stickiness denies the vote

        assertTrue(follower.handleVoteRequest(new VoteRequest(4, N2, 5, 1, 50).setPosition(at(10))).isVoteGranted());
        assertFalse(follower.publishLogPosition(at(11), () -> true), "voted for another member in a newer term");

        follower.handleAppendEntries(AppendEntriesRequest.heartbeat(4, N1, 5, 1, 5));
        assertTrue(follower.publishLogPosition(at(12), () -> true), "the followed leader leads the current term");
    }

    @Test
    void wipedStoreKeepsTheFloorButSendsNoPosition() throws Exception {
        ElectionManager manager = node(N3, 50);
        List<VoteRequest> sent = new CopyOnWriteArrayList<>();
        manager.setSendVoteRequest((peer, request) -> sent.add(request));
        publish(manager, at(10));
        manager.start();

        TestUtils.waitForConditionToBecomeTrue(5000, "no request", () -> !sent.isEmpty());
        assertEquals(at(10), sent.get(0).getPosition());

        manager.logPositionWiped();
        sent.clear();
        TestUtils.waitForConditionToBecomeTrue(5000, "no request", () -> !sent.isEmpty());
        assertNull(sent.get(sent.size() - 1).getPosition());
        assertEquals(at(10), manager.getLogPosition(), "still the floor for the votes we give");

        publish(manager, at(10));
        sent.clear();
        TestUtils.waitForConditionToBecomeTrue(5000, "no request", () -> !sent.isEmpty());
        assertEquals(at(10), sent.get(sent.size() - 1).getPosition());
    }

    @Test
    void aLeaderReadsItsSequenceLiveAndFreezesItWhenItStepsDown() throws Exception {
        ElectionManager leader = new ElectionManager(N1, List.of(N1), new ElectionConfig()
                .setElectionTimeoutMinMs(100).setElectionTimeoutMaxMs(200));
        managers.add(leader);
        long[] sequence = {7};
        leader.setLocalSequenceSupplier(() -> sequence[0]);
        leader.start();
        TestUtils.waitForConditionToBecomeTrue(5000, "no leader", () -> leader.getState() == ElectionState.LEADER);
        long term = leader.getCurrentTerm();

        sequence[0] = 9;
        assertEquals(new LogPosition(N1, term, 9), leader.getLogPosition());
        leader.publishLogPosition(at(100), () -> true);
        assertEquals(new LogPosition(N1, term, 9), leader.getLogPosition(), "nothing is published while leading");

        leader.stepDown(60, 0, true);
        sequence[0] = 1000; // a later sync must not move the frozen position
        assertEquals(new LogPosition(N1, term, 9), leader.getLogPosition());
    }

    @Test
    void aMemberAheadThatCannotCampaignDoesNotBlockTheElectionForGood() throws Exception {
        ElectionManager ahead = node(N1, 0);
        ElectionManager behind = node(N2, 50);
        publish(ahead, new LogPosition(N3, 3, 100));
        publish(behind, new LogPosition(N3, 3, 50));
        Map<String, ElectionManager> reachable = Map.of(N1, ahead, N2, behind); // N3, the old leader, is gone
        for (ElectionManager source : reachable.values()) {
            source.setSendVoteRequest((peer, request) -> network.submit(() -> {
                ElectionManager target = reachable.get(peer);
                if (target != null) {
                    VoteResponse response = target.handleVoteRequest(request);
                    source.handleVoteResponse(peer, request, response);
                }
            }));
            source.setSendAppendEntries((peer, request) -> network.submit(() -> {
                ElectionManager target = reachable.get(peer);
                if (target != null) {
                    source.handleAppendEntriesResponse(peer, target.handleAppendEntries(request));
                }
            }));
        }

        Logger logger = (Logger) LoggerFactory.getLogger(ElectionManager.class);
        Level level = logger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.setLevel(Level.INFO);
        logger.addAppender(appender);
        try {
            long started = System.currentTimeMillis();
            ahead.start();
            behind.start();
            TestUtils.waitForConditionToBecomeTrue(10_000, "no leader", () -> behind.getState() == ElectionState.LEADER);
            assertTrue(System.currentTimeMillis() - started >= 5 * 200, "not before the hold window ended");
            synchronized (appender) {
                ILoggingEvent warning = new ArrayList<>(appender.list).stream()
                        .filter(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("may be lost"))
                        .findFirst().orElse(null);
                assertNotNull(warning, "the grant past the window must be announced");
                String text = warning.getFormattedMessage();
                assertTrue(text.contains("sequence=50") && text.contains("sequence=100"), text);
            }
        } finally {
            logger.detachAppender(appender);
            logger.setLevel(level);
        }
    }
}
