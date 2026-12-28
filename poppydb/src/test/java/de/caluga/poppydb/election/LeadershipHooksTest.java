package de.caluga.poppydb.election;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** #597: the synchronous leadership hooks of the ElectionManager. No network, one member. */
public class LeadershipHooksTest {

    private ElectionManager election;

    @AfterEach
    public void tearDown() {
        if (election != null) {
            election.stop();
        }
    }

    private ElectionManager singleMember() {
        ElectionConfig config = new ElectionConfig().setElectionTimeoutMinMs(50).setElectionTimeoutMaxMs(100);
        return new ElectionManager("localhost:1", List.of("localhost:1"), config);
    }

    private static void await(BooleanSupplier condition, String what) throws Exception {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            assertTrue(System.currentTimeMillis() < deadline, "timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    @Test
    @Timeout(30)
    public void aThrowingHookDoesNotStopTheElection() throws Exception {
        election = singleMember();
        AtomicInteger gained = new AtomicInteger();
        AtomicInteger lost = new AtomicInteger();
        election.setOnLeadershipGained(() -> {
            gained.incrementAndGet();
            throw new AssertionError("gain hook fails");
        });
        election.setOnLeadershipLost(() -> {
            lost.incrementAndGet();
            throw new IllegalStateException("loss hook fails");
        });
        election.start();
        await(election::isLeader, "the first leadership");

        assertTrue(election.stepDown(0, 0, true));
        assertEquals(1, lost.get());
        await(() -> election.isLeader() && gained.get() == 2, "the second leadership");
    }

    /** A leader leaves that state through becomeFollower() only, which is where the loss hook is. */
    @Test
    @Timeout(30)
    public void aLateCandidacyDoesNotUnseatTheLeader() throws Exception {
        election = singleMember();
        election.start();
        await(election::isLeader, "the leadership");
        long term = election.getCurrentTerm();
        AtomicInteger lost = new AtomicInteger();
        election.setOnLeadershipLost(lost::incrementAndGet);

        // what a PreVote round opened just before the election was won ends in
        Method becomeCandidate = ElectionManager.class.getDeclaredMethod("becomeCandidate");
        becomeCandidate.setAccessible(true);
        becomeCandidate.invoke(election);

        assertEquals(term, election.getCurrentTerm(), "no new term");
        assertTrue(election.isLeader());
        assertEquals(0, lost.get());
    }
}
