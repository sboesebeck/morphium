package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** #568: the result ledger of retryable writes answers a repeated (session, txnNumber) with the stored reply and runs nothing twice */
@Tag("core")
@Tag("inmemory")
public class RetryableWriteLedgerTest {
    private final AtomicLong now = new AtomicLong(1_000);
    private final RetryableWriteLedger ledger = new RetryableWriteLedger(60_000, 3, 10_000, now::get);

    private RetryableWriteLedger.Begin begin(String session, long txn) throws MorphiumDriverException {
        return ledger.begin(session, txn, null);
    }

    private void write(String session, long txn, Map<String, Object> reply) throws MorphiumDriverException {
        ledger.complete(begin(session, txn).ticket(), reply);
    }

    private static void assertCode(int code, org.junit.jupiter.api.function.Executable call) {
        assertEquals(code, assertThrows(MorphiumDriverException.class, call).getMongoCode());
    }

    @Test
    public void aNewWriteRunsAndItsRepetitionGetsTheStoredReply() throws Exception {
        RetryableWriteLedger.Begin first = begin("s1", 1);
        assertNotNull(first.ticket());
        assertNull(first.replay());
        ledger.complete(first.ticket(), Doc.of("ok", 1.0, "n", 1));

        RetryableWriteLedger.Begin again = begin("s1", 1);
        assertNull(again.ticket(), "nothing runs a second time");
        assertEquals(Doc.of("ok", 1.0, "n", 1), again.replay());
    }

    @Test
    public void theReplayIsACopy() throws Exception {
        write("s1", 1, Doc.of("ok", 1.0, "n", 1));
        begin("s1", 1).replay().put("changed", true);
        assertEquals(Doc.of("ok", 1.0, "n", 1), begin("s1", 1).replay());
    }

    @Test
    public void aHigherNumberStartsANewWriteAndTheOldOneIsRefused() throws Exception {
        write("s1", 1, Doc.of("ok", 1.0));
        write("s1", 2, Doc.of("ok", 1.0, "n", 2));

        assertCode(225, () -> begin("s1", 1));
        assertEquals(Doc.of("ok", 1.0, "n", 2), begin("s1", 2).replay());
    }

    @Test
    public void sessionsDoNotInfluenceEachOther() throws Exception {
        write("s1", 5, Doc.of("ok", 1.0, "who", "s1"));
        write("s2", 1, Doc.of("ok", 1.0, "who", "s2"));
        assertEquals("s1", begin("s1", 5).replay().get("who"));
        assertEquals("s2", begin("s2", 1).replay().get("who"));
    }

    @Test
    public void aWriteThatChangedNothingMayBeSentAgain() throws Exception {
        ledger.abandon(begin("s1", 1).ticket());
        RetryableWriteLedger.Begin again = begin("s1", 1);
        assertNotNull(again.ticket(), "nothing was applied, so the repetition runs");
        assertNull(again.replay());
    }

    @Test
    public void aWriteWithAnUnknownOutcomeIsNeverRunAgain() throws Exception {
        ledger.unknown(begin("s1", 1).ticket());
        assertCode(217, () -> begin("s1", 1));
        assertCode(217, () -> begin("s1", 1));
        assertNotNull(begin("s1", 2).ticket(), "the session goes on");
    }

    @Test
    public void aRepetitionWhileTheFirstRunsIsToldToWaitAndNothingBlocks() throws Exception {
        RetryableWriteLedger.Begin first = begin("s1", 1);
        RetryableWriteLedger.Begin duplicate = begin("s1", 1);
        assertNull(duplicate.ticket());
        assertNull(duplicate.replay());
        assertFalse(duplicate.running().isDone());
        ledger.complete(first.ticket(), Doc.of("ok", 1.0, "n", 1));
        assertTrue(duplicate.running().isDone());
        assertEquals(Doc.of("ok", 1.0, "n", 1), begin("s1", 1).replay());
    }

    @Test
    public void theFutureOfARunningWriteAlsoEndsOnAbandonAndUnknown() throws Exception {
        RetryableWriteLedger.Begin first = begin("s1", 1);
        var running = begin("s1", 1).running();
        ledger.abandon(first.ticket());
        assertTrue(running.isDone());
        RetryableWriteLedger.Begin second = begin("s1", 1);
        var again = begin("s1", 1).running();
        ledger.unknown(second.ticket());
        assertTrue(again.isDone());
    }

    @Test
    public void underAnotherLeadershipNothingIsReplayedOrRun() throws Exception {
        Object first = new Object();
        ledger.complete(ledger.begin("s1", 1, first).ticket(), Doc.of("ok", 1.0));
        ledger.begin("s2", 1, first);
        assertNotNull(ledger.begin("s1", 1, first).replay());
        assertCode(217, () -> ledger.begin("s1", 1, new Object()));
        assertCode(217, () -> ledger.begin("s1", 1, null));
        assertCode(217, () -> ledger.begin("s2", 1, new Object()));
        assertNotNull(ledger.begin("s1", 2, new Object()).ticket(), "a new number is a new write");
    }

    @Test
    public void afterAnInvalidationNothingIsReplayedOrRun() throws Exception {
        write("s1", 1, Doc.of("ok", 1.0));
        ledger.invalidate();
        assertCode(217, () -> begin("s1", 1));
        write("s1", 2, Doc.of("ok", 1.0));
        assertNotNull(begin("s1", 2).replay());
    }

    @Test
    public void aWriteThatChangedNothingRunsUnderAnyLeadership() throws Exception {
        ledger.abandon(ledger.begin("s1", 1, new Object()).ticket());
        assertNotNull(ledger.begin("s1", 1, new Object()).ticket());
    }

    @Test
    public void theStoredBytesAreBoundedAndADroppedReplyIsNeverRunAgain() throws Exception {
        String big = "x".repeat(3_000);
        write("a", 1, Doc.of("ok", 1.0, "value", big));
        write("b", 1, Doc.of("ok", 1.0, "value", big));
        assertCode(217, () -> begin("a", 1));
        assertNotNull(begin("b", 1).replay(), "the newest is kept");
        assertCode(225, () -> begin("a", 0));
        assertNotNull(begin("a", 2).ticket());
    }

    @Test
    public void aReplyLargerThanTheWholeBoundIsNotKept() throws Exception {
        write("a", 1, Doc.of("ok", 1.0, "value", new byte[20_000]));
        assertCode(217, () -> begin("a", 1));
    }

    @Test
    public void aNewNumberFreesTheBytesOfTheOldReply() throws Exception {
        String big = "x".repeat(2_000);
        write("a", 1, Doc.of("ok", 1.0, "value", "y".repeat(2_000)));

        for (int i = 1; i < 10; i++) {
            write("b", i, Doc.of("ok", 1.0, "value", big));
        }

        assertNotNull(begin("a", 1).replay());
    }

    @Test
    public void aSessionThatWasNotUsedIsForgotten() throws Exception {
        write("s1", 5, Doc.of("ok", 1.0));
        now.addAndGet(61_000);
        RetryableWriteLedger.Begin again = begin("s1", 1);
        assertNotNull(again.ticket(), "after the timeout the session starts again, a lower number is no problem");
    }

    @Test
    public void aRunningWriteIsNeitherExpiredNorEvictedByCount() throws Exception {
        RetryableWriteLedger.Begin running = begin("s1", 1);
        now.addAndGet(61_000);

        for (String s : new String[] {"a", "b", "c", "d"}) {
            write(s, 1, Doc.of("ok", 1.0));
        }

        assertNotNull(begin("s1", 1).running(), "still running, not run again");
        ledger.complete(running.ticket(), Doc.of("ok", 1.0, "n", 1));
        assertNotNull(begin("s1", 1).replay());
    }

    @Test
    public void expiredSessionsBehindARunningOneAreForgotten() throws Exception {
        begin("s1", 1);
        write("a", 1, Doc.of("ok", 1.0));
        now.addAndGet(61_000);
        begin("b", 1);
        assertEquals(2, ledger.sessionCount(), "the running one and the new one");
    }

    @Test
    public void theLeastRecentlyUsedSessionGoesFirst() throws Exception {
        for (String s : new String[] {"a", "b", "c"}) {
            write(s, 1, Doc.of("ok", 1.0, "s", s));
        }

        assertEquals("a", begin("a", 1).replay().get("s")); // a is the most recent now
        write("d", 1, Doc.of("ok", 1.0));
        assertEquals(3, ledger.sessionCount());
        assertNotNull(begin("b", 1).ticket(), "b was the least recently used: forgotten");
        assertEquals("a", begin("a", 1).replay().get("s"));
    }

    @Test
    public void everyLedgerHasAProcessIdOfItsOwn() {
        assertEquals(ledger.processId(), ledger.processId());
        assertNotEquals(ledger.processId(), new RetryableWriteLedger(1, 1).processId());
    }
}
