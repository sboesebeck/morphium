package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** #568: the result ledger of retryable writes answers a repeated (session, txnNumber) with the stored reply and runs nothing twice */
@Tag("core")
@Tag("inmemory")
public class RetryableWriteLedgerTest {
    private final AtomicLong now = new AtomicLong(1_000);
    private final RetryableWriteLedger ledger = new RetryableWriteLedger(60_000, 3, 2_000, now::get);

    @Test
    public void aNewWriteRunsAndItsRepetitionGetsTheStoredReply() throws Exception {
        RetryableWriteLedger.Begin first = ledger.begin("s1", 1);
        assertNotNull(first.ticket());
        assertNull(first.replay());
        ledger.complete(first.ticket(), Doc.of("ok", 1.0, "n", 1));

        RetryableWriteLedger.Begin again = ledger.begin("s1", 1);
        assertNull(again.ticket(), "nothing runs a second time");
        assertEquals(Doc.of("ok", 1.0, "n", 1), again.replay());
    }

    @Test
    public void theReplayIsACopy() throws Exception {
        ledger.complete(ledger.begin("s1", 1).ticket(), Doc.of("ok", 1.0, "n", 1));
        ledger.begin("s1", 1).replay().put("changed", true);
        assertEquals(Doc.of("ok", 1.0, "n", 1), ledger.begin("s1", 1).replay());
    }

    @Test
    public void aHigherNumberStartsANewWriteAndTheOldOneIsRefused() throws Exception {
        ledger.complete(ledger.begin("s1", 1).ticket(), Doc.of("ok", 1.0));
        RetryableWriteLedger.Begin next = ledger.begin("s1", 2);
        assertNotNull(next.ticket());
        ledger.complete(next.ticket(), Doc.of("ok", 1.0, "n", 2));

        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> ledger.begin("s1", 1));
        assertEquals(225, e.getMongoCode());
        assertEquals(Doc.of("ok", 1.0, "n", 2), ledger.begin("s1", 2).replay());
    }

    @Test
    public void sessionsDoNotInfluenceEachOther() throws Exception {
        ledger.complete(ledger.begin("s1", 5).ticket(), Doc.of("ok", 1.0, "who", "s1"));
        RetryableWriteLedger.Begin other = ledger.begin("s2", 1);
        assertNotNull(other.ticket());
        ledger.complete(other.ticket(), Doc.of("ok", 1.0, "who", "s2"));
        assertEquals("s1", ledger.begin("s1", 5).replay().get("who"));
        assertEquals("s2", ledger.begin("s2", 1).replay().get("who"));
    }

    @Test
    public void aFailedWriteMayBeSentAgain() throws Exception {
        ledger.abandon(ledger.begin("s1", 1).ticket());
        RetryableWriteLedger.Begin again = ledger.begin("s1", 1);
        assertNotNull(again.ticket(), "nothing was applied, so the repetition runs");
        assertNull(again.replay());
    }

    @Test
    public void aRepetitionWhileTheFirstRunsWaitsAndGetsItsReply() throws Exception {
        RetryableWriteLedger.Begin first = ledger.begin("s1", 1);
        AtomicInteger runs = new AtomicInteger();
        CompletableFuture<RetryableWriteLedger.Begin> duplicate = CompletableFuture.supplyAsync(() -> {
            try {
                RetryableWriteLedger.Begin b = ledger.begin("s1", 1);

                if (b.ticket() != null) {
                    runs.incrementAndGet();
                }

                return b;
            } catch (MorphiumDriverException e) {
                throw new IllegalStateException(e);
            }
        });
        Thread.sleep(100);
        assertTrue(!duplicate.isDone(), "the duplicate waits for the first execution");
        ledger.complete(first.ticket(), Doc.of("ok", 1.0, "n", 1));
        assertEquals(Doc.of("ok", 1.0, "n", 1), duplicate.get().replay());
        assertEquals(0, runs.get());
    }

    @Test
    public void aRepetitionTakesOverWhenTheFirstOneFailed() throws Exception {
        RetryableWriteLedger.Begin first = ledger.begin("s1", 1);
        CompletableFuture<RetryableWriteLedger.Begin> duplicate = CompletableFuture.supplyAsync(() -> {
            try {
                return ledger.begin("s1", 1);
            } catch (MorphiumDriverException e) {
                throw new IllegalStateException(e);
            }
        });
        Thread.sleep(100);
        ledger.abandon(first.ticket());
        assertNotNull(duplicate.get().ticket());
    }

    @Test
    public void aRepetitionThatWaitsTooLongIsRefused() throws Exception {
        ledger.begin("s1", 1);
        MorphiumDriverException e = assertThrows(MorphiumDriverException.class, () -> ledger.begin("s1", 1));
        assertEquals(24, e.getMongoCode());
    }

    @Test
    public void aSessionThatWasNotUsedIsForgotten() throws Exception {
        ledger.complete(ledger.begin("s1", 5).ticket(), Doc.of("ok", 1.0));
        now.addAndGet(61_000);
        RetryableWriteLedger.Begin again = ledger.begin("s1", 1);
        assertNotNull(again.ticket(), "after the timeout the session starts again, a lower number is no problem");
    }

    @Test
    public void theLeastRecentlyUsedSessionGoesFirst() throws Exception {
        for (String s : new String[] {"a", "b", "c"}) {
            ledger.complete(ledger.begin(s, 1).ticket(), Doc.of("ok", 1.0, "s", s));
        }

        assertEquals("a", ledger.begin("a", 1).replay().get("s")); // a is the most recent now
        ledger.complete(ledger.begin("d", 1).ticket(), Doc.of("ok", 1.0));
        assertEquals(3, ledger.sessionCount());
        assertNotNull(ledger.begin("b", 1).ticket(), "b was the least recently used: forgotten");
        assertEquals("a", ledger.begin("a", 1).replay().get("s"));
    }
}
