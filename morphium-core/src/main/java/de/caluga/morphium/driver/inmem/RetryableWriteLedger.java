package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

/**
 * The result ledger of retryable writes (#568, phase 2 of #293): {@code (lsid, txnNumber) -> reply}.
 *
 * <p>A client that lost the reply of a write sends it again with the same session and transaction number. The server must not apply it a second time: it
 * answers with the reply it gave (or would have given) the first time. As on mongod, a session keeps only its latest transaction number: a number lower than
 * the latest is refused (225, TransactionTooOld), the latest is replayed, a higher one starts a new write.
 *
 * <p>Bounded: a session that was not used for the session timeout is forgotten, and at most {@code maxSessions} sessions are kept (the least recently used goes first).
 * The ledger lives in memory and is <b>not replicated</b>: a retry that reaches another node after a failover is executed again there.
 *
 * <p>Use: {@link #begin} before the write runs; {@link #complete} with the reply once it is known, or {@link #abandon} if it failed and may be tried again.
 */
public final class RetryableWriteLedger {
    /** how long a duplicate waits for the first execution of the same write to finish */
    static final long DEFAULT_WAIT_MILLIS = 30_000;

    /** What {@link #begin} decided: a stored {@code replay} (answer with it, run nothing), or a {@code ticket} (run the write and report it). */
    public record Begin(Map<String, Object> replay, Ticket ticket) {
    }

    /** The right to run one write; it is given back with {@link #complete} or {@link #abandon}. */
    public static final class Ticket {
        private final String session;
        private final long txnNumber;
        private final CompletableFuture<Map<String, Object>> outcome = new CompletableFuture<>();

        private Ticket(String session, long txnNumber) {
            this.session = session;
            this.txnNumber = txnNumber;
        }
    }

    private static final class Session {
        long txnNumber = Long.MIN_VALUE;
        Ticket ticket;
        Map<String, Object> reply;
        long lastUsed;
    }

    private final Map<String, Session> sessions;
    private final long timeoutMillis;
    private final long waitMillis;
    private final LongSupplier clock;

    public RetryableWriteLedger(long timeoutMillis, int maxSessions) {
        this(timeoutMillis, maxSessions, DEFAULT_WAIT_MILLIS, System::currentTimeMillis);
    }

    RetryableWriteLedger(long timeoutMillis, int maxSessions, long waitMillis, LongSupplier clock) {
        this.timeoutMillis = timeoutMillis;
        this.waitMillis = waitMillis;
        this.clock = clock;
        this.sessions = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, Session> eldest) {
                return size() > maxSessions;
            }
        };
    }

    /**
     * @param session    identifies the session (and who owns it)
     * @param txnNumber  the transaction number of the write
     * @return a reply to replay, or the ticket to run the write with
     * @throws MorphiumDriverException 225 if the session has moved on to a higher number, or if the first execution of this write does not finish in time
     */
    public Begin begin(String session, long txnNumber) throws MorphiumDriverException {
        while (true) {
            Ticket running;

            synchronized (this) {
                long now = clock.getAsLong();
                evictExpired(now);
                Session s = sessions.computeIfAbsent(session, k -> new Session());
                s.lastUsed = now;

                if (txnNumber < s.txnNumber) {
                    MorphiumDriverException e = new MorphiumDriverException("Retryable write with txnNumber " + txnNumber + " is prohibited on session " + session
                            + " because a newer retryable write or transaction with txnNumber " + s.txnNumber + " has already started on this session.");
                    e.setMongoCode(225);
                    e.setMongoReason("TransactionTooOld");
                    throw e;
                }

                // a higher number, or the number of a write that failed and was given up: this one runs
                if (txnNumber > s.txnNumber || s.reply == null && s.ticket == null) {
                    Ticket ticket = new Ticket(session, txnNumber);
                    s.txnNumber = txnNumber;
                    s.ticket = ticket;
                    s.reply = null;
                    return new Begin(null, ticket);
                }

                if (s.reply != null) {
                    return new Begin(copy(s.reply), null);
                }

                running = s.ticket;
            }

            // the same write is running on another connection: wait for it, and replay what it answered
            try {
                running.outcome.get(waitMillis, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                MorphiumDriverException timeout = new MorphiumDriverException("The retryable write " + session + " #" + txnNumber + " is still running");
                timeout.setMongoCode(24);
                timeout.setMongoReason("LockTimeout");
                throw timeout;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MorphiumDriverException("Interrupted while the retryable write " + session + " #" + txnNumber + " finished");
            } catch (ExecutionException | java.util.concurrent.CancellationException e) {
                // the first execution failed: this one takes over (the loop decides again)
            }
        }
    }

    /** The write ran and this is its reply: a later write with the same session and number gets it. */
    public void complete(Ticket ticket, Map<String, Object> reply) {
        synchronized (this) {
            Session s = sessions.get(ticket.session);

            if (s != null && s.ticket == ticket) {
                s.reply = copy(reply);
                s.ticket = null;
                s.lastUsed = clock.getAsLong();
            }
        }

        ticket.outcome.complete(reply);
    }

    /** The write failed and nothing was applied: a retry runs it again. */
    public void abandon(Ticket ticket) {
        synchronized (this) {
            Session s = sessions.get(ticket.session);

            if (s != null && s.ticket == ticket) {
                // the number stays taken (a lower one is still refused), but a repetition of it runs again
                s.ticket = null;
            }
        }

        ticket.outcome.completeExceptionally(new IllegalStateException("abandoned"));
    }

    /** how many sessions are remembered (for tests and monitoring) */
    public synchronized int sessionCount() {
        return sessions.size();
    }

    private void evictExpired(long now) {
        // also one that still has a ticket: a write that is not done after the session timeout will not be done
        sessions.values().removeIf(s -> now - s.lastUsed > timeoutMillis);
    }

    private static Map<String, Object> copy(Map<String, Object> reply) {
        return new LinkedHashMap<>(reply);
    }
}
