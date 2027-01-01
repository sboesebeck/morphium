package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.bson.BinaryData;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;

/**
 * The result ledger of retryable writes (#568, phase 2 of #293): {@code (lsid, txnNumber) -> reply}.
 *
 * <p>A client that lost the reply of a write sends it again with the same session and transaction number. The server must not apply it a second time: it
 * answers with the reply it gave (or would have given) the first time, or, if it cannot do that any more, with 217 (IncompleteTransactionHistory). As on
 * mongod, a session keeps only its latest transaction number: a number lower than the latest is refused (225, TransactionTooOld), the latest is replayed,
 * a higher one starts a new write.
 *
 * <p>217 is the answer for the latest number if the reply is not available or not to be trusted: it was dropped to stay within the bound of stored bytes,
 * the execution ended in a way that does not tell what it changed, or the write was applied under another leadership or before a re-sync emptied the store.
 *
 * <p>Bounded: a session that was not used for the session timeout is forgotten, and at most {@code maxSessions} sessions are kept (the least recently used goes
 * first); a forgotten session is unknown, its repetition would run again. A session whose write is running is never forgotten. The ledger lives in memory and
 * is <b>not replicated</b>: a retry that reaches another node after a failover is executed again there.
 *
 * <p>Use: {@link #begin} before the write runs; then exactly one of {@link #complete}, {@link #abandon} (nothing was changed) or {@link #unknown}.
 * Nothing here blocks: a repetition of a running write gets a future that completes when the first execution has ended, and then asks again.
 */
public final class RetryableWriteLedger {
    /** how long a duplicate waits for the first execution of the same write to finish */
    public static final long DEFAULT_WAIT_MILLIS = 30_000;

    /** default bound of the stored replies, by estimate */
    static final long DEFAULT_MAX_REPLY_BYTES = 64L * 1024 * 1024;

    /** What {@link #begin} decided: a stored {@code replay} (answer with it, run nothing), a {@code ticket} (run the write and report it), or the write is {@code running}. */
    public record Begin(Map<String, Object> replay, Ticket ticket, CompletableFuture<Void> running) {
    }

    /** The right to run one write; it is given back with {@link #complete}, {@link #abandon} or {@link #unknown}. */
    public static final class Ticket {
        private final String session;
        private final CompletableFuture<Void> ended = new CompletableFuture<>();

        private Ticket(String session) {
            this.session = session;
        }
    }

    private static final class Session {
        long txnNumber = Long.MIN_VALUE;
        Ticket ticket;
        Map<String, Object> reply;
        long replyBytes;
        /** applied, or possibly applied, and no reply to give */
        boolean lost;
        Object leadership;
        long generation;
        long lastUsed;
    }

    private final String processId = UUID.randomUUID().toString();
    private final LinkedHashMap<String, Session> sessions = new LinkedHashMap<>(16, 0.75f, true);
    /** the sessions that hold a reply, the oldest first */
    private final LinkedHashSet<Session> withReply = new LinkedHashSet<>();
    private final long timeoutMillis;
    private final int maxSessions;
    private final long maxReplyBytes;
    private final LongSupplier clock;
    private long replyBytes;
    private long generation;

    public RetryableWriteLedger(long timeoutMillis, int maxSessions) {
        this(timeoutMillis, maxSessions, DEFAULT_MAX_REPLY_BYTES, System::currentTimeMillis);
    }

    RetryableWriteLedger(long timeoutMillis, int maxSessions, long maxReplyBytes, LongSupplier clock) {
        this.timeoutMillis = timeoutMillis;
        this.maxSessions = maxSessions;
        this.maxReplyBytes = maxReplyBytes;
        this.clock = clock;
    }

    /** random per ledger, that is per server process: a client repeats a write only where this is what it was */
    public String processId() {
        return processId;
    }

    /**
     * @param session    identifies the session (and who owns it)
     * @param txnNumber  the transaction number of the write
     * @param leadership the leadership in force, compared by identity; null if the node has none
     * @throws MorphiumDriverException 225 if the session has moved on to a higher number, 217 if this write cannot be replayed
     */
    public synchronized Begin begin(String session, long txnNumber, Object leadership) throws MorphiumDriverException {
        long now = clock.getAsLong();
        evictExpired(now);
        Session s = sessions.computeIfAbsent(session, k -> new Session());
        s.lastUsed = now;

        if (txnNumber < s.txnNumber) {
            throw error(225, "TransactionTooOld", "Retryable write with txnNumber " + txnNumber + " is prohibited on session " + session
                    + " because a newer retryable write or transaction with txnNumber " + s.txnNumber + " has already started on this session.");
        }

        // a higher number, or the number of a write that changed nothing and was given up: this one runs
        if (txnNumber > s.txnNumber || s.reply == null && s.ticket == null && !s.lost) {
            forgetReply(s);
            s.txnNumber = txnNumber;
            s.ticket = new Ticket(session);
            s.lost = false;
            s.leadership = leadership;
            s.generation = generation;
            evictByCount();
            return new Begin(null, s.ticket, null);
        }

        if (s.leadership != leadership || s.generation != generation) {
            throw error(217, "IncompleteTransactionHistory", "The retryable write " + session + " #" + txnNumber
                    + " was applied under another leadership or before a re-sync, whether it still holds is not known");
        }

        if (s.ticket != null) {
            return new Begin(null, null, s.ticket.ended);
        }

        if (s.reply == null) {
            throw error(217, "IncompleteTransactionHistory", "The retryable write " + session + " #" + txnNumber + " was executed, its reply is not available");
        }

        return new Begin(new LinkedHashMap<>(s.reply), null, null);
    }

    private static MorphiumDriverException error(int code, String reason, String message) {
        MorphiumDriverException e = new MorphiumDriverException(message);
        e.setMongoCode(code);
        e.setMongoReason(reason);
        return e;
    }

    /** The write ran and this is its reply: a later write with the same session and number gets it. */
    public void complete(Ticket ticket, Map<String, Object> reply) {
        Map<String, Object> copy = new LinkedHashMap<>(reply);
        long bytes = estimatedBytes(copy);

        synchronized (this) {
            Session s = end(ticket);

            if (s != null) {
                s.reply = copy;
                s.replyBytes = bytes;
                replyBytes += bytes;
                withReply.add(s);

                for (Iterator<Session> it = withReply.iterator(); replyBytes > maxReplyBytes && it.hasNext(); ) {
                    Session oldest = it.next();
                    it.remove();
                    replyBytes -= oldest.replyBytes;
                    oldest.reply = null;
                    oldest.lost = true;
                }
            }
        }

        ticket.ended.complete(null);
    }

    /** The write changed nothing: a retry runs it again. */
    public void abandon(Ticket ticket) {
        synchronized (this) {
            // the number stays taken (a lower one is still refused), but a repetition of it runs again
            end(ticket);
        }

        ticket.ended.complete(null);
    }

    /** The write may have changed data and there is no reply to give: a retry is refused. */
    public void unknown(Ticket ticket) {
        synchronized (this) {
            Session s = end(ticket);

            if (s != null) {
                s.lost = true;
            }
        }

        ticket.ended.complete(null);
    }

    /** The data the stored replies speak of is gone (a re-sync dropped the databases): no repetition of an earlier write is answered with its reply. */
    public synchronized void invalidate() {
        generation++;
    }

    /** how many sessions are remembered (for tests and monitoring) */
    public synchronized int sessionCount() {
        return sessions.size();
    }

    /** the session of a running ticket, which loses the ticket; null if the session has moved on */
    private Session end(Ticket ticket) {
        Session s = sessions.get(ticket.session);

        if (s == null || s.ticket != ticket) {
            return null;
        }

        s.ticket = null;
        s.lastUsed = clock.getAsLong();
        return s;
    }

    private void forgetReply(Session s) {
        if (withReply.remove(s)) {
            replyBytes -= s.replyBytes;
        }

        s.reply = null;
    }

    private void evictExpired(long now) {
        // in order of last use: the first one that is not expired ends the walk
        for (Iterator<Session> it = sessions.values().iterator(); it.hasNext(); ) {
            Session s = it.next();

            if (now - s.lastUsed <= timeoutMillis) {
                return;
            }

            if (s.ticket == null) {
                forgetReply(s);
                it.remove();
            }
        }
    }

    private void evictByCount() {
        for (Iterator<Session> it = sessions.values().iterator(); sessions.size() > maxSessions && it.hasNext(); ) {
            Session s = it.next();

            if (s.ticket == null) {
                forgetReply(s);
                it.remove();
            }
        }
    }

    /** a rough size of a stored reply on the heap, enough to bound the ledger */
    private static long estimatedBytes(Object value) {
        if (value instanceof String s) {
            return 40 + 2L * s.length();
        }

        if (value instanceof Map<?, ?> map) {
            long sum = 48;

            for (var e : map.entrySet()) {
                sum += 32 + estimatedBytes(e.getKey()) + estimatedBytes(e.getValue());
            }

            return sum;
        }

        if (value instanceof Iterable<?> items) {
            long sum = 24;

            for (Object item : items) {
                sum += 8 + estimatedBytes(item);
            }

            return sum;
        }

        byte[] binary = BinaryData.bytesOf(value);

        if (binary != null) {
            return 16 + binary.length;
        }

        if (value != null && value.getClass().isArray()) {
            return 16 + 8L * java.lang.reflect.Array.getLength(value);
        }

        return 24;
    }
}
