package de.caluga.morphium.driver.retry;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * The server sessions of a driver for retryable writes (#568): a write borrows one, uses the next transaction number and gives it back.
 * A session is given back only when the fate of its write is known; otherwise it is simply forgotten and the server expires it.
 */
public final class RetryableSessions {

    public static final class Session {
        private final UUID lsid = UUID.randomUUID();
        private long txnNumber;
        private long timeoutNanos;
        private long returnedAt;

        public UUID getLsid() {
            return lsid;
        }

        public long getTxnNumber() {
            return txnNumber;
        }
    }

    // LIFO: the pool only grows as far as writes actually run concurrently
    private final Deque<Session> idle = new ArrayDeque<>();
    private final Set<String> refusing = ConcurrentHashMap.newKeySet();
    private final LongSupplier nanoClock;

    public RetryableSessions() {
        this(System::nanoTime);
    }

    public RetryableSessions(LongSupplier nanoClock) {
        this.nanoClock = nanoClock;
    }

    /** A session with a transaction number nobody has sent yet. */
    public synchronized Session borrow(int timeoutMinutes) {
        dropExpired();
        Session s = idle.pollFirst();

        if (s == null) {
            s = new Session();
        }

        s.txnNumber++;
        // a minute less than the server keeps it
        s.timeoutNanos = TimeUnit.MINUTES.toNanos(Math.max(0, timeoutMinutes - 1));
        return s;
    }

    public synchronized void giveBack(Session s) {
        s.returnedAt = nanoClock.getAsLong();
        idle.addFirst(s);
        dropExpired();
    }

    private void dropExpired() {
        long now = nanoClock.getAsLong();
        idle.removeIf(s -> now - s.returnedAt >= s.timeoutNanos);
    }

    /** Takes the idle sessions out of the pool, for endSessions; also forgets which servers refused. */
    public synchronized List<UUID> drain() {
        dropExpired();
        List<UUID> ret = new ArrayList<>(idle.size());
        idle.forEach(s -> ret.add(s.lsid));
        idle.clear();
        refusing.clear();
        return ret;
    }

    /** The server answered that it does not take transaction numbers, whatever its hello says. */
    public void refuse(String server) {
        refusing.add(server);
    }

    public boolean isRefused(String server) {
        return refusing.contains(server);
    }
}
