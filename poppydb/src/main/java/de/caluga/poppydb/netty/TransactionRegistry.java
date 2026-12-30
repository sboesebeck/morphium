package de.caluga.poppydb.netty;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Predicate;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.LogRedaction;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumDriverException;
import de.caluga.morphium.driver.MorphiumTransactionContext;
import de.caluga.morphium.driver.inmem.InMemoryDriver;
import de.caluga.poppydb.auth.AuthenticatedUser;

/**
 * The transactions of a PoppyDB server (#602). A transaction belongs to the logical session ({@code lsid}) and its user, not to a
 * connection: the statements and the commit of a client may arrive over different connections. The answers are those of mongod.
 * <p>
 * The registry lives in memory. After a restart or a failover it cannot tell whether a transaction was committed, so a commit of an
 * unknown transaction is answered with {@code UnknownTransactionCommitResult}, never with {@code TransientTransactionError}.
 * <p>
 * Lock order: the lock of a session, then the locks of the driver.
 */
public class TransactionRegistry implements AutoCloseable {

    static final String TRANSIENT = "TransientTransactionError";
    static final String UNKNOWN_RESULT = "UnknownTransactionCommitResult";

    /** every open transaction holds a copy of the data */
    static final int DEFAULT_MAX_OPEN = 32;
    /** like mongod's transactionLifetimeLimitSeconds */
    static final long DEFAULT_LIFETIME_MS = 60_000;
    /** how long the outcome of a finished transaction is kept for a repeated commit, like mongod's session timeout */
    private static final long KEEP_FINISHED_MS = TimeUnit.MINUTES.toMillis(30);
    private static final int MAX_FINISHED = 10_000;
    /** built in advance: after an OutOfMemoryError there may be nothing left to build it with */
    private static final Map<String, Object> COMMIT_DIED = error(8, "UnknownError", "commitTransaction failed with a JVM error",
            UNKNOWN_RESULT);

    private static final Logger log = LoggerFactory.getLogger(TransactionRegistry.class);

    record Key(String lsid, AuthenticatedUser user) {
    }

    /** the key under which the answer of a successful commit carries its {@link CommitPoint} to the handler, never sent */
    static final String COMMIT_POINT = "$commitPoint";

    /**
     * What a commit has to be acknowledged up to: the sequence of its last event, under the leadership ({@code leadership}, the
     * replication coordinator or null) it was applied under.
     */
    record CommitPoint(long sequence, Object leadership) {
    }

    enum State {
        IN_PROGRESS, COMMITTED, ABORTED
    }

    /** the last transaction of a logical session; all fields but {@link #killed} are guarded by {@link #lock} */
    static final class Session {
        final Key key;
        final ReentrantLock lock = new ReentrantLock();
        long txnNumber = -1;
        State state;
        MorphiumTransactionContext context;
        /** what has to happen once the transaction is committed: notifications that do not go through the change stream */
        final List<Runnable> afterCommit = new ArrayList<>();
        long startedAt;
        /** where the committed transaction ends, null if it wrote nothing */
        private CommitPoint commitPoint;
        /** the answer of a commit that failed, repeated to a repeated commit */
        private Map<String, Object> failedCommit;
        long lastUse;
        /** the transaction is to be aborted by whoever gets the lock next */
        volatile boolean killed;
        private boolean removed;

        private Session(Key key) {
            this.key = key;
        }
    }

    /** a command that is answered with this error instead of being executed */
    static final class Refused extends Exception {
        final transient Map<String, Object> answer;

        Refused(Map<String, Object> answer) {
            super(String.valueOf(answer.get("errmsg")));
            this.answer = answer;
        }
    }

    private final InMemoryDriver driver;
    private final Map<Key, Session> sessions = new ConcurrentHashMap<>();
    private final AtomicInteger open = new AtomicInteger();
    private volatile int maxOpen = DEFAULT_MAX_OPEN;
    private volatile long lifetimeMs = DEFAULT_LIFETIME_MS;
    private ScheduledExecutorService reaper;
    private volatile boolean closed;

    public TransactionRegistry(InMemoryDriver driver) {
        this.driver = driver;
    }

    void setMaxOpen(int maxOpen) {
        this.maxOpen = maxOpen;
    }

    void setLifetimeMs(long lifetimeMs) {
        this.lifetimeMs = lifetimeMs;
    }

    public int openTransactions() {
        return open.get();
    }

    static Map<String, Object> error(int code, String codeName, String errmsg, String... labels) {
        Map<String, Object> answer = Doc.of("ok", 0.0, "code", code, "codeName", codeName, "errmsg", errmsg);

        if (labels.length > 0) {
            answer.put("errorLabels", List.of(labels));
        }

        return answer;
    }

    private static Map<String, Object> noSuchTransaction(long txnNumber, String label) {
        return error(251, "NoSuchTransaction", "Transaction with txnNumber " + txnNumber + " does not exist or has been aborted", label);
    }

    /**
     * Starts or continues a transaction for one statement. The session returned is locked, the caller installs its context, runs the
     * statement and calls {@link #endStatement}.
     */
    Session beginStatement(Key key, long txnNumber, boolean start) throws Refused {
        Session s = lock(key, start);

        if (s == null) {
            throw new Refused(noSuchTransaction(txnNumber, TRANSIENT));
        }

        boolean ok = false;

        try {
            if (start) {
                start(s, txnNumber);
            } else if (txnNumber < s.txnNumber) {
                throw new Refused(error(225, "TransactionTooOld", "txnNumber " + txnNumber + " is older than " + s.txnNumber));
            } else if (txnNumber > s.txnNumber || s.state == State.ABORTED) {
                throw new Refused(noSuchTransaction(txnNumber, TRANSIENT));
            } else if (s.state == State.COMMITTED) {
                throw new Refused(error(256, "TransactionCommitted", "Transaction with txnNumber " + txnNumber + " has been committed"));
            }

            s.lastUse = System.currentTimeMillis();
            ok = true;
            return s;
        } finally {
            if (!ok) {
                unlock(s);
            }
        }
    }

    private void start(Session s, long txnNumber) throws Refused {
        if (txnNumber < s.txnNumber) {
            throw new Refused(error(225, "TransactionTooOld", "txnNumber " + txnNumber + " is older than " + s.txnNumber));
        }

        if (txnNumber == s.txnNumber) {
            if (s.state == State.IN_PROGRESS) {
                throw new Refused(error(117, "ConflictingOperationInProgress", "Transaction " + txnNumber + " is already in progress"));
            }

            throw new Refused(s.state == State.COMMITTED
                    ? error(256, "TransactionCommitted", "Transaction with txnNumber " + txnNumber + " has been committed")
                    : noSuchTransaction(txnNumber, TRANSIENT));
        }

        end(s, State.ABORTED);

        if (closed) {
            throw new Refused(error(91, "ShutdownInProgress", "server is shutting down", TRANSIENT));
        }

        if (open.incrementAndGet() > maxOpen) {
            open.decrementAndGet();
            throw new Refused(error(246, "SnapshotUnavailable", "too many open transactions (limit " + maxOpen + ")", TRANSIENT));
        }

        boolean started = false;

        try {
            driver.setTransactionContext(null);
            s.context = driver.startTransaction(false);
            started = true;
        } catch (MorphiumDriverException e) {
            // the memory watermark: a transaction is a copy of the data
            throw new Refused(error(146, "ExceededMemoryLimit", e.getMessage(), TRANSIENT));
        } finally {
            driver.setTransactionContext(null);

            if (!started) {
                open.decrementAndGet();
            }
        }

        s.txnNumber = txnNumber;
        s.state = State.IN_PROGRESS;
        s.killed = false;
        s.failedCommit = null;
        s.commitPoint = null;
        s.startedAt = System.currentTimeMillis();
        startReaper();
    }

    /** ends the statement of {@link #beginStatement}; a failed statement aborts the transaction */
    void endStatement(Session s, boolean failed) {
        try {
            if (failed || s.killed) {
                end(s, State.ABORTED);
            }

            s.lastUse = System.currentTimeMillis();
        } finally {
            unlock(s);
        }
    }

    /**
     * @param emptyStart   the commit carries {@code startTransaction}: a transaction without a statement
     * @param precondition checked under the commit lock of the driver, throws if nothing may be applied
     * @param leadership   see {@link CommitPoint}
     */
    Map<String, Object> commit(Key key, long txnNumber, boolean emptyStart, Runnable precondition, Object leadership) {
        Session s = lock(key, emptyStart);

        if (s == null) {
            return noSuchTransaction(txnNumber, UNKNOWN_RESULT);
        }

        try {
            if (emptyStart && txnNumber > s.txnNumber) {
                end(s, State.ABORTED);
                s.txnNumber = txnNumber;
                s.state = State.COMMITTED;
                s.commitPoint = null;
                return Doc.of("ok", 1.0);
            }

            if (txnNumber != s.txnNumber) {
                return noSuchTransaction(txnNumber, UNKNOWN_RESULT);
            }

            // a repeated commit waits for its write concern again
            if (s.state == State.COMMITTED) {
                return committed(s);
            }

            if (s.state == State.ABORTED) {
                // a failed commit answers the same again: "no such transaction, run it again" must not follow a failure of unknown kind
                return s.failedCommit != null ? new LinkedHashMap<>(s.failedCommit) : noSuchTransaction(txnNumber, TRANSIENT);
            }

            List<Runnable> afterCommit = new ArrayList<>(s.afterCommit);

            try {
                driver.setTransactionContext(s.context);
                var result = driver.commitTransaction(precondition);
                s.commitPoint = result.eventCount() == 0 ? null : new CommitPoint(result.lastSequence(), leadership);
            } catch (Exception e) {
                log.debug("Commit failed: {}", LogRedaction.describe(e), LogRedaction.forLog(e));
                // the driver applies completely or not at all
                finish(s, State.ABORTED);
                s.failedCommit = commitError(e);
                return new LinkedHashMap<>(s.failedCommit);
            } catch (Error e) {
                // unlike an exception it does not tell whether something was applied
                s.failedCommit = COMMIT_DIED;
                finish(s, State.ABORTED);
                log.error("Commit failed: {}", LogRedaction.describe(e), LogRedaction.forLog(e));
                return new LinkedHashMap<>(COMMIT_DIED);
            } finally {
                driver.setTransactionContext(null);
            }

            finish(s, State.COMMITTED);
            afterCommit.forEach(Runnable::run);
            return committed(s);
        } finally {
            s.lastUse = System.currentTimeMillis();
            unlock(s);
        }
    }

    /**
     * The answer to a commit on a node that is not primary. It never commits, and it claims only what is certain: a recorded abort is
     * answered as such. A recorded commit is no {@code ok}: the new primary may not have the write and roll it back.
     */
    Map<String, Object> commitWhileNotPrimary(Key key, long txnNumber) {
        Session s = lock(key, false);

        if (s != null) {
            try {
                if (txnNumber == s.txnNumber && s.state == State.ABORTED) {
                    return s.failedCommit != null ? new LinkedHashMap<>(s.failedCommit) : noSuchTransaction(txnNumber, TRANSIENT);
                }
            } finally {
                unlock(s);
            }
        }

        return error(10107, "NotWritablePrimary", "not primary", UNKNOWN_RESULT);
    }

    private static Map<String, Object> committed(Session s) {
        Map<String, Object> answer = Doc.of("ok", 1.0);

        if (s.commitPoint != null) {
            answer.put(COMMIT_POINT, s.commitPoint);
        }

        return answer;
    }

    private static Map<String, Object> commitError(Exception e) {
        Object code = 8;
        Map<String, Object> answer = Doc.of("ok", 0.0, "errmsg", "commitTransaction failed: " + e.getMessage());

        if (e instanceof MorphiumDriverException mde) {
            if (mde.getMongoCode() != null) {
                code = mde.getMongoCode();
            }

            if (mde.getMongoReason() != null) {
                answer.put("codeName", mde.getMongoReason());
            }

            if (mde.getErrorLabels() != null) {
                answer.put("errorLabels", mde.getErrorLabels());
            }
        }

        answer.put("code", code);
        return answer;
    }

    Map<String, Object> abort(Key key, long txnNumber) {
        Session s = lock(key, false);

        if (s == null) {
            return noSuchTransaction(txnNumber, TRANSIENT);
        }

        try {
            if (txnNumber == s.txnNumber && s.state == State.COMMITTED) {
                return error(256, "TransactionCommitted", "Transaction with txnNumber " + txnNumber + " has been committed");
            }

            if (txnNumber != s.txnNumber || s.state != State.IN_PROGRESS) {
                return noSuchTransaction(txnNumber, TRANSIENT);
            }

            end(s, State.ABORTED);
            return Doc.of("ok", 1.0);
        } finally {
            s.lastUse = System.currentTimeMillis();
            unlock(s);
        }
    }

    /** the locked session, a new one if {@code create}, else null; a pending kill or expiry is applied */
    private Session lock(Key key, boolean create) {
        while (true) {
            Session s = create ? sessions.computeIfAbsent(key, Session::new) : sessions.get(key);

            if (s == null) {
                return null;
            }

            s.lock.lock();

            if (s.removed) {
                s.lock.unlock();
                continue;
            }

            if (s.killed || expired(s)) {
                end(s, State.ABORTED);
            }

            return s;
        }
    }

    private void unlock(Session s) {
        // a session that never had a transaction is not kept
        if (s.state == null) {
            s.removed = true;
            sessions.remove(s.key, s);
        }

        s.lock.unlock();
    }

    private boolean expired(Session s) {
        return s.state == State.IN_PROGRESS && System.currentTimeMillis() - s.startedAt > lifetimeMs;
    }

    /** aborts an open transaction; lock held */
    private void end(Session s, State state) {
        if (s.state != State.IN_PROGRESS) {
            return;
        }

        MorphiumTransactionContext before = driver.getTransactionContext();

        try {
            driver.setTransactionContext(s.context);
            driver.abortTransaction();
        } finally {
            driver.setTransactionContext(before);
            finish(s, state);
        }
    }

    private void finish(Session s, State state) {
        s.state = state;
        s.context = null;
        s.killed = false;
        s.afterCommit.clear();
        open.decrementAndGet();
    }

    /**
     * Aborts the open transactions that match. One that is running a statement or a commit right now is aborted when that is done: the
     * caller never waits.
     */
    void kill(Predicate<Key> which) {
        for (Session s : sessions.values()) {
            if (which.test(s.key)) {
                s.killed = true;
                reapOne(s);
            }
        }
    }

    /** a node that is not primary any more has no open transaction */
    public void abortAll() {
        kill(key -> true);
    }

    private void reapOne(Session s) {
        if (!s.lock.tryLock()) {
            return;
        }

        try {
            if (s.state != State.IN_PROGRESS) {
                s.killed = false;
            } else if (s.killed || expired(s)) {
                log.info("Aborting a transaction ({})", s.killed ? "killed" : "older than " + lifetimeMs + " ms");
                end(s, State.ABORTED);
            }
        } finally {
            s.lock.unlock();
        }
    }

    void reap() {
        long now = System.currentTimeMillis();
        List<Session> finished = new ArrayList<>();

        for (Session s : sessions.values()) {
            reapOne(s);

            if (s.state != State.IN_PROGRESS) {
                finished.add(s);
            }
        }

        finished.sort(Comparator.comparingLong(s -> s.lastUse));
        int surplus = finished.size() - MAX_FINISHED;

        for (Session s : finished) {
            if ((surplus-- > 0 || now - s.lastUse > KEEP_FINISHED_MS) && s.lock.tryLock()) {
                try {
                    if (s.state != State.IN_PROGRESS) {
                        s.removed = true;
                        sessions.remove(s.key, s);
                    }
                } finally {
                    s.lock.unlock();
                }
            }
        }
    }

    private synchronized void startReaper() {
        if (reaper != null || closed) {
            return;
        }

        reaper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "poppydb-transaction-reaper");
            t.setDaemon(true);
            return t;
        });
        reaper.scheduleWithFixedDelay(() -> {
            try {
                reap();
            } catch (Throwable e) {
                log.error("Error reaping transactions", e);
            }
        }, 1, 1, TimeUnit.SECONDS);
    }

    /** server shutdown: every transaction is gone */
    @Override
    public synchronized void close() {
        closed = true;

        if (reaper != null) {
            reaper.shutdownNow();
            reaper = null;
        }

        abortAll();
        sessions.clear();
    }
}
