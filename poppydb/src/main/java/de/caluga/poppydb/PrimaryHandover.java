package de.caluga.poppydb;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.caluga.poppydb.election.ElectionManager;
import io.netty.channel.Channel;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future;

/**
 * #715: how the primary of an election based set gives up its leadership without losing writes: park,
 * catch up, step down, answer. While it runs, the command handlers keep every command that changes data
 * in the queue of its connection instead of executing it; everything else, hello included, goes on as
 * before, so the secondaries keep replicating and reporting. One handover runs at a time, on a thread of
 * its own.
 */
public class PrimaryHandover {

    private static final Logger log = LoggerFactory.getLogger(PrimaryHandover.class);

    /** a member that has not reached the target and has not advanced for this long is given up */
    private static final long STALL_MS = 2000;
    /** once a majority has the target, the others get this long */
    private static final long MAJORITY_GRACE_MS = 1000;
    /** the barriers over the event loops get this long even without a catch-up budget */
    private static final long MIN_BARRIER_MS = 1000;
    private static final long POLL_MS = 10;

    public enum Outcome {
        /** not the primary of a set with other members: nothing was done */
        NOT_APPLICABLE,
        STEPPED_DOWN,
        /** the step down did not take place */
        FAILED
    }

    private static final class Run {
        private final CompletableFuture<Outcome> done = new CompletableFuture<>();
        private volatile long deadline;

        private Run(long deadline) {
            this.deadline = deadline;
        }
    }

    private final Supplier<ElectionManager> election;
    private final Supplier<ReplicationCoordinator> coordinator;
    private final LongSupplier sequence;
    private final Supplier<EventLoopGroup> workers;
    private final BooleanSupplier shuttingDown;

    private final AtomicReference<Run> running = new AtomicReference<>();
    // the leadership that is being handed over: a new leadership has another coordinator and never starts with it
    private volatile ReplicationCoordinator holdFor;
    private volatile boolean leaving;
    private volatile boolean skipOnShutdown;
    private final Map<Channel, Consumer<Boolean>> held = new ConcurrentHashMap<>();
    private volatile Runnable beforeStepDownForTest;

    PrimaryHandover(Supplier<ElectionManager> election, Supplier<ReplicationCoordinator> coordinator,
                    LongSupplier sequence, Supplier<EventLoopGroup> workers, BooleanSupplier shuttingDown) {
        this.election = election;
        this.coordinator = coordinator;
        this.sequence = sequence;
        this.workers = workers;
        this.shuttingDown = shuttingDown;
    }

    /** whether commands that change data have to wait */
    public boolean isHolding() {
        ReplicationCoordinator leadership = holdFor;
        return leadership != null && leadership == coordinator.get();
    }

    /**
     * Remembers a connection with waiting commands. Only to be called on the channel's event loop. Once the
     * handover is over, release runs there: true to execute what waits, false to refuse it as not primary.
     */
    public void hold(Channel channel, Consumer<Boolean> release) {
        held.put(channel, release);
    }

    /** true from a shutdown command on: this node must not follow the next primary, it is about to stop */
    boolean isLeaving() {
        return leaving;
    }

    /** a forced shutdown stops without handing over */
    public void skipOnShutdown() {
        skipOnShutdown = true;
    }

    void reset() {
        leaving = false;
        skipOnShutdown = false;
    }

    /** test hook: runs between the catch-up and the step down, to make that one fail */
    void setBeforeStepDownForTest(Runnable hook) {
        beforeStepDownForTest = hook;
    }

    /**
     * Starts a handover.
     *
     * @return its outcome, or null if one is running already
     */
    public CompletableFuture<Outcome> start(int stepDownSecs, long catchUpMs) {
        Run run = new Run(System.currentTimeMillis() + catchUpMs);

        if (!running.compareAndSet(null, run)) {
            return null;
        }

        ElectionManager manager = election.get();
        ReplicationCoordinator leadership = coordinator.get();

        if (manager == null || !manager.isLeader() || manager.getPeerCount() == 0 || leadership == null) {
            running.set(null);
            run.done.complete(Outcome.NOT_APPLICABLE);
            return run.done;
        }

        Thread thread = new Thread(() -> handOver(run, manager, leadership, stepDownSecs, catchUpMs),
                "poppydb-handover-" + manager.getMyAddress());
        thread.setDaemon(true);
        thread.start();
        return run.done;
    }

    /** {@link #start} for the shutdown command: the node stays away from the next primary unless it remains one */
    public CompletableFuture<Outcome> startForShutdown(int stepDownSecs, long catchUpMs) {
        boolean wasLeaving = leaving;
        leaving = true;
        CompletableFuture<Outcome> done = start(stepDownSecs, catchUpMs);

        if (done == null) {
            // refused: an earlier shutdown command may be the one that is running
            leaving = wasLeaving;
            return null;
        }

        return done.whenComplete((outcome, error) -> {
            ElectionManager manager = election.get();

            if (manager != null && manager.isLeader()) {
                leaving = false;
            }
        });
    }

    /** the handover of {@code PoppyDB.shutdown()}: waits for it, never longer than its budget and a little */
    void beforeShutdown(int stepDownSecs, long catchUpMs) {
        if (skipOnShutdown) {
            return;
        }

        try {
            CompletableFuture<Outcome> done = start(stepDownSecs, catchUpMs);

            if (done == null) {
                Run other = running.get();

                if (other == null) {
                    done = start(stepDownSecs, catchUpMs);
                } else {
                    // one is running already: it gets no more time than this one would have had
                    other.deadline = Math.min(other.deadline, System.currentTimeMillis() + catchUpMs);
                    done = other.done;
                }
            }

            if (done != null) {
                done.get(catchUpMs + 2 * MIN_BARRIER_MS + STALL_MS, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while handing over - shutdown goes on");
        } catch (TimeoutException e) {
            log.warn("The handover did not finish within its limit - shutdown goes on");
        } catch (Exception e) {
            log.error("The handover failed - shutdown goes on: {}", e.getMessage(), e);
        }
    }

    private void handOver(Run run, ElectionManager manager, ReplicationCoordinator leadership, int stepDownSecs,
                          long catchUpMs) {
        Outcome outcome = Outcome.FAILED;

        try {
            holdFor = leadership;

            // every write that was checked before the flag was set runs on an event loop: once each of them
            // has run an empty task, those writes are applied and in the change stream
            if (!onEveryWorker(loop -> { }, Math.max(run.deadline - System.currentTimeMillis(), MIN_BARRIER_MS))) {
                log.warn("Not every event loop finished its running command in time - the catch-up target may "
                        + "lack the last writes");
            }

            if (catchUpMs > 0) {
                catchUp(run, manager, leadership, sequence.getAsLong());
            }

            if (beforeStepDownForTest != null) {
                beforeStepDownForTest.run();
            }

            if (coordinator.get() == leadership) {
                // waits the last report covers end acknowledged, the step down would release them otherwise
                leadership.completeAcknowledgedWaiters();

                if (manager.stepDown(stepDownSecs, 0, true)) {
                    outcome = Outcome.STEPPED_DOWN;
                }
            }
        } catch (Throwable e) {
            log.error("Handing over failed: {}", e.getMessage(), e);
        } finally {
            holdFor = null;

            try {
                release(leadership, outcome);
            } finally {
                running.set(null);
                run.done.complete(outcome);
            }
        }
    }

    private void catchUp(Run run, ElectionManager manager, ReplicationCoordinator leadership, long target) {
        if (target <= 0) {
            return;
        }

        List<String> members = manager.getPeerAddresses();
        Map<String, Long> acknowledged = new HashMap<>();
        Map<String, Long> advancedAt = new HashMap<>();
        long now = System.currentTimeMillis();

        for (String member : members) {
            acknowledged.put(member, leadership.getAcknowledgedSequence(member));
            advancedAt.put(member, now);
        }

        // the primary plus half of the members, rounded down, are a majority
        int enough = (members.size() + 1) / 2;
        long majoritySince = 0;

        while (manager.isLeader() && coordinator.get() == leadership) {
            now = System.currentTimeMillis();
            int reached = 0;
            boolean advancing = false;
            List<String> behind = new ArrayList<>();

            for (String member : members) {
                long seq = leadership.getAcknowledgedSequence(member);

                if (seq > acknowledged.get(member)) {
                    acknowledged.put(member, seq);
                    advancedAt.put(member, now);
                }

                if (seq >= target) {
                    reached++;
                } else if (manager.isPeerReachable(member)) {
                    behind.add(member);
                    advancing |= now - advancedAt.get(member) < STALL_MS;
                }
            }

            if (reached >= enough && majoritySince == 0) {
                majoritySince = now;
            }

            if (reached == members.size()) {
                return;
            }

            if (majoritySince > 0 && now - majoritySince >= MAJORITY_GRACE_MS) {
                log.warn("Catch-up: a majority has the target sequence {}, not waiting for the rest, acknowledged={}", target, acknowledged);
                return;
            }

            if (behind.isEmpty() || !advancing || now >= run.deadline) {
                log.warn("Catch-up did not finish, stepping down anyway: target sequence={}, acknowledged={}",
                        target, acknowledged);
                return;
            }

            try {
                Thread.sleep(POLL_MS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void release(ReplicationCoordinator leadership, Outcome outcome) {
        ElectionManager manager = election.get();
        // a node that stops executes nothing any more, the client repeats it on the next primary
        boolean execute = outcome != Outcome.STEPPED_DOWN && manager != null && manager.isLeader()
                && coordinator.get() == leadership && !shuttingDown.getAsBoolean();

        // on each loop after whatever saw the flag set, so no connection is missed
        if (!onEveryWorker(loop -> held.forEach((channel, action) -> {
            if (channel.eventLoop() == loop && held.remove(channel, action)) {
                action.accept(execute);
            }
        }), MIN_BARRIER_MS)) {
            log.warn("Not every event loop released its waiting commands in time");
        }
    }

    /** runs the task once on every worker event loop and waits for all, false if that took longer than the limit */
    private boolean onEveryWorker(Consumer<EventExecutor> task, long limitMs) {
        EventLoopGroup group = workers.get();

        if (group == null || group.isShuttingDown()) {
            return true;
        }

        List<Future<?>> submitted = new ArrayList<>();

        for (EventExecutor loop : group) {
            submitted.add(loop.submit(() -> task.accept(loop)));
        }

        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(limitMs);

        for (Future<?> future : submitted) {
            if (!future.awaitUninterruptibly(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                return false;
            }
        }

        return true;
    }
}
