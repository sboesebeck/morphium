package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.MorphiumId;

/**
 * GH-622: after terminate() a task is rejected once, no listener or callback is started any more,
 * and no claim or exclusive lock is left behind.
 */
@Tag("messaging")
class MessagingRejectedTaskTest extends MessagingLoopTestSupport {

    static class HookedSingle extends SingleCollectionMessaging {
        volatile Runnable afterLock;

        @Override
        public boolean lockMessage(Msg m, String lockId, Date delAt) {
            boolean ret = super.lockMessage(m, lockId, delAt);
            runHookOf(afterLock);
            return ret;
        }
    }

    static class HookedDual extends DualChannelMessaging {
        volatile Runnable afterLock;

        @Override
        public boolean lockMessage(Msg m, String lockId, Date delAt) {
            boolean ret = super.lockMessage(m, lockId, delAt);
            runHookOf(afterLock);
            return ret;
        }
    }

    static class HookedMulti extends MultiCollectionMessaging {
        volatile Runnable afterLock;

        @Override
        public boolean lockMessage(Msg m, String lockId, Date delAt) {
            boolean ret = super.lockMessage(m, lockId, delAt);
            runHookOf(afterLock);
            return ret;
        }
    }

    private static void runHookOf(Runnable r) {
        if (r != null) {
            r.run();
        }
    }

    private MorphiumMessaging startedHooked(String implementation, Runnable[] afterLock) throws Exception {
        MorphiumMessaging m = switch (implementation) {
            case STANDARD -> new HookedSingle();
            case DUAL -> new HookedDual();
            default -> new HookedMulti();
        };
        register(m);
        m.init(morphium);
        startAndAwait(m);
        Runnable hook = () -> runHookOf(afterLock[0]);

        if (m instanceof HookedSingle s) {
            s.afterLock = hook;
        } else if (m instanceof HookedDual d) {
            d.afterLock = hook;
        } else {
            ((HookedMulti) m).afterLock = hook;
        }

        return m;
    }

    private Msg exclusive(String topic) {
        Msg msg = new Msg(topic, "exclusive", "value");
        msg.setExclusive(true);
        msg.setTtl(600_000);
        return msg;
    }

    private static String lockCollection(MorphiumMessaging m, String topic) {
        return m.getLockCollectionName(topic);
    }

    private long processed(MorphiumMessaging receiver, String topic, MorphiumId id) {
        Msg stored = morphium.createQueryFor(Msg.class, receiver.getCollectionName(topic)).f("_id").eq(id).get();
        return stored == null || stored.getProcessedBy() == null ? 0 : stored.getProcessedBy().size();
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void taskAfterTerminateReturns(String implementation) throws Exception {
        MorphiumMessaging m = started(implementation);
        m.terminate();
        AtomicBoolean ran = new AtomicBoolean();
        Method queueOrRun = m.getClass().getDeclaredMethod("queueOrRun", Runnable.class);
        queueOrRun.setAccessible(true);

        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            queueOrRun.invoke(m, (Runnable) () -> ran.set(true));
        });
        assertTrue(ran.get(), "a rejected task has to run for its cleanup");
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void queuedMessageTaskCallsNoListenerAfterTerminate(String implementation) throws Exception {
        MorphiumMessaging receiver = started(implementation);
        MorphiumMessaging sender = started(implementation);
        AtomicInteger calls = new AtomicInteger();
        receiver.addListenerForTopic("t", (m, msg) -> {
            calls.incrementAndGet();
            return null;
        });
        CapturingPool pool = capture(receiver);

        sender.sendMessage(new Msg("t", "broadcast", ""));
        Msg direct = new Msg("t", "direct", "");
        direct.setRecipient(receiver.getSenderId());
        sender.sendMessage(direct);
        // DualChannel hands direct messages to its dispatcher, which calls the listener itself
        int expected = implementation.equals(DUAL) ? 1 : 2;
        await("queued tasks", () -> pool.tasks.size() >= expected);
        await("direct delivery", () -> !implementation.equals(DUAL) || calls.get() == 1);
        int before = calls.get();

        receiver.terminate();
        pool.tasks.forEach(Runnable::run);
        assertEquals(before, calls.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void queuedAnswerCallbackIsNotCalledAfterTerminate(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        MorphiumMessaging responder = started(implementation);
        responder.addListenerForTopic("q", (m, msg) -> new Msg("q", "answer", ""));
        CapturingPool pool = capture(requester);
        AtomicInteger callbacks = new AtomicInteger();

        requester.sendAndAwaitAsync(new Msg("q", "question", ""), 60_000, msg -> callbacks.incrementAndGet());
        await("a queued task", () -> !pool.tasks.isEmpty());

        if (implementation.equals(STANDARD)) {
            // the first task processes the answer and queues the callback
            pool.tasks.get(0).run();
            await("the queued callback", () -> pool.tasks.size() >= 2);
        }

        requester.terminate();
        pool.tasks.forEach(Runnable::run);
        assertEquals(0, callbacks.get());
    }

    /** terminate() between taking the exclusive lock and calling the listener */
    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void terminateAfterTheLockReleasesIt(String implementation) throws Exception {
        Runnable[] afterLock = new Runnable[1];
        MorphiumMessaging receiver = startedHooked(implementation, afterLock);
        MorphiumMessaging sender = started(implementation);
        AtomicInteger calls = new AtomicInteger();
        receiver.addListenerForTopic("t", (m, msg) -> {
            calls.incrementAndGet();
            return null;
        });
        CapturingPool pool = capture(receiver);
        AtomicBoolean locked = new AtomicBoolean();
        afterLock[0] = () -> {
            locked.set(true);
            receiver.terminate();
        };

        Msg msg = exclusive("t");
        sender.sendMessage(msg);
        await("a queued task", () -> !pool.tasks.isEmpty());
        pool.tasks.get(0).run();

        assertTrue(locked.get(), "the lock was never taken");
        assertEquals(0, calls.get());
        assertEquals(0, locks(lockCollection(receiver, "t")));
        assertEquals(0, processed(receiver, "t", msg.getMsgId()));
    }

    /** MultiCollectionMessaging takes the lock before the task is queued */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void queuedExclusiveTaskReleasesItsLock(boolean returnedByShutdown) throws Exception {
        MorphiumMessaging receiver = started(MULTI);
        Msg msg = exclusive("late");
        msg.setSender("somebody");
        msg.setMsgId(new MorphiumId());
        msg.setProcessedBy(new ArrayList<>());
        morphium.store(msg, receiver.getCollectionName("late"), null);
        CapturingPool pool = capture(receiver);
        pool.returnPendingOnShutdown = returnedByShutdown;
        AtomicInteger calls = new AtomicInteger();

        // polls the pending message: claim and lock are taken, the listener task is queued
        receiver.addListenerForTopic("late", (m, message) -> {
            calls.incrementAndGet();
            return null;
        });
        await("a queued task", () -> !pool.tasks.isEmpty());
        assertEquals(1, locks(lockCollection(receiver, "late")));

        receiver.terminate();

        if (!returnedByShutdown) {
            pool.tasks.forEach(Runnable::run);
        }

        assertEquals(0, calls.get());
        assertEquals(0, locks(lockCollection(receiver, "late")));
        assertTrue(((java.util.Set<?>) field(receiver, "processingMessages")).isEmpty());
    }

    @Test
    void queuedDirectMessagePollTaskDoesNothingAfterTerminate() throws Exception {
        MultiCollectionMessaging receiver = (MultiCollectionMessaging) started(MULTI);
        AtomicInteger calls = new AtomicInteger();
        receiver.addListenerForTopic("t", (m, msg) -> {
            calls.incrementAndGet();
            return null;
        });
        CapturingPool pool = capture(receiver);
        Msg msg = new Msg("t", "dm", "value");
        msg.setSender("somebody");
        msg.setRecipient(receiver.getSenderId());
        morphium.store(msg, receiver.getDMCollectionName(), null);
        await("the change stream task", () -> !pool.tasks.isEmpty());
        ((java.util.Set<?>) field(receiver, "processingMessages")).clear();
        Method poll = MultiCollectionMessaging.class.getDeclaredMethod("pollAndProcessAllDms");
        poll.setAccessible(true);
        int queued = pool.tasks.size();
        poll.invoke(receiver);
        Method byTopic = MultiCollectionMessaging.class.getDeclaredMethod("pollAndProcessDms", String.class);
        byTopic.setAccessible(true);
        byTopic.invoke(receiver, "t");
        assertTrue(pool.tasks.size() >= queued + 2, "both polls have to queue a task");

        receiver.terminate();
        pool.tasks.forEach(Runnable::run);
        assertEquals(0, calls.get());
        assertEquals(1, morphium.createQueryFor(Msg.class, receiver.getDMCollectionName()).countAll());
    }
}
