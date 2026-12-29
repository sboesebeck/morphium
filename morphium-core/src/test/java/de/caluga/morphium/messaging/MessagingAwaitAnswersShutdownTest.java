package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** GH-624: callers waiting for answers react to terminate() and to an interrupt. */
@Tag("messaging")
class MessagingAwaitAnswersShutdownTest extends MessagingLoopTestSupport {
    private static final long TIMEOUT = 60_000;

    /** a caller blocked in one of the sendAndAwait methods */
    private static class Waiter {
        final AtomicReference<Object> result = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicBoolean interrupted = new AtomicBoolean();
        final Thread thread;

        Waiter(Callable<Object> call) {
            thread = Thread.ofPlatform().daemon().start(() -> {
                try {
                    result.set(call.call());
                } catch (Throwable t) {
                    failure.set(t);
                }

                interrupted.set(Thread.currentThread().isInterrupted());
            });
        }

        void awaitEnd() throws InterruptedException {
            thread.join(10_000);
            assertFalse(thread.isAlive(), "the caller is still waiting");
        }
    }

    private static Msg question() {
        Msg msg = new Msg("q", "question", "");
        msg.setTtl(TIMEOUT);
        return msg;
    }

    private static void awaitWaiting(MorphiumMessaging m) {
        await("a waiting caller", () -> m.waitingForAnswersCount() == 1);
    }

    private void addResponder(String implementation) throws Exception {
        MorphiumMessaging responder = started(implementation);
        responder.addListenerForTopic("q", (m, msg) -> {
            Msg answer = new Msg("q", "answer", "");
            answer.setTtl(TIMEOUT);
            return answer;
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void terminateWakesTheFirstAnswerCaller(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        Waiter waiter = new Waiter(() -> requester.sendAndAwaitFirstAnswer(question(), TIMEOUT, false));
        awaitWaiting(requester);

        requester.terminate();
        waiter.awaitEnd();
        assertInstanceOf(SingleCollectionMessaging.SystemShutdownException.class, waiter.failure.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void terminateWakesTheAnswersCaller(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        Waiter waiter = new Waiter(() -> requester.sendAndAwaitAnswers(question(), 1, TIMEOUT, false));
        awaitWaiting(requester);

        requester.terminate();
        waiter.awaitEnd();
        assertInstanceOf(SingleCollectionMessaging.SystemShutdownException.class, waiter.failure.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void terminateReturnsTheAnswersThatHaveArrived(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        addResponder(implementation);
        Waiter waiter = new Waiter(() -> requester.sendAndAwaitAnswers(question(), 2, TIMEOUT, true));
        await("the first answer", () -> requester.waitingForAnswersTotalCount() == 1);

        requester.terminate();
        waiter.awaitEnd();
        assertNull(waiter.failure.get());
        assertEquals(1, ((List<?>) waiter.result.get()).size());
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void interruptEndsTheFirstAnswerWait(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        Waiter waiter = new Waiter(() -> requester.sendAndAwaitFirstAnswer(question(), TIMEOUT, true));
        awaitWaiting(requester);

        waiter.thread.interrupt();
        waiter.awaitEnd();
        assertNull(waiter.failure.get());
        assertNull(waiter.result.get());
        assertTrue(waiter.interrupted.get(), "the interrupt flag is lost");
        assertEquals(0, requester.waitingForAnswersCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void interruptEndsTheAnswersWait(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        addResponder(implementation);
        Waiter waiter = new Waiter(() -> requester.sendAndAwaitAnswers(question(), 2, TIMEOUT, true));
        await("the first answer", () -> requester.waitingForAnswersTotalCount() == 1);

        waiter.thread.interrupt();
        waiter.awaitEnd();
        assertNull(waiter.failure.get());
        assertEquals(1, ((List<?>) waiter.result.get()).size());
        assertTrue(waiter.interrupted.get(), "the interrupt flag is lost");
        assertEquals(0, requester.waitingForAnswersCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void awaitingAfterTerminateThrows(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        requester.terminate();

        assertThrows(SingleCollectionMessaging.SystemShutdownException.class,
                     () -> requester.sendAndAwaitAnswers(question(), 1, TIMEOUT));
        assertThrows(SingleCollectionMessaging.SystemShutdownException.class,
                     () -> requester.sendAndAwaitFirstAnswer(question(), TIMEOUT));
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void closingMorphiumWakesACaller(String implementation) throws Exception {
        MorphiumMessaging requester = started(implementation);
        Waiter waiter = new Waiter(() -> requester.sendAndAwaitFirstAnswer(question(), TIMEOUT, false));
        awaitWaiting(requester);

        morphium.close();
        waiter.awaitEnd();
        assertInstanceOf(SingleCollectionMessaging.SystemShutdownException.class, waiter.failure.get());
        assertFalse(requester.isRunning());
    }

    @Test
    void enablingTheStatusInfoListenerTwiceRegistersItOnce() throws Exception {
        MultiCollectionMessaging m = (MultiCollectionMessaging) started(MULTI);
        m.setStatusInfoListenerEnabled(true);
        m.setStatusInfoListenerEnabled(true);

        var byTopic = (java.util.Map<?, ?>) field(m, "monitorsByTopic");
        assertEquals(1, ((List<?>) byTopic.get(m.getStatusInfoListenerName())).size());
    }
}
