package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.driver.MorphiumId;

/**
 * GH-620: a throwable in the poll must neither end the periodic poll task nor leave a claim or
 * an exclusive lock behind.
 */
@Tag("messaging")
class MessagingPollTaskSurvivesFailureTest extends MessagingLoopTestSupport {

    /** runs a hook right after the exclusive lock has been taken */
    static class HookedMulti extends MultiCollectionMessaging {
        final AtomicInteger lockCalls = new AtomicInteger();
        volatile Runnable afterFirstLock;

        @Override
        public boolean lockMessage(Msg m, String lockId, java.util.Date delAt) {
            boolean ret = super.lockMessage(m, lockId, delAt);

            if (lockCalls.incrementAndGet() == 1 && afterFirstLock != null) {
                afterFirstLock.run();
            }

            return ret;
        }
    }

    private HookedMulti hooked() throws Exception {
        HookedMulti m = register(new HookedMulti());
        m.init(morphium);
        startAndAwait(m);
        assertTrue(m.isUseChangeStream());
        return m;
    }

    /** an exclusive message that is already processed: no lock is taken until it is requeued */
    private Msg processedMessage(MorphiumMessaging receiver, String topic) {
        Msg msg = new Msg(topic, "requeue", "value");
        msg.setExclusive(true);
        msg.setSender("somebody");
        msg.setMsgId(new MorphiumId());
        msg.setProcessedBy(new ArrayList<>(List.of("somebody else")));
        msg.setTtl(600_000);
        morphium.store(msg, receiver.getCollectionName(topic), null);
        return msg;
    }

    private void requeue(MorphiumMessaging receiver, Msg msg) {
        var q = morphium.createQueryFor(Msg.class, receiver.getCollectionName(msg.getTopic())).f("_id").eq(msg.getMsgId());
        q.set(Msg.Fields.processedBy, new ArrayList<>());
    }

    @Test
    void errorAfterTheClaimIsRetriedAndThePollTaskLives() throws Exception {
        HookedMulti receiver = hooked();
        List<MorphiumId> got = new CopyOnWriteArrayList<>();
        receiver.addListenerForTopic("first", (m, msg) -> {
            got.add(msg.getMsgId());
            return null;
        });
        receiver.addListenerForTopic("second", (m, msg) -> {
            got.add(msg.getMsgId());
            return null;
        });
        // an Error: the catch blocks of the old code did not stop it
        receiver.afterFirstLock = () -> {
            throw new AssertionError("injected poll failure");
        };

        Msg first = processedMessage(receiver, "first");
        requeue(receiver, first);
        await("delivery after the failed poll", () -> got.contains(first.getMsgId()));

        Msg second = processedMessage(receiver, "second");
        requeue(receiver, second);
        await("delivery by the next poll", () -> got.contains(second.getMsgId()));
        await("locks released", () -> locks(receiver.getLockCollectionName("first")) == 0);
    }

    @Test
    void listenerRemovedDuringAPollReleasesClaimAndLock() throws Exception {
        HookedMulti receiver = hooked();
        List<MorphiumId> got = new CopyOnWriteArrayList<>();
        MessageListener<Msg> listener = (m, msg) -> {
            got.add(msg.getMsgId());
            return null;
        };
        receiver.addListenerForTopic("gone", listener);
        receiver.afterFirstLock = () -> receiver.removeListenerForTopic("gone", listener);

        Msg msg = processedMessage(receiver, "gone");
        requeue(receiver, msg);
        await("the lock was taken", () -> receiver.lockCalls.get() > 0);
        await("lock released", () -> locks(receiver.getLockCollectionName("gone")) == 0);
        assertTrue(got.isEmpty());

        // the claim is gone as well, a new listener gets the message
        receiver.addListenerForTopic("gone", listener);
        await("delivery to the new listener", () -> got.contains(msg.getMsgId()));
    }

    @Test
    void directMessagePollWithoutAListenerSkipsTheMessage() throws Exception {
        MultiCollectionMessaging receiver = (MultiCollectionMessaging) create(MULTI);
        Msg msg = new Msg("nobody", "dm", "value");
        msg.setSender("somebody");
        msg.setRecipient(receiver.getSenderId());
        morphium.store(msg, receiver.getDMCollectionName(), null);

        Method poll = MultiCollectionMessaging.class.getDeclaredMethod("pollAndProcessDms", String.class);
        poll.setAccessible(true);
        assertDoesNotThrow(() -> poll.invoke(receiver, "nobody"));
        assertEquals(1, morphium.createQueryFor(Msg.class, receiver.getDMCollectionName()).countAll());
    }

    /** regression guard: the other two implementations keep delivering after a failing listener */
    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void errorInAListenerDoesNotStopDelivery(String implementation) throws Exception {
        MorphiumMessaging receiver = started(implementation);
        MorphiumMessaging sender = started(implementation);
        AtomicInteger calls = new AtomicInteger();
        receiver.addListenerForTopic("boom", (m, msg) -> {
            if (calls.incrementAndGet() == 1) {
                throw new AssertionError("injected listener failure");
            }

            return null;
        });

        sender.sendMessage(new Msg("boom", "one", ""));
        await("first delivery", () -> calls.get() >= 1);
        sender.sendMessage(new Msg("boom", "two", ""));
        await("second delivery", () -> calls.get() >= 2);
    }
}
