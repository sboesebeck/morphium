package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import de.caluga.morphium.changestream.ChangeStreamMonitor;

/** GH-645: a listener added during or after terminate() must not leave a monitor behind. */
@Tag("messaging")
class MessagingListenerAfterTerminateTest extends MessagingLoopTestSupport {

    private static final MessageListener<Msg> NOOP = (mm, msg) -> null;

    private static Set<Thread> monitorThreads() {
        Set<Thread> ret = new HashSet<>();

        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.isAlive() && t.getName().startsWith("changeStream")) {
                ret.add(t);
            }
        }

        return ret;
    }

    private static void awaitNoNewMonitorThreads(Set<Thread> before) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);

        while (!before.containsAll(monitorThreads())) {
            if (System.nanoTime() > deadline) {
                Set<Thread> left = monitorThreads();
                left.removeAll(before);
                org.junit.jupiter.api.Assertions.fail(left.size() + " change stream monitor thread(s) left");
            }

            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void addListenerAfterTerminateIsIgnored(String implementation) throws Exception {
        Set<Thread> before = monitorThreads();
        MorphiumMessaging m = started(implementation);
        m.terminate();

        m.addListenerForTopic("late", NOOP);
        m.addListenersForTopics(Map.of("late1", NOOP, "late2", NOOP));

        assertFalse(m.getListenerNames().keySet().stream().anyMatch(n -> n.startsWith("late")),
                    "listener registered after terminate(): " + m.getListenerNames().keySet());
        awaitNoNewMonitorThreads(before);
    }

    @Test
    void addListenerBesideTerminateLeavesNoMonitor() throws Exception {
        Set<Thread> before = monitorThreads();

        for (int round = 0; round < 50; round++) {
            MorphiumMessaging m = started(MULTI);
            AtomicBoolean terminated = new AtomicBoolean();
            AtomicInteger added = new AtomicInteger();
            int r = round;
            Thread adder = Thread.ofPlatform().start(() -> {
                // goes on for a few registrations after terminate() has returned
                for (int i = 0, late = 0; i < 10 && late < 3; i++) {
                    if (terminated.get()) {
                        late++;
                    }

                    String topic = "t" + r + "_" + i;

                    if (i % 2 == 0) {
                        m.addListenerForTopic(topic, NOOP);
                    } else {
                        m.addListenersForTopics(Map.of(topic + "a", NOOP, topic + "b", NOOP));
                    }

                    added.incrementAndGet();
                }
            });
            await("first registration", () -> added.get() > round1(r));
            m.terminate();
            terminated.set(true);
            adder.join(30_000);
            assertFalse(adder.isAlive(), "adder hangs");
        }

        awaitNoNewMonitorThreads(before);
    }

    /** varies the point at which terminate() hits the adder */
    private static int round1(int round) {
        return round % 3;
    }

    @Test
    void startAfterTerminateIsRefused() {
        MorphiumMessaging m = create(MULTI);
        m.terminate();
        assertThrows(IllegalStateException.class, m::start);
        assertFalse(m.isRunning());
    }

    @Test
    void listenerAddedBeforeStartGetsMessages() throws Exception {
        MorphiumMessaging receiver = create(MULTI);
        AtomicInteger received = new AtomicInteger();
        receiver.addListenerForTopic("early", (mm, msg) -> {
            received.incrementAndGet();
            return null;
        });
        startAndAwait(receiver);
        MorphiumMessaging sender = started(MULTI);

        sender.sendMessage(new Msg("early", "msg", "value"));

        await("the message", () -> received.get() == 1);
    }

    @Test
    void terminatedMonitorIsNotStarted() {
        Set<Thread> before = monitorThreads();
        ChangeStreamMonitor monitor = new ChangeStreamMonitor(morphium, "some_collection", false);
        monitor.terminate();

        monitor.start();

        assertFalse(monitor.isRunning());
        awaitNoNewMonitorThreads(before);
    }
}
