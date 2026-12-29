package de.caluga.morphium.messaging;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** GH-621: no change stream monitor and no dispatcher thread may survive terminate(). */
@Tag("messaging")
class MessagingMonitorTerminateTest extends MessagingLoopTestSupport {

    private static Set<Thread> threads(String namePrefix) {
        Set<Thread> ret = new HashSet<>();

        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.isAlive() && t.getName().startsWith(namePrefix)) {
                ret.add(t);
            }
        }

        return ret;
    }

    private static void awaitNoNewThreads(String namePrefix, Set<Thread> before) {
        await("threads " + namePrefix + " to end", () -> before.containsAll(threads(namePrefix)));
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL, MULTI})
    void noMonitorThreadSurvivesRepeatedStartAndTerminate(String implementation) throws Exception {
        Set<Thread> before = threads("changeStream");

        for (int i = 0; i < 5; i++) {
            MorphiumMessaging m = started(implementation);
            m.addListenerForTopic("t", (mm, msg) -> null);
            m.terminate();
            m.terminate();
        }

        awaitNoNewThreads("changeStream", before);
    }

    @ParameterizedTest
    @ValueSource(strings = {STANDARD, DUAL})
    void noMonitorThreadSurvivesOnShutdown(String implementation) throws Exception {
        Set<Thread> before = threads("changeStream");
        MorphiumMessaging m = started(implementation);
        ((de.caluga.morphium.ShutdownListener) m).onShutdown(morphium);
        awaitNoNewThreads("changeStream", before);
    }

    /** terminate() between the construction of the monitors and their start */
    @ParameterizedTest
    @CsvSource({STANDARD + ",1", DUAL + ",1", DUAL + ",2"})
    void monitorStartedAfterTerminateIsTerminated(String implementation, int hookCall) throws Exception {
        Set<Thread> before = threads("changeStream");
        MorphiumMessaging m = create(implementation);
        AtomicInteger calls = new AtomicInteger();
        Runnable hook = () -> {
            if (calls.incrementAndGet() == hookCall) {
                m.terminate();
            }
        };

        if (m instanceof SingleCollectionMessaging s) {
            s.beforeMonitorStartHook = hook;
        } else {
            ((DualChannelMessaging) m).beforeMonitorStartHook = hook;
        }

        m.start();
        await("the hook", () -> calls.get() >= hookCall);
        ((Thread) m).join(30_000);
        awaitNoNewThreads("changeStream", before);
    }

    @Test
    void dispatcherStartedAfterTerminateIsStopped() throws Exception {
        DualChannelMessaging m = (DualChannelMessaging) create(DUAL);
        AtomicInteger calls = new AtomicInteger();
        m.beforeDmDispatcherStartHook = () -> {
            calls.incrementAndGet();
            m.terminate();
        };

        m.start();
        await("the hook", () -> calls.get() == 1);
        m.join(30_000);
        String name = "msg-dm-" + m.getSenderId();
        await("dispatcher to end", () -> threads(name).isEmpty());
    }
}
