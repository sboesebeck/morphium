package de.caluga.morphium.messaging;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.MorphiumConfig;

/** Shared setup of the messaging loop and shutdown tests (InMemoryDriver). */
abstract class MessagingLoopTestSupport {
    static final String STANDARD = "StandardMessaging";
    static final String DUAL = "DualChannelMessaging";
    static final String MULTI = "MultiCollectionMessaging";

    Morphium morphium;
    private final List<MorphiumMessaging> created = new ArrayList<>();

    @BeforeEach
    void createMorphium() {
        MorphiumConfig cfg = new MorphiumConfig();
        cfg.connectionSettings().setDatabase("loops_" + UUID.randomUUID().toString().replace("-", ""));
        cfg.driverSettings().setDriverName("InMemDriver");
        // every change stream holds a connection; an exhausted pool only makes terminate() wait
        cfg.connectionSettings().setMaxConnections(50);
        morphium = new Morphium(cfg);
    }

    @AfterEach
    void closeMorphium() {
        for (MorphiumMessaging m : created) {
            try {
                m.terminate();
            } catch (Exception e) {
                // already gone
            }
        }

        created.clear();
        morphium.close();
    }

    <T extends MorphiumMessaging> T register(T messaging) {
        created.add(messaging);
        return messaging;
    }

    /** an initialized, not yet started instance */
    MorphiumMessaging create(String implementation) {
        MorphiumMessaging m = switch (implementation) {
            case STANDARD -> new SingleCollectionMessaging();
            case DUAL -> new DualChannelMessaging();
            default -> new MultiCollectionMessaging();
        };
        m.init(morphium);
        return register(m);
    }

    MorphiumMessaging started(String implementation) throws Exception {
        MorphiumMessaging m = create(implementation);
        startAndAwait(m);
        return m;
    }

    static void startAndAwait(MorphiumMessaging m) throws Exception {
        m.start();
        assertTrue(m.waitForReady(30, TimeUnit.SECONDS), "messaging not ready");
    }

    static void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);

        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timeout waiting for: " + what);
            }

            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    long locks(String lockCollection) {
        return morphium.createQueryFor(MsgLock.class).setCollectionName(lockCollection).countAll();
    }

    static Object field(Object target, String name) throws Exception {
        return lookup(target.getClass(), name).get(target);
    }

    private static Field lookup(Class<?> type, String name) throws NoSuchFieldException {
        for (Class<?> c = type; c != null; c = c.getSuperclass()) {
            try {
                Field f = c.getDeclaredField(name);
                f.setAccessible(true);
                return f;
            } catch (NoSuchFieldException e) {
                // look in the superclass
            }
        }

        throw new NoSuchFieldException(name);
    }

    /** replaces the listener thread pool by one that only collects the tasks */
    static CapturingPool capture(MorphiumMessaging m) throws Exception {
        Field f = lookup(m.getClass(), "threadPool");
        ((ThreadPoolExecutor) f.get(m)).shutdown();
        CapturingPool pool = new CapturingPool();
        f.set(m, pool);
        return pool;
    }

    static class CapturingPool extends ThreadPoolExecutor {
        final List<Runnable> tasks = new CopyOnWriteArrayList<>();
        volatile boolean returnPendingOnShutdown;

        CapturingPool() {
            super(1, 1, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
        }

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        @Override
        public List<Runnable> shutdownNow() {
            super.shutdownNow();
            return returnPendingOnShutdown ? new ArrayList<>(tasks) : List.of();
        }
    }
}
