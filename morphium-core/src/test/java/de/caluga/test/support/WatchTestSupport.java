package de.caluga.test.support;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.fail;

/** Helpers of the tests for the threads of the async watches. */
public final class WatchTestSupport {
    private WatchTestSupport() {}

    public static List<Thread> watchThreads() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.isAlive() && t.getName().startsWith("morphium-watch-")).toList();
    }

    /** Runs the step again and again until the condition holds, at most 10 seconds. */
    public static void repeatUntil(String what, Runnable step, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out: " + what);
            }

            step.run();

            try {
                // poll interval, the condition decides when the loop ends
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("interrupted: " + what);
            }
        }
    }

    public static void await(String what, BooleanSupplier condition) {
        repeatUntil(what, () -> {}, condition);
    }

    /** Collects what Morphium logs, at INFO and above, until it is closed. */
    public static final class LogCapture implements AutoCloseable {
        private final Logger logger = (Logger) LoggerFactory.getLogger("de.caluga.morphium");
        private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

        public LogCapture() {
            appender.list = new CopyOnWriteArrayList<>();
            appender.start();
            logger.addAppender(appender);
        }

        public List<ILoggingEvent> events() {
            return appender.list;
        }

        public List<String> warningsAndErrors() {
            return appender.list.stream().filter(e -> e.getLevel().isGreaterOrEqual(Level.WARN)).map(e -> e.getLevel() + " " + e.getFormattedMessage()).toList();
        }

        public List<String> all() {
            return appender.list.stream().map(e -> e.getLevel() + " " + e.getFormattedMessage()).toList();
        }

        @Override
        public void close() {
            logger.detachAppender(appender);
        }
    }
}
