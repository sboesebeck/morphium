package de.caluga.morphium;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;
import de.caluga.morphium.driver.DnsSrvResolver;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** What Morphium and the DNS resolver log, at DEBUG, while something runs. */
final class LogCapture {

    private LogCapture() {
    }

    static List<ILoggingEvent> events(Runnable action) {
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.list = new CopyOnWriteArrayList<>();
        appender.start();
        Logger[] loggers = {(Logger) LoggerFactory.getLogger(Morphium.class), (Logger) LoggerFactory.getLogger(DnsSrvResolver.class)};
        Level[] levels = new Level[loggers.length];

        for (int i = 0; i < loggers.length; i++) {
            levels[i] = loggers[i].getLevel();
            loggers[i].addAppender(appender);
            loggers[i].setLevel(Level.DEBUG);
        }

        try {
            action.run();
        } finally {
            for (int i = 0; i < loggers.length; i++) {
                loggers[i].setLevel(levels[i]);
                loggers[i].detachAppender(appender);
            }

            appender.stop();
        }

        return appender.list;
    }

    static String of(Runnable action) {
        StringBuilder out = new StringBuilder();

        for (ILoggingEvent e : events(action)) {
            out.append(e.getFormattedMessage()).append('\n');

            if (e.getThrowableProxy() != null) {
                out.append(ThrowableProxyUtil.asString(e.getThrowableProxy()));
            }
        }

        return out.toString();
    }
}
