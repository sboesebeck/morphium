package de.caluga.morphium.messaging;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import org.slf4j.LoggerFactory;

import de.caluga.morphium.driver.MorphiumId;

/**
 * Writes the processed_by mark (and deletes after processing) of answers that the receiving thread
 * delivered itself (#619). A pool of its own: the listener threads are all busy when they wait for
 * answers, and the receiving thread must not block on a majority write. The threads only do the
 * writes and end when idle.
 */
final class AnswerPersistPool {
    private static final int THREADS = 10;

    private AnswerPersistPool() {
    }

    static ThreadPoolExecutor create() {
        ThreadPoolExecutor pool = new ThreadPoolExecutor(THREADS, THREADS, 1, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
                Thread.ofPlatform().daemon().name("msg-persist-", 0).factory()) {
            @Override
            protected void afterExecute(Runnable r, Throwable t) {
                if (t != null) {
                    LoggerFactory.getLogger(AnswerPersistPool.class).warn("Could not finish a delivered answer ({})", t.getClass().getName());
                }
            }
        };
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    /** queued writes are dropped like the queued tasks of the listener pool, running ones finish */
    static void terminate(ThreadPoolExecutor pool) {
        pool.getQueue().clear();
        pool.shutdown();
    }

    /** @return the request an answer belongs to, as the raw document holds it; null if it is none */
    static MorphiumId requestId(Object inAnswerTo) {
        if (inAnswerTo instanceof MorphiumId id) {
            return id;
        }

        return inAnswerTo instanceof org.bson.types.ObjectId oid ? new MorphiumId(oid) : null;
    }
}
