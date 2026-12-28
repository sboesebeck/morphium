package de.caluga.morphium.messaging;

import de.caluga.morphium.Morphium;
import de.caluga.morphium.annotations.lifecycle.PostLoad;
import de.caluga.morphium.query.Query;
import de.caluga.morphium.query.QueryIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.LongSupplier;

/**
 * The stored messages that one messaging instance could not read (#589): a document that does not map to a {@link Msg} (a number that does not fit, a String where a
 * number belongs ...) must not stop the delivery of the others. It stays in its collection, is logged as an ERROR once and is left out of the polls for
 * {@link #RETRY_AFTER_MS}; then it is read again, so a corrected document (or a failure that was temporary) is delivered without a restart.
 */
class UnreadableMessages {

    static final long RETRY_AFTER_MS = 60_000;
    /** an entry that no read has renewed for this long belongs to a document that is gone */
    static final long FORGET_AFTER_MS = 30 * RETRY_AFTER_MS;

    private static final Logger log = LoggerFactory.getLogger(UnreadableMessages.class);

    private record Key(String collection, Object id) {}

    /** the time of the last failed read */
    private final Map<Key, Long> failed = new ConcurrentHashMap<>();
    private final LongSupplier clock;

    UnreadableMessages() {
        this(System::currentTimeMillis);
    }

    UnreadableMessages(LongSupplier clock) {
        this.clock = clock;
    }

    /** remembers a document that could not be read; logs it if it was not known */
    void report(String collection, Object id, Throwable cause) {
        if (failed.put(new Key(collection, id), clock.getAsLong()) == null) {
            // the text of the cause can quote the content of the message, which does not belong in a log
            log.error("Cannot read the message {} in collection {} ({}): it stays there and is skipped, the next attempt is in {}s. DEBUG shows the cause", id,
                collection, cause.getClass().getSimpleName(), RETRY_AFTER_MS / 1000);
            log.debug("Cause for message {} in collection {}", id, collection, cause);
        }
    }

    /** the ids of a collection that a poll has to leave out for now */
    List<Object> excludedIds(String collection) {
        List<Object> ret = new ArrayList<>();

        if (failed.isEmpty()) {
            return ret;
        }

        long now = clock.getAsLong();
        failed.values().removeIf(at -> now - at > FORGET_AFTER_MS);

        for (var e : failed.entrySet()) {
            if (now - e.getValue() < RETRY_AFTER_MS && Objects.equals(e.getKey().collection(), collection)) {
                ret.add(e.getKey().id());
            }
        }

        return ret;
    }

    /** @return the message of a stored document, or null if it cannot be read (reported) */
    Msg map(Morphium morphium, String collection, Map<String, Object> doc) {
        try {
            Msg msg = morphium.getMapper().deserialize(Msg.class, doc);

            if (!failed.isEmpty()) {
                failed.remove(new Key(collection, doc.get("_id")));
            }

            return msg;
        } catch (RuntimeException e) {
            report(collection, doc.get("_id"), e);
            return null;
        }
    }

    /** like {@code query.get()}: the message that the query matches; null if there is none or it cannot be read. A failure of the query itself is thrown. */
    Msg readOne(Morphium morphium, String collection, Query<Msg> query) {
        Map<String, Object> doc = null;

        // read to the end: the iterator gives its connection back there
        for (QueryIterator<Msg> it = query.asIterable(1); it.hasNext(); ) {
            doc = it.nextMap();
        }

        if (doc == null) {
            return null;
        }

        Msg msg = map(morphium, collection, doc);

        if (msg != null) {
            morphium.firePostLoadEvent(msg);
        }

        return msg;
    }

    /**
     * The readable messages a poll matches. The limit of the query counts the unreadable ones, so the query is repeated without those that were found until a pass
     * finds none: else more of them than the window holds would keep the readable ones behind them out.
     *
     * @param query builds the query; its argument are the ids it has to leave out
     */
    List<Msg> readAll(Morphium morphium, String collection, int batchSize, Function<List<Object>, Query<Msg>> query) {
        Set<Object> found = new HashSet<>();

        while (true) {
            List<Msg> ret = new ArrayList<>();
            boolean again = false;

            for (QueryIterator<Msg> it = query.apply(excludedIds(collection)).asIterable(batchSize); it.hasNext(); ) {
                Map<String, Object> doc = it.nextMap();
                Msg msg = map(morphium, collection, doc);

                if (msg == null) {
                    // only an id that this call has not seen starts another pass, so the loop ends also if the query does not leave it out
                    again |= found.add(doc.get("_id"));
                } else {
                    morphium.getARHelper().callLifecycleMethod(PostLoad.class, msg);
                    ret.add(msg);
                }
            }

            if (!again) {
                return ret;
            }
        }
    }
}
