package de.caluga.poppydb;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.inmem.InMemoryDriver;

/**
 * Collects the events of a commit on one watch session (#599) and hands them on as one event of the type {@link #OPERATION_TYPE},
 * with the resume token of the last one. What is collected is lost with the session, so a resume starts before the commit. Events
 * without the marker (writes outside a transaction, a primary that does not send it) pass through. Not thread safe: one per session.
 */
final class CommitAssembler {

    static final String OPERATION_TYPE = "poppyTransaction";

    /** the events of a commit do not arrive as announced: this node cannot apply it */
    static final class IncompleteCommitException extends Exception {
        IncompleteCommitException(String message) {
            super(message);
        }
    }

    /** true: the stream started where nothing was applied yet, the snapshot of the initial sync holds what is missed */
    private final boolean fresh;
    private final List<Map<String, Object>> events = new ArrayList<>();
    private Object commit;
    private Object skipped;
    private boolean first = true;
    private boolean broken;

    CommitAssembler(boolean fresh) {
        this.fresh = fresh;
    }

    /**
     * @return the event to apply, or {@code null} while the commit is not complete
     */
    Map<String, Object> accept(Map<String, Object> event) throws IncompleteCommitException {
        // after an incomplete commit nothing of this session is applied
        if (broken) {
            return null;
        }

        boolean atStart = first;
        first = false;

        if (!(event.get(InMemoryDriver.COMMIT_MARKER) instanceof Map<?, ?> marker)) {
            if (commit != null) {
                broken = true;
                throw new IncompleteCommitException("commit " + commit + " ends after " + events.size() + " events");
            }

            skipped = null;
            return event;
        }

        Object id = marker.get("id");
        int index = ((Number) marker.get("index")).intValue();
        int count = ((Number) marker.get("count")).intValue();

        if (commit == null) {
            // a new stream may start in the middle of a commit that happened before it was registered
            if (index > 0 && fresh && (atStart || Objects.equals(id, skipped))) {
                skipped = id;
                return null;
            }

            commit = id;
        }

        if (!commit.equals(id) || index != events.size()) {
            broken = true;
            throw new IncompleteCommitException("event " + index + " of commit " + id + " while " + events.size() + " events of commit "
                    + commit + " are collected");
        }

        events.add(event);

        if (events.size() < count) {
            return null;
        }

        Map<String, Object> whole = Doc.of("operationType", OPERATION_TYPE, "events", new ArrayList<>(events), "_id", event.get("_id"));
        events.clear();
        commit = null;
        return whole;
    }
}
