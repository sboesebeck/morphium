package de.caluga.morphium.driver;

import java.util.Map;

/**
 * The server applied a write but could not satisfy the requested write concern in time (the {@code writeConcernError} of a write reply, GitHub #408). The data
 * IS written: do not retry a non-idempotent update ({@code $inc}, {@code $push}) because of this exception. {@link #getMongoCode()} is the code of the
 * write concern error and {@link #getWriteResult()} is the full reply of the write that was applied.
 */
public class WriteConcernNotSatisfiedException extends MorphiumDriverException {
    private Map<String, Object> writeResult;

    public WriteConcernNotSatisfiedException(String message) {
        super(message);
    }

    /** The reply of the applied write ({@code n}, {@code nModified}, {@code writeConcernError}, ...); may be null for hand-built exceptions. */
    public Map<String, Object> getWriteResult() {
        return writeResult;
    }

    public WriteConcernNotSatisfiedException setWriteResult(Map<String, Object> writeResult) {
        this.writeResult = writeResult;
        return this;
    }
}
