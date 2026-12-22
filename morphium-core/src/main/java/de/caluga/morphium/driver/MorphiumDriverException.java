package de.caluga.morphium.driver;/**
 * Created by stephan on 09.11.15.
 */

import java.util.List;
import java.util.Map;

/**
 * Base exception for all errors that occur while accessing the database through
 * the Morphium driver layer.
 * <p>
 * This is an <b>unchecked</b> exception ({@code RuntimeException}) — consistent
 * with the convention established by the official MongoDB Java driver
 * ({@code com.mongodb.MongoException extends RuntimeException}) and with the
 * general trend in modern Java persistence frameworks (JPA, jOOQ, Spring Data)
 * that treat database errors as unrecoverable at the point of call.
 * <p>
 * Making this unchecked eliminated the pervasive
 * {@code catch (MorphiumDriverException e) { throw new RuntimeException(e); }}
 * pattern that previously existed throughout the codebase wherever a
 * method could not declare checked exceptions — for example in
 * {@link java.util.Iterator} implementations, {@code MorphiumWriter} methods,
 * and lambda callbacks. Those catch-and-wrap blocks have been removed.
 *
 * @see MorphiumDriverNetworkException
 * @see FunctionNotSupportedException
 **/
public class MorphiumDriverException extends RuntimeException {
    private String collection;
    private String db;
    private Map<String, Object> query;
    private Object mongoCode;
    private Object mongoReason;
    private List<Map<String, Object>> writeErrors;
    // #293: the phase the connection layer saw the failure in, and the server's errorLabels
    // when the reply carried them - both inputs of ErrorClassifier. Nullable: an exception
    // built outside the connection layer (command logic, tests) has neither, and the
    // classifier falls back to the exception's own shape.
    private de.caluga.morphium.driver.retry.FailurePhase failurePhase;
    private List<String> errorLabels;

    public MorphiumDriverException(String message) {
        super(message);
    }

    public MorphiumDriverException(String message, Throwable cause) {
        super(message, cause);
    }

    public MorphiumDriverException(String message, Throwable cause, String collection, String db, Map<String, Object> q) {
        super(message, cause);
        this.collection = collection;
        this.db = db;
        this.query = q;
    }

    public Object getMongoCode() {
        return mongoCode;
    }

    public void setMongoCode(Object mongoCode) {
        this.mongoCode = mongoCode;
    }

    @SuppressWarnings("unused")
    public Object getMongoReason() {
        return mongoReason;
    }

    /** The phase this failure happened in ({@code null} when unknown to the caller). */
    public de.caluga.morphium.driver.retry.FailurePhase getFailurePhase() {
        return failurePhase;
    }

    public MorphiumDriverException setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase failurePhase) {
        this.failurePhase = failurePhase;
        return this;
    }

    /** The server's {@code errorLabels} if the reply carried them ({@code null} otherwise). */
    public List<String> getErrorLabels() {
        return errorLabels;
    }

    public MorphiumDriverException setErrorLabels(List<String> errorLabels) {
        this.errorLabels = errorLabels;
        return this;
    }

    public void setMongoReason(Object mongoReason) {
        this.mongoReason = mongoReason;
    }

    @SuppressWarnings("unused")
    public String getCollection() {
        return collection;
    }

    @SuppressWarnings("unused")
    public void setCollection(String collection) {
        this.collection = collection;
    }

    @SuppressWarnings("unused")
    public String getDb() {
        return db;
    }

    @SuppressWarnings("unused")
    public void setDb(String db) {
        this.db = db;
    }

    @SuppressWarnings("unused")
    public Map<String, Object> getQuery() {
        return query;
    }

    @SuppressWarnings("unused")
    public void setQuery(Map<String, Object> query) {
        this.query = query;
    }

    /**
     * true if this exception reports a duplicate key (MongoDB error 11000): either the exception itself carries the code, as a failed
     * {@code findAndModify} or the InMemoryDriver do, or one of the {@link #getWriteErrors() write errors} does, as an update or insert command reports it.
     * The cause chain is not searched.
     */
    public boolean isDuplicateKey() {
        if (mongoCode instanceof Number && ((Number) mongoCode).intValue() == 11000) {
            return true;
        }

        if (writeErrors != null) {
            for (Map<String, Object> err : writeErrors) {
                if (err != null && err.get("code") instanceof Number && ((Number) err.get("code")).intValue() == 11000) {
                    return true;
                }
            }
        }

        return false;
    }

    public List<Map<String, Object>> getWriteErrors() {
        return writeErrors;
    }

    public void setWriteErrors(List<Map<String, Object>> writeErrors) {
        this.writeErrors = writeErrors;
    }
}
