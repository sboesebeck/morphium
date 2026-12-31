package de.caluga.morphium.driver;/**
 * Created by stephan on 09.11.15.
 */

import java.util.List;
import java.util.Map;

/**
 * Base exception for all errors that occur while accessing the database through the Morphium driver layer.
 *
 * <p>It is unchecked: a {@link de.caluga.morphium.MorphiumException}, the common root of the errors Morphium raises, and with that a {@code RuntimeException}. That is the convention
 * of the official MongoDB Java driver ({@code com.mongodb.MongoException extends RuntimeException}) and of JPA, jOOQ and Spring Data.
 *
 * <p>Morphium does not wrap it (#210): every read and every write method of {@code Morphium}, {@code Query} and the iterators lets it pass, so
 * {@code catch (MorphiumDriverException e)} works around each of them. Up to 6.x some methods ({@code Query.asList()}, the iterators, {@code Morphium.reread()}, ...) raised a
 * {@code RuntimeException} with the driver exception as its cause instead.
 *
 * @see de.caluga.morphium.MorphiumException
 * @see MorphiumDriverNetworkException
 * @see FunctionNotSupportedException
 **/
public class MorphiumDriverException extends de.caluga.morphium.MorphiumException {
    private String collection;
    private String db;
    private Map<String, Object> query;
    private Object mongoCode;
    private Object mongoReason;
    private List<Map<String, Object>> writeErrors;
    private Map<String, Object> errInfo;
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

    /**
     * The exception for a command reply that reports a failure ({@link CommandStatus#FAILURE}): code, code name and error labels as far as the reply carries them.
     */
    public static MorphiumDriverException ofErrorReply(Map<String, Object> reply) {
        Object code = reply.get("code");
        var ex = new MorphiumDriverException("Error: " + code + " - " + reply.get("errmsg"));
        ex.setMongoCode(code);
        ex.setMongoReason(reply.get("codeName"));
        // #293: POST_REPLY - the transport was fine, the server answered with this error
        ex.setFailurePhase(de.caluga.morphium.driver.retry.FailurePhase.POST_REPLY);
        ex.setErrorLabels(errorLabelsOf(reply));
        return ex;
    }

    /** #293: the reply's {@code errorLabels}, when it carries any ({@code null} otherwise). */
    public static List<String> errorLabelsOf(Map<String, Object> reply) {
        if (reply.get("errorLabels") instanceof List<?> l && !l.isEmpty()) {
            return l.stream().map(String::valueOf).collect(java.util.stream.Collectors.toList());
        }

        return null;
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

    /** mongod's {@code errInfo} of a failed document validation (code 121), null otherwise. It holds the _id of the document: not for log lines. */
    public Map<String, Object> getErrInfo() {
        return errInfo;
    }

    public void setErrInfo(Map<String, Object> errInfo) {
        this.errInfo = errInfo;
    }

    public List<Map<String, Object>> getWriteErrors() {
        return writeErrors;
    }

    public void setWriteErrors(List<Map<String, Object>> writeErrors) {
        this.writeErrors = writeErrors;
    }
}
