package de.caluga.morphium.driver;/**
 * Created by stephan on 22.03.16.
 */

import de.caluga.morphium.driver.wire.MongoConnection;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Morphiums representation of the mongodb getMongoCursor()
 **/
public abstract class MorphiumCursor implements Iterable<Map<String, Object>>, Iterator<Map<String, Object>> {
    private long cursorId;
    private int batchSize;
    private List<Map<String, Object>> batch;
    private String db;
    private String collection;
    private String server;

    public String getServer() {
        return server;
    }

    public MorphiumCursor setServer(String server) {
        this.server = server;
        return this;
    }

    public String getDb() {
        return db;
    }

    public void setDb(String db) {
        this.db = db;
    }

    public String getCollection() {
        return collection;
    }

    public void setCollection(String collection) {
        this.collection = collection;
    }

    public int getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    public long getCursorId() {
        return cursorId;
    }

    public void setCursorId(long cursorId) {
        this.cursorId = cursorId;
    }

    public List<Map<String, Object>> getBatch() {
        return batch;
    }

    public void setBatch(List<Map<String, Object>> batch) {
        this.batch = batch;
    }

    /**
     * Whether the server left results out ({@code partialResultsReturned}, only behind a mongos with
     * {@code allowPartialResults}): true once any batch of this cursor said so.
     */
    public boolean isPartialResultsReturned() {
        return false;
    }

    public abstract boolean hasNext();

    public abstract Map<String, Object> next();

    public abstract void close();

    public abstract int available();

    public abstract List<Map<String, Object>> getAll() throws MorphiumDriverException;

    public abstract void ahead(int skip) throws MorphiumDriverException;

    public abstract void back(int jump) throws MorphiumDriverException;

    public abstract int getCursor();

    public abstract MongoConnection getConnection();

}
