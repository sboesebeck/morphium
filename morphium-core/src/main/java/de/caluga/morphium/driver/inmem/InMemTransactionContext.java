package de.caluga.morphium.driver.inmem;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.MorphiumTransactionContext;
import de.caluga.morphium.driver.wire.MorphiumTransactionContextImpl;

/**
 * The state of one transaction of the {@link InMemoryDriver}: the private copy of the data that its statements read and write, and the log of what they
 * changed. The commit applies the log to the live data, document by document; an abort just drops the context. The context is not bound to a thread: it can
 * be installed on another one ({@link InMemoryDriver#setTransactionContext}), but only one thread may use it at a time.
 */
public class InMemTransactionContext implements MorphiumTransactionContext {
    /** One change of one document. {@code before} is null for an insert, {@code after} for a delete; all maps are private copies. */
    record Change(String op, String db, String collection, Map<String, Object> before, Map<String, Object> after,
                  Map<String, Object> updatedFields, List<String> removedFields, List<Map<String, Object>> truncatedArrays) {
        Object id() {
            return (after != null ? after : before).get("_id");
        }
    }

    /** An index created in the transaction on a collection that had no documents; it is built at the commit. */
    record PendingIndex(String db, String collection, Map<String, Object> keys, Map<String, Object> options) {
    }

    /** A collection ({@code create}) that exists from the commit on, also without documents. */
    record Namespace(String db, String collection) {
    }

    private Map database;

    private final List<Change> log = new ArrayList<>();
    private final List<PendingIndex> pendingIndexes = new ArrayList<>();
    private final List<Namespace> createdCollections = new ArrayList<>();
    /** {@code db.collection} of every collection that existed when the transaction started. */
    private final Set<String> collectionsAtStart = new HashSet<>();
    private final MorphiumId id = new MorphiumId();

    /**
     * Keys ({@code db + "/" + collection}) of every collection whose persistent
     * {@link CollectionIndexStore} was actually BUILT (not merely reused) while this
     * transaction was active. A query (see {@code InMemoryDriver#getDataFromIndex}) or a write can lazily build that store
     * from {@code getCollection()}, which resolves against this transaction's private snapshot
     * while one is active - i.e. against structurally-cloned document instances, not the live
     * ones. A plain reuse of an already-built store can never
     * introduce clones (see {@code InMemoryDriver#getIndexStore}), so only builds are recorded
     * here. On BOTH commit and abort, every collection recorded here must have its store invalidated, or a store lazily built from this transaction's
     * clones could keep referencing them after the transaction ends.
     */
    private final Set<String> indexStoreAccessedCollections = ConcurrentHashMap.newKeySet();

    public Map getDatabase() {
        return database;
    }

    public void setDatabase(Map database) {
        this.database = database;
    }

    public Set<String> getIndexStoreAccessedCollections() {
        return indexStoreAccessedCollections;
    }

    List<Change> log() {
        return log;
    }

    List<PendingIndex> pendingIndexes() {
        return pendingIndexes;
    }

    List<Namespace> createdCollections() {
        return createdCollections;
    }

    Set<String> collectionsAtStart() {
        return collectionsAtStart;
    }

    /** identifies this transaction, the change stream events of its commit carry it as {@code lsid.id} */
    public MorphiumId id() {
        return id;
    }

    @Override
    public Long getTxnNumber() {
        return null;
    }

    @Override
    public boolean getAutoCommit() {
        return false;
    }

    @Override
    public MorphiumTransactionContextImpl setAutoCommit(boolean autoCommit) {
        return null;
    }

    @Override
    public boolean isStarted() {
        return false;
    }

    @Override
    public MorphiumTransactionContextImpl setStarted(boolean started) {
        return null;
    }

    @Override
    public UUID getLsid() {
        return null;
    }

    @Override
    public MorphiumTransactionContextImpl setLsid(UUID lsid) {
        return null;
    }

    @Override
    public MorphiumTransactionContextImpl setTxnNumber(Long txnNumber) {
        return null;
    }
}
