package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.MorphiumDriverException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * Per-collection index storage and incremental maintenance for the {@link InMemoryDriver}.
 *
 * <p><b>Thread-safety contract:</b> this class is <em>not</em> internally synchronized. Every
 * method here must be called while holding the owning collection's write lock - the same lock the
 * driver already takes around mutations of the collection's document list. Concurrent calls to any
 * method of one instance (from different threads without external locking) are not safe, including
 * pure reads racing a mutation.
 *
 * <p><b>Structure trade-off:</b> each index keeps both a {@code HashMap<IndexKey, ArrayList<...>>}
 * for O(1) equality lookups and a {@code TreeMap} (ordered by
 * {@link IndexKey#comparator(IndexDefinition)}) for range/ordered scans. Both maps are kept
 * pointing at the very same {@code ArrayList} instance per key (hash keys that the order calls
 * equal share one position of the TreeMap, which then holds the lists of all of them, MOR-151 -
 * see {@code IndexEntry}), so they can never drift apart, but
 * the index still pays for two map entries (hash bucket + tree node) per distinct key. The TreeMap
 * alone could serve equality lookups too (O(log n)) - the HashMap trades that extra memory for O(1)
 * point lookups. If profiling later shows this is too fat, dropping the HashMap and doing equality
 * lookups via {@code TreeMap.get} is a one-line change per call site.
 *
 * <p><b>Document identity:</b> index entries hold references to the exact same
 * {@code Map<String,Object>} instances the caller passes in - never copies. Callers (the driver)
 * rely on this: an in-place update to a document is reflected by every index bucket that still
 * holds it without any action, which is exactly why {@link #onUpdate} only needs to touch indexes
 * whose extracted key actually changed.
 *
 * <p>The {@code _id} index (name {@value #ID_INDEX_NAME}, unique) always exists and cannot be
 * removed via {@link #removeIndex}.
 */
public class CollectionIndexStore {
    public static final String ID_INDEX_NAME = "_id_";

    private final Map<String, IndexEntry> indexesByName = new LinkedHashMap<>();

    /**
     * Counts index entries actually yielded by {@link #orderedScan}/{@link #rangeScan} iterators
     * (one increment per document handed out by {@code next()}). Package-private test hook (Phase
     * B1, Task 6): an index-order sort with {@code limit} must only ever touch about
     * {@code skip + limit} entries of a large index - this counter is how a test proves the scan
     * iterators are genuinely lazy and never materialize the whole range up front. Not atomic,
     * same single-threaded-under-collection-lock reasoning as every other member here.
     */
    long scannedEntries;

    public CollectionIndexStore() {
        Map<String, Object> idIndexMap = new LinkedHashMap<>();
        idIndexMap.put("_id", 1);
        idIndexMap.put("$options", Map.of("name", ID_INDEX_NAME, "unique", true));
        IndexDefinition idDefinition = IndexDefinition.fromIndexMap(idIndexMap);
        indexesByName.put(ID_INDEX_NAME, new IndexEntry(idDefinition, false));
    }

    /**
     * Bulk-builds a new index over {@code existingDocs} and registers it. Validate-then-apply: if
     * {@code def} is unique and a duplicate key is found among {@code existingDocs}, nothing is
     * registered - the store is left exactly as it was before the call.
     *
     * @throws MorphiumDriverException carrying MongoDB duplicate-key shape (code {@code 11000})
     *                                 if {@code def} is unique and two documents share a key
     */
    public void addIndex(IndexDefinition def, Iterable<Map<String, Object>> existingDocs) {
        String name = indexNameOf(def);
        IndexEntry entry = new IndexEntry(def, def.unique());

        for (Map<String, Object> doc : existingDocs) {
            IndexKey key = IndexKey.extract(doc, def);
            if (collidesOnUnique(entry, key, doc)) {
                throw duplicateKeyException(name, key);
            }
            entry.add(key, doc);
        }

        indexesByName.put(name, entry);
    }

    /**
     * Bulk-seeds the built-in unique {@code _id_} index from a collection's existing documents.
     *
     * <p>Needed by {@link InMemoryDriver} when it (re)builds a persistent store over an
     * already-populated collection: {@link #addIndex} seeds the <em>secondary</em> indexes, but the
     * {@code _id_} index is created empty by the constructor and is otherwise only ever filled
     * incrementally by {@link #onInsert}. A from-scratch rebuild (forced by an index add/drop,
     * collection rename, transaction commit, or drop - see {@code invalidateIndexStore}) therefore
     * has to seed it explicitly here, or every {@code _id} equality lookup (e.g. {@code findById},
     * the messaging lock-then-refetch cycle) would silently return nothing for every document that
     * already existed before the rebuild. Validate-then-nothing-special: a genuine collection never
     * holds two documents with the same {@code _id}, so a duplicate here signals a corrupt caller.
     *
     * @throws MorphiumDriverException carrying MongoDB duplicate-key shape (code {@code 11000}) if
     *                                 two documents share an {@code _id}
     */
    public void seedIdIndex(Iterable<Map<String, Object>> existingDocs) {
        IndexEntry idEntry = indexesByName.get(ID_INDEX_NAME);
        for (Map<String, Object> doc : existingDocs) {
            IndexKey key = IndexKey.extract(doc, idEntry.definition);
            if (idEntry.hasBucket(key)) {
                throw duplicateKeyException(ID_INDEX_NAME, key);
            }
            idEntry.add(key, doc);
        }
    }

    /**
     * Drops an index by name. A no-op if no such index exists.
     *
     * @throws IllegalArgumentException if {@code name} is the {@code _id} index - it always exists
     */
    public void removeIndex(String name) {
        if (ID_INDEX_NAME.equals(name)) {
            throw new IllegalArgumentException("Cannot remove the " + ID_INDEX_NAME + " index");
        }
        indexesByName.remove(name);
    }

    /**
     * The subset of {@link #definitions()} a query planner may serve lookups from: everything
     * except indexes that have gone multikey. A terminal {@code List} is stored as ONE key rather
     * than one entry per element ({@link IndexKey#extract}), so a lookup key built from a scalar
     * query value never matches it and an index-backed query would silently answer "no documents"
     * where an unindexed collection answers correctly (#289). Excluding such an index sends the
     * query back to the scan, which evaluates MongoDB's array semantics properly - correct, just
     * not accelerated. Restoring acceleration needs real per-element multikey indexing, which
     * {@code IndexKey} already flags as a follow-up.
     */
    public Collection<IndexDefinition> planningDefinitions() {
        List<IndexDefinition> defs = new ArrayList<>(indexesByName.size());
        for (IndexEntry entry : indexesByName.values()) {
            if (!entry.multikey) {
                defs.add(entry.definition);
            }
        }
        return Collections.unmodifiableList(defs);
    }

    /** All currently registered index definitions, including the {@code _id} index. */
    public Collection<IndexDefinition> definitions() {
        List<IndexDefinition> defs = new ArrayList<>(indexesByName.size());
        for (IndexEntry entry : indexesByName.values()) {
            defs.add(entry.definition);
        }
        return Collections.unmodifiableList(defs);
    }

    /**
     * Same as {@link #definitions()}, but keyed by each index's internal store name - the same
     * name {@link #rangeScan}/{@link #orderedScan} address. {@link #definitions()} alone drops
     * that association, which a caller needs when it has to locate and scan a *specific* index
     * (e.g. {@code InMemoryDriver}'s TTL expiry-queue bootstrap, which must find the TTL field's
     * own secondary index by its {@link IndexDefinition#expireAfterSeconds()} and then range-scan
     * it by name).
     */
    public Map<String, IndexDefinition> definitionsByName() {
        Map<String, IndexDefinition> out = new LinkedHashMap<>(indexesByName.size());
        for (Map.Entry<String, IndexEntry> e : indexesByName.entrySet()) {
            out.put(e.getKey(), e.getValue().definition);
        }
        return Collections.unmodifiableMap(out);
    }

    /**
     * Adds {@code doc} to every index. Validate-then-apply across all indexes: unique keys are
     * checked first, and only if every check passes is {@code doc} actually inserted into any
     * index's structures.
     *
     * @throws MorphiumDriverException carrying MongoDB duplicate-key shape (code {@code 11000})
     *                                 if {@code doc}'s key collides with an existing document in
     *                                 some unique index
     */
    public void onInsert(Map<String, Object> doc) {
        Map<IndexEntry, IndexKey> keys = new LinkedHashMap<>(indexesByName.size());

        for (IndexEntry entry : indexesByName.values()) {
            IndexKey key = IndexKey.extract(doc, entry.definition);
            keys.put(entry, key);
            if (collidesOnUnique(entry, key, doc)) {
                throw duplicateKeyException(indexNameOf(entry.definition), key);
            }
        }

        for (Map.Entry<IndexEntry, IndexKey> e : keys.entrySet()) {
            e.getKey().add(e.getValue(), doc);
        }
    }

    /**
     * Whether inserting {@code doc} under {@code key} would violate {@code entry}'s unique
     * constraint. Beyond the plain "some other document already holds this key", two MongoDB rules
     * take documents out of an index entirely - and a document that is not in the index cannot
     * collide in it:
     *
     * <ul>
     *   <li>{@code sparse}: a document containing none of the indexed fields;
     *   <li>{@code partialFilterExpression}: a document not matching that query. Note this cuts
     *       both ways - the incoming document is exempt if it does not match, and an already
     *       stored document sitting in the same bucket does not count as a collision partner if
     *       <em>it</em> does not match (the filter may well select on a field that is not part of
     *       the index key, so uncovered and covered documents share buckets).
     * </ul>
     */
    private boolean collidesOnUnique(IndexEntry entry, IndexKey key, Map<String, Object> doc) {
        return collidesOnUnique(entry, key, doc, null);
    }

    /**
     * @param before the state of {@code doc} as the index has it filed, when {@code doc} was already changed in place (an update); null otherwise
     */
    private boolean collidesOnUnique(IndexEntry entry, IndexKey key, Map<String, Object> doc, Map<String, Object> before) {
        IndexDefinition def = entry.definition;

        if (!def.unique() || (def.sparse() && key.allMissing())) {
            return false;
        }

        // an array in the key makes the index unique per element, like on mongod (MOR-098); once the index holds one, a scalar collides with an element, too
        if (entry.elementCapable && (key.hasListValue() || entry.elements != null)) {
            entry.ensureElements(doc, before);
            return collidesOnElements(entry, doc);
        }

        if (def.partialFilterExpression() == null) {
            return entry.hasBucket(key);
        }

        // Bucket lookup FIRST: it is an O(1) hash probe and empty on the common no-collision
        // path, while the filter evaluations below are the expensive half of this check.
        List<Map<String, Object>> bucket = entry.bucket(key);
        if (bucket == null) {
            return false;
        }
        if (!coveredByPartialFilter(def, doc)) {
            return false;
        }
        for (Map<String, Object> other : bucket) {
            if (other != doc && coveredByPartialFilter(def, other)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The unique check of an index that holds arrays: does an element of {@code doc} (see {@link IndexKey#elementKeys}) sit in a different document, too? The
     * rules for sparse and partial indexes are those of {@link #collidesOnUnique}, applied per element.
     */
    private boolean collidesOnElements(IndexEntry entry, Map<String, Object> doc) {
        IndexDefinition def = entry.definition;
        boolean partial = def.partialFilterExpression() != null;

        if (partial && !coveredByPartialFilter(def, doc)) {
            return false;
        }

        for (IndexKey elementKey : IndexKey.elementKeys(doc, def)) {
            if (def.sparse() && elementKey.allMissing()) {
                continue;
            }

            List<Map<String, Object>> bucket = entry.elements.get(elementKey);

            if (bucket == null) {
                continue;
            }

            for (Map<String, Object> other : bucket) {
                if (other != doc && (!partial || coveredByPartialFilter(def, other))) {
                    return true;
                }
            }
        }

        return false;
    }

    /**
     * Whether {@code doc} is part of {@code def}'s index at all, as far as its
     * {@code partialFilterExpression} is concerned. Always true for an index without one.
     *
     * <p>Documents outside the filter are still <em>stored</em> in the index here (like sparse
     * ones): lookups must stay complete, and only the uniqueness check honours the filter.
     */
    private static boolean coveredByPartialFilter(IndexDefinition def, Map<String, Object> doc) {
        Map<String, Object> filter = def.partialFilterExpression();
        if (filter == null) {
            return true;
        }
        // Prefer the filter compiled once at IndexDefinition construction over
        // QueryHelper.matchesQuery, whose global query cache takes a process-wide lock per call.
        CompiledQuery compiled = def.compiledPartialFilter();
        return compiled != null ? compiled.matches(doc) : QueryHelper.matchesQuery(filter, doc, null);
    }

    /** Removes {@code doc} (matched by reference identity) from every index. */
    public void onRemove(Map<String, Object> doc) {
        for (IndexEntry entry : indexesByName.values()) {
            IndexKey key = IndexKey.extract(doc, entry.definition);
            entry.remove(key, doc);
            entry.removeElements(doc, doc);
        }
    }

    /**
     * Updates every index for a document that changed from {@code before} to {@code after}.
     * {@code after} is expected to be the very same live object that is already referenced by
     * every index bucket (the driver mutates documents in place) - only indexes whose extracted
     * {@link IndexKey} actually changed between {@code before} and {@code after} are touched at
     * all. Validate-then-apply: unique keys for changed indexes are checked first, and only if
     * every check passes are any structures mutated.
     *
     * <p><b>CALLER OBLIGATION ON FAILURE - read before wiring this into the driver.</b> When this
     * method throws, the store's buckets are untouched: the document is still registered under its
     * OLD keys and not under the new ones. But if the caller has already mutated the live document
     * in place before calling (the driver's usual pattern), the doc's <em>fields</em> now carry
     * the NEW values while the <em>index</em> still files it under the OLD keys - a mismatch the
     * store cannot detect or heal by itself, which silently corrupts every subsequent index lookup
     * for that document. Therefore, if {@code onUpdate} throws, the caller MUST either revert the
     * in-place mutation of the document (restore the {@code before} state), or avoid the problem
     * entirely by validating against the store BEFORE mutating the document. Failing to do so
     * permanently desyncs index and data.
     *
     * @throws MorphiumDriverException carrying MongoDB duplicate-key shape (code {@code 11000})
     *                                 if a changed key collides with a different existing document
     *                                 in some unique index; see the caller obligation above
     */
    public void onUpdate(Map<String, Object> before, Map<String, Object> after) {
        List<IndexEntry> changedEntries = new ArrayList<>();
        List<IndexKey> oldKeys = new ArrayList<>();
        List<IndexKey> newKeys = new ArrayList<>();
        List<IndexEntry> elementsChangedEntries = new ArrayList<>();

        for (IndexEntry entry : indexesByName.values()) {
            IndexKey oldKey = IndexKey.extract(before, entry.definition);
            IndexKey newKey = IndexKey.extract(after, entry.definition);
            boolean keyChanged = !oldKey.equals(newKey);
            if (keyChanged) {
                changedEntries.add(entry);
                oldKeys.add(oldKey);
                newKeys.add(newKey);
            }

            // A unique index that holds arrays is unique per element: the elements can change while the key does not (an array of sub documents is no part of the
            // key, MISSING before and after), and the element buckets have to follow either way.
            boolean elementsChanged = entry.elementCapable
                    && (oldKey.hasListValue() || newKey.hasListValue() || entry.elements != null)
                    && !IndexKey.elementKeys(before, entry.definition).equals(IndexKey.elementKeys(after, entry.definition));
            if (elementsChanged) {
                elementsChangedEntries.add(entry);
            }

            if (!entry.definition.unique()) {
                continue;
            }
            // Uniqueness must be validated not only when the KEY changed: with an unchanged key,
            // an update can still move the document INTO a partial index's filter, making it a
            // collision partner for covered neighbors already sharing its bucket - mongod raises
            // E11000 on exactly that update. Checked here, BEFORE any structural mutation below
            // (see the caller-obligation javadoc). collidesOnUnique excludes {@code after} itself
            // by reference, so the unchanged-key case (where it already sits in the bucket) is
            // safe; the coverage-transition test keeps the check off the plain-update fast path.
            boolean check = keyChanged || elementsChanged;
            if (!check && entry.definition.partialFilterExpression() != null) {
                check = !coveredByPartialFilter(entry.definition, before)
                        && coveredByPartialFilter(entry.definition, after);
            }
            if (check && collidesOnUnique(entry, newKey, after, before)) {
                throw duplicateKeyException(indexNameOf(entry.definition), newKey);
            }
        }

        for (int i = 0; i < changedEntries.size(); i++) {
            IndexEntry entry = changedEntries.get(i);
            entry.remove(oldKeys.get(i), after);
            entry.add(newKeys.get(i), after);
        }

        for (IndexEntry entry : elementsChangedEntries) {
            // the element buckets exist by now: the check above builds them for an index that holds an array
            if (entry.elements != null) {
                entry.removeElements(before, after);
                entry.addElements(after);
            }
        }
    }

    /**
     * Total number of document references currently held across every index bucket - diagnostics
     * only. A document indexed by N indexes counts N times. A store whose collection has been
     * emptied must report 0; anything else means some removal no-opped and the documents are
     * leaked (see #303).
     */
    int totalIndexedEntries() {
        int total = 0;

        for (IndexEntry entry : indexesByName.values()) {
            for (List<Map<String, Object>> bucket : entry.byKey.values()) {
                total += bucket.size();
            }
        }

        return total;
    }

    /** The number of positions of the ordered map of the named index - diagnostics and tests only (MOR-151). */
    int orderedPositions(String indexName) {
        return requireEntry(indexName).ordered.size();
    }

    /**
     * True if a document with {@code id} as its {@code _id} is currently registered in the
     * built-in unique {@code _id_} index - a single O(1) hash lookup, no scan. {@code id} is
     * normalized the same way stored keys are (see {@link IndexKey#of}), so a
     * {@code MorphiumId} caller matches a stored {@code ObjectId} and vice versa. Callers must
     * pass a non-null {@code id}: stored null/absent {@code _id}s are filed under
     * {@link IndexKey#MISSING}, which a raw {@code null} here would never match.
     */
    public boolean containsId(Object id) {
        IndexEntry idEntry = indexesByName.get(ID_INDEX_NAME);
        return idEntry.hasBucket(IndexKey.of(Collections.singletonList(id)));
    }

    /** Documents whose extracted key on the named index equals {@code key}, in insertion order. */
    public List<Map<String, Object>> equalityLookup(String indexName, IndexKey key) {
        IndexEntry entry = requireEntry(indexName);
        List<Map<String, Object>> bucket = entry.bucket(key);
        return bucket == null ? Collections.emptyList() : new ArrayList<>(bucket);
    }

    /**
     * Scans the named index between {@code from} and {@code to} (each bound optional - pass
     * {@code null} for an open end), honouring {@code fromInclusive}/{@code toInclusive}, in the
     * index's natural order or reversed if {@code descending}.
     *
     * <p>The returned iterator is <b>lazy</b> - see {@link #orderedScan} for the shared validity
     * contract (only valid under the collection lock, invalidated by any store mutation).
     */
    public Iterator<Map<String, Object>> rangeScan(String indexName, IndexKey from, boolean fromInclusive,
            IndexKey to, boolean toInclusive, boolean descending) {
        IndexEntry entry = requireEntry(indexName);
        NavigableMap<IndexKey, Object> view = entry.ordered;

        // a range with its bounds the wrong way round ({$gt: 5, $lt: 2}) holds nothing; subMap would refuse it
        if (from != null && to != null && view.comparator().compare(from, to) > 0) {
            return Collections.emptyIterator();
        }

        if (from != null && to != null) {
            view = view.subMap(from, fromInclusive, to, toInclusive);
        } else if (from != null) {
            view = view.tailMap(from, fromInclusive);
        } else if (to != null) {
            view = view.headMap(to, toInclusive);
        }

        return flatten(view, descending);
    }

    /**
     * Every document in the named index, in the index's natural order or reversed.
     *
     * <p>The returned iterator is <b>lazy</b>: it streams the live {@code TreeMap} bucket
     * structures on demand instead of materializing the whole range up front (an earlier version
     * copied every scanned entry into a list before returning - that eager copy defeated the whole
     * point of limit-driven consumers, which want to stop after {@code skip + limit} entries of a
     * potentially huge index). The flip side is a validity contract, which is really just this
     * class's general thread-safety contract applied to a longer-lived object: the iterator is
     * only valid while the owning collection's lock (see the class Javadoc) is held continuously
     * from the call until the last {@code next()}, and any mutation of this store invalidates it
     * (a structural change to the underlying {@code TreeMap} fails fast with
     * {@code ConcurrentModificationException}; an in-bucket-only change may not be detected).
     * {@code InMemoryDriver.find} complies: it consumes scan iterators fully inside the region
     * where it holds the collection's read lock, and never mutates while reading.
     */
    public Iterator<Map<String, Object>> orderedScan(String indexName, boolean descending) {
        IndexEntry entry = requireEntry(indexName);
        return flatten(entry.ordered, descending);
    }

    /**
     * Lazily streams every document of {@code view}'s buckets in key order ({@code descending}
     * walks the {@code descendingMap} view - both directions are O(1) to set up). One
     * {@link #scannedEntries} increment per document actually handed out by {@code next()}, which
     * is what makes the counter a faithful "entries touched" measure for laziness tests.
     */
    private Iterator<Map<String, Object>> flatten(NavigableMap<IndexKey, Object> view, boolean descending) {
        NavigableMap<IndexKey, Object> ordered = descending ? view.descendingMap() : view;
        Iterator<Object> positions = ordered.values().iterator();

        return new Iterator<>() {
            /** the buckets of the current position that are not handed out yet; null at a position of one bucket, which is the common case */
            private Iterator<ArrayList<Map<String, Object>>> peers;
            private Iterator<Map<String, Object>> currentBucket = Collections.emptyIterator();

            @Override
            @SuppressWarnings("unchecked")
            public boolean hasNext() {
                // Empty buckets are removed eagerly (see IndexEntry.remove), but stay defensive:
                // skip any empty bucket rather than reporting a phantom element.
                while (!currentBucket.hasNext()) {
                    if (peers != null && peers.hasNext()) {
                        currentBucket = peers.next().iterator();
                    } else if (positions.hasNext()) {
                        Object position = positions.next();

                        if (position instanceof PeerBuckets p) {
                            // several hash keys at one place of the order (MOR-151): all of their documents belong to it
                            peers = p.iterator();
                        } else {
                            peers = null;
                            currentBucket = ((ArrayList<Map<String, Object>>) position).iterator();
                        }
                    } else {
                        return false;
                    }
                }
                return true;
            }

            @Override
            public Map<String, Object> next() {
                if (!hasNext()) {
                    throw new java.util.NoSuchElementException();
                }
                scannedEntries++;
                return currentBucket.next();
            }
        };
    }

    private IndexEntry requireEntry(String indexName) {
        IndexEntry entry = indexesByName.get(indexName);
        if (entry == null) {
            throw new IllegalArgumentException("Unknown index: " + indexName);
        }
        return entry;
    }

    private static String indexNameOf(IndexDefinition def) {
        if (def.name() != null) {
            return def.name();
        }
        StringBuilder name = new StringBuilder();
        for (String field : def.fields()) {
            if (name.length() > 0) {
                name.append('_');
            }
            name.append(field).append('_').append(def.direction(field));
        }
        return name.toString();
    }

    private static MorphiumDriverException duplicateKeyException(String indexName, IndexKey key) {
        MorphiumDriverException ex = new MorphiumDriverException(
                "E11000 duplicate key error index: " + indexName + " dup key: " + key);
        ex.setMongoCode(11000);
        ex.setMongoReason("DuplicateKey");
        return ex;
    }

    /**
     * The buckets of several hash keys that have ONE position in the ordered map, in the order they were filed (MOR-151). A class of its own so that a position can
     * tell it from a plain bucket, which is a list as well.
     */
    private static final class PeerBuckets extends ArrayList<ArrayList<Map<String, Object>>> {
        private static final long serialVersionUID = 1L;

        PeerBuckets() {
            super(2);
        }
    }

    /**
     * Holds one index's dual structures. The {@code HashMap} and {@code TreeMap} always share the
     * very same {@code ArrayList} instance for a given key - see the class Javadoc's structure
     * trade-off note.
     *
     * <p><b>Invariant (MOR-151):</b> every bucket of {@link #byKey} is reachable from exactly one
     * position of {@link #ordered}. The comparator of the ordered map ({@link IndexKey#comparator},
     * the BSON comparison order) calls keys equal that {@code IndexKey.equals} keeps apart: the long
     * 1 and a {@code Decimal128} 1, a {@code Date} and a {@code Calendar} of the same instant, a
     * live {@code Instant} and the document the mapper stores for it, an enum and its name, two
     * sub-documents that differ in the type of a number. Such keys share a position, and the
     * position holds the buckets of all of them ({@link PeerBuckets}). Until MOR-151 a
     * {@code put} replaced the bucket that was there: its documents were gone from every range and
     * every index-served sort, and removing the last document of the one key took the other key
     * out of the ordered map. A position of one hash key, which is nearly every position, holds
     * the bucket itself and costs nothing extra.
     */
    private static final class IndexEntry {
        final IndexDefinition definition;
        final Map<IndexKey, ArrayList<Map<String, Object>>> byKey = new HashMap<>();
        /** value: the bucket of the one hash key at this position (an {@code ArrayList} of documents), or the {@link PeerBuckets} of several */
        final TreeMap<IndexKey, Object> ordered;
        /**
         * Set once any indexed document holds a {@code List} for one of this index's fields -
         * mongod's "multikey" property, learned from the data rather than declared. Since
         * {@link IndexKey#extract} keeps such a list as ONE key instead of expanding it per
         * element, no lookup key built from a scalar query value can match it, and serving a
         * query from this index would silently return nothing (#289). It is therefore excluded
         * from {@link #planningDefinitions()} and the query falls back to the scan, which
         * evaluates MongoDB's array semantics correctly. Never cleared: once multikey, an index
         * stays suspect for its lifetime, exactly as in mongod.
         */
        boolean multikey;
        /** whether this index can need the element buckets: a unique index other than {@code _id_}, which cannot hold an array */
        final boolean elementCapable;
        /**
         * The unique check of an index that holds arrays (MOR-098): every document under each of its elements ({@link IndexKey#elementKeys}). Built when the
         * first array turns up (an index of scalars needs nothing but {@link #byKey}), kept up to date from then on.
         */
        Map<IndexKey, ArrayList<Map<String, Object>>> elements;

        IndexEntry(IndexDefinition definition, boolean elementCapable) {
            this.definition = definition;
            this.elementCapable = elementCapable;
            this.ordered = new TreeMap<>(IndexKey.comparator(definition));
        }

        /**
         * Builds the element buckets from the documents as they are filed. {@code changed} is a document that was already changed in place by an update that
         * is not accepted yet; it is filed under the elements of {@code before}, so that a rejected update (the caller restores the document) leaves nothing
         * behind. Null for both when no update is in flight.
         */
        void ensureElements(Map<String, Object> changed, Map<String, Object> before) {
            if (elements != null) {
                return;
            }

            elements = new HashMap<>();

            for (List<Map<String, Object>> bucket : byKey.values()) {
                for (Map<String, Object> doc : bucket) {
                    addElements(doc, doc == changed && before != null ? before : doc);
                }
            }
        }

        void addElements(Map<String, Object> doc) {
            addElements(doc, doc);
        }

        /** files {@code doc} (by identity) under the elements that {@code docForKeys} has */
        void addElements(Map<String, Object> doc, Map<String, Object> docForKeys) {
            if (elements == null) {
                return;
            }

            for (IndexKey elementKey : IndexKey.elementKeys(docForKeys, definition)) {
                ArrayList<Map<String, Object>> bucket = elements.computeIfAbsent(elementKey, k -> new ArrayList<>());

                for (Map<String, Object> present : bucket) {
                    if (present == doc) {
                        return;
                    }
                }

                bucket.add(doc);
            }
        }

        /** removes {@code doc} (by identity) from the buckets of the elements that {@code docForKeys} has: the state of the document as it was filed */
        void removeElements(Map<String, Object> docForKeys, Map<String, Object> doc) {
            if (elements == null) {
                return;
            }

            for (IndexKey elementKey : IndexKey.elementKeys(docForKeys, definition)) {
                ArrayList<Map<String, Object>> bucket = elements.get(elementKey);

                if (bucket == null) {
                    continue;
                }

                bucket.removeIf(present -> present == doc);

                if (bucket.isEmpty()) {
                    elements.remove(elementKey);
                }
            }
        }

        boolean hasBucket(IndexKey key) {
            List<Map<String, Object>> bucket = byKey.get(key);
            return bucket != null && !bucket.isEmpty();
        }

        List<Map<String, Object>> bucket(IndexKey key) {
            return byKey.get(key);
        }

        void add(IndexKey key, Map<String, Object> doc) {
            // Every path that populates an index goes through here (createIndex's bulk build, the
            // _id index build, onInsert, onUpdate), which makes this the one place that reliably
            // sees whether a document turns this index multikey - see the field's javadoc (#289).
            if (!multikey && key.hasListValue()) {
                multikey = true;
            }
            ArrayList<Map<String, Object>> bucket = byKey.get(key);
            if (bucket == null) {
                bucket = new ArrayList<>();
                byKey.put(key, bucket);
                fileInOrder(key, bucket);
            }
            bucket.add(doc);
            addElements(doc);
        }

        /** gives the bucket of a new hash key its position in the ordered map: a position of its own, or the one of the keys that compare equal to it */
        @SuppressWarnings("unchecked")
        private void fileInOrder(IndexKey key, ArrayList<Map<String, Object>> bucket) {
            Object present = ordered.putIfAbsent(key, bucket);

            if (present == null) {
                return;
            }

            if (present instanceof PeerBuckets peers) {
                peers.add(bucket);
                return;
            }

            // the second hash key at this position. replace() keeps the key object that is in the map; which of the equal keys that is does not matter
            PeerBuckets peers = new PeerBuckets();
            peers.add((ArrayList<Map<String, Object>>) present);
            peers.add(bucket);
            ordered.replace(key, peers);
        }

        /** takes the emptied bucket of a hash key out of the ordered map; the position goes with its last bucket */
        private void removeFromOrder(IndexKey key, ArrayList<Map<String, Object>> bucket) {
            // one tree operation in the common case: the position held this bucket and nothing else
            Object present = ordered.remove(key);

            if (present == bucket || present == null) {
                return;
            }

            if (present instanceof PeerBuckets peers) {
                for (int i = 0; i < peers.size(); i++) {
                    // by identity: two empty buckets are equal lists
                    if (peers.get(i) == bucket) {
                        peers.remove(i);
                        break;
                    }
                }

                if (peers.size() == 1) {
                    ordered.put(key, peers.get(0));
                } else if (!peers.isEmpty()) {
                    ordered.put(key, peers);
                }
            } else {
                // the bucket of another key, which the invariant rules out: leave it where it was
                ordered.put(key, present);
            }
        }

        void remove(IndexKey key, Map<String, Object> doc) {
            ArrayList<Map<String, Object>> bucket = byKey.get(key);
            if (bucket == null) {
                return;
            }
            Iterator<Map<String, Object>> it = bucket.iterator();
            while (it.hasNext()) {
                if (it.next() == doc) {
                    it.remove();
                    break;
                }
            }
            if (bucket.isEmpty()) {
                byKey.remove(key);
                removeFromOrder(key, bucket);
            }
        }
    }
}
