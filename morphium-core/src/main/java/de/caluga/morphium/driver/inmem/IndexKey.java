package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.MorphiumId;
import org.bson.types.ObjectId;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable holder for the values an {@link IndexDefinition}'s fields extract to for one
 * document, in the same field order as the definition. Two {@code IndexKey}s are equal iff their
 * value lists are equal, which makes them usable directly as map keys for an in-memory index
 * structure.
 *
 * <h2>MISSING sentinel</h2>
 * MongoDB treats a field that is entirely absent from a document the same as a field explicitly
 * set to {@code null} for index/equality purposes - both sort together and are considered equal
 * to each other. To make that identity explicit (and avoid ambiguity with a value that is
 * genuinely, intentionally {@code null} in some other sense), extraction never stores Java
 * {@code null} in a key. Instead both cases are encoded as the same {@link #MISSING} sentinel
 * object. Callers must compare against {@code IndexKey.MISSING} by reference (as {@link #equals}
 * does), never against {@code null}.
 */
public final class IndexKey {
    /**
     * Sentinel used in place of Java {@code null} for a field that is either absent from the
     * document or explicitly set to {@code null}. See the class Javadoc for why both cases share
     * one sentinel.
     */
    public static final Object MISSING = new Object() {
        @Override
        public String toString() {
            return "IndexKey.MISSING";
        }
    };

    /**
     * Sentinel that compares below every other value (including {@link #MISSING}), regardless of
     * field type. Only used to build synthetic range bounds via {@link #prefixLow}/
     * {@link #prefixHigh} - never produced by {@link #extract}.
     */
    private static final Object NEGATIVE_INFINITY = new Object() {
        @Override
        public String toString() {
            return "IndexKey.NEGATIVE_INFINITY";
        }
    };

    /**
     * Sentinel that compares above every other value, regardless of field type. Only used to build
     * synthetic range bounds via {@link #prefixLow}/{@link #prefixHigh} - never produced by
     * {@link #extract}.
     */
    private static final Object POSITIVE_INFINITY = new Object() {
        @Override
        public String toString() {
            return "IndexKey.POSITIVE_INFINITY";
        }
    };

    private final List<Object> values;
    private final boolean containsList;

    private IndexKey(List<Object> values, boolean containsList) {
        this.values = values;
        this.containsList = containsList;
    }

    /**
     * Wraps an explicit list of already-extracted values as an {@link IndexKey}. Each value is
     * passed through {@link #normalizeKeyValue} first, so a caller building a key from a raw query
     * value (e.g. a {@code MorphiumId}) still lands in the same bucket as a document whose stored
     * {@code _id} is the driver's internal {@code ObjectId} representation.
     */
    public static IndexKey of(List<Object> values) {
        List<Object> normalized = new ArrayList<>(values.size());
        boolean containsList = false;
        for (Object v : values) {
            normalized.add(freeze(normalizeKeyValue(v)));
            containsList |= v instanceof List;
        }
        return new IndexKey(Collections.unmodifiableList(normalized), containsList);
    }

    /**
     * True when every component of this key is the {@link #MISSING} sentinel - i.e. the source
     * document contains none of the indexed fields. Sparse unique indexes skip their duplicate
     * check for such keys (MongoDB excludes those documents from a sparse index entirely, so
     * they can never collide there).
     */
    public boolean allMissing() {
        for (Object v : values) {
            if (v != MISSING) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the document this key was extracted from made the index multikey in MongoDB's
     * sense: a field resolved to a {@code List} - either as the path's terminal value or as an
     * array crossed <em>mid-path</em> (e.g. {@code "a.b"} over {@code {a:[{b:..}]}}). Since
     * {@link #extract} neither expands terminal lists into one entry per element nor traverses
     * mid-path arrays, no lookup key built from a scalar query value can ever match such a
     * document - the index is unusable for lookups until real multikey support lands (#289).
     * {@code CollectionIndexStore} uses this to mark an index and keep the planner off it.
     */
    public boolean hasListValue() {
        return containsList;
    }

    /**
     * Extracts one value per field of {@code def} (in field order) from {@code doc}, walking
     * dotted paths (e.g. {@code "a.b.c"}) the same way a plain nested-map lookup would. Absent
     * fields and explicit {@code null}s both become {@link #MISSING}.
     *
     * <p>Arrays are not expanded into multiple keys: if a path's <em>terminal</em> segment
     * resolves to a {@code List}, that list itself becomes the extracted value, exactly as
     * MongoDB stores a scalar. A {@code List} encountered <em>mid-path</em> (e.g. {@code "a.b"}
     * where {@code a} is an array of sub-documents) is NOT traversed - the walk stops and the
     * field extracts as {@link #MISSING}, but the key still reports {@link #hasListValue()} so
     * the index gets flagged multikey and the planner stays off it - mongod WOULD traverse the
     * array and match per element, so serving lookups from this key would silently drop those
     * documents (#289). Per-element multikey indexing (one index entry per array element) is out
     * of scope here.
     * // Phase B follow-up: multikey indexes
     */
    public static IndexKey extract(Map<String, Object> doc, IndexDefinition def) {
        List<Object> values = new ArrayList<>(def.fields().size());
        boolean[] sawMidPathList = new boolean[1];
        boolean containsList = false;
        for (String field : def.fields()) {
            Object value = freeze(extractValue(doc, field, sawMidPathList));
            values.add(value);
            containsList |= value instanceof List;
        }
        return new IndexKey(Collections.unmodifiableList(values), containsList || sawMidPathList[0]);
    }

    /**
     * The keys a document is filed under for the uniqueness of an index, one per array element as mongod does for a multikey index (MOR-098): an array in the
     * field, or an array of sub documents on the way of a dotted path, contributes each of its elements; an empty array is one value of its own; a compound index
     * takes the product of its fields. The same value twice in one document is one key. {@link #extract} keeps an array as ONE key and is what lookups and
     * ordered scans use; this is for the unique check only.
     */
    static List<IndexKey> elementKeys(Map<String, Object> doc, IndexDefinition def) {
        List<List<Object>> perField = new ArrayList<>(def.fields().size());

        for (String field : def.fields()) {
            List<Object> values = new ArrayList<>();
            collectElements(doc, field.split("\\."), 0, values);
            perField.add(values);
        }

        Set<IndexKey> keys = new LinkedHashSet<>();
        product(perField, 0, new ArrayList<>(perField.size()), keys);
        return new ArrayList<>(keys);
    }

    @SuppressWarnings("unchecked")
    private static void collectElements(Object current, String[] segments, int idx, List<Object> out) {
        if (idx == segments.length) {
            if (current instanceof List<?> list && !list.isEmpty()) {
                for (Object element : list) {
                    out.add(element == null ? MISSING : freeze(normalizeKeyValue(element)));
                }
            } else {
                out.add(current == null ? MISSING : freeze(normalizeKeyValue(current)));
            }

            return;
        }

        if (current instanceof Map) {
            Map<String, Object> map = (Map<String, Object>) current;

            if (!map.containsKey(segments[idx])) {
                out.add(MISSING);
                return;
            }

            collectElements(map.get(segments[idx]), segments, idx + 1, out);
        } else if (current instanceof List<?> list) {
            boolean any = false;

            for (Object element : list) {
                if (element instanceof Map) {
                    collectElements(element, segments, idx, out);
                    any = true;
                }
            }

            if (!any) {
                out.add(MISSING);
            }
        } else {
            out.add(MISSING);
        }
    }

    private static void product(List<List<Object>> perField, int i, List<Object> acc, Set<IndexKey> out) {
        if (i == perField.size()) {
            out.add(new IndexKey(Collections.unmodifiableList(new ArrayList<>(acc)), false));
            return;
        }

        for (Object value : perField.get(i)) {
            acc.add(value);
            product(perField, i + 1, acc, out);
            acc.remove(acc.size() - 1);
        }
    }

    @SuppressWarnings("unchecked")
    private static Object extractValue(Map<String, Object> doc, String path, boolean[] sawMidPathList) {
        Object current = doc;

        for (String segment : path.split("\\.")) {
            if (!(current instanceof Map)) {
                // Either we walked off into a scalar, or hit a List along the path.
                // Phase B follow-up: multikey indexes - arrays would need to fan out into one
                // index entry per element here; for now we just stop and treat it as missing,
                // recording the List so the index gets flagged multikey (#289).
                if (current instanceof List) {
                    sawMidPathList[0] = true;
                }
                return MISSING;
            }

            Map<String, Object> map = (Map<String, Object>) current;
            if (!map.containsKey(segment)) {
                return MISSING;
            }
            current = map.get(segment);
        }

        return current == null ? MISSING : normalizeKeyValue(current);
    }

    /**
     * Snapshots mutable container values so a key's content - and with it its hash - can never
     * change after the key has been filed as a {@code HashMap} key in an index bucket map.
     *
     * <p>The driver mutates documents <em>in place</em>: {@code $push}/{@code $addToSet} append
     * to the very {@code List} instance stored in the document, and a dotted-path {@code $set}
     * writes into the nested {@code Map}. Keeping those live instances inside the key (as this
     * class did until #303) makes every already-filed key unreachable the moment the document is
     * updated: {@code byKey.get(oldKey)} either misses the bin or fails {@code equals} against
     * the mutated stored key, so the bucket - and the document in it - can never be removed
     * again. On a message bus, where every message gets a {@code processed_by} push before it is
     * deleted, that leaks the full payload of every processed message.
     *
     * <p>The copy is deep, because nested containers are mutated the same way. For the common
     * scalar-valued index this costs one {@code instanceof} check per extraction.
     */
    private static Object freeze(Object v) {
        if (v instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());

            for (Object element : list) {
                copy.add(freeze(element));
            }

            return Collections.unmodifiableList(copy);
        }

        if (v instanceof Map<?, ?> map) {
            Map<Object, Object> copy = new LinkedHashMap<>();

            for (Map.Entry<?, ?> e : map.entrySet()) {
                copy.put(e.getKey(), freeze(e.getValue()));
            }

            return Collections.unmodifiableMap(copy);
        }

        return v;
    }

    /**
     * {@code MorphiumId} (Morphium's own {@code _id} wrapper type) and {@code ObjectId} (the raw
     * BSON type the in-memory driver actually stores documents' {@code _id} under - see {@code
     * InMemoryDriver.find}'s {@code !internal} branch, which only converts to {@code MorphiumId}
     * on the way OUT to external callers) represent the same value but are different classes with
     * no cross-type {@code equals()}. {@code QueryHelper.matchesQuery} already treats them as
     * interchangeable by comparing {@code toString()} (both render the same 24-hex-digit form).
     * {@link IndexKey} must do the same normalization - otherwise a query built with a {@code
     * MorphiumId} (as every ORM-level {@code _id} lookup is) would never hash/compare equal to a
     * stored document's {@code ObjectId}, silently missing every {@code _id} index lookup.
     *
     * <p>Integral numbers get the same treatment (#342): Byte/Short/Integer are lifted to
     * {@code Long}, because keys serve as {@code HashMap} keys ({@code CollectionIndexStore}'s
     * equality buckets) where {@code Integer(9)} neither equals nor hashes like {@code Long(9)}
     * - an index built over restored (all-Long) values would never answer an integer probe, and
     * a {@code long} field's index would never answer its own integer query literal. The
     * ordered {@code TreeMap} side compares numerically anyway ({@link #comparator}), so
     * canonicalizing here makes both structures agree.
     *
     * <p>#344 adds the floating-point half: a {@code Double} that is exactly a long value is
     * lifted to that {@code Long} as well, so an index built over doubles answers an integer
     * probe and an index over longs answers a double probe - the matcher now says those are
     * equal, and the index must not disagree. Only EXACT doubles are lifted (see {@code
     * QueryHelper.isExactLong}): {@code 9007199254740992.0} and the long 2^53+1 keep separate
     * buckets, exactly as they are unequal in the matcher.
     */
    private static Object normalizeKeyValue(Object v) {
        if (v instanceof MorphiumId || v instanceof ObjectId) {
            return v.toString();
        }

        return QueryHelper.normalizeNumeric(v);
    }

    /**
     * Builds a comparator over {@link IndexKey}s produced from {@code def}, comparing field by
     * field (in {@code def}'s order) and applying each field's direction ({@code 1}/{@code -1}).
     *
     * <p>Per-field, single-value comparison mirrors the cross-type semantics
     * {@code QueryHelper} uses when comparing query operands:
     * <ul>
     *   <li>{@link #MISSING} sorts before every other value (ascending sense, before direction
     *       is applied) - matching MongoDB's null/missing-sorts-first behaviour;</li>
     *   <li>numbers compare by exact value across {@code int}/{@code long}/{@code double}, never
     *       by type, via {@code QueryHelper.compareNumbers} (#379) - the same cascade the
     *       matcher's {@code $lt}..{@code $gte} use, so a range served from this TreeMap and a
     *       collscan agree even past 2^53, where {@code doubleValue()} would merge neighbours;</li>
     *   <li>temporal values are normalised via {@code QueryHelper.toTemporalNumber} - raw
     *       {@code java.time} objects and their serialised Map forms ({@code {sec,n}} for
     *       LocalDateTime, {@code {type:"instant",seconds,nanos}} for Instant) all compare
     *       chronologically as epoch nanos;</li>
     *   <li>same-family {@link Comparable} values (e.g. two Strings) compare naturally;</li>
     *   <li>otherwise-incomparable types fall back to ordering by runtime type name, so the
     *       comparator stays a total order instead of throwing {@link ClassCastException}.</li>
     * </ul>
     */
    public static Comparator<IndexKey> comparator(IndexDefinition def) {
        List<String> fields = def.fields();
        return (left, right) -> {
            for (int i = 0; i < fields.size(); i++) {
                int direction = def.direction(fields.get(i));
                int cmp = compareSingleValue(left.values.get(i), right.values.get(i)) * direction;
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        };
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static int compareSingleValue(Object a, Object b) {
        if (a == NEGATIVE_INFINITY || b == NEGATIVE_INFINITY || a == POSITIVE_INFINITY || b == POSITIVE_INFINITY) {
            return compareInfinitySentinel(a, b);
        }
        if (a == MISSING && b == MISSING) {
            return 0;
        }
        if (a == MISSING) {
            return -1;
        }
        if (b == MISSING) {
            return 1;
        }

        if (a instanceof Number && b instanceof Number) {
            // #379: the very cascade the matcher's range operators use. A doubleValue()
            // comparison here filed 2^53 and 2^53+1 in ONE TreeMap bucket, so a range bound
            // built from one of them cut the other off and an index range scan answered
            // differently from a collscan over the same documents.
            return QueryHelper.compareNumbers((Number) a, (Number) b);
        }

        // Temporal types, same normalisation QueryHelper uses for $lt/$gt: raw java.time
        // objects and their serialised forms ({sec,n} / {type:"instant",seconds,nanos} Maps)
        // all unify to epoch nanos so date/TTL index keys order chronologically.
        Long aTemporal = QueryHelper.toTemporalNumber(a);
        Long bTemporal = QueryHelper.toTemporalNumber(b);
        if (aTemporal != null && bTemporal != null) {
            return Long.compare(aTemporal, bTemporal);
        }

        if (a instanceof java.nio.ByteBuffer x && b instanceof java.nio.ByteBuffer y) {
            // MOR-137: a byte[] is keyed by its content (normalizeKeyValue wraps it). ByteBuffer's
            // own compareTo is lexicographic over SIGNED bytes; mongod orders binaries by length,
            // then by the unsigned bytes - the order the matcher's range operators use, so a range
            // served from this TreeMap and a collscan agree.
            return QueryHelper.compareBytes(x.array(), y.array());
        }

        if (a instanceof Comparable && b instanceof Comparable) {
            try {
                return ((Comparable) a).compareTo(b);
            } catch (ClassCastException ignored) {
                // fall through to the type-name fallback below
            }
        }

        // Incomparable/mixed types: fall back to a stable, deterministic order by runtime type
        // name rather than throwing, so the comparator remains total.
        return a.getClass().getName().compareTo(b.getClass().getName());
    }

    private static int compareInfinitySentinel(Object a, Object b) {
        if (a == b) {
            return 0;
        }
        if (a == NEGATIVE_INFINITY || b == POSITIVE_INFINITY) {
            return -1;
        }
        return 1;
    }

    /**
     * Builds a synthetic {@link IndexKey} that sorts at or below every real key extracted via
     * {@code def} whose leading fields equal {@code prefixValues}, in {@code def}'s TreeMap
     * iteration order (i.e. after each field's direction has been applied by
     * {@link #comparator}). Trailing fields beyond {@code prefixValues} are padded with a
     * sentinel chosen per-field so the direction multiplication still yields the lowest possible
     * position - see {@link #POSITIVE_INFINITY}/{@link #NEGATIVE_INFINITY}.
     *
     * <p>Intended as the inclusive lower bound for a prefix range scan over a compound index, e.g.
     * {@code rangeScan(name, IndexKey.prefixLow(def, List.of(5)), true,
     * IndexKey.prefixHigh(def, List.of(5)), true, false)} to scan every entry whose first field is
     * {@code 5}.
     *
     * @throws IllegalArgumentException if {@code prefixValues} has more values than {@code def}
     *                                  has fields
     */
    public static IndexKey prefixLow(IndexDefinition def, List<Object> prefixValues) {
        return buildPrefixBound(def, prefixValues, true);
    }

    /**
     * Same as {@link #prefixLow}, but builds the upper bound instead - sorts at or above every
     * real key sharing the given prefix.
     *
     * @throws IllegalArgumentException if {@code prefixValues} has more values than {@code def}
     *                                  has fields
     */
    public static IndexKey prefixHigh(IndexDefinition def, List<Object> prefixValues) {
        return buildPrefixBound(def, prefixValues, false);
    }

    private static IndexKey buildPrefixBound(IndexDefinition def, List<Object> prefixValues, boolean low) {
        List<String> fields = def.fields();
        if (prefixValues.size() > fields.size()) {
            throw new IllegalArgumentException("Prefix has " + prefixValues.size()
                    + " values but the index only has " + fields.size() + " fields: " + fields);
        }
        List<Object> values = new ArrayList<>(fields.size());
        // Same normalization AND freezing as of()/extract() - stored keys hold the normalized,
        // frozen form, so a synthetic bound built from a raw query value (e.g. a MorphiumId, or
        // a list whose runtime class the comparator's type-name fallback would order against
        // the frozen stored keys) MUST go through both too, or the bound sorts outside the real
        // key range and the range scan silently returns a wrong (possibly empty, possibly
        // inverted) slice. All three key-construction paths share these two steps so they
        // cannot drift.
        for (Object v : prefixValues) {
            values.add(freeze(normalizeKeyValue(v)));
        }

        for (int i = prefixValues.size(); i < fields.size(); i++) {
            int direction = def.direction(fields.get(i));
            // Want the padded field to end up "lowest" (for prefixLow) or "highest" (for
            // prefixHigh) once the comparator multiplies by direction. For direction == 1 that
            // means using the sentinel directly; for direction == -1 it flips.
            boolean useRawLow = low == (direction == 1);
            values.add(useRawLow ? NEGATIVE_INFINITY : POSITIVE_INFINITY);
        }

        // Synthetic range bounds never mark an index multikey - only real extracted keys do.
        return new IndexKey(Collections.unmodifiableList(values), false);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof IndexKey)) {
            return false;
        }
        return values.equals(((IndexKey) o).values);
    }

    @Override
    public int hashCode() {
        return Objects.hash(values);
    }

    @Override
    public String toString() {
        return "IndexKey" + values;
    }
}
