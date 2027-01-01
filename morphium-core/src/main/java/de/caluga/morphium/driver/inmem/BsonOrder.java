package de.caluga.morphium.driver.inmem;

import de.caluga.morphium.driver.bson.BinaryData;
import org.bson.types.Binary;
import de.caluga.morphium.driver.Doc;
import de.caluga.morphium.driver.MorphiumId;
import de.caluga.morphium.driver.bson.MongoJSScript;
import de.caluga.morphium.driver.bson.MongoMaxKey;
import de.caluga.morphium.driver.bson.MongoMinKey;
import de.caluga.morphium.driver.bson.MongoTimestamp;
import org.bson.types.ObjectId;

import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The order mongod gives two values, of the same BSON type or of different ones (MOR-151). It is the ONE place of the InMemoryDriver that says which type comes before which:
 * the sort of a find, the {@code $sort} stage, {@code $push} with {@code $sort}, the order of an index ({@link IndexKey}), the range operators of the matcher (which only
 * compare inside a type, {@link #sameBracket}), {@code $min}/{@code $max} and the comparing operators of the aggregation all ask here, so that they cannot disagree.
 *
 * <p>Ascending: MinKey, the sort key of an empty array, null and a missing field, numbers (int, long, double and decimal by value), strings, documents, arrays, binaries,
 * ObjectIds, booleans, dates, timestamps, regular expressions, JavaScript code, MaxKey. Inside a type:
 * <ul>
 *   <li>numbers by exact value across the wrapper types ({@link QueryHelper#compareNumbers})</li>
 *   <li>strings by {@link String#compareTo}, or by the collation if there is one</li>
 *   <li>documents field by field in the stored order: for every pair of fields the type of the value first, then the name of the field, then the value; a document that is
 *       a prefix of the other one is smaller</li>
 *   <li>arrays element by element, then the shorter one first</li>
 *   <li>binaries by length, then by subtype, then by the bytes as unsigned values ({@link QueryHelper#compareBytes})</li>
 * </ul>
 *
 * <p>A value that did not go through the encoder (a direct method of the driver, a restored dump, or the deprecated switch {@code inMemoryStoresEncodedForm} off, #336) can be
 * a live Java object where the wire driver stores an encoded form. A value has the rank of the form the wire driver would store:
 * a {@code LocalDate} or {@code LocalTime} is a number, a {@code LocalDateTime} or an {@code Instant} is a document, an enum is a string.
 */
public final class BsonOrder {
    public static final int MIN_KEY = 0;
    /** only the sort key of an empty array has this rank, see {@link #sortKey} */
    public static final int UNDEFINED = 1;
    public static final int NULL = 2;
    public static final int NUMBER = 3;
    public static final int STRING = 4;
    public static final int OBJECT = 5;
    public static final int ARRAY = 6;
    public static final int BINARY = 7;
    public static final int OBJECT_ID = 8;
    public static final int BOOLEAN = 9;
    public static final int DATE = 10;
    public static final int TIMESTAMP = 11;
    public static final int REGEX = 12;
    public static final int CODE = 13;
    /** a Java object no BSON type stands for; ordered by class name so that the order stays total */
    public static final int OTHER = 14;
    public static final int MAX_KEY = 15;

    /** The sort key of an empty array: mongod sorts it before null, ascending, and after it, descending. Never stored and never handed out. */
    public static final Object EMPTY_ARRAY_KEY = new Object() {
        @Override
        public String toString() {
            return "BsonOrder.EMPTY_ARRAY_KEY";
        }
    };

    private BsonOrder() {
    }

    /** the position of the BSON type of a value in the comparison order of mongod */
    public static int typeRank(Object o) {
        if (o == null || o == IndexKey.MISSING) {
            return NULL;
        }

        if (o instanceof Number || o instanceof java.time.LocalDate || o instanceof java.time.LocalTime) {
            return NUMBER;
        }

        if (o instanceof CharSequence || o instanceof Character || o instanceof Enum) {
            return STRING;
        }

        if (o instanceof Map || o instanceof java.time.LocalDateTime || o instanceof java.time.Instant) {
            return OBJECT;
        }

        if (o instanceof byte[] || o instanceof Binary || o instanceof ByteBuffer || o instanceof UUID) {
            return BINARY;
        }

        if (o instanceof Collection || o.getClass().isArray()) {
            return ARRAY;
        }

        if (o instanceof ObjectId || o instanceof MorphiumId) {
            return OBJECT_ID;
        }

        if (o instanceof Boolean) {
            return BOOLEAN;
        }

        if (o instanceof Date || o instanceof Calendar) {
            return DATE;
        }

        if (o instanceof MongoTimestamp) {
            return TIMESTAMP;
        }

        if (o instanceof Pattern) {
            return REGEX;
        }

        if (o instanceof MongoJSScript) {
            return CODE;
        }

        if (o instanceof MongoMinKey) {
            return MIN_KEY;
        }

        if (o instanceof MongoMaxKey) {
            return MAX_KEY;
        }

        if (o == EMPTY_ARRAY_KEY) {
            return UNDEFINED;
        }

        return OTHER;
    }

    /**
     * Whether a range operator ({@code $lt}, {@code $lte}, {@code $gt}, {@code $gte}) compares the two values at all: mongod only matches values of the type of the operand
     * (type bracketing). Two objects that no BSON type stands for are only compared if they are of one class.
     */
    public static boolean sameBracket(Object a, Object b) {
        int rank = typeRank(a);

        if (rank != typeRank(b)) {
            return false;
        }

        return rank != OTHER || a.getClass().equals(b.getClass()) && a instanceof Comparable;
    }

    /** as {@link #compare(Object, Object, StringCollator)} without a collation */
    public static int compare(Object a, Object b) {
        return compare(a, b, null);
    }

    /**
     * Compares two values as mongod does: by the type ({@link #typeRank}), and inside a type by the value. Never throws for two values that cannot be compared in Java, and
     * returns -1, 0 or 1 only, so the result can be negated.
     *
     * @param coll the collation for two strings, also inside documents and arrays, or null
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static int compare(Object a, Object b, StringCollator coll) {
        // Two values of one of the classes nearly every key and every sort value has: no ranks, no cascade. This is the path of every comparison in the ordered map of
        // an index (IndexKey lifts integral numbers to Long), so it is taken for every insert and every range. Each line gives what the general path below gives for
        // the pair (BsonSortOrderTest holds them against each other).
        if (a != null && b != null) {
            Class<?> ca = a.getClass();

            if (ca == b.getClass()) {
                if (ca == Long.class) {
                    return Long.compare((Long) a, (Long) b);
                }

                if (ca == String.class) {
                    return Integer.signum(coll != null ? coll.compare((String) a, (String) b) : ((String) a).compareTo((String) b));
                }

                if (ca == ObjectId.class) {
                    return Integer.signum(((ObjectId) a).compareTo((ObjectId) b));
                }

                if (ca == Integer.class) {
                    return Integer.compare((Integer) a, (Integer) b);
                }

                if (ca == Double.class) {
                    return Integer.signum(Double.compare((Double) a, (Double) b));
                }
            }
        }

        int ra = typeRank(a);
        int rb = typeRank(b);

        if (ra != rb) {
            return ra < rb ? -1 : 1;
        }

        switch (ra) {
            case NUMBER:
                if (a instanceof Number na && b instanceof Number nb) {
                    return QueryHelper.compareNumbers(na, nb);
                }

                // a live LocalDate or LocalTime is the long the mapper stores for it; that long is a number like any other
                return QueryHelper.compareNumbers(encodedNumber(a), encodedNumber(b));

            case STRING: {
                String sa = a.toString();
                String sb = b.toString();
                return Integer.signum(coll != null ? coll.compare(sa, sb) : sa.compareTo(sb));
            }

            case OBJECT:
                if (a instanceof Map ma && b instanceof Map mb) {
                    return compareDocuments(ma, mb, coll);
                }

                return compareTemporalDocuments(a, b, coll);

            case ARRAY: {
                List la = asList(a);
                List lb = asList(b);
                int n = Math.min(la.size(), lb.size());

                for (int i = 0; i < n; i++) {
                    int c = compare(la.get(i), lb.get(i), coll);

                    if (c != 0) {
                        return c;
                    }
                }

                return Integer.compare(la.size(), lb.size());
            }

            case BINARY: {
                byte[] x = bytesOf(a);
                byte[] y = bytesOf(b);

                if (x.length != y.length) {
                    return x.length < y.length ? -1 : 1;
                }

                int c = Integer.compare(binarySubtype(a), binarySubtype(b));
                return c != 0 ? c : QueryHelper.compareBytes(x, y);
            }

            case OBJECT_ID:
                if (a instanceof ObjectId x && b instanceof ObjectId y) {
                    return Integer.signum(x.compareTo(y));
                }

                // an ObjectId and a MorphiumId of the same value print the same 24 hex digits, and the order of the digits is the order of the bytes
                return Integer.signum(a.toString().compareToIgnoreCase(b.toString()));

            case BOOLEAN:
                return Boolean.compare((Boolean) a, (Boolean) b);

            case DATE:
                return Long.compare(millisOf(a), millisOf(b));

            case TIMESTAMP:
                return Integer.signum(Long.compareUnsigned(((MongoTimestamp) a).getValue(), ((MongoTimestamp) b).getValue()));

            case REGEX: {
                Pattern pa = (Pattern) a;
                Pattern pb = (Pattern) b;
                int c = pa.pattern().compareTo(pb.pattern());
                return Integer.signum(c != 0 ? c : Integer.compare(pa.flags(), pb.flags()));
            }

            case CODE:
                return Integer.signum(String.valueOf(((MongoJSScript) a).getJs()).compareTo(String.valueOf(((MongoJSScript) b).getJs())));

            case OTHER: {
                if (a.getClass().equals(b.getClass()) && a instanceof Comparable) {
                    return Integer.signum(((Comparable) a).compareTo(b));
                }

                int c = a.getClass().getName().compareTo(b.getClass().getName());
                return Integer.signum(c != 0 ? c : String.valueOf(a).compareTo(String.valueOf(b)));
            }

            default:
                // MinKey, MaxKey, null and missing, the key of an empty array: one value each
                return 0;
        }
    }

    /**
     * The value a sort compares for a field: an array is represented by its smallest element when the sort is ascending and by its largest when it is descending, as on
     * mongod; an empty array by a key that is before null. Everything else is compared as it is. This is for the sort of documents only: inside an array
     * ({@code $push} with {@code $sort}, {@code $sortArray}) an array is an array.
     */
    public static Object sortKey(Object value, boolean descending, StringCollator coll) {
        if (!(value instanceof Collection<?> c)) {
            return value;
        }

        if (c.isEmpty()) {
            return EMPTY_ARRAY_KEY;
        }

        Iterator<?> it = c.iterator();
        Object best = it.next();

        while (it.hasNext()) {
            Object item = it.next();
            int cmp = compare(item, best, coll);

            if (descending ? cmp > 0 : cmp < 0) {
                best = item;
            }
        }

        return best;
    }

    /** {@link #compare} of the {@link #sortKey sort keys} of two field values, with the direction applied: what a sort of documents by one field does */
    public static int compareForSort(Object a, Object b, boolean descending, StringCollator coll) {
        int c = compare(sortKey(a, descending, coll), sortKey(b, descending, coll), coll);
        return descending ? -c : c;
    }

    @SuppressWarnings("rawtypes")
    private static int compareDocuments(Map a, Map b, StringCollator coll) {
        Iterator<Map.Entry> ia = a.entrySet().iterator();
        Iterator<Map.Entry> ib = b.entrySet().iterator();

        while (ia.hasNext() && ib.hasNext()) {
            Map.Entry ea = ia.next();
            Map.Entry eb = ib.next();
            int c = Integer.compare(typeRank(ea.getValue()), typeRank(eb.getValue()));

            if (c != 0) {
                return c;
            }

            c = String.valueOf(ea.getKey()).compareTo(String.valueOf(eb.getKey()));

            if (c != 0) {
                return c < 0 ? -1 : 1;
            }

            c = compare(ea.getValue(), eb.getValue(), coll);

            if (c != 0) {
                return c;
            }
        }

        if (ia.hasNext()) {
            return 1;
        }

        return ib.hasNext() ? -1 : 0;
    }

    /**
     * A live {@code LocalDateTime} or {@code Instant} (a query value, or a document that was written with a raw command) is compared as the document the mapper and the
     * wire driver write for it: {@code {sec, n}}, {@code {type: "instant", seconds, nanos}}. Two of them, and one against the stored form, order chronologically that
     * way, and the order stays total, which an index needs: an order of its own for live values next to the order of documents is not transitive.
     */
    private static int compareTemporalDocuments(Object a, Object b, StringCollator coll) {
        return compareDocuments(encodedTemporal(a), encodedTemporal(b), coll);
    }

    private static Map<?, ?> encodedTemporal(Object o) {
        if (o instanceof java.time.LocalDateTime ldt) {
            return Doc.of("sec", ldt.toEpochSecond(java.time.ZoneOffset.UTC), "n", ldt.getNano());
        }

        if (o instanceof java.time.Instant inst) {
            return Doc.of("type", "instant", "seconds", inst.getEpochSecond(), "nanos", inst.getNano());
        }

        return (Map<?, ?>) o;
    }

    private static Number encodedNumber(Object o) {
        if (o instanceof Number n) {
            return n;
        }

        return o instanceof java.time.LocalDate ld ? ld.toEpochDay() : ((java.time.LocalTime) o).toNanoOfDay();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static List asList(Object o) {
        if (o instanceof List l) {
            return l;
        }

        if (o instanceof Collection c) {
            return new ArrayList(c);
        }

        int len = Array.getLength(o);
        List<Object> list = new ArrayList<>(len);

        for (int i = 0; i < len; i++) {
            list.add(Array.get(o, i));
        }

        return list;
    }

    private static byte[] bytesOf(Object o) {
        byte[] binary = BinaryData.bytesOf(o);

        if (binary != null) {
            return binary;
        }

        if (o instanceof ByteBuffer bb) {
            // the content key of a byte[] (QueryHelper.normalizeNumeric, contentKey): always a wrapped array
            return bb.array();
        }

        UUID u = (UUID) o;
        return ByteBuffer.allocate(16).putLong(u.getMostSignificantBits()).putLong(u.getLeastSignificantBits()).array();
    }

    /** the unsigned subtype of a Binary, 0 for a byte[], 4 for a UUID (the wire driver writes subtype 3 or 4, both after 0) */
    private static int binarySubtype(Object o) {
        if (o instanceof Binary b) {
            return b.getType() & 0xff;
        }

        return o instanceof UUID ? 4 : 0;
    }

    private static long millisOf(Object o) {
        return o instanceof Date d ? d.getTime() : ((Calendar) o).getTimeInMillis();
    }
}
